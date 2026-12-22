//! What the evaluator does differently in a session whose `TimeZone` is not
//! UTC (`core::session_zone`).
//!
//! A `timestamp` and a `timestamptz` are one storage type, eight bytes of
//! microseconds: a wall clock, and an instant. Under UTC the two are the same
//! number, and the evaluator treats them so. Under another zone the number
//! has to be moved wherever PostgreSQL converts one to the other, or reads the
//! wall clock of an instant: casts, `date_trunc`, `extract`, `to_char`, adding
//! days, a comparison of the two. Each step here is asked for only when the
//! zone is not UTC, so a UTC session runs as before.

use crate::core::db_type::DbType;
use crate::core::pg_types::{Interval, decode_interval, shift_timestamp};
use crate::core::row::row::Row;
use crate::core::rql::aggregate::ScalarFunc;
use crate::core::rql::expr::{ArithOp, Expr, TextFunc, Value, cast, yields_timestamp};
use crate::core::rql::pg_functions::PgFunc;
use crate::core::session_zone::SessionZone;

/// Whether a `DATETIME` that `expr` gave is a wall clock and not an instant:
/// a `timestamp`, or `CURRENT_DATE`, which is evaluated as its midnight.
fn is_wall(expr: &Expr) -> bool {
    matches!(expr, Expr::Scalar(ScalarFunc::CurrentDate)) || yields_timestamp(expr)
}

fn micros(value: &Value) -> Option<i64> {
    match value {
        Value::Data { bytes, db_type: DbType::DATETIME } => bytes.as_slice().try_into().ok().map(i64::from_le_bytes),
        _ => None,
    }
}

fn stamp(us: i64) -> Value {
    Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::DATETIME }
}

/// An instant's wall clock; any other value as it is.
fn to_wall(value: Value, expr: &Expr, zone: SessionZone) -> Value {
    match micros(&value) {
        Some(us) if !is_wall(expr) => stamp(zone.to_local(us)),
        _ => value,
    }
}

/// A `timestamp`'s or a date's instant; any other value as it is.
fn to_instant(value: Value, expr: &Expr, zone: SessionZone) -> Result<Value, String> {
    if matches!(value, Value::Data { db_type: DbType::DATE, .. }) {
        let midnight = cast(value, &DbType::TIMESTAMP)?;
        return Ok(micros(&midnight).map_or(midnight, |us| stamp(zone.to_utc(us))));
    }
    Ok(match micros(&value) {
        Some(us) if is_wall(expr) => stamp(zone.to_utc(us)),
        _ => value,
    })
}

/// `value`, which `inner` gave, ready for the cast to `target`.
pub(crate) fn before_cast(value: Value, inner: &Expr, target: &DbType, zone: SessionZone) -> Result<Value, String> {
    match target {
        DbType::TIMESTAMP | DbType::DATE | DbType::TIME => Ok(to_wall(value, inner, zone)),
        DbType::DATETIME => to_instant(value, inner, zone),
        // Its time of day here, with the offset that makes it so.
        DbType::TIMETZ => match micros(&value) {
            Some(us) if !is_wall(inner) => {
                let shown = crate::core::value_codec::show_timestamptz_us(us);
                let of_day = shown.split_once(' ').map_or(shown.as_str(), |(_, t)| t).trim_end_matches(" BC");
                Ok(Value::Data { bytes: of_day.as_bytes().to_vec(), db_type: DbType::STRING })
            }
            _ => Ok(value),
        },
        _ => Ok(value),
    }
}

/// The two sides of a comparison, or a list of branches' common type: when
/// one is a `timestamptz`, a `timestamp` or a date beside it is the instant it
/// names here. Text beside a `timestamp` is read without its zone.
pub(crate) fn align(a: Value, a_expr: &Expr, b: Value, b_expr: &Expr, zone: SessionZone) -> Result<(Value, Value), String> {
    let instant = |v: &Value, e: &Expr| micros(v).is_some() && !is_wall(e);
    if instant(&a, a_expr) {
        return Ok((a, to_instant(b, b_expr, zone)?));
    }
    if instant(&b, b_expr) {
        return Ok((to_instant(a, a_expr, zone)?, b));
    }
    let text = |v: &Value| matches!(v, Value::Data { db_type: DbType::STRING, .. });
    if micros(&a).is_some() && text(&b) {
        return Ok((a, cast(b, &DbType::TIMESTAMP)?));
    }
    if micros(&b).is_some() && text(&a) {
        return Ok((cast(a, &DbType::TIMESTAMP)?, b));
    }
    Ok((a, b))
}

/// A branch of `whole` (`CASE`, `COALESCE`, `GREATEST`), as the instant it is
/// when the branches' common type is `timestamptz`.
pub(crate) fn branch(value: Value, of: &Expr, whole: &Expr, zone: SessionZone) -> Result<Value, String> {
    let dated = micros(&value).is_some() || matches!(value, Value::Data { db_type: DbType::DATE, .. });
    if !dated || is_wall(whole) || crate::core::rql::expr::static_type(whole) != DbType::DATETIME {
        return Ok(value);
    }
    to_instant(value, of, zone)
}

/// A `timestamptz` plus or minus an interval: the months and days are counted
/// on this zone's calendar, so a day that changes the clock has 23 or 25
/// hours, and the time part on the instant, as PostgreSQL's
/// `timestamptz_pl_interval`. `None` for any other arithmetic.
pub(crate) fn arith(
    a: &Value,
    a_expr: &Expr,
    op: ArithOp,
    b: &Value,
    b_expr: &Expr,
    zone: SessionZone,
) -> Result<Option<Value>, String> {
    let span = |v: &Value| match v {
        Value::Data { bytes, db_type: DbType::INTERVAL } => decode_interval(bytes),
        _ => None,
    };
    let (us, iv, sign) = match (op, micros(a), micros(b), span(a), span(b)) {
        (ArithOp::Add, Some(us), _, _, Some(iv)) if !is_wall(a_expr) => (us, iv, 1),
        (ArithOp::Sub, Some(us), _, _, Some(iv)) if !is_wall(a_expr) => (us, iv, -1),
        (ArithOp::Add, _, Some(us), Some(iv), _) if !is_wall(b_expr) => (us, iv, 1),
        // The difference of the two kinds: both as instants.
        (ArithOp::Sub, ..) => {
            let dated = |v: &Value| micros(v).is_some() || matches!(v, Value::Data { db_type: DbType::DATE, .. });
            if !dated(a) || !dated(b) || (micros(a).is_none() && micros(b).is_none()) {
                return Ok(None);
            }
            let (x, y) = align(a.clone(), a_expr, b.clone(), b_expr, zone)?;
            return crate::core::rql::expr::arith(&x, op, &y).map(Some);
        }
        _ => return Ok(None),
    };
    add_interval(us, Interval { months: sign * iv.months, days: sign * iv.days, micros: i64::from(sign) * iv.micros }, zone)
        .map(|us| Some(stamp(us)))
}

pub(crate) fn add_interval(us: i64, iv: Interval, zone: SessionZone) -> Result<i64, String> {
    let out_of_range = || "timestamp out of range".to_string();
    let days_moved = if iv.months == 0 && iv.days == 0 {
        us
    } else {
        zone.to_utc(shift_timestamp(zone.to_local(us), Interval { micros: 0, ..iv }).ok_or_else(out_of_range)?)
    };
    days_moved.checked_add(iv.micros).ok_or_else(out_of_range)
}

fn text(value: Option<&Value>) -> String {
    match value {
        Some(Value::Data { bytes, .. }) => String::from_utf8_lossy(bytes).trim().to_ascii_uppercase(),
        _ => String::new(),
    }
}

/// A function of an instant's wall clock, or of the instant a wall clock
/// names. `None` for a function to which the zone is nothing.
pub(crate) fn call(
    func: TextFunc,
    exprs: &[Expr],
    values: &[Value],
    row: &Row,
    zone: SessionZone,
) -> Result<Option<Value>, String> {
    let plain = |values: &[Value]| crate::core::rql::expr::call(func, values, row);
    let walls = |values: &[Value]| -> Vec<Value> { values.iter().zip(exprs).map(|(v, e)| to_wall(v.clone(), e, zone)).collect() };
    let from_wall = |v: Value| micros(&v).map_or(v.clone(), |us| stamp(zone.to_utc(us)));
    let instant = |i: usize| values.get(i).and_then(micros).filter(|_| !is_wall(&exprs[i]));
    match func {
        TextFunc::DateTrunc => {
            // A date is truncated as the `timestamptz` it is cast to.
            let date = matches!(values.get(1), Some(Value::Data { db_type: DbType::DATE, .. }));
            let Some(us) = instant(1) else {
                return if date { plain(values).map(|v| Some(from_wall(v))) } else { Ok(None) };
            };
            let truncated = plain(&walls(values))?;
            // Below a day the offset stays: an hour the clock repeats is
            // truncated to itself, not to the other one.
            let below_a_day = ["MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR"]
                .contains(&text(values.first()).trim_end_matches('S'));
            Ok(Some(match micros(&truncated) {
                Some(wall) if below_a_day => stamp(wall - i64::from(zone.east_at(us)) * 1_000_000),
                _ => from_wall(truncated),
            }))
        }
        TextFunc::ExtractField | TextFunc::DatePart => {
            let Some(us) = instant(1) else { return Ok(None) };
            let east = i128::from(zone.east_at(us));
            let of_zone = match text(values.first()).as_str() {
                "EPOCH" => return Ok(None),
                "TIMEZONE" => east,
                "TIMEZONE_HOUR" | "TIMEZONE_H" => east / 3600,
                "TIMEZONE_MINUTE" | "TIMEZONE_M" => east / 60 % 60,
                _ => return plain(&walls(values)).map(Some),
            };
            Ok(Some(if func == TextFunc::DatePart {
                Value::Data { bytes: (of_zone as f64).to_le_bytes().to_vec(), db_type: DbType::F64 }
            } else {
                crate::core::rql::expr::pgnum_as_decimal_value(crate::core::rql::pg_numeric::PgNum::int(of_zone))
            }))
        }
        // `age(at)` counts from midnight here.
        TextFunc::Pg(PgFunc::Age) => {
            let mut walls = walls(values);
            if walls.len() == 1 {
                let now = zone.to_local(crate::core::statement_clock::transaction_us());
                walls.insert(0, stamp(now - now.rem_euclid(86_400_000_000)));
            }
            plain(&walls).map(Some)
        }
        TextFunc::Pg(PgFunc::ToChar) if instant(0).is_some() => plain(&walls(values)).map(Some),
        TextFunc::Pg(PgFunc::ToTimestamp) if values.len() == 2 => plain(values).map(|v| Some(from_wall(v))),
        TextFunc::Pg(PgFunc::More(index)) => match crate::core::rql::pg_functions::more::name(index) {
            "MAKE_TIMESTAMPTZ" if values.len() == 6 => plain(values).map(|v| Some(from_wall(v))),
            "DATE_DIFF" => plain(&walls(values)).map(Some),
            "__RDB_DATE_SHIFT" if values.len() == 3 => {
                let at = to_instant(values[1].clone(), &exprs[1], zone)?;
                let zoned = plain(&[values[0].clone(), stamp(zone.to_local(micros(&at).unwrap_or(0))), values[2].clone()])?;
                // The time part belongs to the instant; days alone are the
                // usual use, and equal either way.
                Ok(Some(if micros(&at).is_some() { from_wall(zoned) } else { return Ok(None) }))
            }
            _ => Ok(None),
        },
        _ => Ok(None),
    }
}

/// `to_char`'s template with its zone patterns (`TZ`, `tz`, `TZH`, `TZM`,
/// `OF`) written out as quoted text for the value: the zone's name now and
/// its offset for a `timestamptz`; for a `timestamp`, which has none, no name
/// and `+00`. `None` when it has no such pattern.
pub(crate) fn zone_patterns(template: &str, value: &Value, expr: &Expr, zone: SessionZone) -> Option<String> {
    if !["TZ", "tz", "Tz", "tZ", "OF", "of"].iter().any(|p| template.contains(p)) {
        return None;
    }
    let at = micros(value).filter(|_| !is_wall(expr));
    let east = at.map_or(0, |us| zone.east_at(us));
    let offset = {
        let mut out = Vec::new();
        crate::core::session_zone::push_offset(east, &mut out);
        String::from_utf8(out).unwrap_or_default()
    };
    let mut out = String::with_capacity(template.len() + 8);
    let mut rest = template;
    let mut changed = false;
    while let Some(c) = rest.chars().next() {
        if c == '"' {
            // Quoted text is itself, a backslash keeping the next character.
            let mut end = rest.len();
            let mut escaped = false;
            for (i, c) in rest.char_indices().skip(1) {
                match c {
                    _ if escaped => escaped = false,
                    '\\' => escaped = true,
                    '"' => {
                        end = i + 1;
                        break;
                    }
                    _ => {}
                }
            }
            out.push_str(&rest[..end]);
            rest = &rest[end..];
            continue;
        }
        let is = |p: &str| rest.get(..p.len()).is_some_and(|t| t.eq_ignore_ascii_case(p));
        let (len, shown) = if is("TZH") {
            (3, offset[..offset.find(':').unwrap_or(offset.len())].to_string())
        } else if is("TZM") {
            (3, format!("{:02}", east.unsigned_abs() / 60 % 60))
        } else if is("TZ") {
            let name = at.map_or(String::new(), |us| zone.abbreviation_at(us));
            (2, if rest.starts_with("tz") { name.to_lowercase() } else { name })
        } else if is("OF") {
            (2, offset.clone())
        } else {
            out.push(c);
            rest = &rest[c.len_utf8()..];
            continue;
        };
        out.push('"');
        out.push_str(&shown);
        out.push('"');
        rest = &rest[len..];
        changed = true;
    }
    changed.then_some(out)
}
