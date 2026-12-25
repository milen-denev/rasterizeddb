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
use crate::core::session_zone::{SessionZone, is_infinite};

/// Whether a `DATETIME` that `expr` gave is a wall clock and not an instant:
/// a `timestamp`, or `CURRENT_DATE`, which is evaluated as its midnight.
pub(crate) fn is_wall(expr: &Expr) -> bool {
    match expr {
        Expr::Scalar(ScalarFunc::CurrentDate) => true,
        // An element of a `timestamp[]`, a bound of a `tsrange`.
        Expr::Call(TextFunc::Pg(PgFunc::ArraySubscript), args) => {
            matches!(args.get(1), Some(Expr::Literal { bytes, .. }) if bytes.len() == 1 && DbType::from_byte(bytes[0]) == DbType::TIMESTAMP)
        }
        Expr::Call(TextFunc::Pg(PgFunc::RangeLower | PgFunc::RangeUpper), args) => {
            args.first().is_some_and(|range| crate::core::rql::expr::static_type(range) == DbType::TSRANGE)
        }
        _ => yields_timestamp(expr),
    }
}

/// A timestamp the parser read out of a quoted literal, as the value beside
/// it reads one: a wall clock beside a `timestamp`, an instant beside a
/// `timestamptz`. So it is never moved.
fn is_read_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal { db_type: DbType::DATETIME, .. })
}

fn micros(value: &Value) -> Option<i64> {
    match value {
        Value::Data { bytes, db_type: DbType::DATETIME | DbType::TIMESTAMP } => {
            bytes.as_slice().try_into().ok().map(i64::from_le_bytes)
        }
        _ => None,
    }
}

/// Whether the timestamp `value`, which `expr` gave, is a wall clock. A value
/// tagged `TIMESTAMP` says so itself.
fn wall_value(value: &Value, expr: &Expr) -> bool {
    matches!(value, Value::Data { db_type: DbType::TIMESTAMP, .. }) || is_wall(expr)
}

fn stamp(us: i64) -> Value {
    Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::DATETIME }
}

/// An instant's wall clock; any other value as it is.
fn to_wall(value: Value, expr: &Expr, zone: SessionZone) -> Value {
    match micros(&value) {
        Some(us) if !wall_value(&value, expr) => stamp(zone.to_local(us)),
        Some(us) => stamp(us),
        None => value,
    }
}

/// A `timestamp`'s or a date's instant; any other value as it is.
fn to_instant(value: Value, expr: &Expr, zone: SessionZone) -> Result<Value, String> {
    if matches!(value, Value::Data { db_type: DbType::DATE, .. }) {
        let midnight = cast(value, &DbType::TIMESTAMP)?;
        return Ok(micros(&midnight).map_or(midnight, |us| stamp(zone.to_utc(us))));
    }
    Ok(match micros(&value) {
        Some(us) if wall_value(&value, expr) => stamp(zone.to_utc(us)),
        Some(us) => stamp(us),
        None => value,
    })
}

/// `value`, which `expr` gave, as a column of type `target` is assigned it:
/// what its cast would make of a timestamp of the other kind. Any value a
/// UTC session has is itself.
pub(crate) fn assigned(value: Value, expr: &Expr, target: &DbType) -> Result<Value, String> {
    let zone = crate::core::session_zone::current();
    let dated = micros(&value).is_some() || matches!(value, Value::Data { db_type: DbType::DATE, .. });
    if zone.is_utc() || !dated || is_read_literal(expr) {
        return Ok(value);
    }
    if matches!(value, Value::Data { db_type: DbType::DATE, .. }) {
        return if *target == DbType::DATETIME { to_instant(value, expr, zone) } else { Ok(value) };
    }
    let moved = before_cast(value, expr, target, zone)?;
    // Into a date or a time it is that part of the wall clock.
    if matches!(target, DbType::DATE | DbType::TIME) { cast(moved, target) } else { Ok(moved) }
}

/// The constant `value`, which `expr` gave, kept without it: a `timestamp` is
/// tagged one where the zone tells it from a `timestamptz`.
pub(crate) fn kept(value: Value, expr: &Expr) -> Value {
    match micros(&value) {
        Some(us) if !crate::core::session_zone::current().is_utc() && yields_timestamp(expr) => {
            Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::TIMESTAMP }
        }
        _ => value,
    }
}

/// One element of a `source[]` as an element of a `target[]`, the two being
/// timestamps, dates or text.
pub(crate) fn element_as(value: Value, source: &DbType, target: &DbType, zone: SessionZone) -> Result<Value, String> {
    let Some(us) = micros(&value) else { return cast(value, target) };
    let wall = *source == DbType::TIMESTAMP;
    let tagged = |us: i64, db_type: DbType| Value::Data { bytes: us.to_le_bytes().to_vec(), db_type };
    Ok(match target {
        DbType::DATETIME => tagged(if wall { zone.to_utc(us) } else { us }, DbType::DATETIME),
        DbType::TIMESTAMP => tagged(if wall { us } else { zone.to_local(us) }, DbType::TIMESTAMP),
        DbType::STRING => written(us, wall),
        DbType::DATE | DbType::TIME => cast(stamp(if wall { us } else { zone.to_local(us) }), target)?,
        _ => return cast(stamp(us), target),
    })
}

/// A timestamp's text as PostgreSQL prints its kind.
fn written(us: i64, wall: bool) -> Value {
    use crate::core::value_codec::{format_timestamp_us, show_timestamptz_us};
    let text = if wall { format_timestamp_us(us) } else { show_timestamptz_us(us) };
    Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING }
}

/// An instant as text that says it is one wherever it is read: the session's
/// wall clock, a `T`, and the offset to the second. No client writes one so,
/// which is how [`is_marked_instant`] knows it: a `timestamp` beside a quoted
/// literal drops an offset, but takes a `timestamptz` as the instant it is.
pub(crate) fn instant_text(us: i64) -> String {
    // An infinity has no offset.
    if is_infinite(us) {
        return crate::core::value_codec::format_timestamp_us(us);
    }
    let zone = crate::core::session_zone::current();
    let east = zone.east_at(us);
    let shown = crate::core::value_codec::format_timestamp_us(us.saturating_add(i64::from(east) * 1_000_000));
    let (shown, era) = match shown.strip_suffix(" BC") {
        Some(shown) => (shown, " BC"),
        None => (shown.as_str(), ""),
    };
    let abs = east.unsigned_abs();
    format!(
        "{}{}{:02}:{:02}:{:02}{era}",
        shown.replacen(' ', "T", 1),
        if east < 0 { '-' } else { '+' },
        abs / 3600,
        abs / 60 % 60,
        abs % 60
    )
}

/// Whether `text` (no quotes) is one [`instant_text`] wrote.
pub(crate) fn is_marked_instant(text: &str) -> bool {
    let text = text.strip_suffix(" BC").unwrap_or(text);
    let bytes = text.as_bytes();
    let Some(at) = bytes.len().checked_sub(9) else { return false };
    let digits = |i: usize| bytes[at + i].is_ascii_digit() && bytes[at + i + 1].is_ascii_digit();
    matches!(bytes[at], b'+' | b'-')
        && digits(1)
        && bytes[at + 3] == b':'
        && digits(4)
        && bytes[at + 6] == b':'
        && digits(7)
        && bytes[..at].contains(&b'T')
        && bytes[..at].first().is_some_and(u8::is_ascii_digit)
}

/// `value`, which `inner` gave, ready for the cast to `target`.
pub(crate) fn before_cast(value: Value, inner: &Expr, target: &DbType, zone: SessionZone) -> Result<Value, String> {
    match target {
        DbType::TIMESTAMP | DbType::DATE | DbType::TIME => Ok(to_wall(value, inner, zone)),
        DbType::DATETIME => to_instant(value, inner, zone),
        // Its time of day here, with the offset that makes it so.
        DbType::TIMETZ => match micros(&value) {
            Some(us) if !wall_value(&value, inner) => {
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
    if is_read_literal(a_expr) || is_read_literal(b_expr) {
        return Ok((a, b));
    }
    let instant = |v: &Value, e: &Expr| micros(v).is_some() && !wall_value(v, e);
    if instant(&a, a_expr) {
        return Ok((a, to_instant(b, b_expr, zone)?));
    }
    if instant(&b, b_expr) {
        return Ok((to_instant(a, a_expr, zone)?, b));
    }
    let text = |v: &Value| matches!(v, Value::Data { db_type: DbType::STRING, .. });
    let plain = |v: Value| micros(&v).map_or(v, stamp);
    let (a, b) = (plain(a), plain(b));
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
    if !dated || is_read_literal(of) || is_wall(whole) || crate::core::rql::expr::static_type(whole) != DbType::DATETIME {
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
        (ArithOp::Add, Some(us), _, _, Some(iv)) if !wall_value(a, a_expr) => (us, iv, 1),
        (ArithOp::Sub, Some(us), _, _, Some(iv)) if !wall_value(a, a_expr) => (us, iv, -1),
        (ArithOp::Add, _, Some(us), Some(iv), _) if !wall_value(b, b_expr) => (us, iv, 1),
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
    let iv = if sign < 0 { iv.negated().ok_or("interval out of range")? } else { iv };
    add_interval(us, iv, zone)
        .map(|us| Some(stamp(us)))
}

pub(crate) fn add_interval(us: i64, iv: Interval, zone: SessionZone) -> Result<i64, String> {
    let out_of_range = || "timestamp out of range".to_string();
    // An infinity is no time of a clock.
    if is_infinite(us) || iv.infinity().is_some() {
        return shift_timestamp(us, iv).ok_or_else(out_of_range);
    }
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

/// `EXTRACT(field FROM value)` exactly: `expr::date_field_value` of the wall
/// clock here, `TIMEZONE` and its parts being this zone's.
pub(crate) fn field(
    field: &str,
    value: Value,
    of: &Expr,
    zone: SessionZone,
) -> Result<Option<crate::core::rql::pg_numeric::PgNum>, String> {
    use crate::core::rql::expr::date_field_value;
    let Some(us) = micros(&value).filter(|_| !wall_value(&value, of)) else {
        return date_field_value(field, &micros(&value).map_or(value, stamp));
    };
    let east = i128::from(zone.east_at(us));
    let of_zone = match field {
        "EPOCH" => return date_field_value(field, &stamp(us)),
        "TIMEZONE" => east,
        "TIMEZONE_HOUR" => east / 3600,
        "TIMEZONE_MINUTE" => east / 60 % 60,
        _ => return date_field_value(field, &stamp(zone.to_local(us))),
    };
    Ok(Some(crate::core::rql::pg_numeric::PgNum::int(of_zone)))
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
    // (An infinity has no wall clock: it is the plain function's to answer.)
    let instant = |i: usize| values.get(i).and_then(micros).filter(|us| !is_infinite(*us) && !wall_value(&values[i], &exprs[i]));
    // Each timestamp in a text, an array or a range as its own kind: a wall
    // clock says it is one, so that it is written without an offset.
    let kinds = |values: &[Value]| -> Vec<Value> {
        values
            .iter()
            .zip(exprs)
            .map(|(v, e)| match micros(v) {
                Some(us) if wall_value(v, e) => Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::TIMESTAMP },
                _ => v.clone(),
            })
            .collect()
    };
    let shown = |i: usize| micros(&values[i]).map_or_else(|| values[i].clone(), |us| written(us, wall_value(&values[i], &exprs[i])));
    // As a JSON document: `"2026-07-01T13:00:00+03:00"`.
    let document = |i: usize| match micros(&values[i]) {
        None => values[i].clone(),
        Some(us) => {
            let wall = wall_value(&values[i], &exprs[i]);
            let text = if wall { crate::core::value_codec::format_timestamp_us(us) } else { crate::core::value_codec::show_timestamptz_us(us) };
            let text = if wall { text.replacen(' ', "T", 1) } else { crate::core::rql::aggregate::json_timestamptz(&text) };
            Value::Data { bytes: format!("\"{text}\"").into_bytes(), db_type: DbType::JSONTEXT }
        }
    };
    let any_stamp = values.iter().any(|v| micros(v).is_some());
    let any_instant = (0..values.len()).any(|i| instant(i).is_some());
    match func {
        TextFunc::Pg(PgFunc::ToJson | PgFunc::ToJsonText | PgFunc::JsonBuildArray | PgFunc::JsonBuildArrayText) if any_stamp => {
            plain(&(0..values.len()).map(document).collect::<Vec<_>>()).map(Some)
        }
        TextFunc::Pg(PgFunc::JsonBuildObject | PgFunc::JsonBuildObjectText) if any_stamp => {
            // A key is text.
            plain(&(0..values.len()).map(|i| if i % 2 == 0 { shown(i) } else { document(i) }).collect::<Vec<_>>()).map(Some)
        }
        TextFunc::Pg(PgFunc::QuoteLiteral) if any_stamp => {
            plain(&(0..values.len()).map(shown).collect::<Vec<_>>()).map(Some)
        }
        TextFunc::Pg(PgFunc::ArrayCtor) if any_instant => {
            let instants = values.iter().zip(exprs).map(|(v, e)| to_instant(v.clone(), e, zone)).collect::<Result<Vec<_>, _>>()?;
            plain(&instants).map(Some)
        }
        TextFunc::Pg(
            PgFunc::ArrayCtor
            | PgFunc::ArrayAppend
            | PgFunc::ArrayPrepend
            | PgFunc::ArrayPosition
            | PgFunc::ArrayRemove
            | PgFunc::ArrayReplace
            | PgFunc::ArrayFill,
        ) if any_stamp => plain(&kinds(values)).map(Some),
        TextFunc::Pg(PgFunc::TsRange) if any_stamp => plain(&kinds(values)).map(Some),
        TextFunc::Pg(PgFunc::TstzRange) => {
            let instants = values.iter().zip(exprs).map(|(v, e)| to_instant(v.clone(), e, zone)).collect::<Result<Vec<_>, _>>()?;
            plain(&instants).map(Some)
        }
        // `at = ANY(array)`: the elements and the value as one kind.
        TextFunc::Pg(PgFunc::QuantifiedCmp) => {
            use crate::core::value_codec::{array_element_type, hold_array_elements};
            let [left, Value::Data { bytes: array, .. }, ..] = values else { return Ok(None) };
            let element = array_element_type(array);
            let day = matches!(left, Value::Data { db_type: DbType::DATE, .. });
            if micros(left).is_none() && !(day && element == Some(DbType::DATETIME)) {
                return Ok(None);
            }
            let wall = day || wall_value(left, &exprs[0]);
            let wanted = match element {
                Some(DbType::DATETIME) => DbType::DATETIME,
                Some(DbType::TIMESTAMP | DbType::DATE) | None if wall => DbType::TIMESTAMP,
                Some(DbType::TIMESTAMP | DbType::DATE) | None => DbType::DATETIME,
                Some(_) => return Ok(None),
            };
            let mut values = values.to_vec();
            if let Some(held) = hold_array_elements(array, &wanted)? {
                values[1] = Value::Data { bytes: held, db_type: DbType::ARRAY };
            }
            values[0] = if wanted == DbType::DATETIME {
                to_instant(values[0].clone(), &exprs[0], zone)?
            } else {
                micros(&values[0]).map_or_else(|| values[0].clone(), stamp)
            };
            plain(&values).map(Some)
        }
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
            // Beside an instant a wall clock is first the instant it names,
            // which moves one the clock skips.
            let instants = if values.len() == 2 && any_instant {
                values.iter().zip(exprs).map(|(v, e)| to_instant(v.clone(), e, zone)).collect::<Result<Vec<_>, _>>()?
            } else {
                Vec::new()
            };
            let mut walls = match instants.as_slice() {
                [] => walls(values),
                moved => moved.iter().map(|v| micros(v).map_or_else(|| v.clone(), |us| stamp(zone.to_local(us)))).collect(),
            };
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
            "DATE_DIFF" | "__RDB_JULIAN" => plain(&walls(values)).map(Some),
            "QUOTE_NULLABLE" if any_stamp => plain(&(0..values.len()).map(shown).collect::<Vec<_>>()).map(Some),
            "JSON_SCALAR" | "__RDB_RECORD_JSON" if any_stamp => {
                plain(&(0..values.len()).map(document).collect::<Vec<_>>()).map(Some)
            }
            // The origin is of the value's kind, and its text read as that.
            "DATE_BIN" if values.len() == 3 && any_stamp => {
                let mut values = values.to_vec();
                let text = matches!(values[2], Value::Data { db_type: DbType::STRING, .. });
                let day = matches!(values[2], Value::Data { db_type: DbType::DATE, .. });
                if instant(1).is_some() || instant(2).is_some() {
                    values[1] = to_instant(values[1].clone(), &exprs[1], zone)?;
                    values[2] = if text { cast(values[2].clone(), &DbType::DATETIME)? } else { to_instant(values[2].clone(), &exprs[2], zone)? };
                } else if text || day {
                    values[2] = cast(values[2].clone(), &DbType::TIMESTAMP)?;
                }
                plain(&values).map(Some)
            }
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
    let at = micros(value).filter(|_| !wall_value(value, expr));
    let east = at.map_or(0, |us| zone.east_at(us));
    let offset = {
        let mut out = Vec::new();
        // To the minute, as `to_char` has it.
        crate::core::session_zone::push_offset(east / 60 * 60, &mut out);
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
