//! The session's `TimeZone`: which wall clock a `timestamptz` is read and
//! shown by.
//!
//! A `timestamptz` is stored as an instant (microseconds since the epoch in
//! UTC), whatever the setting. The setting decides three things, as in
//! PostgreSQL: the offset of a text that names none, the wall clock a value is
//! printed in, and the wall clock behind `::date`, `date_trunc`, `extract` and
//! the casts between `timestamp` and `timestamptz`.
//!
//! The zone goes with the statement's clock (`statement_clock`), so a spawned
//! worker has it. Outside a statement it is UTC: files, replication and
//! background work never depend on a session.

use std::collections::HashMap;
use std::sync::Mutex;

/// A zone, small enough to go with every statement's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SessionZone {
    #[default]
    Utc,
    /// Seconds east of UTC.
    Fixed(i32),
    Named(NamedZone),
}

/// A tz database zone, interned: one address per name.
#[derive(Debug, Clone, Copy)]
pub struct NamedZone(&'static jiff::tz::TimeZone);

impl PartialEq for NamedZone {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
    }
}

impl Eq for NamedZone {}

impl std::hash::Hash for NamedZone {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.0, state);
    }
}

/// The zone and the name `SHOW TimeZone` gives it. The interned zones are as
/// many as the tz database has names: a name it does not have adds nothing.
fn named(name: &str) -> Option<(SessionZone, String)> {
    static ZONES: Mutex<Option<HashMap<String, &'static jiff::tz::TimeZone>>> = Mutex::new(None);
    let tz = jiff::tz::TimeZone::get(name).ok()?;
    let canonical = tz.iana_name()?.to_string();
    let mut zones = ZONES.lock().unwrap_or_else(|e| e.into_inner());
    let kept = *zones
        .get_or_insert_with(HashMap::new)
        .entry(canonical.clone())
        .or_insert_with(|| Box::leak(Box::new(tz)));
    Some((SessionZone::Named(NamedZone(kept)), canonical))
}

/// The refusal of a `TimeZone` nobody knows, 22023 in PostgreSQL's words.
fn refused(value: &str) -> String {
    format!("invalid value for parameter \"TimeZone\": \"{value}\"")
}

/// An offset as PostgreSQL names it: `<+03>-03`, the POSIX spelling, whose
/// second sign counts west.
fn offset_name(east: i32) -> String {
    let abs = east.unsigned_abs();
    let (h, m, s) = (abs / 3600, abs / 60 % 60, abs % 60);
    let mut digits = format!("{h:02}");
    if m != 0 || s != 0 {
        digits.push_str(&format!(":{m:02}"));
    }
    if s != 0 {
        digits.push_str(&format!(":{s:02}"));
    }
    let (sign, posix) = if east < 0 { ('-', '+') } else { ('+', '-') };
    format!("<{sign}{digits}>{posix}{digits}")
}

/// A `TimeZone` given as seconds east of UTC (`SET TIME ZONE INTERVAL '3'`).
pub fn from_offset(east: i64) -> Result<(SessionZone, String), String> {
    let within = i32::try_from(east).ok().filter(|e| e.abs() <= 167 * 3600);
    let east = within.ok_or_else(|| refused(&east.to_string()))?;
    Ok((if east == 0 { SessionZone::Utc } else { SessionZone::Fixed(east) }, offset_name(east)))
}

/// The value of a `SET TimeZone`, as PostgreSQL's `check_timezone` reads it: a
/// number is hours *east* of UTC (`3`, `-3.5`); `UTC+3` or `+03:00` is POSIX,
/// whose `+` is *west*; anything else is a tz database name, in any case. A
/// name of letters only is a zone here (`CET` with its summer time), where
/// `AT TIME ZONE` reads an abbreviation.
pub fn parse(value: &str) -> Result<(SessionZone, String), String> {
    let name = value.trim();
    if let Ok(hours) = name.parse::<f64>()
        && name.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.'))
    {
        if !(hours.abs() <= 167.0) {
            return Err(refused(value));
        }
        return from_offset((hours * 3600.0) as i64);
    }
    let upper = name.to_ascii_uppercase();
    match upper.as_str() {
        "UTC" | "GMT" | "UCT" => return Ok((SessionZone::Utc, upper)),
        "ETC/UTC" => return Ok((SessionZone::Utc, "Etc/UTC".to_string())),
        _ => {}
    }
    if let Some(found) = named(name) {
        return Ok(found);
    }
    let letters = upper.bytes().take_while(|b| b.is_ascii_alphabetic()).count();
    if let Some(west) = posix_west(&upper[letters..]) {
        let zone = if west == 0 { SessionZone::Utc } else { SessionZone::Fixed(-west) };
        return Ok((zone, name.to_string()));
    }
    // PostgreSQL's own spelling of an offset, which `SHOW` gives back:
    // `<+03>-03`.
    if let Some((_, rest)) = upper.strip_prefix('<').and_then(|r| r.split_once('>'))
        && let Some(west) = posix_west(rest)
    {
        return from_offset(-i64::from(west));
    }
    Err(refused(value))
}

/// The value of `SET [SESSION | LOCAL] {TIME ZONE v | TimeZone {TO | =} v}` or
/// of its `RESET`, `stmt` being known to set the zone: `None` for the
/// session's default (`DEFAULT`, `LOCAL`, a `RESET`), else the zone and the
/// name it is shown by.
pub fn read_set(stmt: &str) -> Result<Option<(SessionZone, String)>, String> {
    let s = stmt.trim().trim_end_matches(';').trim_end();
    let upper = s.to_ascii_uppercase();
    if upper.starts_with("RESET") {
        return Ok(None);
    }
    let value = match upper.find("TIMEZONE") {
        Some(at) => {
            let rest = s[at + "TIMEZONE".len()..].trim_start_matches('"').trim_start();
            match rest.strip_prefix('=') {
                Some(v) => v,
                None => rest.get(..2).filter(|w| w.eq_ignore_ascii_case("TO")).map_or("", |_| &rest[2..]),
            }
        }
        // `TIME ZONE`, with any space between.
        None => upper.find("ZONE").map_or("", |at| &s[at + "ZONE".len()..]),
    }
    .trim();
    let syntax = || format!("syntax error in the time zone of \"{s}\"");
    if value.is_empty() {
        return Err(syntax());
    }
    if value.eq_ignore_ascii_case("DEFAULT") || value.eq_ignore_ascii_case("LOCAL") {
        return Ok(None);
    }
    if value.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("INTERVAL")) {
        let rest = value[8..].trim_start();
        // `INTERVAL(0) '…'`: whole seconds, which every offset is.
        let rest = rest.strip_prefix('(').and_then(|r| r.split_once(')')).map_or(rest, |(_, r)| r.trim_start());
        let (text, unit) = rest.strip_prefix('\'').and_then(|r| r.split_once('\'')).ok_or_else(syntax)?;
        let unit = unit.trim().to_ascii_uppercase();
        // `INTERVAL '+05:30' HOUR TO MINUTE`, and a bare number, which is of
        // the last unit named, or of seconds.
        let of_unit = match unit.split_whitespace().collect::<Vec<_>>().as_slice() {
            [] => 1,
            ["HOUR"] => 3600,
            ["HOUR", "TO", "MINUTE"] => 60,
            _ => return Err("syntax error: a time zone's interval is HOUR or HOUR TO MINUTE".to_string()),
        };
        let east = match text.trim().parse::<i64>().ok() {
            Some(n) => n.checked_mul(of_unit).ok_or_else(syntax)?,
            None => {
                let iv = crate::core::pg_types::parse_interval(text.trim()).ok_or_else(|| refused(text))?;
                if iv.months != 0 || iv.days != 0 {
                    return Err(format!("{}: an interval of months or days", refused(text)));
                }
                iv.micros.div_euclid(1_000_000)
            }
        };
        return from_offset(east).map(Some);
    }
    let unquoted = match value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
        Some(inner) => inner.replace("''", "'"),
        None => match value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
            Some(inner) => inner.to_string(),
            // `- 3` is the number -3.
            None if value.starts_with(['-', '+']) && !value[1..].trim_start().contains(char::is_whitespace) => {
                format!("{}{}", &value[..1], value[1..].trim_start())
            }
            None if value.contains(char::is_whitespace) => return Err(syntax()),
            None => value.to_string(),
        },
    };
    parse(&unquoted).map(Some)
}

/// `[+-]hh[:mm[:ss]]` as seconds west of UTC.
fn posix_west(text: &str) -> Option<i32> {
    let (sign, body) = match text.as_bytes().first()? {
        b'+' => (1, &text[1..]),
        b'-' => (-1, &text[1..]),
        b if b.is_ascii_digit() => (1, text),
        _ => return None,
    };
    let mut parts = body.split(':');
    let mut field = |max: i32| match parts.next() {
        None => Some(0),
        Some(p) if (1..=3).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()) => p.parse().ok().filter(|n| *n <= max),
        Some(_) => None,
    };
    let west = field(167)? * 3600 + field(59)? * 60 + field(59)?;
    parts.next().is_none().then_some(sign * west)
}

tokio::task_local! {
    /// The connection's zone, for what a session does between its
    /// statements: reading bind parameters, writing a portal's rows.
    static SESSION: std::cell::Cell<SessionZone>;
}

/// The running statement's zone, or the connection's between statements; UTC
/// outside a session.
#[inline]
pub fn current() -> SessionZone {
    match crate::core::statement_clock::current() {
        Some(clock) => clock.zone,
        None => SESSION.try_with(|zone| zone.get()).unwrap_or_default(),
    }
}

/// Runs a connection, whose zone [`set_session`] then sets.
pub fn connection<F: std::future::Future>(f: F) -> impl std::future::Future<Output = F::Output> {
    SESSION.scope(std::cell::Cell::new(SessionZone::Utc), f)
}

/// The connection's zone from here on. Nothing outside [`connection`].
pub fn set_session(zone: SessionZone) {
    let _ = SESSION.try_with(|kept| kept.set(zone));
}

/// `f` under UTC, whatever the session: for a value that is kept and has to
/// be the same in every session (an index's expression, a generated column).
pub fn in_utc<R>(f: impl FnOnce() -> R) -> R {
    in_zone(SessionZone::Utc, f)
}

/// `f` under `zone`, whatever the session.
pub fn in_zone<R>(zone: SessionZone, f: impl FnOnce() -> R) -> R {
    if current() == zone {
        return f();
    }
    let clock = crate::core::statement_clock::current().map(|c| crate::core::statement_clock::StatementClock { zone, ..c });
    SESSION.sync_scope(std::cell::Cell::new(zone), || crate::core::statement_clock::on_thread(clock, f))
}

const MARK: &str = " /*rdb:zone=";
const FRONT_END_MARK: &str = " /*rdb:front_end=on*/";
const NO_FRONT_END_MARK: &str = " /*rdb:front_end=off*/";

/// A statement's text as a peer is sent it: with what it was read by after
/// it, a MySQL or SQL Server client's session first
/// (`statement_clock::front_end`), then the zone it ran in, each when it is
/// not the usual. The peer runs the text again: a timestamp without an offset
/// would be another instant there, and what those servers take would be
/// refused. Comments, which a peer of an older release passes over.
///
/// A client's own text may end like a mark. Both are written then, whatever
/// they say, and the peer takes those off and no more.
pub fn marked(sql: &str) -> std::borrow::Cow<'_, str> {
    let (zone, front_end) = (current(), crate::core::statement_clock::front_end());
    let text = sql.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    let alike = text.ends_with("*/") && text.contains("/*rdb:");
    if zone.is_utc() && !front_end && !alike {
        return std::borrow::Cow::Borrowed(sql);
    }
    let mut out = String::with_capacity(text.len() + 64);
    out.push_str(text);
    if front_end {
        out.push_str(FRONT_END_MARK);
    } else if alike {
        out.push_str(NO_FRONT_END_MARK);
    }
    if !zone.is_utc() || alike {
        out.push_str(MARK);
        out.push_str(&zone.name());
        out.push_str("*/");
    }
    std::borrow::Cow::Owned(out)
}

/// What [`marked`] made, taken apart: the statement, its zone, and whether
/// a MySQL or SQL Server client's session ran it.
pub fn unmarked(text: &str) -> (&str, SessionZone, bool) {
    let (text, zone) = text
        .strip_suffix("*/")
        .and_then(|t| t.rsplit_once(MARK))
        .and_then(|(sql, name)| Some((sql, parse(name).ok()?.0)))
        .unwrap_or((text, SessionZone::Utc));
    match text.strip_suffix(FRONT_END_MARK) {
        Some(sql) => (sql, zone, true),
        None => (text.strip_suffix(NO_FRONT_END_MARK).unwrap_or(text), zone, false),
    }
}

/// [`unmarked`], with the clock to read and run the statement under; `None`
/// for one of a PostgreSQL client in UTC, which needs none.
pub(crate) fn to_run_again(text: &str) -> (&str, Option<crate::core::statement_clock::StatementClock>) {
    use crate::core::statement_clock::StatementClock;
    let (sql, zone, front_end) = unmarked(text);
    let clock = (front_end || !zone.is_utc()).then(|| StatementClock { zone, front_end, ..StatementClock::starting(None) });
    (sql, clock)
}

/// Whether the microseconds are PostgreSQL's `infinity` or `-infinity`, the
/// ends of the range: such a time is in no zone, and is never moved.
#[inline]
pub(crate) fn is_infinite(us: i64) -> bool {
    us == i64::MAX || us == i64::MIN
}

impl SessionZone {
    /// The name `SHOW TimeZone` gives a zone no `SET` has spelled.
    pub fn name(self) -> String {
        match self {
            SessionZone::Utc => "UTC".to_string(),
            SessionZone::Fixed(east) => offset_name(east),
            SessionZone::Named(tz) => tz.0.iana_name().unwrap_or("UTC").to_string(),
        }
    }

    #[inline]
    pub fn is_utc(self) -> bool {
        self == SessionZone::Utc
    }

    /// Seconds east of UTC at the instant `us`. An instant outside the years
    /// the tz database code covers takes the offset at its nearest edge.
    pub fn east_at(self, us: i64) -> i32 {
        match self {
            SessionZone::Utc => 0,
            SessionZone::Fixed(east) => east,
            SessionZone::Named(tz) => tz.0.to_offset(instant(us)).seconds(),
        }
    }

    /// The wall clock at the instant `us`, as a `timestamp`.
    #[inline]
    pub fn to_local(self, us: i64) -> i64 {
        if self.is_utc() || is_infinite(us) { us } else { us.saturating_add(i64::from(self.east_at(us)) * 1_000_000) }
    }

    /// The instant at which the wall clock shows `wall`. A time a change of
    /// offset skipped or repeated is the later instant, as PostgreSQL's
    /// `DetermineTimeZoneOffset` has it.
    pub fn to_utc(self, wall: i64) -> i64 {
        if is_infinite(wall) {
            return wall;
        }
        let east = match self {
            SessionZone::Utc => return wall,
            SessionZone::Fixed(east) => east,
            SessionZone::Named(tz) => {
                let at = jiff::tz::Offset::UTC.to_datetime(instant(wall));
                match tz.0.to_ambiguous_timestamp(at).disambiguate(jiff::tz::Disambiguation::Later) {
                    Ok(t) => return t.as_microsecond().saturating_add(wall - instant(wall).as_microsecond()),
                    Err(_) => self.east_at(wall),
                }
            }
        };
        wall.saturating_sub(i64::from(east) * 1_000_000)
    }

    /// The least and the greatest wall clock [`Self::to_utc`] can give `us`
    /// for, as bounds: a wall clock whose instant is at or after `us` is not
    /// before the first, one whose instant is at or before `us` not after the
    /// second. They differ only near a change of offset, where the wall
    /// clocks and their instants do not run in the same order.
    pub fn walls_of(self, us: i64) -> (i64, i64) {
        // More than a change can skip: no wall clock farther off is moved
        // past `us`.
        const AROUND: i64 = 3 * 86_400_000_000;
        if self.is_utc() || is_infinite(us) {
            return (us, us);
        }
        let first = self.east_at(us.saturating_sub(AROUND));
        let (mut least, mut greatest) = (first, first);
        if let SessionZone::Named(tz) = self {
            let end = instant(us.saturating_add(AROUND));
            for change in tz.0.following(instant(us.saturating_sub(AROUND))).take_while(|c| c.timestamp() <= end) {
                least = least.min(change.offset().seconds());
                greatest = greatest.max(change.offset().seconds());
            }
        }
        let wall = |east: i32| us.saturating_add(i64::from(east) * 1_000_000);
        (wall(least), wall(greatest))
    }

    /// What `to_char`'s `TZ` prints at `us`: `EEST`, or an offset's digits.
    pub fn abbreviation_at(self, us: i64) -> String {
        match self {
            SessionZone::Utc => "UTC".to_string(),
            SessionZone::Fixed(east) => {
                let mut out = Vec::new();
                push_offset(east, &mut out);
                String::from_utf8(out).expect("an offset renders as ASCII")
            }
            SessionZone::Named(tz) => tz.0.to_offset_info(instant(us)).abbreviation().to_string(),
        }
    }
}

fn instant(us: i64) -> jiff::Timestamp {
    // A day inside the library's range, so that a wall clock of it is too.
    const DAY: i64 = 86_400_000_000;
    let (min, max) = (jiff::Timestamp::MIN.as_microsecond() + 2 * DAY, jiff::Timestamp::MAX.as_microsecond() - 2 * DAY);
    jiff::Timestamp::from_microsecond(us.clamp(min, max)).expect("clamped to the range")
}

/// `+02`, `+05:30`, `-00:44:30`: an offset as a `timestamptz` ends with.
pub fn push_offset(east: i32, out: &mut Vec<u8>) {
    let abs = east.unsigned_abs();
    let mut two = |lead: u8, n: u32| {
        out.push(lead);
        if n >= 100 {
            out.push(b'0' + (n / 100) as u8);
        }
        out.push(b'0' + (n / 10 % 10) as u8);
        out.push(b'0' + (n % 10) as u8);
    };
    two(if east < 0 { b'-' } else { b'+' }, abs / 3600);
    let (m, s) = (abs / 60 % 60, abs % 60);
    if m != 0 || s != 0 {
        two(b':', m);
    }
    if s != 0 {
        two(b':', s);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::value_codec::{format_timestamp_us, parse_timestamp_local_us};

    fn wall(text: &str) -> i64 {
        parse_timestamp_local_us(text).unwrap()
    }

    #[test]
    fn a_named_zone_has_its_summer_time() {
        let (sofia, name) = parse("europe/sofia").unwrap();
        assert_eq!(name, "Europe/Sofia");
        assert_eq!(format_timestamp_us(sofia.to_local(wall("2026-07-01 12:00:00"))), "2026-07-01 15:00:00");
        assert_eq!(format_timestamp_us(sofia.to_local(wall("2026-01-01 12:00:00"))), "2026-01-01 14:00:00");
        assert_eq!(sofia.abbreviation_at(wall("2026-07-01")), "EEST");
        for t in ["2026-07-01 15:00:00", "2026-01-01 00:00:00.123456", "1890-05-05 01:02:03"] {
            assert_eq!(sofia.to_local(sofia.to_utc(wall(t))), wall(t), "{t}");
        }
        assert_eq!(parse("Europe/Sofia").unwrap().0, sofia);
    }

    #[test]
    fn a_skipped_or_repeated_time_is_the_later_instant() {
        let ny = parse("America/New_York").unwrap().0;
        assert_eq!(ny.to_utc(wall("2024-03-10 02:30")), wall("2024-03-10 07:30"));
        assert_eq!(ny.to_utc(wall("2024-11-03 01:30")), wall("2024-11-03 06:30"));
    }

    #[test]
    fn the_walls_of_an_instant_bound_every_wall_clock_on_its_side() {
        const STEP: i64 = 30 * 60_000_000;
        // Apia skipped a whole day; Lord Howe moves by half an hour.
        for (name, change) in [
            ("Europe/Sofia", "2026-03-29 01:00"),
            ("Europe/Sofia", "2026-10-25 01:00"),
            ("America/New_York", "2024-03-10 07:00"),
            ("America/New_York", "2024-11-03 06:00"),
            ("Pacific/Apia", "2011-12-30 10:00"),
            ("Australia/Lord_Howe", "2026-04-04 15:00"),
            ("5.5", "2026-04-04 15:00"),
        ] {
            let zone = parse(name).unwrap().0;
            let change = wall(change);
            let walls: Vec<(i64, i64)> = (-240..=240).map(|i| change + i * STEP).map(|w| (w, zone.to_utc(w))).collect();
            for us in (-96..=96).map(|i| change + i * STEP) {
                let (least, greatest) = zone.walls_of(us);
                for &(w, at) in &walls {
                    assert!(at < us || w >= least, "{name}: {w} is {at}, {us} starts at {least}");
                    assert!(at <= us || w > least, "{name}: {w} is {at}, {us} starts at {least}");
                    assert!(at > us || w <= greatest, "{name}: {w} is {at}, {us} ends at {greatest}");
                    assert!(at >= us || w < greatest, "{name}: {w} is {at}, {us} ends at {greatest}");
                }
            }
        }
        // One wall clock where no change is near.
        let sofia = parse("Europe/Sofia").unwrap().0;
        for t in ["2026-02-10 00:00", "2026-07-01 00:00"] {
            assert_eq!(sofia.walls_of(wall(t)), (sofia.to_local(wall(t)), sofia.to_local(wall(t))), "{t}");
        }
        for us in [i64::MIN, i64::MAX] {
            assert_eq!(sofia.walls_of(us), (us, us));
        }
    }

    #[test]
    fn a_number_counts_east_and_posix_counts_west() {
        assert_eq!(parse("3").unwrap(), (SessionZone::Fixed(10_800), "<+03>-03".to_string()));
        assert_eq!(parse("-3.5").unwrap(), (SessionZone::Fixed(-12_600), "<-03:30>+03:30".to_string()));
        assert_eq!(parse("UTC+3").unwrap(), (SessionZone::Fixed(-10_800), "UTC+3".to_string()));
        assert_eq!(parse("<+03>-03").unwrap(), parse("3").unwrap());
        assert_eq!(parse("utc").unwrap(), (SessionZone::Utc, "UTC".to_string()));
        for bad in ["Nowhere/None", "", "nan", "inf", "200", "UTC+x"] {
            assert_eq!(parse(bad).unwrap_err(), format!("invalid value for parameter \"TimeZone\": \"{bad}\""));
        }
    }

    #[test]
    fn every_spelling_of_set_is_read() {
        let sofia = parse("Europe/Sofia").unwrap();
        for sql in [
            "SET TIME ZONE 'Europe/Sofia'",
            "set local time  zone 'europe/sofia';",
            "SET SESSION TIME ZONE \"Europe/Sofia\"",
            "SET TimeZone = 'Europe/Sofia'",
            "SET timezone TO 'Europe/Sofia'",
            "SET timezone='Europe/Sofia'",
        ] {
            assert_eq!(read_set(sql).unwrap(), Some(sofia.clone()), "{sql}");
        }
        for sql in ["RESET TimeZone", "SET TIME ZONE LOCAL", "SET timezone TO DEFAULT"] {
            assert_eq!(read_set(sql).unwrap(), None, "{sql}");
        }
        for (sql, east) in [
            ("SET TIME ZONE -3", -10_800),
            ("SET TIME ZONE INTERVAL '+05:30' HOUR TO MINUTE", 19_800),
            ("SET TIME ZONE INTERVAL '-02:00' HOUR TO MINUTE", -7_200),
            ("SET TIME ZONE INTERVAL '3' HOUR", 10_800),
            ("SET TIME ZONE INTERVAL '90' HOUR  TO MINUTE", 5_400),
            ("SET TIME ZONE INTERVAL '3600'", 3_600),
            ("SET TIME ZONE INTERVAL(0) '02:00'", 7_200),
            ("SET LOCAL TIME ZONE +3", 10_800),
            ("SET TIME ZONE - 3", -10_800),
            ("SET TIME ZONE 2.5", 9_000),
        ] {
            assert_eq!(read_set(sql).unwrap().unwrap().0, SessionZone::Fixed(east), "{sql}");
        }
        for sql in ["SET TIME ZONE", "SET TIME ZONE 'Nowhere/None'", "SET timezone", "SET TIME ZONE INTERVAL '90' MINUTE", "SET TIME ZONE - x y"] {
            assert!(read_set(sql).is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_replicated_statement_carries_its_zone() {
        let sql = "INSERT INTO t VALUES ('2026-07-01 10:00')";
        assert_eq!(marked(sql), sql);
        assert_eq!(unmarked(sql), (sql, SessionZone::Utc, false));
        for name in ["Europe/Sofia", "5.5", "-3"] {
            let zone = parse(name).unwrap().0;
            let sent = connection(async {
                set_session(zone);
                marked(&format!("{sql};")).into_owned()
            })
            .await;
            assert!(sent.starts_with("INSERT"), "{sent}");
            assert_eq!(unmarked(&sent), (sql, zone, false), "{sent}");
        }
        // A client's comment is not taken for one.
        let written = "SELECT 1 /*rdb:zone=Asia/Tokyo*/";
        assert_eq!(unmarked(&marked(written)), (written, SessionZone::Utc, false));
        let commented = "SELECT 1 /* a note */";
        assert_eq!(unmarked(commented), (commented, SessionZone::Utc, false));
    }

    #[tokio::test]
    async fn a_replicated_statement_carries_its_front_end() {
        use crate::core::statement_clock::{for_no_client, session};
        let sql = "UPDATE t SET note = coalesce(d, '')";
        let sofia = parse("Europe/Sofia").unwrap().0;
        for zone in [SessionZone::Utc, sofia] {
            session(true, connection(async {
                set_session(zone);
                let sent = marked(&format!("{sql} ;\n")).into_owned();
                assert_eq!(unmarked(&sent), (sql, zone, true), "{sent}");
                let (text, clock) = to_run_again(&sent);
                let clock = clock.unwrap();
                assert_eq!((text, clock.zone, clock.front_end), (sql, zone, true));
                // A peer that knows the zone alone finds it.
                assert_eq!(sent.ends_with("/*rdb:zone=Europe/Sofia*/"), !zone.is_utc(), "{sent}");
                assert_eq!(for_no_client(|| marked("CREATE DATABASE d").into_owned()), "CREATE DATABASE d");
            }))
            .await;
        }
        assert!(to_run_again(sql).1.is_none());
    }

    #[tokio::test]
    async fn a_clients_own_comment_is_no_mark() {
        use crate::core::statement_clock::session;
        let sofia = parse("Europe/Sofia").unwrap().0;
        for tail in [
            " /*rdb:front_end=on*/",
            " /*rdb:front_end=off*/",
            " /*rdb:zone=Asia/Tokyo*/",
            " /*rdb:front_end=on*/ /*rdb:zone=Asia/Tokyo*/",
            " /*rdb:zone=Asia/Tokyo*/ /*rdb:front_end=on*/",
        ] {
            let sql = format!("UPDATE t SET a = 1{tail}");
            for (front_end, zone) in [(false, SessionZone::Utc), (true, SessionZone::Utc), (false, sofia), (true, sofia)] {
                session(front_end, connection(async {
                    set_session(zone);
                    for end in ["", ";", " ; "] {
                        let sent = marked(&format!("{sql}{end}")).into_owned();
                        assert_eq!(unmarked(&sent), (sql.as_str(), zone, front_end), "{sent}");
                    }
                }))
                .await;
            }
        }
    }

    #[test]
    fn instants_past_the_tz_code_are_still_shown() {
        let sofia = parse("Europe/Sofia").unwrap().0;
        for us in [i64::MIN, -210_000_000_000_000_000, 9_000_000_000_000_000_000, i64::MAX] {
            sofia.to_local(us);
            sofia.to_utc(us);
        }
        // The infinities are not moved.
        for us in [i64::MIN, i64::MAX] {
            assert_eq!((sofia.to_local(us), sofia.to_utc(us)), (us, us));
        }
    }

    #[test]
    fn offsets_are_written_as_short_as_they_go() {
        for (east, text) in [(0, "+00"), (7200, "+02"), (19_800, "+05:30"), (-2670, "-00:44:30")] {
            let mut out = Vec::new();
            push_offset(east, &mut out);
            assert_eq!(String::from_utf8(out).unwrap(), text);
        }
    }
}
