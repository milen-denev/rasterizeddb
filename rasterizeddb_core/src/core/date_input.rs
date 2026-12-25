//! Dates and timestamps in the spellings PostgreSQL reads besides ISO: the
//! words `today`, `tomorrow`, `yesterday`, `now` and `epoch`, a time with
//! `AM`/`PM`, a time zone by its name or abbreviation, a day's name.
//!
//! `value_codec::parse_timestamp_us` and `pg_types::parse_date` read ISO text
//! first and ask here only for what that refuses. An infinity is the end of its
//! type's range, as PostgreSQL keeps it ([`infinite`]).

use crate::core::db_type::DbType;
use crate::core::rql::pg_functions::{Zone, shift_zone};
use crate::core::statement_clock;

const DAY_US: i64 = 86_400_000_000;

/// The session's wall clock at an instant (`session_zone`): `today` is the
/// session's day.
fn wall_of(instant_us: i64) -> i64 {
    crate::core::session_zone::current().to_local(instant_us)
}

/// The instant the session's wall clock shows `wall_us`: [`wall_of`]'s other
/// direction.
fn instant_of_wall(wall_us: i64) -> i64 {
    crate::core::session_zone::current().to_utc(wall_us)
}

/// What a text named.
enum Moment {
    /// `now`: an instant, which each type shows by the session's clock.
    Instant(i64),
    /// A day (since 1970-01-01) and a time of day, in a zone if it had one.
    Wall { days: i64, clock: i64, zone: Option<Zone> },
}

/// The text as a timestamp in microseconds since 1970: of a `timestamptz`
/// when `apply_zone`, otherwise of a `timestamp`, whose zone is read and
/// dropped.
pub fn read_timestamp(text: &str, apply_zone: bool) -> Option<i64> {
    if let Some(last) = infinity_named(text) {
        return Some(if last { i64::MAX } else { i64::MIN });
    }
    let us = match read(text)? {
        Moment::Instant(us) if apply_zone => us,
        Moment::Instant(us) => wall_of(us),
        Moment::Wall { days, clock, zone } => {
            let wall = days.checked_mul(DAY_US)?.checked_add(clock)?;
            match zone {
                _ if !apply_zone => wall,
                Some(zone) => shift_zone(wall, &zone, false).ok()?,
                None => instant_of_wall(wall),
            }
        }
    };
    crate::core::pg_types::timestamp_in_range(us)
}

/// The text as a date, in days since PostgreSQL's epoch. A time and a zone
/// after it are read and dropped.
pub fn read_date(text: &str) -> Option<i32> {
    if let Some(last) = infinity_named(text) {
        return Some(if last { i32::MAX } else { i32::MIN });
    }
    let days = match read(text)? {
        Moment::Instant(us) => wall_of(us).div_euclid(DAY_US),
        Moment::Wall { days, .. } => days,
    };
    i32::try_from(days - i64::from(crate::core::pg_types::PG_EPOCH_DAYS)).ok()
}

/// The statement's time, for a word that is relative to it. `None` where the
/// words are not read: a statement another node will run again from its text
/// would read another day there, and the MySQL and SQL Server protocols do
/// not have them.
fn relative_now() -> Option<i64> {
    if !statement_clock::reads_relative_words() {
        return None;
    }
    // The next run of the same text is another day's.
    crate::core::rql::prepared::note_rewritten();
    Some(statement_clock::transaction_us())
}

/// Whether the text is a day, and maybe a time, that names no zone: what it
/// means as a `timestamptz` is then the session's to say. Not so a word that
/// is relative to now.
pub(crate) fn is_wall_clock(text: &str) -> bool {
    !may_say_today(&format!("'{text}'")) && matches!(read(text), Some(Moment::Wall { zone: None, .. }))
}

/// Whether the text is the word `now` alone.
pub(crate) fn is_now(text: &str) -> bool {
    text.trim().eq_ignore_ascii_case("now")
}

/// How many days from today a word names.
fn day_word(word: &str) -> Option<i64> {
    match word {
        "yesterday" => Some(-1),
        "today" => Some(0),
        "tomorrow" => Some(1),
        _ => None,
    }
}

/// A day's name, which PostgreSQL reads and ignores.
fn is_weekday(word: &str) -> bool {
    matches!(
        word,
        "sun" | "sunday" | "mon" | "monday" | "tue" | "tues" | "tuesday" | "wed" | "weds" | "wednesday" | "thu" | "thur" | "thurs"
            | "thursday" | "fri" | "friday" | "sat" | "saturday"
    )
}

/// The start of a month's name: such a word is part of the date.
fn is_month(word: &str) -> bool {
    const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
    word.get(..3).is_some_and(|start| MONTHS.contains(&start))
}

/// A `hh:mm[:ss[.ffffff]]`, in microseconds; `24:00` is the day's end.
fn clock_time(text: &str) -> Option<(i64, i64)> {
    let digits = |s: &str| -> Option<i64> {
        ((1..=2).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())).then(|| s.parse().ok()).flatten()
    };
    let mut parts = text.split(':');
    let hour = digits(parts.next()?)?;
    let minute = digits(parts.next()?)?;
    let (second, micros) = match parts.next() {
        None => (0, 0),
        Some(s) => match s.split_once('.') {
            None => (digits(s)?, 0),
            Some((whole, fraction)) => {
                if !fraction.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                let fraction: f64 = format!("0.{fraction}0").parse().ok()?;
                (digits(whole)?, (fraction * 1_000_000.0).round_ties_even() as i64)
            }
        },
    };
    if parts.next().is_some() || minute > 59 || second > 60 {
        return None;
    }
    let of_hour = (minute * 60 + second) * 1_000_000 + micros;
    (hour < 24 || (hour == 24 && of_hour == 0)).then_some((hour, of_hour))
}

/// `hhmm` or `hhmmss[.ffffff]` at the start of `text`, as [`clock_time`] gives
/// a time, and what is written after it. A `60` in either place is the next
/// minute or hour, as PostgreSQL counts it.
///
/// Not for the MySQL and SQL Server protocols, whose own rules differ (MySQL
/// reads `'1000'` as ten minutes).
fn compact_clock(text: &str) -> Option<((i64, i64), &str)> {
    if statement_clock::front_end() {
        return None;
    }
    let count = |s: &str| s.bytes().take_while(u8::is_ascii_digit).count();
    let width = count(text);
    if width != 4 && width != 6 {
        return None;
    }
    let pair = |at: usize| text[at..at + 2].parse::<i64>().ok();
    let (hour, minute, second) = (pair(0)?, pair(2)?, if width == 6 { pair(4)? } else { 0 });
    let mut rest = &text[width..];
    let mut micros = 0;
    if let Some(after) = rest.strip_prefix('.') {
        let places = count(after);
        let fraction: f64 = format!("0.{}0", &after[..places]).parse().ok()?;
        micros = (fraction * 1_000_000.0).round_ties_even() as i64;
        rest = &after[places..];
    }
    // What follows is a zone or a half, not more of a date.
    if rest.starts_with(['/', '.', ':']) || rest.matches('-').count() > 1 || minute > 60 || second > 60 {
        return None;
    }
    let of_hour = (minute * 60 + second) * 1_000_000 + micros;
    (hour * 3_600_000_000 + of_hour <= DAY_US).then_some(((hour, of_hour), rest))
}

/// `±hh`, `±hhmm` or `±hh:mm`, in seconds east of UTC.
fn offset(text: &str) -> Option<i64> {
    let sign = match text.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let digits = &text[1..];
    let (hours, minutes) = match digits.split_once(':') {
        Some((h, m)) if m.len() == 2 => (h, m),
        Some(_) => return None,
        None if digits.len() == 4 => (digits.get(..2)?, digits.get(2..)?),
        None => (digits, "0"),
    };
    let number = |s: &str| -> Option<i64> {
        ((1..=2).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())).then(|| s.parse().ok()).flatten()
    };
    let (hours, minutes) = (number(hours)?, number(minutes)?);
    // PostgreSQL's furthest zone is 15:59 from Greenwich.
    (hours <= 15 && minutes <= 59).then_some(sign * (hours * 3_600 + minutes * 60))
}

/// A zone by its abbreviation, PostgreSQL's default set's common ones (a
/// fixed offset: `CET` is +1 in July too), or by its tz database name.
fn named_zone(word: &str) -> Option<Zone> {
    let east = match word {
        "utc" | "gmt" | "ut" | "uct" | "z" | "zulu" | "wet" => 0,
        "cet" | "met" | "mez" | "bst" | "wat" | "wetdst" => 3_600,
        "cest" | "cetdst" | "mest" | "mesz" | "metdst" | "eet" | "sast" | "ist" => 7_200,
        "eest" | "eetdst" | "msk" | "idt" | "eat" | "fet" => 10_800,
        "msd" => 14_400,
        "pkt" | "uzt" => 18_000,
        "npt" => 20_700,
        "almt" | "kgt" => 21_600,
        "awst" | "hkt" | "irkt" | "pht" | "sgt" => 28_800,
        "jst" | "kst" => 32_400,
        "acst" => 34_200,
        "aest" => 36_000,
        "acdt" => 37_800,
        "aedt" => 39_600,
        "nzst" | "pett" => 43_200,
        "nzdt" => 46_800,
        "brst" => -7_200,
        "ndt" => -9_000,
        "adt" | "art" | "brt" | "clst" | "clt" => -10_800,
        "nst" => -12_600,
        "ast" | "edt" => -14_400,
        "est" | "cdt" => -18_000,
        "cst" | "mdt" => -21_600,
        "mst" | "pdt" => -25_200,
        "pst" | "akdt" => -28_800,
        "akst" => -32_400,
        "hst" => -36_000,
        _ => {
            let name = word.len() >= 3 && word.bytes().all(|b| b.is_ascii_alphanumeric() || b"_/+-".contains(&b));
            // jiff's own name for a zone that is not known.
            if !name || word == "etc/unknown" {
                return None;
            }
            return jiff::tz::TimeZone::get(word).ok().map(Zone::Named);
        }
    };
    Some(Zone::Fixed(east))
}

/// The words of a text, apart: each at most once.
struct Parts<'a> {
    date: Vec<&'a str>,
    /// Days from today, of a word that says so.
    day: Option<i64>,
    clock: Option<(i64, i64)>,
    /// `AM` (false) or `PM`.
    half: Option<bool>,
    fixed: Option<i64>,
    named: Option<&'a str>,
}

impl Parts<'_> {
    /// The time of day in microseconds; midnight when none is written.
    fn time(&self) -> Option<i64> {
        match (self.clock, self.half) {
            (None, None) => Some(0),
            (Some((hour, of_hour)), None) => Some(hour * 3_600_000_000 + of_hour),
            // Twelve hours a half: `0:04 pm` is `12:04 pm`, `13:04 pm` nothing.
            (Some((hour, of_hour)), Some(pm)) if hour <= 12 => {
                Some((hour % 12 + if pm { 12 } else { 0 }) * 3_600_000_000 + of_hour)
            }
            _ => None,
        }
    }

    /// The zone, `Some(None)` when none is written. A name that is no zone is
    /// searched for on the disk, so it is asked for last.
    fn zone(&self) -> Option<Option<Zone>> {
        match (self.fixed, self.named) {
            (None, None) => Some(None),
            (Some(east), None) => Some(Some(Zone::Fixed(east))),
            (None, Some(name)) => named_zone(name).map(Some),
            _ => None,
        }
    }
}

/// A time of day in the spellings `pg_types::parse_time` does not read:
/// `1000`, `100000.5`, `T1000`, `10:00 PM`, `1000+02`, `now`. In microseconds, with
/// its offset east of UTC in seconds when it names one: a zone whose offset
/// changes is refused without a day, as PostgreSQL refuses it.
pub(crate) fn read_clock(text: &str) -> Option<(i64, Option<i64>)> {
    if text.len() > 128 || !text.is_ascii() {
        return None;
    }
    let text = text.trim().to_ascii_lowercase();
    if text == "now" {
        let us = relative_now()?;
        let wall = wall_of(us);
        return Some((wall.rem_euclid(DAY_US), Some((wall - us) / 1_000_000)));
    }
    // `j2460311 10:00`: the day it is written after, for its zone.
    let (julian, text) = match text.split_once(' ') {
        Some((day, rest)) if !statement_clock::front_end() => match julian_day(day) {
            Some(day) => (Some(day), rest.strip_suffix(" bc").or_else(|| rest.strip_suffix(" ad")).unwrap_or(rest)),
            None => (None, text.as_str()),
        },
        _ => (None, text.as_str()),
    };
    let parts = take_apart(text, true)?;
    parts.clock?;
    let dated = !parts.date.is_empty();
    if parts.day.is_some() || (dated && (julian.is_some() || !whole_date(&parts.date))) {
        return None;
    }
    let us = parts.time()?;
    let east = match parts.zone()? {
        None => None,
        Some(Zone::Fixed(east)) => Some(east),
        Some(zone) => {
            let days = match julian {
                Some(days) => days,
                None if dated => {
                    let day = crate::core::pg_types::parse_written_date(&parts.date.join(" "))?;
                    i64::from(day) + i64::from(crate::core::pg_types::PG_EPOCH_DAYS)
                }
                None => return None,
            };
            let wall = days.checked_mul(DAY_US)?.checked_add(us)?;
            Some((wall - shift_zone(wall, &zone, false).ok()?) / 1_000_000)
        }
    };
    Some((us, east))
}

/// `J2460311`, a day by its Julian number, in days since 1970. Read before a
/// time of day alone.
pub(crate) fn julian_day(word: &str) -> Option<i64> {
    let digits = word.strip_prefix(['j', 'J']).filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))?;
    digits.parse::<i32>().ok().map(|n| i64::from(n) - 2_440_588)
}

/// Whether the words are a date with nothing missing: a number after them is
/// the time of day.
fn whole_date(words: &[&str]) -> bool {
    !words.is_empty() && crate::core::pg_types::parse_written_date(&words.join(" ")).is_some()
}

/// The words of `text` (in lower case) in any order, as PostgreSQL's
/// `ParseDateTime` takes them. `alone` for a time of day, which needs no date
/// before it to be a number.
fn take_apart(text: &str, alone: bool) -> Option<Parts<'_>> {
    let mut parts = Parts { date: Vec::new(), day: None, clock: None, half: None, fixed: None, named: None };
    // `2024-07-01 1000 Europe/Sofia`: PostgreSQL takes a date before a time
    // of day's digits only when it is written first, with its marks, and the
    // text ends in a zone's full name.
    let to_a_zone = text
        .rsplit(|c: char| c.is_ascii_whitespace())
        .next()
        .is_some_and(|w| w.starts_with(|c: char| c.is_ascii_alphabetic()) && w.contains('/'));
    let day_before = |date: &[&str]| {
        matches!(date, [day] if to_a_zone && text.starts_with(*day) && day.contains(['-', '/', '.']) && whole_date(date))
    };
    // `2024-183 1000 Europe/Sofia`: a year and its day, not twenty past eight
    // with an offset.
    let day_of_year = |parts: &Parts<'_>, word: &str| alone && parts.date.is_empty() && parts.clock.is_none() && day_before(&[word]);
    for word in text.split(|c: char| c.is_ascii_whitespace() || c == ',').filter(|w| !w.is_empty()) {
        // `2024-01-01t10:00`: the date, and the rest is a word of its own.
        let mut rest = word;
        if let Some(at) = word.find('t')
            && word[..at].len() >= 6
            && word[..at].bytes().all(|b| b.is_ascii_digit() || b"-/.".contains(&b))
            && word[at + 1..].starts_with(|c: char| c.is_ascii_digit())
        {
            parts.date.push(&word[..at]);
            rest = &word[at + 1..];
        } else if let Some(after) = word.strip_prefix('t')
            && after.starts_with(|c: char| c.is_ascii_digit())
        {
            rest = after;
        }
        if rest.starts_with(|c: char| c.is_ascii_digit()) {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            // `'20240101 101500'` is no `time`: there the digits stand alone.
            let dated = |parts: &Parts<'_>| {
                if alone { parts.day.is_none() && (parts.date.is_empty() || day_before(&parts.date)) } else { parts.day.is_some() || whole_date(&parts.date) }
            };
            if day_of_year(&parts, word) {
                parts.date.push(word);
                continue;
            }
            if rest.contains(':') && !matches!(rest.as_bytes().get(digits), Some(b'+' | b'-')) {
                // A time of day, with what is written against it (`3:04pm`,
                // `10:00+02`).
                let end = rest.find(|c: char| !(c.is_ascii_digit() || c == ':' || c == '.')).unwrap_or(rest.len());
                if parts.clock.replace(clock_time(&rest[..end])?).is_some() {
                    return None;
                }
                rest = &rest[end..];
            } else if parts.clock.is_none()
                && (digits == 4 || digits == 6)
                && dated(&parts)
                && let Some((clock, after)) = compact_clock(rest)
            {
                parts.clock = Some(clock);
                rest = after;
            } else if digits >= 6 && rest[digits..].starts_with(|c: char| c == '+' || c.is_ascii_alphabetic()) {
                // `20240101+02`, `20240101z`.
                parts.date.push(&rest[..digits]);
                rest = &rest[digits..];
            } else {
                parts.date.push(rest);
                continue;
            }
        }
        if let Some(after) = rest.strip_prefix("am").or_else(|| rest.strip_prefix("pm"))
            && !after.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '/')
        {
            if parts.half.replace(rest.starts_with("pm")).is_some() {
                return None;
            }
            rest = after;
        }
        // A day's name stands in no time of day.
        if rest.is_empty() || (!alone && is_weekday(rest)) {
            continue;
        }
        if let Some(offset_of_today) = day_word(rest) {
            if parts.day.replace(offset_of_today).is_some() {
                return None;
            }
        } else if is_month(rest) {
            parts.date.push(rest);
        } else if rest.starts_with(['+', '-']) {
            if parts.fixed.replace(offset(rest)?).is_some() {
                return None;
            }
        } else if parts.named.replace(rest).is_some() {
            return None;
        }
    }
    Some(parts)
}

/// Reads `text`, whose words may stand in any order. A day there must be.
fn read(text: &str) -> Option<Moment> {
    let text = text.trim();
    if text.is_empty() || text.len() > 128 || !text.is_ascii() {
        return None;
    }
    let text = text.to_ascii_lowercase();
    match text.as_str() {
        "now" => return relative_now().map(Moment::Instant),
        "epoch" => return Some(Moment::Wall { days: 0, clock: 0, zone: Some(Zone::Fixed(0)) }),
        _ => {}
    }

    let parts = take_apart(&text, false)?;
    let days = match (parts.day, parts.date.is_empty()) {
        (Some(from_today), true) => wall_of(relative_now()?).div_euclid(DAY_US) + from_today,
        (None, false) => {
            i64::from(crate::core::pg_types::parse_written_date(&parts.date.join(" "))?)
                + i64::from(crate::core::pg_types::PG_EPOCH_DAYS)
        }
        _ => return None,
    };
    let clock = parts.time()?;
    let zone = parts.zone()?;
    Some(Moment::Wall { days, clock, zone })
}

/// The value of `infinity`, `+infinity` or `-infinity` as a `target`, a date
/// or a timestamp: the end of its range, as PostgreSQL holds it.
pub fn infinite(target: &DbType, text: &str) -> Option<Vec<u8>> {
    infinite_value(target, infinity_named(text)?)
}

/// Whether `text` says `infinity` (`true`) or `-infinity`. MySQL and SQL
/// Server have neither, and refuse the word.
fn infinity_named(text: &str) -> Option<bool> {
    let text = text.trim();
    let (last, word) = match text.as_bytes().first()? {
        b'-' => (false, &text[1..]),
        b'+' => (true, &text[1..]),
        _ => (true, text),
    };
    (word.eq_ignore_ascii_case("infinity") && !statement_clock::front_end()).then_some(last)
}

/// The microseconds since 1970 of the midnight that begins a date, `days`
/// from 2000-01-01. An infinite date is that infinity.
pub fn day_start_us(days: i32) -> i64 {
    match days {
        i32::MAX => i64::MAX,
        i32::MIN => i64::MIN,
        _ => (i64::from(days) + i64::from(crate::core::pg_types::PG_EPOCH_DAYS)).saturating_mul(DAY_US),
    }
}

/// Whether a timestamp begins its day, so that a date compares with it as
/// the day it is on. An infinity does: there is an infinite date too.
pub fn begins_a_day(us: i64) -> bool {
    us.rem_euclid(DAY_US) == 0 || crate::core::session_zone::is_infinite(us)
}

/// The later (`last`) or the earlier infinity of a date or a timestamp.
pub fn infinite_value(target: &DbType, last: bool) -> Option<Vec<u8>> {
    match target {
        DbType::DATE => Some(if last { i32::MAX } else { i32::MIN }.to_be_bytes().to_vec()),
        DbType::DATETIME | DbType::TIMESTAMP => Some(if last { i64::MAX } else { i64::MIN }.to_le_bytes().to_vec()),
        _ => None,
    }
}

/// Whether a date or timestamp value is an infinity, and which: `true` for
/// the later one.
pub fn infinity_of(db_type: &DbType, bytes: &[u8]) -> Option<bool> {
    let (max, min) = match db_type {
        DbType::DATE => {
            let days = i32::from_be_bytes(bytes.try_into().ok()?);
            (days == i32::MAX, days == i32::MIN)
        }
        DbType::DATETIME | DbType::TIMESTAMP => {
            let us = i64::from_le_bytes(bytes.try_into().ok()?);
            (us == i64::MAX, us == i64::MIN)
        }
        _ => return None,
    };
    (max || min).then_some(max)
}

/// Whether `expression` may hold a literal that says `now`, `today`,
/// `tomorrow` or `yesterday`: its reading is then the statement's, not to be
/// kept for the next. Quick (asked per row by a default), and ready to say
/// yes (`'today'::text`), but only to a whole word: `'unknown'` holds none.
pub fn may_say_today(expression: &str) -> bool {
    const WORDS: [&[u8]; 4] = [b"now", b"today", b"tomorrow", b"yesterday"];
    let bytes = expression.as_bytes();
    let Some(quote) = memchr::memchr(b'\'', bytes) else {
        return false;
    };
    let bytes = &bytes[quote..];
    // What `read` takes a word apart at, and an array's or a range's marks.
    // A time may be written against the word (`10:00today`).
    let before = |b: u8| b <= b' ' || b >= 0x80 || b.is_ascii_digit() || b"',.:\"{[(".contains(&b);
    // Not `(`: `now()` is no literal.
    let after = |b: u8| b <= b' ' || b >= 0x80 || b"',\"}])".contains(&b);
    (1..bytes.len()).any(|at| {
        matches!(bytes[at], b'n' | b'N' | b't' | b'T' | b'y' | b'Y')
            && before(bytes[at - 1])
            && WORDS.iter().any(|word| {
                let end = at + word.len();
                bytes.get(at..end).is_some_and(|w| w.eq_ignore_ascii_case(word)) && bytes.get(end).is_none_or(|b| after(*b))
            })
    })
}

/// `expression` with its date and timestamp literals that say `now`, `today`,
/// `tomorrow` or `yesterday` written as the constant they are now, `None`
/// when it has none. PostgreSQL reads such a literal once, when the default,
/// the CHECK or the index is created, so a table made on Monday with
/// `DEFAULT 'today'` stores Monday ever after.
///
/// A literal is read by the type written beside it (`'today'::date`, `DATE
/// 'today'`), by the column it is compared with (`d < 'today'`, `d IN
/// ('today', …)`, `d BETWEEN … AND 'today'`, `coalesce(d, 'today')`), or,
/// alone, as `whole`. Anything else is left: `'now'::text` is no date.
pub fn freeze_words(expression: &str, whole: Option<&DbType>, column: &dyn Fn(&str) -> Option<DbType>) -> Option<String> {
    freeze_words_at(expression, whole, &|name, _| column(name))
}

/// [`freeze_words`], where what a column's name means depends on where in
/// `expression` it stands.
pub fn freeze_words_at(
    expression: &str,
    whole: Option<&DbType>,
    column: &dyn Fn(&str, usize) -> Option<DbType>,
) -> Option<String> {
    #[derive(Clone, Copy, PartialEq)]
    enum Kind {
        Word,
        Quoted,
        Text,
        Sign,
    }
    if !may_say_today(expression) {
        return None;
    }
    let bytes = expression.as_bytes();
    let mut tokens: Vec<(Kind, usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let start = i;
        let kind = match bytes[i] {
            b if b.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            // A comment holds none, nor does a function's body, which is
            // read as it runs.
            b'-' | b'/' if crate::core::sql_scan::skip_comment(bytes, i).is_some() => {
                i = crate::core::sql_scan::skip_comment(bytes, i).unwrap_or(i + 1).max(i + 1);
                continue;
            }
            b'$' if crate::core::sql_scan::skip_quoted(bytes, i).is_some() => {
                i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(i + 1).max(i + 1);
                Kind::Sign
            }
            quote @ (b'\'' | b'"') => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        if bytes.get(i + 1) == Some(&quote) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
                i = (i + 1).min(bytes.len());
                if quote == b'\'' { Kind::Text } else { Kind::Quoted }
            }
            b if b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80 => {
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] >= 0x80) {
                    i += 1;
                }
                Kind::Word
            }
            b if b"<>=!:".contains(&b) => {
                while i < bytes.len() && b"<>=!:".contains(&bytes[i]) {
                    i += 1;
                }
                Kind::Sign
            }
            _ => {
                i += 1;
                Kind::Sign
            }
        };
        tokens.push((kind, start, i));
    }

    let word = |at: Option<usize>| -> String {
        at.and_then(|at| tokens.get(at)).map(|(_, a, b)| expression[*a..*b].to_ascii_lowercase()).unwrap_or_default()
    };
    let name = |at: Option<usize>| -> Option<DbType> {
        match at.and_then(|at| tokens.get(at))? {
            (Kind::Word, a, b) => column(&expression[*a..*b].to_ascii_lowercase(), *a),
            (Kind::Quoted, a, b) => column(&expression.get(a + 1..b - 1)?.replace("\"\"", "\""), *a),
            _ => None,
        }
    };
    let typed = |first: &str, second: &str| match first {
        "date" => Some(DbType::DATE),
        "timestamptz" => Some(DbType::DATETIME),
        "timestamp" if second == "with" => Some(DbType::DATETIME),
        "timestamp" => Some(DbType::TIMESTAMP),
        "timetz" => Some(DbType::TIMETZ),
        "time" if second == "with" => Some(DbType::TIMETZ),
        "time" => Some(DbType::TIME),
        _ => None,
    };
    let compares = |sign: &str| matches!(sign, "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=");
    // The value that ends before token `at`: a cast's type, or a column's.
    let value_before = |at: usize| -> Option<DbType> {
        let last = at.checked_sub(1)?;
        if word(last.checked_sub(1)) == "::" { typed(&word(Some(last)), "") } else { name(Some(last)) }
    };
    // The one that begins at token `at`, past its qualifiers.
    let value_after = |mut at: usize| -> Option<DbType> {
        while word(Some(at + 1)) == "." {
            at += 2;
        }
        if word(Some(at + 1)) == "::" { typed(&word(Some(at + 2)), &word(Some(at + 3))) } else { name(Some(at)) }
    };
    let past_not = |at: usize| if at > 0 && word(Some(at - 1)) == "not" { at - 1 } else { at };
    // The parenthesis or `BETWEEN` the token `at` is within, at its depth.
    let enclosing = |at: usize, wanted: &str| -> Option<usize> {
        let mut depth = 0usize;
        for k in (0..at).rev() {
            match word(Some(k)).as_str() {
                ")" => depth += 1,
                "(" if depth == 0 => return (wanted == "(").then_some(k),
                "(" => depth -= 1,
                found if depth == 0 && found == wanted => return Some(k),
                _ => {}
            }
        }
        None
    };
    let alone = tokens.iter().filter(|(_, a, b)| !matches!(&expression[*a..*b], "(" | ")")).count() == 1;

    let mut out = String::new();
    let mut copied = 0usize;
    for (at, (kind, start, end)) in tokens.iter().enumerate() {
        if *kind != Kind::Text || end - start < 2 || bytes[end - 1] != b'\'' {
            continue;
        }
        let text = &expression[start + 1..end - 1];
        if !may_say_today(&expression[*start..*end]) {
            continue;
        }
        let before = |n: usize| at.checked_sub(n);
        let (next, previous) = (word(Some(at + 1)), word(before(1)));
        let target = if next == "::" {
            typed(&word(Some(at + 2)), &word(Some(at + 3)))
        } else if let Some(written) = typed(&previous, "") {
            Some(written)
        } else if alone {
            whole.cloned()
        } else if previous == "(" && next == "as" && word(before(2)) == "cast" {
            typed(&word(Some(at + 2)), &word(Some(at + 3)))
        } else if previous == "(" && next == ")" && word(Some(at + 2)) == "::" {
            typed(&word(Some(at + 3)), &word(Some(at + 4)))
        } else if compares(&next) {
            value_after(at + 2)
        } else if compares(&previous) {
            value_before(at - 1)
        } else if previous == "between" || (previous == "symmetric" && word(before(2)) == "between") {
            value_before(past_not(at - if previous == "between" { 1 } else { 2 }))
        } else if previous == "and" {
            enclosing(at - 1, "between").and_then(|k| value_before(past_not(k)))
        } else if previous == "from" && word(before(2)) == "distinct" {
            Some(past_not(at - 2)).filter(|k| *k > 0 && word(Some(*k - 1)) == "is").and_then(|k| value_before(k - 1))
        } else if (previous == "(" || previous == ",") && (next == ")" || next == ",") {
            // An item of a list, or an argument the others give its type.
            enclosing(at, "(").filter(|open| *open > 0).and_then(|open| match word(Some(open - 1)).as_str() {
                "in" => value_before(past_not(open - 1)),
                "coalesce" | "greatest" | "least" | "nullif" => tokens
                    .iter()
                    .enumerate()
                    .skip(open + 1)
                    .take_while(|(_, (_, a, b))| &expression[*a..*b] != ")")
                    .filter(|(k, _)| matches!(word(Some(k + 1)).as_str(), "," | ")"))
                    .find_map(|(k, _)| value_before(k + 1)),
                _ => None,
            })
        } else {
            None
        };
        let constant = match target {
            Some(DbType::DATE) => read_date(text)
                .map(|days| crate::core::value_codec::format_day(i64::from(days) + i64::from(crate::core::pg_types::PG_EPOCH_DAYS))),
            Some(DbType::DATETIME) => read_timestamp(text, true).map(crate::core::value_codec::format_timestamptz_us),
            Some(DbType::TIMESTAMP) => read_timestamp(text, false).map(crate::core::value_codec::format_timestamp_us),
            Some(DbType::TIME) => crate::core::pg_types::parse_time(text).and_then(|us| crate::core::pg_types::format_time(&us.to_be_bytes())),
            Some(DbType::TIMETZ) => {
                crate::core::pg_types::parse_timetz(text).and_then(|cell| crate::core::pg_types::format_timetz(&cell))
            }
            _ => None,
        };
        let Some(constant) = constant else { continue };
        out.push_str(&expression[copied..start + 1]);
        out.push_str(&constant);
        copied = end - 1;
    }
    if copied > 0 {
        out.push_str(&expression[copied..]);
    }
    // `CAST('now' AS timestamptz)` and `('now')::timestamptz` too.
    let read = if copied > 0 { out.as_str() } else { expression };
    let cast = match crate::core::sql_scan::typed_now_as_instants(read) {
        std::borrow::Cow::Owned(text) => Some(text),
        std::borrow::Cow::Borrowed(_) => None,
    };
    cast.or((copied > 0).then_some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::statement_clock::{StatementClock, scope};
    use crate::core::value_codec::{format_timestamp_us, format_timestamptz_us, parse_timestamp_local_us, parse_timestamp_us};

    // 2023-11-14 22:13:20.123456 UTC.
    fn at_a_time() -> StatementClock {
        StatementClock { transaction_us: 1_700_000_000_123_456, statement_us: 1_700_000_005_000_000, ..Default::default() }
    }

    fn tz(text: &str) -> Option<String> {
        parse_timestamp_us(text).map(format_timestamptz_us)
    }

    fn ts(text: &str) -> Option<String> {
        parse_timestamp_local_us(text).map(format_timestamp_us)
    }

    fn date(text: &str) -> Option<String> {
        crate::core::pg_types::parse_date(text).and_then(|d| crate::core::pg_types::format_date(&d.to_be_bytes()))
    }

    /// Each as PostgreSQL 18 reads it, at that time.
    #[tokio::test]
    async fn the_words_are_read_at_the_statements_time() {
        scope(at_a_time(), async {
            for (text, day) in [
                ("today", "2023-11-14"),
                (" TODAY ", "2023-11-14"),
                ("tomorrow", "2023-11-15"),
                ("yesterday", "2023-11-13"),
                ("now", "2023-11-14"),
                ("epoch", "1970-01-01"),
                ("tomorrow 10:00", "2023-11-15"),
            ] {
                assert_eq!(date(text).as_deref(), Some(day), "{text}");
            }
            for (text, instant) in [
                ("now", "2023-11-14 22:13:20.123456+00"),
                ("today", "2023-11-14 00:00:00+00"),
                ("today 10:00 PM", "2023-11-14 22:00:00+00"),
                ("10:00 today", "2023-11-14 10:00:00+00"),
                ("today EST", "2023-11-14 05:00:00+00"),
                ("tomorrow Europe/Athens", "2023-11-14 22:00:00+00"),
                ("epoch", "1970-01-01 00:00:00+00"),
            ] {
                assert_eq!(tz(text).as_deref(), Some(instant), "{text}");
            }
            assert_eq!(ts("today EST").as_deref(), Some("2023-11-14 00:00:00"));
            for text in ["now 10:00", "epoch 10:00", "now EST", "today tomorrow", "infinity 10:00", "today 25:00", "10:00"] {
                assert_eq!((tz(text), date(text)), (None, None), "{text}");
            }
        })
        .await;
    }

    /// Each as PostgreSQL 18 reads it: 22:13 in UTC is the next day in Sofia.
    #[tokio::test]
    async fn the_words_are_the_sessions_day() {
        let zone = crate::core::session_zone::parse("Europe/Sofia").unwrap().0;
        scope(StatementClock { zone, ..at_a_time() }, async {
            assert_eq!(date("today").as_deref(), Some("2023-11-15"));
            assert_eq!(date("now").as_deref(), Some("2023-11-15"));
            for (text, instant) in [
                ("now", "2023-11-14 22:13:20.123456+00"),
                ("today", "2023-11-14 22:00:00+00"),
                ("today 10:00", "2023-11-15 08:00:00+00"),
                ("today EST", "2023-11-15 05:00:00+00"),
                ("Jan 2 2024 3:04 PM", "2024-01-02 13:04:00+00"),
                ("2024-01-01 10:00 America/New_York", "2024-01-01 15:00:00+00"),
                ("epoch", "1970-01-01 00:00:00+00"),
            ] {
                assert_eq!(tz(text).as_deref(), Some(instant), "{text}");
            }
            assert_eq!(ts("now").as_deref(), Some("2023-11-15 00:13:20.123456"));
            assert_eq!(ts("today").as_deref(), Some("2023-11-15 00:00:00"));
            // A time of day has no other word.
            assert_eq!(read_clock("now"), Some((800_123_456, Some(7_200))));
            assert_eq!(read_clock("today"), None);
            assert_eq!(freeze_words("'now'", Some(&DbType::TIME), &|_| None).as_deref(), Some("'00:13:20.123456'"));
            assert_eq!(freeze_words("'now'::timetz", None, &|_| None).as_deref(), Some("'00:13:20.123456+02'::timetz"));
            let frozen = freeze_words("'today'", Some(&DbType::DATETIME), &|_| None);
            assert_eq!(frozen.as_deref(), Some("'2023-11-14 22:00:00+00'"));
        })
        .await;
    }

    #[tokio::test]
    async fn a_word_is_not_read_where_another_node_would_read_it_again() {
        for clock in [StatementClock { shipped: true, ..at_a_time() }, StatementClock { front_end: true, ..at_a_time() }] {
            scope(clock, async {
                assert_eq!((date("today"), tz("now")), (None, None));
                // Only the relative ones: these are the same day everywhere.
                assert_eq!(date("epoch").as_deref(), Some("1970-01-01"));
                assert_eq!(date("Jan 2 2024").as_deref(), Some("2024-01-02"));
            })
            .await;
        }
    }

    /// Each as PostgreSQL 18 reads it in a UTC session.
    #[test]
    fn written_timestamps_are_read_with_their_zone() {
        for (text, instant, wall) in [
            ("2024-01-01 10:00 Europe/Athens", "2024-01-01 08:00:00+00", "2024-01-01 10:00:00"),
            ("2024-07-01 10:00 europe/athens", "2024-07-01 07:00:00+00", "2024-07-01 10:00:00"),
            ("2024-01-01 10:00 EST", "2024-01-01 15:00:00+00", "2024-01-01 10:00:00"),
            ("2024-07-01 10:00 CET", "2024-07-01 09:00:00+00", "2024-07-01 10:00:00"),
            ("2024-07-01 10:00 PST8PDT", "2024-07-01 17:00:00+00", "2024-07-01 10:00:00"),
            ("2024-01-01T10:00 EST", "2024-01-01 15:00:00+00", "2024-01-01 10:00:00"),
            ("2024-01-01 EST", "2024-01-01 05:00:00+00", "2024-01-01 00:00:00"),
            ("Jan 1 2024 10:00 AM EST", "2024-01-01 15:00:00+00", "2024-01-01 10:00:00"),
            ("Jan 1 2024 10:00 EST AM", "2024-01-01 15:00:00+00", "2024-01-01 10:00:00"),
            ("Jan 1 2024 10:00 +02", "2024-01-01 08:00:00+00", "2024-01-01 10:00:00"),
            ("Mon, 01 Jan 2024 10:00:00 GMT", "2024-01-01 10:00:00+00", "2024-01-01 10:00:00"),
            ("Wed Dec 17 07:37:16 1997 PST", "1997-12-17 15:37:16+00", "1997-12-17 07:37:16"),
            ("1/2/2024 3:04PM", "2024-01-02 15:04:00+00", "2024-01-02 15:04:00"),
            ("1/2/2024 03:04:05.5PM", "2024-01-02 15:04:05.5+00", "2024-01-02 15:04:05.5"),
            ("1/2/2024 0:04 PM", "2024-01-02 12:04:00+00", "2024-01-02 12:04:00"),
            ("1/2/2024 12:04 AM", "2024-01-02 00:04:00+00", "2024-01-02 00:04:00"),
            ("2024-01-01 24:00", "2024-01-02 00:00:00+00", "2024-01-02 00:00:00"),
        ] {
            assert_eq!(tz(text).as_deref(), Some(instant), "{text}");
            assert_eq!(ts(text).as_deref(), Some(wall), "{text}");
        }
        for text in [
            "2024-01-01 10:00 Nowhere/City", "1/2/2024 13:04 PM", "1/2/2024 14:04 AM", "2024-01-01 3 PM", "2024-01-01 10:60",
            "2024-01-01 24:01", "2024-01-01 10:00 EST EST", "Jan 1 2024 10:00 11:00", "EST", "",
        ] {
            assert_eq!((tz(text), ts(text)), (None, None), "{text}");
        }
    }

    #[test]
    fn an_infinity_is_a_value_and_prints_as_one() {
        for (text, last) in [("infinity", true), (" +Infinity ", true), ("-infinity", false)] {
            for target in [DbType::DATE, DbType::DATETIME] {
                let bytes = infinite(&target, text).expect("a value");
                assert_eq!(infinity_of(&target, &bytes), Some(last), "{text}");
            }
        }
        assert_eq!(infinite(&DbType::DATE, "inf"), None);
        assert_eq!(infinite(&DbType::UUID, "infinity"), None);
        assert_eq!(crate::core::pg_types::format_date(&i32::MAX.to_be_bytes()).as_deref(), Some("infinity"));
        assert_eq!(crate::core::pg_types::format_date(&i32::MIN.to_be_bytes()).as_deref(), Some("-infinity"));
        assert_eq!(format_timestamptz_us(i64::MAX), "infinity");
        assert_eq!(format_timestamp_us(i64::MIN), "-infinity");
    }

    #[test]
    fn only_a_whole_word_in_a_literal_may_say_today() {
        for yes in ["d = 'today'", "ts < ' NOW '", "d = 'Tomorrow, 10:00'", "d = '10:00yesterday'", "d = ANY ('{today,2024-01-01}')"] {
            assert!(may_say_today(yes), "{yes}");
        }
        for no in ["state IN ('known', 'unknown')", "d = today", "now() > '2024-01-01'", "note = 'x' AND ts < now()", "'todays'", "'"] {
            assert!(!may_say_today(no), "{no}");
        }
    }

    #[tokio::test]
    async fn a_stored_expressions_words_become_constants() {
        let column = |name: &str| match name {
            "d" => Some(DbType::DATE),
            "Made At" => Some(DbType::TIMESTAMP),
            "note" => Some(DbType::STRING),
            _ => None,
        };
        scope(at_a_time(), async {
            for (written, frozen) in [
                ("'today'", Some("'2023-11-14'")),
                ("('tomorrow')", Some("('2023-11-15')")),
                ("'now'::timestamptz", Some("'2023-11-14 22:13:20.123456+00'::timestamptz")),
                ("CAST('now' AS timestamptz)", Some("CAST('2023-11-14 22:13:20.123456+00' AS timestamptz)")),
                ("('now')::timestamp > now() OR d < 'today'", Some("('2023-11-14 22:13:20.123456')::timestamp > now() OR d < '2023-11-14'")),
                ("'today'::date + 1", Some("'2023-11-14'::date + 1")),
                ("DATE 'yesterday'", Some("DATE '2023-11-13'")),
                ("d < 'today'", Some("d < '2023-11-14'")),
                ("'today' >= d AND note <> 'today'", Some("'2023-11-14' >= d AND note <> 'today'")),
                ("\"Made At\" > 'today 10:00'", Some("\"Made At\" > '2023-11-14 10:00:00'")),
                ("\"Made At\" > 'today, 10:00'", Some("\"Made At\" > '2023-11-14 10:00:00'")),
                ("d IN ('epoch', 'today')", Some("d IN ('epoch', '2023-11-14')")),
                ("x.d NOT IN ('today')", Some("x.d NOT IN ('2023-11-14')")),
                ("d BETWEEN 'yesterday' AND 'tomorrow' AND note = 'today'", Some("d BETWEEN '2023-11-13' AND '2023-11-15' AND note = 'today'")),
                ("d IS NOT DISTINCT FROM 'today'", Some("d IS NOT DISTINCT FROM '2023-11-14'")),
                ("coalesce(d, 'today') > d", Some("coalesce(d, '2023-11-14') > d")),
                ("'today' = x.d", Some("'2023-11-14' = x.d")),
                ("CAST('today' AS date) = ('tomorrow')::date", Some("CAST('2023-11-14' AS date) = ('2023-11-15')::date")),
                ("$$ 'today'::date $$ /* 'today'::date */", None),
                ("d::text = 'today'", None),
                ("note IN ('today', 'now')", None),
                ("'now'::text", None),
                ("note = 'now'", None),
                ("'2024-01-01'", None),
                ("now()", None),
            ] {
                assert_eq!(freeze_words(written, Some(&DbType::DATE), &column).as_deref(), frozen, "{written}");
            }
        })
        .await;
    }
}
