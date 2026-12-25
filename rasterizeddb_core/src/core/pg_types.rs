//! Text ⇄ storage encodings for the PostgreSQL types the engine gained beyond
//! its original scalar set: intervals, MAC addresses, bit strings, the split of
//! `DATE`/`TIME`/`TIMETZ` out of `DATETIME`, the seven geometric types and the
//! six built-in range types.
//!
//! # Why these store the wire format and [`super::value_codec`]'s types do not
//!
//! The older types are stored in whatever layout makes `memcmp` reproduce their
//! ordering, because the fingerprint index and the zone maps compare raw column
//! bytes. None of the types here has an ordering worth indexing — no query
//! plans a range scan over a polygon — so that constraint buys nothing, and the
//! opposite choice pays: storing **exactly the bytes PostgreSQL puts on the
//! wire** makes the binary result path a copy, and a copy cannot disagree with
//! the text path about what the value is.
//!
//! That is not a hypothetical worry in this engine. A `NUMERIC` reached one
//! client multiplied by a power of ten because the text renderer and the binary
//! renderer each derived the value separately and only one of them knew the
//! column's scale. Every type in this module derives the *text* form from the
//! stored bytes, so there is one source and the two protocols cannot fork.
//!
//! Where a type is fixed-width, it is stored inline in the row like `UUID`;
//! where it is not, [`DbType::physical`] maps it onto `STRING` and it rides the
//! existing variable-width machinery. Ordering, for the sorts and joins that
//! ask for one, is defined in `compare_bytes_as_type` and is a *stable* order
//! rather than PostgreSQL's own for the types where the two differ.

use crate::core::db_type::DbType;
use crate::core::value_codec::{civil_from_days, days_from_civil, strip_quotes};

/// Days between the Unix epoch and PostgreSQL's 2000-01-01 epoch.
pub const PG_EPOCH_DAYS: i32 = 10_957;

/// Serialized width of an `INTERVAL`: `i64` microseconds, `i32` days, `i32`
/// months, all big-endian, which is PostgreSQL's binary layout exactly.
pub const INTERVAL_LEN: usize = 16;
/// Serialized width of a `MACADDR`.
pub const MACADDR_LEN: usize = 6;
/// Serialized width of a `MACADDR8`.
pub const MACADDR8_LEN: usize = 8;
/// Serialized width of a `DATE`: `i32` days from the PostgreSQL epoch.
pub const DATE_LEN: usize = 4;
/// Serialized width of a `TIME`: `i64` microseconds since midnight.
pub const TIME_LEN: usize = 8;
/// Serialized width of a `TIMETZ`: `i64` microseconds plus an `i32` UTC offset
/// in seconds *west* of Greenwich, which is the sign convention PostgreSQL uses
/// on the wire and the opposite of the one the text form prints.
pub const TIMETZ_LEN: usize = 12;
/// Serialized width of a `POINT`: two `f64`.
pub const POINT_LEN: usize = 16;
/// Serialized width of an `LSEG` or a `BOX`: four `f64`.
pub const LSEG_LEN: usize = 32;
/// Serialized width of a `LINE` or a `CIRCLE`: three `f64`.
pub const LINE_LEN: usize = 24;

// ------------------------------------------------------------ small helpers

fn be_i32(bytes: &[u8], at: usize) -> Option<i32> {
    Some(i32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

fn be_i64(bytes: &[u8], at: usize) -> Option<i64> {
    Some(i64::from_be_bytes(bytes.get(at..at + 8)?.try_into().ok()?))
}

fn be_f64(bytes: &[u8], at: usize) -> Option<f64> {
    Some(f64::from_be_bytes(bytes.get(at..at + 8)?.try_into().ok()?))
}

/// Renders an `f64` the way PostgreSQL renders a coordinate: shortest text that
/// round-trips, with no trailing `.0` on a whole number.
fn format_f64(v: f64) -> String {
    if v == v.trunc() && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        let mut s = format!("{}", v);
        if s.contains('e') {
            s = format!("{:e}", v);
        }
        s
    }
}

/// Splits a comma-separated list, ignoring commas nested in parentheses.
fn split_top_level(text: &str, sep: char) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();
    for c in text.chars() {
        match c {
            '(' | '[' => {
                depth += 1;
                current.push(c);
            }
            ')' | ']' => {
                depth = depth.saturating_sub(1);
                current.push(c);
            }
            c if c == sep && depth == 0 => out.push(std::mem::take(&mut current)),
            _ => current.push(c),
        }
    }
    out.push(current);
    out
}

// ---------------------------------------------------------------- INTERVAL

/// Months, days and microseconds, kept apart the way PostgreSQL keeps them.
///
/// They are not interchangeable: a month is 28–31 days and a day is 23–25 hours
/// across a DST boundary, so collapsing them to one number would make
/// `'1 month'` mean something the calendar does not agree with. Comparison
/// *does* collapse them — see [`interval_sort_key`] — because a sort needs a
/// total order and PostgreSQL's own comparison makes the same approximation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

impl Interval {
    /// The longest interval, or (`last` false) the most negative: every field
    /// at its end, as PostgreSQL 17 stores and sends them.
    pub const fn infinite(last: bool) -> Interval {
        if last {
            Interval { months: i32::MAX, days: i32::MAX, micros: i64::MAX }
        } else {
            Interval { months: i32::MIN, days: i32::MIN, micros: i64::MIN }
        }
    }

    /// Which infinity this is (`true` for the longest), if it is one.
    pub fn infinity(&self) -> Option<bool> {
        if *self == Interval::infinite(true) {
            Some(true)
        } else if *self == Interval::infinite(false) {
            Some(false)
        } else {
            None
        }
    }

    /// A computed interval, `None` when its fields say infinity: a finite
    /// sum that long is out of range.
    fn finite(self) -> Option<Interval> {
        self.infinity().is_none().then_some(self)
    }

    pub fn negated(self) -> Option<Interval> {
        if let Some(last) = self.infinity() {
            return Some(Interval::infinite(!last));
        }
        Interval { months: self.months.checked_neg()?, days: self.days.checked_neg()?, micros: self.micros.checked_neg()? }.finite()
    }

    /// `self + other`, each field by itself; `None` past a field's range and
    /// for the two infinities, whose sum is nothing.
    pub fn plus(self, other: Interval) -> Option<Interval> {
        match (self.infinity(), other.infinity()) {
            (None, None) => Interval {
                months: self.months.checked_add(other.months)?,
                days: self.days.checked_add(other.days)?,
                micros: self.micros.checked_add(other.micros)?,
            }
            .finite(),
            (Some(a), Some(b)) if a != b => None,
            (Some(last), _) | (_, Some(last)) => Some(Interval::infinite(last)),
        }
    }

    pub fn minus(self, other: Interval) -> Option<Interval> {
        if self.infinity().is_some() || other.infinity().is_some() {
            return self.plus(other.negated()?);
        }
        Interval {
            months: self.months.checked_sub(other.months)?,
            days: self.days.checked_sub(other.days)?,
            micros: self.micros.checked_sub(other.micros)?,
        }
        .finite()
    }
}

/// Why a text is no interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntervalFault {
    /// Not written as one.
    Syntax,
    /// Written as one, with a field past what it can hold: `'1-13'` has
    /// thirteen months, `'1:60'` sixty minutes.
    OutOfRange,
}

/// The units an interval's fields are written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
    Decade,
    Century,
    Millennium,
}

impl Unit {
    fn named(word: &str) -> Option<Unit> {
        let word = word.to_ascii_lowercase();
        Some(match word.as_str() {
            "us" | "usec" | "usecs" | "usecond" | "useconds" | "microsecond" | "microseconds" => Unit::Microsecond,
            "ms" | "msec" | "msecs" | "msecond" | "mseconds" | "millisecond" | "milliseconds" => Unit::Millisecond,
            "s" | "sec" | "secs" | "second" | "seconds" => Unit::Second,
            "m" | "mm" | "min" | "mins" | "minute" | "minutes" => Unit::Minute,
            "h" | "hr" | "hrs" | "hour" | "hours" => Unit::Hour,
            "d" | "day" | "days" => Unit::Day,
            "w" | "week" | "weeks" => Unit::Week,
            "mo" | "mos" | "mon" | "mons" | "month" | "months" => Unit::Month,
            "y" | "yr" | "yrs" | "year" | "years" => Unit::Year,
            "dec" | "decs" | "decade" | "decades" => Unit::Decade,
            "c" | "cent" | "century" | "centuries" => Unit::Century,
            "mil" | "mils" | "millennium" | "millenniums" | "millennia" | "millenium" | "milleniums" => Unit::Millennium,
            _ => return None,
        })
    }

    /// The bits of the fields a number of this unit fills. A field is given
    /// once: `'1 day 2 days'` is no interval. Seconds with a fraction fill
    /// the milliseconds and microseconds too.
    fn fills(self, fraction: bool) -> u32 {
        match self {
            Unit::Second if fraction => CLOCK_SECONDS,
            unit => 1 << unit as u32,
        }
    }
}

const CLOCK_SECONDS: u32 = 1 << Unit::Microsecond as u32 | 1 << Unit::Millisecond as u32 | 1 << Unit::Second as u32;
const CLOCK: u32 = CLOCK_SECONDS | 1 << Unit::Minute as u32 | 1 << Unit::Hour as u32;
const DAY_US: f64 = 86_400_000_000.0;

/// `fraction` of `scale` microseconds added, a half rounded toward zero.
fn add_part_of_micros(out: &mut Interval, fraction: f64, scale: f64) -> Option<()> {
    let part = fraction * scale;
    let mut micros = part as i64;
    let rest = part - micros as f64;
    if rest > 0.5 {
        micros += 1;
    } else if rest < -0.5 {
        micros -= 1;
    }
    out.micros = out.micros.checked_add(micros)?;
    Some(())
}

/// `whole` and `fraction` of one unit added, as PostgreSQL spreads them: a
/// part of a year is whole months, one of a month is days of thirty to the
/// month, one of a day is time. `None` past what an interval holds.
fn add_units(out: &mut Interval, whole: i64, fraction: f64, unit: Unit) -> Option<()> {
    let days = |out: &mut Interval, n: i64| -> Option<()> {
        out.days = out.days.checked_add(i32::try_from(n).ok()?)?;
        Some(())
    };
    let part_of_days = |out: &mut Interval, scale: f64| -> Option<()> {
        let part = fraction * scale;
        days(out, part.trunc() as i64)?;
        add_part_of_micros(out, part - part.trunc(), DAY_US)
    };
    let years = |out: &mut Interval, scale: i64| -> Option<()> {
        let months = whole.checked_mul(scale * 12)?.checked_add((fraction * (scale * 12) as f64).round_ties_even() as i64)?;
        out.months = out.months.checked_add(i32::try_from(months).ok()?)?;
        Some(())
    };
    let micros = |out: &mut Interval, scale: i64| -> Option<()> {
        out.micros = out.micros.checked_add(whole.checked_mul(scale)?)?;
        add_part_of_micros(out, fraction, scale as f64)
    };
    match unit {
        Unit::Microsecond => micros(out, 1),
        Unit::Millisecond => micros(out, 1_000),
        Unit::Second => micros(out, 1_000_000),
        Unit::Minute => micros(out, 60_000_000),
        Unit::Hour => micros(out, 3_600_000_000),
        Unit::Day => {
            days(out, whole)?;
            add_part_of_micros(out, fraction, DAY_US)
        }
        Unit::Week => {
            days(out, whole.checked_mul(7)?)?;
            part_of_days(out, 7.0)
        }
        Unit::Month => {
            out.months = out.months.checked_add(i32::try_from(whole).ok()?)?;
            part_of_days(out, 30.0)
        }
        Unit::Year => years(out, 1),
        Unit::Decade => years(out, 10),
        Unit::Century => years(out, 100),
        Unit::Millennium => years(out, 1_000),
    }
}

/// One word of an interval's text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IntervalToken<'a> {
    /// A number, a clock or a `years-months`, with its sign apart.
    Number { negative: bool, text: &'a str },
    Word(&'a str),
}

/// The words of an interval's text: `1day` is two, a sign may stand off its
/// number, and punctuation that is part of neither is passed over.
fn interval_tokens(text: &str) -> Option<Vec<IntervalToken<'_>>> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    let run = |from: usize, keep: fn(&u8) -> bool| from + bytes[from..].iter().take_while(|b| keep(b)).count();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_alphabetic() {
            let end = run(i, u8::is_ascii_alphabetic);
            // `1y2mon` is read there and `1year2mons` is not: only the short
            // units may be followed by a number at once.
            let short = ["d", "dec", "h", "m", "mm", "mon", "s", "y"].iter().any(|u| text[i..end].eq_ignore_ascii_case(u));
            match bytes.get(end) {
                Some(b'-' | b'/' | b'.') => return None,
                Some(b'+' | b'0'..=b'9') if !short => return None,
                _ => {}
            }
            out.push(IntervalToken::Word(&text[i..end]));
            i = end;
            continue;
        }
        let signed = matches!(b, b'+' | b'-');
        let start = if signed { run(i + 1, u8::is_ascii_whitespace) } else { i };
        if bytes.get(start).is_some_and(|b| b.is_ascii_digit() || *b == b'.') {
            let end = run(start, |b| b.is_ascii_digit() || matches!(b, b':' | b'.' | b'-' | b'/'));
            out.push(IntervalToken::Number { negative: b == b'-', text: &text[start..end] });
            i = end;
            continue;
        }
        if signed || !(b.is_ascii_whitespace() || b.is_ascii_punctuation()) {
            return None;
        }
        i += 1;
    }
    Some(out)
}

/// A clock of an interval, in microseconds. Of two fields, `2:03` is hours
/// and minutes; with a fraction, or where the type is `interval minute to
/// second`, minutes and seconds.
fn interval_clock(text: &str, range: u32) -> Result<i64, IntervalFault> {
    use IntervalFault::{OutOfRange, Syntax};
    let whole = |t: &str| -> Result<i64, IntervalFault> {
        if t.is_empty() || !t.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Syntax);
        }
        t.parse().map_err(|_| OutOfRange)
    };
    let (clock, fraction) = match text.split_once('.') {
        Some((clock, digits)) => (clock, Some(digits)),
        None => (text, None),
    };
    let micros = match fraction {
        None | Some("") => 0,
        Some(digits) => {
            whole(&digits[..digits.len().min(18)])?;
            if !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Syntax);
            }
            (format!("0.{digits}").parse::<f64>().map_err(|_| Syntax)? * 1e6).round_ties_even() as i64
        }
    };
    let parts: Vec<&str> = clock.split(':').collect();
    let (hours, minutes, seconds) = match parts.as_slice() {
        [m, s] if range == INTERVAL_MINUTE_TO_SECOND || fraction.is_some() => (0, whole(m)?, whole(s)?),
        [h, m] => (whole(h)?, if m.is_empty() { 0 } else { whole(m)? }, 0),
        [h, m, s] => (whole(h)?, if m.is_empty() { 0 } else { whole(m)? }, whole(s)?),
        _ => return Err(Syntax),
    };
    if minutes > 59 || seconds > 60 {
        return Err(OutOfRange);
    }
    hours
        .checked_mul(3_600_000_000)
        .and_then(|us| us.checked_add(minutes * 60_000_000 + seconds * 1_000_000 + micros))
        .ok_or(OutOfRange)
}

/// `interval minute to second`, as `type_modifier` numbers the ranges.
const INTERVAL_MINUTE_TO_SECOND: u32 = 13;

/// The whole part and the fraction of a number, without its sign.
fn interval_number(text: &str) -> Result<(i64, f64), IntervalFault> {
    let (whole, digits) = text.split_once('.').unwrap_or((text, ""));
    if whole.is_empty() && digits.is_empty() || !whole.bytes().chain(digits.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(IntervalFault::Syntax);
    }
    let value = if whole.is_empty() { 0 } else { whole.parse().map_err(|_| IntervalFault::OutOfRange)? };
    let fraction = if digits.is_empty() { 0.0 } else { format!("0.{digits}").parse().map_err(|_| IntervalFault::Syntax)? };
    Ok((value, fraction))
}

/// Parses a PostgreSQL interval literal.
///
/// What a client or a dump writes: units (`'1 year 2 mons 3 days 04:05:06'`,
/// `'1.5 hours'`), the SQL standard's (`'1-2'`, `'3 4:05:06'`), a clock
/// alone, and ISO 8601 (`'P1Y2M3DT4H5M6S'`).
pub fn parse_interval(text: &str) -> Option<Interval> {
    parse_interval_in(text, 0).ok()
}

/// [`parse_interval`] of a text for `interval <fields>`, `range` numbering
/// the fields as `type_modifier` does, 0 for none. The last field names what
/// a number without a unit is: `'1 2'` is a day and two hours as `day to
/// hour`, and nothing alone.
///
/// Read from its end, as PostgreSQL's `DecodeInterval` reads it: a unit is
/// met before its number, and after a clock or hours the next number is days.
pub fn parse_interval_in(text: &str, range: u32) -> Result<Interval, IntervalFault> {
    use IntervalFault::{OutOfRange, Syntax};
    let text = text.trim();
    if text.starts_with(['P', 'p']) {
        return parse_iso_interval(text);
    }
    if let Some(last) = infinity_word(text) {
        return Ok(Interval::infinite(last));
    }
    let tokens = interval_tokens(text).ok_or(Syntax)?;
    let mut out = Interval::default();
    // The unit of the next number: the word read last, or what follows from
    // the number read last.
    let mut unit: Option<Unit> = None;
    let mut awaits_its_number = false;
    let mut ago = false;
    let mut filled = 0u32;
    for (at, token) in tokens.iter().enumerate().rev() {
        let fills = match *token {
            IntervalToken::Word(word) => {
                if awaits_its_number {
                    return Err(Syntax);
                }
                if word.eq_ignore_ascii_case("ago") {
                    // It turns the whole around, and stands at the end.
                    if at + 1 != tokens.len() || at == 0 {
                        return Err(Syntax);
                    }
                    // `'5 ago'` has no unit, `'1:00 ago'` needs none.
                    if let Some(IntervalToken::Number { text, .. }) = tokens.get(at - 1)
                        && !text.contains([':', '-'])
                    {
                        return Err(Syntax);
                    }
                    ago = true;
                    continue;
                }
                unit = Some(Unit::named(word).ok_or(Syntax)?);
                awaits_its_number = true;
                continue;
            }
            IntervalToken::Number { negative, text } if text.contains(':') => {
                // `'2:00 days'` is no number of days.
                if awaits_its_number {
                    return Err(Syntax);
                }
                let micros = interval_clock(text, range)?;
                out.micros = out.micros.checked_add(if negative { -micros } else { micros }).ok_or(OutOfRange)?;
                unit = Some(Unit::Day);
                CLOCK
            }
            IntervalToken::Number { negative, text } => {
                let sign = if negative { -1 } else { 1 };
                awaits_its_number = false;
                if let Some((years, months)) = text.split_once('-') {
                    let number = |t: &str| -> Result<i64, IntervalFault> {
                        if t.is_empty() || !t.bytes().all(|b| b.is_ascii_digit()) {
                            return Err(Syntax);
                        }
                        t.parse().map_err(|_| OutOfRange)
                    };
                    let (years, months) = (number(years)?, number(months)?);
                    if months >= 12 {
                        return Err(OutOfRange);
                    }
                    let whole = years.checked_mul(12).and_then(|y| y.checked_add(months)).ok_or(OutOfRange)?;
                    add_units(&mut out, sign * whole, 0.0, Unit::Month).ok_or(OutOfRange)?;
                    unit = Some(Unit::Month);
                    Unit::Month.fills(false)
                } else {
                    // `'-.5 days'` is refused there: a sign is followed by a
                    // digit.
                    if negative && text.starts_with('.') {
                        return Err(Syntax);
                    }
                    let (whole, fraction) = interval_number(text)?;
                    let of = unit.unwrap_or(match range {
                        1 => Unit::Year,
                        2 | 7 => Unit::Month,
                        3 => Unit::Day,
                        4 | 8 => Unit::Hour,
                        5 | 9 | 11 => Unit::Minute,
                        _ => Unit::Second,
                    });
                    add_units(&mut out, sign * whole, sign as f64 * fraction, of).ok_or(OutOfRange)?;
                    unit = Some(if of == Unit::Hour { Unit::Day } else { of });
                    of.fills(fraction != 0.0)
                }
            }
        };
        if filled & fills != 0 {
            return Err(Syntax);
        }
        filled |= fills;
    }
    if filled == 0 || awaits_its_number {
        return Err(Syntax);
    }
    if ago {
        out.months = out.months.checked_neg().ok_or(OutOfRange)?;
        out.days = out.days.checked_neg().ok_or(OutOfRange)?;
        out.micros = out.micros.checked_neg().ok_or(OutOfRange)?;
    }
    Ok(out)
}

/// `infinity` with or without a sign, `true` for the later one: PostgreSQL
/// reads it so and has no short form of it. The other front ends' databases
/// have none.
fn infinity_word(text: &str) -> Option<bool> {
    // (`@ infinity` as `@ 1 day`.)
    let text = text.trim_matches(|c: char| c.is_ascii_whitespace() || matches!(c, '@' | ','));
    let (last, word) = match text.as_bytes().first()? {
        b'-' => (false, text[1..].trim_start()),
        b'+' => (true, text[1..].trim_start()),
        _ => (true, text),
    };
    (word.eq_ignore_ascii_case("infinity") && !crate::core::statement_clock::front_end()).then_some(last)
}

/// The number an ISO 8601 interval has at `text`, and what is after it.
fn iso_number(text: &str) -> Result<(i64, f64, &str), IntervalFault> {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    let end = digits.bytes().take_while(|b| b.is_ascii_digit() || *b == b'.').count();
    let (whole, fraction) = interval_number(&digits[..end])?;
    let sign = if text.starts_with('-') { -1 } else { 1 };
    Ok((sign * whole, sign as f64 * fraction, &digits[end..]))
}

/// ISO 8601: `P1Y2M3DT4H5M6S` with its units, the week form `P3W`, and the
/// two without: `P0001-02-03T04:05:06` and `P00010203T040506`.
fn parse_iso_interval(text: &str) -> Result<Interval, IntervalFault> {
    use IntervalFault::{OutOfRange, Syntax};
    // How many digits the number at `text` has before its point.
    let width = |text: &str| text.trim_start_matches('-').bytes().take_while(u8::is_ascii_digit).count();
    let mut out = Interval::default();
    let mut rest = &text[1..];
    if rest.is_empty() {
        return Err(Syntax);
    }
    let (mut in_time, mut seen) = (false, false);
    while !rest.is_empty() {
        if let Some(time) = rest.strip_prefix(['T', 't']) {
            (in_time, seen, rest) = (true, false, time);
            continue;
        }
        let digits = width(rest);
        let (whole, fraction, after) = iso_number(rest)?;
        let mut add = |whole: i64, fraction: f64, unit: Unit| add_units(&mut out, whole, fraction, unit).ok_or(OutOfRange);
        let marker = after.bytes().next().map(|b| b.to_ascii_uppercase());
        let unit = match (marker, in_time) {
            (Some(b'Y'), false) => Unit::Year,
            (Some(b'M'), false) => Unit::Month,
            (Some(b'W'), false) => Unit::Week,
            (Some(b'D'), false) => Unit::Day,
            (Some(b'H'), true) => Unit::Hour,
            (Some(b'M'), true) => Unit::Minute,
            (Some(b'S'), true) => Unit::Second,
            // `YYYYMMDD`, `HHMMSS`, and years or hours alone.
            (None, _) | (Some(b'T'), false) if !seen => {
                if !in_time && digits == 8 {
                    add(whole / 10_000, 0.0, Unit::Year)?;
                    add(whole / 100 % 100, 0.0, Unit::Month)?;
                    add(whole % 100, fraction, Unit::Day)?;
                } else if in_time && digits == 6 {
                    add(whole / 10_000, 0.0, Unit::Hour)?;
                    add(whole / 100 % 100, 0.0, Unit::Minute)?;
                    add(whole % 100, fraction, Unit::Second)?;
                } else {
                    add(whole, fraction, if in_time { Unit::Hour } else { Unit::Year })?;
                }
                rest = after;
                continue;
            }
            // `Y-M-D` and `H:M:S`, each as far as it is written.
            (Some(b'-'), false) | (Some(b':'), true) if !seen => {
                let (mark, units) =
                    if in_time { (':', [Unit::Hour, Unit::Minute, Unit::Second]) } else { ('-', [Unit::Year, Unit::Month, Unit::Day]) };
                add(whole, fraction, units[0])?;
                let mut after = after;
                for unit in &units[1..] {
                    let Some(next) = after.strip_prefix(mark) else { break };
                    let (whole, fraction, left) = iso_number(next)?;
                    add(whole, fraction, *unit)?;
                    after = left;
                }
                if !(after.is_empty() || !in_time && after.starts_with(['T', 't'])) {
                    return Err(Syntax);
                }
                rest = after;
                continue;
            }
            _ => return Err(Syntax),
        };
        add(whole, fraction, unit)?;
        seen = true;
        rest = &after[1..];
    }
    Ok(out)
}

/// `HH:MM[:SS[.ffffff]]`, returning microseconds and whether it was negative.
fn parse_clock(token: &str) -> Option<(i64, bool)> {
    let (negative, body) = match token.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, token.strip_prefix('+').unwrap_or(token)),
    };
    let mut parts = body.split(':');
    let hours: i64 = parts.next()?.parse().ok()?;
    let minutes: i64 = parts.next()?.parse().ok()?;
    let seconds: f64 = match parts.next() {
        Some(s) => s.parse().ok()?,
        None => 0.0,
    };
    if parts.next().is_some() {
        return None;
    }
    let micros = hours.checked_mul(3_600_000_000)?
        + minutes.checked_mul(60_000_000)?
        // Ties to even, as PostgreSQL's `rint` rounds a fraction of a
        // microsecond.
        + (seconds * 1_000_000.0).round_ties_even() as i64;
    Some((if negative { -micros } else { micros }, negative))
}

/// `timestamp - timestamp`, as PostgreSQL's `timestamp_mi` answers it: the
/// difference in microseconds, its whole days moved into the day field
/// (`interval_justify_hours`), so `338 days 09:57:11` rather than
/// `8121:57:11`. Truncating division leaves both fields with the
/// difference's sign, as PostgreSQL's do. The comparison is unchanged
/// ([`interval_sort_key`] counts a day as 24 hours); the text, `extract` and
/// `justify_*` see the days.
pub fn interval_between(micros: i64) -> Interval {
    const DAY: i64 = 86_400_000_000;
    Interval { months: 0, days: (micros / DAY) as i32, micros: micros % DAY }
}

/// `later - earlier` of two instants, an infinity of either included; `None`
/// for one infinity less itself.
pub fn interval_of_instants(later: i64, earlier: i64) -> Option<Interval> {
    let infinity = |us: i64| crate::core::session_zone::is_infinite(us).then_some(us == i64::MAX);
    match (infinity(later), infinity(earlier)) {
        (None, None) => later.checked_sub(earlier).map(interval_between),
        (Some(a), Some(b)) if a == b => None,
        (Some(last), _) => Some(Interval::infinite(last)),
        (None, Some(last)) => Some(Interval::infinite(!last)),
    }
}

/// The 16 bytes PostgreSQL puts on the wire.
pub fn encode_interval(iv: Interval) -> Vec<u8> {
    let mut out = Vec::with_capacity(INTERVAL_LEN);
    out.extend_from_slice(&iv.micros.to_be_bytes());
    out.extend_from_slice(&iv.days.to_be_bytes());
    out.extend_from_slice(&iv.months.to_be_bytes());
    out
}

pub fn decode_interval(bytes: &[u8]) -> Option<Interval> {
    if bytes.len() != INTERVAL_LEN {
        return None;
    }
    Some(Interval {
        micros: be_i64(bytes, 0)?,
        days: be_i32(bytes, 8)?,
        months: be_i32(bytes, 12)?,
    })
}

/// PostgreSQL's `interval_div`: each part divided, the months' fraction
/// carried down into days (thirty a month) and the days' into seconds, each
/// carry rounded to the microsecond (`TSROUND`), as `avg(interval)` and
/// `interval / n` compute it. `None` when the result does not fit.
pub fn interval_div(span: Interval, factor: f64) -> Option<Interval> {
    if factor == 0.0 || factor.is_nan() {
        return None;
    }
    if let Some(last) = span.infinity() {
        return factor.is_finite().then(|| Interval::infinite(last == (factor > 0.0)));
    }
    interval_scaled(span, |x| x / factor)?.finite()
}

/// PostgreSQL's `interval_mul`, `interval * n`: [`interval_div`]'s carries
/// over each part multiplied.
pub fn interval_mul(span: Interval, factor: f64) -> Option<Interval> {
    if factor.is_nan() {
        return None;
    }
    let endless = span.infinity();
    if endless.is_some() || factor.is_infinite() {
        let longer = endless.unwrap_or(interval_sort_key(span) > 0);
        let nothing = factor == 0.0 || (endless.is_none() && interval_sort_key(span) == 0);
        return (!nothing).then(|| Interval::infinite(longer == (factor > 0.0)));
    }
    interval_scaled(span, |x| x * factor)?.finite()
}

fn interval_scaled(span: Interval, scale: impl Fn(f64) -> f64) -> Option<Interval> {
    let tsround = |j: f64| (j * 1_000_000.0).round_ties_even() / 1_000_000.0;
    let month_q = scale(span.months as f64);
    let day_q = scale(span.days as f64);
    let mut months = month_q.trunc();
    let mut days = day_q.trunc();
    let month_remainder_days = tsround((month_q - months) * 30.0);
    let mut sec_remainder = tsround((day_q - days + month_remainder_days - month_remainder_days.trunc()) * 86_400.0);
    if sec_remainder.abs() >= 86_400.0 {
        let whole = (sec_remainder / 86_400.0).trunc();
        days += whole;
        sec_remainder -= whole * 86_400.0;
    }
    days += month_remainder_days.trunc();
    let micros = (scale(span.micros as f64) + sec_remainder * 1_000_000.0).round_ties_even();
    if !(i32::MIN as f64..=i32::MAX as f64).contains(&months) || !(i32::MIN as f64..=i32::MAX as f64).contains(&days) {
        return None;
    }
    if !(micros >= i64::MIN as f64 && micros < i64::MAX as f64) {
        return None;
    }
    months = months.trunc();
    Some(Interval { months: months as i32, days: days as i32, micros: micros as i64 })
}

/// Moves an instant by an interval, months first and calendar-aware.
///
/// A month is not a fixed number of microseconds — adding one to 31 January
/// lands on 28 February, not on 3 March — so the months are applied to the
/// calendar date, then the days, then the microseconds. That is the order
/// PostgreSQL applies them in, and the order matters: `'1 month 1 day'` added
/// to 31 January is 1 March, while a day-first reading gives 2 March.
/// The first microsecond PostgreSQL's `timestamp` holds, 4714-11-24 BC
/// 00:00, since the Unix epoch. Its end, 294277 AD, is past `i64`.
pub const MIN_TIMESTAMP_US: i64 = -210_866_803_200_000_000;

/// `us` when PostgreSQL's `timestamp` can hold it: `now() - make_interval(secs
/// => 1099511627776)` was year -32816, where PostgreSQL says "timestamp out
/// of range" (22008).
pub fn timestamp_in_range(us: i64) -> Option<i64> {
    (us >= MIN_TIMESTAMP_US).then_some(us)
}

/// [`shift_timestamp`] within PostgreSQL's range.
pub fn moved_timestamp(micros_since_epoch: i64, span: Interval) -> Option<i64> {
    // `i64::MIN` is only ever the earlier infinity.
    shift_timestamp(micros_since_epoch, span).filter(|us| *us == i64::MIN || *us >= MIN_TIMESTAMP_US)
}

/// An infinity, of the instant or of the interval, is where it ends; `None`
/// for the two against each other.
pub fn shift_timestamp(micros_since_epoch: i64, span: Interval) -> Option<i64> {
    let endless = crate::core::session_zone::is_infinite(micros_since_epoch).then_some(micros_since_epoch == i64::MAX);
    match (endless, span.infinity()) {
        (None, None) => {}
        (Some(a), Some(b)) if a != b => return None,
        (Some(last), _) | (_, Some(last)) => return Some(if last { i64::MAX } else { i64::MIN }),
    }
    let mut days = micros_since_epoch.div_euclid(86_400_000_000);
    let time_of_day = micros_since_epoch.rem_euclid(86_400_000_000);

    if span.months != 0 {
        let (year, month, day) = civil_from_days(days);
        let total = year * 12 + (month as i64 - 1) + span.months as i64;
        let new_year = total.div_euclid(12);
        let new_month = (total.rem_euclid(12) + 1) as u32;
        // A day the target month does not have is clamped to its last, which is
        // what PostgreSQL does — 31 January plus a month is 28 February.
        let last = days_in_month(new_year, new_month);
        days = days_from_civil(new_year, new_month, day.min(last));
    }

    days = days.checked_add(span.days as i64)?;
    days.checked_mul(86_400_000_000)?
        .checked_add(time_of_day)?
        .checked_add(span.micros)
        .filter(|us| !crate::core::session_zone::is_infinite(*us))
}

/// Days in a month, leap years included.
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            if leap { 29 } else { 28 }
        }
        _ => 30,
    }
}

/// A single number that orders two intervals the way PostgreSQL orders them.
///
/// PostgreSQL compares intervals by converting to microseconds with a month
/// taken as thirty days — an approximation it makes knowingly, since the true
/// answer depends on which month. Reproducing the approximation is what keeps
/// `ORDER BY duration` agreeing with the same query run against PostgreSQL.
pub fn interval_sort_key(iv: Interval) -> i128 {
    (iv.months as i128) * 30 * 86_400_000_000
        + (iv.days as i128) * 86_400_000_000
        + iv.micros as i128
}

/// PostgreSQL's default (`postgres`) interval output, e.g.
/// `1 year 2 mons 3 days 04:05:06`, as its `EncodeInterval` writes it: a unit
/// is plural unless its value is exactly 1 (`-1 mons`), and a part that is
/// not negative right after one that is carries a `+` (`-5 days +01:00:00`,
/// `1 year -2 mons +3 days`). Without the sign the text read back as a
/// different interval: `-5 days 01:00:00` is minus five days and one hour.
pub fn format_interval(bytes: &[u8]) -> Option<String> {
    let iv = decode_interval(bytes)?;
    if let Some(last) = iv.infinity() {
        return Some(if last { "infinity" } else { "-infinity" }.to_string());
    }
    let mut out = String::new();
    let (mut is_zero, mut is_before) = (true, false);
    let mut part = |value: i64, unit: &str, out: &mut String| {
        if value == 0 {
            return;
        }
        if !is_zero {
            out.push(' ');
        }
        if is_before && value > 0 {
            out.push('+');
        }
        out.push_str(&format!("{} {}{}", value, unit, if value != 1 { "s" } else { "" }));
        is_before = value < 0;
        is_zero = false;
    };
    // C's division, toward zero, as `interval2itm` splits the months.
    part((iv.months / 12) as i64, "year", &mut out);
    part((iv.months % 12) as i64, "mon", &mut out);
    part(iv.days as i64, "day", &mut out);

    if is_zero || iv.micros != 0 {
        let negative = iv.micros < 0;
        let magnitude = iv.micros.unsigned_abs();
        let hours = magnitude / 3_600_000_000;
        let minutes = (magnitude % 3_600_000_000) / 60_000_000;
        let seconds = (magnitude % 60_000_000) / 1_000_000;
        let frac = magnitude % 1_000_000;
        if !is_zero {
            out.push(' ');
        }
        out.push_str(if negative { "-" } else if is_before { "+" } else { "" });
        out.push_str(&format!("{:02}:{:02}:{:02}", hours, minutes, seconds));
        if frac != 0 {
            out.push_str(format!(".{:06}", frac).trim_end_matches('0'));
        }
    }
    Some(out)
}

// ------------------------------------------------------------- MAC ADDRESS

/// Parses a MAC address into `WIDTH` octets.
///
/// Every separator style PostgreSQL accepts is taken — `:`, `-`, `.` and none
/// at all — by reading hex digits and ignoring the punctuation between them.
/// The digit count, not the punctuation, is what decides whether the input fits
/// the column.
pub fn parse_macaddr<const WIDTH: usize>(text: &str) -> Option<[u8; WIDTH]> {
    let mut out = [0u8; WIDTH];
    let mut nibbles = 0usize;
    let mut high: Option<u8> = None;

    for c in text.trim().chars() {
        match c {
            ':' | '-' | '.' | ' ' => continue,
            _ => {}
        }
        let digit = c.to_digit(16)? as u8;
        match high {
            None => high = Some(digit),
            Some(hi) => {
                let index = nibbles / 2;
                if index >= WIDTH {
                    return None;
                }
                out[index] = (hi << 4) | digit;
                high = None;
            }
        }
        nibbles += 1;
    }

    if high.is_some() || nibbles != WIDTH * 2 {
        return None;
    }
    Some(out)
}

/// The canonical `08:00:2b:01:02:03` form.
pub fn format_macaddr(bytes: &[u8]) -> String {
    // A nibble table into a buffer sized once, rather than a `String` per
    // byte and a `Vec` to join them.
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 3);
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 {
            out.push(':');
        }
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod format_macaddr_tests {
    #[test]
    fn matches_the_per_byte_format() {
        for len in [0usize, 1, 6, 8] {
            let bytes: Vec<u8> = (0..len as u8).map(|i| i.wrapping_mul(53).wrapping_add(7)).collect();
            let expected = bytes
                .iter()
                .map(|b| format!("{:02x}", b))
                .collect::<Vec<_>>()
                .join(":");
            assert_eq!(super::format_macaddr(&bytes), expected);
        }
        assert_eq!(super::format_macaddr(&[0x08, 0x00, 0x2b, 0x01, 0x02, 0xff]), "08:00:2b:01:02:ff");
    }
}

// -------------------------------------------------------------- BIT STRING

/// Parses `'10110'` into PostgreSQL's binary bit-string layout: an `i32`
/// big-endian bit count, then the bits packed most-significant-first with the
/// final byte zero-padded.
///
/// `declared` is the column's `BIT(n)` width. A fixed-width bit string is
/// zero-*extended* to it, which is what PostgreSQL does on input; `BIT VARYING`
/// passes `None` and keeps whatever length it was given.
pub fn parse_bit_string(text: &str, declared: Option<u32>) -> Option<Vec<u8>> {
    let text = text.trim();
    // `B'1010'` and `X'ff'` prefixes, as a literal may carry them.
    let (text, hex) = if let Some(rest) = text.strip_prefix(['b', 'B']) {
        (strip_quotes(rest), false)
    } else if let Some(rest) = text.strip_prefix(['x', 'X']) {
        (strip_quotes(rest), true)
    } else {
        (text, false)
    };

    let mut bits: Vec<bool> = Vec::new();
    if hex {
        for c in text.chars() {
            let digit = c.to_digit(16)?;
            for shift in (0..4).rev() {
                bits.push((digit >> shift) & 1 == 1);
            }
        }
    } else {
        for c in text.chars() {
            match c {
                '0' => bits.push(false),
                '1' => bits.push(true),
                _ => return None,
            }
        }
    }

    if let Some(width) = declared {
        let width = width as usize;
        if bits.len() > width {
            return None;
        }
        bits.resize(width, false);
    }

    Some(encode_bits(&bits))
}

fn encode_bits(bits: &[bool]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + bits.len().div_ceil(8));
    out.extend_from_slice(&(bits.len() as i32).to_be_bytes());
    let mut byte = 0u8;
    for (i, bit) in bits.iter().enumerate() {
        if *bit {
            byte |= 0x80 >> (i % 8);
        }
        if i % 8 == 7 {
            out.push(byte);
            byte = 0;
        }
    }
    if bits.len() % 8 != 0 {
        out.push(byte);
    }
    out
}

/// The number of bits a stored bit string holds; `None` for bytes that are
/// not one.
pub fn bit_count(bytes: &[u8]) -> Option<u32> {
    let count = u32::try_from(be_i32(bytes, 0)?).ok()?;
    (bytes.len() - 4 == (count as usize).div_ceil(8)).then_some(count)
}

/// A stored bit string cast to `bit(n)` (`fixed`: cut at the right, or
/// zeros added there) or `bit varying(n)` (cut only). `None` when it is
/// already as the type has it.
pub fn resize_bits(bytes: &[u8], n: u32, fixed: bool) -> Option<Vec<u8>> {
    let count = bit_count(bytes)?;
    if count == n || (!fixed && count < n) {
        return None;
    }
    let mut out = (n as i32).to_be_bytes().to_vec();
    let size = (n as usize).div_ceil(8);
    out.extend_from_slice(&bytes[4..][..size.min(bytes.len() - 4)]);
    out.resize(4 + size, 0);
    // The bits past the last one are zeros, as they are in every bit string.
    if n % 8 != 0
        && let Some(last) = out.last_mut()
    {
        *last &= 0xFFu8 << (8 - n % 8);
    }
    Some(out)
}

/// An integer cast to `bit(n)`: its low `n` bits, with its
/// sign repeated above them when there are more.
pub fn bits_of_integer(value: i64, n: u32) -> Vec<u8> {
    let bits: Vec<bool> = (0..n).rev().map(|at| (value >> at.min(63)) & 1 == 1).collect();
    encode_bits(&bits)
}

/// A stored bit string cast to an integer of `width` bits, as `bittoint4` and
/// `bittoint8` read it: its bits, so 32 of them can be negative. `None` when
/// it has more.
pub fn integer_of_bits(bytes: &[u8], width: u32) -> Option<i64> {
    let count = bit_count(bytes).filter(|n| *n <= width && *n <= 64)?;
    let all = bytes[4..].iter().fold(0u64, |all, b| (all << 8) | u64::from(*b));
    let value = all >> ((bytes.len() - 4) as u32 * 8 - count);
    Some(if width == 32 { i64::from(value as u32 as i32) } else { value as i64 })
}

/// A stored bit string assigned to a column of `n` bits: refused when it is
/// of another length than `bit(n)` (22026), or longer than `bit varying(n)`
/// (22001). Zeros past the length are no exception, as spaces are for text.
pub fn check_bit_length(bytes: &[u8], n: u32, fixed: bool) -> Result<(), String> {
    match bit_count(bytes) {
        Some(count) if fixed && count != n => Err(format!("bit string length {count} does not match type bit({n})")),
        Some(count) if !fixed && count > n => Err(format!("bit string too long for type bit varying({n})")),
        _ => Ok(()),
    }
}

pub fn format_bit_string(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        return Some(String::new());
    }
    let length = be_i32(bytes, 0)?;
    if length < 0 {
        return None;
    }
    let length = length as usize;
    let payload = bytes.get(4..)?;
    if payload.len() < length.div_ceil(8) {
        return None;
    }
    let mut out = String::with_capacity(length);
    for i in 0..length {
        let byte = payload[i / 8];
        out.push(if byte & (0x80 >> (i % 8)) != 0 {
            '1'
        } else {
            '0'
        });
    }
    Some(out)
}

// ------------------------------------------------------- DATE / TIME / TIMETZ

/// Parses `YYYY-MM-DD` into days from the PostgreSQL epoch.
///
/// A timestamp is accepted too and its time of day dropped, because that is
/// what an assignment to a `DATE` column does in PostgreSQL and a client
/// sending `'2026-08-26 00:00:00'` for a date should not be an error.
///
/// ` BC` at the end is the era (`'0044-03-15 BC'`). It was dropped with the
/// time of day, so 4713 BC was stored as the year 4713.
pub fn parse_date(text: &str) -> Option<i32> {
    parse_iso_date(text).or_else(|| parse_written_date(text)).or_else(|| crate::core::date_input::read_date(text))
}

/// The day a quoted constant under `::date` is, as text: `'2024-01-02
/// 10:15'::date` is the 2nd at midnight wherever a timestamp meets it.
pub(crate) fn day_text(text: &str) -> Option<String> {
    format_date(&parse_date(text)?.to_be_bytes())
}

/// A date in the other spellings PostgreSQL's `date_in` reads, under the
/// `MDY` order every session here has: `Jan 2 2024`, `2 January 2024`,
/// `January 2, 2024`, `2024-Jan-02`, `20240102`, `240102`, `1/2/2024`,
/// `2024/1/2`, `2024.1.2` and `2024-002`, `2024/002`, `2024.002` (the day of
/// the year, whose 366th is the next year's first in a year of 365). A year between marks has
/// four digits: how a short one is filled up is not a guess to make here. A
/// time after it is dropped,
/// as [`parse_iso_date`] drops one.
pub(crate) fn parse_written_date(text: &str) -> Option<i32> {
    let text = text.trim();
    if text.len() > 64 || !text.is_ascii() {
        return None;
    }
    let number = |word: &str, most: usize| -> Option<i64> {
        ((1..=most).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_digit())).then(|| word.parse().ok()).flatten()
    };
    let year = |word: &str| (word.len() == 4).then(|| number(word, 4)).flatten().filter(|y| *y > 0);
    let month_named = |word: &str| -> Option<i64> {
        const NAMES: [&str; 12] = [
            "january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december",
        ];
        let word = word.to_ascii_lowercase();
        if word == "sept" {
            return Some(9);
        }
        NAMES.iter().position(|name| *name == word || (word.len() == 3 && name.starts_with(word.as_str()))).map(|at| at as i64 + 1)
    };
    let mut words: Vec<&str> = text.split(|c: char| c.is_ascii_whitespace() || c == ',').filter(|w| !w.is_empty()).collect();
    // `10:00`, `3:04:05.5`: the time of day.
    if words.len() > 1 && words[words.len() - 1].contains(':') {
        let zone_free = strip_zone(words[words.len() - 1]).0;
        let (micros, negative) = parse_clock(zone_free)?;
        if negative || !(0..=86_400_000_000).contains(&micros) {
            return None;
        }
        words.pop();
    }
    // Year, month, day; an order with a month's name says itself.
    let named = |a: &str, b: &str, c: &str| -> Option<(i64, i64, i64)> {
        if let Some(month) = month_named(b) {
            return match year(a) {
                Some(y) => Some((y, month, number(c, 2)?)),
                None => Some((year(c)?, month, number(a, 2)?)),
            };
        }
        Some((year(c)?, month_named(a)?, number(b, 2)?))
    };
    let (y, m, d) = match words.as_slice() {
        [a, b, c] => named(a, b, c)?,
        // The month and the day are the last four digits, whatever the year
        // has: two of them are 1970 to 2069. The MySQL and SQL Server
        // protocols fill a short year by rules of their own.
        [one] if (6..=14).contains(&one.len()) && one.bytes().all(|b| b.is_ascii_digit()) => {
            if one.len() != 8 && crate::core::statement_clock::front_end() {
                return None;
            }
            let (years, rest) = one.split_at(one.len() - 4);
            let y = match number(years, 10)? {
                short if years.len() == 2 => short + if short < 70 { 2000 } else { 1900 },
                // PostgreSQL's last date is in 5874897.
                full if (1..=5_874_897).contains(&full) => full,
                _ => return None,
            };
            (y, number(&rest[..2], 2)?, number(&rest[2..], 2)?)
        }
        [one] => {
            // One mark throughout where it is a dot. The MySQL and SQL Server
            // protocols read a dot by rules of their own.
            let dotted = one.contains('.');
            if dotted && (one.contains(['-', '/']) || crate::core::statement_clock::front_end()) {
                return None;
            }
            let parts: Vec<&str> = one.split(['-', '/', '.']).collect();
            match parts.as_slice() {
                [a, b, c] => match named(a, b, c) {
                    Some(found) => found,
                    None => match year(a) {
                        Some(y) => (y, number(b, 2)?, number(c, 2)?),
                        None => (year(c)?, number(a, 2)?, number(b, 2)?),
                    },
                },
                // The day of the year.
                [a, b] if b.len() == 3 => {
                    let (y, nth) = (year(a)?, number(b, 3)?);
                    let first = days_from_civil(y, 1, 1);
                    // PostgreSQL counts to 366 in every year.
                    let past = first + nth > days_from_civil(y + 1, 1, 1);
                    if !(1..=366).contains(&nth) || (past && crate::core::statement_clock::front_end()) {
                        return None;
                    }
                    return i32::try_from(first + nth - 1 - PG_EPOCH_DAYS as i64).ok();
                }
                _ => return None,
            }
        }
        _ => return None,
    };
    let (m, d) = (u32::try_from(m).ok()?, u32::try_from(d).ok()?);
    if !(1..=12).contains(&m) || d < 1 || d > crate::core::value_codec::days_in_month(y, m) {
        return None;
    }
    i32::try_from(days_from_civil(y, m, d) - PG_EPOCH_DAYS as i64).ok()
}

/// [`parse_date`] for `YYYY-MM-DD`, the spelling nearly every date comes in.
fn parse_iso_date(text: &str) -> Option<i32> {
    let (text, bc) = crate::core::value_codec::split_era(text.trim());
    let date_part = text.split([' ', 'T']).next()?;
    // A zone after it (`2026-01-01+02`, `2026-01-01Z`) is dropped too, once
    // it reads as one.
    let date_part = match date_part.split_once('+') {
        Some((date, zone)) => {
            let zoned = zone.starts_with(|c: char| c.is_ascii_digit()) && zone.bytes().all(|b| b.is_ascii_digit() || b == b':');
            if !zoned {
                return None;
            }
            date
        }
        None => date_part.strip_suffix(['Z', 'z']).unwrap_or(date_part),
    };
    let mut parts = date_part.split('-');
    // A leading `-` is a BC year; the split then yields an empty first field.
    let (negative, first) = match parts.next()? {
        "" => (true, parts.next()?),
        other => (false, other),
    };
    let year: i64 = first.parse().ok()?;
    let year = crate::core::value_codec::year_of_era(if negative { -year } else { year }, bc)?;
    let month: u32 = parts.next()?.parse().ok()?;
    let day: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    // `2026-02-30` is refused, not rolled over to 2 March.
    if day > crate::core::value_codec::days_in_month(year, month) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    // PostgreSQL's first day is 4714-11-24 BC.
    if bc && days < MIN_TIMESTAMP_US / 86_400_000_000 {
        return None;
    }
    i32::try_from(days - PG_EPOCH_DAYS as i64).ok()
}

pub fn format_date(bytes: &[u8]) -> Option<String> {
    let days = be_i32(bytes, 0)?;
    // PostgreSQL's infinities are the ends of the range.
    match days {
        i32::MAX => return Some("infinity".to_string()),
        i32::MIN => return Some("-infinity".to_string()),
        _ => {}
    }
    Some(crate::core::value_codec::format_day(days as i64 + PG_EPOCH_DAYS as i64))
}

/// The time of day in a text of several words, when it is the word after a
/// date and nothing but an era follows it. Any other such text is taken apart
/// by `date_input::read_clock`: `Mon 10:00` is no time.
fn clock_after_day(text: &str) -> Option<&str> {
    let mut words = text.split(' ');
    let (day, clock) = (words.next()?, words.next()?);
    // What the MySQL and SQL Server protocols take is theirs to say.
    if crate::core::statement_clock::front_end() {
        return Some(clock);
    }
    let ends = match (words.next(), words.next()) {
        (None, _) => true,
        (Some(era), None) => era.eq_ignore_ascii_case("BC") || era.eq_ignore_ascii_case("AD"),
        _ => false,
    };
    let is_day = (day.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'/'))
        && (parse_iso_date(day).is_some() || parse_written_date(day).is_some()))
        || crate::core::date_input::julian_day(day).is_some();
    (ends && is_day).then_some(clock)
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
pub fn parse_time(text: &str) -> Option<i64> {
    let text = text.trim();
    // Tolerate a full timestamp, taking its time of day.
    let clock = if text.contains(' ') {
        // An empty one is no time as it stands, so the words are read below.
        clock_after_day(text).unwrap_or("")
    } else if text.len() > 10 && text.as_bytes().get(10) == Some(&b'T') {
        &text[11..]
    } else {
        text
    };
    let micros = match parse_clock(strip_zone(clock).0) {
        Some((_, true)) => return None,
        Some((micros, false)) => micros,
        // `1000`, `100000`, `10:00 PM`.
        None => crate::core::date_input::read_clock(text)?.0,
    };
    // (`24:00` is a time of its own.)
    (0..=86_400_000_000).contains(&micros).then_some(micros)
}

pub fn format_time(bytes: &[u8]) -> Option<String> {
    let micros = be_i64(bytes, 0)?;
    Some(format_time_of_day(micros))
}

fn format_time_of_day(micros: i64) -> String {
    let hours = micros / 3_600_000_000;
    let minutes = (micros % 3_600_000_000) / 60_000_000;
    let seconds = (micros % 60_000_000) / 1_000_000;
    let frac = micros % 1_000_000;
    let mut out = format!("{:02}:{:02}:{:02}", hours, minutes, seconds);
    if frac != 0 {
        out.push_str(format!(".{:06}", frac).trim_end_matches('0'));
    }
    out
}

/// Splits a trailing UTC offset off a time, returning the offset in seconds
/// *east* of Greenwich — the sign the text form prints.
fn strip_zone(text: &str) -> (&str, Option<i32>) {
    let text = text.trim();
    if let Some(rest) = text.strip_suffix(['Z', 'z']) {
        return (rest, Some(0));
    }
    // Scan from the right for the sign that begins the offset, which cannot be
    // the first character of a time.
    let bytes = text.as_bytes();
    for i in (1..bytes.len()).rev() {
        if bytes[i] == b'+' || bytes[i] == b'-' {
            let (body, zone) = text.split_at(i);
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            let zone = &zone[1..];
            // `+0530`.
            if zone.len() == 4 && zone.bytes().all(|b| b.is_ascii_digit()) {
                let of = |at: usize| zone[at..at + 2].parse::<i32>().unwrap_or(0);
                return (body, Some(sign * (of(0) * 3600 + of(2) * 60)));
            }
            let mut parts = zone.split(':');
            let hours: i32 = match parts.next().and_then(|h| h.parse().ok()) {
                Some(h) => h,
                None => return (text, None),
            };
            let minutes: i32 = parts.next().and_then(|m| m.parse().ok()).unwrap_or(0);
            let seconds: i32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            return (body, Some(sign * (hours * 3600 + minutes * 60 + seconds)));
        }
    }
    (text, None)
}

/// The offset a time of day written without one has in the session's zone: on
/// the date written before it, or today, as PostgreSQL reads it.
fn session_offset_at(text: &str, micros: i64) -> Option<i32> {
    let zone = crate::core::session_zone::current();
    if zone.is_utc() {
        return Some(0);
    }
    const DAY: i64 = 86_400_000_000;
    let written = text.split_once(' ').and_then(|(date, _)| {
        let day = parse_date(date).map(|d| i64::from(d) + i64::from(PG_EPOCH_DAYS));
        day.or_else(|| crate::core::date_input::julian_day(date))
    });
    let day = written.unwrap_or_else(|| zone.to_local(crate::core::statement_clock::transaction_us()).div_euclid(DAY));
    let wall = day.checked_mul(DAY)?.checked_add(micros)?;
    i32::try_from((wall - zone.to_utc(wall)) / 1_000_000).ok()
}

/// Parses a `TIMETZ` into its 12 wire bytes.
///
/// The stored offset is seconds *west* of Greenwich, negated from the text
/// form, because that is the convention PostgreSQL's binary format uses. Both
/// halves are kept: normalising to UTC would make `13:45+02` and `11:45+00`
/// indistinguishable, and PostgreSQL prints them differently.
pub fn parse_timetz(text: &str) -> Option<Vec<u8>> {
    let text = text.trim();
    let clock = if text.contains(' ') {
        clock_after_day(text).unwrap_or("")
    } else {
        text
    };
    let (body, zone) = strip_zone(clock);
    let (micros, zone) = match parse_clock(body) {
        Some((_, true)) => return None,
        // A zone may be a word of its own (`2024-07-01 10:00 Europe/Sofia`).
        Some((micros, false))
            if zone.is_some() || !crate::core::statement_clock::front_end() || text.split_ascii_whitespace().count() < 3 =>
        {
            (micros, zone)
        }
        _ => {
            let (micros, east) = crate::core::date_input::read_clock(text)?;
            (micros, east.and_then(|east| i32::try_from(east).ok()))
        }
    };
    if !(0..=86_400_000_000).contains(&micros) {
        return None;
    }
    let offset_east = match zone {
        Some(east) => east,
        None => session_offset_at(text, micros)?,
    };
    let mut out = Vec::with_capacity(TIMETZ_LEN);
    out.extend_from_slice(&micros.to_be_bytes());
    out.extend_from_slice(&(-offset_east).to_be_bytes());
    Some(out)
}

pub fn format_timetz(bytes: &[u8]) -> Option<String> {
    let micros = be_i64(bytes, 0)?;
    let offset_west = be_i32(bytes, 8)?;
    let offset_east = offset_west.checked_neg()?;
    let sign = if offset_east < 0 { '-' } else { '+' };
    let magnitude = offset_east.abs();
    let hours = magnitude / 3600;
    let minutes = (magnitude % 3600) / 60;
    let mut out = format_time_of_day(micros);
    out.push(sign);
    out.push_str(&format!("{:02}", hours));
    let seconds = magnitude % 60;
    if minutes != 0 || seconds != 0 {
        out.push_str(&format!(":{:02}", minutes));
    }
    // An offset before standard time (`+01:33:16`).
    if seconds != 0 {
        out.push_str(&format!(":{:02}", seconds));
    }
    Some(out)
}

/// A `TIMETZ`'s instant in UTC, for ordering. PostgreSQL sorts `timetz` by the
/// UTC-normalised time and only then by the offset.
pub fn timetz_sort_key(bytes: &[u8]) -> Option<(i64, i32)> {
    let micros = be_i64(bytes, 0)?;
    let offset_west = be_i32(bytes, 8)?;
    Some((micros + offset_west as i64 * 1_000_000, offset_west))
}

// -------------------------------------------------------------- GEOMETRIC

/// Parses a list of `f64` out of a geometric literal, ignoring the bracketing
/// punctuation PostgreSQL allows to vary.
///
/// `'(1,2)'`, `'1,2'`, `'[(0,0),(1,1)]'` and `'<(5,5),20>'` all reduce to their
/// numbers, and the type decides how many it needs. Doing it this way is what
/// lets one reader serve all seven types without a grammar per type.
fn parse_coordinates(text: &str) -> Option<Vec<f64>> {
    let mut out = Vec::new();
    let mut current = String::new();
    for c in text.trim().chars() {
        match c {
            '(' | ')' | '[' | ']' | '<' | '>' | '{' | '}' | ',' | ' ' | '\t' => {
                if !current.is_empty() {
                    out.push(current.parse().ok()?);
                    current.clear();
                }
            }
            _ => current.push(c),
        }
    }
    if !current.is_empty() {
        out.push(current.parse().ok()?);
    }
    Some(out)
}

/// `point(x, y)`'s value: as `parse_point` stores `'(x,y)'`.
pub fn encode_point(x: f64, y: f64) -> Vec<u8> {
    encode_f64s(&[x, y])
}

fn encode_f64s(values: &[f64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 8);
    for v in values {
        out.extend_from_slice(&v.to_be_bytes());
    }
    out
}

fn decode_f64s(bytes: &[u8], at: usize, count: usize) -> Option<Vec<f64>> {
    // PATH and POLYGON carry their own point count, so check that the bytes
    // are there before reserving room for them: a corrupt count of two billion
    // points reserved 30 GB, which aborts the process where the memory is not
    // there to overcommit.
    if bytes.len() < count.checked_mul(8)?.checked_add(at)? {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(be_f64(bytes, at + i * 8)?);
    }
    Some(out)
}

/// `POINT`: two `f64`, big-endian.
pub fn parse_point(text: &str) -> Option<Vec<u8>> {
    let coords = parse_coordinates(text)?;
    if coords.len() != 2 {
        return None;
    }
    Some(encode_f64s(&coords))
}

pub fn format_point(bytes: &[u8]) -> Option<String> {
    let c = decode_f64s(bytes, 0, 2)?;
    Some(format!("({},{})", format_f64(c[0]), format_f64(c[1])))
}

/// `LSEG`: the two endpoints.
pub fn parse_lseg(text: &str) -> Option<Vec<u8>> {
    let coords = parse_coordinates(text)?;
    if coords.len() != 4 {
        return None;
    }
    Some(encode_f64s(&coords))
}

pub fn format_lseg(bytes: &[u8]) -> Option<String> {
    let c = decode_f64s(bytes, 0, 4)?;
    Some(format!(
        "[({},{}),({},{})]",
        format_f64(c[0]),
        format_f64(c[1]),
        format_f64(c[2]),
        format_f64(c[3])
    ))
}

/// `BOX`: two corners. PostgreSQL normalises them so the first is the upper
/// right, which is what makes two boxes written corner-swapped compare equal.
pub fn parse_box(text: &str) -> Option<Vec<u8>> {
    let c = parse_coordinates(text)?;
    if c.len() != 4 {
        return None;
    }
    let (x1, x2) = if c[0] >= c[2] {
        (c[0], c[2])
    } else {
        (c[2], c[0])
    };
    let (y1, y2) = if c[1] >= c[3] {
        (c[1], c[3])
    } else {
        (c[3], c[1])
    };
    Some(encode_f64s(&[x1, y1, x2, y2]))
}

pub fn format_box(bytes: &[u8]) -> Option<String> {
    let c = decode_f64s(bytes, 0, 4)?;
    Some(format!(
        "({},{}),({},{})",
        format_f64(c[0]),
        format_f64(c[1]),
        format_f64(c[2]),
        format_f64(c[3])
    ))
}

/// `LINE`: the coefficients of `Ax + By + C = 0`.
///
/// Written as two points, which is the form PostgreSQL accepts and the one a
/// person writes, the coefficients are derived from them.
pub fn parse_line(text: &str) -> Option<Vec<u8>> {
    let c = parse_coordinates(text)?;
    match c.len() {
        3 => Some(encode_f64s(&c)),
        4 => {
            let (x1, y1, x2, y2) = (c[0], c[1], c[2], c[3]);
            if x1 == x2 && y1 == y2 {
                return None;
            }
            let a = y2 - y1;
            let b = x1 - x2;
            let cc = -(a * x1 + b * y1);
            Some(encode_f64s(&[a, b, cc]))
        }
        _ => None,
    }
}

pub fn format_line(bytes: &[u8]) -> Option<String> {
    let c = decode_f64s(bytes, 0, 3)?;
    Some(format!(
        "{{{},{},{}}}",
        format_f64(c[0]),
        format_f64(c[1]),
        format_f64(c[2])
    ))
}

/// `CIRCLE`: centre and radius, `<(x,y),r>`.
pub fn parse_circle(text: &str) -> Option<Vec<u8>> {
    let c = parse_coordinates(text)?;
    if c.len() != 3 || c[2] < 0.0 {
        return None;
    }
    Some(encode_f64s(&c))
}

pub fn format_circle(bytes: &[u8]) -> Option<String> {
    let c = decode_f64s(bytes, 0, 3)?;
    Some(format!(
        "<({},{}),{}>",
        format_f64(c[0]),
        format_f64(c[1]),
        format_f64(c[2])
    ))
}

/// `PATH`: a closedness flag, a point count, then the points.
///
/// Square brackets are an open path and parentheses a closed one, which is the
/// only thing distinguishing the two in the text form.
pub fn parse_path(text: &str) -> Option<Vec<u8>> {
    let trimmed = text.trim();
    let closed = !trimmed.starts_with('[');
    let coords = parse_coordinates(trimmed)?;
    if coords.is_empty() || coords.len() % 2 != 0 {
        return None;
    }
    let points = coords.len() / 2;
    let mut out = Vec::with_capacity(5 + coords.len() * 8);
    out.push(if closed { 1 } else { 0 });
    out.extend_from_slice(&(points as i32).to_be_bytes());
    out.extend_from_slice(&encode_f64s(&coords));
    Some(out)
}

pub fn format_path(bytes: &[u8]) -> Option<String> {
    let closed = *bytes.first()? != 0;
    let points = be_i32(bytes, 1)?;
    if points < 0 {
        return None;
    }
    let coords = decode_f64s(bytes, 5, points as usize * 2)?;
    let body = coords
        .chunks(2)
        .map(|p| format!("({},{})", format_f64(p[0]), format_f64(p[1])))
        .collect::<Vec<_>>()
        .join(",");
    Some(if closed {
        format!("({})", body)
    } else {
        format!("[{}]", body)
    })
}

/// `POLYGON`: a point count then the points. Always closed, so it carries no
/// flag.
pub fn parse_polygon(text: &str) -> Option<Vec<u8>> {
    let coords = parse_coordinates(text)?;
    if coords.is_empty() || coords.len() % 2 != 0 {
        return None;
    }
    let points = coords.len() / 2;
    let mut out = Vec::with_capacity(4 + coords.len() * 8);
    out.extend_from_slice(&(points as i32).to_be_bytes());
    out.extend_from_slice(&encode_f64s(&coords));
    Some(out)
}

pub fn format_polygon(bytes: &[u8]) -> Option<String> {
    let points = be_i32(bytes, 0)?;
    if points < 0 {
        return None;
    }
    let coords = decode_f64s(bytes, 4, points as usize * 2)?;
    let body = coords
        .chunks(2)
        .map(|p| format!("({},{})", format_f64(p[0]), format_f64(p[1])))
        .collect::<Vec<_>>()
        .join(",");
    Some(format!("({})", body))
}

/// The points of any geometric value, for the operators that work on all of
/// them. `None` for a `LINE`, whose stored form is coefficients rather than
/// points.
pub fn geometry_points(db_type: &DbType, bytes: &[u8]) -> Option<Vec<(f64, f64)>> {
    let coords = match db_type {
        DbType::POINT => decode_f64s(bytes, 0, 2)?,
        DbType::LSEG | DbType::BOX => decode_f64s(bytes, 0, 4)?,
        DbType::CIRCLE => {
            let c = decode_f64s(bytes, 0, 3)?;
            vec![c[0], c[1]]
        }
        DbType::PATH => {
            let points = be_i32(bytes, 1)?.max(0) as usize;
            decode_f64s(bytes, 5, points * 2)?
        }
        DbType::POLYGON => {
            let points = be_i32(bytes, 0)?.max(0) as usize;
            decode_f64s(bytes, 4, points * 2)?
        }
        _ => return None,
    };
    Some(
        coords
            .chunks(2)
            .filter(|c| c.len() == 2)
            .map(|c| (c[0], c[1]))
            .collect(),
    )
}

/// A circle's centre and radius.
pub fn circle_parts(bytes: &[u8]) -> Option<(f64, f64, f64)> {
    let c = decode_f64s(bytes, 0, 3)?;
    Some((c[0], c[1], c[2]))
}

/// The axis-aligned bounding box of a geometric value, as
/// `(min_x, min_y, max_x, max_y)`.
///
/// Overlap and containment for the shapes are answered on bounding boxes rather
/// than on exact geometry. That is what PostgreSQL's own `&&` does for every
/// type, and for `<@` it is an approximation this documents rather than hides:
/// a polygon that is inside another's box but outside the polygon itself will
/// be reported as contained.
pub fn bounding_box(db_type: &DbType, bytes: &[u8]) -> Option<(f64, f64, f64, f64)> {
    if matches!(db_type, DbType::CIRCLE) {
        let (x, y, r) = circle_parts(bytes)?;
        return Some((x - r, y - r, x + r, y + r));
    }
    let points = geometry_points(db_type, bytes)?;
    if points.is_empty() {
        return None;
    }
    let mut min_x = f64::INFINITY;
    let mut min_y = f64::INFINITY;
    let mut max_x = f64::NEG_INFINITY;
    let mut max_y = f64::NEG_INFINITY;
    for (x, y) in points {
        min_x = min_x.min(x);
        min_y = min_y.min(y);
        max_x = max_x.max(x);
        max_y = max_y.max(y);
    }
    Some((min_x, min_y, max_x, max_y))
}

// ------------------------------------------------------------------ RANGES

/// The range flag byte PostgreSQL puts first in the binary form.
pub mod range_flags {
    pub const EMPTY: u8 = 0x01;
    pub const LB_INC: u8 = 0x02;
    pub const UB_INC: u8 = 0x04;
    pub const LB_INF: u8 = 0x08;
    pub const UB_INF: u8 = 0x10;
}

/// A range's two bounds, decoded to the element's text form.
#[derive(Debug, Clone, PartialEq)]
pub struct RangeValue {
    pub empty: bool,
    /// `None` is an infinite bound.
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
}

/// The element type a range type ranges over.
pub fn range_element(db_type: &DbType) -> Option<DbType> {
    Some(match db_type {
        DbType::INT4RANGE => DbType::I32,
        DbType::INT8RANGE => DbType::I64,
        DbType::NUMRANGE => DbType::DECIMAL,
        DbType::TSRANGE | DbType::TSTZRANGE => DbType::DATETIME,
        DbType::DATERANGE => DbType::DATE,
        _ => return None,
    })
}

/// The element type a range's bounds are read and written as text by: a
/// `tsrange`'s as `timestamp`, in a session whose zone is not UTC.
pub(crate) fn range_text_element(db_type: &DbType) -> Option<DbType> {
    if *db_type == DbType::TSRANGE && !crate::core::session_zone::current().is_utc() {
        return Some(DbType::TIMESTAMP);
    }
    range_element(db_type)
}

/// Whether a range type's element has a step, so `[1,10]` and `[1,11)` are the
/// same range and PostgreSQL stores both in the second form.
///
/// Canonicalising on input is not cosmetic: without it `int4range(1,10,'[]')`
/// and `int4range(1,11,'[)')` would compare unequal and one would answer a
/// containment test the other refused.
pub(crate) fn range_is_discrete(db_type: &DbType) -> bool {
    matches!(
        db_type,
        DbType::INT4RANGE | DbType::INT8RANGE | DbType::DATERANGE
    )
}

/// One element of a range, in the element type's binary wire form.
pub(crate) fn encode_range_element(element: &DbType, text: &str) -> Option<Vec<u8>> {
    let text = strip_quotes(text.trim());
    match element {
        DbType::I32 => Some(text.parse::<i32>().ok()?.to_be_bytes().to_vec()),
        DbType::I64 => Some(text.parse::<i64>().ok()?.to_be_bytes().to_vec()),
        DbType::DECIMAL => {
            let unscaled = crate::core::value_codec::parse_decimal(text)?;
            Some(crate::core::value_codec::encode_pg_numeric(unscaled))
        }
        DbType::DATETIME | DbType::TIMESTAMP => {
            let us = if *element == DbType::TIMESTAMP {
                crate::core::value_codec::parse_timestamp_local_us(text)?
            } else {
                crate::core::value_codec::parse_timestamp_us(text)?
            };
            Some(crate::core::value_codec::timestamp_wire_us(us).to_be_bytes().to_vec())
        }
        DbType::DATE => Some(parse_date(text)?.to_be_bytes().to_vec()),
        _ => None,
    }
}

pub(crate) fn format_range_element(element: &DbType, bytes: &[u8]) -> Option<String> {
    match element {
        DbType::I32 => Some(be_i32(bytes, 0)?.to_string()),
        DbType::I64 => Some(be_i64(bytes, 0)?.to_string()),
        DbType::DECIMAL => decode_pg_numeric(bytes),
        DbType::DATETIME if !crate::core::session_zone::current().is_utc() => {
            let us = crate::core::value_codec::timestamp_of_wire(be_i64(bytes, 0)?)?;
            Some(format!("\"{}\"", crate::core::value_codec::show_timestamptz_us(us)))
        }
        DbType::DATETIME | DbType::TIMESTAMP => {
            let us = crate::core::value_codec::timestamp_of_wire(be_i64(bytes, 0)?)?;
            Some(format!(
                "\"{}\"",
                crate::core::value_codec::format_timestamp_us(us)
            ))
        }
        DbType::DATE => format_date(bytes),
        _ => None,
    }
}

/// A range element as a number, for the containment and overlap operators.
///
/// One `i128` scale carries every element type a built-in range ranges over:
/// integers as themselves, timestamps and dates as microseconds and days, and
/// numerics as their unscaled units. Comparisons only ever happen between two
/// values of the *same* element type, so the differing scales never meet.
pub fn range_element_key(element: &DbType, bytes: &[u8]) -> Option<i128> {
    match element {
        DbType::I32 => Some(be_i32(bytes, 0)? as i128),
        DbType::I64 => Some(be_i64(bytes, 0)? as i128),
        DbType::DATETIME => Some(be_i64(bytes, 0)? as i128),
        DbType::DATE => Some(be_i32(bytes, 0)? as i128),
        DbType::DECIMAL => {
            let text = decode_pg_numeric(bytes)?;
            crate::core::value_codec::parse_decimal(&text)
        }
        _ => None,
    }
}

/// Reads PostgreSQL's binary `numeric` back to text.
///
/// The inverse of [`crate::core::value_codec::encode_pg_numeric_scaled`], and
/// here rather than beside it because a range bound is the only place the
/// engine has to read that format rather than write it.
pub fn decode_pg_numeric(bytes: &[u8]) -> Option<String> {
    let count = i16::from_be_bytes(bytes.get(0..2)?.try_into().ok()?);
    let weight = i16::from_be_bytes(bytes.get(2..4)?.try_into().ok()?);
    let sign = u16::from_be_bytes(bytes.get(4..6)?.try_into().ok()?);
    let dscale = i16::from_be_bytes(bytes.get(6..8)?.try_into().ok()?);
    if count < 0 || dscale < 0 {
        return None;
    }

    let mut digits = Vec::with_capacity(count as usize);
    for i in 0..count as usize {
        digits.push(u16::from_be_bytes(
            bytes.get(8 + i * 2..10 + i * 2)?.try_into().ok()?,
        ));
    }

    // Lay the base-10000 groups out on a decimal-digit line, then cut it at the
    // point `weight` puts the radix.
    let mut integral = String::new();
    let mut fractional = String::new();
    for (i, group) in digits.iter().enumerate() {
        let position = weight as i32 - i as i32;
        let text = if i == 0 {
            group.to_string()
        } else {
            format!("{:04}", group)
        };
        if position >= 0 {
            if position > 0 && i == 0 {
                integral.push_str(&text);
                // Groups between the leading one and the radix are full width.
                for _ in 0..position - 1 {
                    // Filled in by later iterations; this only reserves nothing.
                }
            } else {
                integral.push_str(&text);
            }
        } else {
            // A gap between the radix and the first fractional group is zeroes.
            let expected = (-position - 1) as usize * 4;
            while fractional.len() < expected {
                fractional.push('0');
            }
            fractional.push_str(&format!("{:04}", group));
        }
    }
    // Groups the value skipped over between its last digit group and the radix.
    let integral_groups = (weight as i32 + 1).max(0) as usize;
    let present = digits.len().min(integral_groups);
    if integral_groups > present {
        for _ in 0..(integral_groups - present) {
            integral.push_str("0000");
        }
    }
    if integral.is_empty() {
        integral.push('0');
    }

    while fractional.len() < dscale as usize {
        fractional.push('0');
    }
    fractional.truncate(dscale as usize);

    let mut out = String::new();
    if sign == 0x4000 {
        out.push('-');
    }
    out.push_str(&integral);
    if !fractional.is_empty() {
        out.push('.');
        out.push_str(&fractional);
    }
    Some(out)
}

/// A range literal's body (`1,10`) split at its top-level comma.
pub(crate) fn split_range_body(body: &str) -> Vec<String> {
    split_top_level(body, ',')
}

/// Parses a range literal — `[1,10)`, `(,5]`, `empty` — into the binary form.
/// `None` for one PostgreSQL refuses, a lower bound above the upper among
/// them (`range_ops::literal_bounds_cross` says which).
pub fn parse_range(db_type: &DbType, text: &str) -> Option<Vec<u8>> {
    let element = range_element(db_type)?;
    let as_text = range_text_element(db_type)?;
    let text = text.trim();

    if text.eq_ignore_ascii_case("empty") {
        return Some(vec![range_flags::EMPTY]);
    }

    let open = text.chars().next()?;
    let close = text.chars().last()?;
    let mut lower_inclusive = match open {
        '[' => true,
        '(' => false,
        _ => return None,
    };
    let mut upper_inclusive = match close {
        ']' => true,
        ')' => false,
        _ => return None,
    };

    let body = &text[1..text.len() - 1];
    let parts = split_top_level(body, ',');
    if parts.len() != 2 {
        return None;
    }
    let raw_lower = parts[0].trim();
    let raw_upper = parts[1].trim();

    let mut lower = if raw_lower.is_empty() {
        None
    } else {
        Some(encode_range_element(&as_text, raw_lower)?)
    };
    let mut upper = if raw_upper.is_empty() {
        None
    } else {
        Some(encode_range_element(&as_text, raw_upper)?)
    };

    if lower.is_none() {
        lower_inclusive = false;
    }
    if upper.is_none() {
        upper_inclusive = false;
    }
    // Crossed as written (`[5,1)`) is PostgreSQL's error, not an empty range;
    // equal bounds not both inclusive (`[5,5)`, `(5,5]`) are empty, below.
    if let (Some(lo), Some(hi)) = (&lower, &upper)
        && range_element_key(&element, lo)? > range_element_key(&element, hi)?
    {
        return None;
    }

    // A discrete range is stored `[)`, so two spellings of the same set of
    // values become the same bytes.
    if range_is_discrete(db_type) {
        if !lower_inclusive {
            if let Some(bytes) = lower.as_ref().filter(|b| !infinite_day(&element, b)) {
                lower = Some(step_element(&element, bytes, 1)?);
                lower_inclusive = true;
            }
        }
        if upper_inclusive {
            if let Some(bytes) = upper.as_ref().filter(|b| !infinite_day(&element, b)) {
                upper = Some(step_element(&element, bytes, 1)?);
                upper_inclusive = false;
            }
        }
    }

    // A range whose bounds cross is empty, and PostgreSQL stores it as such
    // rather than as a range nothing satisfies.
    if let (Some(lo), Some(hi)) = (&lower, &upper) {
        let (lo_key, hi_key) = (
            range_element_key(&element, lo)?,
            range_element_key(&element, hi)?,
        );
        let crossed =
            lo_key > hi_key || (lo_key == hi_key && !(lower_inclusive && upper_inclusive));
        if crossed {
            return Some(vec![range_flags::EMPTY]);
        }
    }

    let mut flags = 0u8;
    if lower_inclusive {
        flags |= range_flags::LB_INC;
    }
    if upper_inclusive {
        flags |= range_flags::UB_INC;
    }
    if lower.is_none() {
        flags |= range_flags::LB_INF;
    }
    if upper.is_none() {
        flags |= range_flags::UB_INF;
    }

    let mut out = vec![flags];
    for bound in [&lower, &upper] {
        if let Some(bytes) = bound {
            out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
            out.extend_from_slice(bytes);
        }
    }
    Some(out)
}

/// Whether a bound is an infinite date, which stays as it is written: `[` or
/// `(`, there is no day beside it.
pub(crate) fn infinite_day(element: &DbType, bytes: &[u8]) -> bool {
    *element == DbType::DATE && matches!(be_i32(bytes, 0), Some(i32::MAX | i32::MIN))
}

pub(crate) fn step_element(element: &DbType, bytes: &[u8], by: i64) -> Option<Vec<u8>> {
    match element {
        DbType::I32 => Some(
            be_i32(bytes, 0)?
                .checked_add(by as i32)?
                .to_be_bytes()
                .to_vec(),
        ),
        DbType::I64 => Some(be_i64(bytes, 0)?.checked_add(by)?.to_be_bytes().to_vec()),
        DbType::DATE => Some(
            be_i32(bytes, 0)?
                .checked_add(by as i32)?
                .to_be_bytes()
                .to_vec(),
        ),
        _ => None,
    }
}

pub fn decode_range(db_type: &DbType, bytes: &[u8]) -> Option<RangeValue> {
    let _ = range_element(db_type)?;
    let flags = *bytes.first()?;
    if flags & range_flags::EMPTY != 0 {
        return Some(RangeValue {
            empty: true,
            lower: None,
            upper: None,
            lower_inclusive: false,
            upper_inclusive: false,
        });
    }

    let mut at = 1usize;
    let read_bound = |present: bool, at: &mut usize| -> Option<Option<Vec<u8>>> {
        if !present {
            return Some(None);
        }
        let length = be_i32(bytes, *at)?;
        if length < 0 {
            return None;
        }
        let start = *at + 4;
        let end = start + length as usize;
        let value = bytes.get(start..end)?.to_vec();
        *at = end;
        Some(Some(value))
    };

    let lower = read_bound(flags & range_flags::LB_INF == 0, &mut at)?;
    let upper = read_bound(flags & range_flags::UB_INF == 0, &mut at)?;

    Some(RangeValue {
        empty: false,
        lower,
        upper,
        lower_inclusive: flags & range_flags::LB_INC != 0,
        upper_inclusive: flags & range_flags::UB_INC != 0,
    })
}

pub fn format_range(db_type: &DbType, bytes: &[u8]) -> Option<String> {
    let element = range_text_element(db_type)?;
    let range = decode_range(db_type, bytes)?;
    if range.empty {
        return Some("empty".to_string());
    }
    // A `tstzrange`'s bounds are `timestamptz`s and print with their zone,
    // as one does anywhere else (`2026-01-01 08:00:00+00`). Printed bare, a
    // client read the UTC instant as its local time.
    let zoned = |text: String| -> String {
        match (db_type, text.strip_suffix('"')) {
            // (In another zone than UTC the bound's text has its offset.)
            (DbType::TSTZRANGE, Some(inner)) if crate::core::session_zone::current().is_utc() => format!("{inner}+00\""),
            _ => text,
        }
    };
    let lower = match &range.lower {
        Some(b) => zoned(format_range_element(&element, b)?),
        None => String::new(),
    };
    let upper = match &range.upper {
        Some(b) => zoned(format_range_element(&element, b)?),
        None => String::new(),
    };
    Some(format!(
        "{}{},{}{}",
        if range.lower_inclusive { '[' } else { '(' },
        lower,
        upper,
        if range.upper_inclusive { ']' } else { ')' }
    ))
}

/// Whether a range contains a single element value, given as its key.
pub fn range_contains_key(db_type: &DbType, bytes: &[u8], key: i128) -> Option<bool> {
    let element = range_element(db_type)?;
    let range = decode_range(db_type, bytes)?;
    if range.empty {
        return Some(false);
    }
    if let Some(lower) = &range.lower {
        let bound = range_element_key(&element, lower)?;
        if key < bound || (key == bound && !range.lower_inclusive) {
            return Some(false);
        }
    }
    if let Some(upper) = &range.upper {
        let bound = range_element_key(&element, upper)?;
        if key > bound || (key == bound && !range.upper_inclusive) {
            return Some(false);
        }
    }
    Some(true)
}

/// Whether a `numrange` contains the number in `cell`, a NUMERIC cell that
/// says its own scale: compared by value, at every place both have.
pub fn numrange_contains_cell(bytes: &[u8], cell: &[u8]) -> Option<bool> {
    use std::cmp::Ordering;
    let range = decode_range(&DbType::NUMRANGE, bytes)?;
    if range.empty {
        return Some(false);
    }
    let against = |bound: &[u8]| -> Option<Ordering> {
        let bound = crate::core::value_codec::own_scale_cell_any(&decode_pg_numeric(bound)?)?;
        crate::core::value_codec::numeric_cell_cmp(cell, &bound)
    };
    if let Some(lower) = &range.lower {
        match against(lower)? {
            Ordering::Less => return Some(false),
            Ordering::Equal if !range.lower_inclusive => return Some(false),
            _ => {}
        }
    }
    if let Some(upper) = &range.upper {
        match against(upper)? {
            Ordering::Greater => return Some(false),
            Ordering::Equal if !range.upper_inclusive => return Some(false),
            _ => {}
        }
    }
    Some(true)
}

/// The `(lower, upper)` keys of a range, with an infinite bound as the
/// saturating end of the scale, for overlap and containment between ranges.
pub fn range_bounds_key(db_type: &DbType, bytes: &[u8]) -> Option<(i128, i128, bool, bool)> {
    let element = range_element(db_type)?;
    let range = decode_range(db_type, bytes)?;
    if range.empty {
        return None;
    }
    let lower = match &range.lower {
        Some(b) => range_element_key(&element, b)?,
        None => i128::MIN,
    };
    let upper = match &range.upper {
        Some(b) => range_element_key(&element, b)?,
        None => i128::MAX,
    };
    Some((lower, upper, range.lower_inclusive, range.upper_inclusive))
}

/// What a range is ordered by, field after field, as PostgreSQL's
/// `range_cmp` orders two: the empty one first (`false`), then by the lower
/// bound, one that takes its value in before one that leaves it out, then by
/// the upper bound, where it is the other way round. Two ranges are equal
/// exactly when these are. `None` for bytes that are no range.
pub fn range_sort_key(db_type: &DbType, bytes: &[u8]) -> Option<(bool, i128, bool, i128, bool)> {
    let element = range_element(db_type)?;
    let range = decode_range(db_type, bytes)?;
    if range.empty {
        return Some((false, i128::MIN, false, i128::MIN, false));
    }
    let bound = |b: &Option<Vec<u8>>, unbounded: i128| match b {
        Some(b) => range_element_key(&element, b),
        None => Some(unbounded),
    };
    Some((
        true,
        bound(&range.lower, i128::MIN)?,
        !range.lower_inclusive,
        bound(&range.upper, i128::MAX)?,
        range.upper_inclusive,
    ))
}

/// Whether equal values of `db_type` may be stored as different bytes in a
/// way [`group_key`] tells: `1 day` and `24:00:00`, `{1.0}` and `{1}`,
/// `[1.0,2)` and `[1,2)`.
pub fn has_group_key(db_type: &DbType) -> bool {
    matches!(db_type, DbType::INTERVAL | DbType::ARRAY | DbType::ARRAYOF(_) | DbType::RECORD) || range_element(db_type).is_some()
}

/// What a value of `db_type` is grouped and made distinct by: the same bytes
/// for two values exactly when `=` calls them equal. Borrowed where the
/// stored bytes are that already, or are not a value of the type.
///
/// Only for the types [`has_group_key`] names. A document, a NUMERIC cell, a
/// float and a legacy `CHAR` have keys of their own (`jsonb::push_group_key`,
/// `value_codec::canonical_numeric_cell` and `canonical_float_cell`).
pub fn group_key<'a>(db_type: &DbType, bytes: &'a [u8]) -> std::borrow::Cow<'a, [u8]> {
    use std::borrow::Cow;
    let key = match db_type {
        DbType::INTERVAL => decode_interval(bytes).map(|iv| interval_sort_key(iv).to_be_bytes().to_vec()),
        DbType::ARRAY | DbType::ARRAYOF(_) => array_group_key(bytes),
        DbType::RECORD => Some(crate::core::rql::records::equality_key(bytes)),
        t if range_element(t).is_some() => range_sort_key(t, bytes).map(|(some, lower, open, upper, closed)| {
            let mut out = Vec::with_capacity(35);
            out.extend_from_slice(&[u8::from(some), u8::from(open), u8::from(closed)]);
            out.extend_from_slice(&lower.to_be_bytes());
            out.extend_from_slice(&upper.to_be_bytes());
            out
        }),
        _ => None,
    };
    key.map_or(Cow::Borrowed(bytes), Cow::Owned)
}

/// The type of an array's elements, by OID, when equal ones may be written
/// as different texts. An element is kept as its text.
fn keyed_element(oid: i32) -> Option<DbType> {
    Some(match oid {
        700 => DbType::F32,
        701 => DbType::F64,
        1186 => DbType::INTERVAL,
        1700 => DbType::DECIMAL,
        3802 => DbType::JSONB,
        3904 => DbType::INT4RANGE,
        3926 => DbType::INT8RANGE,
        3906 => DbType::NUMRANGE,
        3908 => DbType::TSRANGE,
        3910 => DbType::TSTZRANGE,
        3912 => DbType::DATERANGE,
        2249 => DbType::RECORD,
        _ => return None,
    })
}

/// The elements of two arrays, `None` for a NULL, each as what `=` compares
/// it by: one key for `1` and `1.0` of a `numeric[]`. Either side may be a
/// literal whose elements are as they were written; both are then read as
/// the other's type (`{01}` holds the `1` of an `int[]`, `{yes}` the `t` of
/// a `boolean[]`). `None` for bytes that are not an array.
#[allow(clippy::type_complexity)]
pub(crate) fn array_element_keys(a: &[u8], b: &[u8]) -> Option<(Vec<Option<Vec<u8>>>, Vec<Option<Vec<u8>>>)> {
    use crate::core::value_codec::{decode_array_dims, element_type_of_oid, encode_element};
    let ((oid_a, _, a), (oid_b, _, b)) = (decode_array_dims(a)?, decode_array_dims(b)?);
    let ty = keyed_element(oid_a).or_else(|| keyed_element(oid_b));
    // Two arrays of one type hold their elements in that type's one text,
    // but for a boolean, which may be the word it was written as.
    let read_as = if oid_a != oid_b || oid_a == 16 {
        element_type_of_oid(oid_a).or_else(|| element_type_of_oid(oid_b))
    } else {
        None
    };
    let keys = |elements: Vec<Option<&[u8]>>| -> Vec<Option<Vec<u8>>> {
        elements
            .into_iter()
            .map(|e| {
                e.map(|e| {
                    let mut key = Vec::with_capacity(e.len() + 8);
                    if let Some(ty) = &ty {
                        push_element_key(ty, e, &mut key);
                    } else if let Some(ty) = &read_as {
                        // Tagged, so that a text the type refuses is never
                        // taken for another value's bytes.
                        match std::str::from_utf8(e).ok().and_then(|text| encode_element(ty, text)) {
                            Some(cell) => {
                                key.push(1);
                                key.extend_from_slice(&cell);
                            }
                            None => {
                                key.push(0);
                                key.extend_from_slice(e);
                            }
                        }
                    } else {
                        key.extend_from_slice(e);
                    }
                    key
                })
            })
            .collect()
    };
    Some((keys(a), keys(b)))
}

/// [`group_key`] of an array: its dimensions and its elements' keys. `None`
/// when its bytes are its key, as for elements whose text is one per value.
fn array_group_key(bytes: &[u8]) -> Option<Vec<u8>> {
    let (oid, dims, elements) = crate::core::value_codec::decode_array_dims(bytes)?;
    // An empty array has several stored forms.
    if elements.is_empty() {
        return Some(Vec::new());
    }
    let element = keyed_element(oid)?;
    let mut out = Vec::with_capacity(bytes.len() + 16);
    out.push(dims.len() as u8);
    for (d, lo) in dims.iter().zip(crate::core::value_codec::array_lower(bytes)) {
        out.extend_from_slice(&(*d as u64).to_be_bytes());
        out.extend_from_slice(&lo.to_be_bytes());
    }
    for e in &elements {
        let Some(e) = e else {
            out.push(0);
            continue;
        };
        out.push(1);
        // An element is kept as its text.
        let at = out.len();
        out.extend_from_slice(&[0; 4]);
        push_element_key(&element, e, &mut out);
        let len = (out.len() - at - 4) as u32;
        out[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }
    Some(out)
}

fn push_element_key(element: &DbType, raw: &[u8], out: &mut Vec<u8>) {
    let Ok(text) = std::str::from_utf8(raw) else {
        return out.extend_from_slice(raw);
    };
    // A numeric's own digits: a cell of the engine's scale would round them.
    if *element == DbType::DECIMAL {
        fn signed(text: &str) -> (bool, &str) {
            match text.strip_prefix('-') {
                Some(rest) => (true, rest),
                None => (false, text),
            }
        }
        let written: String;
        let (mut negative, mut digits) = signed(text);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
            // A literal's `1e1` or `+10`, as its plain digits.
            let number = crate::core::value_codec::own_scale_cell_any(text)
                .and_then(|cell| crate::core::rql::wide_numeric::read_cell(&cell, None));
            let Some(number) = number else {
                return out.extend_from_slice(raw);
            };
            written = number.to_text();
            (negative, digits) = signed(&written);
        }
        let digits = digits.trim_start_matches('0');
        let digits = if digits.contains('.') { digits.trim_end_matches('0').trim_end_matches('.') } else { digits };
        if negative && !digits.is_empty() {
            out.push(b'-');
        }
        return out.extend_from_slice(digits.as_bytes());
    }
    let Some(cell) = crate::core::value_codec::encode_element(element, text) else {
        return out.extend_from_slice(raw);
    };
    if *element == DbType::JSONB {
        crate::core::jsonb::push_group_key(&cell, out);
    } else if let Some(one) = crate::core::value_codec::canonical_float_cell(element, &cell) {
        out.extend_from_slice(&one);
    } else {
        out.extend_from_slice(&group_key(element, &cell));
    }
}

#[cfg(test)]
mod interval_unit_tests {
    use super::parse_interval;

    /// Each unit as PostgreSQL reads it: `ms` is milliseconds (it was read
    /// as minutes), `s` and `us` are units (they were refused).
    #[test]
    fn short_and_plural_units_read_as_postgresql_reads_them() {
        let micros = |t: &str| parse_interval(t).map(|i| (i.months, i.days, i.micros));
        assert_eq!(micros("5 ms"), Some((0, 0, 5_000)));
        assert_eq!(micros("5ms"), Some((0, 0, 5_000)));
        assert_eq!(micros("3 us"), Some((0, 0, 3)));
        assert_eq!(micros("0 s"), Some((0, 0, 0)));
        assert_eq!(micros("90 s"), Some((0, 0, 90_000_000)));
        assert_eq!(micros("2 hrs"), Some((0, 0, 7_200_000_000)));
        assert_eq!(micros("1 secs"), Some((0, 0, 1_000_000)));
        assert_eq!(micros("2 msecs"), Some((0, 0, 2_000)));
        assert_eq!(micros("1 m"), Some((0, 0, 60_000_000)));
        assert_eq!(micros("3 mons 2 days"), Some((3, 2, 0)));
        assert_eq!(micros("1 centuries"), Some((1_200, 0, 0)));
    }

    /// Each text and what PostgreSQL 18 shows for it; `!` where it is no
    /// interval, `>` where a field is past its range.
    #[test]
    fn every_form_is_read_as_postgresql_reads_it() {
        use super::{IntervalFault, encode_interval, format_interval, parse_interval_in};
        for (text, range, shown) in [
            ("1-2", 0, "1 year 2 mons"),
            ("-1-2", 0, "-1 years -2 mons"),
            ("+1-2", 0, "1 year 2 mons"),
            ("1-2 3 4:05:06", 0, "1 year 2 mons 3 days 04:05:06"),
            ("-1-2 +3 -4:05:06", 0, "-1 years -2 mons +3 days -04:05:06"),
            ("1 2", 8, "1 day 02:00:00"),
            ("1 2:03", 9, "1 day 02:03:00"),
            ("1 2:03:04", 0, "1 day 02:03:04"),
            ("2:03", 11, "02:03:00"),
            ("2:03", 13, "00:02:03"),
            ("02:03.5", 0, "00:02:03.5"),
            ("3", 1, "3 years"),
            ("1.3 years", 0, "1 year 4 mons"),
            ("0.1 years", 0, "1 mon"),
            ("1.7 decades", 0, "17 years"),
            ("1.5 weeks", 0, "10 days 12:00:00"),
            ("1.3 months", 0, "1 mon 9 days"),
            ("-1.5 mons", 0, "-1 mons -15 days"),
            ("0.1 hours", 0, "00:06:00"),
            ("1.5 us", 0, "00:00:00.000001"),
            ("2.5 us", 0, "00:00:00.000002"),
            ("1.2345678 s", 0, "00:00:01.234568"),
            ("1 day 5", 0, "1 day 00:00:05"),
            ("1 5:00", 0, "1 day 05:00:00"),
            ("1 -2:03", 0, "1 day -02:03:00"),
            ("1.5 2:03", 0, "1 day 14:03:00"),
            ("1 year 2-3", 0, "3 years 3 mons"),
            ("1 mon 2 days ago", 0, "-1 mons -2 days"),
            ("1:00 ago", 0, "-01:00:00"),
            ("- 1 day", 0, "-1 days"),
            (".5 days", 0, "12:00:00"),
            ("1. days", 0, "1 day"),
            ("@ 1 year, 2 mons", 0, "1 year 2 mons"),
            ("1y2mon 3d4h5m6s", 0, "1 year 2 mons 3 days 04:05:06"),
            ("1 hr 2 min 3 sec 4 msec 5 usec", 0, "01:02:03.004005"),
            ("1:02:60", 0, "01:03:00"),
            ("-100:02:03", 0, "-100:02:03"),
            ("1 mil", 0, "1000 years"),
            ("P1Y2M3DT4H5M6S", 0, "1 year 2 mons 3 days 04:05:06"),
            ("P0001-02-03T04:05:06", 0, "1 year 2 mons 3 days 04:05:06"),
            ("P00010203T040506", 0, "1 year 2 mons 3 days 04:05:06"),
            ("P1-2", 0, "1 year 2 mons"),
            ("P1", 0, "1 year"),
            ("PT1:2", 0, "01:02:00"),
            ("PT0102", 0, "102:00:00"),
            ("P-1Y-2M", 0, "-1 years -2 mons"),
            ("P1.5D", 0, "1 day 12:00:00"),
            ("PT1.5H", 0, "01:30:00"),
            ("PT", 0, "00:00:00"),
            ("infinity", 0, "infinity"),
            (" +Infinity ", 0, "infinity"),
            ("-infinity", 0, "-infinity"),
            ("- infinity", 0, "-infinity"),
            ("@ infinity", 0, "infinity"),
            ("infinity", 1, "infinity"),
        ] {
            let read = parse_interval_in(text, range).unwrap_or_else(|e| panic!("{text}: {e:?}"));
            assert_eq!(format_interval(&encode_interval(read)).as_deref(), Some(shown), "{text}");
        }
        for (text, range) in [
            ("1 2", 0), ("1 1", 12), ("1 2", 11), ("1 2", 13), ("1 2 3", 9), ("2 30", 0), ("1 day ago 2 hours", 0), ("ago 1 day", 0),
            ("ago", 0), ("5 ago", 0), ("1 day 1 day", 0), ("1 hour 2:00", 0), ("1.5 seconds 2 ms", 0), ("1year2mons", 0), ("1 foo", 0),
            ("1 quarter", 0), ("2:03:04:05", 0), ("1/2", 0), ("-.5 days", 0), ("1e2 days", 0), ("day", 0), ("1 day day", 0), ("x", 0),
            ("", 0), ("P", 0), ("P1M2", 0), ("P1H", 0), ("é", 0), ("1 é", 0), ("inf", 0), ("infinity ago", 0),
            ("infinity 1 day", 0), ("1 infinity", 0), ("@", 0),
        ] {
            assert_eq!(parse_interval_in(text, range), Err(IntervalFault::Syntax), "{text}");
        }
        for text in ["1-13", "1:60", "1:02:61", "4000000000 days", "99999999999999999999 s", "3000000000 mons"] {
            assert_eq!(parse_interval_in(text, 0), Err(IntervalFault::OutOfRange), "{text}");
        }
    }
}

#[cfg(test)]
mod geometry_count_tests {
    use super::{format_path, format_polygon};

    /// A PATH or POLYGON carries its own point count. One larger than its
    /// bytes is refused before anything is reserved for it: a count of two
    /// billion reserved 30 GB and aborted the lib suite on a 16 GB CI runner,
    /// while it passed on a machine with the memory to overcommit.
    #[test]
    fn a_point_count_beyond_the_bytes_is_refused_without_reserving_it() {
        assert_eq!(format_path(&[0, 0x7F, 0xFF, 0xFF, 0xFF]), None);
        assert_eq!(format_polygon(&[0x7F, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]), None);

        let mut one_point = vec![0, 0, 0, 0, 1];
        one_point.extend_from_slice(&1.0f64.to_be_bytes());
        one_point.extend_from_slice(&2.0f64.to_be_bytes());
        assert_eq!(format_path(&one_point).as_deref(), Some("[(1,2)]"));
        one_point.pop();
        assert_eq!(format_path(&one_point), None, "a point cut short");
    }
}

#[cfg(test)]
mod range_order_tests {
    use super::{parse_range, range_sort_key};
    use crate::core::db_type::DbType;
    use crate::core::processor::concurrent_processor::compare_bytes_as_type;
    use std::cmp::Ordering;

    /// The order PostgreSQL gives them, all distinct.
    const ORDERED: [&str; 8] = ["empty", "(,2)", "[1,2)", "[1,2]", "[1,)", "(1,2)", "(1,2]", "[2,3)"];

    #[test]
    fn ranges_order_as_postgresql_orders_them() {
        let bytes: Vec<Vec<u8>> = ORDERED.iter().map(|t| parse_range(&DbType::NUMRANGE, t).expect(t)).collect();
        for (i, a) in bytes.iter().enumerate() {
            for (j, b) in bytes.iter().enumerate() {
                assert_eq!(compare_bytes_as_type(DbType::NUMRANGE, a, b), i.cmp(&j), "{} and {}", ORDERED[i], ORDERED[j]);
            }
        }
        // Another scale is the same bound.
        let scaled = parse_range(&DbType::NUMRANGE, "[1.0,2.00)").unwrap();
        assert_eq!(compare_bytes_as_type(DbType::NUMRANGE, &scaled, &bytes[2]), Ordering::Equal);
        // What is no range is equal to none, the empty one included.
        for broken in [&[0u8; 0][..], &[2, 0, 0], &[0, 0, 0, 0, 9, 1]] {
            assert_eq!(range_sort_key(&DbType::NUMRANGE, broken), None);
            assert!(bytes.iter().all(|b| compare_bytes_as_type(DbType::NUMRANGE, broken, b) == Ordering::Less));
        }
    }
}
