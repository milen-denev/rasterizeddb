//! `CREATE ANALYTICS TABLE`: one statement for a table of events or
//! measurements in time (`.claude/plans/columnar.md`, 3.1).
//!
//! The statement is expanded, before anything else reads it ([`expand`]),
//! into what it stands for:
//!
//! ```sql
//! CREATE ANALYTICS TABLE m (ts timestamptz, v int) WITH (retention = '1 year');
//! CREATE TABLE m (ts timestamptz, v int) PARTITION BY RANGE (ts) USING columnar
//!     WITH (analytics = true, retention = '1 year');
//! ```
//!
//! So the table is a declared `RANGE` parent (`rql::declared_partitions`) of
//! columnar partitions, and everything that works on one works on it. What
//! is added to it: its partitions are made when a row needs one
//! ([`Grid`], `pgwire::analytics_statements`), and a background job drops
//! those past the retention age and writes the rest of a settled one's rows
//! into row groups. Its settings ([`Options`]) are kept in the parent's row
//! of the partition catalogue, so a rename, a drop and a rollback take them
//! along.

use crate::core::pg_types::{Interval, parse_interval};
use crate::core::rql::declared_partitions::{Bound, Edge, Kind, Refusal, Scalar};
use crate::core::rql::lock_set::{self, Tok};
use crate::core::value_codec::{civil_from_days, days_from_civil};

const HOUR: i64 = 3_600_000_000;
pub const DAY: i64 = 24 * HOUR;
/// 1970-01-05, a Monday: where every grid of days and hours starts, so a
/// week's partition runs from Monday to Monday.
const MONDAY: i64 = 4 * DAY;

/// The rows a partition is meant to hold at most when the interval is
/// chosen automatically, and at least, once a table has a few.
const MANY_ROWS: u64 = 20_000_000;
const FEW_ROWS: u64 = 500_000;
/// Past this many partitions the interval grows whatever they hold.
const MANY_PARTITIONS: usize = 1_000;

/// The instants a number in a `bigint` time column may stand for: the years
/// 1 to 9999. One outside them is most often written in another unit than
/// the table's, and is refused.
const FIRST_INSTANT: i64 = -62_135_596_800 * 1_000_000;
const PAST_INSTANTS: i64 = 253_402_300_800 * 1_000_000;

fn refusal(code: &'static str, message: impl Into<String>) -> Refusal {
    (code, message.into())
}

/// What the numbers of a `bigint` time column count from 1970-01-01 UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Seconds,
    Milliseconds,
    Microseconds,
}

impl TimeUnit {
    pub fn read(text: &str) -> Result<TimeUnit, Refusal> {
        [TimeUnit::Seconds, TimeUnit::Milliseconds, TimeUnit::Microseconds]
            .into_iter()
            .find(|u| u.word().eq_ignore_ascii_case(text.trim()))
            .ok_or_else(|| {
                refusal("22023", format!("invalid value for \"time_unit\": \"{text}\" (seconds, milliseconds or microseconds)"))
            })
    }

    pub fn word(self) -> &'static str {
        match self {
            TimeUnit::Seconds => "seconds",
            TimeUnit::Milliseconds => "milliseconds",
            TimeUnit::Microseconds => "microseconds",
        }
    }

    /// Microseconds in one.
    fn micros(self) -> i64 {
        match self {
            TimeUnit::Seconds => 1_000_000,
            TimeUnit::Milliseconds => 1_000,
            TimeUnit::Microseconds => 1,
        }
    }

    /// The instant `value` stands for, a row's.
    pub fn instant(self, value: i128) -> Result<i64, Refusal> {
        value
            .checked_mul(self.micros() as i128)
            .filter(|at| (FIRST_INSTANT as i128..PAST_INSTANTS as i128).contains(at))
            .map(|at| at as i64)
            .ok_or_else(|| {
                refusal(
                    "22008",
                    format!("the time {value} is out of range: in {}, the table's \"time_unit\", it is not in the years 1 to 9999", self.word()),
                )
            })
    }

    /// The number that stands for `at`, a whole one's instant.
    pub fn value(self, at: i64) -> i64 {
        at.div_euclid(self.micros())
    }

    /// Where a partition's bound of `value` is. Far past any row's instant
    /// it is the end of time, so that the length of a partition is a number.
    fn edge(self, value: i128) -> i64 {
        let at = value.saturating_mul(self.micros() as i128);
        let far = i64::MAX as i128 / 2;
        if at < -far {
            i64::MIN
        } else if at > far {
            i64::MAX
        } else {
            at as i64
        }
    }
}

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

/// An analytics table's settings, each `None` while automatic. Kept as they
/// were written.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Options {
    pub partition_interval: Option<String>,
    pub retention: Option<String>,
    pub columnar_after: Option<String>,
    /// How old a partition is when it becomes a column-only table, which
    /// keeps no row copy and takes no UPDATE; never while `None`.
    pub column_only_after: Option<String>,
    /// How many buckets the values of the `partition_by` column are spread
    /// over, each with its own partition of every stretch of time; `None`
    /// for a table partitioned by time alone. Chosen when the table is made.
    pub partitions: Option<u32>,
    /// The key/value store (`STORAGE ADD STORE`) a partition is moved onto
    /// when it is `store_after` old, and that age: nothing moves while
    /// either is `None`.
    pub store: Option<String>,
    pub store_after: Option<String>,
    /// The rows a new row group of the table's partitions ends at; the
    /// engine's (`analytics.row_group_rows`) while `None`.
    pub row_group_size: Option<u32>,
    /// What the time column counts when it is a `bigint`, and `None` for any
    /// other type. Chosen when the table is made.
    pub time_unit: Option<TimeUnit>,
}

/// What `row_group_size` may be.
pub const ROW_GROUP_SIZES: std::ops::RangeInclusive<u32> = 1024..=122_880;

/// `__rdb_bucket(value, buckets)`: the bucket a `partition_by` value falls
/// in ([`crate::core::rql::declared_partitions::bucket_of`]), as SQL.
pub const BUCKET_FUNCTION: &str = "__rdb_bucket";

/// The buckets of a `partition_by` column when `partitions` does not say.
pub const PARTITIONS: u32 = 8;
/// The most `partitions` may ask for: each stretch of time has that many
/// tables.
pub const MOST_PARTITIONS: u32 = 256;

/// `partitions`' value, read.
pub fn partitions_of(text: &str) -> Result<u32, Refusal> {
    match text.trim().parse::<u32>() {
        Ok(n) if (2..=MOST_PARTITIONS).contains(&n) => Ok(n),
        _ => Err(refusal("22023", format!("invalid value for \"partitions\": \"{text}\" is not a number from 2 to {MOST_PARTITIONS}"))),
    }
}

/// How old a partition is when the last of its rows are written into row
/// groups, unless `columnar_after` says otherwise.
pub const COLUMNAR_AFTER: &str = "7 days";

/// The parameters a later version is meant to take. Refused by name, so that
/// nobody believes one is in effect.
const PLANNED: &[&str] = &["group_by_column", "order_by", "compression"];

/// Whether an age is none at all (`'0'`, `'0 days'`).
fn at_once(text: &str) -> bool {
    parse_interval(text) == Some(Interval::default())
}

pub(crate) fn age(name: &str, text: &str) -> Result<Interval, Refusal> {
    let found = parse_interval(text).filter(|iv| iv.infinity().is_none()).ok_or_else(|| refusal("22007", format!("invalid value for \"{name}\": \"{text}\" is not an interval")))?;
    if found.months < 0 || found.days < 0 || found.micros < 0 || found == Interval::default() {
        return Err(refusal("22023", format!("\"{name}\" must be longer than zero")));
    }
    Ok(found)
}

impl Options {
    /// Sets `name` to `value` (`None`: back to automatic), checked.
    pub fn set(&mut self, name: &str, value: Option<&str>) -> Result<(), Refusal> {
        let slot = match name {
            "partition_interval" => &mut self.partition_interval,
            "retention" => &mut self.retention,
            "columnar_after" => &mut self.columnar_after,
            "column_only_after" => &mut self.column_only_after,
            "store_after" => &mut self.store_after,
            "row_group_size" => {
                self.row_group_size = match value {
                    None => None,
                    Some(text) => match text.trim().parse::<u32>() {
                        Ok(n) if ROW_GROUP_SIZES.contains(&n) => Some(n),
                        _ => {
                            return Err(refusal(
                                "22023",
                                format!(
                                    "invalid value for \"row_group_size\": \"{text}\" is not a number of rows from {} to {}",
                                    ROW_GROUP_SIZES.start(),
                                    ROW_GROUP_SIZES.end()
                                ),
                            ));
                        }
                    },
                };
                return Ok(());
            }
            "store" => {
                // Nothing would ever move a partition there.
                #[cfg(not(feature = "storage_pools"))]
                if value.is_some() {
                    return Err(refusal("0A000", "\"store\" needs key/value stores, which this build leaves out (Cargo feature `storage_pools`)"));
                }
                if let Some(name) = value {
                    let name = name.trim();
                    let plain = !name.is_empty() && name.bytes().all(|b| b == b'_' || b == b'-' || b.is_ascii_alphanumeric());
                    if !plain {
                        return Err(refusal("22023", format!("invalid value for \"store\": \"{name}\" is not a key/value store's name")));
                    }
                }
                self.store = value.map(|v| v.trim().to_string());
                return Ok(());
            }
            "time_column" => {
                return Err(refusal("0A000", "\"time_column\" is what the table is partitioned by: it is chosen when the table is made"));
            }
            "partition_by" | "partitions" | "time_unit" => {
                return Err(refusal(
                    "0A000",
                    format!("\"{name}\" places every row the table holds: it is chosen when the table is made"),
                ));
            }
            planned if PLANNED.contains(&planned) => {
                return Err(refusal("0A000", format!("parameter \"{planned}\" is not supported yet: the engine chooses it")));
            }
            other => return Err(refusal("22023", format!("unrecognized parameter \"{other}\""))),
        };
        // No age at all: a partition is column-only from the moment it is
        // made.
        if name == "column_only_after" && value.is_some_and(at_once) {
            self.column_only_after = Some("0".to_string());
            return Ok(());
        }
        if let Some(text) = value {
            let interval = age(name, text)?;
            if name == "partition_interval" {
                Step::of(interval)?;
            }
        }
        *slot = value.map(|v| v.trim().to_string());
        Ok(())
    }

    /// The settings as `name=value`, as `pg_class.reloptions` lists them.
    pub fn listed(&self) -> Vec<String> {
        let mut out = vec!["analytics=true".to_string()];
        for (name, value) in [
            ("partition_interval", &self.partition_interval),
            ("retention", &self.retention),
            ("columnar_after", &self.columnar_after),
            ("column_only_after", &self.column_only_after),
            ("store", &self.store),
            ("store_after", &self.store_after),
        ] {
            if let Some(v) = value {
                out.push(format!("{name}={v}"));
            }
        }
        if let Some(n) = self.partitions {
            out.push(format!("partitions={n}"));
        }
        if let Some(n) = self.row_group_size {
            out.push(format!("row_group_size={n}"));
        }
        if let Some(unit) = self.time_unit {
            out.push(format!("time_unit={}", unit.word()));
        }
        out
    }

    /// The form kept in the partition catalogue; [`Options::decode`] reads it.
    pub fn encode(&self) -> String {
        self.listed().join("\n")
    }

    /// `None` for a parent that is not an analytics table.
    pub fn decode(stored: &str) -> Option<Options> {
        let mut lines = stored.lines();
        if lines.next()? != "analytics=true" {
            return None;
        }
        let mut out = Options::default();
        for line in lines {
            let Some((name, value)) = line.split_once('=') else { continue };
            if name == "partitions" {
                out.partitions = value.parse().ok();
                continue;
            }
            if name == "row_group_size" {
                out.row_group_size = value.parse().ok();
                continue;
            }
            if name == "time_unit" {
                out.time_unit = TimeUnit::read(value).ok();
                continue;
            }
            let slot = match name {
                "partition_interval" => &mut out.partition_interval,
                "retention" => &mut out.retention,
                "columnar_after" => &mut out.columnar_after,
                "column_only_after" => &mut out.column_only_after,
                "store" => &mut out.store,
                "store_after" => &mut out.store_after,
                // A newer version's.
                _ => continue,
            };
            *slot = Some(value.to_string());
        }
        Some(out)
    }

    /// The instant before which a partition's rows are past the retention
    /// age at `now`; `None` while they are kept for good.
    pub fn retained_from(&self, now: i64) -> Option<i64> {
        Some(before(now, parse_interval(self.retention.as_deref()?)?))
    }

    /// Whether a partition is a column-only table from the moment it is
    /// made (`column_only_after = '0'`): its rows are written into row
    /// groups and no row copy is ever kept.
    pub fn column_only_at_once(&self) -> bool {
        self.column_only_after.as_deref().is_some_and(at_once)
    }

    /// The instant before which a partition becomes a column-only table;
    /// `None` while none does.
    pub fn column_only_before(&self, now: i64) -> Option<i64> {
        Some(before(now, parse_interval(self.column_only_after.as_deref()?)?))
    }

    /// The store a partition is moved onto, and the instant before which
    /// one is; `None` while none is.
    pub fn stored_before(&self, now: i64) -> Option<(&str, i64)> {
        Some((self.store.as_deref()?, before(now, parse_interval(self.store_after.as_deref()?)?)))
    }

    /// The instant before which a partition is written whole into row groups.
    pub fn columnar_before(&self, now: i64) -> i64 {
        let age = self.columnar_after.as_deref().unwrap_or(COLUMNAR_AFTER);
        parse_interval(age).map_or(i64::MIN, |i| before(now, i))
    }
}

/// The settings of `WITH (…)`'s inside: `name = value` each, the value a
/// string, a word or a number.
pub fn pairs(group: &str) -> Result<Vec<(String, Option<String>)>, Refusal> {
    let mut out: Vec<(String, Option<String>)> = Vec::new();
    for piece in crate::core::sql_scan::split_top_level(group, b',') {
        let piece = piece.trim();
        if piece.is_empty() {
            return Err(refusal("42601", "syntax error: an empty parameter"));
        }
        let (name, value) = match piece.split_once('=') {
            Some((n, v)) => (n.trim(), Some(v.trim())),
            None => (piece, None),
        };
        let name = name.trim_matches('"').to_ascii_lowercase();
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.') {
            return Err(refusal("42601", format!("syntax error: \"{piece}\" is not a parameter")));
        }
        crate::core::cancel::text_read(out.len() * 8);
        if out.iter().any(|(n, _)| *n == name) {
            return Err(refusal("22023", format!("parameter \"{name}\" specified more than once")));
        }
        let value = value.map(|v| match v.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
            Some(inner) => inner.replace("''", "'"),
            None => v.trim_matches('"').to_string(),
        });
        if value.as_ref().is_some_and(|v| v.contains('\n')) {
            return Err(refusal("22023", format!("invalid value for \"{name}\"")));
        }
        out.push((name, value));
    }
    Ok(out)
}

fn truth(name: &str, value: Option<&str>) -> Result<bool, Refusal> {
    match value.map(str::to_ascii_lowercase).as_deref() {
        None | Some("true" | "on" | "yes" | "1") => Ok(true),
        Some("false" | "off" | "no" | "0") => Ok(false),
        Some(other) => Err(refusal("22023", format!("invalid value for boolean option \"{name}\": {other}"))),
    }
}

/// The settings a `PARTITION BY … WITH (…)` gives its table, when
/// `analytics` is among them; any other `WITH (…)` is not this module's.
pub fn options_of(group: &str) -> Result<Option<Options>, Refusal> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(group, b"analytics") {
        return Ok(None);
    }
    let pairs = pairs(group)?;
    let Some((_, on)) = pairs.iter().find(|(n, _)| n == "analytics") else {
        return Ok(None);
    };
    if !truth("analytics", on.as_deref())? {
        return Ok(None);
    }
    let mut out = Options::default();
    for (name, value) in pairs.iter().filter(|(n, _)| n != "analytics") {
        let value = value.as_deref().ok_or_else(|| refusal("22023", format!("parameter \"{name}\" needs a value")))?;
        if name == "partitions" {
            out.partitions = Some(partitions_of(value)?);
            continue;
        }
        if name == "time_unit" {
            out.time_unit = Some(TimeUnit::read(value)?);
            continue;
        }
        out.set(name, Some(value))?;
    }
    Ok(Some(out))
}

// ---------------------------------------------------------------------------
// The statements
// ---------------------------------------------------------------------------

/// The types an analytics table's time column may have, and those of one
/// with a `time_unit`.
const TIMES: &[&str] = &["timestamptz", "timestamp", "date"];
const COUNTS: &[&str] = &["bigint", "int8"];

/// The columns of a `CREATE TABLE`'s list whose declared type is one of
/// `types`, as they are written, in order.
fn columns_of_type(list: &str, types: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    for piece in crate::core::sql_scan::split_top_level(list, b',') {
        let (toks, _) = lock_set::tokens_spanned(piece);
        let [Tok::Word { text, quoted }, Tok::Word { text: kind, quoted: false }, ..] = toks.as_slice() else { continue };
        let not_a_column = !quoted
            && ["CONSTRAINT", "PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "EXCLUDE", "NOT", "LIKE"].iter().any(|w| text.eq_ignore_ascii_case(w));
        if not_a_column || !types.iter().any(|t| kind.eq_ignore_ascii_case(t)) {
            continue;
        }
        // An array of them is not one.
        if piece.contains('[') || toks.iter().any(|t| lock_set::is_kw(t, "ARRAY")) {
            continue;
        }
        out.push(if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() });
    }
    out
}

/// `CREATE ANALYTICS TABLE …` as the `CREATE TABLE` it stands for; `None`
/// for any other statement.
pub fn expand(sql: &str) -> Option<Result<String, Refusal>> {
    let head = sql.trim_start().as_bytes();
    if !(head.len() > 6 && head[..6].eq_ignore_ascii_case(b"CREATE")) || !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"ANALYTICS") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(kw(0, "CREATE") && kw(1, "ANALYTICS") && kw(2, "TABLE")) {
        return None;
    }
    Some(expand_tokens(sql, &toks, &spans))
}

fn expand_tokens(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Result<String, Refusal> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut at = 3;
    if kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS") {
        at += 3;
    }
    let (_, _, open) = lock_set::relation_span_at(toks, at).ok_or_else(|| refusal("42601", "syntax error: expected the analytics table's name"))?;
    if kw(open, "AS") {
        return Err(refusal("0A000", "CREATE ANALYTICS TABLE … AS is not supported: create the table, then INSERT INTO it … SELECT"));
    }
    if toks.get(open) != Some(&Tok::Punct('(')) {
        return Err(refusal("42601", "syntax error: expected the analytics table's columns"));
    }
    let close = lock_set::past_parens(toks, open);
    let bad_end = || refusal("42601", "syntax error: expected WITH (…) or the end of CREATE ANALYTICS TABLE");
    let end = spans.get(close.wrapping_sub(1)).ok_or_else(bad_end)?;
    if toks.get(close - 1) != Some(&Tok::Punct(')')) {
        return Err(refusal("42601", "syntax error: the column list is not closed"));
    }
    let list = &sql[spans[open].end..end.start];
    // The statement through its column list, as a plain CREATE TABLE.
    let head = format!("CREATE {}", &sql[spans[2].start..end.end]);
    let mut settings: Vec<(String, Option<String>)> = Vec::new();
    let mut past = close;
    if kw(past, "WITH") && toks.get(past + 1) == Some(&Tok::Punct('(')) {
        let group_close = lock_set::past_parens(toks, past + 1);
        let group = spans.get(group_close.wrapping_sub(1)).ok_or_else(bad_end)?;
        settings = pairs(&sql[spans[past + 1].end..group.start])?;
        past = group_close;
    }
    if !(past >= toks.len() || (toks[past] == Tok::Punct(';') && past + 1 >= toks.len())) {
        return Err(bad_end());
    }
    let mut column = None;
    let mut by = None;
    let mut buckets = None;
    let mut unit = None;
    settings.retain(|(name, value)| {
        match name.as_str() {
            "time_column" => column = Some(value.clone().unwrap_or_default()),
            "partition_by" => by = Some(value.clone().unwrap_or_default()),
            "partitions" => buckets = Some(value.clone().unwrap_or_default()),
            "time_unit" => unit = Some(value.clone().unwrap_or_default()),
            _ => {}
        }
        !matches!(name.as_str(), "time_column" | "analytics" | "partition_by" | "partitions" | "time_unit")
    });
    let unit = unit.as_deref().map(TimeUnit::read).transpose()?;
    let buckets = buckets.as_deref().map(partitions_of).transpose()?;
    let by = match (by, buckets) {
        (Some(named), _) if named.trim().is_empty() => return Err(refusal("22023", "parameter \"partition_by\" needs a column's name")),
        (Some(named), _) => Some(named),
        (None, Some(_)) => {
            return Err(refusal("22023", "parameter \"partitions\" needs \"partition_by\": the column whose values are spread over them"));
        }
        (None, None) => None,
    };
    // Checked now, while the words are the statement's own.
    let mut options = Options::default();
    for (name, value) in &settings {
        let value = value.as_deref().ok_or_else(|| refusal("22023", format!("parameter \"{name}\" needs a value")))?;
        options.set(name, Some(value))?;
    }
    let column = match column {
        Some(named) if named.trim().is_empty() => return Err(refusal("22023", "parameter \"time_column\" needs a column's name")),
        Some(named) => named,
        // Any of several bigints could be the time.
        None if unit.is_some() => match columns_of_type(list, COUNTS).as_slice() {
            [only] => only.clone(),
            _ => {
                return Err(refusal(
                    "42P16",
                    "\"time_unit\" is for a table whose time is a bigint column: name that column with \"time_column\"",
                ));
            }
        },
        None => match columns_of_type(list, TIMES).into_iter().next() {
            Some(first) => first,
            // Made without one it was a table with no partitions, whose
            // retention could never be set, and a notice said so.
            None => {
                return Err(refusal(
                    "42P16",
                    "an analytics table is partitioned by time, and this one has no timestamptz, timestamp or date column: \
                     declare its time as one of those, or for a bigint that counts seconds, milliseconds or microseconds set \
                     \"time_column\" and \"time_unit\", or use CREATE TABLE … USING columnar for a table with no partitions",
                ));
            }
        },
    };
    if by.as_deref().is_some_and(|b| b.eq_ignore_ascii_case(&column)) {
        return Err(refusal("22023", "\"partition_by\" names the time column: the table is partitioned by it already"));
    }
    options.partitions = by.as_ref().map(|_| buckets.unwrap_or(PARTITIONS));
    options.time_unit = unit;
    let mut with = String::from("analytics = true");
    for entry in options.listed().iter().skip(1) {
        let (name, value) = entry.split_once('=').unwrap_or((entry, ""));
        with.push_str(&format!(", {name} = {}", crate::auth::quote(value)));
    }
    let quote = crate::core::rql::views::quote_ident;
    let key = match &by {
        Some(by) => format!("{}, {}", quote(by), quote(&column)),
        None => quote(&column),
    };
    Ok(format!("{head} PARTITION BY RANGE ({key}) USING columnar WITH ({with})"))
}

/// A statement that manages an analytics table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Manage {
    /// `ALTER TABLE t SET (name = value, …)`.
    Set { table: String, pairs: Vec<(String, Option<String>)> },
    /// `ALTER TABLE t RESET (name, …)`: back to automatic.
    Reset { table: String, names: Vec<String> },
    /// `ALTER TABLE t DROP PARTITIONS OLDER THAN 'age'`.
    DropOlder { table: String, age: String },
    /// `ALTER TABLE t CONVERT PARTITIONS OLDER THAN 'age' [TO COLUMNAR]`.
    ConvertOlder { table: String, age: String },
}

impl Manage {
    pub fn table(&self) -> &str {
        match self {
            Manage::Set { table, .. } | Manage::Reset { table, .. } | Manage::DropOlder { table, .. } | Manage::ConvertOlder { table, .. } => table,
        }
    }
}

/// [`Manage`] of `sql`; `None` for any other statement. A `SET` or `RESET`
/// is this module's only on a table that is an analytics table, which the
/// caller finds out.
pub fn manage(sql: &str) -> Option<Result<Manage, Refusal>> {
    let head = sql.trim_start().as_bytes();
    if !(head.len() > 5 && head[..5].eq_ignore_ascii_case(b"ALTER")) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(1, "TABLE") {
        return None;
    }
    let mut at = 2;
    if kw(at, "IF") && kw(at + 1, "EXISTS") {
        at += 2;
    }
    let (table, _, next) = lock_set::relation_span_at(&toks, at)?;
    let ends = |at: usize| at >= toks.len() || (toks[at] == Tok::Punct(';') && at + 1 >= toks.len());
    if (kw(next, "SET") || kw(next, "RESET")) && toks.get(next + 1) == Some(&Tok::Punct('(')) {
        let close = lock_set::past_parens(&toks, next + 1);
        if !ends(close) {
            return None;
        }
        let group = &sql[spans[next + 1].end..spans.get(close - 1)?.start];
        return Some(pairs(group).map(|pairs| match kw(next, "SET") {
            true => Manage::Set { table, pairs },
            false => Manage::Reset { table, names: pairs.into_iter().map(|(n, _)| n).collect() },
        }));
    }
    let drops = kw(next, "DROP");
    if !((drops || kw(next, "CONVERT")) && kw(next + 1, "PARTITIONS")) {
        return None;
    }
    if !(kw(next + 2, "OLDER") && kw(next + 3, "THAN")) {
        return Some(Err(refusal("42601", "syntax error: expected OLDER THAN '<age>' after PARTITIONS")));
    }
    // `'30 days'`, with or without INTERVAL before it.
    let value = if kw(next + 4, "INTERVAL") { next + 5 } else { next + 4 };
    let text = spans.get(value).and_then(|s| sql.get(s.clone())).unwrap_or("");
    let Some(inner) = text.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) else {
        return Some(Err(refusal("42601", "syntax error: expected an age such as '30 days' after OLDER THAN")));
    };
    let inner = inner.replace("''", "'");
    if let Err(e) = age("older than", &inner) {
        return Some(Err(e));
    }
    let mut after = value + 1;
    if !drops && kw(after, "TO") {
        if !kw(after + 1, "COLUMNAR") {
            return Some(Err(refusal("0A000", "partitions are converted TO COLUMNAR")));
        }
        after += 2;
    }
    if !ends(after) {
        return Some(Err(refusal("42601", "syntax error at the end of the statement")));
    }
    Some(Ok(if drops { Manage::DropOlder { table, age: inner } } else { Manage::ConvertOlder { table, age: inner } }))
}

/// `SUMMARIZE t` and `SHOW PARTITIONS FROM t` as the queries they stand
/// for; `None` for any other statement, and for a table there is none of
/// (the statement is then refused by name further on).
pub fn as_query(database: &crate::core::database::Database, sql: &str) -> Option<Result<String, Refusal>> {
    let head = sql.trim_start().as_bytes();
    let starts = |w: &[u8]| head.len() > w.len() && head[..w.len()].eq_ignore_ascii_case(w) && head[w.len()].is_ascii_whitespace();
    let summarize = starts(b"SUMMARIZE");
    if !(summarize || starts(b"SHOW")) {
        return None;
    }
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let at = match summarize {
        true => 1 + kw(1, "TABLE") as usize,
        false if kw(1, "PARTITIONS") && kw(2, "FROM") => 3,
        false => return None,
    };
    let Some((table, _, next)) = lock_set::relation_span_at(&toks, at) else {
        return Some(Err(refusal("42601", "syntax error: expected a table's name")));
    };
    if !(next >= toks.len() || (toks[next] == Tok::Punct(';') && next + 1 >= toks.len())) {
        let what = if summarize { "SUMMARIZE" } else { "SHOW PARTITIONS FROM" };
        return Some(Err(refusal("42601", format!("syntax error: {what} takes one table's name"))));
    }
    let missing = || refusal("42P01", format!("relation \"{table}\" does not exist"));
    if !summarize {
        if !database.has_table(&table) {
            return Some(Err(missing()));
        }
        return Some(Ok(format!(
            "SELECT partition_name, range_from, range_to, storage, row_groups, rows_in_columns, rows_outside, columnar_bytes, total_bytes \
             FROM pg_rdb_columnar_partitions WHERE table_name = {} ORDER BY range_from, partition_name",
            crate::auth::quote(&table.to_ascii_lowercase())
        )));
    }
    let Some(view) = database.schema_view(&table) else { return Some(Err(missing())) };
    Some(Ok(summary(&table, view.schema())))
}

/// One row for each column of `table`: its type, least and greatest value,
/// how many are distinct, the mean and deviation of a number, the rows and
/// the share of them that is NULL.
fn summary(table: &str, schema: &crate::core::row::schema::TableSchema) -> String {
    use crate::core::db_type::DbType;
    use crate::core::rql::catalog_model::{column_type_and_modifier, format_type};
    let mut fields: Vec<_> =
        schema.fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)).collect();
    fields.sort_by_key(|f| f.write_order);
    let from = crate::core::rql::views::quote_ident(table);
    let each: Vec<String> = fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let c = crate::core::rql::views::quote_ident(&f.name);
            let (oid, modifier) = column_type_and_modifier(f, schema);
            let kind = format_type(oid, Some(modifier)).unwrap_or_default();
            let number = matches!(
                f.db_type,
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 | DbType::F32 | DbType::F64 | DbType::DECIMAL
            );
            let ordered = number || matches!(f.db_type, DbType::DATE | DbType::DATETIME | DbType::TIME) || (f.db_type == DbType::STRING && !f.json_text);
            let counted = ordered || matches!(f.db_type, DbType::BOOL | DbType::UUID);
            let or_null = |on: bool, e: String, t: &str| if on { e } else { format!("CAST(NULL AS {t})") };
            format!(
                "SELECT {} AS ordinal, {} AS column_name, {} AS column_type, {} AS min, {} AS max, {} AS distinct_values, {} AS avg, {} AS stddev, \
                 count(*) AS row_count, count(*) - count({c}) AS null_count FROM {from}",
                i + 1,
                crate::auth::quote(&f.name),
                crate::auth::quote(&kind),
                or_null(ordered, format!("CAST(min({c}) AS text)"), "text"),
                or_null(ordered, format!("CAST(max({c}) AS text)"), "text"),
                or_null(counted, format!("count(DISTINCT {c})"), "bigint"),
                or_null(number, format!("CAST(avg({c}) AS double precision)"), "double precision"),
                or_null(number, format!("CAST(stddev({c}) AS double precision)"), "double precision"),
            )
        })
        .collect();
    if each.is_empty() {
        return format!("SELECT count(*) AS row_count FROM {from}");
    }
    format!(
        "SELECT column_name, column_type, min, max, distinct_values, avg, stddev, row_count, null_count FROM ({}) AS summary ORDER BY ordinal",
        each.join(" UNION ALL ")
    )
}

// ---------------------------------------------------------------------------
// Time
// ---------------------------------------------------------------------------

/// `at` moved by `months`, its day cut to the month's last, as PostgreSQL
/// adds months.
fn add_months(at: i64, months: i64) -> i64 {
    let (days, time) = (at.div_euclid(DAY), at.rem_euclid(DAY));
    let (y, m, d) = civil_from_days(days);
    let total = y * 12 + (m as i64 - 1) + months;
    let (y, m) = (total.div_euclid(12), total.rem_euclid(12) as u32 + 1);
    let next = if m == 12 { days_from_civil(y + 1, 1, 1) } else { days_from_civil(y, m + 1, 1) };
    let last = (next - days_from_civil(y, m, 1)) as u32;
    days_from_civil(y, m, d.min(last)) * DAY + time
}

/// `now` less `age`, months first, as `now() - interval` is.
pub fn before(now: i64, age: Interval) -> i64 {
    add_months(now, -(age.months as i64)).saturating_sub(age.days as i64 * DAY).saturating_sub(age.micros)
}

/// The instant `age` ago.
pub fn older_than(now: i64, age: &str) -> Option<i64> {
    parse_interval(age).map(|i| before(now, i))
}

/// The stretch of time of one partition; an open end is the end of time. The
/// bounds of a table with a `time_unit` are numbers of that unit.
pub fn stretch(bound: &Bound, unit: Option<TimeUnit>) -> Option<(i64, i64)> {
    // The time column is the key's last: alone, or after a bucket's number.
    let Bound::Range { from, to } = bound else { return None };
    let at = |edge: Option<&Edge>| match edge? {
        Edge::Min => Some(i64::MIN),
        Edge::Max => Some(i64::MAX),
        Edge::Value(Scalar::Instant(v)) => Some(*v),
        Edge::Value(Scalar::Int(v)) => unit.map(|u| u.edge(*v)),
        Edge::Value(_) => None,
    };
    Some((at(from.last())?, at(to.last())?))
}

pub fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as i64)
}

/// An instant as a bound is written: UTC, named for a `timestamptz`.
pub fn printed(kind: Kind, at: i64) -> String {
    let (days, time) = (at.div_euclid(DAY), at.rem_euclid(DAY));
    let (y, m, d) = civil_from_days(days);
    let date = format!("{y:04}-{m:02}-{d:02}");
    if kind == Kind::Date {
        return date;
    }
    let s = time / 1_000_000;
    let mut out = format!("{date} {:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60);
    if time % 1_000_000 != 0 {
        out.push_str(&format!(".{:06}", time % 1_000_000));
    }
    if kind == Kind::TimestampTz {
        out.push_str("+00");
    }
    out
}

/// [`printed`], or the number of a time column with a unit.
pub fn bound_text(kind: Kind, unit: Option<TimeUnit>, at: i64) -> String {
    match unit {
        Some(unit) => unit.value(at).to_string(),
        None => printed(kind, at),
    }
}

/// The key value of a time column at `at`.
pub fn key_at(unit: Option<TimeUnit>, at: i64) -> Scalar {
    match unit {
        Some(unit) => Scalar::Int(unit.value(at) as i128),
        None => Scalar::Instant(at),
    }
}

/// The length of a partition: a run of calendar months, or of time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Time(i64),
    Months(i64),
}

/// The lengths an automatic interval is chosen from.
const LADDER: &[Step] = &[
    Step::Time(HOUR),
    Step::Time(3 * HOUR),
    Step::Time(6 * HOUR),
    Step::Time(12 * HOUR),
    Step::Time(DAY),
    Step::Time(7 * DAY),
    Step::Months(1),
    Step::Months(3),
    Step::Months(12),
];
/// A week's place in [`LADDER`]: what a new table starts with.
const WEEK: usize = 5;
/// A day's: the least for a `date`.
const ONE_DAY: usize = 4;

impl Step {
    fn of(interval: Interval) -> Result<Step, Refusal> {
        if interval.months != 0 {
            if interval.days != 0 || interval.micros != 0 {
                return Err(refusal("22023", "\"partition_interval\" is either a number of months or years, or of days and hours"));
            }
            return Ok(Step::Months(interval.months as i64));
        }
        let micros = (interval.days as i64).saturating_mul(DAY).saturating_add(interval.micros);
        if micros < 60_000_000 {
            return Err(refusal("22023", "\"partition_interval\" must be at least one minute"));
        }
        Ok(Step::Time(micros))
    }

    /// About how long it is.
    fn span(self) -> i64 {
        match self {
            Step::Time(t) => t,
            Step::Months(m) => m * 365 * DAY / 12,
        }
    }

    /// The stretch of this length `at` is in.
    fn cell(self, at: i64) -> (i64, i64) {
        match self {
            Step::Time(t) => {
                let from = MONDAY + (at - MONDAY).div_euclid(t) * t;
                (from, from.saturating_add(t))
            }
            Step::Months(n) => {
                let (y, m, _) = civil_from_days(at.div_euclid(DAY));
                let first = (y * 12 + m as i64 - 1).div_euclid(n) * n;
                let start = |total: i64| days_from_civil(total.div_euclid(12), total.rem_euclid(12) as u32 + 1, 1).saturating_mul(DAY);
                (start(first), start(first + n))
            }
        }
    }
}

/// A partition a table has: its stretch and the rows in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Held {
    pub from: i64,
    pub to: i64,
    pub rows: u64,
}

/// The stretch of the new partition for a row at `at`, which none of `held`
/// takes: one step of the grid, cut where a neighbour begins or ends.
pub fn place(options: &Options, kind: Kind, held: &[Held], at: i64) -> Result<(i64, i64), Refusal> {
    if crate::core::session_zone::is_infinite(at) {
        return Err(refusal("0A000", "no partition is made for an infinite time: create one that takes it"));
    }
    let step = match &options.partition_interval {
        Some(text) => {
            let step = Step::of(age("partition_interval", text)?)?;
            if kind == Kind::Date && matches!(step, Step::Time(t) if t % DAY != 0) {
                return Err(refusal("22023", "\"partition_interval\" must be whole days: the table is partitioned by a date"));
            }
            if let Some(unit) = options.time_unit
                && matches!(step, Step::Time(t) if t % unit.micros() != 0)
            {
                return Err(refusal("22023", format!("\"partition_interval\" must be whole {}, the table's \"time_unit\"", unit.word())));
            }
            step
        }
        None => LADDER[automatic(options, kind, held, at)],
    };
    let (mut from, mut to) = step.cell(at);
    for h in held {
        if h.to <= at {
            from = from.max(h.to);
        } else if h.from > at {
            to = to.min(h.from);
        }
    }
    Ok((from, to))
}

/// The automatic interval's place in [`LADDER`] near `at`: the length of the
/// nearest partitions, shorter where they hold too many rows for one, longer
/// where a table with several has hardly any in each, or has very many.
fn automatic(options: &Options, kind: Kind, held: &[Held], at: i64) -> usize {
    let least = if kind == Kind::Date { ONE_DAY } else { 0 };
    // A partition goes when its newest row is past the retention age, so a
    // long one would keep rows long after it.
    let most = match options.retained_from(0) {
        Some(from) => LADDER.iter().rposition(|s| s.span() <= -from / 8).unwrap_or(0).max(least),
        None => LADDER.len() - 1,
    };
    let start = WEEK.clamp(least, most);
    let bounded = |h: &&Held| h.from != i64::MIN && h.to != i64::MAX;
    let mut near: Vec<&Held> = held.iter().filter(bounded).collect();
    near.sort_by_key(|h| if h.to <= at { at - h.to } else { h.from - at });
    let Some(nearest) = near.first() else { return start };
    let mut level = LADDER.iter().position(|s| s.span() >= nearest.to - nearest.from - 4 * DAY).unwrap_or(LADDER.len() - 1);
    if let Some(exact) = LADDER.iter().position(|s| s.cell(nearest.from) == (nearest.from, nearest.to)) {
        level = exact;
    }
    near.truncate(3);
    let rows: u64 = near.iter().map(|h| h.rows).sum();
    let span: i64 = near.iter().map(|h| h.to - h.from).sum::<i64>().max(1);
    let expected = |level: usize| (rows as f64 / span as f64 * LADDER[level].span() as f64) as u64;
    if held.len() >= MANY_PARTITIONS || (held.len() >= 4 && expected(level) < FEW_ROWS) {
        level = (level + 1).min(LADDER.len() - 1);
    } else {
        while level > 0 && expected(level) > MANY_ROWS {
            level -= 1;
        }
    }
    level.clamp(least, most)
}

/// The automatic interval as it stands for a row at `at`, in words; `None`
/// when the table's was given.
pub fn automatic_interval(options: &Options, kind: Kind, held: &[Held], at: i64) -> Option<String> {
    if options.partition_interval.is_some() {
        return None;
    }
    Some(match LADDER[automatic(options, kind, held, at)] {
        Step::Months(12) => "1 year".to_string(),
        Step::Months(1) => "1 month".to_string(),
        Step::Months(n) => format!("{n} months"),
        Step::Time(DAY) => "1 day".to_string(),
        Step::Time(HOUR) => "1 hour".to_string(),
        Step::Time(t) if t % DAY == 0 => format!("{} days", t / DAY),
        Step::Time(t) => format!("{} hours", t / HOUR),
    })
}

/// The name of the partition of `parent` that starts at `from`, one `taken`
/// does not say is used.
pub fn partition_name(parent: &str, from: i64, taken: impl Fn(&str) -> bool) -> String {
    let (y, m, d) = civil_from_days(from.div_euclid(DAY));
    let minute = from.rem_euclid(DAY) / 60_000_000;
    let mut tail = format!("_p{y:04}{m:02}{d:02}");
    if from.rem_euclid(DAY) != 0 {
        tail.push_str(&format!("_{:02}{:02}", minute / 60, minute % 60));
    }
    // PostgreSQL's 63 bytes, with room for a number.
    let mut head = parent.to_ascii_lowercase();
    while head.len() + tail.len() > 59 {
        head.pop();
    }
    let name = format!("{head}{tail}");
    if !taken(&name) {
        return name;
    }
    (2..).map(|n| format!("{name}_{n}")).find(|n| !taken(n)).unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> i64 {
        match crate::core::rql::declared_partitions::Scalar::parse(Kind::Timestamp, text) {
            Some(crate::core::rql::declared_partitions::Scalar::Instant(v)) => v,
            other => panic!("{text}: {other:?}"),
        }
    }

    #[test]
    fn the_statement_is_expanded() {
        let ok = |sql: &str| expand(sql).expect("recognised").expect("accepted");
        assert_eq!(
            ok("CREATE ANALYTICS TABLE m (ts timestamptz NOT NULL, v numeric(10,2)) WITH (retention = '400 days');"),
            "CREATE TABLE m (ts timestamptz NOT NULL, v numeric(10,2)) PARTITION BY RANGE (\"ts\") USING columnar \
             WITH (analytics = true, retention = '400 days')"
        );
        assert_eq!(
            ok("create analytics table if not exists m (id int, d date, t timestamp) with (time_column = 't')"),
            "CREATE table if not exists m (id int, d date, t timestamp) PARTITION BY RANGE (\"t\") USING columnar WITH (analytics = true)"
        );
        assert!(expand("CREATE TABLE analytics (a int)").is_none());
        for (bad, code) in [
            ("CREATE ANALYTICS TABLE m (a int) WITH (retention = '1 day')", "42P16"),
            ("CREATE ANALYTICS TABLE m (ts bigint, v int)", "42P16"),
            ("CREATE ANALYTICS TABLE m (a int, d date[])", "42P16"),
            ("CREATE ANALYTICS TABLE m (t date) WITH (retention = 'soon')", "22007"),
            ("CREATE ANALYTICS TABLE m (t date) WITH (retention = '-1 day')", "22023"),
            ("CREATE ANALYTICS TABLE m (t date) WITH (compression = 'zstd')", "0A000"),
            ("CREATE ANALYTICS TABLE m (t date) WITH (colour = 'red')", "22023"),
            ("CREATE ANALYTICS TABLE m AS SELECT 1", "0A000"),
            ("CREATE ANALYTICS TABLE m (t date) PARTITION BY RANGE (t)", "42601"),
        ] {
            match expand(bad) {
                Some(Err(e)) => assert_eq!(e.0, code, "{bad}: {}", e.1),
                other => panic!("{bad}: {other:?}"),
            }
        }
    }

    #[test]
    fn settings_are_kept_and_read_back() {
        let o = options_of("analytics = true, retention = '1 year', partition_interval = '1 month'").unwrap().unwrap();
        assert_eq!(Options::decode(&o.encode()), Some(o.clone()));
        assert_eq!(o.retained_from(at("2026-03-01 00:00:00")), Some(at("2025-03-01 00:00:00")));
        assert_eq!(options_of("fillfactor = 70").unwrap(), None);
        assert_eq!(Options::decode(""), None);
    }

    /// A time column that counts: every unit has the instants of the others,
    /// and a number that cannot be one is refused, not wrapped.
    #[test]
    fn a_bigint_time_column_counts_in_its_unit() {
        let ok = |sql: &str| expand(sql).expect("recognised").expect("accepted");
        assert_eq!(
            ok("CREATE ANALYTICS TABLE m (ts bigint, v int) WITH (time_unit = 'Milliseconds')"),
            "CREATE TABLE m (ts bigint, v int) PARTITION BY RANGE (\"ts\") USING columnar \
             WITH (analytics = true, time_unit = 'milliseconds')"
        );
        assert!(ok("CREATE ANALYTICS TABLE m (id bigint, ts int8) WITH (time_unit = 'seconds', time_column = 'ts')").contains("RANGE (\"ts\")"));
        for (bad, code) in [
            ("CREATE ANALYTICS TABLE m (id bigint, ts bigint) WITH (time_unit = 'seconds')", "42P16"),
            ("CREATE ANALYTICS TABLE m (ts int) WITH (time_unit = 'seconds')", "42P16"),
            ("CREATE ANALYTICS TABLE m (ts bigint) WITH (time_unit = 'hours')", "22023"),
        ] {
            assert_eq!(expand(bad).unwrap().unwrap_err().0, code, "{bad}");
        }
        let day = at("2026-01-01 00:00:00");
        for (unit, per) in [(TimeUnit::Seconds, 1), (TimeUnit::Milliseconds, 1_000), (TimeUnit::Microseconds, 1_000_000)] {
            let o = Options { time_unit: Some(unit), partition_interval: Some("1 day".into()), ..Options::default() };
            assert_eq!(Options::decode(&o.encode()), Some(o.clone()));
            let first = 1_767_225_600 * per;
            assert_eq!(unit.instant(first), Ok(day));
            assert_eq!(place(&o, Kind::Int, &[], unit.instant(first).unwrap()), Ok((day, day + DAY)));
            assert_eq!(place(&o, Kind::Int, &[], unit.instant(first - 1).unwrap()), Ok((day - DAY, day)));
            // Before 1970.
            assert_eq!(place(&o, Kind::Int, &[], unit.instant(-1).unwrap()), Ok((-DAY, 0)));
            for far in [i64::MAX, i64::MIN] {
                assert_eq!(unit.instant(far as i128).unwrap_err().0, "22008");
            }
            let bound = |from: i128, to: Edge| Bound::Range { from: vec![Edge::Value(Scalar::Int(from))], to: vec![to] };
            let end = Edge::Value(Scalar::Int(first + 86_400 * per));
            assert_eq!(stretch(&bound(first, end.clone()), Some(unit)), Some((day, day + DAY)));
            assert_eq!(stretch(&bound(i64::MIN as i128, Edge::Max), Some(unit)), Some((i64::MIN, i64::MAX)));
            assert_eq!(stretch(&bound(first, end), None), None);
            assert_eq!((unit.value(day) as i128, unit.value(day + DAY) as i128), (first, first + 86_400 * per));
        }
        // Not a whole number of the unit.
        let odd = |unit| Options { time_unit: Some(unit), partition_interval: Some("60.5 seconds".into()), ..Options::default() };
        assert_eq!(place(&odd(TimeUnit::Seconds), Kind::Int, &[], 0).unwrap_err().0, "22023");
        assert!(place(&odd(TimeUnit::Milliseconds), Kind::Int, &[], 0).is_ok());
        assert_eq!(Options::default().set("time_unit", Some("seconds")).unwrap_err().0, "0A000");
        // The last month there is, and one that ends past every instant.
        let long = Options { partition_interval: Some("400000 years".into()), ..Options::default() };
        assert!(place(&long, Kind::Timestamp, &[], day).is_ok_and(|(from, to)| from <= day && day < to));
    }

    #[test]
    fn management_statements_are_read() {
        let ok = |sql: &str| manage(sql).expect("recognised").expect("accepted");
        assert_eq!(ok("ALTER TABLE m DROP PARTITIONS OLDER THAN '1 year'"), Manage::DropOlder { table: "m".into(), age: "1 year".into() });
        assert_eq!(
            ok("alter table m convert partitions older than interval '30 days' to columnar;"),
            Manage::ConvertOlder { table: "m".into(), age: "30 days".into() }
        );
        assert_eq!(
            ok("ALTER TABLE m SET (retention = '2 years')"),
            Manage::Set { table: "m".into(), pairs: vec![("retention".into(), Some("2 years".into()))] }
        );
        assert_eq!(ok("ALTER TABLE m RESET (retention)"), Manage::Reset { table: "m".into(), names: vec!["retention".into()] });
        assert!(manage("ALTER TABLE m DROP COLUMN partitions").is_none());
        assert!(manage("ALTER TABLE m SET SCHEMA x").is_none());
    }

    #[test]
    fn partitions_are_placed_on_the_calendar_and_beside_their_neighbours() {
        let auto = Options::default();
        let first = place(&auto, Kind::TimestampTz, &[], at("2026-12-17 10:00:00")).unwrap();
        assert_eq!(first, (at("2026-12-14 00:00:00"), at("2026-12-21 00:00:00")));
        let monthly = Options { partition_interval: Some("1 month".into()), ..Options::default() };
        let held = [Held { from: first.0, to: first.1, rows: 10 }];
        assert_eq!(place(&monthly, Kind::Date, &held, at("2026-12-01")).unwrap(), (at("2026-12-01"), at("2026-12-14")));
        assert_eq!(place(&monthly, Kind::Date, &held, at("2026-12-21")).unwrap(), (at("2026-12-21"), at("2027-01-01")));
        // Before 1970, and a leap day.
        assert_eq!(place(&monthly, Kind::Date, &[], at("1968-02-29")).unwrap(), (at("1968-02-01"), at("1968-03-01")));
        let half = Options { partition_interval: Some("12 hours".into()), ..Options::default() };
        assert!(place(&half, Kind::Date, &[], 0).is_err());
        // Any instant is in the stretch made for it, and no stretch meets another.
        let mut held: Vec<Held> = Vec::new();
        let mut t = at("2001-01-01");
        for i in 0..400i64 {
            t += (i * 7919 % 97) * DAY / 3;
            if held.iter().any(|h| h.from <= t && t < h.to) {
                continue;
            }
            let (from, to) = place(&auto, Kind::Timestamp, &held, t).unwrap();
            assert!(from <= t && t < to);
            assert!(held.iter().all(|h| h.to <= from || to <= h.from));
            held.push(Held { from, to, rows: 100 });
        }
        assert!(held.len() < 60, "small partitions did not grow: {}", held.len());
    }

    #[test]
    fn an_automatic_interval_follows_the_rows_and_the_retention() {
        let auto = Options::default();
        let week = 7 * DAY;
        let busy = [Held { from: MONDAY, to: MONDAY + week, rows: 700_000_000 }];
        assert_eq!(LADDER[automatic(&auto, Kind::Timestamp, &busy, MONDAY + week)], Step::Time(3 * HOUR));
        assert_eq!(LADDER[automatic(&auto, Kind::Date, &busy, MONDAY + week)], Step::Time(DAY));
        let short = Options { retention: Some("8 days".into()), ..Options::default() };
        assert_eq!(LADDER[automatic(&short, Kind::Timestamp, &[], 0)], Step::Time(DAY));
    }

    #[test]
    fn names_are_unique_and_short() {
        assert_eq!(partition_name("M", at("2026-12-14"), |_| false), "m_p20261214");
        assert_eq!(partition_name("m", at("2026-12-14 06:30:00"), |_| false), "m_p20261214_0630");
        assert_eq!(partition_name("m", at("2026-12-14"), |n| n == "m_p20261214"), "m_p20261214_2");
        assert!(partition_name(&"é".repeat(60), 0, |_| false).len() <= 63);
    }
}
