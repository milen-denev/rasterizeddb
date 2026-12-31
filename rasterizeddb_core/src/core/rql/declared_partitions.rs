//! Declarative `RANGE` and `LIST` partitioning (PostgreSQL's `PARTITION BY
//! RANGE (c)` / `LIST (c)`, `PARTITION OF … FOR VALUES …`, `ATTACH` and
//! `DETACH PARTITION`), built above the engine as views are.
//!
//! This is not `core::partition`, the engine's hash partitioning, whose
//! partitions are file sets of one table chosen by a frozen hash. Here a
//! partition is an ordinary table with a name, as in PostgreSQL: it can be
//! read, written, indexed, detached and dropped on its own, which is what
//! time-based retention (`DROP TABLE events_2025_01`) needs.
//!
//! # Shape
//!
//! - The **parent** is a real table that holds no rows: its columns answer
//!   the catalogues, `Describe` and privileges. Its row in [`PART_TABLE`]
//!   keeps the strategy, the key columns and its **recipe**: the `CREATE
//!   TABLE` it was made with and every `ALTER TABLE` and `CREATE INDEX` run
//!   on it since.
//! - A **partition** is a table made by replaying the recipe under its own
//!   name (or attached as it is), with a row holding its bound.
//! - A statement that names the parent is rewritten by the wire
//!   (`pgwire::declared_partition_statements`) before anything plans it: a
//!   read becomes the `UNION ALL` of the partitions its `WHERE` can reach,
//!   an `INSERT` is routed by its key values, an `UPDATE` or `DELETE` runs
//!   on each partition it can reach. DDL on the parent runs on every
//!   partition and joins the recipe.
//!
//! # Bounds
//!
//! A bound is stored as the engine printed it after a cast to the key
//! column's type (`SELECT CAST(<bound> AS <type>)`), and compared here as a
//! [`Scalar`]: a number, an instant, bytes, or text. The values of an `INSERT`
//! are brought to the same form, read straight from a plain literal or
//! computed by the engine for anything else, and the value routed is the
//! value stored. So routing never depends on how a literal was spelled.
//!
//! A `RANGE` key is one or more integer, `numeric`, `double precision`,
//! `date`, `time`, `timestamp`, `timestamptz` or `bytea` columns, compared as
//! a row; a `LIST` key is one column, which may also be `text` or `uuid`.
//!
//! [`Registry`] keeps the names of the parents this process has seen, a
//! superset of those any snapshot sees, so a statement naming none costs a
//! few substring checks and no read.

use std::sync::atomic::{AtomicU64, Ordering};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::row::row::ColumnWritePayload;
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::analytics::{self, Options};
use crate::core::rql::foreign_key::ForeignKey;
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::nullable;

/// The per-database system table of parents and partitions.
pub const PART_TABLE: &str = "__rdb_partitions";

pub(crate) const PART_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_partitions (name TEXT PRIMARY KEY, parent TEXT NOT NULL, \
     strategy TEXT NOT NULL, key_column TEXT NOT NULL, bound TEXT NOT NULL, recipe TEXT NOT NULL)";

/// How long the names read from the catalogue table are trusted; as
/// `views::RELOAD_AFTER_MS`.
const RELOAD_AFTER_MS: u64 = 2_000;

/// The most partitions one parent may have: a statement that cannot be
/// narrowed names every one of them.
pub const MAX_PARTITIONS: usize = 4096;

/// The most columns a partition key may have, PostgreSQL's
/// `PARTITION_MAX_KEYS`.
pub const MAX_KEY_COLUMNS: usize = 32;

/// A refusal: its SQLSTATE and message.
pub type Refusal = (&'static str, String);

fn refusal(code: &'static str, message: impl Into<String>) -> Refusal {
    (code, message.into())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The names of the partitioned parents a database's statements are checked
/// for, lowercased.
#[derive(Default)]
pub struct Registry {
    names: dashmap::DashMap<String, ()>,
    /// Those of `names` a plain table was made under in the block that
    /// dropped the parent, with that block's transaction: a name still,
    /// until the block ends ([`remade`]).
    remade: dashmap::DashMap<String, TxId>,
    loaded_at: AtomicU64,
    /// The names of the partitions, lowercased: every one there is, and
    /// some there were ([`is_no_partition`]). With each the parent it was
    /// last known under ([`noted_parent`]).
    partitions: dashmap::DashMap<String, String>,
    /// The last writer of the catalogue, plus one, when `partitions` was
    /// read from it and nothing was being written to it; 0 before that.
    partitions_as_of: AtomicU64,
    /// When `partitions` was last read, in milliseconds; 0 before that.
    partitions_read_at: AtomicU64,
    /// What each partition takes, with the last writer of the catalogue it
    /// was read after ([`rule_of`]). `None` for a table that is none.
    rules: dashmap::DashMap<String, (TxId, Option<Arc<Rule>>)>,
    /// Each parent a foreign key was asked of, with its partitions, kept as
    /// `rules` are ([`holding`]).
    parents: dashmap::DashMap<String, (TxId, Arc<Parent>)>,
}

impl Registry {
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.names.contains_key(name) || self.names.contains_key(&name.to_ascii_lowercase())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    fn note(&self, name: &str) {
        self.names.insert(name.to_ascii_lowercase(), ());
    }

    /// The name is a parent this process has just made.
    fn note_made(&self, name: &str) {
        self.remade.remove(&name.to_ascii_lowercase());
        self.note(name);
    }

    /// The catalogue row of the partition `name` was written by this process.
    fn note_partition(&self, name: &str, parent: &str) {
        self.partitions.insert(name.to_ascii_lowercase(), parent.to_ascii_lowercase());
        self.rules.clear();
    }

    fn holds_partition(&self, name: &str) -> bool {
        // The name as it is kept first: no copy of it is made then.
        self.partitions.contains_key(name)
            || name.bytes().any(|b| b.is_ascii_uppercase()) && self.partitions.contains_key(&name.to_ascii_lowercase())
    }

    fn mentioned_in(&self, sql: &str) -> bool {
        self.names
            .iter()
            .any(|entry| crate::core::sql_scan::contains_ignore_ascii_case(sql, entry.key().as_bytes()))
    }
}

/// Whether `sql` may name a partitioned parent of `database`: the cheap
/// check that keeps the rewrite off every statement that names none.
pub async fn may_name_a_parent(database: &Arc<Database>, sql: &str) -> bool {
    if !database.has_table(PART_TABLE) {
        return false;
    }
    let registry = &database.declared_partitions;
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    let now = now_ms();
    let first = loaded_at == 0;
    if first
        || now.saturating_sub(loaded_at) >= RELOAD_AFTER_MS
            && registry.loaded_at.compare_exchange(loaded_at, now, Ordering::AcqRel, Ordering::Acquire).is_ok()
    {
        if add_parents(database, None).await.is_ok() && first {
            registry.loaded_at.store(now, Ordering::Release);
            warn_of_generated_keys(database).await;
        }
    }
    if !registry.remade.is_empty() {
        let named: Vec<String> = registry
            .remade
            .iter()
            .filter(|entry| crate::core::sql_scan::contains_ignore_ascii_case(sql, entry.key().as_bytes()))
            .filter(|entry| !database.transactions.is_running(*entry.value()))
            .map(|entry| entry.key().clone())
            .collect();
        for name in named {
            if let Ok(false) = is_listed(database, &name, None).await {
                // Under the mark's lock: a parent made since takes it first.
                registry.remade.remove_if(&name, |name, _| {
                    registry.names.remove(name);
                    true
                });
            }
        }
    }
    registry.mentioned_in(sql)
}

/// Whether the catalogue has a row of the table `name`, as `tx` sees it; as
/// it is committed for `None`.
async fn is_listed(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<bool, String> {
    let sql = format!("SELECT name FROM {PART_TABLE} WHERE name = {}", crate::auth::quote(name));
    crate::core::rql::statement_snapshot::apart(rows(database, &sql, tx)).await.map(|found| !found.is_empty())
}

/// A table was made, or renamed, to `name`: when it is a plain one and a
/// partitioned table had the name before it, statements that name it are no
/// longer taken for that one's. They were, until the server was started
/// again: a `WITH` that writes it or `TRUNCATE ONLY` was refused.
pub(crate) async fn remade(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let registry = &database.declared_partitions;
    let name = name.to_ascii_lowercase();
    if !registry.names.contains_key(&name) || is_listed(database, &name, tx).await? {
        return Ok(());
    }
    // The drop may be this block's own, and rolled back with it or to a
    // savepoint, the parent the block's own too.
    match tx {
        Some(tx) => drop(registry.remade.insert(name, database.transactions.top_level(tx))),
        None => drop(registry.names.remove(&name)),
    }
    Ok(())
}

async fn add_parents(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    for name in parent_names(database, tx).await? {
        database.declared_partitions.note(&name);
    }
    Ok(())
}

/// Adds the parents and partitions `tx` sees to the names statements are
/// checked for (`rql::applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    add_parents(database, tx).await?;
    let found = rows(database, &format!("SELECT name, parent FROM {PART_TABLE} WHERE parent <> ''"), tx).await?;
    for row in found {
        if let [name, parent] = row.as_slice() {
            database.declared_partitions.note_partition(name, parent);
        }
    }
    Ok(())
}

/// Says which tables were made with a generated column as their key, before
/// that was refused: a row is placed before the value is computed, so all of
/// them are in the default partition and a query reads every partition.
async fn warn_of_generated_keys(database: &Arc<Database>) {
    let sql = format!("SELECT name, key_column FROM {PART_TABLE} WHERE parent = ''");
    for row in rows(database, &sql, None).await.unwrap_or_default() {
        let [name, keys] = row.as_slice() else { continue };
        if let Some(key) = generated_key(database, name, &split_keys(keys)) {
            log::warn!(
                "the partitioned table \"{name}\" has the generated column \"{key}\" as its key: its rows are all in its \
                 default partition, and every query reads all its partitions; make it again with a key that is not generated"
            );
        }
    }
}

/// [`may_name_a_parent`] for a caller that cannot read the catalogue or
/// wait (`core::rql::express`): `true` only when `sql` certainly names no
/// partitioned parent, by names read within the reload interval. When the
/// names are due to be read again it is `false`, and the statement that
/// then runs in its place reads them.
pub fn names_no_parent(database: &Database, sql: &str) -> bool {
    if !database.has_table(PART_TABLE) {
        return true;
    }
    let registry = &database.declared_partitions;
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    loaded_at != 0 && now_ms().saturating_sub(loaded_at) < RELOAD_AFTER_MS && !registry.mentioned_in(sql)
}

/// Whether `sql` names a parent this process has seen: the check of a path
/// that cannot wait for the catalogue.
pub fn names_a_known_parent(database: &Database, sql: &str) -> bool {
    database.has_table(PART_TABLE) && database.declared_partitions.mentioned_in(sql)
}

// ---------------------------------------------------------------------------
// Values and bounds
// ---------------------------------------------------------------------------

/// What a parent with such a key ([`Kind::is_later`]) has for settings, so
/// that a copy of the files tells it.
pub(crate) const LATER_KEY_TYPES: &str = "key_types=2";

/// How a key column's values are compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Int,
    /// A `date`: an instant at midnight; a time of day in a literal is cut.
    Date,
    /// A `timestamp`: a zone in a literal is ignored, as PostgreSQL does.
    Timestamp,
    /// A `timestamptz`: a literal's zone moves it to UTC.
    TimestampTz,
    /// `text` or `uuid`: `LIST` only.
    Text,
    /// `character(n)`: blanks at the end are no part of the value, whichever
    /// side has them.
    Padded,
    Uuid,
    /// `1.0` and `1.00` are one value.
    Numeric,
    /// `-0` is `0`, and `NaN` is one value above `infinity`.
    Double,
    /// A `time`: microseconds of the day, `24:00:00` above every other.
    Time,
    Bytes,
}

impl Kind {
    /// The kind of a key column, or `None` for a type that cannot be one.
    pub fn of(field: &SchemaField) -> Option<Kind> {
        Some(match field.db_type {
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 => {
                Kind::Int
            }
            DbType::DATE => Kind::Date,
            DbType::DATETIME if field.without_time_zone => Kind::Timestamp,
            DbType::DATETIME => Kind::TimestampTz,
            DbType::STRING if matches!(field.text_typmod(), Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(_))) => Kind::Padded,
            DbType::STRING if !field.json_text => Kind::Text,
            DbType::UUID => Kind::Uuid,
            DbType::DECIMAL => Kind::Numeric,
            DbType::F64 => Kind::Double,
            DbType::TIME => Kind::Time,
            DbType::BYTEA => Kind::Bytes,
            _ => return None,
        })
    }

    /// Whether values of this kind have an order a range can use.
    pub fn ordered(self) -> bool {
        !matches!(self, Kind::Text | Kind::Padded | Kind::Uuid)
    }

    /// Whether a build before 1.3.0 has no such key
    /// (`incompat::PARTITION_KEY_TYPES_V1`).
    fn is_later(self) -> bool {
        matches!(self, Kind::Numeric | Kind::Double | Kind::Time | Kind::Bytes)
    }

    /// The SQL type a value is cast to.
    pub fn cast(self) -> &'static str {
        match self {
            Kind::Int => "bigint",
            Kind::Date => "date",
            Kind::Timestamp => "timestamp",
            Kind::TimestampTz => "timestamptz",
            Kind::Text | Kind::Padded => "text",
            Kind::Uuid => "uuid",
            Kind::Numeric => "numeric",
            Kind::Double => "double precision",
            Kind::Time => "time",
            Kind::Bytes => "bytea",
        }
    }
}

/// A key value in the form it is compared in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scalar {
    Int(i128),
    /// Microseconds since 1970-01-01 00:00:00 UTC.
    Instant(i64),
    Text(String),
    Number(Number),
    /// A `double precision` by its bits, in the values' order
    /// ([`double_order`]).
    Double(u64),
    Bytes(Vec<u8>),
}

/// A `numeric` as it compares, whatever scale it is written with.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Number {
    /// `-infinity`, a negative number, zero, a positive one, `infinity`,
    /// `NaN`: -2 to 3.
    class: i8,
    /// How many digits the whole part has; below zero, the zeros that follow
    /// the point.
    exponent: i64,
    /// The digits from the first that is no zero to the last.
    digits: Vec<u8>,
}

impl Number {
    fn special(class: i8) -> Number {
        Number { class, exponent: 0, digits: Vec::new() }
    }

    /// `[-+]digits[.digits]` or a special value; `None` for anything else (an
    /// exponent), which the engine is then asked to compute.
    fn parse(text: &str) -> Option<Number> {
        let t = text.trim();
        let (negative, t) = match t.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, t.strip_prefix('+').unwrap_or(t)),
        };
        if ["infinity", "inf"].iter().any(|word| t.eq_ignore_ascii_case(word)) {
            return Some(Number::special(if negative { -2 } else { 2 }));
        }
        if t.eq_ignore_ascii_case("NaN") {
            return (!negative).then(|| Number::special(3));
        }
        let (whole, fraction) = t.split_once('.').unwrap_or((t, ""));
        let digits: Vec<u8> = whole.bytes().chain(fraction.bytes()).collect();
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let Some(first) = digits.iter().position(|d| *d != b'0') else { return Some(Number::special(0)) };
        let last = digits.iter().rposition(|d| *d != b'0').unwrap_or(first);
        Some(Number {
            class: if negative { -1 } else { 1 },
            exponent: whole.len() as i64 - first as i64,
            digits: digits[first..=last].to_vec(),
        })
    }
}

impl Ord for Number {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let size = || (self.exponent, &self.digits).cmp(&(other.exponent, &other.digits));
        self.class.cmp(&other.class).then_with(|| if self.class < 0 { size().reverse() } else { size() })
    }
}

impl PartialOrd for Number {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// The bits of `v` so that they are ordered, and equal, as PostgreSQL has the
/// values: one zero, and one `NaN` above all.
fn double_order(v: f64) -> u64 {
    const SIGN: u64 = 1 << 63;
    if v.is_nan() {
        return u64::MAX;
    }
    let bits = if v == 0.0 { 0 } else { v.to_bits() };
    if bits & SIGN == 0 { bits | SIGN } else { !bits }
}

/// `HH:MM[:SS[.ffffff]]`, to `24:00:00`, as microseconds of the day; `None`
/// for anything else.
fn parse_time_of_day(text: &str) -> Option<i64> {
    let t = text.trim();
    let two = |part: &str| (part.len() == 2 && part.bytes().all(|b| b.is_ascii_digit())).then(|| part.parse::<i64>().ok()).flatten();
    let mut parts = t.split(':');
    let (hour, minute) = (two(parts.next()?)?, two(parts.next()?)?);
    let (second, micros) = match parts.next() {
        None => (0, 0),
        Some(rest) => {
            let (second, fraction) = rest.split_once('.').unwrap_or((rest, "0"));
            if fraction.is_empty() || fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (two(second)?, format!("{fraction:0<6}").parse::<i64>().ok()?)
        }
    };
    let at = (hour * 3600 + minute * 60 + second) * 1_000_000 + micros;
    (parts.next().is_none() && minute < 60 && second < 60 && at <= 86_400_000_000).then_some(at)
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month as i64 + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 { 29 } else { 28 }
        }
    }
}

/// `YYYY-MM-DD[( |T)HH:MM[:SS[.ffffff]]][Z|(+|-)HH[[:]MM]]` as microseconds
/// since the epoch, or `infinity`; `None` for anything else (a `BC` year, a
/// month's name), which the engine is then asked to compute.
fn parse_instant(text: &str, kind: Kind) -> Option<i64> {
    let b = text.trim().as_bytes();
    let digits = |from: usize, len: usize| -> Option<i64> {
        let part = b.get(from..from + len)?;
        if !part.iter().all(|c| c.is_ascii_digit()) {
            return None;
        }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return match text.trim() {
            t if t.eq_ignore_ascii_case("infinity") => Some(i64::MAX),
            t if t.eq_ignore_ascii_case("-infinity") => Some(i64::MIN),
            _ => None,
        };
    }
    let (year, month, day) = (digits(0, 4)?, digits(5, 2)? as u32, digits(8, 2)? as u32);
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    let mut micros = days_from_civil(year, month, day) * 86_400_000_000;
    let mut at = 10;
    if at == b.len() {
        return Some(micros);
    }
    if b[at] != b' ' && b[at] != b'T' {
        return None;
    }
    at += 1;
    let (hour, minute) = (digits(at, 2)?, {
        if b.get(at + 2) != Some(&b':') {
            return None;
        }
        digits(at + 3, 2)?
    });
    at += 5;
    let mut second = 0;
    let mut fraction = 0i64;
    if b.get(at) == Some(&b':') {
        second = digits(at + 1, 2)?;
        at += 3;
        if b.get(at) == Some(&b'.') {
            at += 1;
            let start = at;
            while at < b.len() && b[at].is_ascii_digit() {
                at += 1;
            }
            let written = at - start;
            if written == 0 || written > 6 {
                return None;
            }
            fraction = digits(start, written)? * 10i64.pow(6 - written as u32);
        }
    }
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut offset_seconds = 0i64;
    if at < b.len() {
        match b[at] {
            b'Z' | b'z' if at + 1 == b.len() => {}
            sign @ (b'+' | b'-') => {
                let rest = &b[at + 1..];
                let mut extra = 0i64;
                let (h, m) = match rest.len() {
                    2 => (digits(at + 1, 2)?, 0),
                    4 => (digits(at + 1, 2)?, digits(at + 3, 2)?),
                    5 if rest[2] == b':' => (digits(at + 1, 2)?, digits(at + 4, 2)?),
                    // A zone's local mean time, before it had an offset in
                    // whole minutes: `+01:34:52`.
                    8 if rest[2] == b':' && rest[5] == b':' => {
                        let seconds = digits(at + 7, 2)?;
                        if seconds > 59 {
                            return None;
                        }
                        extra = seconds;
                        (digits(at + 1, 2)?, digits(at + 4, 2)?)
                    }
                    _ => return None,
                };
                if h > 15 || m > 59 {
                    return None;
                }
                offset_seconds = (h * 3600 + m * 60 + extra) * if sign == b'+' { 1 } else { -1 };
            }
            _ => return None,
        }
    }
    match kind {
        // The day alone.
        Kind::Date => return Some(micros),
        Kind::Timestamp => offset_seconds = 0,
        _ => {}
    }
    micros += (hour * 3600 + minute * 60 + second - offset_seconds) * 1_000_000 + fraction;
    Some(micros)
}

impl Scalar {
    /// The value `text` is for a key of `kind`: `text` as the engine prints
    /// a value of the type, or the inside of a plain literal.
    pub fn parse(kind: Kind, text: &str) -> Option<Scalar> {
        match kind {
            Kind::Int => {
                let t = text.trim();
                let digits = t.strip_prefix('-').unwrap_or(t);
                if digits.is_empty() || digits.len() > 30 || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                t.parse().ok().map(Scalar::Int)
            }
            Kind::Date | Kind::Timestamp | Kind::TimestampTz => parse_instant(text, kind).map(Scalar::Instant),
            Kind::Text => Some(Scalar::Text(text.to_string())),
            Kind::Padded => Some(Scalar::Text(text.trim_end_matches(' ').to_string())),
            Kind::Uuid => {
                let b = text.as_bytes();
                let shaped = b.len() == 36
                    && b.iter().enumerate().all(|(i, c)| match i {
                        8 | 13 | 18 | 23 => *c == b'-',
                        _ => c.is_ascii_hexdigit(),
                    });
                shaped.then(|| Scalar::Text(text.to_ascii_lowercase()))
            }
            Kind::Numeric => Number::parse(text).map(Scalar::Number),
            Kind::Double => {
                // (One out of range is the engine's to refuse.)
                crate::core::value_codec::parse_float8(text).map(|v| Scalar::Double(double_order(v)))
            }
            Kind::Time => parse_time_of_day(text).map(Scalar::Instant),
            Kind::Bytes => {
                let hex = text.strip_prefix("\\x").filter(|hex| hex.len() % 2 == 0 && hex.bytes().all(|b| b.is_ascii_hexdigit()))?;
                let bytes = (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16));
                bytes.collect::<Result<Vec<u8>, _>>().ok().map(Scalar::Bytes)
            }
        }
    }
}

/// What an expression's text is, when it is a literal this module reads
/// itself: `Some(None)` for `NULL`, `Some(Some(inside))` for a number or a
/// plain quoted string, `None` for anything the engine must compute (a
/// call, a cast, a string with an escape).
pub fn plain_literal(expression: &str) -> Option<Option<String>> {
    let t = expression.trim();
    if t.eq_ignore_ascii_case("NULL") {
        return Some(None);
    }
    let digits = t.strip_prefix('-').map(str::trim_start).unwrap_or(t);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return Some(Some(if t.starts_with('-') { format!("-{digits}") } else { digits.to_string() }));
    }
    let inner = t.strip_prefix('\'')?.strip_suffix('\'')?;
    if inner.contains('\'') || inner.contains('\\') {
        return None;
    }
    Some(Some(inner.to_string()))
}

/// One end of a range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Edge {
    Min,
    Max,
    Value(Scalar),
}

/// The rows a partition takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bound {
    /// `FROM (from) TO (to)`: `from` included, `to` not, each one edge a key
    /// column, compared as PostgreSQL compares a row of several: column by
    /// column, the first that differs deciding.
    Range { from: Vec<Edge>, to: Vec<Edge> },
    /// `IN (…)`; `null` when `NULL` is listed. One key column.
    List { values: Vec<Scalar>, null: bool },
    /// `DEFAULT`: what no other partition takes.
    Default,
}

/// A key row against a range's edge.
fn row_vs_edge(row: &[Scalar], edge: &[Edge]) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    for (value, end) in row.iter().zip(edge) {
        let order = match end {
            Edge::Min => Greater,
            Edge::Max => Less,
            Edge::Value(v) => value.cmp(v),
        };
        if order != Equal {
            return order;
        }
    }
    Equal
}

/// One range edge against another. After a `MINVALUE` or `MAXVALUE` every
/// edge is the same (a bound is refused otherwise), so equal ones stay equal.
pub fn edge_vs_edge(a: &[Edge], b: &[Edge]) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    for (x, y) in a.iter().zip(b) {
        let order = match (x, y) {
            (Edge::Min, Edge::Min) | (Edge::Max, Edge::Max) => Equal,
            (Edge::Min, _) | (_, Edge::Max) => Less,
            (Edge::Max, _) | (_, Edge::Min) => Greater,
            (Edge::Value(p), Edge::Value(q)) => p.cmp(q),
        };
        if order != Equal {
            return order;
        }
    }
    Equal
}

/// A constraint a statement's `WHERE` puts on a key column: the column's
/// place in the key, the comparison, and the value.
pub type KeyConstraint = (usize, &'static str, Scalar);

impl Bound {
    /// Whether a row with these key values (one a key column, `None` for a
    /// `NULL`) is this partition's. A range takes no row with a `NULL` key.
    pub fn takes(&self, values: &[Option<Scalar>]) -> bool {
        match self {
            Bound::Default => false,
            Bound::List { values: listed, null } => match values.first() {
                Some(Some(v)) => listed.contains(v),
                _ => *null,
            },
            Bound::Range { from, to } => {
                let Some(row) = values.iter().cloned().collect::<Option<Vec<Scalar>>>() else {
                    return false;
                };
                row_vs_edge(&row, from) != std::cmp::Ordering::Less && row_vs_edge(&row, to) == std::cmp::Ordering::Less
            }
        }
    }

    /// Whether a row could be in both.
    fn overlaps(&self, other: &Bound) -> bool {
        use std::cmp::Ordering::Greater;
        match (self, other) {
            (Bound::Default, Bound::Default) => true,
            (Bound::Default, _) | (_, Bound::Default) => false,
            (Bound::List { values: a, null: an }, Bound::List { values: b, null: bn }) => {
                (*an && *bn) || a.iter().any(|v| b.contains(v))
            }
            // [a_from, a_to) and [b_from, b_to) meet unless one ends at or
            // before the other begins.
            (Bound::Range { from: a_from, to: a_to }, Bound::Range { from: b_from, to: b_to }) => {
                edge_vs_edge(a_to, b_from) == Greater && edge_vs_edge(b_to, a_from) == Greater
            }
            _ => true,
        }
    }

    /// Whether a row satisfying every one of `constraints` could be in
    /// this partition. A comparison is never true of a `NULL` key.
    ///
    /// With one key column a range is read exactly. With several, a row
    /// every column of which is fixed by an `=` is routed; otherwise only
    /// the first column narrows, and its values in `[from, to)` run from
    /// the first column of `from` to the first of `to`, that one included
    /// (`(5, 1)` is below `(5, 2)`) unless `to` goes on with `MINVALUE`.
    fn admits(&self, constraints: &[KeyConstraint]) -> bool {
        let satisfies = |v: &Scalar| {
            constraints.iter().filter(|(at, _, _)| *at == 0).all(|(_, op, c)| match *op {
                "=" => v == c,
                "<" => v < c,
                "<=" => v <= c,
                ">" => v > c,
                ">=" => v >= c,
                _ => true,
            })
        };
        match self {
            Bound::Default => true,
            Bound::List { values, .. } => values.iter().any(satisfies),
            Bound::Range { from, to } => {
                let width = from.len();
                if let Some(row) = fixed_row(constraints, width) {
                    return self.takes(&row.into_iter().map(Some).collect::<Vec<_>>());
                }
                // One value in the first column on both sides (`FROM (3, a)
                // TO (3, b)`): the rows are that value's, from a to b in the
                // second column, read as a key of one column is.
                if width == 2
                    && let (Edge::Value(first), Edge::Value(same)) = (&from[0], &to[0])
                    && first == same
                {
                    let fits = constraints.iter().filter(|(at, _, _)| *at == 0).all(|(_, op, c)| match *op {
                        "=" => first == c,
                        "<" => first < c,
                        "<=" => first <= c,
                        ">" => first > c,
                        ">=" => first >= c,
                        _ => true,
                    });
                    let rest: Vec<KeyConstraint> =
                        constraints.iter().filter(|(at, _, _)| *at == 1).map(|(_, op, c)| (0, *op, c.clone())).collect();
                    return fits && Bound::Range { from: vec![from[1].clone()], to: vec![to[1].clone()] }.admits(&rest);
                }
                let to_edges = to;
                let (Some(from), Some(to)) = (from.first(), to.first()) else {
                    return true;
                };
                // Rows whose first column is `to`'s are below `to` unless
                // what follows it there is `MINVALUE` (`TO (2026, MINVALUE)`
                // ends before 2026).
                let closed = width > 1 && !matches!(to_edges.get(1), Some(Edge::Min));
                for (_, op, c) in constraints.iter().filter(|(at, _, _)| *at == 0) {
                    // Some first-column v from `from` up to `to` with `v op c`.
                    let above_from = |strict: bool| match from {
                        Edge::Max => false,
                        Edge::Min => true,
                        Edge::Value(lo) => if strict { lo < c } else { lo <= c },
                    };
                    let below_to = |strict: bool| match to {
                        Edge::Min => false,
                        Edge::Max => true,
                        // v >= c (or > c) with v < hi, or v <= hi when closed.
                        Edge::Value(hi) => if closed && !strict { hi >= c } else { hi > c },
                    };
                    let possible = match *op {
                        "=" => above_from(false) && below_to(false),
                        "<" => above_from(true),
                        "<=" => above_from(false),
                        ">" => below_to(true),
                        ">=" => below_to(false),
                        _ => true,
                    };
                    if !possible {
                        return false;
                    }
                }
                true
            }
        }
    }
}

/// The bucket, of `buckets`, a value of an analytics table's `partition_by`
/// column falls in; a `NULL` is in the first. The SQL function
/// `__rdb_bucket` computes the same from a column's value, and the number
/// is kept in partition bounds: it never changes.
pub fn bucket_of(value: Option<&Scalar>, buckets: u32) -> u32 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |bytes: &[u8]| {
        for b in bytes {
            h = (h ^ *b as u64).wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    match value {
        None => return 0,
        Some(Scalar::Int(v)) => eat(&(*v as i64).to_le_bytes()),
        Some(Scalar::Instant(v)) => eat(&v.to_le_bytes()),
        Some(Scalar::Text(t)) => eat(t.as_bytes()),
        // Of no `partition_by` column.
        Some(Scalar::Number(_) | Scalar::Double(_) | Scalar::Bytes(_)) => return 0,
    }
    // FNV's low bits are weak for short keys: mixed before the remainder.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    (h % buckets.max(1) as u64) as u32
}

/// The key row `constraints` fix, when an `=` names every one of `width`
/// key columns.
fn fixed_row(constraints: &[KeyConstraint], width: usize) -> Option<Vec<Scalar>> {
    (0..width)
        .map(|at| constraints.iter().find(|(c, op, _)| *c == at && *op == "=").map(|(_, _, v)| v.clone()))
        .collect()
}

/// `RANGE` or `LIST`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    Range,
    List,
}

impl Strategy {
    pub fn word(self) -> &'static str {
        match self {
            Strategy::Range => "range",
            Strategy::List => "list",
        }
    }

    fn from_word(word: &str) -> Option<Strategy> {
        match word {
            "range" => Some(Strategy::Range),
            "list" => Some(Strategy::List),
            _ => None,
        }
    }
}

/// A bound as a statement wrote it, before its values are computed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WrittenBound {
    /// `FROM (a, …) TO (b, …)`: each an expression's text, `MINVALUE` or
    /// `MAXVALUE`, one a key column.
    Range { from: Vec<String>, to: Vec<String> },
    /// `IN (a, b, …)`: each an expression's text or `NULL`.
    List(Vec<String>),
    Default,
}

/// A partition of a parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    pub name: String,
    pub bound: Bound,
    /// The bound as PostgreSQL prints it (`FOR VALUES FROM ('…') TO ('…')`).
    pub written: String,
}

/// A partitioned parent and its partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parent {
    pub name: String,
    pub strategy: Strategy,
    /// The key columns, as the schema names them: one for `LIST`, one or
    /// more for `RANGE`.
    pub keys: Vec<String>,
    /// The statements that make a table shaped like the parent, in order,
    /// each written for the parent's own name.
    pub recipe: Vec<String>,
    pub partitions: Vec<Partition>,
    /// The settings of a table made by `CREATE ANALYTICS TABLE`
    /// (`rql::analytics`): its partitions are made when a row needs one.
    pub analytics: Option<Options>,
}

impl Parent {
    /// The partition a row with these key values goes to (one a key
    /// column, `None` for a `NULL`).
    pub fn route(&self, values: &[Option<Scalar>]) -> Option<&Partition> {
        let values = self.bucketed(values);
        self.partitions
            .iter()
            .find(|p| p.bound.takes(&values))
            .or_else(|| self.partitions.iter().find(|p| p.bound == Bound::Default))
    }

    /// How many buckets the first key column's values are spread over: an
    /// analytics table with `partition_by`, whose key is that column and
    /// then its time column. A partition's bound names a bucket's number
    /// where another table's names a value.
    pub fn buckets(&self) -> Option<u32> {
        self.analytics.as_ref().and_then(|o| o.partitions).filter(|_| self.keys.len() == 2)
    }

    /// What the numbers of the time column count, in an analytics table whose
    /// time is a `bigint`.
    pub fn time_unit(&self) -> Option<analytics::TimeUnit> {
        self.analytics.as_ref().and_then(|o| o.time_unit)
    }

    /// The stretch of time of `partition`; `None` when it has none.
    pub fn stretch(&self, partition: &Partition) -> Option<(i64, i64)> {
        analytics::stretch(&partition.bound, self.time_unit())
    }

    /// A row's key values as the bounds are compared with them: the first
    /// one's bucket in its place, in a table with [`Parent::buckets`].
    pub fn bucketed<'v>(&self, values: &'v [Option<Scalar>]) -> std::borrow::Cow<'v, [Option<Scalar>]> {
        match self.buckets() {
            Some(n) if !values.is_empty() => {
                let mut own = values.to_vec();
                own[0] = Some(Scalar::Int(bucket_of(values[0].as_ref(), n) as i128));
                own.into()
            }
            _ => values.into(),
        }
    }

    /// Whether a row with these key values is `partition`'s.
    pub fn takes(&self, partition: &Partition, values: &[Option<Scalar>]) -> bool {
        partition.bound.takes(&self.bucketed(values))
    }

    /// The partitions a row satisfying every constraint on the key could be
    /// in. When `=` fixes the whole key to a row a partition other than the
    /// default takes, the default is left out: it holds only what no other
    /// takes.
    pub fn reachable(&self, constraints: &[KeyConstraint]) -> Vec<&Partition> {
        if constraints.is_empty() {
            return self.partitions.iter().collect();
        }
        // Of a bucketed column only `=` says anything: its bucket.
        let bucketed: Vec<KeyConstraint>;
        let constraints = match self.buckets() {
            Some(n) => {
                bucketed = constraints
                    .iter()
                    .filter(|(at, op, _)| *at != 0 || *op == "=")
                    .map(|(at, op, v)| if *at == 0 { (0, *op, Scalar::Int(bucket_of(Some(v), n) as i128)) } else { (*at, *op, v.clone()) })
                    .collect();
                if bucketed.is_empty() {
                    return self.partitions.iter().collect();
                }
                bucketed.as_slice()
            }
            None => constraints,
        };
        let pinned = fixed_row(constraints, self.keys.len()).is_some_and(|row| {
            let row: Vec<Option<Scalar>> = row.into_iter().map(Some).collect();
            self.partitions.iter().any(|p| p.bound.takes(&row))
        });
        self.partitions
            .iter()
            .filter(|p| p.bound.admits(constraints) && !(pinned && p.bound == Bound::Default))
            .collect()
    }

    /// The partition a new one with `bound` would overlap.
    pub fn overlapping(&self, bound: &Bound) -> Option<&Partition> {
        self.partitions.iter().find(|p| p.bound.overlaps(bound))
    }

    /// The key's SQL condition for `partition`, over the expressions `keys`
    /// (one a key column): what an `INSERT … SELECT` filters its source by.
    /// `casts` are the key columns' types.
    pub fn condition(&self, partition: &Partition, keys: &[String], casts: &[&str]) -> String {
        match &partition.bound {
            Bound::Default => {
                let others: Vec<String> = self
                    .partitions
                    .iter()
                    .filter(|p| p.bound != Bound::Default)
                    .map(|p| self.condition(p, keys, casts))
                    .collect();
                if others.is_empty() {
                    "TRUE".to_string()
                } else {
                    let nulls: Vec<String> = keys.iter().map(|k| format!("{k} IS NULL")).collect();
                    format!("({} OR NOT ({}))", nulls.join(" OR "), others.join(" OR "))
                }
            }
            _ => condition_from_written(&partition.written, keys, casts),
        }
    }
}

/// `row >= edge` (`greater`) or `row < edge` over the key expressions from
/// `at` on, column by column as a row compares.
fn lexical(keys: &[String], edge: &[String], at: usize, greater: bool, typed: &dyn Fn(usize, &str) -> String) -> String {
    let (Some(key), Some(value)) = (keys.get(at), edge.get(at)) else {
        // Equal to the edge: in `[from`, not in `to)`.
        return if greater { "TRUE" } else { "FALSE" }.to_string();
    };
    let v = value.trim();
    if v.eq_ignore_ascii_case("MINVALUE") {
        return if greater { "TRUE" } else { "FALSE" }.to_string();
    }
    if v.eq_ignore_ascii_case("MAXVALUE") {
        return if greater { "FALSE" } else { "TRUE" }.to_string();
    }
    let v = typed(at, v);
    let (strict, or_equal) = if greater { (">", ">=") } else { ("<", "<=") };
    match lexical(keys, edge, at + 1, greater, typed).as_str() {
        "TRUE" => format!("{key} {or_equal} {v}"),
        "FALSE" => format!("{key} {strict} {v}"),
        rest => format!("({key} {strict} {v} OR ({key} = {v} AND {rest}))"),
    }
}

/// A stored bound's printed form as a condition over `keys`.
fn condition_from_written(written: &str, keys: &[String], casts: &[&str]) -> String {
    let typed = |at: usize, value: &str| {
        let v = value.trim();
        if v.eq_ignore_ascii_case("NULL") {
            "NULL".to_string()
        } else {
            format!("CAST({v} AS {})", casts.get(at).copied().unwrap_or("text"))
        }
    };
    let key = keys.first().map(String::as_str).unwrap_or("NULL");
    match parse_bound_clause(written) {
        Some(Ok(WrittenBound::Range { from, to })) if keys.len() == 1 => {
            let (from, to) = (from.first().map(String::as_str).unwrap_or(""), to.first().map(String::as_str).unwrap_or(""));
            let mut parts = Vec::new();
            if !from.eq_ignore_ascii_case("MINVALUE") {
                parts.push(format!("{key} >= {}", typed(0, from)));
            }
            if !to.eq_ignore_ascii_case("MAXVALUE") {
                parts.push(format!("{key} < {}", typed(0, to)));
            }
            if parts.is_empty() { format!("{key} IS NOT NULL") } else { format!("({})", parts.join(" AND ")) }
        }
        Some(Ok(WrittenBound::Range { from, to })) => {
            // Each key column set: a range takes no row with a NULL in it.
            let mut parts: Vec<String> = keys.iter().map(|k| format!("{k} IS NOT NULL")).collect();
            for (edge, greater) in [(&from, true), (&to, false)] {
                let side = lexical(keys, edge, 0, greater, &typed);
                if side != "TRUE" {
                    parts.push(side);
                }
            }
            format!("({})", parts.join(" AND "))
        }
        Some(Ok(WrittenBound::List(values))) => {
            let (nulls, rest): (Vec<&String>, Vec<&String>) = values.iter().partition(|v| v.trim().eq_ignore_ascii_case("NULL"));
            let mut parts = Vec::new();
            if !rest.is_empty() {
                parts.push(format!("{key} IN ({})", rest.iter().map(|v| typed(0, v)).collect::<Vec<_>>().join(", ")));
            }
            if !nulls.is_empty() {
                parts.push(format!("{key} IS NULL"));
            }
            format!("({})", parts.join(" OR "))
        }
        _ => "FALSE".to_string(),
    }
}

// ---------------------------------------------------------------------------
// Statements
// ---------------------------------------------------------------------------

/// A partitioning statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Statement {
    /// `CREATE TABLE name (…) PARTITION BY RANGE|LIST (column, …)`.
    CreateParent {
        name: String,
        if_not_exists: bool,
        strategy: Strategy,
        keys: Vec<String>,
        /// The statement without its `PARTITION BY` clause, the access
        /// method named after that kept (a partition takes the parent's).
        table_sql: String,
        /// `WITH (analytics = true, …)` after the clause.
        analytics: Option<Options>,
    },
    /// `CREATE TABLE name PARTITION OF parent FOR VALUES … | DEFAULT [USING
    /// method]`.
    CreatePartition { name: String, if_not_exists: bool, parent: String, bound: WrittenBound, method: Option<String> },
    /// `CREATE TABLE name PARTITION OF parent FOR VALUES WITH (MODULUS m,
    /// REMAINDER r)`: a partition of a table the engine partitions by hash,
    /// which places its rows itself. Nothing is created: the statement is
    /// checked (a hash-partitioned parent, its owner, a valid bound) and
    /// answered with a notice, and rows go in through the parent as they
    /// would have. The name is not made a table: one reading the parent's
    /// rows by a different hash than PostgreSQL's would be a silent wrong
    /// answer, and its absence is a loud one.
    HashPartition { name: String, if_not_exists: bool, parent: String, modulus: u32, remainder: u32 },
    /// `ALTER TABLE parent ATTACH PARTITION name FOR VALUES … | DEFAULT`.
    Attach { parent: String, name: String, bound: WrittenBound },
    /// `ALTER TABLE parent DETACH PARTITION name`.
    Detach { parent: String, name: String },
}

fn name_at(toks: &[Tok<'_>], at: usize) -> Option<(String, usize)> {
    lock_set::relation_span_at(toks, at).map(|(name, _, next)| (name, next))
}

/// The text between the `(` at `toks[open]` and its `)`, and the index past
/// the `)`.
fn inside<'s>(sql: &'s str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], open: usize) -> Option<(&'s str, usize)> {
    if toks.get(open) != Some(&Tok::Punct('(')) {
        return None;
    }
    let past = lock_set::past_parens(toks, open);
    if past > toks.len() || toks.get(past - 1) != Some(&Tok::Punct(')')) {
        return None;
    }
    let start = spans.get(open)?.end;
    let end = spans.get(past - 1)?.start;
    Some((sql.get(start..end)?.trim(), past))
}

/// `FOR VALUES FROM (a) TO (b)`, `FOR VALUES IN (…)` or `DEFAULT` at
/// `toks[at]`, and the index past it.
fn bound_at(
    sql: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    at: usize,
) -> Result<(WrittenBound, usize), Refusal> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if kw(at, "DEFAULT") {
        return Ok((WrittenBound::Default, at + 1));
    }
    if !(kw(at, "FOR") && kw(at + 1, "VALUES")) {
        return Err(refusal("42601", "syntax error: expected FOR VALUES or DEFAULT in the partition bound"));
    }
    // One value a key column; how many the key has is checked against the
    // parent.
    let each = |text: &str| -> Result<Vec<String>, Refusal> {
        let parts: Vec<String> = crate::core::sql_scan::split_top_level(text, b',').into_iter().map(|p| p.trim().to_string()).collect();
        if parts.iter().any(String::is_empty) {
            return Err(refusal("42601", "syntax error: an empty value in the partition bound"));
        }
        Ok(parts)
    };
    if kw(at + 2, "FROM") {
        let (from, next) = inside(sql, toks, spans, at + 3)
            .ok_or_else(|| refusal("42601", "syntax error: expected (value) after FROM in the partition bound"))?;
        if !kw(next, "TO") {
            return Err(refusal("42601", "syntax error: expected TO in the partition bound"));
        }
        let (to, past) = inside(sql, toks, spans, next + 1)
            .ok_or_else(|| refusal("42601", "syntax error: expected (value) after TO in the partition bound"))?;
        return Ok((WrittenBound::Range { from: each(from)?, to: each(to)? }, past));
    }
    if kw(at + 2, "IN") {
        let (list, past) = inside(sql, toks, spans, at + 3)
            .ok_or_else(|| refusal("42601", "syntax error: expected (values) after IN in the partition bound"))?;
        let values: Vec<String> = crate::core::sql_scan::split_top_level(list, b',')
            .into_iter()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .collect();
        if values.is_empty() {
            return Err(refusal("42601", "syntax error: a list partition needs at least one value"));
        }
        return Ok((WrittenBound::List(values), past));
    }
    if kw(at + 2, "WITH") {
        let modulus = inside(sql, toks, spans, at + 3).and_then(|(group, _)| hash_modulus(group));
        return Err(hash_bound_refusal(None, modulus));
    }
    Err(refusal("42601", "syntax error: expected FROM, IN or WITH after FOR VALUES"))
}

/// The `m` of `MODULUS m, REMAINDER r`, when it is a plain number.
fn hash_modulus(group: &str) -> Option<u32> {
    let mut words = group.split(|c: char| c.is_whitespace() || c == ',').filter(|w| !w.is_empty());
    while let Some(w) = words.next() {
        if w.eq_ignore_ascii_case("MODULUS") {
            return words.next()?.parse().ok();
        }
    }
    None
}

/// `MODULUS m, REMAINDER r` (in either order) read and checked as
/// PostgreSQL's `transformPartitionBound` does: both given, once each, a
/// modulus above zero and a remainder from zero to below it (42P16).
fn hash_bound(group: &str) -> Result<(u32, u32), Refusal> {
    let mut modulus = None;
    let mut remainder = None;
    let parts: Vec<&str> = group.split(',').map(str::trim).collect();
    for part in &parts {
        let mut words = part.split_whitespace();
        let (Some(word), Some(value), None) = (words.next(), words.next(), words.next()) else {
            return Err(refusal("42601", format!("syntax error in hash partition bound: \"{part}\"")));
        };
        let slot = if word.eq_ignore_ascii_case("MODULUS") {
            &mut modulus
        } else if word.eq_ignore_ascii_case("REMAINDER") {
            &mut remainder
        } else {
            return Err(refusal("42601", format!("unrecognized hash partition bound specification \"{word}\"")));
        };
        if slot.is_some() {
            return Err(refusal("42601", format!("hash partition bound has {} more than once", word.to_ascii_lowercase())));
        }
        let Ok(n) = value.parse::<i64>() else {
            return Err(refusal("42601", format!("{} for hash partition must be an integer", word.to_ascii_lowercase())));
        };
        *slot = Some(n);
    }
    let Some(modulus) = modulus else {
        return Err(refusal("42P16", "modulus for hash partition must be specified"));
    };
    let Some(remainder) = remainder else {
        return Err(refusal("42P16", "remainder for hash partition must be specified"));
    };
    if modulus <= 0 || modulus > u32::MAX as i64 {
        return Err(refusal("42P16", "modulus for hash partition must be an integer value greater than zero"));
    }
    if remainder < 0 {
        return Err(refusal("42P16", "remainder for hash partition must be an integer value greater than or equal to zero"));
    }
    if remainder >= modulus {
        return Err(refusal("42P16", "remainder for hash partition must be less than modulus"));
    }
    Ok((modulus as u32, remainder as u32))
}

/// Why `… FOR VALUES WITH (MODULUS m, REMAINDER r)` is refused, and what
/// to write instead: the engine's hash partitioning takes its count on the
/// parent (`PARTITIONS n`) and places rows itself, so a hash partition has
/// no table, name or bound of its own to create.
fn hash_bound_refusal(parent: Option<&str>, modulus: Option<u32>) -> Refusal {
    let parent = parent.unwrap_or("<parent>");
    let count = modulus.map_or_else(|| "n".to_string(), |m| m.to_string());
    refusal(
        "0A000",
        format!(
            "hash partitions created one by one (PARTITION OF … FOR VALUES WITH (MODULUS …, REMAINDER …)) are not \
             supported: RasterizedDB creates a hash-partitioned table's partitions itself and they have no names. \
             Declare the count on the parent instead: CREATE TABLE {parent} (…) PARTITION BY HASH (<key columns>) \
             PARTITIONS {count}; then insert into and index {parent} as one table"
        ),
    )
}

/// A stored bound's printed form (`FOR VALUES …` or `DEFAULT`) read back.
pub fn parse_bound_clause(written: &str) -> Option<Result<WrittenBound, Refusal>> {
    let (toks, spans) = lock_set::tokens_spanned(written);
    if toks.is_empty() {
        return None;
    }
    Some(bound_at(written, &toks, &spans, 0).map(|(bound, _)| bound))
}

/// Recognises a partitioning statement. `None` when `sql` is not one (a
/// `PARTITION BY HASH` among them: the engine's own); `Some(Err)` when it
/// is one that cannot be honoured.
pub fn parse_statement(sql: &str) -> Option<Result<Statement, Refusal>> {
    // The cheap way out for nearly every statement.
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"PARTITION") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let end_of = |at: usize| at >= toks.len() || (toks[at] == Tok::Punct(';') && at + 1 >= toks.len());
    if kw(0, "CREATE") {
        let mut at = 1;
        while kw(at, "UNLOGGED") || kw(at, "GLOBAL") || kw(at, "LOCAL") {
            at += 1;
        }
        if kw(at, "TEMP") || kw(at, "TEMPORARY") || !kw(at, "TABLE") {
            return None;
        }
        at += 1;
        let if_not_exists = kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS");
        if if_not_exists {
            at += 3;
        }
        let (name, next) = name_at(&toks, at)?;
        if kw(next, "PARTITION") && kw(next + 1, "OF") {
            let Some((parent, after)) = name_at(&toks, next + 2) else {
                return Some(Err(refusal("42601", "syntax error: expected the parent's name after PARTITION OF")));
            };
            let mut at = after;
            // A hash partition (`FOR VALUES WITH (MODULUS m, REMAINDER r)`),
            // as a `DO` loop or a `pg_dump` makes them one by one: the
            // engine places a hash-partitioned table's rows itself, so there
            // is nothing to create; checked, and taken as said
            // ([`Statement::HashPartition`]). With column or constraint
            // definitions it is refused as below: a CHECK would have limited
            // the partition's rows.
            if kw(at, "FOR") && kw(at + 1, "VALUES") && kw(at + 2, "WITH") {
                let Some((group, past)) = inside(sql, &toks, &spans, at + 3) else {
                    return Some(Err(refusal("42601", "syntax error: expected (MODULUS m, REMAINDER r) after FOR VALUES WITH")));
                };
                if !end_of(past) {
                    return Some(Err(hash_bound_refusal(Some(&parent), hash_modulus(group))));
                }
                return Some(hash_bound(group).map(|(modulus, remainder)| Statement::HashPartition {
                    name,
                    if_not_exists,
                    parent,
                    modulus,
                    remainder,
                }));
            }
            if toks.get(at) == Some(&Tok::Punct('(')) {
                return Some(Err(refusal(
                    "0A000",
                    "column and constraint definitions in CREATE TABLE … PARTITION OF are not supported: a partition \
                     takes its parent's; add what differs with ALTER TABLE on the partition",
                )));
            }
            let bound = match bound_at(sql, &toks, &spans, at) {
                Ok((bound, past)) => {
                    at = past;
                    bound
                }
                Err(e) => return Some(Err(e)),
            };
            if kw(at, "PARTITION") && kw(at + 1, "BY") {
                return Some(Err(refusal(
                    "0A000",
                    "a partition that is itself partitioned (sub-partitioning) is not supported",
                )));
            }
            // The partition's own access method, where the parent's is not
            // meant.
            let method = match toks.get(at + 1) {
                Some(Tok::Word { text, quoted }) if kw(at, "USING") => {
                    at += 2;
                    Some(if *quoted { text.to_string() } else { text.to_ascii_lowercase() })
                }
                _ => None,
            };
            // `WITH (…)` and `TABLESPACE x` are storage options with no
            // meaning here.
            while !end_of(at) {
                if kw(at, "WITH") && toks.get(at + 1) == Some(&Tok::Punct('(')) {
                    at = lock_set::past_parens(&toks, at + 1);
                } else if kw(at, "TABLESPACE") {
                    at += 2;
                } else {
                    return Some(Err(refusal("42601", "syntax error at the end of CREATE TABLE … PARTITION OF")));
                }
            }
            return Some(Ok(Statement::CreatePartition { name, if_not_exists, parent, bound, method }));
        }
        if toks.get(next) != Some(&Tok::Punct('(')) {
            return None;
        }
        let past = lock_set::past_parens(&toks, next);
        // The first top-level PARTITION BY after the column list.
        let by = (past..toks.len()).find(|&i| kw(i, "PARTITION") && kw(i + 1, "BY") && lock_set::depth_at(&toks, i) == 0)?;
        let strategy = if kw(by + 2, "RANGE") {
            Strategy::Range
        } else if kw(by + 2, "LIST") {
            Strategy::List
        } else {
            // HASH, or something the engine refuses in its own words.
            return hash_method_refusal(&toks, &spans, sql, past).map(Err);
        };
        let Some((key, after)) = inside(sql, &toks, &spans, by + 3) else {
            return Some(Err(refusal("42601", "syntax error: expected (column) after PARTITION BY RANGE or LIST")));
        };
        let mut keys: Vec<String> = Vec::new();
        for piece in crate::core::sql_scan::split_top_level(key, b',') {
            let key = match lock_set::tokens_spanned(piece).0.as_slice() {
                [Tok::Word { text, quoted }] => {
                    if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() }
                }
                _ => {
                    return Some(Err(refusal(
                        "0A000",
                        "PARTITION BY RANGE and LIST take columns here: an expression, a collation or an operator \
                         class in the key is not supported",
                    )));
                }
            };
            if keys.iter().any(|k| k.eq_ignore_ascii_case(&key)) {
                return Some(Err(refusal("42701", format!("column \"{key}\" appears more than once in partition key"))));
            }
            keys.push(key);
        }
        if keys.len() > 1 && strategy == Strategy::List {
            return Some(Err(refusal("42P16", "cannot use \"list\" partition strategy with more than one column")));
        }
        if keys.len() > MAX_KEY_COLUMNS {
            return Some(Err(refusal("54011", format!("cannot use more than {MAX_KEY_COLUMNS} columns in partition key"))));
        }
        let mut at = after;
        let mut method = "";
        let mut analytics = None;
        while !end_of(at) {
            if kw(at, "WITH") && toks.get(at + 1) == Some(&Tok::Punct('(')) {
                let Some((group, past)) = inside(sql, &toks, &spans, at + 1) else {
                    return Some(Err(refusal("42601", "syntax error: WITH ( is not closed")));
                };
                match analytics::options_of(group) {
                    Ok(found) => analytics = found.or(analytics),
                    Err(e) => return Some(Err(e)),
                }
                at = past;
            } else if kw(at, "USING") && matches!(toks.get(at + 1), Some(Tok::Word { .. })) {
                method = &sql[spans[at].start..spans[at + 1].end];
                at += 2;
            } else if kw(at, "TABLESPACE") {
                at += 2;
            } else {
                return Some(Err(refusal("42601", "syntax error after the PARTITION BY clause")));
            }
        }
        let wanted = if analytics.as_ref().is_some_and(|o| o.partitions.is_some()) { 2 } else { 1 };
        if analytics.is_some() && (strategy != Strategy::Range || keys.len() != wanted) {
            return Some(Err(refusal(
                "42P16",
                "an analytics table is partitioned BY RANGE of one time column, after its \"partition_by\" column when \"partitions\" is set",
            )));
        }
        // As `pg_dump` writes an analytics table: what it is says how it is
        // stored.
        if analytics.is_some() && method.is_empty() {
            method = "USING columnar";
        }
        let mut table_sql = sql[..spans[by].start].trim_end().to_string();
        if !method.is_empty() {
            table_sql.push(' ');
            table_sql.push_str(method);
        }
        return Some(Ok(Statement::CreateParent { name, if_not_exists, strategy, keys, table_sql, analytics }));
    }
    if kw(0, "ALTER") && kw(1, "TABLE") {
        let mut at = 2;
        if kw(at, "IF") && kw(at + 1, "EXISTS") {
            at += 2;
        }
        let (parent, next) = name_at(&toks, at)?;
        if kw(next, "ATTACH") && kw(next + 1, "PARTITION") {
            let Some((name, after)) = name_at(&toks, next + 2) else {
                return Some(Err(refusal("42601", "syntax error: expected the partition's name after ATTACH PARTITION")));
            };
            return Some(match bound_at(sql, &toks, &spans, after) {
                Ok((bound, past)) if end_of(past) => Ok(Statement::Attach { parent, name, bound }),
                Ok(_) => Err(refusal("42601", "syntax error at the end of ATTACH PARTITION")),
                Err(e) => Err(e),
            });
        }
        if kw(next, "DETACH") && kw(next + 1, "PARTITION") {
            let Some((name, mut after)) = name_at(&toks, next + 2) else {
                return Some(Err(refusal("42601", "syntax error: expected the partition's name after DETACH PARTITION")));
            };
            if kw(after, "CONCURRENTLY") || kw(after, "FINALIZE") {
                after += 1;
            }
            if !end_of(after) {
                return Some(Err(refusal("42601", "syntax error at the end of DETACH PARTITION")));
            }
            return Some(Ok(Statement::Detach { parent, name }));
        }
    }
    None
}

/// The refusal of `PARTITION BY HASH … USING columnar`: the engine places a
/// hash-partitioned table's rows itself, in row partitions. `None` when the
/// statement names no method after its column list, or the row store's.
fn hash_method_refusal(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], sql: &str, past: usize) -> Option<Refusal> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let outside = |i: &usize| lock_set::depth_at(toks, *i) == 0;
    (past..toks.len()).find(|&i| kw(i, "PARTITION") && kw(i + 1, "BY") && kw(i + 2, "HASH") && outside(&i))?;
    let at = (past..toks.len()).find(|&i| kw(i, "USING") && matches!(toks.get(i + 1), Some(Tok::Word { .. })) && outside(&i))?;
    if kw(at + 1, "heap") {
        return None;
    }
    Some(refusal(
        "0A000",
        format!(
            "a table partitioned by HASH cannot be stored USING {}: its partitions are row tables. For rows with a time use \
             CREATE ANALYTICS TABLE … WITH (partition_by = '<column>', partitions = <n>), which spreads a column's values over \
             columnar partitions",
            sql.get(spans[at + 1].clone()).unwrap_or("columnar")
        ),
    ))
}

/// Says that `default_table_access_method` was not followed, for a `CREATE
/// TABLE … PARTITION BY HASH` that names no method.
pub fn note_row_partitions(sql: &str, method: &str) {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"PARTITION") {
        return;
    }
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let hash = kw(0, "CREATE")
        && (0..toks.len()).any(|i| kw(i, "PARTITION") && kw(i + 1, "BY") && kw(i + 2, "HASH") && lock_set::depth_at(&toks, i) == 0)
        && !(0..toks.len()).any(|i| kw(i, "USING") && lock_set::depth_at(&toks, i) == 0);
    if hash {
        crate::core::notice::push(
            "NOTICE",
            "00000",
            format!("default_table_access_method = {method} is not followed: a table partitioned by HASH has row partitions"),
        );
    }
}

/// `statement`, written for the table `from`, as the same statement for the
/// table `to`: the name after `CREATE TABLE`, `ALTER TABLE`, an index's
/// `ON`, and an index's own name prefixed with `to` so that it is unique. A
/// foreign key of the table onto itself goes on naming `from`: the row a
/// partition's row references may be in any of them. Names a statement gives its
/// constraints are prefixed likewise, but for those that stand for a
/// column's type (`catalog_model::is_type_check`).
pub fn retarget(statement: &str, from: &str, to: &str) -> String {
    let (toks, spans) = lock_set::tokens_spanned(statement);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let is_from = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => {
            let name = if *quoted { lock_set::word_text(text, true) } else { text.to_string() };
            name.eq_ignore_ascii_case(from)
        }
        _ => false,
    };
    let quoted_to = crate::core::rql::views::quote_ident(to);
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let creates_index = kw(0, "CREATE") && (kw(1, "INDEX") || (kw(1, "UNIQUE") && kw(2, "INDEX")));
    for i in 0..toks.len() {
        // The table's own name, last segment of a qualified one.
        let named_here = is_from(i)
            && toks.get(i + 1) != Some(&Tok::Punct('.'))
            && {
                let mut before = i;
                while before >= 2 && toks[before - 1] == Tok::Punct('.') {
                    before -= 2;
                }
                let prev = |w: &str| before >= 1 && kw(before - 1, w);
                prev("TABLE") || prev("EXISTS") || prev("ONLY") || prev("ON")
            };
        if named_here {
            edits.push((spans[i].clone(), quoted_to.clone()));
            continue;
        }
        // `CONSTRAINT name` and an index's name: one per table. The name in
        // `DROP CONSTRAINT IF EXISTS name` is past the two words.
        let conditional = |at: usize| kw(at, "IF") && (kw(at + 1, "EXISTS") || kw(at + 1, "NOT"));
        let constraint_name = !creates_index
            && i >= 1
            && (kw(i - 1, "CONSTRAINT") && !conditional(i)
                || kw(i - 1, "EXISTS") && (i >= 3 && kw(i - 3, "CONSTRAINT") || i >= 4 && kw(i - 4, "CONSTRAINT") && kw(i - 2, "NOT")));
        let index_name = creates_index
            && matches!(toks.get(i), Some(Tok::Word { .. }))
            && kw(i + 1, "ON")
            && !kw(i, "EXISTS")
            && !kw(i, "INDEX")
            && !kw(i, "CONCURRENTLY");
        if (constraint_name || index_name)
            && let Some(Tok::Word { text, quoted }) = toks.get(i)
        {
            let name = if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() };
            // The name is what tells the column's enum or domain type.
            if constraint_name && crate::core::rql::catalog_model::is_type_check(&name) {
                continue;
            }
            let own = if index_name { own_index_name(&name, from, to) } else { own_name(&name, from, to) };
            edits.push((spans[i].clone(), crate::core::rql::views::quote_ident(&own)));
        }
    }
    let mut out = statement.to_string();
    edits.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    for (span, text) in edits {
        out.replace_range(span, &text);
    }
    out
}

/// The constraints the `ALTER TABLE` `sql` drops: each one's name, where it
/// is written, and whether `IF EXISTS` is before it.
pub(crate) fn dropped_constraints(sql: &str) -> Vec<(String, std::ops::Range<usize>, bool)> {
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut out = Vec::new();
    if !(kw(0, "ALTER") && kw(1, "TABLE")) {
        return out;
    }
    for i in 2..toks.len() {
        if !(kw(i, "DROP") && kw(i + 1, "CONSTRAINT")) {
            continue;
        }
        let if_exists = kw(i + 2, "IF") && kw(i + 3, "EXISTS");
        let at = if if_exists { i + 4 } else { i + 2 };
        if let Some(Tok::Word { text, quoted }) = toks.get(at) {
            let name = if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() };
            out.push((name, spans[at].clone(), if_exists));
        }
    }
    out
}

/// `ALTER INDEX above ATTACH PARTITION own`: the two names; `None` for any
/// other statement.
pub(crate) fn attached_index(sql: &str) -> Option<(String, String)> {
    let head = sql.trim_start();
    if !crate::core::sql_scan::starts_with_keyword(head, "ALTER") || !crate::core::sql_scan::contains_ignore_ascii_case(head, b"ATTACH") {
        return None;
    }
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(1, "INDEX") {
        return None;
    }
    let (above, next) = name_at(&toks, 2)?;
    if !(kw(next, "ATTACH") && kw(next + 1, "PARTITION")) {
        return None;
    }
    let (own, _) = name_at(&toks, next + 2)?;
    Some((above, own))
}

/// An `ALTER TABLE … ADD GENERATED … AS IDENTITY (…)` without its options,
/// which name the parent's sequence: a partition is given that afterwards.
/// Any other statement as it is.
pub fn without_identity_options(statement: &str) -> std::borrow::Cow<'_, str> {
    let (toks, spans) = lock_set::tokens_spanned(statement);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(0, "ALTER") {
        return statement.into();
    }
    let Some(open) = (1..toks.len()).find(|&i| toks[i] == Tok::Punct('(') && kw(i - 1, "IDENTITY")) else {
        return statement.into();
    };
    let past = lock_set::past_parens(&toks, open);
    format!("{}{}", &statement[..spans[open].start], &statement[spans[past - 1].end..]).into()
}

/// The name a partition `to` gives what its parent `from` calls `name` (an
/// index, a constraint): the parent's own name at its front replaced
/// (`events_pkey` is `e1_pkey`, as each table names its own), or `to` put
/// before it.
pub fn own_name(name: &str, from: &str, to: &str) -> String {
    let from = from.to_ascii_lowercase();
    match name.strip_prefix(from.as_str()).and_then(|rest| rest.strip_prefix('_')) {
        Some(rest) => format!("{to}_{rest}"),
        None => format!("{to}_{name}"),
    }
}

/// [`own_name`] of an index, also of a parent whose name has capitals
/// (`"Par_b_idx"`, which an index of `"Par"` written without a name gets).
fn own_index_name(name: &str, from: &str, to: &str) -> String {
    let rest = match name.get(..from.len()) {
        Some(front) if front.eq_ignore_ascii_case(from) => name[from.len()..].strip_prefix('_'),
        _ => None,
    };
    rest.map_or_else(|| own_name(name, from, to), |rest| format!("{to}_{rest}"))
}

/// A DDL statement on a table that, run on a parent, is run on its
/// partitions too and joins the recipe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParentDdl {
    /// `ALTER TABLE parent …` (not a rename of the table itself).
    Alter { table: String },
    /// `ALTER TABLE parent RENAME TO name`.
    Rename { table: String, to: String },
    /// `CREATE [UNIQUE] INDEX … ON parent …`.
    CreateIndex { table: String },
    /// `TRUNCATE [TABLE] [ONLY] parent`; with `ONLY` it is refused.
    Truncate { table: String, only: bool },
}

/// [`ParentDdl`] of `sql`, whatever table it names; `None` for any other
/// statement.
pub fn parent_ddl(sql: &str) -> Option<ParentDdl> {
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if kw(0, "ALTER") && kw(1, "TABLE") {
        let mut at = 2;
        if kw(at, "IF") && kw(at + 1, "EXISTS") {
            at += 2;
        }
        let (table, next) = name_at(&toks, at)?;
        if kw(next, "RENAME") && kw(next + 1, "TO") {
            let (to, _) = name_at(&toks, next + 2)?;
            return Some(ParentDdl::Rename { table, to });
        }
        return Some(ParentDdl::Alter { table });
    }
    if kw(0, "CREATE") && (kw(1, "INDEX") || (kw(1, "UNIQUE") && kw(2, "INDEX"))) {
        let on = (1..toks.len()).find(|&i| kw(i, "ON") && lock_set::depth_at(&toks, i) == 0)?;
        let (table, _) = name_at(&toks, on + 1)?;
        return Some(ParentDdl::CreateIndex { table });
    }
    if kw(0, "TRUNCATE") {
        let at = if kw(1, "TABLE") { 2 } else { 1 };
        let (table, next) = name_at(&toks, at)?;
        // One table: a list is left to the engine, parents and all.
        if toks.get(next) == Some(&Tok::Punct(',')) {
            return None;
        }
        return Some(ParentDdl::Truncate { table, only: kw(at, "ONLY") });
    }
    None
}

/// The indexes `DROP INDEX [CONCURRENTLY] [IF EXISTS] a, b [CASCADE]`
/// names, lowercased as the catalogue keeps them; `None` for any other
/// statement.
pub fn dropped_indexes(sql: &str) -> Option<Vec<String>> {
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(kw(0, "DROP") && kw(1, "INDEX")) {
        return None;
    }
    let mut at = 2;
    if kw(at, "CONCURRENTLY") {
        at += 1;
    }
    if kw(at, "IF") && kw(at + 1, "EXISTS") {
        at += 2;
    }
    let mut names = Vec::new();
    loop {
        let (name, next) = name_at(&toks, at)?;
        names.push(name.to_ascii_lowercase());
        if toks.get(next) != Some(&Tok::Punct(',')) {
            break;
        }
        at = next + 1;
    }
    Some(names)
}

/// The name `CREATE [UNIQUE] INDEX [CONCURRENTLY] [IF NOT EXISTS] name ON …`
/// gives its index, lowercased; `None` when it gives none.
pub fn created_index(sql: &str) -> Option<String> {
    created_index_as_written(sql).map(|name| name.to_ascii_lowercase())
}

/// [`created_index`] with the capitals of a name in quotes.
pub(crate) fn created_index_as_written(sql: &str) -> Option<String> {
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut at = if kw(1, "UNIQUE") { 2 } else { 1 };
    if !(kw(0, "CREATE") && kw(at, "INDEX")) {
        return None;
    }
    at += 1;
    if kw(at, "CONCURRENTLY") {
        at += 1;
    }
    if kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS") {
        at += 3;
    }
    if kw(at, "ON") {
        return None;
    }
    name_at(&toks, at).map(|(name, _)| name)
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

/// Runs `sql` as transaction `tx` (a block's) or as a statement of its own;
/// as `views::run`.
pub(crate) fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    Box::pin(async move {
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database);
                tokio::spawn(crate::core::statement_clock::as_the_session(work))
                    .await
                    .map_err(|e| format!("the partition catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

/// The rows of a catalogue query, each column as text.
pub(crate) async fn rows(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<Vec<String>>, String> {
    let response = run(database, sql, tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row.columns
                .iter()
                .map(|c| {
                    if c.column_type == DbType::NULL {
                        String::new()
                    } else {
                        String::from_utf8_lossy(c.data.into_slice()).into_owned()
                    }
                })
                .collect()
        })
        .collect())
}

/// Every parent and partition, for `SHOW DECLARED PARTITIONS`: `[parent,
/// partition, strategy, key columns, bound]`, a parent's row with an empty
/// partition and its own name as parent. Key columns are joined by `, `;
/// the bound is its written form (`FOR VALUES …` or `DEFAULT`). Parents
/// first, each followed by its partitions by name.
pub async fn listing(database: &Arc<Database>) -> Result<Vec<[String; 5]>, String> {
    if !database.has_table(PART_TABLE) {
        return Ok(Vec::new());
    }
    let sql = format!("SELECT name, parent, strategy, key_column, bound FROM {PART_TABLE}");
    let found = rows(database, &sql, None).await?;
    let mut parents: Vec<&Vec<String>> = found.iter().filter(|r| r.len() == 5 && r[1].is_empty()).collect();
    parents.sort_by(|a, b| a[0].cmp(&b[0]));
    let mut out = Vec::with_capacity(found.len());
    for parent in parents {
        let keys = split_keys(&parent[3]).join(", ");
        out.push([parent[0].clone(), String::new(), parent[2].clone(), keys.clone(), String::new()]);
        let mut children: Vec<&Vec<String>> = found.iter().filter(|r| r.len() == 5 && r[1] == parent[0]).collect();
        children.sort_by(|a, b| a[0].cmp(&b[0]));
        for child in children {
            let written = child[4].split('\n').next().unwrap_or_default().to_string();
            out.push([parent[0].clone(), child[0].clone(), parent[2].clone(), keys.clone(), written]);
        }
    }
    Ok(out)
}

pub(crate) async fn parent_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<String>, String> {
    let sql = format!("SELECT name FROM {PART_TABLE} WHERE parent = ''");
    Ok(rows(database, &sql, tx).await?.into_iter().filter_map(|r| r.into_iter().next()).collect())
}

/// A bound as its catalogue row holds it: the printed form, a line break,
/// then its values as the engine printed them, one per line (`\u{1}` for
/// `MINVALUE`, `\u{2}` for `MAXVALUE`, `\u{3}` for `NULL`).
pub fn encode_bound(written: &str, values: &[Option<String>], edges: &[u8]) -> String {
    let mut out = written.replace('\n', " ");
    for (value, edge) in values.iter().zip(edges) {
        out.push('\n');
        match (value, edge) {
            (_, 1) => out.push('\u{1}'),
            (_, 2) => out.push('\u{2}'),
            (None, _) => out.push('\u{3}'),
            (Some(v), _) => out.push_str(&v.replace('\n', " ")),
        }
    }
    out
}

fn decode_bound(strategy: Strategy, kinds: &[Kind], stored: &str) -> Option<(Bound, String)> {
    let mut lines = stored.split('\n');
    let written = lines.next()?.to_string();
    if written.trim().eq_ignore_ascii_case("DEFAULT") {
        return Some((Bound::Default, written));
    }
    let values: Vec<&str> = lines.collect();
    let edge = |kind: Kind, text: &str| match text {
        "\u{1}" => Some(Edge::Min),
        "\u{2}" => Some(Edge::Max),
        other => Scalar::parse(kind, other).map(Edge::Value),
    };
    let bound = match strategy {
        Strategy::Range => {
            // `from`'s edges, then `to`'s.
            let width = kinds.len();
            if width == 0 || values.len() != 2 * width {
                return None;
            }
            let edges = |part: &[&str]| -> Option<Vec<Edge>> { part.iter().zip(kinds).map(|(v, k)| edge(*k, v)).collect() };
            Bound::Range { from: edges(&values[..width])?, to: edges(&values[width..])? }
        }
        Strategy::List => {
            let kind = *kinds.first()?;
            let null = values.contains(&"\u{3}");
            let values: Option<Vec<Scalar>> =
                values.iter().filter(|v| **v != "\u{3}").map(|v| Scalar::parse(kind, v)).collect();
            Bound::List { values: values?, null }
        }
    };
    Some((bound, written))
}

/// Whether the catalogue of partitions stayed as it was read: a mark taken
/// before the reading.
pub struct Settled(Option<TxId>, &'static str);

impl Settled {
    /// Now, before the catalogue is read.
    pub fn mark(database: &Database) -> Settled {
        Self::mark_of(database, PART_TABLE)
    }

    /// [`Settled::mark`] of another catalogue table.
    pub fn mark_of(database: &Database, table: &'static str) -> Settled {
        // The writer first: one that ends in between is below the `xmin`.
        let last = Self::last_writer(database, table);
        let xmin = database.transactions.snapshot_now(crate::core::mvcc::transaction::FROZEN_TX).xmin;
        Settled(last.filter(|last| *last < xmin), table)
    }

    /// Nothing was being written at the mark, and nothing has been since:
    /// whatever has read the catalogue in between, or reads it now, reads
    /// the same.
    pub fn still(&self, database: &Database) -> bool {
        self.0.is_some() && Self::last_writer(database, self.1) == self.0
    }

    fn last_writer(database: &Database, table: &str) -> Option<TxId> {
        match database.relation(table) {
            Some(crate::core::database::relation::Relation::Plain(table)) => Some(table.last_writer()),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// The rows a partition takes
// ---------------------------------------------------------------------------

/// Which rows one partition takes, as its catalogue row says.
#[derive(Debug)]
pub(crate) struct Rule {
    /// The parent, lowercased.
    parent: String,
    keys: Vec<String>,
    kinds: Vec<Kind>,
    /// Of an analytics table with `partition_by`: how many buckets its
    /// first key column's values are spread over.
    buckets: Option<u32>,
    /// The partition's own bound; a default partition's are all the others'.
    bounds: Vec<Bound>,
    default: bool,
}

impl Rule {
    fn takes(&self, mut values: Vec<Option<Scalar>>) -> bool {
        if let (Some(n), Some(first)) = (self.buckets, values.first_mut()) {
            *first = Some(Scalar::Int(bucket_of(first.as_ref(), n) as i128));
        }
        self.bounds.iter().any(|b| b.takes(&values)) != self.default
    }
}

/// Where a key column's value is in a row about to be written.
#[derive(Debug)]
struct StoredKey {
    column: u32,
    null_flag: Option<u32>,
    db_type: DbType,
    /// A `numeric(p, s)` column's places.
    scale: Option<u32>,
    kind: Kind,
}

impl StoredKey {
    /// The value; `Err` when the row does not hold one that can be read.
    fn of(&self, row: &[ColumnWritePayload]) -> Result<Option<Scalar>, ()> {
        let cell = |at: u32| row.iter().find(|c| c.write_order == at).map(|c| c.data.into_slice());
        if self.null_flag.and_then(cell).is_some_and(nullable::flag_is_set) {
            return Ok(None);
        }
        let bytes = cell(self.column).ok_or(())?;
        let scalar = match self.kind {
            Kind::Int => match self.db_type {
                // Past what an `i64` holds.
                DbType::U64 => bytes.try_into().ok().map(|b| Scalar::Int(u64::from_le_bytes(b) as i128)),
                _ => crate::core::rql::expr::as_i64_bytes(&self.db_type, bytes).map(|v| Scalar::Int(v as i128)),
            },
            // Days since 2000-01-01, the highest byte first.
            Kind::Date => bytes
                .try_into()
                .ok()
                .map(|b| Scalar::Instant(crate::core::date_input::day_start_us(i32::from_be_bytes(b)))),
            Kind::Timestamp | Kind::TimestampTz => bytes.try_into().ok().map(|b| Scalar::Instant(i64::from_le_bytes(b))),
            Kind::Text | Kind::Padded => std::str::from_utf8(bytes).ok().and_then(|t| Scalar::parse(self.kind, t)),
            Kind::Uuid => (bytes.len() == 16).then(|| Scalar::Text(crate::core::value_codec::format_uuid(bytes).to_ascii_lowercase())),
            Kind::Double => bytes.try_into().ok().map(|b| Scalar::Double(double_order(f64::from_le_bytes(b)))),
            Kind::Bytes => Some(Scalar::Bytes(bytes.to_vec())),
            Kind::Numeric => {
                let scale = self.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
                crate::core::rql::wide_numeric::read_cell(bytes, Some(scale)).and_then(|v| Scalar::parse(self.kind, &v.to_text()))
            }
            Kind::Time => {
                let cell = crate::core::rql::expr::Value::Data { bytes: bytes.to_vec(), db_type: self.db_type.clone() };
                Scalar::parse(self.kind, &crate::core::rql::expr::as_text(&cell))
            }
        };
        scalar.map(Some).ok_or(())
    }
}

/// What a statement that writes rows straight into one partition holds each
/// of them to ([`row_bound`]).
#[derive(Debug)]
pub(crate) struct RowBound {
    table: String,
    rule: Arc<Rule>,
    keys: Vec<StoredKey>,
}

impl RowBound {
    /// Whether it is a default partition's, which a new partition narrows.
    pub(crate) fn is_default(&self) -> bool {
        self.rule.default
    }

    /// `row`, as it is about to be written, is one the partition takes; else
    /// PostgreSQL's refusal (23514). Read off the stored values, so a
    /// default, a trigger's change and a rounded time count as they are kept.
    pub(crate) fn hold(&self, row: &[ColumnWritePayload]) -> Result<(), String> {
        let mut values = Vec::with_capacity(self.keys.len());
        for (key, name) in self.keys.iter().zip(&self.rule.keys) {
            values.push(key.of(row).map_err(|()| {
                format!("the partition key column \"{name}\" of a row for \"{}\" could not be read", self.table)
            })?);
        }
        if self.rule.takes(values) {
            return Ok(());
        }
        Err(outside_its_partition(&self.table))
    }
}

/// PostgreSQL's refusal of a row the partition `table` does not take.
pub(crate) fn outside_its_partition(table: &str) -> String {
    format!("new row for relation \"{table}\" violates partition constraint")
}

/// Whether `name` is certainly no partition of a declared parent: asked by
/// every `INSERT`, so it reads nothing. In a database with no partitioned
/// table it is one test of a bit, in any other a few lookups in memory.
///
/// A name this process writes to the catalogue is known at once, whoever
/// sees it yet. One written another way (a replicated row) is found when the
/// catalogue has another last writer than when the names were read.
pub(crate) fn is_no_partition(database: &Database, name: &str) -> bool {
    if !database.has_table(PART_TABLE) {
        return true;
    }
    partitions_are_known(database) && !database.declared_partitions.holds_partition(name)
}

fn partitions_are_known(database: &Database) -> bool {
    let registry = &database.declared_partitions;
    let read_at = registry.partitions_read_at.load(Ordering::Acquire);
    if read_at == 0 {
        return false;
    }
    let last = Settled::last_writer(database, PART_TABLE);
    if last.is_some_and(|last| registry.partitions_as_of.load(Ordering::Acquire) == last + 1) {
        return true;
    }
    // Something is being written to it. What is not committed is no other
    // session's yet: read again now and then until it is.
    now_ms().saturating_sub(read_at) < RELOAD_AFTER_MS && Settled::mark(database).0.is_none()
}

async fn read_partitions(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    let registry = &database.declared_partitions;
    let mark = Settled::mark(database);
    let found = rows(database, &format!("SELECT name, parent FROM {PART_TABLE} WHERE parent <> ''"), tx).await?;
    for row in found {
        // (Not `note_partition`: nothing changed.)
        if let [name, parent] = row.as_slice() {
            registry.partitions.insert(name.to_ascii_lowercase(), parent.to_ascii_lowercase());
        }
    }
    registry.partitions_read_at.store(now_ms().max(1), Ordering::Release);
    if let (Some(last), true) = (mark.0, mark.still(database)) {
        registry.partitions_as_of.store(last + 1, Ordering::Release);
    }
    Ok(())
}

/// The [`Rule`] of the partition `name`, kept until the catalogue is written
/// to again; `None` for a table that is no partition.
async fn rule_of(database: &Arc<Database>, name: &str, tx: TxId) -> Result<Option<Arc<Rule>>, String> {
    let registry = &database.declared_partitions;
    let key = name.to_ascii_lowercase();
    let last = Settled::last_writer(database, PART_TABLE);
    if let Some(kept) = registry.rules.get(&key)
        && last == Some(kept.0)
    {
        return Ok(kept.1.clone());
    }
    let mark = Settled::mark(database);
    let Some(settled) = mark.0 else {
        // A transaction that changed the catalogue is not over, and may be
        // this one: read as it sees it, and kept for this statement alone.
        return read_rule(database, &key, Some(tx)).await;
    };
    let rule = read_rule(database, &key, None).await?;
    if mark.still(database) {
        registry.rules.insert(key, (settled, rule.clone()));
    }
    Ok(rule)
}

async fn read_rule(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<Arc<Rule>>, String> {
    use crate::auth::quote;
    // The snapshot is this read's own, not one the statement goes on with.
    let read = move |sql: String| async move { crate::core::rql::statement_snapshot::apart(rows(database, &sql, tx)).await };
    let own = read(format!(
        "SELECT parent, strategy, key_column, bound FROM {PART_TABLE} WHERE name = {} AND parent <> ''",
        quote(name)
    ))
    .await?;
    let Some([parent, strategy, keys, bound]) = own.first().map(Vec::as_slice) else { return Ok(None) };
    let unreadable = || format!("unreadable bound of partition \"{name}\"");
    let strategy = Strategy::from_word(strategy).ok_or_else(unreadable)?;
    let keys = split_keys(keys);
    // A table made before such a key was refused: its rows are routed
    // without the value, and read without it (`constraints`).
    if generated_key(database, parent, &keys).is_some() {
        return Ok(None);
    }
    let Some(view) = database.schema_view(name) else { return Ok(None) };
    let mut kinds = Vec::with_capacity(keys.len());
    for key in &keys {
        let field = view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(key));
        let gone = || format!("the partition key column \"{key}\" of \"{name}\" is gone or retyped");
        let field = field.ok_or_else(gone)?;
        kinds.push(Kind::of(field).ok_or_else(gone)?);
    }
    drop(view);
    let buckets = match keys.len() {
        2 => {
            let settings = read(format!("SELECT bound FROM {PART_TABLE} WHERE name = {} AND parent = ''", quote(parent))).await?;
            settings.first().and_then(|r| r.first()).and_then(|b| Options::decode(b)).and_then(|o| o.partitions)
        }
        _ => None,
    };
    let mut bound_kinds = kinds.clone();
    if buckets.is_some() {
        bound_kinds[0] = Kind::Int;
    }
    let decode = |stored: &str| -> Result<Bound, String> {
        decode_bound(strategy, &bound_kinds, stored).map(|(bound, _)| bound).ok_or_else(unreadable)
    };
    let own_bound = decode(bound)?;
    let default = own_bound == Bound::Default;
    let bounds = if default {
        let all = read(format!("SELECT bound FROM {PART_TABLE} WHERE parent = {}", quote(parent))).await?;
        let mut bounds = Vec::with_capacity(all.len());
        for stored in all.iter().filter_map(|r| r.first()) {
            bounds.push(decode(stored)?);
        }
        // (Its own takes nothing: `Bound::takes`.)
        bounds
    } else {
        vec![own_bound]
    };
    Ok(Some(Arc::new(Rule { parent: parent.to_ascii_lowercase(), keys, kinds, buckets, bounds, default })))
}

/// The first of `keys` that is a generated column of `table`.
pub(crate) fn generated_key(database: &Database, table: &str, keys: &[String]) -> Option<String> {
    let view = database.schema_view(table)?;
    let generated = &view.schema().generated;
    keys.iter().find(|key| generated.iter().any(|g| !g.is_deleted && g.column.eq_ignore_ascii_case(key))).cloned()
}

/// What the rows a statement writes into the table of `schema` are held to,
/// when that table is a partition: a row its bound does not take would be
/// counted by a read of the whole parent and not found by one narrowed by
/// the key. `None` for any other table. The caller holds ROW EXCLUSIVE on
/// it, which keeps an `ATTACH` of it off until the statement ends.
///
/// Not for what a peer or a Raft group's leader sends: its rows were held to
/// this where they were written, and it sends the steps of a moved row one at
/// a time. Nor could the apply of an entry read the rules here: the entry that
/// makes their table holds it exclusively until its commit, and the apply
/// waited for itself, on every follower, at the first `PARTITION BY`.
pub(crate) async fn row_bound(database: &Arc<Database>, schema: &TableSchema, tx: TxId) -> Result<Option<Arc<RowBound>>, String> {
    let name = schema.name.as_str();
    if is_no_partition(database, name) || crate::core::rql::executor::applied_here(database, tx) {
        return Ok(None);
    }
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::raft_apply::is_applying(database.id, tx) {
        return Ok(None);
    }
    if !partitions_are_known(database) {
        read_partitions(database, None).await?;
        if !database.declared_partitions.holds_partition(name) {
            return Ok(None);
        }
    }
    let Some(rule) = rule_of(database, name, tx).await? else { return Ok(None) };
    let mut keys = Vec::with_capacity(rule.keys.len());
    for (key, kind) in rule.keys.iter().zip(&rule.kinds) {
        let field = schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(key))
            .filter(|f| Kind::of(f) == Some(*kind))
            .ok_or_else(|| format!("the partition key column \"{key}\" of \"{name}\" is gone or retyped"))?;
        keys.push(StoredKey {
            column: field.write_order as u32,
            null_flag: nullable::flag_field(&field.name, &schema.fields).map(|f| f.write_order as u32),
            db_type: field.db_type.clone(),
            scale: field.scale,
            kind: *kind,
        });
    }
    Ok(Some(Arc::new(RowBound { table: schema.name.to_string(), rule, keys })))
}

tokio::task_local! {
    /// The partition an `UPDATE` of its parent runs on ([`rows_may_move`]);
    /// `None` inside when its name could not be read.
    static MOVING: Option<String>;
    /// What the rows an `UPDATE` writes are held to ([`held_to`]).
    static UPDATED: Option<Arc<RowBound>>;
}

/// Runs `work`, the part of a parent's `UPDATE` that writes one partition:
/// a row it gives another partition's key is moved there right after, so it
/// may stand where it is until then. `sql` is that part. A trigger's `UPDATE`
/// of another partition inside it is held to that one's bound: nothing moves
/// its rows.
pub(crate) fn rows_may_move<F: std::future::Future>(sql: &str, work: F) -> impl std::future::Future<Output = F::Output> + use<F> {
    MOVING.scope(updated_table(sql), work)
}

/// Whether `table` is what [`rows_may_move`] runs the `UPDATE` of.
pub(crate) fn may_move_from(table: &str) -> bool {
    MOVING.try_with(|moving| moving.as_ref().is_some_and(|name| name.eq_ignore_ascii_case(table))).unwrap_or(false)
}

/// The table an `UPDATE` writes, lowercased.
fn updated_table(sql: &str) -> Option<String> {
    let (toks, _) = lock_set::tokens_spanned(sql);
    let at = (0..toks.len()).find(|&i| lock_set::is_kw(&toks[i], "UPDATE") && lock_set::depth_at(&toks, i) == 0)?;
    let only = toks.get(at + 1).is_some_and(|t| lock_set::is_kw(t, "ONLY"));
    name_at(&toks, at + 1 + only as usize).map(|(name, _)| name.to_ascii_lowercase())
}

/// [`row_bound`] for an `UPDATE` that assigns `updates`: `None` too when
/// they leave the key as it is, and for a parent's own `UPDATE`.
pub(crate) async fn update_bound(
    database: &Arc<Database>,
    schema: &TableSchema,
    updates: &[ColumnWritePayload],
    tx: TxId,
) -> Result<Option<Arc<RowBound>>, String> {
    if MOVING.try_with(|moving| moving.as_ref().is_none_or(|name| schema.name.eq_ignore_ascii_case(name))).unwrap_or(false) {
        return Ok(None);
    }
    let bound = row_bound(database, schema, tx).await?;
    Ok(bound.filter(|b| {
        b.keys.iter().any(|k| updates.iter().any(|u| u.write_order == k.column || Some(u.write_order) == k.null_flag))
    }))
}

/// Runs `write`, the storage half of an `UPDATE`, whose rows are held to
/// `bound` as they are stored ([`updated_bound`]).
pub(crate) fn held_to<F: std::future::Future>(
    bound: Option<Arc<RowBound>>,
    write: F,
) -> impl std::future::Future<Output = F::Output> {
    UPDATED.scope(bound, write)
}

/// The bound [`held_to`] gave the running `UPDATE` of `table`.
pub(crate) fn updated_bound(table: &str) -> Option<Arc<RowBound>> {
    UPDATED.try_with(Clone::clone).ok().flatten().filter(|b| b.table == table)
}

// ---------------------------------------------------------------------------
// Foreign keys onto a parent
// ---------------------------------------------------------------------------

type Boxed<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Whether the names of the partitions are to be read before
/// [`noted_parent`] can answer: a look at memory, for every `UPDATE` and
/// `DELETE`.
pub(crate) fn partitions_are_unread(database: &Database) -> bool {
    database.has_table(PART_TABLE) && !partitions_are_known(database)
}

/// Reads the names of the partitions, when they are not known as they are
/// now: what [`noted_parent`] answers from.
pub(crate) fn know_partitions(database: &Arc<Database>) -> Boxed<'_, Result<(), String>> {
    Box::pin(async move {
        if !partitions_are_unread(database) {
            return Ok(());
        }
        crate::core::rql::statement_snapshot::apart(read_partitions(database, None)).await
    })
}

/// [`know_partitions`] for a statement of `tx`. One that applies another
/// member's entry reads them as itself: the entry that makes the first
/// partitioned table makes their catalogue too and holds it exclusively until
/// its commit, and the apply waited for itself, on every follower.
pub(crate) fn know_partitions_in(database: &Arc<Database>, tx: TxId) -> Boxed<'_, Result<(), String>> {
    Box::pin(async move {
        if !partitions_are_unread(database) {
            return Ok(());
        }
        let within = Some(tx).filter(|tx| crate::core::rql::executor::applied_here(database, *tx));
        crate::core::rql::statement_snapshot::apart(read_partitions(database, within)).await
    })
}

/// The parent the table `name` is or was a partition of, from memory and
/// lowercased. One that was detached since still has it: [`partition_of`]
/// says whose it is now.
pub(crate) fn noted_parent(database: &Database, name: &str) -> Option<String> {
    if !database.has_table(PART_TABLE) {
        return None;
    }
    let partitions = &database.declared_partitions.partitions;
    if let Some(parent) = partitions.get(name) {
        return Some(parent.value().clone());
    }
    if !name.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    partitions.get(&name.to_ascii_lowercase()).map(|parent| parent.value().clone())
}

/// The parent whose partition the table `name` is now, lowercased.
pub(crate) fn partition_of<'a>(database: &'a Arc<Database>, name: &'a str, tx: TxId) -> Boxed<'a, Result<Option<String>, String>> {
    Box::pin(async move {
        know_partitions_in(database, tx).await?;
        if noted_parent(database, name).is_none() {
            return Ok(None);
        }
        if let Ok(Some(rule)) = rule_of(database, name, tx).await {
            return Ok(Some(rule.parent.clone()));
        }
        let parent = crate::core::rql::statement_snapshot::apart(parent_of(database, name, Some(tx))).await?;
        Ok(parent.map(|parent| parent.to_ascii_lowercase()))
    })
}

/// The foreign keys that may reference a row of `table`: those that name it
/// and, for a partition, those that name its parent. From memory, so one
/// that was detached may still be given its parent's.
pub(crate) fn referencing(database: &Database, table: &str) -> Vec<(String, ForeignKey)> {
    let mut keys = database.referencing_keys(table);
    if let Some(parent) = noted_parent(database, table) {
        keys.extend(database.referencing_keys(&parent));
    }
    keys
}

/// Whether two foreign keys have the same columns on both sides.
pub(crate) fn same_columns(a: &ForeignKey, b: &ForeignKey) -> bool {
    let same = |a: &[String], b: &[String]| a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.eq_ignore_ascii_case(b));
    same(&a.columns, &b.columns) && same(&a.parent_columns, &b.parent_columns)
}

/// [`referencing`] as it is now, with the parent `table` is a partition of
/// when keys name that one. The parent itself is no child of its own here:
/// it holds no rows, and each of its partitions has the key.
pub(crate) fn referencing_now<'a>(
    database: &'a Arc<Database>,
    table: &'a str,
    tx: TxId,
) -> Boxed<'a, Result<(Vec<(String, ForeignKey)>, Option<String>), String>> {
    Box::pin(async move {
        know_partitions_in(database, tx).await?;
        let mut own = database.referencing_keys(table);
        let named = noted_parent(database, table).is_some_and(|parent| !database.referencing_keys(&parent).is_empty());
        if !named {
            return Ok((own, None));
        }
        let Some(parent) = partition_of(database, table, tx).await? else { return Ok((own, None)) };
        let (itself, mut keys): (Vec<_>, Vec<_>) =
            database.referencing_keys(&parent).into_iter().partition(|(child, _)| child.eq_ignore_ascii_case(&parent));
        // A partition made before 1.3.0 names itself where the parent does.
        if !itself.is_empty() {
            let partitions: Vec<String> = database
                .declared_partitions
                .partitions
                .iter()
                .filter(|p| *p.value() == parent)
                .map(|p| p.key().clone())
                .collect();
            for partition in partitions {
                for (child, mut fk) in database.referencing_keys(&partition) {
                    if child.eq_ignore_ascii_case(&partition)
                        && itself.iter().any(|(_, of)| same_columns(of, &fk))
                        && partition_of(database, &partition, tx).await?.as_deref() == Some(parent.as_str())
                    {
                        fk.parent_table = parent.clone();
                        keys.push((child, fk));
                    }
                }
            }
        }
        own.retain(|(child, fk)| !keys.iter().any(|(c, k)| c.eq_ignore_ascii_case(child) && k.name == fk.name));
        keys.extend(own);
        Ok((keys, Some(parent)))
    })
}

/// The foreign key `fk` of the partition `table` onto itself, as the one onto
/// its parent it stands for: what a partition made before 1.3.0 has. `None`
/// for any other key.
pub(crate) fn onto_the_parent<'a>(
    database: &'a Arc<Database>,
    table: &'a str,
    fk: &'a ForeignKey,
    tx: TxId,
) -> Boxed<'a, Result<Option<ForeignKey>, String>> {
    Box::pin(async move {
        if !fk.parent_table.eq_ignore_ascii_case(table) {
            return Ok(None);
        }
        let Some(parent) = partition_of(database, table, tx).await? else { return Ok(None) };
        let declared = database.schema_view(&parent).is_some_and(|view| {
            let keys = &view.schema().foreign_keys;
            keys.iter().any(|k| !k.is_deleted && k.parent_table.eq_ignore_ascii_case(&parent) && same_columns(k, fk))
        });
        Ok(declared.then(|| ForeignKey { parent_table: parent, ..fk.clone() }))
    })
}

/// Whether a row of `table` may reference another of the same table through
/// `fk`: a key onto itself, or a partition's onto its parent.
pub(crate) fn onto_itself(database: &Database, table: &str, fk: &ForeignKey) -> bool {
    fk.parent_table.eq_ignore_ascii_case(table)
        || noted_parent(database, table).is_some_and(|parent| parent.eq_ignore_ascii_case(&fk.parent_table))
}

/// Whether `name` may be a declared parent, whose keys are looked for by
/// [`holding`]: the cheap test before it.
pub(crate) fn may_be_a_parent(database: &Database, name: &str) -> bool {
    database.has_table(PART_TABLE)
        && (database.declared_partitions.loaded_at.load(Ordering::Acquire) == 0 || database.declared_partitions.contains(name))
}

/// Where a key of the table `name` is looked for: for each partition that
/// may hold one, its name and which of `tuples` (literals of `columns`) those
/// are. `None` for a table that is no declared parent.
pub(crate) fn holding<'a>(
    database: &'a Arc<Database>,
    name: &'a str,
    columns: &'a [String],
    tuples: &'a [Vec<String>],
    tx: TxId,
) -> Boxed<'a, Result<Option<Vec<(String, Vec<usize>)>>, String>> {
    Box::pin(async move {
        if !may_be_a_parent(database, name) {
            return Ok(None);
        }
        if database.declared_partitions.loaded_at.load(Ordering::Acquire) == 0 {
            crate::core::rql::statement_snapshot::apart(may_name_a_parent(database, name)).await;
        }
        if !database.declared_partitions.contains(name) {
            return Ok(None);
        }
        let Some(parent) = parent_now(database, name, tx).await? else { return Ok(None) };
        // Where each key column is in a tuple, with its kind; nowhere for one
        // whose rows were placed without its value, or by the bytes of a
        // value that others are equal to.
        let generated = generated_key(database, name, &parent.keys).is_some();
        let mut at: Vec<(usize, usize, Kind)> = Vec::new();
        if !generated && let Some(view) = database.schema_view(name) {
            for (level, key) in parent.keys.iter().enumerate() {
                let field = view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(key));
                let place = columns.iter().position(|c| c.eq_ignore_ascii_case(key));
                if !crate::core::rql::collation::of(key, &view.schema().fields).is_binary() {
                    continue;
                }
                if let (Some(place), Some(kind)) = (place, field.and_then(Kind::of)) {
                    at.push((level, place, kind));
                }
            }
        }
        let mut out: Vec<(String, Vec<usize>)> = parent.partitions.iter().map(|p| (p.name.clone(), Vec::new())).collect();
        for (i, tuple) in tuples.iter().enumerate() {
            let constraints: Vec<KeyConstraint> = at
                .iter()
                .filter_map(|(level, place, kind)| Some((*level, "=", literal_key(*kind, tuple.get(*place)?)?)))
                .collect();
            let reachable = parent.reachable(&constraints);
            // Both in the order of the partitions.
            let mut next = reachable.iter().peekable();
            for (name, which) in &mut out {
                if next.peek().is_some_and(|p| p.name == *name) {
                    which.push(i);
                    next.next();
                }
            }
        }
        out.retain(|(_, which)| !which.is_empty());
        Ok(Some(out))
    })
}

/// The partitions of the declared parent `name` as they are now; `None` for
/// a table that is none.
pub(crate) fn partitions_now<'a>(
    database: &'a Arc<Database>,
    name: &'a str,
    tx: TxId,
) -> Boxed<'a, Result<Option<Vec<String>>, String>> {
    Box::pin(async move {
        let all = holding(database, name, &[], &[Vec::new()], tx).await?;
        Ok(all.map(|partitions| partitions.into_iter().map(|(name, _)| name).collect()))
    })
}

/// A key's value from its literal, when that says it by itself: a time whose
/// text leaves its zone open is read by none, and looked for everywhere.
fn literal_key(kind: Kind, literal: &str) -> Option<Scalar> {
    let inner = plain_literal(literal)??;
    let text = inner.trim();
    let zoned = text.ends_with(['Z', 'z']) || text.get(10..).is_some_and(|rest| rest.contains(['+', '-']));
    match kind {
        Kind::TimestampTz if !zoned => None,
        Kind::Timestamp if zoned => None,
        Kind::Date if text.len() > 10 => None,
        _ => Scalar::parse(kind, &inner),
    }
}

/// The parent `name` with its partitions as they are now, kept until the
/// catalogue is written to again.
async fn parent_now(database: &Arc<Database>, name: &str, tx: TxId) -> Result<Option<Arc<Parent>>, String> {
    let registry = &database.declared_partitions;
    let key = name.to_ascii_lowercase();
    let last = Settled::last_writer(database, PART_TABLE);
    if let Some(kept) = registry.parents.get(&key)
        && last == Some(kept.0)
    {
        return Ok(Some(kept.1.clone()));
    }
    let kind = |column: &str| {
        let view = database.schema_view(name)?;
        let found = view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)).and_then(Kind::of);
        found
    };
    let mark = Settled::mark(database);
    // As `rule_of`: while a transaction is changing the catalogue, as this
    // one sees it.
    let reader = if mark.0.is_some() { None } else { Some(tx) };
    let Some(parent) = crate::core::rql::statement_snapshot::apart(load(database, name, kind, reader)).await? else {
        return Ok(None);
    };
    let parent = Arc::new(parent);
    if let Some(settled) = mark.0
        && mark.still(database)
    {
        registry.parents.insert(key, (settled, parent.clone()));
    }
    Ok(Some(parent))
}

tokio::task_local! {
    /// The table the statement running moves rows into or out of
    /// ([`rows_that_move`]).
    static MOVED: Option<String>;
}

/// Runs `work`, the engine's own `INSERT` or `DELETE` `sql` that takes the
/// rows an `UPDATE` of the key put outside their partition to another one.
/// The rows stay the parent's, so no foreign key is asked of them, and none
/// of its actions is done: the `UPDATE` has seen to both.
pub(crate) fn rows_that_move<F: std::future::Future>(sql: &str, work: F) -> impl std::future::Future<Output = F::Output> + use<F> {
    let (toks, _) = lock_set::tokens_spanned(sql);
    // After `INSERT INTO` and `DELETE FROM`.
    MOVED.scope(name_at(&toks, 2).map(|(name, _)| name.to_ascii_lowercase()), work)
}

/// Whether what is written to `table` now is [`rows_that_move`].
pub(crate) fn is_moving(database: &Database, table: &str) -> bool {
    MOVED
        .try_with(|moved| {
            moved.as_ref().is_some_and(|moved| {
                moved.eq_ignore_ascii_case(table) || noted_parent(database, table).is_some_and(|parent| parent == *moved)
            })
        })
        .unwrap_or(false)
}

/// The parent `name` and its partitions, as `tx` sees them; `Ok(None)` when
/// `name` is no parent. `kind` is a key column's.
pub async fn load(
    database: &Arc<Database>,
    name: &str,
    kind: impl Fn(&str) -> Option<Kind>,
    tx: Option<TxId>,
) -> Result<Option<Parent>, String> {
    if !database.has_table(PART_TABLE) {
        return Ok(None);
    }
    let quoted = crate::auth::quote(&name.to_ascii_lowercase());
    let sql = format!(
        "SELECT name, parent, strategy, key_column, bound, recipe FROM {PART_TABLE} WHERE name = {quoted} OR parent = {quoted}"
    );
    let found = rows(database, &sql, tx).await?;
    let Some(head) = found.iter().find(|r| r.len() == 6 && r[1].is_empty()) else {
        return Ok(None);
    };
    let strategy = Strategy::from_word(&head[2]).ok_or_else(|| format!("unknown partition strategy {:?}", head[2]))?;
    let keys = split_keys(&head[3]);
    let mut kinds = Vec::with_capacity(keys.len());
    for key in &keys {
        kinds.push(kind(key).ok_or_else(|| format!("the partition key column \"{key}\" of \"{name}\" is gone or retyped"))?);
    }
    let recipe: Vec<String> = serde_json::from_str(&head[5]).map_err(|e| format!("unreadable partition recipe: {e}"))?;
    let analytics = Options::decode(&head[4]);
    // A bound names a bucket's number in the place of a `partition_by` value.
    if keys.len() == 2 && analytics.as_ref().is_some_and(|o| o.partitions.is_some()) {
        kinds[0] = Kind::Int;
    }
    let mut partitions = Vec::new();
    for row in found.iter().filter(|r| r.len() == 6 && !r[1].is_empty()) {
        let (bound, written) = decode_bound(strategy, &kinds, &row[4])
            .ok_or_else(|| format!("unreadable bound of partition \"{}\"", row[0]))?;
        partitions.push(Partition { name: row[0].clone(), bound, written });
    }
    // By name, so a read lists them the same way every time.
    partitions.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Some(Parent { name: head[0].clone(), strategy, keys, recipe, partitions, analytics }))
}

/// The key columns as the catalogue row keeps them: one a line (a single
/// column is its name alone, as every row written before several were).
fn join_keys(keys: &[String]) -> String {
    keys.join("\n")
}

fn split_keys(stored: &str) -> Vec<String> {
    stored.split('\n').map(str::to_string).collect()
}

/// The key columns of the partitioned table `name`, as `tx` sees them; none
/// for a table that is not one.
pub(crate) async fn key_columns_of(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Vec<String>, String> {
    if !database.has_table(PART_TABLE) {
        return Ok(Vec::new());
    }
    let name = crate::auth::quote(&name.to_ascii_lowercase());
    let sql = format!("SELECT key_column FROM {PART_TABLE} WHERE name = {name} AND parent = ''");
    let found = rows(database, &sql, tx).await?;
    Ok(found.first().and_then(|row| row.first()).map(|keys| split_keys(keys)).unwrap_or_default())
}

/// Each analytics table with its settings as `name=value`
/// ([`Options::listed`]): what `pg_class.reloptions` shows for it.
pub(crate) async fn analytics_settings(database: &Arc<Database>, tx: Option<TxId>) -> Vec<(String, Vec<String>)> {
    if !database.has_table(PART_TABLE) {
        return Vec::new();
    }
    let sql = format!("SELECT name, bound FROM {PART_TABLE} WHERE parent = ''");
    let Ok(found) = rows(database, &sql, tx).await else { return Vec::new() };
    found
        .into_iter()
        .filter(|r| r.len() == 2)
        .filter_map(|r| Options::decode(&r[1]).map(|o| (r[0].clone(), o.listed())))
        .collect()
}

/// The parent of the partition `name`, if it is one.
pub async fn parent_of(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<String>, String> {
    if !database.has_table(PART_TABLE) {
        return Ok(None);
    }
    let sql = format!(
        "SELECT parent FROM {PART_TABLE} WHERE name = {} AND parent <> ''",
        crate::auth::quote(&name.to_ascii_lowercase())
    );
    Ok(rows(database, &sql, tx).await?.into_iter().filter_map(|r| r.into_iter().next()).next())
}

async fn ensure_table(database: &Arc<Database>) -> Result<(), String> {
    if !database.has_table(PART_TABLE) {
        // A statement of its own: an empty table outliving a rolled-back
        // block holds nothing.
        crate::core::rql::user_types::there_now(database, PART_TABLE, run(database, PART_TABLE_DDL, None).await)?;
    }
    Ok(())
}

/// Writes a new parent's row.
pub async fn store_parent(
    database: &Arc<Database>,
    name: &str,
    strategy: Strategy,
    keys: &[String],
    recipe: &[String],
    analytics: Option<&Options>,
    tx: Option<TxId>,
) -> Result<(), String> {
    use crate::auth::quote;
    ensure_table(database).await?;
    fence_time_unit(database, analytics)?;
    let later = database.schema_view(name).is_some_and(|view| {
        let is_key = |f: &SchemaField| !f.is_deleted && keys.iter().any(|k| f.name.eq_ignore_ascii_case(k));
        view.schema().fields.iter().any(|f| is_key(f) && Kind::of(f).is_some_and(Kind::is_later))
    });
    if later {
        database.require_on_disk(crate::core::database::incompat::PARTITION_KEY_TYPES_V1).map_err(|e| e.to_string())?;
    }
    let recipe = serde_json::to_string(recipe).map_err(|e| e.to_string())?;
    let sql = format!(
        "INSERT INTO {PART_TABLE} (name, parent, strategy, key_column, bound, recipe) VALUES ({}, '', {}, {}, {}, {})",
        quote(&name.to_ascii_lowercase()),
        quote(strategy.word()),
        quote(&join_keys(keys)),
        quote(&match analytics {
            Some(options) => options.encode(),
            None if later => LATER_KEY_TYPES.to_string(),
            None => String::new(),
        }),
        quote(&recipe)
    );
    run(database, &sql, tx).await?;
    database.declared_partitions.note_made(name);
    Ok(())
}

/// Marks the directory of a table whose time column counts, before its row is
/// written: a build that does not know the setting would find no partition
/// for a row of it, and drop none.
pub fn fence_time_unit(database: &Database, analytics: Option<&Options>) -> Result<(), String> {
    if analytics.is_none_or(|o| o.time_unit.is_none()) {
        return Ok(());
    }
    database.require_on_disk(crate::core::database::incompat::ANALYTICS_TIME_UNIT_V1).map_err(|e| e.to_string())
}

/// Replaces a parent's recipe.
pub async fn store_recipe(database: &Arc<Database>, name: &str, recipe: &[String], tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    let recipe = serde_json::to_string(recipe).map_err(|e| e.to_string())?;
    let sql = format!(
        "UPDATE {PART_TABLE} SET recipe = {} WHERE name = {} AND parent = ''",
        quote(&recipe),
        quote(&name.to_ascii_lowercase())
    );
    run(database, &sql, tx).await.map(|_| ())
}

/// Keeps an analytics table's settings, in the parent's row: its `bound`,
/// which a parent has no other use for.
pub async fn store_analytics(database: &Arc<Database>, name: &str, options: &Options, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    let sql = format!(
        "UPDATE {PART_TABLE} SET bound = {} WHERE name = {} AND parent = ''",
        quote(&options.encode()),
        quote(&name.to_ascii_lowercase())
    );
    run(database, &sql, tx).await.map(|_| ())
}

/// The partitions of `name`, by name, as committed; empty for a table that
/// has none.
pub async fn partition_names(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Vec<String>, String> {
    if !database.has_table(PART_TABLE) {
        return Ok(Vec::new());
    }
    let sql = format!("SELECT name FROM {PART_TABLE} WHERE parent = {}", crate::auth::quote(&name.to_ascii_lowercase()));
    let mut names: Vec<String> = rows(database, &sql, tx).await?.into_iter().filter_map(|r| r.into_iter().next()).collect();
    names.sort();
    Ok(names)
}

/// The analytics tables of a database, as committed.
pub async fn analytics_tables(database: &Arc<Database>) -> Result<Vec<String>, String> {
    if !database.has_table(PART_TABLE) {
        return Ok(Vec::new());
    }
    let sql = format!("SELECT name, bound FROM {PART_TABLE} WHERE parent = '' AND bound <> ''");
    let found = rows(database, &sql, None).await?;
    Ok(found.into_iter().filter(|r| r.len() == 2 && Options::decode(&r[1]).is_some()).map(|mut r| r.swap_remove(0)).collect())
}

/// Writes a partition's row; `bound` is [`encode_bound`]'s.
pub async fn store_partition(
    database: &Arc<Database>,
    parent: &Parent,
    name: &str,
    bound: &str,
    tx: Option<TxId>,
) -> Result<(), String> {
    use crate::auth::quote;
    let sql = format!(
        "INSERT INTO {PART_TABLE} (name, parent, strategy, key_column, bound, recipe) VALUES ({}, {}, {}, {}, {}, '')",
        quote(&name.to_ascii_lowercase()),
        quote(&parent.name.to_ascii_lowercase()),
        quote(parent.strategy.word()),
        quote(&join_keys(&parent.keys)),
        quote(bound)
    );
    run(database, &sql, tx).await?;
    database.declared_partitions.note_partition(name, &parent.name);
    Ok(())
}

/// Deletes the rows of `names` and of every partition of a parent among
/// them: what a `DROP TABLE` leaves nothing of.
pub async fn forget(database: &Arc<Database>, names: &[String], tx: Option<TxId>) -> Result<(), String> {
    if names.is_empty() || !database.has_table(PART_TABLE) {
        return Ok(());
    }
    let list = names.iter().map(|n| crate::auth::quote(&n.to_ascii_lowercase())).collect::<Vec<_>>().join(", ");
    let sql = format!("DELETE FROM {PART_TABLE} WHERE name IN ({list}) OR parent IN ({list})");
    run(database, &sql, tx).await?;
    database.declared_partitions.rules.clear();
    Ok(())
}

/// Deletes the partition `name`'s row alone (`DETACH`).
pub async fn detach(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let sql = format!(
        "DELETE FROM {PART_TABLE} WHERE name = {} AND parent <> ''",
        crate::auth::quote(&name.to_ascii_lowercase())
    );
    run(database, &sql, tx).await?;
    database.declared_partitions.rules.clear();
    Ok(())
}

/// Follows a table's rename: its own row, and as a parent its partitions'
/// rows and its recipe.
pub async fn rename(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(PART_TABLE) {
        return Ok(());
    }
    let (from_key, to_key) = (from.to_ascii_lowercase(), to.to_ascii_lowercase());
    let found = rows(
        database,
        &format!("SELECT parent, recipe FROM {PART_TABLE} WHERE name = {}", quote(&from_key)),
        tx,
    )
    .await?;
    let Some(row) = found.first() else { return Ok(()) };
    let is_parent = row.first().is_some_and(|p| p.is_empty());
    let recipe = if is_parent {
        let old: Vec<String> = serde_json::from_str(row.get(1).map(String::as_str).unwrap_or("[]")).unwrap_or_default();
        let new: Vec<String> = old.iter().map(|s| retarget_table_only(s, from, to)).collect();
        serde_json::to_string(&new).map_err(|e| e.to_string())?
    } else {
        String::new()
    };
    run(
        database,
        &format!(
            "UPDATE {PART_TABLE} SET name = {}, recipe = {} WHERE name = {}",
            quote(&to_key),
            quote(&recipe),
            quote(&from_key)
        ),
        tx,
    )
    .await?;
    if is_parent {
        run(
            database,
            &format!("UPDATE {PART_TABLE} SET parent = {} WHERE parent = {}", quote(&to_key), quote(&from_key)),
            tx,
        )
        .await?;
        database.declared_partitions.note_made(to);
        for mut partition in database.declared_partitions.partitions.iter_mut() {
            if *partition.value() == from_key {
                *partition.value_mut() = to_key.clone();
            }
        }
        database.declared_partitions.rules.clear();
    } else {
        database.declared_partitions.note_partition(to, row.first().map_or("", String::as_str));
    }
    Ok(())
}

/// [`retarget`] of the table's name alone: a renamed parent keeps its
/// index and constraint names.
fn retarget_table_only(statement: &str, from: &str, to: &str) -> String {
    let (toks, spans) = lock_set::tokens_spanned(statement);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let quoted_to = crate::core::rql::views::quote_ident(to);
    let mut out = statement.to_string();
    for i in (0..toks.len()).rev() {
        let Some(Tok::Word { text, quoted }) = toks.get(i) else { continue };
        let name = if *quoted { lock_set::word_text(text, true) } else { text.to_string() };
        if !name.eq_ignore_ascii_case(from) || toks.get(i + 1) == Some(&Tok::Punct('.')) {
            continue;
        }
        let mut before = i;
        while before >= 2 && toks[before - 1] == Tok::Punct('.') {
            before -= 2;
        }
        let prev = |w: &str| before >= 1 && kw(before - 1, w);
        if prev("TABLE") || prev("EXISTS") || prev("ONLY") || prev("ON") || prev("REFERENCES") {
            out.replace_range(spans[i].clone(), &quoted_to);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> Statement {
        parse_statement(sql).expect("recognised").expect("accepted")
    }

    #[test]
    fn create_parent_is_read_and_hash_is_left_alone() {
        let s = ok("CREATE TABLE events (id bigint, at timestamptz NOT NULL, body text) PARTITION BY RANGE (at);");
        assert_eq!(
            s,
            Statement::CreateParent {
                name: "events".into(),
                if_not_exists: false,
                strategy: Strategy::Range,
                keys: vec!["at".into()],
                table_sql: "CREATE TABLE events (id bigint, at timestamptz NOT NULL, body text)".into(),
                analytics: None,
            }
        );
        assert!(matches!(
            ok("create table if not exists t (a int, r text) partition by list (r)"),
            Statement::CreateParent { strategy: Strategy::List, if_not_exists: true, .. }
        ));
        assert!(parse_statement("CREATE TABLE t (a int) PARTITION BY HASH (a)").is_none());
        assert!(parse_statement("CREATE TABLE t (a int) PARTITION BY HASH (a) PARTITIONS 4 USING heap").is_none());
        for sql in ["CREATE TABLE t (a int) PARTITION BY HASH (a) PARTITIONS 4 USING columnar", "CREATE TABLE t (a int) PARTITION BY HASH (a) USING column_only"] {
            assert!(matches!(parse_statement(sql), Some(Err(("0A000", m))) if m.contains("CREATE ANALYTICS TABLE")), "{sql}");
        }
        assert!(parse_statement("CREATE TABLE t (a int)").is_none());
        assert!(matches!(
            ok("CREATE TABLE t (a int, \"B\" int) PARTITION BY RANGE (a, \"B\")"),
            Statement::CreateParent { ref keys, .. } if keys == &["a".to_string(), "B".to_string()]
        ));
        assert!(matches!(parse_statement("CREATE TABLE t (a int, b int) PARTITION BY LIST (a, b)"), Some(Err(("42P16", _)))));
        assert!(matches!(parse_statement("CREATE TABLE t (a int) PARTITION BY RANGE (a, A)"), Some(Err(("42701", _)))));
        assert!(matches!(parse_statement("CREATE TABLE t (a int) PARTITION BY RANGE ((a + 1))"), Some(Err(_))));
    }

    #[test]
    fn partitions_and_their_bounds_are_read() {
        assert_eq!(
            ok("CREATE TABLE e1 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')"),
            Statement::CreatePartition {
                name: "e1".into(),
                if_not_exists: false,
                parent: "events".into(),
                bound: WrittenBound::Range { from: vec!["'2026-01-01'".into()], to: vec!["'2026-02-01'".into()] },
                method: None,
            }
        );
        assert_eq!(
            ok("CREATE TABLE r1 PARTITION OF t FOR VALUES IN ('eu', 'us', NULL)"),
            Statement::CreatePartition {
                name: "r1".into(),
                if_not_exists: false,
                parent: "t".into(),
                bound: WrittenBound::List(vec!["'eu'".into(), "'us'".into(), "NULL".into()]),
                method: None,
            }
        );
        for (tail, want) in [
            ("DEFAULT USING column_only", Some("column_only")),
            ("FOR VALUES FROM (1) TO (2) USING HEAP WITH (fillfactor = 50) TABLESPACE pg_default", Some("heap")),
            ("FOR VALUES IN (1) USING \"Heap\";", Some("Heap")),
            ("FOR VALUES IN (1) WITH (fillfactor = 50)", None),
        ] {
            let Statement::CreatePartition { method, .. } = ok(&format!("CREATE TABLE d PARTITION OF t {tail}")) else { panic!("{tail}") };
            assert_eq!(method.as_deref(), want, "{tail}");
        }
        for tail in ["DEFAULT USING", "DEFAULT WITH (fillfactor = 50) USING heap", "DEFAULT USING heap USING heap"] {
            let read = parse_statement(&format!("CREATE TABLE d PARTITION OF t {tail}"));
            assert!(matches!(read, Some(Err(("42601", _)))), "{tail}: {read:?}");
        }
        assert!(matches!(ok("CREATE TABLE d PARTITION OF t DEFAULT"), Statement::CreatePartition { bound: WrittenBound::Default, .. }));
        assert!(matches!(
            ok("ALTER TABLE t ATTACH PARTITION old FOR VALUES FROM (MINVALUE) TO (10)"),
            Statement::Attach { bound: WrittenBound::Range { .. }, .. }
        ));
        assert_eq!(ok("ALTER TABLE t DETACH PARTITION old CONCURRENTLY"), Statement::Detach { parent: "t".into(), name: "old".into() });
        assert_eq!(
            ok("CREATE TABLE h PARTITION OF t FOR VALUES WITH (MODULUS 4, REMAINDER 0)"),
            Statement::HashPartition { name: "h".into(), if_not_exists: false, parent: "t".into(), modulus: 4, remainder: 0 }
        );
        assert!(matches!(
            ok("CREATE TABLE IF NOT EXISTS h PARTITION OF t FOR VALUES WITH (remainder 3, modulus 1024);"),
            Statement::HashPartition { if_not_exists: true, modulus: 1024, remainder: 3, .. }
        ));
        for (bad, code) in [
            ("(MODULUS 4, REMAINDER 4)", "42P16"),
            ("(MODULUS 0, REMAINDER 0)", "42P16"),
            ("(MODULUS 4)", "42P16"),
            ("(MODULUS 4, REMAINDER -1)", "42P16"),
            ("(MODULUS 4, MODULUS 4, REMAINDER 0)", "42601"),
            ("(MODULUS x, REMAINDER 0)", "42601"),
        ] {
            let sql = format!("CREATE TABLE h PARTITION OF t FOR VALUES WITH {bad}");
            match parse_statement(&sql) {
                Some(Err(e)) => assert_eq!(e.0, code, "{sql}: {}", e.1),
                other => panic!("{sql}: {other:?}"),
            }
        }
        // Sub-partitioned, or with definitions: still refused.
        assert!(matches!(parse_statement("CREATE TABLE h PARTITION OF t FOR VALUES WITH (MODULUS 2, REMAINDER 0) PARTITION BY HASH (k)"), Some(Err(_))));
        assert!(matches!(parse_statement("CREATE TABLE h PARTITION OF t (CHECK (k > 0)) FOR VALUES WITH (MODULUS 2, REMAINDER 0)"), Some(Err(_))));
        assert!(parse_statement("ALTER TABLE t SPLIT PARTITION 3").is_none());
    }

    #[test]
    fn instants_are_read_as_the_column_reads_them() {
        let day = 86_400_000_000i64;
        assert_eq!(Scalar::parse(Kind::Date, "1970-01-02"), Some(Scalar::Instant(day)));
        assert_eq!(Scalar::parse(Kind::Date, "1970-01-02 23:59:59"), Some(Scalar::Instant(day)));
        assert_eq!(Scalar::parse(Kind::TimestampTz, "1970-01-02 02:00:00+02"), Some(Scalar::Instant(day)));
        assert_eq!(Scalar::parse(Kind::Timestamp, "1970-01-02 02:00:00+02"), Some(Scalar::Instant(day + 2 * 3_600_000_000)));
        assert_eq!(Scalar::parse(Kind::TimestampTz, "1970-01-01T00:00:00.5Z"), Some(Scalar::Instant(500_000)));
        assert_eq!(Scalar::parse(Kind::TimestampTz, "2026-02-30"), None);
        assert_eq!(Scalar::parse(Kind::TimestampTz, "infinity"), Some(Scalar::Instant(i64::MAX)));
        assert_eq!(Scalar::parse(Kind::Int, "-12"), Some(Scalar::Int(-12)));
        assert_eq!(Scalar::parse(Kind::Int, "1e3"), None);
        let ordered = |kind, texts: &[&str]| {
            let read: Vec<Scalar> = texts.iter().map(|t| Scalar::parse(kind, t).unwrap_or_else(|| panic!("{kind:?} {t}"))).collect();
            assert!(read.windows(2).all(|w| w[0] < w[1]), "{kind:?} {read:?}");
        };
        ordered(Kind::Numeric, &["-Infinity", "-100", "-12.5", "-12", "-0.5", "-0.05", "0", "0.049", "0.05", "0.5", "9", "10", "10.01", "inf", "NaN"]);
        ordered(Kind::Double, &["-inf", "-1e300", "-1.5", "-1e-300", "0", "1e-300", "0.1", "1.5", "1e300", "infinity", "nan"]);
        ordered(Kind::Time, &["00:00", "00:00:00.000001", "00:00:01", "11:59:59.999999", "12:00", "24:00:00"]);
        ordered(Kind::Bytes, &["\\x", "\\x00", "\\x7fff", "\\x80", "\\xFF"]);
        for (kind, a, b) in [
            (Kind::Numeric, "1.0", "001.000"),
            (Kind::Numeric, "-0.00", "0"),
            (Kind::Numeric, "100", "100.0"),
            (Kind::Double, "-0", "0"),
            (Kind::Double, "-nan", "NaN"),
            (Kind::Time, "12:00", "12:00:00.0"),
            (Kind::Bytes, "\\xab", "\\xAB"),
        ] {
            assert_eq!(Scalar::parse(kind, a).unwrap(), Scalar::parse(kind, b).unwrap());
        }
        for (kind, text) in [
            (Kind::Numeric, "1e3"),
            (Kind::Numeric, "."),
            (Kind::Double, "1e400"),
            (Kind::Time, "24:00:01"),
            (Kind::Time, "04:05 PM"),
            (Kind::Time, "12:00:60"),
            (Kind::Bytes, "\\xa"),
            (Kind::Bytes, "ab"),
        ] {
            assert_eq!(Scalar::parse(kind, text), None, "{kind:?} {text}");
        }
        assert_eq!(Scalar::parse(Kind::Padded, " ab  "), Some(Scalar::Text(" ab".into())));
        assert_eq!(Scalar::parse(Kind::Text, "ab "), Some(Scalar::Text("ab ".into())));
        assert_eq!(parse_instant("2000-03-01", Kind::Date), Some(11_017 * day));
    }

    #[test]
    fn literals_the_engine_must_compute_are_not_read_here() {
        assert_eq!(plain_literal("NULL"), Some(None));
        assert_eq!(plain_literal(" 42 "), Some(Some("42".into())));
        assert_eq!(plain_literal("- 7"), Some(Some("-7".into())));
        assert_eq!(plain_literal("'2026-01-01'"), Some(Some("2026-01-01".into())));
        assert_eq!(plain_literal("now()"), None);
        assert_eq!(plain_literal("'2026-01-01'::date"), None);
        assert_eq!(plain_literal("'it''s'"), None);
    }

    fn range(name: &str, from: Edge, to: Edge) -> Partition {
        Partition { name: name.into(), bound: Bound::Range { from: vec![from], to: vec![to] }, written: String::new() }
    }

    fn parent(partitions: Vec<Partition>) -> Parent {
        Parent { name: "t".into(), strategy: Strategy::Range, keys: vec!["k".into()], recipe: Vec::new(), partitions, analytics: None }
    }

    #[test]
    fn rows_are_routed_and_reads_are_narrowed() {
        let v = |n: i128| Edge::Value(Scalar::Int(n));
        let p = parent(vec![
            range("low", Edge::Min, v(10)),
            range("mid", v(10), v(20)),
            range("high", v(20), Edge::Max),
            Partition { name: "rest".into(), bound: Bound::Default, written: "DEFAULT".into() },
        ]);
        let at = |n: i128| p.route(&[Some(Scalar::Int(n))]).map(|p| p.name.as_str());
        assert_eq!(at(-5), Some("low"));
        assert_eq!(at(10), Some("mid"));
        assert_eq!(at(19), Some("mid"));
        assert_eq!(at(20), Some("high"));
        assert_eq!(p.route(&[None]).map(|p| p.name.as_str()), Some("rest"));
        let names = |c: &[KeyConstraint]| p.reachable(c).iter().map(|p| p.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&[(0, "=", Scalar::Int(15))]), vec!["mid"]);
        assert_eq!(names(&[(0, ">=", Scalar::Int(20))]), vec!["high", "rest"]);
        assert_eq!(names(&[(0, "<", Scalar::Int(10))]), vec!["low", "rest"]);
        assert_eq!(names(&[(0, ">=", Scalar::Int(5)), (0, "<", Scalar::Int(12))]), vec!["low", "mid", "rest"]);
        assert_eq!(names(&[]).len(), 4);

        let gap = parent(vec![range("a", v(0), v(10))]);
        assert_eq!(gap.route(&[Some(Scalar::Int(10))]), None);
        assert!(gap.overlapping(&Bound::Range { from: vec![v(5)], to: vec![v(15)] }).is_some());
        assert!(gap.overlapping(&Bound::Range { from: vec![v(10)], to: vec![v(15)] }).is_none());
        assert!(gap.overlapping(&Bound::Default).is_none());
    }

    #[test]
    fn a_recipe_statement_is_written_for_another_table() {
        assert_eq!(
            retarget("CREATE TABLE events (id bigint, CONSTRAINT pk PRIMARY KEY (id, at))", "events", "e1"),
            "CREATE TABLE \"e1\" (id bigint, CONSTRAINT \"e1_pk\" PRIMARY KEY (id, at))"
        );
        assert_eq!(
            retarget("ALTER TABLE events DROP CONSTRAINT IF EXISTS events_pkey", "events", "e1"),
            "ALTER TABLE \"e1\" DROP CONSTRAINT IF EXISTS \"e1_pkey\""
        );
        assert_eq!(
            retarget("ALTER TABLE events ADD CONSTRAINT up FOREIGN KEY (up) REFERENCES events (id)", "events", "e1"),
            "ALTER TABLE \"e1\" ADD CONSTRAINT \"e1_up\" FOREIGN KEY (up) REFERENCES events (id)"
        );
        assert_eq!(
            dropped_constraints("ALTER TABLE IF EXISTS ONLY t DROP CONSTRAINT IF EXISTS A, DROP CONSTRAINT \"B\" CASCADE")
                .into_iter()
                .map(|(name, _, if_exists)| (name, if_exists))
                .collect::<Vec<_>>(),
            [("a".to_string(), true), ("B".to_string(), false)]
        );
        assert_eq!(
            attached_index("ALTER INDEX public.t_pkey ATTACH PARTITION public.\"T1_pkey\""),
            Some(("t_pkey".to_string(), "T1_pkey".to_string()))
        );
        assert_eq!(attached_index("ALTER INDEX a RENAME TO attach"), None);
        assert_eq!(
            retarget("ALTER TABLE events ADD CONSTRAINT \"__enum_mood__m\" CHECK (m IN ('a'))", "events", "e1"),
            "ALTER TABLE \"e1\" ADD CONSTRAINT \"__enum_mood__m\" CHECK (m IN ('a'))"
        );
        assert_eq!(
            retarget("CREATE INDEX by_at ON public.events (at)", "events", "e1"),
            "CREATE INDEX \"e1_by_at\" ON public.\"e1\" (at)"
        );
        assert_eq!(
            retarget("ALTER TABLE events ADD COLUMN events text", "events", "e1"),
            "ALTER TABLE \"e1\" ADD COLUMN events text"
        );
        assert_eq!(parent_ddl("CREATE UNIQUE INDEX i ON t (a)"), Some(ParentDdl::CreateIndex { table: "t".into() }));
        assert_eq!(parent_ddl("ALTER TABLE t RENAME TO u"), Some(ParentDdl::Rename { table: "t".into(), to: "u".into() }));
        assert_eq!(parent_ddl("truncate t"), Some(ParentDdl::Truncate { table: "t".into(), only: false }));
        assert_eq!(parent_ddl("TRUNCATE TABLE ONLY public.t"), Some(ParentDdl::Truncate { table: "t".into(), only: true }));
        assert_eq!(parent_ddl("SELECT 1"), None);
    }

    #[test]
    fn a_key_of_several_columns_compares_as_a_row() {
        let v = |n: i128| Edge::Value(Scalar::Int(n));
        let two = |name: &str, from: Vec<Edge>, to: Vec<Edge>| Partition { name: name.into(), bound: Bound::Range { from, to }, written: String::new() };
        // (year, month): 2025 whole, 2026 by halves, then the rest.
        let p = Parent {
            name: "t".into(),
            strategy: Strategy::Range,
            keys: vec!["y".into(), "m".into()],
            recipe: Vec::new(),
            analytics: None,
            partitions: vec![
                two("y2025", vec![v(2025), Edge::Min], vec![v(2026), Edge::Min]),
                two("h1", vec![v(2026), v(1)], vec![v(2026), v(7)]),
                two("h2", vec![v(2026), v(7)], vec![v(2027), Edge::Min]),
                two("later", vec![v(2027), Edge::Min], vec![Edge::Max, Edge::Max]),
            ],
        };
        let at = |y: i128, m: Option<i128>| p.route(&[Some(Scalar::Int(y)), m.map(Scalar::Int)]).map(|p| p.name.as_str());
        assert_eq!(at(2025, Some(12)), Some("y2025"));
        assert_eq!(at(2026, Some(1)), Some("h1"));
        assert_eq!(at(2026, Some(6)), Some("h1"));
        assert_eq!(at(2026, Some(7)), Some("h2"));
        assert_eq!(at(2026, Some(12)), Some("h2"));
        assert_eq!(at(2030, Some(1)), Some("later"));
        // (2026, 0) is below every bound of 2026 and above 2025's.
        assert_eq!(at(2026, Some(0)), None);
        assert_eq!(at(2024, Some(5)), None);
        // A NULL in any key column: a range takes none.
        assert_eq!(at(2026, None), None);

        let names = |c: &[KeyConstraint]| p.reachable(c).iter().map(|p| p.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&[(0, "=", Scalar::Int(2026)), (1, "=", Scalar::Int(3))]), vec!["h1"]);
        // The first column alone: both halves, its upper edge included.
        assert_eq!(names(&[(0, "=", Scalar::Int(2026))]), vec!["h1", "h2"]);
        assert_eq!(names(&[(0, ">=", Scalar::Int(2027))]), vec!["later"]);
        assert_eq!(names(&[(0, "<=", Scalar::Int(2026)), (0, ">=", Scalar::Int(2026))]), vec!["h1", "h2"]);
        assert_eq!(names(&[(0, "<", Scalar::Int(2026))]), vec!["y2025"]);
        // The second column alone narrows nothing.
        assert_eq!(names(&[(1, "=", Scalar::Int(3))]).len(), 4);

        assert!(p.overlapping(&Bound::Range { from: vec![v(2026), v(6)], to: vec![v(2026), v(8)] }).is_some());
        assert!(p.overlapping(&Bound::Range { from: vec![v(2024), v(1)], to: vec![v(2025), Edge::Min] }).is_none());
        assert_eq!(edge_vs_edge(&[v(2026), Edge::Min], &[v(2026), v(-5)]), std::cmp::Ordering::Less);

        assert_eq!(
            condition_from_written("FOR VALUES FROM (2026, 1) TO (2026, 7)", &["y".into(), "m".into()], &["int", "int"]),
            "(y IS NOT NULL AND m IS NOT NULL AND (y > CAST(2026 AS int) OR (y = CAST(2026 AS int) AND m >= CAST(1 AS int))) \
             AND (y < CAST(2026 AS int) OR (y = CAST(2026 AS int) AND m < CAST(7 AS int))))"
        );
        assert_eq!(
            condition_from_written("FOR VALUES FROM (2027, MINVALUE) TO (MAXVALUE, MAXVALUE)", &["y".into(), "m".into()], &["int", "int"]),
            "(y IS NOT NULL AND m IS NOT NULL AND y >= CAST(2027 AS int))"
        );
    }

    #[test]
    fn a_bucketed_key_routes_and_narrows_by_its_bucket() {
        let v = |n: i128| Edge::Value(Scalar::Int(n));
        let at = |n: i64| Edge::Value(Scalar::Instant(n));
        let mut partitions = Vec::new();
        for bucket in 0..4 {
            for month in 0..3i64 {
                partitions.push(Partition {
                    name: format!("p{bucket}_{month}"),
                    bound: Bound::Range { from: vec![v(bucket), at(month * 100)], to: vec![v(bucket), at(month * 100 + 100)] },
                    written: String::new(),
                });
            }
        }
        let p = Parent {
            name: "t".into(),
            strategy: Strategy::Range,
            keys: vec!["tenant".into(), "ts".into()],
            recipe: Vec::new(),
            partitions,
            analytics: Some(Options { partitions: Some(4), ..Options::default() }),
        };
        // Every value has one bucket, and a NULL the first.
        assert_eq!(bucket_of(None, 4), 0);
        let mut seen = [0; 4];
        for tenant in 0..1000i128 {
            let b = bucket_of(Some(&Scalar::Int(tenant)), 4);
            seen[b as usize] += 1;
            let to = p.route(&[Some(Scalar::Int(tenant)), Some(Scalar::Instant(150))]).unwrap();
            assert_eq!(to.name, format!("p{b}_1"));
            assert!(p.takes(to, &[Some(Scalar::Int(tenant)), Some(Scalar::Instant(150))]));
        }
        assert!(seen.iter().all(|n| *n > 150), "{seen:?}");
        assert_eq!(p.route(&[None, Some(Scalar::Instant(0))]).unwrap().name, "p0_0");
        assert!(p.route(&[Some(Scalar::Int(1)), Some(Scalar::Instant(300))]).is_none());
        assert_ne!(bucket_of(Some(&Scalar::Text("a".into())), 256), bucket_of(Some(&Scalar::Text("b".into())), 256));
        // A tenant and a stretch of time: one partition.
        let b = bucket_of(Some(&Scalar::Int(7)), 4);
        let names = |c: &[KeyConstraint]| p.reachable(c).iter().map(|q| q.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&[(0, "=", Scalar::Int(7)), (1, ">=", Scalar::Instant(100)), (1, "<", Scalar::Instant(200))]), [format!("p{b}_1")]);
        assert_eq!(names(&[(0, "=", Scalar::Int(7))]).len(), 3);
        // Time alone: that stretch of every bucket.
        assert_eq!(names(&[(1, ">=", Scalar::Instant(200))]), ["p0_2", "p1_2", "p2_2", "p3_2"]);
        // A range of tenants says nothing of their buckets.
        assert_eq!(names(&[(0, ">", Scalar::Int(7))]).len(), 12);
        assert_eq!(names(&[(0, ">", Scalar::Int(7)), (1, "<", Scalar::Instant(100))]).len(), 4);
    }

    #[test]
    fn a_bound_becomes_a_condition() {
        assert_eq!(
            condition_from_written("FOR VALUES FROM ('2026-01-01') TO (MAXVALUE)", &["s.at".into()], &["date"]),
            "(s.at >= CAST('2026-01-01' AS date))"
        );
        assert_eq!(
            condition_from_written("FOR VALUES IN ('eu', NULL)", &["r".into()], &["text"]),
            "(r IN (CAST('eu' AS text)) OR r IS NULL)"
        );
    }
}
