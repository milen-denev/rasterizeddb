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
//!   keeps the strategy, the key column and its **recipe**: the `CREATE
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
//! [`Scalar`]: an integer, an instant, or text. The values of an `INSERT`
//! are brought to the same form, read straight from a plain literal or
//! computed by the engine for anything else, and the value routed is the
//! value stored. So routing never depends on how a literal was spelled.
//!
//! A `RANGE` key is an integer, `date`, `timestamp` or `timestamptz`
//! column; a `LIST` key may also be `text` or `uuid`.
//!
//! [`Registry`] keeps the names of the parents this process has seen, a
//! superset of those any snapshot sees, so a statement naming none costs a
//! few substring checks and no read.

use std::sync::atomic::{AtomicU64, Ordering};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::row::schema::SchemaField;
use crate::core::rql::lock_set::{self, Tok};

/// The per-database system table of parents and partitions.
pub const PART_TABLE: &str = "__rdb_partitions";

const PART_TABLE_DDL: &str = "CREATE TABLE __rdb_partitions (name TEXT PRIMARY KEY, parent TEXT NOT NULL, \
     strategy TEXT NOT NULL, key_column TEXT NOT NULL, bound TEXT NOT NULL, recipe TEXT NOT NULL)";

/// How long the names read from the catalogue table are trusted; as
/// `views::RELOAD_AFTER_MS`.
const RELOAD_AFTER_MS: u64 = 2_000;

/// The most partitions one parent may have: a statement that cannot be
/// narrowed names every one of them.
pub const MAX_PARTITIONS: usize = 4096;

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
    loaded_at: AtomicU64,
}

impl Registry {
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.names.contains_key(name) || self.names.contains_key(&name.to_ascii_lowercase())
    }

    fn note(&self, name: &str) {
        self.names.insert(name.to_ascii_lowercase(), ());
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
        if let Ok(names) = parent_names(database, None).await {
            for name in names {
                registry.note(&name);
            }
            if first {
                registry.loaded_at.store(now, Ordering::Release);
            }
        }
    }
    registry.mentioned_in(sql)
}

/// Whether `sql` names a parent this process has seen: the check of a path
/// that cannot wait for the catalogue.
pub fn names_a_known_parent(database: &Database, sql: &str) -> bool {
    database.has_table(PART_TABLE) && database.declared_partitions.mentioned_in(sql)
}

// ---------------------------------------------------------------------------
// Values and bounds
// ---------------------------------------------------------------------------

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
    Uuid,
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
            DbType::STRING if !field.json_text => Kind::Text,
            DbType::UUID => Kind::Uuid,
            _ => return None,
        })
    }

    /// Whether values of this kind have an order a range can use.
    pub fn ordered(self) -> bool {
        !matches!(self, Kind::Text | Kind::Uuid)
    }

    /// The SQL type a value is cast to.
    pub fn cast(self) -> &'static str {
        match self {
            Kind::Int => "bigint",
            Kind::Date => "date",
            Kind::Timestamp => "timestamp",
            Kind::TimestampTz => "timestamptz",
            Kind::Text => "text",
            Kind::Uuid => "uuid",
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
/// since the epoch; `None` for anything else (`infinity`, a `BC` year, a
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
        return None;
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
                let (h, m) = match rest.len() {
                    2 => (digits(at + 1, 2)?, 0),
                    4 => (digits(at + 1, 2)?, digits(at + 3, 2)?),
                    5 if rest[2] == b':' => (digits(at + 1, 2)?, digits(at + 4, 2)?),
                    _ => return None,
                };
                if h > 15 || m > 59 {
                    return None;
                }
                offset_seconds = (h * 3600 + m * 60) * if sign == b'+' { 1 } else { -1 };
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
            Kind::Uuid => {
                let b = text.as_bytes();
                let shaped = b.len() == 36
                    && b.iter().enumerate().all(|(i, c)| match i {
                        8 | 13 | 18 | 23 => *c == b'-',
                        _ => c.is_ascii_hexdigit(),
                    });
                shaped.then(|| Scalar::Text(text.to_ascii_lowercase()))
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
    /// `FROM (from) TO (to)`: `from` included, `to` not.
    Range { from: Edge, to: Edge },
    /// `IN (…)`; `null` when `NULL` is listed.
    List { values: Vec<Scalar>, null: bool },
    /// `DEFAULT`: what no other partition takes.
    Default,
}

impl Bound {
    fn takes(&self, value: Option<&Scalar>) -> bool {
        match (self, value) {
            (Bound::Default, _) => false,
            (Bound::List { null, .. }, None) => *null,
            (Bound::Range { .. }, None) => false,
            (Bound::List { values, .. }, Some(v)) => values.contains(v),
            (Bound::Range { from, to }, Some(v)) => {
                let above = match from {
                    Edge::Min => true,
                    Edge::Max => false,
                    Edge::Value(lo) => v >= lo,
                };
                let below = match to {
                    Edge::Max => true,
                    Edge::Min => false,
                    Edge::Value(hi) => v < hi,
                };
                above && below
            }
        }
    }

    /// Whether a row could be in both.
    fn overlaps(&self, other: &Bound) -> bool {
        match (self, other) {
            (Bound::Default, Bound::Default) => true,
            (Bound::Default, _) | (_, Bound::Default) => false,
            (Bound::List { values: a, null: an }, Bound::List { values: b, null: bn }) => {
                (*an && *bn) || a.iter().any(|v| b.contains(v))
            }
            (Bound::Range { from: a_from, to: a_to }, Bound::Range { from: b_from, to: b_to }) => {
                // [a_from, a_to) and [b_from, b_to) meet unless one ends
                // at or before the other begins.
                let ends_before = |to: &Edge, from: &Edge| match (to, from) {
                    (Edge::Min, _) | (_, Edge::Max) => true,
                    (Edge::Max, _) | (_, Edge::Min) => false,
                    (Edge::Value(to), Edge::Value(from)) => to <= from,
                };
                !(ends_before(a_to, b_from) || ends_before(b_to, a_from))
            }
            _ => true,
        }
    }

    /// Whether a row satisfying every one of `constraints` could be in
    /// this partition. A comparison is never true of a `NULL` key.
    fn admits(&self, constraints: &[(&'static str, Scalar)]) -> bool {
        let satisfies = |v: &Scalar| {
            constraints.iter().all(|(op, c)| match *op {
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
                // Some v with from <= v < to and every constraint.
                for (op, c) in constraints {
                    match *op {
                        "=" => {
                            if !self.takes(Some(c)) {
                                return false;
                            }
                        }
                        // v < c (or <= c) needs from < c (or <= c).
                        "<" | "<=" => match from {
                            Edge::Max => return false,
                            Edge::Value(lo) if (*op == "<" && lo >= c) || (*op == "<=" && lo > c) => return false,
                            _ => {}
                        },
                        // v > c or v >= c needs c below `to`: the range is
                        // open at `to`. For integers `v > c` could ask for
                        // more (c + 1 < to); keeping the partition then is
                        // only a wasted read.
                        ">" | ">=" => match to {
                            Edge::Min => return false,
                            Edge::Value(hi) if hi <= c => return false,
                            _ => {}
                        },
                        _ => {}
                    }
                }
                true
            }
        }
    }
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
    /// `FROM (a) TO (b)`: each an expression's text, `MINVALUE` or `MAXVALUE`.
    Range { from: String, to: String },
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
    /// The key column, as the schema names it.
    pub key: String,
    /// The statements that make a table shaped like the parent, in order,
    /// each written for the parent's own name.
    pub recipe: Vec<String>,
    pub partitions: Vec<Partition>,
}

impl Parent {
    /// The partition a row with this key value goes to.
    pub fn route(&self, value: Option<&Scalar>) -> Option<&Partition> {
        self.partitions
            .iter()
            .find(|p| p.bound.takes(value))
            .or_else(|| self.partitions.iter().find(|p| p.bound == Bound::Default))
    }

    /// The partitions a row satisfying every constraint on the key could be
    /// in. With an equality that a partition other than the default takes,
    /// the default is left out: it holds only what no other takes.
    pub fn reachable(&self, constraints: &[(&'static str, Scalar)]) -> Vec<&Partition> {
        if constraints.is_empty() {
            return self.partitions.iter().collect();
        }
        let pinned = constraints
            .iter()
            .find(|(op, _)| *op == "=")
            .is_some_and(|(_, v)| self.partitions.iter().any(|p| p.bound.takes(Some(v))));
        self.partitions
            .iter()
            .filter(|p| p.bound.admits(constraints) && !(pinned && p.bound == Bound::Default))
            .collect()
    }

    /// The partition a new one with `bound` would overlap.
    pub fn overlapping(&self, bound: &Bound) -> Option<&Partition> {
        self.partitions.iter().find(|p| p.bound.overlaps(bound))
    }

    /// The key's SQL condition for `partition`, over the expression `key`:
    /// what an `INSERT … SELECT` filters its source by. `cast` is the key
    /// column's type.
    pub fn condition(&self, partition: &Partition, key: &str, cast: &str) -> String {
        match &partition.bound {
            Bound::Default => {
                let others: Vec<String> = self
                    .partitions
                    .iter()
                    .filter(|p| p.bound != Bound::Default)
                    .map(|p| self.condition(p, key, cast))
                    .collect();
                if others.is_empty() {
                    "TRUE".to_string()
                } else {
                    format!("({key} IS NULL OR NOT ({}))", others.join(" OR "))
                }
            }
            _ => condition_from_written(&partition.written, key, cast),
        }
    }
}

/// A stored bound's printed form as a condition over `key`.
fn condition_from_written(written: &str, key: &str, cast: &str) -> String {
    let typed = |value: &str| {
        let v = value.trim();
        if v.eq_ignore_ascii_case("NULL") { "NULL".to_string() } else { format!("CAST({v} AS {cast})") }
    };
    match parse_bound_clause(written) {
        Some(Ok(WrittenBound::Range { from, to })) => {
            let mut parts = Vec::new();
            if !from.eq_ignore_ascii_case("MINVALUE") {
                parts.push(format!("{key} >= {}", typed(&from)));
            }
            if !to.eq_ignore_ascii_case("MAXVALUE") {
                parts.push(format!("{key} < {}", typed(&to)));
            }
            if parts.is_empty() { format!("{key} IS NOT NULL") } else { format!("({})", parts.join(" AND ")) }
        }
        Some(Ok(WrittenBound::List(values))) => {
            let (nulls, rest): (Vec<&String>, Vec<&String>) = values.iter().partition(|v| v.trim().eq_ignore_ascii_case("NULL"));
            let mut parts = Vec::new();
            if !rest.is_empty() {
                parts.push(format!("{key} IN ({})", rest.iter().map(|v| typed(v)).collect::<Vec<_>>().join(", ")));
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
    /// `CREATE TABLE name (…) PARTITION BY RANGE|LIST (column)`.
    CreateParent {
        name: String,
        if_not_exists: bool,
        strategy: Strategy,
        key: String,
        /// The statement without its `PARTITION BY` clause.
        table_sql: String,
    },
    /// `CREATE TABLE name PARTITION OF parent FOR VALUES … | DEFAULT`.
    CreatePartition { name: String, if_not_exists: bool, parent: String, bound: WrittenBound },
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
    let one = |text: &str| -> Result<String, Refusal> {
        let parts = crate::core::sql_scan::split_top_level(text, b',');
        match parts.as_slice() {
            [one] if !one.trim().is_empty() => Ok(one.trim().to_string()),
            _ => Err(refusal(
                "0A000",
                "a partition bound over several key columns is not supported: a table is partitioned by one column",
            )),
        }
    };
    if kw(at + 2, "FROM") {
        let (from, next) = inside(sql, toks, spans, at + 3)
            .ok_or_else(|| refusal("42601", "syntax error: expected (value) after FROM in the partition bound"))?;
        if !kw(next, "TO") {
            return Err(refusal("42601", "syntax error: expected TO in the partition bound"));
        }
        let (to, past) = inside(sql, toks, spans, next + 1)
            .ok_or_else(|| refusal("42601", "syntax error: expected (value) after TO in the partition bound"))?;
        return Ok((WrittenBound::Range { from: one(from)?, to: one(to)? }, past));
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
        return Err(refusal(
            "0A000",
            "FOR VALUES WITH (MODULUS …) is not supported: a hash-partitioned table is made with PARTITION BY HASH \
             (columns) [PARTITIONS n] and has no named partitions",
        ));
    }
    Err(refusal("42601", "syntax error: expected FROM, IN or WITH after FOR VALUES"))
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
            return Some(Ok(Statement::CreatePartition { name, if_not_exists, parent, bound }));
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
            return None;
        };
        let Some((key, after)) = inside(sql, &toks, &spans, by + 3) else {
            return Some(Err(refusal("42601", "syntax error: expected (column) after PARTITION BY RANGE or LIST")));
        };
        let key_toks = lock_set::tokens_spanned(key).0;
        let key = match key_toks.as_slice() {
            [Tok::Word { text, quoted }] => {
                if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() }
            }
            _ => {
                return Some(Err(refusal(
                    "0A000",
                    "PARTITION BY RANGE and LIST take one column here: several columns, an expression, a collation \
                     or an operator class are not supported",
                )));
            }
        };
        let mut at = after;
        while !end_of(at) {
            if kw(at, "WITH") && toks.get(at + 1) == Some(&Tok::Punct('(')) {
                at = lock_set::past_parens(&toks, at + 1);
            } else if kw(at, "TABLESPACE") {
                at += 2;
            } else {
                return Some(Err(refusal("42601", "syntax error after the PARTITION BY clause")));
            }
        }
        let table_sql = sql[..spans[by].start].trim_end().to_string();
        return Some(Ok(Statement::CreateParent { name, if_not_exists, strategy, key, table_sql }));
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

/// `statement`, written for the table `from`, as the same statement for the
/// table `to`: the name after `CREATE TABLE`, `ALTER TABLE`, an index's
/// `ON` and a self-reference's `REFERENCES`, and an index's own name
/// prefixed with `to` so that it is unique. Names a statement gives its
/// constraints are prefixed likewise.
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
                prev("TABLE") || prev("EXISTS") || prev("ONLY") || prev("ON") || prev("REFERENCES")
            };
        if named_here {
            edits.push((spans[i].clone(), quoted_to.clone()));
            continue;
        }
        // `CONSTRAINT name` and an index's name: one per table.
        let constraint_name = i >= 1 && kw(i - 1, "CONSTRAINT") && !creates_index;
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
            edits.push((spans[i].clone(), crate::core::rql::views::quote_ident(&own_name(&name, from, to))));
        }
    }
    let mut out = statement.to_string();
    edits.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    for (span, text) in edits {
        out.replace_range(span, &text);
    }
    out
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
    /// `TRUNCATE [TABLE] parent`.
    Truncate { table: String },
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
        return Some(ParentDdl::Truncate { table });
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
    name_at(&toks, at).map(|(name, _)| name.to_ascii_lowercase())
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
            Some(tx) => executor::execute_in_txn(purpose, database, tx).await,
            None => tokio::spawn(executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database))
                .await
                .map_err(|e| format!("the partition catalogue statement did not finish: {e}"))?,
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

fn decode_bound(strategy: Strategy, kind: Kind, stored: &str) -> Option<(Bound, String)> {
    let mut lines = stored.split('\n');
    let written = lines.next()?.to_string();
    if written.trim().eq_ignore_ascii_case("DEFAULT") {
        return Some((Bound::Default, written));
    }
    let values: Vec<&str> = lines.collect();
    let edge = |text: &str| match text {
        "\u{1}" => Some(Edge::Min),
        "\u{2}" => Some(Edge::Max),
        other => Scalar::parse(kind, other).map(Edge::Value),
    };
    let bound = match strategy {
        Strategy::Range => match values.as_slice() {
            [from, to] => Bound::Range { from: edge(from)?, to: edge(to)? },
            _ => return None,
        },
        Strategy::List => {
            let null = values.contains(&"\u{3}");
            let values: Option<Vec<Scalar>> =
                values.iter().filter(|v| **v != "\u{3}").map(|v| Scalar::parse(kind, v)).collect();
            Bound::List { values: values?, null }
        }
    };
    Some((bound, written))
}

/// The parent `name` and its partitions, as `tx` sees them; `Ok(None)` when
/// `name` is no parent. `kind` is the key column's.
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
    let key = head[3].clone();
    let key_kind = kind(&key).ok_or_else(|| format!("the partition key column \"{key}\" of \"{name}\" is gone or retyped"))?;
    let recipe: Vec<String> = serde_json::from_str(&head[5]).map_err(|e| format!("unreadable partition recipe: {e}"))?;
    let mut partitions = Vec::new();
    for row in found.iter().filter(|r| r.len() == 6 && !r[1].is_empty()) {
        let (bound, written) = decode_bound(strategy, key_kind, &row[4])
            .ok_or_else(|| format!("unreadable bound of partition \"{}\"", row[0]))?;
        partitions.push(Partition { name: row[0].clone(), bound, written });
    }
    // By name, so a read lists them the same way every time.
    partitions.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Some(Parent { name: head[0].clone(), strategy, key, recipe, partitions }))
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
        run(database, PART_TABLE_DDL, None).await?;
    }
    Ok(())
}

/// Writes a new parent's row.
pub async fn store_parent(
    database: &Arc<Database>,
    name: &str,
    strategy: Strategy,
    key: &str,
    recipe: &[String],
    tx: Option<TxId>,
) -> Result<(), String> {
    use crate::auth::quote;
    ensure_table(database).await?;
    let recipe = serde_json::to_string(recipe).map_err(|e| e.to_string())?;
    let sql = format!(
        "INSERT INTO {PART_TABLE} (name, parent, strategy, key_column, bound, recipe) VALUES ({}, '', {}, {}, '', {})",
        quote(&name.to_ascii_lowercase()),
        quote(strategy.word()),
        quote(key),
        quote(&recipe)
    );
    run(database, &sql, tx).await?;
    database.declared_partitions.note(name);
    Ok(())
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
        quote(&parent.key),
        quote(bound)
    );
    run(database, &sql, tx).await.map(|_| ())
}

/// Deletes the rows of `names` and of every partition of a parent among
/// them: what a `DROP TABLE` leaves nothing of.
pub async fn forget(database: &Arc<Database>, names: &[String], tx: Option<TxId>) -> Result<(), String> {
    if names.is_empty() || !database.has_table(PART_TABLE) {
        return Ok(());
    }
    let list = names.iter().map(|n| crate::auth::quote(&n.to_ascii_lowercase())).collect::<Vec<_>>().join(", ");
    let sql = format!("DELETE FROM {PART_TABLE} WHERE name IN ({list}) OR parent IN ({list})");
    run(database, &sql, tx).await.map(|_| ())
}

/// Deletes the partition `name`'s row alone (`DETACH`).
pub async fn detach(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let sql = format!(
        "DELETE FROM {PART_TABLE} WHERE name = {} AND parent <> ''",
        crate::auth::quote(&name.to_ascii_lowercase())
    );
    run(database, &sql, tx).await.map(|_| ())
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
        database.declared_partitions.note(to);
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
                key: "at".into(),
                table_sql: "CREATE TABLE events (id bigint, at timestamptz NOT NULL, body text)".into(),
            }
        );
        assert!(matches!(
            ok("create table if not exists t (a int, r text) partition by list (r)"),
            Statement::CreateParent { strategy: Strategy::List, if_not_exists: true, .. }
        ));
        assert!(parse_statement("CREATE TABLE t (a int) PARTITION BY HASH (a)").is_none());
        assert!(parse_statement("CREATE TABLE t (a int)").is_none());
        assert!(matches!(parse_statement("CREATE TABLE t (a int, b int) PARTITION BY RANGE (a, b)"), Some(Err(_))));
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
                bound: WrittenBound::Range { from: "'2026-01-01'".into(), to: "'2026-02-01'".into() },
            }
        );
        assert_eq!(
            ok("CREATE TABLE r1 PARTITION OF t FOR VALUES IN ('eu', 'us', NULL)"),
            Statement::CreatePartition {
                name: "r1".into(),
                if_not_exists: false,
                parent: "t".into(),
                bound: WrittenBound::List(vec!["'eu'".into(), "'us'".into(), "NULL".into()]),
            }
        );
        assert!(matches!(ok("CREATE TABLE d PARTITION OF t DEFAULT"), Statement::CreatePartition { bound: WrittenBound::Default, .. }));
        assert!(matches!(
            ok("ALTER TABLE t ATTACH PARTITION old FOR VALUES FROM (MINVALUE) TO (10)"),
            Statement::Attach { bound: WrittenBound::Range { .. }, .. }
        ));
        assert_eq!(ok("ALTER TABLE t DETACH PARTITION old CONCURRENTLY"), Statement::Detach { parent: "t".into(), name: "old".into() });
        assert!(matches!(parse_statement("CREATE TABLE h PARTITION OF t FOR VALUES WITH (MODULUS 4, REMAINDER 0)"), Some(Err(_))));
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
        assert_eq!(Scalar::parse(Kind::TimestampTz, "infinity"), None);
        assert_eq!(Scalar::parse(Kind::Int, "-12"), Some(Scalar::Int(-12)));
        assert_eq!(Scalar::parse(Kind::Int, "1e3"), None);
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
        Partition { name: name.into(), bound: Bound::Range { from, to }, written: String::new() }
    }

    fn parent(partitions: Vec<Partition>) -> Parent {
        Parent { name: "t".into(), strategy: Strategy::Range, key: "k".into(), recipe: Vec::new(), partitions }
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
        let at = |n: i128| p.route(Some(&Scalar::Int(n))).map(|p| p.name.as_str());
        assert_eq!(at(-5), Some("low"));
        assert_eq!(at(10), Some("mid"));
        assert_eq!(at(19), Some("mid"));
        assert_eq!(at(20), Some("high"));
        assert_eq!(p.route(None).map(|p| p.name.as_str()), Some("rest"));
        let names = |c: &[(&'static str, Scalar)]| p.reachable(c).iter().map(|p| p.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&[("=", Scalar::Int(15))]), vec!["mid"]);
        assert_eq!(names(&[(">=", Scalar::Int(20))]), vec!["high", "rest"]);
        assert_eq!(names(&[("<", Scalar::Int(10))]), vec!["low", "rest"]);
        assert_eq!(names(&[(">=", Scalar::Int(5)), ("<", Scalar::Int(12))]), vec!["low", "mid", "rest"]);
        assert_eq!(names(&[]).len(), 4);

        let gap = parent(vec![range("a", v(0), v(10))]);
        assert_eq!(gap.route(Some(&Scalar::Int(10))), None);
        assert!(gap.overlapping(&Bound::Range { from: v(5), to: v(15) }).is_some());
        assert!(gap.overlapping(&Bound::Range { from: v(10), to: v(15) }).is_none());
        assert!(gap.overlapping(&Bound::Default).is_none());
    }

    #[test]
    fn a_recipe_statement_is_written_for_another_table() {
        assert_eq!(
            retarget("CREATE TABLE events (id bigint, CONSTRAINT pk PRIMARY KEY (id, at))", "events", "e1"),
            "CREATE TABLE \"e1\" (id bigint, CONSTRAINT \"e1_pk\" PRIMARY KEY (id, at))"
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
        assert_eq!(parent_ddl("truncate t"), Some(ParentDdl::Truncate { table: "t".into() }));
        assert_eq!(parent_ddl("SELECT 1"), None);
    }

    #[test]
    fn a_bound_becomes_a_condition() {
        assert_eq!(
            condition_from_written("FOR VALUES FROM ('2026-01-01') TO (MAXVALUE)", "s.at", "date"),
            "(s.at >= CAST('2026-01-01' AS date))"
        );
        assert_eq!(
            condition_from_written("FOR VALUES IN ('eu', NULL)", "r", "text"),
            "(r IN (CAST('eu' AS text)) OR r IS NULL)"
        );
    }
}
