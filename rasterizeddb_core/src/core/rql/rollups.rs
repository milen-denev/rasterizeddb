//! Continuous rollups (`.claude/plans/columnar.md`, 3.1): a materialized
//! view over a table partitioned by time that is never stale.
//!
//! ```sql
//! CREATE MATERIALIZED VIEW hourly WITH (refresh = 'continuous', refresh_every = '1 hour') AS
//!     SELECT time_bucket('1 hour', ts) AS hour, device, avg(cpu), max(mem) FROM metrics GROUP BY ALL;
//! ```
//!
//! # What is kept
//!
//! A table of the rollup's own (the *store*, `__rdb_rollup_…`) holds, for
//! each partition of the source, the groups of that partition alone, with
//! what each aggregate needs to be put together with another partition's: a
//! sum and a count for an average. A group that spans partitions has a row
//! in the store for each. For `count(DISTINCT x)` it holds a row for each
//! value of `x` in the group as well ([`Distinct`]).
//!
//! # What is read
//!
//! A reader's reference to the view becomes a derived table ([`Rollup::read`]):
//! the stored rows of the partitions nothing was written to since they were
//! aggregated, beside the others' rows aggregated then and there from the
//! source, grouped again. Whether a partition was written to is told by its
//! table's mark (`Table::unchanged_mark`), which any write clears; the marks
//! the stored rows stand for are kept in memory ([`Stored`]), so after a
//! restart everything is read from the source until it is refreshed.
//!
//! The marks are looked at when the statement is planned, so the stored part
//! of an answer is as of then, never as of earlier.
//!
//! # What outlives the source
//!
//! When the retention job drops a partition, its groups are kept: the rows
//! are marked `kept`, and are part of every answer from then on.

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::analytics::{self, TimeUnit};
use crate::core::rql::declared_partitions::{self as dp, Kind, Parent, Refusal};
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::views::quote_ident;
use rclite::Arc;
use std::collections::HashMap;

/// What every store's name begins with.
pub const STORE: &str = "__rdb_rollup_";

fn refusal(code: &'static str, message: impl Into<String>) -> Refusal {
    (code, message.into())
}

fn unsupported(what: impl std::fmt::Display) -> Refusal {
    refusal("0A000", format!("a continuous materialized view cannot have {what}"))
}

/// A continuous rollup, as it is kept beside its view's definition.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Rollup {
    /// How often at most it is refreshed; `None`: at every pass of the job.
    pub every: Option<String>,
    pub store: String,
    /// The table it reads, what the query calls it, and its time column.
    pub source: String,
    pub alias: String,
    pub time: String,
    /// `date`, `timestamp` or `timestamptz`, or the unit of a time column
    /// that counts.
    pub kind: String,
    pub filter: Option<String>,
    /// The grouping expressions, `k0`, `k1`, … in the store.
    pub keys: Vec<String>,
    /// What is kept of the aggregates, `p0`, `p1`, … in the store.
    pub partials: Vec<String>,
    /// The view's columns over those: an expression and a name each.
    pub items: Vec<(String, String)>,
    pub having: Option<String>,
    /// The arguments of the DISTINCT aggregates, `d0`, `d1`, … in the store.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub distinct: Vec<Distinct>,
    /// The types of `partials`, when there is one of `distinct`: a row for
    /// one of its values has no partials, and says NULLs of what type.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub types: Vec<String>,
}

/// What a DISTINCT aggregate reads. Two partitions may have the same value,
/// so their counts are no use: the store keeps the values themselves, one row
/// for each in each group of a partition.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Distinct {
    pub value: String,
    pub filter: Option<String>,
    pub ty: String,
}

/// A stretch of time, an open end `None`.
pub type Stretch = (Option<i64>, Option<i64>);

impl Rollup {
    pub fn encode(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn decode(stored: &str) -> Option<Rollup> {
        serde_json::from_str(stored).ok()
    }

    fn kind(&self) -> Kind {
        match self.kind.as_str() {
            "date" => Kind::Date,
            "timestamp" => Kind::Timestamp,
            _ => Kind::TimestampTz,
        }
    }

    fn unit(&self) -> Option<TimeUnit> {
        TimeUnit::read(&self.kind).ok()
    }

    /// The columns of the store after `part` and `kept`, in order.
    pub fn kept_columns(&self) -> Vec<String> {
        (0..self.keys.len()).map(|i| format!("k{i}")).chain((0..self.partials.len()).map(|i| format!("p{i}")))
            .chain((0..self.distinct.len()).map(|i| format!("d{i}")))
            .collect()
    }

    /// The query of the store's rows over `relation`, the rows of `within`.
    pub fn partial(&self, relation: &str, within: Stretch) -> String {
        if self.distinct.is_empty() {
            return self.grouped(relation, within);
        }
        let null = |ty: &str| format!("CAST(NULL AS {ty})");
        let keys = || (0..self.keys.len()).map(|i| format!("k{i}"));
        let mut arms = Vec::with_capacity(self.distinct.len() + 1);
        // The groups with their partials. (A group without one value that
        // counts has no other row.)
        if self.has_groups() {
            let mut items: Vec<String> = keys().chain((0..self.partials.len()).map(|i| format!("p{i}"))).collect();
            items.extend(self.distinct.iter().enumerate().map(|(i, d)| format!("{} AS d{i}", null(&d.ty))));
            arms.push(format!("SELECT {} FROM ({}) AS __d", items.join(", "), self.grouped(relation, within)));
        }
        for (n, d) in self.distinct.iter().enumerate() {
            let mut inner: Vec<String> = self.keys.iter().enumerate().map(|(i, k)| format!("{k} AS k{i}")).collect();
            inner.push(format!("{} AS d{n}", d.value));
            let more: Vec<String> = d.filter.iter().cloned().chain([format!("({}) IS NOT NULL", d.value)]).collect();
            let mut items: Vec<String> = keys().collect();
            items.extend(self.types.iter().enumerate().map(|(i, ty)| format!("{} AS p{i}", null(ty))));
            items.extend(self.distinct.iter().enumerate().map(|(i, d)| if i == n { format!("d{i}") } else { format!("{} AS d{i}", null(&d.ty)) }));
            arms.push(format!("SELECT {} FROM ({}) AS __d", items.join(", "), self.over(relation, within, &inner, inner.len(), &more)));
        }
        arms.join(" UNION ALL ")
    }

    /// Whether the store has more of a group than DISTINCT values.
    pub fn has_groups(&self) -> bool {
        !(self.keys.is_empty() && self.partials.is_empty())
    }

    /// The groups with their partials.
    pub fn grouped(&self, relation: &str, within: Stretch) -> String {
        let mut items: Vec<String> = self.keys.iter().enumerate().map(|(i, k)| format!("{k} AS k{i}")).collect();
        items.extend(self.partials.iter().enumerate().map(|(i, p)| format!("{p} AS p{i}")));
        self.over(relation, within, &items, self.keys.len(), &[])
    }

    /// A query whose columns are the values of the DISTINCT aggregates, for
    /// their types.
    pub fn distinct_asks(&self) -> String {
        let items: Vec<String> = self.distinct.iter().enumerate().map(|(i, d)| format!("{} AS d{i}", d.value)).collect();
        format!("SELECT {} FROM {} AS {}", items.join(", "), quote_ident(&self.source), quote_ident(&self.alias))
    }

    /// `items` of the rows of `within` that the filter and `more` take,
    /// grouped by the first `grouped` of them.
    fn over(&self, relation: &str, within: Stretch, items: &[String], grouped: usize, more: &[String]) -> String {
        let mut tests: Vec<String> = self.filter.iter().chain(more).map(|f| format!("({f})")).collect();
        let at = |op: &str, v: i64| {
            let end = analytics::bound_text(self.kind(), self.unit(), v);
            // (A number is written bare, a negative one in brackets.)
            let end = if self.unit().is_some() { format!("({end})") } else { format!("'{end}'") };
            format!("{}.{} {op} {end}", quote_ident(&self.alias), quote_ident(&self.time))
        };
        tests.extend(within.0.map(|v| at(">=", v)));
        tests.extend(within.1.map(|v| at("<", v)));
        let filter = if tests.is_empty() { String::new() } else { format!(" WHERE {}", tests.join(" AND ")) };
        let keys: Vec<String> = (1..=grouped).map(|i| i.to_string()).collect();
        let group = if keys.is_empty() { String::new() } else { format!(" GROUP BY {}", keys.join(", ")) };
        format!("SELECT {} FROM {} AS {}{filter}{group}", items.join(", "), quote_ident(relation), quote_ident(&self.alias))
    }

    /// The query a reference to the view stands for: the stored rows of the
    /// partitions that begin in `stored`, and the source's of `live`.
    pub fn read(&self, stored: &[(i64, i64)], live: &[Stretch]) -> String {
        let mut which = vec!["kept".to_string()];
        which.extend(stored.iter().map(|(from, to)| format!("part >= {from} AND part < {to}")));
        let mut rows =
            vec![format!("SELECT {} FROM {} WHERE {}", self.kept_columns().join(", "), quote_ident(&self.store), which.join(" OR "))];
        rows.extend(live.iter().map(|within| self.partial(&self.source, *within)));
        let items: Vec<String> = self.items.iter().map(|(e, name)| format!("{e} AS {}", quote_ident(name))).collect();
        let keys: Vec<String> = (0..self.keys.len()).map(|i| format!("k{i}")).collect();
        let group = if keys.is_empty() { String::new() } else { format!(" GROUP BY {}", keys.join(", ")) };
        let having = self.having.as_ref().map(|h| format!(" HAVING {h}")).unwrap_or_default();
        format!("SELECT {} FROM ({}) AS __r{group}{having}", items.join(", "), rows.join(" UNION ALL "))
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// The partition a store's rows were made of, and how it was marked then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stored {
    pub from: i64,
    pub to: i64,
    pub mark: u64,
}

/// What this process knows its rollups' stores to hold: by the store, then
/// by the partition's name.
pub type Known = dashmap::DashMap<String, HashMap<String, Stored>>;

/// Whether `stored` is still what partition `name` holds.
pub fn holds(database: &Database, name: &str, stored: &Stored) -> bool {
    match database.relation(name) {
        Some(crate::core::database::relation::Relation::Plain(table)) => table.unchanged_mark() == stored.mark,
        _ => false,
    }
}

/// The time partitions of `parent` with their stretches; `None` when it has
/// one that is not a stretch between two instants.
pub fn partitions_of(parent: &Parent) -> Option<Vec<(String, i64, i64)>> {
    let mut out = Vec::with_capacity(parent.partitions.len());
    for p in &parent.partitions {
        let (from, to) = parent.stretch(p)?;
        if from == i64::MIN || to == i64::MAX {
            return None;
        }
        out.push((p.name.clone(), from, to));
    }
    out.sort_by_key(|p| p.1);
    Some(out)
}

/// The stretches a reader takes from the store and from the source, for
/// `partitions` in order, each with whether its stored rows are good.
fn split(partitions: &[(i64, i64, bool)]) -> (Vec<(i64, i64)>, Vec<Stretch>) {
    let mut stored: Vec<(i64, i64)> = Vec::new();
    let mut live: Vec<Stretch> = Vec::new();
    // The last partition's was live: the next live one goes on from it,
    // over whatever gap is between them.
    let mut open = false;
    for &(from, to, good) in partitions {
        if good {
            match stored.last_mut() {
                // Only with nothing between: a store may still have rows of
                // a partition that is gone.
                Some(last) if !open && last.1 == from => last.1 = to,
                _ => stored.push((from, to)),
            }
        } else {
            match live.last_mut() {
                Some(last) if open => last.1 = Some(to),
                _ => live.push((Some(from), Some(to))),
            }
        }
        open = !good;
    }
    (stored, live)
}

/// The query that answers the view for `tx` now.
pub async fn reading(database: &Arc<Database>, rollup: &Rollup, tx: Option<TxId>) -> Result<String, Refusal> {
    let Some(schema) = database.schema_view(&rollup.source) else {
        return Err(refusal("42P01", format!("relation \"{}\" does not exist", rollup.source)));
    };
    let kinds: Vec<(String, Option<Kind>)> = schema.schema().fields.iter().map(|f| (f.name.clone(), Kind::of(f))).collect();
    drop(schema);
    // The store's rows were made in UTC. A day of the session's zone is not
    // a day of UTC: the source is read then, and what the store alone has
    // cannot be cut another way.
    let zone = crate::core::session_zone::current();
    if !zone.is_utc() && goes_by_the_zone(rollup, &kinds, zone) {
        let kept = format!("SELECT part FROM {} WHERE kept LIMIT 1", quote_ident(&rollup.store));
        let kept = crate::core::rql::statement_snapshot::apart(dp::rows(database, &kept, tx)).await.map_err(|e| refusal("XX000", e))?;
        if !kept.is_empty() {
            return Err(refusal(
                "0A000",
                "this continuous materialized view groups its rows by the session's time zone, and the rows it keeps of dropped \
                 partitions are grouped in UTC: SET TIME ZONE 'UTC' to read it",
            ));
        }
        return Ok(rollup.read(&[], &[(None, None)]));
    }
    let kind_of = |key: &str| kinds.iter().find(|(n, _)| n.eq_ignore_ascii_case(key)).and_then(|(_, k)| *k);
    // A snapshot of some time ago is not what the marks tell of.
    let pinned = tx.is_some_and(|tx| database.transactions.has_pinned_snapshot(database.row_locks.txn_of(tx)));
    let parent = dp::load(database, &rollup.source, kind_of, tx).await.map_err(|e| refusal("XX000", e))?;
    let partitions = parent.as_ref().and_then(partitions_of);
    let Some(partitions) = partitions.filter(|_| !pinned) else {
        return Ok(rollup.read(&[], &[(None, None)]));
    };
    let known = database.views.rollups.get(&rollup.store);
    // The stretches with a partition that is gone: the store's rows of one
    // are those of all its partitions, so not of those left alone.
    let there: std::collections::HashSet<&str> = partitions.iter().map(|p| p.0.as_str()).collect();
    let less: Vec<i64> = known
        .as_ref()
        .map(|k| k.iter().filter(|(name, _)| !there.contains(name.as_str())).map(|(_, s)| s.from).collect())
        .unwrap_or_default();
    let states: Vec<(i64, i64, bool)> = partitions
        .iter()
        .map(|(name, from, to)| {
            let stored = known.as_ref().and_then(|k| k.get(name)).filter(|s| (s.from, s.to) == (*from, *to));
            (*from, *to, !less.contains(from) && stored.is_some_and(|s| holds(database, name, s)))
        })
        .collect();
    drop(known);
    // A stretch is stored when each of its partitions (a `partition_by`
    // bucket's) is.
    let mut states: Vec<(i64, i64, bool)> = states;
    states.sort_by_key(|s| (s.0, s.1));
    states.dedup_by(|later, kept| {
        let same = (later.0, later.1) == (kept.0, kept.1);
        if same {
            kept.2 &= later.2;
        }
        same
    });
    let (stored, live) = split(&states);
    Ok(rollup.read(&stored, &live))
}

/// Whether a row of the store would be another one if it was made in `zone`
/// and not in UTC. Said of anything not known to be the same.
fn goes_by_the_zone(rollup: &Rollup, kinds: &[(String, Option<Kind>)], zone: crate::core::session_zone::SessionZone) -> bool {
    // Whether an hour begins at the same instants in both: asked of every
    // half year, as zones have changed.
    let hours = std::cell::LazyCell::new(move || {
        let half = 365 * analytics::DAY / 2;
        (0..160).all(|n| zone.east_at(n * half) % 3600 == 0)
    });
    let texts = rollup.keys.iter().chain(&rollup.partials).chain(&rollup.filter);
    let distinct = rollup.distinct.iter().flat_map(|d| std::iter::once(&d.value).chain(&d.filter));
    texts.chain(distinct).any(|text| !same_in_every_zone(text, kinds, &|| *hours))
}

/// Whether a literal, in its quotes, names its zone.
fn names_a_zone(literal: &str) -> bool {
    let text = literal.trim_matches('\'').trim();
    text.ends_with(['Z', 'z']) && text.len() > 10 || text.get(10..).is_some_and(|rest| rest.contains(['+', '-']))
}

/// Whether `text`, an expression over columns of `kinds`, has the same value
/// in every session: each instant in it is taken as it is, compared with a
/// literal that names its zone, or put into a bucket no zone moves. `hours`:
/// the session's hours are UTC's.
fn same_in_every_zone(text: &str, kinds: &[(String, Option<Kind>)], hours: &dyn Fn() -> bool) -> bool {
    let (toks, spans) = lock_set::tokens_spanned(text);
    let is = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let quoted = |i: usize| (toks.get(i) == Some(&Tok::Other)).then(|| &text[spans[i].clone()]).filter(|t| t.starts_with('\''));
    let zoned = |i: usize| quoted(i).is_some_and(names_a_zone);
    // The group a position is in: where it opens.
    let opens = |at: usize| {
        let mut depth = 0usize;
        (0..at).rev().find(|&i| match toks[i] {
            Tok::Punct(')') => {
                depth += 1;
                false
            }
            Tok::Punct('(') if depth == 0 => true,
            Tok::Punct('(') => {
                depth -= 1;
                false
            }
            _ => false,
        })
    };
    let kind_of = |i: usize| match toks.get(i)? {
        Tok::Word { text, .. } if !punct(i + 1, '(') && !punct(i + 1, '.') => {
            kinds.iter().find(|(name, _)| name.eq_ignore_ascii_case(text)).and_then(|(_, kind)| *kind)
        }
        _ => None,
    };
    let dates = (0..toks.len()).any(|i| kind_of(i) == Some(Kind::Date));
    // Of an instant `AT TIME ZONE '…'` makes a wall clock's time, which stays
    // what it is; of a wall clock's time, or the second one, an instant again.
    let one_zone = (0..toks.len()).filter(|&i| is(i, "ZONE")).count() == 1
        && !(0..toks.len()).any(|i| matches!(kind_of(i), Some(Kind::Date | Kind::Timestamp)));
    // The instant at `from..to`, and what is made of it.
    let taken_as_it_is = |mut from: usize, mut to: usize| loop {
        if from == 0 && to == toks.len() {
            return true;
        }
        // On the clock of a zone it names.
        if is(to, "AT") && is(to + 1, "TIME") && is(to + 2, "ZONE") {
            return quoted(to + 3).is_some();
        }
        // IS NULL, IS NOT NULL.
        if is(to, "IS") && (is(to + 1, "NULL") || is(to + 1, "NOT") && is(to + 2, "NULL")) {
            return true;
        }
        if from >= 2 && is(from - 1, "FROM") && is(from - 2, "EPOCH") {
            return true;
        }
        let compared = (to..to + 2).take_while(|&i| punct(i, '<') || punct(i, '>') || punct(i, '=')).count();
        if compared > 0 {
            let at = to + compared;
            return zoned(at + is(at, "TIMESTAMPTZ") as usize);
        }
        let begins = from > 0 && (punct(from - 1, '(') || punct(from - 1, ','));
        if !(begins && (punct(to, ')') || punct(to, ','))) {
            return false;
        }
        let Some(open) = opens(from) else { return false };
        let close = lock_set::past_parens(&toks, open);
        match open.checked_sub(1).and_then(|i| toks.get(i)) {
            // Brackets round it alone.
            None | Some(Tok::Punct(_)) if from == open + 1 && to + 1 == close => (from, to) = (open, close),
            Some(Tok::Word { text: name, quoted: false }) => {
                let named = |names: &[&str]| names.iter().any(|n| n.eq_ignore_ascii_case(name));
                let same = if named(&["count"]) {
                    return true;
                } else if named(&["time_bucket"]) {
                    // (A third argument is an origin, in the session's zone.)
                    to + 1 == close
                } else if named(&["date_trunc"]) {
                    let unit = quoted(open + 1).map(|u| u.trim_matches('\'').to_ascii_lowercase()).unwrap_or_default();
                    from == open + 3
                        && to + 1 == close
                        && (matches!(unit.as_str(), "minute" | "second" | "milliseconds" | "microseconds") || unit == "hour" && hours())
                } else {
                    named(&["min", "max", "any_value", "arg_min", "arg_max", "min_by", "max_by", "first", "last"])
                };
                if !same {
                    return false;
                }
                (from, to) = (open - 1, close);
            }
            _ => return false,
        }
    };
    (0..toks.len()).all(|i| {
        let Tok::Word { text: word, quoted: false } = &toks[i] else {
            // (A quoted name is a column's, looked at below.)
            return kind_of(i) != Some(Kind::TimestampTz) || taken_as_it_is(if i >= 2 && punct(i - 1, '.') { i - 2 } else { i }, i + 1);
        };
        if kind_of(i) == Some(Kind::TimestampTz) {
            return taken_as_it_is(if i >= 2 && punct(i - 1, '.') { i - 2 } else { i }, i + 1);
        }
        let named = |names: &[&str]| names.iter().any(|n| n.eq_ignore_ascii_case(word));
        if named(&["to_timestamp"]) && punct(i + 1, '(') {
            // Of seconds: an instant. Of a text: read in the session's zone.
            let close = lock_set::past_parens(&toks, i + 1);
            let comma = (i + 2..close).any(|c| punct(c, ',') && opens(c) == Some(i + 1));
            return !comma && taken_as_it_is(i, close);
        }
        if named(&["timestamptz"]) {
            return zoned(i + 1) || i >= 3 && punct(i - 1, ':') && punct(i - 2, ':') && zoned(i - 3);
        }
        if named(&["zone"]) {
            return one_zone && i >= 2 && is(i - 1, "TIME") && is(i - 2, "AT") && quoted(i + 1).is_some();
        }
        // (A date becomes an instant in the last two.)
        !(named(&["timetz", "make_timestamptz"]) || dates && named(&["date_trunc", "date_bin"]))
    })
}

// ---------------------------------------------------------------------------
// Making one
// ---------------------------------------------------------------------------

/// The settings of `WITH (…)` after a materialized view's name: `None` when
/// it is an ordinary one, and otherwise how often it is refreshed.
pub fn settings(group: &str) -> Result<Option<Option<String>>, Refusal> {
    let mut continuous = false;
    let mut every = None;
    for (name, value) in analytics::pairs(group)? {
        let value = value.as_deref().ok_or_else(|| refusal("22023", format!("parameter \"{name}\" needs a value")))?;
        match name.as_str() {
            "refresh" if value.eq_ignore_ascii_case("continuous") => continuous = true,
            "refresh" if value.eq_ignore_ascii_case("manual") => {}
            "refresh" => {
                return Err(refusal("22023", format!("invalid value for \"refresh\": \"{value}\" (continuous or manual)")));
            }
            "refresh_every" => {
                analytics::age("refresh_every", value)?;
                every = Some(value.trim().to_string());
            }
            other => return Err(refusal("22023", format!("unrecognized parameter \"{other}\""))),
        }
    }
    if every.is_some() && !continuous {
        return Err(refusal("22023", "\"refresh_every\" needs refresh = 'continuous'"));
    }
    Ok(continuous.then_some(every))
}

/// A token as the query's parts are compared: a name in the case it is read
/// in, anything else as it is written; a column's qualifier left out.
struct Word {
    norm: String,
    name: bool,
    from: usize,
    to: usize,
}

/// An aggregate call in the query.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Call {
    name: String,
    /// Each value once: `count(DISTINCT x)`.
    distinct: bool,
    args: Vec<String>,
    filter: Option<String>,
    /// The call as it is written.
    text: String,
}

/// A query read far enough to ask the engine for its types ([`Draft::asks`]);
/// [`Draft::finish`] then makes the rollup.
#[derive(Debug)]
pub struct Draft {
    pub source: String,
    alias: String,
    filter: Option<String>,
    keys: Vec<String>,
    calls: Vec<Call>,
    /// The select list and HAVING over `k<n>` and the calls' marks.
    items: Vec<String>,
    having: Option<String>,
}

/// Where call `n` goes in an item.
fn mark(n: usize) -> String {
    format!("\u{1}{n}\u{1}")
}

/// The aggregates that can be put together from each partition's.
const TAKEN: &[&str] = &[
    "count", "sum", "avg", "min", "max", "bool_and", "every", "bool_or", "count_if", "arg_min", "arg_max", "min_by", "max_by",
    "first", "last", "any_value", "bit_and", "bit_or", "bit_xor",
];

/// Those that answer the same when they read each value once.
const ONCE: &[&str] = &["min", "max", "bool_and", "every", "bool_or", "any_value", "bit_and", "bit_or"];

/// Those that cannot, or not yet.
const REFUSED: &[&str] = &[
    "median", "mode", "percentile_cont", "percentile_disc", "quantile", "quantile_cont", "quantile_disc",
    "approx_count_distinct", "stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop", "string_agg", "array_agg",
    "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "corr", "covar_pop",
    "covar_samp", "regr_slope", "regr_intercept", "regr_r2", "regr_count", "regr_avgx", "regr_avgy", "regr_sxx", "regr_syy",
    "regr_sxy", "grouping", "xmlagg", "range_agg",
];

/// What has another value at another time: a stored row would keep the one
/// it was made with.
const CHANGING: &[&str] = &[
    "now", "current_timestamp", "current_date", "current_time", "localtimestamp", "localtime", "clock_timestamp",
    "statement_timestamp", "transaction_timestamp", "timeofday", "random", "gen_random_uuid", "uuidv4", "uuidv7", "nextval",
    "currval", "lastval", "current_user", "session_user", "current_role", "current_setting", "txid_current", "pg_backend_pid",
];

struct Reader<'a> {
    sql: &'a str,
    words: Vec<Word>,
    columns: &'a [String],
    keys: Vec<(String, Vec<String>)>,
    calls: Vec<Call>,
}

impl Reader<'_> {
    fn text(&self, from: usize, to: usize) -> &str {
        if from >= to { "" } else { &self.sql[self.words[from].from..self.words[to - 1].to] }
    }

    fn is(&self, at: usize, norm: &str) -> bool {
        self.words.get(at).is_some_and(|w| w.norm == norm)
    }

    /// Past the group that opens at `open`.
    fn close(&self, open: usize, end: usize) -> usize {
        let mut depth = 0usize;
        for i in open..end {
            match self.words[i].norm.as_str() {
                "(" | "[" => depth += 1,
                ")" | "]" => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return i + 1;
                    }
                }
                _ => {}
            }
        }
        end
    }

    /// The pieces of `from..to` between commas outside any brackets.
    fn pieces(&self, from: usize, to: usize) -> Vec<(usize, usize)> {
        let mut out = Vec::new();
        let (mut at, mut start) = (from, from);
        while at < to {
            match self.words[at].norm.as_str() {
                "(" | "[" => at = self.close(at, to),
                "," => {
                    out.push((start, at));
                    at += 1;
                    start = at;
                }
                _ => at += 1,
            }
        }
        out.push((start, to));
        out
    }

    /// Whether the last word of the select-list item `from..to` is the name
    /// it goes by, written without an AS (`tn % 3 t`).
    fn bare_alias(&self, from: usize, to: usize) -> bool {
        // Words that end an expression or a type, and those PostgreSQL takes
        // for a name after an AS alone.
        const NO_NAME: &[&str] = &[
            "end", "null", "true", "false", "unknown", "isnull", "notnull", "precision", "varying", "zone", "year", "month", "day", "hour",
            "minute", "second", "over", "filter", "within", "without", "with", "char", "character", "collate", "array", "as", "to", "on",
        ];
        let last = &self.words[to - 1];
        let quoted = self.sql[..last.to].ends_with('"');
        to >= from + 2 && last.name && (quoted || !NO_NAME.contains(&last.norm.as_str())) && self.ends_an_operand(from, to - 2)
    }

    /// Whether an operand of the item that begins at `from` ends with word
    /// `at`: a name after it is no operand.
    fn ends_an_operand(&self, from: usize, at: usize) -> bool {
        let w = &self.words[at];
        if !w.name {
            // A literal, or the end of brackets.
            return !matches!(w.norm.as_bytes(), [b] if b.is_ascii_punctuation() && !matches!(b, b')' | b']'));
        }
        if self.sql[..w.to].ends_with('"') {
            return true;
        }
        let word = w.norm.as_str();
        if ["is", "isnull", "notnull", "collate", "operator", "similar", "overlaps"].contains(&word)
            || crate::core::rql::views::columns::BEFORE_AN_OPERAND.iter().any(|b| b.eq_ignore_ascii_case(word))
        {
            // (`timestamp with time zone`, a type, is whole.)
            return word == "zone" && at >= from + 2 && ["with", "without"].iter().any(|b| self.is(at - 2, b));
        }
        // A name after an operand is an operator's (`a div b`), but for the
        // words an operand ends with.
        matches!(word, "end" | "null" | "true" | "false" | "unknown" | "precision" | "varying") || at == from || !self.ends_an_operand(from, at - 1)
    }

    fn norms(&self, from: usize, to: usize) -> Vec<String> {
        self.words[from..to].iter().map(|w| w.norm.clone()).collect()
    }

    /// The aggregate call that begins at `at`, and where it ends.
    fn call(&self, at: usize, end: usize) -> Result<Option<(Call, usize)>, Refusal> {
        let word = &self.words[at];
        if !word.name || !self.is(at + 1, "(") || at + 1 >= end {
            return Ok(None);
        }
        let name = word.norm.as_str();
        if REFUSED.contains(&name) {
            return Err(unsupported(format!(
                "{name}(): it cannot be put together from partitions; count, sum, avg, min, max, any_value, bool_and, bool_or, bit_and, bit_or, bit_xor, arg_min, arg_max, first and last can"
            )));
        }
        if !TAKEN.contains(&name) {
            return Ok(None);
        }
        let mut past = self.close(at + 1, end);
        let mut inside = (at + 2, past.saturating_sub(1));
        let mut distinct = false;
        if self.is(inside.0, "distinct") {
            distinct = matches!(name, "count" | "sum" | "avg");
            if !distinct && !ONCE.contains(&name) {
                return Err(unsupported(format!("{name}(DISTINCT …): it cannot be put together from partitions")));
            }
            inside.0 += 1;
        }
        for i in inside.0..inside.1 {
            let nested = self.words[i].name && self.is(i + 1, "(") && (TAKEN.contains(&self.words[i].norm.as_str()) || REFUSED.contains(&self.words[i].norm.as_str()));
            if nested {
                return Err(refusal("42803", "aggregate function calls cannot be nested"));
            }
            if self.words[i].norm == "order" && self.is(i + 1, "by") {
                return Err(unsupported(format!("ORDER BY in {name}()")));
            }
        }
        let args: Vec<String> = match inside {
            (a, b) if a >= b => Vec::new(),
            (a, b) => self.pieces(a, b).into_iter().map(|(x, y)| self.text(x, y).to_string()).collect(),
        };
        let wanted = match name {
            "arg_min" | "arg_max" | "min_by" | "max_by" | "first" | "last" => 2,
            _ => 1,
        };
        if args.len() != wanted {
            return Err(refusal("42883", format!("function {name} of {} arguments does not exist", args.len())));
        }
        if distinct && args[0] == "*" {
            return Err(refusal("42601", "syntax error at or near \"*\""));
        }
        let mut filter = None;
        if self.is(past, "filter") && self.is(past + 1, "(") && self.is(past + 2, "where") && past + 3 < end {
            let close = self.close(past + 1, end);
            filter = Some(self.text(past + 3, close - 1).to_string());
            past = close;
        }
        if self.is(past, "over") || self.is(past, "within") {
            return Err(unsupported("a window function"));
        }
        Ok(Some((Call { name: name.to_string(), distinct, args, filter, text: self.text(at, past).to_string() }, past)))
    }

    fn aggregates(&self, from: usize, to: usize) -> Result<bool, Refusal> {
        for i in from..to {
            if self.call(i, to)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `from..to` over the store's columns: each grouping expression `k<n>`,
    /// each aggregate its mark.
    fn over(&mut self, from: usize, to: usize) -> Result<String, Refusal> {
        let mut out = String::new();
        let mut at = from;
        let mut copied = self.words.get(from).map_or(0, |w| w.from);
        while at < to {
            let start = self.words[at].from;
            // A type's name after `::` or AS is not a column's.
            let typed = at > from && (self.is(at - 1, ":") || self.is(at - 1, "as"));
            let key = (!typed).then(|| self.key_at(at, from, to)).flatten();
            let (text, past) = if let Some((n, past)) = key {
                (format!("k{n}"), past)
            } else if let Some((call, past)) = self.call(at, to)? {
                let n = self.calls.iter().position(|c| *c == call).unwrap_or_else(|| {
                    self.calls.push(call);
                    self.calls.len() - 1
                });
                (mark(n), past)
            } else {
                let w = &self.words[at];
                if w.name && !typed && !self.is(at + 1, "(") && self.columns.iter().any(|c| c.eq_ignore_ascii_case(&w.norm)) {
                    return Err(refusal(
                        "42803",
                        format!("column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function", w.norm),
                    ));
                }
                at += 1;
                continue;
            };
            out.push_str(&self.sql[copied..start]);
            out.push_str(&text);
            copied = self.words[past - 1].to;
            at = past;
        }
        if to > from {
            out.push_str(&self.sql[copied..self.words[to - 1].to]);
        }
        Ok(out)
    }

    /// The grouping expression at `at`, and where it ends.
    fn key_at(&self, at: usize, from: usize, to: usize) -> Option<(usize, usize)> {
        let fits = |key: &[String]| {
            let past = at + key.len();
            if past > to || !self.words[at..past].iter().zip(key).all(|(w, k)| w.norm == *k) {
                return None;
            }
            // A name that is the whole of the key is not a function's.
            if key.len() == 1 && self.is(past, "(") && past < to {
                return None;
            }
            // One thing (a name, a call) goes anywhere; more only where
            // nothing beside it could bind tighter.
            let one = key.len() == 1 || key.get(1).is_some_and(|k| k == "(") && self.words[at].name && self.close(at + 1, past) == past;
            // Arithmetic is also whole beside a comparison or a keyword.
            const LOOSE: &[&str] = &["<", ">", "=", "and", "or", "not", "is", "in", "between", "like", "ilike", "!"];
            const AROUND: &[&str] = &["<", ">", "=", "and", "or", "not", "case", "when", "then", "else", "end", "is", "in", "between"];
            let sums = !key.iter().any(|k| LOOSE.contains(&k.as_str()));
            let beside = |i: usize| AROUND.iter().any(|w| self.is(i, w));
            // The `>` of `->` is not a comparison.
            let arrow = at >= from + 2 && self.is(at - 1, ">") && self.words[at - 2].to == self.words[at - 1].from && !self.is(at - 2, "<");
            let before = at == from || self.is(at - 1, "(") || self.is(at - 1, ",") || sums && beside(at - 1) && !arrow;
            let after = past == to || self.is(past, ")") || self.is(past, ",") || sums && beside(past);
            let alone = before && after;
            (one || alone).then_some(past)
        };
        self.keys.iter().enumerate().filter_map(|(n, (_, key))| fits(key).map(|past| (n, past))).max_by_key(|(_, past)| *past)
    }
}

/// Reads a rollup's query over a source with `columns`.
pub fn draft(sql: &str, columns_of: impl Fn(&str) -> Option<Vec<String>>) -> Result<Draft, Refusal> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let (toks, spans) = lock_set::tokens_spanned(sql);
    if !toks.first().is_some_and(|t| lock_set::is_kw(t, "SELECT")) {
        return Err(unsupported("a query that is not one SELECT over one table"));
    }
    // The clauses, by their first words outside any brackets.
    let mut depth = 0usize;
    let mut clauses: Vec<(&str, usize)> = Vec::new();
    for (i, t) in toks.iter().enumerate() {
        let is = |w: &str| lock_set::is_kw(t, w);
        match t {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            _ => {}
        }
        if i > 0 && is("SELECT") {
            return Err(unsupported("a subquery, a UNION or a WITH"));
        }
        if let Some(word) = CHANGING.iter().find(|w| is(w)) {
            return Err(unsupported(format!("{word}: the rows kept would go by the moment they were made")));
        }
        if matches!(t, Tok::Punct('$')) {
            return Err(unsupported("a parameter"));
        }
        if depth > 0 {
            continue;
        }
        let from = is("FROM") && !(i > 0 && lock_set::is_kw(&toks[i - 1], "DISTINCT"));
        for word in ["WHERE", "GROUP", "HAVING"] {
            if is(word) {
                clauses.push((word, i));
            }
        }
        if from {
            clauses.push(("FROM", i));
        }
        for word in ["ORDER", "LIMIT", "OFFSET", "FETCH", "QUALIFY", "WINDOW", "UNION", "INTERSECT", "EXCEPT"] {
            if is(word) {
                return Err(unsupported(format!("{word}: say it in the queries that read the view")));
            }
        }
    }
    let order: Vec<&str> = clauses.iter().map(|(w, _)| *w).collect();
    let expected: Vec<&str> = ["FROM", "WHERE", "GROUP", "HAVING"].into_iter().filter(|w| order.contains(w)).collect();
    if order != expected || order.first() != Some(&"FROM") {
        return Err(unsupported("a query that is not SELECT … FROM one table [WHERE …] [GROUP BY …] [HAVING …]"));
    }
    let clause = |word: &str| -> Option<(usize, usize)> {
        let at = clauses.iter().position(|(w, _)| *w == word)?;
        Some((clauses[at].1 + 1, clauses.get(at + 1).map_or(toks.len(), |(_, i)| *i)))
    };
    // The one table.
    let (from, from_end) = clause("FROM").unwrap_or((0, 0));
    let one = || unsupported("a join: it reads one table, partitioned by time");
    let (source, _, past) = lock_set::relation_span_at(&toks[..from_end], from).ok_or_else(one)?;
    let columns = columns_of(&source).ok_or_else(|| refusal("42P01", format!("relation \"{source}\" does not exist")))?;
    let named = past + toks.get(past).is_some_and(|t| lock_set::is_kw(t, "AS")) as usize;
    let alias = match toks.get(named).filter(|_| named < from_end) {
        Some(Tok::Word { text, quoted }) => Some(if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() }),
        Some(_) => return Err(one()),
        None => None,
    };
    if past + (alias.is_some() as usize) + (named - past) != from_end {
        return Err(one());
    }
    let alias = alias.unwrap_or_else(|| source.clone());

    // The tokens, columns without their qualifier.
    let mut words: Vec<Word> = Vec::with_capacity(toks.len());
    let mut place = vec![0usize; toks.len() + 1];
    let mut i = 0;
    while i < toks.len() {
        place[i] = words.len();
        let norm = |t: &Tok<'_>, at: usize| match t {
            Tok::Word { text, quoted: true } => lock_set::word_text(text, true),
            Tok::Word { text, .. } => text.to_ascii_lowercase(),
            _ => sql[spans[at].clone()].to_string(),
        };
        let qualifier = matches!(&toks[i], Tok::Word { .. })
            && toks.get(i + 1) == Some(&Tok::Punct('.'))
            && matches!(toks.get(i + 2), Some(Tok::Word { .. }))
            && norm(&toks[i], i).eq_ignore_ascii_case(&alias);
        let at = if qualifier { i + 2 } else { i };
        for hidden in place.iter_mut().take(at + 1).skip(i) {
            *hidden = words.len();
        }
        words.push(Word { norm: norm(&toks[at], at), name: matches!(&toks[at], Tok::Word { .. }), from: spans[i].start, to: spans[at].end });
        i = at + 1;
    }
    place[toks.len()] = words.len();
    let mut r = Reader { sql, words, columns: &columns, keys: Vec::new(), calls: Vec::new() };
    let range = |word: &str| clause(word).map(|(a, b)| (place[a], place[b]));

    // The select list, without its aliases.
    let list_end = place[clauses[0].1];
    let said = |word: &str| toks.get(1).is_some_and(|t| lock_set::is_kw(t, word));
    let distinct = said("DISTINCT");
    if distinct && r.is(2, "on") {
        return Err(unsupported("SELECT DISTINCT ON"));
    }
    let mut items: Vec<(usize, usize, Option<String>)> = Vec::new();
    for (a, b) in r.pieces(1 + (distinct || said("ALL")) as usize, list_end) {
        if a >= b || r.words[b - 1].norm == "*" {
            return Err(refusal("42803", "a continuous materialized view needs each column named, and grouped by or aggregated"));
        }
        let last = &r.words[b - 1];
        let said = b - a >= 3 && last.name && r.is(b - 2, "as");
        let bare = b - a >= 2
            && last.name
            && !said
            && (r.is(b - 2, ")") && last.norm != "end"
                || b - a == 2 && r.words[a].name && r.columns.iter().any(|c| c.eq_ignore_ascii_case(&r.words[a].norm))
                || r.bare_alias(a, b));
        let name = (said || bare).then(|| last.norm.clone());
        items.push((a, b - if said { 2 } else { bare as usize }, name));
    }
    // What it is grouped by. Distinct rows are the groups of the whole list.
    if distinct && (range("GROUP").is_some() || range("HAVING").is_some()) {
        return Err(unsupported("SELECT DISTINCT with a GROUP BY or a HAVING"));
    }
    let mut keys: Vec<(usize, usize)> = Vec::new();
    if distinct {
        for &(x, y, _) in &items {
            if r.aggregates(x, y)? {
                return Err(unsupported("SELECT DISTINCT with an aggregate"));
            }
            // A constant is the same in every row.
            if (x..y).any(|i| r.words[i].name && r.columns.iter().any(|c| c.eq_ignore_ascii_case(&r.words[i].norm))) {
                keys.push((x, y));
            }
        }
    }
    if let Some((mut a, b)) = range("GROUP") {
        if !r.is(a, "by") {
            return Err(refusal("42601", "syntax error at or near \"GROUP\""));
        }
        a += 1;
        if b == a + 1 && r.is(a, "all") {
            for &(x, y, _) in &items {
                // A constant is the same in every group.
                let reads = (x..y).any(|i| r.words[i].name && r.columns.iter().any(|c| c.eq_ignore_ascii_case(&r.words[i].norm)));
                if reads && !r.aggregates(x, y)? {
                    keys.push((x, y));
                }
            }
        } else {
            for (x, y) in r.pieces(a, b) {
                if x >= y {
                    return Err(refusal("42601", "syntax error in GROUP BY"));
                }
                let word = &r.words[x];
                if ["rollup", "cube", "grouping"].contains(&word.norm.as_str()) && y > x + 1 {
                    return Err(unsupported("grouping sets"));
                }
                let mut key = (x, y);
                if y == x + 1 {
                    let alias = || items.iter().find(|(.., name)| name.as_deref() == Some(word.norm.as_str()));
                    if let Ok(n) = word.norm.parse::<usize>() {
                        let item = n.checked_sub(1).and_then(|n| items.get(n));
                        let &(p, q, _) = item.ok_or_else(|| refusal("42P10", format!("GROUP BY position {n} is not in select list")))?;
                        key = (p, q);
                    } else if word.name
                        && !r.columns.iter().any(|c| c.eq_ignore_ascii_case(&word.norm))
                        && let Some(&(p, q, _)) = alias()
                    {
                        key = (p, q);
                    }
                }
                if r.aggregates(key.0, key.1)? {
                    return Err(refusal("42803", "aggregate functions are not allowed in GROUP BY"));
                }
                keys.push(key);
            }
        }
    }
    for (a, b) in keys {
        let norms = r.norms(a, b);
        if !r.keys.iter().any(|(_, k)| *k == norms) {
            let text = r.text(a, b).to_string();
            r.keys.push((text, norms));
        }
    }
    let filter = range("WHERE").map(|(a, b)| r.text(a, b).to_string());
    if let Some((a, b)) = range("WHERE")
        && r.aggregates(a, b)?
    {
        return Err(refusal("42803", "aggregate functions are not allowed in WHERE"));
    }
    let mut written = Vec::with_capacity(items.len());
    for (a, b, _) in &items {
        written.push(r.over(*a, *b)?);
    }
    let having = match range("HAVING") {
        Some((a, b)) => Some(r.over(a, b)?),
        None => None,
    };
    if r.calls.is_empty() && r.keys.is_empty() {
        return Err(unsupported("no GROUP BY and no aggregate: it is for what is computed over the rows"));
    }
    let (keys, calls) = (r.keys.into_iter().map(|(text, _)| text).collect(), r.calls);
    Ok(Draft { source, alias, filter, keys, calls, items: written, having })
}

impl Draft {
    /// A query whose columns are the aggregates, for their types; `None`
    /// when there is none.
    pub fn asks(&self) -> Option<String> {
        let calls: Vec<String> = self.calls.iter().enumerate().map(|(i, c)| format!("{} AS a{i}", counted(&c.text))).collect();
        (!calls.is_empty()).then(|| {
            format!("SELECT {} FROM {} AS {}", calls.join(", "), quote_ident(&self.source), quote_ident(&self.alias))
        })
    }

    /// The rollup, its aggregates of the SQL types `types`, its columns
    /// named `names`.
    pub fn finish(self, types: &[String], names: &[String], every: Option<String>, store: String, time: &str, kind: Kind, unit: Option<TimeUnit>) -> Result<Rollup, Refusal> {
        let mut partials: Vec<String> = Vec::new();
        let mut finals: Vec<String> = Vec::with_capacity(self.calls.len());
        let mut distinct: Vec<Distinct> = Vec::new();
        for (call, ty) in self.calls.iter().zip(types) {
            if call.distinct {
                let x = call.args.first().map_or("*", String::as_str);
                let value = match (call.name.as_str(), ty.as_str()) {
                    ("avg", "double precision") => format!("({x})::double precision"),
                    ("avg", other) if other != "numeric" => return Err(unsupported(format!("avg() of {other}"))),
                    _ => x.to_string(),
                };
                // (Its type is asked for when the rollup is there.)
                let read = Distinct { value, filter: call.filter.clone(), ty: String::new() };
                let n = distinct.iter().position(|d| *d == read).unwrap_or_else(|| {
                    distinct.push(read);
                    distinct.len() - 1
                });
                finals.push(match call.name.as_str() {
                    "count" => format!("count(DISTINCT d{n})"),
                    "sum" => format!("sum(DISTINCT d{n})::{ty}"),
                    _ => format!("(sum(DISTINCT d{n})::{ty} / nullif(count(DISTINCT d{n})::{ty}, 0))"),
                });
                continue;
            }
            let mut part = |text: String| {
                partials.iter().position(|p| *p == text).unwrap_or_else(|| {
                    partials.push(text);
                    partials.len() - 1
                })
            };
            let only = |more: Option<String>| {
                let tests: Vec<String> = call.filter.iter().cloned().chain(more).map(|t| format!("({t})")).collect();
                if tests.is_empty() { String::new() } else { format!(" FILTER (WHERE {})", tests.join(" AND ")) }
            };
            let x = call.args.first().map_or("*", String::as_str);
            finals.push(match call.name.as_str() {
                "count" => format!("coalesce(sum(p{}), 0)::bigint", part(format!("count({x}){}", only(None)))),
                "count_if" => format!("coalesce(sum(p{}), 0)::bigint", part(format!("count(*){}", only(Some(x.to_string()))))),
                "sum" => format!("sum(p{})::{ty}", part(format!("sum({x}){}", only(None)))),
                "avg" => {
                    let rows = part(format!("count({x}){}", only(None)));
                    match ty.as_str() {
                        "numeric" => format!("(sum(p{})::numeric / nullif(sum(p{rows})::numeric, 0))", part(format!("sum({x}){}", only(None)))),
                        "double precision" => format!(
                            "(sum(p{}) / nullif(sum(p{rows}), 0)::double precision)",
                            part(format!("sum(({x})::double precision){}", only(None)))
                        ),
                        other => return Err(unsupported(format!("avg() of {other}"))),
                    }
                }
                "min" | "max" | "bool_and" | "bool_or" | "any_value" | "bit_and" | "bit_or" | "bit_xor" => format!("{}(p{})", call.name, part(format!("{}({x}){}", call.name, only(None)))),
                "every" => format!("bool_and(p{})", part(format!("bool_and({x}){}", only(None)))),
                pick => {
                    let by = call.args.get(1).map_or("", String::as_str);
                    let (f, end) = if ["arg_min", "min_by", "first"].contains(&pick) { ("arg_min", "min") } else { ("arg_max", "max") };
                    let value = part(format!("{f}({x}, {by}){}", only(None)));
                    // The instant of the value picked: rows without a value
                    // are not picked from.
                    let at = part(format!("{end}({by}){}", only(Some(format!("({x}) IS NOT NULL")))));
                    format!("{f}(p{value}, p{at})")
                }
            });
        }
        let filled = |text: &String| {
            let mut out = text.clone();
            for (n, f) in finals.iter().enumerate() {
                out = out.replace(&mark(n), f);
            }
            out
        };
        Ok(Rollup {
            every,
            store,
            source: self.source.clone(),
            alias: self.alias.clone(),
            time: time.to_string(),
            kind: match (unit, kind) {
                (Some(unit), _) => unit.word(),
                (None, Kind::Date) => "date",
                (None, Kind::Timestamp) => "timestamp",
                (None, _) => "timestamptz",
            }
            .to_string(),
            filter: self.filter.clone(),
            keys: self.keys.clone(),
            partials,
            items: self.items.iter().map(filled).zip(names.iter().cloned()).collect(),
            having: self.having.as_ref().map(filled),
            distinct,
            types: Vec::new(),
        })
    }
}

/// Marks the directory of a rollup with DISTINCT values, before its view's
/// row is written: a build that does not know them would keep a partition's
/// rows without them when the retention drops it.
pub fn fence(database: &Database, rollup: &Rollup) -> Result<(), String> {
    if rollup.distinct.is_empty() {
        return Ok(());
    }
    database.require_on_disk(crate::core::database::incompat::ROLLUP_DISTINCT_V1).map_err(|e| e.to_string())
}

/// `sql` with each `count_if(x)` as `count(*) FILTER (WHERE (x))`, which is
/// what the rollup keeps of it: only the columnar engine has the function,
/// and a view was refused where that engine does not answer (in a
/// serializable block, with it switched off, before the first columnar
/// table of a restore). A filter the call has holds as well, and an item of
/// the select list that is the call alone keeps its name.
pub fn counted(sql: &str) -> String {
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let is = |at: usize, word: &str| toks.get(at).is_some_and(|t| lock_set::is_kw(t, word));
    let punct = |at: usize, c: char| toks.get(at) == Some(&Tok::Punct(c));
    // Past the bracket that opens at `open`; `None` when it never closes.
    let past = |open: usize| {
        let mut depth = 0usize;
        for (at, tok) in toks.iter().enumerate().skip(open) {
            match tok {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return Some(at + 1);
                    }
                }
                _ => {}
            }
        }
        None
    };
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0usize;
    let (mut depth, mut listed) = (0usize, true);
    let mut at = 0usize;
    while at < toks.len() {
        match toks[at] {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ if depth == 0 && is(at, "FROM") => listed = false,
            _ => {}
        }
        let call = is(at, "COUNT_IF") && punct(at + 1, '(') && !punct(at + 2, ')') && !is(at + 2, "DISTINCT");
        let Some(mut end) = call.then(|| past(at + 1)).flatten() else {
            at += 1;
            continue;
        };
        let mut tests = format!("({})", &sql[spans[at + 2].start..spans[end - 2].end]);
        if is(end, "FILTER")
            && punct(end + 1, '(')
            && is(end + 2, "WHERE")
            && let Some(close) = past(end + 1)
            && close > end + 4
        {
            tests = format!("({}) AND {tests}", &sql[spans[end + 3].start..spans[close - 2].end]);
            end = close;
        }
        out.push_str(&sql[copied..spans[at].start]);
        out.push_str(&format!("count(*) FILTER (WHERE {tests})"));
        let alone = at > 0 && (is(at - 1, "SELECT") || punct(at - 1, ',')) && (punct(end, ',') || is(end, "FROM"));
        if listed && depth == 0 && alone {
            out.push_str(" AS count_if");
        }
        copied = spans[end - 1].end;
        at = end;
    }
    out.push_str(&sql[copied..]);
    out
}

/// The SQL type a store's column of `ty` is declared with.
pub fn sql_type(ty: &crate::core::db_type::DbType) -> Option<&'static str> {
    use crate::core::db_type::DbType as T;
    Some(match ty {
        T::I8 | T::I16 | T::U8 => "smallint",
        T::I32 | T::U16 => "integer",
        T::I64 | T::U32 => "bigint",
        T::F32 => "real",
        T::F64 => "double precision",
        T::DECIMAL => "numeric",
        T::BOOL => "boolean",
        T::CHAR | T::STRING => "text",
        T::DATE => "date",
        T::TIMESTAMP => "timestamp",
        T::DATETIME => "timestamptz",
        T::TIME => "time",
        T::UUID => "uuid",
        T::INTERVAL => "interval",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str) -> Result<Draft, Refusal> {
        draft(sql, |t| (t == "m").then(|| ["ts", "k", "v", "date"].map(String::from).to_vec()))
    }

    #[test]
    fn a_query_becomes_keys_and_partials() {
        let d = read("SELECT time_bucket('1 hour', ts) AS h, k, avg(v) a, max(x.v) - min(v), 1 FROM m x WHERE v > 0 GROUP BY ALL HAVING count(*) > 1").unwrap();
        assert_eq!(d.keys, ["time_bucket('1 hour', ts)", "k"]);
        assert_eq!(d.items, ["k0", "k1", "\u{1}0\u{1}", "\u{1}1\u{1} - \u{1}2\u{1}", "1"]);
        assert_eq!(d.having.as_deref(), Some("\u{1}3\u{1} > 1"));
        let names: Vec<String> = ["h", "k", "a", "d", "o"].map(String::from).to_vec();
        let types: Vec<String> = ["numeric", "integer", "integer", "bigint"].map(String::from).to_vec();
        let r = d.finish(&types, &names, None, "__rdb_rollup_x".into(), "ts", Kind::TimestampTz, None).unwrap();
        assert_eq!(r.partials, ["count(v)", "sum(v)", "max(x.v)", "min(v)", "count(*)"]);
        assert_eq!(Rollup::decode(&r.encode()), Some(r.clone()));
        assert_eq!(
            r.read(&[(5, 9)], &[(Some(0), None)]),
            "SELECT k0 AS \"h\", k1 AS \"k\", (sum(p1)::numeric / nullif(sum(p0)::numeric, 0)) AS \"a\", max(p2) - min(p3) AS \"d\", \
             1 AS \"o\" FROM (SELECT k0, k1, p0, p1, p2, p3, p4 FROM \"__rdb_rollup_x\" WHERE kept OR part >= 5 AND part < 9 \
             UNION ALL SELECT time_bucket('1 hour', ts) AS k0, k AS k1, count(v) AS p0, sum(v) AS p1, max(x.v) AS p2, \
             min(v) AS p3, count(*) AS p4 FROM \"m\" AS \"x\" WHERE (v > 0) AND \"x\".\"ts\" >= '1970-01-01 00:00:00+00' \
             GROUP BY 1, 2) AS __r GROUP BY k0, k1 HAVING coalesce(sum(p4), 0)::bigint > 1"
        );
    }

    /// A value may be in two partitions: the values are kept, one row each,
    /// and not how many there are.
    #[test]
    fn distinct_values_are_kept_one_by_one() {
        let sql = "SELECT k, count(DISTINCT v) AS n, avg(DISTINCT v) AS a, count(DISTINCT v) FILTER (WHERE v > 1) AS f, sum(v) AS s, max(DISTINCT v) AS m FROM m GROUP BY k";
        let d = read(sql).unwrap();
        let names = ["k", "n", "a", "f", "s", "m"].map(String::from).to_vec();
        let types = ["bigint", "numeric", "bigint", "bigint", "integer"].map(String::from).to_vec();
        let mut r = d.finish(&types, &names, None, "__rdb_rollup_x".into(), "ts", Kind::TimestampTz, None).unwrap();
        assert_eq!(r.partials, ["sum(v)", "max(v)"]);
        assert_eq!(r.kept_columns(), ["k0", "p0", "p1", "d0", "d1"]);
        assert_eq!(r.distinct_asks(), "SELECT v AS d0, v AS d1 FROM \"m\" AS \"m\"");
        for d in &mut r.distinct {
            d.ty = "integer".into();
        }
        r.types = ["bigint", "integer"].map(String::from).to_vec();
        assert_eq!(Rollup::decode(&r.encode()), Some(r.clone()));
        assert_eq!(
            r.partial("m", (None, None)),
            "SELECT k0, p0, p1, CAST(NULL AS integer) AS d0, CAST(NULL AS integer) AS d1 \
             FROM (SELECT k AS k0, sum(v) AS p0, max(v) AS p1 FROM \"m\" AS \"m\" GROUP BY 1) AS __d \
             UNION ALL SELECT k0, CAST(NULL AS bigint) AS p0, CAST(NULL AS integer) AS p1, d0, CAST(NULL AS integer) AS d1 \
             FROM (SELECT k AS k0, v AS d0 FROM \"m\" AS \"m\" WHERE ((v) IS NOT NULL) GROUP BY 1, 2) AS __d \
             UNION ALL SELECT k0, CAST(NULL AS bigint) AS p0, CAST(NULL AS integer) AS p1, CAST(NULL AS integer) AS d0, d1 \
             FROM (SELECT k AS k0, v AS d1 FROM \"m\" AS \"m\" WHERE (v > 1) AND ((v) IS NOT NULL) GROUP BY 1, 2) AS __d"
        );
        let items: Vec<&str> = r.items.iter().map(|(e, _)| e.as_str()).collect();
        assert_eq!(
            items,
            [
                "k0",
                "count(DISTINCT d0)",
                "(sum(DISTINCT d0)::numeric / nullif(count(DISTINCT d0)::numeric, 0))",
                "count(DISTINCT d1)",
                "sum(p0)::bigint",
                "max(p1)"
            ]
        );
        // One of them alone has no groups to keep.
        let d = read("SELECT count(DISTINCT v) AS n FROM m").unwrap();
        let r = d.finish(&["bigint".into()], &["n".into()], None, "__rdb_rollup_x".into(), "ts", Kind::TimestampTz, None).unwrap();
        assert_eq!(r.partial("m", (None, None)), "SELECT d0 FROM (SELECT v AS d0 FROM \"m\" AS \"m\" WHERE ((v) IS NOT NULL) GROUP BY 1) AS __d");
        // What an older build wrote, and reads, is as it was.
        assert!(!read("SELECT k, bit_xor(v) AS b FROM m GROUP BY k")
            .unwrap()
            .finish(&["integer".into()], &["k".into(), "b".into()], None, "x".into(), "ts", Kind::TimestampTz, None)
            .unwrap()
            .encode()
            .contains("distinct"));
    }

    #[test]
    fn distinct_rows_are_the_groups_of_the_list() {
        let d = read("SELECT DISTINCT k, v + 1 AS w, 'x' AS c FROM m WHERE v > 0").unwrap();
        assert_eq!(d.keys, ["k", "v + 1"]);
        assert_eq!(d.items, ["k0", "k1", "'x'"]);
        assert_eq!(d.asks(), None);
        assert_eq!(read("SELECT ALL k, count(*) FROM m GROUP BY k").unwrap().items[0], "k0");
    }

    /// `v % 3 t` is `v % 3 AS t`: the name was taken for a part of the key.
    #[test]
    fn a_name_without_an_as_is_no_part_of_its_item() {
        for item in [
            "v % 3", "v + 1", "(v % 3)::bigint", "ts::date", "date_trunc('day', ts)::date", "(ts AT TIME ZONE 'UTC')::date", "k || 'a'",
            "CASE WHEN v > 1 THEN 1 ELSE 0 END", "v::double precision", "ts::timestamp with time zone", "x.v", "v IS NULL", "v IS NOT NULL",
            "ARRAY[v]", "ts AT TIME ZONE 'UTC'", "v::numeric(10, 2)",
        ] {
            for (name, by) in [("t", "1"), ("t", "t"), ("\"T x\"", "1"), ("naïve", "1")] {
                let d = read(&format!("SELECT {item} {name}, count(*) c FROM m x GROUP BY {by}")).unwrap_or_else(|e| panic!("{item} {name}: {e:?}"));
                assert_eq!(d.keys, [item], "{item} {name}");
                assert_eq!(d.items, ["k0", "\u{1}0\u{1}"], "{item} {name}");
            }
            let d = read(&format!("SELECT {item} t, count(*) c FROM m x GROUP BY {item}")).unwrap();
            assert_eq!((d.keys.as_slice(), d.items[0].as_str()), ([item.to_string()].as_slice(), "k0"));
        }
        let d = read("SELECT k, sum(v)+1 t, count(*)*2 u FROM m GROUP BY 1").unwrap();
        assert_eq!(d.items, ["k0", "\u{1}0\u{1}+1", "\u{1}1\u{1}*2"]);
        // These end in a word of their own.
        for item in [
            "CASE WHEN v > 1 THEN 1 END", "v::double precision", "v IS NULL", "k = 1 OR v = k", "ts::timestamp with time zone", "k IS DISTINCT FROM v",
            "v::character varying", "v BETWEEN 1 AND k", "NOT v", "ts::date", "v - k",
        ] {
            assert_eq!(read(&format!("SELECT {item}, count(*) FROM m GROUP BY 1")).unwrap().keys, [item], "{item}");
        }
    }

    #[test]
    fn a_time_column_that_counts_is_bounded_by_numbers() {
        let d = read("SELECT ts / 3600000 AS h, count(*) AS n FROM m GROUP BY 1").unwrap();
        let names = ["h", "n"].map(String::from).to_vec();
        let r = d.finish(&["bigint".into()], &names, None, "__rdb_rollup_x".into(), "ts", Kind::Int, Some(TimeUnit::Milliseconds)).unwrap();
        assert_eq!(r.kind, "milliseconds");
        assert!(r.partial("m", (Some(-5_000), Some(7_000))).contains("WHERE \"m\".\"ts\" >= (-5) AND \"m\".\"ts\" < (7) GROUP BY 1"));
    }

    #[test]
    fn count_if_is_asked_as_a_filtered_count() {
        assert_eq!(
            counted("SELECT k, count_if(v > 1), COUNT_IF(v IN (1, 2)) FILTER (WHERE k = 2 OR k = 3) AS n FROM m GROUP BY k HAVING count_if(v = 1) > 0"),
            "SELECT k, count(*) FILTER (WHERE (v > 1)) AS count_if, count(*) FILTER (WHERE (k = 2 OR k = 3) AND (v IN (1, 2))) AS n \
             FROM m GROUP BY k HAVING count(*) FILTER (WHERE (v = 1)) > 0"
        );
        let same = "SELECT count_if, 'count_if(v)', count_if() FROM m";
        assert_eq!(counted(same), same);
        let d = read("SELECT k, count_if(v > 1) FILTER (WHERE k > 2) AS n, sum(v) AS t FROM m GROUP BY k").unwrap();
        assert_eq!(d.asks().unwrap(), "SELECT count(*) FILTER (WHERE (k > 2) AND (v > 1)) AS a0, sum(v) AS a1 FROM \"m\" AS \"m\"");
    }

    #[test]
    fn a_key_is_found_only_where_it_is_one() {
        // `k + v` inside `k + v * 2` is not the key.
        assert_eq!(read("SELECT k + v * 2, count(*) FROM m GROUP BY k + v").unwrap_err().0, "42803");
        assert_eq!(read("SELECT CASE WHEN k + v > 3 THEN k + v END, count(*) FROM m GROUP BY k + v").unwrap().items[0], "CASE WHEN k0 > 3 THEN k0 END");
        assert_eq!(read("SELECT (k + v) * 2, count(*) FROM m GROUP BY k + v").unwrap().items[0], "(k0) * 2");
        assert_eq!(read("SELECT ts::date, count(*) FROM m GROUP BY ts").unwrap().items[0], "k0::date");
        assert_eq!(read("SELECT m.k, count(*) FROM m GROUP BY k").unwrap().items[0], "k0");
        assert_eq!(read("SELECT v, count(*) FROM m GROUP BY k").unwrap_err().0, "42803");
    }

    #[test]
    fn what_cannot_be_put_together_is_refused() {
        for sql in [
            "SELECT k, arg_min(DISTINCT v, ts) FROM m GROUP BY k",
            "SELECT k, bit_xor(DISTINCT v) FROM m GROUP BY k",
            "SELECT k, stddev(v) FROM m GROUP BY k",
            "SELECT DISTINCT ON (k) k, v FROM m",
            "SELECT DISTINCT count(*) FROM m",
            "SELECT DISTINCT k FROM m GROUP BY k, v",
            "SELECT k, median(v) FROM m GROUP BY k",
            "SELECT k, sum(v) FROM m WHERE ts > now() GROUP BY k",
            "SELECT k, sum(v) OVER () FROM m GROUP BY k",
            "SELECT k, sum(v) FROM m GROUP BY k ORDER BY k",
            "SELECT k, sum(v) FROM m, n GROUP BY k",
            "SELECT k, sum(v) FROM m JOIN m b ON true GROUP BY k",
            "SELECT k FROM m",
            "SELECT k, sum(v) FROM (SELECT * FROM m) m GROUP BY k",
            "SELECT k, sum(v) FROM m GROUP BY ROLLUP (k)",
        ] {
            assert!(matches!(read(sql).unwrap_err().0, "0A000" | "42803"), "{sql}");
        }
    }

    #[test]
    fn what_a_zone_moves_is_told_from_what_it_does_not() {
        let kinds: Vec<(String, Option<Kind>)> =
            [("ts", Kind::TimestampTz), ("w", Kind::Timestamp), ("d", Kind::Date), ("v", Kind::Int)].map(|(n, k)| (n.to_string(), Some(k))).to_vec();
        for same in [
            "ts", "x.ts", "v", "v + 1", "count(*)", "min(ts)", "count(ts)", "(max(ts))", "arg_min(v, ts)", "time_bucket('1 day', ts)",
            "time_bucket('1 hour', m.ts)", "date_trunc('minute', ts)", "extract(epoch FROM ts)", "ts IS NOT NULL",
            "ts >= '2026-01-01 00:00:00+00'", "v > 1 AND ts < TIMESTAMPTZ '2026-01-01T00:00:00Z'", "ts > '2026-01-01 00:00+02'::timestamptz",
            "(ts AT TIME ZONE 'UTC')::date", "date_trunc('month', ts AT TIME ZONE 'Europe/Sofia')", "time_bucket('7 days', d)",
            "d", "d >= '2026-01-01'", "date_trunc('day', w)", "w::date", "to_timestamp(v / 1000)", "time_bucket('1 day', to_timestamp(v))",
        ] {
            assert!(same_in_every_zone(same, &kinds, &|| false), "{same}");
        }
        for moved in [
            "date_trunc('day', ts)", "ts::date", "CAST(ts AS date)", "to_char(ts, 'HH24')", "extract(hour FROM ts)", "ts >= '2026-01-01'",
            "ts + interval '1 day'", "time_bucket('1 day', ts)::date", "time_bucket('1 day', ts, '2026-01-01')", "w::timestamptz",
            "date_trunc('month', d)", "(w AT TIME ZONE 'Europe/Athens')::date", "(ts AT TIME ZONE 'UTC' AT TIME ZONE 'Europe/Athens')::date",
            "CAST(v AS timestamp with time zone)", "date_trunc('hour', ts)", "to_timestamp(v)::date", "\"ts\"::date",
            "min(ts::date)", "coalesce(ts, '2026-01-01')", "w = ts",
        ] {
            assert!(!same_in_every_zone(moved, &kinds, &|| false), "{moved}");
        }
        assert!(same_in_every_zone("date_trunc('hour', ts)", &kinds, &|| true));
    }

    #[test]
    fn stretches_join_only_over_what_is_there() {
        let (stored, live) = split(&[(0, 5, true), (5, 9, true), (12, 15, true), (20, 22, false), (30, 31, false), (31, 40, true), (40, 41, false)]);
        assert_eq!(stored, [(0, 9), (12, 15), (31, 40)]);
        assert_eq!(live, [(Some(20), Some(31)), (Some(40), Some(41))]);
    }
}
