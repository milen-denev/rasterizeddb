//! A prepared `SELECT` parsed once and run many times.
//!
//! The engine reads statements as text. A prepared statement's values are
//! folded into the text (`pg_params::inline_params`) and the result is parsed
//! from scratch on every execution, although everything but the values is the
//! same each time. For a point lookup that parsing is most of the work.
//!
//! What can be kept is the parse, a `QueryRows`, with the `WHERE` clause turned
//! into a template the next execution's values are written into. It is never
//! *derived*, only *observed*. The first two executions run the ordinary text
//! path while it records what it did ([`Capture`]): which `QueryRows` the
//! executor built, from which table, under which column description, and that
//! it took the plain single-table branch exactly once, with nothing rewritten
//! around it.
//! - The first execution yields the template: each bound value's literal must
//!   occur exactly once in the recorded `WHERE` clause.
//! - The second, with different values, must reproduce it: its recorded
//!   `WHERE` clause must equal the template rendered with its values, and
//!   everything else it recorded must equal the first.
//!
//! Only then does a third execution skip the text path. A rewrite that treats
//! a value as more than an opaque literal (constant folding, `= NULL`, a
//! `LIMIT`) shows up as a mismatch and the statement stays on the text path for
//! good.
//!
//! Every reuse also requires each value to have the literal class it was
//! verified with (`literal_class`): an unsigned unquoted number, or a
//! single-quoted string with no quote or backslash inside. A `NULL` has no
//! class, and always takes the text path; so does a signed number, which the
//! text path rewrites (`k = -1` becomes `k = - 1`), so it would not pass
//! through unchanged as an admitted literal must.
//!
//! A partitioned table learns the same way (`docs/partitioning.md` §4.1, S15).
//! [`PreparedRows::table_name`] is its logical name, and only the parse is
//! cached: each execution renders its own values into the template and the
//! executor routes that rendered `WHERE` afresh, then reads which partitions
//! are materialized after the execution's snapshot. So a learned parse
//! never pins the partition its first execution read (I11). pgwire runs a
//! learned, non-locking parse inside `statement_snapshot::scope`, as the text
//! path runs a read-only statement.
//!
//! For the full-key point shape S16b also caches how the route is derived,
//! never a route: a [`RoutePlan`] says which parameter feeds each key column,
//! and each execution binds its own values through it ([`BoundKey`]) instead
//! of routing its rendered `WHERE` again.

use std::cell::RefCell;

use crate::core::db_type::DbType;
use crate::core::rql::lexer_query::QueryRows;

/// A parse to run in place of the statement text.
#[derive(Debug)]
pub struct PreparedRows {
    pub table_name: String,
    pub query_row: QueryRows,
    /// On a partitioned table whose learned `WHERE` pins every key column
    /// by equality to a parameter: this execution's key, from its own
    /// values through the statement's [`RoutePlan`] (S16b). `None` routes the
    /// rendered `WHERE` instead, as S15 does.
    pub key: Option<BoundKey>,
    /// On a plain table whose learned `WHERE` pins every column of a unique
    /// index by equality to a parameter: this execution's key, through the
    /// statement's [`IndexPlan`]. The scan finds its candidate rows by it
    /// rather than by reading the rendered `WHERE` for them; `None` reads
    /// the `WHERE`, as before.
    pub(crate) point: Option<crate::core::row::point_key::PointKey>,
    /// The shape epoch of the table instance the parse was learned on
    /// (`docs/persistent-indexes.md` §7 `shape_epoch`, Q7): re-checked by the
    /// executor after the table lock is granted. A table reshaped, or dropped
    /// and created again, since then answers [`STALE_PLAN`] before anything
    /// is read, and pgwire runs the statement's text in the same Execute.
    pub shape_epoch: u64,
}

/// The executor's answer to a learned parse whose table changed shape after
/// it was learned (see [`PreparedRows::shape_epoch`]). Never reaches a
/// client: pgwire runs the statement's text instead.
pub const STALE_PLAN: &str = "internal: the prepared plan's table changed shape";

/// How a learned statement on a partitioned table names its partition from
/// its own values (`docs/partitioning.md` §4.1, S16b): which parameter feeds
/// each key column, and that column's write order and declared type.
///
/// Learned only for the full-key point shape, every key column compared by
/// `=` with exactly one parameter as a top-level conjunct, and only after
/// pgwire checked that the key it binds routes exactly where `route_where`
/// routes the rendered `WHERE`, on both executions that verified the
/// template. Anything else (an `IN` list, part of the key, a range, an `OR`)
/// keeps S15's per-execution `route_where`. Only the derivation is cached:
/// every execution binds its own values ([`RoutePlan::bind`]), and the
/// executor reads which partition that is, and whether it is materialized,
/// after the execution's snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutePlan {
    /// The partitioned table it was learned on (`PartitionedTable::uid`). A
    /// table re-created under the name has another, and the executor routes
    /// the rendered `WHERE` instead.
    pub uid: u64,
    /// One per key level, leading column first.
    pub slots: smallvec::SmallVec<[RouteSlot; 3]>,
}

/// One key level of a [`RoutePlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteSlot {
    /// The parameter compared with the key column, by index (`$n` is `n - 1`).
    pub param: usize,
    pub write_order: u32,
    /// The key column's declared type.
    pub db_type: DbType,
}

/// One execution's key: per level, leading first, the key column's write
/// order and declared type (checked against the live key before use), and
/// the stored bytes this execution's value compares as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundKey {
    pub uid: u64,
    pub levels: KeyLevels,
}

impl RoutePlan {
    /// The plan for a statement whose parameters are compared with
    /// `columns` (by index, [`compared_columns`]' answer), on table `uid`
    /// keyed by `key` (each level's write order, declared type and column
    /// name, leading first): `Some` when every key column is compared with
    /// exactly one parameter. Whether those comparisons are top-level
    /// equalities is not read here; the caller checks the plan against
    /// `route_where` on observed executions before keeping it.
    pub fn derive(uid: u64, key: &[(u32, DbType, &str)], columns: &[String]) -> Option<Self> {
        crate::core::stack_limit::must();
        Some(Self { uid, slots: key_slots(key, columns)? })
    }

    /// This execution's key from its `literals` (as `pg_params::param_literal`
    /// wrote them). `None` when a value is not one [`key_value_bytes`] reads
    /// for certain; the execution then routes its rendered `WHERE`.
    pub fn bind(&self, literals: &[String]) -> Option<BoundKey> {
        Some(BoundKey { uid: self.uid, levels: bind_slots(&self.slots, literals)? })
    }
}

/// One execution's values for a key, per column in key order: the column's
/// write order, declared type, and the stored bytes the value compares as.
pub type KeyLevels = smallvec::SmallVec<[(u32, DbType, smallvec::SmallVec<[u8; 16]>); 3]>;

/// Which parameter feeds each column of `key` (write order, declared type,
/// name; in key order), given the column each parameter is compared with
/// (`columns`, [`compared_columns`]' answer): `Some` when every key column is
/// compared with exactly one parameter. Whether the comparisons are
/// top-level equalities is not read here: the caller checks the slots
/// against the text path on observed executions before keeping them.
fn key_slots(key: &[(u32, DbType, &str)], columns: &[String]) -> Option<smallvec::SmallVec<[RouteSlot; 3]>> {
    let mut slots = smallvec::SmallVec::new();
    for (write_order, db_type, name) in key {
        let mut params = columns.iter().enumerate().filter(|(_, c)| c.eq_ignore_ascii_case(name));
        let (param, _) = params.next()?;
        if params.next().is_some() {
            return None;
        }
        slots.push(RouteSlot { param, write_order: *write_order, db_type: db_type.clone() });
    }
    (!slots.is_empty()).then_some(slots)
}

/// `slots` bound to this execution's `literals`: `None` when a value is not
/// one [`key_value_bytes`] reads for certain.
fn bind_slots(slots: &[RouteSlot], literals: &[String]) -> Option<KeyLevels> {
    let mut levels = smallvec::SmallVec::new();
    for slot in slots {
        let value = key_value_bytes(literals.get(slot.param)?, &slot.db_type)?;
        levels.push((slot.write_order, slot.db_type.clone(), value));
    }
    Some(levels)
}

/// On a plain table, the full-key point shape's index derivation: which
/// parameter feeds each column of one of the table's unique indexes
/// (`Table::point_indexes`), so an execution finds its candidate rows by
/// looking its own key up rather than by reading its rendered `WHERE` for
/// them ([`PointKey`](crate::core::row::point_key::PointKey)).
///
/// Kept only after pgwire checked, on both executions that verified the
/// template, that the bound key's candidates are exactly the ones the text
/// path's candidates are for the rendered `WHERE`: that is what admits
/// only top-level equalities, as for [`RoutePlan`]. The candidates are a
/// superset the scan still filters by the whole `WHERE` row by row, so the
/// one thing a wrong plan could do is lose a row, which is what the check
/// compares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexPlan {
    /// The table it was learned on, by name. The scan uses a key only on a
    /// table of this name whose live columns have the key's write orders,
    /// names and types, so a key is never applied to columns it was not
    /// bound for.
    pub table: std::sync::Arc<str>,
    /// One per index column, in the index's key order.
    pub slots: smallvec::SmallVec<[RouteSlot; 3]>,
    /// Each slot's column name.
    pub names: smallvec::SmallVec<[std::sync::Arc<str>; 3]>,
    /// The statement's `WHERE` is these columns' equalities with their
    /// parameters and nothing else ([`WhereTemplate::pins_exactly`]); set by
    /// whoever holds the template.
    pub exact: bool,
}

impl IndexPlan {
    /// The plan for a statement whose parameters are compared with
    /// `columns`, on table `table` whose unique index has the key `key`
    /// (`Table::point_indexes`).
    pub fn derive(table: std::sync::Arc<str>, key: &[(u32, DbType, std::sync::Arc<str>)], columns: &[String]) -> Option<Self> {
        let named: Vec<(u32, DbType, &str)> = key.iter().map(|(w, t, n)| (*w, t.clone(), &**n)).collect();
        let slots = key_slots(&named, columns)?;
        Some(Self { table, slots, names: key.iter().map(|(_, _, n)| n.clone()).collect(), exact: false })
    }

    /// This execution's key for its rendered `where_clause`, or `None`
    /// (the scan reads the `WHERE`).
    pub(crate) fn bind(
        &self,
        literals: &[String],
        where_clause: std::sync::Arc<str>,
    ) -> Option<crate::core::row::point_key::PointKey> {
        Some(crate::core::row::point_key::PointKey {
            table: self.table.clone(),
            where_clause,
            levels: bind_slots(&self.slots, literals)?,
            names: self.names.clone(),
            exact: self.exact,
        })
    }
}

/// The stored bytes a key column of declared type `ty` holds when it equals
/// `literal`, as the scan reads `column = literal`: the tokenizer types the
/// number at the column's type (`parse_by_db_type`) and `coerce_literal`
/// keeps it there, and a plain string is its own bytes. Only the shapes
/// learning admits (`literal_class`) whose reading is certain: an unsigned
/// integer the column's type holds, or a single-quoted string with no quote
/// or backslash for a text column. Anything else (a fraction, an
/// out-of-range number, a sign, another type) is `None`, and the caller
/// routes the rendered `WHERE`, which reads it however the scan does.
pub fn key_value_bytes(literal: &str, ty: &DbType) -> Option<smallvec::SmallVec<[u8; 16]>> {
    use DbType::*;
    let b = literal.as_bytes();
    if *ty == STRING {
        let inner = b.strip_prefix(b"'")?.strip_suffix(b"'")?;
        // A trailing space is not certain: a `character(n)` key is stored,
        // and routed, without it (`type_modifier::TextTypmod`), which the
        // declared type alone does not say.
        if inner.iter().any(|c| *c == b'\'' || *c == b'\\') || inner.last() == Some(&b' ') {
            return None;
        }
        return Some(smallvec::SmallVec::from_slice(inner));
    }
    if b.is_empty() || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let v: u128 = literal.parse().ok()?;
    let out = match ty {
        I8 => i8::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        I16 => i16::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        I32 => i32::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        I64 => i64::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        I128 => i128::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        U8 => u8::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        U16 => u16::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        U32 => u32::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        U64 => u64::try_from(v).ok()?.to_le_bytes().as_slice().into(),
        U128 => v.to_le_bytes().as_slice().into(),
        _ => return None,
    };
    Some(out)
}

/// What the text path did for one statement, recorded while it ran.
#[derive(Default)]
pub struct Capture {
    /// Entries into the executor's `SELECT` arm. More than one means the
    /// statement ran others (a subquery, a union branch, a view), and its
    /// parse alone does not describe it.
    pub arm_entries: u32,
    /// Something rewrote the statement around the parse.
    pub invalid: bool,
    /// The plain single-table branch's parse, its table, and that table's
    /// shape epoch as the branch read it, under the statement's lock.
    pub plain: Option<(String, QueryRows, u64)>,
    /// The column description and scales the rows were sent with.
    pub description: Option<(Option<Vec<(String, DbType)>>, Option<Vec<u32>>)>,
}

tokio::task_local! {
    static CAPTURE: RefCell<Capture>;
}

/// Runs `fut` with a capture in scope, and returns what it recorded.
///
/// Not an `async fn`, and no `async` block inside: either stored `fut` twice,
/// once as what it captured and again where it was awaited. The `map` runs
/// inside the scope's poll, so the capture is still in scope when it is taken.
pub fn capturing<F: std::future::Future>(fut: F) -> impl std::future::Future<Output = (F::Output, Capture)> {
    use futures::FutureExt;
    CAPTURE.scope(
        RefCell::new(Capture::default()),
        fut.map(|out| (out, CAPTURE.with(|c| std::mem::take(&mut *c.borrow_mut())))),
    )
}

fn with(f: impl FnOnce(&mut Capture)) {
    let _ = CAPTURE.try_with(|c| f(&mut c.borrow_mut()));
}

/// The executor entered its `SELECT` arm.
pub fn note_select_entry() {
    with(|c| c.arm_entries += 1);
}

/// The statement was rewritten around its parse (a CTE, a view, a subquery).
pub fn note_rewritten() {
    with(|c| c.invalid = true);
}

/// The plain single-table branch is about to run this parse, on a table
/// whose shape epoch is `shape_epoch` (read under the statement's lock).
pub fn note_plain(table_name: &str, query_row: &QueryRows, shape_epoch: u64) {
    with(|c| {
        if c.plain.is_some() {
            c.invalid = true;
        } else {
            c.plain = Some((table_name.to_string(), query_row.clone(), shape_epoch));
        }
    });
}

/// The description the rows went out under.
pub fn note_description(fields: &Option<Vec<(String, DbType)>>, scales: &Option<Vec<u32>>) {
    with(|c| c.description = Some((fields.clone(), scales.clone())));
}

impl Capture {
    /// The plain parse, when it is the whole story of the statement.
    pub fn plain_only(self) -> Option<Learned> {
        if self.invalid || self.arm_entries != 1 {
            return None;
        }
        let (table, query_row, shape_epoch) = self.plain?;
        let (fields, scales) = self.description?;
        Some(Learned { table, query_row, fields, scales, shape_epoch })
    }
}

/// What one watched execution of the plain branch shows: its parse, its
/// table and that table's shape epoch, and the description its rows went out
/// under.
pub struct Learned {
    pub table: String,
    pub query_row: QueryRows,
    pub fields: Option<Vec<(String, DbType)>>,
    pub scales: Option<Vec<u32>>,
    pub shape_epoch: u64,
}

/// The shape of a literal a template may be reused with: `Some(0)` for an
/// unsigned unquoted number, `Some(1)` for a plain single-quoted string.
/// Anything else (`NULL`, a signed number, an escape string, a string holding
/// a quote or backslash, a keyword) is `None` and keeps its statement on the
/// text path.
///
/// Every admitted literal must pass through the text path's rewrites
/// unchanged, or the template that two executions verified no longer
/// describes what the text path would run. A sign does not: the text path
/// rewrites `k = -1` to `k = - 1`. So a signed number is never learned, and
/// a statement bound to one runs from its text.
pub fn literal_class(literal: &str) -> Option<u8> {
    let b = literal.as_bytes();
    if b.len() >= 2 && b[0] == b'\'' && b[b.len() - 1] == b'\'' {
        let inner = &b[1..b.len() - 1];
        return (!inner.iter().any(|c| *c == b'\'' || *c == b'\\')).then_some(1);
    }
    let mut seen_digit = false;
    let mut seen_dot = false;
    for c in b {
        match c {
            b'0'..=b'9' => seen_digit = true,
            b'.' if !seen_dot => seen_dot = true,
            _ => return None,
        }
    }
    seen_digit.then_some(0)
}

/// A plain `IN` list at `word` (the bytes of the keyword `IN`): `column IN
/// ($a, $b, …)`, a bare column, no `NOT` before it, and nothing in the
/// parentheses but placeholders and commas. Its opening and closing
/// parentheses and its column.
///
/// The text path writes such a list out as `(column = $a OR column = $b …)`,
/// one comparison per item, in the order written (`predicate_rewrite`): each
/// value lands in one place whatever it holds. A `NOT IN` is another
/// statement (a NULL in it makes the whole term false), and a list holding
/// anything but values (a column, an expression, a subquery) is read by what
/// it holds.
fn plain_in_list(sql: &str, word: std::ops::Range<usize>) -> Option<(usize, usize, String)> {
    let b = sql.as_bytes();
    let mut k = word.start;
    while k > 0 && b[k - 1].is_ascii_whitespace() {
        k -= 1;
    }
    let name_end = k;
    while k > 0 && (b[k - 1].is_ascii_alphanumeric() || b[k - 1] == b'_' || b[k - 1] == b'.') {
        k -= 1;
    }
    let name = &sql[k..name_end];
    let column = name.rsplit('.').next().unwrap_or(name);
    if column.is_empty() || column.as_bytes()[0].is_ascii_digit() || column.eq_ignore_ascii_case("NOT") {
        return None;
    }
    let mut f = word.end;
    while f < b.len() && b[f].is_ascii_whitespace() {
        f += 1;
    }
    if b.get(f) != Some(&b'(') {
        return None;
    }
    let open = f;
    f += 1;
    loop {
        while f < b.len() && b[f].is_ascii_whitespace() {
            f += 1;
        }
        if b.get(f) != Some(&b'$') {
            return None;
        }
        f += 1;
        let digits = f;
        while f < b.len() && b[f].is_ascii_digit() {
            f += 1;
        }
        if f == digits {
            return None;
        }
        while f < b.len() && b[f].is_ascii_whitespace() {
            f += 1;
        }
        match b.get(f) {
            Some(b',') => f += 1,
            Some(b')') => return Some((open, f, column.to_string())),
            _ => return None,
        }
    }
}

/// A plain `BETWEEN` at `word` (the bytes of the keyword): `column BETWEEN
/// $a AND $b`, a bare column, no `NOT` before it, both bounds placeholders.
/// From the first placeholder's `$` to the end of the second, and the column.
///
/// The text path writes it out as `column >= $a AND column <= $b`, each bound
/// in one place whatever it holds. `NOT BETWEEN` is a disjunction, and a
/// bound that is an expression is read by what it holds.
fn plain_between(sql: &str, word: std::ops::Range<usize>) -> Option<(usize, usize, String)> {
    let b = sql.as_bytes();
    let mut k = word.start;
    while k > 0 && b[k - 1].is_ascii_whitespace() {
        k -= 1;
    }
    let name_end = k;
    while k > 0 && (b[k - 1].is_ascii_alphanumeric() || b[k - 1] == b'_' || b[k - 1] == b'.') {
        k -= 1;
    }
    let name = &sql[k..name_end];
    let column = name.rsplit('.').next().unwrap_or(name);
    if column.is_empty() || column.as_bytes()[0].is_ascii_digit() || column.eq_ignore_ascii_case("NOT") {
        return None;
    }
    let placeholder = |mut f: usize| -> Option<(usize, usize)> {
        while f < b.len() && b[f].is_ascii_whitespace() {
            f += 1;
        }
        if b.get(f) != Some(&b'$') {
            return None;
        }
        let start = f;
        f += 1;
        let digits = f;
        while f < b.len() && b[f].is_ascii_digit() {
            f += 1;
        }
        (f > digits).then_some((start, f))
    };
    let (first, mut f) = placeholder(word.end)?;
    while f < b.len() && b[f].is_ascii_whitespace() {
        f += 1;
    }
    if !sql.get(f..f + 3).is_some_and(|w| w.eq_ignore_ascii_case("AND")) || b.get(f + 3).is_some_and(|c| !c.is_ascii_whitespace()) {
        return None;
    }
    let (_, end) = placeholder(f + 3)?;
    // Nothing may go on combining with the upper bound.
    let mut after = end;
    while after < b.len() && b[after].is_ascii_whitespace() {
        after += 1;
    }
    if after < b.len() && !(b[after].is_ascii_alphabetic() || matches!(b[after], b')' | b';')) {
        return None;
    }
    Some((first.saturating_sub(1), end, column.to_string()))
}

/// The plain `IN` lists of `sql` ([`plain_in_list`]) and its plain
/// `BETWEEN`s ([`plain_between`]), each as the span its placeholders stand in
/// and its column; or `None` when it holds an `IN` or a `BETWEEN` that is not
/// one.
fn plain_in_lists(sql: &str) -> Option<Vec<(usize, usize, String)>> {
    let b = sql.as_bytes();
    let mut lists = Vec::new();
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' => {
                let q = b[i];
                i += 1;
                while i < b.len() && b[i] != q {
                    i += 1;
                }
                i += 1;
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                if sql[start..i].eq_ignore_ascii_case("IN") {
                    lists.push(plain_in_list(sql, start..i)?);
                } else if sql[start..i].eq_ignore_ascii_case("BETWEEN") {
                    lists.push(plain_between(sql, start..i)?);
                }
            }
            _ => i += 1,
        }
    }
    Some(lists)
}

/// Per placeholder of `sql` (parameter number - 1), whether it is an item of
/// a plain `IN` list. Empty when the statement has no such list.
pub fn listed_params(sql: &str) -> Vec<bool> {
    let b = sql.as_bytes();
    let mut listed: Vec<bool> = Vec::new();
    for (open, close, _) in plain_in_lists(sql).unwrap_or_default() {
        let mut i = open;
        while i < close {
            if b[i] == b'$' {
                let mut j = i + 1;
                while j < close && b[j].is_ascii_digit() {
                    j += 1;
                }
                if let Ok(n) = sql[i + 1..j].parse::<usize>()
                    && n > 0
                    && n <= 64
                {
                    if listed.len() < n {
                        listed.resize(n, false);
                    }
                    listed[n - 1] = true;
                }
                i = j;
            } else {
                i += 1;
            }
        }
    }
    listed
}

/// The column each placeholder is compared with, when every placeholder in
/// `sql` stands as `column <op> $n` with `op` one of `= <> != < <= > >=`, or
/// as an item of a plain `IN` list ([`plain_in_list`]), each placeholder
/// occurs once, and nothing in the statement rewrites a value by what it
/// holds (`LIKE` turns `'ab%'` into a prefix test and `'ab'` into an
/// equality, `BETWEEN` expands). Indexed by parameter number - 1.
///
/// Deliberately narrow. Two executions verifying a template cannot rule out a
/// rewrite that only some values trigger; this leaves no rewrite to trigger.
pub fn compared_columns(sql: &str) -> Option<Vec<String>> {
    let b = sql.as_bytes();
    // A statement with no placeholders is the same text every time, so no
    // value can steer a rewrite and the rules below that exist for values do
    // not apply; the clock and function rules still do.
    let has_params = {
        let mut i = 0usize;
        let mut found = false;
        while i < b.len() {
            match b[i] {
                b'\'' | b'"' => {
                    let q = b[i];
                    i += 1;
                    while i < b.len() && b[i] != q {
                        i += 1;
                    }
                }
                b'$' if b.get(i + 1).is_some_and(|d| d.is_ascii_digit()) => {
                    found = true;
                    break;
                }
                _ => {}
            }
            i += 1;
        }
        found
    };
    // At any depth, outside quotes: a `LIKE` inside parentheses rewrites by
    // value as much as one outside.
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' => {
                let q = b[i];
                i += 1;
                while i < b.len() && b[i] != q {
                    i += 1;
                }
                i += 1;
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                let word = &sql[start..i];
                if has_params
                    && ["LIKE", "ILIKE", "SIMILAR", "ANY", "ALL", "ESCAPE", "SOME"]
                        .iter()
                        .any(|w| word.eq_ignore_ascii_case(w))
                {
                    return None;
                }
                // An `IN` is admitted only as a plain list of placeholders,
                // a `BETWEEN` only over two.
                if has_params && word.eq_ignore_ascii_case("IN") && plain_in_list(sql, start..i).is_none() {
                    return None;
                }
                if has_params && word.eq_ignore_ascii_case("BETWEEN") && plain_between(sql, start..i).is_none() {
                    return None;
                }
                // A value read from the clock or the session: the parse would
                // keep the first execution's answer for every later one.
                if [
                    "CURRENT_DATE",
                    "CURRENT_TIME",
                    "CURRENT_TIMESTAMP",
                    "LOCALTIME",
                    "LOCALTIMESTAMP",
                    "TRANSACTION_TIMESTAMP",
                    "CURRENT_USER",
                    "SESSION_USER",
                    "USER",
                    "CURRENT_SCHEMA",
                    "CURRENT_CATALOG",
                    "CURRENT_ROLE",
                ]
                .iter()
                .any(|w| word.eq_ignore_ascii_case(w))
                {
                    return None;
                }
                // A call. Aggregates fold the rows, which are read afresh each
                // time; anything else (`now()`, `random()`, `date_trunc(...)`)
                // may be evaluated into the parse.
                let mut after = i;
                while after < b.len() && b[after].is_ascii_whitespace() {
                    after += 1;
                }
                if b.get(after) == Some(&b'(')
                    && ![
                        "COUNT", "SUM", "AVG", "MIN", "MAX",
                        // Keywords a parenthesis follows, not calls.
                        "IN", "ANY", "ALL", "SOME", "AND", "OR", "NOT", "ON", "USING", "WHERE", "FROM",
                        // Functions of their arguments alone: the same
                        // answer for the same row whenever and by whomever
                        // they are asked, so nothing of one execution can
                        // stay in the parse. A value may still not be an
                        // argument of one (`abs($1)`): the placeholder's own
                        // rules below refuse that.
                        "UPPER", "LOWER", "LENGTH", "CHAR_LENGTH", "ABS", "COALESCE", "NULLIF", "ROUND", "FLOOR",
                        "CEIL", "CEILING", "TRIM", "LTRIM", "RTRIM", "CONCAT", "SUBSTRING", "SUBSTR", "GREATEST",
                        "LEAST", "CAST",
                    ]
                    .iter()
                    .any(|w| word.eq_ignore_ascii_case(w))
                {
                    return None;
                }
            }
            _ => i += 1,
        }
    }
    let lists = if has_params { plain_in_lists(sql)? } else { Vec::new() };
    let mut columns: Vec<Option<String>> = Vec::new();
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' => {
                let q = b[i];
                i += 1;
                while i < b.len() && b[i] != q {
                    i += 1;
                }
                i += 1;
            }
            b'~' if has_params => return None,
            b'$' => {
                let mut j = i + 1;
                while j < b.len() && b[j].is_ascii_digit() {
                    j += 1;
                }
                if j == i + 1 {
                    return None;
                }
                let n: usize = sql[i + 1..j].parse().ok()?;
                if n == 0 || n > 64 {
                    return None;
                }
                // An item of a plain list is compared with the list's
                // column, by the equality the list is written out as.
                if let Some((_, _, column)) = lists.iter().find(|(open, close, _)| *open < i && i < *close) {
                    if columns.len() < n {
                        columns.resize(n, None);
                    }
                    if columns[n - 1].is_some() {
                        return None;
                    }
                    columns[n - 1] = Some(column.clone());
                    i = j;
                    continue;
                }
                // Forwards: nothing may combine with the value (`$1 + 1`,
                // `$1::date`, `$1 || 'x'`); only the clause going on.
                let mut f = j;
                while f < b.len() && b[f].is_ascii_whitespace() {
                    f += 1;
                }
                if f < b.len() && !(b[f].is_ascii_alphabetic() || matches!(b[f], b')' | b';' | b',')) {
                    return None;
                }
                // Backwards: the operator, then the column.
                let mut k = i;
                while k > 0 && b[k - 1].is_ascii_whitespace() {
                    k -= 1;
                }
                let op_end = k;
                while k > 0 && matches!(b[k - 1], b'=' | b'<' | b'>' | b'!' | b'@') {
                    k -= 1;
                }
                let op = &sql[k..op_end];
                // `@>` against a document: the literal is encoded, never
                // rewritten by what it holds (`class_for` admits it only for
                // `jsonb`).
                if !matches!(op, "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" | "@>") {
                    return None;
                }
                while k > 0 && b[k - 1].is_ascii_whitespace() {
                    k -= 1;
                }
                let name_end = k;
                while k > 0 && (b[k - 1].is_ascii_alphanumeric() || b[k - 1] == b'_' || b[k - 1] == b'.') {
                    k -= 1;
                }
                let name = &sql[k..name_end];
                let column = name.rsplit('.').next().unwrap_or(name);
                if column.is_empty() || column.as_bytes()[0].is_ascii_digit() {
                    return None;
                }
                if columns.len() < n {
                    columns.resize(n, None);
                }
                if columns[n - 1].is_some() {
                    return None;
                }
                columns[n - 1] = Some(column.to_string());
                i = j;
            }
            _ => i += 1,
        }
    }
    if columns.is_empty() {
        return (!has_params).then(Vec::new);
    }
    columns.into_iter().collect()
}

/// The literal class a value compared with a column of `ty` may take, for
/// the types whose literals no rewrite reinterprets: numbers for numeric
/// columns, plain strings for text.
pub fn class_for(ty: &DbType) -> Option<u8> {
    use DbType::*;
    match ty {
        I8 | I16 | I32 | I64 | I128 | U8 | U16 | U32 | U64 | U128 | F32 | F64 | DECIMAL => Some(0),
        // Text, and a document's text: both a single-quoted literal the
        // parser encodes as it stands.
        STRING | JSONB => Some(1),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Piece {
    Text(String),
    Param(usize),
}

/// A `WHERE` clause with the places each value goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WhereTemplate {
    pieces: Vec<Piece>,
}

impl WhereTemplate {
    /// Splits `where_clause` at each literal. `None` unless every literal
    /// occurs exactly once, none inside another, so each place is certain.
    ///
    /// An occurrence is a whole literal token of the clause
    /// ([`literal_tokens`]): a number not part of a longer number or name, a
    /// quoted string from its opening quote to its closing one. Matched as
    /// text, `5` was found inside `2025` and `10000` inside `100000`, so a
    /// statement over a composite key of small numbers (`year = 2025 AND
    /// month = 5`) never had a template, and was watched on every execution
    /// for nothing.
    pub fn derive(where_clause: &str, literals: &[String]) -> Option<Self> {
        let (template, tied) = Self::derive_tied(where_clause, literals)?;
        (!tied.iter().any(|t| *t)).then_some(template)
    }

    /// [`Self::derive`], also for values that share a literal: `q >= 0 AND
    /// t > 0` holds `0` twice, and two values of it. As many occurrences as
    /// values is then required, and they are matched in order; which value
    /// is which occurrence is not known, and does not matter while they hold
    /// the same literal, since the clause reads the same either way. So such
    /// values are *tied* (the flags returned, per value): the template may
    /// be rendered only with each tied value holding the literal it was
    /// derived with.
    pub fn derive_tied(where_clause: &str, literals: &[String]) -> Option<(Self, Vec<bool>)> {
        crate::core::stack_limit::must();
        let tokens = literal_tokens(where_clause)?;
        let mut spots: Vec<(usize, usize)> = Vec::with_capacity(literals.len());
        let mut tied = vec![false; literals.len()];
        for (i, lit) in literals.iter().enumerate() {
            if lit.is_empty() {
                return None;
            }
            // The values holding this literal, and its occurrences: as many
            // of one as of the other, the n-th value at the n-th occurrence.
            let sharing = literals.iter().filter(|other| *other == lit).count();
            let nth = literals[..i].iter().filter(|other| *other == lit).count();
            let mut found = tokens.iter().filter(|(start, end)| &where_clause[*start..*end] == lit.as_str());
            let (at, _) = found.clone().nth(nth)?;
            if found.by_ref().count() != sharing {
                return None;
            }
            tied[i] = sharing > 1;
            spots.push((*at, i));
        }
        spots.sort_unstable();
        let mut pieces = Vec::with_capacity(spots.len() * 2 + 1);
        let mut copied = 0usize;
        for (at, i) in spots {
            if at < copied {
                return None;
            }
            pieces.push(Piece::Text(where_clause[copied..at].to_string()));
            pieces.push(Piece::Param(i));
            copied = at + literals[i].len();
        }
        pieces.push(Piece::Text(where_clause[copied..].to_string()));
        Some((Self { pieces }, tied))
    }

    /// Whether the clause is exactly `name = $param` for each of `pins`,
    /// joined by `AND`, each once and nothing else: no other conjunct, no
    /// parenthesis, cast, qualifier or quoted name. Read from the pieces as
    /// written, so anything not spelled this plainly is `false`, which only
    /// means the clause is evaluated as it always was.
    pub fn pins_exactly(&self, pins: &[(usize, &str)]) -> bool {
        #[derive(PartialEq)]
        enum T<'a> {
            Word(&'a str),
            Eq,
            Param(usize),
        }
        let mut tokens: Vec<T<'_>> = Vec::new();
        for piece in &self.pieces {
            match piece {
                Piece::Param(i) => tokens.push(T::Param(*i)),
                Piece::Text(text) => {
                    let bytes = text.as_bytes();
                    let mut at = 0;
                    while at < bytes.len() {
                        let c = bytes[at];
                        if c == b' ' {
                            at += 1;
                        } else if c == b'=' {
                            tokens.push(T::Eq);
                            at += 1;
                        } else if c.is_ascii_alphanumeric() || c == b'_' {
                            let start = at;
                            while at < bytes.len() && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_') {
                                at += 1;
                            }
                            tokens.push(T::Word(&text[start..at]));
                        } else {
                            return false;
                        }
                    }
                }
            }
        }
        if pins.is_empty() || tokens.len() != pins.len() * 4 - 1 {
            return false;
        }
        let mut seen = vec![false; pins.len()];
        for (n, term) in tokens.chunks(4).enumerate() {
            let (T::Word(name), T::Eq, T::Param(param)) = (&term[0], &term[1], &term[2]) else {
                return false;
            };
            if n + 1 < pins.len() && !matches!(term.get(3), Some(T::Word(w)) if w.eq_ignore_ascii_case("AND")) {
                return false;
            }
            let Some(at) = pins.iter().position(|(p, pinned)| p == param && pinned.eq_ignore_ascii_case(name)) else {
                return false;
            };
            if std::mem::replace(&mut seen[at], true) {
                return false;
            }
        }
        seen.iter().all(|s| *s)
    }

    pub fn render(&self, literals: &[String]) -> String {
        let mut out = String::with_capacity(
            self.pieces
                .iter()
                .map(|p| match p {
                    Piece::Text(t) => t.len(),
                    Piece::Param(i) => literals.get(*i).map_or(0, |l| l.len()),
                })
                .sum(),
        );
        for p in &self.pieces {
            match p {
                Piece::Text(t) => out.push_str(t),
                Piece::Param(i) => out.push_str(literals.get(*i).map_or("", |l| l.as_str())),
            }
        }
        out
    }
}

/// The literal tokens of a `WHERE` clause, as byte spans: each single-quoted
/// string (doubled quotes inside it included), and each number (digits, at
/// most one point) that no letter, digit, `_` or `.` touches. A double-quoted
/// name is skipped whole. `None` when a quote is not closed, or the clause
/// holds a backslash (an escape string's quote could not be told from its
/// end): no place is certain then.
fn literal_tokens(clause: &str) -> Option<Vec<(usize, usize)>> {
    let b = clause.as_bytes();
    if b.contains(&b'\\') {
        return None;
    }
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"') => {
                let start = i;
                i += 1;
                loop {
                    match b.get(i) {
                        None => return None,
                        Some(&c) if c == q && b.get(i + 1) == Some(&q) => i += 2,
                        Some(&c) if c == q => break,
                        Some(_) => i += 1,
                    }
                }
                i += 1;
                if q == b'\'' {
                    out.push((start, i));
                }
            }
            c if c.is_ascii_digit() => {
                let start = i;
                let touched = start > 0 && (word(b[start - 1]) || b[start - 1] == b'.');
                let mut points = 0;
                while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
                    if b[i] == b'.' {
                        points += 1;
                    }
                    i += 1;
                }
                let touching = i < b.len() && word(b[i]);
                // `__null_c = 0`: the text path's own test that a nullable
                // column holds a value, written in front of every comparison
                // of one (`predicate_rewrite::guard_null`). Its `0` is no
                // value of the statement, and counted as a place for one it
                // made every `c = 0` and `c >= 0` on a nullable column a
                // literal seen twice: a statement with no template.
                let null_test = clause[..start].trim_end().strip_suffix('=').is_some_and(|before| {
                    let before = before.trim_end();
                    let from = before.char_indices().rev().find(|(_, c)| !(c.is_ascii_alphanumeric() || *c == '_')).map_or(0, |(p, c)| p + c.len_utf8());
                    let name = &before[from..];
                    name.len() > crate::core::rql::nullable::NULL_FLAG_PREFIX.len()
                        && name
                            .get(..crate::core::rql::nullable::NULL_FLAG_PREFIX.len())
                            .is_some_and(|p| p.eq_ignore_ascii_case(crate::core::rql::nullable::NULL_FLAG_PREFIX))
                });
                if !touched && !touching && points <= 1 && b[i - 1] != b'.' && !null_test {
                    out.push((start, i));
                }
                // A number inside a name (`t1`) or an exponent (`1e5`):
                // the rest of it is part of the same word.
                while i < b.len() && word(b[i]) {
                    i += 1;
                }
            }
            c if word(c) => {
                while i < b.len() && word(b[i]) {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    Some(out)
}

/// `query_row` with its `WHERE` clause blanked, for comparing the rest.
pub fn shape_of(query_row: &QueryRows) -> String {
    let mut q = query_row.clone();
    q.where_clause = String::new();
    format!("{:?}", q)
}

/// How many times the executor parsed a single-table `SELECT` on each table,
/// for the tests that show a learned execution skips the parse. Keyed by
/// table name so tests running at once never see each other's.
#[cfg(test)]
pub(crate) mod test_counters {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    fn parses() -> &'static Mutex<HashMap<String, u64>> {
        static P: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();
        P.get_or_init(Default::default)
    }

    pub(crate) fn note_parse(table: &str) {
        *parses().lock().unwrap().entry(table.to_string()).or_default() += 1;
    }

    /// The `SELECT` parses on `table` so far.
    pub(crate) fn parses_of(table: &str) -> u64 {
        parses().lock().unwrap().get(table).copied().unwrap_or(0)
    }

    fn learned_runs() -> &'static Mutex<HashMap<String, Vec<bool>>> {
        static R: OnceLock<Mutex<HashMap<String, Vec<bool>>>> = OnceLock::new();
        R.get_or_init(Default::default)
    }

    /// A learned parse on `table` ran, inside `statement_snapshot::scope` or not.
    pub(crate) fn note_learned_run(table: &str, in_scope: bool) {
        learned_runs().lock().unwrap().entry(table.to_string()).or_default().push(in_scope);
    }

    /// Whether each learned run on `table` since the last call was scoped.
    pub(crate) fn take_learned_runs(table: &str) -> Vec<bool> {
        learned_runs().lock().unwrap().remove(table).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_index_plan_feeds_each_key_column_from_its_one_parameter() {
        use crate::core::db_type::DbType;
        use std::sync::Arc;
        let key: Vec<(u32, DbType, Arc<str>)> =
            vec![(3, DbType::I64, "a".into()), (5, DbType::STRING, "b".into())];
        let cols = |c: &[&str]| c.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let plan = IndexPlan::derive("t".into(), &key, &cols(&["b", "A"])).unwrap();
        assert_eq!(plan.slots.iter().map(|s| s.param).collect::<Vec<_>>(), [1, 0]);
        assert_eq!(&*plan.names[1], "b");
        // A key column compared twice, or not at all, has no one parameter.
        assert!(IndexPlan::derive("t".into(), &key, &cols(&["a", "a", "b"])).is_none());
        assert!(IndexPlan::derive("t".into(), &key, &cols(&["a"])).is_none());

        let point = plan.bind(&["'x'".to_string(), "42".to_string()], "b = 'x' AND a = 42".into()).unwrap();
        assert_eq!(&*point.table, "t");
        assert_eq!(&*point.where_clause, "b = 'x' AND a = 42");
        assert_eq!(point.levels[0].2.as_slice(), 42i64.to_le_bytes());
        assert_eq!(point.levels[1].2.as_slice(), b"x");
        // A value key_value_bytes does not read for certain binds nothing.
        assert!(plan.bind(&["'x'".to_string(), "4.2".to_string()], "".into()).is_none());
        assert!(plan.bind(&["'x '".to_string(), "42".to_string()], "".into()).is_none());
    }
    fn lits(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_template_renders_the_values_where_they_were() {
        let t = WhereTemplate::derive("k = 42 AND s = 'abc'", &lits(&["42", "'abc'"])).unwrap();
        assert_eq!(t.render(&lits(&["7", "'zz'"])), "k = 7 AND s = 'zz'");
        // Order of the values is by parameter, not by position.
        let t = WhereTemplate::derive("s = 'abc' AND k = 42", &lits(&["42", "'abc'"])).unwrap();
        assert_eq!(t.render(&lits(&["7", "'zz'"])), "s = 'zz' AND k = 7");
    }

    #[test]
    fn the_null_test_of_a_nullable_column_is_no_place() {
        // What the text path makes of `k = 7 AND q >= 0` when `q` may be NULL.
        let clause = "k = 7 AND (__null_q = 0 AND q >= 0)";
        let t = WhereTemplate::derive(clause, &lits(&["7", "0"])).unwrap();
        assert_eq!(t.render(&lits(&["9", "5"])), "k = 9 AND (__null_q = 0 AND q >= 5)");
        let t = WhereTemplate::derive("(__null_q = 0 AND q = 0)", &lits(&["0"])).unwrap();
        assert_eq!(t.render(&lits(&["3"])), "(__null_q = 0 AND q = 3)");
        // Only that test: a comparison that merely looks alike keeps its place.
        assert!(WhereTemplate::derive("null_q = 0 AND q = 0", &lits(&["0"])).is_none());
        assert!(WhereTemplate::derive("__null_q >= 0 AND q = 0", &lits(&["0"])).is_none());
    }

    #[test]
    fn values_sharing_a_literal_are_tied() {
        let (t, tied) = WhereTemplate::derive_tied("k = 7 AND q >= 0 AND t > 0", &lits(&["7", "0", "0"])).unwrap();
        assert_eq!(tied, [false, true, true]);
        assert_eq!(t.render(&lits(&["9", "0", "0"])), "k = 9 AND q >= 0 AND t > 0");
        // The plain derivation still refuses them.
        assert!(WhereTemplate::derive("k = 7 AND q >= 0 AND t > 0", &lits(&["7", "0", "0"])).is_none());
        // One value, two occurrences; two values, one occurrence: no place.
        assert!(WhereTemplate::derive_tied("k = 5 AND j = 5", &lits(&["5"])).is_none());
        assert!(WhereTemplate::derive_tied("k = 3", &lits(&["3", "3"])).is_none());
        let (_, tied) = WhereTemplate::derive_tied("k = 42 AND s = 'abc'", &lits(&["42", "'abc'"])).unwrap();
        assert_eq!(tied, [false, false]);
    }

    #[test]
    fn an_uncertain_place_is_refused() {
        // Twice, so which one is the value is a guess.
        assert!(WhereTemplate::derive("k = 5 AND j = 5", &lits(&["5"])).is_none());
        assert!(WhereTemplate::derive("k = 'x' AND j = 'x'", &lits(&["'x'"])).is_none());
        // Not there at all: something rewrote it.
        assert!(WhereTemplate::derive("k IS NULL", &lits(&["NULL2"])).is_none());
        // Two values on the same text.
        assert!(WhereTemplate::derive("k = 3", &lits(&["3", "3"])).is_none());
    }

    #[test]
    fn a_value_inside_another_token_is_not_its_place() {
        // A composite key of small numbers: `5` is inside `2025`, `10000`
        // inside `100000`, `3` inside `100037`. Matched as text, none of
        // these had a template.
        let clause = "tenant_id = 100000 AND year = 2025 AND month = 5 AND event_id = 10000";
        let t = WhereTemplate::derive(clause, &lits(&["100000", "2025", "5", "10000"])).unwrap();
        assert_eq!(
            t.render(&lits(&["100037", "2024", "3", "28"])),
            "tenant_id = 100037 AND year = 2024 AND month = 3 AND event_id = 28"
        );
        // Not inside a fraction, a name, an exponent or a string either.
        let t = WhereTemplate::derive("a = 1.5 AND t1 = 'v5' AND e = 5e3 AND n = 5", &lits(&["5"])).unwrap();
        assert_eq!(t.render(&lits(&["9"])), "a = 1.5 AND t1 = 'v5' AND e = 5e3 AND n = 9");
        // A string's place is the whole quoted token, doubled quotes and all.
        let t = WhereTemplate::derive("a = 'it''s x' AND b = 'x'", &lits(&["'x'"])).unwrap();
        assert_eq!(t.render(&lits(&["'y'"])), "a = 'it''s x' AND b = 'y'");
        // Inside a quoted name: not a value.
        let t = WhereTemplate::derive("\"c5\" = 5", &lits(&["5"])).unwrap();
        assert_eq!(t.render(&lits(&["6"])), "\"c5\" = 6");
        // What the scan cannot read for certain is refused.
        assert!(WhereTemplate::derive("a = 'open AND b = 5", &lits(&["5"])).is_none());
        assert!(WhereTemplate::derive("a = E'x\\'' AND b = 5", &lits(&["5"])).is_none());
    }

    #[test]
    fn only_plain_comparisons_qualify() {
        assert_eq!(compared_columns("SELECT v FROM kv WHERE k = $1"), Some(vec!["k".to_string()]));
        // A plain list of placeholders: each compared with the list's column.
        assert_eq!(
            compared_columns("SELECT v FROM kv WHERE t = $1 AND kv.k IN ($2, $3 ,$4)"),
            Some(vec!["t".to_string(), "k".to_string(), "k".to_string(), "k".to_string()])
        );
        assert_eq!(listed_params("SELECT v FROM kv WHERE t = $1 AND kv.k IN ($2, $3 ,$4)"), [false, true, true, true]);
        assert!(listed_params("SELECT v FROM kv WHERE k = $1").is_empty());
        // A plain BETWEEN: both bounds compared with its column.
        assert_eq!(
            compared_columns("SELECT v FROM kv WHERE t = $1 AND kv.k BETWEEN $2 AND $3 AND v < $4 ORDER BY k"),
            Some(vec!["t".to_string(), "k".to_string(), "k".to_string(), "v".to_string()])
        );
        assert_eq!(listed_params("SELECT v FROM kv WHERE t = $1 AND (k BETWEEN $2 AND $3)"), [false, true, true]);
        // Anything else in or around a list keeps the text path.
        for sql in [
            "SELECT v FROM kv WHERE k NOT IN ($1, $2)",
            "SELECT v FROM kv WHERE k IN ($1, 5)",
            "SELECT v FROM kv WHERE k IN ($1, v)",
            "SELECT v FROM kv WHERE k IN ($1 + 1)",
            "SELECT v FROM kv WHERE k IN (SELECT k FROM kv WHERE v = $1)",
            "SELECT v FROM kv WHERE (k, v) IN ($1, $2)",
            "SELECT v FROM kv WHERE k IN ($1, $1)",
            "SELECT v FROM kv WHERE k IN ()  AND v = $1",
            "SELECT v FROM kv WHERE abs(k) IN ($1)",
        ] {
            assert_eq!(compared_columns(sql), None, "{sql}");
        }
        assert_eq!(compared_columns("SELECT count(*), max(v) FROM kv WHERE k = $1"), Some(vec!["k".to_string()]));
        assert_eq!(compared_columns("SELECT id FROM docs WHERE doc @> $1"), Some(vec!["doc".to_string()]));
        // No placeholders: the same text every time, LIKE and IN included.
        assert_eq!(compared_columns("SELECT * FROM t WHERE a = 1"), Some(vec![]));
        assert_eq!(compared_columns("SELECT * FROM t WHERE s LIKE 'ab%' AND a IN (1, 2)"), Some(vec![]));
        // ... but never the clock.
        assert_eq!(compared_columns("SELECT * FROM t WHERE at < now()"), None);
        assert_eq!(compared_columns("SELECT * FROM t WHERE at < CURRENT_DATE"), None);
        assert_eq!(
            compared_columns("SELECT * FROM t WHERE t.a >= $2 AND b<>$1 ORDER BY a LIMIT 5"),
            Some(vec!["b".to_string(), "a".to_string()])
        );
        for sql in [
            "SELECT * FROM t WHERE name LIKE $1",
            "SELECT * FROM t WHERE a NOT IN ($1, $2)",
            "SELECT * FROM t WHERE a NOT BETWEEN $1 AND $2",
            "SELECT * FROM t WHERE a BETWEEN $1 AND $2 + 1",
            "SELECT * FROM t WHERE a BETWEEN $1 AND 5",
            "SELECT * FROM t WHERE a BETWEEN 1 AND $1",
            "SELECT * FROM t WHERE abs(a) BETWEEN $1 AND $2",
            "SELECT * FROM t WHERE a = ANY($1)",
            "SELECT * FROM t WHERE (a = 1 OR b LIKE 'x%') AND c = $1",
            "SELECT * FROM t WHERE a = $1 + 1",
            "SELECT * FROM t WHERE a = $1::bigint",
            "SELECT * FROM t WHERE a = $1 || 'x'",
            "SELECT * FROM t WHERE a = $1 AND created >= CURRENT_DATE",
            "SELECT * FROM t WHERE a = $1 AND created >= now()",
            "SELECT * FROM t WHERE a = $1 AND created >= date_trunc('hour', created)",
            "SELECT now(), a FROM t WHERE a = $1",
            "SELECT a FROM t WHERE a = $1 AND owner = current_user",
            "SELECT * FROM t WHERE $1 = a",
            "SELECT * FROM t WHERE a = $1 OR b = $1",
            "SELECT * FROM t WHERE a = $1 LIMIT $2",
            "SELECT * FROM t WHERE a ~ $1",
        ] {
            assert_eq!(compared_columns(sql), None, "{sql}");
        }
    }

    #[test]
    fn literal_classes() {
        assert_eq!(literal_class("42"), Some(0));
        assert_eq!(literal_class("4.5"), Some(0));
        // Signed: the text path spaces the sign out (`- 1`), so never learned.
        assert_eq!(literal_class("-4.5"), None);
        assert_eq!(literal_class("-1"), None);
        assert_eq!(literal_class("+1"), None);
        assert_eq!(literal_class("'abc'"), Some(1));
        assert_eq!(literal_class("''"), Some(1));
        assert_eq!(literal_class("NULL"), None);
        assert_eq!(literal_class("'it''s'"), None);
        assert_eq!(literal_class("E'a\\nb'"), None);
        assert_eq!(literal_class("1e5"), None);
        assert_eq!(literal_class("-"), None);
        assert_eq!(literal_class("1.2.3"), None);
    }

    #[tokio::test]
    async fn the_capture_sees_only_its_own_scope() {
        note_select_entry(); // outside any scope: a no-op
        let ((), c) = capturing(async {
            note_select_entry();
            note_rewritten();
        })
        .await;
        assert_eq!(c.arm_entries, 1);
        assert!(c.invalid);
        assert!(c.plain_only().is_none());
    }
}
