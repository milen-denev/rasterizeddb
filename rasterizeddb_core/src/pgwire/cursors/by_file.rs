//! `ORDER BY`, `DISTINCT` and `UNION` of a cursor's query, done over the file
//! its rows go to.
//!
//! The executor sorts, and tells duplicates by, a result it holds whole. A
//! cursor over a large table runs the query without them, whose rows arrive in
//! chunks, and orders them here: runs of [`RUN_BYTES`] are sorted in memory
//! and written, then merged [`FAN`] at a time, so what is in memory does not
//! grow with the result. The keys the query does not give are columns after
//! its own that no reader is shown.
//!
//! Only what orders and compares here as the executor does it is taken
//! ([`plan`]); any other query runs as it is written.

use std::cmp::Ordering as Order;
use std::ops::Range;
use std::sync::atomic::AtomicU64;

use super::*;
use crate::core::row::row::serialized_cells;
use crate::core::rql::expr::{Value, compare_key_values};
use crate::core::rql::lock_set::{Tok, is_kw, relation_references, tokens_spanned, word_text};

/// Bytes, and rows, sorted in memory at once.
const RUN_BYTES: usize = 4 << 20;
const RUN_ROWS: usize = 32 << 10;
/// Runs merged at once: a block of each is in memory.
const FAN: usize = 64;

/// The tables of a query sorted here hold, or joined may give, as many rows,
/// or hold as many bytes: below it the executor's own sort is small.
const FROM_ROWS: u64 = 20_000;
const FROM_BYTES: u64 = 4 << 20;
/// Queries sorted here. For tests.
pub(in crate::pgwire) static SORTED: AtomicU64 = AtomicU64::new(0);

/// `(descending, NULLS FIRST)` as [`compare_key_values`] takes them.
type Direction = (bool, Option<bool>);

// ---------------------------------------------------------------- the text

#[derive(Debug, Clone, Copy, PartialEq)]
enum At {
    /// The query's own column.
    Shown(usize),
    /// One added after them.
    Added(usize),
}

/// A query without its `ORDER BY` and `DISTINCT`.
#[derive(Debug, PartialEq)]
struct Unsorted {
    query: String,
    keys: Vec<(At, Direction)>,
    /// How many columns were added.
    added: usize,
    /// Equal rows are one.
    distinct: bool,
}

/// What a select item is called, as `ORDER BY` finds it.
#[derive(Debug, PartialEq)]
enum Named {
    As(String),
    Star,
    /// By a rule not followed here.
    Unclear,
}

/// Words that end a select list.
const AFTER_LIST: &[&str] = &["FROM", "WHERE", "UNION", "INTERSECT", "EXCEPT", "ORDER"];
/// Words of a query that needs its rows in order, or groups them.
const NOT_HERE: &[&str] =
    &["GROUP", "HAVING", "WINDOW", "OVER", "LIMIT", "OFFSET", "FETCH", "FOR", "INTO", "COLLATE", "TABLESAMPLE"];

/// A name as it is looked up: in lower case unless it was quoted.
fn name_of(tok: &Tok<'_>) -> Option<String> {
    match tok {
        Tok::Word { text, quoted: true } => Some(word_text(text, true)),
        Tok::Word { text, .. } => Some(text.to_ascii_lowercase()),
        _ => None,
    }
}

/// How many tokens from the start are one column's name, qualified or not.
fn column_len(toks: &[Tok<'_>]) -> usize {
    if !matches!(toks.first(), Some(Tok::Word { .. })) {
        return 0;
    }
    let mut n = 1;
    while toks.get(n) == Some(&Tok::Punct('.')) && matches!(toks.get(n + 1), Some(Tok::Word { .. })) {
        n += 2;
    }
    n
}

fn named(item: &[Tok<'_>]) -> Named {
    let Some(last) = item.last() else { return Named::Unclear };
    if *last == Tok::Punct('*') {
        return Named::Star;
    }
    let Some(name) = name_of(last) else { return Named::Unclear };
    let before = item.len() - 1;
    let column = column_len(item);
    let told = column == item.len()
        || before > 0 && (is_kw(&item[before - 1], "AS") || column == before || item[before - 1] == Tok::Punct(')'));
    if told { Named::As(name) } else { Named::Unclear }
}

/// The places of `range` (tokens at the statement's own depth, by `depth`)
/// between its commas.
fn parted(toks: &[Tok<'_>], depth: &[usize], range: Range<usize>) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut from = range.start;
    for i in range.clone() {
        if depth[i] == 0 && toks[i] == Tok::Punct(',') {
            out.push(from..i);
            from = i + 1;
        }
    }
    out.push(from..range.end);
    out
}

/// `query` without what orders its rows, where the rows can be ordered by the
/// columns it gives or by some added to them. The last `own` columns of its
/// list are the cursor's. `None`: it orders nothing, or not in a way done here.
fn unsorted(query: &str, own: usize) -> Option<Unsorted> {
    let (mut toks, mut spans) = tokens_spanned(query);
    if toks.last() == Some(&Tok::Punct(';')) {
        toks.pop();
        spans.truncate(toks.len());
    }
    if spans.len() != toks.len() {
        return None;
    }
    let mut depth = Vec::with_capacity(toks.len());
    let mut open = 0usize;
    for tok in &toks {
        match tok {
            Tok::Punct('(' | '[') => {
                depth.push(open);
                open += 1;
                continue;
            }
            Tok::Punct(')' | ']') => open = open.checked_sub(1)?,
            Tok::Punct(';') => return None,
            _ => {}
        }
        depth.push(open);
    }
    // A word is a keyword where it is no part of a qualified name.
    let word = |i: usize, w: &str| {
        toks.get(i).is_some_and(|t| is_kw(t, w)) && depth[i] == 0 && (i == 0 || toks[i - 1] != Tok::Punct('.'))
    };
    let all = |w: &str| (0..toks.len()).filter(|i| word(*i, w)).collect::<Vec<_>>();
    if NOT_HERE.iter().any(|w| !all(w).is_empty()) {
        return None;
    }

    let order = match all("ORDER").as_slice() {
        [] => None,
        [at] if word(at + 1, "BY") => Some(*at),
        _ => return None,
    };
    let unions = all("UNION");
    let others = [all("INTERSECT"), all("EXCEPT")].concat();
    let united = !unions.is_empty() || !others.is_empty();
    // `(SELECT …) UNION …`: the first list is not read.
    let select = all("SELECT").first().copied().filter(|at| unions.iter().chain(&others).all(|operator| at < operator));

    let mut edits: Vec<(Range<usize>, &str)> = Vec::new();
    let mut distinct = false;
    let mut list = None;
    if let Some(at) = select {
        let mut from = at + 1;
        if word(from, "ALL") {
            from += 1;
        } else if word(from, "DISTINCT") {
            if word(from + 1, "ON") {
                return None;
            }
            if !united {
                distinct = true;
                edits.push((spans[from].clone(), ""));
            }
            from += 1;
        }
        // (`IS DISTINCT FROM` is of an item.)
        let end = (from..toks.len())
            .find(|i| AFTER_LIST.iter().any(|w| word(*i, w)) && !(word(*i, "FROM") && word(i - 1, "DISTINCT")))
            .unwrap_or(toks.len());
        if end == from {
            return None;
        }
        list = Some(from..end);
    } else if !united {
        return None;
    }
    if !unions.is_empty() && others.is_empty() && unions.iter().all(|at| !word(at + 1, "ALL")) {
        distinct = true;
        for at in unions {
            let end = if word(at + 1, "DISTINCT") { at + 1 } else { at };
            edits.push((spans[at].start..spans[end].end, "UNION ALL"));
        }
    }
    if order.is_none() && !distinct {
        return None;
    }

    let items: Option<Vec<(Range<usize>, Named)>> =
        list.clone().map(|list| parted(&toks, &depth, list).into_iter().map(|r| (r.clone(), named(&toks[r]))).collect());
    let star = items.as_ref().is_none_or(|items| items.iter().any(|(_, name)| *name == Named::Star));
    let mut keys = Vec::new();
    let mut more = String::new();
    let mut added = 0;
    for mut key in order.map(|at| parted(&toks, &depth, at + 2..toks.len())).unwrap_or_default() {
        let mut nulls = None;
        let last = |key: &Range<usize>, back: usize, w: &str| key.len() > back && word(key.end - back, w);
        if last(&key, 2, "NULLS") {
            nulls = Some(last(&key, 1, "FIRST"));
            if nulls == Some(false) && !last(&key, 1, "LAST") {
                return None;
            }
            key.end -= 2;
        }
        let descending = last(&key, 1, "DESC");
        if descending || last(&key, 1, "ASC") {
            key.end -= 1;
        }
        if key.is_empty() || key.clone().any(|i| word(i, "USING")) {
            return None;
        }
        let text = &query[spans[key.start].start..spans[key.end - 1].end];
        let direction = (descending, nulls);
        if key.len() == 1 && toks[key.start] == Tok::Other {
            // A place in the list; PostgreSQL refuses any other constant.
            let place = text.parse::<usize>().ok()?.checked_sub(1)?;
            if items.as_ref().is_some_and(|items| star || place + own >= items.len()) {
                return None;
            }
            keys.push((At::Shown(place), direction));
            continue;
        }
        if let (1, Some(name)) = (key.len(), name_of(&toks[key.start])) {
            let items = items.as_ref()?;
            let mut called = items.iter().enumerate().filter(|(_, (_, n))| matches!(n, Named::As(n) if *n == name)).map(|(i, _)| i);
            match (called.next(), called.next()) {
                (Some(i), None) if !star => {
                    keys.push((At::Shown(i), direction));
                    continue;
                }
                (None, None) => {}
                _ => return None,
            }
            // `lower(n)` is called `lower`.
            let maybe = |(range, n): &(Range<usize>, Named)| {
                *n == Named::Unclear && toks[range.clone()].iter().any(|t| name_of(t).is_some_and(|t| t == name))
            };
            if items.iter().any(maybe) {
                return None;
            }
        }
        // PostgreSQL takes no other from a set operation, nor from `DISTINCT`
        // what its list does not have.
        if united || distinct || text.contains("--") {
            return None;
        }
        more.push_str(&format!(", {text} AS __key_{added}"));
        keys.push((At::Added(added), direction));
        added += 1;
    }

    let end = order.map_or_else(|| spans.last().map_or(0, |s| s.end), |at| spans[at].start);
    if let Some(list) = list.filter(|_| added > 0) {
        let at = spans[list.end - 1].end;
        edits.push((at..at, &more));
    }
    edits.sort_by_key(|(at, _)| at.start);
    let mut out = String::with_capacity(query.len() + more.len());
    let mut from = 0;
    for (at, text) in edits {
        out.push_str(&query[from..at.start]);
        out.push_str(text);
        from = at.end;
    }
    out.push_str(query[from..end].trim_end());
    Some(Unsorted { query: out, keys, added, distinct })
}

// ---------------------------------------------------------------- what is taken

/// How a cursor's rows are ordered here.
pub(super) struct Plan {
    /// What runs in the query's place.
    pub(super) query: String,
    /// How many of its last columns no reader is shown.
    pub(super) added: usize,
    keys: Vec<(usize, Direction)>,
    distinct: bool,
}

/// Whether values of `ty` compare here as the executor compares them. (A
/// `char(n)`, a document, an array and an interval have forms of their own.)
fn compares(ty: &DbType) -> bool {
    use DbType::*;
    matches!(ty, I16 | I32 | I64 | F32 | F64 | BOOL | STRING | DATETIME | TIMESTAMP | DATE | TIME | UUID | DECIMAL)
}

/// How `query`, whose last `own` columns are the cursor's, is run with its
/// rows ordered here. `None`: it runs as it is written.
pub(super) async fn plan(database: &Arc<Database>, state: &mut SessionState, query: &str, own: usize) -> Option<Plan> {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    if ![&b"order"[..], b"distinct", b"union"].iter().any(|w| contains_ignore_ascii_case(query, w)) {
        return None;
    }
    let to = unsorted(query, own)?;
    if !large(database, state, query).await {
        return None;
    }
    // (A temporary table is described under its real name.)
    let named = temp_tables::rewrite(&state.temp_tables, &to.query);
    let described = Box::pin(columns_alone(database, named.as_deref().unwrap_or(&to.query), state.current_tx())).await;
    let (fields, _) = described?;
    let shown = fields.len().checked_sub(to.added)?;
    let mut keys = Vec::with_capacity(to.keys.len());
    for (at, direction) in to.keys {
        let at = match at {
            At::Shown(i) if i < shown => i,
            At::Shown(_) => return None,
            At::Added(i) => shown + i,
        };
        keys.push((at, direction));
    }
    if to.distinct {
        // Rows are one where every column is equal.
        for at in 0..fields.len() {
            if !keys.iter().any(|(key, _)| *key == at) {
                keys.push((at, (false, None)));
            }
        }
    }
    if !keys.iter().all(|(at, _)| fields.get(*at).is_some_and(|(_, ty)| compares(ty))) {
        return None;
    }
    SORTED.fetch_add(1, Ordering::Relaxed);
    Some(Plan { query: to.query, added: to.added, keys, distinct: to.distinct })
}

/// Whether the tables `query` reads are large, and text in them is compared by
/// its bytes. Views are followed to theirs.
async fn large(database: &Arc<Database>, state: &mut SessionState, query: &str) -> bool {
    use crate::core::rql::lock_set::{cte_at, cte_items};
    use crate::core::rql::{catalog_views, collation, declared_partitions, user_types, views};
    // It is run again where it was not answered as rows, and a function may
    // write.
    if crate::core::rql::functions::has_functions(database)
        && Box::pin(crate::core::rql::functions::may_call_a_routine(database, query)).await
    {
        return false;
    }
    user_types::ensure_loaded(database).await;
    let tx = state.current_tx();
    let mut texts = vec![query.to_string()];
    let mut read: Vec<String> = Vec::new();
    // Tables read a second time: joined to themselves, it may be.
    let mut again: Vec<String> = Vec::new();
    while let Some(text) = texts.pop() {
        // An enum's values are in the order of its labels.
        if !database.types.mentioned_in(&text).is_empty()
            || crate::core::sql_scan::contains_ignore_ascii_case(&text, b"collate")
        {
            return false;
        }
        let relations = {
            let (toks, spans) = tokens_spanned(&text);
            let ctes = cte_items(&toks);
            let mut out = Vec::new();
            for relation in relation_references(&text) {
                // A `WITH` item of that name is no table.
                let at = spans.iter().position(|s| s.start >= relation.span.start).unwrap_or(0);
                if cte_at(&ctes, &relation.name, at).is_none() {
                    out.push(relation.name);
                }
            }
            out
        };
        for relation in relations {
            let name = real_name(database, state, &relation);
            if read.contains(&name) {
                again.push(name);
                continue;
            }
            read.push(name.clone());
            if database.has_table(&name) {
                continue;
            }
            match views::lookup(database, &name, tx).await {
                Ok(Some(view)) if view.rollup.is_none() => texts.push(view.definition),
                _ => return false,
            }
        }
    }
    let (mut rows, mut bytes) = (0u64, 0u64);
    // A join of small tables may give many rows: at most so many.
    let mut joined = 1u64;
    let named = read.len();
    let mut at = 0;
    while at < read.len() {
        let name = read[at].clone();
        at += 1;
        if name.starts_with("__rdb") || name.starts_with("pg_") {
            return false;
        }
        // (A view's tables are after it.)
        let Some(view) = database.schema_view(&name) else { continue };
        let fields = &view.schema().fields;
        if collation::any(fields) || collation::any_order(fields) {
            return false;
        }
        let Ok(totals) = view.stats().totals().await else { return false };
        bytes = bytes.saturating_add(totals.bytes);
        let own = totals.slots.saturating_sub(totals.deleted_since_open);
        let own = own.saturating_add(catalog_views::grouped_rows(database, &name).await.max(0) as u64);
        rows = rows.saturating_add(own);
        if at <= named {
            for _ in 0..=again.iter().filter(|again| **again == name).count() {
                joined = joined.saturating_mul(own.max(1));
            }
        }
        // A partitioned table's rows are its partitions'.
        for partition in declared_partitions::partition_names(database, &name, tx).await.unwrap_or_default() {
            if !read.contains(&partition) {
                read.push(partition);
            }
        }
    }
    (rows.max(joined) >= FROM_ROWS || bytes >= FROM_BYTES) && !user_types::enum_columns(database).iter().any(|(table, ..)| read.contains(table))
}

// ---------------------------------------------------------------- the rows

/// The rows of a cursor being made, in sorted runs.
pub(super) struct Runs {
    keys: Vec<usize>,
    directions: Vec<Direction>,
    distinct: bool,
    /// The run in memory, and each row's keys and place in it.
    rows: Vec<u8>,
    keyed: Vec<(Vec<Value>, Range<usize>)>,
    /// The runs written, one after another, and the blocks of each.
    filed: Fill,
    runs: Vec<Range<usize>>,
    most_rows: usize,
}

impl Runs {
    /// For the rows of `plan`, its files where `like`'s are.
    pub(super) fn new(plan: &Plan, like: &Fill) -> Runs {
        let (keys, directions) = plan.keys.iter().copied().unzip();
        Runs {
            keys,
            directions,
            distinct: plan.distinct,
            rows: Vec::new(),
            keyed: Vec::new(),
            filed: filed(like),
            runs: Vec::new(),
            most_rows: RUN_ROWS,
        }
    }

    pub(super) fn add(&mut self, row: &[u8]) -> Result<(), String> {
        let keys = keys_of(row, &self.keys)?;
        let from = self.rows.len();
        self.rows.extend_from_slice(row);
        self.keyed.push((keys, from..self.rows.len()));
        if self.rows.len() >= RUN_BYTES || self.keyed.len() >= self.most_rows {
            self.sort();
            let first = self.filed.kept.blocks.len();
            pour(&self.rows, &self.keyed, &mut self.filed)?;
            self.filed.put()?;
            self.runs.push(first..self.filed.kept.blocks.len());
            self.rows.clear();
            self.keyed.clear();
        }
        Ok(())
    }

    /// Sorts the run in memory; of equal rows the first is before the others.
    fn sort(&mut self) {
        let directions = &self.directions;
        self.keyed.sort_by(|a, b| compare_key_values(&a.0, &b.0, directions));
        if self.distinct {
            self.keyed.dedup_by(|b, a| compare_key_values(&a.0, &b.0, directions).is_eq());
        }
    }

    /// Puts every row, in order, `into` the cursor's own.
    pub(super) async fn finish(mut self, into: &mut Fill) -> Result<(), String> {
        self.sort();
        if self.runs.is_empty() {
            return pour(&self.rows, &self.keyed, into);
        }
        let first = self.filed.kept.blocks.len();
        pour(&self.rows, &self.keyed, &mut self.filed)?;
        self.filed.put()?;
        self.runs.push(first..self.filed.kept.blocks.len());
        self.rows = Vec::new();
        self.keyed = Vec::new();
        while self.runs.len() > FAN {
            let mut next = filed(&self.filed);
            let mut runs = Vec::with_capacity(self.runs.len().div_ceil(FAN));
            for group in self.runs.chunks(FAN) {
                let first = next.kept.blocks.len();
                Merge::of(&self.keys, &self.directions, self.distinct, &mut self.filed.kept, group)?.run(&mut next).await?;
                next.put()?;
                runs.push(first..next.kept.blocks.len());
            }
            // (The file merged from goes here.)
            self.filed = next;
            self.runs = runs;
        }
        Merge::of(&self.keys, &self.directions, self.distinct, &mut self.filed.kept, &self.runs)?.run(into).await
    }
}

/// A place for runs, all of it in a file.
fn filed(like: &Fill) -> Fill {
    Fill { room: 0, dir: like.dir.clone(), shared: like.shared, ..Fill::default() }
}

fn pour(rows: &[u8], keyed: &[(Vec<Value>, Range<usize>)], into: &mut Fill) -> Result<(), String> {
    keyed.iter().try_for_each(|(_, at)| into.add(&rows[at.clone()]))
}

/// The values of a serialized row's columns `keys`.
fn keys_of(row: &[u8], keys: &[usize]) -> Result<Vec<Value>, String> {
    let damaged = |e: io::Error| format!("internal error: damaged result ({e})");
    let mut out = vec![Value::Null; keys.len()];
    let mut found = 0;
    for (i, cell) in serialized_cells(row).map_err(damaged)?.enumerate() {
        let cell = cell.map_err(damaged)?;
        for (value, _) in out.iter_mut().zip(keys).filter(|(_, key)| **key == i) {
            found += 1;
            if cell.column_type != DbType::NULL {
                *value = Value::Data { bytes: cell.data.to_vec(), db_type: cell.column_type.clone() };
            }
        }
        if found == keys.len() {
            return Ok(out);
        }
    }
    Err("internal error: a row of the cursor's query lacks a column it is ordered by".to_string())
}

/// One run being read.
struct Head {
    blocks: Range<usize>,
    bytes: StdArc<Vec<u8>>,
    /// The row it is at, and its keys.
    row: Range<usize>,
    keys: Vec<Value>,
}

struct Merge<'a> {
    columns: &'a [usize],
    directions: &'a [Direction],
    distinct: bool,
    from: &'a mut Kept,
    heads: Vec<Head>,
    /// The runs with rows left, the one whose row is next at the end.
    order: Vec<usize>,
}

impl<'a> Merge<'a> {
    fn of(columns: &'a [usize], directions: &'a [Direction], distinct: bool, from: &'a mut Kept, runs: &[Range<usize>]) -> Result<Self, String> {
        let heads = runs
            .iter()
            .map(|blocks| Head { blocks: blocks.clone(), bytes: StdArc::default(), row: 0..0, keys: Vec::new() })
            .collect::<Vec<_>>();
        let mut merge = Merge { columns, directions, distinct, from, order: Vec::with_capacity(heads.len()), heads };
        for i in 0..merge.heads.len() {
            if merge.advance(i)? {
                merge.place(i);
            }
        }
        Ok(merge)
    }

    /// Moves run `i` to its next row; whether it has one.
    fn advance(&mut self, i: usize) -> Result<bool, String> {
        let head = &mut self.heads[i];
        let mut at = head.row.end;
        while at >= head.bytes.len() {
            let Some(block) = head.blocks.next() else { return Ok(false) };
            head.bytes = self.from.block(block)?;
            at = 0;
        }
        let row = serialized_rows(&head.bytes[at..])
            .next()
            .ok_or("a cursor's rows are missing")?
            .map_err(|e| format!("internal error: damaged result ({e})"))?;
        let end = at + row.len();
        head.keys = keys_of(row, self.columns)?;
        head.row = at..end;
        Ok(true)
    }

    /// Puts run `i` in its place by the row it is at; of equal ones the
    /// earlier run's is next.
    fn place(&mut self, i: usize) {
        let (heads, directions) = (&self.heads, self.directions);
        let after = |j: &usize| compare_key_values(&heads[*j].keys, &heads[i].keys, directions).then(j.cmp(&i)) == Order::Greater;
        let at = self.order.partition_point(after);
        self.order.insert(at, i);
    }

    async fn run(mut self, into: &mut Fill) -> Result<(), String> {
        let mut given: Option<Vec<Value>> = None;
        let mut turn = 0;
        while let Some(i) = self.order.pop() {
            let head = &self.heads[i];
            let again = self.distinct
                && given.as_ref().is_some_and(|given| compare_key_values(given, &head.keys, self.directions).is_eq());
            if !again {
                into.add(&head.bytes[head.row.clone()])?;
                if self.distinct {
                    given = Some(head.keys.clone());
                }
            }
            turn += head.row.len();
            if self.advance(i)? {
                self.place(i);
            }
            if turn >= TURN {
                turn = 0;
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(query: &str) -> Option<(String, Vec<(At, Direction)>, bool)> {
        unsorted(query, 0).map(|u| (u.query, u.keys, u.distinct))
    }

    #[test]
    fn a_query_is_run_without_its_order() {
        use At::*;
        let up = (false, None);
        let down = (true, None);
        let is = |query: &str, runs: &str, keys: &[(At, Direction)], distinct: bool| {
            assert_eq!(read(query), Some((runs.to_string(), keys.to_vec(), distinct)), "{query}");
        };
        is("SELECT id, n FROM t ORDER BY n", "SELECT id, n FROM t", &[(Shown(1), up)], false);
        is("SELECT id, n FROM t ORDER BY 2 DESC, t.id;", "SELECT id, n, t.id AS __key_0 FROM t", &[(Shown(1), down), (Added(0), up)], false);
        is("SELECT * FROM t ORDER BY a + 1 NULLS FIRST", "SELECT *, a + 1 AS __key_0 FROM t", &[(Added(0), (false, Some(true)))], false);
        is("SELECT a.x y FROM a JOIN b ON a.i = b.i ORDER BY y DESC NULLS LAST", "SELECT a.x y FROM a JOIN b ON a.i = b.i", &[(Shown(0), (true, Some(false)))], false);
        is("SELECT v FROM t ORDER BY w", "SELECT v, w AS __key_0 FROM t", &[(Added(0), up)], false);
        is("SELECT a, 1 FROM t UNION ALL SELECT b, 2 FROM u ORDER BY a", "SELECT a, 1 FROM t UNION ALL SELECT b, 2 FROM u", &[(Shown(0), up)], false);
        is("(SELECT a FROM t) UNION ALL (SELECT b FROM u ORDER BY b LIMIT 1) ORDER BY 1", "(SELECT a FROM t) UNION ALL (SELECT b FROM u ORDER BY b LIMIT 1)", &[(Shown(0), up)], false);
        is("SELECT a FROM t UNION SELECT b FROM u UNION DISTINCT SELECT 1", "SELECT a FROM t UNION ALL SELECT b FROM u UNION ALL SELECT 1", &[], true);
        is("SELECT a FROM t INTERSECT SELECT b FROM u ORDER BY 1", "SELECT a FROM t INTERSECT SELECT b FROM u", &[(Shown(0), up)], false);
        is("WITH w AS (SELECT 1 AS a ORDER BY 1) SELECT a FROM w ORDER BY a", "WITH w AS (SELECT 1 AS a ORDER BY 1) SELECT a FROM w", &[(Shown(0), up)], false);
        is("SELECT a IS DISTINCT FROM b AS c FROM t ORDER BY c", "SELECT a IS DISTINCT FROM b AS c FROM t", &[(Shown(0), up)], false);
        let distinct = read("SELECT DISTINCT a, b FROM t ORDER BY b").unwrap();
        assert_eq!((distinct.1, distinct.2), (vec![(Shown(1), up)], true));
        assert!(!distinct.0.contains("DISTINCT"), "{}", distinct.0);
    }

    #[test]
    fn what_is_not_ordered_here_is_left() {
        for query in [
            "SELECT id FROM t",
            "SELECT id FROM t UNION ALL SELECT id FROM u",
            "SELECT id FROM t ORDER BY id LIMIT 3",
            "SELECT id FROM t ORDER BY id FOR UPDATE",
            "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a",
            "SELECT DISTINCT a FROM t ORDER BY b",
            "SELECT a, count(*) FROM t GROUP BY a ORDER BY 2",
            "SELECT rank() OVER (ORDER BY a) FROM t ORDER BY 1",
            "SELECT id FROM t ORDER BY 2",
            "SELECT * FROM t ORDER BY 1",
            "SELECT *, a + 1 AS q FROM t ORDER BY q",
            "SELECT id FROM t ORDER BY 'x'",
            "SELECT id FROM t ORDER BY id USING >",
            "SELECT id FROM t ORDER BY n COLLATE \"C\"",
            "SELECT lower(n) FROM t ORDER BY lower",
            "SELECT a, b AS a FROM t ORDER BY a",
            "SELECT a FROM t UNION ALL SELECT b FROM u ORDER BY a + 1",
            "SELECT a FROM t UNION SELECT b FROM u UNION ALL SELECT c FROM w",
        ] {
            assert_eq!(read(query), None, "{query}");
        }
        // A column of the cursor's own has no place a query can name.
        assert_eq!(unsorted("SELECT id, t.id AS __row_0 FROM t ORDER BY 2", 1), None);
    }

    fn row(cells: &[Option<i64>]) -> Vec<u8> {
        let mut columns = crate::core::row::row::RowColumns::new();
        for cell in cells {
            let bytes = cell.map(i64::to_le_bytes);
            let value: &[u8] = bytes.as_ref().map_or(&[], |b| b);
            let mut data = crate::memory_pool::MEMORY_POOL.acquire(value.len());
            data.into_slice_mut().copy_from_slice(value);
            columns.push(Column { schema_id: 0, data, column_type: if cell.is_some() { DbType::I64 } else { DbType::NULL } });
        }
        let mut out = Vec::new();
        Row { position: 0, columns, length: 0 }.extend_serialized(&mut out);
        out
    }

    /// Runs of three rows, so that they are merged twice.
    #[tokio::test]
    async fn runs_are_merged_in_order() {
        for distinct in [false, true] {
            let plan = Plan { query: String::new(), added: 0, keys: vec![(0, (true, None)), (1, (false, None))], distinct };
            let mut runs = Runs::new(&plan, &Fill::default());
            runs.most_rows = 3;
            let mut expected = Vec::new();
            for i in 0..1000i64 {
                let cells = [(i % 7 != 0).then_some(i * 31 % 50), Some(i % 4)];
                runs.add(&row(&cells)).unwrap();
                expected.push(cells);
            }
            assert!(runs.runs.len() > FAN);
            // Descending has its NULLs first.
            expected.sort_by_key(|c| (c[0].is_some(), std::cmp::Reverse(c[0]), c[1]));
            if distinct {
                expected.dedup();
            }
            let mut into = Fill { room: 1 << 20, ..Fill::default() };
            runs.finish(&mut into).await.unwrap();
            into.put().unwrap();
            assert_eq!(into.kept.count, expected.len() as u64);
            let mut given = Vec::new();
            for i in 0..into.kept.blocks.len() {
                let bytes = into.kept.block(i).unwrap();
                for span in serialized_rows(&bytes) {
                    given.extend_from_slice(span.unwrap());
                }
            }
            assert!(given == expected.iter().flat_map(|c| row(c)).collect::<Vec<u8>>());
        }
    }
}
