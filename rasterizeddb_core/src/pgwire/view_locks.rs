//! `SELECT … FOR UPDATE | SHARE` over a view, a derived table or several
//! partitions of a table: PostgreSQL locks the rows of the tables it reads,
//! at every depth.
//!
//! A view's rows are no table's, so the keys of the rows under them are read
//! beside them ([`export`]): each table a view's `FROM` reads gives its
//! primary key as columns of names of its own. Then, in one transaction (the
//! statement's own outside a block):
//!
//! 1. the query is read without its clause, for those keys;
//! 2. each table's rows are locked by them, with the clause's `NOWAIT` or
//!    `SKIP LOCKED`;
//! 3. the query is read again, of those keys alone. A row changed while its
//!    lock was waited for is read as it is now, or not at all, as
//!    PostgreSQL's recheck has it.
//!
//! Under a `LIMIT` rows are taken in the query's order until there are
//! enough: one that was locked elsewhere, or that no longer belongs, is
//! followed by the next. That is what a job queue behind a view asks for.
//!
//! A column-only table is taken to have no key. Its rows are named by their values in every
//! column that compares as it is stored, and one that says there is a row
//! ([`Base::by_values`]): so are those of a join it is read in, whose rows
//! another table's are locked by key.
//!
//! Inside another statement such a query is run first, once, and stands there
//! as the rows it gave ([`inside`]).
//!
//! A table without a key has nothing to name one row by. It is locked as a
//! whole instead (`LOCK TABLE`, in SHARE mode for a shared clause and in
//! EXCLUSIVE for the others) before anything is read: no row is left unlocked,
//! and rows that were not read are held too. So a query of one, alone or in a
//! join, is run here as well, and a join of tables with keys of several
//! columns or with `SKIP LOCKED`.
//!
//! Under a `LIMIT` a join of tables with keys is read here too: locked ahead
//! of it, every row it reads was held and not those it gives. Several clauses
//! that ask different things of the same relations are told apart by the name
//! each relation has ([`split`]).
//!
//! Also here: a name after `OF` that the `FROM` does not have, and what
//! PostgreSQL refuses a clause over ([`named`]).

use super::trigger_exec::{Failure, cast_of, failure, field, literal, query_resolved, query_resolved_in, visible_fields};
use super::*;
use crate::core::row::schema::SchemaField;
use crate::core::rql::lock_set::{self, Tok, is_kw};
use crate::core::rql::row_lock::{LockStrength, LockWait, RowLock, SET_OPERATIONS, split_locking_clause};
use crate::core::rql::views::{self, ViewKind, quote_ident};
use crate::core::sql_scan::{LockingClause, fold_core_statement};
use std::collections::{HashMap, HashSet};
use std::ops::Range;

/// How deep views over views are followed, as `views::expand` does.
const MAX_DEPTH: usize = 32;

/// The keys one lock statement names, and the most that are named in the
/// query read again: past it the text would be megabytes, and the rows that
/// were locked are picked out of all it reads.
const KEYS_AT_ONCE: usize = 500;
const MOST_NAMED: usize = if cfg!(test) { 1_000 } else { 50_000 };

/// As many, where one column tells the rows of a table without a key apart:
/// each statement looks through the whole table.
const DECIDED_AT_ONCE: usize = 50_000;

/// What stands in a `FROM`.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Source {
    Relation(String),
    /// A derived table: its query, by where it is written.
    Query(Range<usize>),
    /// A function's rows, or a `VALUES`.
    Function,
}

#[derive(Debug, Clone)]
pub(super) struct Item {
    pub(super) source: Source,
    /// The name its columns go by.
    pub(super) label: String,
    /// The relation's name, or the derived table with its parentheses.
    pub(super) span: Range<usize>,
    pub(super) aliased: bool,
    /// On the side of an outer join that may have no row.
    pub(super) nullable: bool,
}

/// Whether `stmt` may have a locking clause: all that another statement pays.
pub(super) fn may_lock(stmt: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case as has;
    has(stmt, b"for") && (has(stmt, b"update") || has(stmt, b"share"))
}

/// The items of the `FROM` list `toks[range]`; `None` for one that is not
/// read here (a join in parentheses).
pub(super) fn items(toks: &[Tok<'_>], spans: &[Range<usize>], range: Range<usize>) -> Option<Vec<Item>> {
    items_of(toks, spans, range, false)
}

/// [`items`], with those of a join in parentheses that has no name of its own
/// if `nested`.
fn items_of(toks: &[Tok<'_>], spans: &[Range<usize>], range: Range<usize>, nested: bool) -> Option<Vec<Item>> {
    crate::core::stack_limit::must();
    let is = |i: usize, kw: &str| i < range.end && is_kw(&toks[i], kw);
    let mut out: Vec<Item> = Vec::new();
    // Where the joins of this item of the list began, and whether what comes
    // next may have no row.
    let mut joined = 0;
    let mut nullable = false;
    let mut i = range.start;
    loop {
        while is(i, "ONLY") || is(i, "LATERAL") {
            i += 1;
        }
        let next;
        // A join in parentheses: its own items, on the side it stands.
        let opens_a_query = ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|kw| is(i + 1, kw));
        if nested && toks.get(i).filter(|_| i < range.end)? == &Tok::Punct('(') && !opens_a_query && !holds_a_query(toks, i) {
            let past = lock_set::past_parens(toks, i);
            if past > range.end || past < i + 2 || lock_set::skip_alias(toks, past).min(range.end) > past {
                return None;
            }
            let mut inner = items_of(toks, spans, i + 1..past - 1, true)?;
            inner.iter_mut().for_each(|item| item.nullable |= nullable);
            out.append(&mut inner);
            match on_from(toks, past, &range, &mut out, &mut joined, &mut nullable) {
                Next::End => return Some(out),
                Next::Item(at) => i = at,
                Next::Unread => return None,
            }
            continue;
        }
        let (source, name, span) = if toks.get(i).filter(|_| i < range.end)? == &Tok::Punct('(') {
            let past = lock_set::past_parens(toks, i);
            if past > range.end {
                return None;
            }
            next = past;
            let source = if is(i + 1, "SELECT") || is(i + 1, "WITH") {
                Source::Query(spans[i + 1].start..spans[past - 2].end)
            } else if is(i + 1, "VALUES") {
                Source::Function
            } else {
                return None;
            };
            (source, String::new(), spans[i].start..spans[past - 1].end)
        } else {
            let (name, start, after) = lock_set::relation_span_at(toks, i)?;
            if toks.get(after) == Some(&Tok::Punct('(')) {
                next = lock_set::past_parens(toks, after);
                (Source::Function, name, spans[start].start..spans[next - 1].end)
            } else {
                next = after;
                (Source::Relation(name.clone()), name, spans[start].start..spans[after - 1].end)
            }
        };
        let after = lock_set::skip_alias(toks, next).min(range.end);
        let label = lock_set::label_of(&toks[..range.end], next, &name);
        out.push(Item { source, label, span, aliased: after > next, nullable });
        match on_from(toks, after, &range, &mut out, &mut joined, &mut nullable) {
            Next::End => return Some(out),
            Next::Item(at) => i = at,
            Next::Unread => return None,
        }
    }
}

/// Whether the parentheses at `toks[open]` hold a query in more of them:
/// `((SELECT 1))`.
fn holds_a_query(toks: &[Tok<'_>], open: usize) -> bool {
    let first = toks[open..].iter().find(|t| **t != Tok::Punct('('));
    first.is_some_and(|t| ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|kw| is_kw(t, kw))) && {
        // (`((SELECT 1) a JOIN b ON …)` is a join.)
        let inner = open + 1;
        toks.get(inner) == Some(&Tok::Punct('(')) && lock_set::past_parens(toks, inner) + 1 == lock_set::past_parens(toks, open)
    }
}

/// What follows an item of a `FROM` list.
enum Next {
    End,
    Item(usize),
    Unread,
}

/// On from the item that ends before `after` to the next one, past a comma or
/// a join: `joined` is where the joins of this item of the list began in
/// `out`, and `nullable` whether what comes next may have no row.
fn on_from(toks: &[Tok<'_>], after: usize, range: &Range<usize>, out: &mut [Item], joined: &mut usize, nullable: &mut bool) -> Next {
    let is = |i: usize, kw: &str| i < range.end && is_kw(&toks[i], kw);
    let at = lock_set::find_at_depth(toks, after..range.end, |i| is(i, "JOIN"));
    let comma = comma_after(toks, after..range.end);
    match (at, comma) {
        (None, None) => Next::End,
        (Some(join), comma) if comma.is_none_or(|c| join < c) => {
            let kind = if join > after && is(join - 1, "OUTER") { join - 1 } else { join };
            let side = |kw: &str| kind > after && is(kind - 1, kw);
            if side("RIGHT") || side("FULL") {
                out[*joined..].iter_mut().for_each(|item| item.nullable = true);
            }
            *nullable = side("LEFT") || side("FULL");
            Next::Item(join + 1)
        }
        (_, Some(comma)) => {
            *joined = out.len();
            *nullable = false;
            Next::Item(comma + 1)
        }
        (Some(_), None) => Next::Unread,
    }
}

/// A `NATURAL` join: its word, where its right side ends with its alias, and
/// the columns it joins by.
pub(super) struct Natural {
    pub(super) word: Range<usize>,
    pub(super) after: usize,
    pub(super) columns: Vec<String>,
}

/// The columns a `*` over the `FROM` list `toks[range]` of `items` gives when
/// joins merge some of them, in PostgreSQL's order and as they are written in
/// a select list, and its `NATURAL` joins. `columns` are each item's own.
/// `joined`: the list stands over the joins themselves, where a merged column
/// has a bare name.
/// `None` where a name cannot be told.
pub(super) fn merged_columns(
    toks: &[Tok<'_>],
    spans: &[Range<usize>],
    range: Range<usize>,
    items: &[Item],
    columns: &[Vec<String>],
    joined: bool,
) -> Option<(Vec<String>, Vec<Natural>)> {
    struct Column {
        name: String,
        written: String,
        merged: bool,
    }
    let is = |i: usize, kw: &str| i < range.end && toks.get(i).is_some_and(|t| is_kw(t, kw));
    let at = |byte: usize| spans.partition_point(|s| s.start < byte);
    let mut done: Vec<Column> = Vec::new();
    // What the joins so far of this item of the list give.
    let mut group: Vec<Column> = Vec::new();
    let mut naturals = Vec::new();
    for (item, own) in items.iter().zip(columns) {
        let label = bare(&item.label);
        let right: Vec<Column> = own
            .iter()
            .map(|c| Column { name: c.clone(), written: format!("{label}.{}", quote_ident(c)), merged: false })
            .collect();
        let mut before = at(item.span.start);
        while before > range.start && (is(before - 1, "ONLY") || is(before - 1, "LATERAL")) {
            before -= 1;
        }
        if before == range.start || !is(before - 1, "JOIN") {
            done.append(&mut group);
            group = right;
            continue;
        }
        let mut kind = before - 1;
        if kind > range.start && is(kind - 1, "OUTER") {
            kind -= 1;
        }
        let side = |kw: &str| kind > range.start && is(kind - 1, kw);
        let (rights, both) = (side("RIGHT"), side("FULL"));
        if rights || both || side("LEFT") || side("INNER") || side("CROSS") {
            kind -= 1;
        }
        let after = lock_set::skip_alias(toks, at(item.span.end)).min(range.end);
        let names: Vec<String> = if kind > range.start && is(kind - 1, "NATURAL") {
            let names: Vec<String> = group.iter().filter(|l| right.iter().any(|r| r.name == l.name)).map(|l| l.name.clone()).collect();
            naturals.push(Natural { word: spans[kind - 1].clone(), after: spans[after - 1].end, columns: names.clone() });
            names
        } else if is(after, "USING") {
            let close = lock_set::past_parens(toks, after + 1);
            toks[after + 2..close.saturating_sub(1).max(after + 2)]
                .iter()
                .filter_map(|t| match t {
                    Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
                    _ => None,
                })
                .collect()
        } else {
            Vec::new()
        };
        let mut all = Vec::with_capacity(group.len() + right.len());
        for name in &names {
            let mut of_left = group.iter().filter(|c| c.name == *name);
            let mut of_right = right.iter().filter(|c| c.name == *name);
            let (Some(l), None, Some(r), None) = (of_left.next(), of_left.next(), of_right.next(), of_right.next()) else { return None };
            let written = if both {
                format!("COALESCE({}, {})", l.written, r.written)
            } else if rights {
                r.written.clone()
            } else {
                l.written.clone()
            };
            all.push(Column { name: name.clone(), written, merged: true });
        }
        all.extend(group.into_iter().chain(right).filter(|c| !names.contains(&c.name)));
        group = all;
    }
    done.append(&mut group);
    let written = done
        .iter()
        .map(|c| {
            // (By its bare name it has the type both sides are read as.)
            if joined && c.merged && done.iter().filter(|other| other.name == c.name).count() == 1 {
                quote_ident(&c.name)
            } else if c.merged {
                format!("{} AS {}", c.written, quote_ident(&c.name))
            } else {
                c.written.clone()
            }
        })
        .collect();
    Some((written, naturals))
}

fn comma_after(toks: &[Tok<'_>], range: Range<usize>) -> Option<usize> {
    let mut depth = 0usize;
    for i in range {
        match toks[i] {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 => return Some(i),
            _ => {}
        }
    }
    None
}

/// Where the parts of one `SELECT` are written.
#[derive(Debug)]
struct Parts {
    /// The `WITH` before it and its `SELECT`.
    head: Range<usize>,
    list: Range<usize>,
    /// Its `FROM` list; empty without one.
    from: Range<usize>,
    condition: Range<usize>,
    /// From `ORDER` on, and from `LIMIT`, `OFFSET` or `FETCH`.
    order: Range<usize>,
    cut: Range<usize>,
    items: Vec<Item>,
    /// Joined by `USING` or `NATURAL`: `*` gives a column of both once.
    merges_columns: bool,
}

pub(super) const TAIL: &[&str] = &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];

/// Reads `text`, a `SELECT` without a locking clause; `Ok(None)` for what is
/// not one, and as an error what its rows are no table's for, as PostgreSQL's
/// refusal names it.
fn parts(text: &str) -> Result<Option<Parts>, &'static str> {
    let (toks, spans) = lock_set::tokens_spanned(text);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let mut end = toks.len();
    while end > 0 && toks[end - 1] == Tok::Punct(';') {
        end -= 1;
    }
    let find = |from: usize, words: &[&str]| lock_set::find_at_depth(&toks, from..end, |i| words.iter().any(|w| is(i, w)));
    let main = if is(0, "SELECT") {
        0
    } else if is(0, "WITH") {
        match find(1, &["SELECT"]) {
            Some(at) => at,
            None => return Ok(None),
        }
    } else {
        return Ok(None);
    };
    let list = main + 1;
    if find(list, &["UNION", "INTERSECT", "EXCEPT", "INTO"]).is_some() {
        return Ok(None);
    }
    if is(list, "DISTINCT") {
        return Err("DISTINCT clause");
    }
    let from = lock_set::find_at_depth(&toks, list..end, |i| is(i, "FROM") && !is(i - 1, "DISTINCT"));
    let after = from.map_or(list, |f| f + 1);
    let tail = find(after, TAIL).unwrap_or(end);
    // A derived table's own clause, under that of the query around it.
    if find(tail, &["FOR"]).is_some() {
        return Ok(None);
    }
    if find(tail, &["GROUP"]).is_some() {
        return Err("GROUP BY clause");
    }
    if find(tail, &["HAVING"]).is_some() {
        return Err("HAVING clause");
    }
    let list_end = from.unwrap_or(tail);
    let bytes = |r: Range<usize>| -> Range<usize> {
        if r.is_empty() {
            let at = r.start.checked_sub(1).map_or(0, |i| spans[i].end);
            at..at
        } else {
            spans[r.start].start..spans[r.end - 1].end
        }
    };
    if find(tail, &["WINDOW"]).is_some() || lock_set::find_at_depth(&toks, list..list_end, |i| is(i, "OVER")).is_some() {
        return Err("window functions");
    }
    if !crate::core::rql::lexer_query::find_aggregate_calls(&text[bytes(list..list_end)]).is_empty() {
        return Err("aggregate functions");
    }
    let order = find(tail, &["ORDER"]);
    let cut = find(tail, &["LIMIT", "OFFSET", "FETCH"]);
    let rest = order.or(cut).unwrap_or(end);
    let condition = if is(tail, "WHERE") && tail < end { tail + 1..rest } else { rest..rest };
    let from = if from.is_some() { after..tail } else { tail..tail };
    let list_items = if from.is_empty() { Some(Vec::new()) } else { items_of(&toks, &spans, from.clone(), true) };
    let Some(items) = list_items else { return Ok(None) };
    let merges = |i: usize| is(i, "USING") || is(i, "NATURAL");
    let within = |i: usize| items.iter().any(|item| item.span.contains(&spans[i].start));
    let merges_columns = lock_set::find_at_depth(&toks, from.clone(), merges).is_some() || from.clone().any(|i| merges(i) && !within(i));
    Ok(Some(Parts {
        head: 0..spans[main].end,
        list: bytes(list..list_end),
        from: bytes(from),
        condition: bytes(condition),
        order: bytes(order.map_or(end..end, |o| o..cut.unwrap_or(end))),
        cut: bytes(cut.map_or(end..end, |c| c..end)),
        items,
        merges_columns,
    }))
}

/// The clause at `toks[i]`, as PostgreSQL names it, and the token past its
/// strength.
fn clause_at(toks: &[Tok<'_>], i: usize) -> Option<(&'static str, usize)> {
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    if !is(i, "FOR") {
        return None;
    }
    if is(i + 1, "UPDATE") {
        Some(("FOR UPDATE", i + 2))
    } else if is(i + 1, "SHARE") {
        Some(("FOR SHARE", i + 2))
    } else if is(i + 1, "KEY") && is(i + 2, "SHARE") {
        Some(("FOR KEY SHARE", i + 3))
    } else if is(i + 1, "NO") && is(i + 2, "KEY") && is(i + 3, "UPDATE") {
        Some(("FOR NO KEY UPDATE", i + 4))
    } else {
        None
    }
}

/// The names after the `OF` at `toks[i]`, and whether one has a schema.
fn names_of(toks: &[Tok<'_>], mut i: usize) -> Option<(Vec<String>, bool)> {
    if !toks.get(i).is_some_and(|t| is_kw(t, "OF")) {
        return None;
    }
    let (mut names, mut qualified) = (Vec::new(), false);
    loop {
        i += 1;
        let Some(Tok::Word { text, quoted }) = toks.get(i) else { break };
        names.push(lock_set::column_key(text, *quoted));
        i += 1;
        while toks.get(i) == Some(&Tok::Punct('.')) {
            qualified = true;
            i += 2;
        }
        if toks.get(i) != Some(&Tok::Punct(',')) {
            break;
        }
    }
    Some((names, qualified))
}

/// What the rows of the query `toks[query]` are, where they are no table's:
/// PostgreSQL's words for what a locking clause is not allowed with.
fn rows_of_no_table(stmt: &str, toks: &[Tok<'_>], spans: &[Range<usize>], query: Range<usize>) -> Option<&'static str> {
    let is = |i: usize, kw: &str| i < query.end && is_kw(&toks[i], kw);
    let find = |from: usize, words: &[&str]| lock_set::find_at_depth(toks, from..query.end, |i| words.iter().any(|w| is(i, w)));
    let select = find(query.start, &["SELECT"])?;
    if find(select, &["UNION", "INTERSECT", "EXCEPT"]).is_some() {
        return Some(SET_OPERATIONS);
    }
    if is(select + 1, "DISTINCT") {
        return Some("DISTINCT clause");
    }
    let from = from_at(toks, select + 1..query.end);
    let tail = find(from.unwrap_or(select) + 1, TAIL).unwrap_or(query.end);
    if find(tail, &["GROUP"]).is_some() {
        return Some("GROUP BY clause");
    }
    if find(tail, &["HAVING"]).is_some() {
        return Some("HAVING clause");
    }
    let list = select + 1..from.unwrap_or(tail);
    let written = match (spans.get(list.start), list.end.checked_sub(1).and_then(|last| spans.get(last))) {
        (Some(first), Some(last)) if !list.is_empty() => &stmt[first.start..last.end],
        _ => "",
    };
    if lock_set::find_at_depth(toks, list, |i| is(i, "OVER")).is_some() {
        return Some("window functions");
    }
    // (A subquery's in the list is that query's own.)
    if crate::core::sql_scan::contains_aggregate_call(written)
        && crate::core::sql_scan::contains_aggregate_call(&without_queries(written))
    {
        return Some("aggregate functions");
    }
    let gives_rows = |item: &str| {
        ["unnest", "generate_series", "generate_subscripts", "regexp_split_to_table", "string_to_table", "json_array_elements",
         "jsonb_array_elements", "json_object_keys", "jsonb_object_keys"]
            .iter()
            .any(|f| item.get(..f.len()).is_some_and(|w| w.eq_ignore_ascii_case(f)) && item[f.len()..].trim_start().starts_with('('))
    };
    let mut calls = crate::core::sql_scan::split_top_level(written, b',').into_iter().map(str::trim);
    calls.any(gives_rows).then_some("set-returning functions in the target list")
}

/// `list` with the queries in parentheses taken out of it.
fn without_queries(list: &str) -> String {
    let mut out = String::with_capacity(list.len());
    let bytes = list.as_bytes();
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let inner = list[i..].strip_prefix('(').map(|rest| rest.trim_start());
        if inner.is_some_and(|inner| ["SELECT", "WITH", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inner, w)))
            && let Some(close) = crate::core::sql_scan::matching_close(list, i)
        {
            out.push_str(&list[copied..i]);
            out.push_str("(1)");
            i = close + 1;
            copied = i;
            continue;
        }
        i += 1;
        while !list.is_char_boundary(i) {
            i += 1;
        }
    }
    out.push_str(&list[copied..]);
    out
}

/// Which of `items`, those of the `FROM` list `toks[from]`, may have no row
/// under the condition `toks[condition]` (`nullable_locks`).
fn left_empty(
    database: &Database,
    (toks, spans): (&[Tok<'_>], &[Range<usize>]),
    items: &[Item],
    from: Range<usize>,
    condition: Range<usize>,
    is_cte: &dyn Fn(&str) -> bool,
) -> Option<std::collections::BTreeSet<usize>> {
    let columns = |item: &Item| -> Option<Vec<String>> {
        let Source::Relation(name) = &item.source else { return None };
        if is_cte(name) {
            return None;
        }
        Some(crate::core::rql::wire_types::table(database, name)?.into_iter().map(|(name, _)| name).collect())
    };
    let rels: Vec<nullable_locks::Rel> = items
        .iter()
        .map(|item| nullable_locks::Rel {
            label: item.label.clone(),
            at: spans.partition_point(|s| s.start < item.span.start),
            columns: columns(item),
        })
        .collect();
    nullable_locks::without_rows(toks, &rels, from, condition, &|name| database.functions.may_hold(name))
}

/// PostgreSQL's refusal of a locking clause, anywhere in `stmt`, whose `OF`
/// names what its query's `FROM` does not have, or that is over what has no
/// rows to lock. The names were not looked at: every row was locked, or none.
pub(super) fn named(database: &Database, stmt: &str) -> Option<Failure> {
    if !may_lock(stmt) || !crate::core::sql_scan::names_a_locking_clause(stmt) {
        return None;
    }
    // (MySQL and SQL Server lock what a DISTINCT or an aggregate reads.)
    let strict = !crate::core::statement_clock::front_end();
    let folded = fold_core_statement(stmt);
    let stmt: &str = &folded;
    let head = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    // A view's query is read and not run: what only running it refuses stands.
    let defines = crate::core::sql_scan::starts_with_keyword(head, "CREATE") && views::parse_view_statement(stmt).is_some();
    if !defines
        && !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "VALUES", "("].iter().any(|w| match *w {
            "(" => head.starts_with('('),
            w => crate::core::sql_scan::starts_with_keyword(head, w),
        })
    {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let mut ctes = None;
    for at in 0..toks.len() {
        let Some((clause, past)) = clause_at(&toks, at) else { continue };
        if at > 0 && matches!(toks[at - 1], Tok::Punct('(' | ',' | '.')) {
            continue;
        }
        let mut query = lock_set::query_around(&toks, at);
        // (`CREATE VIEW v AS SELECT …`.)
        if defines && query.start == 0 {
            let Some(select) = lock_set::find_at_depth(&toks, 0..at, |i| is(i, "SELECT") || is(i, "WITH") || is(i, "VALUES")) else { continue };
            query.start = select;
        }
        if is(query.start, "VALUES") {
            return Some(("0A000".into(), format!("{clause} cannot be applied to VALUES")));
        }
        // An `INSERT … SELECT … FOR UPDATE` has its query's own; a clause
        // after one in parentheses is read there by now (`locks_inside`).
        if !(is(query.start, "SELECT") || is(query.start, "WITH") || is(query.start, "INSERT")) {
            continue;
        }
        if strict && let Some(what) = rows_of_no_table(stmt, &toks, &spans, query.clone()) {
            return Some(("0A000".into(), format!("{clause} is not allowed with {what}")));
        }
        let of = names_of(&toks, past);
        if strict && !defines && let Some(from) = from_at(&toks, query.start..at) {
            let end = lock_set::find_at_depth(&toks, from + 1..at, |i| TAIL.iter().any(|w| is(i, w))).unwrap_or(at);
            let wanted = of.as_ref().map(|(names, _)| names);
            let found = items_of(&toks, &spans, from + 1..end, true).unwrap_or_default();
            let mut locked = |item: &&Item| {
                item.nullable && item.source != Source::Function && wanted.is_none_or(|names| names.contains(&item.label)) && {
                    let ctes = ctes.get_or_insert_with(|| lock_set::cte_items(&toks));
                    !matches!(&item.source, Source::Relation(name) if lock_set::cte_at(ctes, name, from).is_some())
                }
            };
            if found.iter().any(|item| locked(&item)) {
                let rest = lock_set::find_at_depth(&toks, end..at, |i| ["ORDER", "LIMIT", "OFFSET", "FETCH"].iter().any(|w| is(i, w))).unwrap_or(at);
                let condition = if is(end, "WHERE") && end < rest { end + 1..rest } else { rest..rest };
                let ctes = lock_set::cte_items(&toks);
                let is_cte = |name: &str| lock_set::cte_at(&ctes, name, from).is_some();
                let empty = left_empty(database, (&toks, &spans), &found, from + 1..end, condition, &is_cte);
                if found.iter().enumerate().any(|(n, item)| locked(&item) && empty.as_ref().is_none_or(|empty| empty.contains(&n))) {
                    return Some(("0A000".into(), format!("{clause} cannot be applied to the nullable side of an outer join")));
                }
            }
        }
        let Some((names, qualified)) = of else { continue };
        if qualified {
            return Some(("42601".into(), format!("{clause} must specify unqualified relation names")));
        }
        let Some(from) = from_at(&toks, query.start..at) else { continue };
        let end = lock_set::find_at_depth(&toks, from + 1..at, |i| TAIL.iter().any(|w| is(i, w))).unwrap_or(at);
        let Some(items) = items_of(&toks, &spans, from + 1..end, true) else { continue };
        for name in names {
            let Some(item) = items.iter().find(|item| item.label == name) else {
                return Some(("42P01".into(), format!("relation \"{name}\" in {clause} clause not found in FROM clause")));
            };
            let what = match &item.source {
                // (`(VALUES …) v` is a derived table.)
                Source::Function if stmt[item.span.clone()].starts_with('(') => continue,
                Source::Function => "a function",
                Source::Relation(relation) => {
                    let ctes = ctes.get_or_insert_with(|| lock_set::cte_items(&toks));
                    match lock_set::cte_at(ctes, relation, from) {
                        Some(_) => "a WITH query",
                        None => continue,
                    }
                }
                Source::Query(_) => continue,
            };
            return Some(("0A000".into(), format!("{clause} cannot be applied to {what}")));
        }
    }
    None
}

/// The `FROM` of the query whose tokens are `query`.
fn from_at(toks: &[Tok<'_>], query: Range<usize>) -> Option<usize> {
    lock_set::find_at_depth(toks, query, |i| is_kw(&toks[i], "FROM") && i > 0 && !is_kw(&toks[i - 1], "DISTINCT"))
}

/// `stmt` without the locking clause that ends it where that has no rows to
/// lock and PostgreSQL takes it all the same: `SELECT 1 FOR UPDATE`, `SELECT *
/// FROM (VALUES (1)) v FOR UPDATE`. [`named`] was asked.
pub(super) fn without_rows(stmt: &str) -> Option<String> {
    if !may_lock(stmt) {
        return None;
    }
    let (plain, clauses) = split(stmt).ok()?;
    if clauses.is_empty() {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(&plain);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    if !is(0, "SELECT") {
        return None;
    }
    let Some(from) = from_at(&toks, 0..toks.len()) else { return Some(plain) };
    let end = lock_set::find_at_depth(&toks, from + 1..toks.len(), |i| TAIL.iter().any(|w| is(i, w))).unwrap_or(toks.len());
    let items = items_of(&toks, &spans, from + 1..end, true)?;
    (!items.is_empty() && items.iter().all(|item| item.source == Source::Function)).then_some(plain)
}

/// `stmt` without the locking clauses that end it, and those: more than one
/// where they ask different things of its relations.
fn split(stmt: &str) -> Result<(String, Vec<LockingClause>), String> {
    let trimmed = stmt.trim_end().trim_end_matches(';').trim_end();
    let Some(at) = crate::core::rql::join::find_keyword(trimmed, "FOR", 0) else { return Ok((stmt.to_string(), Vec::new())) };
    let (clauses, past) = LockingClause::read_all(&trimmed[at..]);
    if clauses.len() < 2 {
        let (plain, lock) = split_locking_clause(stmt)?;
        return Ok((plain, if lock.is_some() { clauses } else { Vec::new() }));
    }
    let behind = trimmed[at + past..].trim();
    if !behind.is_empty() && !["LIMIT", "OFFSET", "FETCH"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(behind, w)) {
        return Err(format!("'{}' is not a supported locking clause", trimmed[at..].trim()));
    }
    Ok((format!("{} {behind}", trimmed[..at].trim_end()).trim_end().to_string(), clauses))
}

/// Whether a locking clause anywhere in `stmt` locks rows of a column-only
/// table. They are locked by writing them (`executor::lock_columns`), in the
/// statement's transaction: it has to have one. A join is [`run`]'s; an error
/// for one inside a statement that [`inside`] does not run apart, whose rows
/// were read and not locked.
#[cfg(feature = "columnar")]
pub(super) fn by_column(database: &Database, stmt: &str) -> Result<bool, Failure> {
    if !crate::core::columnar::exec::any_columnar() || !may_lock(stmt) {
        return Ok(false);
    }
    let folded = fold_core_statement(stmt);
    let stmt: &str = &folded;
    let only = |name: &str| database.schema_view(name).is_some_and(|v| v.schema().special.is_column_only());
    if !lock_set::locked_relations(stmt).iter().any(|(name, _)| only(name)) {
        return Ok(false);
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    for at in 0..toks.len() {
        let Some((clause, past)) = clause_at(&toks, at) else { continue };
        let of = names_of(&toks, past).map(|(names, _)| names);
        let query = lock_set::query_around(&toks, at);
        let whole = query.start == 0 && (is(0, "SELECT") || is(0, "WITH"));
        let Some(from) = lock_set::find_at_depth(&toks, query.start..at, |i| is(i, "FROM") && i > 0 && !is(i - 1, "DISTINCT")) else {
            continue;
        };
        let end = lock_set::find_at_depth(&toks, from + 1..at, |i| TAIL.iter().any(|w| is(i, w))).unwrap_or(at);
        let items = items_of(&toks, &spans, from + 1..end, true);
        // (What is not read here is a join in parentheses with a name.)
        let Some(items) = items else {
            return Err(("0A000".into(), format!("{clause} of this join is not supported beside column-only tables")));
        };
        if items.len() < 2 || whole {
            continue;
        }
        let locked = items.iter().find_map(|item| match &item.source {
            Source::Relation(name) if of.as_ref().is_none_or(|of| of.contains(&item.label)) && only(name) => Some(name),
            _ => None,
        });
        if let Some(name) = locked {
            return Err((
                "0A000".into(),
                format!("{clause} of column-only table \"{name}\" is not supported in a join that reads the statement around it: lock its rows by a query of that table alone"),
            ));
        }
    }
    Ok(true)
}

/// Whether a locking clause of `stmt` locks rows of a column-only table.
fn locks_columns(database: &Database, stmt: &str) -> bool {
    #[cfg(feature = "columnar")]
    return crate::core::columnar::exec::any_columnar()
        && lock_set::locked_relations(stmt).iter().any(|(name, _)| is_column_only(database, name));
    #[cfg(not(feature = "columnar"))]
    {
        let _ = (database, stmt);
        false
    }
}

fn is_column_only(database: &Database, name: &str) -> bool {
    database.schema_view(name).is_some_and(|v| v.schema().special.is_column_only())
}

/// Whether the engine can name each row of the table `name` to lock it by. A
/// column-only table's are locked by writing them (`executor::lock_columns`);
/// what is no table here is left to those who refuse it.
fn names_its_rows(database: &Database, name: &str) -> bool {
    database.schema_view(name).is_none_or(|view| {
        let schema = view.schema();
        schema.special.is_column_only() || crate::core::row::identifying_key::identifying_key(schema).is_some()
    })
}

/// Whether `text`, a query with or without its clause, reads one table alone
/// whose rows the engine can name: told from its words, as every claim of a
/// row by its key is asked.
fn of_one_keyed(database: &Database, text: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case as has;
    let Some(from) = crate::core::rql::join::find_keyword(text, "FROM", 0) else { return false };
    let rest = text[from + 4..].trim_start();
    if rest.contains([',', '(', '"']) || has(rest, b"join") {
        return false;
    }
    let name = rest.split(char::is_whitespace).next().unwrap_or_default();
    database.schema_view(name).is_some() && names_its_rows(database, name)
}

/// Whether a locking clause in `stmt` is over a table whose rows the engine
/// cannot name: the native protocol hands such a statement to this module.
pub(super) fn of_unkeyed(database: &Database, stmt: &str) -> bool {
    may_lock(stmt)
        && !of_one_keyed(database, stmt)
        && lock_set::locked_relations(&fold_core_statement(stmt)).iter().any(|(name, _)| !names_its_rows(database, name))
}

/// Whether `stmt` ends in a locking clause over a `FROM` with a view, a
/// derived table, several partitions of a table, a table without a key, or a
/// join whose tables cannot each be locked by one column, a column-only one
/// among them, or that has a `WITH` item beside a table, or over a join with a
/// `LIMIT`, or one in parentheses: [`run`] runs it.
pub(super) async fn concerns(database: &Arc<Database>, stmt: &str, tx: Option<TxId>) -> bool {
    if !may_lock(stmt) {
        return false;
    }
    let folded = fold_core_statement(stmt);
    let Ok((plain, clauses)) = split(&folded) else { return false };
    if clauses.is_empty() {
        return false;
    }
    let columns = locks_columns(database, &folded);
    let views = views::may_name_a_view(database, &plain).await && views::names_a_known_view(database, &plain);
    let parents = crate::core::rql::declared_partitions::may_name_a_parent(database, &plain).await;
    let ties = crate::core::rql::with_ties::asked(&plain);
    if !views && !parents && !ties && clauses.len() == 1 && of_one_keyed(database, &plain) {
        return false;
    }
    let (toks, spans) = lock_set::tokens_spanned(&plain);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let main = if is(0, "WITH") { lock_set::find_at_depth(&toks, 1..toks.len(), |i| is(i, "SELECT")) } else { Some(0) };
    let Some(main) = main.filter(|&at| is(at, "SELECT")) else { return false };
    let Some(from) = lock_set::find_at_depth(&toks, main..toks.len(), |i| is(i, "FROM") && !is(i - 1, "DISTINCT")) else {
        return false;
    };
    let end = lock_set::find_at_depth(&toks, from + 1..toks.len(), |i| TAIL.iter().any(|w| is(i, w))).unwrap_or(toks.len());
    let Some(items) = items_of(&toks, &spans, from + 1..end, true) else { return false };
    let limited = cut_at(&toks, end).is_some();
    // How many rows `WITH TIES` takes is told by reading them.
    if ties && with_ties(&toks, end) {
        return true;
    }
    let nested = self::items(&toks, &spans, from + 1..end).is_none();
    let ctes = lock_set::cte_items(&toks);
    let locked: Vec<String> = lock_set::locked_relations(&folded).into_iter().map(|(_, label)| label).collect();
    let known = items.iter().any(|item| match &item.source {
        Source::Query(_) => true,
        Source::Relation(name)
            if columns
                && items.len() > 1
                && locked.contains(&item.label)
                && lock_set::cte_at(&ctes, name, from).is_none()
                && is_column_only(database, name) =>
        {
            true
        }
        Source::Relation(name) => {
            views
                && lock_set::cte_at(&ctes, name, from).is_none()
                && views::names_a_known_view(database, &format!("SELECT 1 FROM {}", quote_ident(name)))
        }
        Source::Function => false,
    });
    if known {
        return true;
    }
    {
        let wanted = LockingClause::names(&clauses);
        let locked = items.iter().filter(|item| wanted.as_ref().is_none_or(|w| w.contains(&item.label))).filter_map(|item| match &item.source {
            Source::Relation(name) if lock_set::cte_at(&ctes, name, from).is_none() && database.has_table(name) => Some(name.as_str()),
            _ => None,
        });
        let one_column = |name: &str| {
            let Some(view) = database.schema_view(name) else { return true };
            let key = crate::core::rql::unique_key::primary_key_of_named(view.schema(), name);
            view.schema().special.is_column_only() || key.is_some_and(|key| key.columns.len() == 1)
        };
        let joined = items.len() > 1;
        // One table under several clauses, which no other path reads.
        let several = !joined && clauses.len() > 1;
        // (The split reads no `USING`.)
        let merges = (from + 1..end).any(|i| is(i, "USING") || is(i, "NATURAL"));
        let skips = several || joined && (LockingClause::skips(&clauses) || limited || nested || merges);
        // What stands beside a table and has no rows to lock is passed over
        // here: a WITH item, and under a clause without names a function.
        let beside = joined && (is(0, "WITH") || wanted.is_none() && items.iter().any(|item| item.source == Source::Function));
        let mut locked = locked.peekable();
        if (skips || beside) && locked.peek().is_some() || locked.any(|name| !names_its_rows(database, name) || joined && !one_column(name)) {
            return true;
        }
    }
    if !parents {
        return false;
    }
    let joined = items.len() > 1;
    let partitioned: Vec<String> = items
        .iter()
        .filter_map(|item| match &item.source {
            Source::Relation(name) if lock_set::cte_at(&ctes, name, from).is_none() => Some(name.clone()),
            _ => None,
        })
        .filter(|name| database.declared_partitions.contains(name))
        .collect();
    drop((toks, spans));
    for name in partitioned {
        if Box::pin(super::declared_partition_statements::reads_several(database, &plain, &name, tx)).await {
            return true;
        }
        // (The one partition of a parent, column-only: no key joins it.)
        #[cfg(feature = "columnar")]
        if joined && crate::core::columnar::exec::any_columnar() && Box::pin(crate::core::columnar::exec::fallback::column_only(database, &name)).await {
            return true;
        }
        let _ = joined;
    }
    false
}

/// Where the `LIMIT`, `OFFSET` or `FETCH` of the query is whose `FROM` ends at
/// `toks[end]`.
fn cut_at(toks: &[Tok<'_>], end: usize) -> Option<usize> {
    lock_set::find_at_depth(toks, end..toks.len(), |i| ["LIMIT", "OFFSET", "FETCH"].iter().any(|w| is_kw(&toks[i], w)))
}

/// Whether the query whose `FROM` ends at `toks[end]` ends in `WITH TIES`.
fn with_ties(toks: &[Tok<'_>], end: usize) -> bool {
    lock_set::find_at_depth(toks, end..toks.len(), |i| is_kw(&toks[i], "WITH") && toks.get(i + 1).is_some_and(|t| is_kw(t, "TIES"))).is_some()
}

/// Whether a locking clause of `stmt` is of a query that takes `WITH TIES`:
/// the native protocol hands such a statement to this module.
pub(super) fn takes_ties(stmt: &str) -> bool {
    may_lock(stmt)
        && crate::core::rql::with_ties::asked(stmt)
        && split(&fold_core_statement(stmt)).is_ok_and(|(plain, clauses)| !clauses.is_empty() && with_ties(&lock_set::tokens_spanned(&plain).0, 0))
}

/// Whether `stmt`, for which [`concerns`] holds, is a query with a `LIMIT`:
/// locked ahead of it, more rows would be than it gives.
pub(super) fn limited(stmt: &str) -> bool {
    let folded = fold_core_statement(stmt);
    split(&folded).is_ok_and(|(plain, _)| cut_at(&lock_set::tokens_spanned(&plain).0, 0).is_some())
}

/// The queries in `stmt` that [`concerns`] and read nothing of the statement
/// around them (`id IN (SELECT id FROM parent … FOR UPDATE SKIP LOCKED)`, a
/// `WITH` item, an `INSERT`'s source): the statement as its names are read,
/// and where each stands in it. The engine locks the rows of one table there.
pub(super) async fn inside(database: &Arc<Database>, stmt: &str, tx: Option<TxId>) -> Option<(String, Vec<Range<usize>>)> {
    use super::declared_partition_statements::{insert_query, queries_within};
    let head = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    let starts = |w: &str| crate::core::sql_scan::starts_with_keyword(head, w);
    if !may_lock(stmt) || !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "VALUES"].iter().any(|w| starts(w)) {
        return None;
    }
    let inserts = starts("INSERT");
    if !stmt.contains('(') && !inserts {
        return None;
    }
    let text = fold_core_statement(stmt).to_string();
    let mut within = queries_within(&text);
    if let Some(source) = insert_query(&text).filter(|_| inserts) {
        within.insert(0, source);
    }
    within.retain(|q| may_lock(&text[q.clone()]));
    if within.is_empty() {
        return None;
    }
    let views = views::may_name_a_view(database, &text).await && views::names_a_known_view(database, &text);
    if !views
        && !crate::core::rql::declared_partitions::may_name_a_parent(database, &text).await
        && within.iter().all(|q| of_one_keyed(database, &text[q.clone()]) && !crate::core::rql::with_ties::asked(&text[q.clone()]))
    {
        return None;
    }
    let ctes: Vec<String> = {
        let (toks, _) = lock_set::tokens_spanned(&text);
        lock_set::cte_items(&toks).iter().filter_map(|item| match &toks[item.name_at] {
            Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
            _ => None,
        }).collect()
    };
    let mut found: Vec<Range<usize>> = Vec::new();
    for query in within {
        if found.last().is_some_and(|done| query.start < done.end) {
            continue;
        }
        let body = &text[query.clone()];
        if lock_set::relation_references(body).iter().any(|r| ctes.contains(&r.name)) {
            continue;
        }
        // The engine locks no join, which stands alone or in a FROM where its
        // tables' rows can be locked first (`join_lock_split`).
        let joins = || {
            let before = text[..query.start].trim_end().trim_end_matches('(').trim_end();
            let in_from = before.ends_with(',') || ["FROM", "JOIN"].iter().any(|w| before.len() >= 4 && before.get(before.len() - 4..).is_some_and(|b| b.eq_ignore_ascii_case(w)));
            !in_from && crate::core::rql::join::statement_has_join(body) && unlocked(body).is_some()
        };
        if !joins() && !Box::pin(concerns(database, body, tx)).await {
            continue;
        }
        found.push(query);
    }
    if found.is_empty() {
        return None;
    }
    // One that reads the row it stands beside is not run without it. (With
    // the columns it names bare told from its own.)
    let qualified = crate::core::rql::outer_columns::qualify_in(database, &text);
    if let Some(read) = qualified.as_deref().filter(|read| *read != text) {
        let (all, read_all) = (queries_within(&text), queries_within(read));
        if all.len() != read_all.len() {
            return None;
        }
        let correlated = |q: &Range<usize>| {
            let at = all.iter().position(|a| a == q);
            at.is_some_and(|at| crate::core::rql::subquery::is_correlated(&read[read_all[at].clone()]))
        };
        found.retain(|q| !correlated(q));
    }
    found.retain(|q| !crate::core::rql::subquery::is_correlated(&text[q.clone()]));
    (!found.is_empty()).then_some((text, found))
}

/// `stmt` with the locking clauses of the queries [`inside`] finds left out, to
/// be described by.
pub(super) async fn unlocked_inside(database: &Arc<Database>, stmt: &str) -> Option<String> {
    let (mut text, queries) = Box::pin(inside(database, stmt, None)).await?;
    for query in queries.into_iter().rev() {
        let plain = unlocked(&text[query.clone()])?;
        text.replace_range(query, &plain);
    }
    Some(text)
}

/// Why the queries [`several_in_a_view`] finds are not run.
pub(super) const SEVERAL_IN_A_VIEW: &str = "a view whose own query has a locking clause over a join or a derived table is not supported here: \
     lock the rows in the query that reads the view";

/// The queries of `text`, a statement with its views written out, that lock
/// the rows of several tables or of a derived one: the statement has no such
/// clause, so nothing locked them ahead of it.
pub(super) fn several_in_a_view(text: &str) -> Vec<Range<usize>> {
    if !may_lock(text) {
        return Vec::new();
    }
    let several = |body: &str| {
        let Some(plain) = unlocked(body) else { return false };
        // (A table a view reads under policies is written as a derived one.)
        let derived = |item: &Item| matches!(&item.source, Source::Query(at) if !crate::core::rql::view_marks::may_be_in(&plain[at.clone()]));
        match parts(&plain) {
            Ok(Some(parts)) => parts.items.len() > 1 || parts.items.iter().any(derived),
            _ => false,
        }
    };
    let mut found: Vec<Range<usize>> = Vec::new();
    for query in super::declared_partition_statements::queries_within(text) {
        // (What is in one that is found is locked as that is run.)
        if found.last().is_none_or(|last| query.start >= last.end) && several(&text[query.clone()]) {
            found.push(query);
        }
    }
    found
}

/// Runs `text`, a statement whose views are written out and whose rights were
/// asked, with the queries [`several_in_a_view`] finds in it run first.
pub(super) async fn run_of_views<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    text: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let queries = several_in_a_view(text);
    // (Not a `CREATE TABLE … AS`.)
    let head = crate::core::sql_scan::after_leading_comments(text).trim_start_matches(|c: char| c.is_whitespace() || c == '(');
    let runs = ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(head, w));
    // One that reads the row beside it is not run without that.
    if !runs || queries.is_empty() || queries.iter().any(|q| crate::core::rql::subquery::is_correlated(&text[q.clone()])) {
        return fail_statement(state, stream, "0A000", SEVERAL_IN_A_VIEW).await;
    }
    // What a view reads is not asked of its reader, and its names are tables'
    // own.
    let asked = Asked::of(state);
    asked.state.names_resolved = true;
    Box::pin(run_first(database, &mut *asked.state, stream, text.to_string(), queries, true, result_formats, omit_description)).await
}

/// Runs `text`, in which [`inside`] found `queries`: each of them first, once,
/// and then the statement with their rows in their places, all in one
/// transaction, which holds the locks.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_inside<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    text: String,
    queries: Vec<Range<usize>>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_first(database, state, stream, text, queries, false, result_formats, omit_description)).await
}

/// [`run_inside`]; `of_views` where the queries are those of views, whose
/// owners' rights were asked: they lock what no right of the reader's covers.
#[allow(clippy::too_many_arguments)]
async fn run_first<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    text: String,
    queries: Vec<Range<usize>>,
    of_views: bool,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // No one text to run it by the next time.
    crate::core::rql::prepared::note_rewritten();
    if let Some(capture) = state.write_capture.as_mut() {
        *capture = learned_write::Capture::Spoiled;
    }
    let resolved = std::mem::take(&mut state.names_resolved);
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    let result = with_rows_inside(database, state, text, queries, resolved, of_views, result_formats, omit_description).await?;
    merge_exec::answer(database, state, stream, own_block, result.map(|reply| (reply, None))).await
}

/// What [`run_inside`] answers. (The box hides the future's type: a statement
/// is run from inside one.)
#[allow(clippy::too_many_arguments)]
fn with_rows_inside<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    text: String,
    queries: Vec<Range<usize>>,
    resolved: bool,
    of_views: bool,
    result_formats: &'a [i16],
    omit_description: bool,
) -> std::pin::Pin<Box<dyn Future<Output = io::Result<Result<Vec<u8>, Failure>>> + Send + 'a>> {
    use super::declared_partition_statements::{drop_kept, kept_query, writes_a_parent_and_reads};
    use crate::core::rql::statement_snapshot;
    Box::pin(async move {
        let mut temps: Vec<String> = Vec::new();
        let mut written = String::with_capacity(text.len());
        let mut copied = 0;
        for query in queries {
            state.names_resolved = resolved;
            let ran = match of_views {
                true => super::trigger_exec::query_in(database, state, &text[query.clone()], &[]).await,
                false => super::trigger_exec::query_as_caller(database, state, &text[query.clone()], &[]).await,
            };
            state.names_resolved = false;
            let kept = match ran? {
                Ok(rows) => kept_query(database, state.current_tx(), &rows, &mut temps).await,
                Err(e) => Err(failure(e)),
            };
            match kept {
                Ok(kept) => {
                    written.push_str(&text[copied..query.start]);
                    written.push_str(&kept);
                    copied = query.end;
                }
                Err(e) => {
                    drop_kept(database, state.current_tx(), &temps).await;
                    return Ok(Err(e));
                }
            }
        }
        written.push_str(&text[copied..]);
        // The relations made here are the role's to read.
        let own = state.own_tables.len();
        state.own_tables.extend(temps.iter().cloned());
        state.names_resolved = resolved;
        let one_moment = statement_snapshot::is_write_read_at_the_wire(&written)
            || Box::pin(writes_a_parent_and_reads(database, &written, state.current_tx())).await;
        let run = Box::pin(merge_exec::run_as_caller(database, state, &written, result_formats, omit_description));
        let ran = if one_moment && !statement_snapshot::in_scope() { statement_snapshot::write_scope(run).await } else { run.await };
        state.names_resolved = false;
        state.own_tables.truncate(own);
        drop_kept(database, state.current_tx(), &temps).await;
        ran
    })
}

/// `stmt` without its clause, to be described by.
pub(super) fn unlocked(stmt: &str) -> Option<String> {
    split(stmt).ok().filter(|(_, clauses)| !clauses.is_empty()).map(|(plain, _)| plain)
}

/// A table whose rows are locked.
struct Base {
    table: String,
    lock: RowLock,
    /// The partitions its rows are in, for a partitioned one.
    partitions: Vec<String>,
    /// Its key's columns, and where they are among [`Locks::keys`].
    columns: Vec<SchemaField>,
    first: usize,
    /// It has no key: `columns` are those its rows are told apart by, any of
    /// which may be NULL, and before them stands one that is NULL where there
    /// is no row.
    by_values: bool,
}

impl Base {
    /// Where its key is among [`Locks::keys`].
    fn own(&self) -> Range<usize> {
        self.first..self.first + usize::from(self.by_values) + self.columns.len()
    }

    /// Whether `key`, its part of a tuple, is of no row.
    fn absent(&self, key: &[Option<String>]) -> bool {
        if self.by_values { key[0].is_none() } else { key.iter().any(Option::is_none) }
    }

    /// The values of its columns in `key`.
    fn values<'k>(&self, key: &'k [Option<String>]) -> &'k [Option<String>] {
        &key[usize::from(self.by_values)..]
    }
}

/// One column of a key, read beside the rows.
struct Key {
    /// The name it is given.
    name: String,
    cast: Option<&'static str>,
}

/// What a query locks, as [`export`] finds it.
struct Locks<'a> {
    database: &'a Arc<Database>,
    tx: Option<TxId>,
    /// What is asked of the item [`export_one`] is at, and of all it reads.
    lock: RowLock,
    /// Whether a clause passes over the rows others hold.
    skips: bool,
    bases: Vec<Base>,
    keys: Vec<Key>,
    /// The tables without a key, each locked whole: how, and whether it is
    /// waited for.
    whole: std::collections::BTreeMap<String, (LockStrength, bool)>,
    /// Where a policy holds the session's role or a view's owner.
    held: Option<UnderPolicies<'a>>,
}

/// What a query is read with where policies hold what it reads: each table is
/// marked as read by whom (`rql::view_marks`), one whose rows are locked by a
/// mark of its own, and each text that is run gets its policies ([`read_text`]).
struct UnderPolicies<'a> {
    marks: &'a crate::core::rql::view_marks::Marks,
    /// The session's role.
    reader: crate::core::rql::view_marks::Who,
}

/// One `SELECT` that gives the keys of what it reads: its parts, the views in
/// its `FROM` written out, and each key as it is called there.
struct Exported {
    head: String,
    list: String,
    from: String,
    condition: String,
    order: String,
    cut: String,
    keys: Vec<(usize, String)>,
}

/// A name as it stands in text this module writes. A quoted one keeps its
/// quotes in this engine's qualifiers, so `"t"` is not the `t` of `t.id`.
pub(super) fn bare(name: &str) -> String {
    let plain = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !lock_set::reserved(&Tok::Word { text: name, quoted: false });
    if plain { name.to_string() } else { quote_ident(name) }
}

fn not_here(what: &str) -> Failure {
    ("0A000".into(), format!("a row lock over {what} is not supported here: lock the rows of the tables it reads"))
}

type ExportFuture<'f> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, Failure>> + Send + 'f>>;

/// The query `text`, a view's or a derived table's, with the key of every row
/// it locks as columns after its own: those `locks` has from now on. None for
/// one of a view (`in_view`) that leaves equal rows out of several queries:
/// PostgreSQL locks nothing under it.
fn export<'f>(locks: &'f mut Locks<'_>, text: String, ctes: Vec<String>, depth: usize, in_view: bool) -> ExportFuture<'f> {
    Box::pin(async move {
        if depth >= MAX_DEPTH {
            return Err(("42P17".into(), "infinite recursion detected in the views this statement reads".into()));
        }
        // The parts of a UNION ALL, each row of which is one of theirs.
        let mut pieces: Vec<Range<usize>> = Vec::new();
        let mut leaves_out = false;
        {
            let (toks, spans) = lock_set::tokens_spanned(&text);
            let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
            let mut start = 0;
            let mut from = 0;
            while let Some(at) =
                lock_set::find_at_depth(&toks, from..toks.len(), |i| ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| is(i, w)))
            {
                // (A view's is locked under it; one the client wrote is not.)
                if !in_view {
                    return Err(("0A000".into(), locks.lock.not_allowed_with("UNION/INTERSECT/EXCEPT")));
                }
                if !is(at, "UNION") || !is(at + 1, "ALL") || at + 2 >= toks.len() {
                    leaves_out = true;
                    break;
                }
                pieces.push(start..spans[at].start);
                start = spans[at + 2].start;
                from = at + 2;
            }
            pieces.push(start..text.len());
        }
        if leaves_out {
            return Ok(text);
        }
        let first = locks.keys.len();
        let mut branches = Vec::with_capacity(pieces.len());
        for piece in pieces {
            branches.push(Box::pin(export_one(locks, &text[piece], None, &ctes, depth, in_view)).await?);
        }
        let keys = first..locks.keys.len();
        let written: Vec<String> = branches.iter().map(|branch| branch.with_keys(locks, keys.clone())).collect();
        Ok(written.join(" UNION ALL "))
    })
}

impl Exported {
    fn key(&self, n: usize) -> Option<&str> {
        self.keys.iter().find(|(at, _)| *at == n).map(|(_, expr)| expr.as_str())
    }

    /// The query with `keys` after its own columns.
    fn with_keys(&self, locks: &Locks<'_>, keys: Range<usize>) -> String {
        let mut list = self.list.clone();
        for n in keys {
            let key = &locks.keys[n];
            match self.key(n) {
                Some(expr) => list.push_str(&format!(", {expr} AS {}", key.name)),
                None => list.push_str(&format!(", {} AS {}", literal(&None, key.cast), key.name)),
            }
        }
        self.query(&list, "", true, &self.cut)
    }

    /// The query with the list `list` and the condition `only` besides its
    /// own, in its order if `ordered`, and with `cut` after it.
    fn query(&self, list: &str, only: &str, ordered: bool, cut: &str) -> String {
        let mut out = format!("{} {list}", self.head);
        if !self.from.is_empty() {
            out.push_str(&format!(" FROM {}", self.from));
        }
        match (self.condition.is_empty(), only.is_empty()) {
            (true, true) => {}
            (true, false) => out.push_str(&format!(" WHERE {only}")),
            (false, true) => out.push_str(&format!(" WHERE {}", self.condition)),
            (false, false) => out.push_str(&format!(" WHERE ({}) AND {only}", self.condition)),
        }
        if ordered && !self.order.is_empty() {
            out.push_str(&format!(" {}", self.order));
        }
        if !cut.is_empty() {
            out.push_str(&format!(" {cut}"));
        }
        out
    }
}

/// [`export`] of one `SELECT`. `clauses` are those of the statement, for its
/// own `SELECT`: what they ask of each item.
async fn export_one(
    locks: &mut Locks<'_>,
    text: &str,
    clauses: Option<&[LockingClause]>,
    outer_ctes: &[String],
    depth: usize,
    in_view: bool,
) -> Result<Exported, Failure> {
    let parts = match parts(text) {
        Ok(Some(parts)) => parts,
        Ok(None) => return Err(not_here("this query")),
        Err(what) => return Err(("0A000".into(), locks.lock.not_allowed_with(what))),
    };
    let mut ctes = views::cte_names(&text[parts.head.clone()]);
    ctes.extend(outer_ctes.iter().cloned());
    let mut keys: Vec<(usize, String)> = Vec::new();
    // The items written anew, with the columns `*` gives of each.
    let mut anew: HashMap<String, Vec<String>> = HashMap::new();
    let mut of_view = in_view;
    let mut from = String::new();
    let mut copied = parts.from.start;
    let empty = match clauses {
        None if parts.items.iter().any(|item| item.nullable) => {
            let (toks, spans) = lock_set::tokens_spanned(text);
            let within = |r: &Range<usize>| spans.partition_point(|s| s.start < r.start)..spans.partition_point(|s| s.start < r.end);
            let is_cte = |name: &str| ctes.contains(&name.to_ascii_lowercase());
            left_empty(locks.database, (&toks, &spans), &parts.items, within(&parts.from), within(&parts.condition), &is_cte)
        }
        _ => None,
    };
    for (n, item) in parts.items.iter().enumerate() {
        if let Some(clauses) = clauses {
            let Some(lock) = LockingClause::lock_of(clauses, &item.label) else { continue };
            locks.lock = lock;
        }
        if item.source == Source::Function || matches!(&item.source, Source::Relation(name) if ctes.contains(&name.to_ascii_lowercase())) {
            continue;
        }
        // (Of the statement's own [`named`] was asked.)
        if item.nullable && clauses.is_none() && empty.as_ref().is_none_or(|empty| empty.contains(&n)) {
            let clause = locks.lock.clause;
            return Err(("0A000".into(), format!("{clause} cannot be applied to the nullable side of an outer join")));
        }
        let first = locks.keys.len();
        let (query, columns, inner_ctes) = match &item.source {
            Source::Function => continue,
            Source::Query(at) => {
                if item.label.is_empty() {
                    return Err(not_here("a derived table without a name"));
                }
                let query = text[at.clone()].to_string();
                let described = Box::pin(describe_query_text(locks.database, &query)).await.map_err(|e| failure(e.to_string()))?;
                let columns = described.map(|(fields, _)| fields.into_iter().map(|(name, _)| name).collect()).unwrap_or_default();
                (query, columns, ctes.clone())
            }
            Source::Relation(name) => {
                match views::lookup(locks.database, name, locks.tx).await.map_err(failure)? {
                    Some(view) if view.kind == ViewKind::View => {
                        let query = views::as_read(locks.database, &view.definition, locks.tx).await.map_err(|(code, e)| (code.to_string(), e))?;
                        // An item of the statement's has another name by now
                        // (`views::items_apart`): this is one of a view around it.
                        let read = crate::core::rql::call_scope::Text::new(&query).relations();
                        if read.iter().any(|name| ctes.contains(&name.to_ascii_lowercase())) {
                            return Err(not_here("a view that reads a table with the name of a WITH item around it"));
                        }
                        of_view = true;
                        let query = match &locks.held {
                            Some(held) => {
                                let options =
                                    views::ExpandOptions { marks: Some(held.marks), invokers: Some(&held.reader), ..Default::default() };
                                let marked = views::marked(locks.database, &view, query, held.marks, options, locks.tx).await;
                                marked.map_err(|(code, e)| (code.to_string(), e))?
                            }
                            None => query,
                        };
                        (query, view.columns, ctes.clone())
                    }
                    Some(view) => {
                        return Err(("42809".into(), format!("cannot lock rows in materialized view \"{}\"", view.name)));
                    }
                    None => {
                        // Its rows are held to the UPDATE policies too, those
                        // of the same table read elsewhere are not.
                        let mut label = item.label.clone();
                        if let Some(held) = &locks.held
                            && let Some(read) = crate::core::rql::view_marks::read_of(locks.database, &item.label)
                            && let Some(at) = text[item.span.end..].find(&item.label).map(|at| item.span.end + at)
                        {
                            label = held.marks.of(crate::core::rql::view_marks::Read { locks: true, ..read });
                            from.push_str(&text[copied..at]);
                            from.push_str(&label);
                            copied = at + item.label.len();
                        }
                        for (n, column) in base(locks, name).await?.into_iter().enumerate() {
                            let read = column.map(|column| format!("{}.{}", bare(&label), quote_ident(&column)));
                            keys.push((first + n, read.unwrap_or_else(|| "1".to_string())));
                        }
                        continue;
                    }
                }
            }
        };
        let inside = export(locks, query, inner_ctes, depth + 1, std::mem::replace(&mut of_view, in_view)).await?;
        for n in first..locks.keys.len() {
            keys.push((n, format!("{}.{}", bare(&item.label), locks.keys[n].name)));
        }
        from.push_str(&text[copied..item.span.start]);
        from.push_str(&format!("({inside})"));
        if !item.aliased {
            from.push_str(&format!(" AS {}", bare(&item.label)));
        }
        copied = item.span.end;
        anew.insert(item.label.clone(), columns);
    }
    from.push_str(&text[copied..parts.from.end]);
    let star = if parts.merges_columns && !anew.is_empty() && has_star(&text[parts.list.clone()]) {
        Some(Box::pin(merged_star(locks.database, text, &parts, &anew)).await?)
    } else {
        None
    };
    let list = visible_list(&text[parts.list.clone()], &parts, &anew, star.as_deref())?;
    let written = |range: &Range<usize>| text[range.clone()].to_string();
    Ok(Exported {
        head: written(&parts.head),
        list,
        from,
        condition: written(&parts.condition),
        order: written(&parts.order),
        cut: written(&parts.cut),
        keys,
    })
}

/// Whether an item of the select list `list` is a `*` alone.
fn has_star(list: &str) -> bool {
    list.contains('*') && crate::core::sql_scan::split_top_level(list, b',').iter().any(|item| item.trim() == "*")
}

/// What a `*` gives over the `FROM` of `parts`, whose joins merge columns,
/// before its items are written anew.
async fn merged_star(database: &Arc<Database>, text: &str, parts: &Parts, anew: &HashMap<String, Vec<String>>) -> Result<String, Failure> {
    let mut columns: Vec<Vec<String>> = Vec::with_capacity(parts.items.len());
    for item in &parts.items {
        let own = match (anew.get(&item.label), &item.source) {
            (Some(own), _) => own.clone(),
            (None, Source::Relation(name)) if database.has_table(name) => {
                let view = database.schema_view(name);
                view.map(|view| visible_fields(view.schema()).into_iter().map(|f| f.name).collect()).unwrap_or_default()
            }
            // Read with what stands before it, a WITH query's name among it.
            _ => {
                let head = text[parts.head.clone()].trim_end();
                let end = lock_set::tokens_spanned(&text[item.span.end..parts.from.end]);
                let past = lock_set::skip_alias(&end.0, 0);
                let end = past.checked_sub(1).map_or(item.span.end, |last| item.span.end + end.1[last].end);
                let query = format!("{head} * FROM {}", &text[item.span.start..end]);
                let described = Box::pin(describe_query_text(database, &query)).await.map_err(|e| failure(e.to_string()))?;
                described.map(|(fields, _)| fields.into_iter().map(|(name, _)| name).collect()).unwrap_or_default()
            }
        };
        if own.is_empty() {
            return Err(not_here("a join by USING or NATURAL read as * whose columns are not known"));
        }
        columns.push(own);
    }
    let from = &text[parts.from.clone()];
    let (toks, spans) = lock_set::tokens_spanned(from);
    let items: Option<Vec<Item>> = items(&toks, &spans, 0..toks.len());
    items
        .and_then(|items| merged_columns(&toks, &spans, 0..toks.len(), &items, &columns, true))
        .map(|(all, _)| all.join(", "))
        .ok_or_else(|| not_here("a join by USING or NATURAL read as *"))
}

/// The select list with each `*` over an item written anew as the columns it
/// had: the keys are not the client's to see. `star` is what one alone gives
/// over a join that merges columns.
fn visible_list(list: &str, parts: &Parts, anew: &HashMap<String, Vec<String>>, star: Option<&str>) -> Result<String, Failure> {
    if anew.is_empty() || !list.contains('*') {
        return Ok(list.to_string());
    }
    let columns = |label: &str| -> Result<String, Failure> {
        match anew.get(label) {
            Some(columns) if columns.is_empty() => Err(not_here("a derived table whose columns are not known")),
            Some(columns) => Ok(columns.iter().map(|c| format!("{}.{}", bare(label), quote_ident(c))).collect::<Vec<_>>().join(", ")),
            None => Ok(format!("{}.*", bare(label))),
        }
    };
    let mut out = Vec::new();
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let item = item.trim();
        if item == "*" {
            if let Some(star) = star {
                out.push(star.to_string());
                continue;
            }
            for source in &parts.items {
                out.push(columns(&source.label)?);
            }
            continue;
        }
        let (toks, _) = lock_set::tokens_spanned(item);
        match toks.as_slice() {
            [Tok::Word { text, quoted }, Tok::Punct('.'), Tok::Punct('*')] => out.push(columns(&lock_set::column_key(text, *quoted))?),
            _ => out.push(item.to_string()),
        }
    }
    Ok(out.join(", "))
}

/// Notes the table `name` as one to lock; its key's columns, `None` for the
/// one that says there is a row ([`Base::by_values`]).
async fn base(locks: &mut Locks<'_>, name: &str) -> Result<Vec<Option<String>>, Failure> {
    let Some(view) = locks.database.schema_view(name) else {
        return Err(("42P01".into(), format!("relation \"{name}\" does not exist")));
    };
    let fields = visible_fields(view.schema());
    let key = crate::core::rql::unique_key::primary_key_of_named(view.schema(), name).map(|key| key.columns);
    // Without a primary key, a unique one that holds no NULL.
    let key = key.or_else(|| {
        let of = crate::core::row::identifying_key::identifying_key(view.schema())?;
        let nullable = of.names().any(|c| crate::core::rql::nullable::is_nullable(c, &view.schema().fields));
        (!nullable).then(|| of.names().map(str::to_string).collect())
    });
    #[cfg(feature = "columnar")]
    let values = crate::core::row::identifying_key::exact_columns_key(view.schema()).map(|key| key.fields);
    drop(view);
    let columns: Option<Vec<SchemaField>> = key.and_then(|key| key.iter().map(|c| field(&fields, c).cloned()).collect());
    let by_values = false;
    // A column-only table's rows by their values, with a key as without.
    #[cfg(feature = "columnar")]
    let (columns, by_values) = if crate::core::columnar::exec::any_columnar()
        && Box::pin(crate::core::columnar::exec::fallback::column_only(locks.database, name)).await
    {
        (values, true)
    } else {
        (columns, by_values)
    };
    let Some(columns) = columns.filter(|c| !c.is_empty()) else {
        let clause = locks.lock.clause;
        if locks.lock.behaviour == LockWait::Skip {
            let message = format!("{clause} SKIP LOCKED needs a unique column on '{name}' to identify the rows it locks: its rows are locked together");
            return Err(("0A000".into(), message));
        }
        // A row changed since the snapshot could not be told.
        if locks.tx.is_some_and(|tx| locks.database.transactions.has_pinned_snapshot(locks.database.row_locks.txn_of(tx))) {
            let message = format!("{clause} under REPEATABLE READ or SERIALIZABLE needs a unique column on '{name}' to identify the rows it locks");
            return Err(("0A000".into(), message));
        }
        let asked = (locks.lock.strength, locks.lock.behaviour == LockWait::NoWait);
        locks
            .whole
            .entry(name.to_string())
            .and_modify(|(strength, nowait)| {
                if asked.0 == LockStrength::Update {
                    *strength = asked.0;
                }
                *nowait |= asked.1;
            })
            .or_insert(asked);
        return Ok(Vec::new());
    };
    let partitions = if locks.database.declared_partitions.contains(name) {
        crate::core::rql::declared_partitions::partition_names(locks.database, name, locks.tx).await.map_err(failure)?
    } else {
        Vec::new()
    };
    let mut names: Vec<Option<String>> = columns.iter().map(|f| Some(f.name.clone())).collect();
    let (n, first) = (locks.bases.len(), locks.keys.len());
    if by_values {
        names.insert(0, None);
        locks.keys.push(Key { name: format!("locked_row_{n}"), cast: Some("integer") });
    }
    for (c, column) in columns.iter().enumerate() {
        locks.keys.push(Key { name: format!("locked_key_{n}_{c}"), cast: cast_of(column) });
    }
    locks.bases.push(Base { table: name.to_string(), lock: locks.lock, partitions, columns, first, by_values });
    Ok(names)
}

/// What [`run`] is told where a policy holds what the query reads.
const HELD: &str = "a policy holds what this query reads";

/// `text`, a query of the engine's own over what `locks` reads, with the
/// policies in it that hold the session's role and the views' owners.
async fn read_text(state: &SessionState, locks: &Locks<'_>, text: String) -> Result<String, Failure> {
    use crate::core::rql::policies;
    let Some(held) = &locks.held else { return Ok(text) };
    let database = locks.database;
    let said = |(code, message): (&'static str, String)| -> Failure { (code.to_string(), message) };
    let mut text = text;
    // The views its conditions and lists read, and the functions called: a
    // body that cannot be put in is run instead, and held as it runs.
    for expands in [false, true] {
        if expands {
            let options = views::ExpandOptions { marks: Some(held.marks), invokers: Some(&held.reader), ..Default::default() };
            match views::expand(database, &text, locks.tx, options).await.map_err(said)? {
                Some(expanded) => text = expanded,
                None => break,
            }
        }
        match super::inline_as_owners(database, state, &text, held.marks).await {
            Ok(Some(inlined)) => text = inlined,
            Ok(None) | Err(("0A000", _)) => {}
            Err(refusal) => return Err(said(refusal)),
        }
    }
    let text = crate::core::sql_scan::statement_shorthands(&text).into_owned();
    let actor = policies::Actor { role: &held.reader.role, superuser: held.reader.superuser };
    let Some(mut context) = policies::marked_context(database, &text, &actor, locks.tx).await.map_err(said)? else { return Ok(text) };
    context.locks_read = state.locks_read;
    let substitute = |pred: &str| super::with_session_values(database, state, context.rights(), pred);
    let applied = policies::rewrite(&context, &text, &actor, &substitute).map_err(said)?;
    let Some(under) = applied.text else { return Ok(text) };
    let joined = policies::comma_joins(&under, &text).map_err(|e| -> Failure { ("0A000".into(), e) })?;
    Ok(joined.unwrap_or(under))
}

/// Runs `stmt`, for which [`concerns`] holds, and answers it. `reader` is a
/// role that must hold EXECUTE on what the views call, as for any read.
pub(super) async fn run<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    reader: Option<&str>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // What is run below is not the statement to run it by the next time.
    crate::core::rql::prepared::note_rewritten();
    let folded = fold_core_statement(stmt);
    let stmt: &str = &folded;
    let (plain, clauses) = match split(stmt) {
        Ok((plain, clauses)) => (plain, clauses),
        Err(e) => return fail_statement(state, stream, sqlstate_for(&e), &e).await,
    };
    let wanted = LockingClause::names(&clauses);
    // The strongest of them, for what is refused of the whole statement.
    let any = clauses.iter().filter_map(|c| LockingClause::lock_of(std::slice::from_ref(c), c.a_name()));
    let Some(lock) = any.reduce(|most, lock| if lock.strength == LockStrength::Update { lock } else { most }) else {
        return fail_statement(state, stream, "42601", "syntax error at or near \"FOR\"").await;
    };
    if writes_in_with(&plain) {
        let message = format!("{} beside a WITH query that writes is not supported here: write first, then lock", lock.clause);
        return fail_statement(state, stream, "0A000", &message).await;
    }
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    if read_only && let Some(message) = lock.read_only_refusal("") {
        return fail_statement(state, stream, "25006", &message).await;
    }
    // Everything below is the engine's own text, asked nothing: the rights to
    // what the client wrote are asked here, those to read it were before.
    if let Some((code, message)) = Box::pin(view_calls_refusal(database, state, &plain, reader)).await {
        return fail_statement(state, stream, code, &message).await;
    }
    if state.role_rights()
        && let Some((code, message)) = Box::pin(privilege_statements::row_lock_refusal(database, state, &locked_names(&plain, wanted.as_deref()))).await
    {
        return fail_statement(state, stream, code, &message).await;
    }
    let held = match Box::pin(policy_paths::held_refusal(database, state, &[plain.clone()], HELD)).await {
        None => false,
        Some(("0A000", message)) if message == HELD => true,
        Some((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    // A `WITH` item of the client's is not the table of its name that a view
    // reads.
    let plain = match Box::pin(views::items_apart(database, &plain, state.current_tx())).await {
        Ok(renamed) => renamed.unwrap_or(plain),
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    let marks = crate::core::rql::view_marks::Marks::new(database);
    let reader = crate::core::rql::view_marks::Who { role: state.principal.name.clone(), superuser: !policy_paths::held_role(state) };
    let held = held.then_some(UnderPolicies { marks: &marks, reader });
    let result = {
        let asked = Asked::of(state);
        let ran = Box::pin(locked_rows(database, &mut *asked.state, &plain, &clauses, lock, held, result_formats, omit_description)).await;
        ran?
    };
    merge_exec::answer(database, state, stream, own_block, result).await
}

/// Whether an item of the `WITH` clause `plain` begins with writes: the query
/// is read more than once here, and would write each time.
fn writes_in_with(plain: &str) -> bool {
    use crate::core::sql_scan::starts_with_keyword;
    const WRITES: [&str; 4] = ["INSERT", "UPDATE", "DELETE", "MERGE"];
    let Ok(Some((items, _))) = crate::core::rql::cte::split_with(plain) else { return false };
    items.iter().any(|item| {
        let body = item.body.trim_start();
        WRITES.iter().any(|w| starts_with_keyword(body, w))
            || starts_with_keyword(body, "WITH") && WRITES.iter().any(|w| crate::core::rql::join::find_keyword(body, w, 0).is_some())
    })
}

/// The session while the engine's own text is run for a statement whose
/// privileges were asked: what a view reads is not asked of its reader. A
/// routine's body is asked for its own (`policy_paths::enter_body`). Put back
/// when this is dropped, also when the statement is given up.
pub(super) struct Asked<'a> {
    pub(super) state: &'a mut SessionState,
    was: bool,
}

impl<'a> Asked<'a> {
    pub(super) fn of(state: &'a mut SessionState) -> Asked<'a> {
        let was = std::mem::replace(&mut state.partition_internal, true);
        Asked { state, was }
    }
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        self.state.partition_internal = self.was;
    }
}

/// The relations of `plain`'s `FROM` whose rows are locked: those the client
/// names, a derived table's too.
fn locked_names(plain: &str, wanted: Option<&[String]>) -> Vec<String> {
    let Ok(Some(parts)) = parts(plain) else { return Vec::new() };
    let mut out = Vec::new();
    for item in parts.items.iter().filter(|item| wanted.is_none_or(|w| w.contains(&item.label))) {
        match &item.source {
            Source::Relation(name) => out.push(name.clone()),
            // What its conditions read is not locked.
            Source::Query(at) => match self::parts(&plain[at.clone()]) {
                Ok(Some(_)) => out.extend(locked_names(&plain[at.clone()], None)),
                _ => out.extend(lock_set::relation_references(&plain[at.clone()]).into_iter().map(|r| r.name)),
            },
            Source::Function => {}
        }
    }
    out
}

/// What [`lock_rows`] fails with when the rows are to be read again, and how
/// many times they are.
const AGAIN: &str = "\0again";
const MOST_AGAIN: usize = 100;

/// The key of one row, a value for each of [`Locks::keys`].
type Tuple = Vec<Option<String>>;

/// How many rows of each table without a key are locked, by their values as
/// they are read.
type Held = Vec<HashMap<Tuple, usize>>;

/// The rows of `plain`, locked, as messages, and the command tag.
#[allow(clippy::too_many_arguments)]
async fn locked_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    plain: &str,
    clauses: &[LockingClause],
    lock: RowLock,
    held: Option<UnderPolicies<'_>>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<(Vec<u8>, Option<String>), Failure>> {
    let mut locks = Locks {
        database,
        tx: state.current_tx(),
        lock,
        skips: LockingClause::skips(clauses),
        bases: Vec::new(),
        keys: Vec::new(),
        whole: Default::default(),
        held,
    };
    let mut plain = std::borrow::Cow::Borrowed(plain);
    if let Some(held) = &locks.held {
        let reads = views::Reads { owner: &held.reader, user: None, bare_for: None, by: "this query" };
        match views::with_marks(database, plain.to_string(), &reads, held.marks, locks.tx).await {
            Ok(marked) => plain = marked.into(),
            Err((code, e)) => return Ok(Err((code.to_string(), e))),
        }
    }
    let query = match Box::pin(export_one(&mut locks, &plain, Some(clauses), &[], 0, false)).await {
        Ok(query) => query,
        Err(e) => return Ok(Err(e)),
    };
    if let Err(e) = lock_whole(&locks).await {
        return Ok(Err(e));
    }
    let by_values = locks.bases.iter().any(|base| base.by_values);
    let mut held: Held = vec![HashMap::new(); locks.bases.len()];
    let mut rounds = 0;
    loop {
        let ran = match Box::pin(take(state, &locks, &query, &mut held)).await? {
            Ok(taken) => {
                // Rows without a key are counted and read as they are at one
                // moment, and those that were skipped are not among them.
                let passed = if by_values { Box::pin(passed(&locks, &query)).await } else { Ok(Vec::new()) };
                match passed {
                    Ok(passed) => {
                        let read = read_again(state, &locks, &query, &taken, &held, !passed.is_empty(), result_formats, omit_description);
                        let read = Box::pin(passing_over(passed, read));
                        if by_values { crate::core::rql::statement_snapshot::scope(read).await? } else { read.await? }
                    }
                    Err(e) => Err(failure(e)),
                }
            }
            Err(e) => Err(e),
        };
        match ran {
            // (Each round waited for another transaction to end, or saw what
            // one wrote.)
            Err((code, _)) if code == AGAIN && rounds < MOST_AGAIN => rounds += 1,
            Err((code, e)) if code == AGAIN => return Ok(Err(("40001".into(), e))),
            ran => return Ok(ran),
        }
    }
}

/// A table's mark, by which a query is told to pass over its held rows.
type Mark = std::sync::Arc<std::sync::atomic::AtomicU64>;

/// The column-only tables `query` locks with `SKIP LOCKED`, to be read without
/// the rows other transactions hold: those are not told from a locked one that
/// is equal by their values. None where one of them may be read a second time,
/// by the query or by a view in it, for that is to see every row.
#[cfg(feature = "columnar")]
async fn passed(locks: &Locks<'_>, query: &Exported) -> Result<Vec<Mark>, String> {
    use crate::core::mvcc::table_locks::TableMode;
    if !locks.skips || locks.held.is_some() {
        return Ok(Vec::new());
    }
    let text = query.query(&query.list, "", true, &query.cut);
    let read: Vec<String> = lock_set::relation_references(&text).into_iter().map(|r| r.name).collect();
    if read.iter().any(|name| locks.database.schema_view(name).is_none()) {
        return Ok(Vec::new());
    }
    let mut marks = Vec::new();
    for base in locks.bases.iter().filter(|base| base.by_values && base.lock.behaviour == LockWait::Skip) {
        let mut own: Vec<&String> = base.partitions.iter().collect();
        let of = |name: &&String| name.eq_ignore_ascii_case(&base.table) || own.iter().any(|p| p.eq_ignore_ascii_case(name));
        if read.iter().filter(of).count() != 1 {
            return Ok(Vec::new());
        }
        if own.is_empty() {
            own.push(&base.table);
        }
        for name in own {
            match Box::pin(locks.database.relation_for(name, crate::core::mvcc::owner::current(), TableMode::AccessShare)).await? {
                Some(crate::core::database::Relation::Plain(table)) => marks.push(table.writer_mark().clone()),
                _ => return Ok(Vec::new()),
            }
        }
    }
    Ok(marks)
}

#[cfg(not(feature = "columnar"))]
async fn passed(_: &Locks<'_>, _: &Exported) -> Result<Vec<Mark>, String> {
    Ok(Vec::new())
}

#[cfg(feature = "columnar")]
use crate::core::rql::statement_snapshot::passing_over;

#[cfg(not(feature = "columnar"))]
fn passing_over<F: std::future::Future>(_: Vec<Mark>, f: F) -> F {
    f
}

/// The rows of `query` that `taken` names, which are locked: those `held`
/// counts. `passes`: it is read without those other transactions hold
/// ([`passed`]).
#[allow(clippy::too_many_arguments)]
async fn read_again(
    state: &mut SessionState,
    locks: &Locks<'_>,
    query: &Exported,
    taken: &[Tuple],
    held: &Held,
    passes: bool,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<(Vec<u8>, Option<String>), Failure>> {
    let by_values = locks.bases.iter().any(|base| base.by_values);
    if by_values && let Err(e) = Box::pin(all_held(state, locks, taken, held, passes)).await? {
        return Ok(Err(e));
    }
    // (Rows without a key are named by many values each.)
    let most = if by_values { KEYS_AT_ONCE } else { MOST_NAMED };
    if taken.len() > most {
        return Box::pin(picked(state, locks, query, taken, result_formats, omit_description)).await;
    }
    let only = if locks.bases.is_empty() { String::new() } else { holds(locks, query, taken) };
    let text = query.query(&query.list, &only, true, &query.cut);
    let text = match read_text(state, locks, text).await {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let rows = match query_resolved_in(locks.database, state, &text, result_formats).await? {
        Ok(rows) => rows,
        Err(e) => return Ok(Err(failure(e))),
    };
    let mut out = Vec::new();
    if !omit_description && let Some(description) = &rows.description {
        out.extend_from_slice(description);
    }
    rows.data.iter().for_each(|message| out.extend_from_slice(message));
    Ok(Ok((out, Some(format!("SELECT {}", rows.data.len())))))
}

/// Locks the tables without a key, before anything is read of them.
async fn lock_whole(locks: &Locks<'_>) -> Result<(), Failure> {
    use crate::core::mvcc::table_locks::PgLockMode;
    use crate::core::rql::row_lock::LockTable;
    if locks.whole.is_empty() {
        return Ok(());
    }
    let Some(tx) = locks.tx else { return Err(("XX000".into(), "a row lock was asked for outside a transaction".into())) };
    // One statement for the tables that are asked for alike, in their order.
    let mut left: Vec<(&String, (LockStrength, bool))> = locks.whole.iter().map(|(name, asked)| (name, *asked)).collect();
    while let Some(&(_, asked)) = left.first() {
        let alike = left.iter().take_while(|(_, other)| *other == asked).count();
        let tables: Vec<String> = left.drain(..alike).map(|(name, _)| name.clone()).collect();
        let mode = if asked.0 == LockStrength::Share { PgLockMode::Share } else { PgLockMode::Exclusive };
        let only = vec![false; tables.len()];
        let purpose = crate::core::rql::lexer_s1::QueryPurpose::LockTable(Ok(LockTable { tables, only, mode, nowait: asked.1 }));
        let response = Box::pin(crate::core::rql::executor::execute_in_txn(purpose, locks.database.clone(), tx)).await;
        if response.first() == Some(&3) {
            return Err(failure(String::from_utf8_lossy(&response[1..]).into_owned()));
        }
    }
    Ok(())
}

/// The rows of `query` that the keys `taken` name, picked out of all of them:
/// too many to name in its text.
async fn picked(
    state: &mut SessionState,
    locks: &Locks<'_>,
    query: &Exported,
    taken: &[Tuple],
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<(Vec<u8>, Option<String>), Failure>> {
    let cut = match rows_wanted(state, locks, &query.cut).await? {
        Ok(cut) => cut,
        Err(e) => return Ok(Err(e)),
    };
    if cut.ties {
        let message = format!("a row lock over {} rows does not take WITH TIES here", taken.len());
        return Ok(Err(("54000".into(), message)));
    }
    let count = locks.keys.len();
    // Each table's keys, and whether a row may be of none of its rows.
    let mut own: Vec<(Range<usize>, HashSet<&[Option<String>]>, bool)> = Vec::with_capacity(locks.bases.len());
    for base in &locks.bases {
        let at = base.own();
        let (absent, named): (Vec<_>, Vec<_>) = taken.iter().map(|key| &key[at.clone()]).partition(|key| base.absent(key));
        own.push((at, named.into_iter().collect(), !absent.is_empty()));
    }
    let keys: Vec<String> = (0..count).map(|n| format!("{} AS {}", query.key(n).unwrap_or("NULL"), locks.keys[n].name)).collect();
    let mut formats = result_formats.to_vec();
    if let [one] = result_formats {
        // One format is every column's, and the keys are read as text.
        let text = query.query(&query.list, "", false, "LIMIT 0");
        let text = match read_text(state, locks, text).await {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        let described = match query_resolved(locks.database, state, &text).await? {
            Ok(rows) => rows.names.len(),
            Err(e) => return Ok(Err(failure(e))),
        };
        formats = vec![*one; described];
    }
    if !formats.is_empty() {
        formats.resize(formats.len() + count, 0);
    }
    let text = query.query(&format!("{}, {}", query.list, keys.join(", ")), "", true, "");
    let text = match read_text(state, locks, text).await {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let wire = match super::trigger_exec::wire_resolved(locks.database, state, &text, &formats).await? {
        Ok(wire) => wire,
        Err(e) => return Ok(Err(failure(e))),
    };
    let mut room = crate::core::large_memory::Growth::default();
    let mut out = Vec::new();
    let (mut skipped, mut sent) = (0usize, 0usize);
    for (kind, message) in super::trigger_exec::each_message(&wire) {
        if kind == b'T' && !omit_description {
            out.extend(without_last_fields(message, count).unwrap_or_default());
        }
        if kind != b'D' || cut.limit.is_some_and(|limit| sent >= limit) {
            continue;
        }
        let Some((row, key)) = without_last_values(message, count) else { continue };
        let belongs = own.iter().zip(&locks.bases).all(|((at, named, absent), base)| {
            let key = &key[at.clone()];
            if base.absent(key) { *absent } else { named.contains(key) }
        });
        if !belongs {
            continue;
        }
        if skipped < cut.offset {
            skipped += 1;
            continue;
        }
        out.extend_from_slice(&row);
        sent += 1;
        if sent % 1024 == 0 && let Err(e) = room.reach((wire.len() + out.len()) as u64) {
            return Ok(Err(failure(e)));
        }
    }
    Ok(Ok((out, Some(format!("SELECT {sent}")))))
}

/// A message of type `kind` with the count `count` and then `body`.
fn message_of(kind: u8, count: usize, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 7);
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32 + 6).to_be_bytes());
    out.extend_from_slice(&(count as u16).to_be_bytes());
    out.extend_from_slice(body);
    out
}

/// The `RowDescription` `message` without its last `n` columns.
fn without_last_fields(message: &[u8], n: usize) -> Option<Vec<u8>> {
    let kept = (u16::from_be_bytes([*message.get(5)?, *message.get(6)?]) as usize).checked_sub(n)?;
    let mut at = 7;
    for _ in 0..kept {
        at += message.get(at..)?.iter().position(|b| *b == 0)? + 1 + 18;
    }
    Some(message_of(b'T', kept, message.get(7..at)?))
}

/// The `DataRow` `message` without its last `n` values, and those.
fn without_last_values(message: &[u8], n: usize) -> Option<(Vec<u8>, Tuple)> {
    let kept = (u16::from_be_bytes([*message.get(5)?, *message.get(6)?]) as usize).checked_sub(n)?;
    let mut at = 7;
    let mut end = 7;
    let mut last = Vec::with_capacity(n);
    for value in 0..kept + n {
        let len = i32::from_be_bytes(message.get(at..at + 4)?.try_into().ok()?);
        at += 4;
        let bytes = message.get(at..at + len.max(0) as usize)?;
        at += bytes.len();
        if value < kept {
            end = at;
        } else {
            last.push((len >= 0).then(|| String::from_utf8_lossy(bytes).into_owned()));
        }
    }
    Some((message_of(b'D', kept, message.get(7..end)?), last))
}

/// Locks the rows `query` reads, in its order, as many as its `LIMIT` takes;
/// their keys.
async fn take(state: &mut SessionState, locks: &Locks<'_>, query: &Exported, counts: &mut Held) -> io::Result<Result<Vec<Tuple>, Failure>> {
    let mut taken: Vec<Tuple> = Vec::new();
    if locks.bases.is_empty() {
        return Ok(Ok(taken));
    }
    let enough = match rows_wanted(state, locks, &query.cut).await? {
        // As many as the query gives now, by the rows equal to its last one.
        Ok(cut) if cut.ties => {
            let text = match read_text(state, locks, query.query(&query.list, "", true, &query.cut)).await {
                Ok(text) => text,
                Err(e) => return Ok(Err(e)),
            };
            match query_resolved(locks.database, state, &text).await? {
                Ok(rows) if rows.rows.is_empty() => return Ok(Ok(taken)),
                Ok(rows) => Some(rows.rows.len().saturating_add(cut.offset)),
                Err(e) => return Ok(Err(failure(e))),
            }
        }
        Ok(cut) => cut.limit.map(|limit| limit.saturating_add(cut.offset)),
        Err(e) => return Ok(Err(e)),
    };
    let all = 0..locks.keys.len();
    let keys: Vec<String> = all.clone().map(|n| format!("{} AS {}", query.key(n).unwrap_or("NULL"), locks.keys[n].name)).collect();
    let keys = keys.join(", ");
    let mut room = crate::core::large_memory::Growth::default();
    let mut held = 0u64;
    // What became of each key: whether its rows are locked and still belong.
    let mut known: HashMap<Tuple, bool> = HashMap::new();
    let mut page = enough.map(|n| n.saturating_add(64));
    let by_values = locks.bases.iter().any(|base| base.by_values);
    let at_once = if by_values { DECIDED_AT_ONCE } else { KEYS_AT_ONCE };
    loop {
        let text = match page {
            // An order may name an item of the list, or its place there.
            Some(page) => query.query(&format!("{}, {keys}", query.list), "", true, &format!("LIMIT {page}")),
            None => query.query(&keys, "", false, ""),
        };
        let text = match read_text(state, locks, text).await {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        let rows: Vec<Tuple> = match query_resolved(locks.database, state, &text).await? {
            Ok(rows) => rows.rows.into_iter().map(|mut row| row.split_off(row.len().saturating_sub(all.len()))).collect(),
            Err(e) => return Ok(Err(failure(e))),
        };
        // (Each key is kept twice more below, and in `counts` and `all_held`.)
        let times = if by_values { 5 } else { 3 };
        held += rows.iter().flatten().map(|v| times * (48 + v.as_ref().map_or(0, String::len) as u64)).sum::<u64>();
        if let Err(e) = room.reach(held) {
            return Ok(Err(failure(e)));
        }
        let mut have = 0usize;
        let mut at = 0;
        while at < rows.len() && enough.is_none_or(|n| have < n) {
            if let Err(e) = crate::core::cancel::go_on() {
                return Ok(Err(failure(e)));
            }
            let window = &rows[at..rows.len().min(at + enough.map_or(at_once, |n| (n - have).clamp(1, KEYS_AT_ONCE)))];
            let mut new: Vec<Tuple> = Vec::new();
            for row in window {
                if !known.contains_key(row) {
                    known.insert(row.clone(), false);
                    new.push(row.clone());
                }
            }
            if !new.is_empty() {
                let mut got = match Box::pin(lock_rows(state, locks, new, counts)).await? {
                    Ok(got) => got,
                    Err(e) => return Ok(Err(e)),
                };
                // One that changed before it was locked may not belong now,
                // and another row is taken in its place.
                if enough.is_some() && !got.is_empty() {
                    let text = query.query(&keys, &holds(locks, query, &got), false, "");
                    let text = match read_text(state, locks, text).await {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    };
                    let still: HashSet<Tuple> = match query_resolved(locks.database, state, &text).await? {
                        Ok(rows) => rows.rows.into_iter().collect(),
                        Err(e) => return Ok(Err(failure(e))),
                    };
                    got.retain(|key| still.contains(key));
                }
                for key in got {
                    known.insert(key.clone(), true);
                    taken.push(key);
                }
            }
            have += window.iter().filter(|row| known.get(*row) == Some(&true)).count();
            at += window.len();
        }
        match (page, enough) {
            (Some(read), Some(enough)) if have < enough && rows.len() >= read => page = Some(read.saturating_mul(8)),
            _ => return Ok(Ok(taken)),
        }
    }
}

/// What the `LIMIT`, `OFFSET` and `FETCH` of a query say.
struct Cut {
    /// `None` for all rows, and for `WITH TIES`, which takes the rows equal to
    /// the last one: how many is not known.
    limit: Option<usize>,
    offset: usize,
    ties: bool,
}

async fn rows_wanted(state: &mut SessionState, locks: &Locks<'_>, cut: &str) -> io::Result<Result<Cut, Failure>> {
    let (toks, spans) = lock_set::tokens_spanned(cut);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let (mut limit, mut offset, mut ties) = (None, None, false);
    let mut i = 0;
    while i < toks.len() {
        let after = i + 1;
        let end = lock_set::find_at_depth(&toks, after..toks.len(), |i| {
            ["LIMIT", "OFFSET", "FETCH", "ROW", "ROWS", "ONLY", "WITH"].iter().any(|w| is(i, w))
        })
        .unwrap_or(toks.len());
        let value = |from: usize| if from < end { cut[spans[from].start..spans[end - 1].end].to_string() } else { "1".to_string() };
        if is(i, "LIMIT") {
            limit = (!is(after, "ALL")).then(|| value(after));
        } else if is(i, "OFFSET") {
            offset = Some(value(after));
        } else if is(i, "FETCH") {
            limit = Some(value(after + 1));
        } else if is(i, "WITH") && locks.skips {
            return Ok(Err(("42601".into(), "SKIP LOCKED and WITH TIES options cannot be used together".into())));
        } else if is(i, "WITH") {
            (limit, ties) = (None, true);
        }
        i = end.max(after);
    }
    if limit.is_none() && offset.is_none() {
        return Ok(Ok(Cut { limit: None, offset: 0, ties }));
    }
    let text = format!("SELECT ({})::bigint, ({})::bigint", limit.as_deref().unwrap_or("NULL"), offset.as_deref().unwrap_or("0"));
    let text = match read_text(state, locks, text).await {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let row = match query_resolved(locks.database, state, &text).await? {
        Ok(rows) => rows.rows.into_iter().next().unwrap_or_default(),
        Err(e) => return Ok(Err(failure(e))),
    };
    let number = |n: usize| row.get(n).and_then(|v| v.as_deref()).and_then(|v| v.parse::<i64>().ok());
    if number(0).is_some_and(|n| n < 0) {
        return Ok(Err(("2201W".into(), "LIMIT must not be negative".into())));
    }
    if number(1).is_some_and(|n| n < 0) {
        return Ok(Err(("2201X".into(), "OFFSET must not be negative".into())));
    }
    // A LIMIT of NULL is none.
    Ok(Ok(Cut { limit: number(0).map(|n| n as usize), offset: number(1).unwrap_or(0) as usize, ties }))
}

/// A key as text, without the blanks a `character(n)` is shown with.
fn same(key: &[Option<String>]) -> Tuple {
    key.iter().map(|v| v.as_ref().map(|v| v.trim_end_matches(' ').to_string())).collect()
}

/// Refuses rows of a table without a key when more of them are there than are
/// locked: an equal one that came since, or, with `SKIP LOCKED` where such are
/// not passed over (`passes`), that another transaction holds. Which of them
/// the query would give is not known.
async fn all_held(state: &mut SessionState, locks: &Locks<'_>, taken: &[Tuple], held: &Held, passes: bool) -> io::Result<Result<(), Failure>> {
    for (base, held) in locks.bases.iter().zip(held).filter(|(base, _)| base.by_values) {
        let own = base.own();
        let mut seen: HashSet<&[Option<String>]> = HashSet::new();
        let mut named: Vec<Tuple> = Vec::new();
        for key in taken {
            let key = &key[own.clone()];
            if !base.absent(key) && seen.insert(base.values(key)) {
                named.push(base.values(key).to_vec());
            }
        }
        let wanted: HashSet<Tuple> = named.iter().map(|key| same(key)).collect();
        let columns: Vec<String> = base.columns.iter().map(|f| quote_ident(&f.name)).collect();
        let casts: Vec<Option<&'static str>> = base.columns.iter().map(cast_of).collect();
        let decides = if named.len() > KEYS_AT_ONCE { deciding(&named) } else { None };
        for some in named.chunks(if decides.is_some() { DECIDED_AT_ONCE } else { KEYS_AT_ONCE }) {
            let only = chosen(&columns, &casts, some, decides);
            let text = format!("SELECT {} FROM {} WHERE {only}", columns.join(", "), quote_ident(&base.table));
            let rows = match query_resolved(locks.database, state, &text).await? {
                Ok(rows) => rows.rows,
                Err(e) => return Ok(Err(failure(e))),
            };
            let mut there: HashMap<Tuple, usize> = HashMap::new();
            for row in rows {
                *there.entry(row).or_default() += 1;
            }
            if there.iter().all(|(row, n)| held.get(row).is_some_and(|held| held >= n) || !wanted.contains(&same(row))) {
                continue;
            }
            if passes || base.lock.behaviour != LockWait::Skip {
                return Ok(Err((AGAIN.into(), "could not serialize access due to concurrent update".into())));
            }
            let message = format!(
                "SKIP LOCKED is not supported here while another transaction holds a row of column-only table \"{}\" that is equal to one it does not hold",
                base.table
            );
            return Ok(Err(("0A000".into(), message)));
        }
    }
    Ok(Ok(()))
}

/// Locks the rows of every table that `keys` name; those whose rows are all
/// locked, or gone.
async fn lock_rows(state: &mut SessionState, locks: &Locks<'_>, keys: Vec<Tuple>, held: &mut Held) -> io::Result<Result<Vec<Tuple>, Failure>> {
    let mut keys = keys;
    for (n, base) in locks.bases.iter().enumerate() {
        let skips = base.lock.behaviour == LockWait::Skip;
        let wait = match base.lock.behaviour {
            LockWait::Wait => "",
            LockWait::NoWait => " NOWAIT",
            LockWait::Skip => " SKIP LOCKED",
        };
        let own = base.own();
        let mut named: Vec<Tuple> = Vec::new();
        let mut seen: HashSet<Tuple> = HashSet::new();
        for key in &keys {
            let key = &key[own.clone()];
            if !base.absent(key) && seen.insert(base.values(key).to_vec()) {
                named.push(base.values(key).to_vec());
            }
        }
        if named.is_empty() {
            continue;
        }
        let columns: Vec<String> = base.columns.iter().map(|f| quote_ident(&f.name)).collect();
        let casts: Vec<Option<&'static str>> = base.columns.iter().map(cast_of).collect();
        let mut got: HashSet<Tuple> = HashSet::new();
        let whole = [base.table.clone()];
        let mut tables: Vec<&String> = if base.partitions.is_empty() { whole.iter().collect() } else { base.partitions.iter().collect() };
        // A row that another session moves meanwhile may come to a partition
        // that was asked before it did: those not found are asked for again.
        let count = tables.len();
        let rounds = if base.partitions.len() > 1 && !skips && !base.by_values { 2 } else { 1 };
        let mut counted: HashMap<Tuple, usize> = HashMap::new();
        // Without a key every statement reads the whole table: one asks for
        // them all by a column that tells them apart, where there is one.
        let decides = if base.by_values && named.len() > KEYS_AT_ONCE { deciding(&named) } else { None };
        for some in named.chunks(if decides.is_some() { DECIDED_AT_ONCE } else { KEYS_AT_ONCE }) {
            let mut left: Vec<Tuple> = some.to_vec();
            for at in (0..rounds).flat_map(|_| 0..count) {
                if left.is_empty() {
                    break;
                }
                let only = chosen(&columns, &casts, &left, decides);
                let text = format!("SELECT {} FROM {} WHERE {only} {}{wait}", columns.join(", "), quote_ident(tables[at]), base.lock.clause);
                let rows = match query_resolved(locks.database, state, &text).await? {
                    Ok(rows) => rows.rows,
                    Err(e) => return Ok(Err(failure(e))),
                };
                if rows.is_empty() {
                    continue;
                }
                let found: HashSet<Tuple> = rows.iter().map(|row| same(row)).collect();
                if base.by_values {
                    // Equal rows may be in several partitions: each is asked
                    // for all of them.
                    rows.into_iter().for_each(|row| *counted.entry(row).or_default() += 1);
                    got.extend(found);
                    continue;
                }
                // A key is in one partition, and the next keys are most
                // often in the same.
                left.retain(|key| !found.contains(&same(key)));
                got.extend(found);
                tables[..=at].rotate_right(1);
            }
        }
        // (A row locked before is counted again, not twice.)
        held[n].extend(counted);
        // A row named by its values that was changed before it was locked has
        // others now, and may still belong: PostgreSQL looks at it again.
        if base.by_values && !skips && named.iter().any(|key| !got.contains(&same(key))) {
            return Ok(Err((AGAIN.into(), "could not serialize access due to concurrent update".into())));
        }
        // One no partition has now is not read again without its lock.
        if skips || !base.partitions.is_empty() {
            keys.retain(|key| base.absent(&key[own.clone()]) || got.contains(&same(base.values(&key[own.clone()]))));
        }
    }
    Ok(Ok(keys))
}

/// The condition for the rows `keys` name, by the column `decides` alone if
/// there is one.
fn chosen(columns: &[String], casts: &[Option<&'static str>], keys: &[Tuple], decides: Option<usize>) -> String {
    let Some(c) = decides else { return among(columns, casts, keys) };
    let values: Vec<Tuple> = keys.iter().map(|key| vec![key[c].clone()]).collect();
    among(&columns[c..=c], &casts[c..=c], &values)
}

/// The column that has another value, and never NULL, in each of `keys`.
fn deciding(keys: &[Tuple]) -> Option<usize> {
    (0..keys.first()?.len()).find(|&c| {
        let mut seen: HashSet<&str> = HashSet::with_capacity(keys.len());
        // (Texts that differ in blanks at their end alone may be equal.)
        keys.iter().all(|key| key[c].as_deref().is_some_and(|v| seen.insert(v.trim_end_matches(' '))))
    })
}

/// The condition that `columns` are one of `keys`, a NULL in one the same as a
/// NULL.
fn among(columns: &[String], casts: &[Option<&'static str>], keys: &[Tuple]) -> String {
    if let ([column], [cast]) = (columns, casts)
        && keys.iter().all(|key| key[0].is_some())
    {
        let values: Vec<String> = keys.iter().map(|key| literal(&key[0], *cast)).collect();
        return format!("{column} IN ({})", values.join(", "));
    }
    let one = |key: &Tuple| {
        let parts: Vec<String> = columns
            .iter()
            .zip(casts)
            .zip(key)
            .map(|((c, cast), v)| if v.is_none() { format!("{c} IS NULL") } else { format!("{c} = {}", literal(v, *cast)) })
            .collect();
        format!("({})", parts.join(" AND "))
    };
    format!("({})", keys.iter().map(one).collect::<Vec<_>>().join(" OR "))
}

/// The condition that a row of `query` is made of the rows `taken` names.
///
/// Each table is asked for apart: a row made of two that were locked with
/// others is locked too.
fn holds(locks: &Locks<'_>, query: &Exported, taken: &[Tuple]) -> String {
    if taken.is_empty() {
        return "FALSE".to_string();
    }
    let mut all = Vec::with_capacity(locks.bases.len());
    for base in &locks.bases {
        let own = base.own();
        let read: Vec<String> = own.clone().map(|n| query.key(n).unwrap_or("NULL").to_string()).collect();
        let columns = &read[usize::from(base.by_values)..];
        let casts: Vec<Option<&'static str>> = base.columns.iter().map(cast_of).collect();
        let mut seen: HashSet<&[Option<String>]> = HashSet::new();
        let mut keys: Vec<Tuple> = Vec::new();
        let mut absent = false;
        for key in taken {
            let key = &key[own.clone()];
            if base.absent(key) {
                absent = true;
            } else if seen.insert(key) {
                keys.push(base.values(key).to_vec());
            }
        }
        // The other part of a UNION ALL has none.
        let mut any = Vec::with_capacity(2);
        if !keys.is_empty() {
            any.push(among(columns, &casts, &keys));
        }
        if absent {
            any.push(format!("{} IS NULL", read[0]));
        }
        all.push(format!("({})", any.join(" OR ")));
    }
    all.join(" AND ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Catches a name read as one the FROM has, or a FROM read as having
    /// none.
    #[tokio::test]
    async fn a_name_after_of_is_one_of_the_from() {
        let db = super::super::feature_round_tests::db_for("").await;
        for (sql, code) in [
            ("SELECT * FROM t FOR UPDATE OF zz", "42P01"),
            ("SELECT * FROM t b FOR SHARE OF t", "42P01"),
            ("SELECT * FROM t b FOR SHARE OF \"B\"", "42P01"),
            ("SELECT * FROM t FOR UPDATE OF public.t", "42601"),
            ("SELECT * FROM t, generate_series(1, 2) g FOR UPDATE OF g", "0A000"),
            ("WITH q AS (SELECT 1 AS id) SELECT * FROM t, q FOR UPDATE OF q", "0A000"),
            ("SELECT id FROM t WHERE id IN (SELECT id FROM t FOR UPDATE OF yy)", "42P01"),
            ("SELECT * FROM t FOR UPDATE OF t, zz LIMIT 1", "42P01"),
            ("SELECT * FROM t FOR UPDATE OF t FOR SHARE OF zz", "42P01"),
        ] {
            assert_eq!(named(&db, sql).map(|(code, _)| code).as_deref(), Some(code), "{sql}");
        }
        for sql in [
            "SELECT * FROM t FOR UPDATE OF t",
            "SELECT * FROM t AS b, (SELECT 1) z FOR UPDATE OF b, z NOWAIT",
            "SELECT * FROM a LEFT JOIN b ON f(a.x, b.y) = 1 WHERE a.x IS DISTINCT FROM 2 FOR NO KEY UPDATE OF a",
            "SELECT * FROM \"T\" FOR UPDATE OF \"T\"",
            "SELECT 'x for update of zz' FROM t",
            "SELECT * FROM t WHERE a = ANY (SELECT 1 FROM u) FOR UPDATE OF t",
        ] {
            assert_eq!(named(&db, sql), None, "{sql}");
        }
        let (_, message) = named(&db, "SELECT * FROM t FOR NO KEY UPDATE OF zz").unwrap();
        assert_eq!(message, "relation \"zz\" in FOR NO KEY UPDATE clause not found in FROM clause");
    }

    #[test]
    fn a_query_is_read_into_its_parts() {
        let text = "WITH q AS (SELECT 1) SELECT a, b AS c FROM t LEFT JOIN u ON t.x = u.x, (SELECT 1 AS o) z WHERE t.a > 1 ORDER BY 1 LIMIT 2 OFFSET 1";
        let parts = parts(text).unwrap().unwrap();
        let read = |r: &Range<usize>| &text[r.clone()];
        assert_eq!(read(&parts.head), "WITH q AS (SELECT 1) SELECT");
        assert_eq!(read(&parts.list), "a, b AS c");
        assert_eq!(read(&parts.from), "t LEFT JOIN u ON t.x = u.x, (SELECT 1 AS o) z");
        assert_eq!(read(&parts.condition), "t.a > 1");
        assert_eq!((read(&parts.order), read(&parts.cut)), ("ORDER BY 1", "LIMIT 2 OFFSET 1"));
        let seen: Vec<(&str, bool)> = parts.items.iter().map(|i| (i.label.as_str(), i.nullable)).collect();
        assert_eq!(seen, [("t", false), ("u", true), ("z", false)]);
        for (text, what) in [
            ("SELECT DISTINCT a FROM t", "DISTINCT clause"),
            ("SELECT a FROM t GROUP BY a", "GROUP BY clause"),
            ("SELECT count(*) FROM t", "aggregate functions"),
            ("SELECT count(*) OVER () FROM t", "window functions"),
        ] {
            assert_eq!(super::parts(text).err(), Some(what), "{text}");
        }
    }
}
