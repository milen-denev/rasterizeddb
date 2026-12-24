//! The blanks of a `character(n)` value in a column that has no length of its
//! own: `coalesce(c, 'zz')`, `CASE … THEN c ELSE d END`, `SELECT c … UNION
//! SELECT d …` with `d` of another length.
//!
//! Such a value is held without its blanks, and the length its column is
//! described with fills it when it is sent. These columns are `bpchar` with
//! no length, as in PostgreSQL, so nothing filled them. The statement a
//! client is sent the rows of has each such item written in
//! `__rdb_shown(…)`, whose value has the blanks in it (`expr::with_blanks`);
//! every query inside it, and every write, reads the value as it is held.
//!
//! A `GROUP BY` or a `DISTINCT` tells such values apart as they are held, and
//! shows one of each group's. A derived table or a `WITH` query is given one
//! more column, which only the client's list reads.

use super::whole_rows::{Kind, Text, after_quantifier, identifier, with_edits};
use crate::core::database::Database;
use crate::core::rql::type_modifier::{TextTypmod, parse_text_typmod};
use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};

/// What an item gives the column it is in.
#[derive(Clone, Copy, PartialEq)]
enum Gives {
    /// A `character(n)` value of this length.
    Char(u32),
    /// A `CASE`, `COALESCE`, `GREATEST` or `LEAST` that reads one, or a cast
    /// to `bpchar`.
    Mixed,
    /// `NULL`.
    Null,
    /// A string constant, which takes the column's type.
    Constant,
    Other,
}

/// [`rewrite`] over the tables of `database`; `real` gives the name a
/// session's temporary table is kept under.
pub(crate) fn rewrite_in(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    if !may_hold_one(sql) || crate::core::statement_clock::front_end() {
        return None;
    }
    rewrite(sql, &|name| {
        let temporary = real(name);
        let view = database.schema_view(temporary.as_deref().unwrap_or(name))?;
        let of = |f: &crate::core::row::schema::SchemaField| match f.text_typmod() {
            Some(TextTypmod::Bpchar(n)) => (f.name.to_ascii_lowercase(), n),
            _ => (f.name.to_ascii_lowercase(), 0),
        };
        Some(view.schema().fields.iter().filter(|f| !f.is_deleted).map(of).collect())
    })
}

/// [`rewrite_in`] of the query of a `COPY` or a cursor, which is read as it
/// was written: its rows are the client's too.
pub(crate) fn of_query(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    if !may_hold_one(sql) {
        return None;
    }
    let named = super::select_aliases::written(sql);
    rewrite_in(database, named.as_deref().unwrap_or(sql), real)
}

fn may_hold_one(sql: &str) -> bool {
    let head = sql.trim_start();
    (starts_with_keyword(head, "SELECT") || starts_with_keyword(head, "WITH"))
        && [&b"union"[..], b"intersect", b"except", b"coalesce", b"case", b"greatest", b"least", b"bpchar"]
            .iter()
            .any(|w| contains_ignore_ascii_case(sql, w))
}

const SET_OPERATORS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// An item of a select list: its first token, the one after its expression
/// and the one after its alias.
type Item = (usize, usize, usize);

/// `sql` with those items written so; `None` when it has none. `chars` gives
/// a table's columns, each with its `character(n)` length, zero for any other
/// type.
fn rewrite(sql: &str, chars: &dyn Fn(&str) -> Option<Vec<(String, u32)>>) -> Option<String> {
    let text = Text::new(sql)?;
    let t = &text;
    let mut columns: Vec<(String, u32)> = Vec::new();
    let mut others: Vec<String> = Vec::new();
    for i in 1..t.t.len() {
        let before = t.kind(i - 1);
        let relation = t.is_any(i - 1, &["FROM", "JOIN", "ONLY"]) || matches!(before, Some(Kind::Comma | Kind::Dot));
        if relation
            && let Some(name) = t.name(i)
            && let Some(found) = chars(&name)
        {
            for (column, n) in found {
                if n > 0 {
                    columns.push((column, n));
                } else {
                    others.push(column);
                }
            }
        }
    }
    if columns.is_empty() && !contains_ignore_ascii_case(sql, b"char") {
        return None;
    }
    // The statement's own query, a branch of a set operation after another.
    let top = |i: &usize| t.t[*i].up == usize::MAX;
    let writes = |i: usize| {
        t.is_any(i, &["INSERT", "UPDATE", "DELETE", "MERGE", "INTO", "VALUES"])
            // `FOR UPDATE`, `FOR NO KEY UPDATE`.
            && !(i > 0 && t.is_any(i - 1, &["FOR", "KEY"]))
    };
    if (0..t.t.len()).filter(top).any(writes) {
        return None;
    }
    let selects: Vec<usize> = (0..t.t.len()).filter(top).filter(|&i| t.is(i, "SELECT")).collect();
    let operators = (0..t.t.len()).filter(top).filter(|&i| t.is_any(i, SET_OPERATORS)).count();
    if selects.is_empty() || operators + 1 != selects.len() {
        return None;
    }
    if let [at] = selects[..]
        && let Some(done) = (One { t, columns: &columns, others: &others, chars }).written(sql, at)
    {
        return Some(done);
    }
    let mut branches = Vec::with_capacity(selects.len());
    for &at in &selects {
        let hi = t.find(at, t.t.len(), SET_OPERATORS).unwrap_or(t.t.len());
        // A group is found by the item as it is written, and `DISTINCT` by
        // the value.
        if t.is(at + 1, "DISTINCT") || t.find(at, hi, &["GROUP"]).is_some() {
            return None;
        }
        branches.push(items(t, at, hi));
    }
    let mut edits = Vec::new();
    let mut write = |(l, h, end): Item, cast: bool| {
        let item = t.span(l, h);
        let mut out = if cast { format!("__rdb_shown(({item})::bpchar)") } else { format!("__rdb_shown({item})") };
        if h == end {
            let name = crate::core::rql::join::pg_column_name(item);
            out.push_str(&format!(" AS {}", crate::core::rql::views::quote_ident(&name)));
        }
        edits.push((t.t[l].start, t.t[h - 1].end, out));
    };
    if let [items] = &branches[..] {
        for &(l, h, end) in items {
            if gives(t, l, h, &columns) == Gives::Mixed {
                write((l, h, end), false);
            }
        }
    } else {
        let width = branches[0].len();
        let star = |&(l, h, _): &Item| h <= l || t.kind(h - 1) == Some(Kind::Star);
        if branches.iter().any(|b| b.len() != width) || branches.iter().flatten().any(star) {
            return None;
        }
        for at in 0..width {
            let given: Vec<Gives> = branches.iter().map(|b| gives(t, b[at].0, b[at].1, &columns)).collect();
            // The first that has a type says whether the column is `bpchar`.
            let first = given.iter().find(|g| !matches!(g, Gives::Null | Gives::Constant)).copied();
            let char_first = match first {
                // Of one length, which the column then has.
                Some(own @ Gives::Char(_)) if given.iter().all(|g| *g == own || *g == Gives::Null) && given[0] == own => continue,
                Some(Gives::Char(_)) => true,
                Some(Gives::Mixed) => false,
                _ => continue,
            };
            for (branch, g) in branches.iter().zip(&given) {
                match g {
                    Gives::Char(_) | Gives::Mixed => write(branch[at], false),
                    _ if char_first => write(branch[at], true),
                    _ => {}
                }
            }
        }
    }
    if edits.is_empty() { None } else { Some(with_edits(sql, edits)) }
}

/// What may follow a select list.
const AFTER_ITEMS: &[&str] = &["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
/// What may follow a `FROM` clause.
const AFTER_FROM: &[&str] = &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
/// What may follow a `GROUP BY`.
const AFTER_GROUP: &[&str] = &["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
/// The calls whose value is no row's own.
const AGGREGATES: &[&str] = &[
    "count", "sum", "avg", "min", "max", "string_agg", "array_agg", "bool_and", "bool_or", "every", "any_value", "json_agg",
    "jsonb_agg", "json_object_agg", "jsonb_object_agg", "json_arrayagg", "json_objectagg", "mode", "percentile_cont",
    "percentile_disc", "grouping",
];
/// How many items times tokens are read at most.
const MOST_READ: usize = 1 << 22;
/// How many queries inside one another a column is followed through.
const DEEPEST: usize = 16;

/// The items of the `SELECT` at `at`, in a query that ends at `hi`.
fn items(t: &Text<'_>, at: usize, hi: usize) -> Vec<Item> {
    let from = after_quantifier(t, at + 1);
    let mut to = t.find(from, hi, AFTER_ITEMS).unwrap_or(hi);
    while to > from && t.text(to - 1) == ";" {
        to -= 1;
    }
    t.split(from, to).into_iter().map(|(l, h)| (l, t.find(l, h, &["AS"]).unwrap_or(h), h)).collect()
}

fn is_star(t: &Text<'_>, (l, h, _): Item) -> bool {
    h <= l || t.kind(h - 1) == Some(Kind::Star)
}

/// The name an item puts its value out under.
fn output_name(t: &Text<'_>, (l, h, end): Item) -> Option<String> {
    if h < end { t.name(end - 1) } else { Some(crate::core::rql::join::pg_column_name(t.span(l, h))) }
}

/// The table and the name of an item that is a column.
fn as_column(t: &Text<'_>, l: usize, h: usize) -> Option<(Option<String>, String)> {
    match h.checked_sub(l)? {
        1 => Some((None, t.name(l)?)),
        3 if t.kind(l + 1) == Some(Kind::Dot) => Some((Some(t.name(l)?), t.name(l + 2)?)),
        _ => None,
    }
}

/// A query in a `FROM` clause, read under `alias`.
struct Source {
    alias: String,
    lo: usize,
    hi: usize,
}

/// The query of a statement that is no set operation.
struct One<'a> {
    t: &'a Text<'a>,
    /// The `character(n)` columns of the tables it reads, and the names of
    /// their other columns.
    columns: &'a [(String, u32)],
    others: &'a [String],
    chars: &'a dyn Fn(&str) -> Option<Vec<(String, u32)>>,
}

impl One<'_> {
    /// `sql` with the items written that a group, or a query in the `FROM`
    /// clause of the `SELECT` at `at`, has; `None` when it has none.
    fn written(&self, sql: &str, at: usize) -> Option<String> {
        let t = self.t;
        let mut hi = t.t.len();
        while hi > at && t.text(hi - 1) == ";" {
            hi -= 1;
        }
        let edits = match (t.is(at + 1, "DISTINCT"), t.find(at, hi, &["GROUP"])) {
            (true, Some(_)) => return None,
            (true, None) => self.distinct(at, hi)?,
            (false, Some(group)) => self.grouped(at, group, hi)?,
            (false, None) => self.from_queries(at, hi)?,
        };
        Some(with_edits(sql, edits))
    }

    fn mixed(&self, (l, h, _): Item) -> bool {
        as_column(self.t, l, h).is_none() && gives(self.t, l, h, self.columns) == Gives::Mixed
    }

    /// Whether an item is computed from its row alone, or its group's key.
    fn of_a_row(&self, (l, h, _): Item) -> bool {
        let t = self.t;
        !(l..h).any(|i| t.is_any(i, &["OVER", "SELECT"]) || (t.is_any(i, AGGREGATES) && t.paren(i + 1)))
    }

    /// One value of a group's, with its blanks. They are no part of the value
    /// the group is told by: any of them stands for it.
    fn of_group(&self, item: Item) -> (usize, usize, String) {
        let t = self.t;
        let (l, h, end) = item;
        let mut out = format!("max({})", with_blanks(t.span(l, h)));
        if h == end {
            out.push_str(&format!(" AS {}", identifier(&output_name(t, item).unwrap_or_default())));
        }
        (t.t[l].start, t.t[h - 1].end, out)
    }

    fn grouped(&self, at: usize, group: usize, hi: usize) -> Option<Vec<(usize, usize, String)>> {
        let t = self.t;
        let items = items(t, at, hi);
        if !items.iter().any(|i| self.mixed(*i)) || items.iter().any(|i| is_star(t, *i)) || !t.is(group + 1, "BY") {
            return None;
        }
        let end = t.find(group + 2, hi, AFTER_GROUP).unwrap_or(hi);
        let terms = t.split(group + 2, end);
        // `ROLLUP`, `CUBE` and `GROUPING SETS` leave a key out of some groups.
        let sets = |&(l, h): &(usize, usize)| h <= l || t.paren(l) || t.is_any(l, &["ALL", "DISTINCT", "ROLLUP", "CUBE", "GROUPING"]);
        if terms.iter().any(sets) {
            return None;
        }
        let mut edits = Vec::new();
        for (n, &item) in items.iter().enumerate() {
            if !self.mixed(item) {
                continue;
            }
            if !self.of_a_row(item) {
                return None;
            }
            edits.push(self.of_group(item));
            // A term that names the item is its expression from here on: what
            // the item gives is no key any more.
            let alias = output_name(t, item);
            for &(l, h) in terms.iter().filter(|(l, h)| *h == *l + 1) {
                let ordinal = t.text(l).parse::<usize>() == Ok(n + 1);
                let named = alias.is_some() && t.name(l) == alias;
                if ordinal || (named && !self.is_input(&t.name(l)?, at, hi)?) {
                    edits.push((t.t[l].start, t.t[h - 1].end, t.span(item.0, item.1).to_string()));
                }
            }
        }
        Some(edits)
    }

    /// Whether `name` is a column of what the query reads, which a `GROUP BY`
    /// takes before an alias; `None` when that is not known.
    fn is_input(&self, name: &str, at: usize, hi: usize) -> Option<bool> {
        let t = self.t;
        let from = t.find(at, hi, &["FROM"])?;
        let end = t.find(from + 1, hi, AFTER_FROM).unwrap_or(hi);
        for (l, h) in t.split(from + 1, end) {
            // A table with or without a name of its own, and no join.
            let plain = h == l + 1 || h == l + 2 || (h == l + 3 && t.is(l + 1, "AS"));
            if !plain || (self.chars)(&t.name(l)?).is_none() {
                return None;
            }
        }
        let is = |c: &str| c.eq_ignore_ascii_case(name);
        Some(self.columns.iter().any(|(c, _)| is(c)) || self.others.iter().any(|c| is(c)))
    }

    /// `SELECT DISTINCT a, coalesce(c, 'zz')` as the groups of those values.
    fn distinct(&self, at: usize, hi: usize) -> Option<Vec<(usize, usize, String)>> {
        let t = self.t;
        let items = items(t, at, hi);
        if t.is(at + 2, "ON") || !items.iter().any(|i| self.mixed(*i)) {
            return None;
        }
        let from = t.find(at, hi, &["FROM"])?;
        if t.find(from, hi, &["HAVING", "WINDOW", "FOR"]).is_some() {
            return None;
        }
        let mut keys: Vec<&str> = Vec::new();
        for &item in &items {
            let (l, h, _) = item;
            let text = t.span(l, h);
            // A constant is the same in every group.
            let constant = h == l + 1 && (t.is_any(l, &["NULL", "TRUE", "FALSE"]) || (t.name(l).is_none() && !is_star(t, item)));
            if constant {
                continue;
            }
            if !(as_column(t, l, h).is_some() || (self.mixed(item) && self.of_a_row(item))) {
                return None;
            }
            keys.push(text);
        }
        let end = t.find(from, hi, &["ORDER", "LIMIT", "OFFSET", "FETCH"]).unwrap_or(hi);
        if t.is(end, "ORDER") {
            let to = t.find(end, hi, &["LIMIT", "OFFSET", "FETCH"]).unwrap_or(hi);
            for (l, h) in t.split(end + 2, to) {
                let h = t.find(l, h, &["ASC", "DESC", "NULLS"]).unwrap_or(h);
                let term = t.span(l, h);
                let listed = |i: &Item| t.span(i.0, i.1) == term || (h == l + 1 && t.name(l).is_some() && t.name(l) == output_name(t, *i));
                if term.parse::<usize>().is_err() && !items.iter().any(listed) {
                    return None;
                }
            }
        }
        let mut edits: Vec<_> = items.iter().filter(|i| self.mixed(**i)).map(|i| self.of_group(*i)).collect();
        edits.push((t.t[at + 1].start, t.t[at + 1].end, String::new()));
        let last = t.t[end - 1].end;
        edits.push((last, last, format!(" GROUP BY {}", keys.join(", "))));
        Some(edits)
    }

    /// The items that are such columns of the queries in the `FROM` clause.
    fn from_queries(&self, at: usize, hi: usize) -> Option<Vec<(usize, usize, String)>> {
        let t = self.t;
        let from = t.find(at, hi, &["FROM"])?;
        // Neither a query in brackets nor one of a `WITH`.
        if !t.is(0, "WITH") && !(from..hi).any(|i| t.paren(i) && t.is(i + 1, "SELECT")) {
            return None;
        }
        let items = items(t, at, hi);
        // Each item reads the text again.
        if items.len().saturating_mul(t.t.len()) > MOST_READ {
            return None;
        }
        let mut edits = Vec::new();
        for &item in &items {
            let (l, h, end) = item;
            if is_star(t, item) {
                self.star(item, at, hi, &mut edits);
            } else if let Some((table, name)) = as_column(t, l, h) {
                if let Some(read) = self.column(table.as_deref(), &name, at, hi, &mut edits, 0) {
                    let alias = if h == end { format!(" AS {}", identifier(&name)) } else { String::new() };
                    edits.push((t.t[l].start, t.t[h - 1].end, read + &alias));
                }
            } else if self.mixed(item) {
                let alias = if h == end { format!(" AS {}", identifier(&output_name(t, item)?)) } else { String::new() };
                edits.push((t.t[l].start, t.t[h - 1].end, format!("__rdb_shown({}){alias}", t.span(l, h))));
            }
        }
        (!edits.is_empty()).then_some(edits)
    }

    /// Writes a `*` over one such query as its columns; not when it has no
    /// such column, or a name twice.
    fn star(&self, (l, h, _): Item, at: usize, hi: usize, edits: &mut Vec<(usize, usize, String)>) {
        let t = self.t;
        let Some((sources, true)) = self.sources(at, hi) else { return };
        let [source] = &sources[..] else { return };
        // `*` or `s.*`.
        if h != l + 1 && !(h == l + 3 && t.name(l).as_ref() == Some(&source.alias)) {
            return;
        }
        let Some(select) = self.plain(source.lo, source.hi) else { return };
        let inner = items(t, select, source.hi);
        let names: Option<Vec<String>> = inner.iter().map(|i| if is_star(t, *i) { None } else { output_name(t, *i) }).collect();
        let Some(names) = names else { return };
        if names.len().saturating_mul(t.t.len()) > MOST_READ
            || names.iter().enumerate().any(|(n, name)| name == "?column?" || names[..n].contains(name))
        {
            return;
        }
        let read: Vec<Option<String>> = names.iter().map(|name| self.column(None, name, at, hi, edits, 0)).collect();
        if read.iter().all(Option::is_none) {
            return;
        }
        let alias = identifier(&source.alias);
        let written: Vec<String> = names
            .iter()
            .zip(read)
            .map(|(name, read)| format!("{} AS {}", read.unwrap_or_else(|| format!("{alias}.{}", identifier(name))), identifier(name)))
            .collect();
        edits.push((t.t[l].start, t.t[h - 1].end, written.join(", ")));
    }

    /// What reads the column `name` of the `SELECT` at `at` with its blanks,
    /// when it is such a value in a query of the `FROM` clause; `edits` is
    /// given the column that query puts it out in.
    fn column(
        &self,
        table: Option<&str>,
        name: &str,
        at: usize,
        hi: usize,
        edits: &mut Vec<(usize, usize, String)>,
        depth: usize,
    ) -> Option<String> {
        if depth >= DEEPEST {
            return None;
        }
        let t = self.t;
        let (sources, alone) = self.sources(at, hi)?;
        let source = match table {
            Some(table) => sources.iter().find(|s| s.alias == table)?,
            None if alone => sources.first()?,
            None => return None,
        };
        let select = self.plain(source.lo, source.hi)?;
        let inner = items(t, select, source.hi);
        if inner.iter().any(|i| is_star(t, *i)) {
            return None;
        }
        let mut same = inner.iter().filter(|i| output_name(t, **i).as_deref() == Some(name));
        let (item, None) = (*same.next()?, same.next()) else { return None };
        let read = match as_column(t, item.0, item.1) {
            Some((table, own)) => self.column(table.as_deref(), &own, select, source.hi, edits, depth + 1)?,
            None if self.mixed(item) && self.of_a_row(item) => with_blanks(t.span(item.0, item.1)),
            None => return None,
        };
        let hidden = identifier(&format!("__shown_{name}"));
        // Behind the last item, once for all that read it.
        let end = t.t[inner.last()?.2 - 1].end;
        let put = format!(", {read} AS {hidden}");
        if !edits.iter().any(|(lo, _, text)| *lo == end && *text == put) {
            edits.push((end, end, put));
        }
        Some(format!("{}.{hidden}", identifier(&source.alias)))
    }

    /// The `SELECT` of the query in `lo..hi`, when it is one that a column
    /// more changes nothing of.
    fn plain(&self, lo: usize, hi: usize) -> Option<usize> {
        let t = self.t;
        let alone = t.is(lo, "SELECT")
            && !t.is(lo + 1, "DISTINCT")
            && t.find(lo, hi, SET_OPERATORS).is_none()
            && t.find(lo, hi, &["GROUP", "INTO"]).is_none();
        alone.then_some(lo)
    }

    /// The queries in the `FROM` clause of the `SELECT` at `at`, and whether
    /// one of them is all of it.
    fn sources(&self, at: usize, hi: usize) -> Option<(Vec<Source>, bool)> {
        let t = self.t;
        let from = t.find(at, hi, &["FROM"])?;
        let end = t.find(from + 1, hi, AFTER_FROM).unwrap_or(hi);
        let with = if t.is(0, "WITH") { t.main(0, t.t.len())?.0 } else { Vec::new() };
        let mut out: Vec<Source> = Vec::new();
        let mut alone = false;
        let mut i = from + 1;
        while i < end {
            let begins = i == from + 1 || t.kind(i - 1) == Some(Kind::Comma) || t.is_any(i - 1, &["JOIN", "LATERAL"]);
            let found = if !begins {
                None
            } else if t.paren(i) && t.is(i + 1, "SELECT") {
                Some((None, i + 1, t.t[i].mate))
            } else {
                t.name(i).and_then(|name| {
                    let w = with.iter().find(|w| w.name == name)?;
                    // Read once, and under its own names: a column more is
                    // in the way of nothing else.
                    let uses = (0..t.t.len())
                        .filter(|&k| t.name(k).as_ref() == Some(&name) && t.kind(k + 1) != Some(Kind::Dot))
                        .count();
                    let once = !w.recursive && w.names.is_none() && uses == 2;
                    once.then_some((Some(name), w.lo, w.hi))
                })
            };
            let next = t.next(i);
            if let Some((own, lo, inner)) = found {
                let mut k = if t.is(next, "AS") { next + 1 } else { next };
                let word = k < end && !t.is_any(k, NOT_AN_ALIAS);
                let alias = if word { t.name(k) } else { None };
                if alias.is_some() {
                    k += 1;
                }
                // A list of names after it would have one too few.
                if !(k < end && t.paren(k))
                    && let Some(alias) = alias.or(own)
                {
                    out.push(Source { alias, lo, hi: inner });
                    alone = i == from + 1 && k == end;
                }
            }
            i = next;
        }
        Some((out, alone))
    }
}

/// What may stand after a relation that has no alias.
const NOT_AN_ALIAS: &[&str] = &[
    "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "NATURAL", "USING", "ON", "TABLESAMPLE", "LATERAL",
];

/// The text of `item` with its blanks: a text, which no table of a query's
/// rows takes them from.
fn with_blanks(item: &str) -> String {
    format!("substr(__rdb_shown({item}), 1)")
}

fn gives(t: &Text<'_>, l: usize, h: usize, columns: &[(String, u32)]) -> Gives {
    if h <= l {
        return Gives::Other;
    }
    if h == l + 1 && t.is(l, "NULL") {
        return Gives::Null;
    }
    if h == l + 1 && t.text(l).starts_with('\'') {
        return Gives::Constant;
    }
    let named = |i: usize| t.name(i).and_then(|name| columns.iter().find(|(c, _)| c.eq_ignore_ascii_case(&name))).map(|(_, n)| *n);
    let column = match h - l {
        1 => Some(l),
        3 if t.kind(l + 1) == Some(Kind::Dot) => Some(l + 2),
        _ => None,
    };
    if let Some(i) = column {
        // Two tables' columns of the name may differ in length: which one
        // this is does not tell, so it is none here.
        return match (t.name(i), named(i)) {
            (Some(name), Some(n)) if columns.iter().all(|(c, m)| !c.eq_ignore_ascii_case(&name) || *m == n) => Gives::Char(n),
            (_, Some(_)) => Gives::Mixed,
            _ => Gives::Other,
        };
    }
    let whole = (t.is(l, "CASE") && t.is(h - 1, "END"))
        || (t.is_any(l, &["COALESCE", "GREATEST", "LEAST"]) && t.paren(l + 1) && t.t[l + 1].mate == h - 1);
    if whole {
        let reads = (l..h).any(|i| named(i).is_some() || t.is_any(i, &["CHAR", "CHARACTER", "BPCHAR"]));
        return if reads { Gives::Mixed } else { Gives::Other };
    }
    let item = t.span(l, h);
    let cast = item.rfind("::").and_then(|at| parse_text_typmod(item[at + 2..].trim()));
    match cast {
        Some(Ok(TextTypmod::Bpchar(0))) => Gives::Mixed,
        Some(Ok(TextTypmod::Bpchar(n))) => Gives::Char(n),
        _ => Gives::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    fn chars(name: &str) -> Option<Vec<(String, u32)>> {
        (name == "t").then(|| vec![("c".to_string(), 4), ("d".to_string(), 6), ("id".to_string(), 0), ("v".to_string(), 0)])
    }

    #[test]
    fn an_item_with_no_length_of_its_own_is_shown_with_its_blanks() {
        for (sql, expected) in [
            ("SELECT coalesce(c, 'zz') FROM t", "SELECT __rdb_shown(coalesce(c, 'zz')) AS \"coalesce\" FROM t"),
            ("SELECT id, case when id = 1 then c else d end AS x FROM t", "SELECT id, __rdb_shown(case when id = 1 then c else d end) AS x FROM t"),
            (
                "SELECT c FROM t UNION SELECT d FROM t ORDER BY c",
                "SELECT __rdb_shown(c) AS \"c\" FROM t UNION SELECT __rdb_shown(d) AS \"d\" FROM t ORDER BY c",
            ),
            (
                "SELECT 1, c FROM t UNION ALL SELECT 2, 'q'",
                "SELECT 1, __rdb_shown(c) AS \"c\" FROM t UNION ALL SELECT 2, __rdb_shown(('q')::bpchar) AS \"?column?\"",
            ),
        ] {
            assert_eq!(rewrite(sql, &chars).map(|s| s.replace(" AS coalesce", " AS \"coalesce\"")).as_deref(), Some(expected), "{sql}");
        }
    }

    /// `~x~` in `expected` is the text of `x` with its blanks.
    fn check(sql: &str, expected: &str) {
        let part = |(n, part): (usize, &str)| if n % 2 == 1 { super::with_blanks(part) } else { part.to_string() };
        let want: String = expected.split('~').enumerate().map(part).collect();
        assert_eq!(rewrite(sql, &chars).as_deref(), Some(want.as_str()), "{sql}");
    }

    #[test]
    fn a_group_shows_one_of_its_values() {
        check(
            "SELECT coalesce(c, d) AS x, count(*) FROM t GROUP BY 1 ORDER BY 1",
            "SELECT max(~coalesce(c, d)~) AS x, count(*) FROM t GROUP BY coalesce(c, d) ORDER BY 1",
        );
        check(
            "SELECT id, coalesce(c, d) AS x FROM t GROUP BY id, x HAVING count(*) > 0",
            "SELECT id, max(~coalesce(c, d)~) AS x FROM t GROUP BY id, coalesce(c, d) HAVING count(*) > 0",
        );
        // An input column's name is that column's in a GROUP BY.
        check("SELECT coalesce(c, 'zz') AS c FROM t GROUP BY c;", "SELECT max(~coalesce(c, 'zz')~) AS c FROM t GROUP BY c;");
        check(
            "SELECT DISTINCT id, 1 AS one, coalesce(c, d) AS x FROM t WHERE id > 1 ORDER BY x DESC, 1 LIMIT 3",
            "SELECT  id, 1 AS one, max(~coalesce(c, d)~) AS x FROM t WHERE id > 1 GROUP BY id, coalesce(c, d) ORDER BY x DESC, 1 LIMIT 3",
        );
    }

    #[test]
    fn a_query_in_the_from_clause_puts_out_one_column_more() {
        check(
            "SELECT x FROM (SELECT coalesce(c, d) AS x, id FROM t ORDER BY id) s WHERE x > 'a'",
            "SELECT s.__shown_x AS x FROM (SELECT coalesce(c, d) AS x, id, ~coalesce(c, d)~ AS __shown_x FROM t ORDER BY id) s WHERE x > 'a'",
        );
        check(
            "WITH w AS (SELECT coalesce(c, d) AS x, id FROM t) SELECT * FROM w",
            "WITH w AS (SELECT coalesce(c, d) AS x, id, ~coalesce(c, d)~ AS __shown_x FROM t) SELECT w.__shown_x AS x, w.id AS id FROM w",
        );
        // Through two, beside a table, and read twice.
        check(
            "SELECT s.x, s.x AS y FROM t JOIN (SELECT x FROM (SELECT coalesce(c, d) AS x FROM t) q) s ON true",
            "SELECT s.__shown_x AS x, s.__shown_x AS y FROM t JOIN (SELECT x, q.__shown_x AS __shown_x \
             FROM (SELECT coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) q) s ON true",
        );
    }

    #[test]
    fn any_other_statement_is_left() {
        for sql in [
            "SELECT c FROM t",
            "SELECT c FROM t UNION SELECT c FROM t",
            "SELECT c FROM t UNION ALL SELECT NULL",
            "SELECT v FROM t UNION SELECT c FROM t",
            "SELECT coalesce(v, 'zz') FROM t",
            "SELECT DISTINCT coalesce(v, 'zz') FROM t",
            "SELECT DISTINCT ON (id) coalesce(c, 'zz') FROM t",
            "SELECT DISTINCT coalesce(c, 'zz'), max(c) OVER () FROM t",
            "SELECT DISTINCT coalesce(c, 'zz') FROM t ORDER BY lower(c)",
            "SELECT coalesce(c, 'zz') FROM t GROUP BY ROLLUP (1)",
            // Which of the two `z` a column is not told.
            "SELECT coalesce(c, 'zz') AS z FROM t, u GROUP BY z",
            "SELECT x FROM (SELECT coalesce(v, 'zz') AS x FROM t) s",
            "SELECT x FROM (SELECT coalesce(c, 'zz') AS x FROM t) s (x)",
            "SELECT x FROM (SELECT DISTINCT coalesce(c, 'zz') AS x FROM t) s",
            "SELECT * FROM (SELECT c, v FROM t) s",
            "WITH w AS (SELECT coalesce(c, 'zz') AS x FROM t) SELECT a.x FROM w a, w b",
            "WITH w (x) AS (SELECT coalesce(c, 'zz') FROM t) SELECT x FROM w",
            "SELECT coalesce(c, 'zz') INTO v FROM t",
        ] {
            assert_eq!(rewrite(sql, &chars), None, "{sql}");
        }
    }
}
