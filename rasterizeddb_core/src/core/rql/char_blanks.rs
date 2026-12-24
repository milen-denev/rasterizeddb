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
    over_tables(database, sql, real)
}

fn over_tables(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    rewrite(sql, &|name| {
        let temporary = real(name);
        let view = database.schema_view(temporary.as_deref().unwrap_or(name))?;
        let of = |f: &crate::core::row::schema::SchemaField| match f.text_typmod() {
            Some(TextTypmod::Bpchar(n)) => (f.name.clone(), n),
            _ => (f.name.clone(), 0),
        };
        Some(super::nullable::visible_fields(&view.schema().fields).iter().filter(|f| !f.is_deleted).map(of).collect())
    })
}

/// [`rewrite_in`] of a statement that has been written so, once the calls of
/// the database's functions in it are put in: what those give is new to it.
pub(crate) fn of_calls(database: &Database, sql: &str) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"bpchar") || crate::core::statement_clock::front_end() {
        return None;
    }
    over_tables(database, sql, &|_| None)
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
    let has = |w: &[u8]| contains_ignore_ascii_case(sql, w);
    if !(starts_with_keyword(head, "SELECT") || starts_with_keyword(head, "WITH"))
        // Written so already, where its grouping sets were.
        || has(b"__rdb_shown(")
    {
        return false;
    }
    [
        &b"union"[..], b"intersect", b"except", b"coalesce", b"case", b"greatest", b"least", b"bpchar", b"rollup", b"cube",
        b"grouping", b"_value", b"lag", b"lead", b"array_agg",
    ]
    .iter()
    .any(|w| has(w))
        // An array or a subquery as an item, or a list of rows, where something is padded.
        || ((has(b"array") || has(b"values") || has(b"(select") || has(b"( select") || has(b"__rdb_record") || has(b"concat") || has(b"format"))
            && (super::type_modifier::has_padded_columns() || has(b"char")))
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
    if let [at] = selects[..] {
        return (One { t, columns: &columns, others: &others, chars }).written(sql, at);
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
/// How often a `WITH` query may be read to be followed.
const MOST_USES: usize = 8;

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
    /// The names a list gives its columns, and the token that closes it.
    names: Option<(Vec<String>, usize)>,
    /// The token in the `FROM` clause that gives it its alias.
    named: usize,
    /// Its first token there.
    at: usize,
    /// The `WITH` query it is, when others read that too.
    shared: Option<String>,
}

/// What a query makes of the rows it reads.
#[derive(Clone, Copy)]
enum Shape {
    /// One row of each, or one of all.
    Rows,
    /// `SELECT DISTINCT`.
    Distinct,
    /// The `GROUP` at this token.
    Groups(usize),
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

type Edits = Vec<(usize, usize, String)>;

/// Adds those of `more` that `edits` has not: two items may read one column
/// of a query.
fn add(edits: &mut Edits, more: Edits) {
    for edit in more {
        if !edits.contains(&edit) {
            edits.push(edit);
        }
    }
}

/// The calls that answer their first argument, or gather it.
const KEEPS: &[&str] = &["max", "min", "any_value", "array_agg", "first_value", "last_value", "nth_value", "lag", "lead"];

/// The calls that are given a `character(n)` as it is, its blanks in it, where
/// others are given a text without them.
const SEE_BLANKS: &[&str] = &[
    "to_json", "to_jsonb", "json_build_object", "jsonb_build_object", "json_build_array", "jsonb_build_array", "json_agg",
    "jsonb_agg", "json_object_agg", "jsonb_object_agg", "concat", "concat_ws", "format", "octet_length", "__rdb_record_json",
    "__rdb_record_json_of", "__rdb_record", "__rdb_record_of",
];

impl One<'_> {
    /// `sql` with the items written that a group, or a query in the `FROM`
    /// clause of the `SELECT` at `at`, has; `None` when it has none.
    fn written(&self, sql: &str, at: usize) -> Option<String> {
        let t = self.t;
        let mut hi = t.t.len();
        while hi > at && t.text(hi - 1) == ";" {
            hi -= 1;
        }
        let mut edits = Vec::new();
        match self.shape(at, hi)? {
            Shape::Distinct => self.distinct(at, hi, &mut edits)?,
            Shape::Groups(group) => self.grouped(at, group, hi, &mut edits)?,
            Shape::Rows => self.rows(at, hi, &mut edits)?,
        }
        (!edits.is_empty()).then(|| with_edits(sql, edits))
    }

    fn shape(&self, at: usize, hi: usize) -> Option<Shape> {
        let t = self.t;
        let distinct = t.is(at + 1, "DISTINCT");
        match t.find(at, hi, &["GROUP"]) {
            None if distinct => (!t.is(at + 2, "ON")).then_some(Shape::Distinct),
            None => Some(Shape::Rows),
            Some(group) => (!distinct && t.is(group + 1, "BY")).then_some(Shape::Groups(group)),
        }
    }

    fn mixed(&self, (l, h, _): Item) -> bool {
        as_column(self.t, l, h).is_none() && gives(self.t, l, h, self.columns) == Gives::Mixed
    }

    /// Whether an item is computed from its row alone, or its group's key.
    fn of_a_row(&self, (l, h, _): Item) -> bool {
        let t = self.t;
        !(l..h).any(|i| t.is_any(i, &["OVER", "SELECT"]) || (t.is_any(i, AGGREGATES) && t.paren(i + 1)))
    }

    /// Whether the column `name` is a `character(n)` of every table of the
    /// statement that has one of the name.
    fn is_char(&self, name: &str) -> bool {
        self.columns.iter().any(|(c, _)| c.eq_ignore_ascii_case(name)) && !self.others.iter().any(|c| c.eq_ignore_ascii_case(name))
    }

    /// Puts `text`, the value of `item` with its blanks, in the item's place.
    fn put(&self, item: Item, text: String, edits: &mut Edits) {
        let t = self.t;
        let (l, h, end) = item;
        let alias = if h == end { format!(" AS {}", identifier(&output_name(t, item).unwrap_or_default())) } else { String::new() };
        edits.push((t.t[l].start, t.t[h - 1].end, text + &alias));
    }

    /// The text of the expression `l..h` of the `SELECT` at `at`, a value
    /// with its blanks in it: a `character(n)`, what keeps one, and a column
    /// that a query of the `FROM` clause puts out as one, for which `edits`
    /// is given that query's column more. `plain`: also of a column, whose
    /// own length fills it where it is shown as it is.
    #[allow(clippy::too_many_arguments)]
    fn kept(&self, l: usize, h: usize, at: usize, hi: usize, plain: bool, edits: &mut Edits, depth: usize) -> Option<String> {
        let t = self.t;
        if h <= l || depth >= DEEPEST || t.is_any(l, &["SELECT", "WITH", "VALUES"]) {
            return None;
        }
        if let Some((table, name)) = as_column(t, l, h) {
            let read = self.column(table.as_deref(), &name, at, hi, edits, depth + 1);
            return read.or_else(|| (plain && self.through(table.as_deref(), &name, at, hi, depth + 1)).then(|| with_blanks(t.span(l, h))));
        }
        if t.paren(l) && t.t[l].mate == h - 1 {
            return self.kept(l + 1, h - 1, at, hi, plain, edits, depth + 1).map(|inner| format!("({inner})"));
        }
        if t.is_any(l, KEEPS) && t.paren(l + 1) {
            return self.kept_by_call(l, h, at, hi, plain, edits, depth);
        }
        if self.of_a_row((l, h, h)) && self.mixed((l, h, h)) {
            return Some(with_blanks(t.span(l, h)));
        }
        // The values it may come from, the one that has the type first.
        let from = if t.is_any(l, &["COALESCE", "GREATEST", "LEAST"]) && t.paren(l + 1) && t.t[l + 1].mate == h - 1 {
            t.split(l + 2, h - 1)
        } else if t.is(l, "CASE") && t.is(h - 1, "END") {
            self.results(l, h - 1)
        } else if plain && matches!(gives(t, l, h, &[]), Gives::Char(_)) {
            return Some(with_blanks(t.span(l, h)));
        } else {
            return None;
        };
        let typed = |&&(a, b): &&(usize, usize)| !matches!(gives(t, a, b, &[]), Gives::Null | Gives::Constant);
        let first = *from.iter().find(typed)?;
        let mut parts = Vec::new();
        for &(a, b) in &from {
            match self.kept(a, b, at, hi, true, edits, depth + 1) {
                Some(part) => parts.push((a, b, part)),
                None if (a, b) == first => return None,
                // `coalesce(c, (SELECT 'zz'::char(4)))`.
                None if t.paren(a) && t.is(a + 1, "SELECT") => {
                    let mut own = Vec::new();
                    self.inside(a, b, at, hi, &mut own, depth + 1);
                    let (start, end) = (t.t[a].start, t.t[b - 1].end);
                    let (own, more): (Edits, Edits) = own.into_iter().partition(|e| e.0 >= start && e.1 <= end);
                    add(edits, more);
                    if !own.is_empty() {
                        let own = own.into_iter().map(|(l, h, put)| (l - start, h - start, put)).collect();
                        parts.push((a, b, with_edits(t.span(a, b), own)));
                    }
                }
                None => {}
            }
        }
        parts.sort_by_key(|p| p.0);
        let mut out = String::new();
        let mut from = l;
        for (a, b, part) in parts {
            out.push_str(&format!("{} {part} ", t.span(from, a)));
            from = b;
        }
        out.push_str(t.span(from, h));
        Some(out)
    }

    /// `max(coalesce(c, 'zz')) FILTER (…) OVER (…)`: the call of the value
    /// with its blanks.
    #[allow(clippy::too_many_arguments)]
    fn kept_by_call(&self, l: usize, h: usize, at: usize, hi: usize, plain: bool, edits: &mut Edits, depth: usize) -> Option<String> {
        let t = self.t;
        let close = t.t[l + 1].mate;
        // Nothing but what belongs to the call after it.
        let mut i = close + 1;
        while i < h {
            i = match () {
                _ if t.is(i, "FILTER") && t.paren(i + 1) => t.next(i + 1),
                _ if t.is(i, "OVER") => t.next(i + 1),
                _ => return None,
            };
        }
        let distinct = t.is(l + 2, "DISTINCT");
        let from = l + 2 + usize::from(distinct);
        let (_, to) = *t.split(from, close).first()?;
        let to = t.find(from, to, &["ORDER"]).unwrap_or(to);
        // Values that differ in their blanks alone are one, and a sort has
        // to be by what is told apart.
        if distinct && (as_column(t, from, to).is_none() || t.find(from, close, &["ORDER"]).is_some()) {
            return None;
        }
        // The greatest of a column's values is one of that column.
        let own = t.is_any(l, &["MAX", "MIN"]) && !t.is(close + 1, "OVER") && as_column(t, from, to).is_some();
        let value = self.kept(from, to, at, hi, plain || !own, edits, depth + 1)?;
        Some(format!("{} {value} {}", t.span(l, from), t.span(to, h)))
    }

    /// The results of the `CASE` in `l..end`, that of its `ELSE` first, as
    /// PostgreSQL has them for their type.
    fn results(&self, l: usize, end: usize) -> Vec<(usize, usize)> {
        let t = self.t;
        let mut out = Vec::new();
        let mut i = l + 1;
        let mut nested = 0;
        while i < end {
            if t.is(i, "CASE") {
                nested += 1;
            } else if t.is(i, "END") && nested > 0 {
                nested -= 1;
            } else if nested == 0 && t.is_any(i, &["THEN", "ELSE"]) {
                let (from, mut to, mut inner) = (i + 1, i + 1, 0);
                while to < end && !(inner == 0 && t.is_any(to, &["WHEN", "ELSE"])) {
                    inner += usize::from(t.is(to, "CASE"));
                    inner -= usize::from(inner > 0 && t.is(to, "END"));
                    to = t.next(to);
                }
                if t.is(i, "ELSE") {
                    out.insert(0, (from, to));
                } else {
                    out.push((from, to));
                }
                i = to;
                continue;
            }
            i = t.next(i);
        }
        out
    }

    /// Whether a column of the `SELECT` at `at` is a table's `character(n)`,
    /// through any queries of the `FROM` clause.
    fn through(&self, table: Option<&str>, name: &str, at: usize, hi: usize, depth: usize) -> bool {
        if depth >= DEEPEST {
            return false;
        }
        let Some((sources, alone)) = self.sources(at, hi) else { return self.is_char(name) };
        let source = match table {
            Some(table) => sources.iter().find(|s| s.alias == table),
            None if alone => sources.first(),
            None => None,
        };
        let Some(source) = source else { return self.is_char(name) };
        let Some(select) = self.alone(source.lo, source.hi) else { return self.of_one_length(source, name).unwrap_or(false) };
        let inner = items(self.t, select, source.hi);
        let Some(n) = self.numbered(source, &inner, name) else { return false };
        match as_column(self.t, inner[n].0, inner[n].1) {
            Some((table, own)) => self.through(table.as_deref(), &own, select, source.hi, depth + 1),
            None => false,
        }
    }

    /// Whether every branch of `source`, a set operation or a `VALUES` list,
    /// has a `character(n)` of the same length for its column `name`, which
    /// that column then is.
    fn of_one_length(&self, source: &Source, name: &str) -> Option<bool> {
        let t = self.t;
        let lists: Vec<Vec<Item>> = if t.is(source.lo, "VALUES") {
            self.lists(source)?.into_iter().map(|(_, row)| row).collect()
        } else if let Some((_, lists, _)) = self.branches(source) {
            lists
        } else {
            self.taken_from(source)?
        };
        let n = self.numbered(source, &lists[0], name)?;
        let given = |list: &Vec<Item>| list.get(n).map(|i| gives(t, i.0, i.1, self.columns));
        let own = given(&lists[0])?;
        Some(matches!(own, Gives::Char(_)) && lists.iter().all(|list| given(list).is_some_and(|g| g == own || g == Gives::Null)))
    }

    /// The keys of a `GROUP BY` in `lo..hi`, also those in a `ROLLUP`, a
    /// `CUBE`, a `GROUPING SETS` or a set of them, and whether one is.
    fn keys(&self, lo: usize, hi: usize, out: &mut Vec<(usize, usize)>, depth: usize) -> Option<bool> {
        let t = self.t;
        let mut sets = false;
        for (l, h) in t.split(lo, hi) {
            let l = if t.is_any(l, &["ALL", "DISTINCT"]) { l + 1 } else { l };
            let inner = match () {
                // An empty set.
                _ if h <= l => continue,
                _ if t.is_any(l, &["ROLLUP", "CUBE"]) && t.paren(l + 1) => Some(l + 1),
                _ if t.is(l, "GROUPING") && t.is(l + 1, "SETS") && t.paren(l + 2) => Some(l + 2),
                _ if t.paren(l) && t.t[l].mate == h - 1 => Some(l),
                _ => None,
            };
            match inner {
                Some(open) if depth < DEEPEST => {
                    sets |= open > l;
                    sets |= self.keys(open + 1, t.t[open].mate, out, depth + 1)?;
                }
                Some(_) => return None,
                None => out.push((l, h)),
            }
        }
        Some(sets)
    }

    /// Whether `a` and `b` are the same tokens.
    fn same(&self, a: (usize, usize), b: (usize, usize)) -> bool {
        let t = self.t;
        a.1 - a.0 == b.1 - b.0
            && (0..a.1 - a.0).all(|k| {
                let (x, y) = (t.text(a.0 + k), t.text(b.0 + k));
                if t.kind(a.0 + k) == Some(Kind::Word) { x.eq_ignore_ascii_case(y) } else { x == y }
            })
    }

    /// The value of an item of the `SELECT` at `at`, whose groups the `GROUP`
    /// at `group` makes, with its blanks. They are no part of the value a
    /// group is told by: any of the group's stands for it. The keys that name
    /// the item by its place or its alias are its expression from here on,
    /// as what it gives is no key any more.
    fn of_group(&self, items: &[Item], n: usize, at: usize, group: usize, hi: usize, edits: &mut Edits) -> Option<String> {
        let t = self.t;
        let item = items[n];
        let (l, h, _) = item;
        let mut keys = Vec::new();
        let end = t.find(group + 2, hi, AFTER_GROUP).unwrap_or(hi);
        let sets = self.keys(group + 2, end, &mut keys, 0)?;
        if !self.of_a_row(item) {
            return self.kept(l, h, at, hi, sets, edits, 0);
        }
        let mut more = Vec::new();
        let value = self.kept(l, h, at, hi, sets, &mut more, 0)?;
        let alias = output_name(t, item);
        let column = as_column(t, l, h).map(|(_, name)| name);
        let mut is_key = false;
        for &(a, b) in &keys {
            let ordinal = b == a + 1 && t.text(a).parse::<usize>() == Ok(n + 1);
            let named = b == a + 1 && t.name(a).is_some() && t.name(a) == alias;
            // An input column's name is that column's in a `GROUP BY`.
            if ordinal || (named && t.name(a) != column && !self.is_input(&t.name(a)?, at, hi)?) {
                is_key = true;
                more.push((t.t[a].start, t.t[b - 1].end, t.span(l, h).to_string()));
            } else {
                let own = as_column(t, a, b).map(|(_, name)| name);
                is_key |= self.same((a, b), (l, h)) || (column.is_some() && own == column);
            }
        }
        // A set without the key shows NULL; what is computed from several
        // keys, or from one, is not told.
        if sets && !is_key {
            return None;
        }
        add(edits, more);
        Some(match sets {
            true => format!("CASE WHEN grouping({}) = 0 THEN max({value}) END", t.span(l, h)),
            false => format!("max({value})"),
        })
    }

    fn grouped(&self, at: usize, group: usize, hi: usize, edits: &mut Edits) -> Option<()> {
        let t = self.t;
        let items = items(t, at, hi);
        if items.iter().any(|i| is_star(t, *i)) || items.len().saturating_mul(t.t.len()) > MOST_READ {
            return None;
        }
        for (n, &item) in items.iter().enumerate() {
            if let Some(value) = self.of_group(&items, n, at, group, hi, edits) {
                self.put(item, value, edits);
            } else if self.picks_of_a_query(item.0, item.1) {
                self.beside_a_query(item.0, item.1, at, hi, true, edits, 0);
            } else if !self.of_a_row(item) {
                self.calls(item.0, item.1, at, hi, true, edits, 0);
            }
        }
        Some(())
    }

    /// Whether `name` is a column of what the query reads, which a `GROUP BY`
    /// takes before an alias; `None` when that is not known.
    fn is_input(&self, name: &str, at: usize, hi: usize) -> Option<bool> {
        let t = self.t;
        let from = t.find(at, hi, &["FROM"])?;
        let end = t.find(from + 1, hi, AFTER_FROM).unwrap_or(hi);
        let (sources, alone) = self.sources(at, hi)?;
        if alone {
            let source = sources.first()?;
            let inner = items(t, self.alone(source.lo, source.hi)?, source.hi);
            if inner.iter().any(|i| is_star(t, *i)) {
                return None;
            }
            return Some(self.numbered(source, &inner, name).is_some());
        }
        let mut found = false;
        for (l, h) in t.split(from + 1, end) {
            // A table with or without a name of its own, and no join.
            let plain = h == l + 1 || h == l + 2 || (h == l + 3 && t.is(l + 1, "AS"));
            if !plain {
                return None;
            }
            found |= (self.chars)(&t.name(l)?)?.iter().any(|(c, _)| c.eq_ignore_ascii_case(name));
        }
        Some(found)
    }

    /// `SELECT DISTINCT a, coalesce(c, 'zz')` as the groups of those values.
    fn distinct(&self, at: usize, hi: usize, edits: &mut Edits) -> Option<()> {
        let t = self.t;
        let items = items(t, at, hi);
        let mut made = Vec::new();
        let mut shown = Vec::new();
        for &item in &items {
            if self.of_a_row(item)
                && let Some(value) = self.kept(item.0, item.1, at, hi, false, &mut made, 0)
            {
                shown.push((item, value));
            }
        }
        if shown.is_empty() || !self.as_groups(at, hi, &items, &mut made) {
            return None;
        }
        add(edits, made);
        for (item, value) in shown {
            self.put(item, format!("max({value})"), edits);
        }
        Some(())
    }

    /// Writes the `SELECT DISTINCT` at `at` as one of groups.
    fn as_groups(&self, at: usize, hi: usize, items: &[Item], edits: &mut Edits) -> bool {
        let t = self.t;
        let Some(from) = t.find(at, hi, &["FROM"]) else { return false };
        if t.find(from, hi, &["HAVING", "WINDOW", "FOR"]).is_some() {
            return false;
        }
        let mut keys: Vec<&str> = Vec::new();
        for &item in items {
            let (l, h, _) = item;
            // A constant is the same in every group.
            let constant = h == l + 1 && (t.is_any(l, &["NULL", "TRUE", "FALSE"]) || (t.name(l).is_none() && !is_star(t, item)));
            if constant {
                continue;
            }
            if !(as_column(t, l, h).is_some() || (self.mixed(item) && self.of_a_row(item))) {
                return false;
            }
            keys.push(t.span(l, h));
        }
        let end = t.find(from, hi, &["ORDER", "LIMIT", "OFFSET", "FETCH"]).unwrap_or(hi);
        if keys.is_empty() || end <= from + 1 {
            return false;
        }
        if t.is(end, "ORDER") {
            let to = t.find(end, hi, &["LIMIT", "OFFSET", "FETCH"]).unwrap_or(hi);
            for (l, h) in t.split(end + 2, to) {
                let h = t.find(l, h, &["ASC", "DESC", "NULLS"]).unwrap_or(h);
                let term = t.span(l, h);
                let listed = |i: &Item| t.span(i.0, i.1) == term || (h == l + 1 && t.name(l).is_some() && t.name(l) == output_name(t, *i));
                if term.parse::<usize>().is_err() && !items.iter().any(listed) {
                    return false;
                }
            }
        }
        edits.push((t.t[at + 1].start, t.t[at + 1].end, String::new()));
        let last = t.t[end - 1].end;
        edits.push((last, last, format!(" GROUP BY {}", keys.join(", "))));
        true
    }

    /// The items of a query that gives a row for each it reads, or one.
    fn rows(&self, at: usize, hi: usize, edits: &mut Edits) -> Option<()> {
        let t = self.t;
        let items = items(t, at, hi);
        // Each item reads the text again.
        if items.len().saturating_mul(t.t.len()) > MOST_READ {
            return None;
        }
        for &item in &items {
            let (l, h, _) = item;
            if is_star(t, item) {
                self.star(item, at, hi, edits);
            } else if self.of_a_row(item) && self.mixed(item) {
                self.put(item, format!("__rdb_shown({})", t.span(l, h)), edits);
            } else if let Some(value) = self.kept(l, h, at, hi, false, edits, 0) {
                self.put(item, value, edits);
            } else {
                self.inside(l, h, at, hi, edits, 0);
            }
        }
        Some(())
    }

    /// The values in `l..h`, an item of the `SELECT` at `at` that is a
    /// subquery, an array or a row, each written with its blanks where it
    /// stands.
    fn inside(&self, l: usize, h: usize, at: usize, hi: usize, edits: &mut Edits, depth: usize) {
        let t = self.t;
        if depth >= DEEPEST {
            return;
        }
        if t.paren(l) && t.t[l].mate + 1 == h {
            match t.is(l + 1, "SELECT") {
                true => self.subquery(l + 1, h - 1, edits, depth + 1),
                false => self.inside(l + 1, h - 1, at, hi, edits, depth + 1),
            }
        } else if t.is(l, "ARRAY") && t.paren(l + 1) && t.t[l + 1].mate + 1 == h {
            self.subquery(l + 2, h - 1, edits, depth + 1);
        } else if self.picks_of_a_query(l, h) {
            self.beside_a_query(l, h, at, hi, false, edits, depth);
        } else if t.is(l, "ARRAY") && t.text(l + 1) == "[" {
            let mut more = Vec::new();
            let close = t.t[l + 1].mate;
            let length = match close + 1 == h {
                true => Some(0),
                // `ARRAY[…]::char(6)[]`.
                false => t
                    .span(close + 1, h)
                    .strip_prefix("::")
                    .and_then(|ty| ty.trim_end().strip_suffix("[]"))
                    .and_then(|ty| match parse_text_typmod(ty.trim()) {
                        Some(Ok(TextTypmod::Bpchar(n))) => Some(n),
                        _ => None,
                    }),
            };
            if let Some(length) = length
                && self.elements(l + 2, close, length, at, hi, &mut false, &mut more, depth + 1).is_some()
            {
                add(edits, more);
            }
        } else if t.is_any(l, &["__rdb_record", "__rdb_record_of"]) && t.paren(l + 1) && t.t[l + 1].mate + 1 == h {
            // Names and values in turn, behind whether there is a row.
            let first = 1 + usize::from(t.is(l, "__rdb_record_of"));
            for (a, b) in t.split(l + 2, h - 1).into_iter().skip(first).step_by(2) {
                let mut more = Vec::new();
                match self.kept(a, b, at, hi, false, &mut more, depth + 1) {
                    Some(value) => {
                        add(edits, more);
                        edits.push((t.t[a].start, t.t[b - 1].end, value));
                    }
                    None => self.inside(a, b, at, hi, edits, depth + 1),
                }
            }
        } else {
            self.calls(l, h, at, hi, false, edits, depth);
        }
    }

    /// Whether `l..h` is `coalesce((SELECT …), …)`, or `greatest` or `least`
    /// of the like. `ARRAY(SELECT c …)` is written as the first.
    fn picks_of_a_query(&self, l: usize, h: usize) -> bool {
        let t = self.t;
        t.is_any(l, &["COALESCE", "GREATEST", "LEAST"])
            && t.paren(l + 1)
            && t.t[l + 1].mate + 1 == h
            && t.paren(l + 2)
            && t.is(l + 3, "SELECT")
    }

    /// The values of such a call. The first gives the type: the others are of
    /// it where that one is. `grouped`: a value of the row is the group's key.
    #[allow(clippy::too_many_arguments)]
    fn beside_a_query(&self, l: usize, h: usize, at: usize, hi: usize, grouped: bool, edits: &mut Edits, depth: usize) {
        let t = self.t;
        let mut more = Vec::new();
        for (n, (a, b)) in t.split(l + 2, h - 1).into_iter().enumerate() {
            if n > 0 && more.is_empty() {
                break;
            }
            if t.paren(a) {
                self.inside(a, b, at, hi, &mut more, depth + 1);
                continue;
            }
            let mut read = Vec::new();
            if let Some(value) = self.kept(a, b, at, hi, true, &mut read, depth + 1) {
                add(&mut more, read);
                // (Any of the group's stands for the key.)
                let key = grouped && self.of_a_row((a, b, b)) && !matches!(gives(t, a, b, &[]), Gives::Char(_));
                let value = if key { format!("max({value})") } else { value };
                more.push((t.t[a].start, t.t[b - 1].end, value));
            }
        }
        add(edits, more);
    }

    /// Writes the arguments of the calls in `l..h` that are given a
    /// `character(n)` whole ([`SEE_BLANKS`]). `grouped`: those an aggregate
    /// reads or gives alone, as any other has to stay the group's key.
    #[allow(clippy::too_many_arguments)]
    fn calls(&self, l: usize, h: usize, at: usize, hi: usize, grouped: bool, edits: &mut Edits, depth: usize) {
        let t = self.t;
        if depth >= DEEPEST {
            return;
        }
        let mut i = l;
        while i < h {
            // A subquery reads what is its own.
            if t.paren(i) && t.is_any(i + 1, &["SELECT", "WITH", "VALUES"]) {
                i = t.next(i);
                continue;
            }
            let call = t.is_any(i, SEE_BLANKS)
                && t.paren(i + 1)
                && t.t[i + 1].mate < h
                && !(i > 0 && t.kind(i - 1) == Some(Kind::Dot));
            if !call {
                i += 1;
                continue;
            }
            let close = t.t[i + 1].mate;
            // A table's own column is filled where a row or a document is made.
            let plain = t.is_any(i, &["concat", "concat_ws", "format"]);
            let of_a_group = grouped && !t.is_any(i, AGGREGATES);
            let given = t.split(i + 2, close);
            // Each reads the text again.
            if given.len().saturating_mul(t.t.len()) > MOST_READ {
                return;
            }
            for (a, b) in given {
                let b = t.find(a, b, &["ORDER"]).unwrap_or(b);
                if b <= a || t.is(a, "DISTINCT") || (of_a_group && self.of_a_row((a, b, b))) {
                    continue;
                }
                let mut more = Vec::new();
                match self.kept(a, b, at, hi, plain, &mut more, depth + 1) {
                    Some(value) => {
                        add(edits, more);
                        edits.push((t.t[a].start, t.t[b - 1].end, value));
                    }
                    None if of_a_group => self.calls(a, b, at, hi, true, edits, depth + 1),
                    None => self.inside(a, b, at, hi, edits, depth + 1),
                }
            }
            i = close + 1;
        }
    }

    /// The one column of the subquery in `lo..hi`.
    fn subquery(&self, lo: usize, hi: usize, edits: &mut Edits, depth: usize) {
        let t = self.t;
        let Some(select) = self.alone(lo, hi) else { return };
        let list = items(t, select, hi);
        let &[item] = &list[..] else { return };
        if is_star(t, item) {
            return;
        }
        let mut more = Vec::new();
        match self.shape(select, hi) {
            Some(Shape::Rows) => {}
            Some(Shape::Groups(group)) => {
                let value = match as_column(t, item.0, item.1) {
                    // A table's own, which is a key here or an error.
                    Some((table, name)) if self.through(table.as_deref(), &name, select, hi, depth) => {
                        Some(format!("max({})", with_blanks(t.span(item.0, item.1))))
                    }
                    _ => self.of_group(&list, 0, select, group, hi, &mut more),
                };
                if let Some(value) = value {
                    add(edits, more);
                    self.put(item, value, edits);
                }
                return;
            }
            _ => return,
        }
        match self.kept(item.0, item.1, select, hi, true, &mut more, depth) {
            Some(value) => {
                add(edits, more);
                self.put(item, value, edits);
            }
            None => self.inside(item.0, item.1, select, hi, edits, depth),
        }
    }

    /// The elements `lo..hi` of an array, each cast to `character(length)`
    /// where that is not zero. `None` when the first that has a type has
    /// another, which the array is of then; `typed`: one was `character`.
    #[allow(clippy::too_many_arguments)]
    fn elements(
        &self,
        lo: usize,
        hi: usize,
        length: u32,
        at: usize,
        end: usize,
        typed: &mut bool,
        edits: &mut Edits,
        depth: usize,
    ) -> Option<()> {
        let t = self.t;
        if depth >= DEEPEST {
            return None;
        }
        for (a, b) in t.split(lo, hi) {
            if b <= a {
                return None;
            }
            // `[…]` in an ARRAY is one too.
            let open = if t.is(a, "ARRAY") { a + 1 } else { a };
            if t.text(open) == "[" && t.t[open].mate + 1 == b {
                self.elements(open + 1, b - 1, length, at, end, typed, edits, depth + 1)?;
                continue;
            }
            let value = match gives(t, a, b, &[]) {
                Gives::Null => continue,
                _ if length > 0 => with_blanks(&format!("({})::char({length})", t.span(a, b))),
                Gives::Constant => continue,
                _ => match self.kept(a, b, at, end, true, edits, depth + 1) {
                    Some(value) => value,
                    None if *typed => continue,
                    None => return None,
                },
            };
            *typed = true;
            edits.push((t.t[a].start, t.t[b - 1].end, value));
        }
        Some(())
    }

    /// Writes a `*` over one such query as its columns; not when it has no
    /// such column, or a name twice.
    fn star(&self, (l, h, _): Item, at: usize, hi: usize, edits: &mut Edits) {
        let t = self.t;
        let Some((sources, alone)) = self.sources(at, hi) else { return };
        if !alone {
            let of = if h == l + 3 { t.name(l) } else { None };
            let Some(relations) = self.joined(at, hi).filter(|_| h == l + 1 || of.is_some()) else { return };
            let mut read_one = false;
            let mut written: Vec<String> = Vec::new();
            for (alias, names) in relations.iter().filter(|(alias, _)| of.as_ref().is_none_or(|of| of == alias)) {
                for name in names {
                    let read = self.column(Some(alias), name, at, hi, edits, 0);
                    read_one |= read.is_some();
                    let read = read.unwrap_or_else(|| format!("{}.{}", identifier(alias), identifier(name)));
                    written.push(format!("{read} AS {}", identifier(name)));
                }
            }
            if read_one {
                edits.push((t.t[l].start, t.t[h - 1].end, written.join(", ")));
            }
            return;
        }
        let [source] = &sources[..] else { return };
        // `*` or `s.*`.
        if h != l + 1 && !(h == l + 3 && t.name(l).as_ref() == Some(&source.alias)) {
            return;
        }
        let Some(inner) = self.outputs(source) else { return };
        let Some(names) = self.expanded(source, &inner) else { return };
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

    /// What [`star`](Self::star) writes a `*` over `source` as, `None` where
    /// it leaves the `*`.
    fn expanded(&self, source: &Source, inner: &[Item]) -> Option<Vec<String>> {
        let names = self.names(source, inner)?;
        let fits = names.len().saturating_mul(self.t.t.len()) <= MOST_READ
            && !names.iter().enumerate().any(|(n, name)| name == "?column?" || names[..n].contains(name));
        fits.then_some(names)
    }

    /// Whether the `SELECT` at `at` would show a column more of `source`, or
    /// join by it: by a `*` that is left as it is, its whole row (`SELECT s`,
    /// `count(s.*)`), or a `NATURAL JOIN`.
    fn shows_all(&self, source: &Source, inner: &[Item], alone: bool, at: usize, hi: usize) -> bool {
        let t = self.t;
        // Another query may have a column more of the name, and they are
        // joined by it.
        if t.find(at, hi, &["NATURAL"]).is_some()
            && (source.shared.is_some() || self.sources(at, hi).is_none_or(|(sources, _)| sources.len() > 1))
        {
            return true;
        }
        let of_it = |i: usize| t.name(i).as_ref() == Some(&source.alias);
        // The stars of the list that are of it.
        let mut stars: Vec<usize> = Vec::new();
        for (l, h, _) in items(t, at, hi).into_iter().filter(|i| is_star(t, *i)) {
            if h == l + 1 || (h == l + 3 && of_it(l)) {
                stars.push(h - 1);
            }
        }
        let expands = || if alone { self.expanded(source, inner).is_some() } else { self.joined(at, hi).is_some() };
        if !stars.is_empty() && (source.shared.is_some() || !expands()) {
            return true;
        }
        (at..hi).any(|k| {
            of_it(k)
                && k != source.named
                && !(source.lo..source.hi).contains(&k)
                // (`FROM w` of a subquery reads the relation, not the row.)
                && !(k > 0 && (t.kind(k - 1) == Some(Kind::Dot) || t.is_any(k - 1, &["AS", "FROM", "JOIN"])))
                && (t.kind(k + 1) != Some(Kind::Dot) || (t.kind(k + 2) == Some(Kind::Star) && !stars.contains(&(k + 2))))
        })
    }

    /// The relations of the `FROM` clause of the `SELECT` at `at` and the
    /// names of their columns, where they are all known and a `*` is all of
    /// them in turn: not of a join that merges some.
    fn joined(&self, at: usize, hi: usize) -> Option<Vec<(String, Vec<String>)>> {
        let t = self.t;
        let from = t.find(at, hi, &["FROM"])?;
        let end = t.find(from + 1, hi, AFTER_FROM).unwrap_or(hi);
        if t.find(from, end, &["NATURAL", "USING", "TABLESAMPLE"]).is_some() {
            return None;
        }
        let (sources, _) = self.sources(at, hi)?;
        let mut out: Vec<(String, Vec<String>)> = Vec::new();
        let mut count = 0;
        let mut i = from + 1;
        while i < end {
            let begins = i == from + 1 || t.kind(i - 1) == Some(Kind::Comma) || t.is_any(i - 1, &["JOIN", "LATERAL"]);
            let next = t.next(i);
            if begins && !t.is(i, "LATERAL") {
                let (alias, names) = match sources.iter().find(|s| s.at == i) {
                    Some(source) => (source.alias.clone(), self.expanded(source, &self.outputs(source)?)?),
                    None => {
                        // A table; with a list of names it is not followed.
                        let name = t.name(i).filter(|_| t.kind(next) != Some(Kind::Dot) || next >= end)?;
                        let k = if t.is(next, "AS") { next + 1 } else { next };
                        let alias = if k < end && !t.is_any(k, NOT_AN_ALIAS) { t.name(k) } else { None };
                        let after = if alias.is_some() { k + 1 } else { next };
                        if after < end && t.kind(after) == Some(Kind::Open) {
                            return None;
                        }
                        // A WITH query of the name hides the table.
                        let query = |k: usize| {
                            let mut k = if t.paren(k + 1) { t.next(k + 1) } else { k + 1 };
                            let is_as = t.is(k, "AS");
                            while t.is_any(k, &["AS", "NOT", "MATERIALIZED"]) {
                                k += 1;
                            }
                            is_as && t.paren(k) && t.opens_query(k + 1)
                        };
                        if (0..t.t.len()).any(|k| t.name(k).as_ref() == Some(&name) && query(k)) {
                            return None;
                        }
                        let columns = (self.chars)(&name)?;
                        (alias.unwrap_or(name), columns.into_iter().map(|(column, _)| column).collect())
                    }
                };
                if out.iter().any(|(other, _)| *other == alias) {
                    return None;
                }
                count += names.len();
                out.push((alias, names));
            }
            i = next;
        }
        (count.saturating_mul(t.t.len()) <= MOST_READ).then_some(out)
    }

    /// The columns of `source`: those of its first branch, when it is a
    /// union this follows.
    fn outputs(&self, source: &Source) -> Option<Vec<Item>> {
        if let Some(select) = self.alone(source.lo, source.hi) {
            return Some(items(self.t, select, source.hi));
        }
        if self.t.is(source.lo, "VALUES") {
            return Some(self.lists(source)?.swap_remove(0).1);
        }
        self.branches(source).map(|(_, mut lists, _)| lists.swap_remove(0)).or_else(|| self.taken_from(source).map(|mut lists| lists.swap_remove(0)))
    }

    /// The rows of `source`, a `VALUES` list: the token that closes each and
    /// its values.
    fn lists(&self, source: &Source) -> Option<Vec<(usize, Vec<Item>)>> {
        let t = self.t;
        let mut out: Vec<(usize, Vec<Item>)> = Vec::new();
        for (l, h) in t.split(source.lo + 1, source.hi) {
            if !t.paren(l) || t.t[l].mate + 1 != h {
                return None;
            }
            let row: Vec<Item> = t.split(l + 1, h - 1).into_iter().map(|(a, b)| (a, b, b)).collect();
            if row.is_empty() || row.iter().any(|&(a, b, _)| b <= a) || out.first().is_some_and(|(_, first)| first.len() != row.len()) {
                return None;
            }
            out.push((h - 1, row));
        }
        (!out.is_empty()).then_some(out)
    }

    /// The items of the branches of `source`, whose rows are all some of the
    /// first one's: `SELECT … EXCEPT SELECT …`, `SELECT … INTERSECT SELECT …`.
    /// A branch after it that is no plain `SELECT` has none.
    fn taken_from(&self, source: &Source) -> Option<Vec<Vec<Item>>> {
        let t = self.t;
        let (lo, hi) = (source.lo, source.hi);
        if !t.is(lo, "SELECT") || t.find(lo, hi, &["INTO", "UNION", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]).is_some() {
            return None;
        }
        let end = t.find(lo, hi, &["INTERSECT", "EXCEPT"])?;
        if !matches!(self.shape(lo, end)?, Shape::Rows) {
            return None;
        }
        let mut lists = vec![items(t, lo, end)];
        let mut at = end;
        while at < hi {
            let from = at + 1 + usize::from(t.is_any(at + 1, &["ALL", "DISTINCT"]));
            let end = t.find(from, hi, &["INTERSECT", "EXCEPT"]).unwrap_or(hi);
            lists.push(if t.is(from, "SELECT") { items(t, from, end) } else { Vec::new() });
            at = end;
        }
        (!lists[0].iter().any(|i| is_star(t, *i))).then_some(lists)
    }

    /// The branches of `source`, each the token of its `SELECT`, where it
    /// ends and its items, when it is `SELECT … UNION [ALL] SELECT …` with
    /// either between any two; and how many of the first are made distinct:
    /// `UNION` drops the same rows of all that is before it.
    #[allow(clippy::type_complexity)]
    fn branches(&self, source: &Source) -> Option<(Vec<(usize, usize)>, Vec<Vec<Item>>, usize)> {
        let t = self.t;
        let (lo, hi) = (source.lo, source.hi);
        if t.find(lo, hi, &["INTO", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]).is_some() {
            return None;
        }
        let mut spans = Vec::new();
        let mut distinct = 0;
        let mut at = lo;
        loop {
            let end = t.find(at, hi, &["UNION"]).unwrap_or(hi);
            if !t.is(at, "SELECT") || !matches!(self.shape(at, end)?, Shape::Rows) {
                return None;
            }
            spans.push((at, end));
            if end == hi {
                break;
            }
            let keeps = t.is(end + 1, "ALL");
            if !keeps {
                distinct = spans.len() + 1;
            }
            at = end + 1 + usize::from(keeps || t.is(end + 1, "DISTINCT"));
        }
        if spans.len() < 2 {
            return None;
        }
        let lists: Vec<Vec<Item>> = spans.iter().map(|&(at, end)| items(t, at, end)).collect();
        let width = lists[0].len();
        let whole = lists.iter().all(|list| list.len() == width && !list.iter().any(|i| is_star(t, *i)));
        let small = width.saturating_mul(t.t.len()) <= MOST_READ;
        (width > 0 && whole && small).then_some((spans, lists, distinct))
    }

    /// Gives every `character(n)` column of `source`, a union, its column
    /// more, and says whether column `n` has one. A union of all rows has the
    /// value beside the others; the branches whose rows are made distinct are
    /// written as the groups of all of theirs, as the blanks are no part of
    /// what tells them apart.
    fn of_union(&self, source: &Source, n: usize, edits: &mut Edits, depth: usize) -> Option<()> {
        let t = self.t;
        let (spans, lists, distinct) = self.branches(source)?;
        let names = self.names(source, &lists[0])?;
        let own: Vec<String> = lists[0].iter().map(|i| output_name(t, *i)).collect::<Option<_>>()?;
        if own.iter().enumerate().any(|(k, name)| name == "?column?" || own[..k].contains(name) || name.starts_with("__shown_")) {
            return None;
        }
        let mut more = Vec::new();
        let mut shown: Vec<String> = Vec::new();
        let mut found = false;
        for k in 0..names.len() {
            let given: Vec<Gives> = lists.iter().map(|list| gives(t, list[k].0, list[k].1, self.columns)).collect();
            // Of one length, which the column then has.
            if matches!(given[0], Gives::Char(_)) && given.iter().all(|g| *g == given[0] || *g == Gives::Null) {
                continue;
            }
            let mut typed = false;
            let mut kept = Vec::new();
            let mut of_it = Vec::new();
            for (list, &(at, end)) in lists.iter().zip(&spans) {
                let (l, h, _) = list[k];
                let as_it_is = || format!("({})::text", t.span(l, h));
                kept.push(match gives(t, l, h, &[]) {
                    Gives::Null | Gives::Constant => as_it_is(),
                    _ => match self.kept(l, h, at, end, true, &mut of_it, depth + 1) {
                        Some(value) => {
                            typed = true;
                            value
                        }
                        None if typed => as_it_is(),
                        // The first that has a type gives the column its own.
                        None => break,
                    },
                });
            }
            if !typed || kept.len() != lists.len() {
                continue;
            }
            found |= k == n;
            add(&mut more, of_it);
            let hidden = identifier(&format!("__shown_{}", names[k]));
            for (value, list) in kept.iter().zip(&lists) {
                let end = t.t[list[list.len() - 1].2 - 1].end;
                more.push((end, end, format!(", {value} AS {hidden}")));
            }
            if let Some((_, close)) = &source.names {
                let close = t.t[*close].start;
                more.push((close, close, format!(", {hidden}")));
            }
            shown.push(hidden);
        }
        if !found {
            return None;
        }
        if distinct > 0 {
            for &(_, end) in &spans[..distinct - 1] {
                match t.is(end + 1, "DISTINCT") {
                    true => more.push((t.t[end + 1].start, t.t[end + 1].end, "ALL".to_string())),
                    false if !t.is(end + 1, "ALL") => more.push((t.t[end].end, t.t[end].end, " ALL".to_string())),
                    false => {}
                }
            }
            let keys = own.iter().map(|name| identifier(name)).collect::<Vec<_>>().join(", ");
            let most = shown.iter().map(|hidden| format!(", max({hidden}) AS {hidden}")).collect::<String>();
            let (start, end) = (t.t[source.lo].start, t.t[spans[distinct - 1].1 - 1].end);
            more.push((start, start, format!("SELECT {keys}{most} FROM (")));
            more.push((end, end, format!(") __shown_all GROUP BY {keys}")));
        }
        add(edits, more);
        Some(())
    }

    /// Gives every `character(n)` column of `source`, a `VALUES` list, its
    /// column more where its values have no one length, and says whether
    /// column `n` has one.
    fn of_lists(&self, source: &Source, n: usize, edits: &mut Edits) -> Option<()> {
        let t = self.t;
        let rows = self.lists(source)?;
        let names = self.names(source, &rows[0].1)?;
        if rows.len().saturating_mul(names.len()) > MOST_READ {
            return None;
        }
        let mut more = Vec::new();
        let mut shown = Vec::new();
        let mut found = false;
        for k in 0..names.len() {
            let given: Vec<Gives> = rows.iter().map(|(_, row)| gives(t, row[k].0, row[k].1, &[])).collect();
            let first = given.iter().find(|g| !matches!(g, Gives::Null | Gives::Constant));
            let same = |g: &Gives| Some(g) == first || *g == Gives::Null;
            match first {
                Some(Gives::Char(_)) if given.iter().all(same) => continue,
                Some(Gives::Char(_) | Gives::Mixed) => {}
                _ => continue,
            }
            found |= k == n;
            shown.push(identifier(&format!("__shown_{}", names[k])));
            for ((close, row), g) in rows.iter().zip(&given) {
                let value = t.span(row[k].0, row[k].1);
                let value = match g {
                    Gives::Char(_) | Gives::Mixed => with_blanks(value),
                    _ => format!("({value})::text"),
                };
                more.push((t.t[*close].start, t.t[*close].start, format!(", {value}")));
            }
        }
        if !found {
            return None;
        }
        match &source.names {
            Some((_, close)) => {
                let close = t.t[*close].start;
                more.push((close, close, format!(", {}", shown.join(", "))));
            }
            None => {
                let end = t.t[source.named].end;
                let all: Vec<String> = names.iter().map(|name| identifier(name)).chain(shown).collect();
                more.push((end, end, format!("({})", all.join(", "))));
            }
        }
        add(edits, more);
        Some(())
    }

    /// Whether the readers of `source`, a `WITH` query, but for the `SELECT`
    /// at `at` name the columns they read of it, so that one more is not seen.
    fn others_name_theirs(&self, name: &str, source: &Source, inner: &[Item]) -> bool {
        let t = self.t;
        let same = |k: &usize| t.name(*k).as_deref() == Some(name) && t.kind(k + 1) != Some(Kind::Dot);
        (source.hi..t.t.len()).chain(0..source.lo).filter(same).all(|k| {
            // Its own name in the `WITH` list.
            let past = if t.paren(k + 1) { t.next(k + 1) } else { k + 1 };
            if t.is(past, "AS") && (t.paren(past + 1) || (t.is_any(past + 1, &["NOT", "MATERIALIZED"]) && !t.is_any(past + 2, AFTER_FROM))) {
                return true;
            }
            // An alias or a column called so.
            if k > 0 && (t.is(k - 1, "AS") || t.kind(k - 1) == Some(Kind::Dot)) {
                return true;
            }
            let Some(&(lo, hi, _)) = t.levels(k).first() else { return false };
            let mut select = None;
            let mut i = lo;
            while i < k {
                if t.is(i, "SELECT") {
                    select = Some(i);
                }
                i = t.next(i);
            }
            let Some(select) = select else { return false };
            let end = t.find(select, hi, SET_OPERATORS).unwrap_or(hi);
            let Some((sources, _)) = self.sources(select, end) else { return false };
            sources.iter().find(|s| s.at == k).is_some_and(|s| !self.shows_all(s, inner, false, select, end))
        })
    }

    /// The names of the columns `inner` of `source`, a list's first; `None`
    /// when they are not all known.
    fn names(&self, source: &Source, inner: &[Item]) -> Option<Vec<String>> {
        let t = self.t;
        let named = |(n, i): (usize, &Item)| match t.is(source.lo, "VALUES") {
            true => Some(format!("column{}", n + 1)),
            false if is_star(t, *i) => None,
            false => output_name(t, *i),
        };
        let mut names = inner.iter().enumerate().map(named).collect::<Option<Vec<String>>>()?;
        if let Some((given, _)) = &source.names {
            for (name, given) in names.iter_mut().zip(given) {
                name.clone_from(given);
            }
        }
        Some(names)
    }

    /// Which of the columns `inner` of `source` is the one called `name`.
    fn numbered(&self, source: &Source, inner: &[Item], name: &str) -> Option<usize> {
        let names = self.names(source, inner)?;
        let mut same = (0..names.len()).filter(|&n| names[n] == name);
        let found = same.next()?;
        same.next().is_none().then_some(found)
    }

    /// What reads the column `name` of the `SELECT` at `at` with its blanks,
    /// when it is such a value in a query of the `FROM` clause; `edits` is
    /// given the column that query puts it out in.
    fn column(&self, table: Option<&str>, name: &str, at: usize, hi: usize, edits: &mut Edits, depth: usize) -> Option<String> {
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
        let inner = self.outputs(source)?;
        let n = self.numbered(source, &inner, name)?;
        // The list takes a name for each column, the one more too.
        if source.names.as_ref().is_some_and(|(given, _)| given.len() != inner.len()) {
            return None;
        }
        if self.shows_all(source, &inner, alone, at, hi)
            || source.shared.as_ref().is_some_and(|shared| !self.others_name_theirs(shared, source, &inner))
        {
            return None;
        }
        let hidden = identifier(&format!("__shown_{name}"));
        let Some(select) = self.alone(source.lo, source.hi) else {
            if t.is(source.lo, "VALUES") {
                self.of_lists(source, n, edits)?;
            } else if self.branches(source).is_some() {
                self.of_union(source, n, edits, depth)?;
            } else {
                // A row of the first branch: its length fills it, where the
                // column has not that length itself.
                let own = gives(t, inner[n].0, inner[n].1, self.columns);
                let Gives::Char(length) = own else { return None };
                let same = |list: &Vec<Item>| list.get(n).is_some_and(|i| matches!(gives(t, i.0, i.1, self.columns), g if g == own || g == Gives::Null));
                if self.taken_from(source)?.iter().all(same) {
                    return None;
                }
                let value = format!("({}.{})::char({length})", identifier(&source.alias), identifier(name));
                return Some(with_blanks(&value));
            }
            return Some(format!("{}.{hidden}", identifier(&source.alias)));
        };
        let mut more = Vec::new();
        let (l, h, _) = inner[n];
        let read = match self.shape(select, source.hi)? {
            Shape::Rows => self.kept(l, h, select, source.hi, false, &mut more, depth + 1)?,
            Shape::Groups(group) => self.of_group(&inner, n, select, group, source.hi, &mut more)?,
            Shape::Distinct => {
                if !self.of_a_row(inner[n]) {
                    return None;
                }
                let value = self.kept(l, h, select, source.hi, false, &mut more, depth + 1)?;
                if !self.as_groups(select, source.hi, &inner, &mut more) {
                    return None;
                }
                format!("max({value})")
            }
        };
        // Behind the last item, once for all that read it.
        let end = t.t[inner.last()?.2 - 1].end;
        more.push((end, end, format!(", {read} AS {hidden}")));
        if let Some((_, close)) = &source.names {
            let close = t.t[*close].start;
            more.push((close, close, format!(", {hidden}")));
        }
        add(edits, more);
        Some(format!("{}.{hidden}", identifier(&source.alias)))
    }

    /// The `SELECT` of the query in `lo..hi`, when it is one of its own.
    fn alone(&self, lo: usize, hi: usize) -> Option<usize> {
        let t = self.t;
        (t.is(lo, "SELECT") && t.find(lo, hi, SET_OPERATORS).is_none() && t.find(lo, hi, &["INTO"]).is_none()).then_some(lo)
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
            let mut shared = None;
            let found = if !begins {
                None
            } else if t.paren(i) && t.is_any(i + 1, &["SELECT", "VALUES"]) {
                Some((None, i + 1, t.t[i].mate, None))
            } else {
                t.name(i).and_then(|name| {
                    let w = with.iter().find(|w| w.name == name)?;
                    let uses = (0..t.t.len())
                        .filter(|&k| t.name(k).as_ref() == Some(&name) && t.kind(k + 1) != Some(Kind::Dot))
                        .count();
                    if w.recursive || !(2..=MOST_USES).contains(&uses) {
                        return None;
                    }
                    // Read once: a column more is in the way of nothing else.
                    shared = (uses > 2).then(|| name.clone());
                    let names = match &w.names {
                        // `w (x) AS NOT MATERIALIZED (…)`.
                        Some(names) => {
                            let closes = (0..w.lo.checked_sub(1)?).rev().find(|&k| t.kind(k) == Some(Kind::Close))?;
                            Some((names.clone(), closes))
                        }
                        None => None,
                    };
                    Some((Some(name), w.lo, w.hi, names))
                })
            };
            let next = t.next(i);
            if let Some((own, lo, inner, mut names)) = found {
                let mut k = if t.is(next, "AS") { next + 1 } else { next };
                let word = k < end && !t.is_any(k, NOT_AN_ALIAS);
                let alias = if word { t.name(k) } else { None };
                let named = if alias.is_some() { k } else { i };
                if alias.is_some() {
                    k += 1;
                }
                let mut read = true;
                if k < end && t.paren(k) {
                    let given: Option<Vec<String>> = t.split(k + 1, t.t[k].mate).into_iter().map(|(l, _)| t.name(l)).collect();
                    // One list more than the query's own is not followed.
                    read = names.is_none() && given.is_some();
                    names = given.map(|given| (given, t.t[k].mate));
                    k = t.next(k);
                }
                if read && let Some(alias) = alias.or(own) {
                    out.push(Source { alias, lo, hi: inner, names, named, at: i, shared });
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
    // `CAST(x AS bpchar)`: a function's call is put in as one.
    let cast = if t.is(l, "CAST") && t.paren(l + 1) && t.t[l + 1].mate == h - 1 {
        t.find(l + 2, h - 1, &["AS"]).and_then(|at| parse_text_typmod(t.span(at + 1, h - 1)))
    } else {
        item.rfind("::").and_then(|at| parse_text_typmod(item[at + 2..].trim()))
    };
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
        check(
            "SELECT u.*, s.x FROM (SELECT coalesce(c, d) AS x FROM t) AS s, u ORDER BY s.x",
            "SELECT u.*, s.__shown_x AS x FROM (SELECT coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) AS s, u ORDER BY s.x",
        );
        // Through two, beside a table, and read twice.
        check(
            "SELECT s.x, s.x AS y FROM t JOIN (SELECT x FROM (SELECT coalesce(c, d) AS x FROM t) q) s ON true",
            "SELECT s.__shown_x AS x, s.__shown_x AS y FROM t JOIN (SELECT x, q.__shown_x AS __shown_x \
             FROM (SELECT coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) q) s ON true",
        );
    }

    #[test]
    fn a_grouping_set_shows_it_where_it_has_the_key() {
        check(
            "SELECT coalesce(c, d), count(*) FROM t GROUP BY ROLLUP (1)",
            "SELECT CASE WHEN grouping(coalesce(c, d)) = 0 THEN max(~coalesce(c, d)~) END AS coalesce, count(*) \
             FROM t GROUP BY ROLLUP (coalesce(c, d))",
        );
        check(
            "SELECT c, v, count(*) FROM t GROUP BY GROUPING SETS ((c, v), ())",
            "SELECT CASE WHEN grouping(c) = 0 THEN max(~c~) END AS c, v, count(*) FROM t GROUP BY GROUPING SETS ((c, v), ())",
        );
    }

    #[test]
    fn a_call_that_keeps_a_value_keeps_its_blanks() {
        check("SELECT id, coalesce(max(c), 'zz') AS x FROM t GROUP BY id", "SELECT id, coalesce( max( ~c~ ) , 'zz') AS x FROM t GROUP BY id");
        check(
            "SELECT lag(c, 1) OVER (ORDER BY id) AS x, max(c) AS m FROM t",
            "SELECT lag( ~c~ , 1) OVER (ORDER BY id) AS x, max(c) AS m FROM t",
        );
    }

    #[test]
    fn a_column_of_a_query_is_grouped_and_renamed() {
        check(
            "SELECT x, count(*) FROM (SELECT coalesce(c, d) AS x FROM t) s GROUP BY x",
            "SELECT max(s.__shown_x) AS x, count(*) FROM (SELECT coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) s GROUP BY x",
        );
        check(
            "SELECT DISTINCT x FROM (SELECT coalesce(c, d) FROM t) s (x)",
            "SELECT  max(s.__shown_x) AS x FROM (SELECT coalesce(c, d), ~coalesce(c, d)~ AS __shown_x FROM t) s (x, __shown_x) GROUP BY x",
        );
        check(
            "WITH w (x) AS (SELECT coalesce(c, d) FROM t) SELECT x FROM w",
            "WITH w (x, __shown_x) AS (SELECT coalesce(c, d), ~coalesce(c, d)~ AS __shown_x FROM t) SELECT w.__shown_x AS x FROM w",
        );
        check(
            "SELECT x FROM (SELECT DISTINCT coalesce(c, d) AS x FROM t) s",
            "SELECT s.__shown_x AS x FROM (SELECT  coalesce(c, d) AS x, max(~coalesce(c, d)~) AS __shown_x FROM t GROUP BY coalesce(c, d)) s",
        );
    }

    #[test]
    fn a_value_in_a_subquery_an_array_or_a_row_has_its_blanks() {
        check(
            "SELECT (SELECT c FROM t WHERE id = 1), ARRAY[c, 'q', NULL], ARRAY[ARRAY[d]]::char(6)[] FROM t",
            "SELECT (SELECT ~c~ AS c FROM t WHERE id = 1), ARRAY[~c~, 'q', NULL], ARRAY[ARRAY[~(d)::char(6)~]]::char(6)[] FROM t",
        );
        check("SELECT ARRAY[NULL, c, v] FROM t", "SELECT ARRAY[NULL, ~c~, v] FROM t");
        check(
            "SELECT ARRAY(SELECT c FROM t ORDER BY id), (SELECT 'ab'::char(4))",
            "SELECT ARRAY(SELECT ~c~ AS c FROM t ORDER BY id), (SELECT ~'ab'::char(4)~ AS bpchar)",
        );
        check(
            "SELECT __rdb_record('x', s.x) FROM (SELECT coalesce(c, d) AS x FROM t) s",
            "SELECT __rdb_record('x', s.__shown_x) FROM (SELECT coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) s",
        );
    }

    #[test]
    fn a_union_in_the_from_clause_puts_out_one_column_more() {
        check(
            "SELECT x FROM (SELECT c FROM t UNION SELECT d FROM t) s (x)",
            "SELECT s.__shown_x AS x FROM (SELECT c, max(__shown_x) AS __shown_x FROM (SELECT c, ~c~ AS __shown_x FROM t \
             UNION ALL SELECT d, ~d~ AS __shown_x FROM t) __shown_all GROUP BY c) s (x, __shown_x)",
        );
        check(
            "SELECT * FROM (SELECT id, c FROM t UNION ALL SELECT id, d FROM t UNION ALL SELECT 1, 'q') s",
            "SELECT s.id AS id, s.__shown_c AS c FROM (SELECT id, c, ~c~ AS __shown_c FROM t \
             UNION ALL SELECT id, d, ~d~ AS __shown_c FROM t UNION ALL SELECT 1, 'q', ('q')::text AS __shown_c) s",
        );
    }

    #[test]
    fn a_union_some_of_whose_rows_are_distinct_keeps_the_others() {
        check(
            "SELECT x FROM (SELECT c FROM t UNION SELECT d FROM t UNION ALL SELECT 'q') s (x)",
            "SELECT s.__shown_x AS x FROM (SELECT c, max(__shown_x) AS __shown_x FROM (SELECT c, ~c~ AS __shown_x FROM t \
             UNION ALL SELECT d, ~d~ AS __shown_x FROM t) __shown_all GROUP BY c UNION ALL SELECT 'q', ('q')::text AS __shown_x) s (x, __shown_x)",
        );
        check(
            "SELECT x FROM (SELECT c FROM t UNION ALL SELECT d FROM t UNION SELECT 'q') s (x)",
            "SELECT s.__shown_x AS x FROM (SELECT c, max(__shown_x) AS __shown_x FROM (SELECT c, ~c~ AS __shown_x FROM t \
             UNION ALL SELECT d, ~d~ AS __shown_x FROM t UNION ALL SELECT 'q', ('q')::text AS __shown_x) __shown_all GROUP BY c) s (x, __shown_x)",
        );
    }

    #[test]
    fn a_row_of_the_first_branch_has_its_length() {
        check("SELECT x FROM (SELECT c FROM t EXCEPT SELECT 'q') s (x)", "SELECT ~(s.x)::char(4)~ AS x FROM (SELECT c FROM t EXCEPT SELECT 'q') s (x)");
        check(
            "SELECT * FROM (SELECT id, c FROM t INTERSECT SELECT id, d FROM t) s",
            "SELECT s.id AS id, ~(s.c)::char(4)~ AS c FROM (SELECT id, c FROM t INTERSECT SELECT id, d FROM t) s",
        );
    }

    #[test]
    fn a_column_of_one_length_in_every_branch_is_given_with_its_blanks() {
        check(
            "SELECT concat(x, '|') FROM (SELECT c AS x FROM t INTERSECT SELECT c FROM t) s",
            "SELECT concat(~x~, '|') FROM (SELECT c AS x FROM t INTERSECT SELECT c FROM t) s",
        );
        check(
            "SELECT concat(x, '|') FROM (SELECT c AS x FROM t UNION SELECT c FROM t) s",
            "SELECT concat(~x~, '|') FROM (SELECT c AS x FROM t UNION SELECT c FROM t) s",
        );
        check(
            "SELECT concat(x, '|') FROM (VALUES ('a'::char(3)), (NULL)) s (x)",
            "SELECT concat(~x~, '|') FROM (VALUES ('a'::char(3)), (NULL)) s (x)",
        );
    }

    #[test]
    fn a_list_of_values_puts_out_one_column_more() {
        check(
            "SELECT x FROM (VALUES (1, 'a'::char(3)), (2, 'b '), (3, NULL)) s (n, x)",
            "SELECT s.__shown_x AS x FROM (VALUES (1, 'a'::char(3), ~'a'::char(3)~), (2, 'b ', ('b ')::text), (3, NULL, (NULL)::text)) s (n, x, __shown_x)",
        );
        check(
            "SELECT * FROM (VALUES ('a'::char(3)), ('b'::char(2))) AS s",
            "SELECT s.__shown_column1 AS column1 FROM (VALUES ('a'::char(3), ~'a'::char(3)~), ('b'::char(2), ~'b'::char(2)~)) AS s(column1, __shown_column1)",
        );
    }

    #[test]
    fn a_call_is_given_the_blanks_of_a_value() {
        check("SELECT to_json(coalesce(c, d)) FROM t", "SELECT to_json(~coalesce(c, d)~) FROM t");
        check(
            "SELECT lower(concat(c, '|', v, 1)), json_agg(coalesce(c, d) ORDER BY id) FILTER (WHERE id > 1) FROM t",
            "SELECT lower(concat(~c~, '|', v, 1)), json_agg(~coalesce(c, d)~ ORDER BY id) FILTER (WHERE id > 1) FROM t",
        );
        check(
            "SELECT json_build_object('a', ARRAY[c], 'b', x) FROM (SELECT c, coalesce(c, d) AS x FROM t) s",
            "SELECT json_build_object('a', ARRAY[~c~], 'b', s.__shown_x) FROM (SELECT c, coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) s",
        );
        check(
            "SELECT id, to_json(max(coalesce(c, d))), json_agg(coalesce(c, d)) FROM t GROUP BY id",
            "SELECT id, to_json(max( ~coalesce(c, d)~ )), json_agg(~coalesce(c, d)~) FROM t GROUP BY id",
        );
        check(
            "SELECT (SELECT c FROM t GROUP BY c LIMIT 1)",
            "SELECT (SELECT max(~c~) AS c FROM t GROUP BY c LIMIT 1)",
        );
    }

    #[test]
    fn an_array_of_a_query_is_a_coalesce_of_one() {
        check(
            "SELECT COALESCE((SELECT array_agg(c ORDER BY id) FROM t), '{}'::text[])",
            "SELECT COALESCE((SELECT array_agg( ~c~ ORDER BY id) AS array_agg FROM t), '{}'::text[])",
        );
        assert_eq!(rewrite("SELECT coalesce((SELECT v FROM t), (SELECT c FROM t))", &chars), None);
        assert_eq!(rewrite("SELECT coalesce((SELECT v FROM t), max(c)) FROM t", &chars), None);
        // The value beside the query keeps its blanks too.
        check(
            "SELECT coalesce((SELECT 'a'::char(3)), max(c)) FROM t",
            "SELECT coalesce((SELECT ~'a'::char(3)~ AS bpchar), max( ~c~ )) FROM t",
        );
        check(
            "SELECT coalesce((SELECT c FROM t LIMIT 1), max(v), 'zz ') FROM t",
            "SELECT coalesce((SELECT ~c~ AS c FROM t LIMIT 1), max(v), 'zz ') FROM t",
        );
        check(
            "SELECT greatest((SELECT 'a'::char(3)), max(c)) FROM t",
            "SELECT greatest((SELECT ~'a'::char(3)~ AS bpchar), max( ~c~ )) FROM t",
        );
        check(
            "SELECT coalesce((SELECT 'a'::char(3)), max(c)) FROM t GROUP BY v",
            "SELECT coalesce((SELECT ~'a'::char(3)~ AS bpchar), max( ~c~ )) FROM t GROUP BY v",
        );
        check(
            "SELECT coalesce((SELECT 'a'::char(3)), c) FROM t GROUP BY c",
            "SELECT coalesce((SELECT ~'a'::char(3)~ AS bpchar), max(~c~)) FROM t GROUP BY c",
        );
        check(
            "SELECT coalesce(c, (SELECT 'zz'::char(4))) FROM t",
            "SELECT coalesce( ~c~ , (SELECT ~'zz'::char(4)~ AS bpchar) ) AS coalesce FROM t",
        );
    }

    #[test]
    fn a_query_read_by_a_subquery_too_puts_out_one_column_more() {
        check(
            "WITH w AS (SELECT id, coalesce(c, 'zz') AS x FROM t) SELECT x FROM w WHERE id = (SELECT min(id) FROM w)",
            "WITH w AS (SELECT id, coalesce(c, 'zz') AS x, ~coalesce(c, 'zz')~ AS __shown_x FROM t) SELECT w.__shown_x AS x FROM w WHERE id = (SELECT min(id) FROM w)",
        );
    }

    #[test]
    fn beside_a_star_a_natural_join_and_another_reader() {
        check(
            "WITH w AS (SELECT coalesce(c, 'zz') AS x FROM t) SELECT a.x FROM w a, w b",
            "WITH w AS (SELECT coalesce(c, 'zz') AS x, ~coalesce(c, 'zz')~ AS __shown_x FROM t) SELECT a.__shown_x AS x FROM w a, w b",
        );
        check(
            "SELECT *, s.x FROM (SELECT coalesce(c, d) AS x FROM t) s JOIN t ON true",
            "SELECT s.__shown_x AS x, t.c AS c, t.d AS d, t.id AS id, t.v AS v, s.__shown_x AS x \
             FROM (SELECT coalesce(c, d) AS x, ~coalesce(c, d)~ AS __shown_x FROM t) s JOIN t ON true",
        );
        check(
            "SELECT s.x FROM (SELECT coalesce(c, d) AS x, id FROM t) s NATURAL JOIN t",
            "SELECT s.__shown_x AS x FROM (SELECT coalesce(c, d) AS x, id, ~coalesce(c, d)~ AS __shown_x FROM t) s NATURAL JOIN t",
        );
    }

    /// A `*` is not written out with the columns of a table that a `WITH`
    /// query of the same name hides.
    #[test]
    fn a_with_query_hides_the_table_of_its_name() {
        let sql = "WITH RECURSIVE t (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 2) \
                   SELECT * FROM t JOIN (SELECT coalesce('a'::char(3), NULL) AS x) s ON true";
        assert!(!rewrite(sql, &chars).unwrap_or_default().contains("t.id"), "{:?}", rewrite(sql, &chars));
        let of_the_table = "SELECT * FROM t JOIN (SELECT coalesce(c, d) AS x FROM t) s ON true";
        assert!(rewrite(of_the_table, &chars).unwrap_or_default().contains("t.id"));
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
            // What a set without `c` shows is not told by the key.
            "SELECT coalesce(c, 'zz') FROM t GROUP BY ROLLUP (c)",
            // Which of the two `z` a column is not told.
            "SELECT coalesce(c, 'zz') AS z FROM t, u GROUP BY z",
            "SELECT x FROM (SELECT coalesce(v, 'zz') AS x FROM t) s",
            "SELECT x FROM (SELECT c FROM t UNION SELECT c FROM t) s (x)",
            "SELECT x FROM (SELECT v FROM t UNION SELECT c FROM t) s (x)",
            "SELECT x FROM (SELECT c FROM t INTERSECT SELECT c FROM t EXCEPT SELECT NULL) s (x)",
            "SELECT x FROM (SELECT v FROM t INTERSECT SELECT c FROM t) s (x)",
            "SELECT x FROM (VALUES ('a'::char(3)), (NULL), ('b'::char(3))) s (x)",
            "SELECT x FROM (VALUES ('a'), ('b '::text), ('b'::char(3))) s (x)",
            "SELECT to_json(c), octet_length(c), to_json(v), concat(v, 'a') FROM t",
            "SELECT to_json(x), count(*) FROM (SELECT coalesce(c, d) AS x FROM t) s GROUP BY x",
            "SELECT ARRAY[v, c], ARRAY['a'], (SELECT v FROM t) FROM t",
            "WITH w AS (SELECT coalesce(c, 'zz') AS x FROM t) SELECT a.x, (SELECT count(*) FROM (SELECT * FROM w) q) FROM w a",
            "SELECT * FROM (SELECT c, v FROM t) s",
            "SELECT coalesce(c, 'zz') INTO v FROM t",
            // The column more would be seen.
            "SELECT *, s.x FROM (SELECT coalesce(c, d) AS x FROM t) s JOIN u ON true",
            "SELECT s.*, u.id, s.x FROM (SELECT coalesce(c, d) AS x FROM t) s, u",
            "SELECT *, x FROM (SELECT coalesce(c, d) AS x, 1, 2 FROM t) s",
            "SELECT row_to_json(s), s.x FROM (SELECT coalesce(c, d) AS x FROM t) s",
            "SELECT s, x FROM (SELECT coalesce(c, d) AS x FROM t) AS s",
            "SELECT x, count(s.*) OVER () FROM (SELECT coalesce(c, d) AS x FROM t) s",
            "SELECT s.x FROM (SELECT coalesce(c, d) AS x FROM t) s NATURAL JOIN (SELECT coalesce(c, d) AS x FROM t) q",
        ] {
            assert_eq!(rewrite(sql, &chars), None, "{sql}");
        }
    }
}
