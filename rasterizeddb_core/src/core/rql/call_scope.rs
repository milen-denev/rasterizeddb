//! Whose column a name is, when text is put into other text.
//!
//! A routine is run by putting its body where it is called and the arguments
//! where its parameters stand (`rql::functions`). The arguments are the
//! caller's names, and the body has names of its own: with `f(k)` reading
//! `SELECT v FROM s WHERE id = k`, `SELECT f(id) FROM s` read `id = s.id`
//! inside the body, where `s` was the body's own, and every row got one
//! row's answer.
//!
//! Two things keep them apart ([`placed`]):
//!
//! - a bare column in an argument is written with the relation it is of,
//!   found as SQL finds it: in the `FROM` of the query the call stands in,
//!   then in the queries around that one; and
//! - a relation of the body whose name an argument uses gets another alias,
//!   with every use of the name in the body.
//!
//! What cannot be told is refused, when the body could take it for its own.
//! A body that no argument names anything of is left as it is written.

use std::ops::Range;

use super::functions::Refusal;
use super::lock_set::{
    column_key, cte_at, cte_items, find_at_depth, is_kw, relation_span_at, reserved, tokens_spanned, CteItem, Tok,
};
use super::views::quote_ident;

/// The columns of the table or view of a name, `None` when they are not known.
pub(crate) type Columns<'c> = &'c dyn Fn(&str) -> Option<Vec<String>>;

/// Words that are never a column's name unless quoted.
const NEVER_A_COLUMN: &[&str] = &[
    "ALL", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "BETWEEN", "BOTH", "CASE", "CAST", "COLLATE", "CROSS",
    "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_USER", "DEFAULT", "DESC", "DISTINCT", "ELSE", "END", "EXCEPT", "EXISTS", "FALSE", "FETCH", "FOR", "FROM",
    "FULL", "GROUP", "HAVING", "ILIKE", "IN", "INNER", "INTERSECT", "INTO", "IS", "ISNULL", "JOIN", "LATERAL",
    "LEADING", "LEFT", "LIKE", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP", "NATURAL", "NOT", "NOTNULL", "NULL", "OFFSET",
    "ON", "ONLY", "OR", "ORDER", "OUTER", "PLACING", "RETURNING", "RIGHT", "SELECT", "SESSION_USER", "SIMILAR", "SOME",
    "SYMMETRIC", "TABLE", "THEN", "TO", "TRAILING", "TRUE", "UNION", "USER", "USING", "VALUES", "VARIADIC", "WHEN",
    "WHERE", "WINDOW", "WITH",
];

/// Words an operand may follow. After any other word there is none: a type's
/// name (`AS date`), an alias, a unit.
const OPERAND_AFTER: &[&str] = &[
    "ALL", "AND", "ASYMMETRIC", "BETWEEN", "BOTH", "BY", "CASE", "DISTINCT", "ELSE", "ESCAPE", "FOR", "FROM", "HAVING",
    "ILIKE", "IN", "KEY", "LEADING", "LIKE", "LIMIT", "NOT", "OFFSET", "ON", "OR", "PASSING", "PLACING", "RETURNING",
    "SELECT", "SYMMETRIC", "THEN", "TO", "TRAILING", "VALUE", "VARIADIC", "WHEN", "WHERE", "ZONE",
];

/// Words that show the one before them to be a clause's: `PARTITION BY`,
/// `CURRENT ROW`, `UNBOUNDED PRECEDING`, `GROUPING SETS`.
const AFTER_A_CLAUSE_WORD: &[&str] = &["BY", "ROW", "PRECEDING", "FOLLOWING", "SETS"];

/// Words that end a `FROM` list.
const ENDS_FROM: &[&str] = &[
    "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT",
    "RETURNING",
];

/// The columns every table has beside its own.
const SYSTEM_COLUMNS: &[&str] = &["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"];

/// Set-returning functions of one column, which goes by the alias.
const ONE_COLUMN: &[&str] = &["generate_series", "unnest"];

/// How deep a derived table's columns are read through others.
const MAX_DEPTH: usize = 16;

fn any_kw(t: &Tok<'_>, words: &[&str]) -> bool {
    words.iter().any(|w| is_kw(t, w))
}

/// What a `FROM` item is.
enum Source {
    /// A table, a view or a `WITH` item.
    Relation(String),
    Function(String),
    /// `(SELECT …)`: the tokens inside the parentheses.
    Query(Range<usize>),
    /// A parenthesised join with an alias of its own.
    Join,
}

/// Something a query reads or writes, and the name its columns go by.
struct Item {
    label: String,
    source: Source,
    /// Its first token, past `LATERAL` and `ONLY`.
    start: usize,
    /// Past the relation, call or parentheses: where an alias is written.
    body_end: usize,
    alias: Option<usize>,
    /// Past the alias and its column list.
    end: usize,
    /// The alias's column list.
    columns: Option<Vec<String>>,
    lateral: bool,
    /// The columns its join's `USING` makes one with those before it.
    merged: Vec<String>,
    natural: bool,
    /// The table an `UPDATE`, `DELETE`, `INSERT` or `MERGE` writes.
    target: bool,
}

/// One `SELECT` or write of a query (a set operation has several), and what
/// it reads.
struct Part {
    range: Range<usize>,
    items: Vec<Item>,
    /// The tokens of its `FROM` list.
    from: Range<usize>,
    /// The comma-separated parts of that list and its parenthesised joins:
    /// an `ON` sees the relations of the smallest one around it.
    groups: Vec<Range<usize>>,
    /// A `RIGHT` or `FULL` join is in the list.
    right: bool,
}

/// The tokens of a query, and its parts.
struct Query {
    range: Range<usize>,
    parts: Vec<Part>,
}

/// A piece of SQL with what its names can mean.
pub(crate) struct Text<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
    /// For each `(`, the token past the `)` that closes it.
    past: Vec<usize>,
    ctes: Vec<CteItem>,
    queries: Vec<Query>,
    /// Tokens that write names and read none: `USING (a)`, a `WITH` item's
    /// column list, `FOR UPDATE OF t`, `INTO a, b`.
    lists: Vec<Range<usize>>,
    /// Those of `lists` that are `OF` lists, which name relations.
    locked: Vec<Range<usize>>,
}

/// Whose a bare word is.
enum Owner<'t> {
    /// A column of the item.
    Column(&'t Item),
    /// One that `USING` or `NATURAL` made of a column of each; whether a
    /// `RIGHT` or `FULL` join is among them.
    Merged(Vec<&'t Item>, bool),
    /// The whole row of the item.
    Row(&'t Item),
    /// Two could have it, or one whose columns are not known.
    Unsure,
    Nobody,
}

/// What an item's columns are, and whether that is all of them.
struct Known {
    names: Vec<String>,
    all: bool,
}

impl<'a> Text<'a> {
    pub(crate) fn new(sql: &'a str) -> Text<'a> {
        let (toks, spans) = tokens_spanned(sql);
        let ctes = cte_items(&toks);
        let mut past = vec![toks.len(); toks.len()];
        let mut open: Vec<usize> = Vec::new();
        for (i, t) in toks.iter().enumerate() {
            match t {
                Tok::Punct('(') => open.push(i),
                Tok::Punct(')') => {
                    if let Some(at) = open.pop() {
                        past[at] = i + 1;
                    }
                }
                _ => {}
            }
        }
        let mut text = Text { sql, toks, spans, past, ctes, queries: Vec::new(), lists: Vec::new(), locked: Vec::new() };
        let mut ranges = vec![0..text.toks.len()];
        for i in 0..text.toks.len() {
            if text.holds_query(i) {
                let close = text.inside(i);
                ranges.push(i + 1..close);
            }
            let open = text.toks.get(i + 1) == Some(&Tok::Punct('('));
            if open && is_kw(&text.toks[i], "USING") && !text.holds_query(i + 1) {
                let past = text.past(i + 1);
                text.lists.push(i + 1..past);
            }
            if is_kw(&text.toks[i], "OF") && i > 0 && any_kw(&text.toks[i - 1], &["UPDATE", "SHARE"]) {
                let mut end = i + 1;
                while text.toks.get(end).is_some_and(|t| match t {
                    Tok::Word { .. } => !any_kw(t, &["NOWAIT", "SKIP", "FOR", "LIMIT", "OFFSET", "FETCH"]),
                    Tok::Punct(c) => *c == ',' || *c == '.',
                    Tok::Other => false,
                }) {
                    end += 1;
                }
                text.locked.push(i + 1..end);
                text.lists.push(i + 1..end);
            }
        }
        // `SELECT t.a, t.b INTO a, b FROM t` of a PL/pgSQL body.
        for i in 1..text.toks.len() {
            if !is_kw(&text.toks[i], "INTO") || any_kw(&text.toks[i - 1], &["INSERT", "MERGE"]) {
                continue;
            }
            let of_list = |t: &Tok<'_>| match t {
                Tok::Word { .. } => !any_kw(t, ENDS_FROM) && !is_kw(t, "FROM"),
                Tok::Punct(c) => matches!(*c, ',' | '.'),
                Tok::Other => false,
            };
            let end = (i + 1..text.toks.len()).find(|&n| !of_list(&text.toks[n])).unwrap_or(text.toks.len());
            text.lists.push(i + 1..end);
        }
        for n in 0..text.ctes.len() {
            let at = text.ctes[n].name_at;
            let end = if text.punct(at + 1, '(') { text.past(at + 1) } else { at + 1 };
            text.lists.push(at..end);
        }
        let queries: Vec<Query> = ranges
            .into_iter()
            .map(|range| {
                let mut parts = Vec::new();
                text.parts(range.clone(), &mut parts);
                Query { range, parts }
            })
            .collect();
        text.queries = queries;
        text
    }

    fn items(&self) -> impl Iterator<Item = &Item> + '_ {
        self.queries.iter().flat_map(|q| &q.parts).flat_map(|p| &p.items)
    }

    fn punct(&self, at: usize, c: char) -> bool {
        self.toks.get(at) == Some(&Tok::Punct(c))
    }

    fn kw(&self, at: usize, word: &str) -> bool {
        self.toks.get(at).is_some_and(|t| is_kw(t, word))
    }

    /// The name at `at`, folded as SQL folds it.
    fn key(&self, at: usize) -> Option<String> {
        match self.toks.get(at)? {
            Tok::Word { text, quoted } => Some(column_key(text, *quoted)),
            _ => None,
        }
    }

    /// The token closing the parenthesis at `open`, or the end.
    fn inside(&self, open: usize) -> usize {
        let past = self.past(open);
        if self.punct(past - 1, ')') && past - 1 > open { past - 1 } else { past }
    }

    /// Past the parenthesis at `open` and what it holds.
    fn past(&self, open: usize) -> usize {
        self.past.get(open).copied().unwrap_or(self.toks.len())
    }

    /// Whether the `(` at `at` holds a query: `(SELECT …)`, and
    /// `((SELECT …) UNION …)`, but not the join `((SELECT …) a JOIN b ON …)`.
    fn holds_query(&self, at: usize) -> bool {
        // By a loop: brackets may be nested deeper than the stack is.
        let mut open = at;
        if !self.punct(open, '(') {
            return false;
        }
        while self.punct(open + 1, '(') {
            open += 1;
        }
        let verb = self
            .toks
            .get(open + 1)
            .is_some_and(|t| any_kw(t, &["SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE"]));
        // Outward again: after each query, what only a query goes on with.
        verb && (at..open).rev().all(|outer| {
            let past = self.past(outer + 1);
            self.punct(past, ')')
                || self.toks.get(past).is_some_and(|t| {
                    any_kw(t, &["UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"])
                })
        })
    }

    // -- What a query reads ------------------------------------------------

    /// The parts of the query `range`, into `out`.
    fn parts(&self, range: Range<usize>, out: &mut Vec<Part>) {
        const VERBS: &[&str] = &["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES"];
        // Past `EXPLAIN`, `CREATE VIEW v AS`, and the `WITH` clause, whose
        // bodies are queries of their own and see none of what follows.
        let mut at = range.start;
        let with = |i: usize| {
            is_kw(&self.toks[i], "WITH")
                .then(|| self.ctes.iter().find(|c| c.name_at == i + 1 || (c.name_at == i + 2 && self.kw(i + 1, "RECURSIVE"))))
                .flatten()
        };
        loop {
            let Some(found) = find_at_depth(&self.toks, at..range.end, |i| any_kw(&self.toks[i], VERBS) || with(i).is_some())
            else {
                return;
            };
            match with(found).and_then(|c| c.scopes.last()) {
                Some(main) if main.start > found => at = main.start,
                _ => {
                    at = found;
                    break;
                }
            }
        }
        if self.kw(at, "INSERT") {
            return self.insert_parts(at, range.end, out);
        }
        loop {
            let set = |i: usize| any_kw(&self.toks[i], &["UNION", "INTERSECT", "EXCEPT"]);
            let end = find_at_depth(&self.toks, at..range.end, set).unwrap_or(range.end);
            if at < end {
                out.push(self.part(at..end));
            }
            if end >= range.end {
                return;
            }
            at = end + 1;
            while at < range.end && any_kw(&self.toks[at], &["ALL", "DISTINCT"]) {
                at += 1;
            }
        }
    }

    /// `INSERT INTO t … <query> ON CONFLICT … RETURNING …`: the query does
    /// not see the target, what follows it does.
    fn insert_parts(&self, at: usize, end: usize, out: &mut Vec<Part>) {
        if !self.kw(at + 1, "INTO") {
            return;
        }
        let Some((_, start, next)) = relation_span_at(&self.toks, at + 2) else { return };
        // An alias here is written with AS: another word is the statement's.
        let (alias, past, _) = if self.kw(next, "AS") { self.alias(next, end) } else { (None, next, None) };
        let conflict = |i: usize| (self.kw(i, "ON") && self.kw(i + 1, "CONFLICT")) || self.kw(i, "RETURNING");
        let after = find_at_depth(&self.toks, past..end, conflict).unwrap_or(end);
        self.parts(past..after, out);
        let target = |label: Option<&str>| Item {
            label: label.map_or_else(|| self.key(alias.unwrap_or(next - 1)).unwrap_or_default(), str::to_string),
            source: Source::Relation(self.key(next - 1).unwrap_or_default()),
            start,
            body_end: next,
            alias,
            end: past,
            columns: None,
            lateral: false,
            merged: Vec::new(),
            natural: false,
            target: true,
        };
        let returning = find_at_depth(&self.toks, after..end, |i| self.kw(i, "RETURNING")).unwrap_or(end);
        let part = |range: Range<usize>, items: Vec<Item>| Part {
            from: range.start..range.start,
            range,
            items,
            groups: Vec::new(),
            right: false,
        };
        if after < returning {
            out.push(part(after..returning, vec![target(None), target(Some("excluded"))]));
        }
        out.push(part(returning..end, vec![target(None)]));
    }

    /// One `SELECT` or write.
    fn part(&self, range: Range<usize>) -> Part {
        let mut part = Part { from: range.end..range.end, range: range.clone(), items: Vec::new(), groups: Vec::new(), right: false };
        let at = range.start;
        let from = |after: usize| {
            find_at_depth(&self.toks, after..range.end, |i| {
                // Not that of `IS [NOT] DISTINCT FROM`.
                self.kw(i, "FROM")
                    && !(i >= 2 && self.kw(i - 1, "DISTINCT") && (self.kw(i - 2, "IS") || self.kw(i - 2, "NOT")))
            })
        };
        let list = if self.kw(at, "SELECT") {
            from(at + 1)
        } else if self.kw(at, "UPDATE") {
            let past = self.item(at + 1, range.end, &mut part, 0);
            from(past)
        } else if self.kw(at, "DELETE") || self.kw(at, "MERGE") {
            let past = self.item(at + 2, range.end, &mut part, 0);
            find_at_depth(&self.toks, past..range.end, |i| self.kw(i, "USING"))
        } else {
            None
        };
        for item in &mut part.items {
            item.target = true;
        }
        if let Some(list) = list {
            let end = if self.kw(at, "MERGE") {
                self.item(list + 1, range.end, &mut part, 0);
                list + 1
            } else {
                self.from_list(list + 1, range.end, &mut part, 0)
            };
            part.from = list + 1..end;
        }
        part
    }

    /// The `FROM` list that starts at `at`: its items into `part`, and where
    /// it ends.
    fn from_list(&self, mut at: usize, end: usize, part: &mut Part, depth: usize) -> usize {
        let mut group = at;
        let mut natural = false;
        // The first item of the join read last.
        let mut joined = part.items.len();
        let mut expected = true;
        while at < end {
            if expected {
                expected = false;
                joined = part.items.len();
                at = self.item(at, end, part, depth).max(at + 1);
                if let Some(item) = part.items.get_mut(joined) {
                    item.natural = natural;
                }
                natural = false;
                continue;
            }
            let t = &self.toks[at];
            if *t == Tok::Punct(',') {
                part.groups.push(group..at);
                group = at + 1;
                expected = true;
            } else if *t == Tok::Punct('(') {
                at = self.past(at);
                continue;
            } else if is_kw(t, "JOIN") {
                expected = true;
            } else if is_kw(t, "NATURAL") {
                natural = true;
            } else if any_kw(t, &["RIGHT", "FULL"]) && !self.punct(at + 1, '(') {
                part.right = true;
            } else if is_kw(t, "USING") && self.punct(at + 1, '(') {
                let close = self.inside(at + 1);
                let names: Vec<String> = (at + 2..close).filter_map(|i| self.key(i)).collect();
                if let Some(item) = part.items.get_mut(joined) {
                    item.merged = names;
                }
                at = close;
                continue;
            } else if any_kw(t, ENDS_FROM) {
                break;
            }
            at += 1;
        }
        part.groups.push(group..at);
        at
    }

    /// The item at `at`, into `part`; past it.
    fn item(&self, mut at: usize, end: usize, part: &mut Part, depth: usize) -> usize {
        let mut lateral = false;
        while at < end && (self.kw(at, "LATERAL") || self.kw(at, "ONLY")) {
            lateral |= self.kw(at, "LATERAL");
            at += 1;
        }
        let start = at;
        let (source, body_end, name) = if self.punct(at, '(') {
            let past = self.past(at);
            let close = self.inside(at);
            if self.holds_query(at) {
                (Source::Query(at + 1..close), past, None)
            } else if depth >= MAX_DEPTH {
                (Source::Join, past, None)
            } else {
                let first = part.items.len();
                self.from_list(at + 1, close, part, depth + 1);
                if self.alias(past, end).0.is_none() {
                    return past;
                }
                // Its alias hides the names inside.
                part.items.truncate(first);
                (Source::Join, past, None)
            }
        } else {
            let Some((_, _, next)) = relation_span_at(&self.toks, at) else { return at };
            let Some(name) = self.key(next - 1) else { return at };
            if self.punct(next, '(') {
                let mut past = self.past(next);
                if self.kw(past, "WITH") && self.kw(past + 1, "ORDINALITY") {
                    past += 2;
                }
                (Source::Function(name.clone()), past, Some(name))
            } else {
                (Source::Relation(name.clone()), next, Some(name))
            }
        };
        let (alias, past, columns) = self.alias(body_end, end);
        let label = alias.and_then(|a| self.key(a)).or(name).unwrap_or_default();
        part.items.push(Item {
            label,
            source,
            start,
            body_end,
            alias,
            end: past,
            columns,
            lateral,
            merged: Vec::new(),
            natural: false,
            target: false,
        });
        past
    }

    /// The alias written at `at`, past it, and its column list.
    fn alias(&self, at: usize, end: usize) -> (Option<usize>, usize, Option<Vec<String>>) {
        let mut i = at;
        if self.kw(i, "AS") {
            i += 1;
        }
        let mut alias = None;
        if i < end && matches!(&self.toks[i], t @ Tok::Word { quoted, .. } if *quoted || !reserved(t)) {
            alias = Some(i);
            i += 1;
        } else if i == at {
            return (None, at, None);
        }
        if i < end && self.punct(i, '(') {
            let close = self.inside(i);
            // `(a, b)`, or `(a int, b text)` of a function's rows.
            let names = self.pieces(i + 1..close).into_iter().filter_map(|p| self.key(p.start)).collect();
            return (alias, self.past(i), Some(names));
        }
        (alias, i, None)
    }

    /// `range` cut at the commas outside its brackets.
    fn pieces(&self, range: Range<usize>) -> Vec<Range<usize>> {
        let mut out = Vec::new();
        let (mut start, mut depth) = (range.start, 0usize);
        for i in range.clone() {
            match self.toks[i] {
                Tok::Punct('(' | '[') => depth += 1,
                Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
                Tok::Punct(',') if depth == 0 => {
                    out.push(start..i);
                    start = i + 1;
                }
                _ => {}
            }
        }
        if start < range.end {
            out.push(start..range.end);
        }
        out
    }

    // -- What a name means -------------------------------------------------

    /// What is in scope at the token `at`: the relations of each query around
    /// it, the innermost first.
    fn scopes(&self, at: usize) -> Vec<(&Part, Vec<&Item>)> {
        // Asked for every name in the text.
        crate::core::cancel::text_read(self.toks.len());
        let mut around: Vec<&Query> = self.queries.iter().filter(|q| q.range.contains(&at)).collect();
        around.sort_by_key(|q| q.range.len());
        let mut inner = at;
        let mut out = Vec::new();
        for query in around {
            if let Some(part) = query.parts.iter().find(|p| p.range.contains(&inner)) {
                let mut seen = part.seen_from(inner);
                if self.has_no_target_row(part.range.start, inner) {
                    seen.retain(|i| !i.target);
                }
                out.push((part, seen));
            }
            inner = query.range.start.saturating_sub(1);
        }
        out
    }

    /// Whether `item` has the column `word`; `None` when that is not known.
    fn has(&self, item: &Item, word: &str, columns: Columns<'_>) -> Option<bool> {
        let known = self.columns_of(item, columns, 0);
        if known.names.iter().any(|n| n.eq_ignore_ascii_case(word)) {
            return Some(true);
        }
        let table = matches!(&item.source, Source::Relation(_)) && self.cte_of(item).is_none();
        if table && known.all && SYSTEM_COLUMNS.contains(&word) {
            return Some(true);
        }
        known.all.then_some(false)
    }

    /// The `WITH` item that `item` reads.
    fn cte_of(&self, item: &Item) -> Option<usize> {
        match &item.source {
            Source::Relation(name) if !item.target && item.body_end == item.start + 1 => cte_at(&self.ctes, name, item.start),
            _ => None,
        }
    }

    /// Whether something in scope at `at` has, or may have, a column spelled
    /// `word`: `"ID"` is no column `id`, which [`Self::has`] takes it for.
    fn may_have_spelled(&self, at: usize, word: &str, columns: Columns<'_>) -> bool {
        use crate::core::sql_scan::{same_stored_name, shown_spaces};
        SYSTEM_COLUMNS.contains(&word)
            || self.scopes(at).into_iter().flat_map(|(_, items)| items).any(|item| {
                let known = self.columns_of(item, columns, 0);
                !known.all || known.names.iter().any(|n| same_stored_name(n, word) || shown_spaces(n) == word)
            })
    }

    fn columns_of(&self, item: &Item, columns: Columns<'_>, depth: usize) -> Known {
        let unknown = || Known { names: Vec::new(), all: false };
        let inner = match &item.source {
            _ if depth > MAX_DEPTH => unknown(),
            Source::Relation(name) => match self.cte_of(item) {
                Some(cte) => self.cte_columns(cte, columns, depth + 1),
                None => columns(name).map_or_else(unknown, |names| Known { names, all: true }),
            },
            Source::Function(name) if ONE_COLUMN.contains(&name.as_str()) => {
                Known { names: vec![item.label.clone()], all: !self.kw(item.body_end - 1, "ORDINALITY") }
            }
            // (Asked for as no relation is called: `f(`.)
            Source::Function(name) => match columns(&format!("{name}(")) {
                Some(mut names) => {
                    // One value goes by the alias, which is the row's otherwise.
                    names.push(item.label.clone());
                    if self.kw(item.body_end - 1, "ORDINALITY") {
                        names.push("ordinality".to_string());
                    }
                    Known { names, all: true }
                }
                None => unknown(),
            },
            Source::Join => unknown(),
            Source::Query(range) => self.query_columns(range, columns, depth + 1),
        };
        match &item.columns {
            None => inner,
            Some(list) => renamed_columns(inner, list, matches!(item.source, Source::Function(_))),
        }
    }

    fn cte_columns(&self, cte: usize, columns: Columns<'_>, depth: usize) -> Known {
        let mut at = self.ctes[cte].name_at + 1;
        let mut list = None;
        if self.punct(at, '(') {
            let close = self.inside(at);
            list = Some((at + 1..close).filter_map(|i| self.key(i)).collect::<Vec<_>>());
            at = close + 1;
        }
        while at < self.toks.len() && !self.punct(at, '(') {
            at += 1;
        }
        let inner = if at < self.toks.len() {
            self.query_columns(&(at + 1..self.inside(at)), columns, depth)
        } else {
            Known { names: Vec::new(), all: false }
        };
        match list {
            Some(list) => renamed_columns(inner, &list, false),
            None => inner,
        }
    }

    /// The names of the columns the query `range` answers.
    fn query_columns(&self, range: &Range<usize>, columns: Columns<'_>, depth: usize) -> Known {
        crate::core::cancel::text_read((range.len() + self.queries.len()).max(crate::core::cancel::COUNTED_TEXT));
        let mut out = Known { names: Vec::new(), all: true };
        // `((SELECT …) UNION …)`: named by the first.
        if depth <= MAX_DEPTH && self.punct(range.start, '(') {
            return self.query_columns(&(range.start + 1..self.inside(range.start)), columns, depth + 1);
        }
        // What a write answers is its RETURNING list, which is not read here.
        let query = self.queries.iter().find(|q| q.range == *range && !q.parts.iter().any(|p| p.items.iter().any(|i| i.target)));
        let Some(part) = query.and_then(|q| q.parts.first()).filter(|_| depth <= MAX_DEPTH) else {
            out.all = false;
            return out;
        };
        let at = part.range.start;
        if self.kw(at, "VALUES") && self.punct(at + 1, '(') {
            let width = self.pieces(at + 2..self.inside(at + 1)).len();
            out.names = (1..=width).map(|n| format!("column{n}")).collect();
            return out;
        }
        let Some(pieces) = self.select_items(part) else {
            out.all = false;
            return out;
        };
        for piece in pieces {
            if piece.is_empty() {
                out.all = false;
                continue;
            }
            let last = piece.end - 1;
            if self.punct(last, '*') && (piece.len() == 1 || (piece.len() == 3 && self.punct(last - 1, '.'))) {
                let of = if piece.len() == 3 { self.key(piece.start) } else { None };
                for item in part.items.iter().filter(|i| of.as_ref().is_none_or(|of| i.label == *of)) {
                    // (`SELECT x.*, x.*` over one like it doubles them at
                    // each level, and is read as often.)
                    if out.names.len() > super::whole_rows::MOST_COLUMNS {
                        out.all = false;
                        return out;
                    }
                    let known = self.columns_of(item, columns, depth + 1);
                    out.names.extend(known.names);
                    out.all &= known.all;
                }
                continue;
            }
            match self.output_name(piece) {
                Some(name) => out.names.push(name),
                None => out.all = false,
            }
        }
        out
    }

    /// The items of the select list of `part`, `None` when it is no `SELECT`.
    fn select_items(&self, part: &Part) -> Option<Vec<Range<usize>>> {
        let mut at = part.range.start;
        if !self.kw(at, "SELECT") {
            return None;
        }
        at += 1;
        if self.kw(at, "ALL") {
            at += 1;
        } else if self.kw(at, "DISTINCT") {
            at += 1;
            if self.kw(at, "ON") && self.punct(at + 1, '(') {
                at = self.past(at + 1);
            }
        }
        let end = if part.from.is_empty() { part.range.end } else { part.from.start - 1 };
        let end = find_at_depth(&self.toks, at..end, |i| any_kw(&self.toks[i], ENDS_FROM)).unwrap_or(end);
        Some(self.pieces(at..end))
    }

    /// The name of the select item `piece`, when its text says it.
    fn output_name(&self, piece: Range<usize>) -> Option<String> {
        let last = piece.end - 1;
        if piece.len() >= 3 && self.kw(last - 1, "AS") {
            return self.key(last);
        }
        // `a.b.c`, and that cast: `a.b::int`, `CAST(a.b AS int)`.
        let chain = |from: usize| {
            let mut at = from;
            self.key(at)?;
            while self.punct(at + 1, '.') && self.key(at + 2).is_some() {
                at += 2;
            }
            Some(at)
        };
        if self.kw(piece.start, "CAST") && self.punct(piece.start + 1, '(') && self.past(piece.start + 1) == piece.end {
            let end = chain(piece.start + 2)?;
            return if self.kw(end + 1, "AS") { self.key(end) } else { None };
        }
        if let Some(end) = chain(piece.start) {
            if end == last {
                return self.key(end);
            }
            // `a::int`; in `a::int b` and `a::double precision` the last word
            // may be an alias or not.
            if self.punct(end + 1, ':') && self.punct(end + 2, ':') && self.is_a_type(end + 3..piece.end) {
                let aliased = self.trails_with_alias(&piece) && !self.ends_in_a_long_type(&piece);
                return if aliased { None } else { self.key(end) };
            }
            // A call is named after its function.
            if self.punct(end + 1, '(') && self.past(end + 1) == piece.end {
                return self.key(end);
            }
        }
        if self.trails_with_alias(&piece) && !self.ends_in_a_long_type(&piece) { self.key(last) } else { None }
    }

    /// Whether `range`, what follows a `::`, is a type's name (and an alias
    /// after it, maybe) and no more of an expression.
    fn is_a_type(&self, range: Range<usize>) -> bool {
        let mut at = range.start;
        while at < range.end {
            match &self.toks[at] {
                Tok::Punct('(') => {
                    at = self.past(at);
                    continue;
                }
                Tok::Punct('.' | '[' | ']' | ':') => {}
                // `int[3]`
                Tok::Other if self.punct(at - 1, '[') => {}
                Tok::Punct(_) | Tok::Other => return false,
                t if is_kw(t, "WITH") => {}
                t if any_kw(t, NEVER_A_COLUMN) || any_kw(t, &["AT", "BETWEEN", "OPERATOR", "OVER"]) => return false,
                _ => {}
            }
            at += 1;
        }
        range.start < range.end
    }

    /// Whether the last two words of `piece` are a type's name, the second no
    /// alias.
    fn ends_in_a_long_type(&self, piece: &Range<usize>) -> bool {
        const LONG: &[(&str, &str)] =
            &[("DOUBLE", "PRECISION"), ("CHARACTER", "VARYING"), ("CHAR", "VARYING"), ("BIT", "VARYING"), ("TIME", "ZONE")];
        piece.len() > 2 && LONG.iter().any(|(first, second)| self.kw(piece.end - 2, first) && self.kw(piece.end - 1, second))
    }

    /// Whether the select item `piece` goes by the name `word`, as PostgreSQL
    /// names one: by its alias, or by the column under its casts, brackets
    /// and `CASE`.
    fn goes_by(&self, piece: Range<usize>, word: &str, depth: usize) -> bool {
        if piece.is_empty() || depth > MAX_DEPTH {
            return false;
        }
        if let Some(name) = self.output_name(piece.clone()) {
            return name == word;
        }
        let (start, last) = (piece.start, piece.end - 1);
        if self.trails_with_alias(&piece) && !self.ends_in_a_long_type(&piece) {
            return self.key(last).is_some_and(|name| name == word);
        }
        if self.kw(start, "CASE") && self.kw(last, "END") {
            // The `ELSE` of this CASE, not of one inside it.
            let mut open = 0usize;
            for i in (start + 1..last).rev() {
                if self.kw(i, "END") {
                    open += 1;
                } else if self.kw(i, "CASE") {
                    if open == 0 {
                        return false;
                    }
                    open -= 1;
                } else if open == 0 && self.kw(i, "ELSE") {
                    return self.goes_by(i + 1..last, word, depth + 1);
                }
            }
            return false;
        }
        if self.punct(start, '(') {
            if self.past(start) == piece.end {
                let inner = start + 1..last;
                if !self.holds_query(start) {
                    return self.goes_by(inner, word, depth + 1);
                }
                let first = self.queries.iter().find(|q| q.range == inner).and_then(|q| q.parts.first());
                let item = first.and_then(|p| self.select_items(p)).and_then(|items| items.into_iter().next());
                return item.is_some_and(|item| self.goes_by(item, word, depth + 1));
            }
            // `(v).a`
            if self.past(start) + 1 == last && self.after_dot(last) {
                return self.key(last).is_some_and(|name| name == word);
            }
        }
        if self.kw(start, "CAST") && self.punct(start + 1, '(') && self.past(start + 1) == piece.end {
            return match find_at_depth(&self.toks, start + 2..last, |i| self.kw(i, "AS")) {
                Some(end) => self.goes_by(start + 2..end, word, depth + 1),
                None => false,
            };
        }
        if piece.len() > 2 && self.kw(last - 1, "COLLATE") {
            return self.goes_by(start..last - 1, word, depth + 1);
        }
        let cast = |i: usize| self.punct(i, ':') && self.punct(i + 1, ':') && self.is_a_type(i + 2..piece.end);
        if let Some(end) = find_at_depth(&self.toks, piece.clone(), cast) {
            return self.goes_by(start..end, word, depth + 1);
        }
        // `a[1]`
        if self.punct(last, ']') {
            let mut open = 0usize;
            for i in (start..piece.end).rev() {
                match self.toks[i] {
                    Tok::Punct(']') => open += 1,
                    Tok::Punct('[') => {
                        open -= 1;
                        if open == 0 {
                            return self.goes_by(start..i, word, depth + 1);
                        }
                    }
                    _ => {}
                }
            }
        }
        false
    }

    /// Whether `piece` ends in an alias written without `AS`: `count(*) n`.
    fn trails_with_alias(&self, piece: &Range<usize>) -> bool {
        let last = piece.end - 1;
        piece.len() >= 2
            && matches!(&self.toks[last], t @ Tok::Word { quoted, .. } if *quoted || !any_kw(t, NEVER_A_COLUMN))
            && match &self.toks[last - 1] {
                Tok::Punct(c) => matches!(*c, ')' | ']'),
                Tok::Other => true,
                Tok::Word { quoted: true, .. } => true,
                t => is_kw(t, "END") || !(any_kw(t, NEVER_A_COLUMN) || any_kw(t, OPERAND_AFTER)),
            }
    }

    /// Whose the bare word `word` at `at` is.
    fn owner(&self, word: &str, at: usize, columns: Columns<'_>) -> Owner<'_> {
        let mut unsure: Vec<&Item> = Vec::new();
        for (part, items) in self.scopes(at) {
            let mut having: Vec<&Item> = Vec::new();
            let mut may: Vec<&Item> = Vec::new();
            for item in items.iter().copied() {
                match self.has(item, word, columns) {
                    Some(true) => having.push(item),
                    None => may.push(item),
                    Some(false) => {}
                }
            }
            if !having.is_empty() {
                // One of a nearer query may have it and hide this one. In the
                // same query it does not: the name would be ambiguous.
                return if !unsure.is_empty() {
                    Owner::Unsure
                } else if having.len() == 1 {
                    Owner::Column(having[0])
                } else if having[1..].iter().all(|i| i.natural || i.merged.iter().any(|m| m.eq_ignore_ascii_case(word))) {
                    Owner::Merged(having, part.right)
                } else {
                    Owner::Unsure
                };
            }
            if may.is_empty()
                && unsure.is_empty()
                && let Some(row) = items.iter().copied().find(|i| i.label == word)
            {
                return Owner::Row(row);
            }
            unsure.append(&mut may);
        }
        match unsure.as_slice() {
            [] => Owner::Nobody,
            // The only one that can have it does.
            [one] if one.label != word => Owner::Column(one),
            _ => Owner::Unsure,
        }
    }

    /// Whether the word at `at`, with no `.` beside it, stands where a value
    /// is read: a column or a row, not a type, a function or an alias.
    fn reads_a_value(&self, at: usize) -> bool {
        crate::core::cancel::text_read(self.toks.len());
        let Some(Tok::Word { quoted, .. }) = self.toks.get(at) else { return false };
        if (!quoted && any_kw(&self.toks[at], NEVER_A_COLUMN)) || self.lists.iter().any(|l| l.contains(&at)) {
            return false;
        }
        match self.toks.get(at + 1) {
            Some(Tok::Punct('(')) => return false,
            // `name => value`, `name := value`.
            Some(Tok::Punct('=')) if self.punct(at + 2, '>') && self.beside(at + 1) => return false,
            Some(Tok::Punct(':')) if self.punct(at + 2, '=') => return false,
            // `date '2020-01-01'`, `U&'…'`
            Some(Tok::Other) => return false,
            Some(Tok::Punct('&')) if self.toks.get(at + 2) == Some(&Tok::Other) && self.kw(at, "U") && self.beside(at) => return false,
            Some(t) if !quoted && any_kw(t, AFTER_A_CLAUSE_WORD) => return false,
            _ => {}
        }
        let names = |i: &Item| {
            (i.body_end..i.end).contains(&at) || (matches!(i.source, Source::Relation(_)) && (i.start..i.body_end).contains(&at))
        };
        if self.items().any(names) {
            return false;
        }
        let Some(before) = at.checked_sub(1) else { return true };
        match &self.toks[before] {
            // `a OPERATOR(pg_catalog.+) b`
            Tok::Punct(')') => (before.saturating_sub(8)..before).any(|i| self.kw(i, "OPERATOR") && self.past(i + 1) == at),
            Tok::Punct(']') | Tok::Other => false,
            Tok::Punct(':') => !(before > 0 && self.punct(before - 1, ':')),
            // `EXTRACT(year FROM d)`
            Tok::Punct('(') => !(before > 0 && self.kw(before - 1, "EXTRACT") && self.kw(at + 1, "FROM")),
            Tok::Punct(_) => true,
            // `SELECT key "Key"`, `t.value "Value"`: an alias.
            t if *quoted && any_kw(t, &["KEY", "VALUE", "ZONE"]) && !self.kw(at + 1, "VALUE") => {
                !before.checked_sub(1).is_some_and(|i| {
                    any_kw(&self.toks[i], &["SELECT", "DISTINCT", "ALL"]) || self.punct(i, ',') || self.punct(i, '.')
                })
            }
            t => any_kw(t, OPERAND_AFTER),
        }
    }

    /// Whether the bare word `word` at `at` is a whole key of an `ORDER BY`,
    /// `DISTINCT ON` or `GROUP BY` and means what the query answers under
    /// that name, not a column it reads. A key that is the same column either
    /// way is not one.
    fn means_an_output(&self, at: usize, word: &str, columns: Columns<'_>) -> bool {
        let Some(query) = self.queries.iter().filter(|q| q.range.contains(&at)).min_by_key(|q| q.range.len()) else {
            return false;
        };
        let Some((by, grouped)) = self.keys_around(query, at) else { return false };
        if !self.is_a_whole_key(by, grouped, at, query.range.end) {
            return false;
        }
        // What orders a set operation is one of its columns.
        let set = |i: usize| any_kw(&self.toks[i], &["UNION", "INTERSECT", "EXCEPT"]);
        if !grouped && find_at_depth(&self.toks, query.range.clone(), set).is_some() {
            return true;
        }
        let Some(part) = query.parts.iter().find(|p| p.range.contains(&at)) else { return !grouped };
        // GROUP BY takes a column of the query's own FROM first.
        if grouped && part.seen_from(at).into_iter().any(|i| self.has(i, word, columns) == Some(true)) {
            return false;
        }
        let same = |piece: &Range<usize>| {
            piece.len() == 1
                || (piece.len() == 3
                    && self.punct(piece.start + 1, '.')
                    && matches!(self.owner(word, at, columns), Owner::Column(i) if self.key(piece.start).as_ref() == Some(&i.label)))
        };
        self.select_items(part)
            .is_some_and(|items| items.into_iter().any(|piece| self.goes_by(piece.clone(), word, 0) && !same(&piece)))
    }

    /// Whether the bare word `word` at `at` is a whole key of an `ORDER BY` or
    /// `DISTINCT ON` and the name of something the query answers, a column it
    /// reads or not: PostgreSQL looks there first.
    fn orders_by_an_output(&self, at: usize, word: &str) -> bool {
        let Some(query) = self.queries.iter().filter(|q| q.range.contains(&at)).min_by_key(|q| q.range.len()) else {
            return false;
        };
        if !self.keys_around(query, at).is_some_and(|(by, grouped)| !grouped && self.is_a_whole_key(by, grouped, at, query.range.end)) {
            return false;
        }
        let Some(part) = query.parts.iter().find(|p| p.range.contains(&at)) else { return true };
        self.select_items(part).is_some_and(|items| {
            items.into_iter().any(|piece| self.goes_by(piece.clone(), word, 0) || (!piece.is_empty() && self.punct(piece.end - 1, '*')))
        })
    }

    /// Whether the word at the byte `at`, with no `.` beside it, is a name of
    /// the queries of this text around it, before one of what is around them
    /// all; `None` where that cannot be told.
    pub(crate) fn is_own(&self, at: usize, columns: Columns<'_>) -> Option<bool> {
        let at = self.token_at(at);
        let Some(word) = self.key(at) else { return Some(true) };
        if !self.reads_a_value(at) || self.means_an_output(at, &word, columns) {
            return Some(true);
        }
        // (A relation's own name is its row's only where no column has it, the
        // columns around it too.)
        let mut told = true;
        for item in self.scopes(at).into_iter().flat_map(|(_, items)| items) {
            match self.has(item, &word, columns) {
                Some(true) => return Some(true),
                Some(false) => {}
                None => told = false,
            }
        }
        told.then_some(false)
    }

    /// Whether the word at the byte `at` is in quotes and no column of the
    /// queries around it is spelt so: `"K"` beside a relation with a `k`, which
    /// [`Self::is_own`] takes for that.
    pub(crate) fn is_spelt_by_none(&self, at: usize, columns: Columns<'_>) -> bool {
        let at = self.token_at(at);
        let Some(Tok::Word { text, quoted: true }) = self.toks.get(at) else { return false };
        let word = column_key(text, true);
        if !self.reads_a_value(at) || self.means_an_output(at, &word, columns) {
            return false;
        }
        self.scopes(at).into_iter().flat_map(|(_, items)| items).all(|item| {
            let known = self.columns_of(item, columns, 0);
            known.all && !known.names.contains(&word)
        })
    }

    /// Whether something that the queries around the byte `at` read goes by the
    /// name `word`: what another query reads is not seen there.
    pub(crate) fn sees_label(&self, at: usize, word: &str) -> bool {
        self.scopes(self.token_at(at)).into_iter().flat_map(|(_, items)| items).any(|i| i.label == word)
    }

    /// The `ORDER BY`, `DISTINCT ON (` or `GROUP BY` of `query` itself whose
    /// keys `at` is among: the token before the first key, and whether it is
    /// a `GROUP BY`.
    fn keys_around(&self, query: &Query, at: usize) -> Option<(usize, bool)> {
        crate::core::cancel::text_read(at.saturating_sub(query.range.start));
        let mut found = None;
        let mut i = query.range.start;
        while i < at {
            if self.punct(i, '(') {
                let past = self.past(i);
                if past > at {
                    let on = i >= 2 && self.kw(i - 1, "ON") && self.kw(i - 2, "DISTINCT");
                    return if on { Some((i, false)) } else { found };
                }
                i = past;
                continue;
            }
            let t = &self.toks[i];
            if self.kw(i + 1, "BY") && any_kw(t, &["ORDER", "GROUP"]) {
                found = Some((i + 1, is_kw(t, "GROUP")));
            } else if any_kw(t, &["SELECT", "ON"]) || (any_kw(t, ENDS_FROM) && !is_kw(t, "GROUP")) {
                found = None;
            }
            i += 1;
        }
        found
    }

    /// Whether the word at `at` is one of the keys after the token `by`, or
    /// one in brackets, and no part of an expression.
    fn is_a_whole_key(&self, by: usize, grouped: bool, at: usize, end: usize) -> bool {
        let after = |i: usize| {
            i >= end
                || matches!(self.toks[i], Tok::Punct(',' | ')' | ';'))
                || any_kw(&self.toks[i], &["ASC", "DESC", "NULLS", "USING"])
                || any_kw(&self.toks[i], ENDS_FROM)
        };
        // `ARRAY[a, b]`, whose brackets are not matched.
        let square = |c: char| (by + 1..at).filter(|&i| self.punct(i, c)).count();
        if !after(at + 1) || square('[') != square(']') {
            return false;
        }
        let around: Vec<usize> = (by + 1..at).filter(|&i| self.punct(i, '(') && self.past(i) > at).collect();
        if !grouped {
            // `(a)` is `a`, and `(a, b)` a row.
            let first = around.first().copied().unwrap_or(at);
            let alone = around.iter().enumerate().all(|(n, &open)| open == first + n && self.punct(at + around.len() - n, ')'));
            return alone
                && first + around.len() == at
                && (first == by + 1 || self.punct(first - 1, ','))
                && after(at + 1 + around.len());
        }
        let before = |i: usize| {
            i == by + 1
                || matches!(self.toks[i - 1], Tok::Punct(',' | '('))
                || (i == by + 2 && any_kw(&self.toks[i - 1], &["ALL", "DISTINCT"]))
        };
        before(at)
            && around.iter().all(|&open| {
                (before(open) || any_kw(&self.toks[open - 1], &["ROLLUP", "CUBE", "SETS"])) && after(self.past(open))
            })
    }

    /// Whether `item`, which a name at `at` is of, cannot be named there: a
    /// nearer query calls something else by its name.
    fn is_hidden(&self, item: &Item, at: usize) -> bool {
        let nearest = self.scopes(at).into_iter().flat_map(|(_, items)| items).find(|i| i.label == item.label);
        !nearest.is_some_and(|i| std::ptr::eq(i, item))
    }

    /// The aggregate or window call at `at`, by name: what it answers is of
    /// the rows of the query it stands in.
    fn folds_rows(&self, at: usize) -> Option<String> {
        let name = self.key(at)?;
        if self.kw(at, "OVER") && at > 0 && self.punct(at - 1, ')') {
            return Some("a window function".to_string());
        }
        let folds = self.punct(at + 1, '(')
            && (super::distinct_on::AGGREGATES.contains(&name.as_str())
                || super::aggregate::AggFunc::parse(&name).is_some()
                || name == "grouping");
        folds.then_some(name)
    }

    /// Whether this body, put in for a call, stays a query, and is not the
    /// one expression it selects.
    fn stays_a_query(&self) -> bool {
        let clause = |i: usize| any_kw(&self.toks[i], ENDS_FROM);
        self.reads_relations()
            || find_at_depth(&self.toks, 0..self.toks.len(), clause).is_some()
            || (1..self.toks.len()).any(|i| self.kw(i, "SELECT"))
    }

    /// Whether the word at `at` is a column a write names: in the list after
    /// `INSERT INTO t`, or before the `=` of a `SET`.
    fn names_a_target(&self, at: usize) -> bool {
        if at == 0 {
            return false;
        }
        if self.is_assigned(at) {
            return true;
        }
        let listed = (self.punct(at - 1, '(') || self.punct(at - 1, ',')) && (self.punct(at + 1, ')') || self.punct(at + 1, ','));
        listed
            && self.items().any(|i| {
                let into = |start: usize| start > 0 && self.kw(start - 1, "INTO");
                i.target && into(i.start) && self.punct(i.end, '(') && (i.end..self.past(i.end)).contains(&at)
            })
            // A MERGE's `INSERT (a, b)`.
            || listed && (1..at).rev().find(|&i| self.punct(i, '(')).is_some_and(|open| self.kw(open - 1, "INSERT") && self.past(open) > at)
    }

    /// Whether `word` at `at` is a column of the row an `ON CONFLICT` found:
    /// `excluded` has what the target has, and is named.
    fn is_of_both(&self, at: usize, word: &str, columns: Columns<'_>) -> bool {
        self.scopes(at)
            .into_iter()
            .flat_map(|(_, items)| items)
            .any(|i| i.target && i.label == "excluded" && self.has(i, word, columns) == Some(true))
    }

    /// Whether the word at `at` is one a `SET` assigns: `SET a = 1, b = 2`,
    /// `SET (a, b) = (1, 2)`.
    fn is_assigned(&self, at: usize) -> bool {
        crate::core::cancel::text_read(at);
        let Some(set) = (0..at).rev().find(|&i| self.kw(i, "SET")) else { return false };
        let (mut i, mut target) = (set + 1, true);
        // What a `WHEN` or a comma of an expression stands in.
        let (mut cases, mut square) = (0usize, 0usize);
        while i < at {
            match &self.toks[i] {
                Tok::Punct('(') if self.past(i) > at => {
                    return target && (i + 1..at).all(|n| self.punct(n, ',') || matches!(self.toks[n], Tok::Word { .. }));
                }
                Tok::Punct('(') => {
                    i = self.past(i);
                    target = false;
                    continue;
                }
                Tok::Punct(')') => return false,
                Tok::Punct('[') => square += 1,
                Tok::Punct(']') => square = square.saturating_sub(1),
                Tok::Punct(',') if square == 0 => {
                    target = true;
                    i += 1;
                    continue;
                }
                t if is_kw(t, "CASE") => cases += 1,
                t if is_kw(t, "END") => cases = cases.saturating_sub(1),
                t if cases == 0 && any_kw(t, &["WHERE", "RETURNING", "WHEN"]) => return false,
                t if is_kw(t, "FROM") && !self.kw(i - 1, "DISTINCT") => return false,
                _ => {}
            }
            target = false;
            i += 1;
        }
        target && (self.punct(at + 1, '=') || self.punct(at + 1, '['))
    }

    /// Whether `at`, in a `MERGE` that starts at `start`, is of a `WHEN NOT
    /// MATCHED [BY TARGET]`, which has no row of the target to read.
    fn has_no_target_row(&self, start: usize, at: usize) -> bool {
        if !self.kw(start, "MERGE") {
            return false;
        }
        let (mut i, mut cases, mut without) = (start, 0usize, false);
        while i < at {
            let t = &self.toks[i];
            if *t == Tok::Punct('(') {
                i = self.past(i);
                continue;
            }
            if is_kw(t, "CASE") {
                cases += 1;
            } else if is_kw(t, "END") {
                cases = cases.saturating_sub(1);
            } else if cases == 0 && is_kw(t, "WHEN") {
                without = self.kw(i + 1, "NOT") && self.kw(i + 2, "MATCHED") && !(self.kw(i + 3, "BY") && self.kw(i + 4, "SOURCE"));
            } else if is_kw(t, "RETURNING") {
                without = false;
            }
            i += 1;
        }
        without
    }

    /// Whether nothing is written between the token `at` and the next.
    fn beside(&self, at: usize) -> bool {
        self.spans.get(at + 1).is_some_and(|next| next.start == self.spans[at].end)
    }

    /// Whether a `.` makes the word at `at` a part of a longer name.
    fn after_dot(&self, at: usize) -> bool {
        at > 0 && self.punct(at - 1, '.')
    }

    /// The token at or after the byte `at`.
    fn token_at(&self, at: usize) -> usize {
        self.spans.partition_point(|s| s.start < at)
    }

    /// Whether a relation of this text could have the column `word`.
    fn could_read(&self, word: &str, columns: Columns<'_>) -> bool {
        self.items().any(|i| self.has(i, word, columns) != Some(false))
    }

    /// Whether the byte `at` stands in a query or a write, and not in a
    /// declaration.
    pub(crate) fn in_a_query(&self, at: usize) -> bool {
        let at = self.token_at(at);
        self.queries.iter().any(|q| q.parts.iter().any(|p| p.range.contains(&at)))
    }

    /// The functions it reads the rows of, by name.
    pub(crate) fn functions(&self) -> Vec<String> {
        let named = |i: &Item| match &i.source {
            Source::Function(name) => Some(name.clone()),
            _ => None,
        };
        self.items().filter_map(named).collect()
    }

    /// The relations it reads, by name.
    pub(crate) fn relations(&self) -> Vec<String> {
        let named = |i: &Item| match &i.source {
            Source::Relation(name) if self.cte_of(i).is_none() => Some(name.clone()),
            _ => None,
        };
        self.items().filter_map(named).collect()
    }

    /// Whether each of the `times` places that name `name` means an item of a
    /// `WITH` there, and none a relation.
    pub(crate) fn only_items(&self, name: &str, times: usize) -> bool {
        let mut found = 0;
        for item in self.items() {
            if matches!(&item.source, Source::Relation(n) if n == name) {
                if self.cte_of(item).is_none() {
                    return false;
                }
                found += 1;
            }
        }
        found > 0 && found == times
    }

    /// Puts the name `word` at `at`, a variable's too, where it belongs in
    /// `found`.
    fn told_beside(&self, at: usize, word: String, columns: Columns<'_>, found: &mut Beside) {
        let place = (self.spans[at].clone(), word.clone());
        if self.names_a_target(at) {
            found.columns.push(place);
            return;
        }
        if !self.reads_a_value(at) {
            return;
        }
        let owner = self.owner(&word, at, columns);
        // (An item that is the variable alone has no name once its value
        // stands there.)
        let named = !matches!(owner, Owner::Nobody) || (1..self.toks.len()).any(|i| self.kw(i - 1, "AS") && self.key(i).as_ref() == Some(&word));
        if named && (self.means_an_output(at, &word, columns) || self.orders_by_an_output(at, &word)) {
            found.columns.push(place);
            return;
        }
        match owner {
            Owner::Column(_) | Owner::Merged(..) | Owner::Unsure if !self.may_have_spelled(at, &word, columns) => found.free.push(place),
            Owner::Column(item) if self.has(item, &word, columns) == Some(true) => found.either.push(place),
            Owner::Merged(..) => found.either.push(place),
            Owner::Unsure if self.is_of_both(at, &word, columns) => found.either.push(place),
            Owner::Column(_) | Owner::Unsure => found.unsure.push(place),
            Owner::Nobody => found.free.push(place),
            Owner::Row(_) => {}
        }
    }

    fn reads_relations(&self) -> bool {
        self.items().next().is_some()
    }
}

/// The names of the columns the query `sql` answers, when its text says them
/// all.
pub(crate) fn output_columns(sql: &str, columns: Columns<'_>) -> Option<Vec<String>> {
    let text = Text::new(sql);
    let known = text.query_columns(&(0..text.toks.len()), columns, 0);
    known.all.then_some(known.names)
}

/// The items of the clause `with` that a query after it can read, each with
/// its columns where the text says them all.
pub(crate) fn with_columns(with: &str, columns: Columns<'_>) -> Vec<(String, Option<Vec<String>>)> {
    let whole = format!("{with} SELECT 1");
    let text = Text::new(&whole);
    let end = text.toks.len() - 1;
    let mut out = Vec::new();
    for (n, item) in text.ctes.iter().enumerate() {
        if cte_at(&text.ctes, &item.name, end) == Some(n) {
            let known = text.cte_columns(n, columns, 0);
            out.push((item.name.clone(), known.all.then_some(known.names)));
        }
    }
    out
}

/// How many columns the query `sql` answers, when its text says so: a constant
/// has no name [`output_columns`] knows, and is one.
pub(crate) fn output_width(sql: &str) -> Option<usize> {
    let text = Text::new(sql);
    let mut range = 0..text.toks.len();
    while text.punct(range.start, '(') {
        range = range.start + 1..text.inside(range.start);
    }
    let writes = |q: &Query| q.parts.iter().any(|p| p.items.iter().any(|i| i.target));
    let part = text.queries.iter().find(|q| q.range == range && !writes(q))?.parts.first()?;
    let at = part.range.start;
    if text.kw(at, "VALUES") && text.punct(at + 1, '(') {
        return Some(text.pieces(at + 2..text.inside(at + 1)).len());
    }
    let items = text.select_items(part)?;
    match items.is_empty() || items.iter().any(|item| item.is_empty() || text.punct(item.end - 1, '*')) {
        true => output_columns(sql, &|_: &str| None).map(|names| names.len()),
        false => Some(items.len()),
    }
}

impl Part {
    /// The items an expression at `at` sees.
    fn seen_from(&self, at: usize) -> Vec<&Item> {
        if !self.from.contains(&at) {
            return self.items.iter().collect();
        }
        if let Some(own) = self.items.iter().find(|i| !i.target && (i.start..i.end).contains(&at)) {
            // Only a LATERAL item, as a function is, sees those before it.
            return match own.source {
                Source::Function(_) => self.items.iter().filter(|i| i.start < own.start && !i.target).collect(),
                _ if own.lateral => self.items.iter().filter(|i| i.start < own.start && !i.target).collect(),
                _ => Vec::new(),
            };
        }
        let group = self.groups.iter().filter(|g| g.contains(&at)).min_by_key(|g| g.len());
        self.items.iter().filter(|i| i.start < at && group.is_none_or(|g| g.contains(&i.start))).collect()
    }
}

/// `inner` under an alias's column list, which names the first of them.
fn renamed_columns(inner: Known, list: &[String], function: bool) -> Known {
    let rest = inner.names.iter().skip(list.len()).cloned();
    Known { names: list.iter().cloned().chain(rest).collect(), all: inner.all || function }
}

// ---------------------------------------------------------------------------
// A call's arguments
// ---------------------------------------------------------------------------

/// What a call is put into its statement with.
#[derive(Debug)]
pub(crate) struct Placed {
    pub args: Vec<String>,
    /// The routine's body, when its names had to be changed.
    pub body: Option<String>,
    /// In a `FROM` list: an argument reads an item before the call, which a
    /// derived table in its place sees only as `LATERAL`.
    pub lateral: bool,
    /// An argument reads an item before the call, or a query around its own.
    pub outside: bool,
}

/// Why an argument cannot be put into a body.
#[derive(Debug, PartialEq)]
pub(crate) enum Refused {
    /// The column is of nothing the statement reads, and the body has one.
    Nobody { column: String, in_query: bool },
    Unsure,
    /// The name of a relation in the body cannot be told from a column's.
    Body(String),
    /// The column is of a relation of this name, which a nearer query of the
    /// statement gives to another.
    Hidden(String),
    /// The argument calls this aggregate, over the rows of the caller's query.
    Folds(String),
}

impl Refused {
    pub(crate) fn of(self, function: &str) -> Refusal {
        match self {
            Refused::Nobody { column, in_query: true } => ("42703", format!("column \"{column}\" does not exist")),
            Refused::Nobody { column, in_query: false } => (
                "0A000",
                format!(
                    "function {function}: its body reads a table, and an argument reads the column {column}: that is \
                     supported in a query only, not in what a table keeps"
                ),
            ),
            Refused::Unsure => (
                "0A000",
                format!(
                    "function {function}: an argument names a column without its table, and the function's body reads a \
                     table of its own; qualify the column (t.col)"
                ),
            ),
            Refused::Body(name) => (
                "0A000",
                format!(
                    "function {function}: an argument reads {name}, and the function's body uses the name {name} for \
                     something of its own; give the relation in the body another alias"
                ),
            ),
            Refused::Hidden(name) => (
                "0A000",
                format!(
                    "function {function}: an argument reads a column of {name}, and a query nearer to the call has \
                     another relation of that name; give one of them another alias"
                ),
            ),
            Refused::Folds(name) => (
                "0A000",
                format!(
                    "function {function}: an argument calls {name}, and the function's body is a query with rows of \
                     its own; compute the argument in a derived table first"
                ),
            ),
        }
    }
}

/// The arguments of the call at `call` (bytes of `text`, its name to its
/// `)`) as they can stand in `body`, a query of the routine's, and `body` as
/// they can stand in it. `parameters` are the routine's, by name.
pub(crate) fn placed(
    text: &Text<'_>,
    call: &Range<usize>,
    body: &str,
    parameters: &[String],
    columns: Columns<'_>,
) -> Result<Placed, Refused> {
    let inside = Text::new(body);
    let first = text.token_at(call.start);
    let past = text.token_at(call.end);
    let open = (first..past).find(|&i| text.punct(i, '(')).unwrap_or(past);
    let own = open + 1..past.saturating_sub(1).max(open + 1);
    let from_byte = text.spans.get(open).map_or(call.end, |s| s.end);
    let within = |item: &Item| own.contains(&item.start);
    let reads = inside.reads_relations();
    let query = inside.stays_a_query();
    // The items before the call in its own FROM list.
    crate::core::cancel::text_read(text.toks.len());
    let siblings: Vec<usize> = match text.items().any(|i| i.start == first) {
        true => text.scopes(first).first().map(|(_, items)| items.iter().map(|i| i.start).collect()).unwrap_or_default(),
        false => Vec::new(),
    };
    let mut lateral = false;
    let mut free: Vec<String> = Vec::new();
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    for at in own.clone() {
        let Some(mut word) = text.key(at) else { continue };
        // In the body it would be over the body's rows. One in a query of the
        // argument's own is that query's.
        if query
            && let Some(name) = text.folds_rows(at)
            && !text.queries.iter().any(|q| q.range.start > own.start && q.range.contains(&at))
        {
            return Err(Refused::Folds(name));
        }
        if text.after_dot(at) {
            continue;
        }
        if text.punct(at + 1, '.') {
            // `public.s.v`: `s` is what names the row.
            if text.punct(at + 3, '.')
                && let Some(relation) = text.key(at + 2)
            {
                word = relation;
            }
            // Whose the qualifier is: the nearest relation of that name.
            let found = text.scopes(at).into_iter().flat_map(|(_, items)| items).find(|i| i.label == word);
            if !found.is_some_and(within) {
                lateral |= found.is_some_and(|i| siblings.contains(&i.start));
                free.push(word);
            }
            continue;
        }
        if !text.reads_a_value(at) || text.means_an_output(at, &word, columns) {
            continue;
        }
        let span = text.spans[at].start - from_byte..text.spans[at].end - from_byte;
        match text.owner(&word, at, columns) {
            Owner::Column(item) if within(item) => {}
            Owner::Merged(items, _) if within(items[0]) => {}
            Owner::Row(item) if within(item) => {}
            // Its relation cannot be named here.
            Owner::Column(item) if reads && text.is_hidden(item, at) => return Err(Refused::Hidden(item.label.clone())),
            Owner::Merged(items, _) if reads && items.iter().any(|i| text.is_hidden(i, at)) => {
                return Err(Refused::Hidden(items[0].label.clone()));
            }
            Owner::Column(item) => {
                lateral |= siblings.contains(&item.start);
                free.push(item.label.clone());
                if reads {
                    edits.push((span.start..span.start, format!("{}.", quote_ident(&item.label))));
                }
            }
            Owner::Merged(items, right) => {
                lateral |= items.iter().any(|i| siblings.contains(&i.start));
                free.extend(items.iter().map(|i| i.label.clone()));
                if reads && !right {
                    edits.push((span.start..span.start, format!("{}.", quote_ident(&items[0].label))));
                } else if reads {
                    // Either side may be the one with the value.
                    let column = &text.sql[text.spans[at].clone()];
                    let sides: Vec<String> = items.iter().map(|i| format!("{}.{column}", quote_ident(&i.label))).collect();
                    edits.push((span, format!("COALESCE({})", sides.join(", "))));
                }
            }
            Owner::Row(item) => {
                if inside.could_read(&word, columns) {
                    return Err(Refused::Body(word));
                }
                lateral |= siblings.contains(&item.start);
                free.push(word);
            }
            Owner::Unsure => {
                if inside.could_read(&word, columns) {
                    return Err(Refused::Unsure);
                }
                free.push(word);
            }
            Owner::Nobody => {
                if inside.could_read(&word, columns) {
                    return Err(Refused::Nobody { column: word, in_query: text.in_a_query(call.start) });
                }
                free.push(word);
            }
        }
    }
    let written = text.sql.get(from_byte..call.end.saturating_sub(1)).unwrap_or_default();
    let list = edited(written, edits);
    let args: Vec<String> = crate::core::sql_scan::split_top_level(&list, b',')
        .into_iter()
        .map(|a| a.trim().to_string())
        .filter(|a| !a.is_empty())
        .collect();
    let (args, _) = super::functions::without_variadic(args);
    // A relation a query in an argument reads is the caller's too: not the
    // body's `WITH` item of that name.
    let mut kept = None;
    let read: Vec<&str> = text
        .items()
        .filter(|i| within(*i) && i.body_end == i.start + 1 && text.cte_of(i).is_none_or(|c| !own.contains(&text.ctes[c].name_at)))
        .filter_map(|i| match &i.source {
            Source::Relation(name) => Some(name.as_str()),
            _ => None,
        })
        .collect();
    let hiding: Vec<usize> = (0..inside.ctes.len()).filter(|&c| read.contains(&inside.ctes[c].name.as_str())).collect();
    if !hiding.is_empty() {
        // Nor a parameter's name, in whose place the argument is put.
        let others: Vec<&str> = std::iter::once(text.sql).chain(parameters.iter().map(String::as_str)).collect();
        kept = Some(with_items_renamed(&inside, &hiding, &others));
    }
    // The names of the queries around the call's own as well, where they can
    // be: nothing in the arguments means those, but the planner does not tell
    // a name bound in two queries around a subquery from the third.
    let mut around = free.clone();
    if !free.is_empty() {
        around.extend(text.scopes(first).into_iter().skip(1).flat_map(|(_, items)| items).map(|i| i.label.clone()));
    }
    let kept_body = kept.as_deref().unwrap_or(body);
    let changed = match apart(kept_body, &around, parameters, &list, columns) {
        Err(_) if around.len() > free.len() => apart(kept_body, &free, parameters, &list, columns)?,
        done => done?,
    };
    let body = changed.or(kept);
    Ok(Placed { args, body, lateral, outside: !free.is_empty() })
}

/// `body`, a statement of the SQL function `function`, with its parameters'
/// names told from its own as PostgreSQL tells them: a name that is a column
/// where it stands is that column's (written quoted, which no argument is put
/// in the place of), and `function.name` is the parameter (`$n`), as is a
/// quoted name that no column there is spelled as. `None` where nothing is to
/// be told apart. `quoted_columns` are for a quoted name: `columns`, and those
/// of the functions a query reads, by their names and a `(`.
pub(crate) fn parameters_apart(
    body: &str,
    function: &str,
    parameters: &[String],
    columns: Columns<'_>,
    quoted_columns: Columns<'_>,
) -> Option<String> {
    use crate::core::sql_scan::same_stored_name;
    let text = Text::new(body);
    // (A name in a schema change is what it makes or drops, but in the query
    // of a `CREATE TABLE … AS`.)
    let takes = super::run_form::takes_parameters(body);
    let makes = text.kw(0, "CREATE");
    let place_of = |word: &str| parameters.iter().position(|p| !p.is_empty() && same_stored_name(p, word));
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    for at in 0..text.toks.len() {
        let Some(word) = text.key(at) else { continue };
        if text.after_dot(at) {
            continue;
        }
        if text.punct(at + 1, '.') {
            let place = text.key(at + 2).filter(|_| same_stored_name(&word, function) && !text.punct(at + 3, '(') && !text.punct(at + 3, '.'));
            let place = place.and_then(|name| place_of(&name));
            if let Some(place) = place
                && !text.scopes(at).into_iter().flat_map(|(_, items)| items).any(|i| i.label == word)
            {
                edits.push((text.spans[at].start..text.spans[at + 2].end, format!("${}", place + 1)));
            }
            continue;
        }
        if matches!(text.toks[at], Tok::Word { quoted: true, .. }) {
            let around = text.queries.iter().filter(|q| q.range.contains(&at));
            // `JSON_TABLE(… COLUMNS ("ID" int))`: one it makes.
            let made = || (1..at).any(|i| text.punct(i, '(') && text.kw(i - 1, "COLUMNS") && text.past(i) > at);
            if let Some(place) = place_of(&word).filter(|_| takes && !made())
                && (!makes || around.clone().any(|q| q.parts.iter().any(|p| p.range.contains(&at))))
            {
                let mut found = Beside::default();
                text.told_beside(at, word, quoted_columns, &mut found);
                for (span, word) in found.free {
                    // What a query in the body answers keeps its name.
                    let named = around.clone().count() > 1 && super::functions::bare_select_item(body, &span);
                    let name = if named { format!(" AS {}", quote_ident(&word)) } else { String::new() };
                    edits.push((span, format!("${}{name}", place + 1)));
                }
            }
            continue;
        }
        if !parameters.contains(&word) {
            continue;
        }
        let is_a_column = text.names_a_target(at)
            || text.reads_a_value(at)
                && (text.means_an_output(at, &word, columns)
                    || match text.owner(&word, at, columns) {
                        Owner::Column(item) => text.has(item, &word, columns) == Some(true),
                        Owner::Merged(..) => true,
                        Owner::Unsure => text.is_of_both(at, &word, columns),
                        _ => false,
                    }
                    // (`"ID" = id`: the parameter beside a column `"ID"`.)
                    && text.may_have_spelled(at, &word, columns));
        if is_a_column {
            edits.push((text.spans[at].clone(), format!("\"{word}\"")));
        }
    }
    (!edits.is_empty()).then(|| edited(body, edits))
}

/// What the names of a PL/pgSQL statement mean that are both a variable of its
/// body and a column where they stand.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Beside {
    /// Those that can only be a column's: what a write names, and a key that
    /// is one of the query's own columns.
    pub columns: Vec<(Range<usize>, String)>,
    /// Those PostgreSQL finds ambiguous.
    pub either: Vec<(Range<usize>, String)>,
    /// Those of a relation whose columns are not known.
    pub unsure: Vec<(Range<usize>, String)>,
    /// Those that no column there has.
    pub free: Vec<(Range<usize>, String)>,
}

/// The names in `sql`, a statement of a PL/pgSQL body, that are a variable
/// (`is_variable`) and may be a column.
pub(crate) fn beside_columns(sql: &str, is_variable: &dyn Fn(&str) -> bool, columns: Columns<'_>) -> Beside {
    let text = Text::new(sql);
    let mut found = Beside::default();
    if !text.reads_relations() {
        return found;
    }
    for at in 0..text.toks.len() {
        let Some(word) = text.key(at) else { continue };
        if text.after_dot(at)
            || text.punct(at + 1, '.')
            || matches!(text.toks[at], Tok::Word { quoted: true, .. })
            || !is_variable(&word)
        {
            continue;
        }
        text.told_beside(at, word, columns, &mut found);
    }
    found
}

/// What the quoted names of a PL/pgSQL statement mean that a variable, a row
/// or a block of its body has. `named` answers whether one does, by the name
/// and whether a `.` follows it. (What is `free` can only be the body's.)
pub(crate) fn quoted_beside(sql: &str, named: &dyn Fn(&str, bool) -> bool, columns: Columns<'_>) -> Beside {
    let text = Text::new(sql);
    let mut found = Beside::default();
    for at in 0..text.toks.len() {
        if !matches!(text.toks[at], Tok::Word { quoted: true, .. }) || text.after_dot(at) {
            continue;
        }
        let Some(word) = text.key(at) else { continue };
        let qualifies = text.punct(at + 1, '.');
        if !named(&word, qualifies) {
            continue;
        }
        let of_cursor = at > 1 && text.kw(at - 1, "OF") && text.kw(at - 2, "CURRENT");
        if of_cursor || qualifies && !text.has_label(&word) {
            found.free.push((text.spans[at].clone(), word));
        } else if !qualifies {
            text.told_beside(at, word, columns, &mut found);
        }
    }
    found
}

/// `body` with each relation that goes by one of the names `free` under
/// another alias; `None` when there is none. `list` is the text those names
/// are used in.
fn apart(body: &str, free: &[String], parameters: &[String], list: &str, columns: Columns<'_>) -> Result<Option<String>, Refused> {
    if free.is_empty() {
        return Ok(None);
    }
    let text = Text::new(body);
    let mut renamed: Vec<(String, String)> = Vec::new();
    for item in text.items() {
        if free.iter().any(|f| f.eq_ignore_ascii_case(&item.label)) && !renamed.iter().any(|(old, _)| *old == item.label) {
            // Not a parameter's either: the argument would be put in its place.
            let taken: Vec<&str> = renamed
                .iter()
                .map(|(_, new)| new.as_str())
                .chain([body, list])
                .chain(free.iter().chain(parameters).map(String::as_str))
                .collect();
            let new = fresh(&item.label, &taken);
            renamed.push((item.label.clone(), new));
        }
    }
    if renamed.is_empty() {
        return Ok(None);
    }
    let new_of = |label: &str| renamed.iter().find(|(old, _)| old == label).map(|(_, new)| new.as_str());
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    // A function's one column may go by the alias: its name is not known.
    let mut unnamed: Vec<&str> = Vec::new();
    for item in text.items() {
        let Some(new) = new_of(&item.label) else { continue };
        if item.target && item.label == "excluded" {
            return Err(Refused::Body(item.label.clone()));
        }
        let old = quote_ident(&item.label);
        let new = match &item.source {
            Source::Function(_) if item.columns.is_some() => new.to_string(),
            // Its column keeps the name it had.
            Source::Function(name) if ONE_COLUMN.contains(&name.as_str()) => format!("{new}({old})"),
            Source::Function(_) => {
                unnamed.push(&item.label);
                new.to_string()
            }
            _ => new.to_string(),
        };
        match item.alias {
            Some(alias) => edits.push((text.spans[alias].clone(), new)),
            None => {
                let end = text.spans[item.body_end - 1].end;
                edits.push((end..end, format!(" AS {new}")));
            }
        }
    }
    for at in 0..text.toks.len() {
        let Some(word) = text.key(at) else { continue };
        let Some(new) = new_of(&word) else { continue };
        let refused = || Err(Refused::Body(word.clone()));
        if text.locked.iter().any(|l| l.contains(&at)) {
            // `FOR UPDATE OF s`, `OF public.s`.
            let schema = text.after_dot(at) && at >= 2;
            let from = if schema { text.spans[at - 2].start } else { text.spans[at].start };
            if !text.punct(at + 1, '.') {
                edits.push((from..text.spans[at].end, new.to_string()));
            }
            continue;
        }
        let names_a_relation = |i: &Item| {
            matches!(i.source, Source::Relation(_) | Source::Function(_)) && (i.start..i.body_end).contains(&at) && {
                // Of a call, its name and not its arguments.
                let name_end = (i.start..i.body_end).find(|&t| text.punct(t, '(')).unwrap_or(i.body_end);
                at < name_end
            }
        };
        if text.items().any(names_a_relation) {
            continue;
        }
        if text.punct(at + 1, '.') {
            if text.after_dot(at) {
                // `public.s.v`
                if at >= 2 && text.key(at - 2).is_some() && !text.after_dot(at - 2) {
                    edits.push((text.spans[at - 2].start..text.spans[at].end, new.to_string()));
                }
                continue;
            }
            // `s.t.c` and `s.f(…)`: a schema of that name.
            let dotted = text.key(at + 2).is_some();
            if dotted && (text.punct(at + 3, '.') || text.punct(at + 3, '(')) {
                continue;
            }
            if unnamed.contains(&word.as_str()) && text.key(at + 2).is_some_and(|c| c == word) {
                return refused();
            }
            edits.push((text.spans[at].clone(), new.to_string()));
            continue;
        }
        if text.after_dot(at) || !text.reads_a_value(at) {
            continue;
        }
        // A parameter: its argument is put here.
        if matches!(text.toks[at], Tok::Word { quoted: false, .. }) && parameters.contains(&word) {
            continue;
        }
        // `SELECT v AS s … ORDER BY s` orders by v.
        if text.means_an_output(at, &word, columns) {
            continue;
        }
        match text.owner(&word, at, columns) {
            // Written with its relation: a bare word of the outer name reads
            // as that relation to the planner.
            Owner::Column(item) => {
                if text.is_hidden(item, at) {
                    return refused();
                }
                let label = new_of(&item.label).map_or_else(|| quote_ident(&item.label), str::to_string);
                let start = text.spans[at].start;
                edits.push((start..start, format!("{label}.")));
            }
            Owner::Merged(..) => {}
            Owner::Row(item) if !matches!(item.source, Source::Function(_)) => {
                // A select item keeps its name.
                let name = match super::functions::bare_select_item(body, &text.spans[at]) {
                    true => format!(" AS {}", quote_ident(&word)),
                    false => String::new(),
                };
                edits.push((text.spans[at].clone(), format!("{new}{name}")));
            }
            Owner::Row(_) | Owner::Unsure | Owner::Nobody => return refused(),
        }
    }
    Ok(Some(edited(body, edits)))
}

/// A name after `old` that none of `texts` holds.
fn fresh(old: &str, texts: &[&str]) -> String {
    let base: String = old
        .chars()
        .take(40)
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' })
        .collect();
    let base = if base.starts_with(|c: char| c.is_ascii_digit()) { format!("_{base}") } else { base };
    let mut n = 1usize;
    loop {
        let name = format!("{base}_{n}");
        if !texts.iter().any(|t| crate::core::sql_scan::contains_ignore_ascii_case(t, name.as_bytes())) {
            return name;
        }
        n += 1;
    }
}

/// `text` with `edits` made, each in a place of its own.
fn edited(text: &str, mut edits: Vec<(Range<usize>, String)>) -> String {
    let mut out = text.to_string();
    // From the last. An INSERT's target is an item of two parts.
    edits.sort_by_key(|(span, _)| std::cmp::Reverse((span.start, span.end)));
    edits.dedup();
    for (span, value) in edits {
        crate::core::cancel::text_read(out.len());
        out.replace_range(span, &value);
    }
    out
}

// ---------------------------------------------------------------------------
// WITH items
// ---------------------------------------------------------------------------

/// The statement `text` with another name for each of its `WITH` items that
/// would be read, where the call at byte `at` stands, in place of a table of
/// the same name that `body` reads; `None` when none would.
pub(crate) fn without_hiding(text: &Text<'_>, at: usize, body: &str) -> Option<String> {
    if text.ctes.is_empty() {
        return None;
    }
    let inside = Text::new(body);
    let at = text.token_at(at);
    let mut hiding: Vec<usize> = Vec::new();
    for item in inside.items().filter(|i| i.body_end == i.start + 1 && inside.cte_of(i).is_none()) {
        if let Source::Relation(name) = &item.source
            && let Some(cte) = cte_at(&text.ctes, name, at)
            && !hiding.contains(&cte)
        {
            hiding.push(cte);
        }
    }
    (!hiding.is_empty()).then(|| with_items_renamed(text, &hiding, &[body]))
}

/// `text` with new names for its `WITH` items `which`, that `others` do not
/// hold either. What reads one keeps the old name as its alias.
fn with_items_renamed(text: &Text<'_>, which: &[usize], others: &[&str]) -> String {
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    let mut names: Vec<(usize, String)> = Vec::new();
    for &cte in which {
        let taken: Vec<&str> = names.iter().map(|(_, n)| n.as_str()).chain([text.sql]).chain(others.iter().copied()).collect();
        let name = fresh(&text.ctes[cte].name, &taken);
        edits.push((text.spans[text.ctes[cte].name_at].clone(), name.clone()));
        names.push((cte, name));
    }
    for item in text.items() {
        let Some((_, name)) = text.cte_of(item).and_then(|c| names.iter().find(|(n, _)| *n == c)) else { continue };
        let span = text.spans[item.start].clone();
        let alias = if item.alias.is_some() { String::new() } else { format!(" AS {}", &text.sql[span.clone()]) };
        edits.push((span, format!("{name}{alias}")));
    }
    edited(text.sql, edits)
}

// ---------------------------------------------------------------------------
// CALL
// ---------------------------------------------------------------------------

/// The refusal of `arg`, an argument of a `CALL`, for a name of a column or a
/// relation outside a query of its own: it has none, and put into the
/// procedure's body it was the body's (`CALL p(id)` wrote every row).
pub(crate) fn names_outside(arg: &str) -> Option<Refusal> {
    let text = Text::new(arg);
    for at in 0..text.toks.len() {
        let Some(word) = text.key(at) else { continue };
        if text.after_dot(at) {
            continue;
        }
        if text.punct(at + 1, '.') {
            // A function by its schema, or a column by its relation.
            let mut end = at;
            while text.punct(end + 1, '.') && (text.key(end + 2).is_some() || text.punct(end + 2, '*')) {
                end += 2;
            }
            let relation = text.items().any(|i| (i.start..i.body_end).contains(&at) && matches!(i.source, Source::Relation(_)));
            let list = text.lists.iter().any(|l| l.contains(&at));
            // `x::public.mood`, `CAST(x AS public.mood)`, `COLLATE pg_catalog."C"`.
            let named_type = at > 0
                && (text.kw(at - 1, "AS") || text.kw(at - 1, "COLLATE") || (at > 1 && text.punct(at - 1, ':') && text.punct(at - 2, ':')));
            let operator = at > 1 && text.kw(at - 2, "OPERATOR");
            if text.punct(end + 1, '(') || relation || list || named_type || operator {
                continue;
            }
            if !text.scopes(at).iter().any(|(_, items)| items.iter().any(|i| i.label == word)) {
                return Some(("42P01", format!("missing FROM-clause entry for table \"{word}\"")));
            }
            continue;
        }
        if text.reads_a_value(at) && matches!(text.owner(&word, at, &|_: &str| None), Owner::Nobody) {
            return Some(("42703", format!("column \"{word}\" does not exist")));
        }
    }
    None
}

/// Whether `arg`, an argument of a `CALL`, holds a query. Its value is put in
/// the procedure's body and never its text, where the query would see the
/// rows the body reads and writes.
pub(crate) fn holds_a_query(arg: &str) -> bool {
    tokens_spanned(arg).0.iter().any(|t| any_kw(t, &["SELECT", "VALUES", "TABLE"]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tables(name: &str) -> Option<Vec<String>> {
        let columns: &[&str] = match name {
            "s" | "u" => &["id", "v"],
            "w" => &["w", "v"],
            "x" => &["id", "z"],
            _ => return None,
        };
        Some(columns.iter().map(|c| c.to_string()).collect())
    }

    /// `f(…)` in `sql` put beside `body`: its arguments, the body when it
    /// was changed, and whether it is LATERAL.
    fn put(sql: &str, body: &str) -> Result<(String, String, bool), Refused> {
        let text = Text::new(sql);
        let start = sql.find("f(").expect("a call");
        let end = crate::core::sql_scan::matching_close(sql, start + 1).expect("closed") + 1;
        placed(&text, &(start..end), body, &["k".to_string()], &tables)
            .map(|p| (p.args.join("; "), p.body.unwrap_or_default(), p.lateral))
    }

    #[test]
    fn a_name_in_a_query_is_its_own_before_the_rows_around_it() {
        // (The last `id` written.)
        let own = |sql: &str| Text::new(sql).is_own(sql.rfind("id").expect("a name"), &tables);
        assert_eq!(own("(SELECT 1 FROM s WHERE id = 1)"), Some(true));
        assert_eq!(own("(SELECT 1 FROM w WHERE w = id)"), Some(false));
        assert_eq!(own("(SELECT w FROM w id LIMIT 1)"), Some(true));
        assert_eq!(own("(SELECT 1 FROM w id WHERE id = 1)"), Some(false));
        assert_eq!(own("(SELECT 1 FROM (SELECT z FROM x) q WHERE z = id)"), Some(false));
        assert_eq!(own("(SELECT w AS id FROM w ORDER BY id)"), Some(true));
        assert_eq!(own("(SELECT sum(g) FROM generate_series(1, id) g)"), Some(false));
        assert_eq!(own("(SELECT 1 FROM nowhere WHERE id = 1)"), None);
        let by_none = |sql: &str| Text::new(sql).is_spelt_by_none(sql.find('"').expect("a quoted name"), &tables);
        assert!(by_none("(SELECT 1 FROM s WHERE id = \"ID\")"));
        assert!(!by_none("(SELECT 1 FROM s WHERE v = \"id\")"));
        assert!(!by_none("(SELECT 1 FROM nowhere WHERE v = \"ID\")"));
        assert_eq!(
            with_columns("WITH a AS (SELECT id, v AS b FROM s), c (d) AS (WITH e AS (SELECT 1) SELECT z FROM x)", &tables),
            [("a".to_string(), Some(vec!["id".to_string(), "b".to_string()])), ("c".to_string(), Some(vec!["d".to_string()]))]
        );
    }

    #[test]
    fn a_variable_and_a_column_of_one_name_are_told_apart() {
        let names = |list: &[(Range<usize>, String)]| list.iter().map(|(at, w)| format!("{w}@{}", at.start)).collect::<Vec<_>>().join(" ");
        for (sql, want) in [
            ("SELECT v FROM s WHERE id = 1", " / v@7 id@22 / "),
            ("SELECT s.v FROM s WHERE s.id = n", " /  / "),
            ("SELECT s.id FROM s ORDER BY id", "id@28 /  / "),
            ("SELECT * FROM s ORDER BY v", "v@25 /  / "),
            ("SELECT n FROM s ORDER BY n", " /  / "),
            ("UPDATE s SET v = n WHERE s.id = 1", "v@13 /  / "),
            ("SELECT s.id, s.v INTO n, v FROM s", " /  / "),
            ("UPDATE s SET id = 1, v = n WHERE s.id = 1", "id@13 v@21 /  / "),
            ("UPDATE s SET (id, v) = (1, n)", "id@14 v@18 /  / "),
            ("UPDATE s SET id = CASE WHEN n = 1 THEN 1 END, v = v", "id@13 v@46 / v@50 / "),
            ("INSERT INTO s VALUES (1, v) ON CONFLICT (s.id) DO UPDATE SET v = n", "v@61 /  / "),
            ("INSERT INTO s VALUES (1, n) ON CONFLICT (s.id) DO UPDATE SET v = id", "v@61 / id@65 / "),
            ("UPDATE s SET id = 1 WHERE n IN (1, v)", "id@13 / v@35 / "),
            (
                "MERGE INTO s USING x ON s.id = x.z WHEN MATCHED THEN UPDATE SET id = 1, v = 2 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (x.z, v)",
                "id@64 v@72 id@108 v@112 /  / ",
            ),
            ("INSERT INTO s (id, v) SELECT n, z FROM x", "id@15 v@19 /  / "),
            ("SELECT v FROM nosuch", " /  / v@7"),
            ("SELECT v + 1", " /  / "),
        ] {
            let found = beside_columns(sql, &|w| ["id", "v", "n"].contains(&w), &tables);
            let got = [&found.columns, &found.either, &found.unsure].map(|l| names(l)).join(" / ");
            assert_eq!(got, want, "{sql}");
        }
    }

    #[test]
    fn a_quoted_variable_is_told_from_a_column() {
        for (sql, want) in [
            ("\"N n\" + 1", "0"),
            ("SELECT \"N n\", \"v\" FROM s WHERE id = \"N n\"", "7 36"),
            ("SELECT s.v AS \"N n\" FROM s ORDER BY \"N n\"", ""),
            ("INSERT INTO s (\"v\") VALUES (\"N n\")", "28"),
            ("SELECT \"N n\" FROM nosuch", ""),
            ("\"R\".a + t.\"R\"", "0"),
            ("SELECT \"R\".id FROM s \"R\"", ""),
            ("DELETE FROM s WHERE CURRENT OF \"N n\"", "31"),
            ("'a'::\"N n\" || f(\"N n\" => 1)", ""),
            // A column of the name in another case is another.
            ("SELECT v FROM s WHERE id = \"ID\"", "27"),
            ("UPDATE s SET \"ID\" = 1", ""),
            ("SELECT \"ID\" FROM s, nosuch", ""),
            ("SELECT \"ID\" FROM (SELECT id AS \"ID\" FROM s) q", ""),
            ("SELECT a.v FROM s a JOIN s b ON a.id = b.id WHERE a.id = \"ID\"", "57"),
            ("SELECT v FROM s WHERE id = \"ID\" AND EXISTS (SELECT 1 FROM (SELECT 1 AS \"ID\") q)", "27"),
            ("SELECT key \"N n\", t.value \"N n\", JSON_OBJECT('a' VALUE \"N n\") FROM s", "55"),
        ] {
            let named = |w: &str, qualifies: bool| if qualifies { w == "R" } else { ["N n", "v", "ID"].contains(&w) };
            let free: Vec<String> = quoted_beside(sql, &named, &tables).free.iter().map(|(at, _)| at.start.to_string()).collect();
            assert_eq!(free.join(" "), want, "{sql}");
        }
    }

    #[test]
    fn a_column_is_told_from_a_parameter_of_its_name() {
        let apart = |body: &str| {
            parameters_apart(body, "f", &["id".to_string(), "k".to_string()], &tables, &tables).unwrap_or_else(|| body.to_string())
        };
        for (body, want) in [
            ("SELECT v FROM s WHERE id = k", "SELECT v FROM s WHERE \"id\" = k"),
            ("SELECT v FROM s WHERE s.id = f.id", "SELECT v FROM s WHERE s.id = $1"),
            ("SELECT id + 1", "SELECT id + 1"),
            ("SELECT id + (SELECT max(id) FROM s)", "SELECT id + (SELECT max(\"id\") FROM s)"),
            ("INSERT INTO s (id, v) VALUES (id, k)", "INSERT INTO s (\"id\", v) VALUES (id, k)"),
            ("INSERT INTO s VALUES (k, 1) ON CONFLICT (id) DO NOTHING", "INSERT INTO s VALUES (k, 1) ON CONFLICT (\"id\") DO NOTHING"),
            ("UPDATE s SET id = k WHERE v = f.id", "UPDATE s SET \"id\" = k WHERE v = $1"),
            ("UPDATE s SET v = 1, id = k WHERE v = f.id", "UPDATE s SET v = 1, \"id\" = k WHERE v = $1"),
            ("SELECT f.id FROM s f", "SELECT f.id FROM s f"),
            ("SELECT v FROM s WHERE id = \"id\" AND v = \"k\"", "SELECT v FROM s WHERE \"id\" = \"id\" AND v = $2"),
        ] {
            assert_eq!(apart(body), want);
        }
    }

    #[test]
    fn a_quoted_parameter_is_told_from_a_column() {
        let columns = |name: &str| match name {
            "g(" => Some(vec!["id".to_string()]),
            "h(" => Some(vec!["ID".to_string()]),
            "m" => Some(vec!["ID".to_string()]),
            _ => tables(name),
        };
        let names = ["ID".to_string(), "N_0x20_n".to_string(), "id".to_string()];
        for (body, want) in [
            ("SELECT v FROM s WHERE id = \"ID\"", "SELECT v FROM s WHERE \"id\" = $1"),
            ("SELECT \"ID\" + \"N_0x20_n\" + \"id\"", "SELECT $1 + $2 + $3"),
            ("DELETE FROM s WHERE s.id = \"ID\"", "DELETE FROM s WHERE s.id = $1"),
            ("UPDATE s SET v = \"ID\" WHERE s.id = f.\"ID\"", "UPDATE s SET v = $1 WHERE s.id = $1"),
            ("INSERT INTO m (\"ID\") VALUES (\"ID\")", "INSERT INTO m (\"ID\") VALUES ($1)"),
            ("INSERT INTO m SELECT \"ID\"", "INSERT INTO m SELECT $1"),
            // A column of the very name is the column's.
            ("SELECT 1 FROM m WHERE \"ID\" = 1", "SELECT 1 FROM m WHERE \"ID\" = 1"),
            // And an unquoted name beside it is the parameter's.
            ("SELECT 1 FROM m WHERE \"ID\" = id", "SELECT 1 FROM m WHERE \"ID\" = id"),
            ("SELECT 1 FROM g() WHERE g.id = \"ID\"", "SELECT 1 FROM g() WHERE g.id = $1"),
            ("SELECT 1 FROM h() WHERE \"ID\" = 1", "SELECT 1 FROM h() WHERE \"ID\" = 1"),
            ("SELECT 1 FROM g() \"ID\" WHERE \"ID\" = 1", "SELECT 1 FROM g() \"ID\" WHERE \"ID\" = 1"),
            ("WITH q AS (SELECT \"ID\") SELECT \"ID\" FROM q", "WITH q AS (SELECT $1 AS \"ID\") SELECT \"ID\" FROM q"),
            (
                "SELECT \"ID\" FROM JSON_TABLE('[]', '$[*]' COLUMNS (\"ID\" int)) j",
                "SELECT \"ID\" FROM JSON_TABLE('[]', '$[*]' COLUMNS (\"ID\" int)) j",
            ),
            ("CREATE TABLE z (\"ID\" int)", "CREATE TABLE z (\"ID\" int)"),
            ("CREATE TABLE z AS SELECT v FROM s WHERE s.id = \"ID\"", "CREATE TABLE z AS SELECT v FROM s WHERE s.id = $1"),
        ] {
            assert_eq!(parameters_apart(body, "f", &names, &columns, &columns).unwrap_or_else(|| body.to_string()), want);
        }
    }

    const READS_S: &str = "SELECT v FROM s WHERE id = k";

    fn args(sql: &str) -> String {
        put(sql, READS_S).unwrap_or_else(|e| panic!("{sql}: {e:?}")).0
    }

    fn body(sql: &str, body: &str) -> String {
        put(sql, body).unwrap_or_else(|e| panic!("{sql}: {e:?}")).1
    }

    #[test]
    fn a_body_reading_the_callers_table_gets_an_alias_for_it() {
        let changed = put("SELECT f(id) FROM s", READS_S).unwrap();
        assert_eq!(changed, ("\"s\".id".into(), "SELECT v FROM s AS s_1 WHERE id = k".into(), false));
        // Every way the name is used.
        assert_eq!(
            body(
                "SELECT f(s.id) FROM s",
                "SELECT s.v, \"s\".\"v\", public.s.v, 's.v', x.s, s.* FROM public.s JOIN x ON x.id = s.id WHERE s.id = $1"
            ),
            "SELECT s_1.v, s_1.\"v\", s_1.v, 's.v', x.s, s_1.* FROM public.s AS s_1 JOIN x ON x.id = s_1.id WHERE s_1.id = $1"
        );
        assert_eq!(body("SELECT f(x.id) FROM s x", "SELECT x.v FROM u x WHERE x.id = k"), "SELECT x_1.v FROM u x_1 WHERE x_1.id = k");
        assert_eq!(body("SELECT f(x.id) FROM s x", "SELECT x.v FROM u AS x WHERE x.id = k"), "SELECT x_1.v FROM u AS x_1 WHERE x_1.id = k");
        // At every depth.
        assert_eq!(
            body("SELECT f(u.id) FROM u", "SELECT max(v) FROM s WHERE id IN (SELECT id FROM u WHERE u.id <= k)"),
            "SELECT max(v) FROM s WHERE id IN (SELECT id FROM u AS u_1 WHERE u_1.id <= k)"
        );
        // A derived table, a WITH item and a function are relations too.
        assert_eq!(
            body("SELECT f(id) FROM s", "SELECT s.v FROM (SELECT id, v FROM u) s WHERE s.id = k"),
            "SELECT s_1.v FROM (SELECT id, v FROM u) s_1 WHERE s_1.id = k"
        );
        assert_eq!(
            body("SELECT f(id) FROM s", "WITH s AS (SELECT id, v FROM u) SELECT s.v FROM s WHERE s.id = k"),
            "WITH s AS (SELECT id, v FROM u) SELECT s_1.v FROM s AS s_1 WHERE s_1.id = k"
        );
        assert_eq!(
            body("SELECT f(id) FROM s", "SELECT count(*) FROM generate_series(1, 5) s WHERE s <= k"),
            "SELECT count(*) FROM generate_series(1, 5) s_1(\"s\") WHERE s_1.s <= k"
        );
        assert_eq!(
            body("SELECT f(id) FROM s", "SELECT v FROM s WHERE id = k FOR UPDATE OF s"),
            "SELECT v FROM s AS s_1 WHERE id = k FOR UPDATE OF s_1"
        );
        // The new name is in neither text.
        assert_eq!(
            body("SELECT f(id + (SELECT s_1.id FROM u s_1)) FROM s", "SELECT v AS s_2 FROM s WHERE id = k"),
            "SELECT v AS s_2 FROM s AS s_3 WHERE id = k"
        );
    }

    #[test]
    fn a_row_and_a_column_of_the_tables_name_are_told_apart() {
        assert_eq!(
            body("SELECT f(id) FROM s", "SELECT to_json(s) FROM s WHERE id = k"),
            "SELECT to_json(s_1) FROM s AS s_1 WHERE id = k"
        );
        assert_eq!(body("SELECT f(id) FROM s", "SELECT s FROM s WHERE id = k"), "SELECT s_1 AS \"s\" FROM s AS s_1 WHERE id = k");
        assert_eq!(body("SELECT f(w) FROM w", "SELECT v FROM w WHERE w = k"), "SELECT v FROM w AS w_1 WHERE w_1.w = k");
        // A parameter named like the table is the parameter.
        assert_eq!(
            body("SELECT f(k.id) FROM s k", "SELECT k.v FROM u k WHERE k.id = k"),
            "SELECT k_1.v FROM u k_1 WHERE k_1.id = k"
        );
        // Of a table whose columns are not known it cannot be said.
        assert_eq!(
            put("SELECT f(s.id) FROM s", "SELECT to_json(s) FROM far s WHERE id = k"),
            Err(Refused::Body("s".into()))
        );
    }

    #[test]
    fn a_body_that_shares_no_name_is_left_as_it_is() {
        for sql in ["SELECT f(id) FROM u", "SELECT f(1) FROM s", "SELECT f(x.id) FROM s x", "SELECT f($1)", "SELECT f('s.id') FROM s"] {
            assert_eq!(body(sql, READS_S), "", "{sql}");
        }
    }

    #[test]
    fn a_bare_column_is_that_of_the_nearest_query_that_has_it() {
        assert_eq!(args("SELECT f(id) FROM s a"), "\"a\".id");
        assert_eq!(args("SELECT f(z) FROM s JOIN x ON s.id = x.id"), "\"x\".z");
        assert_eq!(args("SELECT f(\"id\" + 1) FROM u"), "\"u\".\"id\" + 1");
        assert_eq!(args("SELECT id FROM s WHERE EXISTS (SELECT 1 FROM w WHERE f(id) = 1)"), "\"s\".id");
        assert_eq!(args("SELECT (SELECT f(v) FROM u) FROM s"), "\"u\".v");
        // Not of a table a sibling subquery reads.
        assert_eq!(args("SELECT f(id) FROM s WHERE v IN (SELECT id FROM u)"), "\"s\".id");
        assert_eq!(args("SELECT f(id) FROM x UNION SELECT id FROM u"), "\"x\".id");
        // The target of an INSERT is not in its query, that of a write is.
        assert_eq!(args("INSERT INTO s SELECT f(id) FROM u"), "\"u\".id");
        assert_eq!(args("INSERT INTO s (id, v) VALUES (1, 2) RETURNING f(id)"), "\"s\".id");
        assert_eq!(args("UPDATE s SET v = f(id)"), "\"s\".id");
        assert_eq!(args("UPDATE s a SET v = f(z) FROM x WHERE x.id = a.id"), "\"x\".z");
        assert_eq!(args("DELETE FROM s USING x WHERE x.id = s.id AND f(z) = 1"), "\"x\".z");
        assert_eq!(args("MERGE INTO s USING x ON s.id = x.id WHEN MATCHED THEN UPDATE SET v = f(z)"), "\"x\".z");
        // Derived tables and WITH items, by their text.
        assert_eq!(args("SELECT f(id2) FROM (SELECT id AS id2, id FROM s) a, x"), "\"a\".id2");
        assert_eq!(args("SELECT f(id) FROM (SELECT * FROM s) a JOIN w ON true"), "\"a\".id");
        assert_eq!(args("SELECT f(n) FROM (SELECT count(*) n, v FROM s GROUP BY v) a, x"), "\"a\".n");
        assert_eq!(args("SELECT f(n) FROM (VALUES (1, 2)) a(n, m), x"), "\"a\".n");
        assert_eq!(args("WITH c(n) AS (SELECT id FROM s) SELECT f(n) FROM c, x"), "\"c\".n");
        assert_eq!(args("WITH c AS (SELECT id AS n FROM s) SELECT f(n) FROM c, x"), "\"c\".n");
        assert_eq!(args("SELECT f(g) FROM generate_series(1, 3) g"), "\"g\".g");
        // A join sees what it joins, and no more.
        assert_eq!(args("SELECT 1 FROM u, s JOIN w ON f(id) = 1"), "\"s\".id");
        assert_eq!(args("SELECT f(id) FROM s JOIN u USING (id)"), "\"s\".id");
        assert_eq!(args("SELECT f(id) FROM s RIGHT JOIN u USING (id)"), "COALESCE(\"s\".id, \"u\".id)");
        assert_eq!(args("SELECT f(id) FROM s NATURAL JOIN u"), "\"s\".id");
    }

    #[test]
    fn an_arguments_own_query_keeps_its_names() {
        assert_eq!(args("SELECT f((SELECT max(v) FROM u WHERE u.id = 1)) FROM s"), "(SELECT max(v) FROM u WHERE u.id = 1)");
        assert_eq!(args("SELECT f((SELECT max(v) FROM u WHERE z = 1)) FROM x"), "(SELECT max(v) FROM u WHERE \"x\".z = 1)");
        // Read by the caller, not from the body's WITH item.
        assert_eq!(
            body("SELECT f((SELECT max(id) FROM u))", "WITH u AS (SELECT 1 AS id) SELECT u.id FROM u WHERE id = k"),
            "WITH u_1 AS (SELECT 1 AS id) SELECT u.id FROM u_1 AS u WHERE id = k"
        );
    }

    #[test]
    fn what_is_no_column_is_left_as_it_is() {
        for arg in [
            "CAST(id AS date)",
            "date '2020-01-01'",
            "extract(id FROM now())",
            "CASE WHEN true THEN NULL ELSE 1 END",
            "id('x')",
            "1::id",
            "make_interval(id => 3)",
            "'id'",
            "U&'id'",
        ] {
            let sql = format!("SELECT f({arg}) FROM s");
            assert_eq!(args(&sql), arg.replace("CAST(id", "CAST(\"s\".id"), "{arg}");
        }
    }

    #[test]
    fn what_cannot_be_told_is_refused_when_the_body_could_take_it() {
        let nobody = |in_query| Err(Refused::Nobody { column: "id".into(), in_query });
        assert_eq!(put("SELECT f(id)", READS_S), nobody(true));
        assert_eq!(put("CREATE TABLE t (id int, CHECK (f(id) > 0))", READS_S), nobody(false));
        assert_eq!(put("SELECT f(id) FROM s JOIN u ON s.id = u.id", READS_S), Err(Refused::Unsure));
        assert_eq!(put("SELECT f(id) FROM far a, away b", READS_S), Err(Refused::Unsure));
        // The body has no such column: the statement's own error.
        assert_eq!(args("SELECT f(nosuch) FROM s"), "nosuch");
        assert_eq!(args("SELECT f(q) FROM far a, away b"), "q");
        // One of the caller's that a body reading no table cannot take.
        assert_eq!(put("SELECT f(id) FROM s JOIN u ON s.id = u.id", "SELECT k * 2").unwrap().0, "id");
    }

    #[test]
    fn a_call_in_a_from_list_reads_the_items_before_it() {
        let (args, changed, lateral) = put("SELECT 1 FROM s, f(id) a", READS_S).unwrap();
        assert_eq!((args.as_str(), changed.as_str(), lateral), ("\"s\".id", "SELECT v FROM s AS s_1 WHERE id = k", true));
        assert!(put("SELECT 1 FROM s, LATERAL f(s.id) a, u", READS_S).unwrap().2);
        assert!(put("SELECT 1 FROM s JOIN f(s.id) a ON true", READS_S).unwrap().2);
        // Not those after it, and an outer query's need no LATERAL.
        assert_eq!(put("SELECT 1 FROM f(id) a, s", READS_S), Err(Refused::Nobody { column: "id".into(), in_query: true }));
        assert_eq!(put("SELECT (SELECT 1 FROM f(id) a) FROM u", READS_S).unwrap(), ("\"u\".id".into(), String::new(), false));
        assert!(!put("SELECT 1 FROM s, f(1) a", READS_S).unwrap().2);
    }

    #[test]
    fn a_name_of_a_query_further_out_is_not_bound_again() {
        assert_eq!(
            body("SELECT (SELECT f(w_1.w) FROM w w_1 WHERE w_1.w = w.w) FROM w", "SELECT v FROM w WHERE w = k"),
            "SELECT v FROM w AS w_2 WHERE w_2.w = k"
        );
    }

    #[test]
    fn a_with_item_does_not_stand_in_for_a_table_the_body_reads() {
        let hidden = |sql: &str| without_hiding(&Text::new(sql), sql.find("f(").unwrap(), READS_S);
        assert_eq!(
            hidden("WITH s AS (SELECT 2 AS id) SELECT s.id, f(id) FROM s").as_deref(),
            Some("WITH s_1 AS (SELECT 2 AS id) SELECT s.id, f(id) FROM s_1 AS s")
        );
        assert_eq!(hidden("WITH c AS (SELECT 2 AS id) SELECT f(id) FROM c"), None);
        // In its own body it is not there yet.
        assert_eq!(hidden("WITH s AS (SELECT f(1) AS id) SELECT id FROM s"), None);
    }

    #[test]
    fn a_procedures_argument_has_no_row() {
        let code = |arg: &str| names_outside(arg).map(|(code, _)| code);
        assert_eq!(code("id"), Some("42703"));
        assert_eq!(code("1 + \"id\""), Some("42703"));
        assert_eq!(code("s.id"), Some("42P01"));
        assert_eq!(code("(SELECT max(s.v) FROM s) + v"), Some("42703"));
        for arg in [
            "1", "'id'", "$1", "current_date", "now()", "public.f(1)", "'a'::public.mood", "CAST('a' AS mood)", "NULL", "ARRAY[1, 2]",
            "interval '1 day'", "(SELECT max(s.v) FROM s WHERE id > 1)", "-3", "E'x'",
        ] {
            assert_eq!(names_outside(arg), None, "{arg}");
        }
        assert!(holds_a_query("1 + (SELECT max(v) FROM s)") && holds_a_query("(VALUES (1))"));
        assert!(!holds_a_query("now()") && !holds_a_query("'(SELECT 1)'"));
    }

    #[test]
    fn a_key_that_is_an_output_column_stays_one() {
        // By its alias, with AS and without, and by what names an item.
        for item in ["v AS s", "v s", "v::int s", "CASE WHEN id > 1 THEN 0 ELSE x.s END", "(x.s)::character varying", "x.s COLLATE \"C\""] {
            assert_eq!(
                body("SELECT f(id) FROM s", &format!("SELECT {item} FROM u s WHERE s.id <= k ORDER BY s DESC LIMIT 1")),
                format!("SELECT {item} FROM u s_1 WHERE s_1.id <= k ORDER BY s DESC LIMIT 1"),
                "{item}"
            );
        }
        // Everywhere else the word is the table's column.
        assert_eq!(
            body("SELECT f(w) FROM w", "SELECT v w FROM w WHERE w >= k ORDER BY w LIMIT 1"),
            "SELECT v w FROM w AS w_1 WHERE w_1.w >= k ORDER BY w LIMIT 1"
        );
        assert_eq!(
            body("SELECT f(w) FROM w", "SELECT v AS w FROM w WHERE w >= k ORDER BY w + 1, (w), abs(w)"),
            "SELECT v AS w FROM w AS w_1 WHERE w_1.w >= k ORDER BY w_1.w + 1, (w), abs(w_1.w)"
        );
        assert_eq!(
            body("SELECT f(w) FROM w", "SELECT DISTINCT ON (w) v AS w FROM w ORDER BY w"),
            "SELECT DISTINCT ON (w) v AS w FROM w AS w_1 ORDER BY w"
        );
        // The same column under its own name.
        assert_eq!(body("SELECT f(w) FROM w", "SELECT w FROM w ORDER BY w"), "SELECT w_1.w FROM w AS w_1 ORDER BY w_1.w");
        assert_eq!(body("SELECT f(w) FROM w", "SELECT w + 1 FROM w ORDER BY w"), "SELECT w_1.w + 1 FROM w AS w_1 ORDER BY w_1.w");
        // GROUP BY takes the table's column first.
        assert_eq!(
            body("SELECT f(w) FROM w", "SELECT v AS w FROM w GROUP BY w, v"),
            "SELECT v AS w FROM w AS w_1 GROUP BY w_1.w, v"
        );
        assert_eq!(
            body("SELECT f(id) FROM s", "SELECT v % 2 AS s FROM u s GROUP BY ROLLUP (s)"),
            "SELECT v % 2 AS s FROM u s_1 GROUP BY ROLLUP (s)"
        );
        // What orders a set operation is its column.
        assert_eq!(
            body("SELECT f(w) FROM w", "SELECT w FROM w UNION SELECT v FROM u ORDER BY w"),
            "SELECT w_1.w FROM w AS w_1 UNION SELECT v FROM u ORDER BY w"
        );
        // In a query of the argument's own as well.
        assert_eq!(args("SELECT f((SELECT v z FROM u ORDER BY z LIMIT 1)) FROM x"), "(SELECT v z FROM u ORDER BY z LIMIT 1)");
    }

    #[test]
    fn an_aggregate_in_an_argument_is_over_the_callers_rows() {
        for arg in ["count(*)", "max(u.id)", "row_number() OVER (ORDER BY id)", "1 + sum(id) OVER w", "pg_catalog.count(*)"] {
            assert!(matches!(put(&format!("SELECT f({arg}) FROM u"), READS_S), Err(Refused::Folds(_))), "{arg}");
            // No query of its own: the expression is put in.
            assert_eq!(put(&format!("SELECT f({arg}) FROM u"), "SELECT k * 2").unwrap().0, arg);
        }
        assert!(matches!(put("SELECT f(count(*)) FROM u", "SELECT k WHERE k > 1"), Err(Refused::Folds(_))));
        // One of the argument's own query is that query's.
        assert_eq!(args("SELECT f((SELECT count(*) FROM u))"), "(SELECT count(*) FROM u)");
        assert_eq!(args("SELECT max(f(id)) FROM u"), "\"u\".id");
    }

    #[test]
    fn a_relation_hidden_by_a_nearer_one_cannot_be_named() {
        // `s` is u where the call stands.
        assert_eq!(put("SELECT (SELECT f(z) FROM u s LIMIT 1) FROM x s", READS_S), Err(Refused::Hidden("s".into())));
        // A body with no rows of its own takes it as it is.
        assert_eq!(put("SELECT (SELECT f(z) FROM u s LIMIT 1) FROM x s", "SELECT k * 2").unwrap().0, "z");
        assert_eq!(args("SELECT (SELECT f(z) FROM u a LIMIT 1) FROM x s"), "\"s\".z");
    }

    #[test]
    fn a_new_name_is_no_parameters() {
        let sql = "SELECT f(id) FROM s";
        let changed = |body: &str, parameter: &str| {
            placed(&Text::new(sql), &(7..12), body, &[parameter.to_string()], &tables).unwrap().body.unwrap()
        };
        assert_eq!(changed("SELECT v FROM s WHERE id = $1", "s_1"), "SELECT v FROM s AS s_2 WHERE id = $1");
        let sql = "SELECT f((SELECT max(id) FROM u))";
        let with = placed(
            &Text::new(sql),
            &(7..sql.len()),
            "WITH u AS (SELECT 1 AS id) SELECT id FROM u WHERE id = $1",
            &["u_1".to_string()],
            &tables,
        );
        assert_eq!(with.unwrap().body.unwrap(), "WITH u_2 AS (SELECT 1 AS id) SELECT id FROM u_2 AS u WHERE id = $1");
    }
}
