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
//!
//! Where the body reads with rights the caller has not, and where a body is
//! put into text that is another's, `bound` does it, which takes nothing for
//! told that it only supposes.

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
                // (Its rows go by its own name: `functions::marked_for`.)
                let name = super::functions::unmarked(&name).0.to_string();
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
        if of_cursor || qualifies && !text.sees_label(text.spans[at].start, &word) {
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

pub(crate) use bound::{relation_names, relabelled, views_of, Bound, Put, Scope};

/// Of a call whose body reads with other rights than the text around it.
mod bound {
    //! What the names in the arguments of a call mean where the call is written.
    //!
    //! A function's body is put into the statement that calls it
    //! (`rql::functions`), its arguments in the place of its parameters. There a
    //! name in an argument may be read as the body's: `k` given as `secret` was
    //! the column `secret` of the table the body reads. Where the body reads with
    //! rights the caller has not (a `SECURITY DEFINER` function's), a word that
    //! it could answer for is looked up in the queries around the call
    //! ([`Scope`]), and is written with the name of the relation it is of; one
    //! that is of none is refused. A relation of the body that goes by a name so
    //! written is given another ([`relabelled`]). All other arguments are put in
    //! as they are given.

    use std::collections::{HashMap, HashSet};
    use std::hash::{BuildHasher, Hasher};
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::core::rql::catalog_views;
    use crate::core::rql::functions::Refusal;
    use crate::core::rql::lock_set::{
        alias_at, begins_clause, column_key, cte_at, cte_items, declared_queries, is_any, is_declaration, name_at, opens_a_query, tokens_spanned,
        CteItem, Tok,
    };
    use crate::core::rql::views::quote_ident;

    /// The names of a relation's columns, lowercased and in order, and whether it
    /// may have others.
    #[derive(Clone, Default)]
    struct Outputs {
        /// "" for a column whose name is not known.
        names: Vec<String>,
        /// What those may be called.
        maybe: Vec<String>,
        more: bool,
    }

    impl Outputs {
        fn unknown() -> Outputs {
            Outputs { more: true, ..Outputs::default() }
        }

        fn of(names: Vec<String>) -> Outputs {
            Outputs { names, ..Outputs::default() }
        }

        /// One more column, called `name`.
        fn sure(&mut self, name: Option<String>) {
            self.more |= name.is_none();
            self.names.push(name.unwrap_or_default());
        }

        /// One more column, which may be called one of `names`.
        fn unsure(&mut self, names: impl IntoIterator<Item = String>) {
            self.names.push(String::new());
            self.maybe.extend(names);
        }

        /// The first columns called as an alias lists them: no longer by the
        /// names they had. (Past a `*` a column is further on than it is written,
        /// so one kept here is kept.)
        fn listed(&mut self, list: Vec<String>) {
            if list.is_empty() {
                return;
            }
            let given = list.len().min(self.names.len());
            self.names.splice(..given, list);
            if !self.names.iter().any(String::is_empty) {
                self.maybe.clear();
            }
        }

        fn has(&self, word: &str) -> bool {
            self.names.iter().any(|c| c == word)
        }

        fn may_have(&self, word: &str) -> bool {
            self.maybe.iter().any(|c| c == word)
        }

        fn len(&self) -> usize {
            self.names.len() + self.maybe.len()
        }
    }

    /// How many names of columns the relations of one text may have together. A
    /// `WITH` item of a thousand columns read a thousand times has as many, in a
    /// text of a few kilobytes.
    const MOST_NAMES: usize = 1_000_000;

    /// A relation of a query: an item of its `FROM` list, or what it writes.
    struct Item {
        /// The name its columns go by; "" for none.
        label: String,
        outputs: Outputs,
        /// Not even the query it is made by tells all of its columns.
        opaque: bool,
        /// The tokens it is written with, without its alias.
        span: Range<usize>,
        alias: Option<usize>,
        /// The function it is a call of.
        function: Option<String>,
        /// The tokens that may name its columns.
        visible: Range<usize>,
        /// It may read the items before it: `LATERAL`, or a function.
        lateral: bool,
    }

    /// A text's tokens, each with the parenthesis or bracket that closes it.
    struct Text<'a> {
        sql: &'a str,
        toks: Vec<Tok<'a>>,
        spans: Vec<Range<usize>>,
        /// Of an opening one, where it closes.
        close: Vec<usize>,
        /// The one each token is in, plus one; 0 for none.
        within: Vec<usize>,
        ctes: Vec<CteItem>,
        /// The names of columns read of its relations so far ([`MOST_NAMES`]).
        named: AtomicUsize,
    }

    /// A text with the relations of each of its queries.
    pub(crate) struct Scope<'a> {
        text: Text<'a>,
        items: Vec<Item>,
        /// Tokens that name a relation, an alias or a list of columns: no value.
        names: Vec<bool>,
        /// The items that have a column of a name, and those that may, in order.
        has: HashMap<String, (Vec<usize>, Vec<usize>)>,
    }

    /// How a word is read.
    enum Read {
        /// A column of this item; `false` when the item only may have it.
        Of(usize, bool),
        /// More than one relation has it.
        Several,
        /// None is known to have it, and more than one may.
        Unknown,
        None,
    }

    /// What the text is that [`Scope::bind`] puts beside another.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Put {
        /// The arguments of a call, into the function's body.
        Arguments,
        /// What an argument brings in by name, into it as well: put in as it is
        /// kept, and not as it is written there.
        Brought,
        /// A function's body, into the statement that calls it.
        Body,
    }

    /// The arguments of a call as the body takes them.
    #[derive(Default)]
    pub(crate) struct Bound {
        pub args: Vec<String>,
        /// The caller's relations they read, by the names those go by.
        pub taken: Vec<Taken>,
        /// They read a relation of the `FROM` list the call is an item of.
        pub lateral: bool,
    }

    /// A name the arguments of a call read one of the caller's relations by.
    #[derive(Clone)]
    pub(crate) struct Taken {
        pub label: String,
        /// The body may have a column of that name.
        pub column: bool,
    }

    /// Set-returning functions of one column, which goes by the item's alias.
    const ONE_COLUMN: &[&str] = &[
        "generate_series", "unnest", "regexp_split_to_table", "string_to_table", "generate_subscripts", "json_object_keys",
        "jsonb_object_keys", "regexp_matches", "jsonb_path_query",
    ];

    /// Those whose columns' names are known.
    const NAMED_COLUMNS: &[&str] = &[
        "json_array_elements", "jsonb_array_elements", "json_array_elements_text", "jsonb_array_elements_text", "json_each",
        "jsonb_each", "json_each_text", "jsonb_each_text",
    ];

    /// Columns of every table that its declaration does not name.
    const SYSTEM: &[&str] = &["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid", "oid"];

    /// PostgreSQL's reserved words: no column's name, but one all the same to the
    /// readers of a body, where a value is due (`f(order)`).
    const RESERVED: &[&str] = &[
        "ALL", "ANALYSE", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "AUTHORIZATION", "BETWEEN", "BINARY",
        "BOTH", "CASE", "CAST", "CHECK", "COLLATE", "COLLATION", "COLUMN", "CONCURRENTLY", "CONSTRAINT", "CREATE", "CROSS",
        "DEFERRABLE", "DESC", "DISTINCT", "DO", "ELSE", "END", "EXCEPT", "FETCH", "FOR", "FOREIGN", "FREEZE", "FROM", "FULL",
        "GRANT", "GROUP", "HAVING", "ILIKE", "IN", "INITIALLY", "INNER", "INTERSECT", "INTO", "IS", "ISNULL", "JOIN",
        "LATERAL", "LEADING", "LEFT", "LIKE", "LIMIT", "NATURAL", "NOT", "NOTNULL", "OFFSET", "ON", "ONLY", "OR", "ORDER",
        "OUTER", "OVERLAPS", "PLACING", "PRIMARY", "REFERENCES", "RETURNING", "RIGHT", "SELECT", "SIMILAR", "SOME",
        "SYMMETRIC", "TABLE", "TABLESAMPLE", "THEN", "TO", "TRAILING", "UNION", "UNIQUE", "USING", "VARIADIC", "VERBOSE",
        "WHEN", "WHERE", "WINDOW", "WITH",
    ];

    /// Those that begin a value, or a query.
    const PREFIX: &[&str] = &[
        "ALL", "ANY", "ARRAY", "ASYMMETRIC", "BOTH", "CASE", "CAST", "DISTINCT", "LATERAL", "LEADING", "NOT", "ONLY", "SELECT", "SOME",
        "SYMMETRIC", "TABLE", "TRAILING", "VARIADIC", "WHERE", "WITH",
    ];

    /// Reserved words that are values themselves.
    const VALUES: &[&str] = &[
        "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
        "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "SESSION_USER", "SYSTEM_USER", "USER",
    ];

    /// The words a value is due after.
    const BEFORE_A_VALUE: &[&str] = &[
        "ALL", "AND", "ASYMMETRIC", "BETWEEN", "BOTH", "BY", "CASE", "DISTINCT", "ELSE", "ESCAPE", "FOR", "FROM", "HAVING", "ILIKE",
        "IN", "LEADING", "LIKE", "LIMIT", "NOT", "OFFSET", "ON", "OR", "OVERLAPS", "PLACING", "SELECT", "SYMMETRIC", "THEN",
        "TO", "TRAILING", "VARIADIC", "WHEN", "WHERE", "ZONE",
    ];

    /// Operators spelled as a word that is no reserved one.
    const INFIX: &[&str] = &["DIV", "MOD", "XOR", "REGEXP", "RLIKE"];

    const UNITS: &[&str] = &["YEAR", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND"];

    impl<'a> Text<'a> {
        fn new(sql: &'a str) -> Text<'a> {
            let (toks, spans) = tokens_spanned(sql);
            let mut close = vec![toks.len(); toks.len()];
            let mut within = vec![0; toks.len()];
            let mut open: Vec<usize> = Vec::new();
            for (i, t) in toks.iter().enumerate() {
                if matches!(t, Tok::Punct(')' | ']'))
                    && let Some(at) = open.pop()
                {
                    close[at] = i;
                }
                within[i] = open.last().map_or(0, |at| at + 1);
                if matches!(t, Tok::Punct('(' | '[')) {
                    open.push(i);
                }
            }
            let ctes = cte_items(&toks);
            Text { sql, toks, spans, close, within, ctes, named: AtomicUsize::new(0) }
        }

        /// Counts `n` more names of columns, before they are kept: whether there
        /// may be as many.
        fn may_name(&self, n: usize) -> bool {
            self.named.fetch_add(n, Ordering::Relaxed).saturating_add(n) <= MOST_NAMES
        }

        /// Whether it was too much to read ([`Text::may_name`]).
        fn is_overfull(&self) -> bool {
            self.named.load(Ordering::Relaxed) > MOST_NAMES
        }

        /// Where the query of a `WITH` item opens, and the list of its columns.
        fn opens_item(&self, item: &CteItem) -> (Option<usize>, Option<usize>) {
            let mut at = item.name_at + 1;
            let mut list = None;
            if self.punct(at, '(') {
                list = Some(at);
                at = self.past(at);
            }
            while self.any(at, &["AS", "NOT", "MATERIALIZED"]) {
                at += 1;
            }
            (self.punct(at, '(').then_some(at), list)
        }

        /// Whether a name with a dot begins at `i` (and not `SELECT .5`).
        fn dotted(&self, i: usize) -> bool {
            self.punct(i + 1, '.') && matches!(self.toks.get(i + 2), Some(Tok::Word { .. }))
        }

        /// Whether the word at `i`, in the text or the parentheses that begin at
        /// `lo`, may begin a write: only the text itself, in parentheses or a
        /// COPY's too, and a `WITH` item are one. Anywhere else it is a name
        /// (`trim(BOTH delete.x FROM a)`).
        fn may_write(&self, i: usize, lo: usize) -> bool {
            if self.dotted(i) || self.punct(i + 1, '(') {
                return false;
            }
            lo == 0
                || (lo == 1 && self.close[0] + 1 == self.toks.len())
                || (lo == 2 && self.any(0, &["COPY"]))
                || (self.before(lo, 2, &["AS", "MATERIALIZED"]) && self.ctes.iter().any(|item| self.opens_item(item).0 == Some(lo - 1)))
        }

        fn punct(&self, i: usize, c: char) -> bool {
            self.toks.get(i) == Some(&Tok::Punct(c))
        }

        fn any(&self, i: usize, words: &[&str]) -> bool {
            is_any(&self.toks, i, words)
        }

        /// [`Text::any`] of the token `back` before `i`.
        fn before(&self, i: usize, back: usize, words: &[&str]) -> bool {
            i.checked_sub(back).is_some_and(|at| self.any(at, words))
        }

        fn after_dot(&self, i: usize) -> bool {
            i > 0 && self.punct(i - 1, '.')
        }

        /// Whether a string stands at `i`.
        fn string(&self, i: usize) -> bool {
            self.toks.get(i) == Some(&Tok::Other)
                && self.spans.get(i).is_some_and(|s| !self.sql[s.clone()].starts_with(|c: char| c.is_ascii_digit() || c == '$') || self.sql[s.clone()].starts_with("$$"))
        }

        /// The word at `i`, lowercased.
        fn word(&self, i: usize) -> Option<String> {
            match self.toks.get(i)? {
                Tok::Word { text, quoted } => Some(column_key(text, *quoted).to_lowercase()),
                _ => None,
            }
        }

        /// Past what is opened at `i`, or past the token itself.
        fn past(&self, i: usize) -> usize {
            match self.toks.get(i) {
                Some(Tok::Punct('(' | '[')) => self.close[i].saturating_add(1).min(self.toks.len()).max(i + 1),
                _ => i + 1,
            }
        }

        /// The names in the list of columns that opens at `open`, without their
        /// types.
        fn listed(&self, open: usize) -> Vec<String> {
            let end = self.close[open].min(self.toks.len());
            let mut out = Vec::new();
            let mut at = open + 1;
            while at < end {
                out.extend(self.word(at));
                while at < end && !self.punct(at, ',') {
                    at = self.past(at);
                }
                at += 1;
            }
            out
        }

        /// Where the parenthesis or bracket that closes at `end` opens.
        fn opener(&self, end: usize) -> Option<usize> {
            // (`within` of a closing one is that of what it closes.)
            self.within.get(end)?;
            let from = self.within[end];
            (from..end).rev().find(|&i| self.close[i] == end)
        }

        /// Whether the `FROM` at `i` is one of `IS [NOT] DISTINCT FROM`, or a label.
        fn no_list(&self, i: usize) -> bool {
            self.after_dot(i) || self.before(i, 1, &["AS"]) || (self.before(i, 1, &["DISTINCT"]) && self.before(i, 2, &["IS", "NOT"]))
        }

        /// The names a query written from `from` to `to` gives its columns;
        /// `star` are those of the `*` at a token, or of the relation that goes by
        /// a label before it.
        fn outputs(&self, mut from: usize, mut to: usize, star: &dyn Fn(usize, Option<&str>) -> Outputs) -> Outputs {
            // `((SELECT …))`.
            while self.punct(from, '(') && self.close[from] < to {
                to = self.close[from];
                from += 1;
            }
            let mut at = from;
            // What a write gives is what it returns.
            let mut writes = false;
            while at < to && !(self.any(at, &["RETURNING"]) || (!writes && self.any(at, &["SELECT", "VALUES"]))) {
                writes |= self.any(at, &["INSERT", "UPDATE", "DELETE", "MERGE"]);
                at = self.past(at);
            }
            if at >= to {
                return Outputs::unknown();
            }
            if self.any(at, &["VALUES"]) {
                let end = self.past(at + 1);
                let mut n = 1;
                let mut i = at + 2;
                while i + 1 < end {
                    n += usize::from(self.punct(i, ','));
                    i = self.past(i);
                }
                return Outputs::of((1..=n).map(|n| format!("column{n}")).collect());
            }
            let mut out = Outputs::default();
            let mut start = at + 1;
            let mut i = start;
            loop {
                let ends = i >= to
                    || (self.any(i, &["FROM"]) && self.opens_list(i, from))
                    || (self.any(i, &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "FETCH", "FOR"])
                        && begins_clause(&self.toks, i));
                if ends || self.punct(i, ',') {
                    self.output(start, i.min(to), &mut out, star);
                    start = i + 1;
                }
                if ends {
                    return out;
                }
                i = self.past(i);
            }
        }

        /// Adds the column the select-list item from `from` to `to` makes, by its
        /// name where that is certain.
        fn output(&self, mut from: usize, to: usize, out: &mut Outputs, star: &dyn Fn(usize, Option<&str>) -> Outputs) {
            if self.any(from, &["DISTINCT", "ALL"]) {
                from += 1;
                if self.any(from, &["ON"]) && self.punct(from + 1, '(') {
                    from = self.past(from + 1);
                }
            }
            if to <= from {
                return;
            }
            let last = to - 1;
            if self.punct(last, '*') {
                // `*`, `t.*`; of anything else (`(f(1)).*`) nothing is known.
                let label = if last > from + 1 && self.punct(last - 1, '.') { self.word(last - 2) } else { None };
                let all = match last == from || label.is_some() {
                    true => star(last, label.as_deref()),
                    false => Outputs::unknown(),
                };
                out.names.extend(all.names);
                out.maybe.extend(all.maybe);
                out.more |= all.more;
                return;
            }
            if last > from && self.any(last - 1, &["AS"]) {
                return out.sure(self.word(last));
            }
            // The column or the function it begins with, and where that ends.
            let mut end = from;
            if self.word(from).is_some() {
                end += 1;
                while self.punct(end, '.') && self.word(end + 1).is_some() {
                    end += 2;
                }
            }
            let cast = self.any(from, &["CAST"]);
            let head = if end > from && !cast { self.word(end - 1) } else { None };
            let written = end;
            if end > from && self.punct(end, '(') {
                end = self.past(end);
            }
            if head.is_some() {
                // `t.a`, `f(a)`, and a cast of one to a type of one word, which
                // goes by the same name.
                let to_type = self.punct(end, ':') && self.punct(end + 1, ':') && self.word(end + 2).is_some();
                if end == to || (to_type && end + 3 == to) {
                    return out.sure(head);
                }
            }
            // A label without `AS`, unless the word may be of the item itself: a
            // type's, an operator's.
            let label = if last > from { self.word(last) } else { None };
            if label.is_some() && !self.any(last, RESERVED) {
                let certain = match &self.toks[last - 1] {
                    Tok::Punct(')') => !self.opener(last - 1).is_some_and(|at| self.before(at, 1, &["OPERATOR"])),
                    Tok::Punct(c) => *c == ']',
                    Tok::Other => !self.any(last, UNITS),
                    Tok::Word { .. } => written == last && !self.any(last - 1, RESERVED),
                };
                if certain {
                    return out.sure(label);
                }
            }
            let closes = self.punct(last, ')');
            let of_call = if closes { self.opener(last).filter(|&at| at > from).and_then(|at| self.word(at - 1)) } else { None };
            // (`CAST(a AS text)`, `(a)`.)
            out.more |= closes && head.is_none() && (cast || of_call.is_none());
            out.unsure([label, head, of_call].into_iter().flatten());
        }

        /// Whether a value is due at `i`, the first token of its text being
        /// `first`.
        fn value_due(&self, i: usize, first: usize) -> bool {
            i == first
                || match &self.toks[i - 1] {
                    // `OPERATOR(=) a`, `DISTINCT ON (b) a`.
                    Tok::Punct(')') => self
                        .opener(i - 1)
                        .is_some_and(|at| self.before(at, 1, &["OPERATOR"]) || (self.before(at, 1, &["ON"]) && self.before(at, 2, &["DISTINCT"]))),
                    Tok::Punct(']' | '.') => false,
                    Tok::Punct(_) => true,
                    Tok::Word { .. } => (self.any(i - 1, BEFORE_A_VALUE) && !self.after_dot(i - 1)) || self.infix(i - 1, first),
                    Tok::Other => false,
                }
        }

        /// Whether the word at `i` is an operator: it stands after a value.
        fn infix(&self, i: usize, first: usize) -> bool {
            self.any(i, INFIX)
                && i > first
                && match &self.toks[i - 1] {
                    Tok::Punct(c) => matches!(c, ')' | ']'),
                    Tok::Word { .. } => !self.any(i - 1, BEFORE_A_VALUE) || self.after_dot(i - 1),
                    Tok::Other => true,
                }
        }

        /// Whether the `FROM` at `i`, in what begins at `first`, opens a relation
        /// list. Before a parenthesis, where a value is due, it is the name of a
        /// function (`'a' || from(b)`): any word may be one here.
        fn opens_list(&self, i: usize, first: usize) -> bool {
            if self.no_list(i) || !self.punct(i + 1, '(') {
                return !self.no_list(i);
            }
            // The `*` of a select list, and not a product.
            let star = i > first + 1
                && self.punct(i - 1, '*')
                && (matches!(self.toks[i - 2], Tok::Punct(',' | '.'))
                    || self.any(i - 2, &["SELECT", "DISTINCT", "ALL", "RETURNING"])
                    || self.before(i, 3, &["TOP"])
                    || self.opener(i - 2).is_some_and(|at| self.before(at, 1, &["ON"])));
            star || !(self.value_due(i, first) || self.before(i, 1, &["RETURNING"]))
        }

        /// Whether the word at `i` comes right after the item of a relation list
        /// that ends at `end`, or after the alias of a join in parentheses.
        fn follows_item(&self, i: usize, end: Option<usize>) -> bool {
            end.is_some_and(|end| i == end || (end > 0 && self.punct(end - 1, ')') && alias_at(&self.toks, end).is_some_and(|at| at + 1 == i)))
        }

        /// Whether the `JOIN` at `i` brings the next relation of the list whose
        /// last item ends at `end`, and is not a function's name (`ON join(a)`).
        fn joins(&self, i: usize, first: usize, end: Option<usize>) -> bool {
            self.follows_item(i, end) || !self.value_due(i, first)
        }

        /// Whether the `UPDATE` at `i`, in what ends at `hi`, writes the relation
        /// after it, and is not a function's name (`update(a)`).
        fn updates(&self, i: usize, hi: usize) -> bool {
            let named = matches!(self.toks.get(i + 1), Some(Tok::Word { .. })) && !(self.any(i + 1, &["ONLY"]) && self.punct(i + 2, '('));
            named && (i + 2..hi).any(|at| self.within[at] == self.within[i] && self.any(at, &["SET"]))
        }
    }

    struct Reader<'t, 'a> {
        text: &'t Text<'a>,
        /// The columns of the table or view of a name.
        columns: &'t dyn Fn(&str) -> Option<Vec<String>>,
        items: Vec<Item>,
        names: Vec<bool>,
    }

    impl Reader<'_, '_> {
        fn mark(&mut self, range: Range<usize>) {
            let end = range.end.min(self.names.len());
            self.names[range.start.min(end)..end].fill(true);
        }

        /// What a `*` at the token `at`, of a query already read, stands for.
        /// Said to be short where it is of several relations: a join may make
        /// one column of two.
        fn star(&self, at: usize, label: Option<&str>) -> Outputs {
            let of: Vec<&Item> = self
                .items
                .iter()
                .filter(|item| item.visible.contains(&at) && label.is_none_or(|label| item.label.eq_ignore_ascii_case(label)))
                .collect();
            if !self.text.may_name(of.iter().map(|item| item.outputs.len()).sum()) {
                return Outputs::unknown();
            }
            let mut out = Outputs { more: of.len() != 1, ..Outputs::default() };
            for item in of {
                out.names.extend(item.outputs.names.iter().cloned());
                out.maybe.extend(item.outputs.maybe.iter().cloned());
                out.more |= item.outputs.more || item.opaque;
            }
            out
        }

        /// Reads the queries written from `lo` to `hi`, the text or what a
        /// parenthesis holds.
        fn query(&mut self, lo: usize, hi: usize) {
            crate::core::stack_limit::must();
            let text = self.text;
            // The items of the branch being read, and those of all of them.
            let (mut own, mut all): (Vec<usize>, Vec<usize>) = (Vec::new(), Vec::new());
            let mut branch = lo;
            let (mut begun, mut list, mut writes) = (false, false, false);
            let mut target: Option<usize> = None;
            // Where the last item read ends.
            let mut end: Option<usize> = None;
            let mut i = lo;
            while i < hi {
                match &text.toks[i] {
                    Tok::Punct('(') => {
                        self.query(i + 1, text.close[i].min(hi));
                        i = text.past(i);
                        continue;
                    }
                    Tok::Punct(',') if list => {
                        i = self.item(i + 1, hi, &mut own);
                        end = Some(i);
                        continue;
                    }
                    Tok::Word { quoted: false, .. } if !text.after_dot(i) => {
                        if text.any(i, &["UNION", "INTERSECT", "EXCEPT"]) && begins_clause(&text.toks, i) {
                            for &n in &own {
                                self.items[n].visible = branch..i;
                            }
                            all.append(&mut own);
                            (branch, begun, list) = (i, false, false);
                        } else if text.any(i, &["SELECT"]) && !text.dotted(i) {
                            // (What its `WITH` holds does not read its items.)
                            if !text.before(i, 1, &["AS"]) {
                                branch = i;
                            }
                            (begun, list) = (true, false);
                        } else if text.any(i, &["DELETE", "MERGE"]) && !begun && text.may_write(i, lo) {
                            (branch, begun, writes) = (i, true, true);
                        } else if text.any(i, &["TABLE"]) && !begun && (i == lo || text.before(i, 1, &["UNION", "INTERSECT", "EXCEPT", "ALL"])) {
                            if let Some((_, start, next, _)) = name_at(&text.toks, i + 1) {
                                self.mark(start..next);
                            }
                        } else if text.any(i, &["UPDATE"])
                            && !begun
                            && !text.before(i, 1, &["FOR", "KEY", "DO", "ON", "OF"])
                            && text.may_write(i, lo)
                            && text.updates(i, hi)
                        {
                            (branch, begun) = (i, true);
                            i = self.item(i + 1, hi, &mut own);
                            continue;
                        } else if text.any(i, &["INTO"])
                            && text.before(i, 1, &["INSERT", "MERGE"])
                            && text.may_write(i - 1, lo)
                            && matches!(text.toks.get(i + 1), Some(Tok::Word { .. }))
                        {
                            begun = true;
                            let inserts = text.before(i, 1, &["INSERT"]);
                            if inserts {
                                let mut into = Vec::new();
                                i = self.target(i + 1, hi, &mut into);
                                target = into.first().copied();
                                // Its columns, not a query in parentheses.
                                if text.punct(i, '(') && !opens_a_query(text.toks.get(i + 1)) && !text.punct(i + 1, '(') {
                                    self.mark(i..text.past(i));
                                    i = text.past(i);
                                }
                            } else {
                                i = self.item(i + 1, hi, &mut own);
                                end = Some(i);
                            }
                            continue;
                        } else if text.any(i, &["FROM"]) && begun && text.opens_list(i, lo) {
                            list = true;
                            i = self.item(i + 1, hi, &mut own);
                            end = Some(i);
                            continue;
                        } else if text.any(i, &["USING"]) {
                            // (Neither is the call of a function of that name.)
                            let follows = text.follows_item(i, end);
                            if writes && begun && (follows || !text.punct(i + 1, '(') || opens_a_query(text.toks.get(i + 2))) {
                                (list, writes) = (true, false);
                                i = self.item(i + 1, hi, &mut own);
                                end = Some(i);
                                continue;
                            }
                            if list && follows && text.punct(i + 1, '(') {
                                // A join's columns.
                                self.mark(i + 1..text.past(i + 1));
                                i = text.past(i + 1);
                                continue;
                            }
                        } else if text.any(i, &["JOIN"]) && list && text.joins(i, lo, end) {
                            i = self.item(i + 1, hi, &mut own);
                            end = Some(i);
                            continue;
                        } else if text.any(
                            i,
                            &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "WINDOW", "FETCH", "FOR", "RETURNING", "SET"],
                        ) && begins_clause(&text.toks, i)
                        {
                            list = false;
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            for &n in &own {
                self.items[n].visible = branch..hi;
            }
            // What an INSERT writes is read by its last clauses alone, and those
            // do not read what its query does.
            if let Some(target) = target {
                let first = self.items[target].span.end;
                let mut at = first;
                while at < hi && !text.any(at, &["CONFLICT", "RETURNING"]) {
                    at = text.past(at);
                }
                let at = at.min(hi);
                for &n in all.iter().chain(&own) {
                    let end = self.items[n].visible.end.min(at);
                    self.items[n].visible.end = end.max(self.items[n].visible.start);
                }
                self.items[target].visible = at..hi;
                let it = &self.items[target];
                let excluded = Item {
                    label: "excluded".to_string(),
                    outputs: Outputs::default(),
                    opaque: false,
                    span: it.span.clone(),
                    alias: None,
                    function: None,
                    visible: at..hi,
                    lateral: false,
                };
                self.items.push(excluded);
            }
        }

        /// Reads the item of a relation list at `i`, into `own`, and answers
        /// where it ends, past its alias.
        fn item(&mut self, mut i: usize, hi: usize, own: &mut Vec<usize>) -> usize {
            crate::core::stack_limit::must();
            let text = self.text;
            let mut lateral = false;
            while text.any(i, &["ONLY", "LATERAL"]) && matches!(text.toks.get(i + 1), Some(Tok::Word { .. } | Tok::Punct('('))) {
                lateral |= text.any(i, &["LATERAL"]);
                i += 1;
            }
            if i >= hi {
                return hi;
            }
            if text.punct(i, '(') {
                let close = text.close[i].min(hi);
                let mut inner = i + 1;
                while text.punct(inner, '(') {
                    inner += 1;
                }
                let alias = alias_at(&text.toks, close + 1).filter(|&at| at < hi);
                if opens_a_query(text.toks.get(inner)) && (inner == i + 1 || alias.is_some()) {
                    self.query(i + 1, close);
                    let outputs = text.outputs(i + 1, close, &|at, label| self.star(at, label));
                    let n = self.items.len();
                    let past = self.add(String::new(), outputs, false, i..close + 1, alias, None, hi, own);
                    self.items[n].lateral = lateral;
                    return past;
                }
                // A join in parentheses: its items are this list's.
                let mut at = self.item(i + 1, close, own);
                let mut end = Some(at);
                while at < close {
                    if text.punct(at, ',') || (text.any(at, &["JOIN"]) && text.joins(at, i + 1, end)) {
                        at = self.item(at + 1, close, own).max(at + 1);
                        end = Some(at);
                    } else if text.any(at, &["USING"]) && text.punct(at + 1, '(') && text.follows_item(at, end) {
                        self.mark(at + 1..text.past(at + 1));
                        at = text.past(at + 1);
                    } else {
                        if text.punct(at, '(') {
                            self.query(at + 1, text.close[at].min(close));
                        }
                        at = text.past(at);
                    }
                }
                return close + 1;
            }
            let Some((name, start, next, _)) = name_at(&text.toks, i).filter(|(_, _, next, _)| *next <= hi) else {
                // Written as no name is: what it is cannot be told.
                return self.add(String::new(), Outputs::unknown(), true, i..i + 1, None, None, hi, own);
            };
            self.mark(start..next);
            let name_lower = name.to_lowercase();
            if text.punct(next, '(') {
                let close = text.close[next].min(hi);
                self.query(next + 1, close);
                let mut after = close + 1;
                if text.any(after, &["WITH"]) && text.any(after + 1, &["ORDINALITY"]) {
                    self.mark(after..after + 2);
                    after += 2;
                }
                let alias = alias_at(&text.toks, after).filter(|&at| at < hi);
                let known = ONE_COLUMN.contains(&name_lower.as_str()) || NAMED_COLUMNS.contains(&name_lower.as_str());
                // The name it goes by has no mark of whose function it is.
                let label = crate::core::rql::functions::unmarked(&name_lower).0.to_string();
                // The one column goes by the item's name.
                let called = alias.and_then(|at| text.word(at)).unwrap_or_else(|| label.clone());
                let mut outputs = match name_lower.as_str() {
                    f if ONE_COLUMN.contains(&f) => Outputs::of(vec![called]),
                    "json_each" | "jsonb_each" | "json_each_text" | "jsonb_each_text" => Outputs::of(vec!["key".to_string(), "value".to_string()]),
                    f if NAMED_COLUMNS.contains(&f) => Outputs::of(vec!["value".to_string()]),
                    _ => Outputs { maybe: vec![called], ..Outputs::unknown() },
                };
                if after > close + 1 {
                    outputs.names.push("ordinality".to_string());
                }
                return self.add(label, outputs, !known, start..after, alias, Some(name_lower), hi, own);
            }
            let alias = alias_at(&text.toks, next).filter(|&at| at < hi);
            let (outputs, opaque) = self.relation(&name, start, next);
            self.add(name, outputs, opaque, start..next, alias, None, hi, own)
        }

        /// Reads the table an `INSERT` writes, at `i`, as [`Reader::item`] does:
        /// a parenthesis after it or its alias holds its columns or a query.
        fn target(&mut self, i: usize, hi: usize, own: &mut Vec<usize>) -> usize {
            let text = self.text;
            let Some((name, start, next, _)) = name_at(&text.toks, i).filter(|(_, _, next, _)| *next <= hi) else { return i };
            self.mark(start..next);
            let alias = alias_at(&text.toks, next).filter(|&at| at < hi);
            let (outputs, opaque) = self.relation(&name, start, next);
            let mut label = name;
            if let Some(at) = alias {
                self.mark(at..at + 1);
                label = text.word(at).unwrap_or(label);
            }
            own.push(self.items.len());
            self.items.push(Item { label, outputs, opaque, span: start..next, alias, function: None, visible: 0..0, lateral: false });
            alias.map_or(next, |at| at + 1)
        }

        /// The columns of the relation named `name` by the tokens from `start` to
        /// `next`, and whether it may have others that nothing tells of.
        fn relation(&self, name: &str, start: usize, next: usize) -> (Outputs, bool) {
            let text = self.text;
            // (Such a text is refused: `Scope::bind`.)
            if text.is_overfull() {
                return (Outputs::unknown(), true);
            }
            let (outputs, opaque) = self.columns_of(name, start, next);
            match text.may_name(outputs.len()) {
                true => (outputs, opaque),
                false => (Outputs::unknown(), true),
            }
        }

        /// [`Reader::relation`], however many they are.
        fn columns_of(&self, name: &str, start: usize, next: usize) -> (Outputs, bool) {
            let text = self.text;
            let cte = (next == start + 1)
                .then(|| match &text.toks[start] {
                    Tok::Word { text: word, quoted } => cte_at(&text.ctes, &column_key(word, *quoted), start),
                    _ => None,
                })
                .flatten();
            // (Whatever view a role has made by its name.)
            let written = || text.spans.get(start).zip(text.spans.get(next.saturating_sub(1))).and_then(|(from, to)| text.sql.get(from.start..to.end));
            match cte {
                Some(n) => (self.of_item(&text.ctes[n]), false),
                None if written().is_some_and(catalog_views::is_the_catalogues) => match catalog_views::columns_of(&name.to_ascii_lowercase()) {
                    Some(columns) => (Outputs::of(columns.iter().map(|(name, _)| name.to_lowercase()).collect()), false),
                    None => (Outputs::unknown(), true),
                },
                None => match (self.columns)(name) {
                    Some(names) => (Outputs::of(names.iter().map(|n| n.to_lowercase()).collect()), false),
                    None => (Outputs::unknown(), true),
                },
            }
        }

        /// The columns of a `WITH` item.
        fn of_item(&self, item: &CteItem) -> Outputs {
            let text = self.text;
            let (opens, list) = text.opens_item(item);
            let mut outputs = match opens {
                Some(at) => text.outputs(at + 1, text.close[at], &|at, label| self.star(at, label)),
                None => Outputs::unknown(),
            };
            outputs.listed(list.map(|at| text.listed(at)).unwrap_or_default());
            outputs
        }

        #[allow(clippy::too_many_arguments)]
        fn add(
            &mut self,
            label: String,
            mut outputs: Outputs,
            opaque: bool,
            span: Range<usize>,
            alias: Option<usize>,
            function: Option<String>,
            hi: usize,
            own: &mut Vec<usize>,
        ) -> usize {
            let text = self.text;
            let mut label = label;
            let mut past = span.end;
            if let Some(at) = alias {
                label = match &text.toks[at] {
                    Tok::Word { text, quoted } => column_key(text, *quoted),
                    _ => label,
                };
                past = at + 1;
                if text.punct(past, '(') {
                    // Its columns' names, and their types.
                    let end = text.past(past);
                    outputs.listed(text.listed(past));
                    if function.is_some() {
                        // (`opaque` stays: a function may have more than it lists.)
                        outputs.more = false;
                    }
                    past = end;
                }
                self.mark(at..past);
            }
            let span = span.start..span.end.min(text.toks.len());
            own.push(self.items.len());
            let lateral = function.is_some();
            self.items.push(Item { label, outputs, opaque, span, alias, function, visible: 0..0, lateral });
            past.min(hi).max(1)
        }
    }

    impl<'a> Scope<'a> {
        /// `sql` read so, `columns` being those of the table or view of a name,
        /// where they are known.
        pub(crate) fn read(sql: &'a str, columns: &dyn Fn(&str) -> Option<Vec<String>>) -> Scope<'a> {
            let text = Text::new(sql);
            let mut reader = Reader { text: &text, columns, items: Vec::new(), names: vec![false; text.toks.len()] };
            reader.query(0, text.toks.len());
            let (items, mut names) = (reader.items, reader.names);
            for item in &text.ctes {
                names[item.name_at] = true;
                if text.punct(item.name_at + 1, '(') {
                    let end = text.past(item.name_at + 1).min(names.len());
                    names[item.name_at + 1..end].fill(true);
                }
            }
            let mut has: HashMap<String, (Vec<usize>, Vec<usize>)> = HashMap::new();
            for (n, item) in items.iter().enumerate() {
                for (names, may) in [(&item.outputs.names, false), (&item.outputs.maybe, true)] {
                    for name in names.iter().filter(|name| !name.is_empty()) {
                        let (surely, maybe) = has.entry(name.clone()).or_default();
                        let of = if may { maybe } else { surely };
                        if of.last() != Some(&n) {
                            of.push(n);
                        }
                    }
                }
            }
            Scope { text, items, names, has }
        }

        /// Whether any query of it reads a relation.
        pub(crate) fn reads(&self) -> bool {
            !self.items.is_empty()
        }

        /// The items whose columns can be named at the token `i`, those of the
        /// innermost query first, by query.
        fn around(&self, i: usize) -> Vec<Vec<usize>> {
            // The item `i` is written in reads only those before it, and none
            // of its list when it is a query without `LATERAL`.
            let inside: Vec<&Item> = self.items.iter().filter(|item| item.span.contains(&i)).collect();
            let mut seen: Vec<usize> = (0..self.items.len())
                .filter(|&n| {
                    let item = &self.items[n];
                    item.visible.contains(&i)
                        && !inside
                            .iter()
                            .any(|around| around.visible == item.visible && (!around.lateral || item.span.start >= around.span.start))
                })
                .collect();
            seen.sort_by_key(|&n| std::cmp::Reverse(self.items[n].visible.start));
            let mut out: Vec<Vec<usize>> = Vec::new();
            for n in seen {
                match out.last_mut().filter(|group| self.items[group[0]].visible == self.items[n].visible) {
                    Some(group) => group.push(n),
                    None => out.push(vec![n]),
                }
            }
            out
        }

        /// The relation the column `word` is of where it is written.
        fn column(&self, word: &str, i: usize) -> Read {
            let (surely, maybe) = self.has.get(word).map_or((&[][..], &[][..]), |(surely, maybe)| (surely.as_slice(), maybe.as_slice()));
            for group in self.around(i) {
                let has: Vec<usize> = group.iter().copied().filter(|n| surely.binary_search(n).is_ok()).collect();
                match has.as_slice() {
                    [n] => return Read::Of(*n, true),
                    [] => {}
                    has => return self.joined_by(word, has).map_or(Read::Several, |n| Read::Of(n, true)),
                }
                if SYSTEM.contains(&word)
                    && let [n] = group.as_slice()
                {
                    return Read::Of(*n, false);
                }
                let named: Vec<usize> = group.iter().copied().filter(|n| maybe.binary_search(n).is_ok()).collect();
                let may = match named.is_empty() {
                    true => group.iter().copied().filter(|&n| self.items[n].outputs.more).collect(),
                    false => named,
                };
                match may.as_slice() {
                    [n] => return Read::Of(*n, false),
                    [] => {}
                    _ => return Read::Unknown,
                }
            }
            Read::None
        }

        /// Whether a relation that can be named at the token `i` is known to have
        /// the column `word`.
        fn surely_has(&self, word: &str, i: usize) -> bool {
            self.has.get(word).is_some_and(|(surely, _)| self.around(i).iter().flatten().any(|n| surely.binary_search(n).is_ok()))
        }

        /// Of the items `has`, in the order they are written, the one whose
        /// column `word` is the one column a join by it (`USING (word)`, `NATURAL
        /// JOIN`) makes of theirs. `None` when they are not so joined, or in full,
        /// where it is no one's.
        fn joined_by(&self, word: &str, has: &[usize]) -> Option<usize> {
            let t = &self.text;
            let mut of = *has.first()?;
            for &n in &has[1..] {
                let item = &self.items[n];
                let mut at = item.alias.map_or(item.span.end, |at| at + 1);
                if item.alias.is_some() && t.punct(at, '(') {
                    at = t.past(at);
                }
                let using = t.any(at, &["USING"]) && t.punct(at + 1, '(') && t.listed(at + 1).iter().any(|c| c == word);
                // `NATURAL [LEFT [OUTER]] JOIN`.
                let start = item.span.start;
                let natural = t.before(start, 1, &["JOIN"])
                    && (2..=4).find(|&back| !t.before(start, back, &["INNER", "LEFT", "RIGHT", "FULL", "OUTER"])).is_some_and(|back| t.before(start, back, &["NATURAL"]));
                if !using && !natural {
                    return None;
                }
                let side = |word: &str| t.before(start, 2, &[word]) || (t.before(start, 2, &["OUTER"]) && t.before(start, 3, &[word]));
                if side("FULL") {
                    return None;
                }
                if side("RIGHT") {
                    of = n;
                }
            }
            Some(of)
        }

        /// The relation that goes by `label` where that is written.
        fn labelled(&self, label: &str, i: usize) -> Option<usize> {
            self.around(i).into_iter().flatten().find(|&n| self.items[n].label.eq_ignore_ascii_case(label))
        }

        /// Whether something in it would answer for the column `word`.
        fn answers(&self, word: &str) -> bool {
            self.knows(word) || self.items.iter().any(|item| item.opaque)
        }

        /// Whether it is known to have a column or a relation called `word`.
        fn knows(&self, word: &str) -> bool {
            SYSTEM.contains(&word)
                || self.has.contains_key(word)
                || self.items.iter().any(|item| item.label.eq_ignore_ascii_case(word))
        }

        /// Whether a relation in it goes by `label`, or is named so.
        fn goes_by(&self, label: &str) -> bool {
            self.items.iter().any(|item| item.label.eq_ignore_ascii_case(label))
                || (0..self.names.len()).any(|i| self.names[i] && self.text.word(i).is_some_and(|w| w.eq_ignore_ascii_case(label)))
        }

        /// Whether the word at `i` is of the `FOR [NO KEY] UPDATE` or `FOR [KEY]
        /// SHARE` of a query, and not the length in `substring(a FROM 1 FOR key)`.
        fn locks(&self, i: usize, first: usize) -> bool {
            let t = &self.text;
            let mut at = i;
            while at > first && !t.any(at, &["FOR"]) && t.any(at, &["NO", "KEY", "UPDATE", "SHARE"]) {
                at -= 1;
            }
            let within = t.within[i];
            at < i && t.any(at, &["FOR"]) && begins_clause(&t.toks, at) && (within..at).any(|s| t.within[s] == within && t.any(s, &["SELECT"]))
        }

        /// Whether the name at `i`, in an argument that begins at `first`, is the
        /// type after `::` or in a CAST, a label or a collation.
        fn names_a_type(&self, i: usize, first: usize) -> bool {
            let t = &self.text;
            i > first && (t.before(i, 1, &["AS", "COLLATE"]) || (i > first + 1 && t.punct(i - 1, ':') && t.punct(i - 2, ':')))
        }

        /// Whether the word at `i`, in an argument that begins at `first`, is one
        /// of the language there, or names no value: told by what is beside it.
        fn no_column(&self, i: usize, first: usize) -> bool {
            let t = &self.text;
            let due = self.text.value_due(i, first);
            if self.names_a_type(i, first) {
                return true;
            }
            let Tok::Word { quoted: false, .. } = &t.toks[i] else { return false };
            // `date '2024-01-01'`, `double precision '1'`.
            if t.string(i + 1) {
                return true;
            }
            if t.any(i, &["TRUE", "FALSE", "NULL", "DEFAULT"]) {
                return true;
            }
            // `make_interval(days => 5)`: a parameter, by its name.
            if matches!(t.toks.get(i.wrapping_sub(1)), Some(Tok::Punct('(' | ',')))
                && t.punct(i + 1, '=')
                && t.punct(i + 2, '>')
                && t.spans[i + 1].end == t.spans[i + 2].start
                && t.before(t.within[i], 2, &["MAKE_INTERVAL"])
            {
                return true;
            }
            // `LIMIT ALL`.
            if t.any(i, &["ALL"]) && i > first && t.any(i - 1, &["LIMIT"]) {
                return true;
            }
            let ends = i + 1 >= t.toks.len() || matches!(t.toks[i + 1], Tok::Punct(',' | ')' | ']' | '|' | '=' | '<' | '>' | '/' | '%' | ':'));
            if t.any(i, RESERVED) {
                if !due {
                    return true;
                }
                // `NOT LIKE`, `IS NOT DISTINCT FROM`, `OVER (ORDER BY …)`.
                let after_not = t.before(i, 1, &["NOT"]) && t.any(i, &["LIKE", "ILIKE", "BETWEEN", "SIMILAR", "IN", "DISTINCT"]);
                let clause = (t.any(i, &["ORDER", "GROUP"]) && t.any(i + 1, &["BY"]))
                    || (t.any(i, &["FROM"]) && t.before(i, 1, &["DISTINCT"]))
                    || (t.any(i, &["WHEN"]) && i > first && t.any(i - 1, &["CASE"]) && !t.any(i + 1, &["WHEN"]));
                return clause || (!ends && (after_not || t.any(i, PREFIX)));
            }
            let next = |words: &[&str]| t.any(i + 1, words);
            let prev = |words: &[&str]| i > first && t.any(i - 1, words);
            // (Where a value is due such a word is one of the language only when
            // what is after it makes it so: `double precision` is a column and
            // its label, too.)
            let framed = i > first && t.any(i - 1, &["ROWS", "RANGE", "GROUPS", "BETWEEN", "AND", "EXCLUDE"]);
            self.locks(i, first)
                || (t.any(i, &["DOUBLE"]) && next(&["PRECISION"]) && t.string(i + 2))
                || (t.any(i, &["PRECISION"]) && prev(&["DOUBLE"]))
                || (t.any(i, &["CHARACTER", "CHAR", "BIT"]) && next(&["VARYING"]) && (t.string(i + 2) || t.punct(i + 2, '(')))
                || (t.any(i, &["VARYING"]) && prev(&["CHARACTER", "CHAR", "BIT"]))
                || (t.any(i, &["TIMESTAMP", "TIME"]) && next(&["WITH", "WITHOUT"]) && t.any(i + 2, &["TIME"]))
                || (t.any(i, &["WITHOUT"]) && next(&["TIME"]))
                || (t.any(i, &["AT"]) && !due && next(&["TIME", "LOCAL"]))
                || (t.any(i, &["TIME"]) && prev(&["AT", "WITH", "WITHOUT"]) && next(&["ZONE"]))
                || (t.any(i, &["ZONE"]) && prev(&["TIME"]))
                || (t.any(i, &["LOCAL"]) && prev(&["AT"]))
                || (t.any(i, UNITS) && ((i > first && t.string(i - 1)) || (prev(&["TO"]) && i > first + 1 && t.any(i - 2, UNITS))))
                || (next(&["FROM"]) && i > first + 1 && t.punct(i - 1, '(') && t.any(i - 2, &["EXTRACT"]))
                || (t.any(i, &["ESCAPE", "DIV", "MOD", "XOR", "REGEXP", "RLIKE", "UESCAPE"]) && !due)
                || (t.any(i, &["NULLS"]) && !due && next(&["FIRST", "LAST"]))
                || (t.any(i, &["FIRST", "LAST"]) && prev(&["NULLS"]))
                || (t.any(i, &["FIRST", "NEXT"]) && prev(&["FETCH"]))
                || (t.any(i, &["ROW", "ROWS"]) && !due && self.clause_of(i).is_some_and(|at| at > first && t.any(at, &["OFFSET", "FETCH"])))
                || (t.any(i, &["TIES"]) && prev(&["WITH", "EXCLUDE"]))
                || (t.any(i, &["PARTITION"]) && next(&["BY"]) && (!due || (i > first && t.punct(i - 1, '('))))
                || (t.any(i, &["BY"]) && prev(&["PARTITION", "ORDER", "GROUP"]))
                || (t.any(i, &["ROWS", "RANGE", "GROUPS"]) && !due && (next(&["BETWEEN", "UNBOUNDED", "CURRENT"]) || t.toks.get(i + 1) == Some(&Tok::Other)))
                || (t.any(i, &["UNBOUNDED"]) && framed && next(&["PRECEDING", "FOLLOWING"]))
                || (t.any(i, &["PRECEDING", "FOLLOWING"]) && !due)
                || (t.any(i, &["CURRENT"]) && framed && next(&["ROW"]))
                || (t.any(i, &["ROW"]) && prev(&["CURRENT"]))
                || (t.any(i, &["EXCLUDE"]) && !due && next(&["NO", "CURRENT", "GROUP", "TIES"]))
                || (t.any(i, &["NO"]) && prev(&["EXCLUDE"]))
                || (t.any(i, &["OTHERS"]) && prev(&["NO"]))
                || (t.any(i, &["WITHIN"]) && next(&["GROUP"]))
                || (t.any(i, &["RECURSIVE", "ORDINALITY"]) && prev(&["WITH"]))
                || (t.any(i, &["UNKNOWN", "JSON", "DOCUMENT", "NORMALIZED"]) && (prev(&["IS"]) || (prev(&["NOT"]) && i > first + 1 && t.any(i - 2, &["IS"]))))
                || (t.any(i, &["VALUE", "SCALAR", "OBJECT"]) && prev(&["JSON"]))
                // `JSON_VALUE(a, '$.b' RETURNING int NULL ON EMPTY)`.
                || (t.within[i] > first + 1
                    && t.word(t.within[i] - 2).is_some_and(|called| called.starts_with("json_"))
                    && (prev(&["RETURNING"])
                        || (t.any(i, &["EMPTY", "ERROR"]) && prev(&["ON"]))
                        || (t.any(i, &["ERROR"]) && !due && next(&["ON"]) && !prev(&["DEFAULT"]))))
                // `FOR UPDATE OF m`, `OVER w`, `WINDOW w AS (…)`: a name.
                || (prev(&["OF"]) && i > first + 1 && self.locks(i - 2, first))
                || (prev(&["OVER"]) && i > first + 1 && t.punct(i - 2, ')'))
                || (prev(&["WINDOW"]) && next(&["AS"]))
                || (t.any(i, &["SKIP", "NOWAIT"]) && !due)
                || (t.any(i, &["LOCKED"]) && prev(&["SKIP"]))
        }

        /// The word that begins the clause the token `i` stands in, of the query
        /// it is written in.
        fn clause_of(&self, i: usize) -> Option<usize> {
            let t = &self.text;
            let within = t.within[i];
            (within..i).rev().find(|&at| {
                t.within[at] == within
                    && !t.after_dot(at)
                    && t.any(
                        at,
                        &[
                            "SELECT", "RETURNING", "FROM", "ON", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "WINDOW", "FETCH",
                            "VALUES", "SET",
                        ],
                    )
                    && !(t.any(at, &["FROM", "ON"]) && t.before(at, 1, &["DISTINCT"]))
            })
        }

        /// Whether the word at `i` ends an item of a select list.
        fn ends_select_item(&self, i: usize) -> bool {
            let t = &self.text;
            (i + 1 >= t.toks.len() || matches!(t.toks[i + 1], Tok::Punct(',' | ')')) || t.any(i + 1, &["FROM", "UNION", "INTERSECT", "EXCEPT"]))
                && self.clause_of(i).is_some_and(|at| t.any(at, &["SELECT", "RETURNING"]))
        }

        /// Whether the word at `i` is a label of the query it is written in, one
        /// among the arguments that begin at `first`: where it is given
        /// (`SELECT a b`), or where the rows are put in order by it. `column`
        /// when a relation there has a column of that name.
        fn is_label(&self, i: usize, first: usize, column: bool) -> bool {
            let t = &self.text;
            let within = t.within[i];
            let selects = |at: usize| t.within[at] == within && t.any(at, &["SELECT"]);
            if within <= first || !(within..i).any(selects) {
                return false;
            }
            if !self.text.value_due(i, first) {
                return self.ends_select_item(i);
            }
            // `ORDER BY a`, `GROUP BY b, a`: the whole of an item.
            let ends = i + 1 >= t.toks.len()
                || matches!(t.toks[i + 1], Tok::Punct(',' | ')'))
                || t.any(i + 1, &["ASC", "DESC", "NULLS", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT"]);
            if !ends || !(t.before(i, 1, &["BY"]) || t.punct(i - 1, ',')) {
                return false;
            }
            let (Some(word), Some(clause)) = (t.word(i), self.clause_of(i)) else { return false };
            let orders = t.any(clause, &["ORDER"]);
            // (A group is of the column, where there is one.)
            if !orders && (column || !t.any(clause, &["GROUP"])) {
                return false;
            }
            let united = |at: usize| t.within[at] == within && t.any(at, &["UNION", "INTERSECT", "EXCEPT"]) && begins_clause(&t.toks, at);
            if orders && column && (within..i).any(united) {
                return true;
            }
            (within..i).any(|at| {
                t.within[at] == within
                    && t.word(at).is_some_and(|w| w == word)
                    && (t.before(at, 1, &["AS"]) || (self.ends_select_item(at) && (!self.text.value_due(at, first) || self.whole_item(at))))
            })
        }

        /// Whether the word at `i`, which ends an item of a select list, is a
        /// column that is the whole of it.
        fn whole_item(&self, mut i: usize) -> bool {
            let t = &self.text;
            while i >= 2 && t.after_dot(i) && matches!(t.toks[i - 2], Tok::Word { .. }) {
                i -= 2;
            }
            i > 0 && (t.punct(i - 1, ',') || t.any(i - 1, &["SELECT", "DISTINCT", "ALL"]))
        }

        /// The arguments of the call of `function` written at the bytes `call`
        /// of this text, `args` with where each begins, for `body` to take: each
        /// column that `body` could answer for written with the name of the
        /// relation it is of. `None` when `body` could answer for none.
        /// As [`Put::Brought`] they are put in as they are kept, and not as written
        /// here: a column that a relation only may have, which would be the body's
        /// where it has not, is refused. As [`Put::Body`] the text is the body of
        /// `function` and `body` the statement around it: a column that is one of
        /// the text's own stays as it is, and one that is none of them is refused
        /// where the statement could answer for it.
        pub(crate) fn bind(
            &self,
            function: &str,
            call: &Range<usize>,
            args: &[(usize, &str)],
            body: &Scope<'_>,
            put: Put,
        ) -> Result<Option<Bound>, Refusal> {
            let t = &self.text;
            if t.is_overfull() || body.text.is_overfull() {
                return Err((
                    "54000",
                    format!("function {function}: the relations of the statement have more than {MOST_NAMES} columns together, each counted where it is read"),
                ));
            }
            let mut taken: Vec<String> = Vec::new();
            let mut bound = Bound::default();
            let mut needed = false;
            let list = self
                .items
                .iter()
                .find(|item| t.spans.get(item.span.start).is_some_and(|s| s.start == call.start))
                .map(|item| item.visible.clone());
            let mut take = |n: usize| {
                let item = &self.items[n];
                bound.lateral |= list.as_ref() == Some(&item.visible);
                if !taken.contains(&item.label) {
                    taken.push(item.label.clone());
                }
            };
            let unclear = |word: &str| -> Result<Option<Bound>, Refusal> {
                if put == Put::Body {
                    return Err((
                        "0A000",
                        format!(
                            "function {function}: it cannot be told whose \"{word}\" is in its body, and the statement that calls it may \
                             have one; name the relation of the column there (t.col)"
                        ),
                    ));
                }
                Err((
                    "0A000",
                    format!(
                        "function {function}: it cannot be told whose \"{word}\" an argument names, and the function's body reads \
                         relations of its own; compute the argument in a subquery, or name the relation of its columns (t.col)"
                    ),
                ))
            };
            for &(from, arg) in args {
                let first = t.spans.partition_point(|s| s.start < from);
                let end = t.spans.partition_point(|s| s.start < from + arg.len());
                let mut out = String::with_capacity(arg.len() + 16);
                let mut copied = from;
                let mut i = first;
                while i < end {
                    let Tok::Word { quoted, .. } = &t.toks[i] else {
                        i += 1;
                        continue;
                    };
                    if self.names[i] || t.after_dot(i) && i > first {
                        // (A relation called as an item of the body's own WITH
                        // would be that item there. One that a body reads is
                        // told from the statement's by `with_items_renamed`.)
                        if self.names[i]
                            && put != Put::Body
                            && let Some(word) = t.word(i)
                            && body.text.ctes.iter().any(|item| item.name.eq_ignore_ascii_case(&word))
                        {
                            return unclear(&word);
                        }
                        i += 1;
                        continue;
                    }
                    // `label.column`, `public.label.column`, `label.*`, or the
                    // name of a function.
                    let mut last = i;
                    while t.punct(last + 1, '.') && matches!(t.toks.get(last + 2), Some(Tok::Word { .. })) {
                        last += 2;
                    }
                    let star = t.punct(last + 1, '.');
                    let past = last + 1;
                    let written = std::mem::replace(&mut i, past);
                    if t.punct(past, '(') {
                        // (A word of the language, or a call's name.)
                        continue;
                    }
                    if past > written + 1 || star {
                        let of = if star { last } else { last - 2 };
                        let label = t.word(of).unwrap_or_default();
                        match self.labelled(&label, written) {
                            Some(n) => {
                                needed |= body.goes_by(&label);
                                take(n);
                            }
                            None if t.before(written, 2, &["OPERATOR"]) => {}
                            // `RETURNING old.a`.
                            None if t.any(of, &["OLD", "NEW"]) && !body.goes_by(&label) => {}
                            // (Of any other name too: one that is taken off later
                            // would leave the column alone, and the body's.)
                            None if body.goes_by(&label)
                                || (!star
                                    && !self.names_a_type(written, first)
                                    && !t.string(last + 1)
                                    && t.word(last).is_some_and(|word| body.answers(&word))) =>
                            {
                                return Err(("42P01", format!("missing FROM-clause entry for table \"{label}\"")));
                            }
                            None => {}
                        }
                        continue;
                    }
                    let word = t.word(written).unwrap_or_default();
                    if !body.answers(&word) || self.no_column(written, first) {
                        continue;
                    }
                    // The body's own, wherever in it: never the statement's.
                    if put == Put::Body && self.surely_has(&word, written) {
                        continue;
                    }
                    // The session's own, unless the body would read a column.
                    let session = !*quoted && t.any(written, VALUES);
                    if session && !body.knows(&word) {
                        continue;
                    }
                    let read = if session { Read::None } else { self.column(&word, written) };
                    // A guess, of a word that no value is due at or that is one of
                    // the language: `SELECT * FROM`, `RETURNING jsonb`.
                    if !*quoted
                        && !matches!(read, Read::Of(_, true) | Read::Several)
                        && !body.knows(&word)
                        && (t.any(written, RESERVED) || !t.value_due(written, first))
                    {
                        continue;
                    }
                    if !session && self.is_label(written, first, matches!(read, Read::Of(_, true))) {
                        continue;
                    }
                    match read {
                        Read::Of(_, false) if put == Put::Brought => {
                            return Err((
                                "0A000",
                                format!(
                                    "function {function}: it cannot be told whose \"{word}\" is in a function or a view that an argument \
                                     reads, and the function's body reads relations of its own; name the relation of the column there (t.col)"
                                ),
                            ));
                        }
                        // (Written so, a name read wrongly here is an error where
                        // it is run, and never a column of the body.)
                        Read::Of(n, _) if !self.items[n].label.is_empty() => {
                            needed = true;
                            take(n);
                            let at = t.spans[written].start;
                            out.push_str(&t.sql[copied..at]);
                            out.push_str(&quote_ident(&self.items[n].label));
                            out.push('.');
                            copied = at;
                        }
                        Read::Of(..) | Read::Several | Read::Unknown => return unclear(&word),
                        // The column a CHECK or an index is of: it is there, and
                        // no query around the call names its table.
                        Read::None if put != Put::Body && self.around(written).is_empty() && is_declaration(t.sql) && !declared_queries(t.sql).1 => {
                            return Err((
                                "0A000",
                                format!(
                                    "function {function} reads a table with its owner's rights: a call of it with a column is not \
                                     supported in a constraint or an index; use a trigger, or a foreign key"
                                ),
                            ));
                        }
                        Read::None => return Err(("42703", format!("column \"{word}\" does not exist"))),
                    }
                }
                out.push_str(&t.sql[copied..from + arg.len()]);
                bound.args.push(out);
            }
            if !needed {
                return Ok(None);
            }
            bound.taken = taken.into_iter().map(|label| Taken { column: body.has_column(&label), label }).collect();
            Ok(Some(bound))
        }

        /// Whether a relation in it may have a column called `name`.
        fn has_column(&self, name: &str) -> bool {
            self.items.iter().any(|item| {
                item.opaque
                    || (item.function.is_none()
                        && item.outputs.names.iter().chain(&item.outputs.maybe).any(|c| c.eq_ignore_ascii_case(name)))
            })
        }
    }

    /// `body` with another name for each of its relations that goes by one of
    /// `taken`: what the arguments put into it mean by that name is the caller's.
    /// `args` are those, and `parameters` the words they are put in for. No one
    /// can tell the names it gives: a function that an argument calls is put into
    /// the body later, and would read its relation by one.
    pub(crate) fn relabelled(body: &str, taken: &[Taken], args: &[String], parameters: &[String]) -> String {
        if taken.is_empty() {
            return body.to_string();
        }
        let scope = Scope::read(body, &|_| None);
        let t = &scope.text;
        let mut edits: HashMap<(usize, usize), String> = HashMap::new();
        for Taken { label, column } in taken {
            if !scope.items.iter().any(|item| item.label.eq_ignore_ascii_case(label)) {
                continue;
            }
            // (A plain word: the reader of outer names looks for one.)
            let name = loop {
                let name = format!("__b{:016x}", std::collections::hash_map::RandomState::new().build_hasher().finish());
                if !body.contains(&name) && !args.iter().any(|a| a.contains(&name)) {
                    break name;
                }
            };
            for item in scope.items.iter().filter(|item| item.label.eq_ignore_ascii_case(label)) {
                let one = item.function.as_deref().is_some_and(|f| ONE_COLUMN.contains(&f));
                let listed = item.alias.is_some_and(|at| t.punct(at + 1, '('));
                // Its one column went by the same name.
                let columns = if one && !listed { format!("({})", quote_ident(&item.label)) } else { String::new() };
                match item.alias {
                    Some(at) => edits.insert((t.spans[at].start, t.spans[at].end), format!("{name}{columns}")),
                    None => {
                        let end = t.spans[item.span.end - 1].end;
                        edits.insert((end, end), format!(" AS {name}{columns}"))
                    }
                };
            }
            for i in 0..t.toks.len() {
                if scope.names[i] || !t.word(i).is_some_and(|w| w.eq_ignore_ascii_case(label)) {
                    continue;
                }
                let (from, to) = (t.spans[i].start, t.spans[i].end);
                if t.after_dot(i) {
                    // `public.t.a`.
                    if t.punct(i + 1, '.') && i >= 2 && t.any(i - 2, &["PUBLIC"]) && !t.after_dot(i - 2) {
                        edits.insert((t.spans[i - 2].start, to), name.clone());
                    }
                } else if t.punct(i + 1, '.') {
                    if !t.punct(i + 3, '(') {
                        edits.insert((from, to), name.clone());
                    }
                } else if t.before(i, 1, &["OF"]) {
                    edits.insert((from, to), name.clone());
                } else if !column
                    && !t.punct(i + 1, '(')
                    && !t.before(i, 1, &["AS"])
                    && !(i > 0 && t.punct(i - 1, ':'))
                    && !parameters.iter().any(|p| p.eq_ignore_ascii_case(label))
                    && !scope.items.iter().any(|item| item.function.is_some() && item.label.eq_ignore_ascii_case(label))
                    && scope.text.value_due(i, 0)
                {
                    // The whole row.
                    edits.insert((from, to), name.clone());
                }
            }
        }
        let mut edits: Vec<((usize, usize), String)> = edits.into_iter().collect();
        edits.sort_by_key(|(span, _)| std::cmp::Reverse(*span));
        let mut out = body.to_string();
        for ((from, to), with) in edits {
            out.replace_range(from..to, &with);
        }
        out
    }

    /// The names of the relations `text` reads that a view may have: of no other
    /// is one written `pg_tables`, the catalogue's (`views::expand`).
    pub(crate) fn views_of(text: &str) -> HashSet<String> {
        let read = crate::core::rql::lock_set::relation_references(text).into_iter();
        read.filter(|r| !catalog_views::is_the_catalogues(&text[r.span.clone()])).map(|r| r.name).collect()
    }

    /// The names of the relations `text` reads and those they go by in it,
    /// lowercased: what an item of a `WITH` around it may be read in the place of.
    pub(crate) fn relation_names(text: &str) -> HashSet<String> {
        let read = crate::core::rql::lock_set::relation_references(text).into_iter().map(|r| r.name.to_lowercase());
        let labels = Scope::read(text, &|_| None).items.into_iter().map(|item| item.label.to_lowercase());
        read.chain(labels).filter(|name| !name.is_empty()).collect()
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn known(name: &str) -> Option<Vec<String>> {
            let columns = |names: &[&str]| Some(names.iter().map(|n| n.to_string()).collect());
            match name {
                "sal" => columns(&["id", "name", "secret", "order", "user"]),
                "mine" => columns(&["id", "v"]),
                "other" => columns(&["id", "w"]),
                "seen" => columns(&["id", "shown"]),
                "cfg" => columns(&["key", "value", "n"]),
                "words" => columns(&["id", "name", "key", "share", "update", "no", "double", "nulls", "current", "unbounded"]),
                _ => None,
            }
        }

        /// A word of the language is a column's name too, where a value is due.
        #[test]
        fn a_column_called_as_a_word_of_the_language_is_a_column() {
            let body = "SELECT name FROM words WHERE id = NULL";
            for arg in [
                "substring('abc' FROM 1 FOR key)",
                "substring('abc' FROM 1 FOR share)",
                "substring('abc' FROM 1 FOR update)",
                "substring('abc' FROM 1 FOR no)",
                "(SELECT substring(v FROM 1 FOR key) FROM mine)",
                "(SELECT double precision)",
                "(SELECT nulls first)",
                "(SELECT current row)",
                "(SELECT unbounded preceding)",
                "(SELECT v DIV key FROM mine)",
                "(SELECT 1 OPERATOR(+) key)",
                "(SELECT DISTINCT ON (v) key FROM mine)",
            ] {
                let got = bound(&format!("SELECT f({arg})"), body);
                assert_eq!(got.err().map(|e| e.0), Some("42703"), "{arg}");
            }
        }

        /// The arguments of `f(…)` in `sql`, whose body is `body`.
        fn bound(sql: &str, body: &str) -> Result<Bound, Refusal> {
            let start = sql.find("f(").unwrap();
            let end = crate::core::sql_scan::matching_close(sql, start + 1).unwrap();
            let args: Vec<(usize, &str)> = crate::core::sql_scan::split_top_level(&sql[start + 2..end], b',')
                .into_iter()
                .map(|a| (a.as_ptr() as usize - sql.as_ptr() as usize, a))
                .collect();
            let bound = Scope::read(sql, &known).bind("f", &(start..end + 1), &args, &Scope::read(body, &known), Put::Arguments)?;
            // One that need not be bound is put in as it is given.
            Ok(bound.unwrap_or_else(|| Bound { args: args.iter().map(|(_, a)| a.to_string()).collect(), ..Bound::default() }))
        }

        const BODY: &str = "SELECT name FROM sal WHERE id = NULL";

        /// One that may have a column of any name.
        const UNTOLD: &str = "SELECT 1 FROM untold";

        #[test]
        fn an_argument_never_names_a_column_of_the_body() {
            for (sql, code) in [
                ("SELECT f(secret)", "42703"),
                ("SELECT f(\"secret\")", "42703"),
                ("SELECT f(Secret || 'a')", "42703"),
                ("SELECT f(sal.secret)", "42P01"),
                ("SELECT f(public.sal.secret)", "42P01"),
                ("SELECT f(sal.*)", "42P01"),
                ("SELECT f(sal)", "42703"),
                ("SELECT f(ctid)", "42703"),
                ("SELECT f(order)", "42703"),
                ("SELECT f(user)", "42703"),
                ("SELECT f(CASE WHEN order LIKE 'a%' THEN 1 END)", "42703"),
                ("SELECT f(CASE WHEN secret LIKE 's1%' THEN id END)", "42703"),
                ("SELECT f(NULL::text IS NULL AND secret = 'a')", "42703"),
                ("SELECT f(secret) FROM mine", "42703"),
                ("SELECT f(max(secret)) FROM mine", "42703"),
                ("SELECT f((SELECT secret))", "42703"),
                ("SELECT f((SELECT x FROM (SELECT secret AS x) q))", "42703"),
                ("SELECT f((SELECT v FROM mine WHERE secret = 'a'))", "42703"),
                ("SELECT f((SELECT v FROM mine ORDER BY secret LIMIT 1))", "42703"),
                ("SELECT f((SELECT sal.secret FROM mine))", "42P01"),
                ("CREATE TABLE t (id INT, CHECK (f(id) = 'a'))", "0A000"),
                ("ALTER TABLE mine ADD CONSTRAINT c CHECK (f(id) = 'a')", "0A000"),
                ("CREATE INDEX i ON mine (f(id))", "0A000"),
                ("CREATE TABLE t AS SELECT f(secret)", "42703"),
                ("SELECT * FROM f(id)", "42703"),
                ("SELECT * FROM f(id), mine", "42703"),
                ("INSERT INTO mine VALUES (1, f(secret))", "42703"),
                ("INSERT INTO mine AS m (SELECT 1, f(secret))", "42703"),
                ("SELECT f(id) FROM mine JOIN other ON true", "0A000"),
                ("SELECT f(id) FROM seen, mine JOIN other USING (id)", "0A000"),
                ("SELECT f(id) FROM mine JOIN other ON true JOIN seen USING (id)", "0A000"),
                ("SELECT f(id) FROM mine FULL JOIN other USING (id)", "0A000"),
                // An item whose columns go by other names than they had, and what
                // is no name of one.
                ("SELECT f((SELECT max(secret) FROM (SELECT 1 AS secret, 2) sal(a, b)))", "42703"),
                ("SELECT f((SELECT max(secret) FROM mine, (VALUES (1)) q(a)))", "42703"),
                ("SELECT f((SELECT max(secret) FROM (SELECT id FROM mine) q(a)))", "42703"),
                ("WITH q(a) AS (SELECT 1 AS secret) SELECT f((SELECT max(secret) FROM q))", "42703"),
                ("SELECT f((SELECT max(secret) FROM other secret(a)))", "42703"),
                // The items beside a query without LATERAL, and those of the
                // query a WITH stands before.
                ("SELECT f((SELECT x FROM (SELECT 1 AS secret) a, (SELECT secret AS x) b))", "42703"),
                ("SELECT f((SELECT max(b.x) FROM (SELECT 1 AS secret) a JOIN (SELECT secret AS x FROM mine) b ON true))", "42703"),
                ("SELECT f((SELECT x FROM (SELECT 1 AS secret) sal, (SELECT sal.secret AS x) b))", "42P01"),
                ("SELECT f((WITH c AS (SELECT secret AS x) SELECT max(c.x) FROM (SELECT 1 AS secret) a, c))", "42703"),
                // A label only where one is given, or is the whole of what the
                // rows are put in order by.
                ("SELECT f((SELECT max(v) FROM mine WHERE 'a' OPERATOR(pg_catalog.=) secret))", "42703"),
                ("SELECT f((SELECT max(v) FROM mine HAVING 'a' OPERATOR(=) secret))", "42703"),
                ("SELECT f((SELECT v AS secret FROM mine ORDER BY CASE WHEN secret = 'a' THEN 1 END))", "42703"),
            ] {
                assert_eq!(bound(sql, BODY).err().map(|e| e.0), Some(code), "{sql}");
            }
        }

        /// A word that begins a write begins one only where one can stand, and a
        /// name before a dot is that of a relation.
        #[test]
        fn a_name_is_no_statement_and_a_qualifier_is_a_relations() {
            for (arg, code) in [
                ("trim(BOTH delete.x FROM secret)", "42703"),
                ("trim(BOTH merge.x FROM secret)", "42703"),
                ("trim(delete.x FROM secret)", "42703"),
                ("(SELECT trim(BOTH delete.x FROM secret) FROM (SELECT 1 AS x) delete)", "42703"),
                ("\"pg_catalog\".secret", "42P01"),
                ("pg_catalog.secret", "42P01"),
                ("nowhere.secret", "42P01"),
                ("(SELECT max(\"pg_catalog\".secret) FROM mine)", "42P01"),
            ] {
                assert_eq!(bound(&format!("SELECT f({arg})"), BODY).err().map(|e| e.0), Some(code), "{arg}");
            }
            // A type, a collation and what a write returns are no relation's.
            for sql in [
                "SELECT f('a'::public.word)",
                "SELECT f(CAST('a' AS public.word))",
                "SELECT f('a' COLLATE pg_catalog.\"default\")",
                "UPDATE mine SET v = 'a' RETURNING f(old.v)",
                "SELECT f((SELECT .5 FROM mine))",
            ] {
                assert!(bound(sql, UNTOLD).is_ok(), "{sql}");
            }
            // A write in a WITH item, in parentheses, and one that is copied.
            for sql in [
                "WITH w AS (DELETE FROM mine WHERE f(id) = 'a' RETURNING id) SELECT id FROM w",
                "WITH w AS MATERIALIZED (DELETE FROM mine WHERE f(id) = 'a' RETURNING id) SELECT id FROM w",
                "WITH w AS (UPDATE mine SET v = f(id) RETURNING id) SELECT id FROM w",
                "(DELETE FROM mine WHERE f(id) = 'a')",
                "COPY (DELETE FROM mine RETURNING f(id)) TO STDOUT",
            ] {
                written(sql, BODY, "\"mine\".id", &["mine"]);
            }
        }

        /// A word of the language beside a relation whose columns are not known.
        #[test]
        fn a_word_of_the_language_is_no_column_that_may_be() {
            for arg in [
                "(SELECT CASE WHEN q.v = 'a' THEN 1 ELSE 2 END FROM (SELECT * FROM a) q)",
                "(SELECT max(o.v) FROM (SELECT * FROM a) q, (SELECT * FROM b) o)",
                "(SELECT trim(both from q.v) FROM (SELECT * FROM a) q)",
                "(SELECT max(q.v) FROM (SELECT * FROM a) q WHERE q.v IS NFC NORMALIZED)",
                "(SELECT json_value(q.v, '$.a' RETURNING int) FROM (SELECT * FROM a) q)",
            ] {
                let got = bound(&format!("SELECT f({arg})"), UNTOLD).unwrap_or_else(|e| panic!("{arg}: {e:?}"));
                assert_eq!(got.args, [arg]);
            }
            assert_eq!(bound("SELECT f((SELECT nowhere))", UNTOLD).err().map(|e| e.0), Some("42703"));
            assert_eq!(bound("SELECT f(order)", BODY).err().map(|e| e.0), Some("42703"));
        }

        /// A short text may name very many columns; one of more than are read is
        /// refused, whichever side it is on.
        #[test]
        fn a_text_of_too_many_columns_is_refused() {
            let columns: Vec<String> = (0..2000).map(|n| format!("c{n}")).collect();
            let items: Vec<String> = (0..501).map(|n| format!("w t{n}")).collect();
            let query = |n: usize| format!("WITH w({}) AS (SELECT 1) SELECT count(*) FROM {}", columns.join(", "), items[..n].join(", "));
            assert_eq!(bound(&format!("SELECT f(({}))", query(501)), BODY).err().map(|e| e.0), Some("54000"));
            assert_eq!(bound("SELECT f(1)", &query(501)).err().map(|e| e.0), Some("54000"));
            assert!(bound(&format!("SELECT f(({}))", query(20)), BODY).is_ok());
        }

        #[test]
        fn a_text_reads_by_the_names_it_gives_too() {
            let mut names: Vec<String> = relation_names("SELECT s.id FROM Sal s JOIN other ON true WHERE EXISTS (SELECT 1 FROM mine AS \"M\")").into_iter().collect();
            names.sort();
            assert_eq!(names, ["m", "mine", "other", "s", "sal"]);
        }

        fn written(sql: &str, body: &str, arg: &str, taken: &[&str]) {
            let got = bound(sql, body).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert_eq!(got.args, [arg], "{sql}");
            assert_eq!(got.taken.iter().map(|t| t.label.as_str()).collect::<Vec<_>>(), taken, "{sql}");
            assert_eq!(got.lateral, !taken.is_empty() && sql.contains("mine, f("), "{sql}");
        }

        #[test]
        fn an_argument_is_written_with_the_relation_it_is_of() {
            for (sql, arg, taken) in [
                ("SELECT f(id) FROM mine", "\"mine\".id", &["mine"][..]),
                ("SELECT f(\"id\") FROM mine m", "\"m\".\"id\"", &["m"]),
                ("SELECT f(id) FROM sal", "\"sal\".id", &["sal"]),
                ("SELECT f(id) FROM mine JOIN other USING (id)", "\"mine\".id", &["mine"]),
                ("SELECT f(id) FROM mine m LEFT JOIN other o USING (id)", "\"m\".id", &["m"]),
                ("SELECT f(id) FROM mine NATURAL LEFT JOIN other", "\"mine\".id", &["mine"]),
                ("SELECT f(id) FROM mine RIGHT JOIN other USING (id)", "\"other\".id", &["other"]),
                ("SELECT f((SELECT max(id) FROM mine JOIN other USING (id)))", "(SELECT max(\"mine\".id) FROM mine JOIN other USING (id))", &["mine"]),
                ("SELECT f((SELECT max(id) FROM mine m WHERE m.id = o.id)) FROM other o", "(SELECT max(\"m\".id) FROM mine m WHERE m.id = o.id)", &["m", "o"]),
                ("SELECT f((SELECT id AS x FROM mine ORDER BY x LIMIT 1))", "(SELECT \"mine\".id AS x FROM mine ORDER BY x LIMIT 1)", &["mine"]),
                ("SELECT f((SELECT max(sal.id) FROM mine sal))", "(SELECT max(sal.id) FROM mine sal)", &["sal"]),
                ("SELECT f((SELECT max(v) FROM mine))", "(SELECT max(v) FROM mine)", &[]),
                ("SELECT f((SELECT max(v) FROM mine FULL JOIN mine m USING (v)))", "(SELECT max(v) FROM mine FULL JOIN mine m USING (v))", &[]),
                // By a label, and not by the column of that name.
                ("SELECT f((SELECT max(v) AS id FROM mine ORDER BY id))", "(SELECT max(v) AS id FROM mine ORDER BY id)", &[]),
                ("SELECT f((SELECT v id FROM mine ORDER BY id DESC))", "(SELECT v id FROM mine ORDER BY id DESC)", &[]),
                (
                    "SELECT f((SELECT id FROM mine UNION SELECT id FROM other ORDER BY id))",
                    "(SELECT \"mine\".id FROM mine UNION SELECT \"other\".id FROM other ORDER BY id)",
                    &["mine", "other"],
                ),
                (
                    "SELECT f((SELECT v FROM mine GROUP BY v, id ORDER BY id + 1))",
                    "(SELECT v FROM mine GROUP BY v, \"mine\".id ORDER BY \"mine\".id + 1)",
                    &["mine"],
                ),
                ("UPDATE mine SET v = f(id)", "\"mine\".id", &["mine"]),
                ("DELETE FROM mine WHERE f(id) = 'a'", "\"mine\".id", &["mine"]),
                ("INSERT INTO mine SELECT 1, f(id) FROM other RETURNING id", "\"other\".id", &["other"]),
                ("INSERT INTO mine VALUES (1) RETURNING f(id)", "\"mine\".id", &["mine"]),
                ("SELECT * FROM mine, f(id)", "\"mine\".id", &["mine"]),
                (
                    "SELECT f((SELECT x FROM mine m, LATERAL (SELECT id AS x) b))",
                    "(SELECT x FROM mine m, LATERAL (SELECT \"m\".id AS x) b)",
                    &["m"],
                ),
                ("WITH c AS (SELECT 1) SELECT f(id) FROM mine, c", "\"mine\".id", &["mine"]),
            ] {
                written(sql, BODY, arg, taken);
            }
            for (sql, arg, taken) in [
                ("SELECT f(v || w) FROM mine JOIN other USING (id)", "\"mine\".v || \"other\".w", &["mine", "other"][..]),
                ("SELECT f(a) FROM (SELECT id AS a FROM mine) q, (SELECT 1 AS b) r", "\"q\".a", &["q"]),
                ("WITH q AS (SELECT id AS a FROM mine) SELECT f(a) FROM q", "\"q\".a", &["q"]),
                ("SELECT f(shown) FROM seen", "\"seen\".shown", &["seen"]),
                ("SELECT f(g) FROM generate_series(1, 2) g", "\"g\".g", &["g"]),
                ("SELECT f(key) FROM cfg c, generate_series(1, 2) g", "\"c\".key", &["c"]),
                ("SELECT f(value) FROM cfg c JOIN generate_series(1, 2) g ON true", "\"c\".value", &["c"]),
                ("SELECT f(value) FROM cfg c, unnest(ARRAY[1]) u", "\"c\".value", &["c"]),
                ("SELECT f(value) FROM cfg c, unknown_one(1) u", "\"c\".value", &["c"]),
                ("SELECT f(key) FROM cfg c, jsonb_array_elements('[1]') e", "\"c\".key", &["c"]),
                ("SELECT f(value) FROM jsonb_each('{}') e(k)", "\"e\".value", &["e"]),
                ("SELECT f(ordinality) FROM generate_series(1, 2) WITH ORDINALITY g", "\"g\".ordinality", &["g"]),
                ("SELECT (SELECT f(v) FROM generate_series(1, 2) g) FROM mine", "\"mine\".v", &["mine"]),
            ] {
                written(sql, UNTOLD, arg, taken);
            }
            // What the body could not answer for is put in as it is given.
            for sql in [
                "SELECT f(v || w) FROM mine JOIN other USING (id)",
                "SELECT f(m.id) FROM mine m, other",
                "SELECT f(value) FROM cfg, jsonb_each('{}') e",
                "SELECT * FROM mine, f(v)",
                "SELECT f(nowhere)",
                "CREATE INDEX i ON mine (f(v))",
                "INSERT INTO mine VALUES (1) ON CONFLICT (id) DO UPDATE SET v = f(excluded.id)",
            ] {
                let start = sql.find("f(").unwrap() + 2;
                let end = crate::core::sql_scan::matching_close(sql, start - 1).unwrap();
                written(sql, BODY, &sql[start..end], &[]);
            }
        }

        #[test]
        fn an_item_has_the_columns_its_query_and_its_alias_name() {
            let cases: &[(&str, &[&str], &[&str], bool)] = &[
                ("(SELECT 1 AS secret) q(a)", &["a"], &[], false),
                ("(SELECT 1 AS secret, 2 AS b) q(a)", &["a", "b"], &[], false),
                ("(SELECT *, id AS b FROM mine) q(a)", &["a", "v", "b"], &[], false),
                ("(SELECT m.* FROM mine m, other) q", &["id", "v"], &[], false),
                ("(SELECT * FROM mine, other) q", &["id", "v", "id", "w"], &[], true),
                ("(SELECT * FROM (SELECT * FROM mine) r) q", &["id", "v"], &[], false),
                ("(SELECT * FROM untold) q", &[], &[], true),
                ("mine q(a)", &["a", "v"], &[], false),
                ("(VALUES (1, 2)) q(a)", &["a", "column2"], &[], false),
                ("(SELECT DISTINCT ON (v) id, m.v, id x, max(id), id::text FROM mine m) q", &["id", "v", "x", "max", "id"], &[], false),
                ("(SELECT 'a'::secret) q", &[""], &["secret"], false),
                ("(SELECT id::double secret) q", &[""], &["secret", "id"], false),
                ("(SELECT 1 OPERATOR(+) secret) q", &[""], &["secret"], false),
                ("(SELECT 1 + max(id) FROM mine) q", &[""], &["max"], false),
                ("(SELECT (id) FROM mine) q", &[""], &[], true),
            ];
            for (item, names, maybe, more) in cases {
                let sql = format!("SELECT 1 FROM {item}");
                let scope = Scope::read(&sql, &known);
                let got = &scope.items.iter().find(|i| i.label == "q").unwrap().outputs;
                assert_eq!(got.names, *names, "{item}");
                assert_eq!(got.maybe, *maybe, "{item}");
                assert_eq!(got.more, *more, "{item}");
            }
        }

        #[test]
        fn the_words_of_the_language_are_no_columns() {
            for arg in [
                "1",
                "'secret'",
                "NULL",
                "CURRENT_DATE",
                "$1",
                "now() AT TIME ZONE 'UTC'",
                "'a'::timestamp with time zone",
                "CAST('1' AS double precision)",
                "DATE '2024-01-01' + INTERVAL '1' DAY",
                "timestamp with time zone '2024-01-01'",
                "extract(year FROM now())",
                "double precision '1' + character varying '2'",
                "(SELECT v FROM mine FOR NO KEY UPDATE SKIP LOCKED)",
                "(SELECT v FROM mine FOR KEY SHARE)",
                "(SELECT v FROM mine FOR UPDATE NOWAIT)",
                "(SELECT sum(1) OVER (ORDER BY v ROWS UNBOUNDED PRECEDING EXCLUDE CURRENT ROW) FROM mine)",
                "substring('abc' FROM 1 FOR 2)",
                "trim(BOTH ' ' FROM 'a')",
                "1 IS NOT DISTINCT FROM 2",
                "'a' NOT LIKE 'b' ESCAPE 'c'",
                "CASE WHEN true THEN 1 ELSE NULL END",
                "ARRAY[1, 2]",
                "NOT -1 > 0",
                "(SELECT count(*) FILTER (WHERE v > 'a') FROM mine)",
                "(SELECT rank() OVER (PARTITION BY v ORDER BY v DESC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM mine LIMIT 1)",
                "(SELECT v label FROM mine FETCH FIRST 1 ROW ONLY)",
                "(SELECT v FROM mine ORDER BY v OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY)",
                "(SELECT v FROM mine OFFSET 1 ROWS)",
                "(SELECT max(v) FROM mine LIMIT ALL)",
                "JSON_VALUE('{}', '$.a' RETURNING int NULL ON EMPTY ERROR ON ERROR)",
            ] {
                let got = bound(&format!("SELECT f({arg})"), UNTOLD).unwrap_or_else(|e| panic!("{arg}: {e:?}"));
                assert_eq!(got.args[0].replace("\"mine\".", ""), arg);
            }
            assert_eq!(bound("SELECT f(nowhere)", UNTOLD).err().map(|e| e.0), Some("42703"));
        }

        /// Whose a column is may be told by a `*`; where it is not, the remedy is
        /// said and not that there is none.
        #[test]
        fn a_column_of_a_star_is_told_or_the_call_is_refused() {
            let joined = "SELECT f((SELECT v FROM (SELECT * FROM mine) x JOIN (SELECT * FROM other) y ON y.id = x.id))";
            written(joined, UNTOLD, "(SELECT \"x\".v FROM (SELECT * FROM mine) x JOIN (SELECT * FROM other) y ON y.id = x.id)", &["x", "y"]);
            let unknown = "SELECT f((SELECT v FROM (SELECT * FROM a) x JOIN (SELECT * FROM b) y ON y.id = x.id))";
            assert_eq!(bound(unknown, UNTOLD).err().map(|e| e.0), Some("0A000"));
            // A relation called as an item of the body's own WITH.
            let own = "WITH mine AS (SELECT secret AS v FROM sal) SELECT max(v) FROM mine";
            assert_eq!(bound("SELECT f((SELECT max(v) FROM mine))", own).err().map(|e| e.0), Some("0A000"));
        }

        /// `body` with `__b1` for the one name that [`relabelled`] gave in it.
        fn told(body: String) -> String {
            match body.find("__b") {
                Some(at) => {
                    let name = body[at..at + 19].to_string();
                    assert!(name[3..].bytes().all(|b| b.is_ascii_hexdigit()), "{body}");
                    body.replace(&name, "__b1")
                }
                None => body,
            }
        }

        /// The name given cannot be told from another call's.
        #[test]
        fn a_name_given_to_a_relation_of_the_body_is_another_each_time() {
            let once = || relabelled("SELECT name FROM sal", &[Taken { label: "sal".to_string(), column: false }], &[], &[]);
            let (one, other) = (once(), once());
            assert_ne!(one, other);
            assert_eq!(told(one), told(other));
        }

        /// Any word may be a function's name: what one is given is looked up as
        /// any argument is, and is no list of columns and no relation.
        #[test]
        fn the_arguments_of_a_function_called_as_a_word_of_a_query_are_looked_up() {
            for sql in [
                "SELECT f(using(secret))",
                "SELECT f(update(secret))",
                "SELECT f(upper(using(secret)))",
                "SELECT f(using(secret)) FROM mine",
                "SELECT f((SELECT max(using(secret)) FROM mine))",
                "SELECT f((SELECT max(v) FROM mine WHERE using(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM mine WHERE join(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM mine WHERE update(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM mine WHERE from(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM mine GROUP BY v HAVING from(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM mine JOIN other ON join(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM mine JOIN other ON using(secret) = 'a'))",
                "SELECT f((SELECT max(v) FROM (mine JOIN other ON true AND join(secret) = 'a')))",
                "SELECT f((SELECT max(v) FROM (mine JOIN other ON true AND using(secret) = 'a')))",
                "SELECT f(('a', 'b') IN (SELECT from('a'), secret))",
                "SELECT f(('a', 'b') IN (SELECT 2 * from('a'), secret))",
                "SELECT f(delete('a') || using(secret))",
                "SELECT f(delete('a') || from(secret))",
            ] {
                assert_eq!(bound(sql, BODY).err().map(|e| e.0), Some("42703"), "{sql}");
            }
            // Those of a query are read as before.
            for (arg, want) in [
                ("(SELECT max(v) FROM (mine JOIN other USING (id)))", "(SELECT max(v) FROM (mine JOIN other USING (id)))"),
                ("(SELECT max(v) FROM mine CROSS JOIN (other JOIN seen USING (id)))", "(SELECT max(v) FROM mine CROSS JOIN (other JOIN seen USING (id)))"),
                ("(SELECT max(v) FROM mine JOIN (other JOIN seen USING (id)) o USING (id))", "(SELECT max(v) FROM mine JOIN (other JOIN seen USING (id)) o USING (id))"),
            ] {
                assert_eq!(bound(&format!("SELECT f({arg})"), BODY).unwrap().args, [want]);
            }
            written("SELECT f((SELECT max(id) FROM (SELECT * FROM (mine)) q))", BODY, "(SELECT max(\"q\".id) FROM (SELECT * FROM (mine)) q)", &["q"]);
            written("WITH o AS (SELECT 1) UPDATE mine SET v = f(id)", BODY, "\"mine\".id", &["mine"]);
            written("UPDATE ONLY mine m SET v = f(id)", BODY, "\"m\".id", &["m"]);
            written("DELETE FROM mine USING other WHERE f(v || w) = 'a'", UNTOLD, "\"mine\".v || \"other\".w", &["mine", "other"]);
            written(
                "MERGE INTO mine m USING (SELECT id AS n FROM other) o ON m.id = o.n WHEN MATCHED THEN UPDATE SET v = f(n)",
                UNTOLD,
                "\"o\".n",
                &["o"],
            );
        }

        /// `make_interval(days => 5)` names a parameter by the word, whatever the
        /// body has of that name.
        #[test]
        fn a_parameter_named_in_a_call_is_no_column() {
            for (body, arg, want) in [
                (UNTOLD, "make_interval(days => 5)", "make_interval(days => 5)"),
                (UNTOLD, "make_interval(hours => 1, mins => 2)", "make_interval(hours => 1, mins => 2)"),
                ("SELECT name FROM sal", "make_interval(name => id)", "make_interval(name => \"mine\".id)"),
            ] {
                let got = bound(&format!("SELECT f({arg}) FROM mine"), body).unwrap_or_else(|e| panic!("{arg}: {e:?}"));
                assert_eq!(got.args, [want]);
            }
            for arg in ["make_interval(days => secret)", "make_interval(secret = > 1)", "upper(secret => 'a')", "make_interval(secret >= 1)", "(secret => 'a')"] {
                assert_eq!(bound(&format!("SELECT f({arg})"), BODY).err().map(|e| e.0), Some("42703"), "{arg}");
            }
        }

        /// What an argument brings in by name is not written anew: a column that
        /// is not surely of a relation there may be the body's.
        #[test]
        fn a_column_brought_in_is_surely_of_a_relation_there() {
            let brought = |query: &str| {
                let text = format!("({query})");
                let body = Scope::read(BODY, &known);
                let got = Scope::read(&text, &known).bind("f", &(0..0), &[(0, text.as_str())], &body, Put::Brought);
                got.map(|_| ()).map_err(|e| e.0)
            };
            for query in [
                "SELECT max(secret) FROM (SELECT (id) FROM mine) q",
                "SELECT max(secret) FROM mine, h()",
                "SELECT max(v || secret) FROM mine, h()",
                "SELECT max(secret) FROM mine CROSS JOIN (SELECT (w) FROM other) q",
                "SELECT upper(secret) FROM (SELECT (id) FROM mine) q LIMIT 1",
            ] {
                assert_eq!(brought(query), Err("0A000"), "{query}");
            }
            assert_eq!(brought("SELECT using(secret)"), Err("42703"));
            for query in ["SELECT max(id) FROM mine", "SELECT max(v) FROM mine, h()", "SELECT max(q.id) FROM (SELECT (id) FROM mine) q", "SELECT max(id) FROM (SELECT * FROM mine) q"] {
                assert_eq!(brought(query), Ok(()), "{query}");
            }
        }

        /// A body put beside the relations of a statement names none of their
        /// columns.
        #[test]
        fn a_body_reads_its_own_relations_alone() {
            let put = |body: &str, around: &str| {
                let text = format!("({body})");
                let around = Scope::read(around, &known);
                let got = Scope::read(&text, &known).bind("f", &(0..0), &[(0, text.as_str())], &around, Put::Body);
                got.map(|bound| bound.map_or_else(|| text.clone(), |bound| bound.args.concat())).map_err(|e| e.0)
            };
            for around in ["SELECT f() FROM sal", "DELETE FROM sal RETURNING f()", "UPDATE sal SET name = f()", "SELECT 1 FROM mine, (SELECT f() FROM sal) q"] {
                for body in ["SELECT secret", "SELECT \"secret\"", "SELECT upper(secret)", "SELECT (SELECT secret FROM mine)", "SELECT sal", "SELECT id FROM mine ORDER BY secret"] {
                    assert_eq!(put(body, around), Err("42703"), "{body}: {around}");
                }
                assert_eq!(put("SELECT sal.secret", around), Err("42P01"), "{around}");
                assert_eq!(put("SELECT secret FROM (SELECT (id) FROM mine) q, h()", around), Err("0A000"), "{around}");
                for body in [
                    "SELECT secret FROM sal WHERE id = $1",
                    "SELECT name FROM (SELECT name FROM words) q ORDER BY name",
                    "SELECT (SELECT secret FROM mine WHERE v = name) FROM sal",
                    "SELECT id FROM mine JOIN other USING (id)",
                    "SELECT v AS secret FROM mine ORDER BY secret",
                    "SELECT upper($1), 'secret', now()",
                ] {
                    assert_eq!(put(body, around), Ok(format!("({body})")), "{body}: {around}");
                }
                // One that a relation of its own may have is said to be of it.
                assert_eq!(put("SELECT secret FROM h()", around).as_deref(), Ok("(SELECT \"h\".secret FROM h())"), "{around}");
            }
            assert_eq!(put("SELECT secret", "SELECT f() FROM mine").as_deref(), Ok("(SELECT secret)"));
        }

        #[test]
        fn a_body_gives_up_a_name_the_caller_reads_by() {
            let taken = |label: &str| [Taken { label: label.to_string(), column: false }];
            for (body, label, want) in [
                ("SELECT name FROM sal WHERE id = k", "sal", "SELECT name FROM sal AS __b1 WHERE id = k"),
                ("SELECT s.name FROM sal s WHERE s.id = k", "s", "SELECT __b1.name FROM sal __b1 WHERE __b1.id = k"),
                ("SELECT public.sal.name FROM public.sal", "sal", "SELECT __b1.name FROM public.sal AS __b1"),
                ("SELECT row_to_json(sal) FROM sal", "sal", "SELECT row_to_json(sal) FROM sal AS __b1"),
                ("SELECT sal FROM sal", "sal", "SELECT __b1 FROM sal AS __b1"),
                ("SELECT g FROM generate_series(1, 2) g", "g", "SELECT g FROM generate_series(1, 2) __b1(\"g\")"),
                ("SELECT q.a FROM (SELECT 1 AS a) q", "q", "SELECT __b1.a FROM (SELECT 1 AS a) __b1"),
                ("SELECT name FROM sal WHERE id = k", "mine", "SELECT name FROM sal WHERE id = k"),
            ] {
                let got = told(relabelled(body, &taken(label), &[], &["k".to_string()]));
                let want = want.replace("row_to_json(sal)", "row_to_json(__b1)");
                assert_eq!(got, want, "{body}");
            }
        }
    }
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
