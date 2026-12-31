//! A whole row as a JSON value: `row_to_json(t)`, `to_jsonb(t)`,
//! `json_agg(x)` over a table, a derived table or a `WITH` query, and
//! `row_to_json(ROW(1, 'a'))`.
//!
//! The engine has no composite types, so the row is written as its columns
//! by name, `__rdb_record_json('id', t.id, 'name', t.name)`, where the
//! statement and the catalogue say what the columns are. A row this cannot
//! tell the columns of is left as it was written, and refused further on.
//!
//! So is a row that is a value itself, `SELECT t`, `ROW(a, b)` or `(a, b)`,
//! as `__rdb_record('f1', a, 'f2', b)` (`records`). Where a row is compared
//! with another written one (`(a, b) = (1, 2)`, `IN`), its fields are
//! compared elsewhere, one by one.
//!
//! As PostgreSQL does, a name that is a column's anywhere the call can see
//! is that column, and only otherwise a relation's row.

use crate::core::database::Database;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, shown_spaces, skip_comment, skip_quoted};
use crate::core::rql::views::quote_ident;

/// No enclosing parenthesis, no partner.
pub(super) const NONE: usize = usize::MAX;

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum Kind {
    Word,
    Quoted,
    Open,
    Close,
    Comma,
    Dot,
    Star,
    Other,
}

#[derive(Clone, Copy)]
pub(super) struct Token {
    pub kind: Kind,
    pub start: usize,
    pub end: usize,
    /// The other end of a parenthesis or a bracket.
    pub mate: usize,
    /// The innermost one open around the token.
    pub up: usize,
}

/// A column of a relation.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Column {
    /// What the statement calls it.
    pub(super) name: String,
    /// Its key in the JSON object: what PostgreSQL calls it.
    pub(super) key: String,
    not_null: bool,
    /// A `json` column of a columnar table, which the columnar engine answers
    /// as text: cast back, so that it is a document in the row.
    json: bool,
    /// A stored column's type, as a cast names it, where a field of a row is
    /// asked for.
    ty: Option<String>,
    /// What it is a whole row of.
    row: Option<RowOf>,
}

/// The table or view a row is of, if it is one's, and its columns.
#[derive(Clone, Debug, PartialEq)]
struct RowOf {
    table: Option<String>,
    columns: Vec<Column>,
}

impl Column {
    pub(crate) fn new(name: &str, not_null: bool) -> Self {
        // (`rql::item_names` numbers the unnamed columns of a relation.)
        let unnamed = name.strip_prefix("?column?").is_some_and(|n| n.bytes().all(|b| b.is_ascii_digit()));
        let key = if unnamed { "?column?" } else { super::repeated_names::written(name) };
        Column { name: name.to_string(), key: key.to_string(), not_null, json: false, ty: None, row: None }
    }

    /// The same column under the name `name`, or with PostgreSQL's name `key`.
    pub(super) fn named(self, name: String) -> Self {
        Column { name, ..self }
    }

    pub(super) fn keyed(self, key: &str) -> Self {
        Column { key: key.to_string(), ..self }
    }

    /// The column of `relation`, a name as a statement writes it.
    fn of(&self, relation: &str) -> String {
        format!("{relation}.{}{}", identifier(&self.name), if self.json { "::json" } else { "" })
    }
}

pub(super) type ColumnsOf<'a> = &'a dyn Fn(&str) -> Option<Vec<Column>>;

/// A relation of a `FROM` list.
#[derive(Clone)]
pub(super) struct Relation {
    pub(super) alias: String,
    pub(super) columns: Option<Vec<Column>>,
    /// The table or view it is, by its own name, and what that calls the
    /// columns a list renames (`t AS x(a, b)`).
    pub(super) table: Option<String>,
    pub(super) own: Option<Vec<String>>,
    /// Its first token, and the parenthesis of a derived table.
    pub(super) start: usize,
    pub(super) open: usize,
    lateral: bool,
    pub(super) function: bool,
    /// On the side of an outer join that may have no row.
    missing: bool,
    /// A derived table that always answers one row.
    one_row: bool,
    /// The names a list gives the columns of a function whose columns are not
    /// told here (`generate_series(1, 5) z(s)`): `s` is that column, and not
    /// the row of a table `s` further out.
    listed: Vec<String>,
}

pub(super) struct With {
    pub(super) name: String,
    /// Of a `WITH RECURSIVE`, whose queries may name themselves.
    pub(super) recursive: bool,
    pub(super) names: Option<Vec<String>>,
    pub(super) lo: usize,
    pub(super) hi: usize,
}

/// A row, as the names and values of the record call.
struct Row {
    fields: String,
    /// What is above zero where the row is there, for one an outer join may
    /// leave out.
    present: Option<String>,
}

type Edit = (usize, usize, String);

pub(super) struct Text<'a> {
    pub sql: &'a str,
    pub t: Vec<Token>,
}

pub(super) const CLAUSES: &[&str] = &[
    "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT",
    "INTO",
];

pub(super) const NO_ALIAS: &[&str] = &[
    "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "NATURAL", "USING", "ON", "WHERE", "GROUP", "HAVING", "WINDOW",
    "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "RETURNING", "SET", "TABLESAMPLE", "WITH", "AS",
    "LATERAL",
];

/// Functions in `FROM` that answer one unnamed column, called as the alias.
const ONE_COLUMN: &[&str] = &[
    "generate_series", "unnest", "json_array_elements", "jsonb_array_elements", "json_array_elements_text",
    "jsonb_array_elements_text", "json_object_keys", "jsonb_object_keys", "regexp_split_to_table", "string_to_table",
    "generate_subscripts",
];

/// The most columns a query is taken to answer: `SELECT x.*, x.*` over one
/// like it doubles them at each level, and a short text asked for more than
/// there is memory. The columns of a query with more are not known.
pub(super) const MOST_COLUMNS: usize = 1 << 16;

impl<'a> Text<'a> {
    /// The tokens of `sql`; `None` when its parentheses do not pair up.
    pub(super) fn new(sql: &'a str) -> Option<Self> {
        crate::core::cancel::text_read(sql.len());
        let b = sql.as_bytes();
        let mut t: Vec<Token> = Vec::new();
        let mut open: Vec<usize> = Vec::new();
        let mut i = 0;
        while i < b.len() {
            if b[i].is_ascii_whitespace() {
                i += 1;
                continue;
            }
            if let Some(end) = skip_comment(b, i) {
                i = end.max(i + 1);
                continue;
            }
            let start = i;
            let up = open.last().copied().unwrap_or(NONE);
            if let Some(end) = skip_quoted(b, i) {
                i = end.max(i + 1).min(b.len());
                let kind = if b[start] == b'"' { Kind::Quoted } else { Kind::Other };
                t.push(Token { kind, start, end: i, mate: NONE, up });
                continue;
            }
            let kind = match b[i] {
                b'(' | b'[' => Kind::Open,
                b')' | b']' => Kind::Close,
                b',' => Kind::Comma,
                b'.' => Kind::Dot,
                b'*' => Kind::Star,
                c if is_identifier_byte(c) || c >= 0x80 => {
                    while i < b.len() && (is_identifier_byte(b[i]) || b[i] >= 0x80) {
                        i += 1;
                    }
                    let kind = if c.is_ascii_digit() { Kind::Other } else { Kind::Word };
                    t.push(Token { kind, start, end: i, mate: NONE, up });
                    continue;
                }
                _ => Kind::Other,
            };
            i += 1;
            let here = t.len();
            match kind {
                Kind::Open => {
                    t.push(Token { kind, start, end: i, mate: NONE, up });
                    open.push(here);
                }
                Kind::Close => {
                    let mate = open.pop()?;
                    t[mate].mate = here;
                    t.push(Token { kind, start, end: i, mate, up: t[mate].up });
                }
                _ => t.push(Token { kind, start, end: i, mate: NONE, up }),
            }
        }
        open.is_empty().then_some(Text { sql, t })
    }

    pub(super) fn kind(&self, i: usize) -> Option<Kind> {
        self.t.get(i).map(|t| t.kind)
    }

    pub(super) fn text(&self, i: usize) -> &'a str {
        self.t.get(i).map_or("", |t| &self.sql[t.start..t.end])
    }

    pub(super) fn is(&self, i: usize, word: &str) -> bool {
        self.kind(i) == Some(Kind::Word) && self.text(i).eq_ignore_ascii_case(word)
    }

    pub(super) fn is_any(&self, i: usize, words: &[&str]) -> bool {
        self.kind(i) == Some(Kind::Word) && words.iter().any(|w| self.text(i).eq_ignore_ascii_case(w))
    }

    pub(super) fn paren(&self, i: usize) -> bool {
        self.text(i) == "("
    }

    /// The tokens from `lo` up to `hi`, as written.
    pub(super) fn span(&self, lo: usize, hi: usize) -> &'a str {
        if lo >= hi || hi > self.t.len() { "" } else { &self.sql[self.t[lo].start..self.t[hi - 1].end] }
    }

    /// The token after `i` at its depth.
    pub(super) fn next(&self, i: usize) -> usize {
        match self.t.get(i) {
            Some(t) if t.kind == Kind::Open => t.mate + 1,
            _ => i + 1,
        }
    }

    /// The parts of `lo..hi` between its commas.
    pub(super) fn split(&self, lo: usize, hi: usize) -> Vec<(usize, usize)> {
        let mut out = Vec::new();
        let (mut from, mut i) = (lo, lo);
        while i < hi {
            if self.kind(i) == Some(Kind::Comma) {
                out.push((from, i));
                from = i + 1;
            }
            i = self.next(i);
        }
        if from < hi || !out.is_empty() {
            out.push((from, hi));
        }
        out
    }

    /// The first of `words` in `lo..hi`, at its depth.
    pub(super) fn find(&self, lo: usize, hi: usize, words: &[&str]) -> Option<usize> {
        let mut i = lo;
        while i < hi {
            if self.is_any(i, words)
                && !(i > lo && self.kind(i - 1) == Some(Kind::Dot))
                // `IS DISTINCT FROM`.
                && !(i > lo && self.is(i, "FROM") && self.is(i - 1, "DISTINCT"))
                // `WITHIN GROUP (…)`, and an alias (`AS limit`).
                && !(i > lo && self.is(i, "GROUP") && self.is(i - 1, "WITHIN"))
                && !(i > lo && self.is(i - 1, "AS"))
            {
                return Some(i);
            }
            i = self.next(i);
        }
        None
    }

    /// The identifier at `i`, as the catalogue spells it.
    pub(super) fn name(&self, i: usize) -> Option<String> {
        match self.kind(i)? {
            Kind::Word => Some(self.text(i).to_ascii_lowercase()),
            Kind::Quoted => {
                let t = self.text(i);
                (t.len() >= 2).then(|| t[1..t.len() - 1].replace("\"\"", "\""))
            }
            _ => None,
        }
    }

    /// The ranges around token `at`, innermost first: each one's bounds and
    /// the token in it that is, or holds, `at`.
    pub(super) fn levels(&self, at: usize) -> Vec<(usize, usize, usize)> {
        let mut out = Vec::new();
        let mut at = at;
        loop {
            let up = self.t[at].up;
            if up == NONE {
                out.push((0, self.t.len(), at));
                return out;
            }
            out.push((up + 1, self.t[up].mate, at));
            at = up;
        }
    }

    pub(super) fn opens_query(&self, i: usize) -> bool {
        self.is_any(i, &["SELECT", "VALUES", "INSERT", "UPDATE", "DELETE"])
            || (self.is(i, "WITH") && !self.paren(i + 1))
            || (self.paren(i) && self.opens_query(i + 1))
    }

    /// The `WITH` queries of the query in `lo..hi`, and where its main
    /// statement starts. `None` where there is no query.
    pub(super) fn main(&self, lo: usize, hi: usize) -> Option<(Vec<With>, usize)> {
        // Asked again for each row and each name in the text.
        crate::core::cancel::text_read(hi.saturating_sub(lo));
        let mut i = lo;
        if !self.opens_query(i) {
            // `CREATE TABLE … AS SELECT`, `EXPLAIN SELECT`.
            if lo != 0 || !self.is_any(0, &["CREATE", "EXPLAIN", "DECLARE", "PREPARE"]) {
                return None;
            }
            while i < hi && !(self.kind(i) == Some(Kind::Word) && self.opens_query(i)) {
                i = self.next(i);
            }
            if i >= hi {
                return None;
            }
        }
        let mut with = Vec::new();
        if self.is(i, "WITH") {
            i += 1;
            let recursive = self.is(i, "RECURSIVE");
            if recursive {
                i += 1;
            }
            loop {
                let name = self.name(i)?;
                i += 1;
                let mut names = None;
                if self.paren(i) {
                    names = self.split(i + 1, self.t[i].mate).into_iter().map(|(l, _)| self.name(l)).collect::<Option<Vec<_>>>();
                    i = self.t[i].mate + 1;
                }
                while self.is_any(i, &["AS", "NOT", "MATERIALIZED"]) {
                    i += 1;
                }
                if !self.paren(i) {
                    return None;
                }
                with.push(With { name, recursive, names, lo: i + 1, hi: self.t[i].mate });
                i = self.t[i].mate + 1;
                // (`SEARCH …` and `CYCLE …` too.)
                while i < hi && self.kind(i) != Some(Kind::Comma) && !self.opens_query(i) {
                    i = self.next(i);
                }
                if self.kind(i) != Some(Kind::Comma) {
                    break;
                }
                i += 1;
            }
        }
        (i < hi).then_some((with, i))
    }

    /// The `CONFLICT` of the `ON CONFLICT … DO` of the INSERT at `main`, and
    /// not another name spelled so.
    pub(super) fn conflict(&self, main: usize, hi: usize) -> Option<usize> {
        let mut action = main;
        loop {
            action = self.find(action + 1, hi, &["DO"])?;
            if self.is_any(action + 1, &["NOTHING", "UPDATE"]) {
                break;
            }
        }
        let mut found = None;
        let mut i = main;
        while let Some(at) = self.find(i, action, &["CONFLICT"]) {
            if self.is(at - 1, "ON") {
                found = Some(at);
            }
            i = at + 1;
        }
        found
    }
}

/// A statement being read, and what tells a table's columns.
pub(super) struct Reader<'a> {
    text: Text<'a>,
    columns_of: ColumnsOf<'a>,
    /// The tokens met so far that name a relation or its alias.
    pub(super) names: std::cell::RefCell<std::collections::HashSet<usize>>,
    /// Those of them that name a stored table or view, and no `WITH` query.
    pub(super) stored: std::cell::RefCell<std::collections::HashSet<usize>>,
    /// The item read next is what an UPDATE or a DELETE writes, which is
    /// never a `WITH` query.
    target: std::cell::Cell<bool>,
    /// How deep the query being named is.
    depth: std::cell::Cell<u32>,
    /// By where a pair of parentheses begins, how far it was read for its
    /// clauses, and the last there ([`Reader::clause_of`]).
    clauses: std::cell::RefCell<std::collections::HashMap<usize, (usize, Option<usize>)>>,
    /// Whether the text asks a field of something: `(…).a`.
    fields: bool,
    /// The queries named so far, by their bounds: each is asked for wherever
    /// its name is read. One being named holds `None`, for it may name itself.
    known: std::cell::RefCell<std::collections::HashMap<(usize, usize), Option<Vec<Column>>>>,
}

impl<'a> std::ops::Deref for Reader<'a> {
    type Target = Text<'a>;
    fn deref(&self) -> &Text<'a> {
        &self.text
    }
}

impl<'a> Reader<'a> {
    pub(super) fn new(text: Text<'a>, columns_of: ColumnsOf<'a>) -> Self {
        let fields = text.t.windows(2).any(|pair| pair[0].kind == Kind::Close && pair[1].kind == Kind::Dot);
        Reader {
            text,
            fields,
            columns_of,
            names: Default::default(),
            stored: Default::default(),
            target: Default::default(),
            depth: Default::default(),
            clauses: Default::default(),
            known: Default::default(),
        }
    }

    /// The columns of the table `name`, as the catalogue has them.
    pub(super) fn columns_of(&self, name: &str) -> Option<Vec<Column>> {
        (self.columns_of)(name)
    }

    /// The `WITH` queries of the query in `lo..hi`, and where its main
    /// statement starts.
    pub(super) fn with_queries(&self, lo: usize, hi: usize) -> Option<(Vec<With>, usize)> {
        let (mut with, main) = self.main(lo, hi)?;
        // `INSERT INTO t WITH … SELECT`.
        if self.is(main, "INSERT")
            && let Some(inner) = self.find(main, hi, &["WITH"])
            && let Some((more, _)) = self.main(inner, hi)
        {
            with.extend(more);
        }
        Some((with, main))
    }

    /// Whether token `at` stands in a `WITH` query called `name`.
    pub(super) fn in_query_named(&self, name: &str, at: usize) -> bool {
        self.levels(at).into_iter().any(|(lo, hi, here)| {
            self.with_queries(lo, hi).is_some_and(|(with, _)| with.iter().any(|w| w.name == name && w.lo == here + 1))
        })
    }

    /// The columns of the `WITH` query `name` means at token `at`; the outer
    /// `None` when there is none.
    fn with_query(&self, name: &str, at: usize) -> Option<Option<Vec<Column>>> {
        for (lo, hi, here) in self.levels(at) {
            let Some((with, main)) = self.with_queries(lo, hi) else { continue };
            // One written later is not seen by an earlier one, nor one by
            // itself: `WITH t AS (SELECT * FROM t)` reads the table.
            let seen = |w: &With| w.lo <= here || (w.recursive && w.lo == here + 1) || here >= main;
            let Some(found) = with.iter().rev().find(|w| w.name == name && seen(*w)) else { continue };
            let mut columns = self.query_columns(found.lo, found.hi);
            if let Some(names) = &found.names {
                columns = renamed(columns, names);
            }
            return Some(columns);
        }
        None
    }

    /// What the query in `lo..hi` calls its columns.
    pub(super) fn query_columns(&self, lo: usize, hi: usize) -> Option<Vec<Column>> {
        if self.depth.get() > 32 {
            return None;
        }
        if let Some(known) = self.known.borrow().get(&(lo, hi)) {
            return known.clone();
        }
        self.known.borrow_mut().insert((lo, hi), None);
        self.depth.set(self.depth.get() + 1);
        let out = self.query_columns_now(lo, hi);
        self.depth.set(self.depth.get() - 1);
        self.known.borrow_mut().insert((lo, hi), out.clone());
        out
    }

    fn query_columns_now(&self, lo: usize, hi: usize) -> Option<Vec<Column>> {
        let main = if self.is(lo, "MERGE") { lo } else { self.main(lo, hi)?.1 };
        // The branches of a set operation agree on a type.
        let of_one = self.find(main, hi, &["UNION", "INTERSECT", "EXCEPT"]).is_none();
        if self.paren(main) {
            let mut columns = self.query_columns(main + 1, self.t[main].mate)?;
            if !of_one {
                self.agree(&mut columns, (lo, main, hi));
            }
            return Some(columns);
        }
        if self.is(main, "VALUES") {
            if !self.paren(main + 1) {
                return None;
            }
            let width = self.split(main + 2, self.t[main + 1].mate).len();
            let types = if self.fields { self.values_types(main + 1, width) } else { vec![None; width] };
            let column = |(n, ty): (usize, Option<String>)| Column { ty, ..Column::new(&format!("column{}", n + 1), false) };
            let mut columns: Vec<Column> = types.into_iter().enumerate().map(column).collect();
            if !of_one {
                self.agree(&mut columns, (lo, main, hi));
            }
            return Some(columns);
        }
        let (from, to) = if self.is(main, "SELECT") {
            let from = self.after_quantifier(main + 1);
            (from, self.find(from, hi, CLAUSES).unwrap_or(hi))
        } else {
            (self.find(main, hi, &["RETURNING"])? + 1, hi)
        };
        if from >= to {
            return None;
        }
        let relations = match self.is(main, "MERGE") {
            true => self.merged(main)?,
            false => self.relations(lo, hi, from)?,
        };
        let mut out: Vec<Column> = Vec::new();
        let mut unnamed = 0;
        for (l, h) in self.split(from, to) {
            if l >= h || out.len() > MOST_COLUMNS {
                return None;
            }
            if self.kind(h - 1) == Some(Kind::Star) && (h - l == 1 || self.kind(h - 2) == Some(Kind::Dot)) {
                if h - l == 1 {
                    // A merged column comes first, and once.
                    if self.is(to, "FROM") && self.find(to, hi, &["USING", "NATURAL"]).is_some() {
                        let end = self.find(to + 1, hi, CLAUSES).unwrap_or(hi);
                        out.extend(self.joined_columns(to + 1, end)?);
                        continue;
                    }
                    for r in &relations {
                        out.extend(starred(r)?);
                        if out.len() > MOST_COLUMNS {
                            return None;
                        }
                    }
                } else {
                    if self.kind(h.checked_sub(3)?) == Some(Kind::Close) {
                        return None;
                    }
                    let label = self.name(h - 3)?;
                    out.extend(starred(relations.iter().find(|r| r.alias == label)?)?);
                }
                continue;
            }
            let item = self.span(l, h);
            // (Of one without a name too: a set operation's later parts need none.)
            let (ty, row) = match self.fields {
                true => self.item_type(l, h, &relations),
                false => (None, None),
            };
            match crate::core::rql::cte::stored_label(item).filter(|n| n != "?column?") {
                // A constant's column is called `1` here, which has no name.
                Some(name) if name.eq_ignore_ascii_case(item) && crate::core::rql::join::pg_column_name(item) == "?column?" => {
                    out.push(Column { key: "?column?".to_string(), ty, row, ..Column::new(&name, false) });
                }
                Some(name) => out.push(Column { ty, row, ..Column::new(&name, false) }),
                // As `cte::select_labels` numbers them.
                None => {
                    unnamed += 1;
                    let name = if unnamed == 1 { "?column?".to_string() } else { format!("?column?{unnamed}") };
                    out.push(Column { key: "?column?".to_string(), ty, row, ..Column::new(&name, false) });
                }
            }
        }
        if !of_one {
            self.agree(&mut out, (lo, main, hi));
        }
        Some(out)
    }

    /// The types of `columns`, those of the first part of the set operation at
    /// `main` in the query `lo..hi`, as its parts agree on them: of numbers the
    /// widest, and none where they do not tell. Those of a recursive query are
    /// its first part's, and so are the fields of a row written out, as in
    /// PostgreSQL, which stops at a row of others.
    fn agree(&self, columns: &mut [Column], (lo, main, hi): (usize, usize, usize)) {
        if !self.fields {
            return;
        }
        const OPERATORS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];
        const WIDER: [&str; 3] = ["integer", "bigint", "numeric"];
        let wide = |ty: &str| WIDER.iter().position(|t| *t == ty);
        let named = |ty: Option<String>| {
            ty.map(|ty| match ty.to_ascii_lowercase().as_str() {
                "int" | "int4" => "integer".to_string(),
                "int8" => "bigint".to_string(),
                _ => ty,
            })
        };
        let recursive = self.reads_itself(lo, hi);
        columns.iter_mut().for_each(|c| c.ty = named(c.ty.take()));
        let mut next = self.find(main, hi, OPERATORS);
        while let Some(at) = next {
            let part = at + if self.is_any(at + 1, &["ALL", "DISTINCT"]) { 2 } else { 1 };
            next = self.find(part, hi, OPERATORS);
            let Some(others) = self.query_columns(part, next.unwrap_or(hi)).filter(|others| others.len() == columns.len()) else {
                if !recursive {
                    columns.iter_mut().for_each(|c| c.ty = None);
                }
                continue;
            };
            for (column, other) in columns.iter_mut().zip(others) {
                let ty = named(other.ty);
                column.ty = match (column.ty.take(), ty) {
                    (Some(one), None) if recursive => Some(one),
                    (Some(one), Some(ty)) if one == ty => Some(one),
                    (Some(one), Some(ty)) => match (wide(&one), wide(&ty)) {
                        (Some(a), Some(b)) => Some(WIDER[a.max(b)].to_string()),
                        _ => recursive.then_some(one),
                    },
                    _ => None,
                };
                let (Some(row), Some(other)) = (&mut column.row, other.row) else { continue };
                if row.table.is_some() {
                    continue;
                }
                for (field, other) in row.columns.iter_mut().zip(other.columns) {
                    if other.ty.is_some() && named(other.ty) != named(field.ty.clone()) {
                        field.ty = None;
                    }
                }
            }
        }
    }

    /// Whether the query in `lo..hi` is one of a `WITH RECURSIVE` that names
    /// itself.
    fn reads_itself(&self, lo: usize, hi: usize) -> bool {
        self.levels(lo).into_iter().any(|(l, h, _)| {
            self.with_queries(l, h).is_some_and(|(with, _)| {
                let own = with.iter().find(|w| w.recursive && w.lo == lo);
                own.is_some_and(|w| (lo..hi).any(|i| self.name(i).is_some_and(|name| name == w.name)))
            })
        })
    }

    /// What the select item in `l..h` is a whole row of: a relation of its
    /// query, or a column that is one.
    fn row_item(&self, l: usize, h: usize) -> Option<RowOf> {
        if !self.fields {
            return None;
        }
        let named = matches!(self.kind(h - 1), Some(Kind::Word | Kind::Quoted));
        let end = match h - l {
            _ if h - l > 2 && self.is(h - 2, "AS") => h - 2,
            // `t x`, `q.r x`.
            2 | 4 if named && self.kind(h - 2) != Some(Kind::Dot) => h - 1,
            _ => h,
        };
        if let Some(row) = self.row_column(l, end) {
            return Some(row);
        }
        if end != l + 1 {
            return None;
        }
        let r = self.whole_relation(l, end)?;
        Some(RowOf { table: r.table, columns: r.columns? })
    }

    /// The source and the target of the `MERGE` at `main`, in the order `*`
    /// gives them after its `RETURNING`.
    fn merged(&self, main: usize) -> Option<Vec<Relation>> {
        let mut target = Vec::new();
        self.target.set(true);
        let next = self.item(main + if self.is(main + 1, "INTO") { 2 } else { 1 }, &mut target, true);
        self.target.set(false);
        let using = Some(next?).filter(|&n| self.is(n, "USING"))?;
        let mut all = Vec::new();
        let next = self.item(using + 1, &mut all, true)?;
        if !self.is(next, "ON") {
            return None;
        }
        all.extend(target);
        Some(all)
    }

    /// The type of the select item in `l..h`, whose query reads `relations`,
    /// and what it is a whole row of.
    fn item_type(&self, l: usize, h: usize, relations: &[Relation]) -> (Option<String>, Option<RowOf>) {
        let mut row = self.row_item(l, h);
        // (A MERGE's relations are no FROM list's.)
        let end = self.item_end(l, h);
        if row.is_none() && end == l + 1 && !relations.is_empty() {
            row = self.row_of_merge(l, relations);
        }
        if row.is_none() {
            row = self.written_out(l, end, relations);
        }
        (if row.is_none() { self.value_type(l, end, relations) } else { None }, row)
    }

    /// Where the item in `l..h` ends without its alias.
    fn item_end(&self, l: usize, h: usize) -> usize {
        let named = matches!(self.kind(h - 1), Some(Kind::Word | Kind::Quoted));
        match h - l {
            _ if h - l > 2 && self.is(h - 2, "AS") => h - 2,
            // `t x`, `q.r x`, `ROW(1) x`.
            2 if named && self.kind(h - 2) != Some(Kind::Dot) => h - 1,
            4 if named && self.kind(h - 3) == Some(Kind::Dot) => h - 1,
            n if n > 2 && named && self.kind(h - 2) == Some(Kind::Close) => h - 1,
            _ => h,
        }
    }

    /// The row that the name at `at` in the `RETURNING` of a `MERGE` is: one of
    /// `relations`, or `old` and `new` of the last of them, its target.
    fn row_of_merge(&self, at: usize, relations: &[Relation]) -> Option<RowOf> {
        let merges = self.levels(at).first().is_some_and(|&(lo, _, _)| self.is(lo, "MERGE"));
        let name = self.name(at).filter(|_| merges)?;
        if relations.iter().any(|r| r.columns.as_ref().is_none_or(|columns| columns.iter().any(|c| c.name == name))) {
            return None;
        }
        let written = || relations.last().filter(|_| name == "old" || name == "new");
        let r = relations.iter().find(|r| r.alias == name).or_else(written)?;
        Some(RowOf { table: r.table.clone(), columns: r.columns.clone()? })
    }

    /// What the row written out in `lo..hi` has for fields, by their places:
    /// `ROW(1, 'a')`, `(1, 'a')`, and the call either has become.
    fn written_out(&self, lo: usize, hi: usize, relations: &[Relation]) -> Option<RowOf> {
        crate::core::stack_limit::must();
        let call = self.is(lo, "__rdb_record");
        let open = if call || self.is(lo, "ROW") { lo + 1 } else { lo };
        if lo >= hi || !self.paren(open) || self.t[open].mate + 1 != hi || self.opens_query(open + 1) {
            return None;
        }
        let items = self.split(open + 1, self.t[open].mate);
        if open == lo && items.len() < 2 {
            return self.written_out(lo + 1, hi - 1, relations);
        }
        let mut columns = Vec::with_capacity(items.len());
        let mut names = items.iter().step_by(2).map(|&(l, h)| self.span(l, h));
        let values: Vec<(usize, usize)> = if call { items.iter().skip(1).step_by(2).copied().collect() } else { items.clone() };
        for (l, h) in values {
            if l >= h {
                return None;
            }
            // (`ROW(t.*)` has more fields than are written.)
            if self.kind(h - 1) == Some(Kind::Star) {
                return None;
            }
            let name = match call {
                true => names.next()?.strip_prefix('\'')?.strip_suffix('\'')?.replace("''", "'"),
                false => format!("f{}", columns.len() + 1),
            };
            let row = self.written_out(l, h, relations);
            let ty = if row.is_none() { self.value_type(l, h, relations) } else { None };
            columns.push(Column { ty, row, ..Column::new(&name, false) });
        }
        Some(RowOf { table: None, columns })
    }

    /// The types of the `width` columns of a `VALUES` whose first row opens at
    /// `open`, of each that its rows agree on: of numbers the widest, and a
    /// `NULL` is of any.
    fn values_types(&self, open: usize, width: usize) -> Vec<Option<String>> {
        let wide = |ty: &str| ["integer", "bigint", "numeric"].iter().position(|t| *t == ty);
        let mut types: Vec<Option<String>> = vec![None; width];
        let mut told = vec![true; width];
        let mut row = open;
        while self.paren(row) {
            let values = self.split(row + 1, self.t[row].mate);
            if values.len() != width {
                return vec![None; width];
            }
            for (n, (l, h)) in values.into_iter().enumerate() {
                if h == l + 1 && self.is(l, "NULL") {
                    continue;
                }
                let Some(ty) = self.value_type(l, h, &[]) else {
                    told[n] = false;
                    continue;
                };
                match &types[n] {
                    None => types[n] = Some(ty),
                    Some(had) if *had == ty => {}
                    Some(had) => match (wide(had), wide(&ty)) {
                        (Some(a), Some(b)) if a < b => types[n] = Some(ty),
                        (Some(_), Some(_)) => {}
                        _ => told[n] = false,
                    },
                }
            }
            row = self.t[row].mate + 1;
            if self.kind(row) != Some(Kind::Comma) {
                break;
            }
            row += 1;
        }
        types.into_iter().zip(told).map(|(ty, told)| told.then(|| ty.unwrap_or_else(|| "text".into()))).collect()
    }

    /// The type of the value in `lo..hi`, where its text tells it: a constant,
    /// a cast, or a column of `relations`.
    fn value_type(&self, lo: usize, hi: usize, relations: &[Relation]) -> Option<String> {
        if lo >= hi {
            return None;
        }
        if self.is(lo, "CAST") && self.paren(lo + 1) && self.t[lo + 1].mate + 1 == hi {
            let at = self.find(lo + 2, hi - 1, &["AS"])?;
            return Some(self.span(at + 1, hi - 1).to_string());
        }
        // `x::t`, `(…)::t`, `f(…)::t`: what a cast is of ends before it.
        let mut end = lo;
        if self.paren(end) {
            end = self.t[end].mate + 1;
        } else {
            while end + 2 < hi && self.kind(end + 1) == Some(Kind::Dot) {
                end += 2;
            }
            end += 1;
            if end < hi && self.paren(end) {
                end = self.t[end].mate + 1;
            }
        }
        let mut cast = None;
        while end + 2 < hi && self.text(end) == ":" && self.text(end + 1) == ":" {
            let from = end + 2;
            end = from + 1;
            while end < hi
                && (matches!(self.kind(end), Some(Kind::Dot | Kind::Open))
                    || self.kind(end - 1) == Some(Kind::Dot)
                    || self.is_any(end, &["VARYING", "PRECISION", "WITH", "WITHOUT", "TIME", "ZONE"]))
            {
                end = self.next(end);
            }
            cast = Some(self.span(from, end).to_string());
        }
        if cast.is_some() {
            return cast.filter(|_| end == hi);
        }
        let text = self.span(lo, hi);
        if text.starts_with('\'') {
            return (crate::core::sql_scan::quoted_end(text.as_bytes(), 0, b'\'') == text.len()).then(|| "text".to_string());
        }
        let digits = text.strip_prefix('-').unwrap_or(text);
        if digits.starts_with(|c: char| c.is_ascii_digit()) {
            let whole = digits.bytes().all(|b| b.is_ascii_digit());
            let decimal = digits.bytes().all(|b| b.is_ascii_digit() || b == b'.') && digits.matches('.').count() == 1;
            return match (whole, text.parse::<i64>()) {
                (true, Ok(n)) if i32::try_from(n).is_ok() => Some("integer".into()),
                (true, Ok(_)) => Some("bigint".into()),
                (true, Err(_)) => Some("numeric".into()),
                _ => decimal.then(|| "numeric".into()),
            };
        }
        if self.is_any(lo, &["TRUE", "FALSE"]) && hi == lo + 1 {
            return Some("boolean".into());
        }
        let (label, name) = match hi - lo {
            1 => (None, self.name(lo)?),
            3 if self.kind(lo + 1) == Some(Kind::Dot) => (Some(self.name(lo)?), self.name(lo + 2)?),
            _ => return None,
        };
        let mut found = None;
        for r in relations.iter().filter(|r| label.as_ref().is_none_or(|label| r.alias == *label)) {
            // One whose columns are not known may have it.
            if let Some(column) = r.columns.as_ref()?.iter().find(|c| c.name == name) {
                if found.is_some() {
                    return None;
                }
                found = Some(column.ty.clone()?);
            }
        }
        found
    }

    /// What the column `c` or `q.c` in `lo..hi` is a whole row of.
    fn row_column(&self, lo: usize, hi: usize) -> Option<RowOf> {
        if !self.fields {
            return None;
        }
        let (label, name) = match hi.checked_sub(lo)? {
            1 => (None, self.name(lo)?),
            3 if self.kind(lo + 1) == Some(Kind::Dot) => (Some(self.name(lo)?), self.name(lo + 2)?),
            _ => return None,
        };
        for (l, h, here) in self.levels(lo) {
            let Some(relations) = self.relations(l, h, here) else { continue };
            for r in relations.iter().filter(|r| label.as_ref().is_none_or(|label| r.alias == *label)) {
                match r.columns.as_ref()?.iter().find(|c| c.name == name) {
                    Some(column) => return column.row.clone(),
                    None if label.is_some() => return None,
                    None => {}
                }
            }
        }
        None
    }

    /// `(r).c` and `(r).*` of a column `r` that is a whole row: its fields by
    /// their places, each of its column's type.
    fn field_of_column(&self, open: usize, close: usize, row: &RowOf) -> Option<Edit> {
        let value = self.span(open + 1, close);
        let field = |n: usize, c: &Column| {
            let Some(ty) = &c.ty else {
                refuse("0A000", format!("the type of the field \"{}\" is not known here: write a cast where the row is made", c.name));
                return None;
            };
            Some(format!("CAST(__rdb_record_field({value}, {}) AS {ty})", n + 1))
        };
        let last = close + 2;
        if self.kind(last) == Some(Kind::Star) {
            // An item of the select list, which each field is then.
            self.label_place(open, last)?;
            let list = row.columns.iter().enumerate().map(|(n, c)| Some(format!("{} AS {}", field(n, c)?, quote_ident(&c.name))));
            return Some(self.replaced(open, last + 1, list.collect::<Option<Vec<_>>>()?.join(", ")));
        }
        let name = self.name(last)?;
        let Some((n, column)) = row.columns.iter().enumerate().find(|(_, c)| c.name == name) else {
            let message = match &row.table {
                Some(table) => format!("column \"{name}\" not found in data type {}", identifier(table)),
                None => format!("could not identify column \"{name}\" in record data type"),
            };
            refuse("42703", message);
            return None;
        };
        let value = field(n, column)?;
        Some(match self.label_place(open, last) {
            // (A cast of it keeps its name.)
            Some(at) => (self.t[open].start, at, format!("{value}{} AS {}", &self.sql[self.t[last].end..at], quote_ident(&name))),
            None => self.replaced(open, last + 1, value),
        })
    }

    /// What `*` gives of the `FROM` list in `lo..hi`: of each join the columns
    /// `USING` or `NATURAL` merges, then the others of its two sides.
    fn joined_columns(&self, lo: usize, hi: usize) -> Option<Vec<Column>> {
        let mut out: Vec<Column> = Vec::new();
        // The columns of the joins read so far of the comma's item.
        let mut left: Vec<Column> = Vec::new();
        let (mut wanted, mut natural) = (true, false);
        let mut i = lo;
        while i < hi {
            if self.kind(i) == Some(Kind::Comma) {
                out.append(&mut left);
                (wanted, natural) = (true, false);
                i += 1;
            } else if self.joins(i) {
                natural |= self.is(i, "NATURAL");
                wanted |= self.is(i, "JOIN");
                i += 1;
            } else if wanted {
                let mut read = Vec::new();
                i = self.item(i, &mut read, false)?;
                let [relation] = read.as_slice() else { return None };
                let mut right = starred(relation)?;
                right.iter_mut().for_each(|c| c.not_null = false);
                let merged: Vec<String> = if natural {
                    left.iter().filter(|c| right.iter().any(|d| d.name == c.name)).map(|c| c.name.clone()).collect()
                } else if self.is(i, "USING") && self.paren(i + 1) {
                    let names = self.split(i + 2, self.t[i + 1].mate).into_iter().map(|(l, _)| self.name(l)).collect::<Option<Vec<_>>>()?;
                    i = self.t[i + 1].mate + 1;
                    names
                } else {
                    Vec::new()
                };
                let mut both = Vec::with_capacity(left.len() + right.len());
                for name in &merged {
                    both.push(left.iter().find(|c| c.name == *name)?.clone());
                }
                both.extend(left.drain(..).chain(right).filter(|c| !merged.contains(&c.name)));
                left = both;
                (wanted, natural) = (false, false);
            } else {
                i = self.next(i);
            }
        }
        out.append(&mut left);
        Some(out)
    }

    /// Past `ALL`, `DISTINCT` and `DISTINCT ON (…)`.
    fn after_quantifier(&self, i: usize) -> usize {
        after_quantifier(&self.text, i)
    }

    /// Whether the query in `lo..hi` answers one row whatever it reads: an
    /// aggregate over all of it, or no `FROM`.
    fn answers_one_row(&self, lo: usize, hi: usize) -> bool {
        let Some((_, main)) = self.main(lo, hi) else { return false };
        if !self.is(main, "SELECT")
            || self.find(main, hi, &["GROUP", "HAVING", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]).is_some()
        {
            return false;
        }
        // `unnest(…)` answers as many as it has.
        if (main..hi).any(|i| self.is_any(i, ONE_COLUMN) && self.paren(i + 1)) {
            return false;
        }
        let Some(from) = self.find(main, hi, &["FROM"]) else { return self.find(main, hi, &["WHERE"]).is_none() };
        const AGGREGATES: &[&str] = &[
            "count", "sum", "avg", "min", "max", "json_agg", "jsonb_agg", "array_agg", "string_agg", "bool_and", "bool_or",
            "json_object_agg", "jsonb_object_agg",
        ];
        (main..from).any(|i| {
            self.is_any(i, AGGREGATES)
                && self.paren(i + 1)
                && !self.is(self.t[i + 1].mate + 1, "OVER")
                // Not one of a subquery in the list.
                && self.levels(i).iter().take_while(|l| l.0 != lo).all(|l| !self.opens_query(l.0))
        })
    }

    /// The relations token `at` of the query in `lo..hi` sees there. `None`
    /// where there is no query.
    pub(super) fn relations(&self, lo: usize, hi: usize, at: usize) -> Option<Vec<Relation>> {
        let (_, main) = self.main(lo, hi)?;
        if at < main {
            return Some(Vec::new());
        }
        if self.is(main, "INSERT") {
            let conflict = self.conflict(main, hi);
            let returning = self.find(main, hi, &["RETURNING"]);
            if conflict.is_some_and(|c| at > c) || returning.is_some_and(|r| at > r) {
                return self.insert_target(main + 2).map(|r| vec![r]);
            }
            let end = conflict.map(|c| c - 1).or(returning).unwrap_or(hi);
            // `VALUES (…)` reads nothing but its subqueries.
            let Some(source) = self.find(main, end, &["SELECT", "WITH"]) else { return Some(Vec::new()) };
            return if at < source { Some(Vec::new()) } else { self.relations(source, end, at) };
        }
        if self.is_any(main, &["UPDATE", "DELETE"]) {
            let mut out = Vec::new();
            let update = self.is(main, "UPDATE");
            self.target.set(true);
            let next = self.item(main + if update { 1 } else { 2 }, &mut out, false);
            self.target.set(false);
            let next = next?;
            let from = if update { self.find(next, hi, &["FROM"]) } else { Some(next).filter(|&n| self.is(n, "USING")) };
            if let Some(from) = from {
                let end = self.find(from + 1, hi, &["WHERE", "RETURNING"]).unwrap_or(hi);
                out.extend(self.from_list(from + 1, end)?);
                return Some(self.seen(out, from, end, at));
            }
            return Some(out);
        }
        // (`(SELECT …) UNION SELECT …` too.)
        if !self.is(main, "SELECT") && !self.paren(main) {
            return Some(Vec::new());
        }
        // The branch of a set operation.
        let (mut from, mut to) = (main, hi);
        let mut i = main;
        while let Some(k) = self.find(i, hi, &["UNION", "INTERSECT", "EXCEPT"]) {
            if k > at {
                to = k;
                break;
            }
            from = k + 1;
            i = k + 1;
        }
        while self.is_any(from, &["ALL", "DISTINCT"]) {
            from += 1;
        }
        if !self.is(from, "SELECT") {
            return Some(Vec::new());
        }
        let Some(list) = self.find(from, to, &["FROM"]) else { return Some(Vec::new()) };
        let end = self.find(list + 1, to, CLAUSES).unwrap_or(to);
        Some(self.seen(self.from_list(list + 1, end)?, list, end, at))
    }

    /// Those of a `FROM` list (between tokens `list` and `end`) that `at`
    /// sees: all from outside it; in it, those written before, and none from
    /// a derived table that is not lateral.
    fn seen(&self, mut all: Vec<Relation>, list: usize, end: usize, at: usize) -> Vec<Relation> {
        if at <= list || at >= end {
            return all;
        }
        if let Some(own) = all.iter().find(|r| r.open == at).cloned() {
            if !own.lateral {
                return Vec::new();
            }
            all.retain(|r| r.start < own.start);
            return all;
        }
        // In the parentheses of a join, those in them: `(a JOIN b ON …)`.
        let to = if self.kind(at) == Some(Kind::Open) { self.t[at].mate } else { at };
        all.retain(|r| r.start < to);
        all
    }

    /// The columns the `*` at token `star` of a select list stands for, each
    /// with its relation's name and whether that is a stored table. `None`
    /// where they are not known, or a join merges some of them.
    pub(super) fn behind_star(&self, star: usize) -> Option<Vec<(String, bool, String)>> {
        let of = if star >= 2 && self.kind(star - 1) == Some(Kind::Dot) { Some(self.name(star - 2)?) } else { None };
        let (lo, hi, _) = self.levels(star).into_iter().next()?;
        let mut relations = self.relations(lo, hi, star)?;
        match of {
            Some(label) => {
                relations = vec![relations.into_iter().find(|r| r.alias == label)?];
            }
            None => {
                let from = self.find(star + 1, hi, &["FROM"])?;
                let end = self.find(from + 1, hi, CLAUSES).unwrap_or(hi);
                if (from..end).any(|i| self.is_any(i, &["USING", "NATURAL"])) {
                    return None;
                }
            }
        }
        let mut out = Vec::new();
        for r in relations {
            for c in r.columns? {
                if c.key == "?column?" || out.len() > MOST_COLUMNS {
                    return None;
                }
                out.push((r.alias.clone(), r.table.is_some(), c.name));
            }
        }
        Some(out)
    }

    /// The table of an `INSERT INTO`, its name at `i`.
    pub(super) fn insert_target(&self, i: usize) -> Option<Relation> {
        let start = i;
        let mut i = i;
        let mut alias = self.name(i)?;
        while self.kind(i + 1) == Some(Kind::Dot) {
            i += 2;
            alias = self.name(i)?;
        }
        let columns = (self.columns_of)(&alias);
        let table = Some(alias.clone());
        self.names.borrow_mut().extend(start..=i);
        self.stored.borrow_mut().extend(start..=i);
        if self.is(i + 1, "AS") {
            alias = self.name(i + 2)?;
            self.names.borrow_mut().insert(i + 2);
        }
        Some(Relation { alias, columns, table, own: None, start, open: NONE, lateral: false, function: false, missing: false, one_row: false, listed: Vec::new() })
    }

    pub(super) fn joins(&self, i: usize) -> bool {
        self.is_any(i, &["JOIN", "INNER", "CROSS", "NATURAL"]) || (self.is_any(i, &["LEFT", "RIGHT", "FULL"]) && !self.paren(i + 1))
    }

    fn from_list(&self, lo: usize, hi: usize) -> Option<Vec<Relation>> {
        let mut out: Vec<Relation> = Vec::new();
        let mut i = lo;
        // Where the comma's item starts, and the sides of the join being read.
        let mut group = 0;
        let (mut left, mut right) = (false, false);
        let mut wanted = true;
        while i < hi {
            if self.kind(i) == Some(Kind::Comma) {
                group = out.len();
                wanted = true;
                (left, right) = (false, false);
                i += 1;
            } else if self.joins(i) {
                left |= self.is_any(i, &["LEFT", "FULL"]);
                right |= self.is_any(i, &["RIGHT", "FULL"]);
                if self.is(i, "JOIN") {
                    if right {
                        out[group..].iter_mut().for_each(|r| r.missing = true);
                    }
                    wanted = true;
                }
                i += 1;
            } else if wanted {
                let before = out.len();
                i = self.item(i, &mut out, left)?;
                let always = self.is(i, "ON") && self.is(i + 1, "TRUE") && (i + 2 >= hi || self.kind(i + 2) == Some(Kind::Comma) || self.joins(i + 2));
                if always && out.len() == before + 1 && out[before].one_row {
                    out[before].missing = false;
                }
                wanted = false;
                (left, right) = (false, false);
            } else {
                // `ON …`, `USING (…)`, `TABLESAMPLE …`.
                i = self.next(i);
            }
        }
        Some(out)
    }

    /// The item of a `FROM` list at `i`, put at the end of `out`; the token
    /// after it.
    pub(super) fn item(&self, i: usize, out: &mut Vec<Relation>, missing: bool) -> Option<usize> {
        let start = i;
        let mut i = i;
        let lateral = self.is(i, "LATERAL");
        while self.is_any(i, &["LATERAL", "ONLY"]) {
            i += 1;
        }
        // How many columns the function in `FROM` has, where they are more
        // than one: a lone one's row is its value.
        let mut width = None;
        let mut r =
            Relation { alias: String::new(), columns: None, table: None, own: None, start, open: NONE, lateral, function: false, missing, one_row: false, listed: Vec::new() };
        if self.paren(i) {
            let mate = self.t[i].mate;
            if !self.opens_query(i + 1) {
                let mut inner = self.from_list(i + 1, mate)?;
                inner.iter_mut().for_each(|r| r.missing |= missing);
                out.extend(inner);
                return Some(mate + 1);
            }
            r.open = i;
            r.columns = self.query_columns(i + 1, mate);
            r.one_row = self.answers_one_row(i + 1, mate);
            i = mate + 1;
        } else {
            let first = i;
            let mut name = self.name(i)?;
            let mut schema = None;
            while self.kind(i + 1) == Some(Kind::Dot) {
                schema = Some(name);
                i += 2;
                name = self.name(i)?;
            }
            i += 1;
            let name_end = i;
            self.names.borrow_mut().extend(first..name_end);
            if self.paren(i) {
                r.function = true;
                let arrays = if name == "unnest" { self.split(i + 1, self.t[i].mate).len() } else { 1 };
                i = self.t[i].mate + 1;
                let ordinality = self.is(i, "WITH") && self.is(i + 1, "ORDINALITY");
                if ordinality {
                    i += 2;
                }
                if matches!(name.as_str(), "json_each" | "jsonb_each" | "json_each_text" | "jsonb_each_text") && !ordinality {
                    r.columns = Some(vec![Column::new("key", false), Column::new("value", false)]);
                    width = Some(2);
                }
                r.one_row = ONE_COLUMN.contains(&name.as_str()) && !ordinality;
                if ONE_COLUMN.contains(&name.as_str()) {
                    width = Some(arrays + usize::from(ordinality)).filter(|&n| n > 1);
                }
            } else {
                if self.kind(i) == Some(Kind::Star) {
                    i += 1;
                }
                let with = if schema.is_none() && !self.target.take() { self.with_query(&name, start) } else { None };
                r.columns = match (schema.as_deref(), with) {
                    (Some("information_schema" | "pg_catalog"), _) => None,
                    (_, Some(columns)) => columns,
                    (_, None) => {
                        r.table = Some(name.clone());
                        self.stored.borrow_mut().extend(first..name_end);
                        (self.columns_of)(&name)
                    }
                };
            }
            r.alias = name;
        }
        let named = self.is(i, "AS");
        if named {
            i += 1;
        }
        if named || self.kind(i) == Some(Kind::Quoted) || (self.kind(i) == Some(Kind::Word) && !self.is_any(i, NO_ALIAS)) {
            if let Some(alias) = self.name(i) {
                r.alias = alias;
                self.names.borrow_mut().insert(i);
                i += 1;
            }
            if self.paren(i) {
                self.names.borrow_mut().extend(i + 1..self.t[i].mate);
                let list = self.split(i + 1, self.t[i].mate);
                let names = list.iter().map(|&(l, _)| self.name(l)).collect::<Option<Vec<_>>>()?;
                // `AS j(a int, b text)`: all the columns of a record function.
                let defined = !list.is_empty() && list.iter().all(|&(l, h)| h > l + 1);
                if r.table.is_some() {
                    r.own = r.columns.as_ref().map(|c| c.iter().map(|c| c.name.clone()).collect());
                }
                r.columns = if !r.function {
                    renamed(r.columns.take(), &names)
                } else if defined || width == Some(names.len()) {
                    Some(names.iter().map(|n| Column::new(n, false)).collect())
                } else {
                    r.listed = names;
                    None
                };
                r.one_row &= !r.function;
                i = self.t[i].mate + 1;
            }
        }
        // A function of one column: its name is the alias.
        if r.function {
            if r.one_row {
                r.columns = Some(vec![Column::new(&r.alias, false)]);
            }
            r.one_row = false;
        }
        out.push(r);
        Some(i)
    }

    /// The relation `name` stands for at token `at`. With `column_first`, not
    /// where some column there has the name, or one might.
    pub(super) fn relation(&self, name: &str, at: usize, column_first: bool) -> Option<Relation> {
        let mut found = None;
        for (lo, hi, here) in self.levels(at) {
            let Some(relations) = self.relations(lo, hi, here) else { continue };
            for r in relations {
                if column_first {
                    match &r.columns {
                        Some(columns) if columns.iter().any(|c| c.name == name) => return None,
                        None if !r.function || r.alias == name || r.listed.iter().any(|n| n == name) => return None,
                        _ => {}
                    }
                }
                if found.is_none() && r.alias == name {
                    found = Some(r);
                }
            }
        }
        found.or_else(|| self.written_row(name, at))
    }

    /// `old` or `new` in the `RETURNING` of a write: the row of its table as
    /// it was or as it is, which may not be there.
    fn written_row(&self, name: &str, at: usize) -> Option<Relation> {
        if name != "old" && name != "new" {
            return None;
        }
        self.levels(at).into_iter().find_map(|(lo, hi, here)| {
            let (_, main) = self.main(lo, hi)?;
            let returning = self.is_any(main, &["INSERT", "UPDATE", "DELETE"]).then(|| self.find(main, hi, &["RETURNING"])).flatten()?;
            let target = self.relations(lo, hi, here).filter(|_| here > returning)?.into_iter().next()?;
            Some(Relation { alias: name.to_string(), missing: true, ..target })
        })
    }

    fn row_of(&self, r: &Relation) -> Option<Row> {
        let columns = r.columns.as_ref().filter(|c| !c.is_empty())?;
        // Two columns of one name have no reference that tells them apart.
        let mut names = std::collections::HashSet::with_capacity(columns.len());
        if !columns.iter().all(|c| names.insert(c.name.as_str())) {
            return None;
        }
        let relation = identifier(&r.alias);
        let value = |c: &Column| format!("{relation}.{}", identifier(&c.name));
        let fields = columns.iter().map(|c| format!("{}, {}", key(&c.key), c.of(&relation))).collect::<Vec<_>>().join(", ");
        let present = r.missing.then(|| {
            let told = match columns.iter().find(|c| c.not_null) {
                Some(c) => value(c),
                None => columns.iter().map(value).collect::<Vec<_>>().join(", "),
            };
            format!("num_nonnulls({told})")
        });
        Some(Row { fields, present })
    }

    /// The value in `lo..hi` as a row, when it is one, for its JSON.
    fn row(&self, lo: usize, hi: usize) -> Option<Row> {
        self.row_with(lo, hi, false)
    }

    /// [`Self::row`]; a row among its fields is a JSON value, or with
    /// `records` a record.
    fn row_with(&self, lo: usize, hi: usize, records: bool) -> Option<Row> {
        crate::core::stack_limit::must();
        if lo >= hi {
            return None;
        }
        if self.paren(lo) && self.t[lo].mate == hi - 1 {
            if self.is(lo + 1, "SELECT") {
                return self.row_of_items(lo + 1, hi - 1);
            }
            if self.opens_query(lo + 1) {
                return None;
            }
            // `(1, 'a')` is `ROW(1, 'a')`.
            return if self.split(lo + 1, hi - 1).len() > 1 { self.constructed(lo + 1, hi - 1, records) } else { self.row_with(lo + 1, hi - 1, records) };
        }
        if self.is(lo, "ROW") && self.paren(lo + 1) && self.t[lo + 1].mate == hi - 1 {
            return self.constructed(lo + 2, hi - 1, records);
        }
        self.row_of(&self.whole_relation(lo, hi)?)
    }

    /// The relation whose whole row `t` or `t.*` in `lo..hi` is.
    fn whole_relation(&self, lo: usize, hi: usize) -> Option<Relation> {
        if let Some(r) = self.starred_relation(lo, hi) {
            return Some(r);
        }
        if hi != lo + 1 || self.is_any(lo, &["NULL", "TRUE", "FALSE"]) {
            return None;
        }
        self.relation(&self.name(lo)?, lo, true)
    }

    /// Where the query around token `at` starts.
    fn query_around(&self, at: usize) -> Option<usize> {
        self.levels(at).into_iter().find(|l| self.main(l.0, l.1).is_some()).map(|l| l.0)
    }

    /// `count(t)` and `count(DISTINCT t)`, the call at `i`: the rows that are
    /// there, which is all but those an outer join left out.
    fn counted(&self, i: usize) -> Option<Edit> {
        let (first, close) = (i + 2, self.t[i + 1].mate);
        let distinct = self.is(first, "DISTINCT");
        let lo = if distinct || self.is(first, "ALL") { first + 1 } else { first };
        let r = self.whole_relation(lo, close)?;
        // Of a query further out it is that one's aggregate.
        if self.query_around(r.start) != self.query_around(i) {
            return None;
        }
        if distinct {
            return Some(self.replaced(lo, close, format!("to_jsonb({})", value_call(&self.row_of(&r)?, false))));
        }
        // A function's lone column counts where it is not NULL.
        if r.function && r.columns.is_none() {
            return None;
        }
        if !r.missing {
            return Some(self.replaced(first, close, "*".to_string()));
        }
        let told = match r.columns.as_ref()?.iter().find(|c| c.not_null) {
            Some(c) => c.of(&identifier(&r.alias)),
            None => format!("nullif({}, 0)", self.row_of(&r)?.present?),
        };
        Some(self.replaced(first, close, told))
    }

    /// `t IS NULL` and `t IS NOT NULL`, the `IS` at `i`: whether every column
    /// of the row is NULL, and whether none is.
    fn row_is_null(&self, i: usize) -> Option<Edit> {
        let not = self.is(i + 1, "NOT");
        let null = i + 1 + usize::from(not);
        if !self.is(null, "NULL") || i == 0 {
            return None;
        }
        let mut lo = i - 1;
        if self.kind(lo) == Some(Kind::Star) {
            lo = lo.checked_sub(2)?;
        }
        while lo >= 2 && self.kind(lo - 1) == Some(Kind::Dot) {
            // (`t.a IS NULL` is a column's.)
            if self.kind(i - 1) != Some(Kind::Star) {
                return None;
            }
            lo -= 2;
        }
        let r = self.whole_relation(lo, i)?;
        self.row_of(&r)?;
        let columns = r.columns.as_ref()?;
        let told = columns.iter().position(|c| c.not_null);
        let relation = identifier(&r.alias);
        let test = if not { "IS NOT NULL" } else { "IS NULL" };
        // A column that is never NULL answers for the row; of several, one.
        let tests: Vec<String> = columns
            .iter()
            .enumerate()
            .filter(|(k, c)| told == Some(*k) || (!c.not_null && (not || told.is_none())))
            .map(|(_, c)| format!("{relation}.{} {test}", identifier(&c.name)))
            .collect();
        Some(self.replaced(lo, null + 1, format!("({})", tests.join(" AND "))))
    }

    /// The call at `i` with its schema.
    fn call_start(&self, i: usize) -> usize {
        if i >= 2 && self.kind(i - 1) == Some(Kind::Dot) { i - 2 } else { i }
    }

    /// `t.*` and `s.t.*`.
    fn starred_relation(&self, lo: usize, hi: usize) -> Option<Relation> {
        if hi - lo < 3 || self.kind(hi - 1) != Some(Kind::Star) || self.kind(hi - 2) != Some(Kind::Dot) {
            return None;
        }
        if (lo..hi - 2).any(|i| !matches!(self.kind(i), Some(Kind::Word | Kind::Quoted | Kind::Dot))) {
            return None;
        }
        self.relation(&self.name(hi - 3)?, lo, false)
    }

    /// `ROW(…)`: fields `f1`, `f2`, ….
    fn constructed(&self, lo: usize, hi: usize, records: bool) -> Option<Row> {
        let mut fields: Vec<String> = Vec::new();
        for (l, h) in self.split(lo, hi) {
            if let Some(r) = self.starred_relation(l, h) {
                let relation = identifier(&r.alias);
                for c in r.columns.as_ref()? {
                    fields.push(format!("'f{}', {}", fields.len() + 1, c.of(&relation)));
                }
                continue;
            }
            let value = match self.row_with(l, h, records) {
                Some(row) if records => record_call(&row),
                Some(row) => value_call(&row, false),
                None => self.span(l, h).to_string(),
            };
            fields.push(format!("'f{}', {value}", fields.len() + 1));
        }
        Some(Row { fields: fields.join(", "), present: None })
    }

    /// `SELECT d FROM (SELECT b.id, b.label) d`: a row of the items as they
    /// are named, the way a document is built without its own type.
    fn row_of_items(&self, lo: usize, hi: usize) -> Option<Row> {
        let from = self.find(lo, hi, &["FROM"])?;
        let whole = from == lo + 2 || (from == lo + 4 && self.kind(lo + 2) == Some(Kind::Dot) && self.kind(lo + 3) == Some(Kind::Star));
        if whole { self.row_from(&self.name(lo + 1)?, from, hi) } else { None }
    }

    /// The row `alias` of `FROM (SELECT b.id, b.label) alias`, the clause in
    /// `from..hi`.
    fn row_from(&self, alias: &str, from: usize, hi: usize) -> Option<Row> {
        let open = from + 1;
        if !self.paren(open) || !self.is(open + 1, "SELECT") {
            return None;
        }
        let mate = self.t[open].mate;
        let alias_at = if self.is(mate + 1, "AS") { mate + 2 } else { mate + 1 };
        if alias_at + 1 != hi || self.name(alias_at)? != alias {
            return None;
        }
        let first = open + 2;
        if self.is_any(first, &["DISTINCT", "ALL"]) || self.find(first, mate, CLAUSES).is_some() {
            return None;
        }
        // `count(*)` counts the one row there, and would count the statement's.
        if (first..mate).any(|i| self.paren(i) && self.kind(i + 1) == Some(Kind::Star) && self.t[i].mate == i + 2) {
            return None;
        }
        let mut fields: Vec<String> = Vec::new();
        let mut names: Vec<String> = Vec::new();
        for (l, h) in self.split(first, mate) {
            if let Some(r) = self.starred_relation(l, h) {
                let relation = identifier(&r.alias);
                for c in r.columns.as_ref()? {
                    fields.push(format!("{}, {}", key(&c.key), c.of(&relation)));
                    names.push(c.name.clone());
                }
                continue;
            }
            let item = self.span(l, h);
            let name = crate::core::rql::cte::stored_label(item).unwrap_or_else(|| "?column?".to_string());
            fields.push(format!("{}, {}", key(&Column::new(&name, false).key), self.unaliased(l, h)));
            names.push(name);
        }
        // The alias is a column's of the inner query, not its row.
        if fields.is_empty() || names.iter().any(|n| n == alias) {
            return None;
        }
        Some(Row { fields: fields.join(", "), present: None })
    }

    /// The item in `l..h` without its alias.
    fn unaliased(&self, l: usize, h: usize) -> &'a str {
        if h - l > 2 && self.is(h - 2, "AS") {
            return self.span(l, h - 2);
        }
        let item = self.span(l, h);
        // `count(*) n`: an alias without `AS`.
        let named = h - l > 1
            && matches!(self.kind(h - 1), Some(Kind::Word | Kind::Quoted))
            && (matches!(self.kind(h - 2), Some(Kind::Close | Kind::Quoted | Kind::Word)) || self.text(h - 2).ends_with('\''))
            && crate::core::rql::cte::item_label(item) != crate::core::rql::cte::item_label(self.span(l, h - 1));
        let ends = self.is_any(h - 1, &["END", "NULL", "TRUE", "FALSE", "ZONE"]);
        if named && !ends { self.span(l, h - 1) } else { item }
    }

    /// Where the alias of the select item that is the call at `at`, closed at
    /// `close`, or a cast of it, goes. `None` when it is no whole item.
    fn label_place(&self, at: usize, close: usize) -> Option<usize> {
        let hi = self.levels(at)[0].1;
        let clause = self.clause_of(at).filter(|&c| self.is_any(c, &["SELECT", "RETURNING"]))?;
        if at != self.after_quantifier(clause + 1) && self.kind(at - 1) != Some(Kind::Comma) {
            return None;
        }
        let mut j = close + 1;
        while self.text(j) == ":" && self.text(j + 1) == ":" {
            j += 3;
            while self.kind(j) == Some(Kind::Open) || self.is_any(j, &["VARYING", "PRECISION"]) {
                j = self.next(j);
            }
        }
        let ends = j >= hi || self.kind(j) == Some(Kind::Comma) || self.text(j) == ";" || self.is_any(j, CLAUSES);
        ends.then(|| self.t[j - 1].end)
    }

    /// The word that opens the clause token `at` is in, at its depth.
    fn clause_of(&self, at: usize) -> Option<usize> {
        // On from where the last one asked for here was: each row of a long
        // `VALUES` looked at all of those before it.
        let from = match self.t[at].up {
            NONE => 0,
            up => up + 1,
        };
        let mut read = self.clauses.borrow_mut();
        let (mut i, mut clause) = read.get(&from).copied().filter(|(upto, _)| *upto <= at).unwrap_or((from, None));
        while i < at {
            if self.is_any(i, &["SELECT", "RETURNING", "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "VALUES", "SET", "LIMIT"])
                // `IS DISTINCT FROM`.
                && !(i > 0 && self.is(i, "FROM") && self.is(i - 1, "DISTINCT"))
            {
                clause = Some(i);
            }
            i = self.next(i);
        }
        read.insert(from, (i, clause));
        clause
    }

    /// `(SELECT row_to_json(e) FROM (SELECT o.id, 5 AS k) e)`, the call of
    /// `alias` at `i`, as a value of the query around it: its one row is of
    /// that query's columns. The subquery's parentheses, and the row.
    fn row_of_outer_columns(&self, i: usize, alias: usize) -> Option<(usize, Row)> {
        let up = self.t[i].up;
        let close = self.t[i + 1].mate;
        if up == NONE || !self.paren(up) || i != up + 2 || !self.is(up + 1, "SELECT") || !self.is(close + 1, "FROM") {
            return None;
        }
        // A value, and no list of `IN` or relation.
        let value = match self.clause_of(up) {
            Some(c) => {
                self.is_any(c, &["SELECT", "RETURNING", "WHERE", "HAVING"])
                    && !self.is_any(up.checked_sub(1)?, &["IN", "EXISTS", "ANY", "ALL", "SOME", "ARRAY", "UNION", "INTERSECT", "EXCEPT"])
            }
            None => {
                let around = self.t[up].up;
                around != NONE
                    && matches!(self.kind(up - 1), Some(Kind::Comma | Kind::Open))
                    && around > 0
                    && self.kind(around - 1) == Some(Kind::Word)
                    && !self.is_any(around - 1, &["IN", "ANY", "ALL", "SOME", "EXISTS", "ARRAY", "FROM", "JOIN", "LATERAL", "USING", "AS"])
            }
        };
        if !value {
            return None;
        }
        Some((up, self.row_from(&self.name(alias)?, close + 1, self.t[up].mate)?))
    }

    fn edits(&self) -> Vec<Edit> {
        let mut edits: Vec<Edit> = Vec::new();
        // A name of a few letters becomes every column of its table.
        let most = crate::core::stack_limit::most_text(self.sql.len());
        let (mut written, mut counted) = (0usize, 0usize);
        // (MySQL and SQL Server have no whole rows.)
        let own = !crate::core::statement_clock::front_end();
        let named = if own && may_be_a_value(self.sql.as_bytes()) { Some(self.relation_names()) } else { None };
        for i in 0..self.t.len() {
            written += edits[counted..].iter().map(|e| e.2.len()).sum::<usize>();
            counted = edits.len();
            crate::core::stack_limit::must_fit_text(most, written);
            if own && self.is(i, "IS") {
                edits.extend(self.row_is_null(i));
                if let Some(named) = &named {
                    self.told_apart(i, named, &mut edits);
                }
                continue;
            }
            if let Some(named) = &named {
                self.row_values(i, named, &mut edits);
            }
            if self.kind(i) != Some(Kind::Word) || !self.paren(i + 1) {
                continue;
            }
            // Of another schema it is another function.
            if i > 0 && self.kind(i - 1) == Some(Kind::Dot) && !(i > 1 && self.is(i - 2, "pg_catalog")) {
                continue;
            }
            if own && self.is(i, "count") {
                edits.extend(self.counted(i));
                continue;
            }
            if !contains_ignore_ascii_case(self.text(i), b"json") {
                continue;
            }
            let name = self.text(i).to_ascii_lowercase();
            let (lo, close) = (i + 2, self.t[i + 1].mate);
            match name.as_str() {
                "row_to_json" | "to_json" | "to_jsonb" => self.one_value(i, &name, &mut edits),
                "json_agg" | "jsonb_agg" | "json_agg_strict" | "jsonb_agg_strict" | "json_arrayagg" => {
                    let distinct = self.is(lo, "DISTINCT");
                    let lo = if distinct || self.is(lo, "ALL") { lo + 1 } else { lo };
                    let hi = self.find(lo, close, &["ORDER", "RETURNING", "ABSENT"]).unwrap_or(close);
                    if distinct && own {
                        // The rows are told apart, and sorted, as records.
                        if let Some(row) = self.row_with(lo, hi, true) {
                            edits.push(self.replaced(lo, hi, record_call(&row)));
                        }
                    } else if let Some(row) = self.row(lo, hi) {
                        let text = match name.starts_with("jsonb") {
                            true => value_call(&row, false),
                            false if self.in_a_window(close) => format!("{}, {}", element_call(&row), super::window::WHOLE_ROWS),
                            false => element_call(&row),
                        };
                        edits.push(self.replaced(lo, hi, text));
                    }
                }
                "json_build_object" | "jsonb_build_object" | "json_build_array" | "jsonb_build_array" | "json_object_agg"
                | "jsonb_object_agg" => {
                    let sorted = name.ends_with("object_agg");
                    for (l, h) in self.split(lo, close) {
                        // `json_object_agg(k, t ORDER BY k)`.
                        let order = if sorted { self.find(l, h, &["ORDER"]) } else { None };
                        let h = order.unwrap_or(h);
                        if let Some(row) = self.row(l, h) {
                            edits.push(self.replaced(l, h, value_call(&row, false)));
                        } else {
                            edits.extend(self.row_in_subquery(l, h));
                        }
                        if order.is_some() {
                            break;
                        }
                    }
                }
                "array_to_json" => self.array_of_rows(i, &mut edits),
                _ => {}
            }
        }
        edits
    }

    /// The names of the statement's relations: a bare one may be a row.
    fn relation_names(&self) -> std::collections::HashSet<String> {
        let mut out = std::collections::HashSet::new();
        for i in 0..self.t.len() {
            if self.is(i, "FROM") && !(i > 0 && self.is(i - 1, "DISTINCT")) {
                let up = self.t[i].up;
                let hi = if up == NONE { self.t.len() } else { self.t[up].mate };
                let end = self.find(i + 1, hi, CLAUSES).unwrap_or(hi);
                out.extend(self.from_list(i + 1, end).unwrap_or_default().into_iter().map(|r| r.alias));
            } else if self.is_any(i, &["UPDATE", "INTO", "USING"]) {
                // The name, and the alias after it.
                let mut at = if self.is(i + 1, "ONLY") { i + 2 } else { i + 1 };
                while self.kind(at + 1) == Some(Kind::Dot) {
                    at += 2;
                }
                out.extend(self.name(at));
                at += if self.is(at + 1, "AS") { 2 } else { 1 };
                out.extend(self.name(at));
            } else if self.is(i, "RETURNING") {
                out.extend(["old".to_string(), "new".to_string()]);
            }
        }
        out
    }

    /// The row that is a value at token `i`: `ROW(…)`, `(a, b)`, a relation's
    /// name; `(t).c` and `(ROW(…)).f1`; two rows compared at an operator.
    fn row_values(&self, i: usize, named: &std::collections::HashSet<String>, edits: &mut Vec<Edit>) {
        let kind = self.kind(i);
        if kind == Some(Kind::Other) {
            if matches!(self.text(i), "=" | "<" | ">" | "!") {
                self.compared_rows(i, named, edits);
            }
            return;
        }
        let constructor = self.is(i, "ROW") && self.paren(i + 1);
        let hi = if constructor {
            self.t[i + 1].mate + 1
        } else if self.paren(i) {
            // (Read as part of its `ROW`.)
            if i > 0 && self.is(i - 1, "ROW") {
                return;
            }
            let mate = self.t[i].mate;
            if let Some(edit) = self.field_of_row(i, mate) {
                edits.push(edit);
                return;
            }
            if self.opens_query(i + 1) || self.split(i + 1, mate).len() < 2 {
                return;
            }
            mate + 1
        } else if matches!(kind, Some(Kind::Word | Kind::Quoted)) && !(i > 0 && self.kind(i - 1) == Some(Kind::Dot)) {
            let mut hi = i + 1;
            // `t.*`, whose rows an aggregate or a function reads.
            while self.kind(hi) == Some(Kind::Dot) {
                hi += 2;
            }
            if hi > i + 1 && self.kind(hi - 1) != Some(Kind::Star) {
                return;
            }
            let last = if hi > i + 1 { hi - 3 } else { i };
            if !self.name(last).is_some_and(|n| named.contains(&n)) {
                return;
            }
            // `SELECT t.*` is its columns.
            if hi > i + 1 && !self.is_argument(i, hi) {
                return;
            }
            hi
        } else {
            return;
        };
        let Some(place) = self.value_place(i, hi, constructor) else { return };
        // (`GRANT SELECT (a, b) ON t` has a list there.)
        if self.query_around(i).is_none() {
            return;
        }
        let name = if constructor || self.paren(i) {
            "row".to_string()
        } else {
            let Some(r) = self.whole_relation(i, hi) else { return };
            // Of a query further out an aggregate is that one's.
            let up = self.t[i].up;
            let aggregate = up != NONE
                && up > 0
                && self.is_any(up - 1, &["count", "array_agg", "min", "max", "any_value", "json_agg", "jsonb_agg", "json_arrayagg"]);
            if aggregate && self.query_around(r.start) != self.query_around(i) {
                return;
            }
            r.alias
        };
        // `SELECT DISTINCT t … ORDER BY t`: the item itself.
        if let Place::Sorted(clause) = place {
            match self.selected(clause, i, hi) {
                Some(Selected::Named) => return,
                Some(Selected::At(n)) => {
                    edits.push(self.replaced(i, hi, n.to_string()));
                    return;
                }
                None => {}
            }
        }
        let Some(row) = self.row_with(i, hi, true) else { return };
        // `pg_typeof(t)` is the table.
        if i >= 2 && self.is(i - 2, "pg_typeof") && self.paren(i - 1) && self.kind(hi) == Some(Kind::Close) {
            if let Some(table) = self.whole_relation(i, hi).filter(|_| !constructor).and_then(|r| r.table) {
                let start = self.call_start(i - 2);
                edits.push(self.replaced(start, hi + 1, format!("'{}'::text", identifier(&table).replace('\'', "''"))));
                if let Some(at) = self.label_place(start, hi) {
                    edits.push((at, at, " AS pg_typeof".to_string()));
                }
                return;
            }
        }
        edits.push(self.replaced(i, hi, record_call(&row)));
        // `SELECT ((a, b))`: the parentheses are of the item.
        let (mut lo, mut close) = (i, hi - 1);
        while lo > 0 && self.paren(lo - 1) && self.t[lo - 1].mate == close + 1 && !self.is_call(lo - 1) {
            (lo, close) = (lo - 1, close + 1);
        }
        if let Some(at) = self.label_place(lo, close) {
            edits.push((at, at, format!(" AS {}", quote_ident(&name))));
        }
    }

    /// Whether the parenthesis at `open` holds a call's arguments.
    fn is_call(&self, open: usize) -> bool {
        const WORDS: &[&str] = &[
            "SELECT", "DISTINCT", "ALL", "BY", "THEN", "ELSE", "WHEN", "CASE", "RETURNING", "WHERE", "HAVING", "AND", "OR", "NOT",
            "ON", "IN", "ANY", "SOME", "EXISTS", "VALUES", "USING", "SETS", "CUBE", "ROLLUP", "OVER", "SET", "FROM", "JOIN", "AS",
            "FILTER", "GROUP", "UNION", "INTERSECT", "EXCEPT", "LATERAL", "LIKE", "ILIKE", "BETWEEN", "IS", "LIMIT", "OFFSET",
            "GROUPING", "ROW", "MATERIALIZED", "CONFLICT", "KEY", "UNIQUE", "CHECK", "REFERENCES", "INCLUDE", "WITH", "ORDER",
        ];
        open > 0 && matches!(self.kind(open - 1), Some(Kind::Word | Kind::Quoted)) && !self.is_any(open - 1, WORDS)
    }

    /// Whether `lo..hi` is a whole argument of a call.
    fn is_argument(&self, lo: usize, hi: usize) -> bool {
        let up = self.t[lo].up;
        up != NONE
            && self.paren(up)
            && self.is_call(up)
            && matches!(self.kind(lo - 1), Some(Kind::Open | Kind::Comma))
            && (matches!(self.kind(hi), Some(Kind::Close | Kind::Comma)) || self.is(hi, "ORDER"))
    }

    /// Where the operand `lo..hi` stands, when a row there is a value: not
    /// beside an operator that takes a row apart, and not a list.
    /// `constructor`: it is written `ROW(…)`, which is a row where `(a, b)`
    /// is a list (`GROUP BY (a, b)`).
    fn value_place(&self, lo: usize, hi: usize, constructor: bool) -> Option<Place> {
        let (mut lo, mut hi) = (lo, hi);
        while lo > 0 && self.paren(lo - 1) && self.t[lo - 1].mate == hi && !self.is_call(lo - 1) {
            // `VALUES ((1, 2)), (ROW(3, 4))`: a line's one value.
            let line = lo > 1 && (self.is(lo - 2, "VALUES") || self.kind(lo - 2) == Some(Kind::Comma));
            if line && self.clause_of(lo - 1).is_some_and(|c| self.is(c, "VALUES")) {
                return Some(Place::Value);
            }
            // The one item of a list is none of these parentheses'.
            if lo > 1 && self.is_any(lo - 2, &["IN", "ANY", "ALL", "SOME", "VALUES", "USING", "ON", "SETS", "CUBE", "ROLLUP", "INTO", "OVER"]) {
                return None;
            }
            (lo, hi) = (lo - 1, hi + 1);
        }
        let before = lo.checked_sub(1)?;
        // What follows it.
        let clause = self.clause_of(lo);
        let selected = clause.is_some_and(|c| self.is_any(c, &["SELECT", "RETURNING"]));
        let joined = |i: usize| self.text(i) == "|" && self.text(i + 1) == "|";
        let ends = match self.kind(hi) {
            None | Some(Kind::Comma | Kind::Close) => true,
            Some(Kind::Quoted) => selected,
            Some(Kind::Word) if self.is_any(hi, CLAUSES) => true,
            Some(Kind::Word) if self.is_any(hi, &["AS", "END", "THEN", "ELSE", "WHEN", "ASC", "DESC", "NULLS", "RETURNING"]) => true,
            // An alias, and no operator.
            Some(Kind::Word) => {
                selected
                    && !self.is_any(
                        hi,
                        &[
                            "IS", "IN", "NOT", "LIKE", "ILIKE", "SIMILAR", "BETWEEN", "AND", "OR", "OVERLAPS", "COLLATE", "AT", "ISNULL",
                            "NOTNULL", "OPERATOR",
                        ],
                    )
            }
            _ => self.text(hi) == ";" || joined(hi) || (self.text(hi) == ":" && self.text(hi + 1) == ":"),
        };
        if !ends {
            return None;
        }
        // And what comes before it.
        if self.is_any(before, &["THEN", "ELSE", "SELECT", "RETURNING"]) || (before > 0 && joined(before - 1)) {
            return Some(Place::Value);
        }
        // The text of a row in a condition, `WHERE t::text = '(1,a)'`: the cast
        // binds closer than what stands before it.
        if self.text(hi) == ":"
            && self.is_any(hi + 2, &["TEXT", "VARCHAR"])
            && (self.is_any(before, &["WHERE", "AND", "OR", "NOT", "ON", "WHEN", "HAVING"])
                || matches!(self.text(before), "=" | "<" | ">"))
        {
            return Some(Place::Value);
        }
        if self.is_any(before, &["DISTINCT", "ALL"]) {
            // `SELECT DISTINCT …`, `count(DISTINCT …)`; no `UNION ALL (…)`.
            let first = before > 0 && (self.is(before - 1, "SELECT") || (self.paren(before - 1) && self.is_call(before - 1)));
            return first.then_some(Place::Value);
        }
        if self.is(before, "BY") {
            let grouped = before > 0 && !self.is(before - 1, "ORDER");
            return (!grouped || constructor || !self.paren(lo)).then_some(Place::Sorted(before));
        }
        if !matches!(self.kind(before), Some(Kind::Comma | Kind::Open)) {
            return None;
        }
        // One of a list: whose?
        if let Some(clause) = clause {
            if self.is_any(clause, &["SELECT", "RETURNING"]) {
                return Some(Place::Value);
            }
            let sorted = self.is(clause, "ORDER") || (self.is(clause, "GROUP") && (constructor || !self.paren(lo)));
            return sorted.then_some(Place::Sorted(clause + 1));
        }
        let up = self.t[lo].up;
        if up == NONE {
            return None;
        }
        let inside = if self.paren(up) { self.is_call(up) } else { up > 0 && self.is(up - 1, "ARRAY") };
        // `VALUES (ROW(1, 2), 3)`.
        let listed = self.paren(up)
            && up > 0
            && (self.is(up - 1, "VALUES") || self.kind(up - 1) == Some(Kind::Comma))
            && self.clause_of(up).is_some_and(|c| self.is(c, "VALUES"));
        (inside || listed).then_some(Place::Value)
    }

    /// The item of the select list that the term `lo..hi` of the clause whose
    /// `BY` is at `by` is written as: a list told apart (`DISTINCT`) or
    /// grouped has no other values to sort by.
    fn selected(&self, by: usize, lo: usize, hi: usize) -> Option<Selected> {
        let start = self.levels(by)[0].0;
        let mut select = None;
        let mut i = start;
        while i < by {
            if self.is(i, "SELECT") {
                select = Some(i);
            }
            i = self.next(i);
        }
        let select = select?;
        // The whole term, and nothing of a larger one.
        let whole = (self.is(lo - 1, "BY") || self.kind(lo - 1) == Some(Kind::Comma))
            && (self.kind(hi).is_none() || self.kind(hi) == Some(Kind::Comma) || self.kind(hi) == Some(Kind::Close) || self.text(hi) == ";"
                || self.is_any(hi, CLAUSES) || self.is_any(hi, &["ASC", "DESC", "NULLS"]));
        if !whole {
            return None;
        }
        let from = self.after_quantifier(select + 1);
        let to = self.find(from, by, CLAUSES)?;
        let same = |l: usize, h: usize| h - l == hi - lo && (0..h - l).all(|k| self.text(l + k).eq_ignore_ascii_case(self.text(lo + k)));
        let bare = if hi == lo + 1 { self.name(lo) } else { None };
        for (n, (l, h)) in self.split(from, to).into_iter().enumerate() {
            if l >= h {
                return None;
            }
            // Behind a `*` its place is not known.
            if self.kind(h - 1) == Some(Kind::Star) {
                return None;
            }
            if h - l > 2 && self.is(h - 2, "AS") && bare.is_some() && self.name(h - 1) == bare {
                return Some(Selected::Named);
            }
            let unnamed = if h - l > 2 && self.is(h - 2, "AS") { h - 2 } else { h };
            if same(l, unnamed) {
                return Some(Selected::At(n + 1));
            }
        }
        None
    }

    /// The operand that ends before token `end`, when it is a row.
    fn row_before(&self, end: usize) -> Option<(usize, usize)> {
        let last = end.checked_sub(1)?;
        let lo = match self.kind(last)? {
            Kind::Close if self.text(last) == ")" => {
                let open = self.t[last].mate;
                if open > 0 && self.is(open - 1, "ROW") {
                    open - 1
                } else if self.is_call(open) || self.holds_a_query(open) || self.split(open + 1, last).len() < 2 {
                    return None;
                } else {
                    open
                }
            }
            Kind::Star => {
                let mut lo = last.checked_sub(2)?;
                while lo >= 2 && self.kind(lo - 1) == Some(Kind::Dot) {
                    lo -= 2;
                }
                lo
            }
            Kind::Word | Kind::Quoted if last == 0 || self.kind(last - 1) != Some(Kind::Dot) => last,
            _ => return None,
        };
        // Alone on its side.
        let alone = lo == 0
            || matches!(self.kind(lo - 1), Some(Kind::Comma | Kind::Open))
            || self.is_any(
                lo - 1,
                &["SELECT", "DISTINCT", "ALL", "WHERE", "AND", "OR", "NOT", "ON", "WHEN", "THEN", "ELSE", "HAVING", "RETURNING"],
            );
        alone.then_some((lo, end))
    }

    /// Whether the parentheses at `open` are a query's, not a list's whose
    /// first value is one (`((SELECT 1), 2)`).
    fn holds_a_query(&self, open: usize) -> bool {
        let first = open + 1;
        self.opens_query(first) && !(self.paren(first) && self.kind(self.t[first].mate + 1) == Some(Kind::Comma))
    }

    /// The operand that starts at token `at`, when it is a row.
    fn row_after(&self, at: usize) -> Option<(usize, usize)> {
        let hi = if self.is(at, "ROW") && self.paren(at + 1) {
            self.t[at + 1].mate + 1
        } else if self.paren(at) {
            if self.holds_a_query(at) || self.split(at + 1, self.t[at].mate).len() < 2 {
                return None;
            }
            self.t[at].mate + 1
        } else if matches!(self.kind(at)?, Kind::Word | Kind::Quoted) && !self.paren(at + 1) {
            let mut hi = at + 1;
            while self.kind(hi) == Some(Kind::Dot) {
                hi += 2;
            }
            if hi > at + 1 && self.kind(hi - 1) != Some(Kind::Star) {
                return None;
            }
            hi
        } else {
            return None;
        };
        let alone = match self.kind(hi) {
            None | Some(Kind::Comma | Kind::Close | Kind::Word | Kind::Quoted) => true,
            _ => self.text(hi) == ";",
        };
        alone.then_some((at, hi))
    }

    /// Whether the row at `lo` is a written one, and not a relation's.
    fn is_written(&self, lo: usize) -> bool {
        self.paren(lo) || (self.is(lo, "ROW") && self.paren(lo + 1))
    }

    /// Refuses two written rows that do not have as many values as each other,
    /// and two of none where an operator `compares` them.
    fn same_length(&self, left: (usize, usize), right: (usize, usize), compares: bool) {
        let values = |(lo, hi): (usize, usize)| {
            let fields = self.split(if self.paren(lo) { lo + 1 } else { lo + 2 }, hi - 1);
            // (`ROW(t.*)` has more than are written.)
            let known = fields.iter().all(|&(l, h)| l < h && self.kind(h - 1) != Some(Kind::Star));
            known.then_some(fields.len())
        };
        // (`SET c = 1, (a, b) = (1, 2)` assigns.)
        if self.clause_of(left.0).is_some_and(|c| self.is(c, "SET")) {
            return;
        }
        let (Some(left), Some(right)) = (values(left), values(right)) else { return };
        if left != right {
            refuse("42601", UNEQUAL_ROWS.to_string());
        } else if left == 0 && compares {
            refuse("0A000", "cannot compare rows of zero length".to_string());
        }
    }

    /// `t = u`, the operator at `i`: records, whose fields are alike when both
    /// are NULL. Two written rows are compared as such, elsewhere.
    fn compared_rows(&self, i: usize, named: &std::collections::HashSet<String>, edits: &mut Vec<Edit>) {
        let operator = |i: usize| matches!(self.text(i), "=" | "<" | ">" | "!");
        if i == 0 || operator(i - 1) || self.kind(i - 1) == Some(Kind::Other) {
            return;
        }
        let right = if operator(i + 1) { i + 2 } else { i + 1 };
        let (Some(left), Some(right)) = (self.row_before(i), self.row_after(right)) else { return };
        if self.is_written(left.0) && self.is_written(right.0) {
            self.same_length(left, right, true);
            return;
        }
        self.as_records(left, right, named, edits);
    }

    /// `a IS [NOT] DISTINCT FROM b` of two rows, the `IS` at `i`.
    fn told_apart(&self, i: usize, named: &std::collections::HashSet<String>, edits: &mut Vec<Edit>) {
        let at = if self.is(i + 1, "NOT") { i + 2 } else { i + 1 };
        if !self.is(at, "DISTINCT") || !self.is(at + 1, "FROM") {
            return;
        }
        let (Some(left), Some(right)) = (self.row_before(i), self.row_after(at + 2)) else { return };
        if self.is_written(left.0) && self.is_written(right.0) {
            self.same_length(left, right, false);
            if let Some(text) = self.by_fields(left, right, self.is(i + 1, "NOT")) {
                edits.push(self.replaced(left.0, right.1, text));
                return;
            }
        }
        // A `NULL` is no row: the other is one value, whatever its fields are.
        let null = |(lo, hi): (usize, usize)| hi == lo + 1 && self.is(lo, "NULL");
        if null(left) != null(right) {
            let row = if null(left) { right } else { left };
            if self.may_be_a_row(row, named)
                && self.query_around(row.0).is_some()
                && let Some(record) = self.row_with(row.0, row.1, true)
            {
                edits.push(self.replaced(row.0, row.1, record_call(&record)));
            }
            return;
        }
        self.as_records(left, right, named, edits);
    }

    /// Two written rows told apart field by field, as PostgreSQL does: each
    /// pair by its own types (a `character(n)` beside a `varchar`, a constant
    /// beside a number), which records do not have. `not`: `IS NOT DISTINCT`.
    fn by_fields(&self, left: (usize, usize), right: (usize, usize), not: bool) -> Option<String> {
        let fields = |(lo, hi): (usize, usize)| self.split(if self.paren(lo) { lo + 1 } else { lo + 2 }, hi - 1);
        let (left, right) = (fields(left), fields(right));
        // (`ROW(t.*)` has more than are written.)
        let known = left.iter().chain(&right).all(|&(l, h)| l < h && self.kind(h - 1) != Some(Kind::Star));
        if left.is_empty() || left.len() != right.len() || !known {
            return None;
        }
        let (is, joined) = if not { (" IS NOT DISTINCT FROM ", " AND ") } else { (" IS DISTINCT FROM ", " OR ") };
        let pairs: Vec<String> = left
            .into_iter()
            .zip(right)
            .map(|(a, b)| format!("{}{is}{}", self.field_beside(a, b), self.field_beside(b, a)))
            .collect();
        Some(format!("({})", pairs.join(joined)))
    }

    /// The field in `l..h` of a row, as an operand of `IS DISTINCT FROM`
    /// beside the field `other`.
    fn field_beside(&self, (l, h): (usize, usize), other: (usize, usize)) -> String {
        let written = |(l, h): (usize, usize)| {
            let open = if self.is(l, "ROW") { l + 1 } else { l };
            self.paren(open)
                && self.t[open].mate + 1 == h
                && (open > l || (!self.holds_a_query(open) && self.split(open + 1, h - 1).len() > 1))
        };
        let text = self.span(l, h);
        // Two written rows are told apart in the next round.
        if written((l, h)) && written(other) {
            return text.to_string();
        }
        if let Some(row) = self.row_with(l, h, true) {
            return record_call(&row);
        }
        const LOOSER: &[&str] = &["AND", "OR", "NOT", "IS", "ISNULL", "NOTNULL", "IN", "LIKE", "ILIKE", "SIMILAR", "BETWEEN", "OVERLAPS"];
        let mut i = l;
        while i < h {
            if self.is_any(i, LOOSER) || matches!(self.text(i), "=" | "<" | ">" | "!" | "~") {
                return format!("({text})");
            }
            i = self.next(i);
        }
        text.to_string()
    }

    /// Whether the operand in `lo..hi` is a written row or has a relation's
    /// name. (A column's name is not looked for in the whole text.)
    fn may_be_a_row(&self, (lo, hi): (usize, usize), named: &std::collections::HashSet<String>) -> bool {
        let last = if hi > lo + 1 { hi.saturating_sub(3) } else { lo };
        self.is_written(lo) || self.name(last).is_some_and(|n| named.contains(&n))
    }

    fn as_records(
        &self,
        left: (usize, usize),
        right: (usize, usize),
        named: &std::collections::HashSet<String>,
        edits: &mut Vec<Edit>,
    ) {
        if !self.may_be_a_row(left, named) || !self.may_be_a_row(right, named) || self.query_around(left.0).is_none() {
            return;
        }
        let (Some(l), Some(r)) = (self.row_with(left.0, left.1, true), self.row_with(right.0, right.1, true)) else { return };
        edits.push(self.replaced(left.0, left.1, record_call(&l)));
        edits.push(self.replaced(right.0, right.1, record_call(&r)));
    }

    /// `(t).c`, `(t).*`, `(ROW(1, 2)).f1` and `(ROW(1, 2)).*`, the
    /// parentheses at `open` and `close`.
    fn field_of_row(&self, open: usize, close: usize) -> Option<Edit> {
        if self.kind(close + 1) != Some(Kind::Dot) || (open > 0 && self.is_call(open)) {
            return None;
        }
        let (lo, hi) = (open + 1, close);
        let all = self.kind(close + 2) == Some(Kind::Star);
        if self.is_written(lo) && (self.next(if self.paren(lo) { lo } else { lo + 1 }) == hi) {
            let inner = if self.paren(lo) { lo } else { lo + 1 };
            let fields = self.split(inner + 1, self.t[inner].mate);
            // (`ROW(t.*)` has more fields than are written.)
            if fields.is_empty() || fields.iter().any(|&(l, h)| l >= h || self.kind(h - 1) == Some(Kind::Star)) || self.opens_query(inner + 1) {
                return None;
            }
            if all {
                let list = fields.iter().enumerate().map(|(n, &(l, h))| format!("{} AS f{}", self.span(l, h), n + 1)).collect::<Vec<_>>();
                // An item of the select list, which each field is then.
                self.label_place(open, close + 2)?;
                return Some(self.replaced(open, close + 3, list.join(", ")));
            }
            let name = self.name(close + 2)?;
            let Some(n) = name.strip_prefix('f').and_then(|n| n.parse::<usize>().ok()).filter(|n| (1..=fields.len()).contains(n)) else {
                refuse("42703", format!("could not identify column \"{name}\" in record data type"));
                return None;
            };
            let value = format!("({})", self.span(fields[n - 1].0, fields[n - 1].1));
            return Some(match self.label_place(open, close + 2) {
                Some(at) if at == self.t[close + 2].end => (self.t[open].start, at, format!("{value} AS {name}")),
                _ => self.replaced(open, close + 3, value),
            });
        }
        if let Some(row) = self.row_column(lo, hi) {
            return self.field_of_column(open, close, &row);
        }
        let r = self.whole_relation(lo, hi)?;
        let field = if all {
            "*".to_string()
        } else {
            let name = self.name(close + 2)?;
            // (A system column is no column of the list.)
            let known = |columns: &Vec<Column>| {
                columns.iter().any(|c| c.name.eq_ignore_ascii_case(&name))
                    || ["tableoid", "ctid", "xmin", "xmax", "cmin", "cmax"].contains(&name.as_str())
            };
            if r.columns.as_ref().is_some_and(|columns| !known(columns)) {
                refuse("42703", format!("column {}.{name} does not exist", r.alias));
                return None;
            }
            identifier(&name)
        };
        Some(self.replaced(open, close + 3, format!("{}.{field}", identifier(&r.alias))))
    }

    /// Whether the call that ends at `close` is over a window.
    fn in_a_window(&self, close: usize) -> bool {
        let filtered = self.is(close + 1, "FILTER") && self.paren(close + 2);
        self.is(if filtered { self.t[close + 2].mate + 1 } else { close + 1 }, "OVER")
    }

    fn replaced(&self, lo: usize, hi: usize, text: String) -> Edit {
        (self.t[lo].start, self.t[hi - 1].end, text)
    }

    /// `row_to_json(t)`, `to_json(t)` and `to_jsonb(t)`, the call at `i`.
    fn one_value(&self, i: usize, name: &str, edits: &mut Vec<Edit>) {
        let close = self.t[i + 1].mate;
        let args = self.split(i + 2, close);
        let lines = match args.as_slice() {
            [_] => false,
            // Whether each field goes on a line of its own.
            [_, (l, h)] if name == "row_to_json" && h - l == 1 && self.is_any(*l, &["TRUE", "FALSE"]) => self.is(*l, "TRUE"),
            _ => return,
        };
        let (lo, hi) = args[0];
        if hi == lo + 1
            && let Some((up, row)) = self.row_of_outer_columns(i, lo)
        {
            let mate = self.t[up].mate;
            let value = value_call(&row, lines);
            let value = if name == "to_jsonb" { format!("to_jsonb({value})") } else { value };
            edits.push(self.replaced(up, mate + 1, value));
            if let Some(at) = self.label_place(up, mate) {
                edits.push((at, at, format!(" AS {name}")));
            }
            return;
        }
        if let Some(row) = self.row(lo, hi) {
            let value = value_call(&row, lines);
            if name == "to_jsonb" {
                edits.push(self.replaced(lo, hi, value));
                return;
            }
            let start = self.call_start(i);
            edits.push(self.replaced(start, close + 1, value));
            if let Some(at) = self.label_place(start, close) {
                edits.push((at, at, format!(" AS {name}")));
            }
            return;
        }
        // The row in the subquery, whose value is JSON then.
        if lines {
            return;
        }
        let Some(edit) = self.row_in_subquery(lo, hi) else { return };
        edits.push(edit);
        if name == "row_to_json" {
            edits.push(self.replaced(i, i + 1, "to_json".to_string()));
            if let Some(at) = self.label_place(self.call_start(i), close) {
                edits.push((at, at, format!(" AS {name}")));
            }
        }
    }

    /// `(SELECT x FROM (SELECT … FROM t) x)`, a value in `lo..hi`: its one
    /// item written as the row it is.
    fn row_in_subquery(&self, lo: usize, hi: usize) -> Option<Edit> {
        if lo + 2 >= hi || !self.paren(lo) || self.t[lo].mate != hi - 1 || !self.is(lo + 1, "SELECT") {
            return None;
        }
        let from = self.find(lo + 2, hi - 1, &["FROM"])?;
        let row = self.row(lo + 2, from)?;
        Some(self.replaced(lo + 2, from, value_call(&row, false)))
    }

    /// `array_to_json(array_agg(t))` and of a JSON value: the elements' own
    /// text, joined as PostgreSQL joins them.
    fn array_of_rows(&self, i: usize, edits: &mut Vec<Edit>) {
        let close = self.t[i + 1].mate;
        if !self.is(i + 2, "ARRAY_AGG") || !self.paren(i + 3) {
            return;
        }
        let (lo, end) = (i + 4, self.t[i + 3].mate);
        // After the aggregate, only its `FILTER (…)`.
        let rest = self.span(end + 1, close);
        if !(rest.is_empty() || (self.is(end + 1, "FILTER") && self.paren(end + 2) && self.t[end + 2].mate + 1 == close)) {
            return;
        }
        let order = self.find(lo, end, &["ORDER"]).unwrap_or(end);
        if lo >= order || self.is_any(lo, &["DISTINCT", "ALL"]) {
            return;
        }
        let is_json = self.is_any(
            lo,
            &["row_to_json", "to_json", "to_jsonb", "json_build_object", "jsonb_build_object", "__rdb_record_json", "__rdb_record_json_of"],
        ) && self.paren(lo + 1)
            && self.t[lo + 1].mate + 1 == order;
        let value = match self.row(lo, order) {
            Some(row) => value_call(&row, false),
            None if is_json => self.span(lo, order).to_string(),
            None => return,
        };
        let sorted = self.span(order, end);
        let joined = format!("('[' || string_agg(coalesce({value}::text, 'null'), ',' {sorted}) {rest} || ']')::json");
        let start = self.call_start(i);
        edits.push(self.replaced(start, close + 1, joined));
        if let Some(at) = self.label_place(start, close) {
            edits.push((at, at, " AS array_to_json".to_string()));
        }
    }
}

pub(super) fn after_quantifier(t: &Text<'_>, i: usize) -> usize {
    if t.is(i, "ALL") {
        return i + 1;
    }
    if !t.is(i, "DISTINCT") {
        return i;
    }
    if t.is(i + 1, "ON") && t.paren(i + 2) { t.t[i + 2].mate + 1 } else { i + 1 }
}

/// The columns `t.*` gives of a relation.
fn starred(r: &Relation) -> Option<Vec<Column>> {
    let columns = r.columns.as_ref()?;
    Some(columns.iter().map(|c| Column { not_null: c.not_null && !r.missing, ..c.clone() }).collect())
}

/// Columns under the names a list gives the first of them.
fn renamed(columns: Option<Vec<Column>>, names: &[String]) -> Option<Vec<Column>> {
    let mut columns = columns?;
    if names.len() > columns.len() {
        return None;
    }
    for (c, name) in columns.iter_mut().zip(names) {
        c.name = name.clone();
        c.key = name.clone();
    }
    Some(columns)
}

/// A name as a statement writes it: quoted unless it reads the same bare.
pub(super) fn identifier(name: &str) -> String {
    const WORDS: &[&str] = &[
        "all", "and", "any", "array", "as", "asc", "between", "both", "by", "case", "cast", "check", "collate", "column",
        "constraint", "create", "cross", "default", "desc", "distinct", "do", "else", "end", "except", "exists", "false", "fetch",
        "filter", "for", "foreign", "from", "full", "grant", "group", "having", "in", "inner", "intersect", "into", "is", "join",
        "lateral", "leading", "left", "like", "limit", "natural", "not", "null", "offset", "on", "only", "or", "order", "outer",
        "over", "primary", "references", "returning", "right", "select", "set", "some", "table", "then", "to", "trailing", "true",
        "union", "unique", "user", "using", "values", "when", "where", "window", "with",
    ];
    let b = name.as_bytes();
    let bare = b.first().is_some_and(|c| c.is_ascii_lowercase() || *c == b'_')
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
        && !WORDS.contains(&name);
    if bare { name.to_string() } else { quote_ident(name) }
}

/// A column's name as the text of its key.
fn key(name: &str) -> String {
    format!("'{}'", shown_spaces(name).replace('\'', "''"))
}

/// The row as a JSON value.
fn value_call(row: &Row, lines: bool) -> String {
    match &row.present {
        None if !lines => format!("__rdb_record_json({})", row.fields),
        present => {
            format!("__rdb_record_json_of({}, {}{})", u8::from(lines), present.as_deref().unwrap_or("1"), after_comma(&row.fields))
        }
    }
}

/// The fields as further arguments; `ROW()` has none.
fn after_comma(fields: &str) -> String {
    if fields.is_empty() { String::new() } else { format!(", {fields}") }
}

/// The row as a record (`records`).
fn record_call(row: &Row) -> String {
    match &row.present {
        None => format!("__rdb_record({})", row.fields),
        Some(present) => format!("__rdb_record_of({present}{})", after_comma(&row.fields)),
    }
}

/// Where a row stands as a value.
enum Place {
    Value,
    /// A term of the `ORDER BY` or `GROUP BY` whose `BY` is at the token.
    Sorted(usize),
}

/// An item of the select list a term is written as.
enum Selected {
    /// By its name, which the term is.
    Named,
    At(usize),
}

/// The row as an element of `json_agg`, which starts a line for each
/// (`aggregate::finish_collected`).
fn element_call(row: &Row) -> String {
    format!("__rdb_row_json({}{})", row.present.as_deref().unwrap_or("1"), after_comma(&row.fields))
}

/// `sql` with the edits made; one inside another waits for the next round.
pub(super) fn with_edits(sql: &str, mut edits: Vec<Edit>) -> String {
    edits.sort_by_key(|e| (e.0, e.1));
    let mut out = String::with_capacity(sql.len() + 64);
    let mut at = 0;
    for (start, end, text) in edits {
        if start < at {
            continue;
        }
        out.push_str(&sql[at..start]);
        out.push_str(&text);
        at = end;
    }
    out.push_str(&sql[at..]);
    out
}

/// Whether the statement may hold a whole row as JSON.
fn may_have_one(sql: &str) -> bool {
    const CALLS: &[&[u8]] = &[
        b"to_json", b"json_agg", b"jsonb_agg", b"json_arrayagg", b"json_build_", b"jsonb_build_", b"json_object_agg",
        b"jsonb_object_agg",
    ];
    (contains_ignore_ascii_case(sql, b"json") && CALLS.iter().any(|w| contains_ignore_ascii_case(sql, w)))
        || (!crate::core::statement_clock::front_end() && (tests_a_row(sql.as_bytes()) || may_be_a_value(sql.as_bytes())))
}

/// Whether a row may be a value in the text: `ROW(`, `(a, b)` where an
/// operand is, or a relation's name that stands alone.
fn may_be_a_value(b: &[u8]) -> bool {
    /// What is read of the lists in it before it is taken to have one.
    const MOST: usize = 1 << 16;
    let mut left = MOST;
    let start = b.iter().position(|c| !c.is_ascii_whitespace()).unwrap_or(0);
    // The rows of an `INSERT` are lists, and of a long one only the start is
    // looked at.
    let insert = b.get(start..start + 6).is_some_and(|w| w.eq_ignore_ascii_case(b"insert"));
    let b = if insert { &b[..b.len().min(start + MOST)] } else { b };
    let mut listed = false;
    let mut subquery = false;
    for open in memchr::memchr_iter(b'(', b) {
        let mut end = open;
        while end > 0 && b[end - 1].is_ascii_whitespace() {
            end -= 1;
        }
        let at = name_start(b, end);
        let word = &b[at..end];
        let is = |w: &[u8]| word.eq_ignore_ascii_case(w);
        if is(b"row") {
            return true;
        }
        subquery |= opens_with(b, open + 1, &[b"select", b"with", b"values"]);
        listed |= insert && is(b"values");
        let operand = match word {
            [] => !listed && end > 0 && matches!(b[end - 1], b',' | b'(' | b'[' | b'|'),
            _ => [&b"select"[..], b"distinct", b"all", b"by", b"then", b"else", b"returning", b"from"].iter().any(|w| is(w)),
        };
        if operand && is_a_list(b, open, &mut left) {
            return true;
        }
    }
    has_a_lone_name(b, subquery) || returns_a_written_row(b) || tells_a_list_apart(b)
}

/// Whether `IS [NOT] DISTINCT` stands after a parenthesis: `(a, b)` beside a
/// `NULL`.
fn tells_a_list_apart(b: &[u8]) -> bool {
    let word = |at: usize| {
        let from = at + b[at..].iter().take_while(|c| c.is_ascii_whitespace()).count();
        let end = name_end(b, from);
        (&b[from..end], end)
    };
    memchr::memchr_iter(b')', b).any(|k| {
        let (is, end) = word(k + 1);
        if !is.eq_ignore_ascii_case(b"is") {
            return false;
        }
        let (mut next, end) = word(end);
        if next.eq_ignore_ascii_case(b"not") {
            next = word(end).0;
        }
        next.eq_ignore_ascii_case(b"distinct")
    })
}

/// Whether `old` or `new` stands after a `RETURNING` without a column.
fn returns_a_written_row(b: &[u8]) -> bool {
    let part = |c: Option<&u8>| c.is_some_and(|c| is_identifier_byte(*c) || *c >= 0x80);
    let word = |k: usize, w: &[u8]| {
        b.get(k..k + w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w)) && !part(b.get(k + w.len())) && !(k > 0 && part(b.get(k - 1)))
    };
    let Some(from) = memchr::memchr2_iter(b'r', b'R', b).find(|k| word(*k, b"returning")) else { return false };
    (from + 9..b.len()).any(|k| {
        (word(k, b"old") || word(k, b"new"))
            && !(k > 0 && b[k - 1] == b'.')
            && (b.get(k + 3) != Some(&b'.') || b.get(k + 4) == Some(&b'*'))
    })
}

/// Whether one of `words` is what follows `at`.
fn opens_with(b: &[u8], at: usize, words: &[&[u8]]) -> bool {
    let mut at = at;
    while b.get(at).is_some_and(u8::is_ascii_whitespace) {
        at += 1;
    }
    let word = &b[at.min(b.len())..name_end(b, at)];
    words.iter().any(|w| word.eq_ignore_ascii_case(w))
}

/// Whether the parenthesis at `open` holds a comma of its own and no query.
/// `left`: how much of the text may still be read to tell.
fn is_a_list(b: &[u8], open: usize, left: &mut usize) -> bool {
    if opens_with(b, open + 1, &[b"select", b"with", b"values"]) {
        return false;
    }
    let mut depth = 0usize;
    let mut i = open;
    while i < b.len() {
        if let Some(end) = skip_quoted(b, i) {
            let end = end.max(i + 1);
            *left = left.saturating_sub(end - i);
            i = end;
        } else {
            match b[i] {
                b'(' | b'[' => depth += 1,
                b')' | b']' => {
                    depth -= 1;
                    if depth == 0 {
                        return false;
                    }
                }
                b',' if depth == 1 => return true,
                _ => {}
            }
            i += 1;
            *left = left.saturating_sub(1);
        }
        if *left == 0 {
            return true;
        }
    }
    false
}

/// Whether a name `FROM`, `JOIN`, `UPDATE` or `INTO` gives a relation stands
/// alone as a value somewhere. `subquery`: the text has one, whose alias
/// follows its parenthesis.
fn has_a_lone_name(b: &[u8], subquery: bool) -> bool {
    let blanks = |at: usize| at + b[at.min(b.len())..].iter().take_while(|c| c.is_ascii_whitespace()).count();
    // The name at `at`, the last of `s.t`, and its alias; where they end.
    let named = |at: usize| -> (bool, usize) {
        let mut at = blanks(at);
        let mut end = name_end(b, at);
        while b.get(end) == Some(&b'.') && name_end(b, end + 1) > end + 1 {
            at = end + 1;
            end = name_end(b, at);
        }
        if end == at {
            return (false, at);
        }
        if stands_alone(b, at, end) {
            return (true, end);
        }
        let mut next = blanks(end);
        let mut last = name_end(b, next);
        if b[next.min(b.len())..last].eq_ignore_ascii_case(b"as") {
            next = blanks(last);
            last = name_end(b, next);
        }
        if last == next || NO_ALIAS.iter().any(|w| b[next..last].eq_ignore_ascii_case(w.as_bytes())) {
            return (false, end);
        }
        (stands_alone(b, next, last), last)
    };
    let part = |c: Option<&u8>| c.is_some_and(|c| is_identifier_byte(*c) || *c >= 0x80);
    for word in [&b"from"[..], b"join", b"update", b"into"] {
        for k in memchr::memchr2_iter(word[0], word[0].to_ascii_uppercase(), b) {
            if !b.get(k..k + word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
                || part(b.get(k + word.len()))
                || (k > 0 && part(b.get(k - 1)))
            {
                continue;
            }
            let mut at = k + word.len();
            loop {
                let (alone, end) = named(at);
                if alone {
                    return true;
                }
                let next = blanks(end);
                if b.get(next) != Some(&b',') || end == at {
                    break;
                }
                at = next + 1;
            }
        }
    }
    subquery
        && memchr::memchr_iter(b')', b).any(|k| {
            let mut at = blanks(k + 1);
            let mut end = name_end(b, at);
            if b[at.min(b.len())..end].eq_ignore_ascii_case(b"as") {
                at = blanks(end);
                end = name_end(b, at);
            }
            end > at && !NO_ALIAS.iter().any(|w| b[at..end].eq_ignore_ascii_case(w.as_bytes())) && stands_alone(b, at, end)
        })
}

/// Whether the name in `at..end` stands somewhere else as a whole operand:
/// not `t.a`, `t(…)`, `FROM t` or `t.t`.
fn stands_alone(b: &[u8], at: usize, end: usize) -> bool {
    const BEFORE: &[&[u8]] = &[
        b"select", b"distinct", b"all", b"by", b"then", b"else", b"when", b"returning", b"where", b"and", b"or", b"not", b"having",
        b"on",
    ];
    const AFTER: &[&[u8]] = &[
        b"from", b"as", b"is", b"order", b"asc", b"desc", b"nulls", b"where", b"group", b"having", b"union", b"intersect", b"except",
        b"limit", b"offset", b"fetch", b"for", b"then", b"else", b"when", b"end", b"and", b"or", b"window", b"on",
    ];
    let quotes = usize::from(b[at] == b'"');
    let name = &b[at + quotes..(end - quotes).max(at + quotes)];
    let Some(&first) = name.first() else { return false };
    let part = |c: Option<&u8>| c.is_some_and(|c| is_identifier_byte(*c) || *c >= 0x80);
    // `SELECT t r FROM …`: the word after the name is the item's own name.
    let ends_an_item = |end: usize| {
        let next = end + b[end..].iter().take_while(|c| c.is_ascii_whitespace()).count();
        match b.get(next) {
            None | Some(b',' | b')' | b';') => true,
            Some(_) => b[next..name_end(b, next)].eq_ignore_ascii_case(b"from"),
        }
    };
    memchr::memchr2_iter(first.to_ascii_lowercase(), first.to_ascii_uppercase(), b).any(|k| {
        if k == at + quotes
            || !b.get(k..k + name.len()).is_some_and(|w| w.eq_ignore_ascii_case(name))
            || part(b.get(k + name.len()))
            || (k > 0 && part(b.get(k - 1)))
        {
            return false;
        }
        let quoted = k > 0 && b[k - 1] == b'"';
        let mut before = if quoted { k - 1 } else { k };
        let mut after = k + name.len() + usize::from(quoted);
        while before > 0 && b[before - 1].is_ascii_whitespace() {
            before -= 1;
        }
        while b.get(after).is_some_and(u8::is_ascii_whitespace) {
            after += 1;
        }
        let follows = match b.get(after) {
            None | Some(b',' | b')' | b']' | b':' | b';' | b'=' | b'<' | b'>' | b'!' | b'|') => true,
            // `t.*`, a call's argument.
            Some(b'.') => b.get(after + 1) == Some(&b'*') && matches!(before.checked_sub(1).map(|p| b[p]), Some(b'(')),
            Some(_) => {
                let end = name_end(b, after);
                AFTER.iter().any(|w| w.eq_ignore_ascii_case(&b[after..end])) || (end > after && ends_an_item(end))
            }
        };
        follows
            && match before.checked_sub(1).map(|p| b[p]) {
                Some(b',' | b'(' | b'[' | b'=' | b'<' | b'>' | b'|') => true,
                Some(c) if is_identifier_byte(c) => {
                    let word = &b[name_start(b, before)..before];
                    BEFORE.iter().any(|w| w.eq_ignore_ascii_case(word))
                }
                _ => false,
            }
    })
}

/// Whether `count(x)`, `x IS NULL` or `x IS NOT NULL` may be of a relation's
/// row: `x` stands elsewhere in the text as a relation's name does.
fn tests_a_row(b: &[u8]) -> bool {
    /// Of a text that tests more names than this each is read for itself.
    const MOST: usize = 64;
    let blank = |i: usize| b.get(i).is_some_and(u8::is_ascii_whitespace);
    // The names looked for already: each is looked for in the whole text.
    let mut met: Vec<&[u8]> = Vec::new();
    let mut may_be = |at: usize, end: usize| -> bool {
        let name = &b[at..end];
        if met.contains(&name) {
            return false;
        }
        if met.len() == MOST {
            return true;
        }
        met.push(name);
        names_a_relation(b, at, end)
    };
    for open in memchr::memchr_iter(b'(', b) {
        if open < 5 || !b[open - 5..open].eq_ignore_ascii_case(b"count") {
            continue;
        }
        let mut at = open + 1;
        while blank(at) {
            at += 1;
        }
        for word in [&b"distinct"[..], b"all"] {
            if b.get(at..at + word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word)) && blank(at + word.len()) {
                at += word.len();
                while blank(at) {
                    at += 1;
                }
            }
        }
        let mut end = name_end(b, at);
        // `s.t.*`: the last name before the star.
        while b.get(end) == Some(&b'.') && name_end(b, end + 1) > end + 1 {
            at = end + 1;
            end = name_end(b, at);
        }
        if b.get(end) == Some(&b'.') || b.get(end) == Some(&b')') || blank(end) {
            if end > at && may_be(at, end) {
                return true;
            }
        }
    }
    for i in memchr::memchr2_iter(b'i', b'I', b) {
        if i < 2 || !blank(i - 1) || !blank(i + 2) || !matches!(b[i + 1], b's' | b'S') {
            continue;
        }
        let mut end = i - 1;
        while end > 0 && blank(end - 1) {
            end -= 1;
        }
        if end > 2 && b[end - 1] == b'*' && b[end - 2] == b'.' {
            end -= 2;
        }
        let at = name_start(b, end);
        if at < end && may_be(at, end) {
            return true;
        }
    }
    false
}

/// The end of the name at `at`, quoted or bare; `at` where there is none.
fn name_end(b: &[u8], at: usize) -> usize {
    if b.get(at) == Some(&b'"') {
        return memchr::memchr(b'"', &b[at + 1..]).map_or(at, |n| at + n + 2);
    }
    at + b[at.min(b.len())..].iter().take_while(|c| is_identifier_byte(**c) || **c >= 0x80).count()
}

/// The start of the name that ends at `end`; `end` where there is none.
fn name_start(b: &[u8], end: usize) -> usize {
    if end > 1 && b[end - 1] == b'"' {
        return memchr::memrchr(b'"', &b[..end - 1]).unwrap_or(end);
    }
    end - b[..end].iter().rev().take_while(|c| is_identifier_byte(**c) || **c >= 0x80).count()
}

/// Whether the name in `at..end` stands somewhere else as a relation of a
/// `FROM` list, or its alias, may.
fn names_a_relation(b: &[u8], at: usize, end: usize) -> bool {
    // Words before an expression, not a relation.
    const BEFORE_VALUES: &[&[u8]] = &[
        b"select", b"where", b"and", b"or", b"by", b"on", b"not", b"when", b"then", b"else", b"distinct", b"set", b"returning",
        b"case", b"in", b"like", b"having", b"between", b"all", b"any", b"is",
    ];
    let quotes = usize::from(b[at] == b'"');
    let name = &b[at + quotes..end - quotes];
    let Some(&first) = name.first() else { return false };
    let part = |c: Option<&u8>| c.is_some_and(|c| is_identifier_byte(*c) || *c >= 0x80);
    memchr::memchr2_iter(first.to_ascii_lowercase(), first.to_ascii_uppercase(), b).any(|k| {
        if k == at + quotes
            || !b.get(k..k + name.len()).is_some_and(|w| w.eq_ignore_ascii_case(name))
            || part(b.get(k + name.len()))
            || (k > 0 && part(b.get(k - 1)))
        {
            return false;
        }
        let mut before = if k > 0 && b[k - 1] == b'"' { k - 1 } else { k };
        // `FROM s.t`.
        while before > 1 && b[before - 1] == b'.' {
            let start = name_start(b, before - 1);
            if start == before - 1 {
                return false;
            }
            before = start;
        }
        while before > 0 && b[before - 1].is_ascii_whitespace() {
            before -= 1;
        }
        match before.checked_sub(1).map(|p| b[p]) {
            Some(b')' | b'"') => true,
            // A further one of a list.
            Some(b',') => b[..before].windows(4).any(|w| w.eq_ignore_ascii_case(b"from")),
            Some(c) if is_identifier_byte(c) || c >= 0x80 => {
                let word = &b[name_start(b, before)..before];
                !BEFORE_VALUES.iter().any(|w| w.eq_ignore_ascii_case(word))
            }
            _ => false,
        }
    })
}

/// The statement with its whole rows written out, `None` when it has none.
pub(crate) fn rewrite(sql: &str, columns_of: ColumnsOf<'_>) -> Option<String> {
    if !may_have_one(sql) {
        return None;
    }
    let mut out: Option<String> = None;
    // Rows nest: each round writes the outermost.
    for _ in 0..32 {
        let next = {
            let sql = out.as_deref().unwrap_or(sql);
            let text = Text::new(sql)?;
            // A view keeps the row as written: its columns are the table's
            // when it is read. A routine's body is read when it runs.
            if text.is(0, "CREATE") {
                let mut i = 1;
                while i < text.t.len() && !text.is(i, "AS") {
                    if text.is_any(i, &["VIEW", "FUNCTION", "PROCEDURE", "TRIGGER", "POLICY", "RULE"]) && !text.is(i - 1, "MATERIALIZED") {
                        return None;
                    }
                    i += 1;
                }
            }
            let reader = Reader::new(text, columns_of);
            let edits = reader.edits();
            if edits.is_empty() {
                break;
            }
            with_edits(sql, edits)
        };
        out = Some(next);
    }
    out
}

/// What two rows of different lengths are refused with.
pub(crate) const UNEQUAL_ROWS: &str = "unequal number of entries in row expressions";

/// Keeps the statement's first refusal for [`take_refused`].
fn refuse(code: &'static str, message: String) {
    REFUSED.with_borrow_mut(|refused| {
        refused.get_or_insert((code, message));
    });
}

/// Why the statement [`rewrite_in`] was last given on this thread is refused:
/// a row in it that is none.
pub(crate) fn take_refused() -> Option<(&'static str, String)> {
    REFUSED.take()
}

thread_local! {
    /// The refusal of the statement being read ([`take_refused`]).
    static REFUSED: std::cell::RefCell<Option<(&'static str, String)>> = const { std::cell::RefCell::new(None) };
    /// Whether a row has been written as its columns ([`take_written`]).
    static WRITTEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The names of the session's temporary tables while its statement is
    /// rewritten ([`with_temporary`]).
    static TEMPORARY: std::cell::RefCell<Vec<(String, String)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Whether `name` is a temporary table of the session ([`with_temporary`]).
pub(super) fn is_temporary(name: &str) -> bool {
    TEMPORARY.with(|t| t.borrow().iter().any(|(n, _)| n == name))
}

/// The name such a table is kept under.
pub(crate) fn temporary_kept_as(name: &str) -> Option<String> {
    TEMPORARY.with(|t| t.borrow().iter().find(|(n, _)| n == name).map(|(_, kept)| kept.clone()))
}

/// Runs `f` (a statement's text rewrites) with `names`, each with the name it
/// is kept under, known as temporary tables: their columns are not those of a table of the same name, and the
/// statement is read again once it names them by their own.
pub(crate) fn with_temporary<T>(names: Vec<(String, String)>, f: impl FnOnce() -> T) -> T {
    if names.is_empty() {
        return f();
    }
    let before = TEMPORARY.with(|t| t.replace(names));
    let out = f();
    TEMPORARY.with(|t| t.replace(before));
    out
}

/// Whether [`rewrite_in`] has written a row on this thread since this was
/// last asked: its columns are those the table had then.
pub(crate) fn take_written() -> bool {
    WRITTEN.replace(false)
}

/// Says that the running rewrite wrote out a table's columns
/// ([`take_written`]).
pub(super) fn note_written() {
    WRITTEN.set(true);
    crate::core::rql::prepared::note_rewritten();
}

/// [`rewrite`] over the database's tables.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Option<String> {
    REFUSED.take();
    let fields_asked = memchr::memmem::find(sql.as_bytes(), b").").is_some();
    let columns_of = |name: &str| -> Option<Vec<Column>> {
        if is_temporary(name) {
            return None;
        }
        let view = database.schema_view(name)?;
        let fields = &view.schema().fields;
        let columnar = view.schema().special.is_columnar();
        let types = match fields_asked {
            true => crate::core::rql::catalog_model::columns_with_modifiers(database, name).unwrap_or_default(),
            false => Vec::new(),
        };
        // (Only a type of characters or bits reads otherwise without its length.)
        let ty = |column: &str| {
            let (_, oid, modifier) = types.iter().find(|(name, _, _)| name.eq_ignore_ascii_case(column))?;
            let modifier = matches!(oid, 1042 | 1560).then_some(i64::from(*modifier));
            crate::core::rql::catalog_model::format_type(i64::from(*oid), modifier)
        };
        Some(
            crate::core::rql::nullable::visible_fields(fields)
                .iter()
                .map(|f| Column {
                    json: columnar && f.json_text,
                    ty: ty(&f.name),
                    ..Column::new(&f.name, !crate::core::rql::nullable::is_nullable(&f.name, fields))
                })
                .collect(),
        )
    };
    let out = rewrite(sql, &columns_of)?;
    note_written();
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::{Column, rewrite};

    fn columns(name: &str) -> Option<Vec<Column>> {
        let names: &[&str] = match name {
            "a" => &["id", "name"],
            "b" => &["id", "a_id", "label"],
            "sm" => &["id", "sm"],
            "q" => &["order", "Up"],
            _ => return None,
        };
        Some(names.iter().map(|n| Column { ty: Some("text".into()), ..Column::new(n, *n == "id") }).collect())
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(rewrite(sql, &columns).as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    const B: &str = "'id', b.id, 'a_id', b.a_id, 'label', b.label";

    #[test]
    fn a_tables_row_is_its_columns() {
        check("SELECT row_to_json(b) FROM b", &format!("SELECT __rdb_record_json({B}) AS row_to_json FROM b"));
        check("SELECT to_json(b.*)::text FROM b", &format!("SELECT __rdb_record_json({B})::text AS to_json FROM b"));
        check("SELECT to_jsonb(b) - 'id' FROM b", &format!("SELECT to_jsonb(__rdb_record_json({B})) - 'id' FROM b"));
        check("SELECT row_to_json(b, true) AS j FROM b", &format!("SELECT __rdb_record_json_of(1, 1, {B}) AS j FROM b"));
        check("SELECT json_agg(b ORDER BY id) FROM b", &format!("SELECT json_agg(__rdb_row_json(1, {B}) ORDER BY id) FROM b"));
        check("SELECT to_json(q) FROM q", "SELECT __rdb_record_json('order', q.\"order\", 'Up', q.\"Up\") AS to_json FROM q");
    }

    #[test]
    fn a_column_of_the_name_is_the_column() {
        check("SELECT to_json(sm) FROM sm", "(as written)");
        check("SELECT (SELECT json_agg(sm) FROM b sm) FROM sm", "(as written)");
        check("SELECT to_json(s) FROM generate_series(1, 2) s", "(as written)");
        check("SELECT to_json(v) FROM unknown v", "(as written)");
        check("SELECT to_json(id) FROM b", "(as written)");
    }

    #[test]
    fn derived_tables_and_with_queries() {
        check(
            "SELECT coalesce(json_agg(x), '[]') FROM (SELECT b.*, a.name AS n FROM b JOIN a ON a.id = b.a_id) x",
            "SELECT coalesce(json_agg(__rdb_row_json(1, 'id', x.id, 'a_id', x.a_id, 'label', x.label, 'n', x.n)), '[]') \
             FROM (SELECT b.*, a.name AS n FROM b JOIN a ON a.id = b.a_id) x",
        );
        check(
            "WITH x (k) AS (SELECT * FROM a) SELECT jsonb_agg(x) FROM x",
            "WITH x (k) AS (SELECT * FROM a) SELECT jsonb_agg(__rdb_record_json('k', x.k, 'name', x.name)) FROM x",
        );
        check(
            "SELECT row_to_json(v) FROM (VALUES (1, 'a')) v(k, t)",
            "SELECT __rdb_record_json('k', v.k, 't', v.t) AS row_to_json FROM (VALUES (1, 'a')) v(k, t)",
        );
        check(
            "SELECT json_agg(x) FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) AS p, 1 FROM a) x",
            "SELECT json_agg(__rdb_row_json(1, 'p', x.p, '?column?', x.\"1\")) \
             FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) AS p, 1 FROM a) x",
        );
        // Two columns of one name.
        check("SELECT json_agg(x) FROM (SELECT a.id, b.id FROM a, b) x", "(as written)");
    }

    #[test]
    fn an_outer_joins_missing_row_is_null() {
        check(
            "SELECT json_agg(b) FROM a LEFT JOIN b ON b.a_id = a.id",
            &format!("SELECT json_agg(__rdb_row_json(num_nonnulls(b.id), {B})) FROM a LEFT JOIN b ON b.a_id = a.id"),
        );
        check(
            "SELECT to_json(l) FROM a LEFT JOIN LATERAL (SELECT max(b.id) AS m FROM b WHERE b.a_id = a.id) l ON true",
            "SELECT __rdb_record_json('m', l.m) AS to_json FROM a \
             LEFT JOIN LATERAL (SELECT max(b.id) AS m FROM b WHERE b.a_id = a.id) l ON true",
        );
        check(
            "SELECT to_json(l) FROM a LEFT JOIN LATERAL (SELECT unnest(a.ia) AS m) l ON true",
            "SELECT __rdb_record_json_of(0, num_nonnulls(l.m), 'm', l.m) AS to_json FROM a \
             LEFT JOIN LATERAL (SELECT unnest(a.ia) AS m) l ON true",
        );
    }

    #[test]
    fn nested_documents() {
        check(
            "SELECT a.id, (SELECT json_agg(b) FROM b WHERE b.a_id = a.id) FROM a",
            &format!("SELECT a.id, (SELECT json_agg(__rdb_row_json(1, {B})) FROM b WHERE b.a_id = a.id) FROM a"),
        );
        check(
            "SELECT json_agg(row_to_json((SELECT d FROM (SELECT a.id, a.name AS n) d))) FROM a",
            "SELECT json_agg(__rdb_record_json('id', a.id, 'n', a.name)) FROM a",
        );
        // Its `count(*)` stays in the subquery, whose row it counts.
        check(
            "SELECT row_to_json((SELECT d FROM (SELECT a.id, count(*) AS n) d)) FROM a",
            "SELECT to_json((SELECT __rdb_record_json('id', d.id, 'n', d.n) AS \"d\" FROM (SELECT a.id, count(*) AS n) d)) AS row_to_json FROM a",
        );
        check(
            "SELECT json_build_object('a', a, 'k', 1) FROM a",
            "SELECT json_build_object('a', __rdb_record_json('id', a.id, 'name', a.name), 'k', 1) FROM a",
        );
    }

    #[test]
    fn rows_written_out_and_arrays_of_rows() {
        check("SELECT row_to_json(ROW(1, 'a'))", "SELECT __rdb_record_json('f1', 1, 'f2', 'a') AS row_to_json");
        check("SELECT to_json((1, ROW(2)))", "SELECT __rdb_record_json('f1', 1, 'f2', __rdb_record_json('f1', 2)) AS to_json");
        check("SELECT to_json((1))", "(as written)");
        check("SELECT json_agg(ROW()) FROM a", "SELECT json_agg(__rdb_row_json(1)) FROM a");
        check(
            "SELECT array_to_json(array_agg(a)) FROM a",
            "SELECT ('[' || string_agg(coalesce(__rdb_record_json('id', a.id, 'name', a.name)::text, 'null'), ',' )  || ']')::json \
             AS array_to_json FROM a",
        );
    }

    #[test]
    fn writes_returning_and_views() {
        check(
            "UPDATE a SET name = 'x' WHERE id = 1 RETURNING row_to_json(a)",
            "UPDATE a SET name = 'x' WHERE id = 1 RETURNING __rdb_record_json('id', a.id, 'name', a.name) AS row_to_json",
        );
        check(
            "INSERT INTO a VALUES (1, 'x') RETURNING to_jsonb(a) AS j",
            "INSERT INTO a VALUES (1, 'x') RETURNING to_jsonb(__rdb_record_json('id', a.id, 'name', a.name)) AS j",
        );
        check(
            "INSERT INTO a (id, name) VALUES (1, 'x') ON CONFLICT DO NOTHING RETURNING row_to_json(a) AS j",
            "INSERT INTO a (id, name) VALUES (1, 'x') ON CONFLICT DO NOTHING RETURNING __rdb_record_json('id', a.id, 'name', a.name) AS j",
        );
        check("CREATE VIEW v AS SELECT row_to_json(a) AS j FROM a", "(as written)");
    }

    #[test]
    fn rows_are_counted_and_tested_for_null() {
        check("SELECT count(b) FROM b", "SELECT count(*) FROM b");
        check("SELECT pg_catalog.count(x) AS n FROM (SELECT * FROM b) x", "SELECT pg_catalog.count(*) AS n FROM (SELECT * FROM b) x");
        check("SELECT count(b.*) FROM a LEFT JOIN b ON b.a_id = a.id", "SELECT count(b.id) FROM a LEFT JOIN b ON b.a_id = a.id");
        check(
            "SELECT count(x) FROM a LEFT JOIN (SELECT label FROM b) x ON true",
            "SELECT count(nullif(num_nonnulls(x.label), 0)) FROM a LEFT JOIN (SELECT label FROM b) x ON true",
        );
        check(
            "SELECT count(DISTINCT a) FROM a",
            "SELECT count(DISTINCT to_jsonb(__rdb_record_json('id', a.id, 'name', a.name))) FROM a",
        );
        check(
            "SELECT a.id, json_agg(b) FILTER (WHERE b IS NOT NULL) FROM a LEFT JOIN b ON b.a_id = a.id GROUP BY a.id",
            &format!(
                "SELECT a.id, json_agg(__rdb_row_json(num_nonnulls(b.id), {B})) \
                 FILTER (WHERE (b.id IS NOT NULL AND b.a_id IS NOT NULL AND b.label IS NOT NULL)) \
                 FROM a LEFT JOIN b ON b.a_id = a.id GROUP BY a.id"
            ),
        );
        check("SELECT a.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE b IS NULL", "SELECT a.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE (b.id IS NULL)");
        check(
            "SELECT 1 FROM (SELECT name FROM a) x WHERE x.* IS NULL",
            "SELECT 1 FROM (SELECT name FROM a) x WHERE (x.name IS NULL)",
        );
        // Columns, and a count of the query around.
        check("SELECT count(label), label AS b FROM b WHERE label IS NULL", "(as written)");
        check("SELECT count(sm) FROM sm WHERE sm IS NULL", "(as written)");
        check("SELECT count(b.label) FROM b WHERE b.label IS NOT NULL", "(as written)");
        check("SELECT (SELECT count(a) FROM b) FROM a", "(as written)");
    }

    #[test]
    fn merged_columns_and_functions_in_from() {
        check(
            "SELECT row_to_json(x) FROM (SELECT * FROM b JOIN a USING (id)) x",
            "SELECT __rdb_record_json('id', x.id, 'a_id', x.a_id, 'label', x.label, 'name', x.name) AS row_to_json \
             FROM (SELECT * FROM b JOIN a USING (id)) x",
        );
        check(
            "SELECT row_to_json(x) FROM (SELECT * FROM a NATURAL LEFT JOIN b) x",
            "SELECT __rdb_record_json('id', x.id, 'name', x.name, 'a_id', x.a_id, 'label', x.label) AS row_to_json \
             FROM (SELECT * FROM a NATURAL LEFT JOIN b) x",
        );
        check(
            "SELECT row_to_json(j) FROM jsonb_to_recordset('[]') AS j(a int, b numeric(10,2))",
            "SELECT __rdb_record_json('a', j.a, 'b', j.b) AS row_to_json FROM jsonb_to_recordset('[]') AS j(a int, b numeric(10,2))",
        );
        check(
            "SELECT to_json(g) FROM generate_series(1, 2) WITH ORDINALITY AS g(n, o)",
            "SELECT __rdb_record_json('n', g.n, 'o', g.o) AS to_json FROM generate_series(1, 2) WITH ORDINALITY AS g(n, o)",
        );
        // The table, in a query of its name.
        check(
            "WITH b AS (SELECT * FROM b) SELECT count(b), json_agg(b) FROM b",
            &format!("WITH b AS (SELECT * FROM b) SELECT count(*), json_agg(__rdb_row_json(1, {B})) FROM b"),
        );
        // One column's row is its value.
        check("SELECT to_json(g) FROM generate_series(1, 2) AS g(n)", "(as written)");
        check(
            "SELECT json_object_agg(a.id, a ORDER BY a.id) FROM a",
            "SELECT json_object_agg(a.id, __rdb_record_json('id', a.id, 'name', a.name) ORDER BY a.id) FROM a",
        );
        check(
            "SELECT jsonb_agg(DISTINCT a) FROM a",
            "SELECT jsonb_agg(DISTINCT __rdb_record('id', a.id, 'name', a.name)) FROM a",
        );
    }

    #[test]
    fn a_row_is_a_value() {
        const A: &str = "__rdb_record('id', a.id, 'name', a.name)";
        for (sql, expected) in [
            ("SELECT ROW(1, 'a')", "SELECT __rdb_record('f1', 1, 'f2', 'a') AS \"row\"".to_string()),
            ("SELECT (1, 'a')", "SELECT __rdb_record('f1', 1, 'f2', 'a') AS \"row\"".to_string()),
            ("SELECT ROW()", "SELECT __rdb_record() AS \"row\"".to_string()),
            ("SELECT (id, name) AS p FROM a", "SELECT __rdb_record('f1', id, 'f2', name) AS p FROM a".to_string()),
            ("SELECT (id, name)::text FROM a", "SELECT __rdb_record('f1', id, 'f2', name)::text AS \"row\" FROM a".to_string()),
            (
                "SELECT ROW(1, (2, 3))",
                "SELECT __rdb_record('f1', 1, 'f2', __rdb_record('f1', 2, 'f2', 3)) AS \"row\"".to_string(),
            ),
            ("SELECT count((id, name)) FROM a", "SELECT count(__rdb_record('f1', id, 'f2', name)) FROM a".to_string()),
            ("SELECT array_agg(a) FROM a", format!("SELECT array_agg({A}) FROM a")),
            ("SELECT a FROM a", format!("SELECT {A} AS \"a\" FROM a")),
            ("SELECT x FROM a x", "SELECT __rdb_record('id', x.id, 'name', x.name) AS \"x\" FROM a x".to_string()),
            ("SELECT id FROM a ORDER BY a DESC", format!("SELECT id FROM a ORDER BY {A} DESC")),
            ("SELECT id FROM a WHERE a = a", format!("SELECT id FROM a WHERE {A} = {A}")),
            (
                "SELECT id FROM a WHERE a::text = 'x' AND (a)::text <> a::varchar",
                format!("SELECT id FROM a WHERE {A}::text = 'x' AND ({A})::text <> {A}::varchar"),
            ),
            (
                "SELECT ROW(1, 2) IS DISTINCT FROM ROW(1, 3)",
                "SELECT (1 IS DISTINCT FROM 1 OR 2 IS DISTINCT FROM 3)".to_string(),
            ),
            (
                "SELECT id FROM a WHERE (id, (name, id = 1)) IS NOT DISTINCT FROM (1, ('x', true))",
                "SELECT id FROM a WHERE (id IS NOT DISTINCT FROM 1 AND (name IS NOT DISTINCT FROM 'x' AND (id = 1) IS NOT DISTINCT FROM true))".to_string(),
            ),
            (
                "SELECT id FROM a WHERE (id, name) IS DISTINCT FROM ((SELECT 1), 'x')",
                "SELECT id FROM a WHERE (id IS DISTINCT FROM (SELECT 1) OR name IS DISTINCT FROM 'x')".to_string(),
            ),
            (
                "SELECT ROW(id, a) IS DISTINCT FROM ROW(1, NULL) FROM a",
                format!("SELECT (id IS DISTINCT FROM 1 OR {A} IS DISTINCT FROM NULL) FROM a"),
            ),
            (
                "SELECT ROW(1, 2) IS DISTINCT FROM NULL",
                "SELECT __rdb_record('f1', 1, 'f2', 2) IS DISTINCT FROM NULL".to_string(),
            ),
            (
                "SELECT id FROM a WHERE (id, name) IS NOT DISTINCT FROM NULL",
                "SELECT id FROM a WHERE __rdb_record('f1', id, 'f2', name) IS NOT DISTINCT FROM NULL".to_string(),
            ),
            ("SELECT id FROM a WHERE a IS DISTINCT FROM NULL", format!("SELECT id FROM a WHERE {A} IS DISTINCT FROM NULL")),
            ("SELECT (a).name FROM a", "SELECT a.name FROM a".to_string()),
            ("SELECT (ROW(1, 2)).f2", "SELECT (2) AS f2".to_string()),
        ] {
            check(sql, &expected);
        }
    }

    #[test]
    fn a_field_of_a_column_that_is_a_row() {
        const A: &str = "__rdb_record('id', a.id, 'name', a.name)";
        let field = |of: &str, n: usize| format!("CAST(__rdb_record_field({of}, {n}) AS text)");
        for (sql, expected) in [
            (
                "WITH w AS (UPDATE a SET id = 1 RETURNING a AS r) SELECT (r).id, (w.r).name || '!' FROM w WHERE (r).id > 1",
                format!(
                    "WITH w AS (UPDATE a SET id = 1 RETURNING {A} AS r) SELECT {} AS \"id\", {} || '!' FROM w WHERE {} > 1",
                    field("r", 1),
                    field("w.r", 2),
                    field("r", 1)
                ),
            ),
            (
                "WITH w AS (DELETE FROM a RETURNING a) SELECT (a).* FROM w",
                format!("WITH w AS (DELETE FROM a RETURNING {A} AS \"a\") SELECT {} AS \"id\", {} AS \"name\" FROM w", field("a", 1), field("a", 2)),
            ),
            (
                "WITH w(q) AS (SELECT a FROM a), v AS (SELECT q FROM w) SELECT (q).id::int FROM v",
                format!("WITH w(q) AS (SELECT {A} AS \"a\" FROM a), v AS (SELECT q FROM w) SELECT {}::int AS \"id\" FROM v", field("q", 1)),
            ),
            ("SELECT (r).name FROM (SELECT x r FROM a x) q", {
                let row = "__rdb_record('id', x.id, 'name', x.name)";
                format!("SELECT {} AS \"name\" FROM (SELECT {row} r FROM a x) q", field("r", 2))
            }),
            ("WITH w AS (SELECT 1, a \"r\" FROM a) SELECT (w.r).id FROM w", {
                format!("WITH w AS (SELECT 1, {A} \"r\" FROM a) SELECT {} AS \"id\" FROM w", field("w.r", 1))
            }),
            ("DELETE FROM a RETURNING a r", format!("DELETE FROM a RETURNING {A} r")),
        ] {
            check(sql, &expected);
        }
        super::take_refused();
        assert!(rewrite("WITH w AS (DELETE FROM a RETURNING a AS r) SELECT (r).zz FROM w", &columns).is_some());
        assert_eq!(super::take_refused(), Some(("42703", "column \"zz\" not found in data type a".to_string())));
    }

    /// The type of a field is told by the constant, the cast or the column it
    /// is made of.
    #[test]
    fn a_field_of_a_row_written_out() {
        let field = |of: &str, n: usize, ty: &str| format!("CAST(__rdb_record_field({of}, {n}) AS {ty})");
        let fields = |sql: &str| {
            super::take_refused();
            let out = rewrite(sql, &columns).unwrap_or_default();
            (out, super::take_refused().map(|(code, _)| code))
        };
        for (sql, expected) in [
            ("SELECT (r).f1 FROM (SELECT ROW(1, 'b') AS r) q", field("r", 1, "integer")),
            ("SELECT (r).f2 FROM (SELECT ROW(1, 'b') r) q", field("r", 2, "text")),
            ("SELECT (r).f1 + 1 FROM (SELECT ROW(id::int, name) AS r FROM a) q", field("r", 1, "int")),
            ("SELECT (q.r).f2 FROM (SELECT ROW(id, a.name) AS r FROM a) q", field("q.r", 2, "text")),
            ("SELECT (r).f1 FROM (SELECT ROW(CAST(id AS numeric(4, 1)), 2) AS r FROM a) q", field("r", 1, "numeric(4, 1)")),
            ("SELECT (r).f2 FROM (SELECT ROW(-1.5, 5000000000) AS r) q", field("r", 2, "bigint")),
            ("SELECT (r).f1 FROM (SELECT ROW(-1.5, 5000000000) AS r) q", field("r", 1, "numeric")),
            ("SELECT (q.r).f1 FROM (SELECT ROW(1, 'a') AS r UNION ALL SELECT ROW(2, 'b')) q", field("q.r", 1, "integer")),
            (
                "WITH RECURSIVE q(r, n) AS (SELECT ROW(1, 'a'), 1 UNION ALL SELECT ROW(n + 1, 'b'), n + 1 FROM q WHERE n < 3) SELECT (r).f1 + 1 FROM q",
                field("r", 1, "integer"),
            ),
            ("SELECT (d).n FROM (SELECT x AS d FROM (SELECT id, 1 AS n FROM a) x) q", field("d", 2, "integer")),
            ("WITH w AS (UPDATE a SET id = 1 RETURNING ROW(id, true) AS r) SELECT (r).f2 FROM w", field("r", 2, "boolean")),
            (
                "WITH w AS (MERGE INTO a t USING b s ON t.id = s.id WHEN MATCHED THEN DELETE RETURNING t AS r, merge_action()) SELECT (r).name FROM w",
                field("r", 2, "text"),
            ),
            (
                "WITH w AS (MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN DELETE RETURNING old, b) SELECT (b).label, (old).id FROM w",
                field("b", 3, "text"),
            ),
        ] {
            let (out, refused) = fields(sql);
            assert!(out.contains(&expected) && refused.is_none(), "{sql}: {out} {refused:?}");
        }
        for (sql, code) in [
            ("SELECT (r).f3 FROM (SELECT ROW(1, 'b') AS r) q", "42703"),
            // Nothing says what these are.
            ("SELECT (r).f1 FROM (SELECT ROW(id + 1, name) AS r FROM a) q", "0A000"),
            ("SELECT (r).f1 FROM (SELECT ROW(id::int + 1, name) AS r FROM a) q", "0A000"),
            // PostgreSQL stops at the row of another type.
            ("SELECT (r).f1 FROM (SELECT ROW(1, 'a') AS r UNION ALL SELECT ROW(2.5, 'b')) q", "0A000"),
        ] {
            assert_eq!(fields(sql).1, Some(code), "{sql}");
        }
        // The branches agree on a type that the first does not tell.
        let (out, _) = fields("SELECT (x).n FROM (SELECT x FROM (SELECT 1 AS n UNION ALL SELECT 2.5) x) q");
        assert!(out.contains("AS numeric)"), "{out}");
        let (_, refused) = fields("SELECT (x).n FROM (SELECT x FROM (SELECT 1 AS n UNION ALL SELECT id + 1 FROM a) x) q");
        assert_eq!(refused, Some("0A000"));
        let (out, _) = fields("WITH RECURSIVE r AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM r WHERE i < 3) SELECT (q.r).i FROM (SELECT r FROM r) q");
        assert!(out.contains("AS integer)"), "{out}");
    }

    #[test]
    fn a_list_is_no_row() {
        for sql in [
            "SELECT id FROM a WHERE (id, name) = (1, 'x')",
            "SELECT id FROM a WHERE (id, name) IN ((1, 'x'), (2, 'y'))",
            "SELECT id FROM a GROUP BY (id, name)",
            "SELECT DISTINCT ON (id, name) id FROM a",
            "SELECT a.id FROM a JOIN b USING (id, label)",
            "SELECT max(id) OVER (PARTITION BY id, name) FROM a",
            "INSERT INTO a (id, name) VALUES (1, 'x'), (2, 'y')",
            "UPDATE a SET (id, name) = (1, 'x')",
            "VALUES (1, 2), (3, 4)",
            "SELECT coalesce(id, 1), (id) FROM a",
            "SELECT a.* FROM a",
            "SELECT (SELECT 1, 2)",
            "GRANT SELECT (id, name) ON a TO b",
            "SELECT sm FROM sm",
        ] {
            check(sql, "(as written)");
        }
    }
}
