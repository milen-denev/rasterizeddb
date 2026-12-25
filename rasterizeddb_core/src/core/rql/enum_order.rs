//! Enum values compared, sorted and folded by their labels' order.
//!
//! An enum column is stored as the text of its label (`user_types`), and
//! PostgreSQL orders an enum by where each label stands in its type, not by
//! its spelling. This pass reads a statement with the columns every query in
//! it can name (tables, views, derived tables, CTEs, outer queries), finds
//! the type of each operand, and writes the label's position where the order
//! of two values matters:
//!
//! - `<`, `<=`, `>`, `>=` and `[NOT] BETWEEN`: `array_position(ARRAY['sad',
//!   'ok', 'happy']::text[], m) > 1`. A label is written as its number, one
//!   that is not in the type refused (22P02).
//! - `ORDER BY`, wherever it stands: a query at any depth, a window, an
//!   aggregate's own.
//! - `max`, `min`, `greatest`, `least`, `percentile_disc` and `mode`: the
//!   label at the position found, `(ARRAY[…]::text[])[max(…)]`.
//!
//! The statement still says `::mood` afterwards; `user_types` turns that into
//! its stored form next. A statement this cannot read is left as it was.
//! Reading a statement it has already written changes nothing.
//!
//! A row comparison (`(m, id) > ('ok', 7)`) has the position of each enum in
//! it, and `m < ANY (array)` those of the array's elements: a constant's are
//! written, any other array's worked out by `__rdb_labels_at`.
//!
//! An array of an enum (`mood[]`) is compared, sorted and folded as the array
//! of its elements' positions, and `__rdb_labels_of` gives its labels again.
//! `array_agg(DISTINCT m ORDER BY m)` gathers the positions so.
//!
//! A constant beside an enum in `=`, `<>`, `IN`, `ANY`, `IS DISTINCT FROM`,
//! `coalesce` or a `CASE m WHEN` has to be one of its labels too (22P02),
//! though nothing is written for it.

use std::collections::HashSet;
use std::ops::Range;

use crate::core::rql::lock_set::{tokens_spanned, word_text, Tok};
use crate::core::rql::user_types::{display_name, refusal, told_name, EnumType, Refusal};
use crate::core::rql::views::quote_ident;
use crate::core::rql::wire_types;

mod regs;

pub(crate) use regs::{AROUND, JOINED, with_names};

/// A relation's columns in order, each with its enum type (an index into the
/// types the pass was given).
pub(crate) type Columns = Vec<(String, Option<usize>)>;

/// Added to a type's index: an array of it.
pub(crate) const ARRAY: usize = 1 << (usize::BITS - 1);

/// The type of an element of `ty`, which is itself when it is no array.
fn element_of(ty: usize) -> usize {
    ty & !ARRAY
}

fn is_array(ty: usize) -> bool {
    ty & ARRAY != 0
}

/// The name a table lookup is asked for a session's temporary table by,
/// before the plain one: no relation's name has a NUL in it.
pub(crate) fn temporary(name: &str) -> String {
    format!("\0{name}")
}

/// How deep queries and parentheses may nest before the pass gives up.
const MAX_DEPTH: usize = 60;

enum Stop {
    /// Not a statement this reads: left as it was.
    Unread,
    Refused(Refusal),
}

type Read<T> = Result<T, Stop>;

#[derive(Debug, Clone)]
struct Rel {
    name: Option<String>,
    /// `None` when its columns are not known.
    columns: Option<Columns>,
    /// The table or view it is, whose row has a type of its own.
    table: Option<String>,
}

#[derive(Clone, Copy)]
struct Scope<'p> {
    rels: &'p [Rel],
    outer: Option<&'p Scope<'p>>,
    ctes: &'p [(String, Option<Columns>)],
}

/// What an output column is computed from.
#[derive(Debug, Clone)]
enum Source {
    /// The tokens of its expression.
    Expr(usize, usize),
    /// A column a `*` stands for, as it can be written.
    Column(String),
    Unknown,
}

#[derive(Debug, Clone)]
struct Output {
    name: Option<String>,
    ty: Option<usize>,
    source: Source,
    window: bool,
    /// The value is folded to a position (`max(m)`).
    fold: bool,
    /// Its name is a cast's type ([`Prim::cast`]).
    cast: Option<&'static str>,
    /// It is given a name.
    aliased: bool,
}

#[derive(Debug, Clone, Default)]
struct Outputs {
    list: Vec<Output>,
    /// Where each `*` is, read for [`with_names`].
    stars: Vec<regs::Star>,
    /// A `*` over a relation whose columns are not known.
    partial: bool,
    /// A `*`: a join with `USING` puts out fewer columns than are listed.
    starred: bool,
    distinct: bool,
    /// The query has a `GROUP BY`: it sorts by what it puts out.
    grouped: bool,
}

impl Outputs {
    fn columns(&self) -> Option<Columns> {
        let name = |o: &Output| o.name.clone().unwrap_or_else(|| "?column?".to_string());
        (!self.partial).then(|| self.list.iter().map(|o| (name(o), o.ty.map(wire_types::settled))).collect())
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    /// A string literal, whatever it is cast to.
    Literal(String),
    /// A parameter with no cast, or one to an enum.
    Param,
    Null,
    Other,
}

#[derive(Debug, Clone)]
struct Prim {
    span: Range<usize>,
    ty: Option<usize>,
    kind: Kind,
    /// Its text now gives the position, not the label.
    fold: bool,
    done: bool,
    /// A constant cast to a type that is no enum: compared as that type.
    foreign: bool,
    /// Written as another call, which does not give its name.
    renamed: bool,
    name: Option<String>,
    /// The type of the catalogues it is cast to, whose name it has where
    /// what is cast has none (`1::oid`).
    cast: Option<&'static str>,
    window: bool,
    /// `any`, `all` or `some` over a query: that query's only output.
    quantified: Option<Output>,
    /// Over an array: the array.
    array: Option<Box<Prim>>,
    /// The values of a row, `(a, b)`.
    row: Vec<Prim>,
    /// Those of `ARRAY[a, b]`, and where its bracket closes.
    elements: Vec<Prim>,
    elements_end: usize,
}

impl Prim {
    fn other(span: Range<usize>) -> Self {
        Prim {
            span,
            ty: None,
            kind: Kind::Other,
            fold: false,
            done: false,
            foreign: false,
            renamed: false,
            name: None,
            cast: None,
            window: false,
            quantified: None,
            array: None,
            row: Vec::new(),
            elements: Vec::new(),
            elements_end: 0,
        }
    }
}

#[derive(Debug, Clone)]
enum Item {
    Prim(Prim),
    Op(String),
    Word(String),
    Comma,
}

enum Edit {
    Before(usize, String),
    After(usize, String),
    Replace(Range<usize>, String),
}

struct Pass<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
    /// The token closing the bracket each token opens.
    close: Vec<usize>,
    defs: &'a [EnumType],
    table: &'a dyn Fn(&str) -> Option<Columns>,
    edits: Vec<Edit>,
    depth: usize,
    /// The types are domains ([`types_in`]): a value is of one where
    /// PostgreSQL keeps it, and nothing is compared or placed.
    domains: bool,
    /// The types are PostgreSQL's own ([`wire_columns`]), with `domains`.
    wire: bool,
    /// Every expression is read, and one PostgreSQL has no operator or
    /// aggregate for is refused ([`refusal`]), with `wire`.
    checks: bool,
    /// The tokens of each value that is cast to an array, with `checks`.
    cast_to_arrays: HashSet<(usize, usize)>,
    /// Stored values are written as [`with_names`] has them, with `wire`.
    regs: bool,
    /// Where the rows of the statement read next go, with `regs`.
    out: regs::Out,
    /// What is read next are the rows of an `INSERT`.
    inserts: bool,
    /// The columns those rows are for, with `checks`.
    into: Columns,
    /// Where the argument of each `pg_typeof` ends, with its type.
    calls: Vec<(usize, usize)>,
    /// The table that the statement makes of a query.
    table_as: Option<TableAs>,
    /// What is noted for [`typing`], with `wire`.
    noted: Option<Noted>,
}

/// The arguments of the calls a statement makes and the columns it names,
/// each where it is written.
#[derive(Default)]
struct Noted {
    arguments: Vec<(Range<usize>, Option<usize>)>,
    columns: Vec<(Range<usize>, usize)>,
}

/// [`Noted`], the types as PostgreSQL prints them.
#[derive(Default)]
pub(crate) struct Typing {
    pub(crate) arguments: Vec<(Range<usize>, Option<String>)>,
    pub(crate) columns: Vec<(Range<usize>, String)>,
}

/// The types of what the calls in `sql` are given, for `overloads`: what is
/// read of a statement that is not read to its end too.
pub(crate) fn typing(sql: &str, table: &dyn Fn(&str) -> Option<Columns>) -> Typing {
    let Some(mut pass) = Pass::new(sql, &[], table) else { return Typing::default() };
    pass.domains = true;
    pass.wire = true;
    pass.noted = Some(Noted::default());
    let Some((lo, hi)) = pass.body() else { return Typing::default() };
    let _ = pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] });
    let noted = pass.noted.take().unwrap_or_default();
    Typing {
        arguments: noted.arguments.into_iter().map(|(at, ty)| (at, ty.and_then(wire_types::shown))).collect(),
        columns: noted.columns.into_iter().filter_map(|(at, ty)| Some((at, wire_types::shown(ty)?))).collect(),
    }
}

/// What a statement says of the types it computes.
#[derive(Default)]
pub(crate) struct Typed {
    /// Where the argument of each `pg_typeof` of one of them ends.
    pub(crate) calls: Vec<(usize, usize)>,
    pub(crate) table: Option<TableAs>,
}

/// The table of a `CREATE TABLE … AS`.
pub(crate) struct TableAs {
    /// Its list of names, or where one goes.
    pub(crate) list: Range<usize>,
    pub(crate) names: Vec<String>,
    /// The type of each column the query gives; empty when not known.
    pub(crate) columns: Vec<Option<usize>>,
}

/// `sql` with every ordering of an enum by its labels; `None` when there is
/// none. `table` gives a table's or a view's columns.
pub(crate) fn rewrite(sql: &str, defs: &[EnumType], table: &dyn Fn(&str) -> Option<Columns>) -> Result<Option<String>, Refusal> {
    let Some(mut pass) = Pass::new(sql, defs, table) else { return Ok(None) };
    let Some((lo, hi)) = pass.body() else { return Ok(None) };
    match pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }) {
        Ok(_) if pass.edits.is_empty() => Ok(None),
        Ok(_) => {
            let edits = std::mem::take(&mut pass.edits);
            Ok(Some(apply(sql, 0..sql.len(), edits)))
        }
        Err(Stop::Unread) => Ok(None),
        Err(Stop::Refused(refusal)) => Err(refusal),
    }
}

/// The columns the query `sql` gives, for a view's.
pub(crate) fn columns_of(sql: &str, defs: &[EnumType], table: &dyn Fn(&str) -> Option<Columns>) -> Option<Columns> {
    let mut pass = Pass::new(sql, defs, table)?;
    let (lo, hi) = pass.body()?;
    pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }).ok()?.columns()
}

/// The types of what `sql` computes, for `output_types`. `domains`: `defs`
/// are the names of domains.
pub(crate) fn types_in(sql: &str, defs: &[EnumType], table: &dyn Fn(&str) -> Option<Columns>, domains: bool) -> Typed {
    let Some(mut pass) = Pass::new(sql, defs, table) else { return Typed::default() };
    pass.domains = domains;
    let Some((lo, hi)) = pass.body() else { return Typed::default() };
    let lo = if pass.is(0, "create") { 0 } else { lo };
    match pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }) {
        Ok(_) => Typed { calls: pass.calls, table: pass.table_as },
        Err(_) => Typed::default(),
    }
}

/// The columns the query `sql` puts out, each of the type `wire_types` finds
/// for it, whether a `*` is among its items, and the names casts give. `None`
/// when not all are known.
pub(crate) fn wire_columns(sql: &str, table: &dyn Fn(&str) -> Option<Columns>) -> Option<(Columns, bool, Vec<Option<&'static str>>)> {
    let mut pass = Pass::new(sql, &[], table)?;
    pass.domains = true;
    pass.wire = true;
    let (lo, hi) = pass.body()?;
    let outputs = pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }).ok()?;
    let casts = outputs.list.iter().map(|o| o.cast).collect();
    Some((outputs.columns()?, outputs.starred, casts))
}

/// A column a query puts out ([`put_out`]).
pub(crate) struct PutOut {
    /// The type `wire_types` finds for it.
    pub(crate) ty: Option<usize>,
    pub(crate) name: String,
    /// What it is computed from, and where that is; nowhere for a `*`'s.
    pub(crate) text: String,
    pub(crate) span: Option<Range<usize>>,
    pub(crate) aliased: bool,
    /// The query is sorted by it.
    pub(crate) sorted_by: bool,
}

/// One `SELECT` of a query, alone or between set operators.
pub(crate) struct Branch {
    pub(crate) items: Vec<PutOut>,
    /// `DISTINCT` or `ALL` is written before the list.
    pub(crate) distinct: bool,
    /// The list, where it is one `*` and nothing else.
    pub(crate) star: Option<Range<usize>>,
}

#[derive(Default)]
pub(crate) struct Query {
    /// Empty where one of them is not to be written in.
    pub(crate) branches: Vec<Branch>,
    pub(crate) several: bool,
    /// Where the argument of each `pg_typeof` ends, with its type.
    pub(crate) calls: Vec<(usize, usize)>,
}

/// What the query `sql` puts out, each column of the type `wire_types` finds,
/// for `named_types`. `None` for a statement that is no query.
pub(crate) fn put_out(sql: &str, table: &dyn Fn(&str) -> Option<Columns>) -> Option<Query> {
    let mut pass = Pass::new(sql, &[], table)?;
    pass.domains = true;
    pass.wire = true;
    let (lo, hi) = pass.body()?;
    if pass.is(0, "create") {
        return None;
    }
    let mut query = Query::default();
    pass.branches(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }, &mut query).ok()?;
    query.calls = pass.calls;
    Some(query)
}

/// What PostgreSQL refuses `sql` for: an operator or an aggregate it has not
/// for the types of the operands (`wire_types::no_operator`).
pub(crate) fn refusal_of(sql: &str, table: &dyn Fn(&str) -> Option<Columns>) -> Option<Refusal> {
    let mut pass = Pass::new(sql, &[], table)?;
    pass.domains = true;
    pass.wire = true;
    pass.checks = true;
    let (lo, hi) = pass.body()?;
    match pass.statement(lo, hi, &Scope { rels: &[], outer: None, ctes: &[] }) {
        Err(Stop::Refused(refusal)) => Some(refusal),
        _ => None,
    }
}

/// `sql[range]` with `edits` made. At one place, what closes comes before
/// what opens; of several that open the last made is outermost, as it is of
/// several that close.
fn apply(sql: &str, range: Range<usize>, edits: Vec<Edit>) -> String {
    let mut ordered: Vec<(usize, u8, isize, usize, String)> = edits
        .into_iter()
        .enumerate()
        .map(|(n, edit)| match edit {
            Edit::After(at, text) => (at, 0, n as isize, at, text),
            Edit::Before(at, text) => (at, 1, -(n as isize), at, text),
            Edit::Replace(span, text) => (span.start, 2, n as isize, span.end, text),
        })
        .collect();
    ordered.sort_by_key(|a| (a.0, a.1, a.2));
    let mut out = String::with_capacity(range.len() + 64);
    let mut copied = range.start;
    for (start, _, _, end, text) in ordered {
        if start < copied || end > range.end {
            continue;
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..range.end]);
    out
}

/// Words that separate operands: never a column here unless quoted.
fn is_separator(word: &str) -> bool {
    matches!(
        word,
        "and" | "or" | "not" | "in" | "is" | "isnull" | "notnull" | "between" | "symmetric" | "asymmetric" | "like" | "ilike"
            | "similar" | "to" | "escape" | "from" | "when" | "then" | "else" | "end" | "set" | "values" | "on" | "conflict"
            | "do" | "update" | "nothing" | "insert" | "delete" | "matched" | "returning" | "using" | "as" | "asc" | "desc"
            | "nulls" | "distinct" | "select" | "where" | "by" | "group" | "order" | "having" | "limit" | "offset" | "fetch"
            | "for" | "over" | "filter" | "within" | "collate" | "partition"
    )
}

/// Words that end a source in a `FROM` list rather than name it.
fn is_join_word(word: &str) -> bool {
    matches!(
        word,
        "join" | "left" | "right" | "full" | "inner" | "outer" | "cross" | "natural" | "on" | "using" | "tablesample" | "with" | "set" | "where"
            | "returning"
    )
}

fn is_set_operator(word: &str) -> bool {
    matches!(word, "union" | "intersect" | "except")
}

impl<'a> Pass<'a> {
    fn new(sql: &'a str, defs: &'a [EnumType], table: &'a dyn Fn(&str) -> Option<Columns>) -> Option<Self> {
        let (toks, spans) = tokens_spanned(sql);
        let mut close = vec![usize::MAX; toks.len()];
        let mut open: Vec<(usize, char)> = Vec::new();
        for (i, tok) in toks.iter().enumerate() {
            match tok {
                Tok::Punct('(') => open.push((i, ')')),
                Tok::Punct('[') => open.push((i, ']')),
                Tok::Punct(c @ (')' | ']')) => {
                    let (at, wanted) = open.pop()?;
                    if wanted != *c {
                        return None;
                    }
                    close[at] = i;
                }
                _ => {}
            }
        }
        open.is_empty().then_some(Pass { sql, toks, spans, close, defs, table, edits: Vec::new(), depth: 0, domains: false, wire: false, checks: false, cast_to_arrays: HashSet::new(), regs: false, out: regs::Out::Inner, inserts: false, into: Columns::new(), calls: Vec::new(), table_as: None, noted: None })
    }

    // --- tokens ---------------------------------------------------------

    /// The unquoted word at `i`, lowercased.
    fn word(&self, i: usize) -> Option<String> {
        match self.toks.get(i) {
            Some(Tok::Word { text, quoted: false }) => Some(text.to_ascii_lowercase()),
            _ => None,
        }
    }

    fn is(&self, i: usize, word: &str) -> bool {
        matches!(self.toks.get(i), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(word))
    }

    fn punct(&self, i: usize, c: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(c))
    }

    /// The identifier at `i`, folded unless quoted.
    fn ident(&self, i: usize) -> Option<String> {
        match self.toks.get(i) {
            Some(Tok::Word { text, quoted: true }) => Some(word_text(text, true)),
            Some(Tok::Word { text, quoted: false }) => Some(text.to_ascii_lowercase()),
            _ => None,
        }
    }

    /// The token after `i`, past what it opens.
    fn after(&self, i: usize) -> usize {
        match self.close.get(i) {
            Some(&c) if c != usize::MAX => c + 1,
            _ => i + 1,
        }
    }

    fn bytes(&self, lo: usize, hi: usize) -> Range<usize> {
        self.spans[lo].start..self.spans[hi - 1].end
    }

    fn text(&self, i: usize) -> &'a str {
        &self.sql[self.spans[i].clone()]
    }

    /// The first token in `lo..hi`, outside brackets, that is the keyword
    /// `word` (and is followed by `next`).
    fn find(&self, lo: usize, hi: usize, word: &str, next: Option<&str>) -> Option<usize> {
        let mut i = lo;
        while i < hi {
            if self.is(i, word) && self.is_keyword(lo, i) && next.is_none_or(|n| self.is(i + 1, n)) {
                return Some(i);
            }
            i = self.after(i);
        }
        None
    }

    /// Whether the word at `i` stands as a keyword: not an alias, not a
    /// qualified name, not the `FROM` of `IS DISTINCT FROM`.
    fn is_keyword(&self, lo: usize, i: usize) -> bool {
        if i == lo {
            return true;
        }
        if self.punct(i - 1, '.') || (self.is(i - 1, "as") && !self.is(i, "select")) {
            return false;
        }
        !(self.is(i, "from") && self.is(i - 1, "distinct") && i >= 2 && (self.is(i - 2, "is") || self.is(i - 2, "not")))
    }

    fn first_of(&self, lo: usize, hi: usize, words: &[(&str, Option<&str>)]) -> usize {
        words.iter().filter_map(|(w, n)| self.find(lo, hi, w, *n)).min().unwrap_or(hi)
    }

    /// `lo..hi` cut at its commas.
    fn commas(&self, lo: usize, hi: usize) -> Vec<(usize, usize)> {
        let mut out = Vec::new();
        let (mut from, mut i) = (lo, lo);
        while i < hi {
            if self.punct(i, ',') {
                out.push((from, i));
                from = i + 1;
            }
            i = self.after(i);
        }
        if from < hi {
            out.push((from, hi));
        }
        out
    }

    /// Whether `lo..hi` is a query rather than an expression.
    fn is_query(&self, mut lo: usize, mut hi: usize) -> bool {
        while lo < hi && self.punct(lo, '(') {
            let after = self.close[lo] + 1;
            if after < hi && !self.word(after).is_some_and(|w| is_set_operator(&w)) {
                return false;
            }
            hi = after - 1;
            lo += 1;
        }
        lo < hi && self.word(lo).is_some_and(|w| matches!(w.as_str(), "select" | "with" | "values" | "insert" | "update" | "delete" | "merge"))
    }

    /// The statement whose queries are read: past `EXPLAIN`, `PREPARE … AS`,
    /// `DECLARE … FOR`, inside `COPY (…)`, after `CREATE TABLE … AS`.
    fn body(&self) -> Option<(usize, usize)> {
        let mut hi = self.toks.len();
        while hi > 0 && self.punct(hi - 1, ';') {
            hi -= 1;
        }
        if hi == 0 || (0..hi).any(|i| self.punct(i, ';')) {
            return None;
        }
        if self.punct(0, '(') {
            return Some((0, hi));
        }
        let lo = match self.word(0)?.as_str() {
            "select" | "with" | "values" | "table" | "insert" | "update" | "delete" | "merge" => 0,
            "explain" => {
                let mut i = 1;
                while i < hi && !self.is_query(i, hi) {
                    i = self.after(i);
                }
                i
            }
            "prepare" => self.find(1, hi, "as", None)? + 1,
            "declare" => self.find(1, hi, "for", None)? + 1,
            "copy" if self.punct(1, '(') => {
                hi = self.close[1];
                2
            }
            "create" => {
                let (query, end) = self.table_query(0, hi)?;
                hi = end;
                query
            }
            _ => return None,
        };
        (lo < hi).then_some((lo, hi))
    }

    /// The query of the `CREATE TABLE … AS` at `lo`, without its `WITH DATA`.
    fn table_query(&self, lo: usize, hi: usize) -> Option<(usize, usize)> {
        let query = self.find(self.table_name(lo)?, hi, "as", None)? + 1;
        let ends = |words: &[&str]| hi > query + words.len() && words.iter().rev().enumerate().all(|(k, word)| self.is(hi - 1 - k, word));
        let end = match () {
            _ if ends(&["with", "no", "data"]) => hi - 3,
            _ if ends(&["with", "data"]) => hi - 2,
            _ => hi,
        };
        (query < end).then_some((query, end))
    }

    /// The word `TABLE` of the `CREATE [TEMP] TABLE` at `lo`.
    fn table_name(&self, lo: usize) -> Option<usize> {
        let mut i = lo + 1;
        while self.word(i).is_some_and(|w| matches!(w.as_str(), "temp" | "temporary" | "unlogged" | "global" | "local")) {
            i += 1;
        }
        self.is(i, "table").then_some(i)
    }

    /// The list of names of the `CREATE TABLE … AS` at `lo`: where it is, or
    /// would be, and the names.
    fn table_list(&self, lo: usize) -> Option<(Range<usize>, Vec<String>)> {
        let mut i = self.table_name(lo)? + 1;
        if self.is(i, "if") && self.is(i + 1, "not") {
            i += 3;
        }
        self.ident(i)?;
        i += 1;
        while self.punct(i, '.') {
            i += 2;
        }
        let start = self.spans.get(i - 1)?.end;
        if !self.punct(i, '(') {
            return Some((start..start, Vec::new()));
        }
        Some((start..self.spans[self.close[i]].end, self.name_list(i)))
    }

    // --- statements -----------------------------------------------------

    fn statement(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        if lo >= hi || self.depth >= MAX_DEPTH {
            return Err(Stop::Unread);
        }
        // The first part of a recursive `WITH` query is read twice, and what
        // is nested in it twice as often at each level: a few hundred bytes
        // take for ever. Counted as a long text is, for it to end.
        crate::core::cancel::text_read((hi - lo).max(crate::core::cancel::COUNTED_TEXT));
        self.depth += 1;
        let read = self.statement_at(lo, hi, scope);
        self.depth -= 1;
        read
    }

    fn statement_at(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        if self.punct(lo, '(') && self.close[lo] == hi - 1 {
            return self.statement(lo + 1, hi - 1, scope);
        }
        if self.is(lo, "with") {
            let mut ctes = scope.ctes.to_vec();
            let out = std::mem::take(&mut self.out);
            let at = self.with_list(lo + 1, hi, scope, &mut ctes)?;
            self.out = out;
            return self.statement(at, hi, &Scope { ctes: &ctes, ..*scope });
        }
        if self.punct(lo, '(') {
            return self.query(lo, hi, scope);
        }
        match self.word(lo).as_deref() {
            Some("select" | "values" | "table") => self.query(lo, hi, scope),
            Some("insert") => self.insert(lo, hi, scope),
            Some("update") => self.update(lo, hi, scope),
            Some("delete") => self.delete(lo, hi, scope),
            Some("merge") => self.merge(lo, hi, scope),
            // Behind the `WITH` of its query, moved to the front.
            Some("create") => {
                let (from, to) = self.table_query(lo, hi).ok_or(Stop::Unread)?;
                self.out = regs::Out::Numbers;
                let outputs = self.statement(from, to, scope)?;
                if let Some((list, names)) = self.table_list(lo) {
                    let columns = outputs.columns().unwrap_or_default().into_iter().map(|(_, ty)| ty).collect();
                    self.table_as = Some(TableAs { list, names, columns });
                }
                Ok(outputs)
            }
            _ => Err(Stop::Unread),
        }
    }

    /// The `WITH` list from `i`: each query's columns added to `ctes`; where
    /// the statement itself starts.
    fn with_list(&mut self, mut i: usize, hi: usize, scope: &Scope<'_>, ctes: &mut Vec<(String, Option<Columns>)>) -> Read<usize> {
        let recursive = self.is(i, "recursive");
        if recursive {
            i += 1;
        }
        loop {
            let name = self.ident(i).ok_or(Stop::Unread)?;
            i += 1;
            let mut renamed = Vec::new();
            if self.punct(i, '(') {
                renamed = self.name_list(i);
                i = self.after(i);
            }
            if !self.is(i, "as") {
                return Err(Stop::Unread);
            }
            i += 1;
            while self.is(i, "not") || self.is(i, "materialized") {
                i += 1;
            }
            if !self.punct(i, '(') {
                return Err(Stop::Unread);
            }
            let (from, to) = (i + 1, self.close[i]);
            let mut seen = ctes.clone();
            if recursive {
                // Its own columns are those of the part before the UNION.
                let columns = match self.find(from, to, "union", None) {
                    Some(union) => {
                        let made = self.edits.len();
                        self.out = regs::Out::Relation;
                        let outputs = self.statement(from, union, &Scope { ctes: &seen, ..*scope })?;
                        self.edits.truncate(made);
                        rename(outputs.columns(), &renamed)
                    }
                    None => None,
                };
                seen.push((name.clone(), columns));
            }
            self.out = regs::Out::Relation;
            let outputs = self.statement(from, to, &Scope { ctes: &seen, ..*scope })?;
            ctes.push((name, rename(outputs.columns(), &renamed)));
            i = to + 1;
            // `SEARCH … SET x`, `CYCLE … USING y`.
            while i < hi && !self.punct(i, ',') && !self.is_query(i, hi) && !self.punct(i, '(') && !self.is(i, "table") && !self.is(i, "create") {
                i += 1;
            }
            if self.punct(i, ',') && i < hi {
                i += 1;
                continue;
            }
            return if i < hi { Ok(i) } else { Err(Stop::Unread) };
        }
    }

    /// The names in the list opening at `i`: the first word of each entry.
    fn name_list(&self, i: usize) -> Vec<String> {
        self.commas(i + 1, self.close[i]).into_iter().filter_map(|(lo, _)| self.ident(lo)).collect()
    }

    /// Each `SELECT` of the query `lo..hi` into `query`, for [`put_out`].
    fn branches(&mut self, lo: usize, hi: usize, scope: &Scope<'_>, query: &mut Query) -> Read<()> {
        if self.depth >= MAX_DEPTH {
            return Err(Stop::Unread);
        }
        if self.punct(lo, '(') && self.close[lo] == hi - 1 {
            self.depth += 1;
            let read = self.branches(lo + 1, hi - 1, scope, query);
            self.depth -= 1;
            return read;
        }
        if self.is(lo, "with") {
            let mut ctes = scope.ctes.to_vec();
            let at = self.with_list(lo + 1, hi, scope, &mut ctes)?;
            self.depth += 1;
            let read = self.branches(at, hi, &Scope { ctes: &ctes, ..*scope }, query);
            self.depth -= 1;
            return read;
        }
        let mut selects = Vec::new();
        let (mut from, mut i) = (lo, lo);
        while i < hi {
            if self.word(i).is_some_and(|w| is_set_operator(&w)) && self.is_keyword(lo, i) {
                selects.push((from, i));
                from = i + 1;
                while self.is(from, "all") || self.is(from, "distinct") {
                    from += 1;
                }
                i = from;
                continue;
            }
            i = self.after(i);
        }
        selects.push((from, hi));
        query.several = selects.len() > 1;
        // A set operation is sorted as a whole, by what it puts out.
        let mut written = !(query.several && self.find(from, hi, "order", Some("by")).is_some());
        for (a, b) in selects {
            if a >= b || !self.is(a, "select") {
                written = false;
                continue;
            }
            let outputs = self.statement(a, b, scope)?;
            match self.branch(a, b, &outputs) {
                Some(branch) => query.branches.push(branch),
                None => written = false,
            }
        }
        if !written {
            query.branches.clear();
        }
        Ok(())
    }

    /// The `SELECT` at `lo..hi`, which puts out `outputs`; `None` where its
    /// list cannot be written in.
    fn branch(&self, lo: usize, hi: usize, outputs: &Outputs) -> Option<Branch> {
        if outputs.partial {
            return None;
        }
        let mut list = lo + 1;
        let distinct = self.is(list, "distinct") || self.is(list, "all");
        if distinct {
            list += 1;
            if self.is(list, "on") && self.punct(list + 1, '(') {
                list = self.close[list + 1] + 1;
            }
        }
        const ENDS: &[(&str, Option<&str>)] = &[
            ("into", None),
            ("from", None),
            ("where", None),
            ("group", Some("by")),
            ("having", None),
            ("window", None),
            ("order", Some("by")),
            ("limit", None),
            ("offset", None),
            ("fetch", None),
            ("for", None),
        ];
        let end = self.first_of(list, hi, ENDS);
        let entries = self.commas(list, end);
        let sorted: Vec<usize> = match self.find(end, hi, "order", Some("by")) {
            Some(order) => self
                .commas(order + 2, self.order_end(order, hi))
                .into_iter()
                .filter_map(|(a, b)| {
                    let stop = self.sort_tail(a, b);
                    (a < stop).then(|| self.output_named(a, stop, outputs)).flatten()
                })
                .collect(),
            None => Vec::new(),
        };
        // A `*` alone is written out, one of a join on named columns puts out
        // fewer than are listed.
        let star = match outputs.starred {
            false => None,
            true => {
                let joined = (end..hi).any(|i| self.is(i, "using") || self.is(i, "natural"));
                if entries.len() != 1 || joined || outputs.list.is_empty() {
                    return None;
                }
                Some(self.bytes(list, end))
            }
        };
        if star.is_none() && entries.len() != outputs.list.len() {
            return None;
        }
        let items = outputs.list.iter().enumerate().map(|(k, o)| {
            let sorted_by = sorted.contains(&k);
            match &o.source {
                Source::Expr(a, b) => {
                    let span = self.bytes(*a, *b);
                    let text = self.sql[span.clone()].to_string();
                    let name = o.name.clone().unwrap_or_else(|| super::distinct_on::figure_name(&text));
                    let aliased = entries.get(k).is_some_and(|(_, end)| b < end);
                    Some(PutOut { ty: o.ty, name, text, span: Some(span), aliased, sorted_by })
                }
                Source::Column(text) => {
                    let name = o.name.clone()?;
                    Some(PutOut { ty: o.ty, name, text: text.clone(), span: None, aliased: false, sorted_by })
                }
                Source::Unknown => None,
            }
        });
        Some(Branch { items: items.collect::<Option<Vec<_>>>()?, distinct, star })
    }

    fn query(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        const TAIL: &[(&str, Option<&str>)] = &[
            ("order", Some("by")),
            ("limit", None),
            ("offset", None),
            ("fetch", None),
            ("for", Some("update")),
            ("for", Some("share")),
            ("for", Some("no")),
            ("for", Some("key")),
        ];
        let mut operators = Vec::new();
        let mut i = lo;
        while i < hi {
            if self.word(i).is_some_and(|w| is_set_operator(&w)) && self.is_keyword(lo, i) {
                operators.push(i);
            }
            i = self.after(i);
        }
        let last = operators.last().map_or(lo, |o| o + 1);
        let tail = self.first_of(last, hi, TAIL);
        let out = std::mem::take(&mut self.out);
        if operators.is_empty() && !self.punct(lo, '(') {
            return match self.word(lo).as_deref() {
                Some("select") => {
                    self.out = out;
                    self.select(lo, tail, hi, scope)
                }
                Some("values") => {
                    self.out = out;
                    self.values(lo, tail, scope)
                }
                _ => {
                    let rel = self.relation(lo + 1, scope).0;
                    let mut outputs = outputs_of(std::slice::from_ref(&rel));
                    if self.regs {
                        self.reg_table(lo, tail, hi, &rel, &mut outputs, &out)?;
                    }
                    Ok(outputs)
                }
            };
        }
        // Each branch, then the ORDER BY over all of them.
        let joined = self.checks && (lo..hi).any(|i| self.is(i, "using") || self.is(i, "natural"));
        let mut from = lo;
        let mut from_operator = lo;
        let mut outputs: Option<Outputs> = None;
        let mut parts: Vec<Vec<Output>> = Vec::new();
        for end in operators.iter().copied().chain([tail]) {
            // (What is shown is written around all of them.)
            self.out = if matches!(out, regs::Out::Shown) { regs::Out::Inner } else { out.clone() };
            let branch = self.statement(from, end, scope)?;
            if self.regs {
                parts.push(branch.list.clone());
            }
            match &mut outputs {
                None => outputs = Some(branch),
                Some(first) => {
                    // (Those of a `*` over a join on named columns are fewer.)
                    let counted = !first.partial && !branch.partial && !(joined && (first.starred || branch.starred)) && first.list.len() == branch.list.len();
                    if self.checks && counted {
                        let operator = self.word(from_operator).unwrap_or_default().to_ascii_uppercase();
                        for (a, b) in first.list.iter().zip(&branch.list) {
                            no_common(&operator, &[a.ty, b.ty], |_| "")?;
                        }
                    }
                    for (a, b) in first.list.iter_mut().zip(&branch.list) {
                        a.ty = self.either(a.ty, b.ty);
                    }
                }
            }
            if self.checks
                && end < tail
                && !self.is(end + 1, "all")
                && let Some(first) = &outputs
            {
                first.list.iter().try_for_each(|o| refused(wire_types::not_told_apart(o.ty)))?;
            }
            from_operator = end;
            from = end + 1;
            while self.is(from, "all") || self.is(from, "distinct") {
                from += 1;
            }
        }
        let mut outputs = outputs.unwrap_or_default();
        if self.regs {
            self.reg_branches(&parts, &mut outputs, &out);
        }
        for output in &mut outputs.list {
            if output.name.is_none()
                && let Source::Expr(a, b) = &output.source
            {
                output.name = Some(super::distinct_on::figure_name(&self.sql[self.bytes(*a, *b)]));
            }
            output.source = Source::Unknown;
            output.window = false;
            output.fold = false;
        }
        outputs.distinct = false;
        if matches!(out, regs::Out::Shown) {
            self.reg_around(lo, tail, hi, &outputs)?;
        }
        self.tail(lo, tail, hi, &outputs, true, false, &Scope { rels: &[], ..*scope })?;
        Ok(outputs)
    }

    /// The type of a column that is of the types `a` and `b` in two rows.
    fn either(&self, a: Option<usize>, b: Option<usize>) -> Option<usize> {
        match (self.wire, self.domains) {
            (true, _) => wire_types::common([a, b]),
            (_, true) => a.filter(|ty| b == Some(*ty)),
            _ => a.or(b),
        }
    }

    fn values(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        let inserts = std::mem::take(&mut self.inserts);
        let into = std::mem::take(&mut self.into);
        let out = std::mem::take(&mut self.out);
        let mut outputs = Outputs::default();
        let mut i = lo + 1;
        let mut first = true;
        while i < hi {
            if self.punct(i, '(')
                && let regs::Out::Into(types) = &out
            {
                for (n, (a, b)) in self.commas(i + 1, self.close[i]).into_iter().enumerate() {
                    self.reg_row(a, b, &types[n.min(types.len())..], scope)?;
                }
            } else if self.punct(i, '(') {
                for (n, (a, b)) in self.commas(i + 1, self.close[i]).into_iter().enumerate() {
                    let items = self.items(a, b, scope)?;
                    let ty = single(&items).and_then(|p| p.ty);
                    self.finish(items);
                    if let Some((column, to)) = into.get(n) {
                        no_assignment(column, *to, ty)?;
                    }
                    if first {
                        let name = Some(format!("column{}", n + 1));
                        outputs.list.push(Output { name, ty, source: Source::Unknown, window: false, fold: false, cast: None, aliased: false });
                    } else if let Some(output) = outputs.list.get_mut(n) {
                        // The rows of an `INSERT` are each of the table's types.
                        if self.checks && !inserts {
                            no_common("VALUES", &[output.ty, ty], |_| "")?;
                        }
                        output.ty = self.either(output.ty, ty);
                    }
                }
                first = false;
            }
            i = self.after(i);
        }
        Ok(outputs)
    }

    fn select(&mut self, lo: usize, tail: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        let out = std::mem::take(&mut self.out);
        let mut list = lo + 1;
        let mut distinct = false;
        let mut distinct_on = None;
        if self.is(list, "all") {
            list += 1;
        } else if self.is(list, "distinct") {
            list += 1;
            if self.is(list, "on") && self.punct(list + 1, '(') {
                distinct_on = Some((list + 2, self.close[list + 1]));
                list = self.close[list + 1] + 1;
            } else {
                distinct = true;
            }
        }
        let clauses: &[(&str, Option<&str>)] = &[("from", None), ("where", None), ("group", Some("by")), ("having", None), ("window", None)];
        let into = self.find(list, tail, "into", None).unwrap_or(tail);
        let list_end = self.first_of(list, tail, clauses).min(into);
        let mut rels = Vec::new();
        let mut ons = Vec::new();
        if let Some(from) = self.find(list, tail, "from", None) {
            let end = self.first_of(from + 1, tail, &clauses[1..]);
            self.from_list(from + 1, end, scope, &mut rels, &mut ons)?;
        }
        let scope = Scope { rels: &rels, outer: Some(scope), ctes: scope.ctes };
        for (a, b) in ons {
            self.expressions(a, b, &scope)?;
        }
        let mut outputs = self.select_list(list, list_end, &scope)?;
        if self.regs {
            let out = if into < tail { regs::Out::Numbers } else { out };
            self.reg_outputs((list, list_end), tail, hi, &mut outputs, &out)?;
        }
        if let Some((a, b)) = distinct_on {
            if self.regs {
                self.expressions(a, b, &scope)?;
            }
            self.distinct_keys(a, b, tail, hi, &outputs, &scope)?;
        }
        let rest = self.first_of(list_end, tail, &clauses[1..]);
        if rest < tail {
            let window = self.find(rest, tail, "window", None).filter(|w| self.is(w + 2, "as")).unwrap_or(tail);
            self.expressions(rest, window, &scope)?;
            let mut i = window;
            while i < tail {
                if self.punct(i, '(') {
                    self.window(i + 1, self.close[i], &scope)?;
                }
                i = self.after(i);
            }
        }
        let group = self.find(rest, tail, "group", Some("by"));
        outputs.grouped = group.is_some();
        if self.checks {
            if let Some(group) = group {
                let end = self.first_of(group + 2, tail, &[("having", None), ("window", None)]);
                for (a, b) in self.commas(group + 2, end) {
                    if a >= b {
                        return Err(Stop::Unread);
                    }
                    // A name is a column's before it is an item's.
                    let named = self.output_named(a, b, &outputs).and_then(|k| outputs.list[k].ty);
                    let ty = if self.toks[a] == Tok::Other { named } else { self.value_type(a, b, &scope)?.or(named) };
                    refused(wire_types::not_told_apart(ty))?;
                }
            }
            if distinct {
                outputs.list.iter().try_for_each(|o| refused(wire_types::not_told_apart(o.ty)))?;
            }
        }
        self.tail(lo, tail, hi, &outputs, distinct, distinct_on.is_some(), &scope)?;
        outputs.distinct = distinct;
        Ok(outputs)
    }

    /// `ORDER BY …` and what follows it, over a query that starts at `lo`.
    /// `whole`: only its outputs can be sorted by (`DISTINCT`, a set
    /// operation).
    #[allow(clippy::too_many_arguments)]
    fn tail(&mut self, lo: usize, tail: usize, hi: usize, outputs: &Outputs, whole: bool, distinct_on: bool, scope: &Scope<'_>) -> Read<()> {
        if self.checks && tail < hi {
            return self.check_tail(tail, hi, outputs, scope);
        }
        if self.regs && tail < hi && self.is(tail, "order") {
            return self.expressions(tail + 2, self.order_end(tail, hi), scope);
        }
        if self.noted.is_some() && tail < hi {
            let end = if self.is(tail, "order") { self.order_end(tail, hi) } else { tail };
            if end > tail {
                self.noted_sort(tail + 2, end, scope)?;
            }
            return self.expressions(end, hi, scope);
        }
        if tail >= hi || self.wire {
            return Ok(());
        }
        let mut end = tail;
        if self.is(tail, "order") {
            end = self.order_end(tail, hi);
            let locks = self.find(end, hi, "for", None).is_some();
            self.order_by(lo, tail, end, hi, outputs, whole, distinct_on || locks, scope)?;
        }
        self.expressions(end, hi, scope)
    }

    /// The `ORDER BY` at `tail` and what follows it, read for [`refusal_of`].
    fn check_tail(&mut self, tail: usize, hi: usize, outputs: &Outputs, scope: &Scope<'_>) -> Read<()> {
        let mut end = tail;
        if self.is(tail, "order") {
            end = self.order_end(tail, hi);
            for (a, b) in self.commas(tail + 2, end) {
                let stop = self.sort_tail(a, b);
                if a >= stop {
                    return Err(Stop::Unread);
                }
                let ty = match self.output_named(a, stop, outputs) {
                    Some(k) => outputs.list[k].ty,
                    None => self.value_type(a, stop, scope)?,
                };
                refused(wire_types::not_sorted(ty))?;
            }
        }
        self.expressions(end, hi, scope)
    }

    /// Reads what the terms `lo..hi` of an `ORDER BY` sort by, for [`typing`].
    fn noted_sort(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<()> {
        for (a, b) in self.commas(lo, hi) {
            self.expressions(a, self.sort_tail(a, b), scope)?;
        }
        Ok(())
    }

    /// The type of the expression `lo..hi`, which is read.
    fn value_type(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Option<usize>> {
        let items = self.items(lo, hi, scope)?;
        let ty = single(&items).and_then(|p| p.ty);
        self.finish(items);
        Ok(ty)
    }

    /// Where the `ORDER BY` at `order` ends.
    fn order_end(&self, order: usize, hi: usize) -> usize {
        self.first_of(order + 2, hi, &[("limit", None), ("offset", None), ("fetch", None), ("for", None)])
    }

    /// The keys `lo..hi` of a `DISTINCT ON`, written as the `ORDER BY` at
    /// `tail` is: the two are compared as text, and with the sort alone by
    /// position `DISTINCT ON (e) … ORDER BY e` was refused (42P10).
    fn distinct_keys(&mut self, lo: usize, hi: usize, tail: usize, end: usize, outputs: &Outputs, scope: &Scope<'_>) -> Read<()> {
        if tail >= end || self.wire || !self.is(tail, "order") {
            return self.expressions(lo, hi, scope);
        }
        let terms: Vec<(usize, usize)> =
            self.commas(tail + 2, self.order_end(tail, end)).into_iter().map(|(a, b)| (a, self.sort_tail(a, b))).collect();
        for (a, b) in self.commas(lo, hi) {
            let own = self.sort_key_text(a, b, outputs, scope)?;
            // `a.e` and `e` name one column.
            let by_term = match terms.iter().copied().find(|t| self.one_column((a, b), *t, outputs)) {
                Some((from, to)) => {
                    let text = self.sort_key_text(from, to, outputs, scope)?;
                    (text != self.sql[self.bytes(from, to)]).then_some(text)
                }
                None => None,
            };
            let text = by_term.unwrap_or(own);
            if text != self.sql[self.bytes(a, b)] {
                self.edits.push(Edit::Replace(self.bytes(a, b), text));
            }
        }
        Ok(())
    }

    /// Whether two sort keys are one column, qualified in one and not in the
    /// other.
    fn one_column(&self, a: (usize, usize), b: (usize, usize), outputs: &Outputs) -> bool {
        let column = |(lo, hi): (usize, usize)| -> Option<(bool, String)> {
            let (lo, hi) = match self.output_named(lo, hi, outputs).map(|k| &outputs.list[k]) {
                Some(Output { source: Source::Expr(from, to), .. }) => (*from, *to),
                Some(Output { source: Source::Column(_), name: Some(name), .. }) if self.toks[lo] == Tok::Other => {
                    return Some((true, name.clone()));
                }
                _ => (lo, hi),
            };
            match hi - lo {
                1 => Some((false, self.ident(lo)?)),
                3 if self.punct(lo + 1, '.') => Some((true, self.ident(lo + 2)?)),
                _ => None,
            }
        };
        match (column(a), column(b)) {
            (Some((qualified, x)), Some((other, y))) => qualified != other && x == y,
            _ => false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn order_by(
        &mut self,
        lo: usize,
        order: usize,
        end: usize,
        hi: usize,
        outputs: &Outputs,
        whole: bool,
        in_place: bool,
        scope: &Scope<'_>,
    ) -> Read<()> {
        // Each item: its expression, where its ASC/DESC starts, its output.
        let mut items = Vec::new();
        for (a, b) in self.commas(order + 2, end) {
            let stop = self.sort_tail(a, b);
            if a >= stop {
                return Err(Stop::Unread);
            }
            items.push((a, stop, b, self.output_named(a, stop, outputs)));
        }
        let enums = |k: &Option<usize>| k.is_some_and(|k| outputs.list[k].ty.is_some());
        // A window's value, and a group's key: neither query sorts by an
        // expression over one. (An aggregate's, a grouped query does.)
        let window = items
            .iter()
            .any(|(_, _, _, k)| enums(k) && k.is_some_and(|k| outputs.list[k].window || (outputs.grouped && !outputs.list[k].fold)));
        if whole || window {
            let named_once = |k: usize| {
                let name = &outputs.list[k].name;
                name.is_some() && outputs.list.iter().filter(|o| o.name == *name).count() == 1
            };
            // By name, or, where an output has none or shares it (`k % 2`, a
            // `CASE`), every output by a name given here. A sort by names
            // alone left such a query sorted by its enums' text.
            let by_name = items.iter().all(|(_, _, _, k)| k.is_some_and(named_once))
                && (outputs.starred || (0..outputs.list.len()).filter(|k| !named_once(*k)).count() < 2);
            if items.iter().any(|(_, _, _, k)| enums(k))
                && !in_place
                && !outputs.partial
                && (by_name || !outputs.starred && items.iter().all(|(_, _, _, k)| k.is_some()))
            {
                let mut terms = Vec::new();
                for (_, stop, b, k) in &items {
                    let k = k.unwrap_or_default();
                    let output = &outputs.list[k];
                    let column = if by_name {
                        format!("__rdb_o.{}", quote_ident(output.name.as_deref().unwrap_or_default()))
                    } else {
                        format!("__rdb_o.c{k}")
                    };
                    let term = match output.ty {
                        Some(ty) => self.placed(ty, &column),
                        None if by_name => column,
                        None => (k + 1).to_string(),
                    };
                    let direction = if stop < b { format!(" {}", &self.sql[self.bytes(*stop, *b)]) } else { String::new() };
                    terms.push(format!("{term}{direction}"));
                }
                let (to, gap) = if end < hi { (self.spans[end].start, " ") } else { (self.spans[end - 1].end, "") };
                let (head, columns) = if by_name {
                    ("*".to_string(), String::new())
                } else {
                    let name = |o: &Output| match (&o.name, &o.source) {
                        (Some(name), _) => name.clone(),
                        (None, Source::Expr(a, b)) => super::distinct_on::figure_name(&self.sql[self.bytes(*a, *b)]),
                        _ => "?column?".to_string(),
                    };
                    let shown: Vec<String> =
                        outputs.list.iter().enumerate().map(|(k, o)| format!("__rdb_o.c{k} AS {}", quote_ident(&name(o)))).collect();
                    let given: Vec<String> = (0..outputs.list.len()).map(|k| format!("c{k}")).collect();
                    (shown.join(", "), format!("({})", given.join(", ")))
                };
                self.edits.push(Edit::Before(self.spans[lo].start, format!("SELECT {head} FROM (")));
                self.edits.push(Edit::Replace(
                    self.spans[order].start..to,
                    format!(") AS __rdb_o{columns} ORDER BY {}{gap}", terms.join(", ")),
                ));
                return Ok(());
            }
            if whole {
                // A term that is an item, written as the item is now.
                for (a, stop, _, k) in items {
                    if k.is_some_and(|k| outputs.list[k].ty.is_none()) {
                        self.sort_key(a, stop, k, outputs, scope)?;
                    }
                }
                return Ok(());
            }
        }
        for (a, stop, _, k) in items {
            self.sort_key(a, stop, k, outputs, scope)?;
        }
        Ok(())
    }

    /// The sort key `lo..hi`, which names the output `k` if any, by its
    /// position when it is an enum's.
    fn sort_key(&mut self, lo: usize, hi: usize, k: Option<usize>, outputs: &Outputs, scope: &Scope<'_>) -> Read<()> {
        // One of a `*`'s columns, by its name, is that column itself.
        let numbered = self.toks[lo] == Tok::Other;
        let Some(k) = k.filter(|k| numbered || !matches!(outputs.list[*k].source, Source::Column(_))) else {
            self.sorted(lo, hi, scope)?;
            return Ok(());
        };
        // Sorted by what the output is computed from: an output's own
        // name is no expression's operand.
        let output = &outputs.list[k];
        let Some(ty) = output.ty else {
            // The item's own text (`e > 'ok'`), which is by position there.
            if hi > lo + 1 {
                self.sorted(lo, hi, scope)?;
            }
            return Ok(());
        };
        let by = match &output.source {
            Source::Expr(from, to) => self.position_text(*from, *to, scope)?,
            Source::Column(text) => Some(self.placed(ty, text)),
            Source::Unknown => None,
        };
        if let Some(by) = by {
            self.edits.push(Edit::Replace(self.bytes(lo, hi), by));
        }
        Ok(())
    }

    /// The sort key `lo..hi` as [`Self::sort_key`] writes it.
    fn sort_key_text(&mut self, lo: usize, hi: usize, outputs: &Outputs, scope: &Scope<'_>) -> Read<String> {
        let kept = std::mem::take(&mut self.edits);
        let k = self.output_named(lo, hi, outputs);
        let sorted = self.sort_key(lo, hi, k, outputs, scope);
        let edits = std::mem::replace(&mut self.edits, kept);
        sorted?;
        Ok(apply(self.sql, self.bytes(lo, hi), edits))
    }

    /// The output the item `lo..hi` names: by number, by name, or by being
    /// written the same.
    fn output_named(&self, lo: usize, hi: usize, outputs: &Outputs) -> Option<usize> {
        if hi == lo + 1 {
            if let Ok(n) = self.text(lo).parse::<usize>() {
                return (n >= 1 && n <= outputs.list.len() && !outputs.partial).then(|| n - 1);
            }
            let name = self.ident(lo)?;
            let mut found = outputs.list.iter().enumerate().filter(|(_, o)| o.name.as_deref() == Some(name.as_str()));
            if let Some((k, _)) = found.next() {
                return Some(k);
            }
        }
        let text = &self.sql[self.bytes(lo, hi)];
        outputs.list.iter().position(|o| match &o.source {
            Source::Expr(a, b) => self.sql[self.bytes(*a, *b)].eq_ignore_ascii_case(text),
            _ => false,
        })
    }

    /// Where `ASC`, `DESC`, `NULLS` or `USING` starts in the item `lo..hi`.
    fn sort_tail(&self, lo: usize, hi: usize) -> usize {
        self.first_of(lo, hi, &[("asc", None), ("desc", None), ("nulls", None), ("using", None)])
    }

    /// The items of an `ORDER BY` in a window or an aggregate.
    fn sort_items(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Vec<Option<usize>>> {
        let mut types = Vec::new();
        if self.regs {
            self.expressions(lo, hi, scope)?;
            return Ok(types);
        }
        if self.checks {
            for (a, b) in self.commas(lo, hi) {
                let stop = self.sort_tail(a, b);
                if a < stop {
                    refused(wire_types::not_sorted(self.value_type(a, stop, scope)?))?;
                }
            }
        }
        if self.noted.is_some() {
            self.noted_sort(lo, hi, scope)?;
        }
        if self.wire {
            return Ok(types);
        }
        for (a, b) in self.commas(lo, hi) {
            let stop = self.sort_tail(a, b);
            types.push(self.sorted(a, stop, scope)?);
        }
        Ok(types)
    }

    /// The expression `lo..hi` as something to sort by; its enum.
    fn sorted(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Option<usize>> {
        let mut items = self.items(lo, hi, scope)?;
        let mut ty = None;
        if let [Item::Prim(p)] = items.as_mut_slice()
            && let Some(t) = p.ty
            && !matches!(p.kind, Kind::Literal(_) | Kind::Null)
        {
            self.by_position(p, t)?;
            ty = Some(t);
        }
        self.finish(items);
        Ok(ty)
    }

    /// The expression `lo..hi` written as its label's position.
    fn position_text(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Option<String>> {
        let kept = std::mem::take(&mut self.edits);
        let sorted = self.sorted(lo, hi, scope);
        let edits = std::mem::replace(&mut self.edits, kept);
        Ok(sorted?.map(|_| apply(self.sql, self.bytes(lo, hi), edits)))
    }

    /// `[name] [PARTITION BY …] [ORDER BY …] [frame]`.
    fn window(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<()> {
        let order = self.find(lo, hi, "order", Some("by")).unwrap_or(hi);
        self.expressions(lo, order, scope)?;
        if order < hi {
            let frame = self.first_of(order + 2, hi, &[("rows", None), ("range", None), ("groups", None)]);
            self.sort_items(order + 2, frame, scope)?;
        }
        Ok(())
    }

    // --- FROM -----------------------------------------------------------

    /// The relations `lo..hi` names, and the ranges of their `ON`s.
    fn from_list(&mut self, lo: usize, hi: usize, outer: &Scope<'_>, rels: &mut Vec<Rel>, ons: &mut Vec<(usize, usize)>) -> Read<()> {
        if self.depth >= MAX_DEPTH {
            return Err(Stop::Unread);
        }
        let mut i = lo;
        let mut wanted = true;
        while i < hi {
            if wanted {
                wanted = false;
                let lateral = self.is(i, "lateral");
                if lateral {
                    i += 1;
                }
                if self.punct(i, '(') {
                    let (a, b) = (i + 1, self.close[i]);
                    i = b + 1;
                    let columns = if self.is_query(a, b) {
                        let beside = rels.clone();
                        let scope = Scope { rels: if lateral { beside.as_slice() } else { &[] }, outer: Some(outer), ctes: outer.ctes };
                        self.out = regs::Out::Relation;
                        self.statement(a, b, &scope)?.columns()
                    } else {
                        let mut inner = Vec::new();
                        self.depth += 1;
                        let read = self.from_list(a, b, outer, &mut inner, ons);
                        self.depth -= 1;
                        read?;
                        let Some((name, renamed, next)) = self.alias(i, hi) else {
                            rels.extend(inner);
                            continue;
                        };
                        i = next;
                        rels.push(Rel { name: Some(name), columns: rename(outputs_of(&inner).columns(), &renamed), table: None });
                        continue;
                    };
                    let (name, renamed, next) = self.alias(i, hi).map_or((None, Vec::new(), i), |(n, r, at)| (Some(n), r, at));
                    i = next;
                    rels.push(Rel { name, columns: rename(columns, &renamed), table: None });
                    continue;
                }
                let (mut rel, next) = self.relation(i, outer);
                if next == i {
                    return Err(Stop::Unread);
                }
                i = next;
                let function = self.punct(i, '(') && i < hi;
                // The type of `unnest(array)`'s column, or that of a function
                // giving void, and whether another numbers its rows.
                let (mut element, mut numbered) = (None, false);
                if function {
                    let beside = rels.clone();
                    let scope = Scope { rels: &beside, outer: Some(outer), ctes: outer.ctes };
                    let items = if i + 1 < self.close[i] { self.items(i + 1, self.close[i], &scope)? } else { Vec::new() };
                    if self.noted.is_some() {
                        let arguments = self.commas(i + 1, self.close[i]);
                        let several = arguments.len() > 1;
                        for (a, b) in arguments {
                            let read = if several { self.items(a, b, &scope)? } else { items.clone() };
                            self.note_argument(a, b, &read, &scope)?;
                        }
                    }
                    if rel.name.as_deref() == Some("unnest") {
                        element = single(&items).and_then(|p| p.ty);
                        element = if self.wire { wire_types::element(element) } else { element.map(element_of) };
                    }
                    let called = rel.name.clone().unwrap_or_default();
                    if self.wire && element.is_none() {
                        let given = if i + 1 < self.close[i] { self.commas(i + 1, self.close[i]).len() } else { 0 };
                        let own = wire_types::of_call(&called, &vec![None; given]).filter(|ty| wire_types::is_void(*ty));
                        element = own.or_else(|| self.void_of(&called, given));
                    }
                    self.finish(items);
                    i = self.close[i] + 1;
                    if self.is(i, "with") && self.is(i + 1, "ordinality") {
                        i += 2;
                        numbered = true;
                    }
                    rel.columns = None;
                    if element.is_some() {
                        rel.columns = Some(vec![(called, element)]);
                    }
                }
                if self.punct(i, '*') && i < hi {
                    i += 1;
                }
                if let Some((name, renamed, next)) = self.alias(i, hi) {
                    i = next;
                    if function && !renamed.is_empty() {
                        rel.columns = Some(renamed.iter().enumerate().map(|(k, n)| (n.clone(), element.filter(|_| k == 0))).collect());
                    } else if element.is_some() {
                        // The column has the alias's name.
                        rel.columns = Some(vec![(name.clone(), element)]);
                    } else {
                        rel.columns = rename(rel.columns, &renamed);
                    }
                    rel.name = Some(name);
                }
                if numbered
                    && element.is_some()
                    && let Some(columns) = rel.columns.as_mut()
                    && columns.len() == 1
                {
                    columns.push(("ordinality".to_string(), None));
                }
                rels.push(rel);
                continue;
            }
            if self.punct(i, ',') || self.is(i, "join") {
                wanted = true;
                i += 1;
            } else if self.is(i, "on") {
                let from = i + 1;
                i = from;
                while i < hi && !self.punct(i, ',') && !self.joins(i) {
                    i = self.after(i);
                }
                ons.push((from, i));
            } else {
                i = self.after(i);
            }
        }
        Ok(())
    }

    /// The type void, for a call of `name` with that many arguments that
    /// gives it.
    fn void_of(&self, name: &str, arguments: usize) -> Option<usize> {
        (self.table)(&format!("{}{arguments} {name}", wire_types::A_VOID)).and_then(|found| found.first()?.1)
    }

    /// Whether another join starts at `i`: `left(x, 2)` is a function.
    fn joins(&self, i: usize) -> bool {
        self.word(i).is_some_and(|w| match w.as_str() {
            "join" | "inner" | "cross" | "natural" => true,
            "left" | "right" | "full" => !self.punct(i + 1, '('),
            _ => false,
        })
    }

    /// The relation named at `i` (`[ONLY] [schema.]name`), and what follows.
    fn relation(&self, mut i: usize, scope: &Scope<'_>) -> (Rel, usize) {
        let start = i;
        if self.is(i, "only") && matches!(self.toks.get(i + 1), Some(Tok::Word { .. })) {
            i += 1;
        }
        let Some(mut name) = self.ident(i) else { return (Rel { name: None, columns: None, table: None }, start) };
        i += 1;
        let mut qualified = false;
        // `t` and `pg_temp.t` are the session's temporary table when it has
        // one of that name; `public.t` never is.
        let mut own = true;
        let mut in_schema = String::new();
        while self.punct(i, '.') {
            let Some(part) = self.ident(i + 1) else { break };
            in_schema = std::mem::replace(&mut name, part);
            own = in_schema == "pg_temp";
            qualified = true;
            i += 2;
        }
        let cte = if qualified { None } else { scope.ctes.iter().rev().find(|(n, _)| *n == name) };
        let columns = match cte {
            Some((_, columns)) => columns.clone(),
            None if self.punct(i, '(') => None,
            None if self.wire && in_schema == "information_schema" => (self.table)(&format!("{in_schema}.{name}")),
            None => own.then(|| (self.table)(&temporary(&name))).flatten().or_else(|| (self.table)(&name)),
        };
        let table = (self.wire && cte.is_none() && columns.is_some() && in_schema != "information_schema").then(|| name.clone());
        (Rel { name: Some(name), columns, table }, i)
    }

    /// `[AS] name [(a, b)]` at `i`: the name, its columns' names, what
    /// follows.
    fn alias(&self, mut i: usize, hi: usize) -> Option<(String, Vec<String>, usize)> {
        let written = self.is(i, "as");
        if written {
            i += 1;
        }
        if i >= hi {
            return None;
        }
        if self.word(i).is_some_and(|w| is_join_word(&w)) && !written {
            return None;
        }
        let name = if self.punct(i, '(') && written { None } else { Some(self.ident(i)?) };
        i += usize::from(name.is_some());
        let mut renamed = Vec::new();
        if i < hi && self.punct(i, '(') {
            renamed = self.name_list(i);
            i = self.close[i] + 1;
        }
        Some((name.unwrap_or_default(), renamed, i))
    }

    // --- writes ---------------------------------------------------------

    fn returning(&mut self, at: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        let out = std::mem::take(&mut self.out);
        if at >= hi {
            return Ok(Outputs::default());
        }
        let mut outputs = self.select_list(at + 1, hi, scope)?;
        if self.regs {
            self.reg_outputs((at + 1, hi), hi, hi, &mut outputs, &out)?;
        }
        Ok(outputs)
    }

    /// The table written at `i` with its alias; what follows it.
    fn target(&self, i: usize, hi: usize, scope: &Scope<'_>) -> Read<(Rel, usize)> {
        let (mut rel, mut next) = self.relation(i, &Scope { ctes: &[], ..*scope });
        if next == i {
            return Err(Stop::Unread);
        }
        if self.punct(next, '*') {
            next += 1;
        }
        if !self.is(next, "using")
            && let Some((name, renamed, after)) = self.alias(next, hi)
            && renamed.is_empty()
        {
            rel.name = Some(name);
            next = after;
        }
        Ok((rel, next))
    }

    fn update(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        let set = self.find(lo + 1, hi, "set", None).ok_or(Stop::Unread)?;
        let (target, _) = self.target(lo + 1, set, scope)?;
        let returning = self.find(set, hi, "returning", None).unwrap_or(hi);
        let rest = self.first_of(set, returning, &[("from", None), ("where", None)]);
        // (With its `SET`, which says that a `=` there compares nothing.)
        self.write(target, if self.checks { set } else { set + 1 }, rest, "from", returning, hi, scope)
    }

    fn delete(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        if !self.is(lo + 1, "from") {
            return Err(Stop::Unread);
        }
        let (target, next) = self.target(lo + 2, hi, scope)?;
        let returning = self.find(next, hi, "returning", None).unwrap_or(hi);
        self.write(target, next, next, "using", returning, hi, scope)
    }

    /// An `UPDATE` or `DELETE`: `lo..rest` read with `[FROM | USING list]
    /// [WHERE …]` from `rest`.
    #[allow(clippy::too_many_arguments)]
    fn write(&mut self, target: Rel, lo: usize, rest: usize, list: &str, returning: usize, hi: usize, outer: &Scope<'_>) -> Read<Outputs> {
        let out = std::mem::take(&mut self.out);
        let filter = self.find(rest, returning, "where", None).unwrap_or(returning);
        let mut rels = vec![target];
        let mut ons = Vec::new();
        if rest < filter && self.is(rest, list) {
            self.from_list(rest + 1, filter, outer, &mut rels, &mut ons)?;
        }
        let scope = Scope { rels: &rels, outer: Some(outer), ctes: outer.ctes };
        if self.regs {
            self.reg_set(lo, rest, rels[0].columns.as_ref(), &scope)?;
        } else {
            self.expressions(lo, rest, &scope)?;
        }
        for (a, b) in ons {
            self.expressions(a, b, &scope)?;
        }
        self.expressions(filter, returning, &scope)?;
        self.out = out;
        self.returning(returning, hi, &scope)
    }

    fn insert(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        if !self.is(lo + 1, "into") {
            return Err(Stop::Unread);
        }
        let out = std::mem::take(&mut self.out);
        let (mut target, mut i) = self.relation(lo + 2, &Scope { ctes: &[], ..*scope });
        // `t (a, b)` is a table and its column list here, not a call.
        if target.columns.is_none() && self.punct(i, '(') {
            target.columns = target.name.as_deref().and_then(|name| (self.table)(name));
        }
        if self.is(i, "as") {
            target.name = self.ident(i + 1);
            i += 2;
        }
        let returning = self.find(i, hi, "returning", None).unwrap_or(hi);
        let conflict = self.find(i, returning, "on", Some("conflict")).unwrap_or(returning);
        let given = if self.regs { self.reg_given(i, conflict, target.columns.as_ref()) } else { regs::Out::Inner };
        let into = match &target.columns {
            Some(columns) if self.punct(i, '(') && !self.is_query(i, conflict) => {
                let of = |name: &String| columns.iter().find(|(column, _)| column == name).and_then(|(_, ty)| *ty);
                self.name_list(i).into_iter().map(|name| (name.clone(), of(&name))).collect()
            }
            columns => columns.clone().unwrap_or_default(),
        };
        while i < conflict && !self.is_query(i, conflict) && !self.is(i, "table") {
            i = self.after(i);
        }
        if i < conflict {
            self.inserts = self.is(i, "values");
            self.out = given;
            let into = if self.checks { into } else { Columns::new() };
            if self.inserts {
                self.into = into.clone();
            }
            let put_out = self.statement(i, conflict, scope)?;
            self.into = Columns::new();
            if !self.is(i, "values") && !put_out.partial && !put_out.starred {
                for (output, (column, to)) in put_out.list.iter().zip(&into) {
                    no_assignment(column, *to, output.ty)?;
                }
            }
        }
        let excluded = Rel { name: Some("excluded".to_string()), columns: target.columns.clone(), table: None };
        let rels = [target, excluded];
        let both = Scope { rels: &rels, outer: Some(scope), ctes: scope.ctes };
        match self.find(conflict, returning, "set", None).filter(|_| self.regs) {
            Some(set) => {
                let filter = self.find(set, returning, "where", None).unwrap_or(returning);
                self.reg_set(set + 1, filter, rels[0].columns.as_ref(), &both)?;
                self.expressions(filter, returning, &both)?;
            }
            None => self.expressions(conflict, returning, &both)?,
        }
        self.out = out;
        self.returning(returning, hi, &Scope { rels: &rels[..1], outer: Some(scope), ctes: scope.ctes })
    }

    fn merge(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        if !self.is(lo + 1, "into") {
            return Err(Stop::Unread);
        }
        let out = std::mem::take(&mut self.out);
        let using = self.find(lo + 2, hi, "using", None).ok_or(Stop::Unread)?;
        let on = self.find(using, hi, "on", None).ok_or(Stop::Unread)?;
        let (target, _) = self.target(lo + 2, using, scope)?;
        let mut rels = vec![target];
        self.from_list(using + 1, on, scope, &mut rels, &mut Vec::new())?;
        let scope = Scope { rels: &rels, outer: Some(scope), ctes: scope.ctes };
        let returning = self.find(on, hi, "returning", None).unwrap_or(hi);
        if self.regs {
            self.reg_merge(on + 1, returning, rels[0].columns.as_ref(), &scope)?;
        } else {
            self.expressions(on + 1, returning, &scope)?;
        }
        self.out = out;
        self.returning(returning, hi, &scope)
    }

    // --- expressions ----------------------------------------------------

    fn select_list(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Outputs> {
        let mut outputs = Outputs::default();
        for (a, b) in self.commas(lo, hi) {
            // (`SELECT x.*, x.*` over one like it doubles them at each level.)
            if a >= b || outputs.list.len() > super::whole_rows::MOST_COLUMNS {
                return Err(Stop::Unread);
            }
            if self.punct(b - 1, '*') && (b == a + 1 || self.punct(b - 2, '.')) {
                let name = if b >= a + 3 { self.ident(b - 3) } else { None };
                let of_one = scope.rels.iter().find(|r| b > a + 1 && r.name == name);
                if self.regs {
                    outputs.stars.push(match b == a + 1 || of_one.is_some() {
                        true => Self::reg_star((a, b), scope.rels, of_one, outputs.list.len()),
                        false => Self::reg_star((a, b), &[], None, 0),
                    });
                }
                let starred = if b == a + 1 {
                    outputs_of(scope.rels)
                } else {
                    match of_one {
                        Some(rel) => outputs_of(std::slice::from_ref(rel)),
                        None => Outputs { partial: true, ..Outputs::default() },
                    }
                };
                outputs.partial |= starred.partial;
                outputs.starred = true;
                outputs.list.extend(starred.list);
                continue;
            }
            let (end, alias) = self.output_alias(a, b);
            let items = self.items(a, end, scope)?;
            let one = single(&items).cloned();
            self.finish(items);
            let (ty, name, window, fold) = one.as_ref().map_or((None, None, false, false), |p| (p.ty, p.name.clone(), p.window, p.fold));
            if let Some(p) = one.as_ref().filter(|p| p.fold || p.renamed)
                && alias.is_none()
                && let Some(name) = &p.name
            {
                // The label is read out of an array now, and named by that.
                self.edits.push(Edit::After(p.span.end, format!(" AS {}", quote_ident(name).trim_matches('"'))));
            }
            let cast = one.as_ref().filter(|_| alias.is_none()).and_then(|p| p.cast);
            let aliased = alias.is_some();
            outputs.list.push(Output { name: alias.or(name), ty, source: Source::Expr(a, end), window, fold, cast, aliased });
        }
        Ok(outputs)
    }

    /// Where the expression of the select item `lo..hi` ends, and the name
    /// it is given.
    fn output_alias(&self, lo: usize, hi: usize) -> (usize, Option<String>) {
        let mut i = lo;
        while i < hi {
            if i > lo && self.is(i, "as") {
                return (i, self.ident(i + 1));
            }
            i = self.after(i);
        }
        if hi < lo + 2 {
            return (hi, None);
        }
        let named = match &self.toks[hi - 1] {
            Tok::Word { quoted: true, .. } => true,
            Tok::Word { text, quoted: false } => {
                let word = text.to_ascii_lowercase();
                !is_separator(&word) && !matches!(word.as_str(), "null" | "true" | "false" | "unknown")
            }
            _ => false,
        };
        let follows_a_value = match &self.toks[hi - 2] {
            Tok::Word { quoted: true, .. } | Tok::Other | Tok::Punct(')' | ']') => true,
            Tok::Word { text, quoted: false } => {
                let word = text.to_ascii_lowercase();
                word == "end" || !is_separator(&word)
            }
            Tok::Punct(_) => false,
        };
        if named && follows_a_value { (hi - 1, self.ident(hi - 1)) } else { (hi, None) }
    }

    /// Reads the expressions `lo..hi`, whatever separates them.
    fn expressions(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<()> {
        if lo < hi && (!self.wire || self.checks || self.regs || self.noted.is_some()) {
            match self.items(lo, hi, scope) {
                Ok(items) => self.finish(items),
                // (What is noted of the rest is of use all the same.)
                Err(Stop::Unread) if self.noted.is_some() => {}
                Err(stop) => return Err(stop),
            }
        }
        Ok(())
    }

    /// The operands and operators of `lo..hi`, what is inside each read and
    /// their comparisons written.
    fn items(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Vec<Item>> {
        if self.depth >= MAX_DEPTH {
            return Err(Stop::Unread);
        }
        self.depth += 1;
        let read = self.items_at(lo, hi, scope);
        self.depth -= 1;
        let mut items = read?;
        self.compare(&mut items)?;
        Ok(items)
    }

    fn items_at(&mut self, lo: usize, hi: usize, scope: &Scope<'_>) -> Read<Vec<Item>> {
        let mut out = Vec::new();
        let mut i = lo;
        while i < hi {
            match &self.toks[i] {
                Tok::Punct(',') => {
                    out.push(Item::Comma);
                    i += 1;
                    continue;
                }
                Tok::Punct('(' | '[') => {}
                Tok::Punct(_) => {
                    let (op, next) = self.operator(i, hi);
                    out.push(Item::Op(op));
                    i = next;
                    continue;
                }
                Tok::Word { text, quoted: false } => {
                    let word = text.to_ascii_lowercase();
                    if is_separator(&word) {
                        out.push(Item::Word(word));
                        i += 1;
                        continue;
                    }
                }
                _ => {}
            }
            let (prim, next) = self.operand(i, hi, scope)?;
            let (mut prim, next) = self.casts(prim, next, hi, scope)?;
            // `-1` is a number as `1` is.
            if self.wire
                && let [before @ .., Item::Op(sign)] = out.as_slice()
                && matches!(sign.as_str(), "-" | "+")
                && !matches!(before.last(), Some(Item::Prim(_)))
            {
                // `-1::oid` is `-(1::oid)`, and an `oid` has no sign.
                if self.checks && prim.ty.is_some_and(wire_types::is_oid) {
                    return Err(Stop::Refused(("42883", format!("operator does not exist: {sign} oid"))));
                }
                prim.ty = wire_types::signed(prim.ty);
                out.pop();
            }
            out.push(Item::Prim(prim));
            i = next;
        }
        Ok(out)
    }

    /// The operator at `i`, as PostgreSQL's lexer cuts it: a `+` or `-` that
    /// ends one belongs to the next operand unless the operator has one of
    /// the characters no SQL operator has.
    fn operator(&self, i: usize, hi: usize) -> (String, usize) {
        const CHARACTERS: &str = "+-*/<>=~!@#%^&|`?";
        let Some(Tok::Punct(first)) = self.toks.get(i) else { return (String::new(), i + 1) };
        let mut op = first.to_string();
        let mut j = i + 1;
        if CHARACTERS.contains(*first) {
            while j < hi && self.spans[j].start == self.spans[j - 1].end {
                match self.toks[j] {
                    Tok::Punct(c) if CHARACTERS.contains(c) => op.push(c),
                    _ => break,
                }
                j += 1;
            }
            while op.len() > 1 && op.ends_with(['+', '-']) && !op.contains(['~', '!', '@', '#', '%', '^', '&', '|', '`', '?']) {
                op.pop();
                j -= 1;
            }
        }
        (op, j)
    }

    fn operand(&mut self, i: usize, hi: usize, scope: &Scope<'_>) -> Read<(Prim, usize)> {
        let mut prim = Prim::other(self.spans[i].clone());
        match self.toks[i].clone() {
            Tok::Punct('(') => {
                let c = self.close[i];
                prim.span = self.bytes(i, c + 1);
                if self.is_query(i + 1, c) {
                    let outputs = self.statement(i + 1, c, scope)?;
                    if let [only] = outputs.list.as_slice() {
                        prim.ty = only.ty.map(wire_types::settled);
                        prim.name = only.name.clone();
                        prim.cast = only.cast;
                    } else if self.checks && !outputs.partial && !outputs.starred {
                        // Its row, as the one of a list.
                        let of = |ty: Option<usize>| Prim { ty: ty.map(wire_types::settled), ..Prim::other(0..0) };
                        prim.row = vec![Prim { row: outputs.list.iter().map(|o| of(o.ty)).collect(), ..Prim::other(0..0) }];
                    }
                } else {
                    if self.is_cast_to_array(i, c + 1, hi) {
                        self.cast_to_arrays.insert((i + 1, c));
                    }
                    let items = self.items(i + 1, c, scope)?;
                    if let Some(inner) = single(&items) {
                        prim.ty = inner.ty;
                        prim.name = inner.name.clone();
                        prim.cast = inner.cast;
                        prim.window = inner.window;
                        prim.kind = inner.kind.clone();
                        prim.foreign = inner.foreign;
                    } else if items.iter().any(|item| matches!(item, Item::Comma)) {
                        prim.row = values_of(&items);
                    } else if self.checks && is_condition(&items) {
                        prim.ty = Some(wire_types::TRUTH);
                    }
                    self.finish(items);
                }
                Ok((prim, c + 1))
            }
            Tok::Punct(_) => {
                // A subscript's own bracket, or a stray one.
                let c = self.close[i];
                if c == usize::MAX {
                    return Err(Stop::Unread);
                }
                self.expressions(i + 1, c, scope)?;
                prim.span = self.bytes(i, c + 1);
                Ok((prim, c + 1))
            }
            Tok::Other => {
                let text = self.text(i);
                if text.len() >= 2 && text.starts_with('\'') && text.ends_with('\'') {
                    prim.kind = Kind::Literal(text[1..text.len() - 1].replace("''", "'"));
                } else if text.len() > 1 && text.starts_with('$') && text[1..].bytes().all(|b| b.is_ascii_digit()) {
                    prim.kind = Kind::Param;
                }
                if self.wire {
                    prim.ty = wire_types::constant(text);
                }
                Ok((prim, i + 1))
            }
            Tok::Word { quoted, .. } => {
                let word = if quoted { String::new() } else { self.word(i).unwrap_or_default() };
                match word.as_str() {
                    "null" => {
                        prim.kind = Kind::Null;
                        prim.ty = self.wire.then_some(wire_types::UNKNOWN);
                        return Ok((prim, i + 1));
                    }
                    "true" | "false" if self.wire && !self.punct(i + 1, '.') => {
                        prim.ty = Some(wire_types::TRUTH);
                        prim.name = Some("bool".to_string());
                        return Ok((prim, i + 1));
                    }
                    "case" => return self.case(i, hi, scope),
                    "cast" if self.punct(i + 1, '(') => return self.cast_call(i, scope),
                    "array" if self.punct(i + 1, '[') => {
                        let c = self.close[i + 1];
                        prim.span = self.bytes(i, c + 1);
                        if i + 2 < c {
                            // PostgreSQL casts each element then, and asks for
                            // no type they share.
                            let cast = self.is_cast_to_array(i, c + 1, hi);
                            if cast {
                                let elements = self.commas(i + 2, c);
                                self.cast_to_arrays.extend(elements);
                            }
                            let mut items = self.items(i + 2, c, scope)?;
                            if self.regs {
                                self.reg_elements(i, c, &mut items);
                            }
                            prim.elements = values_of(&items);
                            prim.elements_end = prim.span.end;
                            if self.checks && !cast {
                                no_common("ARRAY", &prim.elements.iter().map(|e| e.ty).collect::<Vec<_>>(), |_| "")?;
                            }
                            prim.ty = match self.domains {
                                _ if self.wire => wire_types::array_of(wire_types::common(prim.elements.iter().map(|e| e.ty))),
                                true => one_type(prim.elements.iter().map(|e| e.ty)).map(|ty| ty | ARRAY),
                                false => array_type(&prim.elements),
                            };
                            self.finish(items);
                        }
                        return Ok((prim, c + 1));
                    }
                    _ => {}
                }
                // `a.b.c`.
                let mut parts = vec![self.ident(i).unwrap_or_default()];
                let mut j = i + 1;
                while j + 1 < hi && self.punct(j, '.') {
                    match self.ident(j + 1) {
                        Some(part) => parts.push(part),
                        None => break,
                    }
                    j += 2;
                }
                if j < hi && self.punct(j, '(') {
                    return self.call(i, j, hi, parts.last().cloned().unwrap_or_default(), scope);
                }
                prim.span = self.bytes(i, j);
                // `date '2026-01-01'`.
                if j < hi && self.toks[j] == Tok::Other && self.text(j).starts_with('\'') {
                    prim.span = self.bytes(i, j + 1);
                    return Ok((prim, j + 1));
                }
                let column = parts.pop().unwrap_or_default();
                prim.ty = resolve(scope, parts.last().map(String::as_str), &column);
                if let (Some(noted), Some(ty)) = (self.noted.as_mut(), prim.ty) {
                    noted.columns.push((prim.span.clone(), ty));
                }
                if self.wire && prim.ty.is_none() {
                    prim.ty = wire_types::of_word(&column, !quoted && parts.is_empty());
                    // (`WHEN NOT MATCHED BY SOURCE` names none.)
                    let by = matches!(column.as_str(), "source" | "target") && i > 0 && self.is(i - 1, "by");
                    if self.regs && parts.is_empty() && !by {
                        self.reg_row_named(scope, &column)?;
                    }
                    if prim.ty.is_none() && parts.is_empty() {
                        prim.ty = row_of(scope, &column).and_then(wire_types::of_row);
                    }
                }
                prim.name = Some(column);
                Ok((prim, j))
            }
        }
    }

    /// `CASE … END` at `i`.
    fn case(&mut self, i: usize, hi: usize, scope: &Scope<'_>) -> Read<(Prim, usize)> {
        let mut nested = 0;
        let mut end = i + 1;
        loop {
            if end >= hi {
                return Err(Stop::Unread);
            }
            if self.is(end, "case") {
                nested += 1;
            } else if self.is(end, "end") {
                if nested == 0 {
                    break;
                }
                nested -= 1;
            }
            end = self.after(end);
        }
        let mut items = self.items(i + 1, end, scope)?;
        if self.regs {
            self.reg_results(&mut items);
        }
        let mut prim = Prim::other(self.bytes(i, end + 1));
        prim.name = Some("case".to_string());
        // `CASE m WHEN 'ok' THEN …`: each constant is one of m's labels.
        if let [Item::Prim(operand), Item::Word(when), ..] = items.as_slice()
            && when == "when"
            && let Some(ty) = operand.ty
        {
            for window in items.windows(3) {
                if let [Item::Word(a), Item::Prim(p), Item::Word(b)] = window
                    && a == "when"
                    && b == "then"
                {
                    self.is_label(p, ty)?;
                    if self.checks {
                        refused(wire_types::no_operator(operand.ty, "=", p.ty))?;
                    }
                }
            }
        }
        // A domain is kept by one whose results are all of it, the ELSE too.
        // The type of the value of no branch, or of the ELSE, comes first.
        let mut results = vec![self.wire.then_some(wire_types::UNKNOWN)];
        for (k, item) in items.iter().enumerate() {
            let result = matches!(item, Item::Word(w) if w == "then" || w == "else");
            let otherwise = matches!(item, Item::Word(w) if w == "else");
            if otherwise && self.wire {
                results[0] = match items.get(k + 1..) {
                    Some([Item::Prim(p)]) => p.ty,
                    _ => None,
                };
                continue;
            }
            if otherwise {
                results.swap_remove(0);
            }
            let alone = matches!(items.get(k + 2), None | Some(Item::Word(_)));
            if result
                && alone
                && let Some(Item::Prim(p)) = items.get(k + 1)
            {
                prim.ty = prim.ty.or(p.ty);
                results.push(p.ty);
            } else if result {
                results.push(None);
            }
        }
        if self.checks {
            no_common("CASE", &results, |k| if k == 0 { "/ELSE" } else { "/WHEN" })?;
        }
        if self.wire {
            prim.ty = wire_types::common(results);
        } else if self.domains {
            prim.ty = one_type(results.into_iter());
        }
        self.finish(items);
        Ok((prim, end + 1))
    }

    /// `CAST(x AS type)` at `i`.
    fn cast_call(&mut self, i: usize, scope: &Scope<'_>) -> Read<(Prim, usize)> {
        let (from, c) = (i + 2, self.close[i + 1]);
        let mut at = from;
        while at < c && !self.is(at, "as") {
            at = self.after(at);
        }
        if at >= c {
            return Err(Stop::Unread);
        }
        let (ty, next) = self.type_name(at + 1, c);
        if self.checks && self.names_an_array(ty, next) {
            self.cast_to_arrays.insert((from, at));
        }
        let mut items = self.items(from, at, scope)?;
        if self.regs
            && let [Item::Prim(inner)] = items.as_mut_slice()
        {
            self.reg_cast(inner, ty)?;
        }
        let mut prim = Prim::other(self.bytes(i, c + 1));
        if let Some(inner) = single(&items) {
            prim.kind = cast_kind(&inner.kind, ty);
            prim.name = inner.name.clone();
            prim.cast = self.cast_name(inner, ty);
            self.is_an_oid(inner, ty)?;
            if ty.is_some_and(is_array) {
                prim.elements = inner.elements.clone();
                prim.elements_end = 0;
            }
        }
        prim.foreign = ty.is_none();
        prim.ty = ty;
        self.finish(items);
        Ok((prim, c + 1))
    }

    /// The name a cast of `prim` to `ty` gives, when that is a type of the
    /// catalogues: only what has no name of its own takes one of a cast.
    fn cast_name(&self, prim: &Prim, ty: Option<usize>) -> Option<&'static str> {
        let unnamed = prim.name.as_deref().is_none_or(|name| name == "case");
        ty.filter(|_| self.wire && unnamed).and_then(wire_types::cast_name)
    }

    /// Refuses a constant cast to `ty`, `oid` or a type like it, that is none.
    fn is_an_oid(&self, prim: &Prim, ty: Option<usize>) -> Read<()> {
        let Some(ty) = ty.filter(|ty| self.checks && wire_types::is_unsigned(*ty)) else { return Ok(()) };
        let refusal = match &prim.kind {
            Kind::Literal(text) if prim.ty == Some(wire_types::UNKNOWN) => wire_types::no_oid(text, true, ty),
            Kind::Other if prim.ty.is_some() => wire_types::no_oid(&self.sql[prim.span.clone()], false, ty),
            _ => None,
        };
        refusal.map_or(Ok(()), |refusal| Err(Stop::Refused(refusal)))
    }

    /// Whether the value of tokens `lo..end` is cast to an array: by the
    /// `::type[]` behind it, or by the cast of what it is an element of.
    fn is_cast_to_array(&self, lo: usize, end: usize, hi: usize) -> bool {
        if !self.checks {
            return false;
        }
        if self.punct(end, ':') && self.punct(end + 1, ':') {
            let (ty, next) = self.type_name(end + 2, hi);
            return self.names_an_array(ty, next);
        }
        self.cast_to_arrays.contains(&(lo, end))
    }

    /// Whether [`Self::type_name`] read an array's type: `ty`, or one it does
    /// not know with brackets or the word `ARRAY` before or at `next`.
    fn names_an_array(&self, ty: Option<usize>, next: usize) -> bool {
        ty.is_some_and(is_array) || self.punct(next - 1, ']') || self.is(next, "array")
    }

    /// The type named at `i`, when it is an enum, and what follows it.
    fn type_name(&self, mut i: usize, hi: usize) -> (Option<usize>, usize) {
        let Some(mut name) = self.ident(i) else { return (None, i + 1) };
        i += 1;
        while i + 1 < hi && self.punct(i, '.') {
            let Some(part) = self.ident(i + 1) else { break };
            name = part;
            i += 2;
        }
        let quoted = matches!(self.toks[i - 1], Tok::Word { quoted: true, .. });
        let varying = i < hi && self.is(i, "varying");
        if i < hi && (self.is(i, "precision") && name == "double" || varying) {
            i += 1;
        }
        let mut modifier = "";
        if i < hi && self.punct(i, '(') {
            modifier = &self.sql[self.spans[i].end..self.spans[self.close[i]].start];
            i = self.close[i] + 1;
        }
        if (name == "timestamp" || name == "time") && i + 2 < hi + 1 && (self.is(i, "with") || self.is(i, "without")) && self.is(i + 1, "time") {
            if self.wire && self.is(i, "with") {
                name.push_str("tz");
            }
            i += 3;
        }
        let mut array = false;
        while i < hi && self.punct(i, '[') {
            i = self.close[i] + 1;
            array = true;
        }
        let ty = match self.wire {
            // (An enum's name is no built-in type's.)
            true => wire_types::named(&name, quoted, varying, modifier).or_else(|| {
                let asked = (self.checks || self.noted.is_some()).then(|| (self.table)(&format!("{}{name}", wire_types::A_TYPE))).flatten()?;
                asked.first().and_then(|(_, ty)| *ty)
            }),
            false => self.defs.iter().position(|d| d.name == name),
        };
        (ty.map(|ty| if array { ty | ARRAY } else { ty }), i.min(hi))
    }

    /// `::type`, `[…]`, `.field` and `COLLATE` after an operand.
    fn casts(&mut self, mut prim: Prim, mut i: usize, hi: usize, scope: &Scope<'_>) -> Read<(Prim, usize)> {
        while i < hi {
            if self.punct(i, ':') && self.punct(i + 1, ':') {
                let (ty, next) = self.type_name(i + 2, hi);
                self.as_label(&mut prim);
                if self.regs {
                    self.reg_cast(&mut prim, ty)?;
                }
                self.is_an_oid(&prim, ty)?;
                prim.cast = self.cast_name(&prim, ty);
                prim = Prim { kind: cast_kind(&prim.kind, ty), ty, done: false, fold: false, renamed: false, foreign: ty.is_none(), ..prim };
                i = next;
            } else if self.punct(i, '[') {
                self.as_label(&mut prim);
                let c = self.close[i];
                self.expressions(i + 1, c, scope)?;
                // `a[1:2]` is an array still, `a[1]` an element.
                let slice = (i + 1..c).any(|k| self.punct(k, ':') && !self.punct(k + 1, ':') && !self.punct(k - 1, ':'));
                let ty = prim.ty.filter(|ty| !self.domains || is_array(*ty)).map(|ty| if slice { ty } else { element_of(ty) });
                prim = Prim { ty, name: prim.name, window: prim.window, ..Prim::other(prim.span) };
                i = c + 1;
            } else if self.punct(i, '.') && i + 1 < hi && self.ident(i + 1).is_some() {
                self.as_label(&mut prim);
                prim = Prim::other(prim.span);
                i += 2;
            } else if self.is(i, "collate") {
                self.as_label(&mut prim);
                prim.fold = false;
                prim.done = false;
                i += 2;
            } else {
                break;
            }
            prim.span.end = self.spans[i.min(hi) - 1].end;
        }
        Ok((prim, i.min(hi)))
    }

    /// Notes the argument at `lo` of a call, read as `items`: without the name
    /// or the `VARIADIC` written before it.
    fn note_argument(&mut self, lo: usize, hi: usize, items: &[Item], scope: &Scope<'_>) -> Read<()> {
        let mut at = lo;
        let sign = |i: usize| self.punct(i, '=') && self.punct(i + 1, '>') || self.punct(i, ':') && self.punct(i + 1, '=');
        if self.ident(at).is_some() && sign(at + 1) {
            at += 3;
        }
        if self.is(at, "variadic") {
            at += 1;
        }
        let ty = match at {
            _ if at >= hi => None,
            _ if at == lo => single(items).and_then(|p| p.ty),
            _ => single(&self.items(at, hi, scope)?).and_then(|p| p.ty),
        };
        if at < hi {
            let span = self.bytes(at, hi);
            self.noted.get_or_insert_default().arguments.push((span, ty));
        }
        Ok(())
    }

    /// The call of `name` at `start` whose arguments open at `open`, with
    /// its `WITHIN GROUP`, `FILTER` and `OVER`.
    fn call(&mut self, start: usize, open: usize, hi: usize, name: String, scope: &Scope<'_>) -> Read<(Prim, usize)> {
        let c = self.close[open];
        let mut prim = Prim::other(self.bytes(start, c + 1));
        prim.name = Some(name.clone());
        // `max((SELECT e …))` is given a value, `ANY ((SELECT e …))` a query.
        let of_a_query = matches!(name.as_str(), "any" | "all" | "some" | "array" | "exists") || !self.punct(open + 1, '(');
        if of_a_query && self.is_query(open + 1, c) {
            let mut outputs = self.statement(open + 1, c, scope)?;
            if self.regs
                && name == "array"
                && let [only] = outputs.list.as_mut_slice()
            {
                self.reg_gathered(start, c, only)?;
            }
            if matches!(name.as_str(), "any" | "all" | "some")
                && !outputs.distinct
                && let [only] = outputs.list.as_slice()
            {
                prim.quantified = Some(only.clone());
            }
            if self.wire
                && name == "array"
                && let [only] = outputs.list.as_slice()
            {
                prim.ty = wire_types::array_of(only.ty);
            }
            return Ok((prim, c + 1));
        }
        let mut from = open + 1;
        let distinct = self.is(from, "distinct");
        if distinct || self.is(from, "all") {
            from += 1;
        }
        let order = self.find(from, c, "order", Some("by")).unwrap_or(c);
        let mut arguments = Vec::new();
        for (a, b) in self.commas(from, order) {
            arguments.push(self.items(a, b, scope)?);
        }
        if self.regs {
            self.reg_call(&name, start, c, &mut arguments)?;
        }
        if self.noted.is_some() {
            for ((a, b), items) in self.commas(from, order).into_iter().zip(&arguments) {
                self.note_argument(a, b, items, scope)?;
            }
        }
        let ty = arguments.iter().find_map(|a| single(a).and_then(|p| p.ty));
        // `DISTINCT` sorts what it gathers, so the positions are gathered.
        let gathers = distinct && !self.domains && ty.is_some() && arguments.len() == 1 && matches!(name.as_str(), "array_agg" | "json_agg" | "jsonb_agg");
        if order < c {
            if distinct && !gathers {
                self.expressions(order + 2, c, scope)?;
            } else {
                self.sort_items(order + 2, c, scope)?;
            }
        }
        if name == "pg_typeof"
            && let [argument] = arguments.as_slice()
            && let Some(ty) = single(argument).and_then(|p| p.ty)
        {
            self.calls.push((self.spans[c].start, ty));
        }
        match name.as_str() {
            _ if self.wire => {
                let types: Vec<Option<usize>> = arguments.iter().map(|a| single(a).and_then(|p| p.ty)).collect();
                if self.checks {
                    match (name.as_str(), types.as_slice()) {
                        ("max" | "min", [ty]) => refused(wire_types::no_extreme(&name, *ty))?,
                        ("nullif", [a, b]) => refused(wire_types::no_operator(*a, "=", *b))?,
                        ("coalesce" | "greatest" | "least", _) => no_common(&name.to_ascii_uppercase(), &types, |_| "")?,
                        (_, [ty]) if distinct => refused(wire_types::not_told_apart(*ty))?,
                        ("any" | "all" | "some", [_]) => prim.array = single(&arguments[0]).cloned().map(Box::new),
                        _ => refused(wire_types::no_such_call(&name, &types))?,
                    }
                }
                let nothing = || self.void_of(&name, types.len());
                let of_a_cast = || self.enum_of_a_cast(&name, &arguments);
                // `mode()` and `percentile_disc(f)` over an enum, as
                // `sql_scan::within_group` writes them: what is sorted first.
                let of_a_sort = || {
                    let key = types.first().copied().flatten().filter(|ty| wire_types::is_enum(*ty));
                    let key = key.filter(|_| self.noted.is_some() && order < c)?;
                    match (name.as_str(), self.commas(from, order).get(1)) {
                        ("mode", None) => Some(key),
                        ("percentile_disc", Some((f, _))) => {
                            let several = self.is(*f, "array") || (self.toks[*f] == Tok::Other && self.text(*f).starts_with('\''));
                            Some(if several { key | ARRAY } else { key })
                        }
                        _ => None,
                    }
                };
                prim.ty = wire_types::of_call(&name, &types).or_else(nothing).or_else(of_a_cast).or_else(of_a_sort);
            }
            _ if self.domains => prim.ty = self.domain_of_call(&name, &arguments),
            "max" | "min" | "greatest" | "least" => {
                let folds = ty.is_some_and(|ty| arguments.iter().all(|a| single(a).is_some_and(|p| comparable(p, ty))));
                if let Some(ty) = ty.filter(|_| folds) {
                    for argument in &mut arguments {
                        if let [Item::Prim(p)] = argument.as_mut_slice() {
                            self.by_position(p, ty)?;
                        }
                    }
                    prim.ty = Some(ty);
                    prim.fold = true;
                }
            }
            "coalesce" | "nullif" => {
                prim.ty = ty;
                for p in arguments.iter().filter_map(|a| single(a)) {
                    if let Some(ty) = ty {
                        self.is_label(p, ty)?;
                    }
                }
            }
            "first_value" | "last_value" | "nth_value" | "lag" | "lead" | "any_value" => prim.ty = ty,
            // A parameter of a function whose body was put in.
            "__rdb_domain_value" => prim.ty = self.domain_of_call(&name, &arguments),
            "array_agg" | "json_agg" | "jsonb_agg" if gathers => {
                if let (Some(ty), Some([Item::Prim(p)])) = (ty, arguments.first_mut().map(|a| a.as_mut_slice())) {
                    self.by_position(p, ty)?;
                    if name == "array_agg" {
                        prim.ty = Some(ty | ARRAY);
                        prim.fold = true;
                    }
                }
            }
            "array_agg" => prim.ty = ty.map(|ty| ty | ARRAY),
            // Its rows are sorted outside the query that makes them.
            "unnest" => {
                prim.ty = ty.map(element_of);
                prim.window = ty.is_some();
            }
            "array_append" | "array_prepend" | "array_cat" | "array_remove" | "array_replace" | "trim_array" | "array_reverse" => {
                prim.ty = ty.map(|ty| ty | ARRAY);
            }
            "array_sort" => {
                if let (Some(ty), Some([Item::Prim(p)])) = (ty.filter(|ty| is_array(*ty)), arguments.first_mut().map(|a| a.as_mut_slice())) {
                    self.by_position(p, ty)?;
                    prim.ty = Some(ty);
                    prim.fold = true;
                }
            }
            "any" | "all" | "some" => {
                if let [argument] = arguments.as_slice() {
                    prim.array = single(argument).cloned().map(Box::new);
                }
            }
            "row" => prim.row = arguments.iter().flat_map(|a| values_of(a)).collect(),
            _ => {}
        }
        let array_argument = from < c && (self.is(from, "array") || (self.toks[from] == Tok::Other && self.text(from).starts_with('\'')));
        for argument in arguments {
            self.finish(argument);
        }
        let mut i = c + 1;
        while i < hi {
            if self.is(i, "within") && self.is(i + 1, "group") && self.punct(i + 2, '(') {
                let (a, b) = (i + 3, self.close[i + 2]);
                let one = name == "mode" || (name == "percentile_disc" && !array_argument);
                let picks = !self.domains && one;
                if self.noted.is_some() && self.is(a, "order") {
                    let key = match self.value_type(a + 2, self.sort_tail(a + 2, b), scope) {
                        Ok(key) => key.filter(|ty| wire_types::is_enum(*ty)),
                        Err(Stop::Unread) => None,
                        Err(stop) => return Err(stop),
                    };
                    match name.as_str() {
                        _ if one => prim.ty = key.or(prim.ty),
                        "percentile_disc" => prim.ty = key.map(|ty| ty | ARRAY).or(prim.ty),
                        _ => {}
                    }
                } else if picks && self.is(a, "order") {
                    if let [Some(ty)] = self.sort_items(a + 2, b, scope)?.as_slice() {
                        prim.ty = Some(*ty);
                        prim.fold = true;
                    }
                }
                i = b + 1;
            } else if self.is(i, "filter") && self.punct(i + 1, '(') {
                self.expressions(i + 2, self.close[i + 1], scope)?;
                i = self.close[i + 1] + 1;
            } else if self.is(i, "over") {
                prim.window = true;
                if self.punct(i + 1, '(') {
                    self.window(i + 2, self.close[i + 1], scope)?;
                }
                i = self.after(i + 1);
            } else {
                break;
            }
            prim.span.end = self.spans[i.min(hi) - 1].end;
        }
        if gathers
            && name != "array_agg"
            && let Some(ty) = ty
        {
            // The array's labels as a document, which is what the call gives.
            let end = if name == "json_agg" { "))::json" } else { "))" };
            self.edits.push(Edit::Replace(self.spans[start].start..self.spans[open].start, "array_agg".to_string()));
            self.edits.push(Edit::Before(prim.span.start, format!("to_jsonb({}", self.labels_of(ty | ARRAY))));
            self.edits.push(Edit::After(prim.span.end, end.to_string()));
            prim.renamed = true;
        }
        Ok((prim, i.min(hi)))
    }

    /// The enum type of the cast that `domains` wrote as a call of `name`, for
    /// the functions told by the types they are given.
    fn enum_of_a_cast(&self, name: &str, arguments: &[Vec<Item>]) -> Option<usize> {
        if name != "__rdb_domain_value" || self.noted.is_none() {
            return None;
        }
        let Kind::Literal(told) = &single(arguments.get(1)?)?.kind else { return None };
        let own = match told.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => told.clone(),
        };
        (self.table)(&format!("{}{own}", wire_types::A_TYPE))?.first()?.1
    }

    /// The domain a call of `name` answers, which PostgreSQL gives up for the
    /// base type as soon as one value is of another type.
    fn domain_of_call(&self, name: &str, arguments: &[Vec<Item>]) -> Option<usize> {
        let types = |arguments: &[Vec<Item>]| one_type(arguments.iter().map(|a| single(a).and_then(|p| p.ty)));
        match name {
            "coalesce" | "greatest" | "least" => types(arguments),
            "first_value" | "last_value" | "nth_value" | "any_value" => types(arguments.get(..1)?),
            "lag" | "lead" if arguments.len() < 3 => types(arguments.get(..1)?),
            "array_agg" => types(arguments).map(|ty| ty | ARRAY),
            // The cast, as `domains` writes it.
            "__rdb_domain_value" => {
                let Kind::Literal(name) = &single(arguments.get(1)?)?.kind else { return None };
                self.defs.iter().position(|d| told_name(&d.name) == *name || display_name(&d.name) == *name)
            }
            _ => None,
        }
    }

    /// Writes the comparisons among `items` that order enum values.
    fn compare(&mut self, items: &mut [Item]) -> Read<()> {
        if self.checks {
            return self.check_operators(items);
        }
        if self.regs {
            return self.reg_operators(items);
        }
        if self.domains {
            return Ok(());
        }
        for k in 0..items.len() {
            self.equated(items, k)?;
            let operands: Vec<usize> = match &items[k] {
                Item::Op(op) if matches!(op.as_str(), "<" | "<=" | ">" | ">=") && k > 0 => vec![k - 1, k + 1],
                Item::Word(w) if w == "between" && k > 0 => {
                    let left = if matches!(&items[k - 1], Item::Word(n) if n == "not") { k.wrapping_sub(2) } else { k - 1 };
                    let sided = matches!(items.get(k + 1), Some(Item::Word(s)) if s == "symmetric" || s == "asymmetric");
                    let low = k + 1 + usize::from(sided);
                    if !matches!(items.get(low + 1), Some(Item::Word(and)) if and == "and") {
                        continue;
                    }
                    vec![left, low, low + 2]
                }
                _ => continue,
            };
            let mut prims = Vec::new();
            for at in &operands {
                match items.get(*at) {
                    Some(Item::Prim(p)) => prims.push(p.clone()),
                    _ => break,
                }
            }
            // An operand of another operator is no enum's.
            let (first, last) = (operands[0], operands[operands.len() - 1]);
            let bound = |item: Option<&Item>| matches!(item, Some(Item::Op(_) | Item::Prim(_)));
            if prims.len() != operands.len() || (first > 0 && bound(items.get(first - 1))) || bound(items.get(last + 1)) {
                continue;
            }
            if prims.iter().any(|p| !p.row.is_empty()) {
                self.compare_rows(&prims)?;
                continue;
            }
            if let [left, Prim { array: Some(array), .. }] = prims.as_slice() {
                let ty = left.ty.or_else(|| array.elements.iter().find_map(|p| p.ty)).or(array.ty).map(element_of);
                if let Some(ty) = ty.filter(|ty| comparable(left, *ty))
                    && self.array_positions(array, ty)?
                    && let Item::Prim(p) = &mut items[first]
                {
                    self.by_position(p, ty)?;
                }
                continue;
            }
            let Some(ty) = prims.iter().find_map(|p| p.ty) else { continue };
            if let [left, Prim { quantified: Some(output), .. }] = prims.as_slice() {
                // `e >= ALL (SELECT e …)`: the query gives positions too.
                if let Source::Expr(a, b) = output.source
                    && output.ty == Some(ty)
                    && !output.fold
                    && left.ty == Some(ty)
                {
                    let span = self.bytes(a, b);
                    self.edits.push(Edit::Before(span.start, self.position_of(ty)));
                    self.edits.push(Edit::After(span.end, placed_end(ty).to_string()));
                    if let Item::Prim(p) = &mut items[first] {
                        self.by_position(p, ty)?;
                    }
                }
                continue;
            }
            if !prims.iter().all(|p| comparable(p, ty)) {
                continue;
            }
            // An array is compared with one bound at a time.
            let bounds = match prims.as_slice() {
                [value, low, high] if is_array(ty) => match self.two_bounds(value, low, high, ty) {
                    Some(edits) => edits,
                    None => continue,
                },
                _ => Vec::new(),
            };
            for at in operands {
                if let Item::Prim(p) = &mut items[at] {
                    self.by_position(p, ty)?;
                }
            }
            // Around the values as they are written now.
            self.edits.extend(bounds);
        }
        Ok(())
    }

    /// Refuses the comparisons among `items` that PostgreSQL has no operator
    /// for ([`refusal_of`]).
    fn check_operators(&self, items: &[Item]) -> Read<()> {
        let prim = |at: usize| match items.get(at) {
            Some(Item::Prim(p)) => Some(p),
            _ => None,
        };
        let word = |at: usize, w: &str| matches!(items.get(at), Some(Item::Word(word)) if word == w);
        // In a `SET` list, where a `=` after a column assigns.
        let mut assigns = false;
        for k in 1..items.len() {
            assigns = match &items[k - 1] {
                Item::Word(w) if w == "set" => true,
                Item::Word(w) if matches!(w.as_str(), "where" | "from" | "when" | "returning") => false,
                _ => assigns,
            };
            // The operands: the left one, and each it is compared with.
            let mut upper: Option<(&str, &Prim)> = None;
            let (left, op, right): (usize, &str, Vec<&Prim>) = match &items[k] {
                Item::Op(op) if matches!(op.as_str(), "||" | "@>" | "<@" | "&&") => {
                    // Read from the left, before a comparison and behind `+`.
                    let comes_first = |at: usize| matches!(items.get(at), Some(Item::Op(op)) if !is_comparison(op));
                    let read_later = matches!(items.get(k + 2), Some(Item::Op(op)) if matches!(op.as_str(), "+" | "-" | "*" | "/" | "%" | "^"));
                    if let (Some(a), Some(b)) = (prim(k - 1), prim(k + 1))
                        && !(k > 1 && (comes_first(k - 2) || matches!(items[k - 2], Item::Prim(_))))
                        && !read_later
                    {
                        refused(wire_types::no_operator(a.ty, op, b.ty))?;
                    }
                    continue;
                }
                Item::Op(op) if matches!(op.as_str(), "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") => {
                    let target = k == 1 || word(k - 2, "set") || matches!(items[k - 2], Item::Comma);
                    if assigns && op == "=" && target {
                        let alone = matches!(items.get(k + 2), None | Some(Item::Comma))
                            || matches!(items.get(k + 2), Some(Item::Word(w)) if matches!(w.as_str(), "where" | "from" | "when" | "returning"));
                        if let (Some(column), Some(value), true) = (prim(k - 1), prim(k + 1), alone)
                            && let Some(name) = column.name.as_deref().filter(|_| !self.sql[column.span.clone()].ends_with(']'))
                        {
                            no_assignment(name, column.ty, value.ty)?;
                        }
                        continue;
                    }
                    let Some(right) = prim(k + 1) else { continue };
                    (k - 1, if op == "!=" { "<>" } else { op.as_str() }, vec![right])
                }
                Item::Word(w) if w == "in" => {
                    let negated = word(k - 1, "not");
                    let Some(list) = prim(k + 1) else { continue };
                    let values = if list.row.is_empty() { vec![list] } else { list.row.iter().collect() };
                    (k.wrapping_sub(1 + usize::from(negated)), if negated { "<>" } else { "=" }, values)
                }
                Item::Word(w) if w == "between" => {
                    let negated = word(k - 1, "not");
                    let sided = word(k + 1, "symmetric") || word(k + 1, "asymmetric");
                    let low = k + 1 + usize::from(sided);
                    let (Some(from), Some(to), true) = (prim(low), prim(low + 2), word(low + 1, "and")) else { continue };
                    upper = Some((if negated { ">" } else { "<=" }, to));
                    (k.wrapping_sub(1 + usize::from(negated)), if negated { "<" } else { ">=" }, vec![from])
                }
                Item::Word(w) if matches!(w.as_str(), "like" | "ilike") && wire_types::is_collated() => {
                    let negated = word(k - 1, "not");
                    let Some(pattern) = prim(k + 1) else { continue };
                    let op = match (negated, w == "like") {
                        (false, true) => "~~",
                        (false, false) => "~~*",
                        (true, true) => "!~~",
                        (true, false) => "!~~*",
                    };
                    (k.wrapping_sub(1 + usize::from(negated)), op, vec![pattern])
                }
                Item::Word(w) if w == "from" && k > 2 && word(k - 1, "distinct") => {
                    let is = if word(k - 2, "not") { k - 3 } else { k - 2 };
                    let (Some(right), true) = (prim(k + 1), word(is, "is")) else { continue };
                    (is.wrapping_sub(1), "=", vec![right])
                }
                _ => continue,
            };
            let Some(first) = prim(left) else { continue };
            // An operand of another operator is not compared itself.
            let bound = |at: usize| matches!(items.get(at), Some(Item::Op(_) | Item::Prim(_)));
            // `x IN (1) = true`, `b = x BETWEEN 1 AND 3`: what is compared
            // is the test, whose word binds closer.
            if let Item::Op(_) = &items[k] {
                let (before, after) = (tests_before(items, k), tests_after(items, k));
                if before || after {
                    let truth = Some(wire_types::TRUTH);
                    let alone_before = before || left == 0 || !bound(left - 1);
                    if alone_before && (after || !bound(k + 2)) {
                        let first = if before { truth } else { first.ty };
                        let second = if after { truth } else { right[0].ty };
                        refused(wire_types::no_operator(first, op, second))?;
                    }
                    continue;
                }
            }
            let any_word = |at: usize, of: &[&str]| matches!(items.get(at), Some(Item::Word(word)) if of.contains(&word.as_str()));
            const BEFORE: &[&str] = &["in", "between", "symmetric", "asymmetric", "like", "ilike", "to", "escape", "collate"];
            const AFTER: &[&str] = &["in", "between", "like", "ilike", "similar", "not", "collate"];
            let ends_a_range = left > 0 && word(left - 1, "and") && {
                let low = (0..left - 1).rev().find(|&at| !bound(at));
                low.is_some_and(|at| any_word(at, &["between", "symmetric", "asymmetric"]))
            };
            if (left > 0 && any_word(left - 1, BEFORE)) || ends_a_range || any_word(k + 2, AFTER) {
                continue;
            }
            if (left > 0 && bound(left - 1)) || bound(k + 2) {
                continue;
            }
            for (op, second) in right.into_iter().map(|second| (op, second)).chain(upper) {
                refused(wire_types::no_operator(first.ty, op, second.ty))?;
                no_pair(first, op, second)?;
                no_element(first, op, second)?;
                no_boolean(first, second)?;
                no_boolean(second, first)?;
            }
        }
        Ok(())
    }

    /// Whether the value in `span` may be written twice: a column, or what
    /// the functions of arrays make of columns and constants. One that a
    /// function of the client's or a query gives may be another the second
    /// time; one this pass has written into would lose that.
    fn repeats(&self, span: &Range<usize>) -> bool {
        const PURE: &[&str] = &[
            "array", "array_append", "array_prepend", "array_cat", "array_remove", "array_replace", "array_reverse", "trim_array",
            "coalesce", "nullif",
        ];
        let from = self.spans.partition_point(|s| s.start < span.start);
        let to = self.spans.partition_point(|s| s.start < span.end);
        let called = |i: usize| self.punct(i + 1, '(') && !self.word(i).is_some_and(|w| PURE.contains(&w.as_str()));
        !(from..to).any(|i| self.is(i, "select") || (matches!(self.toks[i], Tok::Word { .. }) && called(i)))
            && !self.edits.iter().any(|edit| match edit {
                Edit::Before(at, _) | Edit::After(at, _) => span.start < *at && *at < span.end,
                Edit::Replace(range, _) => range.start < span.end && span.start < range.end,
            })
    }

    /// `value BETWEEN low AND high` as its two comparisons, for a `value`
    /// that [`repeats`](Self::repeats); `None` for any other.
    fn two_bounds(&self, value: &Prim, low: &Prim, high: &Prim, ty: usize) -> Option<Vec<Edit>> {
        let text = &self.sql[value.span.clone()];
        let between = self.sql[value.span.end..low.span.start].to_ascii_lowercase();
        let negated = match between.split_ascii_whitespace().collect::<Vec<_>>().as_slice() {
            ["between"] => false,
            ["not", "between"] => true,
            _ => return None,
        };
        if !self.repeats(&value.span) || low.kind == Kind::Null || high.kind == Kind::Null {
            return None;
        }
        let again = self.placed(ty, text);
        Some(vec![
            Edit::Before(value.span.start, if negated { "NOT (" } else { "(" }.to_string()),
            Edit::Replace(value.span.end..low.span.start, " >= ".to_string()),
            Edit::Replace(low.span.end..high.span.start, format!(" AND {again} <= ")),
            Edit::After(high.span.end, ")".to_string()),
        ])
    }

    /// The constants the item `k` compares for being the same as an enum
    /// value, each one of its labels.
    fn equated(&self, items: &[Item], k: usize) -> Read<()> {
        let prim = |at: usize| match items.get(at) {
            Some(Item::Prim(p)) => Some(p),
            _ => None,
        };
        let word = |at: usize, w: &str| matches!(items.get(at), Some(Item::Word(word)) if word == w);
        let (left, right) = match &items[k] {
            Item::Op(op) if matches!(op.as_str(), "=" | "<>" | "!=" | "@>" | "<@" | "&&") && k > 0 => (k - 1, k + 1),
            Item::Word(w) if w == "in" && k > 0 => (if word(k - 1, "not") { k.wrapping_sub(2) } else { k - 1 }, k + 1),
            Item::Word(w) if w == "from" && k > 2 && word(k - 1, "distinct") => {
                let is = if word(k - 2, "not") { k - 3 } else { k - 2 };
                if !word(is, "is") {
                    return Ok(());
                }
                (is.wrapping_sub(1), k + 1)
            }
            _ => return Ok(()),
        };
        let (Some(a), Some(b)) = (prim(left), prim(right)) else { return Ok(()) };
        // An operand of another operator is no enum's.
        let bound = |at: usize| matches!(items.get(at), Some(Item::Op(_) | Item::Prim(_)));
        if (left > 0 && bound(left - 1)) || bound(right + 1) {
            return Ok(());
        }
        let listed = matches!(&items[k], Item::Word(w) if w == "in");
        if let Some(array) = &b.array {
            return match (a.ty, array.ty) {
                (Some(ty), _) => self.is_label(array, ty | ARRAY),
                (None, Some(ty)) => self.is_label(a, element_of(ty)),
                _ => Ok(()),
            };
        }
        if listed && !b.row.is_empty() && !a.row.is_empty() {
            for row in b.row.iter().filter(|r| r.row.len() == a.row.len()) {
                for (x, y) in a.row.iter().zip(&row.row) {
                    if let Some(ty) = x.ty.or(y.ty) {
                        self.is_label(x, ty)?;
                        self.is_label(y, ty)?;
                    }
                }
            }
            return Ok(());
        }
        if listed && !b.row.is_empty() {
            let Some(ty) = a.ty.or_else(|| b.row.iter().find_map(|p| p.ty)) else { return Ok(()) };
            return [a].into_iter().chain(&b.row).try_for_each(|p| self.is_label(p, ty));
        }
        if !a.row.is_empty() && a.row.len() == b.row.len() {
            for (x, y) in a.row.iter().zip(&b.row) {
                if let Some(ty) = x.ty.or(y.ty) {
                    self.is_label(x, ty)?;
                    self.is_label(y, ty)?;
                }
            }
            return Ok(());
        }
        match a.ty.or(b.ty) {
            Some(ty) => self.is_label(a, ty).and_then(|()| self.is_label(b, ty)),
            None => Ok(()),
        }
    }

    /// Refuses `prim`, a constant beside a value of the type `ty`, when it is
    /// no label of it, or an array with an element that is none.
    fn is_label(&self, prim: &Prim, ty: usize) -> Read<()> {
        if prim.foreign || self.domains {
            return Ok(());
        }
        let def = &self.defs[element_of(ty)];
        let known = |value: &str| -> Read<()> {
            if def.labels.iter().any(|l| l == value) {
                return Ok(());
            }
            Err(Stop::Refused(no_label(def, value)))
        };
        if is_array(ty) && !prim.elements.is_empty() {
            return prim.elements.iter().try_for_each(|e| self.is_label(e, element_of(ty)));
        }
        let Kind::Literal(text) = &prim.kind else { return Ok(()) };
        if !is_array(ty) {
            return known(text);
        }
        match flat_elements(text) {
            Some(elements) => elements.iter().flatten().try_for_each(|e| known(e)),
            None => Ok(()),
        }
    }

    /// The values of the compared `rows` that are enums, by position: the
    /// first two that differ decide, whichever they are.
    fn compare_rows(&mut self, rows: &[Prim]) -> Read<()> {
        let width = rows[0].row.len();
        if rows.iter().any(|r| r.row.len() != width) {
            return Ok(());
        }
        for at in 0..width {
            let Some(ty) = rows.iter().find_map(|r| r.row[at].ty) else { continue };
            if rows.iter().all(|r| comparable(&r.row[at], ty)) {
                for row in rows {
                    self.by_position(&mut row.row[at].clone(), ty)?;
                }
            }
        }
        Ok(())
    }

    /// Writes the elements of `array` as their labels' positions in the type
    /// `ty`; whether it could.
    fn array_positions(&mut self, array: &Prim, ty: usize) -> Read<bool> {
        if !array.elements.is_empty() {
            // One of arrays (`ARRAY[ARRAY['ok']]`) has its elements' places
            // worked out as any array's are.
            let flat = !array.elements.iter().any(|e| e.ty.is_some_and(is_array) || !e.elements.is_empty());
            // One of columns that are no enum's is of the enum by its cast.
            let cast = flat && !array.elements.iter().all(|e| comparable(e, ty));
            if cast && array.ty != Some(ty | ARRAY) {
                return Ok(false);
            }
            // One of columns and constants, its own text as it is written.
            if !flat || cast || array.elements_end == 0 {
                self.edits.push(Edit::Before(array.span.start, self.position_of(ty | ARRAY)));
                self.edits.push(Edit::After(array.span.end, placed_end(ty | ARRAY).to_string()));
                return Ok(true);
            }
            for element in &array.elements {
                self.by_position(&mut element.clone(), ty)?;
            }
            if array.elements_end < array.span.end {
                // Its cast to the type's array.
                self.edits.push(Edit::Replace(array.elements_end..array.span.end, String::new()));
            }
            return Ok(true);
        }
        let def = &self.defs[ty];
        if let Kind::Literal(text) = &array.kind
            && let Some(elements) = flat_elements(text)
        {
            let mut positions = Vec::with_capacity(elements.len());
            for element in elements {
                positions.push(match element {
                    None => "NULL".to_string(),
                    Some(value) => match def.labels.iter().position(|l| *l == value) {
                        Some(at) => (at + 1).to_string(),
                        None => return Err(Stop::Refused(no_label(def, &value))),
                    },
                });
            }
            let written = if positions.is_empty() { "'{}'".to_string() } else { format!("ARRAY[{}]", positions.join(", ")) };
            self.edits.push(Edit::Replace(array.span.clone(), written));
            return Ok(true);
        }
        if array.kind == Kind::Null {
            return Ok(false);
        }
        self.edits.push(Edit::Before(array.span.start, self.position_of(ty | ARRAY)));
        self.edits.push(Edit::After(array.span.end, placed_end(ty | ARRAY).to_string()));
        Ok(true)
    }

    /// `array_position(ARRAY[…]::text[], `, or for an array the call that
    /// places its elements, to be closed after the value by [`placed_end`].
    fn position_of(&self, ty: usize) -> String {
        let def = &self.defs[element_of(ty)];
        if is_array(ty) {
            return format!("__rdb_labels_at({}, ARRAY[{}]::text[], (", crate::auth::quote(&told_name(&def.name)), def.label_list());
        }
        format!("array_position(ARRAY[{}]::text[], ", def.label_list())
    }

    /// The position of the value `text` gives.
    fn placed(&self, ty: usize, text: &str) -> String {
        format!("{}{text}{}", self.position_of(ty), placed_end(ty))
    }

    /// The labels at the positions that follow, to be closed by
    /// [`labels_end`].
    fn labels_of(&self, ty: usize) -> String {
        let labels = self.defs[element_of(ty)].label_list();
        if is_array(ty) { format!("__rdb_labels_of(ARRAY[{labels}]::text[], ") } else { format!("(ARRAY[{labels}]::text[])[") }
    }

    /// Writes `prim` as its label's position in the type `ty`.
    fn by_position(&mut self, prim: &mut Prim, ty: usize) -> Read<()> {
        if prim.done || self.domains {
            return Ok(());
        }
        prim.done = true;
        if is_array(ty) && !prim.fold && prim.kind != Kind::Null {
            self.array_positions(prim, element_of(ty))?;
            return Ok(());
        }
        let def = &self.defs[element_of(ty)];
        match &prim.kind {
            Kind::Literal(value) => {
                let Some(at) = def.labels.iter().position(|l| l == value) else {
                    return Err(Stop::Refused(no_label(def, value)));
                };
                self.edits.push(Edit::Replace(prim.span.clone(), (at + 1).to_string()));
            }
            Kind::Null => self.edits.push(Edit::Replace(prim.span.clone(), "NULL".to_string())),
            _ if prim.fold => {}
            _ => {
                self.edits.push(Edit::Before(prim.span.start, self.position_of(ty)));
                self.edits.push(Edit::After(prim.span.end, placed_end(ty).to_string()));
            }
        }
        Ok(())
    }

    /// Writes a folded `prim` as its label again; any other already is.
    fn as_label(&mut self, prim: &mut Prim) {
        if prim.done {
            return;
        }
        prim.done = true;
        if let (true, Some(ty)) = (prim.fold, prim.ty) {
            self.edits.push(Edit::Before(prim.span.start, self.labels_of(ty)));
            self.edits.push(Edit::After(prim.span.end, labels_end(ty).to_string()));
        }
    }

    fn finish(&mut self, items: Vec<Item>) {
        for item in items {
            if let Item::Prim(mut prim) = item {
                self.as_label(&mut prim);
            }
        }
    }
}

/// What closes [`Pass::position_of`].
fn placed_end(ty: usize) -> &'static str {
    if is_array(ty) { ")::text[])" } else { ")" }
}

/// What closes [`Pass::labels_of`].
fn labels_end(ty: usize) -> &'static str {
    if is_array(ty) { ")" } else { "]" }
}

fn refused(message: Option<String>) -> Read<()> {
    match message {
        Some(message) => Err(Stop::Refused(refusal("42883", message))),
        None => Ok(()),
    }
}

/// [`wire_types::no_assignment`] of a statement that is read.
fn no_assignment(column: &str, to: Option<usize>, from: Option<usize>) -> Read<()> {
    wire_types::no_assignment(column, to, from).map_or(Ok(()), |refusal| Err(Stop::Refused(refusal)))
}

/// [`wire_types::no_common`] of one.
fn no_common(what: &str, types: &[Option<usize>], place: impl Fn(usize) -> &'static str) -> Read<()> {
    wire_types::no_common(what, types, place).map_or(Ok(()), |refusal| Err(Stop::Refused(refusal)))
}

/// Refuses the values of two rows, and one beside `any(…)` of an array, that
/// PostgreSQL has no operator for.
fn no_pair(a: &Prim, op: &str, b: &Prim) -> Read<()> {
    if let Some(array) = &b.array {
        let ty = array.ty.filter(|ty| is_array(*ty)).map(element_of);
        return if a.ty.is_some_and(is_array) { Ok(()) } else { refused(wire_types::no_label_beside(a.ty, op, ty)) };
    }
    let row = match b.row.as_slice() {
        // The one a query gives.
        [only] if !only.row.is_empty() && a.row.len() > 1 => only.row.as_slice(),
        row => row,
    };
    if a.row.len() < 2 || a.row.len() != row.len() {
        return Ok(());
    }
    a.row.iter().zip(row).try_for_each(|(a, b)| refused(wire_types::no_operator(a.ty, op, b.ty)))
}

/// Refuses an array beside `any(…)` or `all(…)` of an array: what it is
/// compared with is an element, and no array has arrays for elements.
fn no_element(value: &Prim, op: &str, among: &Prim) -> Read<()> {
    let (Some(ty), Some(array)) = (value.ty.filter(|ty| is_array(*ty)), &among.array) else { return Ok(()) };
    match array.ty {
        Some(of) if is_array(of) => refused(wire_types::not_of_type(ty, op, element_of(of))),
        ty_of if ty_of == Some(wire_types::UNKNOWN) || (ty_of.is_none() && array.kind == Kind::Param) => match wire_types::shown(ty) {
            Some(name) => Err(Stop::Refused(refusal("42704", format!("could not find array type for data type {name}")))),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Refuses a constant beside a boolean that spells none: a condition's value
/// is compared as text, which it would only differ from.
fn no_boolean(boolean: &Prim, constant: &Prim) -> Read<()> {
    match &constant.kind {
        Kind::Literal(text)
            if boolean.ty == Some(wire_types::TRUTH)
                && constant.ty == Some(wire_types::UNKNOWN)
                && crate::core::value_codec::parse_bool(text).is_none() =>
        {
            Err(Stop::Refused(refusal("22P02", format!("invalid input syntax for type boolean: \"{text}\""))))
        }
        _ => Ok(()),
    }
}

fn no_label(def: &EnumType, value: &str) -> Refusal {
    refusal("22P02", format!("invalid input value for enum {}: \"{value}\"", told_name(&def.name)))
}

/// Whether an array literal holds arrays (`{{ok},{sad}}`).
fn nested(text: &str) -> bool {
    text.trim_start().strip_prefix('{').is_some_and(|inner| inner.trim_start().starts_with('{'))
}

/// The elements of an array literal of one dimension.
fn flat_elements(text: &str) -> Option<Vec<Option<String>>> {
    if nested(text) { None } else { crate::core::tokenizer::predicate_rewrite::text_array_elements(text) }
}

/// The type of `ARRAY[…]` over `elements`: an array of the enum they are of,
/// when each that is no constant is.
fn array_type(elements: &[Prim]) -> Option<usize> {
    let ty = elements.iter().find_map(|e| e.ty)?;
    elements.iter().all(|e| comparable(e, ty)).then_some(ty | ARRAY)
}

/// The type that `types` all are.
fn one_type(mut types: impl Iterator<Item = Option<usize>>) -> Option<usize> {
    let first = types.next()??;
    types.all(|ty| ty == Some(first)).then_some(first)
}

fn is_comparison(op: &str) -> bool {
    matches!(op, "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=")
}

/// Whether the left operand of the comparison at `k` is a test: `x IN (1) =`,
/// `x BETWEEN 1 AND 2 =`, `x IS NULL =`.
fn tests_before(items: &[Item], k: usize) -> bool {
    // The word before what stands at `at`, past the operand that ends there.
    let word_before = |mut at: usize| -> Option<(usize, &str)> {
        while at > 0 {
            at -= 1;
            match &items[at] {
                Item::Word(w) => return Some((at, w.as_str())),
                Item::Op(op) if is_comparison(op) => return None,
                Item::Comma => return None,
                _ => {}
            }
        }
        None
    };
    let Some((at, word)) = word_before(k) else { return false };
    match word {
        "in" | "like" | "ilike" | "to" | "escape" | "is" => true,
        "not" => at > 0 && matches!(&items[at - 1], Item::Word(w) if w == "is"),
        "and" => word_before(at).is_some_and(|(_, w)| matches!(w, "between" | "symmetric" | "asymmetric")),
        _ => false,
    }
}

/// Whether its right operand is one: `= x NOT IN (1)`.
fn tests_after(items: &[Item], k: usize) -> bool {
    let next = items[k + 1..].iter().find(|item| match item {
        Item::Prim(_) => false,
        Item::Op(op) => is_comparison(op),
        _ => true,
    });
    matches!(next, Some(Item::Word(w)) if matches!(w.as_str(), "in" | "between" | "like" | "ilike" | "similar" | "not"))
}

/// Whether `items` are one condition, whose value is a boolean.
fn is_condition(items: &[Item]) -> bool {
    let mut tests = false;
    for item in items {
        match item {
            Item::Comma => return false,
            Item::Op(op) => tests |= is_comparison(op),
            Item::Prim(_) => {}
            Item::Word(w) => match w.as_str() {
                "and" | "or" | "not" | "in" | "is" | "isnull" | "notnull" | "between" | "like" | "ilike" | "similar" => tests = true,
                "symmetric" | "asymmetric" | "to" | "escape" | "distinct" | "from" | "collate" => {}
                _ => return false,
            },
        }
    }
    tests
}

fn single(items: &[Item]) -> Option<&Prim> {
    match items {
        [Item::Prim(p)] => Some(p),
        _ => None,
    }
}

/// The values `items` list, one between each two commas; one that is more than
/// an operand is of no type. Each as it is once `items` is finished with: a
/// folded one is a label again.
fn values_of(items: &[Item]) -> Vec<Prim> {
    items
        .split(|item| matches!(item, Item::Comma))
        .map(|value| match value {
            [Item::Prim(p)] => Prim { fold: false, done: false, ..p.clone() },
            _ => Prim::other(0..0),
        })
        .collect()
}

/// What a value is after a cast to `ty`: a label stays one whatever type it
/// is given (an enum is compared with no other), a parameter only an enum's.
fn cast_kind(kind: &Kind, ty: Option<usize>) -> Kind {
    match kind {
        Kind::Literal(_) | Kind::Null => kind.clone(),
        Kind::Param if ty.is_some() => Kind::Param,
        _ => Kind::Other,
    }
}

/// Whether `prim` can stand beside a value of the enum `ty`, or of an array
/// of it: `ARRAY['ok', 'sad']` can, which is of no type yet.
fn comparable(prim: &Prim, ty: usize) -> bool {
    match prim.ty {
        Some(own) => own == ty,
        None if is_array(ty) && !prim.elements.is_empty() => {
            !prim.foreign && prim.elements.iter().all(|e| comparable(e, element_of(ty)) || comparable(e, ty))
        }
        None => prim.quantified.is_none() && prim.kind != Kind::Other,
    }
}

/// The enum of the column `[qualifier.]name`, from the innermost query that
/// has it. `None` when it has no enum type or that is not certain.
fn resolve(scope: &Scope<'_>, qualifier: Option<&str>, name: &str) -> Option<usize> {
    let mut at = Some(scope);
    while let Some(here) = at {
        if let Some(qualifier) = qualifier {
            if let Some(rel) = here.rels.iter().find(|r| r.name.as_deref() == Some(qualifier)) {
                return rel.columns.as_ref()?.iter().find(|(c, _)| c == name)?.1;
            }
        } else {
            let mut held = here.rels.iter().filter_map(|r| r.columns.as_ref()?.iter().find(|(c, _)| c == name));
            if let Some((_, ty)) = held.next() {
                // Two of them: a USING column, one value of one type.
                return held.all(|(_, other)| other == ty).then_some(*ty)?;
            }
            if here.rels.iter().any(|r| r.columns.is_none()) {
                return None;
            }
        }
        at = here.outer;
    }
    None
}

/// The table or view whose whole row `name` is, no column having the name.
fn row_of<'s>(scope: &'s Scope<'_>, name: &str) -> Option<&'s str> {
    let mut at = Some(scope);
    while let Some(here) = at {
        if here.rels.iter().any(|r| r.columns.as_ref().is_some_and(|columns| columns.iter().any(|(c, _)| c == name))) {
            return None;
        }
        if let Some(rel) = here.rels.iter().find(|r| r.name.as_deref() == Some(name)) {
            return rel.table.as_deref();
        }
        if here.rels.iter().any(|r| r.columns.is_none()) {
            return None;
        }
        at = here.outer;
    }
    None
}

/// `columns` under the names a column list gives them.
fn rename(columns: Option<Columns>, names: &[String]) -> Option<Columns> {
    let mut columns = columns?;
    for (column, name) in columns.iter_mut().zip(names) {
        column.0.clone_from(name);
    }
    Some(columns)
}

/// What `*` over `rels` gives.
fn outputs_of(rels: &[Rel]) -> Outputs {
    let mut outputs = Outputs::default();
    for rel in rels {
        let Some(columns) = &rel.columns else {
            outputs.partial = true;
            continue;
        };
        for (name, ty) in columns {
            let source = match &rel.name {
                Some(rel) => Source::Column(format!("{}.{}", quote_ident(rel), quote_ident(name))),
                None => Source::Column(quote_ident(name)),
            };
            outputs.list.push(Output { name: Some(name.clone()), ty: *ty, source, window: false, fold: false, cast: None, aliased: false });
        }
    }
    outputs
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "ARRAY['sad', 'ok', 'happy']::text[]";

    fn table(name: &str) -> Option<Columns> {
        let column = |n: &str, t: Option<usize>| (n.to_string(), t);
        match name {
            "t" => Some(vec![column("id", None), column("g", None), column("m", Some(0)), column("note", None), column("ms", Some(ARRAY))]),
            "c" => Some(vec![column("id", None), column("k", Some(0)), column("w", Some(1))]),
            "plain" => Some(vec![column("id", None), column("m", None)]),
            _ => None,
        }
    }

    fn defs() -> Vec<EnumType> {
        let ty = |name: &str, labels: &[&str]| EnumType { name: name.to_string(), labels: labels.iter().map(|l| l.to_string()).collect() };
        vec![ty("mood", &["sad", "ok", "happy"]), ty("weight", &["light", "heavy"])]
    }

    /// `~x~` in `expected` is the position of `x`, `@` the labels.
    fn check(sql: &str, expected: &str) {
        let mut want = String::new();
        for (n, part) in expected.split('~').enumerate() {
            if n % 2 == 1 {
                want.push_str(&format!("array_position({A}, {part})"));
            } else {
                want.push_str(&part.replace('@', A));
            }
        }
        let got = rewrite(sql, &defs(), &table).unwrap();
        assert_eq!(got.as_deref(), Some(want.as_str()), "{sql}");
        // Read again, it is left alone.
        assert_eq!(rewrite(&want, &defs(), &table).unwrap(), None, "{want}");
    }

    fn unchanged(sql: &str) {
        assert_eq!(rewrite(sql, &defs(), &table).unwrap(), None, "{sql}");
    }

    #[test]
    fn a_comparison_is_by_position() {
        check("SELECT 1 FROM t WHERE m < 'happy'::mood", "SELECT 1 FROM t WHERE ~m~ < 3");
        check("SELECT 1 FROM t WHERE CAST('ok' AS mood) <= t.m", "SELECT 1 FROM t WHERE 2 <= ~t.m~");
        check("SELECT 1 FROM t WHERE m BETWEEN 'sad' AND $1::mood", "SELECT 1 FROM t WHERE ~m~ BETWEEN 1 AND ~$1::mood~");
        check("SELECT 1 FROM t JOIN c ON t.id = c.id AND m < k", "SELECT 1 FROM t JOIN c ON t.id = c.id AND ~m~ < ~k~");
        check("SELECT 'sad'::mood < 'ok'::mood", "SELECT 1 < 2");
        check("SELECT count(*) FILTER (WHERE m > 'sad') FROM t", "SELECT count(*) FILTER (WHERE ~m~ > 1) FROM t");
        check("SELECT CASE WHEN m > 'sad' THEN 1 END FROM t", "SELECT CASE WHEN ~m~ > 1 THEN 1 END FROM t");
        check("UPDATE t SET g = 1 WHERE m > 'sad'", "UPDATE t SET g = 1 WHERE ~m~ > 1");
        check("DELETE FROM t x WHERE x.m > 'sad'", "DELETE FROM t x WHERE ~x.m~ > 1");
        check("SELECT 1 FROM t WHERE m >= ALL (SELECT k FROM c)", "SELECT 1 FROM t WHERE ~m~ >= ALL (SELECT ~k~ FROM c)");
        for same in [
            "SELECT 1 FROM t WHERE m = 'sad'",
            "SELECT 1 FROM t WHERE m > note",
            "SELECT 1 FROM t WHERE m::text > 'sad'",
            "SELECT 1 FROM t WHERE m || 'x' > 'sad'",
            "SELECT 1 FROM t, c WHERE m < w",
            "SELECT 1 FROM plain WHERE m > 'sad'",
            "SELECT 1 FROM t WHERE m IS DISTINCT FROM 'sad'",
            "SELECT 1 FROM t WHERE m IN ('sad', NULL, $1) AND note = 'glad'",
            "SELECT 1 FROM t WHERE m = 'glad'::text",
            "SELECT CASE m WHEN 'sad' THEN 'glad' ELSE coalesce(m, 'ok') END FROM t",
        ] {
            unchanged(same);
        }
        // A constant that is no label is refused wherever it stands for one.
        for refused in [
            "SELECT 1 FROM t WHERE m = 'glad'",
            "SELECT 1 FROM t WHERE 'glad' <> m",
            "SELECT 1 FROM t WHERE m NOT IN ('ok', 'glad')",
            "SELECT 1 FROM t WHERE m = ('glad')",
            "SELECT 1 FROM t WHERE m = ANY ('{ok,glad}')",
            "SELECT 1 FROM t WHERE m <> ALL (ARRAY['glad'])",
            "SELECT 1 FROM t WHERE m IS NOT DISTINCT FROM 'glad'",
            "SELECT 1 FROM t WHERE (id, m) = (1, 'glad')",
            "SELECT 1 FROM t WHERE (id, m) IN ((1, 'ok'), (2, 'glad'))",
            "SELECT 1 FROM t WHERE 'glad' = ANY (ms)",
            "SELECT 1 FROM t WHERE ms @> '{glad}'",
            "SELECT 1 FROM t WHERE ms = ARRAY['ok', 'glad']::mood[]",
            "SELECT coalesce(m, 'glad') FROM t",
            "SELECT CASE m WHEN 'glad' THEN 1 END FROM t",
            "UPDATE t SET m = 'glad' WHERE id = 1",
        ] {
            let got = rewrite(refused, &defs(), &table).unwrap_err();
            assert_eq!(got, ("22P02", "invalid input value for enum mood: \"glad\"".to_string()), "{refused}");
        }
        for (sql, expected) in [
            ("SELECT 1 FROM t WHERE (m, id) > ('ok'::mood, 7)", "SELECT 1 FROM t WHERE (~m~, id) > (2, 7)"),
            ("SELECT 1 FROM t WHERE ROW(id, m) <= ROW($1, $2)", "SELECT 1 FROM t WHERE ROW(id, ~m~) <= ROW($1, ~$2~)"),
            ("SELECT 1 FROM t WHERE m < ANY ('{happy,NULL}')", "SELECT 1 FROM t WHERE ~m~ < ANY (ARRAY[3, NULL])"),
            ("SELECT 1 FROM t WHERE m < ANY ('{}'::mood[])", "SELECT 1 FROM t WHERE ~m~ < ANY ('{}')"),
            ("SELECT 1 FROM t WHERE m >= ALL (ARRAY['ok', m]::mood[])", "SELECT 1 FROM t WHERE ~m~ >= ALL (ARRAY[2, ~m~])"),
            (
                "SELECT 1 FROM t WHERE m < ANY ($1)",
                "SELECT 1 FROM t WHERE ~m~ < ANY (__rdb_labels_at('mood', @, ($1)::text[]))",
            ),
        ] {
            check(sql, expected);
        }
        unchanged("SELECT 1 FROM t WHERE (m, id) = ('ok', 7)");
        unchanged("SELECT 1 FROM t WHERE m = ANY ('{ok}')");
        assert_eq!(rewrite("SELECT 1 FROM t WHERE m < ANY ('{glad}')", &defs(), &table).unwrap_err().0, "22P02");
        let refused = rewrite("SELECT 1 FROM t WHERE m < 'glad'", &defs(), &table).unwrap_err();
        assert_eq!(refused, ("22P02", "invalid input value for enum mood: \"glad\"".to_string()));
    }

    /// `~x~` in `expected` is the array `x` by its elements' positions.
    fn check_array(sql: &str, expected: &str) {
        let mut want = String::new();
        for (n, part) in expected.split('~').enumerate() {
            if n % 2 == 1 {
                want.push_str(&format!("__rdb_labels_at('mood', {A}, ({part})::text[])"));
            } else {
                want.push_str(&part.replace('@', A));
            }
        }
        let got = rewrite(sql, &defs(), &table).unwrap();
        assert_eq!(got.as_deref(), Some(want.as_str()), "{sql}");
        assert_eq!(rewrite(&want, &defs(), &table).unwrap(), None, "{want}");
    }

    #[test]
    fn an_array_of_an_enum_is_ordered_by_its_elements_positions() {
        check_array("SELECT id FROM t ORDER BY ms DESC, id", "SELECT id FROM t ORDER BY ~ms~ DESC, id");
        check_array("SELECT id FROM t WHERE ms > '{ok,NULL}'", "SELECT id FROM t WHERE ~ms~ > ARRAY[2, NULL]");
        check_array("SELECT id FROM t WHERE ms > ARRAY['ok']::mood[]", "SELECT id FROM t WHERE ~ms~ > ARRAY[2]");
        check_array("SELECT id FROM t WHERE ms <= $1", "SELECT id FROM t WHERE ~ms~ <= ~$1~");
        check_array("SELECT id FROM t WHERE ms > '{{ok},{sad}}'", "SELECT id FROM t WHERE ~ms~ > ~'{{ok},{sad}}'~");
        check_array("SELECT '{sad}'::mood[] < '{happy}'::mood[]", "SELECT ARRAY[1] < ARRAY[3]");
        check_array("SELECT id FROM t WHERE 'ok' < ANY (ms)", "SELECT id FROM t WHERE 2 < ANY (~ms~)");
        check_array(
            "SELECT id FROM t WHERE ms NOT BETWEEN '{sad}' AND '{ok}' AND id > 1",
            "SELECT id FROM t WHERE NOT (~ms~ >= ARRAY[1] AND ~ms~ <= ARRAY[2]) AND id > 1",
        );
        check_array(
            "SELECT id FROM t WHERE array_append(ms, 'ok') BETWEEN '{sad}' AND '{ok}'",
            "SELECT id FROM t WHERE (~array_append(ms, 'ok')~ >= ARRAY[1] AND ~array_append(ms, 'ok')~ <= ARRAY[2])",
        );
        // One that cannot be taken apart here is when the statement runs.
        check_array("SELECT id FROM t WHERE ms > '[0:0]={ok}'", "SELECT id FROM t WHERE ~ms~ > ~'[0:0]={ok}'~");
        check_array("SELECT id FROM t WHERE ms > ARRAY[note]::mood[]", "SELECT id FROM t WHERE ~ms~ > ~ARRAY[note]::mood[]~");
        check_array("SELECT id FROM t WHERE 'ok' < ANY (ARRAY[note]::mood[])", "SELECT id FROM t WHERE 2 < ANY (~ARRAY[note]::mood[]~)");
        check_array("SELECT id FROM t WHERE 'ok' < ANY (ARRAY[ms, ms])", "SELECT id FROM t WHERE 2 < ANY (~ARRAY[ms, ms]~)");
        // An array is not compared with the elements of one.
        unchanged("SELECT id FROM t WHERE ms < ANY ('{ok}')");
        check_array("SELECT max(ms) FROM t", "SELECT __rdb_labels_of(@, max(~ms~)) AS max FROM t");
        check_array("SELECT greatest(ms, '{ok}') AS g FROM t", "SELECT __rdb_labels_of(@, greatest(~ms~, ARRAY[2])) AS g FROM t");
        check_array(
            "SELECT ms, count(*) FROM t GROUP BY ms ORDER BY ms",
            "SELECT * FROM (SELECT ms, count(*) FROM t GROUP BY ms ) AS __rdb_o ORDER BY ~__rdb_o.\"ms\"~",
        );
        check_array(
            "SELECT id FROM (SELECT id, array_agg(m) AS z FROM t GROUP BY id) x ORDER BY z",
            "SELECT id FROM (SELECT id, array_agg(m) AS z FROM t GROUP BY id) x ORDER BY ~z~",
        );
        // An element is a label.
        check("SELECT id FROM t WHERE ms[1] < 'ok'", "SELECT id FROM t WHERE ~ms[1]~ < 2");
        check("SELECT u FROM t, unnest(ms) u ORDER BY u", "SELECT u FROM t, unnest(ms) u ORDER BY ~u~");
        check_array("SELECT id FROM t WHERE ms[1:2] < '{ok}'", "SELECT id FROM t WHERE ~ms[1:2]~ < ARRAY[2]");
        unchanged("SELECT id FROM t WHERE ms = '{ok}'");
        unchanged("SELECT unnest(ms) FROM t ORDER BY id");
    }

    #[test]
    fn a_distinct_aggregate_gathers_positions() {
        check(
            "SELECT array_agg(DISTINCT m ORDER BY m DESC) FROM t",
            "SELECT __rdb_labels_of(@, array_agg(DISTINCT ~m~ ORDER BY ~m~ DESC)) AS array_agg FROM t",
        );
        check(
            "SELECT array_agg(DISTINCT m) FILTER (WHERE id > 1) AS z FROM t",
            "SELECT __rdb_labels_of(@, array_agg(DISTINCT ~m~) FILTER (WHERE id > 1)) AS z FROM t",
        );
        check(
            "SELECT json_agg(DISTINCT m) FROM t",
            "SELECT to_jsonb(__rdb_labels_of(@, array_agg(DISTINCT ~m~)))::json AS json_agg FROM t",
        );
        unchanged("SELECT array_agg(DISTINCT note ORDER BY note), count(DISTINCT m) FROM t");
    }

    #[test]
    fn a_column_is_known_through_the_queries_around_it() {
        check("SELECT 1 FROM (SELECT * FROM t) x WHERE x.m < 'ok'", "SELECT 1 FROM (SELECT * FROM t) x WHERE ~x.m~ < 2");
        check("SELECT 1 FROM (SELECT m FROM t) x (z) WHERE z < 'ok'", "SELECT 1 FROM (SELECT m FROM t) x (z) WHERE ~z~ < 2");
        check("WITH w AS (SELECT * FROM t) SELECT id FROM w ORDER BY m", "WITH w AS (SELECT * FROM t) SELECT id FROM w ORDER BY ~m~");
        check(
            "WITH RECURSIVE r(a, b) AS (SELECT id, m FROM t UNION ALL SELECT a + 1, b FROM r WHERE b < 'ok') SELECT a FROM r",
            "WITH RECURSIVE r(a, b) AS (SELECT id, m FROM t UNION ALL SELECT a + 1, b FROM r WHERE ~b~ < 2) SELECT a FROM r",
        );
        check(
            "SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM t WHERE t.id = c.id AND m < k)",
            "SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM t WHERE t.id = c.id AND ~m~ < ~k~)",
        );
        // An inner column hides an outer one.
        unchanged("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM plain WHERE m < 'ok')");
        unchanged("WITH t AS (SELECT 'a' AS m) SELECT 1 FROM t WHERE m < 'ok'");
        unchanged("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM unknown WHERE m < 'ok')");
    }

    #[test]
    fn an_order_by_is_by_position_wherever_it_stands() {
        check("SELECT id FROM (SELECT id FROM t ORDER BY m, id LIMIT 2) x", "SELECT id FROM (SELECT id FROM t ORDER BY ~m~, id LIMIT 2) x");
        check("SELECT rank() OVER (PARTITION BY g ORDER BY m DESC) FROM t", "SELECT rank() OVER (PARTITION BY g ORDER BY ~m~ DESC) FROM t");
        check("SELECT rank() OVER w FROM t WINDOW w AS (ORDER BY m)", "SELECT rank() OVER w FROM t WINDOW w AS (ORDER BY ~m~)");
        check("SELECT string_agg(note, ',' ORDER BY m) FROM t", "SELECT string_agg(note, ',' ORDER BY ~m~) FROM t");
        check("SELECT DISTINCT ON (g) g, m FROM t ORDER BY g, m DESC", "SELECT DISTINCT ON (g) g, m FROM t ORDER BY g, ~m~ DESC");
        check(
            "SELECT m, count(*) FROM t GROUP BY m ORDER BY 1",
            "SELECT * FROM (SELECT m, count(*) FROM t GROUP BY m ) AS __rdb_o ORDER BY ~__rdb_o.\"m\"~",
        );
        check("SELECT count(*) FROM t GROUP BY m ORDER BY m", "SELECT count(*) FROM t GROUP BY m ORDER BY ~m~");
        check("SELECT g, max(m) AS z FROM t GROUP BY g ORDER BY z", "SELECT g, (@)[max(~m~)] AS z FROM t GROUP BY g ORDER BY max(~m~)");
        check("SELECT * FROM t ORDER BY m", "SELECT * FROM t ORDER BY ~m~");
        check(
            "SELECT m FROM t UNION SELECT k FROM c ORDER BY m DESC LIMIT 1",
            "SELECT * FROM (SELECT m FROM t UNION SELECT k FROM c ) AS __rdb_o ORDER BY ~__rdb_o.\"m\"~ DESC LIMIT 1",
        );
        check(
            "SELECT id, max(m) OVER (PARTITION BY g) AS z FROM t ORDER BY z",
            "SELECT * FROM (SELECT id, (@)[max(~m~) OVER (PARTITION BY g)] AS z FROM t ) AS __rdb_o ORDER BY ~__rdb_o.\"z\"~",
        );
        // An output with no name of its own, or one of two of a name: every
        // output is given one.
        check(
            "SELECT m, id % 2, count(*) FROM t GROUP BY m, id % 2 ORDER BY 1 DESC, 2",
            "SELECT __rdb_o.c0 AS \"m\", __rdb_o.c1 AS \"?column?\", __rdb_o.c2 AS \"count\" FROM (SELECT m, id % 2, count(*) FROM t \
             GROUP BY m, id % 2 ) AS __rdb_o(c0, c1, c2) ORDER BY ~__rdb_o.c0~ DESC, 2",
        );
        check(
            "SELECT m, id, id FROM t UNION ALL SELECT k, id, id FROM c ORDER BY 2, m",
            "SELECT __rdb_o.c0 AS \"m\", __rdb_o.c1 AS \"id\", __rdb_o.c2 AS \"id\" FROM (SELECT m, id, id FROM t UNION ALL \
             SELECT k, id, id FROM c ) AS __rdb_o(c0, c1, c2) ORDER BY 2, ~__rdb_o.c0~",
        );
        check("SELECT m > 'sad', id FROM t ORDER BY m > 'sad', id", "SELECT ~m~ > 1, id FROM t ORDER BY ~m~ > 1, id");
        unchanged("SELECT id FROM t ORDER BY note");
        unchanged("SELECT note AS m FROM t ORDER BY m");
    }

    /// The keys are compared with the sort terms as text.
    #[test]
    fn a_distinct_on_is_by_what_its_order_by_is() {
        check("SELECT DISTINCT ON (m) m, id FROM t ORDER BY m, id", "SELECT DISTINCT ON (~m~) m, id FROM t ORDER BY ~m~, id");
        check("SELECT DISTINCT ON (g, m) id FROM t ORDER BY g, m DESC", "SELECT DISTINCT ON (g, ~m~) id FROM t ORDER BY g, ~m~ DESC");
        check("SELECT DISTINCT ON (1) m, id FROM t ORDER BY m, id", "SELECT DISTINCT ON (~m~) m, id FROM t ORDER BY ~m~, id");
        check("SELECT DISTINCT ON (z) m AS z FROM t ORDER BY 1", "SELECT DISTINCT ON (~m~) m AS z FROM t ORDER BY ~m~");
        // A qualifier in one of the two.
        check("SELECT DISTINCT ON (t.m) id FROM t ORDER BY m", "SELECT DISTINCT ON (~m~) id FROM t ORDER BY ~m~");
        check("SELECT DISTINCT ON (m) * FROM t ORDER BY t.m, id", "SELECT DISTINCT ON (~t.m~) * FROM t ORDER BY ~t.m~, id");
        // Two columns of one name are two.
        check(
            "SELECT DISTINCT ON (x.m) y.m FROM t x, t y ORDER BY m",
            "SELECT DISTINCT ON (~x.m~) y.m FROM t x, t y ORDER BY ~y.m~",
        );
        // Nothing to agree with.
        unchanged("SELECT DISTINCT ON (m) m, id FROM t");
        unchanged("SELECT DISTINCT ON (m) m, id FROM t LIMIT 1");
        unchanged("SELECT DISTINCT ON (note) m, id FROM t ORDER BY note");
    }

    #[test]
    fn a_greatest_label_is_the_one_at_the_greatest_position() {
        check("SELECT max(m) FROM t", "SELECT (@)[max(~m~)] AS max FROM t");
        check(
            "MERGE INTO t USING c ON t.id = c.id WHEN MATCHED AND t.m < c.k THEN UPDATE SET m = greatest(t.m, c.k)",
            "MERGE INTO t USING c ON t.id = c.id WHEN MATCHED AND ~t.m~ < ~c.k~ THEN UPDATE SET m = (@)[greatest(~t.m~, ~c.k~)]",
        );
        check("SELECT greatest(m, 'ok'::mood) AS g FROM t", "SELECT (@)[greatest(~m~, 2)] AS g FROM t");
        check(
            "SELECT g FROM t GROUP BY g HAVING max(m) > 'ok' ORDER BY max(m)",
            "SELECT g FROM t GROUP BY g HAVING max(~m~) > 2 ORDER BY max(~m~)",
        );
        check(
            "SELECT id FROM t WHERE m = (SELECT max(m) FROM t)",
            "SELECT id FROM t WHERE m = (SELECT (@)[max(~m~)] AS max FROM t)",
        );
        // One position inside another, which `check` cannot write.
        assert_eq!(
            rewrite("SELECT id FROM t WHERE m < (SELECT max(m) FROM t)", &defs(), &table).unwrap(),
            Some(format!(
                "SELECT id FROM t WHERE array_position({A}, m) < array_position({A}, (SELECT ({A})[max(array_position({A}, m))] AS max FROM t))"
            ))
        );
        check(
            "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY m) AS p FROM t",
            "SELECT (@)[percentile_disc(0.5) WITHIN GROUP (ORDER BY ~m~)] AS p FROM t",
        );
        unchanged("SELECT max(note), greatest(g, id) FROM t");
    }

    #[test]
    fn what_it_cannot_read_is_left() {
        for sql in ["", "SELECT (", "SELECT 1; SELECT m FROM t ORDER BY m", "VACUUM t", "SELECT FROM", "ORDER BY m", "WITH x", "INSERT INTO", "SELECT ,"] {
            unchanged(sql);
        }
        unchanged(&format!("SELECT {}m < 'ok'{} FROM t", "(".repeat(500), ")".repeat(500)));
    }

    #[test]
    fn a_temporary_table_is_read_where_its_name_stands_alone() {
        // A temporary `t` whose `m` is a text, and a temporary `plain` whose
        // `m` is an enum.
        let own = |name: &str| match name {
            "\0t" => table("plain"),
            "\0plain" => table("t"),
            _ => table(name),
        };
        let columns = |sql: &str| columns_of(sql, &defs(), &own).unwrap().into_iter().map(|(_, ty)| ty).collect::<Vec<_>>();
        for (sql, types) in [
            ("SELECT m FROM t", vec![None]),
            ("SELECT m FROM pg_temp.t", vec![None]),
            ("SELECT m FROM public.t", vec![Some(0)]),
            ("SELECT m FROM plain", vec![Some(0)]),
            ("SELECT m FROM public.plain", vec![None]),
            ("SELECT a.m, b.m FROM public.t a JOIN t b ON a.id = b.id", vec![Some(0), None]),
            ("SELECT k FROM c", vec![Some(0)]),
            ("WITH t AS (SELECT k AS m FROM c) SELECT m FROM t", vec![Some(0)]),
        ] {
            assert_eq!(columns(sql), types, "{sql}");
        }
        let written = |sql: &str| rewrite(sql, &defs(), &own).unwrap().is_some();
        for (sql, by_position) in [
            ("INSERT INTO t SELECT id, m FROM public.t WHERE m > 'ok'", true),
            ("INSERT INTO public.t SELECT id, m FROM t WHERE m > 'ok'", false),
            ("DELETE FROM public.t WHERE m > 'ok'", true),
            ("DELETE FROM t WHERE m > 'ok'", false),
            ("MERGE INTO public.t p USING t s ON p.id = s.id WHEN MATCHED AND p.m > 'ok' THEN DELETE", true),
            ("MERGE INTO t p USING public.t s ON p.id = s.id WHEN MATCHED AND p.m > 'ok' THEN DELETE", false),
        ] {
            assert_eq!(written(sql), by_position, "{sql}");
        }
    }

    #[test]
    fn a_view_gives_its_columns() {
        let got = columns_of("SELECT id, m AS z, max(k) OVER () AS y FROM t JOIN c USING (id)", &defs(), &table).unwrap();
        assert_eq!(got, vec![("id".to_string(), None), ("z".to_string(), Some(0)), ("y".to_string(), Some(0))]);
        assert_eq!(columns_of("SELECT * FROM unknown", &defs(), &table), None);
        // A new table's, which may have its `WITH` list before it.
        for sql in ["CREATE TABLE n AS WITH w AS (SELECT m FROM t) SELECT m FROM w WITH NO DATA", "WITH w AS (SELECT m FROM t) CREATE TABLE n AS SELECT m FROM w WITH NO DATA"] {
            assert_eq!(columns_of(sql, &defs(), &table), Some(vec![("m".to_string(), Some(0))]), "{sql}");
        }
    }
}
