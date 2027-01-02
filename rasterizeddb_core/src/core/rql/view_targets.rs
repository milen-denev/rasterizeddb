//! Which views are written through, as PostgreSQL's automatically updatable
//! ones, and a write of one as the write of the relation it reads.
//!
//! `UPDATE v SET b = b + 1 WHERE c > 0`, `v` being `SELECT a AS b, c FROM t
//! WHERE d`, is `UPDATE t SET a = a + 1 WHERE (d) AND (c > 0)`: each name of
//! the statement that is a column of the view is looked up where it stands
//! ([`super::whole_rows::Reader`]) and written as what the view computes it
//! from. The rows are the table's own, so a write waits for them, counts them
//! and reads them again as one of the table does. A view over a view is
//! written one view at a time.
//!
//! What a name means is told or the write is refused: one that is a column of
//! the table and none of the view does not exist here, whatever the table
//! would say of it.

use super::column_reads::{Statement, is_named};
use super::views::quote_ident;
use super::whole_rows::{ColumnsOf, Kind, NO_ALIAS, Reader, Relation, Text, after_quantifier};
use std::collections::{BTreeSet, HashSet};

pub(crate) type Refusal = (&'static str, String);

const DISTINCT: &str = "Views containing DISTINCT are not automatically updatable.";
const GROUP: &str = "Views containing GROUP BY are not automatically updatable.";
const HAVING: &str = "Views containing HAVING are not automatically updatable.";
const SETS: &str = "Views containing UNION, INTERSECT, or EXCEPT are not automatically updatable.";
const WITH: &str = "Views containing WITH are not automatically updatable.";
const LIMIT: &str = "Views containing LIMIT or OFFSET are not automatically updatable.";
const AGGREGATES: &str = "Views that return aggregate functions are not automatically updatable.";
const WINDOWS: &str = "Views that return window functions are not automatically updatable.";
pub(crate) const RETURNS_SETS: &str = "Views that return set-returning functions are not automatically updatable.";
pub(crate) const MANY: &str = "Views that do not select from a single table or view are not automatically updatable.";
const SAMPLE: &str = "Views containing TABLESAMPLE are not automatically updatable.";
pub(crate) const NO_COLUMNS: &str = "Views that have no updatable columns are not automatically updatable.";
const CHANGED: &str = "The columns of what it reads are not those it was made with.";
const UNREAD: &str = "Its WHERE names a whole row, or a column that cannot be told apart.";

const SYSTEM: &[&str] = &["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"];

/// Words no column is called without quotes.
const NEVER: &[&str] = &[
    "ALL", "AND", "ANY", "ARRAY", "AS", "ASC", "BOTH", "CASE", "CAST", "CHECK", "COLLATE", "CONSTRAINT", "CURRENT_CATALOG",
    "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "DEFAULT", "DESC", "DISTINCT", "DO", "ELSE",
    "END", "EXCEPT", "FALSE", "FETCH", "FOR", "FROM", "GROUP", "HAVING", "IN", "INTERSECT", "INTO", "IS", "ISNULL", "LATERAL",
    "LEADING", "LIKE", "ILIKE", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP", "NOT", "NOTNULL", "NULL", "OFFSET", "ON", "ONLY", "OR", "ORDER",
    "RETURNING", "SELECT", "SESSION_USER", "SIMILAR", "SOME", "SYMMETRIC", "TABLE", "THEN", "TO", "TRAILING", "TRUE", "UNION", "USER",
    "USING", "WHEN", "WHERE", "WINDOW", "WITH",
];

/// Words a value may come after.
const BEFORE_A_VALUE: &[&str] = &[
    "NOT", "AND", "OR", "IS", "IN", "LIKE", "ILIKE", "BETWEEN", "CASE", "WHEN", "THEN", "ELSE", "DISTINCT", "ANY", "ALL", "SOME",
    "ESCAPE", "SIMILAR", "TO", "COLLATE", "ZONE", "BY", "FROM", "OVER", "SYMMETRIC", "ARRAY", "ROW",
];

#[derive(Clone, Debug, PartialEq)]
enum Piece {
    Text(String),
    Column(String),
}

/// An expression over the columns of what a view reads.
#[derive(Clone, Debug, PartialEq, Default)]
pub(crate) struct Template {
    pieces: Vec<Piece>,
    /// What the queries in it call what they read, in lower case.
    labels: Vec<String>,
    /// It has queries of its own.
    pub(crate) queries: bool,
}

impl Template {
    /// The expression with its columns those of `qualifier`, as it is
    /// written, or by themselves.
    pub(crate) fn written(&self, qualifier: Option<&str>) -> String {
        let mut out = String::new();
        for piece in &self.pieces {
            match (piece, qualifier) {
                (Piece::Text(text), _) => out.push_str(text),
                (Piece::Column(name), Some(q)) => out.push_str(&format!("{q}.{}", quote_ident(name))),
                (Piece::Column(name), None) => out.push_str(&quote_ident(name)),
            }
        }
        out
    }

    fn columns(&self) -> impl Iterator<Item = &str> {
        self.pieces.iter().filter_map(|p| match p {
            Piece::Column(name) => Some(name.as_str()),
            Piece::Text(_) => None,
        })
    }

    /// The expression, over the columns of a view, as one over those of what
    /// the view reads; `None` where one of them has no such value.
    pub(crate) fn over(&self, view: &Target) -> Option<Template> {
        let mut out = Template { pieces: Vec::new(), labels: self.labels.clone(), queries: self.queries };
        for piece in &self.pieces {
            let Piece::Column(name) = piece else {
                out.pieces.push(piece.clone());
                continue;
            };
            let at = position(view.outputs.iter().map(|o| o.name.as_str()), name)?;
            let output = &view.outputs[at];
            let value = output.value.as_ref()?;
            let computed = output.of == Of::Computed;
            out.pieces.extend(computed.then(|| Piece::Text("(".to_string())));
            out.pieces.extend(value.pieces.iter().cloned());
            out.pieces.extend(computed.then(|| Piece::Text(")".to_string())));
            out.labels.extend(value.labels.iter().cloned());
            out.queries |= value.queries;
        }
        Some(out)
    }

    /// Whether a query in it calls something it reads `name`, as SQL writes
    /// the name.
    pub(crate) fn calls_something(&self, name: &str) -> bool {
        let name = name.trim_matches('"').to_lowercase();
        self.labels.iter().any(|label| *label == name)
    }

    /// A name that none of its queries gives to what it reads.
    pub(crate) fn free_label(&self) -> String {
        free("view_row", &self.labels.iter().cloned().collect())
    }
}

/// What the columns of a [`Template::probe`] go by.
const PROBED: &str = "\"view_row_of_it\"";

impl Template {
    /// A query of the expression, for what reads the relations its own
    /// queries name; `None` when it has none.
    pub(crate) fn probe(&self) -> Option<String> {
        self.queries.then(|| format!("SELECT {}", self.written(Some(PROBED))))
    }

    /// The expression as `probe`, a [`Self::probe`] of it, has it now;
    /// whether it could be read.
    pub(crate) fn read_back(&mut self, probe: &str) -> bool {
        let Some(mut rest) = probe.trim().strip_prefix("SELECT ") else { return false };
        let mark = format!("{PROBED}.");
        let mut pieces = Vec::new();
        while let Some(at) = rest.find(&mark) {
            let name = &rest[at + mark.len()..];
            if !name.starts_with('"') {
                return false;
            }
            let end = crate::core::sql_scan::quoted_end(name.as_bytes(), 0, b'"');
            if end < 2 {
                return false;
            }
            pieces.push(Piece::Text(rest[..at].to_string()));
            pieces.push(Piece::Column(name[1..end - 1].replace("\"\"", "\"")));
            rest = &name[end..];
        }
        pieces.push(Piece::Text(rest.to_string()));
        self.pieces = pieces;
        true
    }
}

/// A condition that what is written through a view is held to: `WITH CHECK
/// OPTION`.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewCheck {
    pub view: String,
    /// What the row goes by in it.
    pub label: String,
    pub condition: String,
}

/// `wanted`, or a name like it that is not in `taken`.
fn free(wanted: &str, taken: &HashSet<String>) -> String {
    let mut name = wanted.to_string();
    let mut n = 0;
    while taken.contains(&name.to_lowercase()) {
        n += 1;
        name = format!("{wanted}_{n}");
    }
    name
}

/// What a column of a view is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Of {
    /// A column of what it reads.
    Column,
    System,
    Row,
    Computed,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Output {
    pub name: String,
    pub of: Of,
    /// `None` for what cannot be written in a statement's place.
    value: Option<Template>,
}

impl Output {
    /// The column of what the view reads that it is.
    pub(crate) fn column(&self) -> Option<&str> {
        match (self.of, self.value.as_ref()?.pieces.as_slice()) {
            (Of::Column, [Piece::Column(name)]) => Some(name),
            _ => None,
        }
    }
}

/// What a view reads, and its columns in terms of that.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Target {
    pub relation: String,
    pub outputs: Vec<Output>,
    pub condition: Option<Template>,
    /// It reads `ONLY` the relation, and none of its partitions.
    pub only: bool,
}

impl Target {
    /// Holds a write of it to no row: a partitioned table has none of its own.
    pub(crate) fn without_rows(&mut self) {
        self.condition = Some(Template { pieces: vec![Piece::Text("false".to_string())], ..Default::default() });
    }

    /// Every expression of it.
    pub(crate) fn templates_mut(&mut self) -> impl Iterator<Item = &mut Template> {
        self.outputs.iter_mut().filter_map(|o| o.value.as_mut()).chain(&mut self.condition)
    }

    /// Whether a new row, or a new value, can be given to it at all.
    pub(crate) fn takes_values(&self) -> bool {
        self.outputs.iter().any(|o| o.of == Of::Column)
    }
}

/// What a name of a statement stands for, `target` being the relation its
/// names are written anew for.
enum Means {
    /// The target's column at this place, `label` being `old`, `new` or
    /// `excluded` where it is one of those rows'.
    Column { at: usize, label: Option<String> },
    /// The same of a `SET` list, by the name written there.
    Assigned(String),
    /// Another relation's, which the target stands beside, or not.
    Other { label: String, beside: bool },
    /// The target's row, `old.*` too; whether it is written with a `*`.
    Row { star: bool, label: Option<String> },
    /// `target.name`, which it has not.
    Missing { label: String, name: String },
    /// `label.name`, of no relation there is.
    NoRelation(String),
    /// A word that names no column anywhere.
    Nowhere,
    Ambiguous,
    /// Some relation's columns are not known.
    Unknown,
}

struct Met {
    first: usize,
    last: usize,
    means: Means,
}

struct Names<'a> {
    statement: Statement<'a>,
    /// The first token of the target.
    start: usize,
}

impl Names<'_> {
    fn is_target(&self, r: &Relation) -> bool {
        r.start == self.start && !r.function
    }

    /// The names in `lo..hi`, but those of relations and what is no value.
    fn met(&self, lo: usize, hi: usize) -> Vec<Met> {
        let r = &self.statement.reader;
        // Every relation is met first: its tokens are no columns.
        for i in 0..r.t.len() {
            if r.is(i, "INSERT") && r.is(i + 1, "INTO") {
                let _ = r.insert_target(i + 2);
            }
            if r.is_any(i, &["SELECT", "INSERT", "UPDATE", "DELETE"]) {
                let (from, to, here) = r.levels(i)[0];
                let _ = r.relations(from, to, here);
            }
        }
        let relations = r.names.borrow().clone();
        let mut out = Vec::new();
        let mut i = lo;
        while i < hi {
            let at = i;
            i += 1;
            if !matches!(r.t[at].kind, Kind::Word | Kind::Quoted) {
                continue;
            }
            let mut last = at;
            while r.kind(last + 1) == Some(Kind::Dot) && matches!(r.kind(last + 2), Some(Kind::Word | Kind::Quoted | Kind::Star)) {
                last += 2;
            }
            i = last + 1;
            if relations.contains(&at) || (at > 0 && r.kind(at - 1) == Some(Kind::Dot)) {
                continue;
            }
            let star = r.kind(last) == Some(Kind::Star);
            if !star && r.paren(last + 1) {
                continue;
            }
            let means = if last == at {
                if r.is_any(at, NEVER) || self.is_a_word(at) {
                    continue;
                }
                match self.statement.is_assigned(at, last) {
                    true => Means::Assigned(r.name(at).unwrap_or_default()),
                    false => self.bare(at),
                }
            } else {
                self.qualified(at, last, star)
            };
            out.push(Met { first: at, last, means });
        }
        out
    }

    /// Whether the word at `at` is no value: a type's, an alias, a part of the
    /// statement's own words, or a column a join merges.
    fn is_a_word(&self, at: usize) -> bool {
        let r = &self.statement.reader;
        if self.statement.names_no_value(at) || at == 0 {
            return true;
        }
        // A collation, by its name or its schema's.
        if r.is(at - 1, "COLLATE") {
            return true;
        }
        if r.is(at, "TIME") && r.is(at - 1, "AT") || r.is(at, "ZONE") && r.is(at - 1, "TIME") {
            return true;
        }
        let up = r.t[at].up;
        up < r.t.len()
            && up > 0
            && r.is(up - 1, "USING")
            && matches!(r.kind(at - 1), Some(Kind::Open | Kind::Comma))
            && matches!(r.kind(at + 1), Some(Kind::Close | Kind::Comma))
    }

    fn bare(&self, at: usize) -> Means {
        let r = &self.statement.reader;
        let Some(name) = r.name(at) else { return Means::Nowhere };
        let mut row: Option<bool> = None;
        for (lo, hi, here) in r.levels(at) {
            let Some(relations) = r.relations(lo, hi, here) else {
                if r.main(lo, hi).is_some() {
                    return Means::Unknown;
                }
                continue;
            };
            let (mut own, mut other, mut unknown) = (None, None, false);
            for relation in &relations {
                let columns = relation.columns.as_ref();
                if self.is_target(relation) {
                    own = columns.and_then(|c| position(c.iter().map(|c| c.name.as_str()), &name));
                } else {
                    match columns {
                        Some(columns) if position(columns.iter().map(|c| c.name.as_str()), &name).is_some() => {
                            other = Some(relation.alias.clone());
                        }
                        Some(_) => {}
                        None => unknown = true,
                    }
                }
            }
            let beside = relations.iter().any(|relation| self.is_target(relation));
            match (own, other) {
                (Some(_), Some(_)) => return Means::Ambiguous,
                (Some(_), None) if unknown => return Means::Unknown,
                (Some(at), None) => return Means::Column { at, label: None },
                (None, Some(label)) => return Means::Other { label, beside },
                (None, None) if unknown => return Means::Unknown,
                (None, None) => {}
            }
            if row.is_none() {
                row = relations.iter().find(|relation| relation.alias == name).map(|relation| self.is_target(relation));
            }
        }
        match row {
            Some(true) => Means::Row { star: false, label: None },
            Some(false) => Means::Other { label: name, beside: false },
            None => Means::Nowhere,
        }
    }

    fn qualified(&self, at: usize, last: usize, star: bool) -> Means {
        let r = &self.statement.reader;
        let Some(label) = r.name(last - 2) else { return Means::Unknown };
        let written = matches!(label.as_str(), "excluded" | "old" | "new");
        let mut target = None;
        for (lo, hi, here) in r.levels(at) {
            let Some(relations) = r.relations(lo, hi, here) else {
                if r.main(lo, hi).is_some() {
                    return Means::Unknown;
                }
                continue;
            };
            if let Some(found) = relations.iter().find(|m| m.alias == label) {
                match self.is_target(found) {
                    true => target = Some((found.clone(), None)),
                    false => return Means::Other { label, beside: false },
                }
                break;
            }
            if written && let Some(found) = relations.into_iter().find(|m| self.is_target(m)) {
                target = Some((found, Some(label.clone())));
                break;
            }
        }
        let Some((target, of)) = target else { return Means::NoRelation(label) };
        if star {
            return Means::Row { star: true, label: of };
        }
        let Some(name) = r.name(last) else { return Means::Unknown };
        match target.columns.as_ref().and_then(|c| position(c.iter().map(|c| c.name.as_str()), &name)) {
            Some(at) => Means::Column { at, label: of },
            None => Means::Missing { label, name },
        }
    }
}

/// Where `name`, as a statement writes it, is among `names`.
fn position<'n>(names: impl Iterator<Item = &'n str>, name: &str) -> Option<usize> {
    let names: Vec<&str> = names.collect();
    names.iter().position(|n| *n == name).or_else(|| {
        let shown = shown(name);
        names.iter().position(|n| is_named(n, name) || is_named(&self::shown(n), &shown))
    })
}

/// A name as its client wrote it: a statement has stand-ins for its spaces
/// and its capitals by the time it is read here, and a catalogue has not.
fn shown(name: &str) -> String {
    crate::core::sql_scan::shown_spaces(&crate::core::sql_scan::shown_capitals(name)).into_owned()
}

/// What the view whose query is `query` and whose columns are called `names`
/// is written through to; or why it is not, in PostgreSQL's words.
pub(crate) fn target_of(query: &str, names: &[String], columns_of: ColumnsOf<'_>) -> Result<Target, &'static str> {
    let query = query.trim().trim_end_matches(';').trim_end();
    let text = Text::new(query).ok_or(MANY)?;
    let hi = text.t.len();
    let (with, main) = text.main(0, hi).ok_or(MANY)?;
    if text.paren(main) && text.t[main].mate + 1 == hi {
        return target_of(text.span(main + 1, hi - 1), names, columns_of);
    }
    if text.find(main, hi, &["UNION", "INTERSECT", "EXCEPT"]).is_some() {
        return Err(SETS);
    }
    if !text.is(main, "SELECT") {
        return Err(MANY);
    }
    if text.is(main + 1, "DISTINCT") {
        return Err(DISTINCT);
    }
    let start = after_quantifier(&text, main + 1);
    if text.find(start, hi, &["GROUP"]).is_some() {
        return Err(GROUP);
    }
    if text.find(start, hi, &["HAVING"]).is_some() {
        return Err(HAVING);
    }
    if !with.is_empty() {
        return Err(WITH);
    }
    if text.find(start, hi, &["LIMIT", "OFFSET", "FETCH"]).is_some() {
        return Err(LIMIT);
    }
    let from = text.find(start, hi, &["FROM"]);
    calls(&text, start, from.unwrap_or(hi))?;
    let from = from.ok_or(MANY)?;
    let list = from + 1;
    let end = text.find(list, hi, &["WHERE", "WINDOW", "ORDER", "FOR"]).unwrap_or(hi);
    let mut i = list;
    let only = text.is(i, "ONLY");
    if only {
        i += 1;
    }
    if text.paren(i) {
        return wrapped(&text, start, from, end, names, columns_of);
    }
    let mut relation = text.name(i).ok_or(MANY)?;
    while text.kind(i + 1) == Some(Kind::Dot) {
        if matches!(relation.as_str(), "pg_catalog" | "information_schema") {
            return Err(MANY);
        }
        i += 2;
        relation = text.name(i).ok_or(MANY)?;
    }
    i += 1;
    if text.paren(i) {
        return Err(MANY);
    }
    if text.kind(i) == Some(Kind::Star) {
        i += 1;
    }
    if text.is(i, "AS") {
        i += 2;
    } else if i < end && matches!(text.kind(i), Some(Kind::Word | Kind::Quoted)) && !text.is_any(i, NO_ALIAS) {
        i += 1;
    }
    if text.paren(i) {
        i = text.t[i].mate + 1;
    }
    if text.is(i, "TABLESAMPLE") {
        return Err(SAMPLE);
    }
    if i != end {
        return Err(MANY);
    }
    let own: Vec<String> = columns_of(&relation).ok_or(MANY)?.into_iter().map(|c| c.name).collect();
    let statement = Statement { reader: Reader::new(text, columns_of), table: &relation };
    let read = statement.reader.relations(0, hi, start).and_then(|r| r.into_iter().next()).ok_or(MANY)?;
    let called: Vec<String> = read.columns.as_ref().ok_or(MANY)?.iter().map(|c| c.name.clone()).collect();
    if called.len() != own.len() {
        return Err(MANY);
    }
    let names_in = Names { statement, start: list };
    let r = &names_in.statement.reader;
    let mut outputs: Vec<Output> = Vec::new();
    for (l, h) in r.split(start, from) {
        if l >= h {
            return Err(MANY);
        }
        if r.kind(h - 1) == Some(Kind::Star) && (h - l == 1 || r.kind(h - 2) == Some(Kind::Dot)) {
            for (name, own) in called.iter().zip(&own) {
                if !names.get(outputs.len()).is_some_and(|n| is_named(&shown(n), &shown(name))) {
                    return Err(CHANGED);
                }
                let value = Template { pieces: vec![Piece::Column(own.clone())], ..Default::default() };
                outputs.push(Output { name: name.clone(), of: Of::Column, value: Some(value) });
                if outputs.len() == names.len() {
                    break;
                }
            }
            continue;
        }
        let Some(name) = names.get(outputs.len()) else { return Err(CHANGED) };
        let (of, value) = item(&names_in, &read, &called, &own, l, h, name);
        outputs.push(Output { name: name.clone(), of, value });
    }
    if outputs.len() != names.len() {
        return Err(CHANGED);
    }
    for (output, name) in outputs.iter_mut().zip(names) {
        output.name = name.clone();
    }
    let condition = match r.find(list, hi, &["WHERE"]) {
        Some(at) => {
            let to = r.find(at + 1, hi, &["WINDOW", "ORDER", "FOR"]).unwrap_or(hi);
            Some(template(&names_in, &own, at + 1, to).ok_or(UNREAD)?)
        }
        None => None,
    };
    Ok(Target { relation: relation.clone(), outputs, condition, only })
}

/// Why a view whose query was written with a `WITH` is not written through,
/// `found` being what its query is without it (`ViewSettings::had_with`).
pub(crate) fn behind_with(found: Result<Target, &'static str>) -> &'static str {
    match found {
        Err(why) if [DISTINCT, GROUP, HAVING, SETS].contains(&why) => why,
        _ => WITH,
    }
}

/// The refusal for what the select list `lo..hi` calls.
fn calls(text: &Text<'_>, lo: usize, hi: usize) -> Result<(), &'static str> {
    let (mut aggregates, mut windows, mut sets) = (false, false, false);
    for i in lo..hi {
        let Some(name) = text.name(i).filter(|_| text.paren(i + 1)) else { continue };
        if text.levels(i).iter().any(|&(l, _, _)| l > lo && text.opens_query(l)) {
            continue;
        }
        let after = text.t[i + 1].mate + 1;
        let filtered = text.is(after, "FILTER") && text.paren(after + 1);
        let after = if filtered { text.t[after + 1].mate + 1 } else { after };
        if text.is(after, "OVER") {
            windows = true;
        } else {
            aggregates |= filtered || super::distinct_on::AGGREGATES.contains(&name.as_str());
            sets |= super::select_sets::built_in(&name).is_some();
        }
    }
    match (aggregates, windows, sets) {
        (true, ..) => Err(AGGREGATES),
        (_, true, _) => Err(WINDOWS),
        (_, _, true) => Err(RETURNS_SETS),
        _ => Ok(()),
    }
}

/// [`target_of`] a view whose column list names those of the query within:
/// `SELECT __v."a" AS "b" FROM (SELECT …) AS __v` (`views::with_columns_named`).
fn wrapped(text: &Text<'_>, start: usize, from: usize, end: usize, names: &[String], columns_of: ColumnsOf<'_>) -> Result<Target, &'static str> {
    let open = from + 1;
    let close = text.t[open].mate;
    let named = close + 3 == end && text.is(close + 1, "AS") && text.is(close + 2, "__v");
    if !named || end != text.t.len() || !text.opens_query(open + 1) {
        return Err(MANY);
    }
    let mut inner = Vec::new();
    for (l, h) in text.split(start, from) {
        let plain = text.is(l, "__v") && text.kind(l + 1) == Some(Kind::Dot) && (h == l + 3 || (h == l + 5 && text.is(l + 3, "AS")));
        inner.push(text.name(l + 2).filter(|_| plain).ok_or(MANY)?);
    }
    if inner.len() != names.len() {
        return Err(MANY);
    }
    let mut target = target_of(text.span(open + 1, close), &inner, columns_of)?;
    for (output, name) in target.outputs.iter_mut().zip(names) {
        output.name = name.clone();
    }
    Ok(target)
}

/// What the item `lo..hi` of a view's list is, `name` being what the view
/// calls it.
fn item(names: &Names<'_>, read: &Relation, called: &[String], own: &[String], lo: usize, hi: usize, name: &str) -> (Of, Option<Template>) {
    let r = &names.statement.reader;
    let is_name = |i: usize| matches!(r.kind(i), Some(Kind::Word | Kind::Quoted));
    let ends_value = |i: usize| match r.kind(i) {
        Some(Kind::Quoted | Kind::Close) => true,
        Some(Kind::Word) => !r.is_any(i, BEFORE_A_VALUE),
        Some(Kind::Other) => r.text(i).ends_with('\'') || r.text(i).as_bytes()[0].is_ascii_digit(),
        _ => false,
    };
    let is_alias = |i: usize| r.name(i).is_some_and(|n| is_named(&shown(&n), &shown(name)));
    let (mut lo, mut hi) = (lo, hi);
    if hi - lo > 2 && r.is(hi - 2, "AS") {
        hi -= 2;
    } else if hi - lo > 1 && is_name(hi - 1) && r.kind(hi - 2) != Some(Kind::Dot) && ends_value(hi - 2) && is_alias(hi - 1) {
        hi -= 1;
    }
    while r.paren(lo) && r.t[lo].mate + 1 == hi && !r.opens_query(lo + 1) {
        lo += 1;
        hi -= 1;
    }
    let chain = (hi - lo) % 2 == 1 && (lo..hi).all(|i| if (i - lo) % 2 == 0 { is_name(i) } else { r.kind(i) == Some(Kind::Dot) });
    let of_it = hi - lo == 1 || (chain && r.name(hi - 3).is_some_and(|label| label == read.alias));
    if chain && of_it && let Some(word) = r.name(hi - 1) {
        let column = |name: &str| Some(Template { pieces: vec![Piece::Column(name.to_string())], ..Default::default() });
        if let Some(at) = position(called.iter().map(String::as_str), &word).filter(|_| !r.is_any(lo, NEVER)) {
            return (Of::Column, column(&own[at]));
        }
        if SYSTEM.contains(&word.as_str()) {
            return (Of::System, column(&word));
        }
        if hi - lo == 1 && word == read.alias {
            return (Of::Row, None);
        }
    }
    (Of::Computed, template(names, own, lo, hi))
}

/// The expression `lo..hi` of a view's query; `None` where it names a whole
/// row, or a column in a way that cannot be told.
fn template(names: &Names<'_>, own: &[String], lo: usize, hi: usize) -> Option<Template> {
    let r = &names.statement.reader;
    if lo >= hi {
        return None;
    }
    let known = |word: &str| position(own.iter().map(String::as_str), word).is_some() || SYSTEM.contains(&word);
    let mut out = Template::default();
    let mut copied = r.t[lo].start;
    for met in names.met(lo, hi) {
        let column = match met.means {
            Means::Column { at, label: None } => own.get(at)?.clone(),
            Means::Missing { name, .. } if SYSTEM.contains(&name.as_str()) => name,
            Means::Nowhere => match r.name(met.last).filter(|word| SYSTEM.contains(&word.as_str())) {
                Some(word) => word,
                None => continue,
            },
            Means::Other { .. } | Means::NoRelation(_) => continue,
            Means::Unknown if !r.name(met.last).is_some_and(|word| known(&word)) => continue,
            _ => return None,
        };
        out.pieces.push(Piece::Text(r.sql[copied..r.t[met.first].start].to_string()));
        out.pieces.push(Piece::Column(column));
        copied = r.t[met.last].end;
    }
    out.pieces.push(Piece::Text(r.sql[copied..r.t[hi - 1].end].to_string()));
    out.queries = (lo..hi).any(|i| r.is_any(i, &["SELECT", "VALUES", "TABLE"]));
    let relations = r.names.borrow();
    out.labels = (lo..hi).filter(|i| relations.contains(i)).filter_map(|i| r.name(i)).map(|n| n.to_lowercase()).collect();
    Some(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verb {
    Insert,
    Update,
    Delete,
}

impl Verb {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Verb::Insert => "INSERT",
            Verb::Update => "UPDATE",
            Verb::Delete => "DELETE",
        }
    }
}

/// The refusal of a write of `view`, which is not updatable for `why`
/// (55000), with PostgreSQL's advice. `merge`: it is one of a `MERGE`.
pub(crate) fn not_updatable(verb: Verb, view: &str, why: &str, merge: bool) -> Refusal {
    let (what, doing) = match verb {
        Verb::Insert => ("insert into", "inserting into"),
        Verb::Update => ("update", "updating"),
        Verb::Delete => ("delete from", "deleting from"),
    };
    let word = verb.word();
    let advice = match merge {
        true => format!("To enable {doing} the view using MERGE, provide an INSTEAD OF {word} trigger."),
        false => format!(
            "To enable {doing} the view, provide an INSTEAD OF {word} trigger or an unconditional ON {word} DO INSTEAD rule."
        ),
    };
    ("55000", format!("cannot {what} view \"{view}\" (DETAIL: {why}) (HINT: {advice})"))
}

/// The refusal of a value for `output`, which is no column of what `view`
/// reads.
pub(crate) fn not_a_column(verb: Verb, view: &str, output: &Output) -> Refusal {
    let what = match verb {
        Verb::Insert => "insert into",
        _ => "update",
    };
    let why = match output.of {
        Of::System => "View columns that refer to system columns are not updatable.",
        Of::Row => "View columns that return whole-row references are not updatable.",
        _ => "View columns that are not columns of their base relation are not updatable.",
    };
    ("0A000", format!("cannot {what} column \"{}\" of view \"{view}\" (DETAIL: {why})", shown(&output.name)))
}

/// A write of a view as one of what it reads.
#[derive(Debug, PartialEq)]
pub(crate) struct Written {
    pub text: String,
    pub verb: Verb,
    /// A statement that needs of what the view reads the rights this one
    /// does, with none of what the statement itself reads: what the view's
    /// owner is asked.
    pub asked: String,
    /// An `INSERT` that may update instead.
    pub upserts: bool,
    /// Whether the statement reads a column of the view, as PostgreSQL asks
    /// it: what the view's own condition reads is not the writer's doing.
    pub reads: bool,
}

/// Where the statement `sql` writes the relation called `view`: the verb, and
/// whether it is an item of its `WITH`. `None` when it does not.
pub(crate) fn written_at(sql: &str, view: &str) -> Option<(Verb, bool)> {
    let text = Text::new(sql)?;
    let (_, main, _, inside) = place(&text, sql, view)?;
    Some((verb_at(&text, main)?, inside))
}

fn verb_at(text: &Text<'_>, main: usize) -> Option<Verb> {
    [Verb::Insert, Verb::Update, Verb::Delete].into_iter().find(|v| text.is(main, v.word()))
}

/// The bounds of the write of `view`, where it begins, and whether another
/// statement is around it.
fn place(text: &Text<'_>, sql: &str, view: &str) -> Option<(usize, usize, usize, bool)> {
    let named = super::lock_set::relation_references(sql).into_iter().find(|r| r.is_written() && r.name == view)?;
    let at = text.t.iter().position(|t| (t.start..t.end).contains(&named.span.start))?;
    let (lo, mut hi, _) = text.levels(at)[0];
    while hi > lo && text.text(hi - 1) == ";" {
        hi -= 1;
    }
    let (_, main) = text.main(lo, hi)?;
    let verb = verb_at(text, main)?;
    let first = main + if verb == Verb::Update { 1 } else { 2 };
    // (`UPDATE ONLY v`, `public.v`.)
    (at >= first && at <= first + 3).then_some((lo, main, hi, lo != 0))
}

/// The write of the view `view` in `sql` as one of what `target` says it
/// reads, whose own columns are `base`. `defaults` are the view's own, by its
/// columns' names. `reads` is [`Written::reads`] of the write of the view over
/// this one, whose condition is in the statement by now.
pub(crate) fn rewrite(
    sql: &str,
    view: &str,
    target: &Target,
    base: &[String],
    defaults: &[(String, String)],
    of_types: &[(String, String)],
    reads: Option<bool>,
    columns_of: ColumnsOf<'_>,
) -> Result<Written, Refusal> {
    let unread = || ("0A000", format!("this write of view \"{view}\" cannot be read; write it as a statement of its own"));
    let text = Text::new(sql).ok_or_else(unread)?;
    let (lo, main, hi, _) = place(&text, sql, view).ok_or_else(unread)?;
    let verb = verb_at(&text, main).ok_or_else(unread)?;
    let start = main + if verb == Verb::Update { 1 } else { 2 };
    let statement = Statement { reader: Reader::new(text, columns_of), table: view };
    let names = Names { statement, start };
    let r = &names.statement.reader;
    let mut write = Write { names: &names, view, target, edits: Vec::new(), qualifier: None, read: BTreeSet::new(), used: Vec::new() };

    // The target, and what the statement calls it.
    let mut i = start;
    if r.is(i, "ONLY") {
        i += 1;
    }
    while r.kind(i + 1) == Some(Kind::Dot) {
        i += 2;
    }
    let mut end_of_target = i + 1;
    if r.kind(end_of_target) == Some(Kind::Star) {
        end_of_target += 1;
    }
    if r.is(end_of_target, "AS") {
        end_of_target += 2;
    } else if verb != Verb::Insert
        && end_of_target < hi
        && matches!(r.kind(end_of_target), Some(Kind::Word | Kind::Quoted))
        && !r.is_any(end_of_target, NO_ALIAS)
    {
        end_of_target += 1;
    }
    if end_of_target > hi {
        return Err(unread());
    }
    let returning = r.find(end_of_target, hi, &["RETURNING"]);
    let body_end = returning.unwrap_or(hi);
    let conflict = if verb == Verb::Insert { r.conflict(main, body_end) } else { None };
    // Every name is read before one is chosen for the target.
    let met = names.met(end_of_target, hi);
    let mut taken: HashSet<String> = {
        let met = r.names.borrow();
        (lo..hi).filter(|t| met.contains(t) && !(start..end_of_target).contains(t)).filter_map(|t| r.name(t)).map(|n| n.to_lowercase()).collect()
    };
    let templates = target.outputs.iter().filter_map(|o| o.value.as_ref()).chain(&target.condition);
    let queries = templates.clone().any(|t| t.queries) || (main + 1..hi).any(|t| r.is_any(t, &["SELECT", "VALUES", "TABLE"]));
    taken.extend(templates.flat_map(|t| t.labels.iter().cloned()));
    // Rows of these names stand beside it.
    taken.extend(["old", "new", "excluded"].map(String::from));
    let label = match taken.contains(&target.relation.to_lowercase()) {
        false => target.relation.clone(),
        true => free("view_row", &taken),
    };
    let quoted = quote_ident(&label);
    let joined = match verb {
        Verb::Update => r.find(end_of_target, body_end, &["FROM"]).is_some(),
        Verb::Delete => r.is(end_of_target, "USING"),
        Verb::Insert => false,
    };
    // Alone in its statement its columns need no name before them.
    let alone = verb != Verb::Insert && !queries && !joined && label == target.relation;
    write.qualifier = (!alone).then(|| quoted.clone());
    let named = match label == target.relation {
        true => quoted.clone(),
        false => format!("{} AS {quoted}", quote_ident(&target.relation)),
    };
    write.edits.push((r.t[start].start, r.t[end_of_target - 1].end, named));

    // What is written, by the base's names.
    let mut assigned: Vec<String> = Vec::new();
    let mut updated: Vec<String> = Vec::new();
    let mut set: Vec<usize> = Vec::new();
    let mut from = end_of_target;
    if verb == Verb::Insert {
        let end = conflict.map(|c| c - 1).unwrap_or(body_end);
        from = conflict.or(returning).unwrap_or(hi);
        assigned = write.source(end_of_target, end, defaults)?;
    }
    // The columns `ON CONFLICT (…)` names stand by themselves.
    let arbiter = conflict.filter(|&c| r.paren(c + 1)).map(|c| c + 1..r.t[c + 1].mate);
    let sees = |word: &str| position(base.iter().map(String::as_str), word).is_some() || SYSTEM.contains(&word);
    let lists = returning.map(|at| r.split(at + 1, hi)).unwrap_or_default();
    for met in met.into_iter().filter(|m| m.first >= from) {
        let (begin, end) = (r.t[met.first].start, r.t[met.last].end);
        let word = r.name(met.last).unwrap_or_default();
        match met.means {
            Means::Assigned(name) => {
                let at = position(target.outputs.iter().map(|o| o.name.as_str()), &name)
                    .ok_or_else(|| ("42703", format!("column \"{}\" of relation \"{view}\" does not exist", shown(&name))))?;
                let output = &target.outputs[at];
                let column = output.column().ok_or_else(|| not_a_column(verb, view, output))?;
                if updated.iter().any(|c| c == column) && r.text(met.last + 1) != "[" {
                    // By the view's name for it, unless it has two.
                    let twice = if set.contains(&at) { output.name.as_str() } else { column };
                    return Err(("42601", format!("multiple assignments to same column \"{}\"", shown(twice))));
                }
                updated.push(column.to_string());
                set.push(at);
                write.edits.push((begin, end, quote_ident(column)));
                // The view's own default, or its type's. Where it has none the
                // new value is NULL: the table's is for an INSERT alone.
                if let Some(at) = write.default_of(met.first) {
                    let mut given = defaults.iter().chain(of_types);
                    let value = given.find(|(c, _)| is_named(c, &output.name)).map_or("NULL", |(_, value)| value.as_str());
                    write.edits.push((r.t[at].start, r.t[at].end, format!("({value})")));
                }
            }
            Means::Column { at, label: of } => {
                let output = target.outputs.get(at).ok_or_else(unread)?;
                if arbiter.as_ref().is_some_and(|a| a.contains(&met.first)) {
                    let column = output.column().ok_or_else(|| {
                        ("42P10", "there is no unique or exclusion constraint matching the ON CONFLICT specification".to_string())
                    })?;
                    write.read.insert(column.to_string());
                    write.edits.push((begin, end, quote_ident(column)));
                    continue;
                }
                let value = write.value(output, of.as_deref())?;
                write.edits.push((begin, end, value));
            }
            Means::Row { star, label: of } => {
                let whole = lists.iter().any(|&(l, h)| l == met.first && h == met.last + 1);
                if !star || !whole {
                    return Err(("0A000", format!("a row of view \"{view}\" named whole is not supported in a write of the view")));
                }
                let all = write.all(of.as_deref())?;
                write.edits.push((begin, end, all));
            }
            Means::Other { label, beside: true } if sees(&word) => {
                write.edits.push((begin, begin, format!("{}.", quote_ident(&label))));
            }
            Means::Other { .. } => {}
            Means::Missing { label, name } => {
                return Err(("42703", format!("column {label}.{} does not exist", shown(&name))));
            }
            Means::NoRelation(name) if name.eq_ignore_ascii_case(&label) || name.eq_ignore_ascii_case(&target.relation) => {
                return Err(("42P01", format!("missing FROM-clause entry for table \"{name}\"")));
            }
            Means::Nowhere if sees(&word) || word.eq_ignore_ascii_case(&label) || word.eq_ignore_ascii_case(&target.relation) => {
                return Err(("42703", format!("column \"{}\" does not exist", shown(&word))));
            }
            Means::Ambiguous => return Err(("42702", format!("column reference \"{}\" is ambiguous", shown(&word)))),
            Means::Unknown if sees(&word) || position(target.outputs.iter().map(|o| o.name.as_str()), &word).is_some() => {
                let message = format!("what \"{}\" names in this write of view \"{view}\" cannot be told; put the relation's name before it", shown(&word));
                return Err(("0A000", message));
            }
            Means::NoRelation(_) | Means::Nowhere | Means::Unknown => {}
        }
    }

    // `RETURNING`, each item under the name it had.
    if let Some(at) = returning {
        if r.is(at + 1, "WITH") && r.paren(at + 2) {
            return Err(("0A000", format!("RETURNING WITH is not supported in a write of view \"{view}\"")));
        }
        for &(l, h) in &lists {
            if l >= h {
                continue;
            }
            if h - l == 1 && r.kind(l) == Some(Kind::Star) {
                let mut items = vec![write.all(None)?];
                for relation in r.relations(lo, hi, l).unwrap_or_default().iter().filter(|m| !names.is_target(m)) {
                    items.push(format!("{}.*", quote_ident(&relation.alias)));
                }
                write.edits.push((r.t[l].start, r.t[l].end, items.join(", ")));
                continue;
            }
            if r.kind(h - 1) == Some(Kind::Star) {
                continue;
            }
            let (begin, end) = (r.t[l].start, r.t[h - 1].end);
            let named = (h - l > 2 && r.is(h - 2, "AS")) || (h - l > 1 && names.statement.is_bare_alias(h - 1));
            let changed = write.edits.iter().any(|(s, e, _)| *s >= begin && *e <= end);
            if !named && changed && let Some(name) = super::cte::stored_label(r.span(l, h)).filter(|n| n != "?column?") {
                write.edits.push((end, end, format!(" AS {}", quote_ident(&name))));
            }
        }
    }

    let reads = reads.unwrap_or(!write.read.is_empty() || !write.used.is_empty() || conflict.is_some_and(|c| r.paren(c + 1)));
    // The view's own condition stands before the statement's.
    if verb != Verb::Insert {
        let condition = r.find(end_of_target, body_end, &["WHERE"]);
        if condition.is_some_and(|w| r.is(w + 1, "CURRENT") && r.is(w + 2, "OF")) {
            return Err(("0A000", "WHERE CURRENT OF on a view is not implemented".to_string()));
        }
        if let Some(own) = &target.condition {
            let own = own.written(write.qualifier.as_deref());
            let end = r.t[body_end - 1].end;
            match condition {
                Some(w) => {
                    write.edits.push((r.t[w].end, r.t[w].end, format!(" ({own}) AND (")));
                    write.edits.push((end, end, ")".to_string()));
                }
                None => write.edits.push((end, end, format!(" WHERE {own}"))),
            }
        }
    }

    // What the view's owner is asked.
    let list = |columns: &[String]| columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ");
    let set = |columns: &[String]| columns.iter().map(|c| format!("{} = NULL", quote_ident(c))).collect::<Vec<_>>().join(", ");
    let relation = quote_ident(&target.relation);
    let asked_as = target.condition.as_ref().map(|c| c.free_label()).map(|l| quote_ident(&l));
    let q = asked_as.as_deref().unwrap_or(&relation);
    let alias = if asked_as.is_some() { format!(" AS {q}") } else { String::new() };
    let mut asked = match verb {
        Verb::Insert if assigned.is_empty() => format!("INSERT INTO {relation} DEFAULT VALUES"),
        Verb::Insert => {
            let nulls = vec!["NULL"; assigned.len()].join(", ");
            format!("INSERT INTO {relation}{alias} ({}) VALUES ({nulls})", list(&assigned))
        }
        Verb::Update => format!("UPDATE {relation}{alias} SET {}", set(&updated)),
        Verb::Delete => format!("DELETE FROM {relation}{alias}"),
    };
    if verb == Verb::Insert && !updated.is_empty() {
        asked.push_str(&format!(" ON CONFLICT DO UPDATE SET {}", set(&updated)));
    } else if verb != Verb::Insert && let Some(own) = target.condition.as_ref().filter(|own| own.queries) {
        asked.push_str(&format!(" WHERE {}", own.written(Some(q))));
    }
    let alias = if verb == Verb::Insert && assigned.is_empty() { relation.as_str() } else { q };
    if reads {
        // All that the view's query names, as PostgreSQL has it.
        let all = target.outputs.iter().filter_map(|o| o.value.as_ref()).chain(&target.condition);
        write.read.extend(all.flat_map(|t| t.columns()).map(str::to_string));
    } else {
        write.read.clear();
        write.used.clear();
    }
    let mut read: Vec<String> = write.read.iter().map(|c| format!("{alias}.{}", quote_ident(c))).collect();
    read.extend(write.used.iter().map(|t| format!("({})", t.written(Some(alias)))));
    if !read.is_empty() {
        asked.push_str(&format!(" RETURNING {}", read.join(", ")));
    }
    let edits = std::mem::take(&mut write.edits);
    Ok(Written { text: with_edits(sql, edits), verb, asked, upserts: !updated.is_empty() && verb == Verb::Insert, reads })
}

type Edit = (usize, usize, String);

fn with_edits(sql: &str, mut edits: Vec<Edit>) -> String {
    // (Stable: what is put in at one place stays in its order.)
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0;
    for (start, end, text) in edits {
        if start < copied {
            continue;
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..]);
    out
}

struct Write<'w, 'a> {
    names: &'w Names<'a>,
    view: &'w str,
    target: &'w Target,
    edits: Vec<Edit>,
    /// What stands before a column of the target.
    qualifier: Option<String>,
    /// The base's columns that are read.
    read: BTreeSet<String>,
    /// The expressions with queries that are.
    used: Vec<Template>,
}

impl Write<'_, '_> {
    /// `output` as a value, `of` being `old`, `new` or `excluded` where it is
    /// that row's.
    fn value(&mut self, output: &Output, of: Option<&str>) -> Result<String, Refusal> {
        let Some(value) = &output.value else {
            let message = format!("column \"{}\" of view \"{}\" is not supported in a write of the view", shown(&output.name), self.view);
            return Err(("0A000", message));
        };
        self.read.extend(value.columns().map(str::to_string));
        if value.queries {
            self.used.push(value.clone());
        }
        let text = value.written(of.or(self.qualifier.as_deref()));
        Ok(if output.of == Of::Computed { format!("({text})") } else { text })
    }

    /// Every column of the view, under its name.
    fn all(&mut self, of: Option<&str>) -> Result<String, Refusal> {
        let target = self.target;
        let mut items = Vec::with_capacity(target.outputs.len());
        for output in &target.outputs {
            items.push(format!("{} AS {}", self.value(output, of)?, quote_ident(&output.name)));
        }
        Ok(items.join(", "))
    }

    /// The `DEFAULT` that a `SET` list gives the column at `at`, `(a, b) =
    /// (1, DEFAULT)` too.
    fn default_of(&self, at: usize) -> Option<usize> {
        let r = &self.names.statement.reader;
        if r.text(at + 1) == "=" {
            return r.is(at + 2, "DEFAULT").then_some(at + 2);
        }
        let open = r.t[at].up;
        if open >= r.t.len() || !r.paren(open) || r.text(r.t[open].mate + 1) != "=" {
            return None;
        }
        let n = r.split(open + 1, r.t[open].mate).iter().position(|&(l, _)| l == at)?;
        let mut values = r.t[open].mate + 2;
        if r.is(values, "ROW") {
            values += 1;
        }
        if !r.paren(values) {
            return None;
        }
        let &(l, h) = r.split(values + 1, r.t[values].mate).get(n)?;
        (h == l + 1 && r.is(l, "DEFAULT")).then_some(l)
    }

    /// The columns an `INSERT` lists, or leaves unlisted, and its rows, from
    /// token `at` to `end`: the base's columns it gives values to.
    fn source(&mut self, at: usize, end: usize, defaults: &[(String, String)]) -> Result<Vec<String>, Refusal> {
        let r = &self.names.statement.reader;
        let (view, target) = (self.view, self.target);
        let unread = || ("0A000", format!("the columns this INSERT gives values to cannot be told: name them after \"{view}\""));
        let mut k = at;
        let mut listed: Option<Vec<usize>> = None;
        if r.paren(k) && !r.opens_query(k + 1) {
            let mut columns = Vec::new();
            for (l, _) in r.split(k + 1, r.t[k].mate) {
                let name = r.name(l).ok_or_else(unread)?;
                let at = position(target.outputs.iter().map(|o| o.name.as_str()), &name)
                    .ok_or_else(|| ("42703", format!("column \"{}\" of relation \"{view}\" does not exist", shown(&name))))?;
                if columns.contains(&at) {
                    return Err(("42701", format!("column \"{}\" specified more than once", shown(&name))));
                }
                columns.push(at);
            }
            listed = Some(columns);
            k = r.t[k].mate + 1;
        }
        let list_end = k;
        if r.is(k, "OVERRIDING") {
            k += 3;
        }
        if k >= end {
            return Err(("42601", "syntax error at end of input".to_string()));
        }
        // The rows it writes out, or how many columns its query has.
        let mut rows: Vec<(usize, usize)> = Vec::new();
        let nothing = r.is(k, "DEFAULT") && r.is(k + 1, "VALUES");
        let width = if nothing {
            Some(0)
        } else if r.is(k, "VALUES") {
            rows = r.split(k + 1, end);
            if !rows.iter().all(|&(l, h)| r.paren(l) && r.t[l].mate + 1 == h) {
                return Err(unread());
            }
            let width = |&(l, h): &(usize, usize)| r.split(l + 1, h - 1).len();
            let first = rows.first().map(width).ok_or_else(unread)?;
            if rows.iter().any(|row| width(row) != first) {
                return Err(("42601", "VALUES lists must all be the same length".to_string()));
            }
            Some(first)
        } else {
            r.query_columns(k, end).map(|c| c.len())
        };
        let columns = match (listed, width) {
            (Some(columns), Some(width)) if !nothing && width > columns.len() => {
                return Err(("42601", "INSERT has more expressions than target columns".to_string()));
            }
            (Some(columns), Some(width)) if !nothing && width < columns.len() => {
                return Err(("42601", "INSERT has more target columns than expressions".to_string()));
            }
            (Some(columns), _) => columns,
            (None, Some(width)) if width > target.outputs.len() => {
                return Err(("42601", "INSERT has more expressions than target columns".to_string()));
            }
            (None, Some(width)) => (0..width).collect(),
            (None, None) => return Err(unread()),
        };
        let mut out: Vec<String> = Vec::new();
        for &at in &columns {
            let output = &target.outputs[at];
            let column = output.column().ok_or_else(|| not_a_column(Verb::Insert, view, output))?;
            if out.iter().any(|c| c == column) {
                return Err(("42601", format!("multiple assignments to same column \"{}\"", shown(column))));
            }
            out.push(column.to_string());
        }
        // The view's defaults for what is left out, or left to it by the word.
        let mut added: Vec<&str> = Vec::new();
        for (name, value) in defaults {
            let Some(at) = target.outputs.iter().position(|o| is_named(&o.name, name)) else { continue };
            let Some(column) = target.outputs[at].column() else { continue };
            if let Some(n) = columns.iter().position(|c| *c == at) {
                for &(l, h) in &rows {
                    let (l, h) = r.split(l + 1, h - 1)[n];
                    if h == l + 1 && r.is(l, "DEFAULT") {
                        self.edits.push((r.t[l].start, r.t[l].end, format!("({value})")));
                    }
                }
            } else if !out.iter().any(|c| c == column) {
                out.push(column.to_string());
                added.push(value);
            }
        }
        if !out.is_empty() {
            let list = out.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ");
            let from = r.t[at - 1].end;
            self.edits.push((from, r.t[list_end - 1].end.max(from), format!(" ({list})")));
        }
        if !added.is_empty() {
            let values = added.iter().map(|v| format!("({v})")).collect::<Vec<_>>().join(", ");
            if nothing {
                self.edits.push((r.t[k].start, r.t[k + 1].end, format!("VALUES ({values})")));
            } else if rows.is_empty() {
                self.edits.push((r.t[k].start, r.t[k].start, format!("SELECT view_source.*, {values} FROM (")));
                // Two columns of one name (`SELECT id, id`) get names that tell
                // them apart.
                let given = r.query_columns(k, end).unwrap_or_default();
                let mut seen = std::collections::HashSet::new();
                let named = if given.iter().all(|c| seen.insert(c.name.as_str())) {
                    String::new()
                } else {
                    format!("({})", (1..=given.len()).map(|n| format!("view_column{n}")).collect::<Vec<_>>().join(", "))
                };
                self.edits.push((r.t[end - 1].end, r.t[end - 1].end, format!(") AS view_source{named}")));
            } else {
                for &(_, h) in &rows {
                    self.edits.push((r.t[h - 1].start, r.t[h - 1].start, format!(", {values}")));
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::super::whole_rows::Column;
    use super::*;

    fn columns(name: &str) -> Option<Vec<Column>> {
        let names: &[&str] = match name {
            "t" => &["id", "a", "b", "hid"],
            "s" => &["id", "hid", "q"],
            "v" => &["id", "aa", "b", "c"],
            _ => return None,
        };
        Some(names.iter().map(|n| Column::new(n, false)).collect())
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|n| n.to_string()).collect()
    }

    fn read(query: &str, columns_named: &[&str]) -> Result<Target, &'static str> {
        target_of(query, &names(columns_named), &columns)
    }

    const VIEW: &str = "select id, a as aa, b, a+1 as c from t where id < 3";

    fn write(sql: &str) -> Result<String, Refusal> {
        let target = read(VIEW, &["id", "aa", "b", "c"]).expect("updatable");
        rewrite(sql, "v", &target, &names(&["id", "a", "b", "hid"]), &[], &[], None, &columns).map(|w| w.text)
    }

    #[test]
    fn a_view_of_one_relation_is_written_through() {
        for (query, list) in [
            ("SELECT * FROM t", &["id", "a", "b", "hid"][..]),
            ("SELECT x.id, x.b AS z FROM public.t AS x WHERE x.a > 1 ORDER BY 1", &["id", "z"]),
            ("SELECT __v.\"id\" AS \"k\", __v.\"a\" AS \"n\" FROM (SELECT id, a FROM t) AS __v", &["k", "n"]),
            ("(SELECT id FROM ONLY t)", &["id"]),
            ("SELECT id, (SELECT max(q) FROM s) AS m FROM t", &["id", "m"]),
            ("SELECT i, j FROM t x(i, j)", &["i", "j"]),
        ] {
            let target = read(query, list).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert_eq!(target.relation, "t", "{query}");
            assert!(target.takes_values(), "{query}");
        }
        let wrapped = read("SELECT __v.\"id\" AS \"k\", __v.\"a\" AS \"n\" FROM (SELECT id, a FROM t) AS __v", &["k", "n"]).unwrap();
        assert_eq!(wrapped.outputs.iter().map(|o| (o.name.as_str(), o.column())).collect::<Vec<_>>(), [("k", Some("id")), ("n", Some("a"))]);
        assert!(!read("SELECT a + 1 AS x FROM t", &["x"]).unwrap().takes_values());
    }

    #[test]
    fn an_expression_is_read_back_from_its_probe() {
        let mut target = read("SELECT id FROM t WHERE a IN (SELECT q FROM s WHERE s.id = b)", &["id"]).unwrap();
        let condition = target.condition.as_mut().unwrap();
        let before = condition.written(Some("x"));
        assert_eq!(before, "x.\"a\" IN (SELECT q FROM s WHERE s.id = x.\"b\")");
        let probe = condition.probe().unwrap();
        assert!(condition.read_back(&probe.replace("FROM s", "FROM (SELECT * FROM s) AS s")));
        assert_eq!(condition.written(Some("x")), before.replace("FROM s", "FROM (SELECT * FROM s) AS s"));
        assert!(!condition.read_back("VALUES (1)"));
        assert!(read("SELECT id FROM t WHERE a > 1", &["id"]).unwrap().condition.unwrap().probe().is_none());
    }

    #[test]
    fn a_name_its_queries_use_is_told() {
        let target = read("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s m WHERE m.id = t.id)", &["id"]).unwrap();
        let condition = target.condition.unwrap();
        assert_eq!(condition.written(Some("x")), "EXISTS (SELECT 1 FROM s m WHERE m.id = x.\"id\")");
        assert!(condition.calls_something("m") && condition.calls_something("\"M\"") && !condition.calls_something("x"));
    }

    #[test]
    fn a_condition_is_one_over_what_the_view_under_it_reads() {
        // The names of two columns changed about, and one computed.
        let low = read("SELECT a AS b, b AS a, a + 1 AS id FROM t", &["b", "a", "id"]).unwrap();
        let over = |query: &str| {
            let high = read(query, &["a"]).unwrap().condition.unwrap();
            high.over(&low).map(|c| c.written(Some("x")))
        };
        assert_eq!(over("SELECT a FROM t WHERE a > 1 AND b < 5").as_deref(), Some("x.\"b\" > 1 AND x.\"a\" < 5"));
        assert_eq!(over("SELECT a FROM t WHERE id * 2 > 1").as_deref(), Some("(x.\"a\" + 1) * 2 > 1"));
        assert_eq!(
            over("SELECT a FROM t WHERE a IN (SELECT q FROM s WHERE s.id = t.id)").as_deref(),
            Some("x.\"b\" IN (SELECT q FROM s WHERE s.id = (x.\"a\" + 1))")
        );
        // One the view has not.
        assert_eq!(over("SELECT a FROM t WHERE hid > 1"), None);
        // A query of the column's own keeps its labels.
        let low = read("SELECT id, (SELECT max(q) FROM s AS view_row) AS a FROM t", &["id", "a"]).unwrap();
        let held = read("SELECT id FROM t WHERE a > 1", &["id"]).unwrap().condition.unwrap().over(&low).unwrap();
        assert!(held.queries);
        assert_eq!(held.free_label(), "view_row_1");
    }

    #[test]
    fn a_collation_is_no_column() {
        let target = read("SELECT a AS c, b FROM t", &["c", "b"]).unwrap();
        // (This view's own columns.)
        let columns = |name: &str| match name {
            "v" => Some(["c", "b"].iter().map(|n| Column::new(n, false)).collect()),
            _ => columns(name),
        };
        let of = |sql: &str| rewrite(sql, "v", &target, &names(&["id", "a", "b", "hid"]), &[], &[], None, &columns).map(|w| w.text);
        assert_eq!(
            of("UPDATE v SET c = 1 WHERE b COLLATE \"C\" < 'x' AND c = 2").unwrap(),
            "UPDATE \"t\" SET \"a\" = 1 WHERE \"b\" COLLATE \"C\" < 'x' AND \"a\" = 2"
        );
    }

    #[test]
    fn a_view_of_more_is_not() {
        for (query, why) in [
            ("SELECT DISTINCT a FROM t", DISTINCT),
            ("SELECT a FROM t GROUP BY a", GROUP),
            ("SELECT 1 AS a FROM t HAVING true", HAVING),
            ("SELECT a FROM t LIMIT 1", LIMIT),
            ("SELECT a FROM t OFFSET 1", LIMIT),
            ("SELECT a FROM t UNION SELECT q FROM s", SETS),
            ("SELECT max(a) AS a FROM t", AGGREGATES),
            ("SELECT row_number() OVER () AS a FROM t", WINDOWS),
            ("SELECT generate_series(1, 2) AS a FROM t", RETURNS_SETS),
            ("SELECT t.a FROM t, s", MANY),
            ("SELECT t.a FROM t JOIN s ON true", MANY),
            ("SELECT 1 AS a", MANY),
            ("SELECT a FROM (SELECT a FROM t) x", MANY),
            ("SELECT a FROM generate_series(1, 3) a", MANY),
            ("VALUES (1)", MANY),
            ("SELECT a FROM t TABLESAMPLE system(50)", SAMPLE),
            ("SELECT a FROM nowhere", MANY),
        ] {
            assert_eq!(read(query, &["a"]).err(), Some(why), "{query}");
        }
    }

    #[test]
    fn a_write_names_the_tables_columns() {
        for (sql, expected) in [
            ("UPDATE v SET aa = aa + 1 WHERE b = 'x'", "UPDATE \"t\" SET \"a\" = \"a\" + 1 WHERE (\"id\" < 3) AND ( \"b\" = 'x')"),
            ("DELETE FROM v", "DELETE FROM \"t\" WHERE \"id\" < 3"),
            ("DELETE FROM v WHERE c = 1 OR v.id = 2;", "DELETE FROM \"t\" WHERE (\"id\" < 3) AND ( (\"a\"+1) = 1 OR \"id\" = 2);"),
            ("UPDATE v x SET b = 'aa' RETURNING x.c, aa", "UPDATE \"t\" SET \"b\" = 'aa' WHERE \"id\" < 3 RETURNING (\"a\"+1) AS \"c\", \"a\" AS \"aa\""),
            ("INSERT INTO v VALUES (1, 2)", "INSERT INTO \"t\" (\"id\", \"a\") VALUES (1, 2)"),
            ("INSERT INTO v (aa, id) SELECT aa, id FROM v", "INSERT INTO \"t\" (\"a\", \"id\") SELECT aa, id FROM v"),
            ("INSERT INTO v DEFAULT VALUES", "INSERT INTO \"t\" DEFAULT VALUES"),
            (
                "INSERT INTO v (id, aa) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET aa = excluded.aa + v.aa WHERE excluded.c > 1",
                "INSERT INTO \"t\" (\"id\", \"a\") VALUES (1, 2) ON CONFLICT (\"id\") DO UPDATE SET \"a\" = excluded.\"a\" + \"t\".\"a\" \
                 WHERE (excluded.\"a\"+1) > 1",
            ),
            (
                "UPDATE v SET aa = q FROM s WHERE v.id = s.id AND hid = 1",
                "UPDATE \"t\" SET \"a\" = q FROM s WHERE (\"t\".\"id\" < 3) AND ( \"t\".\"id\" = s.id AND \"s\".hid = 1)",
            ),
            (
                "UPDATE v SET aa = 1 WHERE id IN (SELECT id FROM s WHERE hid = aa)",
                "UPDATE \"t\" SET \"a\" = 1 WHERE (\"t\".\"id\" < 3) AND ( \"t\".\"id\" IN (SELECT id FROM s WHERE hid = \"t\".\"a\"))",
            ),
        ] {
            assert_eq!(write(sql).as_deref(), Ok(expected), "{sql}");
        }
    }

    #[test]
    fn what_the_view_does_not_show_is_not_there() {
        for (sql, code) in [
            ("UPDATE v SET aa = 1 WHERE hid = 1", "42703"),
            ("UPDATE v SET aa = 1 WHERE a = 1", "42703"),
            ("UPDATE v SET aa = 1 WHERE v.hid = 1", "42703"),
            ("UPDATE v SET aa = 1 WHERE t.id = 1", "42P01"),
            ("UPDATE v SET aa = 1 RETURNING ctid", "42703"),
            ("UPDATE v SET hid = 1", "42703"),
            ("INSERT INTO v (id, hid) VALUES (1, 1)", "42703"),
            ("INSERT INTO v (id) VALUES (1) ON CONFLICT (hid) DO NOTHING", "42703"),
            ("UPDATE v SET c = 1", "0A000"),
            ("INSERT INTO v VALUES (1, 2, 'x', 4)", "0A000"),
            ("INSERT INTO v VALUES (1, 2, 'x', 4, 5)", "42601"),
            ("UPDATE v SET aa = 1 WHERE v IS NOT NULL", "0A000"),
            ("UPDATE v SET aa = 1 FROM s WHERE id = 1", "42702"),
            ("UPDATE v SET aa = 1 FROM unknown_one u WHERE aa = 1", "0A000"),
        ] {
            assert_eq!(write(sql).map_err(|e| e.0), Err(code), "{sql}");
        }
    }

    #[test]
    fn a_views_defaults_stand_in_for_what_is_left_out() {
        let target = read(VIEW, &["id", "aa", "b", "c"]).unwrap();
        let of = |sql: &str| {
            let defaults = [("b".to_string(), "'vb'".to_string())];
            // (A domain's, for a SET alone.)
            let of_types = [("id".to_string(), "42".to_string())];
            rewrite(sql, "v", &target, &names(&["id", "a", "b", "hid"]), &defaults, &of_types, None, &columns).unwrap().text
        };
        assert_eq!(of("INSERT INTO v (id) VALUES (1), (2)"), "INSERT INTO \"t\" (\"id\", \"b\") VALUES (1, ('vb')), (2, ('vb'))");
        assert_eq!(of("INSERT INTO v (id, b) VALUES (1, DEFAULT)"), "INSERT INTO \"t\" (\"id\", \"b\") VALUES (1, ('vb'))");
        assert_eq!(of("INSERT INTO v DEFAULT VALUES"), "INSERT INTO \"t\" (\"b\") VALUES (('vb'))");
        assert_eq!(
            of("INSERT INTO v (id) SELECT q FROM s"),
            "INSERT INTO \"t\" (\"id\", \"b\") SELECT view_source.*, ('vb') FROM (SELECT q FROM s) AS view_source"
        );
        assert_eq!(
            of("INSERT INTO v (id, aa) SELECT q, q FROM s"),
            "INSERT INTO \"t\" (\"id\", \"a\", \"b\") SELECT view_source.*, ('vb') FROM (SELECT q, q FROM s) AS view_source(view_column1, view_column2)"
        );
        assert_eq!(of("UPDATE v SET b = DEFAULT"), "UPDATE \"t\" SET \"b\" = ('vb') WHERE \"id\" < 3");
        assert_eq!(of("UPDATE v SET id = DEFAULT"), "UPDATE \"t\" SET \"id\" = (42) WHERE \"id\" < 3");
        assert_eq!(of("INSERT INTO v (id) VALUES (DEFAULT)"), "INSERT INTO \"t\" (\"id\", \"b\") VALUES (DEFAULT, ('vb'))");
        assert_eq!(of("UPDATE v SET aa = DEFAULT"), "UPDATE \"t\" SET \"a\" = (NULL) WHERE \"id\" < 3");
    }

    #[test]
    fn the_owner_is_asked_for_what_is_written_and_read() {
        let target = read(VIEW, &["id", "aa", "b", "c"]).unwrap();
        let asked = |sql: &str| rewrite(sql, "v", &target, &names(&["id", "a", "b", "hid"]), &[], &[], None, &columns).unwrap().asked;
        assert_eq!(asked("INSERT INTO v VALUES (1, 2)"), "INSERT INTO \"t\" AS \"view_row\" (\"id\", \"a\") VALUES (NULL, NULL)");
        assert_eq!(
            asked("UPDATE v SET b = 'x' WHERE c = 1"),
            "UPDATE \"t\" AS \"view_row\" SET \"b\" = NULL RETURNING \"view_row\".\"a\", \"view_row\".\"b\", \"view_row\".\"id\""
        );
        assert_eq!(asked("DELETE FROM v"), "DELETE FROM \"t\" AS \"view_row\"");
    }
}
