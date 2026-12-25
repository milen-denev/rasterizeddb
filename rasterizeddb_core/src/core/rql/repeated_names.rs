//! A derived table or a `WITH` query that calls two of its columns the same:
//! `SELECT * FROM (SELECT a.id, b.id FROM a JOIN b ON …) q`, `SELECT * FROM r,
//! unnest(r.a, r.b)`.
//!
//! PostgreSQL keeps both and refuses only a name that may mean either (42702).
//! A relation here holds a name once, so the second is written with a name of
//! its own (`id__again2`), each `*` that shows it is written out with the name
//! it had, and a reference to the name is refused as PostgreSQL refuses it.
//! What cannot be told for certain is left as written, which is refused where
//! the relation is made (`cte::refuse_repeated_labels`).

use std::collections::HashMap;

use super::whole_rows::{
    CLAUSES, Column, ColumnsOf, Kind, NO_ALIAS, NONE, Reader, Relation, Text, after_quantifier, identifier, is_temporary, with_edits,
};
use crate::core::database::Database;
use crate::core::sql_scan::contains_ignore_ascii_case;

/// Between a repeated name and its place in the list.
const AGAIN: &str = "__again";
/// What an unnamed column is called beside it, to be shown by a name.
const UNNAMED: &str = "unnamed";

/// What PostgreSQL calls the column `name`.
pub(super) fn written(name: &str) -> &str {
    match name.rsplit_once(AGAIN) {
        Some((own, place)) if !place.is_empty() && place.bytes().all(|b| b.is_ascii_digit()) => {
            if own == UNNAMED { "?column?" } else { own }
        }
        _ => name,
    }
}

/// The most entries PostgreSQL takes in a select list. Stars that double the
/// columns at each level are refused here, and not written out first.
const MOST_ENTRIES: usize = 1664;

type Edit = (usize, usize, String);
/// The columns, under the names they have now, of the relations that start at
/// these tokens.
pub(super) type Known = HashMap<usize, Vec<Column>>;

pub(super) enum Stop {
    /// PostgreSQL's refusal, mostly 42702.
    Refused(&'static str, String),
    Unsure,
}

/// A `SELECT`, `UPDATE` or `DELETE` and what it reads.
struct Scope {
    /// Its first token, and the end of the branch it is.
    at: usize,
    hi: usize,
    /// The bounds around it.
    level: (usize, usize),
    /// Its select or `RETURNING` list, and its `FROM` list.
    list: Option<(usize, usize)>,
    from: Option<(usize, usize)>,
    /// A branch of a set operation, whose `ORDER BY` is not its own.
    branch: bool,
    relations: Vec<Relation>,
}

/// The statement with those columns told apart; `None` when it has none.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Result<Option<String>, (&'static str, String)> {
    // MySQL and SQL Server refuse the repeated name itself.
    if !may_have_one(sql) || crate::core::statement_clock::front_end() {
        return Ok(None);
    }
    let columns_of = |name: &str| -> Option<Vec<Column>> {
        if is_temporary(name) {
            return None;
        }
        let view = database.schema_view(name)?;
        let fields = crate::core::rql::nullable::visible_fields(&view.schema().fields);
        Some(fields.iter().map(|f| Column::new(&f.name, false)).collect())
    };
    let out = rewrite(sql, &columns_of)?;
    if out.is_some() {
        // A `*` is the columns its table has now.
        super::whole_rows::note_written();
    }
    Ok(out)
}

fn may_have_one(sql: &str) -> bool {
    super::item_names::holds_named_query(sql.as_bytes()) || several_arrays(sql) || super::merge_join::may_be_one(sql)
}

/// Whether `unnest(` of more than one argument may be in the text, not yet
/// written here.
fn several_arrays(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, b"unnest") && sql.contains(',') && !contains_ignore_ascii_case(sql, b"unnest_1")
}

fn rewrite(sql: &str, columns_of: ColumnsOf<'_>) -> Result<Option<String>, (&'static str, String)> {
    let mut out: Option<String> = None;
    // They nest: each round writes one relation, wherever it is read.
    for _ in 0..64 {
        let next = {
            let current = out.as_deref().unwrap_or(sql);
            let Some(text) = Text::new(current) else { break };
            let reader = Reader::new(text, columns_of);
            let round = match super::merge_join::may_be_one(current).then(|| super::merge_join::edits(&reader, columns_of)) {
                Some(Ok(edits)) if edits.is_empty() && reader.is(0, "MERGE") => break,
                Some(Ok(edits)) if edits.is_empty() => one_round(&reader),
                Some(edits) => edits,
                None => one_round(&reader),
            };
            match round {
                Ok(edits) if edits.is_empty() => break,
                Ok(edits) => with_edits(current, edits),
                Err(Stop::Refused(code, message)) => return Err((code, message)),
                Err(Stop::Unsure) => break,
            }
        };
        out = Some(next);
    }
    Ok(out)
}

fn one_round(r: &Reader<'_>) -> Result<Vec<Edit>, Stop> {
    let scopes: Vec<Scope> = (0..r.t.len()).filter_map(|i| scope(r, i)).collect();
    if several_arrays(r.sql) {
        let known: Known = scopes.iter().flat_map(|s| &s.relations).filter_map(|x| Some((x.start, arrays_of(r, x)?))).collect();
        let edits = outside(r, &scopes, &known)?;
        if !edits.is_empty() {
            return Ok(edits);
        }
    }
    let too_many = |c: &Vec<Column>| c.len() > MOST_ENTRIES && repeats(c);
    if scopes.iter().flat_map(|s| &s.relations).any(|x| !x.function && x.table.is_none() && x.columns.as_ref().is_some_and(too_many)) {
        return Err(Stop::Refused("54011", format!("target lists can have at most {MOST_ENTRIES} entries")));
    }
    let mut stop = None;
    let mut tried: Vec<(usize, usize)> = Vec::new();
    for found in scopes.iter().flat_map(|s| &s.relations) {
        if found.function || found.table.is_some() || !found.columns.as_ref().is_some_and(|c| repeats(c)) {
            continue;
        }
        let query = match found.open {
            NONE => match with_query(r, found) {
                Some(query) => query,
                None => continue,
            },
            open => (open + 1, r.t[open].mate),
        };
        if tried.contains(&query) {
            continue;
        }
        tried.push(query);
        match one_query(r, &scopes, query, found) {
            Ok(edits) => return Ok(edits),
            Err(Stop::Unsure) => stop = Some(Stop::Unsure),
            Err(refused) => return Err(refused),
        }
    }
    stop.map_or(Ok(Vec::new()), Err)
}

fn repeats(columns: &[Column]) -> bool {
    let mut seen = std::collections::HashSet::new();
    columns.iter().any(|c| !seen.insert(c.name.as_str()))
}

/// The columns of `unnest(a, b)` with no list of names, which are all called
/// `unnest` (the second is `unnest_1` here, `table_functions`).
fn arrays_of(r: &Reader<'_>, x: &Relation) -> Option<Vec<Column>> {
    let mut i = x.start;
    while r.is_any(i, &["LATERAL"]) {
        i += 1;
    }
    if !x.function || !r.is(i, "unnest") || !r.paren(i + 1) {
        return None;
    }
    let mate = r.t[i + 1].mate;
    let arrays = r.split(i + 2, mate).len();
    let mut columns: Vec<Column> = (0..arrays)
        .map(|n| match n {
            0 => Column::new("unnest", false),
            n => Column::new(&format!("unnest_{n}"), false).keyed("unnest"),
        })
        .collect();
    i = mate + 1;
    if r.is(i, "WITH") && r.is(i + 1, "ORDINALITY") {
        columns.push(Column::new("ordinality", false));
        i += 2;
    }
    (arrays > 1 && !names_listed(r, i)).then_some(columns)
}

/// Whether the alias at `i`, if there is one, has a list of names.
fn names_listed(r: &Reader<'_>, i: usize) -> bool {
    let i = if r.is(i, "AS") { i + 1 } else { i };
    matches!(r.kind(i), Some(Kind::Word | Kind::Quoted)) && !r.is_any(i, NO_ALIAS) && r.paren(i + 1)
}

/// The scope of the statement whose first word is token `i`.
fn scope(r: &Reader<'_>, i: usize) -> Option<Scope> {
    let writes = r.is_any(i, &["UPDATE", "DELETE"]);
    if !writes && !r.is(i, "SELECT") {
        return None;
    }
    let (lo, all, _) = r.levels(i).into_iter().next()?;
    if writes && r.main(lo, all).is_none_or(|(_, main)| main != i) {
        return None;
    }
    let mut hi = all;
    let (mut list, mut from, mut branch) = (None, None, false);
    if writes {
        let returning = r.find(i, hi, &["RETURNING"]);
        list = returning.map(|at| (at + 1, hi));
        let end = r.find(i, hi, &["WHERE"]).or(returning).unwrap_or(hi);
        let word = if r.is(i, "UPDATE") { "FROM" } else { "USING" };
        from = r.find(i + 1, end, &[word]).map(|at| (at + 1, end));
    } else {
        const OPERATORS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];
        if let Some(at) = r.find(i + 1, hi, OPERATORS) {
            hi = at;
            branch = true;
        }
        branch |= r.find(lo, i, OPERATORS).is_some();
        // What an INSERT says after its query.
        if let Some(at) = r.find(i + 1, hi, &["RETURNING"]) {
            hi = at;
        }
        let mut at = i + 1;
        while let Some(on) = r.find(at, hi, &["ON"]) {
            if r.is(on + 1, "CONFLICT") {
                hi = on;
            }
            at = on + 1;
        }
        let first = after_quantifier(r, i + 1);
        let last = r.find(first, hi, CLAUSES).unwrap_or(hi);
        list = Some((first, last));
        if let Some(at) = r.find(first, hi, &["FROM"]) {
            from = Some((at + 1, r.find(at + 1, hi, CLAUSES).unwrap_or(hi)));
        }
    }
    let relations = r.relations(lo, all, i)?;
    Some(Scope { at: i, hi, level: (lo, all), list, from, branch, relations })
}

/// The bounds of the `WITH` query that `found` reads by its name; `None`
/// where that is not certain, or it names itself.
fn with_query(r: &Reader<'_>, found: &Relation) -> Option<(usize, usize)> {
    let name = r.name(found.start)?;
    let mut all: Vec<(usize, usize, bool, bool)> = Vec::new();
    for i in (0..r.t.len()).filter(|&i| r.is(i, "WITH")) {
        let Some((lo, hi, _)) = r.levels(i).into_iter().next() else { continue };
        for w in r.with_queries(lo, hi).map(|(with, _)| with).unwrap_or_default() {
            if w.name == name && !all.iter().any(|a| a.0 == w.lo) {
                all.push((w.lo, w.hi, w.recursive, w.names.is_some()));
            }
        }
    }
    let [(lo, hi, recursive, listed)] = all.as_slice() else { return None };
    let names_itself = *recursive && (*lo..*hi).any(|i| r.name(i).as_deref() == Some(name.as_str()));
    // (`TABLE q` has no list to write out.)
    let whole = (1..r.t.len()).any(|i| r.is(i - 1, "TABLE") && r.name(i).as_deref() == Some(name.as_str()));
    (!listed && !names_itself && !whole).then_some((*lo, *hi))
}

/// The edits for the query in `query`, read as `found` and maybe elsewhere.
fn one_query(r: &Reader<'_>, scopes: &[Scope], query: (usize, usize), found: &Relation) -> Result<Vec<Edit>, Stop> {
    let columns = r.query_columns(query.0, query.1).ok_or(Stop::Unsure)?;
    let own = |x: &Relation| match x.open {
        NONE => x.table.is_none() && !x.function && found.open == NONE && r.name(x.start) == r.name(found.start),
        open => open + 1 == query.0,
    };
    let mut called: Vec<Column> = Vec::with_capacity(columns.len());
    for (n, c) in columns.iter().enumerate() {
        let name = if c.key == "?column?" {
            format!("{UNNAMED}{AGAIN}{}", n + 1)
        } else if columns[..n].iter().any(|before| before.name == c.name) {
            format!("{}{AGAIN}{}", c.name, n + 1)
        } else {
            c.name.clone()
        };
        called.push(c.clone().named(name));
    }
    let mut known = Known::new();
    for x in scopes.iter().flat_map(|s| &s.relations).filter(|x| own(x)) {
        // `(…) q (a)`: the rest keep their names.
        let after = if x.open == NONE { x.start + 1 } else { query.1 + 1 };
        if names_listed(r, after) {
            return Err(Stop::Unsure);
        }
        known.insert(x.start, called.clone());
    }
    // One in a query not read here would show the new names.
    if found.open == NONE && (0..r.t.len()).any(|i| r.is(i, "SELECT") && !scopes.iter().any(|s| s.at == i)) {
        return Err(Stop::Unsure);
    }
    let mut edits = outside(r, scopes, &known)?;
    edits.extend(inside(r, query, &columns, &called)?);
    Ok(edits)
}

/// The edits of the query's own list, which give its columns `called` where
/// they were `columns`.
fn inside(r: &Reader<'_>, (mut lo, mut hi): (usize, usize), columns: &[Column], called: &[Column]) -> Result<Vec<Edit>, Stop> {
    let mut main = r.main(lo, hi).ok_or(Stop::Unsure)?.1;
    // The first branch names a set operation's columns.
    while r.paren(main) {
        (lo, hi) = (main + 1, r.t[main].mate);
        main = r.main(lo, hi).ok_or(Stop::Unsure)?.1;
    }
    let (from, to) = if r.is(main, "SELECT") {
        let from = after_quantifier(r, main + 1);
        (from, r.find(from, hi, CLAUSES).unwrap_or(hi))
    } else if r.is(main, "MERGE") {
        return Err(Stop::Unsure);
    } else {
        (r.find(main, hi, &["RETURNING"]).ok_or(Stop::Unsure)? + 1, hi)
    };
    let mut edits = Vec::new();
    let mut n = 0;
    // What each column reads.
    let mut reads: Vec<String> = Vec::with_capacity(columns.len());
    for (l, h) in r.split(from, to) {
        if l >= h {
            return Err(Stop::Unsure);
        }
        if is_star(r, l, h) {
            let relations = r.relations(lo, hi, from).ok_or(Stop::Unsure)?;
            let shown = if h - l == 1 {
                let list = r.find(to, hi, &["FROM"]).ok_or(Stop::Unsure)?;
                let end = r.find(list + 1, hi, CLAUSES).unwrap_or(hi);
                star(r, &relations, (list + 1, end), &Known::new())?
            } else {
                let label = r.name(h - 3).ok_or(Stop::Unsure)?;
                columns_shown(relations.iter().find(|x| x.alias == label).ok_or(Stop::Unsure)?, &Known::new())?
            };
            let names = called.get(n..n + shown.len()).ok_or(Stop::Unsure)?;
            if names != &columns[n..n + shown.len()] {
                // A relation with such columns of its own goes first.
                if shown.iter().any(|(_, c)| c.key == "?column?") || repeats_shown(&shown) {
                    return Err(Stop::Unsure);
                }
                let items: Vec<String> = shown.iter().zip(names).map(|((text, _), c)| format!("{text} AS {}", identifier(&c.name))).collect();
                edits.push((r.t[l].start, r.t[h - 1].end, items.join(", ")));
            }
            n += shown.len();
            reads.extend(shown.into_iter().map(|(text, _)| text));
            continue;
        }
        let (old, new) = (columns.get(n).ok_or(Stop::Unsure)?, &called[n]);
        let last = h - 1;
        let ends_a_value = |i: usize| match r.kind(i) {
            Some(Kind::Word | Kind::Quoted | Kind::Close) => true,
            Some(Kind::Other) => r.text(i).starts_with(|c: char| c == '\'' || c == '$' || c.is_ascii_digit()),
            _ => false,
        };
        let alias = last > l && r.name(last).as_deref() == Some(old.name.as_str()) && ends_a_value(last - 1);
        reads.push(r.span(l, if !alias { h } else if r.is(last - 1, "AS") { last - 1 } else { last }).to_string());
        if old.name != new.name {
            match alias {
                true => edits.push((r.t[last].start, r.t[last].end, identifier(&new.name))),
                false => edits.push((r.t[last].end, r.t[last].end, format!(" AS {}", identifier(&new.name)))),
            }
        }
        n += 1;
    }
    if n != columns.len() {
        return Err(Stop::Unsure);
    }
    if let Some(name) = sorted_by_either(r, main, hi, columns, &reads) {
        return Err(Stop::Refused("42702", format!("ORDER BY \"{name}\" is ambiguous")));
    }
    Ok(edits)
}

/// The name of two of `columns`, which are what `reads` says, that the query
/// at `main` is sorted by: renamed, the first would be taken.
fn sorted_by_either(r: &Reader<'_>, main: usize, hi: usize, columns: &[Column], reads: &[String]) -> Option<String> {
    let order = r.find(main, hi, &["ORDER"]).filter(|&at| r.is(at + 1, "BY"))?;
    let end = r.find(order + 2, hi, &["LIMIT", "OFFSET", "FETCH", "FOR"]).unwrap_or(hi);
    // (`id` may be the same column as `a.id`, which is not told here.)
    let differ = |a: &str, b: &str| match (a.rsplit_once('.'), b.rsplit_once('.')) {
        (Some(_), Some(_)) => a != b,
        (_, _) => a.rsplit('.').next() != b.rsplit('.').next(),
    };
    r.split(order + 2, end).into_iter().find_map(|(l, h)| {
        let alone = h == l + 1 || r.is_any(l + 1, &["ASC", "DESC", "NULLS"]);
        let name = r.name(l).filter(|_| alone)?;
        let mut of_it = columns.iter().zip(reads).filter(|(c, _)| c.name == name).map(|(_, read)| read);
        let first = of_it.next()?;
        of_it.any(|read| differ(first, read)).then_some(name)
    })
}

pub(super) fn is_star(r: &Reader<'_>, l: usize, h: usize) -> bool {
    r.kind(h - 1) == Some(Kind::Star) && (h - l == 1 || (h - l >= 3 && r.kind(h - 2) == Some(Kind::Dot)))
}

fn repeats_shown(shown: &[(String, Column)]) -> bool {
    let mut seen = std::collections::HashSet::new();
    shown.iter().any(|(text, _)| !seen.insert(text.as_str()))
}

/// The columns `x.*` shows, each as it is read.
fn columns_shown(x: &Relation, known: &Known) -> Result<Vec<(String, Column)>, Stop> {
    let columns = known.get(&x.start).or(x.columns.as_ref()).ok_or(Stop::Unsure)?;
    Ok(columns.iter().map(|c| (format!("{}.{}", identifier(&x.alias), identifier(&c.name)), c.clone())).collect())
}

/// The columns a bare `*` shows of the `FROM` list in `from`.
pub(super) fn star(r: &Reader<'_>, relations: &[Relation], from: (usize, usize), known: &Known) -> Result<Vec<(String, Column)>, Stop> {
    if r.find(from.0, from.1, &["USING", "NATURAL"]).is_some() {
        return merged_star(r, from, known).ok_or(Stop::Unsure);
    }
    let mut out = Vec::new();
    for x in relations {
        out.extend(columns_shown(x, known)?);
        if out.len() > super::whole_rows::MOST_COLUMNS {
            return Err(Stop::Unsure);
        }
    }
    Ok(out)
}

/// [`star`] where a join merges columns, which come first, once, and are read
/// by their bare name (`whole_rows::Reader::joined_columns`).
fn merged_star(r: &Reader<'_>, (lo, hi): (usize, usize), known: &Known) -> Option<Vec<(String, Column)>> {
    let mut out: Vec<(String, Column)> = Vec::new();
    let mut left: Vec<(String, Column)> = Vec::new();
    let (mut wanted, mut natural) = (true, false);
    let mut i = lo;
    while i < hi {
        if r.kind(i) == Some(Kind::Comma) {
            out.append(&mut left);
            (wanted, natural) = (true, false);
            i += 1;
        } else if r.joins(i) {
            natural |= r.is(i, "NATURAL");
            wanted |= r.is(i, "JOIN");
            i += 1;
        } else if wanted {
            let mut read = Vec::new();
            i = r.item(i, &mut read, false)?;
            let [relation] = read.as_slice() else { return None };
            let right = columns_shown(relation, known).ok()?;
            let merged: Vec<String> = if natural {
                left.iter().filter(|(_, c)| right.iter().any(|(_, d)| d.name == c.name)).map(|(_, c)| c.name.clone()).collect()
            } else if r.is(i, "USING") && r.paren(i + 1) {
                let names = r.split(i + 2, r.t[i + 1].mate).into_iter().map(|(l, _)| r.name(l)).collect::<Option<Vec<_>>>()?;
                i = r.t[i + 1].mate + 1;
                names
            } else {
                Vec::new()
            };
            let mut both = Vec::with_capacity(left.len() + right.len());
            for name in &merged {
                let (_, column) = left.iter().find(|(_, c)| c.name == *name)?;
                both.push((identifier(name), column.clone()));
            }
            both.extend(left.drain(..).chain(right).filter(|(_, c)| !merged.contains(&c.name)));
            left = both;
            (wanted, natural) = (false, false);
        } else {
            i = r.next(i);
        }
    }
    out.append(&mut left);
    Some(out)
}

/// The list `shown` as a select list has it, each under the name PostgreSQL
/// gives it.
fn as_items(shown: &[(String, Column)]) -> String {
    let items: Vec<String> = shown.iter().map(|(text, c)| format!("{text} AS {}", identifier(&c.key))).collect();
    items.join(", ")
}

/// The edits of what reads the relations `known`: each `*` that shows one is
/// written out. Refused where a name that two of its columns had is read.
fn outside(r: &Reader<'_>, scopes: &[Scope], known: &Known) -> Result<Vec<Edit>, Stop> {
    let mut edits = Vec::new();
    for scope in scopes {
        let mine: Vec<&Relation> = scope.relations.iter().filter(|x| known.contains_key(&x.start)).collect();
        if mine.is_empty() {
            continue;
        }
        let mut names: Vec<&str> = Vec::new();
        for x in &mine {
            let columns = &known[&x.start];
            names.extend(
                columns.iter().enumerate().filter(|(n, c)| c.key != "?column?" && columns[..*n].iter().any(|b| b.key == c.key)).map(|(_, c)| c.key.as_str()),
            );
        }
        merges(r, scope, &mine, known, &names)?;
        let mut starred = false;
        if let Some((from, to)) = scope.list {
            for (l, h) in r.split(from, to) {
                if h != l + 1 || r.kind(l) != Some(Kind::Star) {
                    continue;
                }
                starred = true;
                let list = scope.from.ok_or(Stop::Unsure)?;
                let text = if r.find(list.0, list.1, &["USING", "NATURAL"]).is_some() {
                    as_items(&star(r, &scope.relations, list, known)?)
                } else {
                    let mut items = Vec::new();
                    for (n, x) in scope.relations.iter().enumerate() {
                        if x.alias.is_empty() || scope.relations[..n].iter().any(|b| b.alias == x.alias) {
                            return Err(Stop::Unsure);
                        }
                        items.push(match known.contains_key(&x.start) {
                            true => as_items(&columns_shown(x, known)?),
                            false => format!("{}.*", identifier(&x.alias)),
                        });
                    }
                    items.join(", ")
                };
                edits.push((r.t[l].start, r.t[l].end, text));
            }
        }
        for i in scope.at + 1..scope.hi {
            match r.kind(i) {
                Some(Kind::Star) if i >= 2 && r.kind(i - 1) == Some(Kind::Dot) => {
                    let Some(label) = r.name(i - 2) else { continue };
                    let Some(x) = mine.iter().find(|x| x.alias == label) else { continue };
                    if r.kind(i.wrapping_sub(3)) != Some(Kind::Dot) && is_item(r, i - 2) && r.relation(&label, i - 2, false).is_some_and(|f| f.start == x.start) {
                        edits.push((r.t[i - 2].start, r.t[i].end, as_items(&columns_shown(x, known)?)));
                        starred |= r.t[i].up == r.t[scope.at].up;
                    }
                }
                Some(Kind::Word | Kind::Quoted) => {
                    let Some(name) = r.name(i).filter(|n| names.contains(&n.as_str())) else { continue };
                    if let Some(message) = read_as_either(r, scope, &mine, known, i, &name, starred)? {
                        return Err(Stop::Refused("42702", message));
                    }
                }
                _ => {}
            }
        }
    }
    Ok(edits)
}

/// Whether the item of a select or `RETURNING` list starts at token `i`.
fn is_item(r: &Reader<'_>, i: usize) -> bool {
    let starts = i.checked_sub(1).is_some_and(|before| match r.kind(before) {
        Some(Kind::Comma) => true,
        Some(Kind::Word) => r.is_any(before, &["SELECT", "DISTINCT", "ALL", "RETURNING"]),
        Some(Kind::Close) => r.t[before].mate >= 2 && r.is(r.t[before].mate - 1, "ON") && r.is(r.t[before].mate - 2, "DISTINCT"),
        _ => false,
    });
    let around = r.t[i].up;
    starts && (around == NONE || r.opens_query(around + 1))
}

/// Refuses a `USING` or a `NATURAL` join on one of `names`.
fn merges(r: &Reader<'_>, scope: &Scope, mine: &[&Relation], known: &Known, names: &[&str]) -> Result<(), Stop> {
    let Some((lo, hi)) = scope.from else { return Ok(()) };
    let refused = |name: &str, side: &str| Stop::Refused("42702", format!("common column name \"{name}\" appears more than once in {side} table"));
    let twice = |x: &Relation, name: &str| known.get(&x.start).is_some_and(|c| c.iter().filter(|c| c.key == name).count() > 1);
    let mut at = lo;
    while let Some(i) = r.find(at, hi, &["USING", "NATURAL"]) {
        at = i + 1;
        if r.is(i, "USING") {
            if !r.paren(i + 1) {
                continue;
            }
            // The last relation before it is the join's right side.
            let right = scope.relations.iter().filter(|x| x.start < i).map(|x| x.start).max();
            for (l, _) in r.split(i + 2, r.t[i + 1].mate) {
                let Some(name) = r.name(l) else { return Err(Stop::Unsure) };
                if let Some(x) = mine.iter().find(|x| x.start < i && twice(x, &name)) {
                    return Err(refused(&name, if Some(x.start) == right { "right" } else { "left" }));
                }
            }
            continue;
        }
        let right = scope.relations.iter().filter(|x| x.start > i).min_by_key(|x| x.start).ok_or(Stop::Unsure)?;
        for x in mine.iter().filter(|x| x.start <= right.start) {
            let own = x.start == right.start;
            for other in scope.relations.iter().filter(|o| if own { o.start < i } else { o.start == right.start }) {
                let columns = known.get(&other.start).or(other.columns.as_ref()).ok_or(Stop::Unsure)?;
                if let Some(name) = names.iter().find(|n| twice(x, n) && columns.iter().any(|c| c.key == **n)) {
                    return Err(refused(name, if own { "right" } else { "left" }));
                }
            }
        }
    }
    Ok(())
}

/// What is said of token `i`, `name`, when it may mean either of two columns
/// of one of `mine`; `None` when it is another thing.
fn read_as_either(
    r: &Reader<'_>,
    scope: &Scope,
    mine: &[&Relation],
    known: &Known,
    i: usize,
    name: &str,
    starred: bool,
) -> Result<Option<String>, Stop> {
    let twice = |x: &Relation| known.get(&x.start).is_some_and(|c| c.iter().filter(|c| c.key == name).count() > 1);
    let refusal = Some(format!("column reference \"{name}\" is ambiguous"));
    if r.names.borrow().contains(&i) || r.kind(i + 1) == Some(Kind::Dot) || r.paren(i + 1) {
        return Ok(None);
    }
    if r.kind(i - 1) == Some(Kind::Dot) {
        let Some(label) = r.name(i.wrapping_sub(2)) else { return Ok(None) };
        let Some(x) = mine.iter().find(|x| x.alias == label && twice(x)) else { return Ok(None) };
        let same = r.relation(&label, i - 2, false).is_some_and(|f| f.start == x.start);
        return Ok(refusal.filter(|_| same));
    }
    if !stands_as_a_column(r, i) {
        return Ok(None);
    }
    // `SET id = …` names the target's.
    if r.is(scope.at, "UPDATE") && r.text(i + 1) == "=" && r.t[i].up == r.t[scope.at].up {
        let set = r.find(scope.at, i, &["SET"]).is_some() && r.find(scope.at, i, &["FROM", "WHERE", "RETURNING"]).is_none();
        if set && (r.is(i - 1, "SET") || r.kind(i - 1) == Some(Kind::Comma)) {
            return Ok(None);
        }
    }
    // The nearest query with a column of the name has it.
    for (lo, hi, here) in r.levels(i) {
        let own = (lo, hi) == scope.level;
        if !own && !r.opens_query(lo) {
            continue;
        }
        let relations = r.relations(lo, hi, here).ok_or(Stop::Unsure)?;
        if own {
            if !relations.iter().any(|x| mine.iter().any(|m| m.start == x.start && twice(m))) {
                return Ok(None);
            }
            break;
        }
        for x in &relations {
            if x.columns.as_ref().ok_or(Stop::Unsure)?.iter().any(|c| c.name == name) {
                return Ok(None);
            }
        }
    }
    if r.t[i].up == r.t[scope.at].up && sorts_alone(r, scope, i) {
        // By the output column of the name, if there is one.
        if scope.branch {
            return Ok(None);
        }
        let (from, to) = scope.list.ok_or(Stop::Unsure)?;
        let given = r
            .split(from, to)
            .into_iter()
            .filter(|&(l, h)| l < h && !is_star(r, l, h) && super::cte::stored_label(r.span(l, h)).as_deref() == Some(name))
            .filter(|&(l, h)| h > l + 1 || r.name(l).as_deref() != Some(name))
            .count();
        if starred {
            return Ok(Some(format!("ORDER BY \"{name}\" is ambiguous")));
        }
        if given > 0 {
            return Ok(None);
        }
    }
    Ok(refusal)
}

/// Whether token `i` is all of a term of the scope's `ORDER BY`.
fn sorts_alone(r: &Reader<'_>, scope: &Scope, i: usize) -> bool {
    let Some(order) = r.find(scope.at, i, &["ORDER"]).filter(|&o| r.is(o + 1, "BY")) else { return false };
    let end = r.find(order + 2, scope.hi, &["LIMIT", "OFFSET", "FETCH", "FOR"]).unwrap_or(scope.hi);
    r.split(order + 2, end).into_iter().any(|(l, h)| l == i && (h == l + 1 || r.is_any(l + 1, &["ASC", "DESC", "NULLS"])))
}

/// Whether the bare name at `i` is where a value stands: not an alias, a type
/// or a word of the grammar.
pub(super) fn stands_as_a_column(r: &Reader<'_>, i: usize) -> bool {
    // `date '2024-01-01'`, `year => 2024`, `extract(year FROM d)`.
    let next = r.text(i + 1);
    if next.starts_with('\'') || (next == "=" && r.text(i + 2) == ">") || (next == ":" && r.text(i + 2) == "=") {
        return false;
    }
    let Some(before) = i.checked_sub(1) else { return false };
    match r.kind(before) {
        Some(Kind::Open) => !(r.is(i + 1, "FROM") && before > 0 && r.is_any(before - 1, &["EXTRACT", "TRIM"])),
        Some(Kind::Comma | Kind::Star) => true,
        Some(Kind::Word) => {
            const BEFORE_A_VALUE: &[&str] = &[
                "SELECT", "DISTINCT", "ALL", "WHERE", "ON", "AND", "OR", "NOT", "BY", "HAVING", "WHEN", "THEN", "ELSE", "CASE", "IN", "LIKE",
                "ILIKE", "BETWEEN", "SYMMETRIC", "FROM", "RETURNING", "TO", "ANY", "SOME", "LEADING", "TRAILING", "BOTH", "FOR", "ZONE",
                "ESCAPE", "LIMIT", "OFFSET", "SET",
            ];
            r.is_any(before, BEFORE_A_VALUE)
        }
        // `DISTINCT ON (x) id`; after any other it is an alias.
        Some(Kind::Close) => r.t[before].mate >= 2 && r.is(r.t[before].mate - 1, "ON") && r.is(r.t[before].mate - 2, "DISTINCT"),
        // An operator, but no cast's.
        Some(Kind::Other) => r.text(before) != ":" && !r.text(before).starts_with(|c: char| c == '\'' || c == '$' || c.is_ascii_digit()),
        _ => false,
    }
}

#[cfg(test)]
pub(super) use tests::rewritten as rewritten_for_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// [`rewrite`] over the tables of these tests.
    pub(in crate::core::rql) fn rewritten(sql: &str) -> Result<Option<String>, (&'static str, String)> {
        rewrite(sql, &columns)
    }

    fn columns(name: &str) -> Option<Vec<Column>> {
        let names: &[&str] = match name {
            "a" => &["id", "v"],
            "b" => &["id", "v", "Up"],
            "r" => &["x", "y"],
            _ => return None,
        };
        Some(names.iter().map(|n| Column::new(n, false)).collect())
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(rewrite(sql, &columns).unwrap().as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[track_caller]
    fn refused(sql: &str, message: &str) {
        assert_eq!(rewrite(sql, &columns), Err(("42702", message.to_string())), "{sql}");
    }

    #[test]
    fn a_second_column_of_a_name_is_shown_by_it() {
        check(
            "SELECT * FROM (SELECT a.id, b.id FROM a, b) q",
            "SELECT q.id AS id, q.id__again2 AS id FROM (SELECT a.id, b.id AS id__again2 FROM a, b) q",
        );
        check(
            "SELECT q.\"Up\" FROM (SELECT * FROM a JOIN b ON a.id = b.id) q",
            "SELECT q.\"Up\" FROM (SELECT a.id AS id, a.v AS v, b.id AS id__again3, b.v AS v__again4, b.\"Up\" AS \"Up\" FROM a JOIN b ON a.id = b.id) q",
        );
        check(
            "SELECT id FROM (SELECT * FROM a JOIN b USING (id)) q",
            "SELECT id FROM (SELECT id AS id, a.v AS v, b.v AS v__again3, b.\"Up\" AS \"Up\" FROM a JOIN b USING (id)) q",
        );
        check(
            "WITH q AS (SELECT a.id, b.id x, 1 id FROM a, b) SELECT m.x, n.* FROM q m JOIN q n ON m.x = n.x",
            "WITH q AS (SELECT a.id, b.id x, 1 id__again3 FROM a, b) SELECT m.x, n.id AS id, n.x AS x, n.id__again3 AS id FROM q m JOIN q n ON m.x = n.x",
        );
        check(
            "SELECT * FROM a, LATERAL (SELECT a.id, b.id FROM b) l",
            "SELECT a.*, l.id AS id, l.id__again2 AS id FROM a, LATERAL (SELECT a.id, b.id AS id__again2 FROM b) l",
        );
        check(
            "SELECT * FROM (SELECT * FROM (SELECT 1 AS n, 2 AS n) p) q",
            "SELECT q.n AS n, q.n__again2 AS n FROM (SELECT p.n AS n, p.n__again2 AS n__again2 FROM (SELECT 1 AS n, 2 AS n__again2) p) q",
        );
        check("SELECT * FROM (SELECT id, v FROM a) q", "(as written)");
        check("SELECT x FROM (SELECT a.id, b.id FROM a, b) q (x, y)", "(as written)");
        check("SELECT * FROM (SELECT nosuch.*, 1 AS n, 2 AS n FROM nosuch) q", "(as written)");
    }

    #[test]
    fn a_name_of_two_columns_is_ambiguous() {
        let id = "column reference \"id\" is ambiguous";
        refused("SELECT id FROM (SELECT a.id, b.id FROM a, b) q", id);
        refused("SELECT sum(q.id) FROM (SELECT a.id, b.id FROM a, b) q", id);
        refused("SELECT 1 FROM (SELECT a.id, b.id, b.v FROM a, b) q WHERE v = '1' AND id = 1", id);
        refused("SELECT 1 FROM (SELECT a.id, b.id FROM a, b) q WHERE EXISTS (SELECT 1 FROM r WHERE x = id)", id);
        refused("SELECT * FROM (SELECT a.id, b.id FROM a, b) q ORDER BY id", "ORDER BY \"id\" is ambiguous");
        refused("SELECT 1 FROM (SELECT a.id, b.id FROM a, b ORDER BY id LIMIT 1) q", "ORDER BY \"id\" is ambiguous");
        refused("SELECT 1 FROM (SELECT a.v AS n, b.v n FROM a, b ORDER BY 1, n DESC) q", "ORDER BY \"n\" is ambiguous");
        refused("SELECT * FROM (SELECT a.id, b.id FROM a, b) q JOIN a USING (id)", "common column name \"id\" appears more than once in left table");
        refused("SELECT * FROM a NATURAL JOIN (SELECT a.id, b.id FROM a, b) q", "common column name \"id\" appears more than once in right table");
        // Another thing of the name.
        for (sql, expected) in [
            ("SELECT 1 FROM (SELECT a.id, a.id FROM a ORDER BY id) q", "SELECT 1 FROM (SELECT a.id, a.id AS id__again2 FROM a ORDER BY id) q"),
            ("SELECT 1 AS id FROM (SELECT a.id, b.id FROM a, b) q ORDER BY id", "SELECT 1 AS id FROM (SELECT a.id, b.id AS id__again2 FROM a, b) q ORDER BY id"),
            (
                "SELECT 1 FROM (SELECT a.id, b.id FROM a, b) q WHERE EXISTS (SELECT id FROM a)",
                "SELECT 1 FROM (SELECT a.id, b.id AS id__again2 FROM a, b) q WHERE EXISTS (SELECT id FROM a)",
            ),
        ] {
            check(sql, expected);
        }
    }

    #[test]
    fn the_columns_of_several_arrays_have_one_name() {
        check("SELECT * FROM r, unnest(r.x, r.y)", "SELECT r.*, unnest.unnest AS unnest, unnest.unnest_1 AS unnest FROM r, unnest(r.x, r.y)");
        check(
            "SELECT u.*, x FROM r CROSS JOIN LATERAL unnest(x, y) WITH ORDINALITY AS u",
            "SELECT u.unnest AS unnest, u.unnest_1 AS unnest, u.ordinality AS ordinality, x FROM r CROSS JOIN LATERAL unnest(x, y) WITH ORDINALITY AS u",
        );
        check("SELECT * FROM r, unnest(x, y) AS u (p, q)", "(as written)");
        check("SELECT * FROM r, unnest(x) AS u", "(as written)");
        refused("SELECT unnest FROM r, unnest(x, y)", "column reference \"unnest\" is ambiguous");
    }

    #[test]
    fn a_column_is_called_what_it_was() {
        assert_eq!(written("id__again2"), "id");
        assert_eq!(written("unnamed__again1"), "?column?");
        assert_eq!(written("id__again"), "id__again");
        assert_eq!(written("again2"), "again2");
    }
}
