//! `SEARCH DEPTH FIRST BY a SET o` and `CYCLE a SET ic USING p` of a recursive
//! `WITH` item, as the columns they stand for.
//!
//! PostgreSQL's own way (`rewriteSearchAndCycle`): each side of the `UNION` is
//! a derived table, beside whose columns the sequence, the mark and the path
//! are worked out, and the recursive side reads them of the row it goes on
//! from. Written in the statement's text, before anything reads its `WITH`.

use crate::core::database::Database;
use crate::core::rql::cte;
use crate::core::rql::lock_set::{Tok, column_key, find_at_depth, is_kw, label_of, past_parens, relation_span_at, tokens_spanned};
use crate::core::sql_scan::contains_ignore_ascii_case;

type Refusal = (&'static str, String);

/// The derived table either side of the `UNION` is.
const TERM: &str = "__rdb_term";

struct Search {
    depth_first: bool,
    by: Vec<String>,
    sequence: String,
}

struct Cycle {
    columns: Vec<String>,
    mark: String,
    /// `TO value DEFAULT value`.
    values: Option<(String, String)>,
    path: String,
}

/// `sql` with every such clause written out; `None` when it has none.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Result<Option<String>, Refusal> {
    if !(contains_ignore_ascii_case(sql, b"search") || contains_ignore_ascii_case(sql, b"cycle")) || !contains_ignore_ascii_case(sql, b"with") {
        return Ok(None);
    }
    let columns_of = |table: &str| -> Option<Vec<String>> {
        let view = database.schema_view(table)?;
        let fields = crate::core::rql::nullable::visible_fields(&view.schema().fields);
        Some(fields.iter().map(|f| f.name.clone()).collect())
    };
    rewrite(sql, &columns_of)
}

fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Result<Option<String>, Refusal> {
    let mut out: Option<String> = None;
    // (Each round writes one clause out, and leaves none in its place.)
    while let Some(text) = one_round(out.as_deref().unwrap_or(sql), columns_of)? {
        out = Some(text);
    }
    Ok(out)
}

fn word(t: Option<&Tok<'_>>) -> Option<String> {
    match t {
        Some(Tok::Word { text, quoted }) => Some(column_key(text, *quoted)),
        _ => None,
    }
}

/// `name` as an identifier, quoted where a bare one would be another. (Not
/// `pg_ident` itself, which shows a stored space as one.)
fn ident(name: &str) -> String {
    if crate::core::rql::catalog_views::pg_ident(name) == name { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

/// The parenthesis that `toks[close]` closes.
fn opening(toks: &[Tok<'_>], close: usize) -> Option<usize> {
    let mut depth = 0usize;
    for i in (0..=close).rev() {
        match toks[i] {
            Tok::Punct(')') => depth += 1,
            Tok::Punct('(') => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether the `WITH` whose item is named at `name_at` is `RECURSIVE`.
fn is_recursive(toks: &[Tok<'_>], name_at: usize) -> bool {
    let mut depth = 0usize;
    for i in (0..name_at).rev() {
        match &toks[i] {
            Tok::Punct(')') => depth += 1,
            Tok::Punct('(') if depth == 0 => return false,
            Tok::Punct('(') => depth -= 1,
            t if depth == 0 && is_kw(t, "WITH") => return i + 1 < name_at && is_kw(&toks[i + 1], "RECURSIVE"),
            _ => {}
        }
    }
    false
}

/// `a, b` at `i`, and the token past them.
fn names_at(toks: &[Tok<'_>], mut i: usize) -> Option<(Vec<String>, usize)> {
    let mut names = Vec::new();
    loop {
        names.push(word(toks.get(i))?);
        i += 1;
        if toks.get(i) != Some(&Tok::Punct(',')) {
            return Some((names, i));
        }
        i += 1;
    }
}

/// The clauses at `i`, and the token past them.
fn clauses(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], mut i: usize) -> Option<(Option<Search>, Option<Cycle>, usize)> {
    let kw = |i: usize, word: &str| toks.get(i).is_some_and(|t| is_kw(t, word));
    let mut search = None;
    if kw(i, "SEARCH") && (kw(i + 1, "DEPTH") || kw(i + 1, "BREADTH")) && kw(i + 2, "FIRST") && kw(i + 3, "BY") {
        let depth_first = kw(i + 1, "DEPTH");
        let (by, set) = names_at(toks, i + 4)?;
        if !kw(set, "SET") {
            return None;
        }
        search = Some(Search { depth_first, by, sequence: word(toks.get(set + 1))? });
        i = set + 2;
    }
    let mut cycle = None;
    if kw(i, "CYCLE") {
        let (columns, set) = names_at(toks, i + 1)?;
        if !kw(set, "SET") {
            return None;
        }
        let mark = word(toks.get(set + 1))?;
        let mut using = set + 2;
        let mut values = None;
        if kw(using, "TO") {
            let default = find_at_depth(toks, using + 1..toks.len(), |i| kw(i, "DEFAULT"))?;
            let end = find_at_depth(toks, default + 1..toks.len(), |i| kw(i, "USING"))?;
            let text = |from: usize, to: usize| (from < to).then(|| sql[spans[from].start..spans[to - 1].end].to_string());
            values = Some((text(using + 1, default)?, text(default + 1, end)?));
            using = end;
        }
        if !kw(using, "USING") {
            return None;
        }
        cycle = Some(Cycle { columns, mark, values, path: word(toks.get(using + 1))? });
        i = using + 2;
    }
    (search.is_some() || cycle.is_some()).then_some((search, cycle, i))
}

fn one_round(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Result<Option<String>, Refusal> {
    let (toks, spans) = tokens_spanned(sql);
    let kw = |i: usize, word: &str| toks.get(i).is_some_and(|t| is_kw(t, word));
    for at in 1..toks.len() {
        if toks[at - 1] != Tok::Punct(')') || !(kw(at, "SEARCH") || kw(at, "CYCLE")) {
            continue;
        }
        // `name [(columns)] AS [NOT MATERIALIZED] (body)` before it.
        let Some(open) = opening(&toks, at - 1) else { continue };
        let mut before = open;
        while before > 0 && (kw(before - 1, "MATERIALIZED") || kw(before - 1, "NOT")) {
            before -= 1;
        }
        if before < 2 || !kw(before - 1, "AS") {
            continue;
        }
        let hint = &sql[spans[before - 1].start..spans[open].start];
        let mut name_at = before - 2;
        let mut given = None;
        if toks[name_at] == Tok::Punct(')') {
            let Some(list) = opening(&toks, name_at).filter(|list| *list > 0) else { continue };
            given = names_at(&toks, list + 1).map(|(names, _)| names);
            name_at = list - 1;
        }
        let Some(name) = word(toks.get(name_at)) else { continue };
        let Some((search, cycle, past)) = clauses(sql, &toks, &spans, at) else { continue };
        let body = sql[spans[open].end..spans[at - 1].start].trim();
        if !is_recursive(&toks, name_at) || !cte::names_itself(body, &name) {
            return Err(("42601", "WITH query is not recursive".to_string()));
        }
        let (anchor, all, tail) = cte::recursive_parts(&name, body).map_err(|e| ("42P19", e))?;
        let anchor = crate::core::sql_scan::without_outer_parentheses(anchor);
        let values = cte::values_as_select(anchor);
        let of_values = values.is_some();
        let anchor = values.unwrap_or_else(|| anchor.to_string());
        let tail = crate::core::sql_scan::without_outer_parentheses(tail);
        for (side, text) in [("left", anchor.as_str()), ("right", tail)] {
            let (toks, _) = tokens_spanned(text);
            let combined = |i: usize| ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| is_kw(&toks[i], w));
            // (The rows of a VALUES are SELECTs of a UNION by now.)
            let rows = side == "left" && of_values;
            if !toks.first().is_some_and(|t| is_kw(t, "SELECT")) || (!rows && find_at_depth(&toks, 0..toks.len(), combined).is_some()) {
                return Err(("42601", format!("with a SEARCH or CYCLE clause, the {side} side of the UNION must be a SELECT")));
            }
        }
        let columns = columns_named(&name, &anchor, given, columns_of)?;
        check(&columns, search.as_ref(), cycle.as_ref())?;
        let written = written(&name, &columns, &anchor, tail, all, search.as_ref(), cycle.as_ref())?;
        let end = spans[past - 1].end;
        return Ok(Some(format!(
            "{}{} {hint}{written}{}",
            &sql[..spans[name_at].start],
            head(&name, &columns, search.as_ref(), cycle.as_ref()),
            &sql[end..]
        )));
    }
    Ok(None)
}

/// The names of the item's columns: those given, then the non-recursive
/// term's own.
fn columns_named(
    name: &str,
    anchor: &str,
    given: Option<Vec<String>>,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
) -> Result<Vec<String>, Refusal> {
    let own = cte::stored_names(anchor).or_else(|| {
        // `SELECT * FROM t`.
        let (toks, _) = tokens_spanned(anchor);
        if toks.get(1) != Some(&Tok::Punct('*')) || !toks.get(2).is_some_and(|t| is_kw(t, "FROM")) {
            return None;
        }
        let several = |i: usize| toks[i] == Tok::Punct(',') || is_kw(&toks[i], "JOIN");
        let end = find_at_depth(&toks, 3..toks.len(), |i| is_kw(&toks[i], "WHERE")).unwrap_or(toks.len());
        if find_at_depth(&toks, 3..end, several).is_some() {
            return None;
        }
        columns_of(&relation_span_at(&toks, 3)?.0)
    });
    match (own, given) {
        (Some(own), Some(given)) if given.len() > own.len() => {
            Err(("42P10", format!("WITH query \"{name}\" has {} columns available but {} columns specified", own.len(), given.len())))
        }
        (Some(mut own), given) => {
            for (own, given) in own.iter_mut().zip(given.into_iter().flatten()) {
                *own = given;
            }
            Ok(own)
        }
        (None, Some(given)) => Ok(given),
        (None, None) => Err((
            "0A000",
            format!("a SEARCH or CYCLE clause of a WITH query whose columns have no names here is not supported yet; write them after its name, as in \"{name}\"(a, b)"),
        )),
    }
}

/// What PostgreSQL refuses, in its words (`analyzeCTE`).
fn check(columns: &[String], search: Option<&Search>, cycle: Option<&Cycle>) -> Result<(), Refusal> {
    let listed = |what: &str, list: &[String]| -> Result<(), Refusal> {
        for (i, column) in list.iter().enumerate() {
            if !columns.contains(column) {
                return Err(("42601", format!("{what} column \"{column}\" not in WITH query column list")));
            }
            if list[..i].contains(column) {
                return Err(("42701", format!("{what} column \"{column}\" specified more than once")));
            }
        }
        Ok(())
    };
    let used = |what: &str, name: &str| ("42601", format!("{what} column name \"{name}\" already used in WITH query column list"));
    let same = |a: &str, b: &str| ("42601", format!("{a} column name and {b} column name are the same"));
    if let Some(search) = search {
        listed("search", &search.by)?;
        if columns.contains(&search.sequence) {
            return Err(used("search sequence", &search.sequence));
        }
    }
    if let Some(cycle) = cycle {
        listed("cycle", &cycle.columns)?;
        if columns.contains(&cycle.mark) {
            return Err(used("cycle mark", &cycle.mark));
        }
        if columns.contains(&cycle.path) {
            // (PostgreSQL has read its column by then.)
            return Err(("42702", format!("column reference \"{}\" is ambiguous", cycle.path)));
        }
        if cycle.mark == cycle.path {
            return Err(same("cycle mark", "cycle path"));
        }
        if let Some(search) = search {
            if search.sequence == cycle.mark {
                return Err(same("search sequence", "cycle mark"));
            }
            if search.sequence == cycle.path {
                return Err(same("search sequence", "cycle path"));
            }
        }
    }
    Ok(())
}

fn head(name: &str, columns: &[String], search: Option<&Search>, cycle: Option<&Cycle>) -> String {
    let added = search.map(|s| &s.sequence).into_iter().chain(cycle.iter().flat_map(|c| [&c.mark, &c.path]));
    let all: Vec<String> = columns.iter().chain(added).map(|c| ident(c)).collect();
    format!("{}({})", ident(name), all.join(", "))
}

/// `ROW(__rdb_term.a, __rdb_term.b)`.
fn row_of(first: &str, columns: &[String]) -> String {
    let columns: Vec<String> = columns.iter().map(|c| format!("{TERM}.{}", ident(c))).collect();
    format!("ROW({first}{})", columns.join(", "))
}

fn written(
    name: &str,
    columns: &[String],
    anchor: &str,
    tail: &str,
    all: bool,
    search: Option<&Search>,
    cycle: Option<&Cycle>,
) -> Result<String, Refusal> {
    let of_term = |c: &String| format!("{TERM}.{}", ident(c));
    let mut first: Vec<String> = columns.iter().map(of_term).collect();
    let mut next = first.clone();
    // What the recursive term carries on of the row it goes on from.
    let mut carried: Vec<String> = Vec::new();
    if let Some(search) = search {
        let sequence = of_term(&search.sequence);
        if search.depth_first {
            let row = row_of("", &search.by);
            first.push(format!("ARRAY[{row}]"));
            next.push(format!("{sequence} || {row}"));
        } else {
            first.push(row_of("0, ", &search.by));
            next.push(row_of(&format!("({sequence}).f1 + 1, "), &search.by));
        }
        carried.push(ident(&search.sequence));
    }
    let mut unmarked = None;
    if let Some(cycle) = cycle {
        let path = of_term(&cycle.path);
        let row = row_of("", &cycle.columns);
        // (`= ANY`, a NULL being equal to a NULL in a row.)
        let met = format!("array_position({path}, {row}) IS NOT NULL");
        match &cycle.values {
            Some((mark, default)) => {
                first.push(default.clone());
                next.push(format!("CASE WHEN {met} THEN {mark} ELSE {default} END"));
                unmarked = Some((ident(&cycle.mark), Some(mark.clone())));
            }
            None => {
                first.push("false".to_string());
                next.push(met);
                unmarked = Some((ident(&cycle.mark), None));
            }
        }
        first.push(format!("ARRAY[{row}]"));
        next.push(format!("{path} || {row}"));
        carried.push(ident(&cycle.path));
    }
    let own: Vec<String> = columns.iter().map(|c| ident(c)).collect();
    let tail = carrying(name, &own, tail, &carried, unmarked)?;
    let own = own.join(", ");
    Ok(format!(
        "(SELECT {} FROM ({anchor}) AS {TERM}({own}) UNION {}SELECT {} FROM ({tail}) AS {TERM}({own}, {}))",
        first.join(", "),
        if all { "ALL " } else { "" },
        next.join(", "),
        carried.join(", "),
    ))
}

/// The recursive term `tail`, answering `carried` of the row of `name` beside
/// its own columns, and going on from no row that has the mark.
fn carrying(
    name: &str,
    own: &[String],
    tail: &str,
    carried: &[String],
    unmarked: Option<(String, Option<String>)>,
) -> Result<String, Refusal> {
    const PAST: &[&str] = &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
    let (toks, spans) = tokens_spanned(tail);
    let kw = |i: usize, word: &str| toks.get(i).is_some_and(|t| is_kw(t, word));
    let deep = || {
        (
            "0A000",
            format!("with a SEARCH or CYCLE clause, the recursive reference to WITH query \"{name}\" must be at the top level of its right-hand SELECT"),
        )
    };
    let start = |i: usize| spans.get(i).map_or(tail.len(), |s| s.start);
    // (Not `a IS DISTINCT FROM b`.)
    let from = find_at_depth(&toks, 1..toks.len(), |i| kw(i, "FROM") && !kw(i - 1, "DISTINCT")).ok_or_else(deep)?;
    let past = find_at_depth(&toks, from + 1..toks.len(), |i| PAST.iter().any(|w| kw(i, w))).unwrap_or(toks.len());
    let filter = find_at_depth(&toks, from + 1..past, |i| kw(i, "WHERE"));
    let end = filter.unwrap_or(past);
    let read = |i: usize| {
        word(toks.get(i)).as_deref() == Some(name)
            && (toks[i - 1] == Tok::Punct(',') || ["FROM", "JOIN", "ONLY"].iter().any(|w| kw(i - 1, w)))
            && !matches!(toks.get(i + 1), Some(Tok::Punct('.' | '(')))
    };
    let at = find_at_depth(&toks, from + 1..end, read).ok_or_else(deep)?;
    let label = label_of(&toks[..end], at + 1, name);
    let of = |columns: &[String]| columns.iter().map(|c| format!("{}.{c}", ident(&label))).collect::<Vec<_>>().join(", ");
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    // A `*` that covers the item is its columns alone, without the new ones.
    let alone = find_at_depth(&toks, from + 1..end, |i| toks[i] == Tok::Punct(',') || kw(i, "JOIN")).is_none();
    let mut from_item = 1;
    while from_item < from {
        let item_end = find_at_depth(&toks, from_item..from, |i| toks[i] == Tok::Punct(',')).unwrap_or(from);
        let mut lo = from_item;
        if kw(lo, "DISTINCT") || kw(lo, "ALL") {
            lo += 1;
            if kw(lo, "ON") {
                lo = past_parens(&toks, lo + 1);
            }
        }
        match toks.get(lo..item_end) {
            Some([Tok::Punct('*')]) if alone => edits.push((spans[lo].start, spans[lo].end, of(own))),
            Some([Tok::Punct('*')]) => {
                return Err(("0A000", "a SEARCH or CYCLE clause over a * that reads several relations is not supported yet; name the columns".to_string()));
            }
            Some([relation, Tok::Punct('.'), Tok::Punct('*')]) if word(Some(relation)).as_deref() == Some(label.as_str()) => {
                edits.push((spans[lo].start, spans[lo + 2].end, of(own)));
            }
            _ => {}
        }
        from_item = item_end + 1;
    }
    edits.push((start(from), start(from), format!(", {} ", of(carried))));
    if let Some((mark, value)) = unmarked {
        let mark = format!("{}.{mark}", ident(&label));
        let goes_on = match value {
            Some(value) => format!("{mark} <> {value}"),
            None => format!("NOT {mark}"),
        };
        match filter {
            Some(filter) => {
                edits.push((spans[filter].end, spans[filter].end, " (".to_string()));
                edits.push((start(past), start(past), format!(") AND {goes_on} ")));
            }
            None => edits.push((start(past), start(past), format!(" WHERE {goes_on} "))),
        }
    }
    if kw(past, "GROUP") {
        let grouped = find_at_depth(&toks, past + 1..toks.len(), |i| PAST[1..].iter().any(|w| kw(i, w))).unwrap_or(toks.len());
        edits.push((start(grouped), start(grouped), format!(", {} ", of(carried))));
    }
    let mut out = String::with_capacity(tail.len() + 128);
    let mut copied = 0;
    for (from, to, text) in edits {
        out.push_str(&tail[copied..from]);
        out.push_str(&text);
        copied = to;
    }
    out.push_str(&tail[copied..]);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> String {
        rewrite(sql, &|_| Some(vec!["a".to_string(), "b".to_string()])).unwrap().unwrap_or_else(|| sql.to_string())
    }

    /// Breaks when a clause is left in the text, or a statement without one
    /// is written another way.
    #[test]
    fn the_clauses_are_written_as_columns() {
        assert_eq!(
            ok("WITH RECURSIVE t(a) AS (SELECT 1 UNION ALL SELECT a + 1 FROM t WHERE a < 3 OR a > 9) CYCLE a SET ic USING p SELECT * FROM t"),
            "WITH RECURSIVE t(a, ic, p) AS (SELECT __rdb_term.a, false, ARRAY[ROW(__rdb_term.a)] FROM (SELECT 1) AS __rdb_term(a) UNION ALL \
             SELECT __rdb_term.a, array_position(__rdb_term.p, ROW(__rdb_term.a)) IS NOT NULL, __rdb_term.p || ROW(__rdb_term.a) \
             FROM (SELECT a + 1 , t.p FROM t WHERE ( a < 3 OR a > 9) AND NOT t.ic ) AS __rdb_term(a, p)) SELECT * FROM t"
        );
        for sql in [
            "SELECT search FROM cycle",
            "WITH search AS (SELECT 1 AS cycle) SELECT cycle FROM search",
            "SELECT ') SEARCH DEPTH FIRST BY a SET b'",
            "CREATE SEQUENCE s CYCLE",
        ] {
            assert_eq!(rewrite(sql, &|_| None).unwrap(), None, "{sql}");
        }
    }
}
