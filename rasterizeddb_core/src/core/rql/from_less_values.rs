//! A subquery with no `FROM` that reads the row around it: `(SELECT cu.id)`,
//! `x IN (SELECT id)`, `(SELECT cu.v + 1 WHERE cu.id > 1)`.
//!
//! It has one row at most and no names of its own, so it is the value it
//! selects, read where it stands:
//!
//! ```sql
//! SELECT (SELECT cu.id) FROM cu WHERE 1 IN (SELECT id)
//! -- is run as
//! SELECT (cu.id) AS "id" FROM cu WHERE 1 = (id)
//! ```
//!
//! One that is more than its value (an aggregate of its own, a function that
//! may give several rows, a `LIMIT`) is given a relation of one row to read,
//! and is then a correlated subquery like any other.
//!
//! So is a set operation with such a branch, `(SELECT 7 WHERE false UNION ALL
//! SELECT cu.id)`: a query over the rows of its branches ([`rows_of_branches`]).
//!
//! One that reads nothing around it is left as it is written: it is answered
//! once, not for each row.
//!
//! A query with no `FROM` whose list has a window function or an aggregate,
//! wherever it stands, is given the relation of one row as well: not a
//! subquery whose aggregate reads a column, which is the outer query's
//! (`rql::outer_aggregates`). In a function's body the columns are its
//! parameters, and it is the body's own ([`body_with_its_folds`]).

use super::distinct_on::{AGGREGATES, figure_name};
use super::outer_columns::KEYWORDS;
use super::views::quote_ident;
use super::whole_rows::{Kind, Text, with_edits};
use crate::core::database::Database;
use crate::core::sql_scan::{contains_aggregate_call, contains_ignore_ascii_case, operand_start};

/// Rounds of subqueries within subqueries, innermost first.
const ROUNDS: usize = 32;

/// The relation of one row.
const ONE_ROW: &str = "FROM (SELECT 1 AS __rdb_none) AS __rdb_rows";

/// The rows of a set operation's branches, and their column where PostgreSQL
/// names it `?column?`.
const OF_BRANCHES: &str = "__of_branches";
const ONE_COLUMN: &str = "__one_value";

/// Words a value follows.
const BEFORE_A_VALUE: &[&str] = &[
    "SELECT", "DISTINCT", "WHERE", "AND", "OR", "NOT", "ON", "WHEN", "THEN", "ELSE", "CASE", "BY", "HAVING", "BETWEEN", "LIKE", "ILIKE",
    "RETURNING", "SYMMETRIC",
];

/// The clauses that tell what a comma separates.
const CLAUSES: &[&str] =
    &["SELECT", "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "SET", "RETURNING", "VALUES", "USING", "WITH", "INTO"];

/// What an operator ends with, `*` aside.
const OPERATORS: [char; 16] = ['=', '<', '>', '!', '+', '-', '/', '%', '|', '&', '^', '~', '@', '#', '?', ':'];

const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// Words that name no column though they are not keywords above.
pub(super) const NO_COLUMN: &[&str] = &["CURRENT_ROLE", "CURRENT_CATALOG", "CURRENT_SCHEMA", "SYSTEM_USER", "LIKE_REGEX", "OVERLAPS"];

/// `sql` with its subqueries of this kind as the values they are; `None`
/// where it has none.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Option<String> {
    // (A routine's body is read where it is called, its parameters known.)
    if defines_a_routine(sql) {
        return None;
    }
    let own = |name: &str| database.functions.may_hold(name);
    match folds_over_one_row(sql, None) {
        Some(text) => Some(rewrite(&text, &own, Aggregates::Kept).unwrap_or(text)),
        None => rewrite(sql, &own, Aggregates::Kept),
    }
}

/// Whether `sql` is a `CREATE [OR REPLACE] FUNCTION | PROCEDURE`. A name in the
/// body it may hold (`BEGIN ATOMIC …`) can be a parameter's.
pub(super) fn defines_a_routine(sql: &str) -> bool {
    let mut words = sql.split_ascii_whitespace();
    let mut next_is = |any: &[&str]| words.next().is_some_and(|word| any.iter().any(|w| word.eq_ignore_ascii_case(w)));
    next_is(&["CREATE"])
        && (next_is(&["FUNCTION", "PROCEDURE"])
            || sql.split_ascii_whitespace().nth(1).is_some_and(|word| word.eq_ignore_ascii_case("OR"))
                && next_is(&["REPLACE"])
                && next_is(&["FUNCTION", "PROCEDURE"]))
}

/// The body of a function that is put in place of its call, with the relation
/// of one row for each window and each aggregate of a query with no `FROM`:
/// one of `parameters`, whose arguments may read the calling query's rows, is
/// folded for each call. One of the body's own columns is placed as a
/// statement's is. `None` where it has none.
pub(super) fn body_with_its_folds(body: &str, parameters: &[String]) -> Option<String> {
    let folded = folds_over_one_row(body, Some(parameters));
    let placed = folds_as_values(folded.as_deref().unwrap_or(body), &|_| false);
    placed.or(folded)
}

/// `sql` with the value of each subquery with no `FROM` whose aggregates are of
/// a query around it, `(SELECT sum(t.a))`, where it stands in that query's
/// list, `HAVING` or `ORDER BY`. `None` where it has none.
pub(super) fn folds_as_values(sql: &str, own: &dyn Fn(&str) -> bool) -> Option<String> {
    rewrite(sql, own, Aggregates::Placed)
}

/// Which subqueries [`rewrite`] reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Aggregates {
    /// Those whose aggregates are of a query around them, and no other.
    Placed,
    /// Every one; an aggregate in one within another is left.
    Kept,
}

/// `SELECT count(*) OVER ()`, `SELECT string_agg('a', ',')`: the one row such
/// a query has as a relation, for the window or the aggregate to read. `None`
/// where `sql` has neither without a `FROM`. `parameters`, where it is the body
/// of a function: they are no columns, and nor is any name where no query
/// around has a `FROM`.
fn folds_over_one_row(sql: &str, parameters: Option<&[String]>) -> Option<String> {
    if !contains_ignore_ascii_case(sql, b"over") && !(contains_aggregate_call(sql) && contains_ignore_ascii_case(sql, b"select")) {
        return None;
    }
    let t = Text::new(sql)?;
    // (An aggregate, and not another's method or a function's definition.)
    let folds = |i: usize| t.is_any(i, AGGREGATES) && t.paren(i + 1) && !matches!(t.kind(i - 1), Some(Kind::Dot | Kind::Quoted));
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for over in (1..t.t.len()).filter(|&i| t.is(i, "OVER") && t.kind(i - 1) == Some(Kind::Close) || folds(i)) {
        // The query it is of: the last SELECT before it, at a level around it.
        let query = t.levels(over).into_iter().find_map(|(lo, hi, at)| {
            let mut select = None;
            let mut i = lo;
            while i < at {
                if t.is(i, "SELECT") && !(i > lo && t.kind(i - 1) == Some(Kind::Dot)) {
                    select = Some(i);
                }
                i = t.next(i);
            }
            select.map(|select| (select, at, lo, hi))
        });
        let Some((select, at, lo, hi)) = query else { continue };
        let end = t.find(at, hi, SETS).unwrap_or(hi);
        // The first of `words` that begins a clause: not `DISTINCT ON (a)` or
        // `timestamp WITH time zone`.
        let clause = |words: &[&str]| {
            let mut from = select + 1;
            while let Some(i) = t.find(from, end, words) {
                let part = (t.is(i, "ON") && !t.is(i + 1, "CONFLICT"))
                    || (t.is(i, "WITH") && !t.is_any(i + 1, &["NO", "DATA"]));
                if !part {
                    return Some(i);
                }
                from = i + 1;
            }
            None
        };
        if t.find(select + 1, end, &["FROM", "INTO"]).is_some() {
            continue;
        }
        if !t.is(over, "OVER") {
            let past = past_call(&t, over);
            // (A window's is read at its `OVER`.)
            if t.is(past, "OVER") {
                continue;
            }
            let of_another = lo > 0
                && match parameters {
                    Some(_) => rows_around(&t, lo - 1),
                    None => place_of(&t, lo - 1).is_some(),
                }
                && folds_a_column(&t, over, past, parameters.unwrap_or_default());
            if of_another {
                continue;
            }
        }
        let clauses = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "ON", "RETURNING", "WITH"];
        let list_end = clause(&clauses).unwrap_or(end);
        // (Of the whole row these are values, `no_from::one_row_aggregates`.)
        let value = parameters.is_none() && !t.is(over, "OVER") && t.is_any(over, &["count", "max", "min"]);
        if value && list_end == end && !t.is(t.t[over + 1].mate + 1, "FILTER") {
            continue;
        }
        // After its last token: a `;` may follow.
        let last = (select + 1..list_end).rev().find(|&i| t.text(i) != ";")?;
        let place = t.t[last].end;
        if !edits.iter().any(|(from, ..)| *from == place) {
            edits.push((place, place, format!(" {ONE_ROW}")));
        }
    }
    (!edits.is_empty()).then(|| with_edits(sql, edits))
}

/// Past the call of the function at `i`: its arguments, and the `WITHIN GROUP
/// (…)` and `FILTER (…)` that follow them.
fn past_call(t: &Text<'_>, i: usize) -> usize {
    let mut end = t.t[i + 1].mate + 1;
    loop {
        let open = if t.is(end, "WITHIN") && t.is(end + 1, "GROUP") {
            end + 2
        } else if t.is(end, "FILTER") {
            end + 1
        } else {
            return end;
        };
        if !t.paren(open) {
            return end;
        }
        end = t.t[open].mate + 1;
    }
}

/// Whether the aggregate called at `i`, whose call ends at `past`, reads a
/// column: a name of `parameters` is none.
fn folds_a_column(t: &Text<'_>, i: usize, past: usize, parameters: &[String]) -> bool {
    let call = t.span(i + 1, past);
    let Some(read) = Text::new(call) else { return false };
    let given = |i: usize| {
        read.kind(i) == Some(Kind::Word)
            && read.kind(i + 1) != Some(Kind::Dot)
            && !(i > 0 && read.kind(i - 1) == Some(Kind::Dot))
            && parameters.iter().any(|p| !p.is_empty() && read.is(i, p))
    };
    let edits: Vec<(usize, usize, String)> =
        (0..read.t.len()).filter(|&i| given(i)).map(|i| (read.t[i].start, read.t[i].end, "0".to_string())).collect();
    if edits.is_empty() {
        return names_a_column(&read, 0, read.t.len());
    }
    Text::new(&with_edits(call, edits)).is_some_and(|read| names_a_column(&read, 0, read.t.len()))
}

/// Whether a query around the parenthesis `open` has a `FROM`.
fn rows_around(t: &Text<'_>, open: usize) -> bool {
    t.levels(open).into_iter().any(|(lo, hi, _)| {
        t.find(lo, hi, &["SELECT"]).is_some_and(|select| t.find(select, hi, &["FROM"]).is_some())
    })
}

/// [`rewrite_in`]; `own` tells of the names that may be functions of the
/// database.
fn rewrite(sql: &str, own: &dyn Fn(&str) -> bool, aggregates: Aggregates) -> Option<String> {
    if !may_have_one(sql) {
        return None;
    }
    let mut text: Option<String> = None;
    for _ in 0..ROUNDS {
        let current = text.as_deref().unwrap_or(sql);
        let t = Text::new(current)?;
        let mut edits: Vec<(usize, usize, String)> = Vec::new();
        // The last ones first: one inside another starts after it.
        for open in (0..t.t.len()).rev() {
            if !(t.paren(open) && (t.is_any(open + 1, &["SELECT", "VALUES"]) || t.paren(open + 1))) {
                continue;
            }
            let end = t.t[t.t[open].mate].end;
            if edits.last().is_some_and(|(from, to, _)| *from < end && *to > t.t[open].start) {
                continue;
            }
            let edit = if t.is(open + 1, "SELECT") { value_of(&t, open, own, aggregates) } else { None };
            let set = || if aggregates == Aggregates::Kept { set_of_rows(&t, open) } else { None };
            if let Some(edit) = edit.or_else(set) {
                edits.push(edit);
            }
        }
        if edits.is_empty() {
            break;
        }
        let next = with_edits(current, edits);
        // A `CASE` writes its condition once for each item.
        if crate::core::stack_limit::fits_text(crate::core::stack_limit::most_text(sql.len()), next.len()).is_err() {
            break;
        }
        text = Some(next);
    }
    text
}

/// Whether the statement has a `SELECT` in parentheses at all.
fn may_have_one(sql: &str) -> bool {
    if !contains_ignore_ascii_case(sql, b"select") {
        return false;
    }
    let bytes = sql.as_bytes();
    memchr::memchr_iter(b'(', bytes).any(|at| {
        let rest = bytes[at + 1..].trim_ascii_start();
        rest.len() > 6 && (rest[..6].eq_ignore_ascii_case(b"SELECT") || rest[..6].eq_ignore_ascii_case(b"VALUES"))
    })
}

/// The edit that has a set operation read as a value select from the rows of
/// its branches, where one with no `FROM` reads the row around it: the readers
/// of a correlated subquery know one by its `FROM`.
fn set_of_rows(t: &Text<'_>, open: usize) -> Option<(usize, usize, String)> {
    let close = t.t[open].mate;
    let mut branches: Vec<(usize, usize)> = Vec::new();
    let mut from = open + 1;
    while let Some(at) = t.find(from, close, SETS) {
        branches.push((from, at));
        from = if t.is_any(at + 1, &["ALL", "DISTINCT"]) { at + 2 } else { at + 1 };
    }
    if branches.is_empty() {
        return None;
    }
    branches.push((from, close));
    let reads = |&(lo, hi): &(usize, usize)| lo < hi && t.find(lo, hi, &["FROM"]).is_none() && reads_around(t.span(lo, hi));
    if !branches.iter().any(reads) || !matches!(place_of(t, open)?, Place::Value) {
        return None;
    }
    let text = rows_of_branches_in(t, open + 1, close)?;
    Some((t.t[open].start, t.t[close].end, format!("({text})")))
}

/// `query`, a set operation of one column, as a `SELECT` of that column from
/// its rows, under the name it has. `None` for any other query.
pub(super) fn rows_of_branches(query: &str) -> Option<String> {
    let t = Text::new(query)?;
    t.find(0, t.t.len(), SETS)?;
    rows_of_branches_in(&t, 0, t.t.len())
}

fn rows_of_branches_in(t: &Text<'_>, lo: usize, hi: usize) -> Option<String> {
    // The first branch names the column, in however many parentheses.
    let (mut first, mut end) = (lo, t.find(lo, hi, SETS).unwrap_or(hi));
    let (name, edit) = loop {
        if t.paren(first) && t.t[first].mate < end {
            (first, end) = (first + 1, t.t[first].mate);
            end = t.find(first, end, SETS).unwrap_or(end);
            continue;
        }
        if t.is(first, "VALUES") {
            if !t.paren(first + 1) || t.split(first + 2, t.t[first + 1].mate).len() != 1 {
                return None;
            }
            break ("column1".to_string(), None);
        }
        if !t.is(first, "SELECT") {
            return None;
        }
        let list = if t.is_any(first + 1, &["DISTINCT", "ALL"]) { first + 2 } else { first + 1 };
        if t.is(list, "ON") {
            return None;
        }
        let clauses = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
        let list_end = t.find(list, end, &clauses).unwrap_or(end);
        if list_end <= list || t.split(list, list_end).len() != 1 {
            return None;
        }
        if t.kind(list_end - 1) == Some(Kind::Star) {
            // `SELECT * FROM (…) x`, as a branch in parentheses is written.
            if list + 1 != list_end || !t.is(list_end, "FROM") || !t.paren(list_end + 1) {
                return None;
            }
            (first, end) = (list_end + 2, t.t[list_end + 1].mate);
            end = t.find(first, end, SETS).unwrap_or(end);
            continue;
        }
        let item = t.span(list, list_end);
        let (expression, alias) = super::lexer_query::split_alias(item);
        if let Some(alias) = alias {
            let quoted = item.ends_with('"');
            break (if quoted { alias.trim_matches('"').to_string() } else { alias.to_ascii_lowercase() }, None);
        }
        let name = figure_name(expression);
        let named = if name == "?column?" { ONE_COLUMN } else { name.as_str() };
        let at = t.t[list_end - 1].end;
        break (name.clone(), Some((at, format!(" AS {}", quote_ident(named)))));
    };
    let (start, stop) = (t.t[lo].start, t.t[hi - 1].end);
    let rows = match edit {
        Some((at, alias)) => format!("{}{alias}{}", &t.sql[start..at], &t.sql[at..stop]),
        None => t.sql[start..stop].to_string(),
    };
    let named = if name == "?column?" { ONE_COLUMN } else { name.as_str() };
    Some(format!("SELECT {OF_BRANCHES}.{} AS {} FROM ({rows}) AS {OF_BRANCHES}", quote_ident(named), quote_ident(&name)))
}

/// Where a subquery stands.
enum Place {
    /// As a value, or as a row of them.
    Value,
    /// After `[NOT] IN`, or an operator with `ANY` or `ALL`: the comparison,
    /// the token it starts at, and whether every row must pass.
    Compared { op: String, from: usize, all: bool },
}

/// The edit that puts the value of the subquery in the parenthesis `open` in
/// its place.
fn value_of(t: &Text<'_>, open: usize, own: &dyn Fn(&str) -> bool, aggregates: Aggregates) -> Option<(usize, usize, String)> {
    let close = t.t[open].mate;
    let mut list = open + 2;
    if t.find(list, close, &["FROM", "INTO"]).is_some() || t.find(list, close, SETS).is_some() {
        return None;
    }
    // One row is distinct.
    if t.is_any(list, &["DISTINCT", "ALL"]) {
        list += 1;
        if t.is(list, "ON") {
            return None;
        }
    }
    let clauses = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
    let list_end = t.find(list, close, &clauses).unwrap_or(close);
    let condition = t
        .is(list_end, "WHERE")
        .then(|| (list_end + 1, t.find(list_end + 1, close, &clauses[1..]).unwrap_or(close)));
    let ends = condition.map_or(list_end, |(_, hi)| hi);
    let mut items: Vec<(&str, Option<String>)> = Vec::new();
    for (lo, hi) in t.split(list, list_end) {
        let item = t.span(lo, hi);
        if item.is_empty() || t.kind(hi - 1) == Some(Kind::Star) {
            return None;
        }
        let (expression, alias) = super::lexer_query::split_alias(item);
        // Folded, unless it is written quoted.
        let alias = alias.map(|name| if item.ends_with('"') { name } else { name.to_ascii_lowercase() });
        items.push((expression.trim(), alias));
    }
    let condition = condition.map(|(lo, hi)| t.span(lo, hi)).filter(|c| !c.is_empty());
    if items.is_empty() || !(items.iter().any(|(e, _)| reads_around(e)) || condition.is_some_and(reads_around)) {
        return None;
    }
    let place = place_of(t, open)?;
    // Whether its value alone does not say what it answers.
    let mut whole = ends < close;
    let mut folds_around = false;
    for (expression, _) in &items {
        let (more, folds) = more_than_a_value(expression, own)?;
        whole |= more;
        folds_around |= folds;
    }
    // An aggregate of columns around it is of the query those are in.
    if aggregates == Aggregates::Placed {
        // (One of no column in the condition is the subquery's own, and refused.)
        if let Some(condition) = condition {
            whole |= more_than_a_value(condition, own)?.0;
        }
        // (Elsewhere it may not stand: `outer_aggregates` says so.)
        let stands = clause_around(t, open).is_some_and(|c| t.is_any(c, &["SELECT", "HAVING", "ORDER"]));
        if !folds_around || whole || !stands || !rows_around(t, open) {
            return None;
        }
    } else if folds_around && (whole || within_a_subquery(t, open)) {
        return None;
    }
    // `ORDER BY (id)` may name an output column, which the subquery does not.
    let of_a_list = |word: &str| {
        t.is(open.wrapping_sub(1), "BY") && t.is(open.wrapping_sub(2), word) || clause_of(t, open).is_some_and(|c| t.is(c, word))
    };
    let named = items.iter().any(|(e, _)| e.bytes().all(crate::core::sql_scan::is_identifier_byte));
    whole |= named && of_a_list("GROUP");
    let sorts = named && !whole && of_a_list("ORDER");
    if whole {
        let at = t.t[list_end].start;
        return Some((at, at, format!(" {ONE_ROW} ")));
    }
    let of_items = |each: &dyn Fn(&str) -> String| -> String {
        let values: Vec<String> = items.iter().map(|(e, _)| each(e)).collect();
        values.join(", ")
    };
    let (from, end) = (t.t[open].start, t.t[close].end);
    match place {
        Place::Value => {
            // A row, where it is compared with one or assigned to one.
            if items.len() > 1 {
                let mut before = open.checked_sub(1)?;
                while t.kind(before) == Some(Kind::Other) {
                    before = before.checked_sub(1)?;
                }
                if t.kind(before) != Some(Kind::Close) || before + 1 == open {
                    return None;
                }
            }
            let mut text = match condition {
                Some(c) => format!("({})", of_items(&|e| format!("CASE WHEN {c} THEN ({e}) END"))),
                // No name alone, which is the output column's first.
                None if sorts => format!("({})", of_items(&|e| format!("CASE WHEN TRUE THEN {e} END"))),
                None => format!("({})", of_items(&|e| e.to_string())),
            };
            // `SET (v) = (…)`: a row of one, which parentheses alone are not.
            if items.len() == 1
                && open > 1
                && t.text(open - 1) == "="
                && t.kind(open - 2) == Some(Kind::Close)
                && clause_of(t, open).is_some_and(|c| t.is(c, "SET"))
            {
                text = format!("ROW{text}");
            }
            if let [(expression, alias)] = items.as_slice()
                && names_an_item(t, open, close)
            {
                let name = alias.clone().unwrap_or_else(|| figure_name(expression));
                text.push_str(&format!(" AS {}", quote_ident(&name)));
            }
            Some((from, end, text))
        }
        Place::Compared { op, from: at, all } => {
            let test = format!("{op} ({})", of_items(&|e| e.to_string()));
            let at = t.t[at].start;
            // `x IN (…) = y` and `y = x IN (…)`: `IN` binds first, `=` does not.
            let read_on = matches!(t.kind(close + 1), Some(Kind::Other | Kind::Star)) && t.text(close + 1) != ";";
            match condition {
                None => match operand_before(t.sql, at) {
                    Some((operand, compared)) if read_on || compared => {
                        Some((operand, end, format!("({} {test})", t.sql[operand..at].trim_end())))
                    }
                    None if read_on => None,
                    _ => Some((at, end, test)),
                },
                Some(c) => {
                    let (operand, _) = operand_before(t.sql, at)?;
                    // No row: `IN` and `ANY` are false, `NOT IN` and `ALL` true.
                    let text = format!("(CASE WHEN {c} THEN {} {test} ELSE {all} END)", t.sql[operand..at].trim_end());
                    Some((operand, end, text))
                }
            }
        }
    }
}

/// Where the left operand of the comparison at `at` starts, and whether that
/// is compared with something before it. `None` where it is not told.
fn operand_before(sql: &str, at: usize) -> Option<(usize, bool)> {
    let mut start = operand_start(sql, at)?;
    // A sign before it: a minus between two values was read already.
    while let Some(rest) = sql[..start].trim_end().strip_suffix(['-', '+']) {
        start = rest.len();
    }
    let before = sql[..start].trim_end();
    let operator = &before[before.trim_end_matches(['*', '\\']).trim_end_matches(OPERATORS).len()..];
    match operator {
        "" => Some((start, false)),
        "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" => Some((start, true)),
        _ => None,
    }
}

/// Where the subquery in the parenthesis `open` stands, `None` where it is no
/// value: a derived table, a branch of a `UNION`, the query of an `INSERT`.
fn place_of(t: &Text<'_>, open: usize) -> Option<Place> {
    let close = t.t[open].mate;
    if t.is_any(close + 1, SETS) {
        return None;
    }
    let before = open.checked_sub(1)?;
    if t.is(before, "IN") {
        let not = before > 0 && t.is(before - 1, "NOT");
        let from = if not { before - 1 } else { before };
        return Some(Place::Compared { op: if not { "<>" } else { "=" }.to_string(), from, all: not });
    }
    if t.is_any(before, &["ANY", "SOME", "ALL"]) {
        let mut from = before;
        while from > 0 && t.kind(from - 1) == Some(Kind::Other) && matches!(t.text(from - 1), "=" | "<" | ">" | "!") {
            from -= 1;
        }
        if from == before {
            return None;
        }
        // `~=` and the like.
        if from > 0 && t.t[from - 1].end == t.t[from].start && t.text(from - 1).starts_with(OPERATORS) {
            return None;
        }
        let op = t.span(from, before).to_string();
        return Some(Place::Compared { op, from, all: t.is(before, "ALL") });
    }
    is_a_value(t, open).then_some(Place::Value)
}

/// Whether what the parenthesis `open` holds is read as a value.
fn is_a_value(t: &Text<'_>, open: usize) -> bool {
    if t.is_any(t.t[open].mate + 1, SETS) {
        return false;
    }
    let Some(before) = open.checked_sub(1) else { return false };
    match t.kind(before) {
        Some(Kind::Word) => {
            t.is_any(before, BEFORE_A_VALUE) || (t.is(before, "FROM") && before > 0 && t.is(before - 1, "DISTINCT"))
        }
        Some(Kind::Comma) => match t.t.get(t.t[open].up) {
            // A call's arguments, a row, a list.
            Some(_) if !t.is_any(t.t[open].up + 1, &["SELECT", "WITH"]) => true,
            _ => clause_of(t, open).is_some_and(|c| !t.is_any(c, &["FROM", "USING", "WITH", "INTO"])),
        },
        Some(Kind::Open) if t.paren(before) => match before.checked_sub(1) {
            None => false,
            Some(at) if t.kind(at) == Some(Kind::Quoted) => true,
            // A call, or a word a value follows. `IN ((SELECT …))` is a query's
            // rows where nothing stands beside it.
            Some(at) if t.kind(at) == Some(Kind::Word) => {
                let alone = t.t[before].mate == t.t[open].mate + 1;
                !(t.is_any(at, &["FROM", "JOIN", "LATERAL", "AS", "USING", "EXISTS", "ARRAY", "MATERIALIZED", "INTO"])
                    || (alone && t.is_any(at, &["IN", "ANY", "SOME", "ALL"])))
            }
            Some(_) => is_a_value(t, before),
        },
        Some(Kind::Open | Kind::Star) => true,
        Some(Kind::Other) => t.text(before).starts_with(OPERATORS),
        _ => false,
    }
}

/// The word of the clause the token `at` stands in, at its own level.
fn clause_of(t: &Text<'_>, at: usize) -> Option<usize> {
    clause_from(t, t.levels(at)[0].0, at)
}

/// [`clause_of`], of the nearest level around `at` that has one.
fn clause_around(t: &Text<'_>, at: usize) -> Option<usize> {
    t.levels(at).into_iter().find_map(|(lo, _, at)| clause_from(t, lo, at))
}

/// The last word of a clause from `lo` to the token `at` of its level.
fn clause_from(t: &Text<'_>, lo: usize, at: usize) -> Option<usize> {
    crate::core::cancel::text_read(at - lo);
    let mut found = None;
    let mut i = lo;
    while i < at {
        if t.is_any(i, CLAUSES)
            && !(i > lo && (t.kind(i - 1) == Some(Kind::Dot) || t.is(i - 1, "AS")))
            && !(i > lo && t.is(i, "FROM") && t.is(i - 1, "DISTINCT"))
        {
            found = Some(i);
        }
        i = t.next(i);
    }
    found
}

/// Whether the parenthesis is a whole item of a select or `RETURNING` list
/// with no name of its own.
fn names_an_item(t: &Text<'_>, open: usize, close: usize) -> bool {
    let first = t.is_any(open - 1, &["SELECT", "RETURNING"])
        || (t.is(open - 1, "DISTINCT") && open > 1 && t.is(open - 2, "SELECT"))
        || (t.kind(open - 1) == Some(Kind::Comma) && clause_of(t, open).is_some_and(|c| t.is_any(c, &["SELECT", "RETURNING"])));
    let last = match t.kind(close + 1) {
        None | Some(Kind::Comma | Kind::Close) => true,
        Some(Kind::Word) => {
            t.is_any(close + 1, &["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "INTO"])
                || t.is_any(close + 1, SETS)
        }
        _ => t.text(close + 1) == ";",
    };
    first && last
}

/// The calls in `t` that stand in no subquery, by the token of their name.
fn calls(t: &Text<'_>) -> Vec<usize> {
    let mut out = outside_subqueries(t);
    out.retain(|&i| {
        t.paren(i + 1)
            && match t.kind(i) {
                Some(Kind::Quoted) => true,
                Some(Kind::Word) => !KEYWORDS.iter().any(|k| t.is(i, k)),
                _ => false,
            }
    });
    out
}

fn outside_subqueries(t: &Text<'_>) -> Vec<usize> {
    let mut out = Vec::with_capacity(t.t.len());
    let mut i = 0;
    while i < t.t.len() {
        if t.paren(i) && t.is_any(i + 1, &["SELECT", "WITH", "VALUES"]) {
            i = t.t[i].mate + 1;
            continue;
        }
        out.push(i);
        i += 1;
    }
    out
}

/// Whether the tokens `lo..hi` of `t` name a column.
fn names_a_column(t: &Text<'_>, lo: usize, hi: usize) -> bool {
    outside_subqueries(t).into_iter().filter(|i| (lo..hi).contains(i)).any(|i| {
        let after = t.kind(i + 1);
        let before = |n: usize| i.checked_sub(n);
        // A type, a collation, the last part of a longer name, a call.
        if before(1).is_some_and(|p| t.kind(p) == Some(Kind::Dot) || t.is_any(p, &["AS", "COLLATE"]) || t.text(p) == ":" && p > 0 && t.text(p - 1) == ":")
            || t.paren(i + 1)
        {
            return false;
        }
        match t.kind(i) {
            Some(Kind::Quoted) => true,
            Some(Kind::Word) if after == Some(Kind::Dot) => {
                // `pg_catalog.lower(x)` is a call.
                let mut last = i;
                while t.kind(last + 1) == Some(Kind::Dot) {
                    last += 2;
                }
                !t.paren(last + 1)
            }
            Some(Kind::Word) => {
                !(t.text(i).starts_with('$')
                    // `date '2026-01-01'`
                    || (after == Some(Kind::Other) && t.text(i + 1).starts_with('\''))
                    || KEYWORDS.iter().chain(NO_COLUMN).any(|k| t.is(i, k)))
            }
            _ => false,
        }
    })
}

/// Whether an expression of a query with no relations reads what is around
/// it. A subquery in it may, which cannot be told here: it does then, if
/// answering it for each row gives the same.
fn reads_around(expression: &str) -> bool {
    let Some(t) = Text::new(expression) else { return false };
    names_a_column(&t, 0, t.t.len())
        || ((0..t.t.len()).any(|i| t.paren(i) && t.is_any(i + 1, &["SELECT", "WITH"]))
            && calls(&t).into_iter().all(|i| t.name(i).is_some_and(|name| super::lateral::is_immutable_function(&name))))
}

/// Whether the subquery is in another that may read what is around that: not
/// in a derived table's or a `WITH` item's, which read nothing.
fn within_a_subquery(t: &Text<'_>, open: usize) -> bool {
    let mut up = t.t[open].up;
    while let Some(token) = t.t.get(up) {
        if t.paren(up) && t.is_any(up + 1, &["SELECT", "WITH"]) {
            return !(up > 0 && t.is_any(up - 1, &["AS", "MATERIALIZED", "FROM", "JOIN"]));
        }
        up = token.up;
    }
    false
}

/// Whether the expression is more than a value of the row around it (it calls
/// what may give several rows, or folds the one row it has), and whether it
/// calls an aggregate of columns around it.
fn more_than_a_value(expression: &str, own: &dyn Fn(&str) -> bool) -> Option<(bool, bool)> {
    let t = Text::new(expression)?;
    let (mut more, mut folds_around) = (false, false);
    for i in calls(&t) {
        let name = t.name(i)?;
        let past = past_call(&t, i);
        if own(&name) || super::select_sets::built_in(&name).is_some() || t.is(past, "OVER") {
            more = true;
        } else if AGGREGATES.contains(&name.as_str()) || contains_aggregate_call(&format!("{name}()")) {
            match folds_a_column(&t, i, past, &[]) {
                true => folds_around = true,
                false => more = true,
            }
        }
    }
    Some((more, folds_around))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(sql: &str) -> String {
        rewrite(sql, &|name| name == "f1", Aggregates::Kept).unwrap_or_else(|| "as written".to_string())
    }

    #[test]
    fn an_aggregate_of_a_column_is_not_of_the_subquery() {
        const ROW: &str = " FROM (SELECT 1 AS __rdb_none) AS __rdb_rows";
        for sql in [
            "SELECT (SELECT sum(t.a)) FROM t",
            "SELECT (SELECT sum(1) FILTER (WHERE t.a > 1)) FROM t",
            "SELECT (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.a)) FROM t",
            "SELECT (SELECT max(t.a COLLATE \"C\")) FROM t",
        ] {
            assert_eq!(folds_over_one_row(sql, None), None, "{sql}");
        }
        for (sql, expected) in [
            ("SELECT (SELECT sum(1)) FROM t", format!("SELECT (SELECT sum(1){ROW}) FROM t")),
            ("SELECT (SELECT sum(t.a) OVER ()) FROM t", format!("SELECT (SELECT sum(t.a) OVER (){ROW}) FROM t")),
            (
                "SELECT (SELECT string_agg('a', ',' ORDER BY 'x' COLLATE \"C\")) FROM t",
                format!("SELECT (SELECT string_agg('a', ',' ORDER BY 'x' COLLATE \"C\"){ROW}) FROM t"),
            ),
        ] {
            assert_eq!(folds_over_one_row(sql, None).as_deref(), Some(expected.as_str()), "{sql}");
        }
        assert_eq!(folds_as_values("SELECT (SELECT sum(t.a) WHERE count(*) > 1) FROM t", &|_| false), None);
        for (sql, defines) in [
            ("create or replace function f(x int) returns bigint begin atomic select (select sum(x)) from t; end", true),
            ("CREATE PROCEDURE p() LANGUAGE sql AS ''", true),
            ("CREATE VIEW function AS SELECT 1", false),
            ("SELECT 1", false),
        ] {
            assert_eq!(defines_a_routine(sql), defines, "{sql}");
        }
        // A body's names are its parameters.
        let parameters = ["x".to_string()];
        for (body, expected) in [
            ("SELECT max(x)", format!("SELECT max(x){ROW}")),
            ("SELECT count(*) + x WHERE x > 1", format!("SELECT count(*) + x{ROW} WHERE x > 1")),
            ("SELECT (SELECT sum(x)) + 1", format!("SELECT (SELECT sum(x){ROW}) + 1")),
            ("SELECT (SELECT sum($1)) FROM t", format!("SELECT (SELECT sum($1){ROW}) FROM t")),
            ("SELECT (SELECT sum(x)) FROM t", format!("SELECT (SELECT sum(x){ROW}) FROM t")),
            ("SELECT (SELECT sum(t.a)) + x FROM t", "SELECT (sum(t.a)) + x FROM t".to_string()),
        ] {
            assert_eq!(body_with_its_folds(body, &parameters).as_deref(), Some(expected.as_str()), "{body}");
        }
        for body in ["SELECT max(x) FROM t", "SELECT x + 1"] {
            assert_eq!(body_with_its_folds(body, &parameters), None, "{body}");
        }
    }

    #[test]
    fn the_value_stands_where_the_subquery_did() {
        for (sql, expected) in [
            ("SELECT (SELECT cu.id) FROM cu", "SELECT (cu.id) AS \"id\" FROM cu"),
            ("SELECT id, (SELECT v + 1 AS X), 2 FROM cu", "SELECT id, (v + 1) AS \"x\", 2 FROM cu"),
            ("SELECT (SELECT cu.id) AS k FROM cu", "SELECT (cu.id) AS k FROM cu"),
            ("SELECT id FROM cu WHERE id = (SELECT cu.id)", "SELECT id FROM cu WHERE id = (cu.id)"),
            ("SELECT id FROM cu WHERE 1 IN (SELECT id)", "SELECT id FROM cu WHERE 1 = (id)"),
            ("SELECT id FROM cu WHERE 1 NOT IN (SELECT id)", "SELECT id FROM cu WHERE 1 <> (id)"),
            ("SELECT id FROM cu WHERE 1 >= ALL (SELECT id)", "SELECT id FROM cu WHERE 1 >= (id)"),
            ("SELECT id FROM cu WHERE (id, v) IN (SELECT cu.id, 3)", "SELECT id FROM cu WHERE (id, v) = (cu.id, 3)"),
            ("SELECT id FROM cu WHERE 1 IN (SELECT id) = true", "SELECT id FROM cu WHERE (1 = (id)) = true"),
            ("SELECT id FROM cu WHERE true = v - 1 IN (SELECT id)", "SELECT id FROM cu WHERE true = (v - 1 = (id))"),
            ("SELECT 1 IN (SELECT id)::text FROM cu", "SELECT (1 = (id))::text FROM cu"),
            ("SELECT id FROM cu WHERE j ->> 'a' IN (SELECT name)", "SELECT id FROM cu WHERE j ->> 'a' = (name)"),
            (
                "SELECT id FROM cu WHERE -id IN (SELECT id WHERE v > 2)",
                "SELECT id FROM cu WHERE (CASE WHEN v > 2 THEN -id = (id) ELSE false END)",
            ),
            ("UPDATE cu SET (v) = (SELECT cu.id + 10)", "UPDATE cu SET (v) = ROW(cu.id + 10)"),
            (
                "SELECT id FROM cu WHERE 1 NOT IN (SELECT id WHERE v > 2)",
                "SELECT id FROM cu WHERE (CASE WHEN v > 2 THEN 1 <> (id) ELSE true END)",
            ),
            (
                "SELECT id, (SELECT cu.id WHERE cu.id > 1) FROM cu",
                "SELECT id, (CASE WHEN cu.id > 1 THEN (cu.id) END) AS \"id\" FROM cu",
            ),
            ("UPDATE cu SET v = (SELECT cu.id + 10)", "UPDATE cu SET v = (cu.id + 10)"),
            ("UPDATE cu SET (a, b) = (SELECT cu.b, cu.a)", "UPDATE cu SET (a, b) = (cu.b, cu.a)"),
            ("DELETE FROM cu WHERE 1 = (SELECT cu.id) RETURNING (SELECT v)", "DELETE FROM cu WHERE 1 = (cu.id) RETURNING (v) AS \"v\""),
            (
                "SELECT cid FROM od GROUP BY cid HAVING sum(t) > (SELECT od.cid)",
                "SELECT cid FROM od GROUP BY cid HAVING sum(t) > (od.cid)",
            ),
            ("SELECT cid, (SELECT sum(od.t)) FROM od GROUP BY cid", "SELECT cid, (sum(od.t)) AS \"sum\" FROM od GROUP BY cid"),
            ("SELECT (SELECT (SELECT cu.id)) FROM cu", "SELECT ((cu.id)) AS \"id\" FROM cu"),
            ("SELECT (SELECT (SELECT max(k) FROM od WHERE cid = cu.id)) FROM cu", "SELECT ((SELECT max(k) FROM od WHERE cid = cu.id)) AS \"max\" FROM cu"),
        ] {
            assert_eq!(seen(sql), expected, "{sql}");
        }
    }

    #[test]
    fn a_set_operation_that_reads_its_row_is_a_query_over_its_rows() {
        for (sql, expected) in [
            (
                "SELECT id, (SELECT 7 WHERE false UNION ALL SELECT cu.id) FROM cu",
                "SELECT id, (SELECT __of_branches.\"__one_value\" AS \"?column?\" FROM (SELECT 7 AS \"__one_value\" WHERE false UNION ALL SELECT cu.id) AS __of_branches) FROM cu",
            ),
            (
                "SELECT id, (VALUES (cu.id) UNION SELECT cu.id) FROM cu",
                "SELECT id, (SELECT __of_branches.\"column1\" AS \"column1\" FROM (VALUES (cu.id) UNION SELECT cu.id) AS __of_branches) FROM cu",
            ),
            (
                "SELECT id FROM cu WHERE (SELECT cu.id INTERSECT SELECT 2) = 2",
                "SELECT id FROM cu WHERE (SELECT __of_branches.\"id\" AS \"id\" FROM (SELECT cu.id AS \"id\" INTERSECT SELECT 2) AS __of_branches) = 2",
            ),
            (
                "SELECT id, (SELECT * FROM (SELECT 1 WHERE false) AS __rdb_first UNION ALL SELECT cu.id) FROM cu",
                "SELECT id, (SELECT __of_branches.\"__one_value\" AS \"?column?\" FROM (SELECT * FROM (SELECT 1 AS \"__one_value\" WHERE false) AS __rdb_first UNION ALL SELECT cu.id) AS __of_branches) FROM cu",
            ),
            (
                "SELECT (SELECT max(k) AS M FROM od UNION SELECT cu.id ORDER BY m LIMIT 1) FROM cu",
                "SELECT (SELECT __of_branches.\"m\" AS \"m\" FROM (SELECT max(k) AS M FROM od UNION SELECT cu.id ORDER BY m LIMIT 1) AS __of_branches) FROM cu",
            ),
        ] {
            assert_eq!(seen(sql), expected, "{sql}");
        }
        for sql in [
            "SELECT (SELECT 1 UNION SELECT 1) FROM cu",
            "SELECT id FROM cu WHERE EXISTS (SELECT cu.id EXCEPT SELECT 2)",
            "SELECT x FROM cu, LATERAL (SELECT cu.id AS x UNION ALL SELECT 2) l",
            "SELECT 1 FROM (SELECT x UNION SELECT y) l",
            "SELECT (SELECT cu.id, 1 UNION SELECT 2, 3) FROM cu",
        ] {
            assert_eq!(seen(sql), "as written", "{sql}");
        }
    }

    #[test]
    fn a_window_without_a_from_reads_one_row() {
        const ROW: &str = " FROM (SELECT 1 AS __rdb_none) AS __rdb_rows";
        for (sql, expected) in [
            ("SELECT count(*) OVER ();", format!("SELECT count(*) OVER (){ROW};")),
            ("SELECT 1 + sum(2) OVER (ORDER BY 1) AS s WHERE true", format!("SELECT 1 + sum(2) OVER (ORDER BY 1) AS s{ROW} WHERE true")),
            ("SELECT coalesce(lag(1) OVER w, 3) WINDOW w AS (ORDER BY 1)", format!("SELECT coalesce(lag(1) OVER w, 3){ROW} WINDOW w AS (ORDER BY 1)")),
            ("SELECT * FROM (SELECT rank() OVER ()) s", format!("SELECT * FROM (SELECT rank() OVER (){ROW}) s")),
            ("SELECT n FROM t UNION SELECT count(*) OVER ()", format!("SELECT n FROM t UNION SELECT count(*) OVER (){ROW}")),
            ("INSERT INTO t SELECT count(*) OVER () ON CONFLICT DO NOTHING RETURNING n", format!("INSERT INTO t SELECT count(*) OVER (){ROW} ON CONFLICT DO NOTHING RETURNING n")),
            ("CREATE TABLE w AS SELECT count(*) OVER () AS c WITH NO DATA", format!("CREATE TABLE w AS SELECT count(*) OVER () AS c{ROW} WITH NO DATA")),
            ("SELECT 1 IS DISTINCT FROM count(*) OVER ()", format!("SELECT 1 IS DISTINCT FROM count(*) OVER (){ROW}")),
            ("SELECT count(*) OVER (), rank() OVER () UNION SELECT 1, n FROM t", format!("SELECT count(*) OVER (), rank() OVER (){ROW} UNION SELECT 1, n FROM t")),
        ] {
            assert_eq!(folds_over_one_row(sql, None).as_deref(), Some(expected.as_str()), "{sql}");
        }
        for sql in ["SELECT count(*) OVER () FROM t", "SELECT over FROM t", "SELECT a OVER, 1", "SELECT (SELECT max(a) FROM t), count(*) OVER () FROM t"] {
            assert_eq!(folds_over_one_row(sql, None), None, "{sql}");
        }
    }

    #[test]
    fn one_that_is_more_than_its_value_reads_one_row() {
        for (sql, expected) in [
            ("SELECT (SELECT f1(cu.id)) FROM cu", "SELECT (SELECT f1(cu.id) FROM (SELECT 1 AS __rdb_none) AS __rdb_rows ) FROM cu"),
            (
                "SELECT (SELECT count(*) + cu.id) FROM cu",
                "SELECT (SELECT count(*) + cu.id FROM (SELECT 1 AS __rdb_none) AS __rdb_rows ) FROM cu",
            ),
            (
                "SELECT (SELECT cu.id LIMIT 1) FROM cu",
                "SELECT (SELECT cu.id  FROM (SELECT 1 AS __rdb_none) AS __rdb_rows LIMIT 1) FROM cu",
            ),
            (
                "SELECT id FROM cu ORDER BY (SELECT v)",
                "SELECT id FROM cu ORDER BY (CASE WHEN TRUE THEN v END)",
            ),
            (
                "SELECT v FROM cu GROUP BY (SELECT v)",
                "SELECT v FROM cu GROUP BY (SELECT v FROM (SELECT 1 AS __rdb_none) AS __rdb_rows )",
            ),
        ] {
            assert_eq!(seen(sql), expected, "{sql}");
        }
    }

    #[test]
    fn what_reads_nothing_around_it_or_is_no_value_is_left() {
        for sql in [
            "SELECT (SELECT 1) FROM cu",
            "SELECT (SELECT random()) FROM cu",
            "SELECT (SELECT now()), (SELECT current_user), (SELECT 'a'::text), (SELECT date '2026-01-01') FROM cu",
            "SELECT (SELECT max(o.id) FROM od o WHERE o.cid = cu.id) FROM cu",
            "SELECT l.x FROM cu, LATERAL (SELECT cu.id AS x) l",
            "SELECT l.x FROM cu CROSS JOIN LATERAL (SELECT cu.id AS x) l",
            "SELECT 1 FROM (SELECT x) l",
            "SELECT 1 FROM a, (SELECT x) l",
            "INSERT INTO t (SELECT x)",
            "WITH c AS (SELECT x) SELECT * FROM c",
            "SELECT id FROM cu WHERE id IN (SELECT cu.id UNION SELECT 5)",
            "SELECT id FROM cu WHERE EXISTS (SELECT cu.id)",
            "SELECT '(SELECT cu.id)' FROM cu",
            "SELECT (SELECT cu.id, cu.v) FROM cu",
            // What its left operand is cannot be told here.
            "SELECT id FROM cu WHERE j ->> 'a' IN (SELECT name WHERE v > 2)",
            "SELECT id FROM cu WHERE j ->> 'a' IN (SELECT name) = true",
            // The aggregate may be of the query of `cu`.
            "SELECT id, (SELECT x FROM od WHERE x = (SELECT max(cu.id))) FROM cu GROUP BY id",
            "SELECT (SELECT max(cu.id) LIMIT 1) FROM cu",
        ] {
            assert_eq!(seen(sql), "as written", "{sql}");
        }
    }
}
