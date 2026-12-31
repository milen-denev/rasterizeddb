//! `(a, b) = (SELECT x, y …)`: a row compared with the one a subquery gives.
//! It is NULL where there is none and refused where there are several, as a
//! scalar subquery is, and is run as one:
//!
//! ```sql
//! (SELECT (a, b) = (__row.__row_1, __row.__row_2) FROM (SELECT x, y …) AS __row(__row_1, __row_2))
//! ```
//!
//! An aggregate or a window function in the row would be that query's there, so
//! the row then stays where it is and each of its values has the subquery to
//! itself. One that may answer otherwise each time, or whose `LIMIT` may take
//! another of equal rows, is not read twice, and is refused as before.

use super::whole_rows::{CLAUSES, Column, ColumnsOf, Kind, Reader, Text, after_quantifier, note_written, with_edits};
use crate::core::database::Database;
use std::cmp::Ordering;

/// Words the row may follow. (After another, `IN (a, b)`, it is no row of its
/// own, and `SET (a, b) = (SELECT …)` assigns.)
const BEFORE: &[&str] = &["SELECT", "WHERE", "AND", "OR", "NOT", "ON", "WHEN", "THEN", "ELSE", "HAVING", "BY", "RETURNING"];

/// `sql` with each such comparison as the subquery it is; `None` where it has
/// none this reads. The refusal (42601) for a subquery of another number of
/// columns than the row has values.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Result<Option<String>, String> {
    // (A view and a temporary table are read once the statement names what
    // they are.)
    let columns_of = |name: &str| -> Option<Vec<Column>> {
        if super::whole_rows::is_temporary(name) {
            return None;
        }
        let view = database.schema_view(name)?;
        Some(super::nullable::visible_fields(&view.schema().fields).iter().map(|f| Column::new(&f.name, false)).collect())
    };
    rewrite(sql, &columns_of)
}

/// [`rewrite_in`]; `columns_of` tells a table's columns, which a `*` counts.
fn rewrite(sql: &str, columns_of: ColumnsOf<'_>) -> Result<Option<String>, String> {
    rewrite_within(sql, columns_of, crate::core::stack_limit::most_text(sql.len()))
}

fn rewrite_within(sql: &str, columns_of: ColumnsOf<'_>, most: usize) -> Result<Option<String>, String> {
    let compares = |at: usize| {
        let before = sql[..at].trim_end();
        before.ends_with(['=', '<', '>']) && before.trim_end_matches(['=', '<', '>', '!']).trim_end().ends_with(')')
    };
    if !memchr::memchr_iter(b'(', sql.as_bytes()).any(compares) {
        return Ok(None);
    }
    let Some(text) = Text::new(sql) else { return Ok(None) };
    let reader = Reader::new(text, columns_of);
    let t: &Text<'_> = &reader;
    let mut starred = false;
    let mut edits = Vec::new();
    for query in 3..t.t.len() {
        if !t.paren(query) || !t.is(query + 1, "SELECT") {
            continue;
        }
        let signs = (1..=2).take_while(|&n| n < query && matches!(t.text(query - n), "=" | "<" | ">" | "!")).count();
        let close = query - signs - 1;
        if signs == 0 || t.text(close) != ")" {
            continue;
        }
        let open = t.t[close].mate;
        let row = t.split(open + 1, close);
        let start = if open > 0 && t.is(open - 1, "ROW") { open - 1 } else { open };
        let stands = start.checked_sub(1).is_some_and(|before| {
            t.is_any(before, BEFORE) || t.paren(before) || t.kind(before) == Some(Kind::Comma) && !assigned(t, before)
        });
        if row.len() < 2 || !stands || t.is_any(open + 1, &["SELECT", "VALUES", "WITH"]) || t.t[query].up != t.t[open].up {
            continue;
        }
        let end = t.t[query].mate;
        let from = after_quantifier(t, query + 2);
        let items = t.split(from, t.find(from, end, CLAUSES).unwrap_or(end));
        if items.iter().any(|&(l, h)| h <= l) {
            continue;
        }
        let star = items.iter().any(|&(_, h)| t.kind(h - 1) == Some(Kind::Star));
        let given = if star { reader.query_columns(query + 1, end).map(|columns| columns.len()) } else { Some(items.len()) };
        let Some(given) = given else { continue };
        let own = t.span(open, close + 1);
        let folds = super::distinct_on::may_call_an_aggregate(own) || super::distinct_on::has_word(own, "OVER");
        let picks = |i: usize| t.is_any(i, &["LIMIT", "OFFSET", "FETCH"]) || t.is(i, "DISTINCT") && t.is(i + 1, "ON");
        if folds && ((query..end).any(picks) || crate::core::sql_scan::may_answer_anew(t.span(query, end + 1))) {
            continue;
        }
        starred |= star;
        match given.cmp(&row.len()) {
            Ordering::Less => return Err("subquery has too few columns".to_string()),
            Ordering::Greater => return Err("subquery has too many columns".to_string()),
            Ordering::Equal => {}
        }
        let names: Vec<String> = (1..=row.len()).map(|n| format!("__row_{n}")).collect();
        let read: Vec<String> = names.iter().map(|name| format!("__row.{name}")).collect();
        if folds {
            let asked = t.span(query, end + 1);
            let values: Vec<String> =
                read.iter().map(|value| format!("(SELECT {value} FROM {asked} AS __row({}))", names.join(", "))).collect();
            // (Each level of such subqueries is written twice or more.)
            crate::core::stack_limit::must_fit_text(most, sql.len() + asked.len() * values.len());
            // The rest is read again: the subquery may compare rows itself.
            let one = with_edits(sql, vec![(t.t[query].start, t.t[end].end, format!("({})", values.join(", ")))]);
            if starred {
                note_written();
            }
            let rest = rewrite_within(&one, columns_of, most)?;
            return Ok(Some(rest.unwrap_or(one)));
        }
        let compared = format!("(SELECT {} ({}) FROM (", &sql[t.t[start].start..t.t[query - 1].end], read.join(", "));
        edits.push((t.t[start].start, t.t[query].end, compared));
        edits.push((t.t[end].end, t.t[end].end, format!(" AS __row({}))", names.join(", "))));
    }
    if starred {
        note_written();
    }
    Ok((!edits.is_empty()).then(|| with_edits(sql, edits)))
}

/// Whether what follows the comma at `at` is a target of a `SET` list.
fn assigned(t: &Text<'_>, at: usize) -> bool {
    let (lo, ..) = t.levels(at)[0];
    crate::core::cancel::text_read(at - lo);
    let mut set = false;
    let mut i = lo;
    while i < at {
        // (`IS DISTINCT FROM` begins no clause.)
        let part = i > lo && (t.kind(i - 1) == Some(Kind::Dot) || t.is(i, "FROM") && t.is(i - 1, "DISTINCT"));
        if t.is_any(i, &["SET", "SELECT", "FROM", "WHERE", "RETURNING"]) && !part {
            set = t.is(i, "SET");
        }
        i = t.next(i);
    }
    set
}

#[cfg(test)]
mod tests {
    use super::Column;

    /// Over `u (x, y)`.
    fn rewrite(sql: &str) -> Result<Option<String>, String> {
        super::rewrite(sql, &|name| (name == "u").then(|| ["x", "y"].map(|c| Column::new(c, false)).to_vec()))
    }

    #[test]
    fn a_row_is_compared_within_the_subquery() {
        assert_eq!(
            rewrite("SELECT id FROM t WHERE (id, a) <= (SELECT 1, max(a) FROM u) AND b").unwrap().as_deref(),
            Some("SELECT id FROM t WHERE (SELECT (id, a) <= (__row.__row_1, __row.__row_2) FROM (SELECT 1, max(a) FROM u) AS __row(__row_1, __row_2)) AND b")
        );
        // Another item of a list, and an argument.
        let compared = "(SELECT (id, a) = (__row.__row_1, __row.__row_2) FROM (SELECT 3, 1) AS __row(__row_1, __row_2))";
        for (sql, expected) in [
            ("SELECT id, (id, a) = (SELECT 3, 1) FROM t", format!("SELECT id, {compared} FROM t")),
            ("SELECT coalesce((id, a) = (SELECT 3, 1), b) FROM t", format!("SELECT coalesce({compared}, b) FROM t")),
            ("UPDATE t SET b = 1 RETURNING id, (id, a) = (SELECT 3, 1)", format!("UPDATE t SET b = 1 RETURNING id, {compared}")),
        ] {
            assert_eq!(rewrite(sql).unwrap(), Some(expected), "{sql}");
        }
        // A `*` counts the table's columns.
        assert_eq!(
            rewrite("SELECT id FROM t WHERE (id, a) = (SELECT * FROM u)").unwrap().as_deref(),
            Some("SELECT id FROM t WHERE (SELECT (id, a) = (__row.__row_1, __row.__row_2) FROM (SELECT * FROM u) AS __row(__row_1, __row_2))")
        );
        assert_eq!(rewrite("SELECT id FROM t WHERE (id, a, b) = (SELECT * FROM u)"), Err("subquery has too few columns".to_string()));
        assert_eq!(rewrite("SELECT id FROM t WHERE (id, a) = (SELECT u.*, 1 FROM u)"), Err("subquery has too many columns".to_string()));
        // An aggregate of the row stays the query's.
        assert_eq!(
            rewrite("SELECT (count(*), 1) = (SELECT 3, 1) FROM t").unwrap().as_deref(),
            Some(
                "SELECT (count(*), 1) = ((SELECT __row.__row_1 FROM (SELECT 3, 1) AS __row(__row_1, __row_2)), \
                 (SELECT __row.__row_2 FROM (SELECT 3, 1) AS __row(__row_1, __row_2))) FROM t"
            )
        );
        for (sql, refused) in [
            ("SELECT id FROM t WHERE (id, a) = (SELECT 1)", "subquery has too few columns"),
            ("SELECT id, (id, a) <> (SELECT 1, 2, 3 FROM u) FROM t", "subquery has too many columns"),
        ] {
            assert_eq!(rewrite(sql), Err(refused.to_string()), "{sql}");
        }
        for sql in [
            "UPDATE t SET (a, b) = (SELECT 1, 2)",
            "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET c = 1, (a, b) = (SELECT 1, 2)",
            "UPDATE t SET c = 1, (a, b) = (SELECT 1) WHERE id = 1",
            "UPDATE t SET c = a IS DISTINCT FROM b, (a, b) = (SELECT 1, 2)",
            "SELECT id FROM t WHERE (id, a) = (SELECT * FROM unknown)",
            "SELECT id FROM t WHERE f(id, a) = (SELECT 1, 2)",
            "SELECT id FROM t WHERE (id, a) IN (SELECT 1, 2)",
            "SELECT (count(*), 1) = (SELECT nextval('s'), 1) FROM t",
            "SELECT (count(*), 1) = (SELECT x, y FROM u ORDER BY x LIMIT 1) FROM t",
        ] {
            assert_eq!(rewrite(sql), Ok(None), "{sql}");
        }
    }
}
