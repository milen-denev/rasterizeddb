//! `(a, b) = (SELECT x, y …)`: a row compared with the one a subquery gives.
//! It is NULL where there is none and refused where there are several, as a
//! scalar subquery is, and is run as one:
//!
//! ```sql
//! (SELECT (a, b) = (__row.__row_1, __row.__row_2) FROM (SELECT x, y …) AS __row(__row_1, __row_2))
//! ```

use super::whole_rows::{CLAUSES, Kind, Text, after_quantifier, with_edits};

/// What the row may follow. (`SET (a, b) = (SELECT …)` assigns.)
const BEFORE: &[&str] = &["SELECT", "WHERE", "AND", "OR", "NOT", "ON", "WHEN", "HAVING"];

/// `sql` with each such comparison as the subquery it is; `None` where it has
/// none this reads.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    let compares = |at: usize| {
        let before = sql[..at].trim_end();
        before.ends_with(['=', '<', '>']) && before.trim_end_matches(['=', '<', '>', '!']).trim_end().ends_with(')')
    };
    if !memchr::memchr_iter(b'(', sql.as_bytes()).any(compares) {
        return None;
    }
    let t = Text::new(sql)?;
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
        // (In parentheses of its own, and no call's.)
        let stands = start.checked_sub(1).is_some_and(|before| {
            t.is_any(before, BEFORE) || t.paren(before) && (before == 0 || t.is_any(before - 1, BEFORE) || t.paren(before - 1))
        });
        // An aggregate or a window of the row would be the new query's.
        let own = t.span(open, close + 1);
        if super::distinct_on::may_call_an_aggregate(own) || super::distinct_on::has_word(own, "OVER") {
            continue;
        }
        if row.len() < 2 || !stands || t.is_any(open + 1, &["SELECT", "VALUES", "WITH"]) || t.t[query].up != t.t[open].up {
            continue;
        }
        // As many columns as values: PostgreSQL refuses another number.
        let end = t.t[query].mate;
        let from = after_quantifier(&t, query + 2);
        let items = t.split(from, t.find(from, end, CLAUSES).unwrap_or(end));
        let star = items.iter().any(|&(l, h)| h <= l || t.kind(h - 1) == Some(Kind::Star));
        if star || items.len() != row.len() {
            continue;
        }
        let names: Vec<String> = (1..=row.len()).map(|n| format!("__row_{n}")).collect();
        let read: Vec<String> = names.iter().map(|name| format!("__row.{name}")).collect();
        let compared = format!("(SELECT {} ({}) FROM (", &sql[t.t[start].start..t.t[query - 1].end], read.join(", "));
        edits.push((t.t[start].start, t.t[query].end, compared));
        edits.push((t.t[end].end, t.t[end].end, format!(" AS __row({}))", names.join(", "))));
    }
    (!edits.is_empty()).then(|| with_edits(sql, edits))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn a_row_is_compared_within_the_subquery() {
        assert_eq!(
            rewrite("SELECT id FROM t WHERE (id, a) <= (SELECT 1, max(a) FROM u) AND b").as_deref(),
            Some("SELECT id FROM t WHERE (SELECT (id, a) <= (__row.__row_1, __row.__row_2) FROM (SELECT 1, max(a) FROM u) AS __row(__row_1, __row_2)) AND b")
        );
        for sql in [
            "UPDATE t SET (a, b) = (SELECT 1, 2)",
            "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET c = 1, (a, b) = (SELECT 1, 2)",
            "SELECT id FROM t WHERE (id, a) = (SELECT 1)",
            "SELECT id FROM t WHERE (id, a) = (SELECT * FROM u)",
            "SELECT id FROM t WHERE f(id, a) = (SELECT 1, 2)",
            "SELECT id FROM t WHERE (id, a) IN (SELECT 1, 2)",
            "SELECT (count(*), 1) = (SELECT 3, 1) FROM t",
            "SELECT id, (rank() OVER (ORDER BY id), 1) = (SELECT 3, 1) FROM t",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }
}
