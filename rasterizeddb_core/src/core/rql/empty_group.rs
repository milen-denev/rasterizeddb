//! `GROUP BY ()`: all the rows are one group, and there is one where no row
//! is read. Beside another element, `GROUP BY a, ()`, it adds nothing.
//!
//! A query with an aggregate is that without the clause. One without is told
//! by `HAVING true`, and where its list has a query or a window of its own by
//! the grouping set that means the same (`grouping_sets`):
//!
//! ```sql
//! SELECT count(*) FROM t GROUP BY ()   -- SELECT count(*) FROM t
//! SELECT 1 FROM t GROUP BY ()          -- SELECT 1 FROM t HAVING true
//! ```
//!
//! Also here: the `ALL` and `DISTINCT` of a `GROUP BY` whose elements are
//! plain keys, which change nothing, and a `HAVING` without an aggregate over
//! no `FROM`, which decides alone whether there is a row.

use super::whole_rows::{Kind, NONE, Text, with_edits};

const SETS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];
const AFTER: &[&str] =
    &["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "RETURNING", "ON"];

/// Whether `list` has a call that `folds` its rows: not one of a subquery in
/// it, and not a window function, `count(*) OVER ()`, but what that is given.
fn calls(list: &str, folds: fn(&str) -> bool) -> bool {
    if !folds(list) {
        return false;
    }
    let Some(t) = Text::new(list) else { return true };
    let mut i = 0;
    while i < t.t.len() {
        if t.paren(i) && t.is_any(i + 1, &["SELECT", "WITH", "VALUES", "TABLE"]) {
            i = t.t[i].mate;
        } else if t.kind(i) == Some(Kind::Word) && t.paren(i + 1) && folds(t.span(i, i + 2)) {
            let mut past = t.t[i + 1].mate + 1;
            // `FILTER (…)`, `WITHIN GROUP (…)`.
            while t.is_any(past, &["FILTER", "WITHIN", "GROUP"]) {
                past += 1;
                past = if t.paren(past) { t.next(past) } else { past };
            }
            if !t.is(past, "OVER") {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// Whether `list` calls an aggregate that is no subquery's of its own.
pub(super) fn own_aggregate(list: &str) -> bool {
    calls(list, super::distinct_on::calls_an_aggregate)
}

/// Whether `sql` may have what [`rewrite`] reads: all that others pay.
fn concerns(sql: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case as has;
    if has(sql, b"having") {
        return true;
    }
    if !has(sql, b"group") {
        return false;
    }
    super::distinct_on::word_positions(sql, "GROUP").any(|at| {
        let Some(list) = super::distinct_on::strip_word(&sql[at + 5..], "BY") else { return false };
        if ["ALL", "DISTINCT"].iter().any(|word| super::distinct_on::strip_word(list, word).is_some()) {
            return true;
        }
        // `()` as an element: after a comma, or first.
        let b = list.as_bytes();
        let empty = |at: usize| b[at + 1..].iter().find(|c| !c.is_ascii_whitespace()) == Some(&b')');
        memchr::memchr_iter(b'(', b).any(|at| empty(at) && list[..at].trim_end().bytes().last().is_none_or(|c| c == b','))
    })
}

/// `sql` with each such clause as what it means; `None` where it has none.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if !concerns(sql) {
        return None;
    }
    let t = Text::new(sql)?;
    let mut edits = Vec::new();
    for select in 0..t.t.len() {
        if t.is(select, "SELECT") && (select == 0 || t.kind(select - 1) != Some(Kind::Dot)) {
            of_query(&t, select, &mut edits);
        }
    }
    (!edits.is_empty()).then(|| with_edits(sql, edits))
}

/// The edits of the query at `select`, those of the queries in it aside.
fn of_query(t: &Text<'_>, select: usize, edits: &mut Vec<(usize, usize, String)>) {
    let up = t.t[select].up;
    let mut hi = if up == NONE { t.t.len() } else { t.t[up].mate };
    if up == NONE && t.text(hi - 1) == ";" {
        hi -= 1;
    }
    let end = t.find(select + 1, hi, SETS).unwrap_or(hi);
    let from = t.find(select + 1, end, &["FROM"]);
    let after = from.unwrap_or(select) + 1;
    let having = t.find(after, end, &["HAVING"]);
    let group = t.find(after, end, &["GROUP"]).filter(|&at| t.is(at + 1, "BY"));
    let stop = |at: usize| t.find(at, end, AFTER).unwrap_or(end);
    // The clause at `at`, with the blank before it, as `to`.
    let edit = |at: usize, to: String| {
        let past = stop(at + 1);
        (t.t[at - 1].end, t.t[past - 1].end, if to.is_empty() { to } else { format!(" {to}") })
    };
    let list_end = t.find(select + 1, end, super::whole_rows::CLAUSES).unwrap_or(end);
    let list = t.span(select + 1, list_end);
    let read = |folds: fn(&str) -> bool| {
        calls(list, folds)
            || having.is_some_and(|at| calls(t.span(at + 1, stop(at + 1)), folds))
            || t.find(after, end, &["ORDER"]).is_some_and(|at| calls(t.span(at + 2, end), folds))
    };
    // Whether the list is worked out by the grouping set alone.
    let apart = || (select + 1..list_end).any(|i| t.is_any(i, &["SELECT", "OVER"]));
    const ONE_SET: &str = "GROUP BY GROUPING SETS (())";
    let Some(group) = group else {
        // `SELECT 1 HAVING true`, `SELECT (SELECT …) FROM t HAVING true`.
        let Some(having) = having.filter(|_| !read(super::distinct_on::may_call_an_aggregate)) else { return };
        if from.is_none() {
            decided_alone(t, select, end, Some(having), None, edits);
        } else if apart() {
            edits.push((t.t[having].start, t.t[having].start, format!("{ONE_SET} ")));
        }
        return;
    };
    let past = stop(group + 2);
    let mut first = group + 2;
    // (`GROUP BY ALL` alone is every item that folds nothing.)
    let all = t.is(first, "ALL") && past > first + 1;
    let sets = (first..past).any(|i| t.is_any(i, &["ROLLUP", "CUBE", "GROUPING"]));
    let once = t.is(first, "DISTINCT");
    first += usize::from(all || once);
    let elements = t.split(first, past);
    let kept: Vec<&str> = elements
        .iter()
        .filter(|&&(l, h)| !(h == l + 2 && t.paren(l) && t.text(l + 1) == ")"))
        .map(|&(l, h)| t.span(l, h))
        .collect();
    if !kept.is_empty() {
        if kept.len() < elements.len() || all || once && !sets {
            let once = if once && sets { "DISTINCT " } else { "" };
            edits.push(edit(group, format!("GROUP BY {once}{}", kept.join(", "))));
        }
        return;
    }
    if elements.is_empty() {
        return;
    }
    if read(super::distinct_on::calls_an_aggregate) {
        edits.push(edit(group, String::new()));
    } else if from.is_none() && !read(super::distinct_on::may_call_an_aggregate) {
        decided_alone(t, select, end, having, Some(group), edits);
    } else if from.is_some() && apart() && !read(super::distinct_on::may_call_an_aggregate) {
        edits.push(edit(group, ONE_SET.to_string()));
    } else {
        edits.push(edit(group, if having.is_some() { String::new() } else { "HAVING true".to_string() }));
    }
}

/// `SELECT 1 WHERE false HAVING true`: one group whatever its `WHERE` says,
/// which `HAVING` alone keeps or leaves out.
fn decided_alone(t: &Text<'_>, select: usize, end: usize, having: Option<usize>, group: Option<usize>, edits: &mut Vec<(usize, usize, String)>) {
    let condition = t.find(select + 1, end, &["WHERE"]);
    let Some(first) = [condition, group, having].into_iter().flatten().min() else { return };
    let past = t.find(having.or(group).unwrap_or(first) + 1, end, AFTER).unwrap_or(end);
    let decides = having.map(|at| format!(" WHERE {}", t.span(at + 1, past))).unwrap_or_default();
    edits.push((t.t[first - 1].end, t.t[past - 1].end, decides));
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn a_group_of_all_rows_is_written_without_its_clause() {
        for (sql, expected) in [
            ("SELECT count(*) FROM t GROUP BY ()", "SELECT count(*) FROM t"),
            ("SELECT count(*) FROM t GROUP BY ( ), () HAVING count(*) > 1 ORDER BY 1", "SELECT count(*) FROM t HAVING count(*) > 1 ORDER BY 1"),
            ("SELECT 1 FROM t WHERE a > 1 GROUP BY () LIMIT 1", "SELECT 1 FROM t WHERE a > 1 HAVING true LIMIT 1"),
            ("SELECT 1 FROM t GROUP BY () HAVING false", "SELECT 1 FROM t HAVING false"),
            ("SELECT (SELECT max(a) FROM u) FROM t GROUP BY ()", "SELECT (SELECT max(a) FROM u) FROM t GROUP BY GROUPING SETS (())"),
            ("SELECT rank() OVER () FROM t GROUP BY ();", "SELECT rank() OVER () FROM t GROUP BY GROUPING SETS (());"),
            ("SELECT count(*) OVER () FROM t GROUP BY ()", "SELECT count(*) OVER () FROM t GROUP BY GROUPING SETS (())"),
            ("SELECT max(a), count(*) FILTER (WHERE true) OVER () FROM t GROUP BY ()", "SELECT max(a), count(*) FILTER (WHERE true) OVER () FROM t"),
            ("SELECT sum(count(*)) OVER () FROM t GROUP BY ()", "SELECT sum(count(*)) OVER () FROM t"),
            ("INSERT INTO u SELECT 1, count(*) FROM t GROUP BY () RETURNING *", "INSERT INTO u SELECT 1, count(*) FROM t RETURNING *"),
            ("SELECT (SELECT 1) FROM t HAVING true", "SELECT (SELECT 1) FROM t GROUP BY GROUPING SETS (()) HAVING true"),
            ("SELECT 7 WHERE false GROUP BY ()", "SELECT 7"),
            ("SELECT 7 WHERE false HAVING 1 < 2 ORDER BY 1", "SELECT 7 WHERE 1 < 2 ORDER BY 1"),
            ("SELECT a, count(*) FROM t GROUP BY a, () ORDER BY 1", "SELECT a, count(*) FROM t GROUP BY a ORDER BY 1"),
            ("SELECT a FROM t GROUP BY (), ROLLUP (a)", "SELECT a FROM t GROUP BY ROLLUP (a)"),
            ("SELECT a FROM t GROUP BY DISTINCT a, b", "SELECT a FROM t GROUP BY a, b"),
            ("SELECT a FROM t GROUP BY ALL a", "SELECT a FROM t GROUP BY a"),
            (
                "SELECT x FROM (SELECT max(a) x FROM t GROUP BY ()) q UNION SELECT 1 FROM t GROUP BY ()",
                "SELECT x FROM (SELECT max(a) x FROM t) q UNION SELECT 1 FROM t HAVING true",
            ),
        ] {
            assert_eq!(rewrite(sql).as_deref(), Some(expected), "{sql}");
        }
        for sql in [
            "SELECT a FROM t GROUP BY a HAVING count(*) > 1",
            "SELECT count(*) FROM t HAVING count(*) > 1",
            "SELECT 1 FROM t HAVING true",
            "SELECT a, count(*) FROM t GROUP BY GROUPING SETS ((a), ())",
            "SELECT a FROM t GROUP BY DISTINCT GROUPING SETS ((a), (a))",
            "SELECT a FROM t GROUP BY f(), a",
            "SELECT a, count(*) FROM t GROUP BY ALL",
            "SELECT count(*) WHERE false HAVING true",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }
}
