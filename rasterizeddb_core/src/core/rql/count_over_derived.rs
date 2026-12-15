//! `SELECT count(*) FROM (SELECT … FROM … WHERE … ORDER BY …) AS sub`, as
//! the count of the inner FROM and WHERE.
//!
//! Paginators send this shape to learn the page count (SeaORM's
//! `paginate().num_items()`, Laravel's and Rails' counts over a query that
//! carries its ORDER BY). Run as written, the derived table was materialised
//! whole — every column of every matching row, then sorted — only to be
//! counted: 9,738 rows of ~16 KB text/jsonb, 160 MB and 1.3–1.5 s for one
//! domain, where the plain `count(*) … WHERE domain_id = $1` takes 1.7 ms. On
//! a production shard the materialisation took the server down.
//!
//! The rewrite holds only where the inner query's rows are exactly its FROM
//! and WHERE's rows: no DISTINCT, GROUP BY, HAVING, LIMIT/OFFSET/FETCH, set
//! operation, locking clause or WINDOW, and a select list of column
//! references and constants only — no call, so no aggregate, set-returning,
//! window or volatile function, and no subquery. ORDER BY changes no count.

use crate::core::sql_scan::{is_identifier_byte, skip_comment, skip_quoted};

/// The words at parenthesis depth 0 of `sql`, upper-cased, with their byte
/// offsets; `None` when a comment or an unbalanced parenthesis makes the
/// text one this reader does not trust.
fn top_level_words(sql: &str) -> Option<Vec<(usize, String)>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if skip_comment(bytes, i).is_some() {
            return None;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth = depth.checked_sub(1)?,
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && is_identifier_byte(bytes[i]) {
                    i += 1;
                }
                if depth == 0 && (start == 0 || !is_identifier_byte(bytes[start - 1]) && bytes[start - 1] != b'$') {
                    out.push((start, sql[start..i].to_ascii_uppercase()));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    (depth == 0).then_some(out)
}

/// Whether a select list is column references and constants only: nothing
/// that calls (a parenthesis) or reads a subquery.
fn plain_select_list(list: &str) -> bool {
    let bytes = list.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            return false;
        }
        i += 1;
    }
    !list.trim().is_empty()
}

/// The outer `SELECT count(*) [AS name] FROM`: the text before its FROM, or
/// `None` when the prefix is anything else.
fn count_prefix(prefix: &str) -> Option<&str> {
    let spaced = prefix.replace('(', " ( ").replace(')', " ) ");
    let words: Vec<String> = spaced.split_whitespace().map(str::to_ascii_lowercase).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let rest = match words.as_slice() {
        ["select", "count", "(", "*" | "1", ")", rest @ ..] => rest,
        _ => return None,
    };
    let plain_name = |w: &str| !w.is_empty() && w.bytes().all(|b| is_identifier_byte(b) || b == b'"');
    match rest {
        ["from"] => {}
        ["as", name, "from"] if plain_name(name) => {}
        _ => return None,
    }
    let from = prefix.len() - prefix.trim_end().len();
    let trimmed = &prefix[..prefix.len() - from];
    // The trailing FROM, cut off.
    Some(&trimmed[..trimmed.len() - 4])
}

/// Whether `sql` is `SELECT count(*) [AS name] FROM (…) alias` and nothing
/// more, the derived table being the text at `start..end`: what its rows
/// hold is not read, only how many there are.
pub(crate) fn counts_all_of(sql: &str, start: usize, end: usize) -> bool {
    let after = sql[end..].trim();
    (after.is_empty() || after == ";") && count_prefix(&sql[..start]).is_some()
}

/// The statement as a count of the derived table's FROM and WHERE, when it
/// is that shape and the rewrite keeps its answer; `None` otherwise.
pub fn rewrite(sql: &str) -> Option<String> {
    let (start, end, inner, _alias) = crate::core::rql::cte::next_derived_table(sql)?;
    let after = sql[end..].trim();
    if !(after.is_empty() || after == ";") {
        return None;
    }
    let head = count_prefix(&sql[..start])?;

    let words = top_level_words(&inner)?;
    if words.first().map(|(_, w)| w.as_str()) != Some("SELECT") {
        return None;
    }
    const REFUSED: &[&str] = &[
        "DISTINCT", "GROUP", "HAVING", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "FOR", "WINDOW", "INTO",
        "WITH", "TOP",
    ];
    if words.iter().skip(1).any(|(_, w)| REFUSED.contains(&w.as_str())) {
        return None;
    }
    let from_at = words.iter().find(|(_, w)| w == "FROM").map(|(at, _)| *at)?;
    if !plain_select_list(&inner[words[0].0 + "SELECT".len()..from_at]) {
        return None;
    }
    // ORDER BY is the last clause left: the count stops before it.
    let order_at = words
        .windows(2)
        .find(|pair| pair[0].1 == "ORDER" && pair[1].1 == "BY")
        .map(|pair| pair[0].0)
        .unwrap_or(inner.len());
    if order_at < from_at {
        return None;
    }
    // The inner FROM is itself a derived table or VALUES list (a session
    // relation such as pg_stat_activity is one): the passes after this one
    // expect it inside a SELECT, and as a bare `FROM (VALUES …)` it was
    // read as a table named "(values". It is materialised either way.
    if inner[from_at + "FROM".len()..].trim_start().starts_with('(') {
        return None;
    }
    Some(format!("{}{}", head, inner[from_at..order_at].trim_end()))
}

/// The select list of a statement [`counts_all_of`] answers for, reading the
/// count from the column `count` of `relation`.
pub(crate) fn read_count_from(sql: &str, start: usize, relation: &str) -> Option<String> {
    let head = count_prefix(&sql[..start])?;
    let name = head[head.rfind(')')? + 1..].trim();
    Some(format!("SELECT \"count\" {} FROM {relation}", if name.is_empty() { "AS \"count\"" } else { name }))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn a_paginators_count_reads_the_inner_from_and_where() {
        assert_eq!(
            rewrite("SELECT COUNT(*) FROM (SELECT * FROM r WHERE domain_id = $1 ORDER BY created_at DESC) AS sub").as_deref(),
            Some("SELECT COUNT(*) FROM r WHERE domain_id = $1")
        );
        // SeaORM's spelling: a named count, quoted names, a column list.
        assert_eq!(
            rewrite(
                r#"SELECT COUNT(*) AS num_items FROM (SELECT "r"."id", "r"."body" FROM "r" WHERE "r"."d" = 'a(b' ORDER BY "r"."id" ASC) AS "sub_query""#
            )
            .as_deref(),
            Some(r#"SELECT COUNT(*) AS num_items FROM "r" WHERE "r"."d" = 'a(b'"#)
        );
        assert_eq!(rewrite("select count(1) from (select a, 1 from t join u on t.x = u.x) s;").as_deref(), Some("select count(1) from t join u on t.x = u.x"));
    }

    #[test]
    fn a_count_whose_rows_the_inner_query_shapes_is_left() {
        for sql in [
            "SELECT count(*) FROM (SELECT * FROM t ORDER BY a LIMIT 10) s",
            "SELECT count(*) FROM (SELECT * FROM t OFFSET 5) s",
            "SELECT count(*) FROM (SELECT DISTINCT a FROM t) s",
            "SELECT count(*) FROM (SELECT a FROM t GROUP BY a) s",
            "SELECT count(*) FROM (SELECT max(a) FROM t) s",
            "SELECT count(*) FROM (SELECT generate_series(1, a) FROM t) s",
            "SELECT count(*) FROM (SELECT nextval('q') FROM t) s",
            "SELECT count(*) FROM (SELECT row_number() OVER () FROM t) s",
            "SELECT count(*) FROM (SELECT a FROM t UNION SELECT a FROM u) s",
            "SELECT count(*) FROM (SELECT a FROM t FOR UPDATE) s",
            "SELECT count(*) FROM (SELECT (SELECT 1) FROM t) s",
            "SELECT count(*) FROM (SELECT 1) s",
            "SELECT count(a) FROM (SELECT a FROM t) s",
            "SELECT count(*), 1 FROM (SELECT a FROM t) s",
            "SELECT count(*) FROM (SELECT a FROM t) s WHERE s.a > 1",
            "SELECT count(*) FROM (SELECT a FROM t) s JOIN u ON true",
            "SELECT count(*) FROM (SELECT a FROM t -- x\n) s",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }

    #[test]
    fn words_in_strings_and_nested_parentheses_are_not_clauses() {
        assert_eq!(
            rewrite("SELECT count(*) FROM (SELECT a FROM t WHERE b = 'LIMIT 1' AND c IN (SELECT c FROM u LIMIT 3) ORDER BY a) s").as_deref(),
            Some("SELECT count(*) FROM t WHERE b = 'LIMIT 1' AND c IN (SELECT c FROM u LIMIT 3)")
        );
    }

    #[test]
    fn a_derived_table_inside_is_left_whole() {
        // `count(*)` over pg_stat_activity was "relation '(VALUES' does not exist".
        assert_eq!(rewrite("SELECT count(*) FROM (SELECT * FROM (VALUES (1),(2)) AS v(x)) s"), None);
        assert_eq!(rewrite("SELECT count(*) FROM (SELECT x FROM ( SELECT 1 AS x ) q) s"), None);
    }
}
