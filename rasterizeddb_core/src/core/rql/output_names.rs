//! `ORDER BY x` where two output columns are called `x`.
//!
//! PostgreSQL sorts by the output column of that name, and refuses when two
//! that are not the same expression have it: `SELECT k AS x, v AS x FROM t
//! ORDER BY x` is 42702, `ORDER BY "x" is ambiguous`. It was sorted by the
//! first. `GROUP BY x` is refused the same way where no input column is
//! called `x` (an input column is meant before an output one there).

use super::distinct_on::{as_identifier, figure_name, norm, phrase_end, sort_term, strip_word};
use crate::core::rql::join::{find_keyword, find_phrase};
use crate::core::rql::lexer_ct::split_definitions;

/// PostgreSQL's refusal for `sql`, or `None`. `columns_of` names a
/// relation's columns, `None` for one it does not know.
pub(crate) fn ambiguous(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let has = |w: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, w);
    if !has(b"order") && !has(b"group") {
        return None;
    }
    // Each query in parentheses, then the one outside them.
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let inside = sql[i + 1..].trim_start();
            if ["SELECT", "WITH"].iter().any(|k| crate::core::sql_scan::starts_with_keyword(inside, k)) {
                let close = crate::core::rql::expr::matching_paren(sql, i)?;
                if let Some(refusal) = ambiguous(&sql[i + 1..close], columns_of) {
                    return Some(refusal);
                }
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    of_query(&sql[find_keyword(sql, "SELECT", 0)?..], columns_of)
}

/// PostgreSQL's 42601 for a statement sorted by a string: `ORDER BY 'o'`
/// names no column and is no position ("non-integer constant in ORDER BY").
/// It sorted nothing here, and the statement was answered.
pub(crate) fn constant_sort(sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"order") {
        return None;
    }
    let words = ["ORDER", "BY"];
    let at = find_phrase(sql, &words, 0)?;
    let start = phrase_end(sql, at, &words);
    let end = ["LIMIT", "OFFSET", "FETCH", "FOR", "RETURNING", "ON"].iter().filter_map(|w| find_keyword(sql, w, start)).min().unwrap_or(sql.len());
    split_definitions(sql[start..end].trim_end().trim_end_matches(';')).iter().find_map(|raw| {
        let term = sort_term(raw)?.0.trim();
        let inner = term.strip_prefix(QUOTE)?.strip_suffix(QUOTE)?;
        (!inner.replace("''", "").contains(QUOTE)).then(|| "non-integer constant in ORDER BY".to_string())
    })
}

const QUOTE: char = 0x27 as char;

fn of_query(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let mut list_text = strip_word(sql, "SELECT")?;
    if let Some(rest) = strip_word(list_text, "DISTINCT") {
        if strip_word(rest, "ON").is_some() {
            return None;
        }
        list_text = rest;
    }
    let list_at = sql.len() - list_text.len();
    let from_at = find_keyword(sql, "FROM", list_at)?;
    // A set operation sorts by its own columns and refuses for itself.
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(sql, w, from_at).is_some()) {
        return None;
    }
    let clause = |words: &[&str; 2], ends: &[&str]| {
        let at = find_phrase(sql, words, from_at)?;
        let start = phrase_end(sql, at, words);
        let end = ends.iter().filter_map(|w| find_keyword(sql, w, start)).min().unwrap_or(sql.len());
        Some(&sql[start..end])
    };
    let order = clause(&["ORDER", "BY"], &["LIMIT", "OFFSET", "FETCH", "FOR"]);
    let group = clause(&["GROUP", "BY"], &["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]);
    let sorted: Vec<String> = order
        .map(split_definitions)
        .unwrap_or_default()
        .iter()
        .filter_map(|raw| as_identifier(sort_term(raw)?.0).map(|(n, q)| folded(n, q)))
        .collect();
    let grouped: Vec<String> = group
        .map(split_definitions)
        .unwrap_or_default()
        .iter()
        .filter_map(|raw| as_identifier(raw).map(|(n, q)| folded(n, q)))
        .collect();
    if sorted.is_empty() && grouped.is_empty() {
        return None;
    }
    let mut items: Vec<(String, String)> = Vec::new();
    for raw in split_definitions(&sql[list_at..from_at]) {
        let raw = raw.trim();
        // What a `*` expands to is not looked up: it is never called
        // ambiguous here.
        if raw.is_empty() || raw == "*" || raw.ends_with(".*") {
            continue;
        }
        let (expr, alias) = super::lexer_query::split_alias(raw);
        items.push((alias.unwrap_or_else(|| figure_name(expr)), expr.trim().to_string()));
    }
    let twice = |name: &str| {
        let mut named = items.iter().filter(|(n, _)| n == name).map(|(_, e)| e);
        let Some(first) = named.next() else { return false };
        named.any(|other| differ(first, other))
    };
    if let Some(name) = sorted.iter().find(|n| twice(n)) {
        return Some(format!("ORDER BY \"{name}\" is ambiguous"));
    }
    let name = grouped.iter().find(|n| twice(n))?;
    let body_end = ["WHERE", "GROUP"].iter().filter_map(|w| find_keyword(sql, w, from_at)).min().unwrap_or(sql.len());
    let relations = crate::core::rql::join::parse_from_clause(sql[from_at + "FROM".len()..body_end].trim()).ok()?;
    for r in &relations {
        if columns_of(&r.table)?.iter().any(|c| c == name) {
            return None;
        }
    }
    Some(format!("GROUP BY \"{name}\" is ambiguous"))
}

fn folded(name: &str, quoted: bool) -> String {
    if quoted { name.to_string() } else { name.to_ascii_lowercase() }
}

/// Whether two select items are certainly not the same expression. `k` and
/// `t.k` may be; so may two that differ by a cast, which is nothing where
/// the column has that type.
fn differ(a: &str, b: &str) -> bool {
    let (a, b) = (norm(a), norm(b));
    if a == b {
        return false;
    }
    let (ca, cb) = (column(&a), column(&b));
    match (ca, cb) {
        (Some((qa, na)), Some((qb, nb))) => na != nb || matches!((qa, qb), (Some(x), Some(y)) if x != y),
        _ => {
            let cast = |t: &str| t.contains("::") || t.contains("cast(") || t.contains("cast (");
            !cast(&a) && !cast(&b) && unqualified(&a) != unqualified(&b)
        }
    }
}

/// `t.k` or `k` as its qualifier and column.
fn column(text: &str) -> Option<(Option<&str>, &str)> {
    match text.split_once('.') {
        Some((q, c)) => Some((Some(as_identifier(q)?.0), as_identifier(c)?.0)),
        None => Some((None, as_identifier(text)?.0)),
    }
}

/// `text` without the qualifiers of its columns.
fn unqualified(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        let mut end = i;
        while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_' || bytes[end] >= 0x80) {
            end += 1;
        }
        if end == i {
            end += 1;
        } else if bytes.get(end) == Some(&b'.') && !bytes[i].is_ascii_digit() {
            i = end + 1;
            continue;
        }
        out.push_str(&text[i..end]);
        i = end;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sort_by_a_string_is_refused() {
        for sql in ["SELECT 'n' ORDER BY 'o'", "select k from t order by k, 'it''s' desc limit 1", "INSERT INTO t SELECT 1 ORDER BY 'a' RETURNING k"] {
            assert_eq!(constant_sort(sql).as_deref(), Some("non-integer constant in ORDER BY"), "{sql}");
        }
        for sql in [
            "SELECT k FROM t ORDER BY k",
            "SELECT k FROM t ORDER BY 1",
            "SELECT k FROM t ORDER BY s || 'a'",
            "SELECT string_agg(s, ',' ORDER BY 'a') FROM t",
            "SELECT rank() OVER (ORDER BY 'a') FROM t",
            "SELECT k FROM t ORDER BY 'a' || s, 'b'::text",
            "SELECT 'order by ''x'''",
        ] {
            assert_eq!(constant_sort(sql), None, "{sql}");
        }
    }

    fn says(sql: &str) -> Option<String> {
        ambiguous(sql, &|t| (t == "rb").then(|| ["k", "g", "v", "s"].map(str::to_string).to_vec()))
    }

    #[test]
    fn two_columns_of_one_name_are_not_sorted_by() {
        let x = Some("ORDER BY \"x\" is ambiguous".to_string());
        assert_eq!(says("SELECT k AS x, v AS x FROM rb ORDER BY x"), x);
        assert_eq!(says("SELECT DISTINCT k AS x, v AS x FROM rb ORDER BY 1, x DESC LIMIT 1"), x);
        assert_eq!(says("SELECT g AS x, sum(v) AS x FROM rb GROUP BY g ORDER BY x"), x);
        assert_eq!(says("SELECT 1 FROM (SELECT k AS x, v AS x FROM rb ORDER BY x) q"), x);
        assert_eq!(says("INSERT INTO u SELECT k AS x, v AS x FROM rb ORDER BY x"), x);
        assert_eq!(says("SELECT a.k, b.k FROM rb a JOIN rb b ON a.k = b.k ORDER BY k"), Some("ORDER BY \"k\" is ambiguous".into()));
    }

    #[test]
    fn the_same_expression_twice_is_one_column() {
        for sql in [
            "SELECT k AS x, k AS x FROM rb ORDER BY x",
            "SELECT k AS x, rb.k AS x FROM rb ORDER BY x",
            "SELECT k+1 AS x, rb.k + 1 AS x FROM rb ORDER BY x",
            "SELECT k AS x, k::int AS x FROM rb ORDER BY x",
            "SELECT k AS x, v AS x FROM rb ORDER BY 1",
            "SELECT k AS x, v AS x FROM rb ORDER BY x + 1",
            "SELECT k AS v, v AS s FROM rb ORDER BY v",
            "SELECT k, rb.* FROM rb ORDER BY k",
            "SELECT k AS x, v AS x FROM rb",
            "SELECT 'é' AS é, 'é' AS é FROM rb ORDER BY é",
        ] {
            assert_eq!(says(sql), None, "{sql}");
        }
    }

    #[test]
    fn group_by_means_an_input_column_first() {
        assert_eq!(says("SELECT g AS x, v AS x, count(*) FROM rb GROUP BY x, 2"), Some("GROUP BY \"x\" is ambiguous".into()));
        assert_eq!(says("SELECT g AS k, v AS k, count(*) FROM rb GROUP BY k, g, v"), None);
        assert_eq!(says("SELECT g AS x, v AS x, count(*) FROM unknown GROUP BY x"), None);
    }
}
