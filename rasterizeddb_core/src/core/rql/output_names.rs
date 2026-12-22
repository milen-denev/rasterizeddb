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
/// the column has that type, or by parentheses.
fn differ(a: &str, b: &str) -> bool {
    let (a, b) = (norm(a), norm(b));
    if a == b {
        return false;
    }
    match (column(&a), column(&b)) {
        (Some((qa, na)), Some((qb, nb))) => na != nb || matches!((qa, qb), (Some(x), Some(y)) if x != y),
        _ => {
            let cast = |t: &str| t.contains("::") || t.contains("cast(") || t.contains("cast (");
            !cast(&a) && !cast(&b) && bare(&a) != bare(&b)
        }
    }
}

/// `k`, `t.k` or `s.t.k`, quoted or not, as its relation and column.
fn column(text: &str) -> Option<(Option<&str>, &str)> {
    let bytes = text.as_bytes();
    let (mut parts, mut start, mut i) = (Vec::new(), 0usize, 0usize);
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i = crate::core::sql_scan::skip_quoted(bytes, i)?.max(i + 1);
            continue;
        }
        if bytes[i] == b'.' {
            parts.push(as_identifier(&text[start..i])?.0);
            start = i + 1;
        }
        i += 1;
    }
    let name = as_identifier(&text[start..])?.0;
    Some((parts.last().copied(), name))
}

/// `text` without the qualifiers of its columns, the quotes a name does not
/// need, and its parentheses. Two expressions may become one by that, which
/// only leaves an ambiguity unsaid.
fn bare(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < bytes.len() {
        let mut end = i;
        let mut name = &text[i..i];
        if let Some(close) = crate::core::sql_scan::skip_quoted(bytes, i) {
            end = close.max(i + 1);
            name = &text[i..end];
            if bytes[i] == b'"' {
                name = as_identifier(name).map(|(n, _)| n).filter(|n| plain(n)).unwrap_or(name);
            }
        } else {
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_' || bytes[end] >= 0x80) {
                end += 1;
            }
            if end > i {
                name = &text[i..end];
            }
        }
        if end == i {
            if !matches!(bytes[i], b'(' | b')') {
                out.push(bytes[i] as char);
            }
            i += 1;
            continue;
        }
        if bytes.get(end) == Some(&b'.') && !bytes[i].is_ascii_digit() && bytes[i] != b'\'' {
            i = end + 1;
            continue;
        }
        out.push_str(name);
        i = end;
    }
    out
}

/// Whether `name` means the same with and without quotes.
fn plain(name: &str) -> bool {
    name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(says("SELECT \"k\" AS x, \"public\".\"rb\".\"v\" AS x FROM rb ORDER BY x"), x);
        assert_eq!(says("SELECT (v) + 1 AS x, v + 2 AS x FROM rb ORDER BY x"), x);
        assert_eq!(says("SELECT s || 'a' AS x, s || 'A' AS x FROM rb ORDER BY x"), x);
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
            "SELECT \"public\".\"rb\".\"k\", \"rb\".\"k\" FROM \"public\".\"rb\" ORDER BY \"k\"",
            "SELECT \"public\".\"rb\".\"k\", \"k\" FROM \"public\".\"rb\" ORDER BY \"k\"",
            "SELECT v+1 AS x, (v)+1 AS x FROM rb ORDER BY x",
            "SELECT rb.v + 1 AS x, \"public\".\"rb\".\"v\" + (1) AS x FROM rb ORDER BY x",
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
