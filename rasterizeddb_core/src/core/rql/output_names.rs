//! `ORDER BY x` where two output columns are called `x`.
//!
//! PostgreSQL sorts by the output column of that name, and refuses when two
//! that are not the same expression have it: `SELECT k AS x, v AS x FROM t
//! ORDER BY x` is 42702, `ORDER BY "x" is ambiguous`. It was sorted by the
//! first. `GROUP BY x` is refused the same way where no input column is
//! called `x` (an input column is meant before an output one there).

use super::whole_rows::{Kind, Text, with_edits};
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

/// `sql` with each term of an `ORDER BY`, a `GROUP BY` or a `DISTINCT ON` that
/// is a name or a position in parentheses written without them: they say
/// nothing, so `ORDER BY (x)` sorts by the output column `x` too. A group in
/// `GROUP BY (x, y)` is its columns, each such a term. `None` where there is
/// none.
pub(crate) fn bare_terms(sql: &str) -> Option<String> {
    if !lists_terms(sql) {
        return None;
    }
    let t = Text::new(sql)?;
    // Words an expression goes on with after its first operand.
    const GOES_ON: &[&str] = &[
        "AND", "OR", "IS", "IN", "NOT", "LIKE", "ILIKE", "SIMILAR", "BETWEEN", "COLLATE", "AT", "OVERLAPS", "ISNULL", "NOTNULL", "OPERATOR",
    ];
    let mut edits = Vec::new();
    // The terms in `lo..hi`, up to the clause after them.
    let mut terms = |lo: usize, hi: usize, groups: bool| {
        let mut i = lo;
        let mut starts = true;
        while i < hi {
            if starts && t.paren(i) {
                let end = t.t[i].mate;
                let ends = match t.kind(end + 1) {
                    None | Some(Kind::Comma | Kind::Close) => true,
                    Some(Kind::Word) => !t.is_any(end + 1, GOES_ON),
                    _ => t.text(end + 1) == ";",
                };
                let (mut open, mut close) = (i, end);
                while t.paren(open + 1) && t.t[open + 1].mate + 1 == close {
                    (open, close) = (open + 1, close - 1);
                }
                let parts = t.split(open + 1, close);
                if ends && !parts.is_empty() && (groups || parts.len() == 1) && parts.iter().all(|&(lo, hi)| is_plain(&t, lo, hi)) {
                    edits.push((t.t[i].start, t.t[end].end, format!(" {} ", t.span(open + 1, close))));
                }
            }
            starts = t.kind(i) == Some(Kind::Comma);
            if t.is_any(i, &["LIMIT", "OFFSET", "FETCH", "FOR", "HAVING", "WINDOW", "ORDER", "ROWS", "RANGE", "UNION", "INTERSECT", "EXCEPT"]) {
                break;
            }
            i = t.next(i);
        }
    };
    for i in 1..t.t.len() {
        if t.is(i, "BY") && t.is_any(i - 1, &["ORDER", "GROUP"]) {
            terms(i + 1, t.levels(i)[0].1, t.is(i - 1, "GROUP"));
        } else if t.is(i, "ON") && t.is(i - 1, "DISTINCT") && t.paren(i + 1) {
            terms(i + 2, t.t[i + 1].mate, false);
        }
    }
    (!edits.is_empty()).then(|| with_edits(sql, edits))
}

/// `sql` with `ORDER BY x USING <` written as the direction it is, `ASC`, and
/// `USING >` as `DESC`; the refusal for an operator that sorts nothing.
pub(crate) fn sort_operators(sql: &str) -> Result<Option<String>, String> {
    if !super::distinct_on::has_word(sql, "USING") {
        return Ok(None);
    }
    let Some(t) = Text::new(sql) else { return Ok(None) };
    let mut edits = Vec::new();
    for i in 1..t.t.len() {
        if !t.is(i, "USING") {
            continue;
        }
        // `OPERATOR(pg_catalog.<)`.
        let spelled = t.is(i + 1, "OPERATOR") && t.paren(i + 2);
        let mut lo = i + 1;
        if spelled {
            lo = if t.kind(i + 4) == Some(Kind::Dot) { i + 5 } else { i + 3 };
        }
        let mut hi = lo;
        while t.kind(hi) == Some(Kind::Other)
            && matches!(t.text(hi), "<" | ">" | "=" | "~")
            && (hi == lo || t.t[hi - 1].end == t.t[hi].start)
        {
            hi += 1;
        }
        if hi == lo || spelled && hi != t.t[i + 2].mate {
            continue;
        }
        let direction = match t.span(lo, hi) {
            "<" => "ASC",
            ">" => "DESC",
            "~<~" => "COLLATE \"C\" ASC",
            "~>~" => "COLLATE \"C\" DESC",
            other => return Err(format!("operator {other} is not a valid ordering operator")),
        };
        let end = if spelled { hi } else { hi - 1 };
        edits.push((t.t[i].start, t.t[end].end, format!(" {direction} ")));
    }
    Ok((!edits.is_empty()).then(|| with_edits(sql, edits)))
}

/// Whether the tokens `lo..hi` are a column's name, qualified or not, or a
/// position.
fn is_plain(t: &Text<'_>, lo: usize, hi: usize) -> bool {
    const VALUES: &[&str] = &[
        "NULL", "TRUE", "FALSE", "DEFAULT", "USER", "SESSION_USER", "SYSTEM_USER", "LOCALTIME", "LOCALTIMESTAMP", "CURRENT_DATE", "CURRENT_TIME",
        "CURRENT_TIMESTAMP", "CURRENT_USER", "CURRENT_ROLE", "CURRENT_CATALOG", "CURRENT_SCHEMA",
    ];
    if hi == lo + 1 && t.text(lo).bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    hi > lo
        && (hi - lo) % 2 == 1
        && (lo..hi).all(|i| match (i - lo) % 2 {
            0 => match t.kind(i) {
                Some(Kind::Quoted) => true,
                Some(Kind::Word) => {
                    t.text(i).starts_with(|c: char| c.is_alphabetic() || c == '_') && !t.is_any(i, VALUES)
                }
                _ => false,
            },
            _ => t.kind(i) == Some(Kind::Dot),
        })
}

/// Whether `sql` may have such a list: one look over its bytes.
fn lists_terms(sql: &str) -> bool {
    use crate::core::sql_scan::is_identifier_byte;
    let bytes = sql.as_bytes();
    let ends_with = |text: &[u8], word: &[u8]| text.len() >= word.len() && text[text.len() - word.len()..].eq_ignore_ascii_case(word);
    memchr::memchr_iter(b'(', bytes).next().is_some()
        && memchr::memchr2_iter(b'y', b'Y', bytes).any(|at| {
            at > 1
                && bytes[at - 1].eq_ignore_ascii_case(&b'b')
                && bytes.get(at + 1).is_none_or(|b| !is_identifier_byte(*b))
                && bytes[at - 2].is_ascii_whitespace()
                && {
                    let before = bytes[..at - 1].trim_ascii_end();
                    ends_with(before, b"order") || ends_with(before, b"group")
                }
        })
        || memchr::memchr2_iter(b't', b'T', bytes).any(|at| {
            ends_with(&bytes[..=at], b"distinct") && {
                let after = bytes[at + 1..].trim_ascii_start();
                after.len() > 2 && after[..2].eq_ignore_ascii_case(b"on") && after[2..].trim_ascii_start().starts_with(b"(")
            }
        })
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
    fn a_name_in_parentheses_is_the_name() {
        let plain = |sql: &str| bare_terms(sql).map(|text| text.split_whitespace().collect::<Vec<_>>().join(" "));
        for (sql, expected) in [
            ("SELECT -id AS id FROM t ORDER BY (id)", "SELECT -id AS id FROM t ORDER BY id"),
            ("SELECT id FROM t ORDER BY ((t.id)) DESC, (2), (a + b) LIMIT 1", "SELECT id FROM t ORDER BY t.id DESC, 2 , (a + b) LIMIT 1"),
            ("SELECT x, y FROM t GROUP BY (x, y), (z) HAVING (x) > 1", "SELECT x, y FROM t GROUP BY x, y , z HAVING (x) > 1"),
            ("SELECT DISTINCT ON ((x)) x FROM t ORDER BY (\"X y\")", "SELECT DISTINCT ON ( x ) x FROM t ORDER BY \"X y\""),
            ("SELECT * FROM (SELECT id FROM t ORDER BY (id)) s", "SELECT * FROM (SELECT id FROM t ORDER BY id ) s"),
        ] {
            assert_eq!(plain(sql).as_deref(), Some(expected), "{sql}");
        }
        for sql in [
            "SELECT id FROM t ORDER BY (id) + 1",
            "SELECT id FROM t ORDER BY (id)::text, (id) COLLATE \"C\", (id) IS NULL",
            "SELECT id FROM t ORDER BY (id, a)",
            "SELECT id FROM t GROUP BY (), rollup (a), f(a)",
            "SELECT id FROM t ORDER BY (SELECT id), (NULL), (current_date)",
            "SELECT id FROM t WHERE (id) = 1",
            "SELECT 'ORDER BY (id)'",
        ] {
            assert_eq!(plain(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_sort_operator_is_a_direction() {
        let read = |sql: &str| {
            sort_operators(sql).map(|text| text.map(|text| text.split_whitespace().collect::<Vec<_>>().join(" ")))
        };
        for (sql, expected) in [
            ("SELECT a FROM t ORDER BY a USING <, b USING > NULLS LAST", "SELECT a FROM t ORDER BY a ASC , b DESC NULLS LAST"),
            ("SELECT a FROM t ORDER BY a USING OPERATOR(pg_catalog.>)", "SELECT a FROM t ORDER BY a DESC"),
            ("SELECT a FROM t ORDER BY a USING ~<~", "SELECT a FROM t ORDER BY a COLLATE \"C\" ASC"),
        ] {
            assert_eq!(read(sql), Ok(Some(expected.to_string())), "{sql}");
        }
        for sql in ["SELECT a FROM t JOIN u USING (a)", "CREATE INDEX i ON t USING btree (a)", "SELECT 'x using <'"] {
            assert_eq!(read(sql), Ok(None), "{sql}");
        }
        assert_eq!(read("SELECT a FROM t ORDER BY a USING ="), Err("operator = is not a valid ordering operator".to_string()));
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
