//! Two columns of one query whose names differ only by case: `SELECT id AS
//! "a", n AS "A"`, in a `WITH` item, a derived table or a view.
//!
//! Every reader here finds a column by its name in any case, so the second of
//! them gave the first one's values. Such a name is written with a stand-in
//! for each of its capitals (`"_0x41_"` for `"A"`), as a name's spaces are,
//! wherever the statement has it, and shown as it was
//! (`sql_scan::shown_spaces`). A stored table has no two such columns.

use super::whole_rows::{Kind, Text, is_temporary};
use crate::core::database::Database;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_comment, skip_quoted};

/// The start of the stand-in of every capital, `_0x41_` to `_0x5a_`.
const STAND_IN: [&[u8]; 2] = [b"_0x4", b"_0x5"];

/// `name` with a stand-in for each of its capitals.
fn marked(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 6);
    for c in name.chars() {
        if c.is_ascii_uppercase() { out.push_str(&crate::core::sql_scan::capital_stand_in(c)) } else { out.push(c) }
    }
    out
}

/// The quoted names of `sql` with a capital, each once. Stops at the first
/// for a statement that has none of the rest.
fn names_with_capitals(sql: &str) -> Vec<&str> {
    let b = sql.as_bytes();
    let mut out: Vec<&str> = Vec::new();
    let mut i = 0;
    while let Some(next) = memchr::memchr3(b'"', b'\'', b'$', &b[i..]) {
        i += next;
        let end = skip_quoted(b, i).unwrap_or(i + 1).max(i + 1).min(b.len());
        if b[i] == b'"'
            && let Some(name) = sql.get(i + 1..end - 1)
            && name.bytes().any(|c| c.is_ascii_uppercase())
            && !out.contains(&name)
        {
            out.push(name);
        }
        i = end;
    }
    out
}

/// Whether one of `names` stands in `sql` in another spelling too.
fn spelled_twice(sql: &str, names: &[&str]) -> bool {
    let b = sql.as_bytes();
    let part = |c: u8| is_identifier_byte(c) || c >= 0x80;
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\'' || b[i] == b'$' {
            i = skip_quoted(b, i).unwrap_or(i + 1).max(i + 1);
            continue;
        }
        if !part(b[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < b.len() && part(b[i]) {
            i += 1;
        }
        // One without quotes is in small letters whatever it is written in.
        let word = &b[start..i];
        let quoted = start > 0 && b[start - 1] == b'"';
        if names.iter().any(|n| n.len() == word.len() && n.as_bytes().eq_ignore_ascii_case(word) && !(quoted && n.as_bytes() == word)) {
            return true;
        }
    }
    // A name with a space or a mark in it is no one word above.
    names.iter().enumerate().any(|(at, n)| names[..at].iter().any(|o| o.eq_ignore_ascii_case(n)))
}

/// `sql` with such names marked; `None` when it has none. An error where one
/// of them is a stored column's own name and is read outside of its query.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Result<Option<String>, String> {
    if memchr::memchr(b'"', sql.as_bytes()).is_none() {
        return Ok(None);
    }
    // The columns of one `SELECT` are what this is about.
    let first = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '(').split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    let reads = ["SELECT", "WITH", "EXPLAIN", "DECLARE", "PREPARE"].iter().any(|w| first.eq_ignore_ascii_case(w));
    let writes = ["INSERT", "UPDATE", "DELETE", "MERGE", "CREATE"].iter().any(|w| first.eq_ignore_ascii_case(w));
    if !reads && !(writes && contains_ignore_ascii_case(sql, b"SELECT")) {
        return Ok(None);
    }
    let names = names_with_capitals(sql);
    if names.is_empty() {
        return Ok(None);
    }
    let marks = STAND_IN.iter().any(|m| memchr::memmem::find(sql.as_bytes(), m).is_some());
    if !marks && !spelled_twice(sql, &names) {
        return Ok(None);
    }
    let columns_of = |name: &str| -> Option<Vec<String>> {
        if is_temporary(name) || database.views.contains(name) {
            return None;
        }
        let view = database.schema_view(name)?;
        Some(view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect())
    };
    rewrite(sql, &columns_of)
}

/// [`rewrite_in`], with `columns_of` for a stored table's columns.
fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Result<Option<String>, String> {
    let Some(text) = Text::new(sql) else { return Ok(None) };
    let quoted: Vec<(usize, String)> = (0..text.t.len())
        .filter(|&i| text.kind(i) == Some(Kind::Quoted) && !(i > 0 && text.is(i - 1, "COLLATE")))
        .filter_map(|i| text.name(i).map(|n| (i, n)))
        .collect();
    // Each name to mark, with the query it is an output of.
    let mut found: Vec<(String, String, (usize, usize))> = Vec::new();
    for (names, range) in output_names(&text) {
        for (at, name) in names.iter().enumerate() {
            let other = names.iter().enumerate().find(|(k, o)| *k != at && *o != name && o.eq_ignore_ascii_case(name));
            if let Some((_, other)) = other
                && name.bytes().any(|c| c.is_ascii_uppercase())
            {
                found.push((name.clone(), other.clone(), range));
            }
        }
    }
    // A view's query, put into the statement that reads it, has its own
    // marked already.
    for (_, name) in &quoted {
        if name.bytes().any(|c| c.is_ascii_uppercase()) {
            let mark = marked(name);
            if quoted.iter().any(|(_, n)| *n == mark) {
                found.push((name.clone(), String::new(), (0, 0)));
            }
        }
    }
    if found.is_empty() {
        return Ok(None);
    }
    // The stored tables the statement names, and their columns.
    let mut looked: Vec<String> = Vec::new();
    let mut stored: Vec<String> = Vec::new();
    for i in 0..text.t.len() {
        let Some(name) = text.name(i).filter(|n| !looked.contains(n)) else { continue };
        if let Some(columns) = columns_of(&name) {
            stored.push(name.clone());
            stored.extend(columns);
        }
        looked.push(name);
    }
    let mut mark: Vec<&str> = Vec::new();
    for (name, other, (lo, hi)) in &found {
        if !stored.contains(name) {
            mark.push(name);
            continue;
        }
        // The table's own column keeps its name: nothing is lost while
        // nothing outside of the query reads it.
        if !other.is_empty() && quoted.iter().any(|(i, n)| n == name && !(*lo..*hi).contains(i)) {
            return Err(format!(
                "columns \"{other}\" and \"{name}\" of one query, whose names differ only by case, are not supported where one is a \
                 table's own: give it another name (AS …)"
            ));
        }
    }
    let mut out = String::with_capacity(sql.len() + 32);
    let mut at = 0;
    for (i, name) in &quoted {
        if mark.contains(&name.as_str()) {
            let token = text.t[*i];
            out.push_str(&sql[at..token.start]);
            out.push('"');
            out.push_str(&marked(name).replace('"', "\"\""));
            out.push('"');
            at = token.end;
        }
    }
    if at == 0 {
        return Ok(None);
    }
    out.push_str(&sql[at..]);
    Ok(Some(out))
}

/// The names of the columns of each query in `text`, and of each list of
/// names given to one, with the tokens of the query.
fn output_names(text: &Text<'_>) -> Vec<(Vec<String>, (usize, usize))> {
    let mut out = Vec::new();
    for i in 0..text.t.len() {
        let level = |i: usize| text.levels(i).first().map_or((0, text.t.len()), |(lo, hi, _)| (*lo, *hi));
        if text.is(i, "SELECT") {
            let (lo, hi) = level(i);
            let mut from = i + 1;
            if text.is_any(from, &["DISTINCT", "ALL"]) {
                from += 1;
            }
            const ENDS: &[&str] =
                &["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT", "INTO"];
            let end = text.find(from, hi, ENDS).unwrap_or(hi);
            let names: Vec<String> = text.split(from, end).into_iter().filter_map(|(a, b)| item_name(text, a, b)).collect();
            if names.len() > 1 {
                out.push((names, (lo, hi)));
            }
        } else if text.paren(i) && i > 0 && matches!(text.kind(i - 1), Some(Kind::Word | Kind::Quoted)) {
            // `WITH c("x", "X") AS (…)`, `(…) AS s("x", "X")`.
            let close = text.t[i].mate;
            let before = i.checked_sub(2);
            let names_a_query = text.is(close + 1, "AS")
                || before.is_some_and(|k| text.kind(k) == Some(Kind::Close))
                || before.is_some_and(|k| text.is(k, "AS") && k > 0 && text.kind(k - 1) == Some(Kind::Close));
            if !names_a_query {
                continue;
            }
            let parts = text.split(i + 1, close);
            let names: Vec<String> = parts.iter().filter(|(a, b)| b - a == 1).filter_map(|(a, _)| text.name(*a)).collect();
            if names.len() > 1 && names.len() == parts.len() {
                out.push((names, (i, close)));
            }
        }
    }
    out
}

/// The name of the select item in `lo..hi`, where it is an alias or a
/// column's.
fn item_name(text: &Text<'_>, lo: usize, hi: usize) -> Option<String> {
    let last = hi.checked_sub(1).filter(|last| *last >= lo)?;
    let name = text.name(last)?;
    let named = last == lo
        || match text.kind(last - 1)? {
            Kind::Dot | Kind::Quoted | Kind::Close => true,
            Kind::Word => true,
            // A constant's alias, `1 "A"`; no operator's operand.
            Kind::Other => text.text(last - 1).ends_with(|c: char| c == '\'' || c.is_ascii_digit()),
            _ => false,
        };
    named.then_some(name)
}

#[cfg(test)]
mod tests {
    fn columns(name: &str) -> Option<Vec<String>> {
        match name {
            "t" => Some(vec!["id".to_string(), "n".to_string()]),
            "x" => Some(vec!["ID".to_string()]),
            _ => None,
        }
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(super::rewrite(sql, &columns).unwrap().as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[test]
    fn names_that_differ_by_case_are_told_apart() {
        check(
            r#"WITH c AS (SELECT 1 AS "a", 2 AS "A") SELECT "a", "A" FROM c"#,
            r#"WITH c AS (SELECT 1 AS "a", 2 AS "_0x41_") SELECT "a", "_0x41_" FROM c"#,
        );
        check(
            r#"SELECT s."Ab" FROM (SELECT id ab, n "Ab" FROM t) s"#,
            r#"SELECT s."_0x41_b" FROM (SELECT id ab, n "_0x41_b" FROM t) s"#,
        );
        check(
            r#"SELECT "X" FROM (VALUES (1, 2)) AS s("x", "X")"#,
            r#"SELECT "_0x58_" FROM (VALUES (1, 2)) AS s("x", "_0x58_")"#,
        );
        check(
            r#"SELECT "A" FROM (SELECT id AS "a", n AS "_0x41_" FROM t) v"#,
            r#"SELECT "_0x41_" FROM (SELECT id AS "a", n AS "_0x41_" FROM t) v"#,
        );
    }

    #[test]
    fn other_names_are_left() {
        check(r#"SELECT "Id", "id2" FROM (SELECT id AS "Id" FROM t) s"#, "(as written)");
        check(r#"SELECT coalesce("a", "A") FROM y"#, "(as written)");
        check(r#"SELECT x."ID", t.id FROM x JOIN t ON x."ID" = t.id"#, "(as written)");
        check(r#"SELECT s.id FROM (SELECT x."ID", t.id FROM x, t) s"#, "(as written)");
        assert!(super::rewrite(r#"SELECT s."ID" FROM (SELECT x."ID", t.id FROM x, t) s"#, &columns).is_err());
    }
}
