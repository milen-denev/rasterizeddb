//! Aliases with a dot, a quote or a comma in them (`AS "root.pg.id"`,
//! `FROM users AS "x.y"`, `AS "it's"`), as query generators write them.
//!
//! The readers of a statement take a dot in a name for a qualifier's, and a
//! quote or a parenthesis for syntax, so such an alias is written with a
//! stand-in for each of them (`sql_scan::stand_in`), as a name's spaces are,
//! and shown as it was. A stored table's or column's own name is left alone.

use super::whole_rows::{Kind, Text, is_temporary};
use crate::core::database::Database;
use crate::core::sql_scan::{is_marked, marked_name, skip_comment, skip_quoted};

/// Words before a relation or an expression, after which a name is no alias.
const NOT_AFTER: &[&str] = &[
    "SELECT", "FROM", "JOIN", "WHERE", "AND", "OR", "BY", "ON", "NOT", "WHEN", "THEN", "ELSE", "DISTINCT", "ALL", "SET", "RETURNING",
    "CASE", "IN", "LIKE", "ILIKE", "HAVING", "BETWEEN", "ANY", "IS", "INTO", "UPDATE", "TABLE", "ONLY", "LATERAL", "USING", "COLLATE",
    "WITH", "RECURSIVE", "OF", "SIMILAR", "TO", "OVER", "EXCEPT", "UNION", "INTERSECT",
];

/// Whether a quoted name of `sql` needs a stand-in.
fn has_marked_name(sql: &str) -> bool {
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        // (`E'…'` too.)
        let opens = matches!(b[i], b'"' | b'\'' | b'$' | b'-' | b'/' | b'e' | b'E');
        let Some(end) = (if opens { skip_quoted(b, i).or_else(|| skip_comment(b, i)) } else { None }) else {
            i += 1;
            continue;
        };
        let end = end.max(i + 1).min(b.len());
        if b[i] == b'"' && sql.get(i + 1..end).is_some_and(is_marked) {
            return true;
        }
        i = end;
    }
    false
}

/// `sql` with the marks of its own aliases stood in for; `None` when it has
/// no such alias.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Option<String> {
    if memchr::memchr(b'"', sql.as_bytes()).is_none() {
        return None;
    }
    let first = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '(').split(|c: char| !c.is_ascii_alphabetic()).next()?;
    if !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE"].iter().any(|w| first.eq_ignore_ascii_case(w))
        || !has_marked_name(sql)
        || crate::core::statement_clock::front_end()
    {
        return None;
    }
    let columns_of = |name: &str| -> Option<Vec<String>> {
        // What a view or a temporary table calls its columns is not known
        // here: any name may be one.
        if is_temporary(name) || database.views.contains(name) {
            return Some(Vec::new());
        }
        let view = database.schema_view(name)?;
        Some(view.schema().fields.iter().map(|f| f.name.clone()).collect())
    };
    rewrite(sql, &columns_of)
}

/// [`rewrite_in`], with `columns_of` for a relation's columns: none for one
/// that does not tell them.
fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let text = Text::new(sql)?;
    let marked: Vec<(usize, String)> = (0..text.t.len())
        .filter(|&i| text.kind(i) == Some(Kind::Quoted) && is_marked(text.text(i)) && !(i > 0 && text.is(i - 1, "COLLATE")))
        .filter_map(|i| text.name(i).filter(|n| !n.contains('"')).map(|n| (i, n)))
        .collect();
    if marked.is_empty() {
        return None;
    }
    // The stored relations the statement names.
    let mut stored: Vec<(String, Vec<String>)> = Vec::new();
    for i in 0..text.t.len() {
        let Some(name) = text.name(i) else { continue };
        if !stored.iter().any(|(n, _)| *n == name)
            && let Some(columns) = columns_of(&name)
        {
            stored.push((name, columns));
        }
    }
    let taken = |name: &str| stored.iter().any(|(n, columns)| n == name || columns.is_empty() || columns.iter().any(|c| c == name));
    let mut out = String::with_capacity(sql.len() + 32);
    let mut at = 0;
    for (i, name) in &marked {
        let uses = || marked.iter().filter(move |(_, n)| n == name).map(|(k, _)| *k);
        let relation = uses().any(|k| is_relation_alias(&text, k)) && !stored.iter().any(|(n, _)| n == name);
        // An alias nothing reads is shown as written; one in a subquery with
        // a quote or a parenthesis is read by the relation it makes.
        let read = uses().count() > 1 || (text.t[*i].up != usize::MAX && name.bytes().any(|b| b != b'.' && is_marked_byte(b)));
        let column = read && uses().any(|k| is_alias(&text, k)) && !taken(name);
        if relation || column {
            let token = text.t[*i];
            out.push_str(&sql[at..token.start]);
            out.push_str(&marked_name(text.text(*i)));
            at = token.end;
        }
    }
    if at == 0 {
        return None;
    }
    out.push_str(&sql[at..]);
    Some(out)
}

fn is_marked_byte(b: u8) -> bool {
    crate::core::sql_scan::MARKS.iter().any(|m| *m as u8 == b)
}

/// Whether the quoted name at token `i` is an alias where it stands.
fn is_alias(text: &Text<'_>, i: usize) -> bool {
    if i == 0 || text.kind(i + 1) == Some(Kind::Dot) || text.paren(i + 1) && !text.is(i - 1, "AS") {
        return false;
    }
    match text.kind(i - 1) {
        Some(Kind::Word) => !text.is_any(i - 1, NOT_AFTER),
        Some(Kind::Quoted | Kind::Close) => true,
        _ => false,
    }
}

/// Whether the quoted name at token `i` is a relation's alias or a `WITH`
/// query's name: the names before a dot are of one.
fn is_relation_alias(text: &Text<'_>, i: usize) -> bool {
    if text.is(i + 1, "AS") && text.paren(i + 2) {
        return true;
    }
    if !is_alias(text, i) {
        return false;
    }
    // Back over `AS` and the relation to the word that opens it.
    let mut k = if text.is(i - 1, "AS") { i - 1 } else { i };
    let Some(last) = k.checked_sub(1) else { return false };
    k = if text.kind(last) == Some(Kind::Close) { text.t[last].mate } else { last };
    while k >= 2 && text.kind(k - 1) == Some(Kind::Dot) {
        k -= 2;
    }
    let Some(before) = k.checked_sub(1) else { return false };
    if text.is_any(before, &["FROM", "JOIN", "LATERAL", "UPDATE", "INTO", "ONLY", "USING"]) {
        return true;
    }
    // A function's name before its parentheses, and a later one of a list.
    let before = if text.kind(before) == Some(Kind::Word) && k < i && text.paren(k) { before.checked_sub(1) } else { Some(before) };
    let Some(before) = before else { return false };
    if text.is_any(before, &["FROM", "JOIN", "LATERAL"]) {
        return true;
    }
    if text.kind(before) != Some(Kind::Comma) {
        return false;
    }
    // The clause the comma is in.
    let up = text.t[before].up;
    (0..before).rev().filter(|&j| text.t[j].up == up).find_map(|j| match () {
        _ if text.is(j, "FROM") => Some(true),
        _ if text.is_any(j, &["SELECT", "WHERE", "RETURNING", "SET", "BY"]) => Some(false),
        _ => None,
    }) == Some(true)
}

#[cfg(test)]
mod tests {
    fn columns(name: &str) -> Option<Vec<String>> {
        match name {
            "users" => Some(vec!["id".to_string(), "name".to_string()]),
            "dt" => Some(vec!["a.b".to_string()]),
            // A view.
            "v" => Some(Vec::new()),
            _ => None,
        }
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(super::rewrite(sql, &columns).as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[test]
    fn aliases_with_marks_have_stand_ins() {
        check(r#"SELECT "x.y"."id" FROM users AS "x.y""#, r#"SELECT "x_0x2e_y"."id" FROM users AS "x_0x2e_y""#);
        check(
            r#"SELECT "x.y"."id" FROM (SELECT * FROM users) "x.y""#,
            r#"SELECT "x_0x2e_y"."id" FROM (SELECT * FROM users) "x_0x2e_y""#,
        );
        check(
            r#"SELECT json_agg("r" ORDER BY "r.id") FROM (SELECT id AS "r.id", name AS "r" FROM users) AS "_r""#,
            r#"SELECT json_agg("r" ORDER BY "r_0x2e_id") FROM (SELECT id AS "r_0x2e_id", name AS "r" FROM users) AS "_r""#,
        );
        check(
            r#"SELECT json_agg(q) FROM (SELECT id AS "it's" FROM users) q"#,
            r#"SELECT json_agg(q) FROM (SELECT id AS "it_0x27_s" FROM users) q"#,
        );
        check(r#"WITH "a.b" AS (SELECT 1 AS x) SELECT x FROM "a.b""#, r#"WITH "a_0x2e_b" AS (SELECT 1 AS x) SELECT x FROM "a_0x2e_b""#);
        check(r#"SELECT 1 FROM users u, users "b.c""#, r#"SELECT 1 FROM users u, users "b_0x2e_c""#);
    }

    #[test]
    fn other_names_are_left() {
        // An output name nothing reads.
        check(r#"SELECT id AS "posts.id" FROM users"#, "(as written)");
        // A stored column's, and one that may be a view's.
        check(r#"SELECT "a.b" AS "a.b" FROM dt ORDER BY "a.b""#, "(as written)");
        check(r#"SELECT "a.b" AS "a.b" FROM v"#, "(as written)");
        check(r#"SELECT "q.r" FROM "s.t""#, "(as written)");
        check(r#"SELECT '"a.b"', '{"x": 1.5, "y": 2}' AS "c""#, "(as written)");
    }
}
