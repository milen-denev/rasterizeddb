//! Two columns of one query whose names differ only by case: `SELECT id AS
//! "a", n AS "A"`, in a `WITH` item, a derived table or a view.
//!
//! Every reader here finds a column by its name in any case, so the second of
//! them gave the first one's values. Such a name is written with a stand-in
//! for each of its capitals (`"_0x41_"` for `"A"`), as a name's spaces are,
//! wherever the statement has it, and shown as it was
//! (`sql_scan::shown_spaces`). A stored table has no two such columns.

use super::whole_rows::{Column, Kind, Reader, Text, after_quantifier, identifier, is_temporary};
use crate::core::database::Database;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_quoted};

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
pub(super) fn names_with_capitals(sql: &str) -> Vec<&str> {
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

/// Whether a query within the statement may answer the columns of a `*`,
/// whose names the text does not say.
fn star_in_a_query(sql: &str) -> bool {
    let b = sql.as_bytes();
    let selects = memchr::memchr2_iter(b's', b'S', b)
        .filter(|&i| b.get(i..i + 6).is_some_and(|w| w.eq_ignore_ascii_case(b"SELECT")) && (i == 0 || !is_identifier_byte(b[i - 1])));
    selects.take(2).count() == 2
        && memchr::memchr_iter(b'*', b).any(|i| {
            let before = b[..i].trim_ascii_end();
            before.last().is_some_and(|c| matches!(c, b'.' | b','))
                || ["SELECT", "DISTINCT", "ALL"].iter().any(|w| {
                    before.len() >= w.len() && before[before.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes())
                })
        })
}

/// `sql` with such names marked; `None` when it has none. An error where one
/// of them is a stored column's own name and is read outside of its query.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Result<Option<String>, String> {
    let quotes = memchr::memchr(b'"', sql.as_bytes()).is_some();
    if !quotes && memchr::memchr(b'*', sql.as_bytes()).is_none() {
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
        // `SELECT s.id FROM (SELECT * FROM x, t) s`: the `*` may give an
        // `"ID"` too, which no text shows.
        if !star_in_a_query(sql) {
            return Ok(None);
        }
        return rewrite(sql, &|name| stored_columns(database, name));
    }
    let marks = STAND_IN.iter().any(|m| memchr::memmem::find(sql.as_bytes(), m).is_some());
    if !marks && !spelled_twice(sql, &names) && !star_in_a_query(sql) {
        return Ok(None);
    }
    rewrite(sql, &|name| stored_columns(database, name))
}

/// The columns of the stored table `name`, in their order.
fn stored_columns(database: &Database, name: &str) -> Option<Vec<String>> {
    if is_temporary(name) || database.views.contains(name) {
        return None;
    }
    let view = database.schema_view(name)?;
    Some(crate::core::rql::nullable::visible_fields(&view.schema().fields).into_iter().map(|f| f.name).collect())
}

/// [`rewrite_in`], with `columns_of` for a stored table's columns.
fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Result<Option<String>, String> {
    let Some(text) = Text::new(sql) else { return Ok(None) };
    let quoted: Vec<(usize, String)> = (0..text.t.len())
        .filter(|&i| text.kind(i) == Some(Kind::Quoted) && !(i > 0 && text.is(i - 1, "COLLATE")))
        .filter_map(|i| text.name(i).map(|n| (i, n)))
        .collect();
    // The stored tables the statement names, and their columns.
    let mut looked: std::collections::HashMap<String, Option<Vec<String>>> = std::collections::HashMap::new();
    for i in 0..text.t.len() {
        if let Some(name) = text.name(i)
            && !looked.contains_key(&name)
        {
            let columns = columns_of(&name);
            looked.insert(name, columns);
        }
    }
    let columns = |name: &str| looked.get(name).and_then(|c| c.as_deref());
    let is_stored = |name: &str| columns(name).is_some() || looked.values().flatten().flatten().any(|c| c == name);
    // Each name to tell apart: the one it differs from, the item it is, and
    // the query it is an output of.
    let mut found: Vec<(String, String, Option<Item>, (usize, usize))> = Vec::new();
    let mut within: std::collections::HashMap<usize, Vec<(usize, usize)>> = std::collections::HashMap::new();
    for (items, range) in output_names(&text, &columns, &mut within) {
        for (at, item) in items.iter().enumerate() {
            if !item.name.bytes().any(|c| c.is_ascii_uppercase()) {
                continue;
            }
            let other = items.iter().enumerate().find(|(k, o)| *k != at && o.name != item.name && o.name.eq_ignore_ascii_case(&item.name));
            if let Some((_, other)) = other {
                found.push((item.name.clone(), other.name.clone(), Some(item.clone()), range));
            }
        }
    }
    // A view's query, put into the statement that reads it, has its own
    // marked already.
    for (_, name) in &quoted {
        if name.bytes().any(|c| c.is_ascii_uppercase()) {
            let mark = marked(name);
            if quoted.iter().any(|(_, n)| *n == mark) {
                found.push((name.clone(), String::new(), None, (0, 0)));
            }
        }
    }
    if found.is_empty() {
        return Ok(None);
    }
    // Whether the name before a dot is a stored table's, or its alias.
    let of_stored = |name: &str| {
        columns(name).is_some()
            || (1..text.t.len()).any(|i| {
                let before = if text.is(i - 1, "AS") { i.checked_sub(2) } else { Some(i - 1) };
                text.name(i).as_deref() == Some(name)
                    && before.and_then(|b| text.name(b)).is_some_and(|table| columns(&table).is_some())
            })
    };
    // Whether something outside of the query in `lo..hi` reads its `name`.
    let is_read = |name: &str, lo: usize, hi: usize| {
        (0..text.t.len()).filter(|i| !(lo..hi).contains(i)).any(|i| {
            text.name(i).is_some_and(|n| n.eq_ignore_ascii_case(name))
                && text.kind(i + 1) != Some(Kind::Dot)
                && !(i > 1 && text.kind(i - 1) == Some(Kind::Dot) && text.name(i - 2).is_some_and(|q| of_stored(&q)))
        })
    };
    // Whether a query that the `SELECT` at `select` reads gives `name` under
    // its stand-in already.
    let marked_within = |name: &str, select: usize| {
        within.get(&select).is_some_and(|w| found.iter().any(|(n, _, _, (lo, hi))| n == name && w.contains(&(*lo, *hi)) && is_read(name, *lo, *hi)))
    };
    let known = |name: &str| columns(name).map(|c| c.iter().map(|c| Column::new(c, false)).collect::<Vec<Column>>());
    let reader = Text::new(sql).map(|text| Reader::new(text, &known));
    // The `*`s of the select lists written out, and the names each has to mark.
    let mut stars: std::collections::BTreeMap<usize, Vec<String>> = std::collections::BTreeMap::new();
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let quoted_mark = |name: &str| format!("\"{}\"", marked(name).replace('"', "\"\""));
    let token = |i: usize| (text.t[i].start, text.t[i].end);
    for (name, other, item, (lo, hi)) in &found {
        let uses = quoted.iter().filter(|(_, n)| n == name).map(|(i, _)| *i);
        if !is_stored(name) {
            edits.extend(uses.map(|i| (token(i).0, token(i).1, quoted_mark(name))));
            continue;
        }
        // A table has a column of that name too, which keeps it: the item is
        // given the stand-in as its alias, and what reads the query reads
        // that. Nothing is lost while nothing does.
        let refusal = || {
            Err(format!(
                "columns \"{}\" and \"{name}\" of one query, whose names differ only by case, are not supported where one is a \
                 table's own: give it another name (AS …)",
                if other.is_empty() { name.to_ascii_lowercase() } else { other.clone() }
            ))
        };
        let outside = |i: &usize| !(*lo..*hi).contains(i);
        let qualifier = |i: usize| if i > 1 && text.kind(i - 1) == Some(Kind::Dot) { text.name(i - 2) } else { None };
        let of_a_table = |i: usize| qualifier(i).is_some_and(|q| of_stored(&q));
        if !is_read(name, *lo, *hi) {
            continue;
        }
        if let Some(Item { place: None, select, .. }) = item {
            // Only that a row is there is asked of `EXISTS (SELECT * …)`.
            if *lo > 1 && text.is(*lo - 2, "EXISTS") {
                continue;
            }
            // One of a `*`: written with its columns, this one by its alias.
            let mut given = 0;
            for star in stars_of(&text, *select, *hi) {
                let Some(list) = reader.as_ref().and_then(|r| r.behind_star(star)) else { return refusal() };
                let here = list.iter().filter(|(_, _, c)| c == name).count();
                given += here;
                if here > 0 && !marked_within(name, *select) {
                    let names = stars.entry(star).or_default();
                    if !names.contains(name) {
                        names.push(name.clone());
                    }
                }
            }
            match given {
                // Of a relation the list leaves out.
                0 => continue,
                1 if marked_within(name, *select) => continue,
                _ if marked_within(name, *select) => return refusal(),
                _ => {}
            }
        }
        // Without its relation's name it may be that table's own.
        let table_outside = (0..text.t.len())
            .filter(outside)
            .any(|i| text.name(i).and_then(|n| columns(&n)).is_some_and(|c| c.iter().any(|c| c == name)));
        for i in uses.filter(outside).filter(|i| !of_a_table(*i)) {
            if columns(name).is_some() || (table_outside && qualifier(i).is_none()) {
                return refusal();
            }
            edits.push((token(i).0, token(i).1, quoted_mark(name)));
        }
        match item {
            None => {}
            Some(Item { place: Some((i, true)), .. }) => edits.push((token(*i).0, token(*i).1, quoted_mark(name))),
            Some(Item { place: Some((i, false)), .. }) => edits.push((token(*i).1, token(*i).1, format!(" AS {}", quoted_mark(name)))),
            Some(Item { place: None, .. }) => {}
        }
    }
    for (star, names) in &stars {
        let Some(list) = reader.as_ref().and_then(|r| r.behind_star(*star)) else { return Ok(None) };
        let select = (0..*star).rev().find(|&i| text.is(i, "SELECT") && text.t[i].up == text.t[*star].up).unwrap_or(0);
        let written: Vec<String> = list
            .iter()
            .map(|(relation, stored, column)| {
                let of = identifier(relation);
                if names.contains(column) {
                    format!("{of}.{} AS {}", identifier(column), quoted_mark(column))
                } else if !stored && marked_within(column, select) {
                    format!("{of}.{}", quoted_mark(column))
                } else {
                    format!("{of}.{}", identifier(column))
                }
            })
            .collect();
        // (`t.*`, its relation's name too.)
        let first = if *star >= 2 && text.kind(*star - 1) == Some(Kind::Dot) { *star - 2 } else { *star };
        edits.push((token(first).0, token(*star).1, written.join(", ")));
    }
    edits.sort();
    edits.dedup();
    if edits.is_empty() {
        return Ok(None);
    }
    let mut out = String::with_capacity(sql.len() + 32);
    let mut at = 0;
    for (start, end, with) in &edits {
        out.push_str(&sql[at..*start]);
        out.push_str(with);
        at = *end;
    }
    out.push_str(&sql[at..]);
    Ok(Some(out))
}

/// A column a query answers.
#[derive(Clone)]
struct Item {
    name: String,
    /// Its last token, and whether that is an alias; `None` for one of a `*`.
    place: Option<(usize, bool)>,
    /// The `SELECT` it is of.
    select: usize,
}

/// The `*`s in the list of the `SELECT` at `select`, in a query that ends
/// before `hi`.
fn stars_of(text: &Text<'_>, select: usize, hi: usize) -> Vec<usize> {
    let from = after_quantifier(text, select + 1);
    let end = text.find(from, hi, &["FROM"]).unwrap_or(hi);
    text.split(from, end)
        .into_iter()
        .filter(|&(a, b)| b > a && text.kind(b - 1) == Some(Kind::Star) && (b - a == 1 || text.kind(b - 2) == Some(Kind::Dot)))
        .map(|(_, b)| b - 1)
        .collect()
}

/// The columns of each query in `text`, and of each list of names given to
/// one, with the tokens of the query.
///
/// `read` gets the parentheses that the relations of each `SELECT` with a
/// `*` are in.
fn output_names<'c>(
    text: &Text<'_>,
    columns: &dyn Fn(&str) -> Option<&'c [String]>,
    read: &mut std::collections::HashMap<usize, Vec<(usize, usize)>>,
) -> Vec<(Vec<Item>, (usize, usize))> {
    let mut out = Vec::new();
    // Those of them with a `*`, and the parentheses their relations are in.
    let mut starred: Vec<(usize, usize, Vec<(usize, usize)>)> = Vec::new();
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
            let mut items: Vec<Item> = Vec::new();
            let mut star = false;
            for (a, b) in text.split(from, end) {
                if b > a && text.kind(b - 1) == Some(Kind::Star) && (b - a == 1 || text.kind(b - 2) == Some(Kind::Dot)) {
                    star = true;
                } else if let Some(name) = item_name(text, a, b) {
                    let alias = b - a > 1 && text.kind(b - 2) != Some(Kind::Dot);
                    items.push(Item { name, place: Some((b - 1, alias)), select: i });
                }
            }
            if star {
                // Whichever of its relations' columns they are.
                let to = text.find(end + 1, hi, &ENDS[1..]).unwrap_or(hi);
                let mut within = Vec::new();
                let mut tables: Vec<String> = Vec::new();
                let mut k = end + 1;
                while k < to {
                    if text.paren(k) {
                        within.extend([(k, text.t[k].mate), (k + 1, text.t[k].mate)]);
                    } else if let Some(name) = text.name(k).filter(|n| !tables.contains(n)) {
                        items.extend(columns(&name).unwrap_or_default().iter().map(|c| Item { name: c.clone(), place: None, select: i }));
                        within.extend(with_query(text, &name));
                        tables.push(name);
                    }
                    k = text.next(k);
                }
                read.insert(i, within.clone());
                starred.push((out.len(), i, within));
            }
            // One alone may stand beside a `*`'s in the query that reads it.
            if !items.is_empty() || star {
                out.push((items, (lo, hi)));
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
            let items: Vec<Item> = parts
                .iter()
                .filter(|(a, b)| b - a == 1)
                .filter_map(|(a, _)| text.name(*a).map(|name| Item { name, place: Some((*a, true)), select: i }))
                .collect();
            if !items.is_empty() && items.len() == parts.len() {
                out.push((items, (i, close)));
            }
        }
    }
    // What a `*` gives of the queries it reads, the inner ones first: they
    // come later, but for a `WITH` item's, which the second round finds.
    for _ in 0..2 {
        for (at, select, within) in starred.iter().rev() {
            let mut names: Vec<String> = Vec::new();
            for (items, _) in out.iter().filter(|(_, range)| within.contains(range)) {
                names.extend(items.iter().map(|i: &Item| i.name.clone()));
            }
            for name in names {
                if !out[*at].0.iter().any(|i| i.name == name) {
                    out[*at].0.push(Item { name, place: None, select: *select });
                }
            }
        }
    }
    out
}

/// The parentheses of the `WITH` item `name`: its query's, and those of its
/// list of names.
fn with_query(text: &Text<'_>, name: &str) -> Vec<(usize, usize)> {
    for i in 0..text.t.len() {
        if text.name(i).as_deref() != Some(name) || !(i > 0 && (text.is_any(i - 1, &["WITH", "RECURSIVE"]) || text.kind(i - 1) == Some(Kind::Comma))) {
            continue;
        }
        let mut out = Vec::new();
        let mut k = i + 1;
        if text.paren(k) {
            out.push((k, text.t[k].mate));
            k = text.t[k].mate + 1;
        }
        if !text.is(k, "AS") {
            continue;
        }
        while text.is_any(k, &["AS", "NOT", "MATERIALIZED"]) {
            k += 1;
        }
        if text.paren(k) {
            out.push((k + 1, text.t[k].mate));
            return out;
        }
    }
    Vec::new()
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
    fn a_star_that_gives_two_such_columns_is_written_out() {
        check(
            r#"SELECT s.id FROM (SELECT * FROM x, t) s"#,
            r#"SELECT s.id FROM (SELECT x."ID" AS "_0x49__0x44_", t.id, t.n FROM x, t) s"#,
        );
        check(
            r#"WITH s AS (SELECT a.*, t.id FROM x a JOIN t ON true) SELECT "ID", id FROM s"#,
            r#"WITH s AS (SELECT a."ID" AS "_0x49__0x44_", t.id FROM x a JOIN t ON true) SELECT "_0x49__0x44_", id FROM s"#,
        );
        // The inner one gives it by its alias.
        check(
            r#"SELECT q.id FROM (SELECT * FROM (SELECT * FROM x, t) s) q"#,
            r#"SELECT q.id FROM (SELECT * FROM (SELECT x."ID" AS "_0x49__0x44_", t.id, t.n FROM x, t) s) q"#,
        );
        // Nothing reads either, or one of them is not given.
        check(r#"SELECT * FROM (SELECT * FROM x, t) s"#, "(as written)");
        check(r#"SELECT s.id FROM (SELECT t.* FROM x, t) s"#, "(as written)");
        check(r#"SELECT id FROM t WHERE EXISTS (SELECT * FROM x, t b)"#, "(as written)");
        // Which columns a merging join gives is not told here.
        assert!(super::rewrite(r#"SELECT s.id FROM (SELECT * FROM x NATURAL JOIN t) s"#, &columns).is_err());
    }

    #[test]
    fn a_tables_own_column_is_read_by_an_alias() {
        check(
            r#"SELECT s.id FROM (SELECT x."ID", t.id FROM x, t) s"#,
            r#"SELECT s.id FROM (SELECT x."ID" AS "_0x49__0x44_", t.id FROM x, t) s"#,
        );
        check(
            r#"SELECT s."ID", x."ID" FROM (SELECT x."ID", t.id FROM x, t) s JOIN x ON x."ID" = s."ID""#,
            r#"SELECT s."_0x49__0x44_", x."ID" FROM (SELECT x."ID" AS "_0x49__0x44_", t.id FROM x, t) s JOIN x ON x."ID" = s."_0x49__0x44_""#,
        );
        check(
            r#"WITH c AS (SELECT n AS "ID", id FROM t WHERE id IN (SELECT "ID" FROM x)) SELECT "ID" FROM c"#,
            r#"WITH c AS (SELECT n AS "_0x49__0x44_", id FROM t WHERE id IN (SELECT "ID" FROM x)) SELECT "_0x49__0x44_" FROM c"#,
        );
        // Whose it is cannot be told without the relation's name.
        assert!(super::rewrite(r#"SELECT "ID" FROM (SELECT x."ID", t.id FROM x, t) s, (SELECT 1 FROM x) y"#, &columns).is_err());
    }

    #[test]
    fn a_star_gives_its_relations_columns() {
        check(
            r#"SELECT s."ID" FROM (SELECT t.*, n AS "ID" FROM t) s"#,
            r#"SELECT s."_0x49__0x44_" FROM (SELECT t.*, n AS "_0x49__0x44_" FROM t) s"#,
        );
        check(
            r#"WITH c AS (SELECT 1 AS "a") SELECT q."A" FROM (SELECT *, 2 AS "A" FROM c) q"#,
            r#"WITH c AS (SELECT 1 AS "a") SELECT q."_0x41_" FROM (SELECT *, 2 AS "_0x41_" FROM c) q"#,
        );
        check(
            r#"SELECT s."ID" FROM (SELECT * FROM x, t) s"#,
            r#"SELECT s."_0x49__0x44_" FROM (SELECT x."ID" AS "_0x49__0x44_", t.id, t.n FROM x, t) s"#,
        );
    }

    #[test]
    fn other_names_are_left() {
        check(r#"SELECT "Id", "id2" FROM (SELECT id AS "Id" FROM t) s"#, "(as written)");
        check(r#"SELECT coalesce("a", "A") FROM y"#, "(as written)");
        check(r#"SELECT x."ID", t.id FROM x JOIN t ON x."ID" = t.id"#, "(as written)");
        check(r#"SELECT x."ID", t.id FROM x, t ORDER BY "ID""#, "(as written)");
        check(r#"SELECT z."ID" FROM (SELECT * FROM x WHERE x."ID" IN (SELECT id FROM t)) z"#, "(as written)");
        check(r#"SELECT z."ID", t.id FROM (SELECT * FROM x) z, t"#, "(as written)");
    }
}
