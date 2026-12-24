//! `"A"` over a table whose column is `a`: no column in PostgreSQL, where a
//! quoted name is the name it spells.
//!
//! The readers here look for a column in any case where none has the name as
//! it is written, which other front ends need, and so took `"A"` for `a`. A
//! client's statement is read once before them, and refused with
//! PostgreSQL's 42703 for a quoted name that no relation it can see has, and
//! that one of them has in another case. Anything this cannot be sure of (a
//! relation whose columns are not known, a name that may be an alias) is
//! left to them.

use super::case_marks::names_with_capitals;
use super::whole_rows::{Column, ColumnsOf, Kind, Reader, Text, is_temporary};
use crate::core::database::Database;
use crate::core::sql_scan::contains_ignore_ascii_case;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

/// The columns of `name`: `None` for one that is not known.
type Known<'a> = &'a dyn Fn(&str) -> Option<Vec<String>>;

/// Past this, the rows of an `INSERT … VALUES` are not read.
const READ_AT_MOST: usize = 64 * 1024;

/// The refusal (42703) of a quoted name in `sql` that a column has only in
/// another case. `real` tells a temporary table's stored name, and `views` a
/// view's columns.
pub(crate) fn refused(
    database: &Database,
    sql: &str,
    real: &dyn Fn(&str) -> Option<String>,
    views: Known<'_>,
) -> Option<String> {
    if memchr::memchr(b'"', sql.as_bytes()).is_none() || crate::core::statement_clock::front_end() {
        return None;
    }
    let columns_of = |name: &str| -> Option<Vec<String>> {
        let real = real(name);
        if real.is_none() && is_temporary(name) {
            return None;
        }
        let stored = real.as_deref().unwrap_or(name);
        if real.is_none() && database.views.contains(name) {
            return views(name);
        }
        let view = database.schema_view(stored)?;
        Some(view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect())
    };
    unknown(sql, &columns_of)
}

/// Whether `a` and `b` are one name but for the case of their letters.
fn differ_by_case(a: &str, b: &str) -> bool {
    a.len() == b.len() && a != b && a.eq_ignore_ascii_case(b)
}

fn unknown(sql: &str, columns_of: Known<'_>) -> Option<String> {
    let first = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '(').split(|c: char| !c.is_ascii_alphabetic()).next()?;
    let is = |words: &[&str]| words.iter().any(|w| first.eq_ignore_ascii_case(w));
    if !is(&["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "EXPLAIN", "DECLARE", "PREPARE"])
        && !(is(&["CREATE"]) && contains_ignore_ascii_case(sql, b"SELECT"))
    {
        return None;
    }
    // The names a long `INSERT … VALUES` writes to come before its rows.
    let rows = if is(&["INSERT"]) && sql.len() > READ_AT_MOST { sql.find("VALUES").or_else(|| sql.find("values")) } else { None };
    let sql = rows.map(|at| &sql[..at]).filter(|head| !contains_ignore_ascii_case(head, b"SELECT")).unwrap_or(sql);
    let names = names_with_capitals(sql);
    if names.is_empty() {
        return None;
    }
    let text = Text::new(sql)?;
    // What a view's or a routine's own statement has is its author's affair
    // where it is made, and has a path of its own.
    if text.is(0, "CREATE")
        && (1..text.t.len().min(8))
            .take_while(|&i| !text.is(i, "AS"))
            .any(|i| text.is_any(i, &["FUNCTION", "PROCEDURE", "TRIGGER", "POLICY", "RULE", "INDEX"]))
    {
        return None;
    }
    let looked: RefCell<HashMap<String, Option<Vec<Column>>>> = RefCell::default();
    let columns = |name: &str| -> Option<Vec<Column>> {
        if let Some(known) = looked.borrow().get(name) {
            return known.clone();
        }
        let found = columns_of(name).map(|c| c.iter().map(|c| Column::new(c, false)).collect::<Vec<Column>>());
        looked.borrow_mut().insert(name.to_string(), found.clone());
        found
    };
    // The names worth looking at: spelled otherwise in the text, or by a
    // table that it may name.
    let lengths: HashSet<usize> = names.iter().map(|n| n.len()).collect();
    let mut spelled: HashMap<String, Vec<String>> = HashMap::new();
    for i in 0..text.t.len() {
        let Some(name) = text.name(i) else { continue };
        let may_be_a_table = i > 0
            && text.kind(i + 1) != Some(Kind::Open)
            && (matches!(text.kind(i - 1), Some(Kind::Comma | Kind::Dot | Kind::Open))
                || text.is_any(i - 1, &["FROM", "JOIN", "INTO", "UPDATE", "ONLY", "USING"]));
        // (`INSERT INTO t (…)`.)
        if (may_be_a_table || (i > 0 && text.is(i - 1, "INTO"))) && !looked.borrow().contains_key(&name) {
            for c in columns(&name).unwrap_or_default() {
                if lengths.contains(&c.name.len()) {
                    let same = spelled.entry(c.name.to_ascii_lowercase()).or_default();
                    if !same.contains(&c.name) {
                        same.push(c.name);
                    }
                }
            }
        }
        if lengths.contains(&name.len()) {
            let same = spelled.entry(name.to_ascii_lowercase()).or_default();
            if !same.contains(&name) {
                same.push(name);
            }
        }
    }
    let suspect = |name: &str| spelled.get(&name.to_ascii_lowercase()).is_some_and(|s| s.iter().any(|o| o != name));
    if !names.iter().any(|n| suspect(&n.replace("\"\"", "\""))) {
        return None;
    }
    let columns: ColumnsOf<'_> = &columns;
    let reader = Reader::new(text, columns);
    // What has been found to be a column, so that a name read a thousand
    // times is looked for once.
    let mut found: HashSet<(usize, Option<String>, String)> = HashSet::new();
    // Each of the others reads the statement again: past these it is left.
    let mut unsure = 0;
    for i in 1..reader.t.len() {
        if reader.kind(i) != Some(Kind::Quoted) {
            continue;
        }
        let Some(name) = reader.name(i).filter(|n| n.bytes().any(|c| c.is_ascii_uppercase()) && suspect(n)) else { continue };
        if !is_a_reference(&reader, i) {
            continue;
        }
        let qualifier = if reader.kind(i - 1) == Some(Kind::Dot) {
            match i.checked_sub(2).and_then(|q| reader.name(q)) {
                Some(q) => Some(q),
                None => continue,
            }
        } else {
            None
        };
        let key = (reader.t[i].up, qualifier, name);
        if found.contains(&key) {
            continue;
        }
        match judged(&reader, i, key.1.as_deref(), &key.2) {
            Judged::Refused(message) => return Some(message),
            Judged::Column => {
                found.insert(key);
            }
            Judged::Unsure => {
                unsure += 1;
                if unsure > 256 {
                    return None;
                }
            }
        }
    }
    None
}

/// Whether the quoted name at `i` stands where a column's does, by the token
/// before it and the one after it. An alias, a type, a call, a constraint
/// and the name before a dot do not.
fn is_a_reference(t: &Text<'_>, i: usize) -> bool {
    const BEFORE: &[&str] = &[
        "SELECT", "DISTINCT", "ALL", "WHERE", "AND", "OR", "NOT", "ON", "BY", "HAVING", "WHEN", "THEN", "ELSE", "CASE", "BETWEEN", "LIKE",
        "ILIKE", "SET", "RETURNING", "FROM",
    ];
    // An operator's sign; a literal or a number ends an operand, and what
    // follows it is an alias.
    let operator = |i: usize| t.kind(i) == Some(Kind::Star) || matches!(t.text(i), "+" | "-" | "/" | "<" | ">" | "=" | "~" | "!" | "%" | "^" | "&" | "|");
    let before = match t.kind(i - 1) {
        Some(Kind::Comma | Kind::Dot | Kind::Open) => true,
        Some(Kind::Word) => t.is_any(i - 1, BEFORE) && !(i > 1 && t.kind(i - 2) == Some(Kind::Dot)),
        _ => operator(i - 1),
    };
    if !before || matches!(t.kind(i + 1), Some(Kind::Dot)) || t.paren(i + 1) {
        return false;
    }
    // `f("A" => 1)`, `f("A" := 1)`.
    if (t.text(i + 1) == "=" && t.text(i + 2) == ">" && t.t[i + 1].end == t.t[i + 2].start) || t.text(i + 1) == ":" && t.text(i + 2) == "=" {
        return false;
    }
    // `OVER ("W" …)`, `WINDOW w AS ("W" …)`, `COLUMNS ("A" int …)`.
    let up = t.t[i].up;
    !(t.kind(up) == Some(Kind::Open) && up > 0 && t.is_any(up - 1, &["OVER", "AS", "COLUMNS"]))
}

enum Judged {
    /// A relation in sight has it.
    Column,
    Refused(String),
    Unsure,
}

/// What the name at `i`, written after `qualifier.`, is.
fn judged(r: &Reader<'_>, i: usize, qualifier: Option<&str>, name: &str) -> Judged {
    // Whether one of `columns` is it, and else whether one is but for case.
    let among = |columns: &[Column]| -> Option<bool> {
        if columns.iter().any(|c| c.name == name) {
            Some(true)
        } else {
            columns.iter().any(|c| differ_by_case(&c.name, name)).then_some(false)
        }
    };
    let mut in_another_case = None;
    for (lo, hi, here) in r.levels(i) {
        // (A parenthesis that is no query is one of the query around it.)
        let Some((_, main)) = r.main(lo, hi) else { continue };
        // A `WITH` query sees nothing of the one it belongs to.
        if here < main {
            continue;
        }
        let Some(relations) = r.relations(lo, hi, here) else { return Judged::Unsure };
        // The relations' own names are known once they are read.
        if r.names.borrow().contains(&i) {
            return Judged::Unsure;
        }
        if qualifier.is_none()
            && let Some((table, columns)) = written_to(r, main, hi, here, i)
        {
            let Some(columns) = columns else { return Judged::Unsure };
            return match among(&columns) {
                Some(true) => Judged::Column,
                Some(false) => Judged::Refused(format!("column \"{name}\" of relation \"{table}\" does not exist")),
                None => Judged::Unsure,
            };
        }
        if let Some(of) = qualifier {
            let columns = match relations.iter().find(|x| x.alias == of) {
                Some(x) => x.columns.clone(),
                None if of == "excluded" && r.is(main, "INSERT") => r.insert_target(main + 2).and_then(|x| x.columns),
                None => continue,
            };
            let Some(columns) = columns else { return Judged::Unsure };
            return match among(&columns) {
                Some(true) => Judged::Column,
                Some(false) => Judged::Refused(format!("column {of}.{name} does not exist")),
                None => Judged::Unsure,
            };
        }
        if relations.iter().any(|x| x.alias == name || x.columns.is_none()) {
            return Judged::Unsure;
        }
        if r.is(main, "SELECT") && may_be_an_output(r, main, here, name) {
            return Judged::Unsure;
        }
        let mut near = false;
        for x in &relations {
            match among(x.columns.as_deref().unwrap_or_default()) {
                Some(true) => return Judged::Column,
                Some(false) => near = true,
                None => {}
            }
        }
        if near && in_another_case.is_none() {
            let up = r.t[i].up;
            in_another_case = Some(if r.kind(up) == Some(Kind::Open) && up > 0 && r.is(up - 1, "USING") {
                format!("column \"{name}\" specified in USING clause does not exist in left table")
            } else {
                format!("column \"{name}\" does not exist")
            });
        }
    }
    in_another_case.map_or(Judged::Unsure, Judged::Refused)
}

/// Where the name at `i` (in token `here` of a statement that starts at
/// `main`) is a column the statement writes, `INSERT INTO t ("A")` or `SET
/// "A" = …`: the table, and its columns where they are known.
fn written_to(r: &Reader<'_>, main: usize, hi: usize, here: usize, i: usize) -> Option<(String, Option<Vec<Column>>)> {
    let insert = r.is(main, "INSERT");
    if !insert && !r.is(main, "UPDATE") {
        return None;
    }
    let target = |at: usize| {
        let x = r.insert_target(at)?;
        Some((x.table.unwrap_or(x.alias), x.columns))
    };
    let set = match insert {
        true => {
            // The first parenthesis, unless it holds the rows or a query.
            let rows = r.find(main, hi, &["VALUES", "SELECT", "WITH", "DEFAULT", "OVERRIDING"]).unwrap_or(hi);
            if here != i && here < rows && !r.is_any(here + 1, &["SELECT", "WITH", "VALUES"]) && r.t[i].up == here {
                return target(main + 2);
            }
            r.find(r.conflict(main, hi)?, hi, &["SET"])?
        }
        false => r.find(main, hi, &["SET"])?,
    };
    let end = r.find(set + 1, hi, &["FROM", "WHERE", "RETURNING"]).unwrap_or(hi);
    if here <= set || here >= end || !(here == set + 1 || r.kind(here - 1) == Some(Kind::Comma)) {
        return None;
    }
    // `"A" = …`, `("A", b) = …`.
    let after = if here == i { i + 1 } else { r.t[here].mate + 1 };
    if r.text(after) != "=" || (here != i && r.t[i].up != here) {
        return None;
    }
    let mut at = if insert { main + 2 } else { main + 1 };
    if r.is(at, "ONLY") {
        at += 1;
    }
    target(at)
}

/// Whether `name`, in token `here` of the query of the `SELECT` at `main`,
/// may be one that the query gives a column: `ORDER BY "A"` after `a AS "A"`.
fn may_be_an_output(t: &Text<'_>, main: usize, here: usize, name: &str) -> bool {
    let (mut clause, mut several) = (main, false);
    let mut k = main;
    while k < here {
        if t.is_any(k, &["SELECT", "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "RETURNING"]) {
            clause = k;
        }
        several |= t.is_any(k, &["UNION", "INTERSECT", "EXCEPT"]);
        k = t.next(k);
    }
    let distinct_on = here > 1 && t.is(here - 1, "ON") && t.is(here - 2, "DISTINCT");
    if !t.is_any(clause, &["ORDER", "GROUP"]) && !distinct_on {
        return false;
    }
    // Of a set operation they are the first branch's columns.
    if several && t.is(clause, "ORDER") {
        return true;
    }
    (1..t.t.len()).any(|k| {
        t.kind(k) == Some(Kind::Quoted) && t.name(k).as_deref() == Some(name) && (t.is(k - 1, "AS") || !is_a_reference(t, k))
    })
}

#[cfg(test)]
mod tests {
    fn columns(name: &str) -> Option<Vec<String>> {
        let list: &[&str] = match name {
            "lo" => &["a", "B"],
            "ct" => &["id", "w"],
            "Up" => &["Id", "Name"],
            _ => return None,
        };
        Some(list.iter().map(|c| c.to_string()).collect())
    }

    #[track_caller]
    fn check(sql: &str, expected: Option<&str>) {
        assert_eq!(super::unknown(sql, &columns).as_deref(), expected, "{sql}");
    }

    #[test]
    fn a_quoted_name_is_the_name_it_spells() {
        let bare = Some("column \"A\" does not exist");
        for sql in [
            r#"SELECT "A" FROM lo"#,
            r#"SELECT 1 FROM lo WHERE "A" = 5"#,
            r#"SELECT a FROM lo ORDER BY "A""#,
            r#"SELECT count(*) FROM lo GROUP BY "A""#,
            r#"SELECT max("A") FROM lo"#,
            r#"SELECT "A" FROM lo x JOIN ct ON true"#,
            r#"SELECT sum(w) OVER (ORDER BY "A") FROM ct, lo"#,
            r#"SELECT id FROM ct WHERE EXISTS (SELECT 1 FROM lo WHERE "A" = id)"#,
            r#"SELECT id FROM lo, ct WHERE EXISTS (SELECT 1 FROM ct WHERE "A" = id)"#,
            r#"WITH s AS (SELECT a FROM lo) SELECT "A" FROM s"#,
            r#"UPDATE lo SET a = 1 WHERE "A" = 5"#,
            r#"UPDATE lo SET a = "A" + 1"#,
            r#"DELETE FROM lo WHERE "A" = 5"#,
        ] {
            check(sql, bare);
        }
        check(r#"SELECT x."A" FROM (SELECT a FROM lo) x"#, Some("column x.A does not exist"));
        check(r#"SELECT lo."A" FROM lo"#, Some("column lo.A does not exist"));
        let of = Some("column \"A\" of relation \"lo\" does not exist");
        check(r#"UPDATE lo SET "A" = 1"#, of);
        check(r#"UPDATE lo SET "B" = 1, "A" = 1"#, of);
        check(r#"INSERT INTO lo ("B", "A") VALUES (1, 2)"#, of);
        check(r#"INSERT INTO lo ("A") SELECT id FROM ct"#, of);
        check(r#"INSERT INTO lo (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET "A" = 1"#, of);
        check(r#"SELECT 1 FROM lo JOIN lo y USING ("A")"#, Some("column \"A\" specified in USING clause does not exist in left table"));
    }

    #[test]
    fn a_name_that_may_be_another_thing_is_left() {
        for sql in [
            r#"SELECT "B" FROM lo"#,
            r#"SELECT u."Id", "Name" FROM "Up" AS u WHERE u."Id" = 1 ORDER BY "Id""#,
            r#"SELECT a AS "A" FROM lo ORDER BY "A""#,
            r#"SELECT a "A" FROM lo ORDER BY "A""#,
            r#"SELECT a AS "A" FROM lo UNION SELECT id FROM ct ORDER BY "A""#,
            r#"SELECT x."A" FROM (SELECT a AS "A" FROM lo) x"#,
            r#"SELECT "A" FROM (SELECT a FROM lo) AS x("A")"#,
            r#"WITH s("A") AS (SELECT a FROM lo) SELECT "A" FROM s"#,
            r#"SELECT "A" FROM lo, unknown"#,
            r#"SELECT "A".a FROM lo "A""#,
            r#"SELECT "A" FROM lo "A""#,
            r#"SELECT a::"A", CAST(a AS "A"), "A"(a) FROM lo"#,
            r#"SELECT sum(a) OVER "A" FROM lo WINDOW "A" AS (ORDER BY a)"#,
            r#"INSERT INTO lo (a) VALUES (1) ON CONFLICT ON CONSTRAINT "A" DO NOTHING"#,
            r#"CREATE TABLE n ("A" int)"#,
            r#"SELECT '"A"' FROM lo"#,
        ] {
            check(sql, None);
        }
    }
}
