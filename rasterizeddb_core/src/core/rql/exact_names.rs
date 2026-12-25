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
    unknown(sql, &|name| columns_in(database, name, real, views))
}

/// The columns of the table or view `name`, where they are known.
fn columns_in(database: &Database, name: &str, real: &dyn Fn(&str) -> Option<String>, views: Known<'_>) -> Option<Vec<String>> {
    let real = real(name);
    if real.is_none() && is_temporary(name) {
        return None;
    }
    if real.is_none() && database.views.contains(name) {
        return views(name);
    }
    let view = database.schema_view(real.as_deref().unwrap_or(name))?;
    Some(view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect())
}

/// `ALTER TABLE t DROP COLUMN IF EXISTS "A"` over a column `a`, which is
/// another column and stays: the text with a name no column has, so that
/// nothing is dropped. `None` for any other statement.
pub(crate) fn spared(database: &Database, sql: &str, real: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    if memchr::memchr(b'"', sql.as_bytes()).is_none()
        || !crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "ALTER")
        || !contains_ignore_ascii_case(sql, b"EXISTS")
        || crate::core::statement_clock::front_end()
    {
        return None;
    }
    without_absent(sql, &|name| columns_in(database, name, real, &|_| None))
}

fn without_absent(sql: &str, columns_of: Known<'_>) -> Option<String> {
    let text = Text::new(sql)?;
    let (_, named) = altered(&text)?;
    let mut edits = Vec::new();
    for (i, how) in named {
        if let How::Quietly(table) = &how
            && let Some(name) = text.name(i)
            && columns_of(table).is_some_and(|c| !c.contains(&name) && c.iter().any(|c| differ_by_case(c, &name)))
        {
            // (No name a client writes has this character.)
            edits.push((text.t[i].end - 1, text.t[i].end - 1, "\u{1f}".to_string()));
        }
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
}

/// Whether `a` and `b` are one name but for the case of their letters.
fn differ_by_case(a: &str, b: &str) -> bool {
    a.len() == b.len() && a != b && a.eq_ignore_ascii_case(b)
}

fn unknown(sql: &str, columns_of: Known<'_>) -> Option<String> {
    let first = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '(').split(|c: char| !c.is_ascii_alphabetic()).next()?;
    let is = |words: &[&str]| words.iter().any(|w| first.eq_ignore_ascii_case(w));
    let makes = |what: &str| is(&["CREATE"]) && sql.split_ascii_whitespace().take(3).any(|w| w.eq_ignore_ascii_case(what));
    if is(&["ALTER", "MERGE", "COPY", "COMMENT", "GRANT", "REVOKE"])
        || makes("INDEX")
        || makes("POLICY")
        || (makes("TABLE") && !contains_ignore_ascii_case(sql, b"SELECT"))
    {
        if names_with_capitals(sql).is_empty() {
            return None;
        }
        return misnamed(&Text::new(sql)?, columns_of);
    }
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

/// How a statement names a column, for the words of its refusal.
enum How {
    /// `"A"`, in an expression.
    Bare(String),
    /// `t."A"`, in one.
    After(String, String),
    /// As a column of the table.
    Of(String),
    /// In a key of it.
    Key(String),
    /// In a foreign key, on either side.
    Foreign(String),
    /// In a `PARTITION BY`.
    Partition(String),
    /// `DROP COLUMN IF EXISTS`: there is nothing to refuse ([`spared`]).
    Quietly(String),
}

/// The name of the relation at `i`, without its schema's, and the token
/// after it.
fn relation_at(t: &Text<'_>, i: usize) -> Option<(String, usize)> {
    let mut i = if t.is(i, "ONLY") { i + 1 } else { i };
    while t.kind(i + 1) == Some(Kind::Dot) {
        i += 2;
    }
    Some((t.name(i)?, i + 1))
}

/// The quoted names in `lo..hi` that stand where a column of `table` does,
/// but for those of a query in it.
fn references(t: &Text<'_>, lo: usize, hi: usize, table: &str, how: &dyn Fn(String) -> How, out: &mut Vec<(usize, How)>) {
    for i in lo..hi {
        if t.kind(i) != Some(Kind::Quoted) || in_a_query(t, i) {
            continue;
        }
        if !is_a_reference(t, i) && !(i > lo && t.is(i - 1, "USING")) {
            continue;
        }
        if t.kind(i - 1) == Some(Kind::Dot) {
            if i > 1 && t.name(i - 2).as_deref() == Some(table) {
                out.push((i, How::After(table.to_string(), table.to_string())));
            }
            continue;
        }
        out.push((i, how(table.to_string())));
    }
}

/// Whether token `i` is in a parenthesised query.
fn in_a_query(t: &Text<'_>, i: usize) -> bool {
    t.levels(i).iter().any(|(lo, _, _)| *lo > 0 && t.is_any(*lo, &["SELECT", "WITH", "VALUES"]))
}

/// The quoted names in the keys and checks that `a..b` gives `table`, and in
/// what its foreign keys name.
fn in_constraints(t: &Text<'_>, a: usize, b: usize, table: &str, out: &mut Vec<(usize, How)>) {
    for i in a..b {
        let foreign = t.is(i, "REFERENCES");
        if !foreign && !t.is_any(i, &["UNIQUE", "KEY", "CHECK"]) {
            continue;
        }
        let (of, open) = match foreign {
            true => match relation_at(t, i + 1) {
                Some(of) => of,
                None => continue,
            },
            false => (table.to_string(), i + 1),
        };
        if open >= b || !t.paren(open) {
            continue;
        }
        let how: &dyn Fn(String) -> How = match () {
            _ if foreign || t.is(i - 1, "FOREIGN") => &How::Foreign,
            _ if t.is(i, "CHECK") => &How::Bare,
            _ => &How::Key,
        };
        references(t, open + 1, t.t[open].mate, &of, how, out);
    }
}

/// The table that the `CREATE TABLE` whose `TABLE` is at `at` makes and its
/// columns, `None` for those it takes from another table. The quoted names in
/// its keys and checks go into `out`.
fn created(t: &Text<'_>, at: usize, columns_of: Known<'_>, out: &mut Vec<(usize, How)>) -> Option<(String, Option<Vec<String>>)> {
    // `IF NOT EXISTS`.
    let unless = t.is(at + 1, "IF");
    let (table, open) = relation_at(t, if unless { at + 4 } else { at + 1 })?;
    // One that is there is left as it is.
    if !t.paren(open) || (unless && columns_of(&table).is_some()) {
        return None;
    }
    let close = t.t[open].mate;
    let mut own = Some(Vec::new());
    for (a, b) in t.split(open + 1, close) {
        if t.is(a, "LIKE") {
            own = None;
        } else if !t.is_any(a, &["CONSTRAINT", "PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "EXCLUDE", "NOT"])
            && let (Some(own), Some(name)) = (own.as_mut(), t.name(a))
        {
            own.push(name);
        }
        in_constraints(t, a, b, &table, out);
    }
    if t.find(close + 1, t.t.len(), &["INHERITS"]).is_some() {
        own = None;
    }
    // `PARTITION BY RANGE ("A")`.
    if t.is(close + 1, "PARTITION") && t.is(close + 2, "BY") && close + 4 < t.t.len() && t.paren(close + 4) {
        references(t, close + 5, t.t[close + 4].mate, &table, &How::Partition, out);
    }
    Some((table, own))
}

/// The table an `ALTER TABLE` changes, and the quoted names in it that are
/// columns of it, or of a table that a foreign key names.
fn altered(t: &Text<'_>) -> Option<(String, Vec<(usize, How)>)> {
    if !t.is(0, "ALTER") || !t.is(1, "TABLE") {
        return None;
    }
    let at = if t.is(2, "IF") { 4 } else { 2 };
    let (table, from) = relation_at(t, at)?;
    let from = if t.kind(from) == Some(Kind::Star) { from + 1 } else { from };
    let mut out = Vec::new();
    let mut added: Vec<String> = Vec::new();
    for (a, b) in t.split(from, t.t.len()) {
        let mut k = a + 1;
        if t.is(k, "COLUMN") {
            k += 1;
        }
        if t.is(a, "ADD") {
            let k = if t.is(k, "IF") { k + 3 } else { k };
            added.extend(t.name(k).filter(|_| t.kind(k) == Some(Kind::Quoted)));
            in_constraints(t, a, b, &table, &mut out);
            continue;
        }
        if !t.is_any(a, &["DROP", "ALTER", "RENAME"]) {
            continue;
        }
        let quietly = t.is(a, "DROP") && t.is(k, "IF");
        if quietly {
            k += 2;
        }
        // (`DROP CONSTRAINT "A"` is of no column.)
        if t.kind(k) != Some(Kind::Quoted) {
            continue;
        }
        out.push((
            k,
            match () {
                _ if quietly => How::Quietly(table.clone()),
                _ if t.is(a, "RENAME") => How::Bare(table.clone()),
                _ => How::Of(table.clone()),
            },
        ));
        references(t, k + 1, b, &table, &How::Bare, &mut out);
    }
    out.retain(|(i, how)| matches!(how, How::Foreign(_)) || !t.name(*i).is_some_and(|n| added.contains(&n)));
    Some((table, out))
}

/// The quoted names a `MERGE` has for columns of its two relations.
fn merged(t: &Text<'_>, columns_of: Known<'_>, out: &mut Vec<(usize, How)>) -> Option<()> {
    let len = t.t.len();
    let (table, next) = relation_at(t, if t.is(1, "INTO") { 2 } else { 1 })?;
    let alias_at = |i: usize, end: usize| -> Option<String> {
        let i = if t.is(i, "AS") { i + 1 } else { i };
        if i < end { t.name(i) } else { None }
    };
    let using = t.find(next, len, &["USING"])?;
    let on = t.find(using + 1, len, &["ON"])?;
    let target = alias_at(next, using).unwrap_or_else(|| table.clone());
    // A query's columns are not told here.
    let (source, source_alias) = match t.paren(using + 1) {
        true => (None, alias_at(t.t[using + 1].mate + 1, on)),
        false => {
            let (name, next) = relation_at(t, using + 1)?;
            let alias = alias_at(next, on).unwrap_or_else(|| name.clone());
            (Some(name), Some(alias))
        }
    };
    // Which clause each name is in: the `SET` that writes it, and no other.
    let mut writes = false;
    for i in on + 1..len {
        if t.levels(i).len() == 1 && t.is_any(i, &["SET", "WHEN", "RETURNING"]) {
            writes = t.is(i, "SET");
        }
        if t.kind(i) != Some(Kind::Quoted) || in_a_query(t, i) {
            continue;
        }
        let up = t.t[i].up;
        let listed = t.kind(up) == Some(Kind::Open) && up > 0;
        // `INSERT ("A")`, `SET "A" = …`, `SET ("A", b) = …`.
        let first = if listed { up } else { i };
        let assigned = writes
            && (t.is(first - 1, "SET") || (t.kind(first - 1) == Some(Kind::Comma) && t.t[first].up == t.t[on].up))
            && t.text(if listed { t.t[up].mate + 1 } else { i + 1 }) == "=";
        if (listed && t.is(up - 1, "INSERT")) || assigned {
            out.push((i, How::Of(table.clone())));
            continue;
        }
        if !is_a_reference(t, i) {
            continue;
        }
        if t.kind(i - 1) == Some(Kind::Dot) {
            let of = t.name(i - 2)?;
            if of == target {
                out.push((i, How::After(table.clone(), of)));
            } else if source_alias.as_ref() == Some(&of)
                && let Some(source) = &source
            {
                out.push((i, How::After(source.clone(), of)));
            }
            continue;
        }
        // Either relation's.
        let Some(source) = &source else { continue };
        let (Some(mine), Some(theirs), Some(name)) = (columns_of(&table), columns_of(source), t.name(i)) else { continue };
        if !mine.contains(&name) && !theirs.contains(&name) {
            let of = if mine.iter().any(|c| differ_by_case(c, &name)) { &table } else { source };
            out.push((i, How::Bare(of.clone())));
        }
    }
    Some(())
}

/// The refusal of a quoted name that a `MERGE`, or a statement that defines
/// something of a table, has for a column that the table has only in another
/// case. `ALTER TABLE t DROP COLUMN "A"` took the column `a`.
fn misnamed(t: &Text<'_>, columns_of: Known<'_>) -> Option<String> {
    let len = t.t.len();
    let mut named: Vec<(usize, How)> = Vec::new();
    let mut made = None;
    if t.is(0, "MERGE") {
        merged(t, columns_of, &mut named)?;
    } else if t.is(0, "ALTER") {
        named = altered(t)?.1;
    } else if t.is(0, "COPY") {
        let (table, open) = relation_at(t, 1)?;
        if t.paren(open) {
            references(t, open + 1, t.t[open].mate, &table, &How::Of, &mut named);
        }
    } else if t.is(0, "COMMENT") {
        if t.is(2, "COLUMN") {
            let (_, end) = relation_at(t, 3)?;
            if end > 5 && t.kind(end - 1) == Some(Kind::Quoted) {
                named.push((end - 1, How::Of(t.name(end - 3)?)));
            }
        }
    } else if t.is_any(0, &["GRANT", "REVOKE"]) {
        let on = t.find(1, len, &["ON"])?;
        let (table, _) = relation_at(t, if t.is(on + 1, "TABLE") { on + 2 } else { on + 1 })?;
        for i in 1..on {
            if t.kind(i) == Some(Kind::Quoted) && matches!(t.kind(i - 1), Some(Kind::Open | Kind::Comma)) && t.levels(i).len() > 1 {
                named.push((i, How::Of(table.clone())));
            }
        }
    } else if let Some(at) = (1..len.min(4)).find(|&i| t.is(i, "TABLE")) {
        made = Some(created(t, at, columns_of, &mut named)?);
    } else {
        (1..len.min(4)).find(|&i| t.is_any(i, &["INDEX", "POLICY"]))?;
        let on = t.find(1, len, &["ON"])?;
        let (table, from) = relation_at(t, on + 1)?;
        references(t, from, len, &table, &How::Bare, &mut named);
    }
    let known = |table: &str| match &made {
        Some((of, own)) if of == table => own.clone(),
        _ => columns_of(table),
    };
    for (i, how) in named {
        let Some(name) = t.name(i) else { continue };
        let (How::Bare(table)
        | How::After(table, _)
        | How::Of(table)
        | How::Key(table)
        | How::Foreign(table)
        | How::Partition(table)
        | How::Quietly(table)) = &how;
        let Some(columns) = known(table) else { continue };
        if columns.contains(&name) || !columns.iter().any(|c| differ_by_case(c, &name)) {
            continue;
        }
        return Some(match &how {
            How::Bare(_) => format!("column \"{name}\" does not exist"),
            How::After(_, of) => format!("column {of}.{name} does not exist"),
            How::Of(table) => format!("column \"{name}\" of relation \"{table}\" does not exist"),
            How::Key(_) => format!("column \"{name}\" named in key does not exist"),
            How::Foreign(_) => format!("column \"{name}\" referenced in foreign key constraint does not exist"),
            How::Partition(_) => format!("column \"{name}\" named in partition key does not exist"),
            How::Quietly(_) => continue,
        });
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
    // `OVER ("W" …)`, `WINDOW w AS ("W" …)`, `COLUMNS ("A" int …)`; what a
    // window's `BY` is followed by is a column, and `WITH c AS (SELECT "A" …)`
    // is a statement like any other.
    let up = t.t[i].up;
    let names = t.kind(up) == Some(Kind::Open) && up > 0 && t.is_any(up - 1, &["OVER", "AS", "COLUMNS"]);
    let statement = names && t.is_any(up + 1, &["SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE"]);
    !names || statement || t.find(up + 1, i, &["BY"]).is_some()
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
            r#"SELECT sum(w) OVER (PARTITION BY w, "A") FROM ct, lo"#,
            r#"SELECT sum(w) OVER v FROM ct, lo WINDOW v AS (PARTITION BY id ORDER BY w, "A")"#,
            r#"SELECT id FROM ct WHERE EXISTS (SELECT 1 FROM lo WHERE "A" = id)"#,
            r#"SELECT id FROM lo, ct WHERE EXISTS (SELECT 1 FROM ct WHERE "A" = id)"#,
            r#"WITH s AS (SELECT a FROM lo) SELECT "A" FROM s"#,
            r#"WITH s AS (SELECT "A" FROM lo) SELECT 1 FROM s"#,
            r#"WITH s AS (SELECT a FROM lo ORDER BY a, "A") SELECT 1 FROM s"#,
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
    fn a_definition_names_columns_as_they_are_spelled() {
        let bare = Some("column \"A\" does not exist");
        let of = Some("column \"A\" of relation \"lo\" does not exist");
        let key = Some("column \"A\" named in key does not exist");
        let foreign = Some("column \"A\" referenced in foreign key constraint does not exist");
        for (sql, expected) in [
            (r#"CREATE INDEX i ON lo ("A")"#, bare),
            (r#"CREATE UNIQUE INDEX CONCURRENTLY i ON public.lo USING btree (("A" + 1), "B") WHERE "B" > 0"#, bare),
            (r#"CREATE INDEX i ON lo ("B") WHERE "A" > 0"#, bare),
            (r#"CREATE POLICY p ON lo USING ("A" = 1)"#, bare),
            (r#"CREATE TABLE n (a int, UNIQUE ("A"))"#, key),
            (r#"CREATE UNLOGGED TABLE n (a int, CONSTRAINT p PRIMARY KEY ("A"))"#, key),
            (r#"CREATE TABLE n (a int CHECK ("A" > 0))"#, bare),
            (r#"CREATE TABLE n (a int, FOREIGN KEY ("A") REFERENCES ct (id))"#, foreign),
            (r#"CREATE TABLE n (id int REFERENCES lo ("A"))"#, foreign),
            (r#"CREATE TABLE n (a int, up int REFERENCES n ("A"))"#, foreign),
            (r#"CREATE TABLE n (a int) PARTITION BY RANGE ("A")"#, Some("column \"A\" named in partition key does not exist")),
            (r#"CREATE TABLE n (a int, "A" int, UNIQUE ("A"))"#, None),
            (r#"CREATE TABLE n (LIKE lo, x int, UNIQUE ("A"))"#, None),
            (r#"CREATE TABLE IF NOT EXISTS lo (a int, UNIQUE ("A"))"#, None),
            (r#"ALTER TABLE lo DROP COLUMN "A""#, of),
            (r#"ALTER TABLE IF EXISTS ONLY lo ALTER "A" SET NOT NULL"#, of),
            (r#"ALTER TABLE lo ADD x int, DROP "A""#, of),
            (r#"ALTER TABLE lo RENAME COLUMN "A" TO z"#, bare),
            (r#"ALTER TABLE lo ALTER "B" TYPE text USING "A"::text"#, bare),
            (r#"ALTER TABLE lo ADD CONSTRAINT u UNIQUE ("A")"#, key),
            (r#"ALTER TABLE lo ADD PRIMARY KEY ("B", "A")"#, key),
            (r#"ALTER TABLE lo ADD CHECK ("A" > 0)"#, bare),
            (r#"ALTER TABLE lo ADD FOREIGN KEY ("A") REFERENCES ct"#, foreign),
            (r#"ALTER TABLE ct ADD FOREIGN KEY (id) REFERENCES lo ("A")"#, foreign),
            (r#"COPY lo ("A") FROM STDIN"#, of),
            (r#"COMMENT ON COLUMN public.lo."A" IS 'x'"#, of),
            (r#"GRANT SELECT ("A") ON lo TO public"#, of),
            (r#"MERGE INTO lo USING ct ON "A" = id WHEN MATCHED THEN DELETE"#, bare),
            (r#"MERGE INTO lo l USING ct ON l."A" = id WHEN MATCHED THEN DELETE"#, Some("column l.A does not exist")),
            (r#"MERGE INTO lo USING (SELECT 5 AS x) s ON a = s.x WHEN MATCHED THEN UPDATE SET "B" = 1, "A" = 1"#, of),
            (r#"MERGE INTO lo USING ct ON a = id WHEN MATCHED THEN UPDATE SET ("B", "A") = (1, 2)"#, of),
            (r#"MERGE INTO lo USING ct ON a = id WHEN NOT MATCHED THEN INSERT ("A") VALUES (1)"#, of),
            (r#"MERGE INTO lo USING ct ON a = id WHEN MATCHED THEN UPDATE SET "B" = "A""#, bare),
            // Another name's place, a column there is, or one that is made.
            (r#"CREATE INDEX "A" ON lo ("B")"#, None),
            (r#"CREATE INDEX i ON lo (a COLLATE "A")"#, None),
            (r#"ALTER TABLE lo RENAME a TO "A""#, None),
            (r#"ALTER TABLE lo DROP CONSTRAINT "A""#, None),
            (r#"ALTER TABLE lo RENAME CONSTRAINT "A" TO b"#, None),
            (r#"ALTER TABLE lo ADD COLUMN "A" int, ADD UNIQUE ("A")"#, None),
            (r#"ALTER TABLE lo DROP COLUMN IF EXISTS "A""#, None),
            (r#"MERGE INTO lo USING (SELECT id AS "A" FROM ct) s ON a = "A" WHEN MATCHED THEN UPDATE SET "B" = s."A""#, None),
            (r#"GRANT "A" TO b"#, None),
        ] {
            check(sql, expected);
        }
        assert_eq!(
            super::without_absent(r#"ALTER TABLE lo DROP COLUMN IF EXISTS "A", DROP COLUMN IF EXISTS "B""#, &columns).as_deref(),
            Some("ALTER TABLE lo DROP COLUMN IF EXISTS \"A\u{1f}\", DROP COLUMN IF EXISTS \"B\"")
        );
        assert_eq!(super::without_absent(r#"ALTER TABLE lo DROP COLUMN "A""#, &columns), None);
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
