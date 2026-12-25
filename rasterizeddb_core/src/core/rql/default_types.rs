//! Whether a `DEFAULT` or a generation expression is of a type its column
//! takes, asked as the column is declared: `a int DEFAULT true` and `b boolean
//! DEFAULT 1` are 42804 in PostgreSQL before a row is there, and stored 1 and
//! true here. (`ALTER COLUMN … SET DEFAULT` and `SET EXPRESSION` are asked
//! where they run, `set_expression::mistyped`.)
//!
//! Asked of a client's statement alone. A table declared so by an older
//! release, and an entry of a Raft log, keep what they say.

use super::assignment;
use crate::core::database::Database;
use crate::core::sql_scan::{leading_identifier, matching_close, starts_with_keyword};

/// PostgreSQL's message (42804) for the client's `CREATE TABLE` or `ALTER
/// TABLE … ADD COLUMN`, where a column's own expression cannot be assigned to
/// it.
pub(crate) fn refusal(database: &Database, sql: &str) -> Option<String> {
    let sql = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    // Asked of every statement: most are read no further.
    if !starts_with_keyword(sql, "CREATE") && !starts_with_keyword(sql, "ALTER") {
        return None;
    }
    let holds = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, word);
    if !(holds(b"DEFAULT") || holds(b"GENERATED")) || !super::stored_calls::is_declaration(sql) {
        return None;
    }
    let (table, definitions, adds) = declared(sql)?;
    // A temporary table may take the name of one that is not the session's own.
    let hides = !adds && is_temporary(sql) && super::own_temporaries::real_name(&table).is_none();
    let there = if hides { None } else { super::catalog_model::column_types(database, &table) };
    // (One that is there already, or is not there to add to, is answered for
    // that.)
    if adds != there.is_some() {
        return None;
    }
    definitions.iter().find_map(|definition| {
        let column = column_of(definition)?;
        if there.as_ref().is_some_and(|columns| columns.iter().any(|(n, _)| n.eq_ignore_ascii_case(&column.name))) {
            return None;
        }
        let to = super::catalog_model::type_oid_by_name(&column.declared);
        if to == 0 {
            return None;
        }
        let from = assignment::declared_type(database, None, &column.expression)?;
        if assignment::takes(from, to) {
            return None;
        }
        let from = if from == assignment::STRINGS_JOINED { 25 } else { from };
        let named = |oid| super::catalog_model::format_type(oid, None).unwrap_or_else(|| "unknown".into());
        Some(format!(
            "column \"{}\" is of type {} but default expression is of type {}",
            column.name,
            named(to),
            named(from)
        ))
    })
}

/// PostgreSQL's 42804 for an `ALTER TABLE … ALTER COLUMN c TYPE t` whose
/// column has a `DEFAULT` that no assignment converts to the new type, with a
/// `USING` too: before a row is read. (Kept, it failed each later `INSERT`.)
pub(super) fn retyped(database: &Database, sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"TYPE") {
        return None;
    }
    let (table, actions) = actions_of(sql)?;
    let altered: Vec<(&str, &str)> = actions
        .iter()
        .filter_map(|action| {
            let action = past(action.trim_start(), &["ALTER"])?;
            let action = past(action, &["COLUMN"]).unwrap_or(action);
            let end = name_end(action)?;
            Some((&action[..end], action[end..].trim_start()))
        })
        .collect();
    let is = |written: &str, name: &str| written.trim_matches('"').eq_ignore_ascii_case(name);
    altered.iter().find_map(|(column, action)| {
        let action = past(action, &["SET", "DATA"]).unwrap_or(action);
        let declared = past(action, &["TYPE"])?;
        let ends = ["USING", "COLLATE"].iter().filter_map(|w| super::join::find_keyword(declared, w, 0)).min();
        let to = super::catalog_model::type_oid_by_name(&declared[..ends.unwrap_or(declared.len())]);
        if to == 0 {
            return None;
        }
        let relation = database.relation(&table)?;
        let schema = relation.schema();
        let field = schema.fields.iter().find(|f| !f.is_deleted && is(column, &f.name))?;
        let default = super::column_default::declared_for(&field.name, &schema.defaults)?;
        // (Its sequence is an identity column's, whatever integer it is.)
        if default.identity.is_some() || default.is_deleted {
            return None;
        }
        let shown = default.shown();
        let text = shown.trim();
        // One dropped in the same statement is gone before the type is asked.
        let dropped = altered.iter().any(|(c, a)| is(c, &field.name) && past(a, &["DROP", "DEFAULT"]).is_some());
        if dropped || text.is_empty() || text.eq_ignore_ascii_case("NULL") {
            return None;
        }
        // A string is of the column's type as it is; what else is not certain
        // is not judged.
        let from = match crate::core::rql::expr::is_one_literal(crate::core::sql_scan::without_outer_parentheses(text).trim()) {
            true => super::catalog_model::column_types(database, &table)?.into_iter().find(|(n, _)| *n == field.name)?.1,
            false => assignment::declared_type(database, None, text)?,
        };
        if assignment::takes(from, to) {
            return None;
        }
        let named = super::catalog_model::format_type(to, None).unwrap_or_else(|| "unknown".into());
        Some(format!("default for column \"{}\" cannot be cast automatically to type {named}", field.name))
    })
}

/// The table of an `ALTER TABLE` and its actions.
fn actions_of(sql: &str) -> Option<(String, Vec<String>)> {
    let (table, rest) = table_of(sql)?;
    Some((table, super::lexer_ct::split_definitions(rest.trim_end().trim_end_matches(';'))))
}

/// The table a statement declares columns of, their definitions, and whether
/// it adds them to one that is there.
fn declared(sql: &str) -> Option<(String, Vec<String>, bool)> {
    if starts_with_keyword(sql, "ALTER") {
        let (table, actions) = actions_of(sql)?;
        let added = actions.iter().filter_map(|action| {
            let action = past(action.trim_start(), &["ADD"])?;
            let action = past(action, &["COLUMN"]).unwrap_or(action);
            Some(past(action, &["IF", "NOT", "EXISTS"]).unwrap_or(action).to_string())
        });
        return Some((table, added.collect(), true));
    }
    let (table, rest) = table_of(sql)?;
    // (`PARTITION OF p`, `OF type`, `AS SELECT`: no types are written there.)
    if !rest.starts_with('(') {
        return None;
    }
    let close = matching_close(rest, 0)?;
    Some((table, super::lexer_ct::split_definitions(&rest[1..close]), false))
}

/// Whether a `CREATE TABLE` makes a temporary one.
fn is_temporary(sql: &str) -> bool {
    let words = sql.split_whitespace().take_while(|w| !starts_with_keyword(w, "TABLE"));
    words.skip(1).any(|w| w.eq_ignore_ascii_case("TEMP") || w.eq_ignore_ascii_case("TEMPORARY"))
}

/// The table a `CREATE TABLE` or an `ALTER TABLE` names, and what follows.
fn table_of(sql: &str) -> Option<(String, &str)> {
    let at = super::join::find_keyword(sql, "TABLE", 0)? + "TABLE".len();
    let mut rest = sql[at..].trim_start();
    for words in [&["IF", "NOT", "EXISTS"][..], &["IF", "EXISTS"], &["ONLY"]] {
        rest = past(rest, words).unwrap_or(rest);
    }
    let end = name_end(rest)?;
    let name = rest[..end].rsplit_once('.').map_or(&rest[..end], |(_, name)| name);
    let table = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_string(),
    };
    Some((table, rest[end..].trim_start()))
}

/// `text` behind `words`, when it starts with them.
fn past<'a>(text: &'a str, words: &[&str]) -> Option<&'a str> {
    words.iter().try_fold(text, |rest, word| starts_with_keyword(rest, word).then(|| rest[word.len()..].trim_start()))
}

/// Where the name `text` starts with ends, its schema with it.
fn name_end(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'"' => at = crate::core::sql_scan::quoted_end(bytes, at, b'"').min(bytes.len()),
            b'(' | b',' | b';' => break,
            b if b.is_ascii_whitespace() => break,
            _ => at += 1,
        }
    }
    (at > 0).then_some(at)
}

struct Column {
    name: String,
    /// The type as written.
    declared: String,
    expression: String,
}

/// The column of a definition with a `DEFAULT` or a generation expression.
fn column_of(definition: &str) -> Option<Column> {
    let definition = definition.trim();
    const TABLE_WIDE: &[&str] = &["CONSTRAINT", "CHECK", "UNIQUE", "PRIMARY", "FOREIGN", "EXCLUDE", "NOT", "LIKE"];
    if TABLE_WIDE.iter().any(|w| starts_with_keyword(definition, w)) {
        return None;
    }
    let (rest, generated) = super::generated::split_clause(definition);
    let (rest, default) = super::column_default::split_clause(&rest);
    let kept = default.is_none();
    let expression = default.or(generated)?;
    // PostgreSQL asks first whether a generation expression is immutable.
    if kept && super::generated::is_volatile(&expression) {
        return None;
    }
    let (name, end) = leading_identifier(&rest)?;
    // Its type ends at the first of the constraints behind it.
    const NEXT: &[&str] = &[
        "NOT", "NULL", "CHECK", "UNIQUE", "PRIMARY", "REFERENCES", "CONSTRAINT", "COLLATE", "COMPRESSION", "STORAGE", "GENERATED",
        "DEFAULT", "STORED", "VIRTUAL",
    ];
    let words = rest[end..].split_whitespace().take_while(|w| {
        !NEXT.iter().any(|n| starts_with_keyword(w, n))
    });
    let declared = words.collect::<Vec<_>>().join(" ").to_ascii_lowercase();
    let declared = declared.strip_prefix("pg_catalog.").unwrap_or(&declared).to_string();
    Some(Column { name, declared, expression })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_columns_a_statement_declares() {
        let (table, definitions, adds) =
            declared("CREATE TEMP TABLE IF NOT EXISTS s.\"T 1\" (a int DEFAULT 1, n numeric(10, 2), CHECK (a > 0))").unwrap();
        assert_eq!((table.as_str(), definitions.len(), adds), ("T 1", 3, false));
        let (table, definitions, adds) =
            declared("alter table if exists only t add column if not exists a int default true, add b numeric(3,1), drop column c;").unwrap();
        assert_eq!((table.as_str(), adds), ("t", true));
        assert_eq!(definitions, ["a int default true", "b numeric(3,1)"]);
        let (table, actions) = actions_of("ALTER TABLE \"T\" ALTER COLUMN a TYPE numeric(3, 1) USING f(a, 1), ALTER b DROP DEFAULT").unwrap();
        assert_eq!((table.as_str(), actions.len()), ("T", 2));
        assert_eq!(name_end("\"a b\" TYPE int"), Some(5));
        assert!(declared("CREATE TABLE p1 PARTITION OF p FOR VALUES IN (1)").is_none());
        assert!(declared("CREATE TABLE t AS SELECT 1").is_none());
        assert!(is_temporary("create local temporary table t (a int)") && is_temporary("CREATE TEMP TABLE t (a int)"));
        assert!(!is_temporary("CREATE TABLE temp (temp int)"));
    }

    #[test]
    fn a_column_is_read_with_its_type_and_expression() {
        let read = |d: &str| column_of(d).map(|c| (c.name, c.declared, c.expression.trim().to_string()));
        let is = |d: &str, name: &str, declared: &str, expression: &str| {
            assert_eq!(read(d), Some((name.to_string(), declared.to_string(), expression.to_string())), "{d}");
        };
        is("a int DEFAULT true", "a", "int", "true");
        is("a INTEGER NOT NULL DEFAULT (1 = 1) CHECK (a > 0)", "a", "integer", "(1 = 1)");
        is("n numeric(10, 2) DEFAULT 1", "n", "numeric(10, 2)", "1");
        is("w timestamp with time zone DEFAULT now() NOT NULL", "w", "timestamp with time zone", "now()");
        is("g int GENERATED ALWAYS AS (a > 1) STORED", "g", "int", "a > 1");
        for none in ["a int", "CHECK (a > 0)", "PRIMARY KEY (a)", "LIKE s INCLUDING DEFAULTS", "g int GENERATED ALWAYS AS (current_date) STORED"] {
            assert_eq!(read(none), None, "{none}");
        }
    }
}
