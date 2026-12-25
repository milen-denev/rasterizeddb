//! The names of `NOT NULL` constraints, which PostgreSQL 18 lists in
//! `pg_constraint` as it lists the others.
//!
//! A column is `NOT NULL` where it has no flag column (`rql::nullable`); that
//! is all the engine asks. The name is derived (`t_a_not_null`) unless a
//! record in the type-modifier sidecar gives another. A binary that predates
//! the record never reads it.

use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::type_modifier::TypeModifier;
use crate::core::rql::{check, nullable, unique_key};

/// What a record's key begins with. The column and the name follow, with the
/// same control character between them, which neither may hold.
const MARKER: &str = "\u{1}nn:";
const LABEL: &str = "_not_null";
/// The longest key a record holds.
const LONGEST_KEY: usize = 128;

fn key(column: &str, name: &str) -> String {
    format!("{MARKER}{column}\u{1}{name}")
}

/// The record naming the constraint of `column`; `None` where both names
/// together are too long for one, whose constraint keeps the derived name.
pub(crate) fn record(column: &str, name: &str) -> Option<TypeModifier> {
    let column = key(column, name);
    (column.len() <= LONGEST_KEY).then(|| TypeModifier { column, precision: 1, scale: 0, is_deleted: false })
}

/// The column a record's key is of, and the name it gives.
pub(crate) fn of_key(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix(MARKER)?.split_once('\u{1}')
}

/// The names given, each with its column.
fn given(modifiers: &[TypeModifier]) -> Vec<(&str, &str)> {
    let mut out: Vec<(&str, &str)> = Vec::new();
    for m in modifiers {
        let Some((column, name)) = of_key(&m.column) else { continue };
        out.retain(|(c, n)| !(c.eq_ignore_ascii_case(column) && (!m.is_deleted || *n == name)));
        if !m.is_deleted {
            out.push((column, name));
        }
    }
    out
}

fn is_not_null(column: &str, fields: &[SchemaField]) -> bool {
    !nullable::is_nullable(column, fields)
}

/// Whether a `NOT NULL` of the table was given `name`.
pub(crate) fn is_given(schema: &TableSchema, name: &str) -> bool {
    given(&schema.type_modifiers).iter().any(|(column, n)| n.eq_ignore_ascii_case(name) && is_not_null(column, &schema.fields))
}

/// The name each of `columns` of `table`, which are `NOT NULL`, has its
/// constraint under, in their order. A derived one makes way for the names
/// that were given, as PostgreSQL's does.
pub(crate) fn names(schema: &TableSchema, table: &str, columns: &[&str]) -> Vec<String> {
    let given = given(&schema.type_modifiers);
    let mut taken: Vec<String> = schema.checks.iter().filter(|c| !c.is_deleted).map(|c| c.name.to_ascii_lowercase()).collect();
    taken.extend(schema.unique_keys.iter().filter(|k| !k.is_deleted).map(|k| k.name.to_ascii_lowercase()));
    taken.extend(schema.foreign_keys.iter().filter(|k| !k.is_deleted).map(|k| k.name.to_ascii_lowercase()));
    taken.extend(given.iter().map(|(_, name)| name.to_ascii_lowercase()));
    columns
        .iter()
        .map(|column| {
            if let Some((_, name)) = given.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)) {
                return name.to_string();
            }
            let stem = format!("{table}_{column}");
            let name = unique_key::choose_name(&stem, LABEL, |name| taken.contains(&name.to_ascii_lowercase()))
                .unwrap_or_else(|_| format!("{stem}{LABEL}"));
            taken.push(name.to_ascii_lowercase());
            name
        })
        .collect()
}

/// The columns of the table that are `NOT NULL`, each with its constraint's
/// name.
pub(crate) fn all(schema: &TableSchema, table: &str) -> Vec<(String, String)> {
    let columns: Vec<String> =
        nullable::visible_fields(&schema.fields).into_iter().map(|f| f.name).filter(|name| is_not_null(name, &schema.fields)).collect();
    let named = names(schema, table, &columns.iter().map(String::as_str).collect::<Vec<_>>());
    columns.into_iter().zip(named).collect()
}

/// The column whose `NOT NULL` is the constraint `name`.
pub(crate) fn column_of(schema: &TableSchema, table: &str, name: &str) -> Option<String> {
    all(schema, table).into_iter().find(|(_, n)| n.eq_ignore_ascii_case(name)).map(|(column, _)| column)
}

/// The name the `NOT NULL` of `column` would have if none was given to it.
pub(crate) fn derived(schema: &TableSchema, table: &str, column: &str) -> String {
    let mut without = schema.clone();
    without.type_modifiers.retain(|m| of_key(&m.column).is_none_or(|(c, _)| !c.eq_ignore_ascii_case(column)));
    let there = all(&without, table);
    if let Some((_, name)) = there.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)) {
        return name.clone();
    }
    let columns: Vec<&str> = there.iter().map(|(c, _)| c.as_str()).chain([column]).collect();
    names(&without, table, &columns).pop().unwrap_or_default()
}

/// The records that give the constraint of `column` the name `to`; none
/// stands for the name it has by itself.
pub(crate) fn renamed(schema: &TableSchema, table: &str, column: &str, to: &str) -> Result<Vec<TypeModifier>, String> {
    let mut out: Vec<TypeModifier> = schema
        .type_modifiers
        .iter()
        .filter(|m| !m.is_deleted && of_key(&m.column).is_some_and(|(c, name)| c.eq_ignore_ascii_case(column) && name != to))
        .map(|m| TypeModifier { is_deleted: true, ..m.clone() })
        .collect();
    if derived(schema, table, column) != to {
        let record = record(column, to)
            .ok_or_else(|| format!("0A000: the constraint name \"{to}\" is too long beside the column's, \"{column}\", to be kept"))?;
        out.push(record);
    }
    Ok(out)
}

/// The name written before a column's `NOT NULL`, in the words of its
/// definition: where it stands, and it.
pub(crate) fn written<T: AsRef<str>>(words: &[T]) -> Option<(usize, String)> {
    let is = |at: usize, word: &str| words[at].as_ref().eq_ignore_ascii_case(word);
    (0..words.len().saturating_sub(3))
        .find(|&at| is(at, "CONSTRAINT") && is(at + 2, "NOT") && words[at + 3].as_ref().to_ascii_uppercase().starts_with("NULL"))
        .map(|at| (at, unique_key::stored_name(&crate::core::sql_scan::bare_name(words[at + 1].as_ref()))))
}

/// Refuses a name that two of a new table's constraints were given.
pub(crate) fn given_twice(table: &str, modifiers: &[TypeModifier], checks: &[check::CheckConstraint], keys: &[unique_key::UniqueKey]) -> Option<String> {
    let given = given(modifiers);
    let twice = given.iter().enumerate().find(|(at, (_, name))| {
        given[at + 1..].iter().any(|(_, other)| other.eq_ignore_ascii_case(name))
            || checks.iter().any(|c| c.name.eq_ignore_ascii_case(name))
            || keys.iter().any(|k| k.name.eq_ignore_ascii_case(name))
    })?;
    let shown = crate::core::sql_scan::shown_spaces(twice.1.1);
    Some(format!("42710: constraint \"{shown}\" for relation \"{}\" already exists", crate::core::sql_scan::shown_spaces(table)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a name that was taken back is still read, or the last one
    /// given does not count.
    #[test]
    fn the_last_name_given_counts() {
        let one = record("a", "x").unwrap();
        assert_eq!(given(std::slice::from_ref(&one)), [("a", "x")]);
        let gone = TypeModifier { is_deleted: true, ..one.clone() };
        assert!(given(&[one.clone(), gone.clone()]).is_empty());
        assert_eq!(given(&[one.clone(), record("a", "y").unwrap(), gone]), [("a", "y")]);
        assert!(record(&"c".repeat(63), &"n".repeat(63)).is_none());
    }

    #[test]
    fn the_name_before_a_not_null_is_read() {
        let of = |sql: &str| written(&sql.split(' ').collect::<Vec<_>>());
        assert_eq!(of("a int CONSTRAINT nn NOT NULL"), Some((2, "nn".to_string())));
        assert_eq!(of("a int DEFAULT 1 CONSTRAINT c CHECK (a) NOT NULL"), None);
        assert_eq!(of("a int NOT NULL"), None);
    }
}
