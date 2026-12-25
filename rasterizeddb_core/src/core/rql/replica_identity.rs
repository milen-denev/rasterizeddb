//! `ALTER TABLE … REPLICA IDENTITY`: what the change stream (`core::cdc`)
//! names the old row of an `UPDATE` or a `DELETE` by, and `pg_class` shows as
//! `relreplident`.
//!
//! Kept in the type-modifier sidecar, as the table's compression is, so the
//! table's schema has it wherever it is open and it goes with the table. An
//! index is kept as its columns: the index may be renamed, and a key declared
//! in line has no record of its own to mark.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::row::schema::TableSchema;
use crate::core::rql::type_modifier::TypeModifier;

/// The key of the record saying which one the table has: its `precision` is
/// the code. No column has the name, and a binary that predates it never
/// reads it.
const MARKER: &str = "\u{1}replident:";
/// The prefix of the record naming the index chosen, of the several there may
/// be over its columns. Only shown: one renamed since is found by those.
const INDEX_MARKER: &str = "\u{1}replindex:";
/// The prefix of a record saying a column is of the index chosen.
pub const COLUMN_MARKER: &str = "\u{1}replcolumn:";

const FULL: u16 = 1;
const NOTHING: u16 = 2;
const INDEX: u16 = 3;

/// The identity a statement asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wanted {
    Default,
    Full,
    Nothing,
    /// `USING INDEX name`, as its name is kept.
    Index(String),
}

/// What follows `REPLICA IDENTITY`; `Err` holds the place of the word that is
/// none of it.
pub fn parse(words: &[&str]) -> Result<Wanted, usize> {
    let is = |at: usize, word: &str| words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(word));
    let (wanted, len) = match () {
        () if is(0, "DEFAULT") => (Wanted::Default, 1),
        () if is(0, "FULL") => (Wanted::Full, 1),
        () if is(0, "NOTHING") => (Wanted::Nothing, 1),
        () if is(0, "USING") && is(1, "INDEX") => {
            let name = words.get(2).ok_or(2usize)?;
            (Wanted::Index(crate::core::rql::user_types::fold(name)), 3)
        }
        () if is(0, "USING") => return Err(1),
        () => return Err(0),
    };
    if words.len() > len { Err(len) } else { Ok(wanted) }
}

fn code(modifiers: &[TypeModifier]) -> u16 {
    modifiers.iter().rev().find(|m| m.column == MARKER).filter(|m| !m.is_deleted).map_or(0, |m| m.precision)
}

/// `pg_class.relreplident`.
pub fn letter(modifiers: &[TypeModifier]) -> &'static str {
    match code(modifiers) {
        FULL => "f",
        NOTHING => "n",
        INDEX => "i",
        _ => "d",
    }
}

/// The columns of the index chosen; empty where none is.
pub fn index_columns(modifiers: &[TypeModifier]) -> Vec<&str> {
    if code(modifiers) != INDEX {
        return Vec::new();
    }
    let mut columns: Vec<&str> = Vec::new();
    for (at, m) in modifiers.iter().enumerate() {
        let Some(column) = m.column.strip_prefix(COLUMN_MARKER) else { continue };
        // The last record of a name counts.
        if !m.is_deleted && !modifiers[at + 1..].iter().any(|later| later.column == m.column) {
            columns.push(column);
        }
    }
    columns
}

/// The name the index chosen had then.
pub fn index_name(modifiers: &[TypeModifier]) -> Option<&str> {
    let chosen = modifiers.iter().rev().find(|m| m.column.starts_with(INDEX_MARKER) && !m.is_deleted)?;
    (code(modifiers) == INDEX).then(|| &chosen.column[INDEX_MARKER.len()..])
}

/// The columns the stream names an old row of `schema`'s table by; none where
/// it sends the whole row, as it does of a table that has no key.
pub fn stream_key(schema: &TableSchema) -> Vec<String> {
    use crate::core::rql::unique_key;
    match code(&schema.type_modifiers) {
        // (`NOTHING` too: PostgreSQL refuses to change such a table while it
        // is published, and here a change is told rather than refused.)
        FULL | NOTHING => Vec::new(),
        INDEX => {
            let mut columns: Vec<String> = index_columns(&schema.type_modifiers).into_iter().map(str::to_string).collect();
            let same = |key: &[String]| {
                key.len() == columns.len()
                    && key.iter().all(|k| {
                        let shown = crate::core::rql::collation::companion_of(k).map_or(k.as_str(), |(base, _)| base);
                        columns.iter().any(|c| c.eq_ignore_ascii_case(shown))
                    })
            };
            let alone = |f: &&crate::core::row::schema::SchemaField| f.is_unique && !f.is_deleted && same(std::slice::from_ref(&f.name));
            // The index may be gone since.
            let there = unique_key::primary_key_of(schema).is_some_and(|k| same(&k.columns))
                || schema.fields.iter().any(|f| alone(&f))
                || schema.unique_keys.iter().any(|k| !k.is_deleted && k.is_whole() && same(&k.columns));
            if !there {
                columns.clear();
            }
            columns
        }
        _ => unique_key::primary_key_of(schema).map(|k| k.columns).unwrap_or_default(),
    }
}

/// The records that make `wanted` the identity of `table`, or why an index
/// cannot be one, as PostgreSQL says it.
pub(crate) async fn records(database: &Arc<Database>, table: &str, schema: &TableSchema, wanted: &Wanted, tx: TxId) -> Result<Vec<TypeModifier>, String> {
    let record = |column: String, precision: u16| TypeModifier { column, precision, scale: 0, is_deleted: precision == 0 };
    let mut columns: Vec<String> = Vec::new();
    let to = match wanted {
        Wanted::Default => 0,
        Wanted::Full => FULL,
        Wanted::Nothing => NOTHING,
        Wanted::Index(name) => {
            columns = key_of_index(database, table, name, tx).await?;
            INDEX
        }
    };
    let named = match wanted {
        Wanted::Index(name) => format!("{INDEX_MARKER}{name}"),
        _ => String::new(),
    };
    let mut had_names: Vec<&String> = Vec::new();
    for m in schema.type_modifiers.iter().filter(|m| m.column.starts_with(INDEX_MARKER) && !m.is_deleted && m.column != named) {
        if !had_names.contains(&&m.column) {
            had_names.push(&m.column);
        }
    }
    let had_names: Vec<TypeModifier> = had_names.into_iter().map(|had| record(had.clone(), 0)).collect();
    let mut out: Vec<TypeModifier> = index_columns(&schema.type_modifiers)
        .into_iter()
        .filter(|had| !columns.iter().any(|c| c == had))
        .map(|had| record(format!("{COLUMN_MARKER}{had}"), 0))
        .collect();
    out.extend(columns.into_iter().map(|c| record(format!("{COLUMN_MARKER}{c}"), 1)));
    out.extend(had_names);
    // (A name too long for a record is left to the columns.)
    if !named.is_empty() && named.len() <= 120 {
        out.push(record(named, 1));
    }
    out.push(record(MARKER.to_string(), to));
    Ok(out)
}

async fn key_of_index(database: &Arc<Database>, table: &str, name: &str, tx: TxId) -> Result<Vec<String>, String> {
    use crate::core::sql_scan::shown_spaces;
    let shown = shown_spaces(name);
    let none = || format!("42704: index \"{shown}\" for table \"{}\" does not exist", shown_spaces(table));
    let (columns, indexes, constraints) = crate::core::rql::catalog_model::table_parts(database, table).ok_or_else(none)?;
    let Some(index) = indexes.iter().find(|i| shown_spaces(&i.name) == shown) else {
        // One that is declared and not built is never a unique one.
        let declared = Box::pin(crate::core::rql::declared_indexes::load(database, Some(tx))).await;
        return Err(match declared.iter().any(|d| d.table == table && shown_spaces(&d.name) == shown) {
            true => format!("42809: cannot use non-unique index \"{shown}\" as replica identity"),
            false => none(),
        });
    };
    if !index.unique {
        return Err(format!("42809: cannot use non-unique index \"{shown}\" as replica identity"));
    }
    if constraints.iter().any(|c| c.index == index.oid && c.deferral.deferrable()) {
        return Err(format!("0A000: cannot use non-immediate index \"{shown}\" as replica identity"));
    }
    if index.keys.contains(&0) {
        return Err(format!("0A000: cannot use expression index \"{shown}\" as replica identity"));
    }
    if index.predicate.is_some() {
        return Err(format!("0A000: cannot use partial index \"{shown}\" as replica identity"));
    }
    let mut out = Vec::with_capacity(index.keys.len());
    for key in &index.keys {
        let column = columns.iter().find(|c| c.attnum == *key).ok_or_else(none)?;
        if !column.not_null {
            return Err(format!(
                "42809: index \"{shown}\" cannot be used as replica identity because column \"{}\" is nullable",
                shown_spaces(&column.name)
            ));
        }
        out.push(column.name.clone());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a word that is no part of the clause is passed over.
    #[test]
    fn the_clause_is_read_whole() {
        assert_eq!(parse(&["full"]), Ok(Wanted::Full));
        assert_eq!(parse(&["USING", "INDEX", "\"A b\""]), Ok(Wanted::Index("A b".to_string())));
        assert_eq!(parse(&["using", "index", "T_Key"]), Ok(Wanted::Index("t_key".to_string())));
        assert_eq!(parse(&["NOTHING", "more"]), Err(1));
        assert_eq!(parse(&["USING", "INDEX"]), Err(2));
        assert_eq!(parse(&[]), Err(0));
    }

    /// Breaks when a column of an index that was chosen before stays one.
    #[test]
    fn the_last_record_counts() {
        let m = |column: &str, precision: u16| TypeModifier { column: column.to_string(), precision, scale: 0, is_deleted: precision == 0 };
        let column = |c: &str| format!("{COLUMN_MARKER}{c}");
        let mut had = vec![m(&column("a"), 1), m(MARKER, INDEX)];
        assert_eq!((letter(&had), index_columns(&had)), ("i", vec!["a"]));
        had.extend([m(&column("a"), 0), m(&column("b"), 1), m(MARKER, INDEX)]);
        assert_eq!(index_columns(&had), vec!["b"]);
        had.push(m(MARKER, FULL));
        assert_eq!((letter(&had), index_columns(&had)), ("f", Vec::new()));
        had.push(m(MARKER, 0));
        assert_eq!(letter(&had), "d");
    }
}
