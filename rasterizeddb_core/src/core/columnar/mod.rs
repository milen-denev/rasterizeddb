//! Columnar analytics tables (`.claude/plans/columnar.md`).
//!
//! A columnar table keeps its rows column by column in immutable, compressed
//! row groups. Everything here is our own code: no Arrow, Parquet or encoding
//! crates (the user's rule, 2026-12-15).
//!
//! - [`bits`]: bit-packing and validity bitmaps.
//! - [`types`]: how each storage type is held in a chunk (number, fixed bytes,
//!   variable bytes).
//! - [`chunk`]: one column of one row group, encoded the smallest way.
//! - [`group`]: row groups and the manifest records that find, prune and
//!   version them.
//! - [`store`]: a table's row-group files, and the freeze that fills them.
//!
//! Built under the `columnar` Cargo feature, which is in `default` and costs
//! nothing until a columnar table exists.

pub mod bits;
pub mod chunk;
pub mod exec;
pub mod group;
pub mod marks;
pub mod sql;
pub mod store;
pub mod crdb;
pub mod symbols;
pub mod types;

use crate::core::ledger_hooks::WriteKind;

/// Refuses the writes a columnar table does not take yet. Rows are changed
/// in the table's row files as in any table, and a change to rows a row group
/// holds is noted beside it ([`store::note_changes`]); compaction drops the
/// groups ([`store::unfreeze`]), and a later freeze makes them again. An
/// ALTER either rewrites every row into new files, which start without
/// groups, or changes the schema alone: a group names its columns by write
/// order, so one added reads as NULL in it and one dropped is not asked for.
/// Partitioning a columnar table, and moving versions between file sets, are
/// refused until the groups can follow them.
///
/// A column-only table (`only`) takes new rows and lets rows be changed and
/// deleted (`store::mark_out`, `store::delete_where`); the rest is refused:
/// no row of it is in a place an ALTER that rewrites rows, or a key's check,
/// would find it.
pub fn admit(table: &str, only: bool, write: &WriteKind<'_>) -> Result<(), String> {
    if only {
        let what = match write {
            WriteKind::InsertOnConflict => "INSERT … ON CONFLICT".to_string(),
            // (Not in the words of the ALTER TABLE it is run as.)
            WriteKind::Alter("UNIQUE INDEX") if !takes_alter("UNIQUE INDEX") => return Err(refuse_unique_index(table)),
            WriteKind::Alter(clause) if !takes_alter(clause) => {
                return Err(format!(
                    "0A000: ALTER TABLE … {clause} is not supported on column-only table \"{table}\": it would rewrite rows, or need them \
                     where a row table has them; ALTER TABLE {table} SET ACCESS METHOD heap makes it one"
                ));
            }
            _ => String::new(),
        };
        if !what.is_empty() {
            return Err(format!(
                "0A000: {what} is not supported on column-only table \"{table}\": it has no key an INSERT could meet a row by"
            ));
        }
    }
    let what = match write {
        WriteKind::Insert
        | WriteKind::InsertOnConflict
        | WriteKind::Update
        | WriteKind::Delete
        | WriteKind::Truncate
        | WriteKind::Maintenance
        | WriteKind::Drop
        | WriteKind::Rewind
        | WriteKind::Other(_) => return Ok(()),
        WriteKind::Alter(clause) if !clause.eq_ignore_ascii_case("PARTITION BY") => return Ok(()),
        WriteKind::Alter(clause) => format!("ALTER TABLE … {clause}"),
        WriteKind::RawVersion | WriteKind::Move => "moving row versions".to_string(),
    };
    Err(format!("0A000: {what} is not supported on columnar table \"{table}\" yet"))
}

/// The refusal of a `CREATE UNIQUE INDEX` on column-only `table`.
pub fn refuse_unique_index(table: &str) -> String {
    format!(
        "0A000: a unique index is not supported on column-only table \"{table}\": it has no key to find a row by; ALTER TABLE {table} SET \
         ACCESS METHOD heap makes it a table that has"
    )
}

/// Whether an `ALTER TABLE` clause (`AlterAction::column_only_label`) is one
/// a column-only table takes. Most leave every row group as it is: a column
/// added with no value for the rows there are reads NULL in a group without
/// it, one value for all of them is noted (`store::fills`), a column dropped
/// is not asked for, and what is promised of every row is judged over them
/// first (`store::stored`). One that computes a value for each row writes the
/// groups again (`rql::column_only_rewrite`).
fn takes_alter(clause: &str) -> bool {
    clause.starts_with("RENAME")
        || matches!(
            clause,
            "NO-OP"
                | "ADD COLUMN NULL"
                | "ADD COLUMN"
                | "DROP COLUMN"
                | "SET DEFAULT"
                | "ALTER COLUMN TYPE"
                | "ALTER COLUMN IDENTITY"
                | "ALTER COLUMN SETTING"
                | "DROP CONSTRAINT"
                | "ADD CHECK"
                | "ADD FOREIGN KEY"
                | "VALIDATE CONSTRAINT"
                | "SET NOT NULL"
                | "DROP NOT NULL"
                | "DROP EXPRESSION"
                | "SET ACCESS METHOD"
        )
}

/// Freezes the settled rows of `name` after a load committed, when it is a
/// columnar table. A failure is logged, never the load's: the rows are
/// committed in the row files and the next freeze takes them.
pub async fn freeze_after_load(database: &crate::core::database::Database, name: &str) {
    let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(name) else {
        return;
    };
    if !table.schema.special.is_columnar() {
        return;
    }
    if let Err(e) = store::freeze(&table, false).await {
        log::error!("columnar: freezing {name} failed: {e}");
    }
}
