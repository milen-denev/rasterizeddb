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
pub mod sql;
pub mod store;
pub mod types;

use crate::core::ledger_hooks::WriteKind;

/// Refuses the writes a columnar table does not take yet (A1): only new rows
/// (`INSERT`, `COPY`), `DROP` and `RENAME` reach it. A change to a frozen row
/// needs the delete records of A2, and a write that moves rows (compaction,
/// vacuum's slot reuse, a partition move) would leave the row groups naming
/// slots that hold other rows.
pub fn admit(table: &str, write: &WriteKind<'_>) -> Result<(), String> {
    let what = match write {
        WriteKind::Insert | WriteKind::Drop | WriteKind::Rewind | WriteKind::Other(_) => return Ok(()),
        WriteKind::Alter(clause) if clause.eq_ignore_ascii_case("RENAME") => return Ok(()),
        WriteKind::Alter(clause) => format!("ALTER TABLE … {clause}"),
        WriteKind::InsertOnConflict => "INSERT … ON CONFLICT".to_string(),
        WriteKind::RawVersion | WriteKind::Move => "moving row versions".to_string(),
        WriteKind::Update => "UPDATE".to_string(),
        WriteKind::Delete => "DELETE".to_string(),
        WriteKind::Truncate => "TRUNCATE".to_string(),
        WriteKind::Maintenance => "VACUUM or compaction".to_string(),
    };
    Err(format!("0A000: {what} is not supported on columnar table \"{table}\" yet"))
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
    if let Err(e) = store::freeze(&table, 1).await {
        log::error!("columnar: freezing {name} failed: {e}");
    }
}
