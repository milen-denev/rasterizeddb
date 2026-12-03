//! Foreign keys checked at COMMIT: `DEFERRABLE INITIALLY DEFERRED`, and a
//! `DEFERRABLE` key a transaction moved with `SET CONSTRAINTS … DEFERRED`.
//!
//! PostgreSQL lets such a transaction write a child before its parent, or
//! delete a parent and put it back, as long as every reference holds when it
//! commits. The clause used to be accepted and ignored: the key was checked
//! at once, so an ORM inserting a cycle of rows, or a bulk loader writing
//! children first, failed here and worked on PostgreSQL.
//!
//! # How
//!
//! Only inside a transaction block (`BEGIN … COMMIT`, or the implicit block of
//! one batch), which the front end opens with [`begin_block`] and closes with
//! [`end_block`]. There, a check of a deferred key that would refuse a write
//! is skipped instead ([`defer`]), and the key is noted. At COMMIT, and at
//! `SET CONSTRAINTS … IMMEDIATE`, each noted key is validated against what
//! the transaction sees then ([`validate`]): one query over the child table
//! for references with no parent. That checks the final state, so a row the
//! transaction removed again, or a savepoint it rolled back, cannot fail it,
//! and a parent deleted under `NO ACTION` and inserted again passes, as in
//! PostgreSQL. `RESTRICT` is never deferred (PostgreSQL's rule).
//!
//! The cost is one scan of the child table per noted key at COMMIT, paid
//! only by a transaction that wrote under a deferred key. The
//! `foreign_keys.deferral` switch ([`set_enabled`]) turns it off: every key
//! is then checked at once, as before.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use rclite::Arc;
use std::sync::LazyLock;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::foreign_key::ForeignKey;

static ENABLED: AtomicBool = AtomicBool::new(true);

/// Whether deferred keys wait for COMMIT (default on).
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

#[derive(Default)]
struct Block {
    /// `SET CONSTRAINTS ALL …`: deferred or immediate, for every deferrable key.
    all: Option<bool>,
    /// `SET CONSTRAINTS name, … …`, by lower-cased name.
    named: HashMap<String, bool>,
    /// `(child table, key name)` noted for COMMIT, each once.
    pending: Vec<(String, String)>,
}

/// Open blocks, by (database, top-level transaction).
static BLOCKS: LazyLock<parking_lot::Mutex<HashMap<(u64, TxId), Block>>> = LazyLock::new(Default::default);

fn key(database: &Database, tx: TxId) -> (u64, TxId) {
    (database.id, database.transactions.top_level(tx))
}

/// A transaction block started: deferred keys may wait for its COMMIT.
pub fn begin_block(database: &Database, tx: TxId) {
    BLOCKS.lock().entry(key(database, tx)).or_default();
}

/// The block ended, committed or not: what it noted is forgotten.
pub fn end_block(database: &Database, tx: TxId) {
    BLOCKS.lock().remove(&key(database, tx));
}

/// `tx` ended (`Database::abort_transaction`): its block, when `tx` is the
/// block's own transaction, is forgotten. A savepoint's id names no block,
/// so rolling back to one keeps what its block noted; validating the final
/// rows at COMMIT makes a key noted inside it harmless.
pub fn forget(database_id: u64, tx: TxId) {
    let mut blocks = BLOCKS.lock();
    if !blocks.is_empty() {
        blocks.remove(&(database_id, tx));
    }
}

/// Whether `fk` waits for COMMIT in `tx` now.
fn is_deferred(block: &Block, fk: &ForeignKey) -> bool {
    if !fk.deferral.deferrable() {
        return false;
    }
    if let Some(mode) = block.named.get(&fk.name.to_ascii_lowercase()) {
        return *mode;
    }
    block.all.unwrap_or(fk.deferral.initially_deferred())
}

/// A check of `fk` (declared on `table`, the child) would refuse a write of
/// `tx`. `true` when the key is deferred in an open block: the check is
/// skipped, and the key is validated at COMMIT. `false` otherwise: the caller
/// refuses the write, as it always did.
pub fn defer(database: &Database, tx: TxId, table: &str, fk: &ForeignKey) -> bool {
    if !enabled() || !fk.deferral.deferrable() {
        return false;
    }
    let mut blocks = BLOCKS.lock();
    let Some(block) = blocks.get_mut(&key(database, tx)) else {
        return false;
    };
    if !is_deferred(block, fk) {
        return false;
    }
    if !block.pending.iter().any(|(t, n)| t.eq_ignore_ascii_case(table) && n.eq_ignore_ascii_case(&fk.name)) {
        block.pending.push((table.to_string(), fk.name.clone()));
    }
    true
}

/// `SET CONSTRAINTS {ALL | names} {DEFERRED | IMMEDIATE}`. `None` when `tx`
/// is in no block (PostgreSQL warns and does nothing). Otherwise the noted
/// keys that became immediate, which the caller validates now
/// ([`validate_all`]): PostgreSQL checks them as the statement runs.
pub fn set_constraints(database: &Database, tx: TxId, names: Option<&[String]>, deferred: bool) -> Option<Vec<(String, String)>> {
    let mut blocks = BLOCKS.lock();
    let block = blocks.get_mut(&key(database, tx))?;
    match names {
        None => {
            block.all = Some(deferred);
            block.named.clear();
        }
        Some(names) => {
            for name in names {
                block.named.insert(name.to_ascii_lowercase(), deferred);
            }
        }
    }
    if deferred {
        return Some(Vec::new());
    }
    let (now, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut block.pending).into_iter().partition(|(_, name)| {
        names.is_none_or(|names| names.iter().any(|n| n.eq_ignore_ascii_case(name)))
    });
    block.pending = keep;
    Some(now)
}

/// The keys noted for COMMIT, taken.
pub fn take_pending(database: &Database, tx: TxId) -> Vec<(String, String)> {
    BLOCKS.lock().get_mut(&key(database, tx)).map(|b| std::mem::take(&mut b.pending)).unwrap_or_default()
}

/// Validates each noted key; the first violation, worded as PostgreSQL words
/// a deferred one, is the error.
pub async fn validate_all(database: &Arc<Database>, tx: TxId, keys: &[(String, String)]) -> Result<(), String> {
    for (table, name) in keys {
        validate(database, tx, table, name).await?;
    }
    Ok(())
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether every row of `table` that references through key `name` finds its
/// parent, as `tx` sees them. A key or table dropped since it was noted has
/// nothing left to hold.
pub async fn validate(database: &Arc<Database>, tx: TxId, table: &str, name: &str) -> Result<(), String> {
    let Some(view) = database.schema_view(table) else {
        return Ok(());
    };
    let Some(fk) = view
        .schema()
        .foreign_keys
        .iter()
        .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
        .cloned()
    else {
        return Ok(());
    };
    drop(view);
    let violation = || {
        format!(
            "insert or update on table \"{}\" violates foreign key constraint \"{}\": a key in ({}) is not present in table \"{}\"",
            table,
            fk.name,
            fk.column_list(),
            fk.parent_table
        )
    };
    let count = |sql: String| async move {
        crate::core::rql::executor::run_statement_affected(&sql, database, tx).await
    };
    let child = ident(table);
    let parent = ident(&fk.parent_table);
    let all_set = fk.columns.iter().map(|c| format!("c.{} IS NOT NULL", ident(c))).collect::<Vec<_>>().join(" AND ");

    if let Some((column, parent_column)) = fk.single() {
        // The parents found, key-share locked to COMMIT as an immediate check
        // locks them, against the distinct keys the children hold.
        let (c, p) = (ident(column), ident(parent_column));
        let locked = count(format!(
            "SELECT {p} FROM {parent} WHERE {p} IN (SELECT {c} FROM {child} WHERE {c} IS NOT NULL) FOR KEY SHARE"
        ))
        .await;
        let wanted = count(format!("SELECT DISTINCT {c} FROM {child} WHERE {c} IS NOT NULL")).await;
        match (locked, wanted) {
            (Ok(locked), Ok(wanted)) if locked >= wanted => return Ok(()),
            (Ok(_), Ok(_)) => return Err(violation()),
            (Err(e), _) | (_, Err(e)) => {
                log::warn!("deferred foreign key \"{}\" checked without locking its parents: {}", fk.name, e);
            }
        }
    }

    // Children whose whole key is set and finds no parent.
    let on = fk
        .columns
        .iter()
        .zip(&fk.parent_columns)
        .map(|(c, p)| format!("p.{} = c.{}", ident(p), ident(c)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let first_parent = ident(fk.parent_columns.first().map(String::as_str).unwrap_or(""));
    let orphans = count(format!(
        "SELECT 1 FROM {child} c LEFT JOIN {parent} p ON {on} WHERE {all_set} AND p.{first_parent} IS NULL LIMIT 1"
    ))
    .await
    .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
    if orphans > 0 {
        return Err(violation());
    }
    // MATCH FULL: a key partly NULL holds nowhere.
    if fk.match_full && fk.is_composite() {
        let some_null = fk.columns.iter().map(|c| format!("c.{} IS NULL", ident(c))).collect::<Vec<_>>().join(" OR ");
        let some_set = fk.columns.iter().map(|c| format!("c.{} IS NOT NULL", ident(c))).collect::<Vec<_>>().join(" OR ");
        let mixed = count(format!("SELECT 1 FROM {child} c WHERE ({some_null}) AND ({some_set}) LIMIT 1"))
            .await
            .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
        if mixed > 0 {
            return Err(format!(
                "insert or update on table \"{}\" violates foreign key constraint \"{}\": MATCH FULL does not allow \
                 mixing of null and nonnull key values",
                table, fk.name
            ));
        }
    }
    Ok(())
}
