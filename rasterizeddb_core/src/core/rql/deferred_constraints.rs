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

/// A key noted for COMMIT: the child table it is declared on, its name, and
/// whether a child-side write noted it (else only a parent's delete or
/// update did), which decides how a violation is worded.
#[derive(Clone, Debug)]
pub struct Pending {
    pub table: String,
    pub name: String,
    pub child_side: bool,
}

#[derive(Default)]
struct Block {
    /// `SET CONSTRAINTS ALL …`: deferred or immediate, for every deferrable key.
    all: Option<bool>,
    /// `SET CONSTRAINTS name, … …`, by lower-cased name.
    named: HashMap<String, bool>,
    /// Keys noted for COMMIT, each once.
    pending: Vec<Pending>,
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

/// Whether a check of `fk` made now in `tx` would wait for COMMIT.
pub fn waits(database: &Database, tx: TxId, fk: &ForeignKey) -> bool {
    enabled()
        && fk.deferral.deferrable()
        && BLOCKS.lock().get(&key(database, tx)).is_some_and(|block| is_deferred(block, fk))
}

/// A check of `fk` (declared on `table`, the child) would refuse a write of
/// `tx`. `true` when the key is deferred in an open block: the check is
/// skipped, and the key is validated at COMMIT. `false` otherwise: the caller
/// refuses the write, as it always did.
pub fn defer(database: &Database, tx: TxId, table: &str, fk: &ForeignKey) -> bool {
    note(database, tx, table, fk, true)
}

/// [`defer`] for a parent's `NO ACTION` delete or update: a violation it
/// leaves is worded as PostgreSQL words a parent's ("update or delete on
/// table … is still referenced").
pub fn defer_parent(database: &Database, tx: TxId, child_table: &str, fk: &ForeignKey) -> bool {
    note(database, tx, child_table, fk, false)
}

fn note(database: &Database, tx: TxId, table: &str, fk: &ForeignKey, child_side: bool) -> bool {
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
    match block
        .pending
        .iter_mut()
        .find(|p| p.table.eq_ignore_ascii_case(table) && p.name.eq_ignore_ascii_case(&fk.name))
    {
        Some(p) => p.child_side |= child_side,
        None => block.pending.push(Pending { table: table.to_string(), name: fk.name.clone(), child_side }),
    }
    true
}

/// `SET CONSTRAINTS {ALL | names} {DEFERRED | IMMEDIATE}`. `None` when `tx`
/// is in no block (PostgreSQL warns and does nothing). Otherwise the noted
/// keys that became immediate, which the caller validates now
/// ([`validate_all`]): PostgreSQL checks them as the statement runs.
pub fn set_constraints(database: &Database, tx: TxId, names: Option<&[String]>, deferred: bool) -> Option<Vec<Pending>> {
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
    let (now, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut block.pending).into_iter().partition(|p| {
        names.is_none_or(|names| names.iter().any(|n| n.eq_ignore_ascii_case(&p.name)))
    });
    block.pending = keep;
    Some(now)
}

/// The keys noted for COMMIT, taken.
pub fn take_pending(database: &Database, tx: TxId) -> Vec<Pending> {
    BLOCKS.lock().get_mut(&key(database, tx)).map(|b| std::mem::take(&mut b.pending)).unwrap_or_default()
}

/// Validates each noted key; the first violation, worded as PostgreSQL words
/// a deferred one, is the error.
pub async fn validate_all(database: &Arc<Database>, tx: TxId, keys: &[Pending]) -> Result<(), String> {
    for p in keys {
        validate(database, tx, &p.table, &p.name, p.child_side).await?;
    }
    Ok(())
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether every row of `table` that references through key `name` finds its
/// parent, as `tx` sees them. A key or table dropped since it was noted has
/// nothing left to hold.
pub async fn validate(database: &Arc<Database>, tx: TxId, table: &str, name: &str, child_side: bool) -> Result<(), String> {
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
    let fk = crate::core::rql::declared_partitions::onto_the_parent(database, table, &fk, tx).await?.unwrap_or(fk);
    // The tables that hold the parent's rows: a declared parent's partitions.
    let holders: Vec<String> = match crate::core::rql::declared_partitions::partitions_now(database, &fk.parent_table, tx).await? {
        Some(partitions) => partitions,
        None => vec![fk.parent_table.clone()],
    };
    // Worded as PostgreSQL words the check that fails at COMMIT, the key's
    // values (`shown`, text) in the detail part pgwire sends as DETAIL.
    let violation = |shown: Option<String>| {
        // The key by the columns of the table the message is about.
        let columns = if child_side { fk.column_list() } else { fk.parent_column_list() };
        let key = shown.map(|v| format!("({columns})=({v})"));
        if child_side {
            match key {
                Some(k) => format!(
                    "insert or update on table \"{}\" violates foreign key constraint \"{}\": key {} is not present in table \"{}\"",
                    table, fk.name, k, fk.parent_table
                ),
                None => format!(
                    "insert or update on table \"{}\" violates foreign key constraint \"{}\": a key in ({}) is not present in table \"{}\"",
                    table, fk.name, fk.column_list(), fk.parent_table
                ),
            }
        } else {
            match key {
                Some(k) => format!(
                    "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\": key {} is still referenced from table \"{}\"",
                    fk.parent_table, fk.name, table, k, table
                ),
                None => format!(
                    "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
                    fk.parent_table, fk.name, table
                ),
            }
        }
    };
    let count = |sql: String| async move {
        crate::core::rql::executor::run_statement_affected(&sql, database, tx).await
    };
    let child = ident(table);
    let parent = match holders.as_slice() {
        [one] => ident(one),
        [] => ident(&fk.parent_table),
        several => {
            let columns = fk.parent_columns.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
            let each: Vec<String> = several.iter().map(|h| format!("SELECT {columns} FROM {}", ident(h))).collect();
            format!("({})", each.join(" UNION ALL "))
        }
    };
    let all_set = fk.columns.iter().map(|c| format!("c.{} IS NOT NULL", ident(c))).collect::<Vec<_>>().join(" AND ");

    if let Some((column, parent_column)) = fk.single() {
        // The parents found, key-share locked to COMMIT as an immediate check
        // locks them, against the distinct keys the children hold.
        let (c, p) = (ident(column), ident(parent_column));
        let mut locked = Ok(0);
        for holder in &holders {
            let held = ident(holder);
            let found = count(format!(
                "SELECT {p} FROM {held} WHERE {p} IN (SELECT {c} FROM {child} WHERE {c} IS NOT NULL) FOR KEY SHARE"
            ))
            .await;
            locked = locked.and_then(|before| found.map(|found| before + found));
        }
        let wanted = count(format!("SELECT DISTINCT {c} FROM {child} WHERE {c} IS NOT NULL")).await;
        match (locked, wanted) {
            (Ok(locked), Ok(wanted)) if locked >= wanted => return Ok(()),
            // Short: the query below names the key.
            (Ok(_), Ok(_)) => {}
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
    // The first such key, as text (`a, b` for a composite one), for the
    // message's detail.
    let shown = fk
        .columns
        .iter()
        .map(|c| format!("(c.{})::text", ident(c)))
        .collect::<Vec<_>>()
        .join(" || ', ' || ");
    let orphan = crate::core::rql::executor::first_text(
        &format!("SELECT {shown} FROM {child} c LEFT JOIN {parent} p ON {on} WHERE {all_set} AND p.{first_parent} IS NULL LIMIT 1"),
        database,
        tx,
    )
    .await
    .map_err(|e| format!("foreign key \"{}\" could not be checked: {}", fk.name, e))?;
    if orphan.is_some() {
        return Err(violation(orphan));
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

/// `names`, and what the partitions of a partitioned table call its keys of
/// those names: each partition's is a key of its own here.
pub async fn with_partitions(database: &Arc<Database>, names: &[String]) -> Result<Vec<String>, String> {
    use crate::core::rql::declared_partitions as dp;
    let mut out = names.to_vec();
    if !database.has_table(dp::PART_TABLE) {
        return Ok(out);
    }
    dp::know_partitions(database).await?;
    let mut keys: Vec<(String, ForeignKey)> = Vec::new();
    database.each_schema(|table, schema| {
        keys.extend(schema.foreign_keys.iter().filter(|f| !f.is_deleted && f.deferral.deferrable()).map(|f| (table.to_string(), f.clone())));
    });
    // Those of the names, whose tables' partitions are looked for; a
    // partition may have partitions.
    let named = |f: &ForeignKey| names.iter().any(|n| n.eq_ignore_ascii_case(&f.name));
    let mut found: Vec<usize> = (0..keys.len()).filter(|i| named(&keys[*i].1)).collect();
    let mut at = 0;
    while at < found.len() {
        let (parent, key) = &keys[found[at]];
        at += 1;
        if !database.declared_partitions.contains(parent) {
            continue;
        }
        for (i, (table, fk)) in keys.iter().enumerate() {
            let same = dp::same_columns(fk, key)
                && (fk.parent_table.eq_ignore_ascii_case(&key.parent_table) || fk.parent_table.eq_ignore_ascii_case(table));
            if same && !found.contains(&i) && dp::noted_parent(database, table).is_some_and(|of| of.eq_ignore_ascii_case(parent)) {
                out.push(fk.name.clone());
                found.push(i);
            }
        }
    }
    Ok(out)
}

/// The names a `SET CONSTRAINTS name, …` lists, checked as PostgreSQL checks
/// them before acting: a foreign key that is not `DEFERRABLE`, or another
/// constraint (a key or index of the name; only foreign keys defer here), is
/// 42809 "constraint … is not deferrable"; a name nothing holds is 42704.
pub fn check_named(database: &Database, names: &[String]) -> Result<(), (&'static str, String)> {
    for name in names {
        let mut deferrable = false;
        let mut other = false;
        database.each_schema(|table, schema| {
            if table.starts_with(crate::core::database::block_ddl::ASIDE_PREFIX) {
                return;
            }
            for fk in schema.foreign_keys.iter().filter(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)) {
                if fk.deferral.deferrable() {
                    deferrable = true;
                } else {
                    other = true;
                }
            }
            let pkey = format!("{}_pkey", schema.name);
            if pkey.eq_ignore_ascii_case(name)
                || schema.secondary_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(name))
            {
                other = true;
            }
        });
        if deferrable {
            continue;
        }
        if other {
            return Err(("42809", format!("constraint \"{name}\" is not deferrable")));
        }
        return Err(("42704", format!("constraint \"{name}\" does not exist")));
    }
    Ok(())
}
