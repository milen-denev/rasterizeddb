//! What a role may do as it is once a statement holds its tables, not as it
//! was before it waited for them.
//!
//! `ALTER TABLE … ENABLE ROW LEVEL SECURITY` and the statements for policies
//! take ACCESS EXCLUSIVE on their table, and a view's DDL takes it on the
//! view's name, as in PostgreSQL. A statement held to either locks what it
//! names first ([`hold_named`]) and reads the catalogue after that. A `GRANT`
//! or `REVOKE` locks nothing: a statement whose later locks it waited for asks
//! again when the catalogue's generation has moved ([`refused_since`]).

use super::*;
use crate::core::mvcc::ssi;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::rql::{lock_set, privileges, views};

type Refusal = (&'static str, String);

/// Whether what `stmt` names is locked before the catalogue is read for it: a
/// role that privileges and policies hold, or a write of a view.
fn is_held(database: &Database, state: &SessionState, stmt: &str) -> bool {
    policy_paths::held_role(state) && privileges::has_any(database)
        || view_writes::may_be(database, stmt)
        || crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(stmt).trim_start(), "MERGE")
            && !lock_set::merge_targets(stmt).iter().all(|name| !database.names_a_view(name))
}

/// Locks the tables and views `stmt` names, and the tables under those views,
/// in the modes it takes them in later. `resolved`: its names are tables' own
/// (a temporary table hides none). `Err` is the lock's error.
pub(super) async fn hold_named(database: &Arc<Database>, state: &SessionState, stmt: &str, resolved: bool) -> Result<(), String> {
    // (A block that failed answers nothing, and waits for nobody.)
    if !is_held(database, state, stmt) || state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(());
    }
    Box::pin(hold(database, state, stmt, resolved)).await
}

async fn hold(database: &Arc<Database>, state: &SessionState, stmt: &str, resolved: bool) -> Result<(), String> {
    let mut wanted: Vec<(String, TableMode)> = lock_set::relation_references(stmt).into_iter().map(|r| (r.name, r.mode)).collect();
    wanted.extend(lock_set::merge_targets(stmt).into_iter().map(|name| (name, TableMode::RowExclusive)));
    if !resolved {
        wanted.retain(|(name, _)| !state.temp_tables.iter().any(|t| t.name == *name));
    }
    let mut seen: Vec<String> = Vec::new();
    // What a view reads is its owner's to lock: only what is named here.
    let left_out = leave_out_of_no_right(database, state, &mut wanted).await?;
    while !wanted.is_empty() {
        wanted.retain(|(name, _)| database.names_a_view(name) || database.has_table(name));
        // The name of a view is locked before its query is read, and a view
        // read for the first time may have been replaced meanwhile.
        lock_all(database, &wanted).await?;
        let under: Vec<(String, TableMode)> =
            wanted.drain(..).filter(|(name, _)| database.names_a_view(name) && !seen.contains(name)).collect();
        if under.is_empty() {
            break;
        }
        let names: Vec<String> = under.iter().map(|(name, _)| name.clone()).collect();
        for view in views::load(database, Some(&names), state.current_tx()).await? {
            let written = under.iter().any(|(name, mode)| *name == view.name && *mode != TableMode::AccessShare);
            // (As it was written: a view named with a capital was none.)
            let query = crate::core::sql_scan::fold_unquoted_identifiers(&view.definition);
            for (at, read) in lock_set::relation_references(&query).into_iter().enumerate() {
                // A view that is written has one relation in its FROM, the
                // first it names.
                let mode = if written && at == 0 { TableMode::RowExclusive } else { read.mode };
                wanted.push((read.name, mode));
            }
        }
        seen.extend(names);
    }
    // A grant that came meanwhile lets the statement run, under the locks.
    match left_out {
        Some((left_out, asked_at)) if privileges::settled_generation(database) != asked_at => lock_all(database, &left_out).await,
        _ => Ok(()),
    }
}

/// Takes out of `wanted` the tables whose locks would be waited for and on
/// which the session's role has no right: the statement is refused, and is not
/// to stand in the queue for them first. Returned with the generation of the
/// catalogue they were asked at.
async fn leave_out_of_no_right(
    database: &Arc<Database>,
    state: &SessionState,
    wanted: &mut Vec<(String, TableMode)>,
) -> Result<Option<(Vec<(String, TableMode)>, u64)>, String> {
    let Some(owner) = crate::core::mvcc::owner::ensure() else { return Ok(None) };
    let waits = |(name, mode): &(String, TableMode)| {
        !name.starts_with("__") && (database.names_a_view(name) || database.has_table(name)) && database.would_wait(name, owner, *mode)
    };
    if !policy_paths::held_role(state) || !wanted.iter().any(waits) {
        return Ok(None);
    }
    let asked_at = privileges::settled_generation(database);
    let rows = privileges::load_settled(database, state.current_tx()).await?;
    let role = state.principal.name.as_str();
    let (left_out, kept) =
        std::mem::take(wanted).into_iter().partition(|entry| waits(entry) && !privileges::has_a_right(&rows, role, &entry.0));
    *wanted = kept;
    Ok(Some((left_out, asked_at)))
}

async fn lock_all(database: &Database, wanted: &[(String, TableMode)]) -> Result<(), String> {
    let locks = database.lock_names(wanted, crate::core::mvcc::owner::ensure());
    match database.transactions.ssi.idle() {
        true => locks.await,
        // What it reads is recorded as it is read, a key where it is one.
        false => ssi::untracked(locks).await,
    }
}

/// Locks `tables`, which the policies a statement is held to read.
pub(super) async fn hold_reads(database: &Database, tables: &std::collections::HashSet<String>) -> Result<(), String> {
    let wanted: Vec<(String, TableMode)> =
        tables.iter().filter(|name| database.has_table(name)).map(|name| (name.clone(), TableMode::AccessShare)).collect();
    Box::pin(lock_all(database, &wanted)).await
}

/// [`still_learned`] for a statement of a role on the native protocol's own
/// path, which names tables only. The locks are its owner scope's.
pub(super) async fn still_native(database: &Database, stmt: &str, seen: u64) -> Result<bool, String> {
    let mut wanted: Vec<(String, TableMode)> = lock_set::relation_references(stmt).into_iter().map(|r| (r.name, r.mode)).collect();
    wanted.retain(|(name, _)| database.has_table(name));
    Box::pin(lock_all(database, &wanted)).await?;
    Ok(privileges::settled_generation(database) == seen)
}

/// Takes ACCESS EXCLUSIVE on `names` for a statement that changes who may do
/// what with them, to the end of its transaction: everyone who reads or
/// writes them waits, and then finds the change. No file of theirs changes,
/// so none is marked for it.
pub(super) async fn change(database: &Arc<Database>, state: &mut SessionState, names: &[String]) -> Result<(), String> {
    let Some(owner) = crate::core::mvcc::owner::ensure() else { return Ok(()) };
    for name in names {
        crate::core::rql::executor::take_named_lock(database, owner, name, TableMode::AccessExclusive, false).await?;
    }
    if state.transaction.is_some() {
        state.kept_ddl_locks = true;
    }
    Ok(())
}

/// [`change`] for the view `name`, where there is one. One that keeps its rows
/// is a table, whose own DDL locks it.
pub(super) async fn lock_view(database: &Arc<Database>, state: &mut SessionState, name: &str) -> Result<(), String> {
    if !database.names_a_view(name) || database.has_table(name) {
        return Ok(());
    }
    change(database, state, std::slice::from_ref(&name.to_string())).await
}

/// [`lock_view`] for a statement that names the view, which is its owner's to
/// change: asked again where that may have changed while it was waited for.
pub(super) async fn change_view(database: &Arc<Database>, state: &mut SessionState, name: &str) -> Result<(), Refusal> {
    let asked_at = privileges::settled_generation(database);
    lock_view(database, state, name).await.map_err(|e| (sqlstate_for(&e), e))?;
    if privileges::settled_generation(database) == asked_at {
        return Ok(());
    }
    match privilege_statements::require_view_owner(database, state, std::slice::from_ref(&name.to_string())).await {
        Some(refusal) => Err(refusal),
        None => Ok(()),
    }
}

/// [`change`] for the table `name` and its partitions, those it has once it
/// is locked.
pub(super) async fn change_table(database: &Arc<Database>, state: &mut SessionState, name: &str) -> Result<(), String> {
    change(database, state, std::slice::from_ref(&name.to_string())).await?;
    if !database.declared_partitions.contains(name) {
        return Ok(());
    }
    let partitions = crate::core::rql::declared_partitions::partition_names(database, name, None).await?;
    change(database, state, &partitions).await
}

/// Locks what `query`, that of a view about to be made, reads, to the end of
/// the transaction: a `DROP` of it waits, and then finds the view.
pub(super) async fn hold_query(database: &Arc<Database>, state: &mut SessionState, query: &str) -> Result<(), String> {
    let wanted: Vec<(String, TableMode)> = lock_set::relation_references(query)
        .into_iter()
        .filter(|r| database.names_a_view(&r.name) || database.has_table(&r.name))
        .map(|r| (r.name, TableMode::AccessShare))
        .collect();
    lock_all(database, &wanted).await?;
    if state.transaction.is_some() {
        state.kept_ddl_locks = true;
    }
    Ok(())
}

/// The refusal of `asked`, a statement whose rights were asked at generation
/// `seen`, when they are others by now.
pub(super) async fn refused_since(database: &Arc<Database>, state: &SessionState, asked: &str, seen: &mut u64) -> Option<Refusal> {
    let now = privileges::settled_generation(database);
    if *seen == now {
        return None;
    }
    *seen = now;
    Box::pin(async move {
        if let Some(refusal) = privilege_statements::check(database, state, asked).await {
            return Some(refusal);
        }
        if let Some(refusal) = privilege_statements::view_owners_refusal(database, state, asked).await {
            return Some(refusal);
        }
        privilege_statements::definer_refusal(database, state, asked).await
    })
    .await
}

/// Whether a learned statement may still run as it was learned: its tables are
/// locked, and nothing about rights has changed since they were asked for it
/// (`SessionState::rights_seen`). One nobody is held to pays nothing.
pub(super) async fn still_learned(database: &Arc<Database>, state: &mut SessionState, stmt: &str) -> Result<bool, String> {
    let Some(seen) = state.rights_seen.take() else { return Ok(true) };
    hold_named(database, state, stmt, false).await?;
    Ok(privileges::settled_generation(database) == seen)
}
