//! The plain tables of the catalogue that are not open, and what each holds.
//!
//! Below the database's forgotten horizon every transaction id reads as
//! committed (`ForgetRegistry`). A table that is not open cannot be swept, so
//! its files may carry an aborted transaction's stamps: forgotten past, the
//! rows of a rolled-back `DELETE` are gone and those of a rolled-back
//! `INSERT` are there once the table opens again. So each has a place in the
//! registry, at the horizon already forgotten when it was left, as a
//! partitioned table that cannot be opened has (`BrokenPin`). The status log
//! grows meanwhile (2 bits a transaction), so the table is named in the log
//! now and every ten minutes, and in `SHOW DATABASE STATS`
//! (`forgetting_held_by`).
//!
//! It ends at the start that opens the table, or that finds no rows of it in
//! the database's own directory ([`may_hold_rows`]). There is no statement for
//! it: `DROP TABLE` knows only the tables that are open.
//!
//! Nothing on disk: the next start leaves the table unopened again, or opens
//! it, and either way it registers before anything is forgotten.

use std::collections::HashMap;
use std::sync::Arc as StdArc;

use super::Database;
use crate::core::mvcc::TransactionManager;
use crate::core::mvcc::transaction::ForgetHandle;
use crate::core::partition::maintenance::Scheduler;

/// Whether the files of table `name` in `dir` may hold a row, and with it a
/// stamp to keep the outcome of. Not when the row and pointer files are empty
/// or gone in the database's own directory, `location`: that one is here, or
/// nothing would be open. In any other place the disk may be away and an open
/// have made the files anew.
pub(super) fn may_hold_rows(location: &str, dir: Option<&std::path::Path>, name: &str) -> bool {
    let Some(dir) = dir.filter(|dir| crate::core::partition::files::same_dir(location, &dir.to_string_lossy())) else {
        return true;
    };
    // Each with what is still staged for it.
    [".db", ".db.tmp", "_pointers.db", "_pointers.db.tmp"].iter().any(|suffix| {
        match std::fs::metadata(dir.join(format!("{name}{suffix}"))) {
            Ok(file) => file.len() != 0,
            Err(e) => e.kind() != std::io::ErrorKind::NotFound,
        }
    })
}

struct Hold {
    /// Dropping it lets forgetting go on.
    _handle: ForgetHandle,
    /// Lives as long as the scheduler is to name the table.
    _token: StdArc<()>,
}

/// By name.
#[derive(Default)]
pub(super) struct Unopened(HashMap<String, Hold>);

impl Unopened {
    /// `name` is not open and may be again. Said with what it holds back; why
    /// it is not open, the caller has said.
    pub(super) fn hold(&mut self, name: &str, transactions: &TransactionManager, scheduler: &StdArc<Scheduler>) {
        if self.0.contains_key(name) {
            return;
        }
        let token = StdArc::new(());
        let handle = transactions.register_table();
        log::warn!(
            "table \"{name}\" is not open: forgetting the outcomes of old transactions waits for it (at id {}), and \
             the transaction status log grows until a start opens it, or finds no rows of it \
             (docs/introspection.md, forgetting_held_by)",
            handle.horizon()
        );
        scheduler.register_broken(name, StdArc::downgrade(&token));
        self.0.insert(name.to_string(), Hold { _handle: handle, _token: token });
    }
}

impl Database {
    /// `name`, whose files may be opened again by a later start, is not open
    /// from here on. Under a `forget_pause` from before its last instance's
    /// own place in the registry could go.
    pub(super) fn left_unopened(&self, name: &str) {
        self.unopened.lock().hold(name, &self.transactions, &self.partition_maintenance);
    }

    /// Lets go of what `name` held, if it opened or was dropped: once the
    /// catalogue has no row of the name but the open table's.
    ///
    /// A `CREATE TABLE` of a name whose table's disk is away (an application's
    /// `IF NOT EXISTS`) adds a row beside the other's. The files that come
    /// back with the disk are the unopened table's, so that lets nothing go.
    pub(super) async fn settle_unopened(&self, name: &str) {
        if !self.unopened.lock().0.contains_key(name) {
            return;
        }
        // Boxed: rare, and on the way of every DROP's future.
        let rows =
            Box::pin(super::catalogue_rows(&self.db_io_pointers, &self.db_io_rows, &self.db_io_schema, name)).await;
        if rows.len() <= usize::from(self.has_table(name)) && self.unopened.lock().0.remove(name).is_some() {
            log::info!("forgetting the outcomes of old transactions no longer waits for table \"{name}\"");
        }
    }
}
