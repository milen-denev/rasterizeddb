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
//! Nothing on disk: the next start leaves the table unopened again, or opens
//! it, and either way it registers before anything is forgotten.
//!
//! One that is lost for good goes with `DROP TABLE <name> FORCE`
//! (`Database::drop_unopened`), without which the hold had no end. The word
//! is asked for because what is dropped cannot be looked at: the disk may
//! only be away, and the table may be one a ledger's policy keeps. One with no
//! rows on disk holds nothing back ([`may_hold_rows`]).

use std::collections::HashMap;
use std::io;
use std::sync::Arc as StdArc;

use log::{error, info, warn};
use rclite::Arc;

use super::{Database, SchemaChanged};
use crate::core::row::schema::TableSchema;
use crate::core::storage_providers::backend::DbStorageProvider;
use crate::core::mvcc::TransactionManager;
use crate::core::mvcc::transaction::ForgetHandle;
use crate::core::partition::maintenance::Scheduler;

struct Hold {
    /// Dropping it lets forgetting go on. `None` of a table that has no rows.
    _handle: Option<ForgetHandle>,
    /// Lives as long as the scheduler is to name the table.
    _token: Option<StdArc<()>>,
}

/// What a table that is not open turned out to hold, as far as its files can
/// be read.
struct Remains {
    /// `None` when they are not reachable: a storage location that waits to
    /// be confirmed (they may be another database's), a store that is gone.
    seed: Option<Arc<DbStorageProvider>>,
    /// The shadow tables of its JSON columns.
    shadows: Vec<String>,
}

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
            Err(e) => e.kind() != io::ErrorKind::NotFound,
        }
    })
}

/// By name.
#[derive(Default)]
pub(super) struct Unopened(HashMap<String, Hold>);

impl Unopened {
    /// `name` is not open and may be again. Said with what it holds back; why
    /// it is not open, the caller has said.
    pub(super) fn hold(&mut self, name: &str, transactions: &TransactionManager, scheduler: &StdArc<Scheduler>) {
        if self.0.get(name).is_some_and(|hold| hold._handle.is_some()) {
            return;
        }
        let token = StdArc::new(());
        let handle = transactions.register_table();
        if super::block_ddl::is_kept_aside(name) {
            warn!(
                "the files \"{name}\" are to be put back at the next start: forgetting the outcomes of old transactions \
                 waits for that (at id {}), and the transaction status log grows until then",
                handle.horizon()
            );
        } else {
            warn!(
                "table \"{name}\" is not open: forgetting the outcomes of old transactions waits for it (at id {}), and \
                 the transaction status log grows until it opens or is dropped (DROP TABLE ... FORCE)",
                handle.horizon()
            );
        }
        scheduler.register_broken(name, StdArc::downgrade(&token));
        self.0.insert(name.to_string(), Hold { _handle: Some(handle), _token: Some(token) });
    }

    /// `name` is not open and has no rows on disk ([`may_hold_rows`]): it is
    /// known, for its `DROP TABLE ... FORCE`, and holds nothing back.
    pub(super) fn without_rows(&mut self, name: &str) {
        self.0.entry(name.to_string()).or_insert(Hold { _handle: None, _token: None });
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
            info!("forgetting the outcomes of old transactions no longer waits for table \"{name}\"");
        }
    }
    /// The name the table `name` means is held under, when it is one that is
    /// not open.
    fn unopened_key(&self, name: &str) -> Option<String> {
        // Dropped, the next start would put nothing back over the table.
        if super::block_ddl::is_kept_aside(name) {
            return None;
        }
        {
            let unopened = self.unopened.lock();
            if unopened.0.is_empty() {
                return None;
            }
            if unopened.0.contains_key(name) {
                return Some(name.to_string());
            }
        }
        self.other_spelling(name).filter(|other| self.unopened.lock().0.contains_key(other))
    }

    /// Whether `name` is a table of the catalogue that is not open. Another
    /// of the name may be open beside it (see `settle_unopened`).
    pub(crate) fn is_unopened(&self, name: &str) -> bool {
        self.unopened_key(name).is_some()
    }

    /// Why a `DROP TABLE` is not carried out on `name`, which is not open:
    /// it does not say `FORCE`. `None` when there is an open table of the
    /// name, or none at all.
    pub(crate) fn unopened_needs_force(&self, name: &str) -> Option<String> {
        if self.has_table(name) || self.is_partitioned(name) || !self.is_unopened(name) {
            return None;
        }
        Some(format!(
            "table \"{name}\" is not open (the server's log says why), so what it holds cannot be looked at (HINT: make \
             its files available and restart the server, or give the table up with DROP TABLE {} FORCE)",
            crate::core::rql::ctas::quote_ident(name)
        ))
    }

    /// Why the statement `stmt` is refused, when it is a `DROP TABLE` of a
    /// table that is not open: asked before anything kept under the table's
    /// name (its grants, its policies) goes. `in_block`: a block puts a drop
    /// off to its commit, and has no way to for this one.
    pub(crate) fn unopened_drop_refusal(&self, stmt: &str, in_block: bool) -> Option<String> {
        let stmt = crate::core::sql_scan::after_leading_comments(stmt);
        if !crate::core::sql_scan::starts_with_keyword(stmt, "DROP") || self.unopened.lock().0.is_empty() {
            return None;
        }
        let Some(crate::core::rql::views::TableDdl::Drop { names, .. }) = crate::core::rql::views::table_ddl(stmt) else {
            return None;
        };
        let forced = crate::core::rql::lexer_alter::drop_is_forced(stmt);
        names.iter().find_map(|name| {
            let refusal = self.unopened_needs_force(name)?;
            match (forced, in_block) {
                (false, _) => Some(refusal),
                (true, true) => {
                    Some(format!("DROP TABLE ... FORCE of \"{name}\", which is not open, cannot run in a transaction block"))
                }
                (true, false) => None,
            }
        })
    }

    /// Drops the table `name` that is not open, and with it what it held:
    /// every catalogue row of the name, then the files that can be reached,
    /// in `drop_table`'s order. False when there is no such table, or one of
    /// the name is open (that one is `drop_table`'s, first).
    ///
    /// Files that cannot be reached stay where they are, and belong to no
    /// table: `CREATE TABLE` refuses to take them over.
    ///
    /// `admit`: a table that turns out to be a ledger table or a vault is not
    /// dropped. This process could not guard it, so it cannot tell whether
    /// its policy lets it go either.
    ///
    /// Under ACCESS EXCLUSIVE on the name, as every drop.
    pub(crate) async fn drop_unopened(&self, name: &str, admit: bool) -> io::Result<bool> {
        let Some(key) = self.unopened_key(name) else {
            return Ok(false);
        };
        let name = key.as_str();
        if self.has_table(name) || self.is_partitioned(name) {
            return Ok(false);
        }
        debug_assert!(self.exclusive_held(name), "DROP of \"{name}\", not open, without ACCESS EXCLUSIVE on it (§7)");
        // As `drop_table`: the next open settles the rename by the names.
        if self.held_names.lock().iter().any(|held| held == name) {
            return Err(io::Error::other(format!(
                "\"{name}\" is part of a rename whose old files could not be released yet; restart before dropping it"
            )));
        }
        let _changed = SchemaChanged::unless_internal(&self.schema_generation, name);
        let Remains { seed, shadows } = self.remains_of(name, admit).await?;

        let rows = super::catalogue_rows(&self.db_io_pointers, &self.db_io_rows, &self.db_io_schema, name).await;
        if rows.iter().any(|clusters| *clusters != 0) {
            return Err(io::Error::other(format!(
                "\"{name}\" is also the name of a partitioned table that is not open; restart before dropping it"
            )));
        }
        let logs = match &seed {
            Some(seed) => super::logs_holding(seed, &self.storage, self.location.as_deref()),
            None => Vec::new(),
        };
        let snapshot_gate = super::deletion_permit(&logs).await;
        drop(logs);

        let mut gone = 0;
        loop {
            match self.forget_in_catalogue(name).await {
                Ok(true) => gone += 1,
                Ok(false) => break,
                Err(e) => {
                    error!("Could not remove {name} from the catalogue: {e}");
                    self.put_rows_back(name, gone).await;
                    return Err(e);
                }
            }
        }
        let mut unconfirmed = None;
        if let Some(seed) = &seed {
            if let Err(failure) = self.forget_dropped_files(seed, name) {
                if !failure.maybe_logged {
                    error!("Could not void the log's records for {name}, so it was not dropped: {}", failure.error);
                    self.put_rows_back(name, gone).await;
                    return Err(failure.error);
                }
                // Its records may be void, so it cannot come back
                // (`drop_table_to_depth`).
                error!("Dropped {name} but could not make the void of its log records durable: {}", failure.error);
                if self.own_log_poisoned() {
                    unconfirmed = Some(failure.error);
                }
            }
            super::sweep_files_durably(seed, &self.storage, self.location.as_deref(), name).await;
        } else {
            warn!("Table {name} is dropped, and its files were not looked for: they are not this server's to reach");
        }
        drop(snapshot_gate);
        // After the files, as in `drop_table_to_depth`.
        super::pool_forget(&self.storage, name);
        self.forget_seed(name);
        self.settle_unopened(name).await;

        for shadow in shadows {
            let dropped = match self.has_table(&shadow) {
                true => Box::pin(self.drop_table_to_depth(&shadow, 1, false)).await,
                false => Box::pin(self.drop_unopened(&shadow, false)).await,
            };
            if let Err(e) = dropped {
                error!("Dropped {name} but could not drop its JSON shadow table {shadow}: {e}");
            }
        }
        if let Some(e) = unconfirmed {
            return Err(e);
        }
        info!("Dropped table {name}, which was not open");
        Ok(true)
    }

    /// What can be read of the unopened table `name`; an error when it may
    /// not be dropped.
    async fn remains_of(&self, name: &str, admit: bool) -> io::Result<Remains> {
        let mut remains = Remains { seed: None, shadows: Vec::new() };
        #[cfg(feature = "storage_pools")]
        if self.storage.is_waiting(name) {
            return Ok(remains);
        }
        if !super::backend_is_openable(&self.storage, &self.kv, name) {
            return Ok(remains);
        }
        let Ok(seed) =
            super::seed_or_unavailable(&self.db_io_pointers, &self.storage, &self.kv, &self.seeds, name).await
        else {
            return Ok(remains);
        };
        use crate::core::storage_providers::traits::StorageIO;
        let schema_io = Arc::new(seed.create_new(format!("{name}_schema.db")).await);
        // Its policy's records say what it is when its schema cannot.
        let mut guarded = !crate::core::ledger_hooks::policy_sidecar::load(&schema_io).await?.is_empty();
        if let Ok(schema) = TableSchema::load(schema_io).await {
            guarded |= schema.special.is_special();
            remains.shadows =
                schema.json_columns.iter().filter(|c| !c.is_deleted).map(|c| c.shadow_table.clone()).collect();
        }
        if admit && guarded {
            return Err(io::Error::other(format!(
                "55000: \"{name}\" is a ledger table or a vault that is not open, so its policy cannot say whether it may \
                 be dropped"
            )));
        }
        remains.seed = Some(seed);
        Ok(remains)
    }

    async fn put_rows_back(&self, name: &str, rows: usize) {
        for _ in 0..rows {
            if let Err(e) = self.remember_in_catalogue(name).await {
                error!("... and could not put {name}'s catalogue row back ({e}), though its files remain");
            }
        }
    }
}
