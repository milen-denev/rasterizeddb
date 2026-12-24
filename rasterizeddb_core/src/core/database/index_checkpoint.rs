//! The database's clean points (docs/persistent-indexes.md §3, slice B13):
//! `rdb_index_checkpoint(regclass)`, fanned out over a partitioned table's
//! materialized partitions, and shutdown's seal of every file set. The
//! third clean point, the idle checkpoint, is each instance's own watcher
//! (`row::table::table_seal`).
//!
//! Beside them, `rdb_index_check(regclass)` (§4 Audit, B18): the audit's
//! check on demand, over the same file sets.

use std::time::Duration;

use rclite::Arc;

use super::Database;
use super::relation::Relation;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::index_store::audit::{Findings, Outcome};
use crate::core::index_store::gate_word::SealKind;
use crate::core::index_store::seal::{self, SealOutcome};
use crate::core::index_store::seal_queue::{self, Allowance, CANCEL_GRACE, SealCost};
use crate::core::mvcc::owner::{self, OwnerKind, StatementOwner};
use crate::core::mvcc::table_locks::LockOwner;
use crate::core::mvcc::transaction::TxId;
use crate::core::row::table::Table;
use crate::core::storage_providers::backend::DbStorageProvider;

/// One file set's result.
#[derive(Debug)]
pub struct Sealed {
    /// The table, or `table (partition pid)`.
    pub name: String,
    pub outcome: SealOutcome,
}

/// What `rdb_index_checkpoint` did.
#[derive(Debug, Default)]
pub struct CheckpointReport {
    pub sealed: Vec<Sealed>,
    /// File sets this transaction holds a ticket on, so not sealed: the
    /// notice §3 asks for instead of waiting `seal_timeout` on itself.
    pub own_writes: Vec<String>,
}

impl CheckpointReport {
    /// How many file sets now end `CLEAN`, of how many were asked.
    pub fn clean(&self) -> (usize, usize) {
        let clean = self.sealed.iter().filter(|s| s.outcome.is_clean()).count();
        (clean, self.sealed.len() + self.own_writes.len())
    }
}

/// One file set's check.
#[derive(Debug)]
pub struct Checked {
    /// The table, or `table (partition pid)`.
    pub name: String,
    pub outcome: Outcome,
}

/// What `rdb_index_check` did, file set by file set.
#[derive(Debug, Default)]
pub struct CheckReport {
    pub checked: Vec<Checked>,
}

impl CheckReport {
    /// Every file set's findings, added up (a partitioned table's).
    pub fn findings(&self) -> Findings {
        let mut all = Findings::default();
        for c in &self.checked {
            if let Some(f) = c.outcome.findings() {
                all.absorb(f);
            }
        }
        all
    }

    /// The worst outcome, as `rdb_index_check`'s `result` column says it: a
    /// mismatch over an abandoned check over a clean one.
    pub fn result(&self) -> String {
        let pick = |want: fn(&Outcome) -> bool| self.checked.iter().find(|c| want(&c.outcome));
        let worst = pick(|o| matches!(o, Outcome::Mismatch { .. }))
            .or_else(|| pick(|o| matches!(o, Outcome::Abandoned(_))))
            .or_else(|| self.checked.first());
        match worst {
            Some(c) if self.checked.len() > 1 && !matches!(c.outcome, Outcome::Clean(_)) => {
                format!("{}: {}", c.name, c.outcome.describe())
            }
            Some(c) => c.outcome.describe(),
            None => "clean: no file sets".into(),
        }
    }
}

/// Why `rdb_index_check` refused, before anything was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckRefusal {
    /// Nothing is registered under the name (42P01).
    NotFound(String),
    /// The name is an index or a catalogue view, not a table (42809).
    NotATable(String),
    /// Anything else (XX000).
    Other(String),
}

impl std::fmt::Display for CheckRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CheckRefusal::NotFound(m) | CheckRefusal::NotATable(m) | CheckRefusal::Other(m) => f.write_str(m),
        }
    }
}

/// What shutdown's seal did.
#[derive(Debug, Default)]
pub struct ShutdownReport {
    pub sealed: Vec<Sealed>,
    /// File sets the deadline left unsealed.
    pub skipped: Vec<String>,
}

impl Database {
    /// `rdb_index_checkpoint(name)` (§3): a mandatory seal of the table's
    /// file set, or, for a partitioned table, of each materialized
    /// partition's in turn. Run under `block`'s owner when called inside a
    /// transaction block, else under a statement owner of its own: ACCESS
    /// SHARE on the name, so no DDL retires the instance under the seal and
    /// writers run on. A file set the calling family holds a ticket on is
    /// not sealed (its own ticket would hold the seal for `seal_timeout`):
    /// it is reported in [`CheckpointReport::own_writes`].
    pub async fn index_checkpoint(&self, name: &str, block: Option<TxId>) -> Result<CheckpointReport, String> {
        let run = async {
            let relation = self
                .relation_for(name, owner::ensure(), TableMode::AccessShare)
                .await?
                .ok_or_else(|| format!("relation \"{name}\" does not exist"))?;
            let family = owner::family_for(&self.transactions);
            let mut report = CheckpointReport::default();
            for (label, table) in seal_targets(name, &relation, Partitions::Every).await? {
                if let Some(f) = family
                    && self.transactions.family_tickets().keeps_on(f, table.gate())
                {
                    report.own_writes.push(label);
                    continue;
                }
                let outcome = table.seal_snapshot(SealKind::Mandatory).await;
                report.sealed.push(Sealed { name: label, outcome });
            }
            Ok(report)
        };
        match block {
            Some(root) => owner::under(&self.transactions, root, OwnerKind::Block, run).await,
            None => owner::statement(&self.transactions, &self.row_locks, OwnerKind::Statement, run).await,
        }
    }

    /// `rdb_index_check(name)` (§4 Audit, B18): the audit's check of the
    /// table's file set now, or of each materialized partition's in turn,
    /// with its in-place rebuild on a mismatch. Under the same owner and
    /// ACCESS SHARE lock as [`Database::index_checkpoint`]. A file set the
    /// calling family holds a ticket on is not checked (its own writes would
    /// abandon the check): reported abandoned. Refuses an index, a
    /// catalogue view and an unknown name before reading anything.
    pub async fn index_check(&self, name: &str, block: Option<TxId>) -> Result<CheckReport, CheckRefusal> {
        if crate::core::rql::catalog_views::is_catalog_view(name) {
            return Err(CheckRefusal::NotATable(format!("\"{name}\" is a catalog view, not a table")));
        }
        let run = async {
            let relation = match self.relation_for(name, owner::ensure(), TableMode::AccessShare).await {
                Ok(Some(relation)) => relation,
                Ok(None) => return Err(self.not_a_table(name)),
                Err(e) => return Err(CheckRefusal::Other(e)),
            };
            let family = owner::family_for(&self.transactions);
            let mut report = CheckReport::default();
            for (label, table) in seal_targets(name, &relation, Partitions::Every).await.map_err(CheckRefusal::Other)? {
                let outcome = match family {
                    Some(f) if self.transactions.family_tickets().keeps_on(f, table.gate()) => {
                        Outcome::Abandoned("this transaction has written it; run rdb_index_check after it ends".into())
                    }
                    _ => table.index_check().await,
                };
                report.checked.push(Checked { name: label, outcome });
            }
            Ok(report)
        };
        match block {
            Some(root) => owner::under(&self.transactions, root, OwnerKind::Block, run).await,
            None => owner::statement(&self.transactions, &self.row_locks, OwnerKind::Statement, run).await,
        }
    }

    /// Every instance of `name` (each materialized partition of a partitioned
    /// table) read back against its row checksums (`Table::checksum_check`),
    /// under ACCESS SHARE. Each pair is the instance's label and its report.
    pub async fn checksum_check(
        &self,
        name: &str,
        block: Option<TxId>,
    ) -> Result<Vec<(String, crate::core::row::table::table_checksums::ChecksumReport)>, CheckRefusal> {
        if crate::core::rql::catalog_views::is_catalog_view(name) {
            return Err(CheckRefusal::NotATable(format!("\"{name}\" is a catalog view, not a table")));
        }
        let run = async {
            let relation = match self.relation_for(name, owner::ensure(), TableMode::AccessShare).await {
                Ok(Some(relation)) => relation,
                Ok(None) => return Err(self.not_a_table(name)),
                Err(e) => return Err(CheckRefusal::Other(e)),
            };
            let mut out = Vec::new();
            for (label, table) in seal_targets(name, &relation, Partitions::Every).await.map_err(CheckRefusal::Other)? {
                out.push((label, table.checksum_check().await));
            }
            Ok(out)
        };
        match block {
            Some(root) => owner::under(&self.transactions, root, OwnerKind::Block, run).await,
            None => owner::statement(&self.transactions, &self.row_locks, OwnerKind::Statement, run).await,
        }
    }

    /// Every partition of `name` read through `Table::scan_checksums` at
    /// `pacer`'s rate, rows of tables without checksums included: the
    /// background scrub (`core::scrub`). A statement of its own, as a
    /// `rdb_verify_table` is.
    pub async fn scrub_table(
        &self,
        name: &str,
        pacer: &mut crate::core::scrub::Pacer,
    ) -> Result<Vec<(String, crate::core::row::table::table_checksums::ChecksumReport)>, CheckRefusal> {
        if crate::core::rql::catalog_views::is_catalog_view(name) {
            return Err(CheckRefusal::NotATable(format!("\"{name}\" is a catalog view, not a table")));
        }
        let run = async {
            let relation = match self.relation_for(name, owner::ensure(), TableMode::AccessShare).await {
                Ok(Some(relation)) => relation,
                Ok(None) => return Err(self.not_a_table(name)),
                Err(e) => return Err(CheckRefusal::Other(e)),
            };
            let mut out = Vec::new();
            for (label, table) in seal_targets(name, &relation, Partitions::Every).await.map_err(CheckRefusal::Other)? {
                out.push((label, table.scan_checksums(Some(&mut *pacer), true).await));
            }
            Ok(out)
        };
        owner::statement(&self.transactions, &self.row_locks, OwnerKind::Statement, run).await
    }

    /// The table a scrub report labelled `label` came from: `name` itself, or
    /// one of its partitions.
    pub async fn scrub_target(&self, name: &str, label: &str) -> Option<Arc<Table<DbStorageProvider>>> {
        let run = async {
            let relation = match self.relation_for(name, owner::ensure(), TableMode::AccessShare).await {
                Ok(Some(relation)) => relation,
                _ => return Ok::<_, CheckRefusal>(None),
            };
            let targets = seal_targets(name, &relation, Partitions::Every).await.map_err(CheckRefusal::Other)?;
            Ok(targets.into_iter().find(|(l, _)| l == label).map(|(_, t)| t))
        };
        owner::statement(&self.transactions, &self.row_locks, OwnerKind::Statement, run)
            .await
            .ok()
            .flatten()
    }

    /// `Table::rows_with_checksums` over `name` and every partition of it:
    /// what this node answers a peer's `REPAIR`.
    pub async fn rows_with_checksums(
        &self,
        name: &str,
        wanted: &[(u32, u32)],
        per: usize,
    ) -> Result<Vec<Vec<Vec<u8>>>, String> {
        let run = async {
            let relation = match self.relation_for(name, owner::ensure(), TableMode::AccessShare).await {
                Ok(Some(relation)) => relation,
                Ok(None) => return Err(CheckRefusal::NotFound(format!("relation \"{name}\" does not exist"))),
                Err(e) => return Err(CheckRefusal::Other(e)),
            };
            let mut found: Vec<Vec<Vec<u8>>> = vec![Vec::new(); wanted.len()];
            for (_, table) in seal_targets(name, &relation, Partitions::Every).await.map_err(CheckRefusal::Other)? {
                for (i, copies) in table.rows_with_checksums(wanted, per).await.into_iter().enumerate() {
                    for copy in copies {
                        if found[i].len() < per {
                            found[i].push(copy);
                        }
                    }
                }
            }
            Ok(found)
        };
        owner::statement(&self.transactions, &self.row_locks, OwnerKind::Statement, run)
            .await
            .map_err(|e| format!("{e:?}"))
    }

    /// The refusal for a name no relation is registered under: an index's
    /// name is not a table's, anything else does not exist.
    fn not_a_table(&self, name: &str) -> CheckRefusal {
        for table in self.relation_names() {
            let Some(relation) = self.relation(&table) else { continue };
            let schema = relation.schema();
            if schema.secondary_indexes.iter().any(|d| d.name == name)
                || schema.path_indexes.iter().any(|p| !p.is_deleted && p.name == name)
            {
                return CheckRefusal::NotATable(format!("\"{name}\" is an index on {table}, not a table"));
            }
        }
        CheckRefusal::NotFound(format!("relation \"{name}\" does not exist"))
    }

    /// Shutdown's seal of this one database (§3 Shutdown), after the sessions
    /// have ended: [`Database::stop_for_shutdown`], then [`seal_stopped`]. A
    /// server stops all its databases first and seals them together
    /// (`shutdown::seal_all`).
    pub async fn seal_for_shutdown(&self, deadline: Duration) -> ShutdownReport {
        let until = tokio::time::Instant::now() + deadline;
        let targets = self.stop_for_shutdown(until).await;
        seal_stopped(vec![targets], until).await.pop().unwrap_or_default()
    }

    /// The first half of a shutdown (§3 Shutdown), after the sessions have
    /// ended: what a clean stop records is recorded, and replication is
    /// turned off, since what it applies passes the gate and a ticket queued
    /// behind a shutdown seal would re-dirty it. Gives the file sets
    /// [`seal_stopped`] is to seal: plain tables and open partitions alike.
    /// A name a cut session's DDL still holds is waited for, never past
    /// `until`: the stop ends with that table left out, not with a kill.
    pub(crate) async fn stop_for_shutdown(&self, until: tokio::time::Instant) -> Vec<Target> {
        // The sessions are gone: partitioned tables' SERIAL marks exactly.
        self.record_clean_shutdown().await;
        self.replication.set_active(false);
        for peer in self.replication.peers() {
            peer.stop();
        }
        self.open_targets("shutdown", STOP_PATIENCE, until).await
    }

    /// Every file set of this database that is open now, by name; `who` asks,
    /// for the log. A name whose lock a running DDL holds longer than
    /// `patience` is left out; so is, almost at once, one still held past
    /// `until`, since a block may hold a thousand of them.
    pub(crate) async fn open_targets(&self, who: &str, patience: Duration, until: tokio::time::Instant) -> Vec<Target> {
        let mut targets: Vec<Target> = Vec::new();
        let mut names = self.relation_names();
        names.sort();
        names.dedup();
        for name in names {
            // An owner of its own per name, given back at once: the
            // instances are kept, and whoever seals one finds it retired if
            // DDL replaced it since.
            let Some(own) = LockOwner::autocommit(self.transactions.begin_owner()) else {
                continue;
            };
            let statement = StatementOwner {
                owner: own,
                kind: OwnerKind::Statement,
            };
            let asked = self.relation_for(&name, Some(statement), TableMode::AccessShare);
            let left = until.saturating_duration_since(tokio::time::Instant::now());
            let limit = patience.min(left).max(LEAST_PATIENCE);
            let relation = match tokio::time::timeout(limit, asked).await {
                Ok(relation) => relation,
                Err(_) => Err("it is locked by another statement".to_string()),
            };
            self.row_locks.release_owner(own);
            self.transactions.end_owner(own.id());
            match relation {
                Ok(Some(relation)) => match seal_targets(&name, &relation, Partitions::Open).await {
                    Ok(found) => targets.extend(found),
                    Err(e) => log::warn!("{who}: {name} is not sealed: {e}"),
                },
                Ok(None) => {}
                Err(e) => log::warn!("{who}: {name} is not sealed: {e}"),
            }
        }
        targets
    }
}

/// How long a stop waits for a name still locked once the sessions are gone.
const STOP_PATIENCE: Duration = Duration::from_secs(5);
/// The least a name is waited for, whatever the time left: one nobody holds
/// is had well within it.
const LEAST_PATIENCE: Duration = Duration::from_millis(10);

/// One file set to seal, with the name a report gives it.
pub(crate) type Target = (String, Arc<Table<DbStorageProvider>>);

/// The second half of a shutdown (§3 Shutdown "Several at once"), over the
/// databases whose [`Database::stop_for_shutdown`] gave `groups`: every
/// instance's background writers stop (vacuum, the filter's checkpoint loop,
/// the idle watcher, the providers' landing), in all of them before the first
/// seal anywhere; then every file set gets a mandatory seal, the most rebuild
/// saved per snapshot byte first, each as a task of its own, as many at once
/// as [`Allowance`] admits, until `until`. What the deadline leaves is
/// skipped, counted, and rebuilds after the restart. One that fails or panics
/// is reported and stops no other. One report per group, in order.
pub(crate) async fn seal_stopped(groups: Vec<Vec<Target>>, until: tokio::time::Instant) -> Vec<ShutdownReport> {
    let mut reports: Vec<ShutdownReport> = groups.iter().map(|_| ShutdownReport::default()).collect();
    let mut waiting: Vec<(SealCost, usize, String, Arc<Table<DbStorageProvider>>)> = Vec::new();
    for (group, targets) in groups.into_iter().enumerate() {
        for (label, table) in targets {
            waiting.push((table.seal_cost().await, group, label, table));
        }
    }
    // A filter still backfilling, or an index still building, cannot be
    // sealed, and quiescing stops the work that finishes it: skipped, the
    // restart rebuilds it from nothing again. So the open tables' structures
    // get half the deadline to complete, together, first.
    let now = tokio::time::Instant::now();
    let ready_by = now + until.saturating_duration_since(now) / 2;
    futures::future::join_all(waiting.iter().map(|(.., table)| table.await_sealable(ready_by))).await;
    // Every one is told at the first poll; only the wait for a sweep still
    // running is bounded, and past `until` nothing is sealed anyway.
    let quiet = futures::future::join_all(waiting.iter().map(|(.., table)| table.quiesce_for_shutdown()));
    if tokio::time::timeout_at(until, quiet).await.is_err() {
        log::warn!("shutdown: vacuum or a backfill was still running at the deadline of the index snapshots");
    }
    waiting.sort_by(|a, b| b.0.worth().total_cmp(&a.0.worth()));

    let mut outcomes: Vec<Option<SealOutcome>> = waiting.iter().map(|_| None).collect();
    let mut running: tokio::task::JoinSet<(usize, Option<SealOutcome>)> = tokio::task::JoinSet::new();
    // Those whose last snapshot stands, with a short tail for the next open
    // to index, first: they write nothing but the rows still staged, so they
    // count by number only.
    if seal::settings::delta_stop() {
        let allowance = Allowance::new(seal_queue::parallel(), 1);
        for (i, (.., table)) in waiting.iter().enumerate() {
            let Some(place) = allowance.admit_until(0, until).await else {
                break;
            };
            let table = table.clone();
            running.spawn(async move {
                let _place = place;
                (i, tokio::time::timeout_at(until, table.keep_snapshot_at_stop()).await.ok().flatten())
            });
        }
        let _ = tokio::time::timeout_at(until, collect(&mut running, &mut outcomes)).await;
    }
    let allowance = Allowance::now();
    for (i, (cost, _, _, table)) in waiting.iter().enumerate() {
        if outcomes[i].is_some() {
            continue;
        }
        let Some(place) = allowance.admit_until(cost.memory, until).await else {
            break;
        };
        let table = table.clone();
        running.spawn(async move {
            let _place = place;
            (i, tokio::time::timeout_at(until, table.seal_snapshot(SealKind::Mandatory)).await.ok())
        });
    }
    if tokio::time::timeout_at(until, collect(&mut running, &mut outcomes)).await.is_err() {
        // A seal busy with a file notices its deadline only at its next
        // wait: it is told, and given a moment to stop by itself.
        for (outcome, (.., table)) in outcomes.iter().zip(&waiting) {
            if outcome.is_none() {
                table.gate().word().cancel_seal();
            }
        }
        if tokio::time::timeout(CANCEL_GRACE, collect(&mut running, &mut outcomes)).await.is_err() {
            // As a crash would leave it: no log proves a snapshot that is
            // not whole.
            running.detach_all();
        }
    }
    for (outcome, (_, group, name, _)) in outcomes.into_iter().zip(waiting) {
        match outcome {
            Some(outcome) => reports[group].sealed.push(Sealed { name, outcome }),
            None => reports[group].skipped.push(name),
        }
    }
    seal::note_skipped_shutdown(reports.iter().map(|r| r.skipped.len() as u64).sum());
    reports
}

/// Takes the results of `running` as they come, until none runs. Dropped
/// midway it loses none.
async fn collect(
    running: &mut tokio::task::JoinSet<(usize, Option<SealOutcome>)>,
    outcomes: &mut [Option<SealOutcome>],
) {
    while let Some(done) = running.join_next().await {
        match done {
            Ok((i, outcome)) => outcomes[i] = outcome,
            Err(e) => log::error!("shutdown: an index snapshot's task failed: {e}"),
        }
    }
}

/// Which of a partitioned table's partitions [`seal_targets`] names.
enum Partitions {
    /// Every materialized one, each opened if it is closed: what an
    /// operator's `rdb_index_checkpoint` or `rdb_index_check` asks for.
    Every,
    /// The open ones (phase 3 P5b): a shutdown's seal. A closed partition
    /// holds no structures to seal, and its next open builds or loads them.
    Open,
}

/// The file sets `relation` stands for: a plain table's own, or each
/// materialized partition's (by `which`), by pid. A partitioned table's
/// shell has none.
async fn seal_targets(
    name: &str,
    relation: &Relation,
    which: Partitions,
) -> Result<Vec<(String, Arc<Table<DbStorageProvider>>)>, String> {
    match relation {
        Relation::Plain(table) => Ok(if table.is_shell() {
            Vec::new()
        } else {
            vec![(name.to_string(), table.clone())]
        }),
        Relation::Partitioned(pt) => {
            pt.check().map_err(|e| e.to_string())?;
            let parts = match which {
                Partitions::Every => pt.all_partitions().await.map_err(|e| e.to_string())?,
                // A scan-only partition (P5b-2b) has built nothing worth
                // sealing, and a seal's transient ticket would mark its
                // snapshot `DIRTY`: its next open loads that snapshot.
                Partitions::Open => pt.open_partitions_now().into_iter().filter(|(_, t)| !t.is_scan_only()).collect(),
            };
            Ok(parts
                .into_iter()
                .map(|(pid, table)| (format!("{name} (partition {pid})"), table))
                .collect())
        }
    }
}
