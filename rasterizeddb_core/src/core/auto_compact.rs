//! Automatic compaction: `VACUUM FULL` on its own, for the tables that need it.
//!
//! An `UPDATE` writes a new version into a new pointer slot and tombstones the
//! old one, and the reclamation service (`core::vacuum`) gives back row bytes
//! but never slots: their offsets are the filter index's addresses. So a table
//! whose rows are updated and never added to — a heartbeat, a counter, a lease
//! — grows its pointer file forever while its live rows stay put. Measured on
//! a production node: 8 live rows in 38 030 slots, 1 012 in 472 468, every
//! scan of them linear in the slots. Only `VACUUM FULL` (`Table::compact`)
//! rewrites the slots, and nothing ran it.
//!
//! This task runs it, on a table whose slots are at least
//! [`crate::auto_compact_min_slots`] and either at least
//! [`crate::auto_compact_ratio`] times its live rows or at least
//! [`crate::auto_compact_dead_fraction`] dead (the latter only up to
//! [`crate::auto_compact_dead_fraction_max_slots`] slots), its live rows as
//! the reclamation sweep last measured them (`VacuumStats::live_rows`), no
//! more often than [`crate::auto_compact_cooldown_secs`] per table. Why those
//! defaults is at their declaration in `lib.rs`; every one of them is a
//! `--auto-compact-*` flag and a hot `SET CONFIG auto_compact.*` key, read
//! afresh each pass ([`Policy::current`]). It is the statement
//! itself, through the executor: the same ACCESS EXCLUSIVE and the same
//! interaction with backups and replication as an operator's `VACUUM FULL
//! <table>`, nothing of its own.
//!
//! A partitioned table is measured and compacted partition by partition
//! ([`measure_partitions`], `docs/kv-partitions.md` §3): every partition open
//! now is measured as a plain table is, and a due one is compacted alone
//! (`executor::compact_partition`), under the partitioned table's ACCESS
//! EXCLUSIVE as `VACUUM FULL` takes it, with the same short wait. A closed
//! partition is never opened for this: it is measured once it is open again
//! and a sweep has counted its rows. So a retention-heavy partition gives its
//! dead slots and rows back, its pointer file stops growing, and on a
//! key/value store the chunk objects past its new end are deleted.
//!
//! Compaction stops the table while it runs, so a busy table is skipped
//! rather than queued for: the statement runs with a short `lock_timeout`
//! ([`LOCK_WAIT_MS`]), and a table whose lock is not free at once is tried
//! again next interval. So is every due table while a snapshot uploads or a
//! branch is copied, which no compaction may run beside: waiting for that
//! with the table's lock held stopped the table for the rest of the upload.
//! Kept small by the thresholds, a run is brief (about
//! 0.4 s at 20 000 slots); a table that already holds far more pays one long
//! run the first time. The run's wait for the log checkpoint that lets it
//! give the file tails back is bounded too ([`CHECKPOINT_BUDGET`],
//! [`crate::auto_compact_checkpoint_wait_ms`]): writes elsewhere in the
//! database keep a checkpoint declining, and the table is stopped meanwhile.
//!
//! The task holds the catalogue's database map weakly and ends when the
//! catalogue does.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use log::{info, warn};

use crate::core::database::Database;

/// How long the compaction waits for its table's lock before skipping it.
pub const LOCK_WAIT_MS: u64 = 100;

tokio::task_local! {
    /// Set around an automatic compaction: how long `Table::compact` may
    /// retry the log checkpoint before keeping the tails
    /// ([`crate::auto_compact_checkpoint_wait_ms`]). Unset (an operator's
    /// `VACUUM FULL`), it retries as long as it always did.
    pub static CHECKPOINT_BUDGET: Duration;

    /// Set around every pass: whether the server is stopping, or the
    /// catalogue the task works for has closed.
    static ENDS: std::sync::Arc<dyn Fn() -> bool + Send + Sync>;
}

/// Whether this is a compaction the server runs on its own, which gives way
/// where an operator's waits.
pub(crate) fn is_automatic() -> bool {
    CHECKPOINT_BUDGET.try_with(|_| ()).is_ok()
}

/// Whether this is the automatic task and it is to end now. A compaction it
/// has begun stops at the next point where the table is valid, and leaves the
/// filter and the indexes for the next open to build.
pub(crate) fn ending() -> bool {
    ENDS.try_with(|ends| ends()).unwrap_or(false)
}

/// The signal an automatic compaction runs under.
fn signal() -> crate::core::cancel::StatementCancel {
    let cancel = crate::core::cancel::StatementCancel::new(None).with_lock_timeout(LOCK_WAIT_MS);
    match ENDS.try_with(std::sync::Arc::clone) {
        Ok(ends) => cancel.watching(Box::new(move || ends())),
        Err(_) => cancel,
    }
}

/// Compactions this process ran on its own.
pub static RUNS: AtomicU64 = AtomicU64::new(0);
/// Due compactions skipped because the table's lock was not free, or because
/// a snapshot or a branch copy was reading the files.
pub static SKIPPED_BUSY: AtomicU64 = AtomicU64::new(0);

/// A table's slots and live rows, and whether that makes it due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Measure {
    pub slots: u64,
    pub live: u64,
}

impl Measure {
    /// Due when the slots pass the floor and either outnumber the live rows
    /// by the ratio (an update-heavy table: a heartbeat, a lease) or are dead
    /// by at least the fraction, on a relation no larger than that rule's
    /// cap (a retention table, a partition of one). A rule whose setting is
    /// 0 is off. A table whose live rows are unmeasured (no complete sweep
    /// yet) has no `Measure`, so is never due: slots alone cannot tell dead
    /// from live.
    pub fn due(&self, t: &Thresholds) -> bool {
        if self.slots < t.min_slots {
            return false;
        }
        let live = self.live.min(self.slots);
        let amplified = t.ratio > 0 && self.slots >= t.ratio.saturating_mul(live.max(1));
        let dead = (self.slots - live) as f64;
        let mostly_dead = t.dead_fraction > 0.0
            && (t.dead_fraction_max_slots == 0 || self.slots <= t.dead_fraction_max_slots)
            && dead >= t.dead_fraction * self.slots as f64;
        amplified || mostly_dead
    }
}

/// What makes a relation due ([`Measure::due`]): the `auto_compact.*`
/// settings but the interval and the cooldown.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Thresholds {
    pub min_slots: u64,
    pub ratio: u64,
    pub dead_fraction: f64,
    pub dead_fraction_max_slots: u64,
}

impl Thresholds {
    /// The settings as they stand now.
    pub fn current() -> Self {
        Thresholds {
            min_slots: crate::auto_compact_min_slots(),
            ratio: crate::auto_compact_ratio(),
            dead_fraction: crate::auto_compact_dead_fraction(),
            dead_fraction_max_slots: crate::auto_compact_dead_fraction_max_slots(),
        }
    }
}

/// The policy one pass applies: the settings, read once per pass.
#[derive(Debug, Clone, Copy)]
struct Policy {
    thresholds: Thresholds,
    cooldown: Duration,
    /// [`crate::auto_compact_time_share_pct`].
    time_share_pct: u64,
}

impl Policy {
    fn current() -> Self {
        Policy {
            thresholds: Thresholds::current(),
            cooldown: Duration::from_secs(crate::auto_compact_cooldown_secs()),
            time_share_pct: crate::auto_compact_time_share_pct(),
        }
    }

    /// How long a table whose compaction took `took` waits before the next:
    /// the run's time over the share it may take of the table's, never more
    /// than the cooldown. The cooldown is there to bound how long the table
    /// is stopped; a table that compacts in milliseconds need not wait ten
    /// minutes, meanwhile growing its pointer file by megabytes (2,000
    /// accounts under constant transfers: 13 MB in three minutes).
    fn wait_after(&self, took: Duration) -> Duration {
        if self.time_share_pct == 0 {
            return self.cooldown;
        }
        took.saturating_mul(100).checked_div(self.time_share_pct as u32).unwrap_or(self.cooldown).min(self.cooldown)
    }
}

/// The longest the task sleeps before it looks at the settings again, so a
/// shortened interval or a re-enabled task takes effect within it rather
/// than after whatever interval was running.
const SETTINGS_POLL: Duration = Duration::from_secs(5);

/// The plain table's measure, `None` when it cannot be read, its live rows
/// were never measured, or it is partitioned (see [`measure_partitions`]).
pub async fn measure(database: &Database, name: &str) -> Option<Measure> {
    use crate::core::database::Relation;
    let Relation::Plain(table) = database.relation(name)? else { return None };
    measure_table(&table).await
}

/// The measure of every partition of partitioned table `name` that is open
/// now and whose live rows a sweep has counted, by pid. None is opened.
pub async fn measure_partitions(database: &Database, name: &str) -> Vec<(u32, Measure)> {
    use crate::core::database::Relation;
    let Some(Relation::Partitioned(pt)) = database.relation(name) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (pid, part) in pt.open_partitions_now() {
        if let Some(m) = measure_table(&part).await {
            out.push((pid, m));
        }
    }
    out
}

async fn measure_table(
    table: &crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>,
) -> Option<Measure> {
    use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
    use crate::core::storage_providers::traits::StorageIO;
    let data = table.data().ok()?;
    let slots = data.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
    let live = data.vacuum_stats.live_rows()?;
    Some(Measure { slots, live: live.min(slots) })
}

/// Starts the task over `databases` (the catalogue's map, held weakly).
///
/// It runs whether or not [`crate::auto_compact_enabled`] is on now, since
/// `SET CONFIG auto_compact.enabled` can turn it on later; while off, a pass
/// does nothing.
pub fn spawn<M>(databases: std::sync::Weak<M>, all: fn(&M) -> Vec<rclite::Arc<Database>>)
where
    M: Send + Sync + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let ends: std::sync::Arc<dyn Fn() -> bool + Send + Sync> = {
        let databases = databases.clone();
        std::sync::Arc::new(move || crate::shutdown::is_stopping() || databases.strong_count() == 0)
    };
    handle.spawn(async move {
        let mut last: Last = HashMap::new();
        let mut since = Instant::now();
        loop {
            // Asked before the pause too: a pass may have ended for it.
            if ends() {
                return;
            }
            let interval = Duration::from_secs(crate::auto_compact_interval_secs().max(1));
            let waited = since.elapsed();
            if waited < interval {
                crate::shutdown::pause((interval - waited).min(SETTINGS_POLL)).await;
                continue;
            }
            since = Instant::now();
            if !crate::auto_compact_enabled() {
                continue;
            }
            let Some(map) = databases.upgrade() else { return };
            let all_databases = all(&map);
            drop(map);
            for database in all_databases {
                ENDS.scope(ends.clone(), tick(&database, &mut last)).await;
            }
        }
    });
}

/// When each table (pid `None`) or partition may next be compacted, set by
/// its last run or failure (`settle`).
type Last = HashMap<(u64, String, Option<u32>), Instant>;

/// One pass over one database. Returns how many compactions it ran.
async fn tick(database: &rclite::Arc<Database>, last: &mut Last) -> usize {
    tick_with(database, last, Policy::current()).await
}

async fn tick_with(database: &rclite::Arc<Database>, last: &mut Last, policy: Policy) -> usize {
    let mut ran = 0;
    let mut names: Vec<String> = database
        .table_names()
        .into_iter()
        .chain(database.partitioned_tables_all().iter().map(|t| t.name().to_string()))
        .collect();
    names.sort();
    names.dedup();
    for name in names {
        if ending() {
            break;
        }
        // A statement's scratch relation and a rewrite's backup are not the
        // database's tables.
        if name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
            || name.starts_with(crate::core::database::rewrite::BACKUP_PREFIX)
        {
            continue;
        }
        if database.is_partitioned(&name) {
            for (pid, m) in measure_partitions(database, &name).await {
                if ending() {
                    break;
                }
                let key = (database.id, name.clone(), Some(pid));
                if last.get(&key).is_some_and(|until| Instant::now() < *until) || !m.due(&policy.thresholds) {
                    continue;
                }
                let what = format!("partition {pid} of \"{name}\"");
                let started = Instant::now();
                let outcome = compact_part(database, &name, pid).await;
                let wait = policy.wait_after(started.elapsed());
                ran += usize::from(matches!(outcome, Outcome::Done));
                let after = match outcome {
                    Outcome::Done => {
                        measure_partitions(database, &name).await.into_iter().find(|(p, _)| *p == pid).map(|(_, m)| m.slots)
                    }
                    _ => None,
                };
                settle(outcome, &what, m, after, key, last, wait, policy.cooldown);
            }
            continue;
        }
        let key = (database.id, name.clone(), None);
        if last.get(&key).is_some_and(|until| Instant::now() < *until) {
            continue;
        }
        let Some(m) = measure(database, &name).await else { continue };
        if !m.due(&policy.thresholds) {
            continue;
        }
        let what = format!("\"{name}\"");
        let started = Instant::now();
        let outcome = compact(database, &name).await;
        let wait = policy.wait_after(started.elapsed());
        ran += usize::from(matches!(outcome, Outcome::Done));
        let after = match outcome {
            Outcome::Done => measure(database, &name).await.map(|m| m.slots),
            _ => None,
        };
        settle(outcome, &what, m, after, key, last, wait, policy.cooldown);
    }
    ran
}

/// Counts and logs one compaction's outcome (`after`: the slots it left),
/// and sets when the table may be compacted again: `wait` after a run,
/// `cooldown` after a failure.
#[allow(clippy::too_many_arguments)]
fn settle(
    outcome: Outcome,
    what: &str,
    m: Measure,
    after: Option<u64>,
    key: (u64, String, Option<u32>),
    last: &mut Last,
    wait: Duration,
    cooldown: Duration,
) {
    match outcome {
        Outcome::Done => {
            RUNS.fetch_add(1, Ordering::Relaxed);
            info!(
                "auto-compacted {what}: {} slots for {} live rows, now {}",
                m.slots,
                m.live,
                after.map_or_else(|| "?".to_string(), |s| s.to_string())
            );
            last.insert(key, Instant::now() + wait);
        }
        Outcome::Busy => {
            SKIPPED_BUSY.fetch_add(1, Ordering::Relaxed);
        }
        Outcome::Failed(e) => {
            warn!("auto-compaction of {what} failed: {e}");
            // Not retried every interval: a failure that recurs would
            // otherwise log once a minute for ever.
            last.insert(key, Instant::now() + cooldown);
        }
    }
}

/// Whether a compaction that failed with `message` only gave way: to a lock,
/// to a copy of the files, or to the server's stop. It is tried again at the
/// next pass, with no cooldown.
fn gave_way(message: &str) -> bool {
    message.contains("lock timeout") || message.contains(crate::core::vacuum::FILES_BEING_COPIED) || ending()
}

enum Outcome {
    Done,
    Busy,
    Failed(String),
}

/// Whose the server's own statements are, for the JavaScript they may run
/// (`core::js`): a name no role can have.
const NO_ROLE: &str = "";

/// `VACUUM FULL "<name>"`, as a statement, bounded by [`LOCK_WAIT_MS`].
async fn compact(database: &rclite::Arc<Database>, name: &str) -> Outcome {
    let sql = format!("VACUUM FULL \"{}\"", name.replace('"', "\"\""));
    let Some(purpose) = crate::core::rql::lexer_s1::recognize_query_purpose(&sql) else {
        return Outcome::Failed(format!("could not read {sql}"));
    };
    let cancel = std::sync::Arc::new(signal());
    crate::core::js::begin_statement(&cancel, database.id, NO_ROLE);
    let budget = Duration::from_millis(crate::auto_compact_checkpoint_wait_ms());
    let response = CHECKPOINT_BUDGET
        .scope(
            budget,
            crate::core::cancel::STATEMENT_CANCEL.scope(cancel, crate::core::rql::executor::execute(purpose, database.clone())),
        )
        .await;
    match response.first() {
        Some(3) => {
            let message = String::from_utf8_lossy(&response[1..]).to_string();
            if gave_way(&message) {
                Outcome::Busy
            } else {
                Outcome::Failed(message)
            }
        }
        _ => Outcome::Done,
    }
}

/// Partition `pid` of `name` compacted alone (`executor::compact_partition`),
/// its lock wait bounded by [`LOCK_WAIT_MS`] as [`compact`]'s is. A
/// partition that closed or a table that went away in the meantime is
/// `Done` with nothing to do.
async fn compact_part(database: &rclite::Arc<Database>, name: &str, pid: u32) -> Outcome {
    let cancel = std::sync::Arc::new(signal());
    crate::core::js::begin_statement(&cancel, database.id, NO_ROLE);
    let budget = Duration::from_millis(crate::auto_compact_checkpoint_wait_ms());
    let result = CHECKPOINT_BUDGET
        .scope(
            budget,
            crate::core::cancel::STATEMENT_CANCEL.scope(cancel, crate::core::rql::executor::compact_partition(database, name, pid)),
        )
        .await;
    match result {
        Ok(report) => {
            if let Some(why) = report.and_then(|r| r.truncation_skipped) {
                warn!("auto-compaction of partition {pid} of \"{name}\" kept its tail: {why}");
            }
            Outcome::Done
        }
        Err(e) if gave_way(&e) => Outcome::Busy,
        Err(e) => Outcome::Failed(e),
    }
}

#[cfg(test)]
#[path = "auto_compact_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "auto_compact_tail_tests.rs"]
mod tail_tests;
