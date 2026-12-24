//! The work of a stop, done ahead of it while the server still serves
//! (docs/zero-downtime.md "Preparing a restart").
//!
//! A stop writes an index snapshot for every table changed since its last
//! one, and nobody is served meanwhile. Nearly all of that can be done
//! before: the snapshots are written while sessions go on, and what they
//! write afterwards is a short tail the next open indexes
//! (`index_store::seal::kept_base`). So the stop itself has little left.
//!
//! The steps ([`run`]):
//!
//! 1. Wait for index builds under way: a table whose index is unfinished
//!    cannot be sealed, and a stop would throw the build away.
//! 2. Seal every changed table, several at once within the byte budget
//!    (`index_store::seal_queue`): a seal that steps aside for writers, up to
//!    three times; one that holds them up only for a small table.
//! 3. Stop overwriting rows in place, for as long as this preparation
//!    stands: one integer `UPDATE` would unlink the snapshot just written. An
//!    update writes a new row version instead, which it may always do.
//! 4. Seal again what lost its snapshot meanwhile, or gained too long a tail.
//! 5. Checkpoint every log, and archive it.
//!
//! Nothing here may stop the server from serving: every wait is bounded, a
//! seal in progress is never dropped (its table's writers would wait for it
//! for ever) but told to end, and what is not ready in time is left to the
//! stop, or to the next open, as before.
//!
//! **For a hand-over**: call [`for_handover`] once the new process is ready
//! and before the sessions are told to go. It returns within
//! `--handover-prepare-secs`, or at once when a stop begins; look at
//! `shutdown::leaving()` after it. Dropping what it returns gives the
//! preparation up; [`Held::keep`] lets it stand until the process ends.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc as StdArc, LazyLock};
use std::time::Duration;

use parking_lot::Mutex;
use rclite::Arc;
use tokio::time::Instant;

use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::database::index_checkpoint::Target;
use crate::core::index_store::gate_word::SealKind;
use crate::core::index_store::seal::{SealOutcome, Skip};
use crate::core::index_store::seal_queue::{Allowance, CANCEL_GRACE, SealCost, budget, parallel};
use crate::core::row::table::Table;
use crate::core::storage_providers::backend::DbStorageProvider;

/// How long a hand-over may prepare (`--handover-prepare-secs`), in seconds.
static HANDOVER_SECS: AtomicU64 = AtomicU64::new(DEFAULT_SECS);
pub const DEFAULT_SECS: u64 = 60;

/// Sets `--handover-prepare-secs`; 0 hands over without preparing.
pub fn set_handover_secs(secs: u64) {
    HANDOVER_SECS.store(secs, Ordering::Relaxed);
}

pub fn handover_secs() -> u64 {
    HANDOVER_SECS.load(Ordering::Relaxed)
}

/// How long a preparation asked for by a statement stands: past it rows are
/// overwritten in place again, so one no restart followed costs nothing for
/// ever. Each call starts it again.
pub const STANDS: Duration = Duration::from_secs(15 * 60);

/// The largest snapshot, by estimate, a table's writers are held up for.
const HOLD_UP_AT_MOST: u64 = 64 << 20;
/// How long such a seal waits for the writes under way, new ones queueing
/// behind it.
const HOLD_UP_PATIENCE: Duration = Duration::from_millis(500);
/// Tries of a seal that steps aside for writers.
const TRIES: u32 = 3;
/// How long a name locked by DDL is waited for.
const LOCK_PATIENCE: Duration = Duration::from_millis(500);
/// Seals at once while sessions wait for the same disk.
const AT_ONCE: usize = 8;
/// Without a write floor, a seal leaves at least this much of the disk.
const LEAST_FREE: u64 = 1 << 30;

// ---------------------------------------------------------------------------
// Overwrites in place, held back
// ---------------------------------------------------------------------------

/// Until when rows are not overwritten in place, by [`clock`]; 0 is not.
static HELD_UNTIL: AtomicU64 = AtomicU64::new(0);

/// Milliseconds of this process, never 0.
fn clock() -> u64 {
    static START: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);
    START.elapsed().as_millis() as u64 + 1
}

/// Whether an update of the file set in `dir` must write a new row version
/// though it could overwrite the row where it is. One load when nothing is
/// prepared.
#[inline]
pub(crate) fn holds_overwrites(dir: Option<&Path>) -> bool {
    #[cfg(test)]
    if dir.is_some_and(scoped::holds) {
        return true;
    }
    let _ = dir;
    match HELD_UNTIL.load(Ordering::Relaxed) {
        0 => false,
        until => clock() < until,
    }
}

fn hold_overwrites(dirs: &[PathBuf], stands: Duration) {
    #[cfg(test)]
    scoped::hold(dirs);
    let _ = dirs;
    #[cfg(not(test))]
    HELD_UNTIL.store(clock().saturating_add(stands.as_millis() as u64), Ordering::Release);
    let _ = stands;
}

/// Gives a preparation up: rows are overwritten in place again.
pub fn give_up() {
    HELD_UNTIL.store(0, Ordering::Release);
}

/// The unit tests share one process: there a preparation holds overwrites
/// only under the directories it prepared.
#[cfg(test)]
pub(crate) mod scoped {
    use std::path::{Path, PathBuf};

    use parking_lot::Mutex;

    static HELD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub(super) fn hold(dirs: &[PathBuf]) {
        HELD.lock().extend(dirs.iter().cloned());
    }

    pub(super) fn holds(dir: &Path) -> bool {
        HELD.lock().iter().any(|d| dir.starts_with(d))
    }

    pub(crate) fn give_up(under: &Path) {
        HELD.lock().retain(|d| !d.starts_with(under));
    }
}

// ---------------------------------------------------------------------------
// The preparation
// ---------------------------------------------------------------------------

/// What a preparation did.
#[derive(Debug, Clone, Default)]
pub struct Summary {
    /// The open file sets it looked at.
    pub tables: usize,
    /// Those a stop has nothing left to write for.
    pub ready: usize,
    /// Snapshots it wrote.
    pub written: usize,
    /// The names of those left to the stop.
    pub left: Vec<String>,
    /// What else did not go as it should.
    pub notes: Vec<String>,
    pub took: Duration,
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} of {} tables ready, {} snapshots written in {:.1} s",
            self.ready,
            self.tables,
            self.written,
            self.took.as_secs_f64()
        )?;
        if !self.left.is_empty() {
            const SHOWN: usize = 5;
            write!(f, "; left to the stop: {}", self.left[..self.left.len().min(SHOWN)].join(", "))?;
            if self.left.len() > SHOWN {
                write!(f, " and {} more", self.left.len() - SHOWN)?;
            }
        }
        for note in &self.notes {
            write!(f, "; {note}")?;
        }
        Ok(())
    }
}

/// One at a time.
static RUNNING: AtomicBool = AtomicBool::new(false);

struct Run;

impl Run {
    fn start() -> Option<Run> {
        (!RUNNING.swap(true, Ordering::AcqRel)).then_some(Run)
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        RUNNING.store(false, Ordering::Release);
    }
}

/// Prepares `catalog`'s databases for a restart within `within` (module
/// documentation); rows are not overwritten in place for `stands` after.
/// `Err` when another preparation runs. The work is a task of its own: a
/// caller that goes away leaves it to end by itself.
pub async fn run(catalog: &DatabaseCatalog, within: Duration, stands: Duration) -> Result<Summary, String> {
    if crate::shutdown::is_stopping() {
        return Err("the server is stopping".into());
    }
    let Some(run) = Run::start() else {
        return Err("another preparation is running".into());
    };
    let databases = catalog.all();
    let work = tokio::spawn(async move {
        let _run = run;
        prepare(databases, within, stands).await
    });
    work.await.map_err(|e| format!("the preparation failed: {e}"))
}

/// The steps of the module documentation, over `databases`.
pub(crate) async fn prepare(databases: Vec<Arc<Database>>, within: Duration, stands: Duration) -> Summary {
    let started = Instant::now();
    let until = started + within;
    // What is left of the time after the snapshots, for the logs.
    let seal_until = until - (within / 6).min(Duration::from_secs(10));
    let mut summary = Summary::default();

    // 1.
    let targets = open_targets(&databases, seal_until).await;
    let build_until = started + within / 2;
    while !crate::shutdown::is_stopping()
        && Instant::now() < build_until
        && targets.iter().any(|(_, table)| table.is_settling())
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let building = targets.iter().filter(|(_, table)| table.is_settling()).count();
    if building > 0 {
        summary.notes.push(format!("the indexes of {building} table(s) are still being built"));
    }

    // 2.
    summary.written += seal_round(&targets, seal_until).await;
    // 3.
    let mut dirs: Vec<PathBuf> = targets.iter().filter_map(|(_, t)| t.gate().dir().map(Path::to_path_buf)).collect();
    dirs.sort();
    dirs.dedup();
    hold_overwrites(&dirs, stands);
    // 4. The tables as they are now: some were created, replaced or opened
    // meanwhile. Twice at most: a write that began before step 3 may still
    // have overwritten a row under the first of these.
    let mut targets = open_targets(&databases, seal_until).await;
    for _ in 0..2 {
        match seal_round(&targets, seal_until).await {
            0 => break,
            n => summary.written += n,
        }
    }
    targets.retain(|(_, table)| !table.is_retired());
    for (name, table) in &targets {
        if table.snapshot_stands().await {
            summary.ready += 1;
        } else {
            summary.left.push(name.clone());
        }
    }
    summary.tables = targets.len();

    // 5.
    if !crate::shutdown::is_stopping() {
        let logs = tokio::task::spawn_blocking(|| crate::core::wal::checkpoint_all_by(2));
        match tokio::time::timeout_at(until, logs).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => summary.notes.push(format!("a log was not checkpointed: {e}")),
            Ok(Err(e)) => summary.notes.push(format!("the logs were not checkpointed: {e}")),
            Err(_) => summary.notes.push("the logs were still being checkpointed".into()),
        }
        #[cfg(feature = "s3_backup")]
        if let Some(service) = crate::core::backup::service() {
            match tokio::time::timeout_at(until, service.archive_wal_now()).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => summary.notes.push(format!("the log was not archived: {e}")),
                Err(_) => summary.notes.push("the log was still being archived".into()),
            }
        }
    }
    summary.took = started.elapsed();
    log::info!("Prepared for a restart: {summary}");
    summary
}

async fn open_targets(databases: &[Arc<Database>], until: Instant) -> Vec<Target> {
    let mut all = Vec::new();
    for database in databases {
        for (name, table) in database.open_targets("prepare", LOCK_PATIENCE, until).await {
            all.push((format!("{}.{name}", database.name), table));
        }
    }
    all
}

/// Seals each of `targets` a stop would have to, the most rebuild saved per
/// byte first; how many snapshots it wrote. Nothing starts past `until` or
/// once the server stops, and what runs then is told to end.
async fn seal_round(targets: &[Target], until: Instant) -> usize {
    let mut due: Vec<(SealCost, &str, Arc<Table<DbStorageProvider>>)> = Vec::new();
    for (name, table) in targets {
        if table.is_retired() || table.snapshot_stands().await {
            continue;
        }
        due.push((table.seal_cost().await, name.as_str(), table.clone()));
    }
    due.sort_by(|a, b| b.0.worth().total_cmp(&a.0.worth()));

    let allowance = Allowance::new(parallel().min(AT_ONCE), budget());
    // What the seals under way may still write.
    let writing = StdArc::new(AtomicU64::new(0));
    let mut running: tokio::task::JoinSet<bool> = tokio::task::JoinSet::new();
    let mut started: Vec<Arc<Table<DbStorageProvider>>> = Vec::new();
    for (cost, name, table) in due {
        if crate::shutdown::is_stopping() {
            break;
        }
        // A stop ends the wait too, so that the seals running are told.
        let admitted = tokio::select! {
            place = allowance.admit_until(cost.memory, until) => place,
            _ = crate::shutdown::stopping() => None,
        };
        let Some(place) = admitted else {
            break;
        };
        if !leaves_room(table.gate().dir(), writing.load(Ordering::Acquire).saturating_add(cost.snapshot)) {
            log::warn!("prepare: {name} is not snapshotted: too little of its disk would stay free");
            continue;
        }
        writing.fetch_add(cost.snapshot, Ordering::AcqRel);
        started.push(table.clone());
        let writing = writing.clone();
        running.spawn(async move {
            let _place = place;
            let outcome = seal_one(&table, cost, until).await;
            writing.fetch_sub(cost.snapshot, Ordering::AcqRel);
            matches!(outcome, SealOutcome::Published)
        });
    }
    let mut written = 0;
    let mut end = until;
    let mut told = false;
    loop {
        tokio::select! {
            done = running.join_next() => match done {
                None => break,
                Some(Ok(published)) => written += published as usize,
                Some(Err(e)) => log::error!("prepare: an index snapshot's task failed: {e}"),
            },
            _ = tokio::time::sleep_until(end) => {
                if told {
                    // Left to end by itself, never aborted: a seal dropped
                    // midway keeps its table's writers out.
                    running.detach_all();
                    break;
                }
                told = true;
                end = Instant::now() + CANCEL_GRACE;
                cancel(&started);
            }
            _ = crate::shutdown::stopping(), if !told => {
                told = true;
                end = Instant::now() + CANCEL_GRACE;
                cancel(&started);
            }
        }
    }
    written
}

fn cancel(tables: &[Arc<Table<DbStorageProvider>>]) {
    for table in tables {
        table.gate().word().cancel_seal();
    }
}

/// One table's snapshot while it is in use: the kind that steps aside for a
/// writer, up to [`TRIES`] times, then for a small one the kind writers wait
/// for.
async fn seal_one(table: &Table<DbStorageProvider>, cost: SealCost, until: Instant) -> SealOutcome {
    let mut last = SealOutcome::Skipped(Skip::Busy);
    for attempt in 1..=TRIES {
        last = table.seal_in_use(SealKind::Optional, HOLD_UP_PATIENCE).await;
        if !matches!(last, SealOutcome::Skipped(Skip::Busy | Skip::Cancelled | Skip::NotDirty)) {
            return last;
        }
        if Instant::now() >= until || crate::shutdown::is_stopping() {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(50 * attempt as u64)).await;
    }
    if cost.snapshot <= HOLD_UP_AT_MOST && Instant::now() < until && !crate::shutdown::is_stopping() {
        last = table.seal_in_use(SealKind::Mandatory, HOLD_UP_PATIENCE).await;
    }
    last
}

/// Whether `bytes` more in `dir` leave its disk above the write floor, or,
/// without one, above 1 GiB and a twentieth of it. A disk that cannot be
/// read is taken to have room, as every other write takes it.
fn leaves_room(dir: Option<&Path>, bytes: u64) -> bool {
    use crate::core::write_floor;
    let Some(dir) = dir.map(|d| d.to_string_lossy().into_owned()) else {
        return true;
    };
    let Some(free) = write_floor::available_bytes(&dir) else {
        return true;
    };
    let floor = match write_floor::stats() {
        Some((floor, ..)) => floor,
        None => LEAST_FREE.max(write_floor::total_bytes(&dir).unwrap_or(0) / 20),
    };
    free.saturating_sub(bytes) > floor
}

// ---------------------------------------------------------------------------
// The server's own hand-over
// ---------------------------------------------------------------------------

/// What this server serves, once it is open: a hand-over's watcher starts
/// before there is any.
static SERVING: Mutex<Option<Arc<DatabaseCatalog>>> = Mutex::new(None);

/// Names the databases a hand-over prepares.
pub fn serve(catalog: Arc<DatabaseCatalog>) {
    *SERVING.lock() = Some(catalog);
}

/// The databases this server serves, from [`serve`] to [`end`].
pub fn serving() -> Option<Arc<DatabaseCatalog>> {
    SERVING.lock().clone()
}

/// The other end of [`serve`], as the server stops: no preparation starts
/// any more, and one still running is waited for, up to `limit`, so that it
/// and the stop's own snapshots do not share the memory. A hand-over's
/// [`Held`] is waited for too: before it goes, the hand-over ends the new
/// process, which would otherwise find this one gone and serve though the
/// server was told to stop.
pub async fn end(limit: Duration) {
    drop(SERVING.lock().take());
    let until = Instant::now() + limit;
    while (RUNNING.load(Ordering::Acquire) || HOLDING.load(Ordering::Acquire)) && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether a hand-over has a [`Held`] it has not decided about.
static HOLDING: AtomicBool = AtomicBool::new(false);

/// A preparation that stands while this lives. A hand-over that gives up
/// drops it last, after it has ended the new process.
#[must_use = "dropping it gives the preparation up"]
pub struct Held(());

impl Held {
    /// The stop goes ahead: the preparation stands until the process ends.
    pub fn keep(self) {
        std::mem::forget(self);
        HOLDING.store(false, Ordering::Release);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        give_up();
        HOLDING.store(false, Ordering::Release);
    }
}

/// The one call of a hand-over, between the new process's word that it is
/// ready and the end of the sessions (module documentation). Never fails:
/// what could not be prepared is left to the stop.
pub async fn for_handover() -> Held {
    HOLDING.store(true, Ordering::Release);
    let held = Held(());
    let within = Duration::from_secs(handover_secs());
    let Some(catalog) = serving() else { return held };
    if within.is_zero() {
        return held;
    }
    let work = async {
        // One a statement asked for is let finish; this then finds little to
        // do.
        let until = Instant::now() + within;
        while RUNNING.load(Ordering::Acquire) && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let left = until.saturating_duration_since(Instant::now());
        // Past the drain that follows; `Held` ends it sooner.
        run(&catalog, left, left + STANDS).await
    };
    tokio::select! {
        done = work => match done {
            Ok(summary) => crate::handover::progress(&format!("prepared: {summary}")),
            Err(e) => crate::handover::progress(&format!("not prepared: {e}")),
        },
        _ = crate::shutdown::stopping() => {}
        // The steps keep to their time but for a moment to end in; a disk
        // that hangs must not keep the new process waiting for ever. The work
        // goes on as the task it is, and the stop waits for it as for one a
        // statement asked for.
        _ = tokio::time::sleep(within + CANCEL_GRACE * 5) => {
            crate::handover::progress("still preparing after its time; going on");
        }
    }
    held
}

#[cfg(test)]
#[path = "prepare_tests.rs"]
mod tests;
