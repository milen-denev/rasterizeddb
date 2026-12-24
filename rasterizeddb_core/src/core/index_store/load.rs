//! A table's B-tree, hash and path indexes at open: loaded from the
//! snapshot's INDEX sections when the open's proof passed, built from rows
//! otherwise (docs/persistent-indexes.md §4; slice B17).
//!
//! # Which it is
//!
//! [`plan`] decides at the open, from the proof and the setting
//! `index_snapshot.index_storage`:
//! - **load** when the setting is `snapshot` (the default), the proof
//!   passed, the table has indexes and every gin index among them is held
//!   in memory and is not a vector index ([`captures`]), and the snapshot
//!   holds one INDEX section per B-tree, hash or path index and one GIN
//!   section per gin index, ordinals `0..n` in `for_schema` order (phase 3:
//!   a GIN section is an INDEX section whose keys are the items' eight
//!   big-endian bytes);
//! - **build** otherwise, exactly as before B17.
//!
//! # The load
//!
//! Started by the open on a task of its own, single-flight per instance.
//! - **Correct whether or not a write lands during it.** The open (or a
//!   scan-only open's upgrade, phase 3 P5b-2b) raises the file set's
//!   [`LoadBarrier`] before it returns, and `gate::ticket` waits for the
//!   barrier on its slow path. On a word the proof found `Clean` every
//!   write's first ticket takes that slow path and waits. A scan-only
//!   instance's deferred load can run on a word that is already `Dirty` (a
//!   forget sweep or a vacuum tick wrote meanwhile, which adds no slot), and
//!   there a write's ticket takes the fast path and writes during the load.
//!   That is sound because a load is a union, never a replacement:
//!   `LiveIndex::load_sorted` (and `GinIndex`'s) adds the snapshot's entries
//!   beside whatever a write inserted and removes nothing; a paged index's
//!   adopted run goes in as the store's oldest (`PagedStore::adopt`, inserted
//!   at the front of the runs), and a paged lookup takes the union of every
//!   run and the delta, so the write's entries and the snapshot's are both
//!   found; and a load that fails clears the indexes and rebuilds them from the
//!   rows, which hold every write. The snapshot is a valid base after
//!   `DIRTY` (§4): its entries are a superset of the rows it was sealed over,
//!   and the open proved no slot was renumbered or added since.
//! - **Readers wait for it** up to `index_snapshot.load_wait_ms` (600), then
//!   scan (`Table::build_candidates`).
//! - **Loads queue** on one process-wide queue of
//!   `index_snapshot.max_concurrent_loads` slots, granted by rebuild cost
//!   (slots × indexes), the highest first: at startup every table and
//!   partition opens, and queues its load, before the first slot frees.
//! - **A load someone waits for goes first** (the priority bump, B18). A
//!   write whose first ticket meets a load not yet granted, or a reader
//!   about to wait for one, marks it urgent ([`LoadBarrier::bump`]); the
//!   next free slot goes to the earliest marked, ahead of every costlier
//!   load. Only the order changes: the slots stay `max_concurrent_loads`,
//!   and the write still waits for the load to finish, so nothing writes
//!   an index before its load installs and a load still meets exactly the
//!   snapshot (no union, no write let through).
//! - **A table that closes takes its queued load with it** ([`closed`]).
//!   A load left in the queue kept its table's files open and its gate
//!   alive, then ran for nobody, and the costliest went first: a process
//!   that opened and closed tables faster than it loaded them queued them by
//!   the ten thousand, ahead of the small loads of the tables still open.
//! - **Each section** is read alone against its crc32c
//!   ([`snapshot::read_section`]), decoded ([`index_section::decode`]) into
//!   a checked stream and installed by `LiveIndex::load_sorted` (hook C9),
//!   each index on its own thread from read to install, so a fast section
//!   installs while a slow one decodes; then, once every index has,
//!   `TableIndexes::set_ready_at(epoch)`.
//! - **Any error** (a read, a crc32c, a section's version or bytes, a
//!   refused stream, a missing or unexpected section) clears whatever was
//!   loaded, releases the barrier, and builds from rows as before
//!   (`build_indexes` under the open's `BuildToken`). The build is one pass
//!   for every index, so "unique and implicit first" (§4) has nothing to
//!   order: readiness is the table's, all at once.
//! - **Vouching** (§3 rule 2): a successful load vouches for the word when
//!   the open's FILTER load did and the word is still `Clean`; a failed one
//!   leaves it unvouched, so the next clean point rewrites the snapshot,
//!   and a version bump rebuilds once, then loads. A seal waits for a load
//!   in flight before it looks ([`super::seal::SealTarget::settle`]).
//!
//! # Superset
//!
//! A load either installs every captured entry of every index, or clears
//! whatever it installed and the build runs. `load_sorted` adds and removes nothing, so beside a
//! write it is the union (B16), though writes wait. The captured stream
//! carries a presence bit only for a slot whose entries it carries (C3 reads
//! the bits before the sweep, B17), so a loaded index holds no slot it
//! cannot find.

use std::cmp::Reverse;
use std::future::Future;
use std::io;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use super::file_gate::{FileGate, blocking};
use super::gate::{BuildToken, Proof};
use super::gate_word::GateState;
use super::index_section;
use super::open_proof::Proven;
use super::snapshot::{self, SectionEntry, SectionKind};
use super::snapshot_file::{PIECE, SectionSink};
use crate::core::index::TableIndexes;
use crate::core::index::sorted::{Sorted, SortedReject};

/// The settings of the load (`index_snapshot.*`), process-wide, changed by
/// `SET CONFIG index_snapshot.<key> = …` and the server's flags.
pub mod settings {
    use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
    use std::time::Duration;

    /// What an open does with a snapshot's INDEX sections, and whether a
    /// seal writes them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum IndexStorage {
        /// Indexes are rebuilt from rows at every open; seals write FILTER
        /// only. The default until 2026-12-07.
        Rebuild,
        /// Seals write an INDEX section per B-tree, hash and path index, and
        /// an open whose proof passes loads them. The default since
        /// 2026-12-07 (owner's Q3, sharding plan D5): a table larger than
        /// the memory it may use never finished its rebuild at open.
        Snapshot,
    }

    impl IndexStorage {
        pub fn parse(s: &str) -> Option<IndexStorage> {
            match s.trim().trim_matches('\'').to_ascii_lowercase().as_str() {
                "rebuild" => Some(IndexStorage::Rebuild),
                "snapshot" => Some(IndexStorage::Snapshot),
                _ => None,
            }
        }

        pub fn name(self) -> &'static str {
            match self {
                IndexStorage::Rebuild => "rebuild",
                IndexStorage::Snapshot => "snapshot",
            }
        }
    }

    static STORAGE: AtomicU8 = AtomicU8::new(IndexStorage::Snapshot as u8);
    static MAX_CONCURRENT_LOADS: AtomicU64 = AtomicU64::new(0);
    static LOAD_WAIT_MS: AtomicU64 = AtomicU64::new(600);
    static PRIORITY_BUMP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

    /// `index_snapshot.index_storage`: `snapshot` (the default) or
    /// `rebuild`.
    pub fn index_storage() -> IndexStorage {
        match STORAGE.load(Ordering::Relaxed) {
            0 => IndexStorage::Rebuild,
            _ => IndexStorage::Snapshot,
        }
    }

    pub fn set_index_storage(s: IndexStorage) {
        STORAGE.store(s as u8, Ordering::Relaxed);
    }

    /// The setting for a file set in `dir`: the process's, or a test's
    /// override for its directory.
    pub fn index_storage_for(dir: Option<&std::path::Path>) -> IndexStorage {
        #[cfg(test)]
        if let Some(d) = dir
            && let Some(s) = super::storage_override::get(d)
        {
            return s;
        }
        let _ = dir;
        index_storage()
    }

    /// [`index_storage_for`] for the file set `stem`: a key/value table has
    /// no directory, so a test's override can name its stem's prefix
    /// instead (`storage_override::set_stem`).
    pub fn index_storage_of(dir: Option<&std::path::Path>, stem: &str) -> IndexStorage {
        #[cfg(test)]
        if let Some(s) = super::storage_override::get_stem(stem) {
            return s;
        }
        let _ = stem;
        index_storage_for(dir)
    }

    /// The cores this process may use, asked once: the answer is read from the
    /// cgroup's files, and an open asks once per index and section.
    pub fn cores() -> usize {
        static CORES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *CORES.get_or_init(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
    }

    /// How many loads run at once, process-wide. 0 (unset) is half the
    /// cores, at least two.
    pub fn max_concurrent_loads() -> usize {
        match MAX_CONCURRENT_LOADS.load(Ordering::Relaxed) {
            0 => (cores() / 2).max(2),
            n => n as usize,
        }
    }

    pub fn set_max_concurrent_loads(n: u64) {
        MAX_CONCURRENT_LOADS.store(n, Ordering::Relaxed);
        super::regrant();
    }

    /// How long a reader waits for a load in flight before it scans.
    pub fn load_wait() -> Duration {
        Duration::from_millis(LOAD_WAIT_MS.load(Ordering::Relaxed))
    }

    pub fn set_load_wait_ms(ms: u64) {
        LOAD_WAIT_MS.store(ms, Ordering::Relaxed);
    }

    /// Whether a load someone waits for is moved to the front of the queue
    /// (the module documentation's priority bump). On; turned off only to
    /// measure what it saves (`examples/index_rebuild_bench.rs`).
    pub fn priority_bump() -> bool {
        PRIORITY_BUMP.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn set_priority_bump(on: bool) {
        PRIORITY_BUMP.store(on, Ordering::Relaxed);
    }
}

/// Test-only: `index_storage` for tables under one directory, so a test can
/// load snapshots without changing what every other test runs under.
#[cfg(test)]
pub(crate) mod storage_override {
    use std::path::{Path, PathBuf};

    use parking_lot::Mutex;

    use super::settings::IndexStorage;

    static OVERRIDES: Mutex<Vec<(PathBuf, IndexStorage)>> = Mutex::new(Vec::new());

    /// Removes the override when dropped.
    pub(crate) struct Guard(PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            OVERRIDES.lock().retain(|(d, _)| *d != self.0);
        }
    }

    pub(crate) fn set(dir: &Path, s: IndexStorage) -> Guard {
        OVERRIDES.lock().push((dir.to_path_buf(), s));
        Guard(dir.to_path_buf())
    }

    pub(super) fn get(dir: &Path) -> Option<IndexStorage> {
        OVERRIDES.lock().iter().find(|(d, _)| dir.starts_with(d)).map(|(_, s)| *s)
    }

    static STEMS: Mutex<Vec<(String, IndexStorage)>> = Mutex::new(Vec::new());

    /// Removes a stem override when dropped.
    pub(crate) struct StemGuard(String);

    impl Drop for StemGuard {
        fn drop(&mut self) {
            STEMS.lock().retain(|(p, _)| *p != self.0);
        }
    }

    /// `index_storage` for every file set whose stem starts with `prefix`.
    pub(crate) fn set_stem(prefix: &str, s: IndexStorage) -> StemGuard {
        STEMS.lock().push((prefix.to_string(), s));
        StemGuard(prefix.to_string())
    }

    pub(super) fn get_stem(stem: &str) -> Option<IndexStorage> {
        STEMS.lock().iter().find(|(p, _)| stem.starts_with(p.as_str())).map(|(_, s)| *s)
    }
}

// ---------------------------------------------------------------------------
// Counters
// ---------------------------------------------------------------------------

static LOADED_TOTAL: AtomicU64 = AtomicU64::new(0);
static BUILT_TOTAL: AtomicU64 = AtomicU64::new(0);
static FAILED_TOTAL: AtomicU64 = AtomicU64::new(0);
static DELTA_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Loads that extended a crashed table's snapshot with the slots after it
/// (`open_proof`'s "A crash delta"), each also counted in [`loaded_total`].
pub fn delta_total() -> u64 {
    DELTA_TOTAL.load(Ordering::Relaxed)
}
static BUMPED_TOTAL: AtomicU64 = AtomicU64::new(0);

/// `rdb_index_snapshot_index_loads_total`: opens whose indexes were loaded
/// from INDEX sections.
pub fn loaded_total() -> u64 {
    LOADED_TOTAL.load(Ordering::Relaxed)
}

/// `rdb_index_builds_total`: opens whose indexes were built from rows (no
/// snapshot to load, or a load that failed).
pub fn built_total() -> u64 {
    BUILT_TOTAL.load(Ordering::Relaxed)
}

/// `rdb_index_snapshot_load_failed_total`: loads that fell back to a build.
pub fn failed_total() -> u64 {
    FAILED_TOTAL.load(Ordering::Relaxed)
}

/// `rdb_index_snapshot_load_bumped_total`: loads moved to the front of the
/// queue because a write or a reader waited for them.
pub fn bumped_total() -> u64 {
    BUMPED_TOTAL.load(Ordering::Relaxed)
}

/// How an instance's indexes came to be, for tests and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Nothing yet: a load or a build is under way (or the table has none).
    Pending,
    /// Loaded from the snapshot's INDEX sections.
    Loaded,
    /// Built from rows: nothing to load.
    Built,
    /// Built from rows after a load failed.
    FellBack,
    /// Loaded from a crash delta's sections, then the slots after the
    /// capture indexed from their rows: not vouched.
    Extended,
}

impl Origin {
    pub fn of(v: u8) -> Origin {
        match v {
            1 => Origin::Loaded,
            2 => Origin::Built,
            3 => Origin::FellBack,
            4 => Origin::Extended,
            _ => Origin::Pending,
        }
    }
}

// ---------------------------------------------------------------------------
// The barrier writes and readers wait at
// ---------------------------------------------------------------------------

/// A file set's loads in flight. Writes wait for none to be left before
/// their first ticket's slow path (`gate::ticket`); readers wait up to
/// `load_wait`. Shared by the gates a RENAME or MOVE carries the word to.
#[derive(Debug, Default)]
pub struct LoadBarrier {
    inflight: AtomicUsize,
    done: tokio::sync::Notify,
    /// 0, or the order in which a waiter marked this file set's queued load
    /// urgent ([`LoadBarrier::bump`]): the queue grants the lowest first,
    /// ahead of every unmarked load. Cleared when the load is granted and
    /// when the last load ends.
    urgent: AtomicU64,
}

/// The order of bumps, process-wide: the earliest marked is granted first.
static BUMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// One load in flight on a [`LoadBarrier`]; released on drop, on every path
/// (a panic included), so nothing waits on a load that is gone.
#[derive(Debug)]
pub struct LoadGuard(StdArc<LoadBarrier>);

impl Drop for LoadGuard {
    fn drop(&mut self) {
        if self.0.inflight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.urgent.store(0, Ordering::Release);
            self.0.done.notify_waiters();
        }
    }
}

impl LoadBarrier {
    /// A load starts: raised before the open returns.
    pub fn raise(self: &StdArc<Self>) -> LoadGuard {
        self.inflight.fetch_add(1, Ordering::AcqRel);
        LoadGuard(self.clone())
    }

    /// Whether a load is in flight.
    pub fn loading(&self) -> bool {
        self.inflight.load(Ordering::Acquire) > 0
    }

    /// Waits until no load is in flight.
    pub async fn settled(&self) {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.loading() {
                return;
            }
            notified.await;
        }
    }

    /// A reader about to wait: marks a load still queued urgent, then waits
    /// until no load is in flight, up to `limit`. Whether none is.
    pub async fn settled_within(&self, limit: Duration) -> bool {
        if !self.loading() {
            return true;
        }
        self.bump();
        tokio::time::timeout(limit, self.settled()).await.is_ok()
    }

    /// A write's first ticket: marks a load still queued urgent, then waits
    /// until no load is in flight (`gate::ticket`, before its slow path).
    pub async fn settled_for_write(&self) {
        if self.loading() {
            self.bump();
        }
        self.settled().await
    }

    /// Marks this file set's load urgent, if one is in flight: when it is
    /// still queued, the next free slot is its, ahead of every costlier
    /// load (the module documentation's priority bump). A load already
    /// running is unaffected. The earliest marked goes first among several.
    pub fn bump(&self) {
        if !settings::priority_bump() || !self.loading() {
            return;
        }
        let seq = BUMP_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
        if self.urgent.compare_exchange(0, seq, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            BUMPED_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Whether a waiter marked the load in flight urgent and it has not been
    /// granted yet. For tests and diagnostics.
    pub fn bumped(&self) -> bool {
        self.urgent.load(Ordering::Acquire) != 0
    }
}

// ---------------------------------------------------------------------------
// The queue loads take a slot on
// ---------------------------------------------------------------------------

struct Waiter {
    cost: u64,
    seq: u64,
    /// The load's file set barrier, which a waiting write or reader marks
    /// urgent; `None` for an audit's scratch build, which nobody waits for.
    barrier: Option<StdArc<LoadBarrier>>,
    /// Set once the load's instance is closed ([`closed`]): the waiter leaves
    /// the queue. `None` for an audit, which looks for itself once granted.
    closed: Option<StdArc<AtomicBool>>,
    grant: tokio::sync::oneshot::Sender<()>,
}

impl Waiter {
    fn closed(&self) -> bool {
        self.closed.as_ref().is_some_and(|c| c.load(Ordering::Acquire))
    }

    /// The order slots are granted in, highest first: a load marked urgent
    /// before any other (the earliest marked first); then the costliest;
    /// among equals, the first to queue.
    fn rank(&self) -> (bool, Reverse<u64>, u64, Reverse<u64>) {
        let urgent = self.barrier.as_ref().map_or(0, |b| b.urgent.load(Ordering::Acquire));
        (urgent != 0, Reverse(urgent), self.cost, Reverse(self.seq))
    }
}

struct Queue {
    running: usize,
    seq: u64,
    /// Ranked at each grant, since a waiter's urgency changes while it
    /// waits. Few at a time (the opens that queued), so a vector.
    waiting: Vec<Waiter>,
}

/// A queue of loads: at most `limit()` hold a slot at once; a freed slot
/// goes to the waiter a write or a reader marked urgent first, else to the
/// costliest.
pub(crate) struct LoadQueue {
    inner: Mutex<Queue>,
    limit: fn() -> usize,
    /// The most that ever held a slot at once.
    peak: AtomicUsize,
}

/// The process's queue, sized by `index_snapshot.max_concurrent_loads`.
static QUEUE: LoadQueue = LoadQueue::new(settings::max_concurrent_loads);

impl LoadQueue {
    pub(crate) const fn new(limit: fn() -> usize) -> LoadQueue {
        LoadQueue {
            inner: Mutex::new(Queue {
                running: 0,
                seq: 0,
                waiting: Vec::new(),
            }),
            limit,
            peak: AtomicUsize::new(0),
        }
    }

    /// Grants free slots to the highest-ranked waiters ([`Waiter::rank`]).
    /// A waiter whose load was dropped meanwhile is skipped.
    fn grant_locked(&self, q: &mut Queue) {
        let limit = (self.limit)().max(1);
        while q.running < limit {
            let Some(best) = (0..q.waiting.len()).max_by_key(|&i| q.waiting[i].rank()) else { break };
            let w = q.waiting.swap_remove(best);
            if let Some(b) = &w.barrier {
                b.urgent.store(0, Ordering::Release);
            }
            if w.grant.send(()).is_ok() {
                q.running += 1;
                self.peak.fetch_max(q.running, Ordering::Relaxed);
            }
        }
    }

    /// Drops the waiters whose instance has closed; each wakes to `None`.
    fn forget_closed(&self) {
        self.inner.lock().waiting.retain(|w| !w.closed());
    }

    /// How many wait for a slot.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.inner.lock().waiting.len()
    }

    fn regrant(&self) {
        self.grant_locked(&mut self.inner.lock());
    }

    /// Waits for a slot; `cost` orders the waiters. Nobody can mark it
    /// urgent.
    pub(crate) async fn admit(&self, cost: u64) -> Slot<'_> {
        self.admit_with(cost, None, None).await.expect("only a closed table's wait ends without a slot")
    }

    /// Waits for a slot for the load behind `barrier`: `cost` orders the
    /// waiters, and a write or a reader waiting on `barrier` moves it to
    /// the front ([`LoadBarrier::bump`]). `None` once `closed` is set: the
    /// instance is gone, and nobody needs its load.
    pub(crate) async fn admit_load(
        &self,
        cost: u64,
        barrier: StdArc<LoadBarrier>,
        closed: StdArc<AtomicBool>,
    ) -> Option<Slot<'_>> {
        self.admit_with(cost, Some(barrier), Some(closed)).await
    }

    async fn admit_with(
        &self,
        cost: u64,
        barrier: Option<StdArc<LoadBarrier>>,
        closed: Option<StdArc<AtomicBool>>,
    ) -> Option<Slot<'_>> {
        let rx = {
            let mut q = self.inner.lock();
            // Looked at under the lock `forget_closed` takes after the flag
            // is set: either it is seen here, or the waiter is there to drop.
            if closed.as_ref().is_some_and(|c| c.load(Ordering::Acquire)) {
                return None;
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            q.seq += 1;
            let seq = q.seq;
            q.waiting.push(Waiter {
                cost,
                seq,
                barrier,
                closed,
                grant: tx,
            });
            self.grant_locked(&mut q);
            rx
        };
        // A load dropped while it waits (its runtime ending) must not keep
        // a slot it was granted and never saw.
        let mut pending = Pending { queue: self, rx: Some(rx) };
        let granted = pending.rx.as_mut().expect("set above").await;
        pending.rx = None;
        match granted {
            Ok(()) => Some(Slot(self)),
            // The queue drops a sender unsent only for a closed instance.
            Err(_) => None,
        }
    }

    fn release(&self) {
        let mut q = self.inner.lock();
        q.running -= 1;
        self.grant_locked(&mut q);
    }

    /// The most that held a slot at once since the last call.
    #[cfg(test)]
    pub(crate) fn peak_and_reset(&self) -> usize {
        self.peak.swap(0, Ordering::Relaxed)
    }
}

/// Re-reads the limit after `max_concurrent_loads` changed.
fn regrant() {
    QUEUE.regrant();
}

/// The instance behind `flag`, of the file set of `gate`, is closed: its
/// load, if one is still queued, leaves the queue, and lets go of the files
/// and the gate it held. One already running finishes.
pub(crate) fn closed(gate: &FileGate, flag: &AtomicBool) {
    flag.store(true, Ordering::Release);
    if !gate.loads().loading() {
        return;
    }
    QUEUE.forget_closed();
    #[cfg(test)]
    if let Some(queue) = gate.dir().and_then(hooks::queue_for) {
        queue.forget_closed();
    }
}

/// A slot on the process's queue for an audit's scratch build (B18): the
/// scratch copy doubles a table's index memory while it runs, so it counts
/// against `max_concurrent_loads` as a load does. Lowest priority: no
/// write or reader waits for an audit.
pub(crate) async fn admit_audit() -> Slot<'static> {
    QUEUE.admit(0).await
}

/// A slot on a queue, given back on drop.
pub(crate) struct Slot<'a>(&'a LoadQueue);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// A wait for a slot. Dropped before it saw its grant, it closes the
/// channel, so no grant comes later, and gives back one that came already.
struct Pending<'a> {
    queue: &'a LoadQueue,
    rx: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if let Some(mut rx) = self.rx.take() {
            rx.close();
            if rx.try_recv().is_ok() {
                self.queue.release();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The plan and the load
// ---------------------------------------------------------------------------

/// What the open decided.
pub enum Plan {
    /// Load these INDEX sections from the snapshot at `path`, entry per
    /// index ordinal, and these GIN sections, entry per gin ordinal.
    Load {
        source: snapshot::SnapshotSource,
        sections: Vec<SectionEntry>,
        gin: Vec<SectionEntry>,
        /// A crash delta's base (`open_proof`'s module documentation): the
        /// slots from here on are indexed from their rows after the load.
        delta_from: Option<u64>,
    },
    /// Build from rows.
    Build,
    /// Build from rows; a snapshot was proven, but its INDEX sections are
    /// not what this open would load (none, or another set).
    BuildInstead(&'static str),
}

/// Whether a seal of `indexes` writes INDEX and GIN sections, and an open
/// loads them, under `storage`: B-tree, hash and path indexes, and gin
/// indexes held in memory. A vector (ANN) gin index is its graph, which
/// `load_sorted` refuses, and a paged gin index has no sealed run to name,
/// so a table with either rebuilds all its indexes at open, as before
/// phase 3.
pub fn captures(indexes: &TableIndexes, storage: settings::IndexStorage) -> bool {
    // A paged B-tree, hash or path index (docs/disk-indexes.md) is captured
    // too: its section names a sealed run rather than holding the entries
    // (`LiveIndex::seal_run`).
    storage == settings::IndexStorage::Snapshot
        && !(indexes.list.is_empty() && indexes.gin.is_empty())
        && indexes.gin.iter().all(|g| gin_loads(g))
}

/// Whether a gin index is one a GIN section can hold (`captures`).
fn gin_loads(g: &crate::core::index::gin::GinIndex) -> bool {
    // A `search_text` column's index also keeps a lexicon, in a file of its
    // own: without that file the lists alone would answer no corrected word.
    !g.is_paged() && !g.text.as_ref().is_some_and(|t| t.ann) && g.lexicon_restored()
}

/// The open's decision (module documentation). `proven` is the proof's
/// result, `None` when it rejected the snapshot.
pub fn plan(indexes: &TableIndexes, storage: settings::IndexStorage, proven: Option<&Proven>) -> Plan {
    let Some(p) = proven else {
        return Plan::Build;
    };
    if !captures(indexes, storage) {
        return Plan::Build;
    }
    if p.index.is_empty() && p.gin.is_empty() {
        return Plan::BuildInstead("the snapshot has no INDEX sections");
    }
    let n_gin = indexes.gin.len();
    let mut gin = Vec::with_capacity(n_gin);
    for ordinal in 0..n_gin {
        match p.gin.iter().find(|e| e.ordinal as usize == ordinal) {
            Some(e) => gin.push(*e),
            None => return Plan::BuildInstead("a GIN section is missing"),
        }
    }
    if p.gin.len() != n_gin {
        return Plan::BuildInstead("the snapshot has more GIN sections than gin indexes");
    }
    let n = indexes.list.len();
    let mut sections = Vec::with_capacity(n);
    for ordinal in 0..n {
        match p.index.iter().find(|e| e.kind == SectionKind::Index && e.ordinal as usize == ordinal) {
            Some(e) => sections.push(*e),
            None => return Plan::BuildInstead("an INDEX section is missing"),
        }
    }
    if p.index.len() != n {
        return Plan::BuildInstead("the snapshot has more INDEX sections than indexes");
    }
    Plan::Load {
        source: p.source.clone(),
        sections,
        gin,
        delta_from: p.delta_from,
    }
}

/// One instance's indexes at open, and what their load reports to.
pub struct OpenIndexes {
    /// The physical name, for logs.
    pub name: String,
    pub indexes: StdArc<TableIndexes>,
    /// `indexes.epoch()` at open: readiness only if no renumbering began or
    /// ended since.
    pub epoch: u64,
    /// The proven slot count: what a section's slots must stay below.
    pub n_slots: u64,
    pub gate: StdArc<FileGate>,
    /// Raised at the open for a load; `None` for a build.
    pub barrier: Option<LoadGuard>,
    /// Whether a successful load may vouch for the word (the open's FILTER
    /// load did, and covered every slot).
    pub vouch: bool,
    /// Set when the snapshot this instance stands on holds its INDEX
    /// sections (the seal's "already clean" asks it, §3 rule 2).
    pub sections_in_snapshot: StdArc<AtomicBool>,
    /// [`Origin`], as a byte.
    pub origin: StdArc<AtomicU8>,
    /// Set once the instance is closed ([`closed`]).
    pub closed: StdArc<AtomicBool>,
}

/// Why a load did not install.
#[derive(Debug)]
enum LoadError {
    Read(u16, io::Error),
    /// A paged index's sealed run could not be adopted.
    Run(u16, String),
    Section(u16, index_section::SectionError),
    Refused(u16, crate::core::index::sorted::SortedReject),
    Renumbered,
    /// A crash delta's slots could not be indexed from their rows.
    Delta(String),
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LoadError::Read(i, e) => write!(f, "INDEX section {i} could not be read: {e}"),
            LoadError::Run(i, e) => write!(f, "INDEX section {i}'s sealed run: {e}"),
            LoadError::Section(i, e) => write!(f, "INDEX section {i}: {e}"),
            LoadError::Refused(i, r) => write!(f, "INDEX section {i} was refused by its index: {r:?}"),
            LoadError::Renumbered => write!(f, "a renumbering began or ended during the load"),
            LoadError::Delta(e) => write!(f, "the slots after the snapshot could not be indexed: {e}"),
        }
    }
}

/// Test-only hooks into a load: hold it before it reads (to watch readers
/// and writers wait), and write sections under another version (to play
/// an older binary's snapshot).
#[cfg(test)]
pub(crate) mod hooks {
    use std::path::{Path, PathBuf};

    use parking_lot::Mutex;

    static HELD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
    static VERSION: Mutex<Vec<(PathBuf, u16)>> = Mutex::new(Vec::new());
    static QUEUES: Mutex<Vec<(PathBuf, &'static super::LoadQueue)>> = Mutex::new(Vec::new());
    static GRANTS: Mutex<Vec<(PathBuf, String)>> = Mutex::new(Vec::new());

    /// Loads of file sets under `dir` queue on `queue` instead of the
    /// process's, while this lives; each grant is logged ([`grants`]).
    pub(crate) struct Queue(PathBuf);

    impl Drop for Queue {
        fn drop(&mut self) {
            QUEUES.lock().retain(|(d, _)| *d != self.0);
            GRANTS.lock().retain(|(d, _)| !d.starts_with(&self.0));
        }
    }

    pub(crate) fn queue(dir: &Path, queue: &'static super::LoadQueue) -> Queue {
        QUEUES.lock().push((dir.to_path_buf(), queue));
        Queue(dir.to_path_buf())
    }

    pub(super) fn queue_for(dir: &Path) -> Option<&'static super::LoadQueue> {
        QUEUES.lock().iter().find(|(d, _)| dir.starts_with(d)).map(|(_, q)| *q)
    }

    pub(super) fn note_grant(dir: &Path, name: &str) {
        if QUEUES.lock().iter().any(|(d, _)| dir.starts_with(d)) {
            GRANTS.lock().push((dir.to_path_buf(), name.to_string()));
        }
    }

    /// The loads under `dir` granted a slot so far, in order.
    pub(crate) fn grants(dir: &Path) -> Vec<String> {
        GRANTS.lock().iter().filter(|(d, _)| d.starts_with(dir)).map(|(_, n)| n.clone()).collect()
    }

    /// Loads of file sets under `dir` wait while this lives.
    pub(crate) struct Hold(PathBuf);

    impl Drop for Hold {
        fn drop(&mut self) {
            HELD.lock().retain(|d| *d != self.0);
        }
    }

    pub(crate) fn hold(dir: &Path) -> Hold {
        HELD.lock().push(dir.to_path_buf());
        Hold(dir.to_path_buf())
    }

    pub(super) fn held(dir: &Path) -> bool {
        HELD.lock().iter().any(|d| dir.starts_with(d))
    }

    /// Seals of file sets under `dir` write sections claiming `ver`.
    pub(crate) struct Version(PathBuf);

    impl Drop for Version {
        fn drop(&mut self) {
            VERSION.lock().retain(|(d, _)| *d != self.0);
        }
    }

    pub(crate) fn write_version(dir: &Path, ver: u16) -> Version {
        VERSION.lock().push((dir.to_path_buf(), ver));
        Version(dir.to_path_buf())
    }

    /// A version 2 section's bytes as `ver` would carry them: version 1's
    /// are version 2's without the chunk table (what a binary before 2
    /// wrote); any other is the version field alone changed.
    pub(super) fn as_version(mut bytes: Vec<u8>, ver: u16) -> Vec<u8> {
        if ver == 1 && bytes.len() >= 4 {
            let table = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().expect("four bytes")) as usize;
            bytes.truncate(bytes.len() - 4 - table);
        }
        bytes[..2].copy_from_slice(&ver.to_le_bytes());
        bytes
    }

    pub(super) fn version(dir: &Path) -> Option<u16> {
        VERSION.lock().iter().find(|(d, _)| dir.starts_with(d)).map(|(_, v)| *v)
    }
}

/// One INDEX section, decoded: entries for an index to load, or a paged
/// index's reference to its sealed run.
enum Decoded {
    Stream(crate::core::index::sorted::SortedLoad<crate::core::index::KeyBuf>),
    RunRef(Vec<u8>),
}

/// Reads, decodes and installs every section, each index on a thread of its
/// own from its read to its install: the indexes are independent, so one
/// whose section decodes fast installs while a slower one is still decoding.
/// An error anywhere fails the whole load, once every thread has stopped,
/// and the caller clears what the others installed (`TableIndexes::clear`)
/// before it rebuilds; nothing is ready until `set_ready_at`, so no reader
/// meets a partly loaded set. Returns the longest read and decode, and the
/// longest install, of any one index.
fn load_now(
    o: &OpenIndexes,
    source: &snapshot::SnapshotSource,
    sections: &[SectionEntry],
    gin: &[SectionEntry],
    proof: Proof<'_>,
) -> Result<(Duration, Duration), LoadError> {
    let n_slots = o.n_slots;
    let decode_one = |e: &SectionEntry| -> Result<_, LoadError> {
        let at = std::time::Instant::now();
        let bytes = source.read_section(e).map_err(|err| LoadError::Read(e.ordinal, err))?;
        let read = at.elapsed();
        // A paged index's run reference is checked by the index that takes
        // it; an in-memory index meets it as a version it refuses, below.
        if bytes.starts_with(crate::core::index::paged::RUN_REF_MAGIC) {
            return Ok(Decoded::RunRef(bytes));
        }
        let stream = index_section::decode(&bytes, n_slots).map_err(|err| LoadError::Section(e.ordinal, err))?;
        log::debug!(
            "{}: INDEX section {} ({} bytes): read and checked {:.3} s, decoded {:.3} s",
            o.name,
            e.ordinal,
            e.len,
            read.as_secs_f64(),
            (at.elapsed() - read).as_secs_f64()
        );
        Ok(Decoded::Stream(stream))
    };
    let one = |ix: &crate::core::index::LiveIndex, e: &SectionEntry| -> Result<(Duration, Duration), LoadError> {
        let at = std::time::Instant::now();
        let stream = decode_one(e)?;
        let decoded = at.elapsed();
        let loaded = match stream {
            Decoded::Stream(stream) => ix.load_sorted(proof, stream).map_err(|r| LoadError::Refused(e.ordinal, r)),
            Decoded::RunRef(bytes) => ix.adopt_run(proof, &bytes, n_slots).map_err(|r| LoadError::Run(e.ordinal, r)),
        };
        let installed = at.elapsed() - decoded;
        log::debug!("{}: index {} installed in {:.3} s", o.name, ix.decl.name, installed.as_secs_f64());
        loaded.map(|()| (decoded, installed))
    };
    // A gin index's section is an INDEX section of eight-byte keys, each an
    // item's big-endian bytes (`capture_sections`).
    let one_gin = |g: &crate::core::index::gin::GinIndex, e: &SectionEntry| -> Result<(Duration, Duration), LoadError> {
        let at = std::time::Instant::now();
        let bytes = source.read_section(e).map_err(|err| LoadError::Read(e.ordinal, err))?;
        let stream = index_section::decode(&bytes, n_slots)
            .map_err(|err| LoadError::Section(e.ordinal, err))?
            .into_items()
            .map_err(|r| LoadError::Refused(e.ordinal, r))?;
        let decoded = at.elapsed();
        let loaded = g.load_sorted(proof, stream).map_err(|r| LoadError::Refused(e.ordinal, r));
        let installed = at.elapsed() - decoded;
        log::debug!("{}: gin index {} installed in {:.3} s", o.name, g.decl.name, installed.as_secs_f64());
        loaded.map(|()| (decoded, installed))
    };
    let results: Vec<Result<(Duration, Duration), LoadError>> = std::thread::scope(|scope| {
        let mut handles: Vec<_> = o
            .indexes
            .list
            .iter()
            .zip(sections)
            .map(|(ix, e)| scope.spawn(move || one(ix, e)))
            .collect();
        handles.extend(o.indexes.gin.iter().zip(gin).map(|(g, e)| scope.spawn(move || one_gin(g, e))));
        handles.into_iter().map(|h| h.join().expect("an index load panicked")).collect()
    });
    let mut longest = (Duration::ZERO, Duration::ZERO);
    for r in results {
        let (decoded, installed) = r?;
        longest = (longest.0.max(decoded), longest.1.max(installed));
    }
    Ok(longest)
}

/// Gives back to the OS what a big load freed. The load decodes and
/// installs on worker threads, and glibc keeps what a thread frees in that
/// thread's arena: the sections' bytes, the hash index's dealt buckets, the
/// runs a hash index was filled from. That held a 1.5M-row table's process
/// at ~550 MiB after its load, against ~375 MiB when the load ran on one
/// thread (docs/persistent-indexes.md §4). `malloc_trim` walks every arena;
/// it runs on a thread of its own, after the barrier is down, and at most
/// one at a time, as a startup loads every table at once.
fn release_load_memory(n_slots: u64) {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        static TRIMMING: AtomicBool = AtomicBool::new(false);
        // Below a chunk the load ran on one thread, in its own arena.
        if n_slots < index_section::CHUNK_ENTRIES || TRIMMING.swap(true, Ordering::AcqRel) {
            return;
        }
        let spawned = std::thread::Builder::new().name("rdb-load-trim".into()).spawn(|| {
            crate::release_freed_memory();
            TRIMMING.store(false, Ordering::Release);
        });
        if spawned.is_err() {
            TRIMMING.store(false, Ordering::Release);
        }
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    let _ = n_slots;
}

/// The indexes of one instance at open: loaded, or built by `rebuild`
/// (module documentation). Runs on the open's task; `build` is the open's
/// token. `rebuild(from)` indexes every slot from `from` on from its row:
/// 0 for a build, a crash delta's base after a load.
pub async fn open_indexes<F, Fut>(build: &BuildToken, mut o: OpenIndexes, plan: Plan, rebuild: F)
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = io::Result<u64>>,
{
    let proof = Proof::from(build);
    let fell_back = match plan {
        Plan::Build => false,
        Plan::BuildInstead(why) => {
            log::info!("{}: the index snapshot's sections are not loaded ({why}); rebuilding", o.name);
            false
        }
        Plan::Load {
            source,
            sections,
            gin,
            delta_from,
        } => {
            let cost = o.n_slots.saturating_mul(o.indexes.len() as u64);
            #[cfg(test)]
            let queue = o.gate.dir().and_then(hooks::queue_for).unwrap_or(&QUEUE);
            #[cfg(not(test))]
            let queue = &QUEUE;
            let Some(slot) = queue.admit_load(cost, o.gate.loads().clone(), o.closed.clone()).await else {
                log::debug!("{}: closed before its index snapshot loaded", o.name);
                return;
            };
            #[cfg(test)]
            if let Some(dir) = o.gate.dir() {
                hooks::note_grant(dir, &o.name);
                while hooks::held(dir) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
            let started = std::time::Instant::now();
            let mut loaded = blocking(|| load_now(&o, &source, &sections, &gin, proof));
            drop(slot);
            // A crash delta: the slots after the capture, from their rows,
            // before the indexes read as ready. A write landing meanwhile
            // inserts its own entries, as during a build; the union is a
            // superset either way.
            let mut extended = 0;
            if loaded.is_ok()
                && let Some(from) = delta_from
            {
                match rebuild(from).await {
                    Ok(n) => extended = n,
                    Err(e) => loaded = Err(LoadError::Delta(e.to_string())),
                }
            }
            if loaded.is_ok() && !o.indexes.set_ready_at(proof, o.epoch) {
                loaded = Err(LoadError::Renumbered);
            }
            match loaded {
                Ok((decoded, installed)) => {
                    LOADED_TOTAL.fetch_add(1, Ordering::Relaxed);
                    if delta_from.is_some() {
                        DELTA_TOTAL.fetch_add(1, Ordering::Relaxed);
                        log::info!(
                            "{}: the index snapshot was extended after a crash: {} row(s) after slot {} indexed",
                            o.name,
                            extended,
                            delta_from.unwrap_or(0)
                        );
                    }
                    o.sections_in_snapshot.store(true, Ordering::Release);
                    o.origin.store(if delta_from.is_some() { 4 } else { 1 }, Ordering::Release);
                    if o.vouch && delta_from.is_none() && o.gate.state() == GateState::Clean {
                        o.gate.set_vouched(true);
                    }
                    log::info!(
                        "{}: loaded {} index(es) from the snapshot over {} slots in {:.3} s (longest read and \
                         decode {:.3} s, longest install {:.3} s); no rebuild",
                        o.name,
                        o.indexes.len(),
                        o.n_slots,
                        started.elapsed().as_secs_f64(),
                        decoded.as_secs_f64(),
                        installed.as_secs_f64()
                    );
                    drop(o.barrier.take());
                    release_load_memory(o.n_slots);
                    return;
                }
                Err(e) => {
                    FAILED_TOTAL.fetch_add(1, Ordering::Relaxed);
                    log::warn!("{}: the index snapshot did not load ({e}); rebuilding from rows", o.name);
                    // Nothing a load installed is kept: the build below
                    // starts from empty indexes and reads every row, so a
                    // write that landed during the load (a deferred load on
                    // a `Dirty` word, module docs) is rebuilt with the rest,
                    // and writes after the clear insert as always.
                    o.indexes.clear(proof);
                    true
                }
            }
        }
    };
    // Writes may go ahead into the unready indexes while the build runs, as
    // they always have.
    drop(o.barrier.take());
    BUILT_TOTAL.fetch_add(1, Ordering::Relaxed);
    match rebuild(0).await {
        Ok(n) => {
            // Recorded before the indexes read as ready, and taken back if
            // they never do: whoever waits for ready then reads how they came
            // to be. Stored after, a reader in between found them ready and
            // the origin still Pending.
            o.origin.store(if fell_back { 3 } else { 2 }, Ordering::Release);
            if o.indexes.set_ready_at(proof, o.epoch) {
                log::info!("Built {} index(es) on {} over {} rows", o.indexes.len(), o.name, n);
            } else {
                o.origin.store(0, Ordering::Release);
                log::info!("Index build on {} overlapped a compaction; its result is not used", o.name);
            }
        }
        Err(e) => log::error!("Index build on {} failed; queries scan instead: {}", o.name, e),
    }
}

/// Why an index's stream ended before its last part.
enum Ended {
    Cancelled,
    Order(SortedReject),
    Io(io::Error),
}

/// One index's stream on its way into `sink`, a piece at a time.
struct Streaming<'a> {
    w: index_section::SectionWriter,
    sink: &'a mut dyn SectionSink,
    parts: usize,
    /// Kept whole, for a test that rewrites the section's bytes.
    whole: bool,
}

impl Streaming<'_> {
    fn part(&mut self, part: Sorted<'_, &[u8]>, gate: &FileGate) -> Result<(), Ended> {
        self.parts += 1;
        if self.parts % crate::core::index::sorted::SORTED_BLOCK == 0 && gate.word().load().cancelled() {
            return Err(Ended::Cancelled);
        }
        self.w.push(part).map_err(Ended::Order)?;
        if self.w.held() >= PIECE && !self.whole {
            let sink = &mut *self.sink;
            self.w.spill(&mut |b: &[u8]| sink.piece(b)).map_err(Ended::Io)?;
        }
        Ok(())
    }
}

/// One INDEX or GIN section: `stream` runs the index's C3 stream, giving
/// every part to the closure it is handed. `Ok(false)` when cancelled.
fn stream_section(
    kind: SectionKind,
    ordinal: u16,
    gate: &FileGate,
    sink: &mut dyn SectionSink,
    stream: impl FnOnce(&mut Streaming<'_>) -> Result<(), Ended>,
) -> io::Result<bool> {
    // Of an INDEX section only: a GIN section has no older version.
    #[cfg(test)]
    let as_version = gate.dir().and_then(hooks::version).filter(|_| kind == SectionKind::Index);
    #[cfg(not(test))]
    let as_version: Option<u16> = None;
    #[cfg(not(test))]
    let _ = gate;
    if as_version.is_none() {
        sink.begin(kind, ordinal, index_section::HEAD_LEN)?;
    }
    let mut s = Streaming {
        w: index_section::SectionWriter::new(),
        sink,
        parts: 0,
        whole: as_version.is_some(),
    };
    match stream(&mut s) {
        Ok(()) => {}
        Err(Ended::Cancelled) => return Ok(false),
        Err(Ended::Io(e)) => return Err(e),
        Err(Ended::Order(r)) => {
            return Err(io::Error::other(format!("{kind:?} section {ordinal} streamed out of order: {r:?}")));
        }
    }
    let Streaming { w, sink, .. } = s;
    #[cfg(test)]
    if let Some(v) = as_version {
        let bytes = w.finish().map_err(|r| io::Error::other(format!("index {ordinal}: {r:?}")))?;
        sink.whole(kind, ordinal, &hooks::as_version(bytes, v))?;
        return Ok(true);
    }
    let head = w
        .finish_spilled(&mut |b: &[u8]| sink.piece(b))?
        .map_err(|r| io::Error::other(format!("{kind:?} section {ordinal}: {r:?}")))?;
    sink.end(&head)?;
    Ok(true)
}

/// How many sections [`capture_sections`] gives for `indexes`.
pub fn section_count(indexes: &TableIndexes) -> usize {
    indexes.list.len() + indexes.gin.len()
}

/// The INDEX sections of `indexes` into `sink`, in `for_schema` order (§3
/// step 5): each index through C3 into [`index_section`] bytes, a piece at a
/// time, `CANCEL` checked every block; then the GIN sections. `Ok(false)`
/// when the seal was cancelled meanwhile.
pub fn capture_sections(indexes: &TableIndexes, gate: &FileGate, sink: &mut dyn SectionSink) -> io::Result<bool> {
    blocking(|| {
        for (i, ix) in indexes.list.iter().enumerate() {
            // A paged index's section is a reference to a sealed run, written
            // here whole and durable (phase 2), not its entries.
            if ix.is_paged() {
                match ix.seal_run(&|| gate.word().load().cancelled())? {
                    #[allow(unused_mut)]
                    Some(mut bytes) => {
                        // A run reference has no section layout: a binary
                        // before INDEX_SECTION_VER 2 wrote it as this one does,
                        // so playing version 1 leaves it whole. Any other
                        // version is written over its first bytes, a
                        // reference this build refuses.
                        #[cfg(test)]
                        if let Some(v) = gate.dir().and_then(hooks::version).filter(|&v| v != 1) {
                            bytes[..2].copy_from_slice(&v.to_le_bytes());
                        }
                        sink.whole(SectionKind::Index, i as u16, &bytes)?;
                        continue;
                    }
                    None => return Ok(false),
                }
            }
            let whole = stream_section(SectionKind::Index, i as u16, gate, sink, |s| {
                ix.for_each_sorted(|part| s.part(part, gate))
            })?;
            if !whole {
                return Ok(false);
            }
        }
        // Phase 3: each gin index through its C3 stream, every item as its
        // eight big-endian bytes, which order as the items do, into the
        // INDEX section layout. `captures` admits only gin indexes held in
        // memory, so each streams whole.
        for (i, g) in indexes.gin.iter().enumerate() {
            let whole = stream_section(SectionKind::Gin, i as u16, gate, sink, |s| {
                g.for_each_sorted(|part| {
                    let key;
                    let part = match part {
                        Sorted::Entry(item, slots) => {
                            key = item.to_be_bytes();
                            Sorted::Entry(&key[..], slots)
                        }
                        Sorted::Unkeyed(slots) => Sorted::Unkeyed(slots),
                        Sorted::Present(words) => Sorted::Present(words),
                    };
                    s.part(part, gate)
                })
            })?;
            if !whole {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
