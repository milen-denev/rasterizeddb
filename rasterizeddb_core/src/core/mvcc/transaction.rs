//! Transaction identity, outcome, and the snapshot that decides visibility.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use cacheguard::CacheGuard;

use parking_lot::RwLock;
use smallvec::SmallVec;

use super::status::{IdReservation, StatusLog};

/// A transaction identifier.
///
/// Monotonic and never reused, so ordering two of them answers "which happened
/// first" without consulting anything else.
///
/// Zero is reserved and means "no transaction": as an `xmin` it marks a row that
/// predates versioning, and as an `xmax` it marks a row nothing has deleted.
pub type TxId = u64;

/// Reserved: not a transaction.
pub const NO_TX: TxId = 0;

/// The `xmin` given to rows written before this table had version metadata.
///
/// Every snapshot must see them — they are the table's existing contents, not
/// the work of some transaction that might yet abort — so they take an id that
/// is committed by definition and older than every real one.
pub const FROZEN_TX: TxId = 1;

/// The first id handed to a real transaction.
pub const FIRST_TX: TxId = 2;

/// How a transaction ended, or that it has not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxOutcome {
    /// Still running. Its writes are visible only to itself.
    InProgress,
    /// Ended successfully. Its writes are visible to any snapshot taken after.
    Committed,
    /// Ended without effect. Its writes are visible to nobody, ever.
    Aborted,
}

/// The set of transactions a statement considers to have already happened.
///
/// A snapshot is deliberately a value rather than a lock: taking one is the only
/// synchronisation a reader does, and from then on it decides visibility
/// entirely on its own. That is what lets readers run without blocking writers.
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// One past the highest id assigned when this snapshot was taken. Anything
    /// at or above it began later and is invisible regardless of outcome.
    pub xmax: TxId,
    /// The lowest id in `running`, or `xmax` when nothing was. Every id below
    /// it had finished — or never started — when the snapshot was taken, so
    /// "was it running?" is answered by one compare instead of a tree lookup
    /// per row. PostgreSQL's `snapshot->xmin`, for the same reason.
    pub xmin: TxId,
    /// The reading transaction's only id, when its family is exactly one id —
    /// the common case of no savepoints — so "is this write mine?" is an
    /// equality test. `NO_TX` otherwise, and `family` is consulted.
    solo: TxId,
    /// Transactions below `xmax` that were still running. Invisible even if they
    /// commit afterwards — otherwise a statement would see a transaction appear
    /// midway through its own execution.
    running: Arc<BTreeSet<TxId>>,
    /// The reading transaction, whose own writes it must see even though they
    /// are not committed. `NO_TX` for a snapshot taken outside any transaction.
    pub own: TxId,
    /// Every id belonging to the reading transaction, itself and each savepoint
    /// it has opened. `None` when that is `own` alone (or nothing, for a
    /// snapshot taken outside any transaction): the usual case, answered by
    /// `solo`, and not worth a set and an `Arc` per statement.
    ///
    /// A savepoint is a sub-transaction with an id of its own, so "is this write
    /// mine?" stops being an equality test the moment savepoints exist. A write
    /// made before a savepoint carries the outer id and must stay visible after
    /// it; a write made inside one that was rolled back must not.
    family: Option<Arc<BTreeSet<TxId>>>,
    /// Keeps `xmin` in the manager's registry of live snapshots for as long as
    /// any clone of this snapshot exists. `None` for a snapshot built by hand.
    registration: Option<Arc<SnapshotRegistration>>,
    /// Whether a version some other transaction is deleting is left out, not
    /// only one it has deleted ([`Snapshot::skipping`]).
    skips_held: bool,
}

/// The `xmin` of every live snapshot, as a multiset.
///
/// What a version horizon has to respect is the oldest *snapshot*, not the
/// oldest running transaction. A snapshot keeps every transaction that was
/// running when it was taken invisible even after it commits; once such a
/// transaction retires, `oldest_active` moves past it while the snapshot still
/// treats it as in flight — so a version it deleted read as reclaimable to
/// vacuum and to a scan's skip gate while that snapshot could still see it.
/// See `VersionHorizon::sample`.
#[derive(Debug)]
pub struct SnapshotRegistry {
    live: parking_lot::Mutex<std::collections::BTreeMap<TxId, usize>>,
    /// Snapshots announced rather than registered ([`LaneView`]): per cell
    /// the `xmin` of the one a thread is reading under now, plus one, or 0.
    /// A read that takes a microsecond cannot take `live`'s lock twice.
    lanes: Box<[LaneCell]>,
    /// One past the highest cell ever announced in: what a reader of the
    /// cells has to look at.
    lanes_used: AtomicUsize,
    /// A copy of every live snapshot, kept while the precise version horizon
    /// is on (`vacuum::set_precise_horizon`), so reclamation can ask each one
    /// whether it sees a version instead of bounding by the oldest `xmin`.
    views: parking_lot::Mutex<std::collections::BTreeMap<u64, Snapshot>>,
    next_view: std::sync::atomic::AtomicU64,
    /// Live snapshots registered without a view (the setting was off when
    /// they were taken). While any is alive the precise rule is not used.
    blind: std::sync::atomic::AtomicUsize,
}

/// One announced snapshot's `xmin` plus one, on a line of its own: its
/// thread writes it on every read.
#[derive(Debug, Default)]
#[repr(align(128))]
struct LaneCell(AtomicU64);

/// How many cells a thread tries before its read registers the usual way.
const LANE_PROBES: usize = 4;

impl Default for SnapshotRegistry {
    fn default() -> Self {
        SnapshotRegistry {
            live: Default::default(),
            lanes: (0..crate::core::striped::STRIPES).map(|_| LaneCell::default()).collect(),
            lanes_used: AtomicUsize::new(0),
            views: Default::default(),
            next_view: Default::default(),
            blind: Default::default(),
        }
    }
}

impl SnapshotRegistry {
    /// The cells any thread has announced in.
    fn lanes(&self) -> &[LaneCell] {
        &self.lanes[..self.lanes_used.load(Ordering::SeqCst).min(self.lanes.len())]
    }

    /// Announces a snapshot whose `xmin` is `xmin` in one of this thread's
    /// cells; `None` when they are all taken (more threads than cells, all
    /// reading now).
    fn announce(&self, xmin: TxId) -> Option<&AtomicU64> {
        let value = xmin.checked_add(1)?;
        let first = crate::core::striped::stripe();
        for probe in 0..LANE_PROBES {
            let at = (first + probe) % self.lanes.len();
            if self.lanes_used.load(Ordering::Relaxed) <= at {
                self.lanes_used.fetch_max(at + 1, Ordering::SeqCst);
            }
            let cell = &self.lanes[at].0;
            if cell.compare_exchange(0, value, Ordering::SeqCst, Ordering::Relaxed).is_ok() {
                return Some(cell);
            }
        }
        None
    }

    fn register(self: &Arc<Self>, snapshot: &Snapshot) -> Arc<SnapshotRegistration> {
        let xmin = snapshot.xmin;
        *self.live.lock().entry(xmin).or_insert(0) += 1;
        let view = if crate::core::vacuum::precise_horizon() {
            let id = self.next_view.fetch_add(1, Ordering::Relaxed);
            self.views.lock().insert(id, snapshot.clone());
            Some(id)
        } else {
            self.blind.fetch_add(1, Ordering::AcqRel);
            None
        };
        Arc::new(SnapshotRegistration {
            registry: Arc::clone(self),
            xmin,
            view,
        })
    }

    /// Every live snapshot, or `None` when some were taken without a copy.
    pub fn views(&self) -> Option<Vec<Snapshot>> {
        let views = self.views.lock();
        // An announced snapshot left no copy either.
        if self.blind.load(Ordering::Acquire) != 0 || self.lanes().iter().any(|c| c.0.load(Ordering::SeqCst) != 0) {
            return None;
        }
        Some(views.values().cloned().collect())
    }

    /// The lowest `xmin` of any live snapshot.
    pub fn oldest(&self) -> Option<TxId> {
        let registered = self.live.lock().keys().next().copied();
        let announced = self.lanes().iter().filter_map(|c| c.0.load(Ordering::SeqCst).checked_sub(1)).min();
        match (registered, announced) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Live snapshots. Diagnostic.
    pub fn len(&self) -> usize {
        self.live.lock().values().sum::<usize>() + self.lanes().iter().filter(|c| c.0.load(Ordering::SeqCst) != 0).count()
    }
}

/// [`TransactionManager::unpinned`]: puts the snapshots back when it goes.
pub(crate) struct Unpinned {
    manager: Arc<TransactionManager>,
    held: Vec<(TxId, Snapshot)>,
}

impl Drop for Unpinned {
    fn drop(&mut self) {
        let mut inner = self.manager.inner_write();
        for (id, snapshot) in self.held.drain(..) {
            inner.aside.remove(&id);
            // (One that ended meanwhile has no snapshot any more.)
            if inner.running.contains(&id) {
                inner.pinned.insert(id, snapshot);
            }
        }
    }
}

/// Keeps reclamation to the oldest snapshot's bound while it lives, the
/// precise rule off ([`TransactionManager::hold_blind`]).
#[derive(Debug)]
pub struct BlindHold(Arc<SnapshotRegistry>);

impl Drop for BlindHold {
    fn drop(&mut self) {
        self.0.blind.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One snapshot's place in the [`SnapshotRegistry`], released on drop.
#[derive(Debug)]
pub struct SnapshotRegistration {
    registry: Arc<SnapshotRegistry>,
    xmin: TxId,
    view: Option<u64>,
}

impl Drop for SnapshotRegistration {
    fn drop(&mut self) {
        match self.view {
            Some(id) => {
                self.registry.views.lock().remove(&id);
            }
            None => {
                self.registry.blind.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let mut live = self.registry.live.lock();
        if let Some(count) = live.get_mut(&self.xmin) {
            *count -= 1;
            if *count == 0 {
                live.remove(&self.xmin);
            }
        }
    }
}

/// A snapshot as [`TransactionManager::lane_view`] keeps it: what was seen,
/// and the epoch it was seen at.
#[derive(Debug)]
struct LaneSnapshot {
    epoch: u64,
    snapshot: Snapshot,
}

/// A snapshot taken outside any transaction, announced for as long as this
/// lives ([`TransactionManager::lane_view`]). Dropping it ends the read.
pub struct LaneView<'a> {
    snapshot: arc_swap::Guard<Option<Arc<LaneSnapshot>>>,
    manager: &'a TransactionManager,
    cell: &'a AtomicU64,
}

impl LaneView<'_> {
    /// [`Visibility::visible`](super::visibility::Visibility::visible)
    /// under this snapshot.
    #[inline]
    pub fn visible(&self, deleted: bool, xmin: TxId, xmax: TxId) -> bool {
        let snapshot = &self.snapshot.as_ref().expect("held as Some").snapshot;
        super::visibility::visible_as_of(snapshot, self.manager, deleted, xmin, xmax)
    }
}

impl Drop for LaneView<'_> {
    #[inline]
    fn drop(&mut self) {
        self.cell.store(0, Ordering::SeqCst);
    }
}

impl Snapshot {
    /// A snapshot that sees every committed transaction and nothing in flight.
    pub fn at(xmax: TxId, running: BTreeSet<TxId>, own: TxId) -> Self {
        let mut family = BTreeSet::new();
        if own != NO_TX {
            family.insert(own);
        }
        Self::at_with_family(xmax, running, own, family)
    }

    /// Same, with every id the reading transaction owns.
    pub fn at_with_family(
        xmax: TxId,
        running: BTreeSet<TxId>,
        own: TxId,
        family: BTreeSet<TxId>,
    ) -> Self {
        // Ids at or above `xmax` are excluded by the first test, so a running
        // id there could never matter; `xmax` is the right floor.
        let xmin = running.first().copied().unwrap_or(xmax).min(xmax);
        let solo = if family.len() == 1 {
            family.first().copied().unwrap_or(NO_TX)
        } else {
            NO_TX
        };
        // `own` alone, or nothing outside a transaction: what `None` means.
        let just_own = if own == NO_TX {
            family.is_empty()
        } else {
            solo == own
        };
        Snapshot {
            xmax,
            xmin,
            solo,
            running: Arc::new(running),
            own,
            family: if just_own { None } else { Some(Arc::new(family)) },
            registration: None,
            skips_held: false,
        }
    }

    /// [`Self::at_with_family`] for a reader whose family is `own` alone,
    /// without building the one-element set.
    fn at_own(xmax: TxId, running: BTreeSet<TxId>, own: TxId) -> Self {
        let xmin = running.first().copied().unwrap_or(xmax).min(xmax);
        Snapshot {
            xmax,
            xmin,
            solo: own,
            running: Arc::new(running),
            own,
            family: None,
            registration: None,
            skips_held: false,
        }
    }

    /// This snapshot, without the versions another transaction is deleting and
    /// has not finished with when `held`: what `SKIP LOCKED` reads of a table
    /// whose rows are locked by writing them (a column-only one). With them,
    /// as any snapshot has them, when not.
    #[cfg(feature = "columnar")]
    pub(crate) fn skipping(mut self, held: bool) -> Snapshot {
        self.skips_held = held;
        self
    }

    /// Whether `tx` is this transaction or one of its savepoints.
    #[inline]
    pub(crate) fn is_mine(&self, tx: TxId) -> bool {
        if self.own == NO_TX {
            return false;
        }
        if self.solo != NO_TX {
            return tx == self.solo;
        }
        self.family.as_ref().is_some_and(|family| family.contains(&tx))
    }

    /// True when nothing was in flight, so every version below `xmax` is either
    /// committed or aborted and no version can change visibility later.
    ///
    /// This is the fast path, and it is the common case: with no concurrent
    /// writer, every live row is visible and every dead one is not — exactly
    /// what a non-versioned scan already computes. A caller seeing this may skip
    /// the version file entirely.
    pub fn sees_everything(&self) -> bool {
        self.running.is_empty()
    }

    /// Whether the transaction that wrote a version had already happened, as far
    /// as this snapshot is concerned.
    #[inline]
    fn started_before(&self, tx: TxId) -> bool {
        tx < self.xmin || (tx < self.xmax && !self.running.contains(&tx))
    }

    /// The rule as it stood before `xmin` and `solo` existed, kept as the
    /// reference the differential tests hold the fast paths to.
    #[cfg(test)]
    pub(crate) fn sees_reference(
        &self,
        xmin: TxId,
        xmax: TxId,
        outcome: &impl Fn(TxId) -> TxOutcome,
    ) -> bool {
        let is_mine = |tx: TxId| {
            self.own != NO_TX
                && match &self.family {
                    Some(family) => family.contains(&tx),
                    None => tx == self.own,
                }
        };
        let started_before = |tx: TxId| tx < self.xmax && !self.running.contains(&tx);
        let created = if xmin == FROZEN_TX {
            true
        } else if is_mine(xmin) {
            outcome(xmin) != TxOutcome::Aborted
        } else if !started_before(xmin) {
            false
        } else {
            outcome(xmin) == TxOutcome::Committed
        };
        if !created {
            return false;
        }
        if xmax == NO_TX {
            return true;
        }
        let deleted = if is_mine(xmax) {
            outcome(xmax) != TxOutcome::Aborted
        } else if !started_before(xmax) {
            false
        } else {
            outcome(xmax) == TxOutcome::Committed
        };
        !deleted
    }

    /// Whether a row version with these stamps is visible.
    ///
    /// `xmin` is the transaction that created the version and `xmax` the one
    /// that removed it, or [`NO_TX`] if none has. `outcome` resolves an id to
    /// its fate.
    #[inline]
    pub fn sees(&self, xmin: TxId, xmax: TxId, outcome: &impl Fn(TxId) -> TxOutcome) -> bool {
        // Did this version's creation happen, from here?
        let created = if xmin == FROZEN_TX {
            true
        } else if self.is_mine(xmin) {
            // A transaction always sees its own writes, committed or not —
            // otherwise an INSERT followed by a SELECT in the same transaction
            // would not find the row it just wrote.
            //
            // Except a savepoint that was rolled back: those writes are its own
            // and must be gone, which is the whole point of rolling back to a
            // savepoint. `outcome` reports such a sub-transaction as aborted
            // while the outer one is still running.
            outcome(xmin) != TxOutcome::Aborted
        } else if !self.started_before(xmin) {
            false
        } else {
            outcome(xmin) == TxOutcome::Committed
        };

        if !created {
            return false;
        }

        // Did its deletion happen? An aborted deleter leaves the row alive.
        if xmax == NO_TX {
            return true;
        }
        let deleted = if self.is_mine(xmax) {
            // Same asymmetry: a delete made inside a rolled-back savepoint did
            // not happen, so the row is alive again.
            outcome(xmax) != TxOutcome::Aborted
        } else if !self.started_before(xmax) {
            self.skips_held && outcome(xmax) == TxOutcome::InProgress
        } else {
            outcome(xmax) == TxOutcome::Committed
        };

        !deleted
    }
}

/// Assigns transaction ids, tracks which are running, and records how they
/// ended.
///
/// One per database. The id counter and the running set are separate locks'
/// worth of contention in principle, but a snapshot needs both to agree — an id
/// assigned after `xmax` was read but before the running set was, would be
/// missing from both and wrongly visible — so they are taken together.
#[derive(Debug)]
pub struct TransactionManager {
    inner: RwLock<Inner>,
    /// Certified replication: the replication index this node had made
    /// visible when each running transaction began, which is before any
    /// snapshot it reads with (docs/certified-replication.md §4). Empty
    /// unless certified mode is on.
    cert_points: parking_lot::Mutex<std::collections::HashMap<TxId, u64>>,
    /// The first id this run could issue: every id below it was the
    /// previous runs' (or, after a Raft snapshot's install, the copy's).
    opened_at: TxId,
    /// Read without the lock by callers that only need a bound, e.g. deciding
    /// whether a version predates every possible snapshot.
    ///
    /// Padded onto its own cache line, which is the whole point of the field:
    /// it exists to be readable *without* touching `inner`, and unpadded it
    /// shared a line with that `RwLock`'s own atomic word. Every snapshot
    /// acquired or released invalidated the bound for every other core, so the
    /// lock-free read paid a coherence miss caused by exactly the lock it was
    /// added to avoid.
    next_id: CacheGuard<AtomicU64>,
    /// Raised by every writer of `inner`, once it holds the lock and before
    /// it changes anything ([`Self::inner_write`]): while it stands, a
    /// snapshot taken at it is the snapshot that would be taken now
    /// ([`Self::lane_view`]).
    lane_epoch: CacheGuard<AtomicU64>,
    /// The last snapshot taken for [`Self::lane_view`], and the epoch it was
    /// taken at.
    lane_snapshot: arc_swap::ArcSwapOption<LaneSnapshot>,
    status: StatusLog,
    /// In-flight in-place overwrites, and the parking spot [`begin`] waits on
    /// while any are outstanding. See [`TransactionManager::try_begin_in_place`].
    ///
    /// [`begin`]: TransactionManager::begin
    in_place: std::sync::Mutex<usize>,
    in_place_done: std::sync::Condvar,
    /// How many savepoint bookkeeping entries [`TransactionManager::outcome`]
    /// would have to walk: `parent.len() + rolled_back.len()`, republished
    /// under the write lock by everything that touches either.
    ///
    /// Zero — every database that has never opened a savepoint, and every one
    /// whose savepoints have retired — means `outcome` can go straight to the
    /// status log rather than take `inner` for a lookup that can only miss.
    /// It is called once or twice for **every row a scan looks at**, and a
    /// shared `RwLock` read is a write to the lock word, so eight workers were
    /// ping-ponging one line between them per row.
    savepoints: AtomicUsize,
    /// The least id in `parent` or `rolled_back`, `TxId::MAX` when both are
    /// empty; republished with `savepoints`.
    ///
    /// Ids only grow, so an id below it cannot be in either map, and
    /// `outcome` answers it from the status log without `inner`. The count
    /// alone did not do: under MySQL or SQL Server statements in a block
    /// some savepoint is open nearly always, and every row a scan looked at
    /// took `inner` shared against every BEGIN and COMMIT taking it
    /// exclusively (bank over MySQL: 76% of server time in the lock).
    /// A sub-transaction's outcome reaches the log (`retire_family`) before
    /// its entry goes and the bound moves past it.
    oldest_savepoint: CacheGuard<AtomicU64>,
    /// How many entries `Inner::renewed` has, republished with `savepoints`:
    /// asked for every table a statement reads, and nearly always zero.
    renewals: AtomicUsize,
    /// Last id passed to [`TransactionManager::mark_wrote`].
    ///
    /// Marking happens per row written, not per statement, so the hot path has
    /// to be cheap: a statement writing ten thousand rows takes the lock for the
    /// first and then only loads this. Correctness never rests on it — a stale
    /// read just takes the lock and re-inserts.
    ///
    /// Padded for the same reason as `next_id`, and it matters more here because
    /// the read is per *row*: unpadded it sat with `in_place` and its `Condvar`,
    /// so an unrelated in-place overwrite starting or finishing knocked the
    /// ten-thousand-row fast path back out to L3 mid-statement.
    last_writer: CacheGuard<AtomicU64>,
    /// Transactions committed and rolled back since this manager started
    /// (`pg_stat_database.xact_commit`, `xact_rollback`). Padded: every
    /// commit of every session adds to one.
    pub committed: CacheGuard<AtomicU64>,
    pub aborted: CacheGuard<AtomicU64>,
    /// Every live snapshot's `xmin`. See [`SnapshotRegistry`].
    snapshots: Arc<SnapshotRegistry>,
    /// Settling the status log as the process runs: the next id at which a
    /// commit or abort tries, how far apart tries are, and a latch so only one
    /// committer settles at a time. See [`TransactionManager::maybe_settle`].
    next_settle_at: AtomicU64,
    settle_window: AtomicU64,
    settling: std::sync::atomic::AtomicBool,
    /// Which aborted ids every table has been proven free of. See
    /// [`ForgetRegistry`].
    forget: Arc<ForgetRegistry>,
    /// What the serializable transactions read and wrote ([`super::ssi`]).
    /// Empty, and one relaxed load to ask, unless a session runs at
    /// `SERIALIZABLE`.
    pub ssi: super::ssi::Ssi,
    /// Logical replication slots open on this database (`core::cdc`).
    /// While there is one, updates in place are off: the change stream
    /// reads the versions a transaction stamped, and an overwrite in place
    /// stamps none.
    pub change_stream_slots: std::sync::atomic::AtomicUsize,
    /// The durable mark every id handed out stays below. Taken by `begin`
    /// between the in-place latch and `inner`, and by nothing else. See
    /// [`IdReservation`].
    reservation: parking_lot::Mutex<IdReservation>,
    /// The mark ids stopped being reserved at, while raising it fails:
    /// `TxId::MAX` when it does not. A transaction at or above it may not
    /// commit a write (see [`TransactionManager::check_ids_reserved`]). Set and
    /// cleared under `reservation`, by the `begin` whose raise failed or
    /// succeeded; read by every writing commit, so an atomic.
    unreserved_from: AtomicU64,
    /// Why the last raise failed, for the error a refused commit reports.
    reservation_failure: parking_lot::Mutex<Option<ReservationFailure>>,
    /// The highest mark written durably. Every write of a mark happens
    /// under it, so marks reach the log in increasing order whichever raise
    /// (early or exhausted) writes them: replay keeps the last, the highest.
    reservation_written: parking_lot::Mutex<TxId>,
    /// An early raise is being written (by the `begin` that started it, after
    /// it released every lock).
    reservation_raising: std::sync::atomic::AtomicBool,
    /// Woken when a transaction ends, for a conflict retry waiting on the
    /// transaction it met (slice B6, finding L1; `rql::conflict_wait`).
    /// Signalled only while `end_watchers` is non-zero, so a commit with
    /// nobody waiting pays one atomic load.
    ended: tokio::sync::Notify,
    /// How many waits are watching [`TransactionManager::ended`].
    end_watchers: AtomicUsize,
    /// Statement owners O whose transaction has ended while their scope
    /// still acts for them (slice B8b; see
    /// [`TransactionManager::owner_outlives`]). Few, and only on a rare
    /// path: a conflict retry, a failed statement, or a scope that goes on
    /// after its first attempt committed.
    outliving: parking_lot::Mutex<SmallVec<[TxId; 4]>>,
    /// `outliving.len()`, so the common answer ("no owner outlives its
    /// transaction") is one atomic load.
    outliving_count: AtomicUsize,
    /// Registrations ever made: diagnostic, and what the test that a
    /// committing statement registers nothing reads.
    outliving_total: AtomicU64,
    /// The write tickets each lock owner keeps, one per file set it wrote
    /// (docs/persistent-indexes.md §2 Ticket ownership, slice B11). Given
    /// back by `RowLocks::release_owner`, with the owner's table locks.
    family_tickets: crate::core::index_store::gate::FamilyTickets,
    /// The database's row locks, for the write paths: a row an `UPDATE` or
    /// `DELETE` is about to stamp is marked there first, so a `FOR UPDATE`
    /// that locks it afterwards waits for the writer (`RowLocks::mark_row_writes`).
    /// Weak: the row locks hold this manager.
    row_locks: std::sync::OnceLock<std::sync::Weak<crate::core::mvcc::row_locks::RowLocks>>,
}

/// Counts one wait among [`TransactionManager`]'s end watchers until dropped.
pub struct EndWatch<'a> {
    manager: &'a TransactionManager,
}

impl EndWatch<'_> {
    /// Resolves at the next transaction end after it is enabled (see
    /// [`tokio::sync::Notified::enable`]); the caller re-checks what it is
    /// waiting for, since any end wakes every watcher.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.manager.ended.notified()
    }
}

impl Drop for EndWatch<'_> {
    fn drop(&mut self) {
        self.manager.end_watchers.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A failed raise of the id reservation (see [`IdReservation::cover`]).
#[derive(Clone, Debug)]
struct ReservationFailure {
    /// The reservation file.
    path: String,
    /// The disk is full, which clients are told as `53100 disk_full`.
    disk_full: bool,
    /// The error, as written.
    detail: String,
}

impl ReservationFailure {
    fn of(reservation: &IdReservation, e: &std::io::Error) -> Self {
        ReservationFailure {
            path: reservation
                .path()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
            disk_full: e.kind() == std::io::ErrorKind::StorageFull,
            detail: e.to_string(),
        }
    }
}

/// Every versioned table's *forget horizon*: the id below which vacuum has
/// proven the table's pointer records carry no stamp of a transaction that did
/// not commit — aborted-insert versions tombstoned, aborted deletes' `xmax`
/// cleared, durably, and every query that read a pointer from before the
/// rewrite drained.
///
/// Below the minimum over all tables, no row anywhere carries an aborted id,
/// so the status log may forget which ids aborted: an id nobody will ever ask
/// about can be answered "committed". That is what bounds the settled history
/// on a workload that aborts often.
///
/// **What makes the minimum sound:**
/// * A table registers when its versioning is enabled — at open, at create,
///   and on every reopen of existing files (rename, reload, `MOVE TABLE`) — at
///   the horizon already forgotten, which the files it opens satisfy: they
///   were part of a registered table when that horizon was reached.
/// * A reopen drops one handle before registering the next, so it holds a
///   [`ForgetPause`] across the gap; no advance happens while one is held.
/// * A dropped table deregisters with its handle. Never-swept tables sit at
///   the floor and pin the minimum — the safe default.
#[derive(Debug, Default)]
pub struct ForgetRegistry {
    state: parking_lot::Mutex<ForgetState>,
}

#[derive(Debug, Default)]
struct ForgetState {
    next_handle: u64,
    tables: std::collections::HashMap<u64, TxId>,
    paused: usize,
}

/// One table's place in the [`ForgetRegistry`]; deregisters on drop.
#[derive(Debug)]
pub struct ForgetHandle {
    registry: Arc<ForgetRegistry>,
    id: u64,
}

impl ForgetHandle {
    /// This table's horizon.
    pub fn horizon(&self) -> TxId {
        self.registry
            .state
            .lock()
            .tables
            .get(&self.id)
            .copied()
            .unwrap_or(0)
    }

    /// Raises this table's horizon to `to` — only after a sweep below `to` is
    /// durable and every reader that predates it has drained.
    pub fn advance(&self, to: TxId) {
        let mut state = self.registry.state.lock();
        if let Some(h) = state.tables.get_mut(&self.id) {
            *h = (*h).max(to);
        }
    }

    /// Lowers this table's horizon to `to`, if it is above it
    /// (docs/partitioning.md §7.2): what a partitioned table does when one of
    /// its partitions takes a first stamp after being clean, or materializes,
    /// whose pin the table's one handle must then cover. The status log never
    /// un-forgets (`StatusLog::forget_below` only moves forward), so this is
    /// sound only for a `to` at or below every id the new stamps can carry;
    /// the caller lowers to `forgotten_below()` before its writer's first
    /// stamp, and that writer's id is at least `oldest_active`, which the
    /// forgotten horizon never passes. Under the registry lock, so no
    /// `try_forget` reads a minimum between the old value and this one.
    pub fn lower_to(&self, to: TxId) {
        let mut state = self.registry.state.lock();
        if let Some(h) = state.tables.get_mut(&self.id) {
            *h = (*h).min(to);
        }
    }

    /// Sets this table's horizon to exactly `to`, lowering or raising: a
    /// partitioned table's handle follows the minimum of its partitions'
    /// pins (§7.2), which a `SWEPT` raises and a `DIRTY` lowers.
    /// `TxId::MAX` pins nothing. Raising carries [`Self::advance`]'s contract.
    pub fn set(&self, to: TxId) {
        let mut state = self.registry.state.lock();
        if let Some(h) = state.tables.get_mut(&self.id) {
            *h = to;
        }
    }
}

impl Drop for ForgetHandle {
    fn drop(&mut self) {
        self.registry.state.lock().tables.remove(&self.id);
    }
}

/// Holds forgetting off while a table is being reopened. See [`ForgetRegistry`].
pub struct ForgetPause {
    registry: Arc<ForgetRegistry>,
}

impl std::fmt::Debug for ForgetPause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForgetPause")
    }
}

impl Drop for ForgetPause {
    fn drop(&mut self) {
        self.registry.state.lock().paused -= 1;
    }
}

/// Held for the duration of an in-place overwrite. While one exists,
/// [`TransactionManager::begin`] waits.
///
/// See [`TransactionManager::try_begin_in_place`] for why.
pub struct InPlaceGuard {
    manager: std::sync::Arc<TransactionManager>,
}

impl Drop for InPlaceGuard {
    fn drop(&mut self) {
        let mut in_place = lock(&self.manager.in_place);
        *in_place -= 1;
        if *in_place == 0 {
            self.manager.in_place_done.notify_all();
        }
    }
}

impl std::fmt::Debug for InPlaceGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InPlaceGuard")
    }
}

/// A poisoned lock here means a writer panicked mid-update. The count it left
/// behind is still meaningful — it is a `usize`, not a half-built structure —
/// and refusing to start any transaction ever again is a worse answer than
/// carrying on.
#[inline]
fn lock(mutex: &std::sync::Mutex<usize>) -> std::sync::MutexGuard<'_, usize> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Debug, Default)]
struct Inner {
    next_id: TxId,
    running: BTreeSet<TxId>,
    /// Snapshots held for a whole transaction rather than a statement.
    ///
    /// `READ COMMITTED` takes a fresh snapshot per statement, so it appears
    /// here not at all. `REPEATABLE READ` and `SERIALIZABLE` take one at the
    /// start and reuse it, which is the entire difference between them and the
    /// default — a repeated read has to give the same answer.
    ///
    /// Kept here rather than on the session so that nothing between the session
    /// and the scan has to carry a snapshot: `snapshot(own)` finds the pinned
    /// one by id.
    pinned: std::collections::BTreeMap<TxId, Snapshot>,
    /// Those of `pinned` that a statement has put aside while it reads as of
    /// now ([`TransactionManager::unpinned`]).
    aside: std::collections::BTreeMap<TxId, Snapshot>,
    /// The tables that a transaction which keeps its snapshot has emptied or
    /// written again whole: each with who did it (a savepoint, perhaps) and
    /// the snapshot it reads the table by since
    /// ([`TransactionManager::renew`]).
    renewed: Vec<(String, TxId, Snapshot)>,
    /// Transactions that end when their statement does.
    ///
    /// An autocommit statement's transaction commits the moment the statement
    /// returns, so its writes can never need undoing afterwards. A transaction
    /// opened by `BEGIN` can be rolled back at any later point, and that is the
    /// difference the in-place fast path turns on.
    statement_scoped: BTreeSet<TxId>,
    /// Sub-transaction → the transaction that opened it.
    ///
    /// A savepoint is a transaction of its own so its writes can be discarded
    /// separately, but it has no independent outcome: it commits when its parent
    /// does. Resolving through this chain is what makes that true.
    parent: std::collections::BTreeMap<TxId, TxId>,
    /// The reverse of `parent`, so collecting a family is proportional to the
    /// family rather than to every savepoint the process has ever opened.
    children: std::collections::BTreeMap<TxId, Vec<TxId>>,
    /// Sub-transactions rolled back while their parent runs.
    ///
    /// Recorded separately from the status log because the log is keyed by id
    /// and a rolled-back savepoint is aborted *now*, while its parent is still
    /// undecided. Writing "aborted" to the log would be correct but would also
    /// have to be undone if the id were ever reused — ids are not reused, so
    /// this is really about keeping the log's meaning single: it records how a
    /// *top-level* transaction ended.
    rolled_back: BTreeSet<TxId>,
    /// Transactions that have stamped a row version.
    ///
    /// A transaction that wrote nothing needs no durable outcome record:
    /// nothing on disk carries its id, so a restart that finds no record of it
    /// and reads it as aborted is reading it correctly. That is what lets a
    /// `SELECT` skip the `fdatasync` its outcome would otherwise cost.
    ///
    /// Ids are removed as their family retires, so this holds one entry per
    /// writing transaction currently in flight rather than a history.
    wrote: BTreeSet<TxId>,
    /// Statement lock owners O ([`TransactionManager::begin_owner`]): running,
    /// so they read `InProgress` and hold `oldest_active` and the status log's
    /// settling below them, but they never take a snapshot, read or write.
    /// The in-place gate looks past them; see `try_begin_in_place_for`.
    owner_only: BTreeSet<TxId>,
}

impl TransactionManager {
    /// A manager whose outcomes are recorded in `status`.
    pub fn new(status: StatusLog) -> Self {
        // Ids resume above anything the previous run assigned, so an id is never
        // reused with a different meaning.
        //
        // The highest recorded outcome is not that bound on its own: `begin`
        // records nothing durable and an abort's outcome is not synced, so a
        // writer whose rows reached the disk can sit above it. Handed out
        // again, its id made a new transaction read those rows as its own
        // writes and commit them. The reservation is: every id any run handed
        // out is below it.
        let mut reservation = IdReservation::open_for(&status);
        let recorded = status.highest_recorded().max(FIRST_TX - 1) + 1;
        let next_id = if reservation.is_durable() {
            recorded.max(reservation.reserved())
        } else {
            recorded
        };

        // Every id between the last recorded outcome and `next_id` may have
        // been handed out and none of them committed: record them as the
        // aborts they are. Not needed to keep them invisible — no `Committed`
        // record means not committed, and settling and forgetting treat an
        // unrecorded id below the bound as final — but without it they read as
        // *in progress* once this run's records grow the bitmap over them,
        // and a row one stamped looks like a live writer's for good. See
        // `StatusLog::record_unfinished_as_aborted`. At most about a block of
        // ids (plus read-only ids whose outcome was never flushed), recorded a
        // byte at a time, and made durable here once rather than left to ride
        // on the first commit.
        // From the first unsettled id, not from the highest recorded one: a
        // transaction in flight when the previous run crashed, with later
        // ones committing past it, sits below that and stayed "in progress"
        // for good. Unique checks read its rows as a live writer's (every
        // later write of the value replayed on 40001 without end), waits
        // waited on it, and vacuum never took them. Prepared two-phase
        // transactions have a code of their own and are left alone.
        let from = status.settled_below().max(FIRST_TX);
        if reservation.is_durable() && next_id > from {
            status.record_unfinished_as_aborted(from, next_id);
            if let Err(e) = status.flush() {
                // Liveness only, as above: the next flush writes them.
                log::warn!(
                    "Could not record ids {}..{} of the previous run as aborted: {}",
                    from,
                    next_id,
                    e
                );
            }
        }
        // Reserved now rather than by the first `begin`, so opening pays for
        // it and the first statement does not. A failure here fails writes
        // closed until a `begin` raises the mark, as one in `begin` does.
        let covered = reservation.cover(next_id, status.wal().as_ref());
        let failure = covered.err().map(|e| ReservationFailure::of(&reservation, &e));
        let unreserved_from = if failure.is_some() {
            reservation.reserved()
        } else {
            TxId::MAX
        };

        // Prepared transactions (a two-phase commit's first phase) are still
        // running: decided by their coordinator, never by this restart
        // (sharding-plan.md B5).
        #[cfg(feature = "sharding_2pc")]
        let running: BTreeSet<TxId> = status.prepared_at_open().iter().copied().collect();
        #[cfg(not(feature = "sharding_2pc"))]
        let running: BTreeSet<TxId> = BTreeSet::new();
        #[cfg(feature = "sharding_2pc")]
        let wrote_prepared: BTreeSet<TxId> = running.clone();
        #[cfg(not(feature = "sharding_2pc"))]
        let wrote_prepared: BTreeSet<TxId> = BTreeSet::new();

        TransactionManager {
            cert_points: parking_lot::Mutex::new(std::collections::HashMap::new()),
            opened_at: next_id,
            lane_epoch: AtomicU64::new(0).into(),
            lane_snapshot: arc_swap::ArcSwapOption::const_empty(),
            inner: RwLock::new(Inner {
                next_id,
                running,
                pinned: std::collections::BTreeMap::new(),
                aside: std::collections::BTreeMap::new(),
                renewed: Vec::new(),
                statement_scoped: BTreeSet::new(),
                parent: std::collections::BTreeMap::new(),
                children: std::collections::BTreeMap::new(),
                rolled_back: BTreeSet::new(),
                wrote: wrote_prepared,
                owner_only: BTreeSet::new(),
            }),
            next_id: AtomicU64::new(next_id).into(),
            status,
            in_place: std::sync::Mutex::new(0),
            in_place_done: std::sync::Condvar::new(),
            savepoints: AtomicUsize::new(0),
            renewals: AtomicUsize::new(0),
            oldest_savepoint: AtomicU64::new(TxId::MAX).into(),
            last_writer: AtomicU64::new(NO_TX).into(),
            committed: AtomicU64::new(0).into(),
            aborted: AtomicU64::new(0).into(),
            snapshots: Arc::new(SnapshotRegistry::default()),
            next_settle_at: AtomicU64::new(0),
            settle_window: AtomicU64::new(super::status::DEFAULT_SETTLE_WINDOW),
            settling: std::sync::atomic::AtomicBool::new(false),
            forget: Arc::new(ForgetRegistry::default()),
            ssi: super::ssi::Ssi::default(),
            change_stream_slots: std::sync::atomic::AtomicUsize::new(0),
            reservation_written: parking_lot::Mutex::new(if reservation.is_durable() { reservation.reserved() } else { 0 }),
            reservation_raising: std::sync::atomic::AtomicBool::new(false),
            reservation: parking_lot::Mutex::new(reservation),
            unreserved_from: AtomicU64::new(unreserved_from),
            reservation_failure: parking_lot::Mutex::new(failure),
            ended: tokio::sync::Notify::new(),
            end_watchers: AtomicUsize::new(0),
            outliving: parking_lot::Mutex::new(SmallVec::new()),
            outliving_count: AtomicUsize::new(0),
            outliving_total: AtomicU64::new(0),
            family_tickets: crate::core::index_store::gate::FamilyTickets::new(),
            row_locks: std::sync::OnceLock::new(),
        }
    }

    /// Ties the database's row locks to this manager, once.
    pub fn set_row_locks(&self, row_locks: &std::sync::Arc<crate::core::mvcc::row_locks::RowLocks>) {
        let _ = self.row_locks.set(std::sync::Arc::downgrade(row_locks));
    }

    /// The database's row locks, if tied ([`TransactionManager::set_row_locks`]).
    pub fn row_locks(&self) -> Option<std::sync::Arc<crate::core::mvcc::row_locks::RowLocks>> {
        self.row_locks.get().and_then(std::sync::Weak::upgrade)
    }

    /// The write tickets lock owners keep (see the field).
    #[inline]
    pub fn family_tickets(&self) -> &crate::core::index_store::gate::FamilyTickets {
        &self.family_tickets
    }

    /// Watches transaction ends (see [`EndWatch`]) until the guard drops.
    pub fn watch_ends(&self) -> EndWatch<'_> {
        self.end_watchers.fetch_add(1, Ordering::SeqCst);
        EndWatch { manager: self }
    }

    /// Wakes the end watchers, if there are any. After the outcome is
    /// recorded and the family retired, so a woken waiter reads it ended.
    #[inline]
    fn signal_ended(&self) {
        if self.end_watchers.load(Ordering::SeqCst) > 0 {
            self.ended.notify_waiters();
        }
    }

    /// Refuses to let `tx` commit a write when it, or a savepoint under it,
    /// holds an id the reservation does not cover.
    ///
    /// A raise of the reservation that failed leaves the mark where it was,
    /// and `begin` hands out ids above it anyway, so reads go on. A write
    /// under such an id must not commit: a restart resumes at the mark and
    /// hands the id out again, and its new owner reads the committed rows as
    /// its own uncommitted writes. A disk that cannot take the reservation
    /// usually cannot take the outcome either, so the rows reach the log, the
    /// outcome does not, and nothing but a log line would say so. Refused, the
    /// caller rolls the transaction back.
    ///
    /// Every writing commit passes here, through
    /// `Database::commit_written_transaction`; a read-only one never does,
    /// and needs no reservation, since nothing durable carries its id. One
    /// atomic load while the reservation is healthy.
    ///
    /// An id below the mark is never refused, even one handed out while a
    /// raise was failing: once a later raise succeeds, the mark on disk is
    /// above it and a restart cannot reissue it.
    pub fn check_ids_reserved(&self, tx: TxId) -> std::io::Result<()> {
        let from = self.unreserved_from.load(Ordering::Acquire);
        if from == TxId::MAX {
            return Ok(());
        }
        let highest = self.family_of(tx).into_iter().max().unwrap_or(tx).max(tx);
        if highest < from {
            return Ok(());
        }
        // Read again with the failure: a raise since the load may have put
        // the mark above this id (and a later failure may have set a new
        // one). Both are written failure first, mark second, under
        // `reservation`, so the pair read here is one that was set together
        // or a newer mark.
        let failure = self.reservation_failure.lock().clone();
        let from = self.unreserved_from.load(Ordering::Acquire);
        let Some(failure) = failure.filter(|_| from != TxId::MAX && highest >= from) else {
            return Ok(());
        };
        let kind = if failure.disk_full {
            std::io::ErrorKind::StorageFull
        } else {
            std::io::ErrorKind::Other
        };
        Err(std::io::Error::new(
            kind,
            format!(
                "could not reserve transaction ids from {} in {}{}: {}. Transaction {} was \
                 rolled back: committed under an id that is not reserved, its rows would be \
                 taken as another transaction's after a restart",
                from,
                failure.path,
                if failure.disk_full { " (the disk is full)" } else { "" },
                failure.detail,
                tx
            ),
        ))
    }

    /// Records how a raise of the reservation went. Called under
    /// `reservation`, so a failure and the success after it are seen in order.
    fn note_reservation(&self, reservation: &IdReservation, covered: std::io::Result<()>) {
        match covered {
            Ok(()) => {
                if self.unreserved_from.load(Ordering::Acquire) != TxId::MAX {
                    self.unreserved_from.store(TxId::MAX, Ordering::Release);
                    *self.reservation_failure.lock() = None;
                }
            }
            Err(e) => {
                *self.reservation_failure.lock() = Some(ReservationFailure::of(reservation, &e));
                self.unreserved_from
                    .store(reservation.reserved(), Ordering::Release);
            }
        }
    }

    /// Never hands out `highest` or an id below it, the ids skipped recorded
    /// as aborted: ids a sidecar the log does not carry names (a ledger
    /// chain rebuilt by a restore, `LedgerHooks::highest_chained_tx`), which
    /// this log may end below. The reservation is raised past them first;
    /// if that fails the ids are still skipped, and a commit past the mark is
    /// refused (`check_ids_reserved`) until a `begin` raises it, so an id is
    /// never reused either way.
    pub fn skip_through(&self, highest: TxId) -> std::io::Result<()> {
        if highest == TxId::MAX {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "no transaction id past the highest"));
        }
        let to = highest + 1;
        // In `begin`'s order: the in-place latch, the reservation, `inner`.
        let in_place = lock(&self.in_place);
        let mut reservation = self.reservation.lock();
        if self.next_id.load(Ordering::Acquire) >= to {
            return Ok(());
        }
        let covered = reservation.cover_via(to, |r, mark| self.write_reservation(r, mark));
        let failed = covered.as_ref().err().map(|e| std::io::Error::new(e.kind(), e.to_string()));
        self.note_reservation(&reservation, covered);
        let mut inner = self.inner_write();
        let from = inner.next_id;
        if from < to {
            self.status.record_unfinished_as_aborted(from, to);
            inner.next_id = to;
            self.next_id.store(to, Ordering::Release);
        }
        drop(inner);
        drop(reservation);
        drop(in_place);
        if let Some(e) = failed {
            return Err(e);
        }
        self.status.flush()
    }

    /// The durable reservation mark. Diagnostic; `TxId::MAX` when nothing is
    /// persisted.
    pub fn reserved_ids_below(&self) -> TxId {
        self.reservation.lock().reserved()
    }

    /// Shrinks the reservation block, so tests can cross many marks.
    #[cfg(test)]
    pub(crate) fn set_reservation_block(&self, ids: u64) {
        self.reservation.lock().set_block(ids);
    }

    /// A manager with no durable record, for tests and in-memory databases.
    pub fn in_memory() -> Self {
        TransactionManager::new(StatusLog::in_memory())
    }

    /// Claims the right to overwrite a version in place, if nothing can tell.
    ///
    /// An in-place overwrite rewrites bytes of a version that stays visible to
    /// exactly the same snapshots — it changes no `xmin` or `xmax`, so nothing
    /// distinguishes before from after. That is only safe when no snapshot
    /// exists at all, and checking that separately from doing it is not enough:
    ///
    /// ```text
    /// 1. T begins, snapshots, reads row R          -> old bytes
    /// 2. an autocommit UPDATE overwrites R in place
    /// 3. T reads R again                           -> new bytes
    /// ```
    ///
    /// T is entitled to see R unchanged for its whole life, so that is a
    /// repeatable-read violation, and no transaction has to be uncommitted for
    /// it to happen. The check and the write have to be one step.
    ///
    /// So this takes the same latch [`begin`] does, verifies nothing is
    /// running, and holds it raised until the returned guard drops. `begin`
    /// waits meanwhile. `None` means decline — the caller must write a new
    /// version instead.
    ///
    /// The guard is deliberately cheap to hold across an `await`: it owns an
    /// `Arc` and touches a `usize`, so it never holds a lock while suspended.
    ///
    /// [`begin`]: TransactionManager::begin
    pub fn try_begin_in_place(self: &std::sync::Arc<Self>) -> Option<InPlaceGuard> {
        self.try_begin_in_place_for(NO_TX)
    }

    /// As [`try_begin_in_place`], for a writer running under `own`.
    ///
    /// What the latch has to establish is that nobody *else* holds a snapshot —
    /// the writer's own transaction cannot be surprised by its own write. The
    /// distinction is the difference between the fast path being rare and being
    /// unreachable: every statement now runs under a transaction, including
    /// autocommit ones, so `running` is never empty and a test for emptiness
    /// declines always.
    ///
    /// Correct by construction rather than by argument, because `SELECT` goes
    /// through the same path: a concurrent reader is genuinely in `running`, so
    /// there is no case where one exists and this says yes.
    ///
    /// [`try_begin_in_place`]: TransactionManager::try_begin_in_place
    pub fn try_begin_in_place_for(self: &std::sync::Arc<Self>, own: TxId) -> Option<InPlaceGuard> {
        // Off on a shard replicating through Raft (sharding-plan.md B3): an
        // in-place write is visible before its entry could be applied by a
        // quorum.
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::capture::active() {
            return None;
        }
        // Off while this database has a replication slot (see
        // `change_stream_slots`).
        if self.change_stream_slots.load(std::sync::atomic::Ordering::Relaxed) != 0 {
            return None;
        }
        let mut in_place = lock(&self.in_place);
        // Read `running` while holding the latch, so no `begin` can land
        // between observing it empty and raising the count.
        let inner = self.inner.read();
        // A statement's lock owner O is running but holds no snapshot, so it
        // cannot tell before from after: counting it would make every
        // autocommit statement decline (its own O is always running).
        if inner
            .running
            .iter()
            .any(|id| *id != own && !inner.owner_only.contains(id))
        {
            return None;
        }
        // Two separate conditions, and the second is easy to miss. "Nobody else
        // is running" makes the overwrite safe to *read* — no other snapshot can
        // tell before from after. It says nothing about whether the write might
        // have to be **undone**: an overwrite keeps no previous version, so a
        // transaction that is rolled back later cannot restore what it replaced.
        //
        // Only a statement-scoped transaction is safe on that count, because it
        // commits as its statement returns. A `BEGIN` block can roll back at any
        // point, and `a_rolled_back_update_to_a_fixed_width_column_is_undone` is
        // what happens when this check is missing: the rollback reports success
        // and the new value stays.
        // `NO_TX` and `FROZEN_TX` both mean "not inside a transaction", so
        // there is nothing that could later undo the write.
        let can_roll_back =
            own != NO_TX && own != FROZEN_TX && !inner.statement_scoped.contains(&own);
        if can_roll_back {
            return None;
        }
        drop(inner);
        *in_place += 1;
        Some(InPlaceGuard {
            manager: std::sync::Arc::clone(self),
        })
    }

    /// Takes `tx` out of the statement-scoped set, so no write of it is ever
    /// an in-place overwrite again ([`Self::try_begin_in_place_for`]).
    ///
    /// For a statement that writes through statements of its own (`UPDATE …
    /// FROM` writes each joined row back with a per-row `UPDATE`): each of
    /// those commits its storage transaction as it returns, and a later one
    /// can still fail the statement. An overwrite keeps no previous version,
    /// so the abort that follows could not take it back: `p` kept two rows'
    /// new values after an `UPDATE … FROM` reported 23514. A new version is
    /// what the abort makes invisible.
    pub fn forbid_in_place(&self, tx: TxId) {
        self.inner_write().statement_scoped.remove(&tx);
    }

    /// Whether `tx`'s next write may be its last: an autocommit statement's
    /// that nothing took out ([`Self::forbid_in_place`]).
    pub fn is_statement_scoped(&self, tx: TxId) -> bool {
        self.inner.read().statement_scoped.contains(&tx)
    }

    /// Starts a transaction that ends with the statement that opened it.
    ///
    /// This is autocommit. Marking it matters because such a transaction can
    /// never be rolled back after its statement returns, which is what makes the
    /// in-place fast path safe for it and unsafe for a `BEGIN` block.
    pub fn begin_autocommit(&self) -> TxId {
        self.begin_inner(true, false)
    }

    /// Begins an autocommit statement's lock owner O (docs/persistent-indexes.md
    /// §7 Owner, slice B2): a real top-level id, so it reads `InProgress`
    /// from here until [`TransactionManager::end_owner`], however many
    /// attempts the statement makes under ids of their own, and the status
    /// log can neither settle nor forget it meanwhile (it holds
    /// `oldest_active` down, which bounds both).
    ///
    /// It never takes a snapshot, reads or writes: each attempt does that
    /// under its own id, aliased to O for locks (`RowLocks::owner_alias`).
    /// So the in-place gate does not count it as a reader.
    pub fn begin_owner(&self) -> TxId {
        self.begin_inner(true, true)
    }

    /// Ends an owner begun by [`TransactionManager::begin_owner`]. It wrote
    /// nothing, so it commits with no durable record: a restart that finds
    /// none reads it as aborted, which changes nothing.
    pub fn end_owner(&self, o: TxId) {
        debug_assert!(
            !self.inner.read().wrote.contains(&o),
            "the owner {o} stamped a version; only its attempts write"
        );
        self.commit(o);
    }

    /// Whether `tx` is an owner begun by [`TransactionManager::begin_owner`]
    /// and still running.
    pub fn is_owner_only(&self, tx: TxId) -> bool {
        self.inner.read().owner_only.contains(&tx)
    }

    /// Registers `o`, an autocommit statement's owner O that is also its
    /// first attempt's transaction (slice B8b, `owner::claim_attempt`), as
    /// live for as long as its scope lasts, whatever that transaction's
    /// outcome: called before the transaction ends while the scope goes on
    /// (an attempt aborted for a conflict retry or a failure, or a scope that
    /// acts for O again after its attempt committed), and undone by
    /// [`TransactionManager::owner_released`] after the scope has released
    /// O's locks. Idempotent.
    ///
    /// The lock manager asks [`TransactionManager::owner_live`] rather than
    /// O's outcome: an aborted O still holds its statement's table locks and
    /// is still a node of the wait-for graph while the statement retries.
    pub fn owner_outlives(&self, o: TxId) {
        let mut set = self.outliving.lock();
        if !set.contains(&o) {
            set.push(o);
            self.outliving_count.store(set.len(), Ordering::Release);
            self.outliving_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Ends [`TransactionManager::owner_outlives`] for `o`: its scope has
    /// released everything it held.
    pub fn owner_released(&self, o: TxId) {
        let mut set = self.outliving.lock();
        if let Some(at) = set.iter().position(|id| *id == o) {
            set.swap_remove(at);
            self.outliving_count.store(set.len(), Ordering::Release);
        }
    }

    /// Whether `o` is registered by [`TransactionManager::owner_outlives`].
    #[inline]
    pub fn outlives(&self, o: TxId) -> bool {
        self.outliving_count.load(Ordering::Acquire) > 0 && self.outliving.lock().contains(&o)
    }

    /// How many owners outlive their transaction. Diagnostic and for tests.
    pub fn outliving_len(&self) -> usize {
        self.outliving_count.load(Ordering::Acquire)
    }

    /// How many registrations [`TransactionManager::owner_outlives`] has
    /// made. Diagnostic and for tests.
    pub fn outliving_total(&self) -> u64 {
        self.outliving_total.load(Ordering::Relaxed)
    }

    /// Whether an owner can still act (slice B8b): its transaction is in
    /// progress, or its scope is open past that transaction's end
    /// ([`TransactionManager::owner_outlives`]). What the wait-for graph
    /// asks of a node; never what a row lock's holder (a transaction) is
    /// asked.
    #[inline]
    pub fn owner_live(&self, o: TxId) -> bool {
        self.outcome(o) == TxOutcome::InProgress || self.outlives(o)
    }

    /// Republishes the count [`TransactionManager::outcome`]'s lock-free path
    /// tests. Call with the write lock held, after any change to `parent` or
    /// `rolled_back` — those two are the whole of what `outcome` consults.
    #[inline]
    fn publish_savepoints(&self, inner: &Inner) {
        self.renewals.store(inner.renewed.len(), Ordering::Release);
        self.savepoints.store(
            inner.parent.len() + inner.rolled_back.len(),
            Ordering::Release,
        );
        let oldest = inner
            .parent
            .first_key_value()
            .map(|(id, _)| *id)
            .into_iter()
            .chain(inner.rolled_back.first().copied())
            .min()
            .unwrap_or(TxId::MAX);
        self.oldest_savepoint.store(oldest, Ordering::Release);
    }

    /// Takes `tx` and every savepoint under it out of the running set.
    ///
    /// A savepoint left running would hold `oldest_active` down for the life of
    /// the process, and reclamation would quietly stop — the failure looks like
    /// a disk-space leak rather than a transaction leak, so it is worth doing
    /// here rather than trusting every caller to unwind its own stack.
    ///
    /// Their *outcomes* need no record: a sub-transaction resolves through its
    /// parent, whose outcome was just written.
    fn retire_family(&self, tx: TxId) {
        self.cert_points_forget(tx);
        let mut inner = self.inner_write();
        // The usual transaction opened no savepoint: its family is itself,
        // with no sub-transaction outcome to write down. Retired here without
        // building the family set, which allocated twice under this write
        // lock on every statement's commit.
        if inner.children.get(&tx).is_none_or(|kids| kids.is_empty()) && !inner.parent.contains_key(&tx) {
            // Into the backup locations' logs while `tx` still counts as
            // running (`outcome_copy`), and without this lock.
            if self.status.is_copied() && inner.wrote.contains(&tx) {
                drop(inner);
                self.status.copy_outcomes();
                inner = self.inner_write();
            }
            Self::forget_retired(&mut inner, tx);
            self.publish_savepoints(&inner);
            return;
        }
        let family = Self::collect_family(&inner, tx);

        // Each sub-transaction's outcome is written down before its parent link
        // is dropped. Without this the link is the *only* record of how it ended,
        // and the link is in memory: after a restart `outcome(sub)` would find
        // nothing and report not-committed, so every row written inside a
        // savepoint of a committed transaction would silently disappear.
        // `a_savepoints_outcome_survives_a_restart` is that failure.
        let parent_outcome = self.status.outcome(tx);
        for id in &family {
            if *id == tx {
                continue;
            }
            let resolved = if inner.rolled_back.contains(id) {
                TxOutcome::Aborted
            } else {
                parent_outcome
            };
            self.status.record(*id, resolved);
        }
        // Once they are all recorded, as one record, and before any of them
        // stops counting as running.
        self.status.copy_outcomes();

        // Now the bookkeeping can go. Keeping it would make `parent` and
        // `rolled_back` grow for the life of the process, one entry per
        // savepoint ever opened.
        for id in family {
            Self::forget_retired(&mut inner, id);
        }
        self.publish_savepoints(&inner);
    }

    /// Drops every record of `id`, which has retired.
    fn forget_retired(inner: &mut Inner, id: TxId) {
        inner.running.remove(&id);
        inner.pinned.remove(&id);
        inner.statement_scoped.remove(&id);
        inner.renewed.retain(|(_, by, _)| *by != id);
        inner.rolled_back.remove(&id);
        inner.wrote.remove(&id);
        inner.owner_only.remove(&id);
        if let Some(parent) = inner.parent.remove(&id) {
            if let Some(kids) = inner.children.get_mut(&parent) {
                kids.retain(|k| *k != id);
            }
        }
        inner.children.remove(&id);
    }

    /// Opens a savepoint inside `parent` and returns the sub-transaction id that
    /// writes should now carry.
    ///
    /// The sub-transaction inherits `parent`'s snapshot: a savepoint changes what
    /// can be *discarded*, never what can be *seen*.
    pub fn begin_savepoint(&self, parent: TxId) -> TxId {
        let id = self.begin();
        let mut inner = self.inner_write();
        inner.parent.insert(id, parent);
        inner.children.entry(parent).or_default().push(id);
        // Share the parent's pinned snapshot, if it has one, so a repeatable-read
        // transaction does not silently start seeing new commits after a
        // savepoint.
        if let Some(snapshot) = inner.pinned.get(&parent).cloned() {
            inner.pinned.insert(id, snapshot);
        }
        // A savepoint is as rollback-able as its parent, so it never qualifies
        // for the in-place fast path even if the parent somehow did.
        inner.statement_scoped.remove(&id);
        self.publish_savepoints(&inner);
        id
    }

    /// Discards `tx` and everything it contains, leaving its parent running.
    ///
    /// The writes stay on disk; marking them rolled back is what makes them
    /// invisible, and reclamation removes them once no snapshot can reach them —
    /// the same mechanism as a whole-transaction abort.
    pub fn rollback_savepoint(&self, tx: TxId) {
        let mut inner = self.inner_write();
        // Everything opened inside `tx` goes with it: a savepoint's parent is
        // the one open when it was made, so what `tx` contains is what lies
        // under it. Never told by the id: every savepoint of a higher one was
        // taken, another session's included, whose block then committed
        // without the rows it had written since its `SAVEPOINT`.
        for id in Self::collect_family(&inner, tx) {
            inner.rolled_back.insert(id);
            inner.running.remove(&id);
            inner.pinned.remove(&id);
            inner.renewed.retain(|(_, by, _)| *by != id);
        }
        self.publish_savepoints(&inner);
        drop(inner);
        // A conflict wait on one of its versions can go on now.
        self.signal_ended();
    }

    /// Merges `tx` into its parent: its writes now stand or fall with it.
    ///
    /// Nothing has to move, because a sub-transaction already resolves through
    /// its parent. Releasing only means it can no longer be rolled back on its
    /// own, which the caller enforces by dropping it from the savepoint stack.
    ///
    /// It stays running until its family retires with the parent
    /// (`retire_family`). Taken out here, a snapshot taken while the parent
    /// ran counted the savepoint as not running then, so the moment the
    /// parent committed, a statement still reading under that snapshot saw
    /// the savepoint's writes and not the parent's own: a transfer's debit
    /// without its credit. Every MySQL and SQL Server statement in a block
    /// runs under a released savepoint (protocheck bank: SUM over accounts
    /// off by one transfer in 311 of 405 reads).
    pub fn release_savepoint(&self, tx: TxId) {
        let _ = tx;
    }

    /// The top-level transaction `tx` belongs to: `tx` itself unless it is a
    /// savepoint, in which case the transaction that opened its chain.
    ///
    /// Lock-free when no savepoint exists, which is nearly always. A caller can
    /// only hold a savepoint id it was handed after the savepoint was
    /// published, so the zero count cannot hide one from it.
    pub fn top_level(&self, tx: TxId) -> TxId {
        if self.savepoints.load(Ordering::Acquire) == 0 || tx < self.oldest_savepoint.load(Ordering::Acquire) {
            return tx;
        }
        let inner = self.inner.read();
        let mut current = tx;
        while let Some(parent) = inner.parent.get(&current).copied() {
            current = parent;
        }
        current
    }

    /// Every id belonging to `tx`: itself, and every savepoint opened under it.
    pub fn family_of(&self, tx: TxId) -> BTreeSet<TxId> {
        let inner = self.inner.read();
        Self::collect_family(&inner, tx)
    }

    /// `tx` and everything opened under it, transitively.
    ///
    /// Walks the child map, so the cost is the size of this family. The earlier
    /// version swept `parent` to a fixpoint, which made every commit — savepoints
    /// or not — proportional to every savepoint the process had ever opened.
    ///
    /// The set is built at once, of all of them: every statement of a block
    /// takes this, a block of many statements has as many savepoints, and an
    /// insert for each was most of the time under `inner`'s read lock.
    fn collect_family(inner: &Inner, tx: TxId) -> BTreeSet<TxId> {
        if tx == NO_TX {
            return BTreeSet::new();
        }
        // A savepoint has one parent, older than it: each is met once.
        let mut family = vec![tx];
        let mut next = 0;
        while let Some(id) = family.get(next).copied() {
            if let Some(kids) = inner.children.get(&id) {
                family.extend_from_slice(kids);
            }
            next += 1;
        }
        family.into_iter().collect()
    }

    /// Starts a transaction and returns its id.
    ///
    /// Waits for any in-place overwrite to land first: a snapshot taken in the
    /// middle of one would read the new bytes for a row it is entitled to see
    /// unchanged. See [`TransactionManager::try_begin_in_place`].
    pub fn begin(&self) -> TxId {
        self.begin_inner(false, false)
    }

    /// `begin`, optionally marking the transaction statement-scoped in the
    /// same critical section — so no observer of `inner` can see an
    /// autocommit transaction running but not yet statement-scoped, and the
    /// begin takes the write lock once rather than twice.
    /// Writes a reservation mark of at least `target` durably, in mark
    /// order with every other raise; returns the mark on disk.
    fn write_reservation(&self, writer: &IdReservation, target: TxId) -> std::io::Result<TxId> {
        let mut written = self.reservation_written.lock();
        if *written >= target {
            return Ok(*written);
        }
        writer.write_mark(target, self.status.wal().as_ref())?;
        *written = target;
        Ok(target)
    }

    /// Raises the reservation a block past the current mark, with no lock a
    /// `begin` needs held: started once half a block is left, so the sync
    /// lands before the ids run out and no `begin` waits on the disk. A
    /// failure leaves the mark where it is; the `begin` that reaches it
    /// raises it itself, and reports.
    fn raise_reservation_early(&self, writer: IdReservation) {
        let target = writer.reserved().saturating_add(writer.block());
        if let Ok(mark) = self.write_reservation(&writer, target) {
            self.reservation.lock().raised_to(mark);
        }
        self.reservation_raising.store(false, Ordering::Release);
    }

    fn begin_inner(&self, statement_scoped: bool, owner_only: bool) -> TxId {
        let (id, early) = self.begin_locked(statement_scoped, owner_only);
        if let Some(writer) = early {
            self.raise_reservation_early(writer);
        }
        id
    }

    fn begin_locked(&self, statement_scoped: bool, owner_only: bool) -> (TxId, Option<IdReservation>) {
        let mut in_place = lock(&self.in_place);
        while *in_place > 0 {
            in_place = self
                .in_place_done
                .wait(in_place)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        // Held past the `inner` lock below, so a `try_begin_in_place` cannot
        // observe an empty `running` set that this call is about to fill.
        let _latched = in_place;

        // The id is made durable as reserved *before* it is handed out, and
        // with no lock a reader needs: the write is a sync, once a block.
        // Holding `reservation` through the hand-out below is what makes the
        // check exact: every write of `next_id` happens under it, so the value
        // read here is the id `inner` gives out.
        let mut reservation = self.reservation.lock();
        let next = self.next_id.load(Ordering::Acquire);
        if next >= reservation.reserved() {
            // Retried by every `begin` while it fails: the mark stays below
            // `next` until one succeeds. Only here does a `begin` wait on the
            // disk: when an early raise did not land in time, or failed.
            let covered = reservation.cover_via(next, |r, mark| self.write_reservation(r, mark));
            self.note_reservation(&reservation, covered);
        }
        // Fewer than half a block left once this id is out: this `begin`
        // raises the mark after it has let go of every lock (one at a time;
        // not while raising fails, which the path above owns).
        let early = (reservation.is_durable()
            && reservation.reserved().saturating_sub(next + 1) < reservation.block() / 2
            && self.unreserved_from.load(Ordering::Acquire) == TxId::MAX
            && !self.reservation_raising.swap(true, Ordering::AcqRel))
        .then(|| reservation.clone());

        let mut inner = self.inner_write();
        let id = inner.next_id;
        debug_assert_eq!(id, next, "an id was handed out outside the reservation lock");
        inner.next_id += 1;
        inner.running.insert(id);
        if statement_scoped {
            inner.statement_scoped.insert(id);
        }
        if owner_only {
            inner.owner_only.insert(id);
        }
        self.next_id.store(inner.next_id, Ordering::Release);
        self.status.record(id, TxOutcome::InProgress);
        // Noted at the begin, before any snapshot the transaction reads
        // with: a block's snapshot is taken at BEGIN, and a point noted at a
        // later statement (or at the first write) claimed entries its reads
        // did not include, and two nodes committed the same increment.
        // A statement's lock owner holds no snapshot and writes nothing.
        #[cfg(feature = "sharding_raft")]
        if !owner_only && crate::core::shard::certified::enabled() {
            self.cert_points.lock().insert(id, crate::core::shard::certified::visible_through());
        }
        (id, early)
    }

    /// Running transactions that are not statement-scoped. Test-only: the
    /// invariant test below asserts it never counts an autocommit one.
    #[cfg(test)]
    fn running_not_scoped(&self) -> usize {
        let inner = self.inner.read();
        inner
            .running
            .iter()
            .filter(|id| !inner.statement_scoped.contains(id))
            .count()
    }

    /// The two-lock `begin_autocommit` this replaced, kept for the A/B bench.
    #[cfg(test)]
    fn begin_autocommit_two_locks(&self) -> TxId {
        let id = self.begin();
        self.inner_write().statement_scoped.insert(id);
        id
    }

    /// Records that `tx` has stamped a row version, so its outcome has to be
    /// made durable when it ends.
    ///
    /// Called from the write paths themselves rather than inferred from the
    /// shape of the statement: a `SELECT` carrying a data-modifying CTE writes
    /// rows, and classifying it by its purpose would mark it read-only and drop
    /// the outcome record for a transaction whose rows are on disk. Those rows
    /// would come back after a restart as debris.
    pub fn mark_wrote(&self, tx: TxId) {
        // Neither is a real transaction: `FROZEN_TX` stamps rows that predate
        // versioning and outlive every snapshot, and nothing ever retires
        // either, so an entry for them would never be removed.
        if tx == NO_TX || tx == FROZEN_TX {
            return;
        }
        if self.last_writer.load(Ordering::Acquire) == tx {
            return;
        }
        self.inner_write().wrote.insert(tx);
        // Stored after the insert and with release ordering, so a thread that
        // takes the fast path above also sees the entry the hint stands for.
        self.last_writer.store(tx, Ordering::Release);
    }

    /// True when `tx`, or any savepoint under it, stamped a row version.
    ///
    /// Ask *before* committing: `commit` retires the family and clears this.
    pub fn wrote_family(&self, tx: TxId) -> bool {
        let inner = self.inner.read();
        if inner.wrote.contains(&tx) {
            return true;
        }
        // No savepoint under it: nothing else can have written for it.
        if inner.children.get(&tx).is_none_or(|kids| kids.is_empty()) {
            return false;
        }
        // A savepoint's writes are the transaction's writes. Checking only the
        // top-level id would call a block read-only because everything in it
        // was written inside a `SAVEPOINT`.
        Self::collect_family(&inner, tx)
            .iter()
            .any(|id| inner.wrote.contains(id))
    }

    /// The transactions still open that have stamped a row version, each as
    /// its top-level one.
    pub fn open_writers(&self) -> Vec<TxId> {
        let inner = self.inner.read();
        let mut open: Vec<TxId> = inner
            .wrote
            .iter()
            .filter(|tx| inner.running.contains(tx))
            .map(|tx| {
                let mut top = *tx;
                while let Some(parent) = inner.parent.get(&top) {
                    top = *parent;
                }
                top
            })
            .collect();
        open.sort_unstable();
        open.dedup();
        open
    }

    /// Prepares `tx` (PostgreSQL's `PREPARE TRANSACTION`): its outcome
    /// recorded `0b11` and made durable, the transaction left running and
    /// invisible until [`Self::commit`] or [`Self::abort`] decides it, in this
    /// run or after a restart (sharding-plan.md B5).
    ///
    /// Answers the savepoints still in it, which are recorded prepared with
    /// it (and the ones rolled back, aborted). Their rows carry their own
    /// ids, and what ties those to `tx` is only in memory: the caller writes
    /// them down with the transaction, and the next open hands them back
    /// ([`Self::adopt_prepared`]). Not only a block with a `SAVEPOINT` has
    /// them: an `UPDATE` or `DELETE` of several rows runs in one of its own.
    #[cfg(feature = "sharding_2pc")]
    pub fn prepare(&self, tx: TxId) -> std::io::Result<Vec<TxId>> {
        let (live, rolled_back): (Vec<TxId>, Vec<TxId>) = {
            let inner = self.inner.read();
            if !inner.running.contains(&tx) {
                return Err(std::io::Error::other(format!("transaction {tx} is not running")));
            }
            Self::collect_family(&inner, tx).into_iter().partition(|id| !inner.rolled_back.contains(id))
        };
        self.status.record_prepared_family(&live, &rolled_back);
        // Not `flush`: another session's commit may have staged these records
        // since and left their sync for later, and `flush` would then return
        // at once. A power loss would find the line without the outcomes.
        self.status.flush_all()?;
        Ok(live.into_iter().filter(|id| *id != tx).collect())
    }

    /// Settles the transactions found prepared at open, before anything
    /// reads a row: `families`, each a transaction and its savepoints as
    /// [`Self::prepare`] answered them, are every one that was written down
    /// under a global id. Answers how each stands, in their order:
    /// `InProgress` for one that is still to be decided.
    ///
    /// - One still to be decided is one transaction again: its savepoints
    ///   resolve through it.
    /// - One whose outcome reached the disk for some of its ids alone (a
    ///   crash between a commit's record and its savepoints') gets it for
    ///   all of them. A commit wins over an abort, since an abort is never
    ///   followed by a commit.
    /// - A prepared id in none of them was being prepared when the server
    ///   stopped: its client was not answered, and nothing can name it to
    ///   end it. Aborted.
    ///
    /// Not to be called when the global ids could not be read: every prepared
    /// id then stays as it is, running.
    #[cfg(feature = "sharding_2pc")]
    pub fn adopt_prepared(&self, families: &[(TxId, Vec<TxId>)]) -> std::io::Result<Vec<TxOutcome>> {
        // As recorded, and before anything is changed: a start that could not
        // read the names leaves them to a later one, and one that had ended
        // may be forgotten by then.
        let mut ends: Vec<Vec<TxOutcome>> = Vec::with_capacity(families.len());
        for (root, savepoints) in families {
            ends.push(std::iter::once(root).chain(savepoints).map(|id| self.status.recorded_outcome(*id)).collect::<Result<_, _>>()?);
        }
        let mut inner = self.inner_write();
        let mut nameless: BTreeSet<TxId> = self.status.prepared_at_open().iter().copied().collect();
        let mut stands = Vec::with_capacity(families.len());
        for ((root, savepoints), mut ended) in families.iter().zip(ends) {
            let ids = || std::iter::once(root).chain(savepoints);
            for id in ids() {
                nameless.remove(id);
            }
            ended.retain(|o| *o != TxOutcome::InProgress);
            let outcome = if ended.contains(&TxOutcome::Committed) {
                TxOutcome::Committed
            } else if !ended.is_empty() {
                TxOutcome::Aborted
            } else {
                TxOutcome::InProgress
            };
            stands.push(outcome);
            if outcome == TxOutcome::InProgress {
                for id in savepoints {
                    inner.parent.insert(*id, *root);
                }
                if !savepoints.is_empty() {
                    inner.children.insert(*root, savepoints.clone());
                }
                continue;
            }
            for id in ids() {
                if self.status.outcome(*id) == TxOutcome::InProgress {
                    self.status.record(*id, outcome);
                }
                Self::forget_retired(&mut inner, *id);
            }
        }
        for id in nameless {
            log::warn!("transaction {id} was being prepared when the server stopped, and has no name to end it by: rolled back");
            self.status.record(id, TxOutcome::Aborted);
            Self::forget_retired(&mut inner, id);
        }
        self.publish_savepoints(&inner);
        drop(inner);
        self.status.flush_all()?;
        Ok(stands)
    }

    /// Prepared transaction `tx`, of an earlier run, only locked rows. An open
    /// takes every prepared id for a writer's until it is told otherwise.
    #[cfg(feature = "sharding_2pc")]
    pub fn adopted_wrote_nothing(&self, tx: TxId) {
        let mut inner = self.inner_write();
        for id in Self::collect_family(&inner, tx) {
            inner.wrote.remove(&id);
        }
    }

    /// Ends `tx` successfully.
    ///
    /// The durable record is written **before** the transaction leaves the
    /// running set. In the other order a reader could take a snapshot that
    /// excludes `tx` from `running` — and so consults the status log — in the
    /// window before the log says it committed, and would read its rows as
    /// aborted.
    pub fn commit(&self, tx: TxId) {
        // An aborted transaction never becomes committed: its versions were
        // given up (and others may have written over them), and recording a
        // commit over the abort brought them back beside the rows that
        // replaced them. A caller that gets here has a bug; the abort stands.
        if self.status.outcome(tx) == TxOutcome::Aborted {
            log::error!("transaction {tx} was asked to commit after it aborted; it stays aborted");
            self.retire_family(tx);
            self.signal_ended();
            return;
        }
        self.record_commit(tx);
        self.committed.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        commit_test_hooks::recorded(self, tx);
        self.retire_family(tx);
        self.signal_ended();
        self.maybe_settle();
    }

    /// Records `tx` committed, and with it, as one record, the outcomes of
    /// its savepoints: their rows carry their own ids, and what ties those to
    /// `tx` is only in memory.
    fn record_commit(&self, tx: TxId) {
        let family: Option<(Vec<TxId>, Vec<TxId>)> = {
            let inner = self.inner.read();
            // The usual transaction opened none.
            inner.children.get(&tx).is_some_and(|kids| !kids.is_empty()).then(|| {
                Self::collect_family(&inner, tx).into_iter().partition(|id| !inner.rolled_back.contains(id))
            })
        };
        match family {
            Some((live, rolled_back)) => self.status.record_committed_family(&live, &rolled_back),
            None => self.status.record(tx, TxOutcome::Committed),
        }
    }

    /// Ends `tx` without effect. Its versions stay on disk until vacuumed, but
    /// no snapshot will ever see them.
    pub fn abort(&self, tx: TxId) {
        self.status.record(tx, TxOutcome::Aborted);
        self.aborted.fetch_add(1, Ordering::Relaxed);
        // A ledger table's rows this transaction wrote are never chained,
        // nor those of its released savepoints, which only its commit would
        // have taken (they stayed pending, in memory, for good).
        if crate::core::ledger_hooks::installed() {
            for id in self.family_of(tx) {
                crate::core::ledger_hooks::discard(id);
            }
        }
        crate::core::ledger_hooks::discard(tx);
        self.retire_family(tx);
        self.signal_ended();
        self.maybe_settle();
    }

    /// The highest id the status log may settle below: the oldest running
    /// transaction, and no higher than the oldest live snapshot's `xmin`.
    ///
    /// The first is what makes settling sound — every id below it has a
    /// final, recorded outcome (`commit` and `abort` record before retiring)
    /// and no new id can be assigned below it. The second is not needed for
    /// outcomes, which no snapshot can change, but keeps the settled horizon
    /// no further ahead than the version horizon (`VersionHorizon::sample`).
    pub fn settle_bound(&self) -> TxId {
        let running = self.oldest_active();
        let snapshots = self.snapshots.oldest().unwrap_or(TxId::MAX);
        running.min(snapshots)
    }

    /// Registers a table with the [`ForgetRegistry`], at the horizon already
    /// forgotten.
    pub fn register_table(&self) -> ForgetHandle {
        let floor = self.status.forgotten_below();
        let mut state = self.forget.state.lock();
        state.next_handle += 1;
        let id = state.next_handle;
        state.tables.insert(id, floor);
        ForgetHandle {
            registry: Arc::clone(&self.forget),
            id,
        }
    }

    /// Holds forgetting off until the returned guard drops. For a reopen of a
    /// table's existing files.
    pub fn forget_pause(&self) -> ForgetPause {
        self.forget.state.lock().paused += 1;
        ForgetPause {
            registry: Arc::clone(&self.forget),
        }
    }

    /// Forgets which ids below every table's horizon aborted, if that has
    /// moved. Returns the forgotten horizon.
    ///
    /// The minimum is taken and applied under the registry's lock, so no table
    /// registers or pauses in between. Also capped by what the status log has
    /// settled: only settled outcomes are forgotten.
    pub fn try_forget(&self) -> TxId {
        let state = self.forget.state.lock();
        if state.paused > 0 {
            return self.status.forgotten_below();
        }
        let min = state.tables.values().copied().min().unwrap_or(TxId::MAX);
        let forgotten = self.status.forget_below(min);
        self.assert_no_running_id_settled();
        forgotten
    }

    /// Settles the status log up to [`Self::settle_bound`] now. Returns the
    /// horizon reached.
    pub fn settle_now(&self) -> TxId {
        let reached = self.status.settle_below(self.settle_bound());
        self.assert_no_running_id_settled();
        reached
    }

    /// The status log never settles, and so never forgets, an id still in
    /// progress: a statement's owner O must read `InProgress` for its whole
    /// life (§7 Owner), and a block's root for its own. Settling is bounded by
    /// `oldest_active`, which only rises, so the settled horizon stays at or
    /// below the oldest running id.
    #[inline]
    fn assert_no_running_id_settled(&self) {
        debug_assert!(
            self.status.settled_below() <= self.oldest_active(),
            "the status log settled past running id {} (settled below {})",
            self.oldest_active(),
            self.status.settled_below()
        );
    }

    /// How often, in transaction ids, a commit tries to settle. Tests shrink it.
    pub fn set_settle_window(&self, ids: u64) {
        self.settle_window.store(ids.max(4096), Ordering::Relaxed);
        self.next_settle_at.store(0, Ordering::Relaxed);
    }

    /// Keeps the status log's bitmap to roughly the transactions still in
    /// play, so memory stops growing two bits per transaction ever run.
    ///
    /// Cheap when not due — one load and a compare — and tried at most once
    /// per quarter window of ids; a horizon held back by a long transaction or
    /// snapshot does not turn every commit into a settle attempt.
    fn maybe_settle(&self) {
        if !self.status.settles() {
            return;
        }
        let next = self.next_id.load(Ordering::Acquire);
        if next < self.next_settle_at.load(Ordering::Relaxed) {
            return;
        }
        if self
            .settling
            .swap(true, Ordering::Acquire)
        {
            return;
        }
        let window = self.settle_window.load(Ordering::Relaxed);
        self.next_settle_at.store(next + window / 4, Ordering::Relaxed);
        if next.saturating_sub(self.status.settled_below()) >= window {
            self.settle_now();
        }
        self.settling.store(false, Ordering::Release);
    }

    /// Certified replication: the index `tx` began at ([`Self::cert_points`]).
    /// The first id this run could issue (`opened_at`).
    pub fn opened_at(&self) -> TxId {
        self.opened_at
    }

    pub fn cert_point(&self, tx: TxId) -> Option<u64> {
        let points = self.cert_points.lock();
        if points.is_empty() {
            return None;
        }
        points.get(&tx).copied()
    }

    fn cert_points_forget(&self, tx: TxId) {
        let mut points = self.cert_points.lock();
        if !points.is_empty() {
            points.remove(&tx);
        }
    }

    /// How `tx` ended.
    pub fn outcome(&self, tx: TxId) -> TxOutcome {
        if tx == FROZEN_TX {
            return TxOutcome::Committed;
        }

        // Nothing to walk: `rolled_back` cannot contain `tx` and `parent`
        // cannot name it, so the answer is whatever the log says.
        //
        // Racing with a savepoint being opened is not a new hazard. The locked
        // version resolved the chain as it stood when it took the lock, and a
        // reader that got there first read the same absent parent this reads.
        // Nor can a reader reach this with a sub-transaction id it has not
        // already seen stamped on a row — and that row was written after the
        // savepoint was published, through storage that synchronises them.
        if self.savepoints.load(Ordering::Acquire) == 0 {
            return self.status.outcome(tx);
        }
        // Older than every savepoint still on the books: neither map can
        // hold it (see `oldest_savepoint`).
        if tx < self.oldest_savepoint.load(Ordering::Acquire) {
            return self.status.outcome(tx);
        }

        // A sub-transaction has no outcome of its own: rolled back explicitly,
        // or whatever its parent turns out to be. Resolving here rather than at
        // each call site means every reader — visibility, reclamation, conflict
        // detection — treats a savepoint the same way without knowing about them.
        let mut current = tx;
        loop {
            let inner = self.inner.read();
            if inner.rolled_back.contains(&current) {
                return TxOutcome::Aborted;
            }
            match inner.parent.get(&current).copied() {
                Some(parent) => {
                    drop(inner);
                    current = parent;
                }
                None => {
                    drop(inner);
                    return self.status.outcome(current);
                }
            }
        }
    }

    /// How `tx` ended, whether or not that is forgotten
    /// ([`StatusLog::recorded_outcome`]): what to ask of an id that did not
    /// come from a row.
    pub fn recorded_outcome(&self, tx: TxId) -> std::io::Result<TxOutcome> {
        let answer = self.outcome(tx);
        // The horizon only rises: with `tx` not below it now, it was not when
        // the answer was given.
        if tx == FROZEN_TX || tx >= self.status.forgotten_below() {
            return Ok(answer);
        }
        self.status.recorded_outcome(tx)
    }

    /// Ends enough transactions for every id so far to be settled, and forgets
    /// them, as the sweep of every table lets the log do. Only for a test in
    /// which no row carries an id that did not commit.
    #[cfg(test)]
    pub(crate) fn forget_all_so_far(&self) {
        let last = self.next_id();
        while self.next_id() < last + 8192 {
            self.abort(self.begin());
        }
        self.settle_now();
        self.status.forget_below(TxId::MAX);
        assert!(self.status.forgotten_below() > last, "ids up to {last} are not forgotten");
    }

    /// `inner`, to change: every writer takes it here, so that the epoch a
    /// [`LaneView`] is checked against moves before anything a snapshot is
    /// made of does.
    #[inline]
    fn inner_write(&self) -> parking_lot::RwLockWriteGuard<'_, Inner> {
        let inner = self.inner.write();
        self.lane_epoch.fetch_add(1, Ordering::SeqCst);
        inner
    }

    /// A number that is the same at two moments only when a snapshot taken at
    /// either sees the same ([`Self::lane_view`] says why).
    #[inline]
    pub(crate) fn lane_moment(&self) -> u64 {
        self.lane_epoch.load(Ordering::SeqCst)
    }

    /// A snapshot taken now outside any transaction, for a read that begins
    /// and ends on the calling thread within microseconds
    /// (`Table::express_point`): what [`Self::snapshot`]`(NO_TX)` sees, held
    /// against reclamation as that one is, without the lock, the set and the
    /// registration that one costs.
    ///
    /// Two things make it cheap. The snapshot itself is kept from one read
    /// to the next, by every thread: a snapshot is the next id and the
    /// running set, both of `inner`, and every writer of `inner` raises
    /// [`Self::lane_epoch`] under its lock before it changes either. So
    /// while the epoch a snapshot was taken at stands, taking another would
    /// give the same one. And it is held against reclamation by announcing
    /// its `xmin` in a cell of the calling thread's
    /// (`SnapshotRegistry::announce`), not by an entry in the registry's map.
    ///
    /// The order is announce, then check the epoch again. A horizon is read
    /// as the oldest running transaction and then the oldest snapshot
    /// (`VersionHorizon::sample`, [`Self::settle_bound`]). One that reads
    /// the cells after the announcement is bounded by it. One that read them
    /// before read the oldest running transaction earlier still, and this
    /// snapshot, the one that would be taken at the later check, has an
    /// `xmin` no lower than that: the same argument that covers a snapshot
    /// registered after a horizon was read.
    ///
    /// `None` when it cannot be had this way (the epoch keeps moving, every
    /// cell of this thread's is taken): the caller reads another way.
    pub fn lane_view(&self) -> Option<LaneView<'_>> {
        for _ in 0..3 {
            let epoch = self.lane_epoch.load(Ordering::SeqCst);
            let kept = self.lane_snapshot.load();
            let current = match kept.as_ref() {
                Some(snapshot) if snapshot.epoch == epoch => kept,
                _ => {
                    let fresh = {
                        let inner = self.inner.read();
                        // Under the lock no writer is between raising the
                        // epoch and its change: this is the epoch of what
                        // is read here.
                        let epoch = self.lane_epoch.load(Ordering::SeqCst);
                        Arc::new(LaneSnapshot { epoch, snapshot: Self::unregistered_snapshot_locked(&inner, NO_TX) })
                    };
                    self.lane_snapshot.store(Some(fresh));
                    continue;
                }
            };
            let xmin = current.as_ref().expect("matched as Some").snapshot.xmin;
            let cell = self.snapshots.announce(xmin)?;
            if self.lane_epoch.load(Ordering::SeqCst) != epoch {
                cell.store(0, Ordering::SeqCst);
                continue;
            }
            return Some(LaneView { snapshot: current, manager: self, cell });
        }
        None
    }

    /// A snapshot for a statement running under `own`, or outside any
    /// transaction if `own` is [`NO_TX`].
    pub fn snapshot(&self, own: TxId) -> Snapshot {
        let inner = self.inner.read();
        // A transaction that pinned one reuses it, however many statements it
        // runs. This is what makes a repeated read repeatable.
        if let Some(pinned) = inner.pinned.get(&own) {
            if self.savepoints.load(Ordering::Acquire) == 0 {
                return pinned.clone();
            }
            // What the snapshot *sees* is fixed; which ids are *mine* is not.
            // A savepoint inherits its parent's pinned snapshot, whose family
            // was the parent's at pin time, so a row written inside the
            // savepoint — or inside one since released — carried an id the
            // snapshot counted as somebody else's that started after it, and
            // the transaction could not see its own insert. The family is
            // therefore taken as it stands now.
            let family = Self::family_locked(&inner, own);
            let mut snapshot =
                Snapshot::at_with_family(pinned.xmax, (*pinned.running).clone(), own, family);
            snapshot.registration = pinned.registration.clone();
            return snapshot;
        }
        self.snapshot_now_locked(&inner, own)
    }

    /// A snapshot taken now for `own`, ignoring any it has pinned.
    ///
    /// For work that is physical rather than logical: a table rewrite copies
    /// every row that exists, and must not be narrowed to what a `REPEATABLE
    /// READ` transaction happened to see at its first statement — rows others
    /// committed since are just as real, and a rewrite that read through the
    /// pin would drop them. `own`'s uncommitted writes are included as they
    /// are in [`Self::snapshot`].
    pub fn snapshot_now(&self, own: TxId) -> Snapshot {
        let inner = self.inner.read();
        self.snapshot_now_locked(&inner, own)
    }

    /// One moment as `tx` sees it, and as everyone sees it without what `tx`
    /// has written: what differs between the two is `tx`'s own work.
    pub(crate) fn snapshots_with_and_without(&self, tx: TxId) -> (Snapshot, Snapshot) {
        let inner = self.inner.read();
        (self.snapshot_now_locked(&inner, tx), self.snapshot_now_locked(&inner, FROZEN_TX))
    }

    /// Registered while `inner` is still held, so no transaction can retire —
    /// and move `oldest_active` past this snapshot's `xmin` — before the
    /// registry covers it. With the order `VersionHorizon::sample` reads the
    /// two in, that leaves no instant at which a live snapshot is covered by
    /// neither.
    fn snapshot_now_locked(&self, inner: &Inner, own: TxId) -> Snapshot {
        let mut snapshot = Self::unregistered_snapshot_locked(inner, own);
        snapshot.registration = Some(self.snapshots.register(&snapshot));
        snapshot
    }

    fn unregistered_snapshot_locked(inner: &Inner, own: TxId) -> Snapshot {
        // A transaction does not count itself as running: it sees its own
        // writes, which `Snapshot::sees` handles through `own`, and listing it
        // here would only make the fast path fire less often.
        //
        // With no savepoint open anywhere, `own`'s family is `own` alone
        // (`family_locked` would walk an empty `parent` and return just it),
        // so the set is not built. This runs under `inner`'s read lock on
        // every statement, which writers (`begin`, `retire_family`) wait on.
        if own != NO_TX && inner.parent.is_empty() {
            let running: BTreeSet<TxId> = inner.running.iter().copied().filter(|id| *id != own).collect();
            return Snapshot::at_own(inner.next_id, running, own);
        }
        let family = Self::family_locked(inner, own);
        let running: BTreeSet<TxId> = inner.running.difference(&family).copied().collect();
        Snapshot::at_with_family(inner.next_id, running, own, family)
    }

    /// Every id `own` counts as its own: itself, the savepoints under it, and
    /// the transactions it is a savepoint of.
    ///
    /// That is the whole tree under `own`'s top-level transaction: a
    /// savepoint's *ancestors* are its own (a write made before it was opened
    /// carries the outer id and must stay visible inside it), and so is every
    /// descendant of any of them, released ones included. Walked down from the
    /// root through `children`, once.
    ///
    /// It was a fixed point over the whole `parent` map, every open
    /// transaction's savepoints, repeated until nothing changed, under the
    /// read lock every statement takes. A released savepoint stays in that map
    /// until its transaction ends, and every MySQL and SQL Server statement in
    /// a block opens one, so a transaction of N statements paid O(N) set
    /// inserts per statement: 2 000 savepointed UPDATEs ran 2.3x the time of
    /// the same UPDATEs bare, a third of it in this function.
    fn family_locked(inner: &Inner, own: TxId) -> BTreeSet<TxId> {
        if own == NO_TX {
            return BTreeSet::new();
        }
        let mut root = own;
        while let Some(parent) = inner.parent.get(&root).copied() {
            root = parent;
        }
        Self::collect_family(inner, root)
    }

    /// `snapshot` as `tx` reads under it: itself when it was taken for `tx`,
    /// and for a savepoint opened since in the transaction it was taken for,
    /// the same moment with that savepoint's writes among its own. `None` for
    /// any other transaction.
    pub(crate) fn snapshot_within(&self, snapshot: &Snapshot, tx: TxId) -> Option<Snapshot> {
        if snapshot.is_mine(tx) {
            return Some(snapshot.clone());
        }
        if snapshot.own == NO_TX || self.savepoints.load(Ordering::Acquire) == 0 {
            return None;
        }
        let family = Self::family_locked(&self.inner.read(), tx);
        if !family.contains(&snapshot.own) {
            return None;
        }
        let mut seen = Snapshot::at_with_family(snapshot.xmax, (*snapshot.running).clone(), tx, family);
        seen.registration = snapshot.registration.clone();
        seen.skips_held = snapshot.skips_held;
        Some(seen)
    }

    /// The moment of `snapshot` with `tx`'s own writes among what it sees: a
    /// statement that took its snapshot and then runs in a block opened for
    /// it (`statement_snapshot::hand_over`).
    pub(crate) fn snapshot_as(&self, snapshot: &Snapshot, tx: TxId) -> Snapshot {
        let family = Self::family_locked(&self.inner.read(), tx);
        let mut seen = Snapshot::at_with_family(snapshot.xmax, (*snapshot.running).clone(), tx, family);
        seen.registration = snapshot.registration.clone();
        seen.skips_held = snapshot.skips_held;
        seen
    }

    /// What `snapshot`'s transaction would see now without the savepoints it
    /// has opened since: every commit so far, and of its own writes only those
    /// `snapshot` already counts as its own. The parts of a `WITH` tell by it
    /// what another transaction wrote from what the statement did itself.
    pub(crate) fn snapshot_now_as_of(&self, snapshot: &Snapshot) -> Snapshot {
        let inner = self.inner.read();
        let family = match &snapshot.family {
            Some(family) => (**family).clone(),
            None => BTreeSet::from([snapshot.own]),
        };
        let running: BTreeSet<TxId> = inner.running.difference(&family).copied().collect();
        let mut seen = Snapshot::at_with_family(inner.next_id, running, snapshot.own, family);
        seen.registration = Some(self.snapshots.register(&seen));
        seen
    }

    /// Fixes `tx`'s snapshot for its whole life, rather than one per statement.
    ///
    /// This is `REPEATABLE READ`. Taken at the point it is called rather than at
    /// `begin`, matching PostgreSQL: a transaction's snapshot is established by
    /// its first statement, so `BEGIN` followed by a long pause does not freeze
    /// the database's view at the pause.
    pub fn pin_snapshot(&self, tx: TxId) {
        let snapshot = self.snapshot(tx);
        self.inner_write().pinned.insert(tx, snapshot);
    }

    /// Fixes `tx`'s snapshot anew, taken now, with the transactions `late`
    /// left out as if they still ran (`shard::clock`, a snapshot at a
    /// timestamp they committed after). The caller holds a snapshot older
    /// than their commits, so what they replaced is still there, and this
    /// one keeps it: its `xmin` is no higher than the lowest of them.
    pub fn repin_without(&self, tx: TxId, late: &BTreeSet<TxId>) {
        let mut inner = self.inner_write();
        let family = Self::family_locked(&inner, tx);
        let mut running: BTreeSet<TxId> = inner.running.difference(&family).copied().collect();
        running.extend(late.iter().copied());
        let mut snapshot = Snapshot::at_with_family(inner.next_id, running, tx, family);
        snapshot.registration = Some(self.snapshots.register(&snapshot));
        inner.pinned.insert(tx, snapshot);
    }

    /// Has `tx`, and each transaction it is a savepoint of, read as of now
    /// while the result lives, for a statement that changes every row there
    /// is (`ALTER TABLE`): one committed after the pinned snapshot is one of
    /// them. `None` when nothing is pinned.
    ///
    /// The snapshots are held meanwhile, so that what they see is kept.
    pub(crate) fn unpinned(self: &Arc<Self>, tx: TxId) -> Option<Unpinned> {
        if !self.has_pinned_snapshot(tx) {
            return None;
        }
        let mut inner = self.inner_write();
        let mut held = Vec::new();
        let mut next = Some(tx);
        while let Some(id) = next {
            if let Some(snapshot) = inner.pinned.remove(&id) {
                inner.aside.insert(id, snapshot.clone());
                held.push((id, snapshot));
            }
            next = inner.parent.get(&id).copied();
        }
        drop(inner);
        Some(Unpinned { manager: Arc::clone(self), held })
    }

    /// The snapshot `tx`, or the transaction it is a savepoint of, has pinned
    /// for all its statements, while one has put it aside too
    /// ([`Self::unpinned`]), with `tx`'s writes as they stand now among its
    /// own. `None` when each statement takes one.
    #[cfg_attr(not(feature = "columnar"), allow(dead_code))]
    pub(crate) fn kept_snapshot(&self, tx: TxId) -> Option<Snapshot> {
        let found = {
            let inner = self.inner.read();
            let mut next = Some(tx);
            loop {
                let id = next?;
                if let Some(snapshot) = inner.pinned.get(&id).or_else(|| inner.aside.get(&id)) {
                    break snapshot.clone();
                }
                next = inner.parent.get(&id).copied();
            }
        };
        Some(self.snapshot_as(&found, tx))
    }

    /// Has `tx`, when it keeps its snapshot, read `table` from here on as the
    /// table is now: it has emptied it, or written every row of it again, and
    /// in PostgreSQL such a table holds no older version for anyone. `tx`
    /// holds it in ACCESS EXCLUSIVE, so nobody else changes it before `tx`
    /// ends. Undone with the savepoint it was done in, and in memory only: a
    /// restart ends the transaction.
    pub(crate) fn renew(&self, tx: TxId, table: &str) {
        if self.kept_snapshot(tx).is_none() {
            return;
        }
        let mut inner = self.inner_write();
        let snapshot = self.snapshot_now_locked(&inner, tx);
        inner.renewed.retain(|(t, by, _)| *by != tx || t != table);
        inner.renewed.push((table.to_string(), tx, snapshot));
        self.publish_savepoints(&inner);
    }

    /// `tx` has renamed table `from` to `to`: what [`Self::renew`] said of the
    /// one is of the other, and what it said of another `to` is not.
    pub(crate) fn renewed_renamed(&self, tx: TxId, from: &str, to: &str) {
        if self.renewals.load(Ordering::Acquire) == 0 {
            return;
        }
        let Some(kept) = self.kept_snapshot(tx) else { return };
        let mut inner = self.inner_write();
        let family = Self::family_locked(&inner, tx);
        let of = |name: &str| inner.renewed.iter().rev().find(|(t, by, _)| t == name && family.contains(by)).map(|(_, _, s)| s.clone());
        let (old, new) = (of(from), of(to));
        if old.is_none() && new.is_none() {
            return;
        }
        inner.renewed.push((to.to_string(), tx, old.unwrap_or(kept)));
        self.publish_savepoints(&inner);
    }

    /// What `seen`, a snapshot of a transaction, is for `table` when that
    /// transaction has renewed it ([`Self::renew`]): the later moment, the
    /// same writes counted as its own. `None` for any other table.
    #[inline]
    pub(crate) fn renewed_as(&self, seen: &Snapshot, table: &str) -> Option<Snapshot> {
        if self.renewals.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.renewed_found(seen, table)
    }

    #[cold]
    fn renewed_found(&self, seen: &Snapshot, table: &str) -> Option<Snapshot> {
        let inner = self.inner.read();
        if !inner.renewed.iter().any(|(t, _, _)| t == table) {
            return None;
        }
        let family = Self::family_locked(&inner, seen.own);
        let (_, _, now) = inner.renewed.iter().rev().find(|(t, by, _)| t == table && family.contains(by))?;
        let own = match &seen.family {
            Some(family) => (**family).clone(),
            None => BTreeSet::from([seen.own]),
        };
        let mut renewed = Snapshot::at_with_family(now.xmax, (*now.running).clone(), seen.own, own);
        renewed.registration = now.registration.clone();
        renewed.skips_held = seen.skips_held;
        Some(renewed)
    }

    /// Keeps every version the oldest live snapshot's bound keeps, while
    /// the result lives: a snapshot about to be taken with committed
    /// transactions left out ([`Self::repin_without`]) sees versions the
    /// precise rule would find nobody to see.
    pub fn hold_blind(&self) -> BlindHold {
        self.snapshots.blind.fetch_add(1, Ordering::AcqRel);
        BlindHold(Arc::clone(&self.snapshots))
    }

    /// Whether `tx` holds a pinned snapshot.
    pub fn has_pinned_snapshot(&self, tx: TxId) -> bool {
        self.inner.read().pinned.contains_key(&tx)
    }

    /// The lowest `xmin` of any live snapshot. A version deleted by a
    /// transaction at or above it may still be visible to that snapshot.
    pub fn oldest_snapshot_xmin(&self) -> Option<TxId> {
        self.snapshots.oldest()
    }

    /// What the precise version horizon decides from, read under one lock:
    /// the next id, the running set and every live snapshot. `None` while a
    /// live snapshot was taken without a copy (the setting was off then).
    ///
    /// A snapshot registered while this runs was taken under a read lock
    /// overlapping this one, so from the same running set: missing it is
    /// harmless, because the precise rule only frees what a snapshot of this
    /// state cannot see.
    pub fn precise_sample(&self) -> Option<crate::core::vacuum::PreciseSample> {
        let inner = self.inner.read();
        let views = self.snapshots.views()?;
        Some(crate::core::vacuum::PreciseSample {
            next: inner.next_id,
            running: inner.running.clone(),
            views,
        })
    }

    /// Live snapshots. Diagnostic.
    pub fn live_snapshots(&self) -> usize {
        self.snapshots.len()
    }

    /// The oldest transaction still running, or the next id to be assigned if
    /// none is.
    ///
    /// Nothing below this can still be in flight, so a version deleted by a
    /// transaction older than it is dead for every snapshot that will ever be
    /// taken — which is what makes it safe to reclaim.
    pub fn oldest_active(&self) -> TxId {
        let inner = self.inner.read();
        inner
            .running
            .iter()
            .next()
            .copied()
            .unwrap_or(inner.next_id)
    }

    /// Whether `tx` is still in the running set: begun and not yet retired.
    ///
    /// Not the same as an outcome of `InProgress`. [`Self::commit`] records
    /// the outcome first and retires the transaction after it, and a snapshot
    /// taken in between still lists `tx` as running, so it does not see the
    /// commit. A locker that let a writer's row mark go in that window kept
    /// a row whose latest version no snapshot it could take yet would show
    /// (`acquire_row_lock` in the executor).
    pub fn is_running(&self, tx: TxId) -> bool {
        self.inner.read().running.contains(&tx)
    }

    /// Whether `tx` has yet to end for a reader: in progress, or committed
    /// but not yet retired, so a snapshot taken now still cannot see its
    /// writes ([`Self::is_running`]). An abort is final at once: an aborted
    /// write is invisible to every snapshot, retired or not.
    ///
    /// What a wait or a lock handover must ask before acting on a read it
    /// takes next. Asking whether the outcome is `InProgress` handed on a
    /// row lock, a referenced key and a conflict wait in the window between
    /// a commit's record and its retirement, and the reader that followed
    /// read the rows as they were before the commit
    /// (`rql::row_lock_handover_tests`).
    pub fn unfinished(&self, tx: TxId) -> bool {
        match self.outcome(tx) {
            TxOutcome::InProgress => true,
            TxOutcome::Committed => tx != FROZEN_TX && self.is_running(tx),
            TxOutcome::Aborted => false,
        }
    }

    /// One past the highest id assigned so far.
    pub fn next_id(&self) -> TxId {
        self.next_id.load(Ordering::Acquire)
    }

    /// How many savepoint bookkeeping entries are outstanding.
    ///
    /// Exposed so a test can assert this returns to zero. These maps are
    /// consulted on the commit path, so an entry that is never removed costs
    /// more than memory — it shows up as a server that gets gradually slower and
    /// nothing pointing at why.
    pub fn bookkeeping_entries(&self) -> usize {
        let inner = self.inner.read();
        // The published count is what `outcome` trusts instead of this lock, so
        // every test that looks at the bookkeeping also checks it did not drift.
        debug_assert_eq!(
            self.savepoints.load(Ordering::Acquire),
            inner.parent.len() + inner.rolled_back.len(),
            "savepoint count drifted from the maps it mirrors"
        );
        debug_assert_eq!(
            self.oldest_savepoint.load(Ordering::Acquire),
            inner
                .parent
                .keys()
                .chain(inner.rolled_back.iter())
                .min()
                .copied()
                .unwrap_or(TxId::MAX),
            "oldest savepoint drifted from the maps it mirrors"
        );
        inner.parent.len() + inner.children.len() + inner.rolled_back.len()
    }

    /// True when no transaction is running.
    pub fn quiescent(&self) -> bool {
        self.inner.read().running.is_empty()
    }

    /// How many transactions are running. A savepoint is part of the
    /// transaction it is in, and a statement's lock owner of the statement,
    /// so neither is counted.
    pub fn open_count(&self) -> usize {
        let inner = self.inner.read();
        inner.running.iter().filter(|tx| !inner.parent.contains_key(tx) && !inner.owner_only.contains(tx)).count()
    }

    /// The log the status log stages outcomes in: the database root's.
    pub fn status_wal(&self) -> Option<std::sync::Arc<crate::core::wal::Wal>> {
        self.status.wal()
    }

    /// Flushes the durable record of outcomes.
    pub fn flush(&self) -> std::io::Result<()> {
        self.status.flush()
    }

    /// Makes every outcome recorded so far durable, whoever staged it. See
    /// [`StatusLog::flush_all`].
    pub fn flush_all(&self) -> std::io::Result<()> {
        self.status.flush_all()
    }

    /// Writes the outcome records without syncing them.
    ///
    /// The sync is owed to the log, and the caller must take it — normally via
    /// [`crate::core::database::Database::sync_durable`], which then covers the
    /// statement's rows and its outcome with one `fdatasync` instead of two.
    /// See [`StatusLog::flush_deferred`].
    pub fn flush_deferred(&self) -> std::io::Result<()> {
        self.status.flush_deferred()
    }

    /// `tx`'s committed record, into the log ahead of its commit in memory
    /// and unsynced; the sequence the caller's sync must reach. See
    /// [`StatusLog::log_commit_ahead`] and [`crate::core::mvcc::commit_ahead`].
    pub fn log_commit_ahead(&self, tx: TxId) -> std::io::Result<Option<u64>> {
        if !self.inner.read().running.contains(&tx) {
            return Ok(None);
        }
        Ok(self.status.log_commit_ahead(tx)?.map(|(_, seq)| seq))
    }

    /// The log every transaction outcome is recorded in: the database's own
    /// (root) log, or `None` when outcomes go straight to a synced file.
    pub fn outcome_log(&self) -> Option<std::sync::Arc<crate::core::wal::Wal>> {
        self.status.outcome_wal()
    }

    /// Copies staged outcome bytes into the file, once the log holds them.
    ///
    /// Call after the sync that [`TransactionManager::flush_deferred`] left
    /// owed. See [`StatusLog::apply_staged`].
    pub fn apply_staged(&self) -> std::io::Result<()> {
        self.status.apply_staged()
    }

    /// Width of the outcome range waiting to be written.
    ///
    /// Read-only transactions do not flush, so this grows until a writing one
    /// does. See [`StatusLog::dirty_bytes`].
    pub fn dirty_outcome_bytes(&self) -> usize {
        self.status.dirty_bytes()
    }

    pub fn status(&self) -> &StatusLog {
        &self.status
    }
}

/// A test's hold on a commit between its two halves: the outcome recorded,
/// the transaction not yet retired from the running set
/// ([`TransactionManager::commit`]).
#[cfg(test)]
pub(crate) mod commit_test_hooks {
    use super::{TransactionManager, TxId};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    type Hook = Arc<dyn Fn() + Send + Sync>;

    /// Keyed by the manager's address as well as the id: tests run in
    /// parallel, each database counting its ids from the same start.
    static HOOKS: Mutex<Vec<(usize, TxId, Hook)>> = Mutex::new(Vec::new());
    /// `HOOKS.len()`, so a commit with no hook armed anywhere (every commit
    /// of every other test) skips the process-wide mutex.
    static ARMED: AtomicUsize = AtomicUsize::new(0);

    /// Runs `hook` once, on the thread committing `tx` under `manager`, after
    /// its outcome is recorded and before it is retired.
    pub(crate) fn after_record(manager: &TransactionManager, tx: TxId, hook: impl Fn() + Send + Sync + 'static) {
        let key = manager as *const TransactionManager as usize;
        let mut hooks = HOOKS.lock().unwrap();
        hooks.push((key, tx, Arc::new(hook)));
        ARMED.store(hooks.len(), Ordering::Release);
    }

    pub(super) fn recorded(manager: &TransactionManager, tx: TxId) {
        // Armed before the commit it is for begins, by the thread that then
        // starts that commit, so this load sees it.
        if ARMED.load(Ordering::Acquire) == 0 {
            return;
        }
        let key = manager as *const TransactionManager as usize;
        let hook = {
            let mut hooks = HOOKS.lock().unwrap();
            let hook = hooks
                .iter()
                .position(|(m, t, _)| *m == key && *t == tx)
                .map(|at| hooks.swap_remove(at).2);
            ARMED.store(hooks.len(), Ordering::Release);
            hook
        };
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A block of many savepoints, some nested, some rolled back: its family
    /// is each of them and no other's, and its snapshot counts none of them
    /// among the running and everyone else who runs.
    #[test]
    fn a_snapshot_tells_a_block_of_many_savepoints_from_the_others() {
        let m = TransactionManager::in_memory();
        let before = m.begin();
        let block = m.begin();
        let mut mine = BTreeSet::from([block]);
        let mut others = BTreeSet::from([before]);
        let mut parent = block;
        for i in 0..200 {
            let savepoint = m.begin_savepoint(parent);
            mine.insert(savepoint);
            if i % 3 == 0 {
                parent = savepoint;
            } else if i % 7 == 0 {
                m.rollback_savepoint(savepoint);
            }
            if i % 10 == 0 {
                others.insert(m.begin());
            }
        }
        assert_eq!(m.family_of(block), mine);
        for own in [block, parent] {
            let snapshot = m.snapshot(own);
            assert_eq!(*snapshot.running, others, "of {own}");
            assert_eq!(snapshot.family.as_deref(), Some(&mine), "of {own}");
        }
        assert_eq!(m.family_of(NO_TX), BTreeSet::new());
        assert_eq!(m.family_of(before), BTreeSet::from([before]));
    }

    /// The committed/aborted lookup a snapshot needs, built from a manager.
    fn resolver(m: &TransactionManager) -> impl Fn(TxId) -> TxOutcome + '_ {
        move |id| m.outcome(id)
    }

    #[test]
    fn a_row_from_a_committed_transaction_is_visible() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.commit(writer);

        let s = m.snapshot(NO_TX);
        assert!(s.sees(writer, NO_TX, &resolver(&m)));
    }

    /// A transaction that stamped nothing owes no durable outcome, which is
    /// what takes the `fdatasync` off a `SELECT`.
    #[test]
    fn a_transaction_that_wrote_nothing_is_not_a_writer() {
        let m = TransactionManager::in_memory();
        let reader = m.begin_autocommit();
        assert!(
            !m.wrote_family(reader),
            "a transaction that wrote nothing counted as a writer"
        );
    }

    #[test]
    fn a_transaction_that_stamped_a_version_is_a_writer() {
        let m = TransactionManager::in_memory();
        let writer = m.begin_autocommit();
        m.mark_wrote(writer);
        assert!(m.wrote_family(writer));
    }

    /// Marking is per row written, so it has to survive being repeated and has
    /// to stay right when two transactions interleave — the fast path is a hint
    /// on the last id marked, and a stale read must only cost a lock, never an
    /// answer.
    #[test]
    fn interleaved_writers_are_each_recorded() {
        let m = TransactionManager::in_memory();
        let a = m.begin();
        let b = m.begin();
        let c = m.begin();

        m.mark_wrote(a);
        m.mark_wrote(a);
        m.mark_wrote(b);
        m.mark_wrote(a);

        assert!(m.wrote_family(a));
        assert!(m.wrote_family(b));
        assert!(
            !m.wrote_family(c),
            "a transaction that never wrote counted as a writer"
        );
    }

    /// Writes made inside a `SAVEPOINT` carry the sub-transaction's id, so a
    /// block whose every write happened inside one would look read-only if only
    /// the top-level id were consulted — and its outcome record would be
    /// dropped while its rows sat on disk.
    #[test]
    fn a_write_inside_a_savepoint_makes_its_parent_a_writer() {
        let m = TransactionManager::in_memory();
        let parent = m.begin();
        let sub = m.begin_savepoint(parent);

        m.mark_wrote(sub);

        assert!(
            m.wrote_family(parent),
            "the parent of a writing savepoint read as read-only"
        );
    }

    /// The neither-real ids are never retired, so an entry for one would never
    /// be removed.
    #[test]
    fn the_sentinel_ids_are_not_recorded_as_writers() {
        let m = TransactionManager::in_memory();
        m.mark_wrote(FROZEN_TX);
        m.mark_wrote(NO_TX);
        assert!(!m.wrote_family(FROZEN_TX));
        assert!(!m.wrote_family(NO_TX));
    }

    /// The record is per transaction in flight, not a history: an id that has
    /// ended must not keep an entry for the life of the process.
    #[test]
    fn retiring_a_transaction_forgets_that_it_wrote() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.mark_wrote(writer);
        assert!(m.wrote_family(writer));

        m.commit(writer);
        assert!(
            !m.wrote_family(writer),
            "the entry outlived the transaction"
        );
    }

    #[test]
    fn a_row_from_an_aborted_transaction_is_visible_to_nobody() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.abort(writer);

        let s = m.snapshot(NO_TX);
        assert!(!s.sees(writer, NO_TX, &resolver(&m)));
    }

    /// The whole point: a writer in flight must not be half-visible.
    #[test]
    fn a_row_from_a_running_transaction_is_invisible_to_others() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        let reader = m.snapshot(NO_TX);

        assert!(!reader.sees(writer, NO_TX, &resolver(&m)));
        // ...and stays invisible after it commits, or the statement would see
        // rows appear underneath it.
        m.commit(writer);
        assert!(!reader.sees(writer, NO_TX, &resolver(&m)));
    }

    #[test]
    fn a_transaction_sees_its_own_uncommitted_writes() {
        let m = TransactionManager::in_memory();
        let me = m.begin();
        let s = m.snapshot(me);

        assert!(
            s.sees(me, NO_TX, &resolver(&m)),
            "an INSERT must be visible to the SELECT after it"
        );
        assert!(
            !s.sees(me, me, &resolver(&m)),
            "and a row it then deleted must not be"
        );
    }

    #[test]
    fn a_snapshot_taken_after_a_commit_sees_it() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.commit(writer);

        assert!(m.snapshot(NO_TX).sees(writer, NO_TX, &resolver(&m)));
    }

    /// A deletion by a transaction that then aborts must leave the row alive.
    #[test]
    fn an_aborted_delete_leaves_the_row_visible() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.commit(writer);
        let deleter = m.begin();
        m.abort(deleter);

        let s = m.snapshot(NO_TX);
        assert!(s.sees(writer, deleter, &resolver(&m)));
    }

    #[test]
    fn a_committed_delete_hides_the_row() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.commit(writer);
        let deleter = m.begin();
        m.commit(deleter);

        assert!(!m.snapshot(NO_TX).sees(writer, deleter, &resolver(&m)));
    }

    /// A delete that is still running has not happened yet for anyone else.
    #[test]
    fn a_running_delete_leaves_the_row_visible_to_others() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.commit(writer);
        let reader = m.snapshot(NO_TX);
        let deleter = m.begin();

        assert!(reader.sees(writer, deleter, &resolver(&m)));
    }

    /// Rows that predate versioning belong to the table, not to a transaction.
    #[test]
    fn frozen_rows_are_visible_to_every_snapshot() {
        let m = TransactionManager::in_memory();
        let _running = m.begin();

        assert!(m.snapshot(NO_TX).sees(FROZEN_TX, NO_TX, &resolver(&m)));
    }

    /// The fast path has to be exactly "nothing is concurrent", or it would skip
    /// the version file in a case where the file changes the answer.
    #[test]
    fn the_fast_path_fires_only_when_nothing_is_in_flight() {
        let m = TransactionManager::in_memory();
        assert!(m.snapshot(NO_TX).sees_everything());

        let running = m.begin();
        assert!(
            !m.snapshot(NO_TX).sees_everything(),
            "someone else is mid-write"
        );
        // A transaction does not block its own fast path.
        assert!(m.snapshot(running).sees_everything());

        m.commit(running);
        assert!(m.snapshot(NO_TX).sees_everything());
    }

    #[test]
    fn ids_are_monotonic_and_never_reused() {
        let m = TransactionManager::in_memory();
        let a = m.begin();
        let b = m.begin();
        m.abort(b);
        let c = m.begin();

        assert!(a < b && b < c, "{} {} {}", a, b, c);
        assert!(a >= FIRST_TX);
    }

    #[test]
    fn open_writers_are_the_transactions_that_wrote_and_go_on() {
        let m = TransactionManager::in_memory();
        let [reader, writer, over, outer] = [(); 4].map(|()| m.begin());
        let savepoint = m.begin_savepoint(outer);
        for tx in [writer, over, savepoint] {
            m.mark_wrote(tx);
        }
        m.commit(over);
        assert_eq!(m.open_writers(), [writer, outer]);
        m.release_savepoint(savepoint);
        assert_eq!(m.open_writers(), [writer, outer], "its writes are the transaction's");
        m.abort(writer);
        m.commit(outer);
        m.commit(reader);
        assert!(m.open_writers().is_empty());
    }

    /// Nothing below `oldest_active` can still be running, which is what lets
    /// vacuum decide a version is dead for good.
    #[test]
    fn oldest_active_bounds_what_can_still_be_running() {
        let m = TransactionManager::in_memory();
        assert_eq!(m.oldest_active(), m.next_id(), "nothing running");

        let first = m.begin();
        let second = m.begin();
        assert_eq!(m.oldest_active(), first);

        m.commit(first);
        assert_eq!(
            m.oldest_active(),
            second,
            "the bound advances as the oldest ends"
        );

        m.commit(second);
        assert_eq!(m.oldest_active(), m.next_id());
    }
}

#[cfg(test)]
mod savepoint_tests {
    use super::*;

    fn resolver(m: &TransactionManager) -> impl Fn(TxId) -> TxOutcome + '_ {
        move |id| m.outcome(id)
    }

    /// `outcome` skips the lock when no savepoint bookkeeping is outstanding,
    /// so the count it tests has to follow the maps through every step — and
    /// come back to zero, or the fast path is lost for the life of the process.
    ///
    /// `bookkeeping_entries` asserts the two agree, so calling it is the check.
    /// `outcome` answers an id below every live savepoint from the log, and
    /// one at or above it through the maps: a rolled-back savepoint reads
    /// aborted, a released one follows its parent, and after the parent
    /// retires the bound lets go.
    #[test]
    fn ids_older_than_every_savepoint_resolve_from_the_log() {
        let m = TransactionManager::in_memory();
        let done = m.begin();
        m.commit(done);
        let outer = m.begin();
        let kept = m.begin_savepoint(outer);
        let dropped = m.begin_savepoint(outer);
        m.rollback_savepoint(dropped);
        m.bookkeeping_entries();
        assert_eq!(m.oldest_savepoint.load(Ordering::Acquire), kept);
        assert_eq!(m.outcome(done), TxOutcome::Committed);
        assert_eq!(m.outcome(outer), TxOutcome::InProgress);
        assert_eq!(m.outcome(kept), TxOutcome::InProgress);
        assert_eq!(m.outcome(dropped), TxOutcome::Aborted);
        assert_eq!(m.top_level(kept), outer);
        m.commit(outer);
        m.bookkeeping_entries();
        assert_eq!(m.oldest_savepoint.load(Ordering::Acquire), TxId::MAX);
        assert_eq!(m.outcome(kept), TxOutcome::Committed);
        assert_eq!(m.outcome(dropped), TxOutcome::Aborted);
    }

    #[test]
    fn the_published_savepoint_count_follows_the_maps() {
        let m = TransactionManager::in_memory();
        assert_eq!(m.savepoints.load(Ordering::Acquire), 0);

        let outer = m.begin();
        let sp = m.begin_savepoint(outer);
        m.bookkeeping_entries();
        assert_eq!(m.savepoints.load(Ordering::Acquire), 1, "one parent link");

        let inner_sp = m.begin_savepoint(sp);
        m.bookkeeping_entries();
        m.rollback_savepoint(inner_sp);
        m.bookkeeping_entries();
        assert_eq!(
            m.savepoints.load(Ordering::Acquire),
            3,
            "two parent links and one rollback"
        );

        m.commit(outer);
        m.bookkeeping_entries();
        assert_eq!(
            m.savepoints.load(Ordering::Acquire),
            0,
            "retiring the family restores the fast path"
        );
    }

    /// A savepoint's writes are visible to its own transaction, like any other
    /// write it made.
    #[test]
    fn a_savepoints_writes_are_visible_inside_the_transaction() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let sp = m.begin_savepoint(outer);

        let s = m.snapshot(sp);
        assert!(s.sees(sp, NO_TX, &resolver(&m)), "its own write");
        assert!(
            s.sees(outer, NO_TX, &resolver(&m)),
            "and one made before the savepoint"
        );
    }

    /// The point of the whole thing: rolling back to a savepoint discards what
    /// happened after it and keeps what happened before.
    #[test]
    fn rolling_back_a_savepoint_keeps_the_work_before_it() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let sp = m.begin_savepoint(outer);
        m.rollback_savepoint(sp);

        let s = m.snapshot(outer);
        assert!(
            !s.sees(sp, NO_TX, &resolver(&m)),
            "the savepoint's write is gone"
        );
        assert!(
            s.sees(outer, NO_TX, &resolver(&m)),
            "the earlier write is not"
        );
    }

    /// A delete made inside a rolled-back savepoint did not happen, so the row
    /// it removed is alive again.
    #[test]
    fn rolling_back_undoes_a_delete_made_inside_it() {
        let m = TransactionManager::in_memory();
        let writer = m.begin();
        m.commit(writer);

        let outer = m.begin();
        let sp = m.begin_savepoint(outer);
        m.rollback_savepoint(sp);

        assert!(m.snapshot(outer).sees(writer, sp, &resolver(&m)));
    }

    /// A savepoint nested inside one that is discarded cannot outlive it.
    #[test]
    fn rolling_back_discards_savepoints_nested_inside_it() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let first = m.begin_savepoint(outer);
        let second = m.begin_savepoint(first);
        m.rollback_savepoint(first);

        let s = m.snapshot(outer);
        assert!(!s.sees(first, NO_TX, &resolver(&m)));
        assert!(
            !s.sees(second, NO_TX, &resolver(&m)),
            "the nested one went with it"
        );
        assert!(s.sees(outer, NO_TX, &resolver(&m)));
    }

    /// Rolling one transaction back to its savepoint leaves another's alone,
    /// whichever was opened first.
    #[test]
    fn rolling_back_leaves_other_transactions_savepoints_alone() {
        let m = TransactionManager::in_memory();
        let mine = m.begin();
        let my_savepoint = m.begin_savepoint(mine);
        let other = m.begin();
        let others_savepoint = m.begin_savepoint(other);
        let nested = m.begin_savepoint(others_savepoint);
        m.rollback_savepoint(my_savepoint);

        assert_eq!(m.outcome(others_savepoint), TxOutcome::InProgress);
        assert_eq!(m.outcome(nested), TxOutcome::InProgress);
        m.commit(other);
        let s = m.snapshot(NO_TX);
        assert!(s.sees(others_savepoint, NO_TX, &resolver(&m)), "another session's rollback discarded it");
        assert!(s.sees(nested, NO_TX, &resolver(&m)), "another session's rollback discarded the nested one");
        assert_eq!(m.outcome(my_savepoint), TxOutcome::Aborted);
    }

    /// A savepoint has no outcome of its own — it commits when its parent does,
    /// and not before.
    #[test]
    fn a_savepoint_commits_with_its_parent() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let sp = m.begin_savepoint(outer);
        m.release_savepoint(sp);

        // Still nothing for an outside reader: the parent has not committed.
        assert!(!m.snapshot(NO_TX).sees(sp, NO_TX, &resolver(&m)));

        m.commit(outer);
        assert!(
            m.snapshot(NO_TX).sees(sp, NO_TX, &resolver(&m)),
            "released work commits with it"
        );
    }

    /// A snapshot taken while the parent ran keeps seeing none of the
    /// transaction once it commits: released savepoints' writes included,
    /// or one statement reads half a transaction.
    #[test]
    fn a_released_savepoint_is_not_seen_by_a_snapshot_older_than_the_commit() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let first = m.begin_savepoint(outer);
        m.release_savepoint(first);
        let second = m.begin_savepoint(outer);
        m.release_savepoint(second);

        let reader = m.begin();
        let before = m.snapshot(reader);
        m.commit(outer);

        for id in [outer, first, second] {
            assert!(!before.sees(id, NO_TX, &resolver(&m)), "{id} seen by a snapshot taken before the commit");
        }
        let after = m.snapshot(NO_TX);
        for id in [outer, first, second] {
            assert!(after.sees(id, NO_TX, &resolver(&m)), "{id} not seen after the commit");
        }
        m.commit(reader);
    }

    /// And it aborts with its parent, released or not.
    #[test]
    fn a_savepoint_aborts_with_its_parent() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let sp = m.begin_savepoint(outer);
        m.release_savepoint(sp);
        m.abort(outer);

        assert_eq!(m.outcome(sp), TxOutcome::Aborted);
        assert!(!m.snapshot(NO_TX).sees(sp, NO_TX, &resolver(&m)));
    }

    /// An outside reader must not see a savepoint's writes while its parent
    /// runs, exactly as for the parent's own.
    #[test]
    fn a_savepoint_is_invisible_outside_its_transaction() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let sp = m.begin_savepoint(outer);

        let s = m.snapshot(NO_TX);
        assert!(!s.sees(sp, NO_TX, &resolver(&m)));
        assert!(!s.sees(outer, NO_TX, &resolver(&m)));
    }

    /// A savepoint inherits the pinned snapshot, so opening one inside a
    /// repeatable-read transaction does not quietly widen what it can see.
    #[test]
    fn a_savepoint_inherits_a_pinned_snapshot() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        m.pin_snapshot(outer);
        let before = m.snapshot(outer).xmax;

        let other = m.begin();
        m.commit(other);

        let sp = m.begin_savepoint(outer);
        assert_eq!(
            m.snapshot(sp).xmax,
            before,
            "the savepoint widened the view"
        );
        assert!(!m.snapshot(sp).sees(other, NO_TX, &resolver(&m)));
    }

    /// The family is what makes "is this write mine?" work once ids multiply.
    #[test]
    fn the_family_covers_ancestors_and_descendants() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let first = m.begin_savepoint(outer);
        let second = m.begin_savepoint(first);

        let family = m.family_of(outer);
        assert!(family.contains(&outer) && family.contains(&first) && family.contains(&second));

        // From inside the innermost savepoint, the outer ids are still mine.
        let s = m.snapshot(second);
        assert!(s.sees(outer, NO_TX, &resolver(&m)));
        assert!(s.sees(first, NO_TX, &resolver(&m)));
    }
}

#[cfg(test)]
mod savepoint_leaks {
    use super::*;

    /// A block that ends must take its savepoints with it. One left running
    /// holds `oldest_active` down for the life of the process, and reclamation
    /// stops — which shows up as a disk-space leak, not a transaction leak.
    #[test]
    fn ending_a_transaction_retires_its_savepoints() {
        for end_with_commit in [true, false] {
            let m = TransactionManager::in_memory();
            let outer = m.begin();
            let first = m.begin_savepoint(outer);
            let _second = m.begin_savepoint(first);
            assert_eq!(m.oldest_active(), outer);

            if end_with_commit {
                m.commit(outer);
            } else {
                m.abort(outer);
            }

            assert!(m.quiescent(), "savepoints outlived their transaction");
            assert_eq!(
                m.oldest_active(),
                m.next_id(),
                "the reclamation bound is stuck"
            );
        }
    }

    /// And a savepoint rolled back mid-block does not hold the bound either.
    #[test]
    fn a_rolled_back_savepoint_does_not_hold_the_bound() {
        let m = TransactionManager::in_memory();
        let outer = m.begin();
        let sp = m.begin_savepoint(outer);
        m.rollback_savepoint(sp);
        m.commit(outer);

        assert!(m.quiescent());
        assert_eq!(m.oldest_active(), m.next_id());
    }
}

#[cfg(test)]
mod savepoint_durability {
    use super::*;

    /// A savepoint's writes must still be visible after a restart.
    ///
    /// A sub-transaction resolves its outcome through its parent, and the parent
    /// map is in memory. If nothing durable records how the sub-transaction
    /// ended, then after a restart `outcome(sub)` finds no record and reports
    /// not-committed — so every row written inside a savepoint of a committed
    /// transaction silently disappears.
    /// A transaction in flight when the process died, with a later one
    /// committed past it, reads as aborted after the restart (not "in
    /// progress" for good, which made its unique values look like a live
    /// writer's: every later write of one retried on 40001 without end), and
    /// is not running.
    #[test]
    fn a_transaction_in_flight_at_a_crash_reads_aborted_after_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("status");
        let (dead, done) = {
            let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
            let dead = m.begin();
            m.mark_wrote(dead);
            let done = m.begin();
            m.mark_wrote(done);
            m.commit(done);
            m.flush().expect("flush");
            assert_eq!(m.outcome(dead), TxOutcome::InProgress);
            // The process dies here: `dead` never ends.
            (dead, done)
        };
        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen"));
        assert_eq!(m.outcome(done), TxOutcome::Committed);
        assert_eq!(m.outcome(dead), TxOutcome::Aborted, "a crashed transaction stayed in progress");
        assert!(!m.unfinished(dead), "a wait would wait for a transaction that no longer exists");
        // And the same after a second restart.
        drop(m);
        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen again"));
        assert_eq!(m.outcome(dead), TxOutcome::Aborted);
    }

    /// A transaction a crash cut off is still known not to have committed
    /// once vacuum has let its outcome be forgotten: by who asks for what is
    /// recorded, before the outcomes since the start are in the file, with
    /// them there, and after another start.
    #[test]
    fn a_forgotten_outcome_is_still_on_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("status");
        let (dead, done) = {
            let m = TransactionManager::new(StatusLog::open_with(&path, true).expect("open"));
            let (dead, done) = (m.begin(), m.begin());
            m.commit(done);
            m.flush().expect("flush");
            (dead, done)
        };
        let m = TransactionManager::new(StatusLog::open_with(&path, true).expect("reopen"));
        let (undone, kept) = (m.begin(), m.begin());
        m.abort(undone);
        m.commit(kept);
        m.forget_all_so_far();
        let check = |m: &TransactionManager, when: &str| {
            for tx in [dead, undone] {
                assert_eq!(m.outcome(tx), TxOutcome::Committed, "{when}: {tx} is not forgotten, so nothing is shown");
                assert_eq!(m.recorded_outcome(tx).unwrap(), TxOutcome::Aborted, "{when}: {tx}");
            }
            for tx in [done, kept] {
                assert_eq!(m.recorded_outcome(tx).unwrap(), TxOutcome::Committed, "{when}: {tx}");
            }
            assert_eq!(m.recorded_outcome(NO_TX).unwrap(), TxOutcome::InProgress);
            assert_eq!(m.recorded_outcome(FROZEN_TX).unwrap(), TxOutcome::Committed);
            let running = m.begin();
            assert_eq!(m.recorded_outcome(running).unwrap(), TxOutcome::InProgress);
            m.abort(running);
        };
        check(&m, "not written yet");
        m.status().set_persist_step(1);
        m.flush().expect("flush");
        check(&m, "in the file");
        assert!(m.status().persisted_below() > kept);
        drop(m);
        let m = TransactionManager::new(StatusLog::open_with(&path, true).expect("reopen again"));
        check(&m, "after another start");
    }

    /// The same with a log, whose record comes before the file's.
    #[test]
    fn a_forgotten_outcome_is_on_record_while_the_log_has_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (wal, _) = crate::core::wal::open_and_recover(&dir.path().to_string_lossy()).unwrap();
        let status = StatusLog::open_with(dir.path().join("db_transactions.status"), true).unwrap();
        status.attach_wal(wal).unwrap();
        let m = TransactionManager::new(status);
        let ids: Vec<(TxId, TxOutcome)> = (0..64)
            .map(|i| {
                let tx = m.begin();
                if i % 3 == 0 { m.abort(tx) } else { m.commit(tx) }
                // Two staged ranges share a byte: the newer one tells.
                m.flush_deferred().unwrap();
                (tx, if i % 3 == 0 { TxOutcome::Aborted } else { TxOutcome::Committed })
            })
            .collect();
        m.forget_all_so_far();
        let check = |when: &str| {
            for (tx, how) in &ids {
                assert_eq!(m.recorded_outcome(*tx).unwrap(), *how, "{when}: {tx}");
            }
        };
        check("staged");
        m.flush().unwrap();
        check("in the file");
    }

    /// With no file there is nothing to ask, and that is said.
    #[test]
    fn a_forgotten_outcome_no_file_has_is_an_error() {
        let m = TransactionManager::new(StatusLog::in_memory_with(true));
        let tx = m.begin();
        m.commit(tx);
        assert_eq!(m.recorded_outcome(tx).unwrap(), TxOutcome::Committed);
        m.forget_all_so_far();
        assert!(m.recorded_outcome(tx).is_err());
    }

    /// A start that could not read the prepared transactions' names leaves
    /// them to a later one. One that had been rolled back is not taken for
    /// committed there, nor is a savepoint of it recorded so.
    #[cfg(feature = "sharding_2pc")]
    #[test]
    fn a_prepared_transaction_forgotten_before_it_is_adopted_stays_aborted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let m = TransactionManager::new(StatusLog::open_with(dir.path().join("status"), true).expect("open"));
        let tx = m.begin();
        m.abort(tx);
        m.forget_all_so_far();
        assert_eq!(m.adopt_prepared(&[(tx, Vec::new())]).unwrap(), [TxOutcome::Aborted]);
    }

    /// An aborted transaction is never recorded as committed afterwards.
    #[test]
    fn an_aborted_transaction_does_not_commit() {
        let m = TransactionManager::new(StatusLog::in_memory());
        let tx = m.begin();
        m.abort(tx);
        m.commit(tx);
        assert_eq!(m.outcome(tx), TxOutcome::Aborted);
    }

    /// Another session's flush may come right after a commit is recorded, and
    /// the server may stop right after that flush: the savepoints' outcomes
    /// are on disk with the commit, or their rows would be missing from it.
    #[test]
    fn a_flush_never_writes_a_commit_without_its_savepoints() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("status");
        let copy = dir.path().join("copy");
        let m = std::sync::Arc::new(TransactionManager::new(StatusLog::open(&path).expect("open")));
        let outer = m.begin();
        let kept = m.begin_savepoint(outer);
        let nested = m.begin_savepoint(kept);
        let undone = m.begin_savepoint(outer);
        m.rollback_savepoint(undone);
        let (at, to, flusher) = (path.clone(), copy.clone(), std::sync::Arc::downgrade(&m));
        super::commit_test_hooks::after_record(&m, outer, move || {
            flusher.upgrade().expect("the manager").flush().expect("flush");
            std::fs::copy(&at, &to).expect("copy");
        });
        m.commit(outer);

        let after = StatusLog::open(&copy).expect("reopen");
        assert_eq!(after.outcome(outer), TxOutcome::Committed);
        assert_eq!(after.outcome(kept), TxOutcome::Committed);
        assert_eq!(after.outcome(nested), TxOutcome::Committed);
        assert_ne!(after.outcome(undone), TxOutcome::Committed);
    }

    #[test]
    fn a_savepoints_outcome_survives_a_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("status");

        let sub = {
            let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
            let outer = m.begin();
            let sub = m.begin_savepoint(outer);
            m.commit(outer);
            m.flush().expect("flush");
            assert_eq!(m.outcome(sub), TxOutcome::Committed, "before the restart");
            sub
        };

        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen"));
        assert_eq!(
            m.outcome(sub),
            TxOutcome::Committed,
            "the savepoint's rows became invisible across a restart"
        );
    }

    /// And one rolled back stays rolled back, rather than being resurrected by
    /// its parent's commit.
    #[test]
    fn a_rolled_back_savepoint_stays_rolled_back_across_a_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("status");

        let sub = {
            let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
            let outer = m.begin();
            let sub = m.begin_savepoint(outer);
            m.rollback_savepoint(sub);
            m.commit(outer);
            m.flush().expect("flush");
            assert_eq!(m.outcome(sub), TxOutcome::Aborted, "before the restart");
            sub
        };

        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen"));
        assert_eq!(
            m.outcome(sub),
            TxOutcome::Aborted,
            "a rolled-back savepoint came back after a restart"
        );
    }
}

#[cfg(test)]
mod id_reservation {
    use super::*;
    use crate::core::mvcc::status::read_reservation;

    fn status_path(dir: &std::path::Path) -> std::path::PathBuf {
        dir.join("db_transactions.status")
    }

    /// The property the whole mechanism rests on: when `begin` returns an id,
    /// the mark *on disk* is already above it. Checked after every `begin`
    /// across many small blocks, so an implementation that hands the id out
    /// first and raises the mark afterwards fails at the first crossing.
    #[test]
    fn every_id_is_reserved_on_disk_before_it_is_handed_out() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
        m.set_reservation_block(8);
        assert!(read_reservation(&path).expect("reserved at open") > m.next_id());
        // Use up the block the open reserved at full size, down to one
        // small block (the mark is raised early from there on, so it is
        // never reached).
        while m.reserved_ids_below() - m.next_id() > 8 {
            let id = m.begin();
            m.abort(id);
        }
        let mut crossings = 0;
        let mut last_mark = read_reservation(&path).expect("reserved at open");
        for _ in 0..100 {
            let id = m.begin();
            let mark = read_reservation(&path).expect("a valid mark");
            assert!(id < mark, "id {id} was handed out with only {mark} reserved on disk");
            if mark != last_mark {
                crossings += 1;
                last_mark = mark;
            }
            m.abort(id);
        }
        assert!(crossings >= 10, "only {crossings} reservations were written");
    }

    /// An open resumes at or above the mark, even when no outcome above the
    /// last one was ever recorded: the ids in between were handed out.
    #[test]
    fn a_reopen_never_reissues_an_id_with_no_recorded_outcome() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let committed;
        let mut issued = Vec::new();
        {
            let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
            committed = m.begin();
            m.commit(committed);
            m.flush().expect("flush");
            // Writers that never record an outcome: rolled back in memory
            // only, or still running when the process stops.
            for _ in 0..5 {
                issued.push(m.begin());
            }
            let rolled_back = m.begin();
            m.abort(rolled_back);
            issued.push(rolled_back);
        }
        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen"));
        let next = m.begin();
        let highest = *issued.iter().max().unwrap();
        assert!(
            next > highest,
            "id {next} handed out again after a restart (ids up to {highest} were issued)"
        );
        // And every id the last run left unfinished reads as aborted, not as
        // a writer still in flight.
        for id in issued {
            assert_eq!(m.outcome(id), TxOutcome::Aborted, "id {id}");
        }
        assert_eq!(m.outcome(committed), TxOutcome::Committed);
    }

    /// The same across many restarts that each leave unfinished ids behind,
    /// including restarts that cross several blocks.
    #[test]
    fn ids_only_move_forward_across_many_restarts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let mut highest = 0;
        for round in 0..20u64 {
            let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
            m.set_reservation_block(4);
            for k in 0..(round % 7) * 3 + 1 {
                let id = m.begin();
                assert!(id > highest, "round {round}: id {id} reissued (had {highest})");
                highest = id;
                // Some commits, but never the last id of a round: that
                // one is left with no outcome, as a rolled-back block is.
                if k % 3 == 1 {
                    m.commit(id);
                    m.flush().expect("flush");
                }
            }
        }
    }

    /// The mark is raised early, by the `begin` that leaves half a block,
    /// after it lets go of the locks: no `begin` finds the ids used up and
    /// waits on the disk with every other `begin` queued behind it (a shard
    /// stopped for seconds whenever that sync was slow).
    #[test]
    fn the_mark_stays_half_a_block_ahead() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
        m.set_reservation_block(8);
        // Use up the block the open reserved at full size, down to one
        // small block (the mark is raised early from there on, so it is
        // never reached).
        while m.reserved_ids_below() - m.next_id() > 8 {
            let id = m.begin();
            m.abort(id);
        }
        for _ in 0..200 {
            let id = m.begin();
            let mark = read_reservation(&path).expect("a valid mark");
            assert!(id < mark, "id {id} was handed out with only {mark} reserved on disk");
            assert!(mark - m.next_id() >= 4, "only {} ids left below the mark {mark}", mark - m.next_id());
            m.abort(id);
        }
    }

    /// A reservation sync that hangs (a busy disk) holds up only the `begin`
    /// that started it. Before, `begin` wrote and synced the next block
    /// while holding the lock every `begin` takes, so one slow sync stopped
    /// every statement on the node for as long as it took.
    #[test]
    fn a_slow_reservation_sync_does_not_stop_other_begins() {
        use crate::core::mvcc::status::reservation_test_hooks as hooks;
        use std::time::Duration;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let m = Arc::new(TransactionManager::new(StatusLog::open(&path).expect("open")));
        m.set_reservation_block(8);
        while m.reserved_ids_below() - m.next_id() > 8 {
            let id = m.begin();
            m.abort(id);
        }
        hooks::park_in(dir.path());
        // Begins until one of them is stuck in a reservation write.
        let raiser = {
            let m = m.clone();
            std::thread::spawn(move || {
                for _ in 0..64 {
                    let id = m.begin();
                    m.abort(id);
                }
            })
        };
        assert!(hooks::wait_for_parked(Duration::from_secs(10)), "no reservation write was made");
        // Another begin, while that sync hangs.
        let (tx, rx) = std::sync::mpsc::channel();
        let other = {
            let m = m.clone();
            std::thread::spawn(move || {
                let id = m.begin();
                let _ = tx.send(id);
                m.abort(id);
            })
        };
        let got = rx.recv_timeout(Duration::from_secs(5));
        hooks::unpark(dir.path());
        other.join().expect("the other begin");
        raiser.join().expect("the raising begins");
        let id = got.expect("a begin waited on another begin's reservation sync");
        assert!(id < read_reservation(&path).expect("a valid mark"), "id {id} is not reserved on disk");
    }

    /// An early raise that fails (a full disk) leaves the mark where it was,
    /// in memory and on disk, and does not switch early raises off: once
    /// the disk takes writes again, the next `begin` raises it.
    #[test]
    fn a_failed_early_raise_moves_nothing_and_is_retried() {
        use crate::core::mvcc::status::reservation_test_hooks as hooks;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
        m.set_reservation_block(8);
        while m.reserved_ids_below() - m.next_id() > 8 {
            let id = m.begin();
            m.abort(id);
        }
        let mark = read_reservation(&path).expect("a valid mark");
        assert_eq!(m.reserved_ids_below(), mark);
        hooks::fail_in(dir.path());
        // Down to one id left: every one of these begins tried an early
        // raise, and each failed.
        while m.reserved_ids_below() - m.next_id() > 1 {
            let id = m.begin();
            assert!(id < mark, "id {id} handed out past the durable mark {mark}");
            m.abort(id);
        }
        assert_eq!(read_reservation(&path).expect("a valid mark"), mark, "a failed raise moved the mark on disk");
        assert_eq!(m.reserved_ids_below(), mark, "a failed raise moved the mark in memory");
        hooks::heal(dir.path());
        let id = m.begin();
        m.abort(id);
        let raised = read_reservation(&path).expect("a valid mark");
        assert!(raised > mark, "no raise after the disk healed: the mark stayed {raised}");
        assert_eq!(m.reserved_ids_below(), raised);
        assert!(id < raised);
    }

    /// A stop after an early raise's write and before anything else: the
    /// next run resumes at or above the highest mark the log holds, past
    /// every id the last run handed out.
    #[test]
    fn a_stop_after_an_early_raise_resumes_past_its_mark() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let mut issued = Vec::new();
        let mark;
        {
            let m = TransactionManager::new(StatusLog::open(&path).expect("open"));
            m.set_reservation_block(8);
            while m.reserved_ids_below() - m.next_id() > 8 {
                let id = m.begin();
                m.abort(id);
            }
            let before = read_reservation(&path).expect("a valid mark");
            // Until an early raise has written a higher mark; the ids stay
            // open, as a run stopped mid-statement leaves them.
            while read_reservation(&path).expect("a valid mark") == before {
                issued.push(m.begin());
            }
            mark = read_reservation(&path).expect("a valid mark");
            assert!(issued.iter().all(|id| *id < mark));
        }
        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen"));
        let next = m.begin();
        let highest = *issued.iter().max().expect("ids were issued");
        assert!(next >= mark, "resumed at {next}, below the mark {mark} the log holds");
        assert!(next > highest, "id {next} reissued (had {highest})");
    }

    /// Concurrent `begin`s never share an id and never get ahead of the mark.
    #[test]
    fn concurrent_begins_stay_unique_and_reserved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let m = Arc::new(TransactionManager::new(StatusLog::open(&path).expect("open")));
        m.set_reservation_block(16);
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let m = Arc::clone(&m);
                std::thread::spawn(move || {
                    let mut ids = Vec::new();
                    for _ in 0..300 {
                        let id = m.begin();
                        assert!(id < m.reserved_ids_below());
                        ids.push(id);
                        m.abort(id);
                    }
                    ids
                })
            })
            .collect();
        let mut all: Vec<TxId> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
        let n = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), n, "two begins got the same id");
        let mark = read_reservation(&path).expect("a valid mark");
        assert!(*all.last().unwrap() < mark);
    }

    /// Through a write-ahead log, the mark is a logged write: if the file's
    /// own bytes never reach the disk, replay puts them back. This is also
    /// what carries the mark through a point-in-time restore.
    #[test]
    fn a_logged_mark_is_restored_by_replay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = status_path(dir.path());
        let dir_str = dir.path().to_str().unwrap().to_string();
        let mark = {
            let wal = Arc::new(
                crate::core::wal::Wal::open(dir.path().join(crate::core::wal::DEFAULT_WAL_NAME))
                    .expect("wal"),
            );
            let status = StatusLog::open(&path).expect("open");
            status.attach_wal(wal).unwrap();
            let m = TransactionManager::new(status);
            m.set_reservation_block(8);
            for _ in 0..30 {
                let id = m.begin();
                m.abort(id);
            }
            m.reserved_ids_below()
        };
        assert_eq!(read_reservation(&path), Some(mark));
        // The file's write lost, as an unsynced page can be.
        let file = crate::core::mvcc::status::reservation_path(&path);
        std::fs::write(&file, [0u8; 20]).unwrap();
        assert_eq!(read_reservation(&path), None);

        let (_wal, stats) = crate::core::wal::open_and_recover(&dir_str).expect("recover");
        assert!(stats.applied > 0, "nothing was replayed");
        assert_eq!(read_reservation(&path), Some(mark), "replay did not restore the mark");
        let m = TransactionManager::new(StatusLog::open(&path).expect("reopen"));
        assert!(m.begin() >= mark);
    }

    /// An in-memory manager writes no file and never blocks on one.
    #[test]
    fn an_in_memory_manager_reserves_nothing() {
        let m = TransactionManager::in_memory();
        assert_eq!(m.reserved_ids_below(), TxId::MAX);
        for _ in 0..1000 {
            let id = m.begin();
            m.commit(id);
        }
    }
}

#[cfg(test)]
mod savepoint_bookkeeping {
    use super::*;

    /// The savepoint maps must return to empty. They are read on the commit
    /// path, so an entry that is never removed is not just memory — it makes
    /// every later commit do more work, and presents as a server that gets
    /// slowly worse with no obvious cause.
    #[test]
    fn the_bookkeeping_returns_to_empty() {
        let m = TransactionManager::in_memory();
        assert_eq!(m.bookkeeping_entries(), 0);

        for round in 0..50 {
            let outer = m.begin();
            let first = m.begin_savepoint(outer);
            let second = m.begin_savepoint(first);
            if round % 3 == 0 {
                m.rollback_savepoint(second);
            }
            if round % 2 == 0 {
                m.commit(outer);
            } else {
                m.abort(outer);
            }
        }

        assert_eq!(
            m.bookkeeping_entries(),
            0,
            "savepoint bookkeeping accumulated across transactions"
        );
        assert!(m.quiescent());
    }

    /// And it is still empty when savepoints are released rather than rolled
    /// back or left standing.
    #[test]
    fn releasing_also_clears_the_bookkeeping() {
        let m = TransactionManager::in_memory();
        for _ in 0..20 {
            let outer = m.begin();
            let sp = m.begin_savepoint(outer);
            m.release_savepoint(sp);
            m.commit(outer);
        }
        assert_eq!(m.bookkeeping_entries(), 0);
    }

    /// A savepoint opened inside a `REPEATABLE READ` transaction shares its
    /// parent's pinned snapshot — and must still see its own writes.
    #[test]
    fn a_savepoint_under_a_pinned_snapshot_sees_its_own_writes() {
        let m = TransactionManager::in_memory();
        let t = m.begin();
        m.pin_snapshot(t);
        let sub = m.begin_savepoint(t);
        let snap = m.snapshot(sub);
        let outcome = |id: TxId| m.outcome(id);
        assert!(snap.sees(sub, NO_TX, &outcome), "a row the savepoint wrote");
        assert!(snap.sees(t, NO_TX, &outcome), "a row written before the savepoint");
        assert!(!snap.sees(t, sub, &outcome), "a row the savepoint deleted");
    }

    /// Breaks when a table renewed is read by the old snapshot, when any
    /// other table is not, or when the savepoint it was done in is undone and
    /// it stays.
    #[test]
    fn a_renewed_table_is_read_as_of_then() {
        let m = TransactionManager::in_memory();
        let t = m.begin();
        m.pin_snapshot(t);
        let later = m.begin();
        m.commit(later);
        let sees = |id: TxId, table: &str| {
            let seen = m.snapshot(id);
            let seen = m.renewed_as(&seen, table).unwrap_or(seen);
            assert!(seen.sees(id, NO_TX, &|id: TxId| m.outcome(id)));
            seen.sees(later, NO_TX, &|id: TxId| m.outcome(id))
        };
        let sub = m.begin_savepoint(t);
        assert!(!sees(sub, "a"));
        m.renew(sub, "a");
        let inner = m.begin_savepoint(sub);
        for id in [t, sub, inner] {
            assert!(sees(id, "a") && !sees(id, "b"));
        }
        // Its new name, and the old one given to another table.
        m.renewed_renamed(inner, "a", "c");
        m.renewed_renamed(inner, "b", "a");
        assert!(sees(inner, "c") && !sees(inner, "a"));
        m.rollback_savepoint(inner);
        assert!(sees(sub, "a") && !sees(sub, "c"));
        // Another transaction has nothing of it.
        let other = m.begin();
        m.pin_snapshot(other);
        assert!(m.renewed_as(&m.snapshot(other), "a").is_none());
        m.commit(other);
        m.rollback_savepoint(sub);
        assert!(!sees(t, "a"));
        m.renew(t, "a");
        m.commit(t);
        assert_eq!(m.renewals.load(Ordering::Acquire), 0);
        // One whose statements take their own snapshots has nothing to renew.
        let plain = m.begin();
        m.renew(plain, "a");
        assert_eq!(m.renewals.load(Ordering::Acquire), 0);
    }

    /// Breaks when a statement over every row still reads by the snapshot of
    /// its block, or the block reads otherwise after it.
    #[test]
    fn a_pinned_snapshot_is_put_aside_and_back() {
        let m = std::sync::Arc::new(TransactionManager::in_memory());
        let t = m.begin();
        assert!(m.unpinned(t).is_none());
        m.pin_snapshot(t);
        let sub = m.begin_savepoint(t);
        let later = m.begin();
        m.commit(later);
        let sees = |id: TxId| m.snapshot(id).sees(later, NO_TX, &|id: TxId| m.outcome(id));
        // What the block keeps, whoever has put it aside.
        let kept = |id: TxId| {
            let kept = m.kept_snapshot(id).unwrap();
            let sees = |tx: TxId| kept.sees(tx, NO_TX, &|id: TxId| m.outcome(id));
            sees(t) && sees(id) && !sees(later)
        };
        assert!(!sees(t) && !sees(sub) && kept(t) && kept(sub));
        {
            let _now = m.unpinned(sub);
            let inner = m.begin_savepoint(sub);
            assert!(sees(t) && sees(sub) && sees(inner));
            assert!(kept(t) && kept(sub) && kept(inner));
        }
        assert!(!sees(t) && !sees(sub) && kept(t) && kept(sub));
        let other = m.begin();
        assert!(m.kept_snapshot(other).is_none());
        m.commit(other);
        // One that ends meanwhile leaves nothing behind.
        let now = m.unpinned(sub);
        m.commit(t);
        drop(now);
        assert_eq!(m.bookkeeping_entries(), 0);
    }

    /// An autocommit transaction is statement-scoped from the instant it is
    /// running. With the two-lock begin an observer between the locks saw it
    /// running and not scoped.
    #[test]
    fn an_autocommit_transaction_is_never_running_unscoped() {
        use std::sync::atomic::AtomicBool;
        let m = std::sync::Arc::new(TransactionManager::in_memory());
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let m = m.clone();
                let stop = stop.clone();
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let tx = m.begin_autocommit();
                        m.commit(tx);
                    }
                })
            })
            .collect();
        let mut seen = 0usize;
        for _ in 0..200_000 {
            seen += m.running_not_scoped();
        }
        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        assert_eq!(seen, 0, "an autocommit transaction was observed running but not scoped");
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored autocommit_begin_throughput --nocapture`
    #[test]
    #[ignore]
    fn autocommit_begin_throughput() {
        for clients in [16usize, 32] {
            for round in 0..3 {
                for two_locks in [true, false] {
                    let m = std::sync::Arc::new(TransactionManager::in_memory());
                    let per = 50_000usize;
                    let t = std::time::Instant::now();
                    let workers: Vec<_> = (0..clients)
                        .map(|_| {
                            let m = m.clone();
                            std::thread::spawn(move || {
                                for _ in 0..per {
                                    let tx = if two_locks {
                                        m.begin_autocommit_two_locks()
                                    } else {
                                        m.begin_autocommit()
                                    };
                                    m.commit(tx);
                                }
                            })
                        })
                        .collect();
                    for w in workers {
                        w.join().unwrap();
                    }
                    let rate = (clients * per) as f64 / t.elapsed().as_secs_f64();
                    println!(
                        "clients {:>2} round {} {:>9}: {:>10.0} begin+commit/s",
                        clients,
                        round,
                        if two_locks { "two locks" } else { "one lock" },
                        rate
                    );
                }
            }
        }
    }
}
