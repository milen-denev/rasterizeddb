//! Space reclamation for the row heap.
//!
//! A `DELETE` tombstones a pointer record and an `UPDATE` that outgrows its
//! slot tombstones the old one and appends a replacement. Neither touches the
//! row bytes, so the rows file only ever grows: a table that deletes and
//! reinserts the same working set doubles on disk every cycle even though its
//! live size never changes.
//!
//! This module gives that space back. A background task periodically scans the
//! pointer file, works out which byte ranges of the rows file no pointer refers
//! to any more, and publishes them as a free list that the write path allocates
//! from before it falls back to appending.
//!
//! # What is *not* reclaimed
//!
//! Tombstoned **pointer records** are left in place. Their offsets are slot
//! addresses for the filter index (`slot = offset / ROW_POINTER_RECORD_LEN`),
//! so compacting the pointer file would renumber every slot after the first
//! hole and invalidate the index wholesale. Reusing a slot in place is no
//! better: a reader decoding a 21-byte record while the write path rewrites it
//! could pair a new row's id with the old row's position, which — unlike the
//! single-byte tombstone flip the engine already does — is not a benign tear.
//! Pointer compaction therefore belongs to an offline pass that can rebuild the
//! filter, and is deliberately out of scope here.
//!
//! # Why a reused extent cannot be read out from under a query
//!
//! A query decodes a pointer and then fetches the row bytes it names, so an
//! extent must not be handed to a writer while some in-flight query still holds
//! a pointer into it. Two mechanisms cover that:
//!
//! * **Reader epochs.** Every query takes a monotonically increasing ticket for
//!   its duration. A batch of candidate extents is stamped with the ticket
//!   counter as it stood *after* the scan that found them; it is published only
//!   once every still-active query holds a ticket at or beyond that stamp. Such
//!   a query started after all the tombstones the scan relied on were durable,
//!   so it cannot have obtained a pointer into any of those extents.
//!
//! * **In-flight allocations.** An extent handed to a writer is recorded until
//!   a later scan actually observes the live pointer that now owns it. A scan
//!   that raced the append would otherwise see no owner and free the extent a
//!   second time. Candidates are filtered against that record at publish time,
//!   by interval subtraction rather than exact match, so a partially consumed
//!   extent contributes only its unused remainder.

use branches::likely;
use cacheguard::CacheGuard;
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use log::info;
use parking_lot::Mutex;

use crate::core::filter::TableFilters;
use crate::core::index_store::gate::{self, Proof};
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::mvcc::visibility::Visibility;
use crate::core::mvcc::{TransactionManager, TxId, TxOutcome};
use crate::core::row::row_pointer::{ROW_POINTER_RECORD_LEN, RowPointer};
use crate::core::storage_providers::traits::StorageIO;

/// A half-open byte range `[start, start + len)` of the rows file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    pub start: u64,
    pub len: u64,
}

impl Extent {
    /// Saturating, so a pointer record with a nonsense length cannot wrap the
    /// arithmetic into an extent that overlaps live data.
    #[inline]
    pub fn end(&self) -> u64 {
        self.start.saturating_add(self.len)
    }
}

/// Below this, a leftover is not worth tracking: the bookkeeping costs more
/// than the bytes, and no row is that small anyway.
const MIN_SPLIT_BYTES: u64 = 24;

/// Ceiling on the free list. A table with millions of holes would otherwise
/// spend more on the list than the space is worth; the largest extents are the
/// ones worth keeping, so the tail is dropped.
const MAX_FREE_EXTENTS: usize = 1 << 16;

// ---------------------------------------------------------------------------
// Reader epochs
// ---------------------------------------------------------------------------

/// Hands every read a ticket so reclamation can tell which queries predate a
/// batch of freed extents.
///
/// A read registers one of two ways. A statement's takes a numbered ticket
/// and puts it in a set under a lock ([`Self::enter`]). A point read on the
/// express lane (`core::rql::express`) cannot afford a lock every reader
/// shares, so it writes the number a ticket would have had in a cell of its
/// own thread ([`Self::lane_enter`]); the lowest of the set and the cells is
/// the oldest read running. The same cells are what a compaction waits on:
/// it closes them ([`Self::lane_close`]), and a lane read that finds them
/// closed leaves for the statement path, which queues behind the compaction.
#[derive(Debug, Default)]
pub struct ReaderRegistry {
    next: AtomicU64,
    active: Mutex<BTreeSet<u64>>,
    /// Made by the first lane read: a table nobody point-reads has none.
    lanes: std::sync::OnceLock<Box<[ReadLane]>>,
    /// How many compactions hold the lanes closed.
    lanes_closed: AtomicUsize,
}

/// A lane read's ticket plus one; zero while no read is in the cell. Padded:
/// one thread writes it on every read.
#[derive(Debug, Default)]
#[repr(align(128))]
struct ReadLane(AtomicU64);

/// How many cells a thread tries before its read goes the statement's way.
const READ_LANE_PROBES: usize = 4;

impl ReaderRegistry {
    pub fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
            active: Mutex::new(BTreeSet::new()),
            lanes: std::sync::OnceLock::new(),
            lanes_closed: AtomicUsize::new(0),
        }
    }

    /// Registers a read. The returned guard must outlive every row fetch the
    /// read performs, including ones running on worker tasks.
    pub fn enter(self: &Arc<Self>) -> ReadTicket {
        let ticket = self.next.fetch_add(1, Ordering::AcqRel);
        self.active.lock().insert(ticket);
        ReadTicket {
            registry: Some(self.clone()),
            ticket,
        }
    }

    /// Registers a read that waits for nothing, and shields it from a
    /// compaction as the compaction gate shields a statement. `None` when a
    /// compaction holds the lanes closed, or every cell this thread may use
    /// is taken.
    ///
    /// The read takes no number of its own: it announces the number the next
    /// ticket will have, then looks at that number again. Unchanged, no
    /// barrier was taken in between ([`Self::barrier`] moves it), so one taken
    /// later finds the cell written. Changed, the read has looked at nothing
    /// yet, and announces the newer number: a read from after the barrier.
    #[inline]
    pub fn lane_enter(&self) -> Option<LaneRead<'_>> {
        let lanes = self
            .lanes
            .get_or_init(|| (0..crate::core::striped::STRIPES).map(|_| ReadLane::default()).collect());
        let first = crate::core::striped::stripe();
        let mut ticket = self.next.load(Ordering::SeqCst);
        let cell = (0..READ_LANE_PROBES).find_map(|probe| {
            let cell = &lanes[(first + probe) % lanes.len()].0;
            cell.compare_exchange(0, ticket + 1, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
                .then_some(cell)
        })?;
        let read = LaneRead(cell);
        // After the cell is written: a compaction that closes the lanes
        // from here on sees it and waits.
        if self.lanes_closed.load(Ordering::SeqCst) != 0 {
            return None;
        }
        loop {
            let now = self.next.load(Ordering::SeqCst);
            if now == ticket {
                return Some(read);
            }
            ticket = now;
            cell.store(ticket + 1, Ordering::SeqCst);
        }
    }

    /// Closes the lanes and waits for the reads in them to leave: none is
    /// inside while the guard lives. A lane read is over in microseconds and
    /// waits for nothing, so this yields rather than sleeps.
    pub async fn lane_close(&self) -> LanesClosed<'_> {
        self.lanes_closed.fetch_add(1, Ordering::SeqCst);
        // Made before the wait: dropped with this future, it reopens them.
        let closed = LanesClosed(self);
        while self.lanes.get().is_some_and(|lanes| lanes.iter().any(|c| c.0.load(Ordering::SeqCst) != 0)) {
            tokio::task::yield_now().await;
        }
        closed
    }

    /// A number no read that is running holds, and every read that enters
    /// from now on holds at least. Taking one moves the number on, which is
    /// how a lane read learns that one was taken ([`Self::lane_enter`]).
    #[inline]
    pub fn barrier(&self) -> u64 {
        self.next.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Ticket of the oldest read still running, if any.
    #[inline]
    pub fn oldest_active(&self) -> Option<u64> {
        let ticketed = self.active.lock().iter().next().copied();
        let lane = self
            .lanes
            .get()
            .and_then(|lanes| lanes.iter().filter_map(|c| c.0.load(Ordering::SeqCst).checked_sub(1)).min());
        match (ticketed, lane) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Whether every read that was running when `barrier` was taken has ended.
    #[inline]
    pub fn drained_past(&self, barrier: u64) -> bool {
        match self.oldest_active() {
            Some(oldest) => oldest >= barrier,
            None => true,
        }
    }
}

/// A lane read's registration ([`ReaderRegistry::lane_enter`]): its cell is
/// cleared when it is dropped.
pub struct LaneRead<'a>(&'a AtomicU64);

impl Drop for LaneRead<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.store(0, Ordering::Release);
    }
}

/// The lanes held closed ([`ReaderRegistry::lane_close`]).
pub struct LanesClosed<'a>(&'a ReaderRegistry);

impl Drop for LanesClosed<'_> {
    fn drop(&mut self) {
        self.0.lanes_closed.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Guard returned by [`ReaderRegistry::enter`]. Dropping it retires the ticket.
pub struct ReadTicket {
    registry: Option<Arc<ReaderRegistry>>,
    ticket: u64,
}

impl ReadTicket {
    /// A guard that registers nothing, for when reclamation is switched off.
    #[inline]
    pub fn inert() -> Self {
        Self {
            registry: None,
            ticket: 0,
        }
    }
}

impl Drop for ReadTicket {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.take() {
            registry.active.lock().remove(&self.ticket);
        }
    }
}

// ---------------------------------------------------------------------------
// Free list
// ---------------------------------------------------------------------------

/// The list and the loans drawn from it, under one lock.
///
/// Deliberately not two locks. Publishing has to read the loans and install the
/// new list as one indivisible step: with separate locks, a writer could take an
/// extent from the old list in the window between publication reading the loans
/// and installing the list, and the extent would then be both lent out and on
/// the new list — handed to two rows, which write over each other.
#[derive(Debug, Default)]
struct FreeState {
    /// Keyed `(len, start)`, so the best fit for a request of `n` bytes is the
    /// first entry at or after `(n, 0)`. A `BTreeSet` rather than a sorted
    /// `Vec`: a bulk insert allocates once per row, and shifting a
    /// sixty-thousand-entry vector on each of those is the kind of cost that
    /// only shows up under exactly the workload this is meant to help.
    extents: BTreeSet<(u64, u64)>,
    /// Handed to a writer, but not yet seen owned by a record: start →
    /// [`Loan`].
    ///
    /// Keyed by start offset: an extent is lent out whole or from its front, so
    /// two live loans can never share a start.
    in_flight: HashMap<u64, Loan>,
}

/// An extent lent to a writer.
#[derive(Debug, Clone, Copy)]
struct Loan {
    len: u64,
    /// The pointer slot of the record that owns the extent, once the writer
    /// has written it ([`FreeSpace::owned_by`]); `u64::MAX` until then, when
    /// nothing retires the loan. Only a record at this slot or beyond does.
    ///
    /// A record below it is an older version at the same start — usually
    /// the very version whose extent was reclaimed and handed out, since an
    /// extent is lent from its front. Its tombstone stays in the pointer file
    /// for good, so it is in every later sweep. Retiring the loan on it
    /// dropped the loan before the writer's own record existed, and the next
    /// publication handed the extent out again over the row just written
    /// there (2026-11-11: `reader_miss_stress` with spread writes lost rows
    /// in most runs).
    floor: u64,
}

/// Reclaimed byte ranges of one table's rows file, and the ranges currently
/// lent out to writers.
#[derive(Debug, Default)]
pub struct FreeSpace {
    state: Mutex<FreeState>,
    /// Mirrors `state.in_flight.len()` so a scan can skip the lock per live row.
    ///
    /// On its own cache line: this is the read-mostly load that every scanned
    /// row performs, while the writers that change it are a different set of
    /// threads entirely. Packed next to the reuse counters below, a single
    /// allocating writer invalidated it for every scanning thread at once.
    in_flight_count: CacheGuard<AtomicUsize>,
    /// Extents a run found but could not publish, each with the barrier it was
    /// stamped with. See [`FreeSpace::quarantine`].
    quarantined: Mutex<Vec<(u64, Vec<Extent>)>>,
    /// Deliberately *not* individually padded. All three are touched by the
    /// same thread in the same breath — [`FreeSpace::take`] does a `fetch_sub`
    /// on `free_bytes` and a `fetch_add` on each of the others — so they want to
    /// be on one line, not three. Splitting them would turn one exclusive-line
    /// acquisition per allocation into three, and every writer contends for all
    /// three either way, so nothing is won in exchange.
    free_bytes: AtomicU64,
    reused_bytes: AtomicU64,
    reused_rows: AtomicU64,
    /// Error path only; shares the line above because it is never hot.
    leaked_loans: AtomicU64,
    /// Own line for the same reason as `in_flight_count`: [`FreeSpace::is_enabled`]
    /// is `#[inline]` and runs per row, while `set_enabled` fires approximately
    /// never. It should sit in each scanning core's L1 undisturbed.
    enabled: CacheGuard<AtomicBool>,
    /// Bumped by every [`FreeSpace::set_enabled`]. Reader tickets are inert
    /// while disabled, so a wait for readers to drain proves nothing across a
    /// toggle; the forget sweep compares this before and after.
    toggles: AtomicU64,
    /// Bumped by [`FreeSpace::begin_relayout`] (`VACUUM FULL`, before any row
    /// moves), under the `state` lock. A sweep reads it before its scan and
    /// publishes or quarantines only if it is unchanged: extents computed from
    /// the old row layout name bytes that live rows have since moved into.
    layout: AtomicU64,
    /// Rows appended at the frontier whose pointer a sweep may not have seen.
    /// See [`Appends`]. Taken after `state` when both are held.
    appends: Mutex<Appends>,
    /// Whether the log has been told that this table's rows overlap.
    overlap_told: AtomicBool,
    /// The same of a check for overlaps that was not made to the end.
    unchecked_told: AtomicBool,
}

/// Rows appended at the end of the rows file, from the append until a sweep
/// is sure to see the pointer that owns them.
///
/// An append writes the row's bytes, and the file's length moves past them,
/// before the row's pointer record is written. A sweep that read the length
/// after the bytes and finished its pointer pass before the record found
/// those bytes owned by nothing — a gap, once another row appended after them
/// had its pointer seen first — and published them; the next writer given
/// that extent wrote over the row, whose pointer then named the other row's
/// bytes (2026-11-11: `reader_miss_stress`, under load; a pause between the
/// append and the pointer reproduces it in most runs). A loan cannot shield
/// them: there is no list entry to take one with before the append, and one
/// taken after leaves the same window open.
///
/// So an append takes a ticket before it writes ([`FreeSpace::begin_append`]),
/// records the range it got as soon as it has it, and lets go once its pointer
/// is written. A sweep waits, before it publishes or quarantines, for every
/// ticket older than its own barrier to have recorded its range (an append is
/// short), and leaves every recorded range out. A range whose pointer was
/// written while no sweep ran is forgotten at once, since every later sweep
/// reads that pointer; one written during a sweep is kept until the sweep
/// ends. A table only ever appended to never sweeps, and keeps nothing.
#[derive(Debug, Default)]
struct Appends {
    next: u64,
    /// Tickets that have not yet recorded their range.
    writing: BTreeSet<u64>,
    /// Recorded ranges by ticket, with whether their pointer has been
    /// written.
    ranges: HashMap<u64, (Extent, bool)>,
    /// Sweeps between [`FreeSpace::begin_sweep`] and their end (one at a
    /// time per table, under its maintenance lock).
    sweeping: u32,
}

/// An append's place in [`Appends`], from before it writes until its pointer
/// is written (or it gives up). Dropping it marks the pointer written.
pub struct AppendTicket<'a> {
    free_space: &'a FreeSpace,
    ticket: u64,
}

impl AppendTicket<'_> {
    /// The append put its row at `start`, `len` bytes: shielded from here.
    pub fn landed(&mut self, start: u64, len: u64) {
        let mut appends = self.free_space.appends.lock();
        appends.writing.remove(&self.ticket);
        if len > 0 {
            appends.ranges.insert(self.ticket, (Extent { start, len }, false));
        }
    }
}

impl Drop for AppendTicket<'_> {
    fn drop(&mut self) {
        let mut appends = self.free_space.appends.lock();
        appends.writing.remove(&self.ticket);
        if appends.sweeping > 0 {
            if let Some(range) = appends.ranges.get_mut(&self.ticket) {
                range.1 = true;
            }
        } else {
            appends.ranges.remove(&self.ticket);
        }
    }
}

/// A sweep, from before it reads the rows file's length to its end. See
/// [`Appends`].
pub(crate) struct SweepGuard<'a> {
    free_space: &'a FreeSpace,
}

impl Drop for SweepGuard<'_> {
    fn drop(&mut self) {
        let mut appends = self.free_space.appends.lock();
        appends.sweeping -= 1;
        if appends.sweeping == 0 {
            appends.ranges.retain(|_, (_, written)| !*written);
        }
    }
}

impl FreeSpace {
    pub fn new(enabled: bool) -> Self {
        Self {
            state: Mutex::new(FreeState::default()),
            in_flight_count: AtomicUsize::new(0).into(),
            quarantined: Mutex::new(Vec::new()),
            free_bytes: AtomicU64::new(0),
            reused_bytes: AtomicU64::new(0),
            reused_rows: AtomicU64::new(0),
            leaked_loans: AtomicU64::new(0),
            enabled: AtomicBool::new(enabled).into(),
            toggles: AtomicU64::new(0),
            layout: AtomicU64::new(0),
            appends: Mutex::new(Appends::default()),
            overlap_told: AtomicBool::new(false),
            unchecked_told: AtomicBool::new(false),
        }
    }

    /// Two kept rows of the table name the same bytes, so at least one names
    /// bytes that are not its own, and its own may lie in a gap no pointer
    /// names. Hands out no room, neither found now nor before, and says so
    /// once. `ours` is whether the overlap can only be damage.
    fn withhold_all(&self, table: &str, ours: bool) {
        // Loans stay: their writers have the room already.
        self.quarantined.lock().clear();
        self.clear();
        if !ours {
            log::debug!("Vacuum of {table}: kept rows overlap; no room is handed out this run");
        } else if !self.overlap_told.swap(true, Ordering::AcqRel) {
            log::error!(
                "Table {table}: rows overlap in the rows file, so some of them name bytes that are not their own. No \
                 freed room of this table is reused, so that nothing is written over the bytes they lost. Check the \
                 data directory (docs/checking-a-data-directory.md)"
            );
        }
    }

    /// Before an append to the rows file: see [`Appends`]. Taken while
    /// reclamation is off too: it may be switched on, and sweep, before this
    /// append has written its pointer.
    pub fn begin_append(&self) -> AppendTicket<'_> {
        let mut appends = self.appends.lock();
        let ticket = appends.next;
        appends.next += 1;
        appends.writing.insert(ticket);
        AppendTicket { free_space: self, ticket }
    }

    /// A sweep starts: before it reads the rows file's length.
    pub(crate) fn begin_sweep(&self) -> SweepGuard<'_> {
        self.appends.lock().sweeping += 1;
        SweepGuard { free_space: self }
    }

    /// The ticket an append starting now would take.
    fn append_barrier(&self) -> u64 {
        self.appends.lock().next
    }

    /// Whether every append that held a ticket below `barrier` has recorded
    /// its range.
    fn appends_landed_before(&self, barrier: u64) -> bool {
        self.appends.lock().writing.first().is_none_or(|&oldest| oldest >= barrier)
    }

    /// The recorded ranges a sweep may not have seen the pointer of.
    pub(crate) fn unseen_appends(&self) -> Vec<Extent> {
        self.appends.lock().ranges.values().map(|(extent, _)| *extent).collect()
    }

    /// See the `layout` field.
    pub fn layout(&self) -> u64 {
        self.layout.load(Ordering::Acquire)
    }

    /// Called before rows move to new positions: drops the list, every
    /// quarantined batch and every loan, and fences off any sweep that read
    /// the old layout.
    ///
    /// Loans go too, unlike in [`FreeSpace::clear`]. The caller holds the
    /// compaction gate exclusively, and every writer holds it shared from
    /// [`FreeSpace::alloc`] until its pointer is saved (or its loan given
    /// back), so no loan here protects a write still in progress: each one's
    /// pointer is already saved. What a loan still guards against is a sweep
    /// that read the layout before that pointer existed, and the layout check
    /// refuses any such sweep from now on. Kept, a loan would retire only
    /// when a scan saw a live pointer start exactly at its offset, which
    /// after the rows move is almost never: its bytes would be withheld from
    /// every later list, every scanned row would take the state lock in
    /// `retire_loan`, and the service would sweep every tick for good.
    pub fn begin_relayout(&self) {
        {
            let mut state = self.state.lock();
            self.layout.fetch_add(1, Ordering::AcqRel);
            state.in_flight.clear();
            self.in_flight_count.store(0, Ordering::Release);
        }
        self.clear();
        // After the bump: a quarantine that checked the layout before it has
        // already pushed, and is dropped here; one after it sees the bump.
        self.quarantined.lock().clear();
    }

    /// How many times reclamation has been switched on or off.
    pub fn toggles(&self) -> u64 {
        self.toggles.load(Ordering::Acquire)
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn free_bytes(&self) -> u64 {
        self.free_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn reused_bytes(&self) -> u64 {
        self.reused_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn reused_rows(&self) -> u64 {
        self.reused_rows.load(Ordering::Relaxed)
    }

    /// Number of extents currently on the list. Diagnostics only.
    pub fn len(&self) -> usize {
        self.state.lock().extents.len()
    }

    /// Whether the list has nothing to hand out.
    pub fn is_empty(&self) -> bool {
        self.state.lock().extents.is_empty()
    }

    /// Extents lent out but not yet observed owned by a live pointer.
    #[inline]
    pub fn loans_outstanding(&self) -> usize {
        self.in_flight_count.load(Ordering::Acquire)
    }

    /// Extents abandoned because the write that claimed them failed. They come
    /// back on the scan after the one that observes their absence.
    #[inline]
    pub fn leaked_loans(&self) -> u64 {
        self.leaked_loans.load(Ordering::Relaxed)
    }

    /// [`FreeSpace::alloc_after`] at slot 0: for tests, whose sweeps are
    /// simulated by calling [`FreeSpace::retire_loan`] directly.
    #[cfg(test)]
    pub fn alloc(&self, need: u64) -> Option<u64> {
        self.alloc_after(need, 0)
    }

    /// Claims `need` bytes, returning the offset to write them at, lent with
    /// `floor` ([`Loan::floor`]): `u64::MAX` for a writer, which then names
    /// its record with [`FreeSpace::owned_by`].
    ///
    /// Best fit: the smallest extent that still fits, so large holes stay
    /// available for large rows. A leftover worth keeping goes back on the list
    /// as its own extent; anything smaller is absorbed into the loan and lost
    /// until the next scan finds it again as an interior gap.
    pub fn alloc_after(&self, need: u64, floor: u64) -> Option<u64> {
        if need == 0 || !self.is_enabled() {
            return None;
        }

        // Choosing the extent and recording the loan happen under one lock, so
        // publication can never observe the extent as neither taken nor lent.
        let start = {
            let state = &mut *self.state.lock();
            let (chosen_len, chosen_start) = *state.extents.range((need, 0)..).next()?;
            state.extents.remove(&(chosen_len, chosen_start));

            let leftover = chosen_len - need;
            let taken = if leftover >= MIN_SPLIT_BYTES {
                state.extents.insert((leftover, chosen_start + need));
                need
            } else {
                // The tail is too small to be worth a list entry. It stays part
                // of the loan and reappears as an interior gap next scan, where
                // it is filtered out for the same reason.
                chosen_len
            };

            state.in_flight.insert(chosen_start, Loan { len: taken, floor });
            self.in_flight_count
                .store(state.in_flight.len(), Ordering::Release);

            // Under the same lock as the list it describes. Outside it, this
            // subtraction could land after a concurrent publish stored the new
            // total and wrap the counter past zero — a metric reading 1.8e19 is
            // worse than one that is merely approximate.
            self.free_bytes.fetch_sub(taken, Ordering::Relaxed);
            chosen_start
        };

        self.reused_bytes.fetch_add(need, Ordering::Relaxed);
        self.reused_rows.fetch_add(1, Ordering::Relaxed);
        Some(start)
    }

    /// A scan saw the record in pointer slot `slot` name `start`: a loan of
    /// that start taken when the file was no longer than `slot` records is
    /// now accounted for by that record and no longer needs shielding. A
    /// record older than the loan is not its owner ([`Loan::floor`]).
    #[inline]
    fn retire_loan(&self, start: u64, slot: u64) {
        // Called once per live row of a full scan, and almost always with
        // nothing outstanding, so the lock is worth avoiding. Hinted `likely`
        // to make the early return the fall-through, which is the same claim
        // the `CacheGuard` on `in_flight_count` rests on: this load is the
        // whole function on nearly every call, so it should be an L1 hit
        // followed by a not-taken branch and nothing else.
        if likely(self.in_flight_count.load(Ordering::Acquire) == 0) {
            return;
        }
        let state = &mut *self.state.lock();
        if state.in_flight.get(&start).is_some_and(|loan| slot >= loan.floor) {
            state.in_flight.remove(&start);
            self.in_flight_count
                .store(state.in_flight.len(), Ordering::Release);
        }
    }

    /// The writer of the extent lent at `start` wrote the record that owns it,
    /// in pointer slot `slot`: from here, a sweep that reads that record
    /// retires the loan. A sweep that read it before this leaves the loan for
    /// the next one.
    pub fn owned_by(&self, start: u64, slot: u64) {
        if let Some(loan) = self.state.lock().in_flight.get_mut(&start) {
            loan.floor = slot;
        }
    }

    /// The extents on the list now.
    #[cfg(test)]
    pub(crate) fn listed(&self) -> Vec<Extent> {
        self.state.lock().extents.iter().map(|&(len, start)| Extent { start, len }).collect()
    }

    /// The floor of the loan of the extent at `start`, if one is out.
    #[cfg(test)]
    pub(crate) fn loan_floor(&self, start: u64) -> Option<u64> {
        self.state.lock().in_flight.get(&start).map(|loan| loan.floor)
    }

    /// Gives back an extent whose write failed.
    ///
    /// Without this the loan would shield those bytes from every future scan
    /// and the space would be lost for the life of the process. The extent is
    /// not put straight back on the list: the failed write may have left
    /// partial bytes there, and a scan is what establishes that nothing owns
    /// them.
    pub fn release_failed_loan(&self, start: u64) {
        let state = &mut *self.state.lock();
        if state.in_flight.remove(&start).is_some() {
            self.in_flight_count
                .store(state.in_flight.len(), Ordering::Release);
            self.leaked_loans.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Holds a batch back until every query older than `barrier` has finished.
    ///
    /// Only used when a run times out waiting. Keeping the batch means the next
    /// run does not have to rediscover it, and — more to the point — that a
    /// table with a query always in flight still reclaims, one run behind,
    /// rather than never.
    #[cfg(test)]
    fn quarantine(&self, candidates: Vec<Extent>, barrier: u64) {
        self.quarantine_at(candidates, barrier, self.layout());
    }

    /// [`FreeSpace::quarantine`], unless the rows were moved since the sweep
    /// read `layout`: see the `layout` field.
    ///
    /// What is on the list or on loan now is left out. A sweep finds an extent
    /// still waiting on the list as free, as it is, and one lent since the
    /// sweep as free too; held here, either came back when the batch matured,
    /// after a writer had taken it from the list and the loan had been
    /// retired by the record that now owns it, and was handed out a second
    /// time over that row. Left out, the batch holds only bytes nothing can
    /// write until it is published: the list and the loans are the only ways
    /// a writer reaches an extent below the frontier.
    fn quarantine_at(&self, candidates: Vec<Extent>, barrier: u64, layout: u64) {
        if candidates.is_empty() {
            return;
        }
        // The list and the loans read under the same lock the quarantine is
        // stored under (state, then quarantined: nothing takes them the other
        // way round), so no writer can take an extent between the two.
        let state = self.state.lock();
        let mut quarantined = self.quarantined.lock();
        if self.layout() != layout {
            return;
        }
        let taken: Vec<Extent> = state
            .extents
            .iter()
            .map(|&(len, start)| Extent { start, len })
            .chain(state.in_flight.iter().map(|(&start, loan)| Extent { start, len: loan.len }))
            .chain(self.unseen_appends())
            .collect();
        drop(state);
        let candidates = subtract_ranges(merge_overlapping(candidates), &taken);
        // One batch per barrier is enough: a later run's findings supersede an
        // earlier one's, since both derive from the same authoritative sweep.
        quarantined.clear();
        if !candidates.is_empty() {
            quarantined.push((barrier, candidates));
        }
    }

    /// Takes the quarantined batches whose barrier has since been passed.
    fn take_matured(&self, readers: &ReaderRegistry) -> Vec<Extent> {
        let mut quarantined = self.quarantined.lock();
        if quarantined.is_empty() {
            return Vec::new();
        }
        let mut matured = Vec::new();
        quarantined.retain(|(barrier, extents)| {
            if readers.drained_past(*barrier) {
                matured.extend_from_slice(extents);
                false
            } else {
                true
            }
        });
        matured
    }

    /// Extents held back by a run that timed out waiting for older queries.
    pub fn quarantined_extents(&self) -> usize {
        self.quarantined.lock().iter().map(|(_, e)| e.len()).sum()
    }

    /// Replaces the free list with `candidates`, minus anything still on loan.
    ///
    /// A full replacement rather than a merge: the scan derives the list from
    /// authoritative storage, so anything it did not find is either live or
    /// on loan, and either way must not stay on the list.
    #[cfg(test)]
    fn publish(&self, candidates: Vec<Extent>) {
        self.publish_at(candidates, self.layout());
    }

    /// [`FreeSpace::publish`], unless the rows were moved since the sweep read
    /// `layout`: see the `layout` field.
    fn publish_at(&self, mut candidates: Vec<Extent>, layout: u64) {
        // Both halves under one lock. See `FreeState`.
        let state = &mut *self.state.lock();
        if self.layout() != layout {
            return;
        }

        // Each byte once: two overlapping entries would be lent to two rows.
        candidates = merge_overlapping(candidates);
        // Appended rows whose pointer the sweep may have missed (`Appends`).
        let unseen = self.unseen_appends();
        if !unseen.is_empty() {
            candidates = subtract_ranges(candidates, &unseen);
        }
        if !state.in_flight.is_empty() {
            let loans: Vec<Extent> = state
                .in_flight
                .iter()
                .map(|(&start, loan)| Extent { start, len: loan.len })
                .collect();
            candidates = subtract_ranges(candidates, &loans);
        }

        candidates.retain(|e| e.len >= MIN_SPLIT_BYTES);

        if candidates.len() > MAX_FREE_EXTENTS {
            // Keep the biggest: they satisfy the most requests per entry.
            candidates.sort_unstable_by_key(|e| std::cmp::Reverse(e.len));
            candidates.truncate(MAX_FREE_EXTENTS);
        }

        let total: u64 = candidates.iter().map(|e| e.len).sum();
        state.extents = candidates.into_iter().map(|e| (e.len, e.start)).collect();
        self.free_bytes.store(total, Ordering::Relaxed);
    }

    /// Drops every extent. Loans are left alone: they describe bytes a writer
    /// is using, which is true whether or not the list exists.
    pub fn clear(&self) {
        self.state.lock().extents.clear();
        self.free_bytes.store(0, Ordering::Relaxed);
    }

    /// Turns reclamation on or off for this table at runtime.
    ///
    /// Switching off drops the list, so nothing further is handed out. Reads
    /// stop registering epochs on the next query, which is safe in that
    /// direction only — extents already published were cleared by the same
    /// call, and no new ones can appear while it stays off.
    pub fn set_enabled(&self, enabled: bool) {
        self.toggles.fetch_add(1, Ordering::AcqRel);
        self.enabled.store(enabled, Ordering::Relaxed);
        if !enabled {
            self.clear();
        }
    }
}

/// `ranges` minus `holes`, both half-open. Neither input need be sorted.
fn subtract_ranges(ranges: Vec<Extent>, holes: &[Extent]) -> Vec<Extent> {
    // Sorted and disjoint, so their ends rise with their starts: the search
    // below relies on it, and holes gathered from the list, the loans and
    // the appends are not promised to be disjoint.
    let sorted_holes = merge_overlapping(holes.to_vec());

    let mut out = Vec::with_capacity(ranges.len());
    for range in ranges {
        let mut cursor = range.start;
        let end = range.end();
        // Only holes overlapping [cursor, end) matter.
        let first = sorted_holes.partition_point(|h| h.end() <= cursor);
        for hole in &sorted_holes[first..] {
            if hole.start >= end {
                break;
            }
            if hole.start > cursor {
                out.push(Extent {
                    start: cursor,
                    len: hole.start - cursor,
                });
            }
            cursor = cursor.max(hole.end());
            if cursor >= end {
                break;
            }
        }
        if cursor < end {
            out.push(Extent {
                start: cursor,
                len: end - cursor,
            });
        }
    }
    out
}

// ---------------------------------------------------------------------------
// What counts as dead
// ---------------------------------------------------------------------------

/// What the transaction system can vouch for, sampled once per sweep.
///
/// Reclamation frees bytes on the strength of "nothing will ever read this
/// again". Without versioning that is the `deleted` flag. With it, the flag is
/// not enough: a row whose `xmax` is set is invisible to *newer* snapshots but
/// still visible to older ones, and freeing its extent lets a later insert
/// overwrite bytes an open transaction is about to read.
///
/// `oldest_active` is a **bound, not a sample**. Nothing below it can still be
/// running, and a transaction starting from here on gets a higher id, so it
/// cannot see a row that a committed transaction below the bound deleted. That
/// is what makes a decision taken during the sweep still true when the sweep
/// ends.
#[derive(Clone)]
pub struct VersionHorizon {
    manager: Option<Arc<TransactionManager>>,
    oldest_active: TxId,
    /// Present while the precise horizon is on and every live snapshot has a
    /// copy: lets a version deleted at or above `oldest_active` be freed when
    /// no live snapshot sees it.
    precise: Option<Arc<PreciseSample>>,
}

static PRECISE_HORIZON: AtomicBool = AtomicBool::new(false);
static PRECISE_FREED: AtomicU64 = AtomicU64::new(0);

/// Turns the precise version horizon on or off (`--vacuum-precise-horizon`,
/// `SET CONFIG vacuum.precise_horizon`).
///
/// Off, a version is reclaimed once its deleter is older than the oldest
/// live snapshot, so one long transaction holds back the reclamation of
/// every version deleted after it started, whether it could see them or not
/// (the long-transaction bloat PostgreSQL has too). On, each live snapshot is
/// copied when taken, and a version is also reclaimed when every one of them
/// is past it: deleted before it was taken, or created after. Costs a copy of
/// each snapshot's running set while it lives, and per sweep and per scan a
/// pass over the live snapshots for the versions only the bound held.
///
/// Snapshots taken while it was off have no copy; until they end the bound
/// alone decides, so turning it on takes effect once they have.
pub fn set_precise_horizon(on: bool) {
    PRECISE_HORIZON.store(on, Ordering::Release);
}

pub fn precise_horizon() -> bool {
    #[cfg(test)]
    if TEST_PRECISE.with(|on| on.get()) {
        return true;
    }
    PRECISE_HORIZON.load(Ordering::Acquire)
}

#[cfg(test)]
thread_local! {
    /// The precise horizon for this test thread only, so a test of it does not
    /// change the rule under tests running beside it.
    pub(crate) static TEST_PRECISE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Versions a sweep found reclaimable only through the precise rule.
pub fn precise_freed() -> u64 {
    PRECISE_FREED.load(Ordering::Relaxed)
}

/// What [`TransactionManager::precise_sample`] read under one lock.
#[derive(Debug)]
pub struct PreciseSample {
    pub next: TxId,
    pub running: BTreeSet<TxId>,
    pub views: Vec<crate::core::mvcc::Snapshot>,
}

impl PreciseSample {
    /// Whether a version whose deleter and creator both committed is invisible
    /// to every live snapshot and to every snapshot still to be taken.
    ///
    /// Future snapshots: the deleter had retired when this was sampled (below
    /// `next`, not running), so any snapshot taken since sees the delete.
    /// Live ones: each is asked with `Snapshot::sees`, which with both
    /// outcomes final gives an answer that cannot change. Except where the
    /// copy may not know the snapshot's whole family: a snapshot pinned by a
    /// transaction with savepoints answers with its family as it is now, and a
    /// savepoint's id is above its transaction's. A savepoint has no outcome
    /// of its own (it reads as its transaction's), so while the transaction
    /// runs, a committed creator is never one of its savepoints. Once it has
    /// ended, a creator at or above its id that the copy does not count as
    /// its own is treated as possibly visible.
    fn dead(&self, manager: &TransactionManager, xmin: TxId, xmax: TxId) -> bool {
        if xmax >= self.next || self.running.contains(&xmax) {
            return false;
        }
        if xmin != FROZEN_TX && (xmin == NO_TX || manager.outcome(xmin) != TxOutcome::Committed) {
            return false;
        }
        let outcome = |tx: TxId| manager.outcome(tx);
        for view in &self.views {
            if view.own != NO_TX
                && xmin != FROZEN_TX
                && xmin >= view.own
                && !view.is_mine(xmin)
                && manager.outcome(view.own) != TxOutcome::InProgress
            {
                return false;
            }
            if view.sees(xmin, xmax, &outcome) {
                return false;
            }
        }
        true
    }
}

impl VersionHorizon {
    /// The horizon for a table with no versioning attached: `deleted` is the
    /// whole story, exactly as before MVCC existed.
    pub fn unversioned() -> Self {
        Self {
            manager: None,
            oldest_active: NO_TX,
            precise: None,
        }
    }

    /// Takes the bound once, for the whole sweep.
    pub fn sample(manager: &Arc<TransactionManager>) -> Self {
        // Bounded by the oldest live snapshot as well as the oldest running
        // transaction. `oldest_active` alone let a version through that an
        // open snapshot still saw: a snapshot keeps the transactions running
        // when it was taken invisible after they commit, and once they retire
        // `oldest_active` moves past them. Vacuum freed such versions, and a
        // scan's skip gate dropped them from the very snapshot that could see
        // them — `zz_audit_io` case A and `vacuum-frees-visible-versions`.
        //
        // Read in this order: a snapshot registered after `oldest_active` is
        // read had, when taken, an `xmin` at or above it, so the first read
        // already bounds it; one registered before is in the second.
        let running = manager.oldest_active();
        let snapshots = manager.oldest_snapshot_xmin().unwrap_or(TxId::MAX);
        let oldest_active = running.min(snapshots);
        // Sampled after the bound: anything it frees beyond the bound it
        // judges against snapshots at least as new as the bound's.
        let precise = if precise_horizon() {
            manager.precise_sample().map(Arc::new)
        } else {
            None
        };
        Self {
            manager: Some(manager.clone()),
            oldest_active,
            precise,
        }
    }

    /// Whether this horizon can free versions above its bound.
    pub fn is_precise(&self) -> bool {
        self.precise.is_some()
    }

    /// Whether `sample`, an earlier sweep's live snapshots, already let the
    /// precise rule free this version. Asked with this horizon's manager:
    /// outcomes only settle, so the answer is what that sweep would give now.
    fn precise_earlier(&self, sample: &PreciseSample, xmin: TxId, xmax: TxId) -> bool {
        self.manager.as_ref().is_some_and(|m| sample.dead(m, xmin, xmax))
    }

    #[inline]
    pub fn is_versioned(&self) -> bool {
        self.manager.is_some()
    }

    /// Whether `tx` has committed. `FROZEN_TX` and `NO_TX` are no
    /// transactions to ask about.
    #[inline]
    pub(crate) fn committed(&self, tx: TxId) -> bool {
        tx != FROZEN_TX
            && tx != NO_TX
            && self.manager.as_ref().is_some_and(|m| m.outcome(tx) == TxOutcome::Committed)
    }

    /// Whether `tx` is still running.
    #[inline]
    pub(crate) fn in_progress(&self, tx: TxId) -> bool {
        tx != FROZEN_TX
            && tx != NO_TX
            && self.manager.as_ref().is_some_and(|m| m.outcome(tx) == TxOutcome::InProgress)
    }

    /// Whether `tx` is known to have aborted. `FROZEN_TX` and `NO_TX` are no
    /// transactions to ask about.
    #[inline]
    pub(crate) fn aborted(&self, tx: TxId) -> bool {
        tx != FROZEN_TX
            && tx != NO_TX
            && self.manager.as_ref().is_some_and(|m| m.outcome(tx) == TxOutcome::Aborted)
    }

    /// The bound this horizon was taken at. Diagnostics only.
    #[inline]
    pub fn oldest_active(&self) -> TxId {
        self.oldest_active
    }

    /// Whether a version is dead for every snapshot that will ever be taken.
    ///
    /// The three conjuncts each rule out a way of being wrong:
    ///
    /// * `xmax != NO_TX` — nothing deleted it, so it is simply live.
    /// * committed — an *aborted* delete did not happen, so the row is still
    ///   live. Treating an abort as a delete would discard a row nobody
    ///   removed, which is the worst failure available here.
    /// * below the bound — a transaction older than `xmax` may still be running
    ///   and still able to see the version.
    #[inline]
    pub fn is_reclaimable(&self, deleted: bool, xmin: TxId, xmax: TxId) -> bool {
        let Some(manager) = self.manager.as_ref() else {
            return deleted;
        };

        // A tombstoned slot holds nothing, whatever its stamps say: `Visibility`
        // shows it to no snapshot. Nothing sets the flag on a versioned row a
        // snapshot can see: `RowPointer::delete` stamps `xmax` instead.
        //
        // Asked before the stamps because a slot a compaction moved a row out
        // of was left with that row's own. Under an `xmax` that rolled back, or
        // that the bound has not passed, the empty slot read as one more live
        // row, naming the same bytes: where the file's tail was kept (its
        // checkpoint declined), the next compaction gave every such copy room
        // of its own and moved real rows past the end of the rows file.
        if deleted {
            return true;
        }

        // A version whose *creator* aborted was never visible to anything and
        // never will be, so unlike a dead-but-once-live version there is no
        // snapshot to outlive: no bound check applies. `FROZEN_TX` and `NO_TX`
        // are not real transactions to ask about — they mean "older than
        // versioning", which is the opposite of aborted.
        //
        // Without this, every rolled-back `INSERT` leaked its bytes
        // permanently: `xmax` is `NO_TX` and `deleted` is false, so the checks
        // below both decline it and no later event ever sets either field.
        if xmin != FROZEN_TX && xmin != NO_TX && manager.outcome(xmin) == TxOutcome::Aborted {
            return true;
        }

        if xmax != NO_TX {
            if manager.outcome(xmax) != TxOutcome::Committed {
                return false;
            }
            if xmax < self.oldest_active {
                return true;
            }
            return self.precise.as_ref().is_some_and(|p| p.dead(manager, xmin, xmax));
        }

        false
    }

    /// The horizon implied by a reader's visibility rule.
    ///
    /// Scans need this to skip versions whose extents may already have been
    /// freed. They cannot use `Visibility::visible` for that: the query cache is
    /// keyed by *predicate*, so the predicate has to be evaluated for rows this
    /// snapshot cannot see, or one snapshot's cache entry would not serve
    /// another's. `is_reclaimable` is the strictly weaker test that is safe
    /// there — by `mvcc::visibility::reclamation_lemma` a reclaimable version is
    /// invisible to every snapshot that can still be taken, so skipping it
    /// removes nothing any cache entry could need.
    pub fn for_visibility(visibility: &Visibility) -> Self {
        match visibility {
            Visibility::AsOf { manager, .. } => VersionHorizon::sample(manager),
            // No manager, so nothing can be known to be dead; the caller's own
            // `deleted` check remains the whole rule, as it was before versions.
            Visibility::All => VersionHorizon::unversioned(),
        }
    }
}

/// What a sweep needs beyond the storage it reads.
///
/// A struct rather than three more positional parameters, and it keeps the two
/// pieces of state a sweep mutates — the filter and the clearing bound — next to
/// the horizon that decides when to touch them.
pub struct ReclaimContext<'a> {
    pub horizon: &'a VersionHorizon,
    /// Cleared for versions that have just become dead for everyone. `None`
    /// when the table has no filter.
    pub filters: Option<&'a TableFilters>,
    /// Bound at the last sweep that cleared fingerprints.
    ///
    /// `oldest_active` only ever moves forward, so a version becomes
    /// reclaimable exactly once — when the bound crosses its `xmax`. Comparing
    /// against the previous bound turns "has this slot been cleared already"
    /// into one integer test, instead of a set of every slot ever cleared.
    pub cleared_below: &'a AtomicU64,
    /// The table's secondary indexes, which must forget every version this
    /// sweep finds reclaimable, and the fetch that reads such a version's key
    /// columns back from its row before the space is handed out.
    pub indexes: Option<(&'a crate::core::index::TableIndexes, &'a crate::core::row::row::RowFetch)>,
    /// The table's compaction gate, held shared from before the sweep reads
    /// a slot until the indexes have forgotten what it found. `VACUUM FULL`
    /// renumbers slots and moves rows under it, and a sweep that overlapped
    /// one would forget index entries by slot numbers and row positions that
    /// now belong to live rows. `None` only for a table that never compacts.
    pub compaction_gate: Option<&'a tokio::sync::RwLock<()>>,
    /// The instance's maintenance flag, which `Table::retire` clears before
    /// it joins this sweep. Checked between pointer chunks and through the
    /// drain wait, so a DDL holding ACCESS EXCLUSIVE waits for one chunk, not
    /// the rest of the sweep (as PostgreSQL's autovacuum cancels itself when
    /// it blocks a lock request); a sweep that sees it cleared returns
    /// `deferred` and publishes nothing. `None` where nothing retires the
    /// storage (tests driving `run_once` directly).
    pub alive: Option<&'a AtomicBool>,
    /// The file set's write gate. A sweep takes a transient ticket on it
    /// only when it has a change to make (RV2): some clear candidate still
    /// has fingerprints, or some reclaimed slot is still held by an index.
    /// `None` where nothing gates the storage (tests driving `run_once`
    /// directly): the sweep then takes its ticket on a detached word.
    pub gate: Option<&'a crate::core::index_store::file_gate::FileGate>,
    /// Where a complete sweep leaves its live count (see
    /// [`VacuumStats::live_rows`]), sampled against the write counters the
    /// moment the scan ends rather than after the drain wait, which can run
    /// for seconds while inserts the scan never saw land. `None` for tests
    /// driving `run_once` directly.
    pub stats: Option<&'a VacuumStats>,
}

impl ReclaimContext<'_> {
    /// Whether the instance this sweep runs on has been retired.
    #[inline]
    fn retired(&self) -> bool {
        self.alive.is_some_and(|alive| !alive.load(Ordering::Acquire))
    }

    /// Whether this sweep is the one that should clear `xmax`'s fingerprints.
    #[inline]
    fn should_clear(&self, xmax: TxId, previous_bound: TxId) -> bool {
        // Unversioned tables clear at delete time, and re-clearing every sweep
        // would churn the filter's write counter into constant checkpoints.
        self.horizon.is_versioned() && self.filters.is_some() && xmax >= previous_bound
    }
}

impl std::fmt::Debug for VersionHorizon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VersionHorizon")
            .field("versioned", &self.manager.is_some())
            .field("oldest_active", &self.oldest_active)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Compaction
// ---------------------------------------------------------------------------

/// What a full compaction moved and gave back.
#[derive(Debug, Default, Clone, Copy)]
pub struct CompactReport {
    pub live_rows: u64,
    pub dead_rows: u64,
    /// Live rows whose bytes were moved down to close a gap.
    pub rows_moved: u64,
    /// Live pointer records moved down to close a tombstone.
    pub slots_moved: u64,
    /// Bytes the rows file gave back to the filesystem.
    pub rows_bytes_freed: u64,
    /// Bytes the pointer file gave back.
    pub pointer_bytes_freed: u64,
    /// Set when the provider cannot truncate: everything was still compacted
    /// into the front of the files, but the tail stays allocated.
    pub truncation_unsupported: bool,
    /// Why the tails were kept although the provider could have truncated
    /// them: a copy of the files was being taken, a load was bypassing the
    /// log, the log failed, or the wait for it is set to 0. `VACUUM FULL` still succeeds
    /// and tells its client with a WARNING (SQLSTATE 01000).
    pub truncation_skipped: Option<&'static str>,
}

/// What an automatic compaction answers while a snapshot or a branch copy
/// holds, or waits for, the gate it needs. It is tried again later.
pub const FILES_BEING_COPIED: &str = "a snapshot or a branch copy is reading the files";

/// Leave to compact: no snapshot and no branch copy reads the files while one
/// is held, since a truncation has no redo record that would mend the copy.
///
/// The order, for every caller: **never wait for it with a table's lock held,
/// and never wait for a table's lock while holding it.**
///
/// * With the lock held, the table is stopped for the rest of an upload.
/// * Holding it, a wait for the lock closes a circle: a snapshot has the
///   relocation gate and waits for this one, a `RENAME` or a rewrite has the
///   table's lock and waits for the relocation gate.
///
/// So wait until it is free ([`Self::free`]) with nothing held, take the
/// lock, and take this without waiting ([`Self::try_now`]); if a copy began
/// in between, let the lock go and start again.
pub struct CompactionPermit {
    #[cfg(feature = "s3_backup")]
    _gate: crate::core::backup::SharedGate,
}

impl CompactionPermit {
    /// The permit if it can be had at once.
    pub fn try_now() -> Option<Self> {
        #[cfg(feature = "s3_backup")]
        return crate::core::backup::try_compaction_permit().map(|gate| Self { _gate: gate });
        #[cfg(not(feature = "s3_backup"))]
        Some(Self {})
    }

    /// Waits for the permit, for a caller that holds no table lock (or could
    /// not let it go). Ends with an error when the statement is asked to stop.
    pub async fn wait() -> std::io::Result<Self> {
        #[cfg(feature = "s3_backup")]
        loop {
            if let Some(why) = asked_to_stop() {
                return Err(why);
            }
            let turn = std::time::Duration::from_millis(100);
            if let Ok(gate) = tokio::time::timeout(turn, crate::core::backup::compaction_permit()).await {
                return Ok(Self { _gate: gate });
            }
        }
        #[cfg(not(feature = "s3_backup"))]
        Ok(Self {})
    }

    /// Waits until the permit could be had, and does not keep it.
    pub async fn free() -> std::io::Result<()> {
        Self::wait().await.map(drop)
    }
}

/// Why the statement this compaction runs for is to stop (its time is up, a
/// cancel request, a client that has gone), as the `Interrupted` error a
/// compaction ends with. Asked only where the table is valid.
pub(crate) fn asked_to_stop() -> Option<std::io::Error> {
    crate::core::cancel::tripped()
        .map(|reason| std::io::Error::new(std::io::ErrorKind::Interrupted, reason.eval_error().as_str().to_string()))
}

/// One live row's pointer, and where its record sits.
#[derive(Debug, Clone)]
pub struct LiveRecord {
    pub slot: u64,
    pub pointer: RowPointer,
}

/// Whether `pointer` has no creating transaction, in a table that has them.
#[inline]
fn without_creator(horizon: &VersionHorizon, pointer: &RowPointer) -> bool {
    horizon.is_versioned() && pointer.xmin == NO_TX
}

/// Every live pointer, in slot order.
///
/// Compaction needs the whole set before it moves anything: it assigns targets
/// by walking rows in position order, which cannot be done incrementally.
///
/// Refused when a row that has to be kept is not whole inside the rows file.
///
/// A record with no creator (`xmin` 0) is one of those only in name: no
/// writer leaves that behind, a write cut short by a power loss does, before
/// its transaction committed. No snapshot sees it ([`crate::core::mvcc`]).
/// One that names bytes outside the file, or bytes another row has, is dead
/// and is dropped with a warning; kept, it refused every compaction of the
/// table for good. One whose bytes are its own is carried along as it is.
pub async fn collect_live<S: StorageIO>(
    io_pointers: &S,
    rows_len: u64,
    horizon: &VersionHorizon,
) -> std::io::Result<(Vec<LiveRecord>, u64)> {
    let mut live = Vec::new();
    let mut slot = 0u64;
    let mut dead = 0u64;
    let mut outside = None;
    // Records without a creator: those outside the file, and how many of
    // `live` are such.
    let mut torn: Vec<u64> = Vec::new();
    let mut unclaimed = 0u64;

    let stopped = sweep_pointers_until(io_pointers, SCAN_RECORDS_PER_CHUNK, &|| asked_to_stop().is_some(), None, None, |pointer| {
        // Compaction *discards* what it does not collect, so a version still
        // visible to an open snapshot has to be carried across even though it is
        // invisible to newer ones. Same predicate as the sweep, for the same
        // reason, with a worse failure mode if it is wrong.
        //
        if horizon.is_reclaimable(pointer.deleted, pointer.xmin, pointer.xmax) {
            dead += 1;
        } else if pointer.length == 0 {
            // Names no bytes, so nothing is lost with it.
            dead += 1;
        } else {
            let past = pointer.position.checked_add(pointer.length as u64).is_none_or(|end| end > rows_len);
            let no_creator = without_creator(horizon, pointer);
            if past && no_creator {
                dead += 1;
                torn.push(slot);
                slot += 1;
                return;
            }
            unclaimed += u64::from(no_creator);
            // A row that is kept and whose bytes are not all in the file is
            // damage, or a length this process has wrong. Dropping its pointer
            // would make the loss permanent, so nothing is compacted.
            if past {
                outside.get_or_insert((slot, pointer.position, pointer.length));
            }
            live.push(LiveRecord {
                slot,
                pointer: pointer.clone(),
            });
        }
        slot += 1;
    })
    .await?;
    if stopped {
        return Err(asked_to_stop().unwrap_or_else(|| std::io::ErrorKind::Interrupted.into()));
    }
    if let Some((slot, position, length)) = outside {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "the row in slot {slot} (position {position}, length {length}) lies outside the {rows_len}-byte rows file"
            ),
        ));
    }
    if unclaimed > 0 {
        let sharing = without_creator_on_others_bytes(&live);
        dead += sharing.len() as u64;
        live.retain(|r| sharing.binary_search(&r.slot).is_err());
        torn.extend(sharing);
    }
    if let Some(first) = torn.iter().min() {
        log::warn!(
            "Compaction of {}: {} pointer record(s) without a creating transaction, the first in slot {first}, name bytes \
             that are not theirs: writes that were cut short and never committed. Dropped",
            io_pointers.get_location().unwrap_or_default(),
            torn.len()
        );
    }

    Ok((live, dead))
}

/// The slots, in order, of the records in `live` that have no creator and
/// name bytes another record names too.
fn without_creator_on_others_bytes(live: &[LiveRecord]) -> Vec<u64> {
    let mut order: Vec<&LiveRecord> = live.iter().collect();
    order.sort_unstable_by_key(|r| r.pointer.position);
    let mut out = Vec::new();
    let mut taken = 0u64;
    for (i, record) in order.iter().enumerate() {
        let end = record.pointer.position + record.pointer.length as u64;
        let shares = record.pointer.position < taken || order.get(i + 1).is_some_and(|next| next.pointer.position < end);
        if record.pointer.xmin == NO_TX && shares {
            out.push(record.slot);
        }
        taken = taken.max(end);
    }
    out.sort_unstable();
    out
}

/// Plans where each row's bytes go, packed from offset zero in position order.
///
/// Returns the moves that actually change anything, and the compacted length.
/// Rows are visited in increasing source position and every target is at or
/// below its source, so a move can never overwrite bytes a later move still
/// needs to read — which is what lets compaction run in place, with no second
/// copy of the table on disk. Rows that overlap break that, and are refused.
pub fn plan_row_moves(live: &[LiveRecord]) -> std::io::Result<(Vec<(usize, u64)>, u64)> {
    let mut order: Vec<usize> = (0..live.len()).collect();
    order.sort_unstable_by_key(|&i| live[i].pointer.position);

    let mut moves = Vec::new();
    let mut cursor = 0u64;
    // Where the rows seen so far end, as they are now. Never below `cursor`.
    let mut taken = 0u64;
    for i in order {
        let pointer = &live[i].pointer;
        if pointer.position < taken {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "the row in slot {} at {} overlaps the row before it, which ends at {taken}",
                    live[i].slot, pointer.position
                ),
            ));
        }
        if pointer.position != cursor {
            moves.push((i, cursor));
        }
        cursor += pointer.length as u64;
        taken = pointer.position + pointer.length as u64;
    }
    Ok((moves, cursor))
}

// ---------------------------------------------------------------------------
// Statistics
// ---------------------------------------------------------------------------

/// What the last scan found, plus running totals. All fields are bytes unless
/// named otherwise.
#[derive(Debug, Default, Clone, Copy)]
pub struct VacuumReport {
    /// Pointer records examined, tombstones included.
    pub slots: u64,
    pub live_rows: u64,
    pub dead_rows: u64,
    pub live_bytes: u64,
    /// Bytes below the append frontier that no live pointer refers to. Counts
    /// tombstoned rows and the slack an in-place shrinking update leaves behind.
    pub dead_bytes: u64,
    /// Bytes actually published to the free list. Lower than `dead_bytes` when
    /// candidates were still on loan or too small to be worth tracking.
    pub reclaimed_bytes: u64,
    pub extents: u64,
    /// Set when a batch was computed but withheld because an older query was
    /// still running.
    pub deferred: bool,
    /// Filter slots whose fingerprints this sweep cleared, having just
    /// established that no snapshot can reach their version.
    pub fingerprints_cleared: u64,
    /// Versions a deleter has stamped that the horizon still protects: their
    /// `xmax` is at or above `oldest_active`, so some transaction may yet see
    /// them. They are dead stamps the next sweep can reclaim once the horizon
    /// passes them, which is what lets the service re-sweep for them without
    /// waiting for new writes.
    pub held_rows: u64,
    /// The lowest `xmax` among `held_rows`, or `NO_TX` if there are none. The
    /// horizon passing it is the earliest point a re-sweep can find any of them.
    pub held_min_xmax: TxId,
}

impl VacuumReport {
    /// Fraction of the heap below the append frontier that is dead.
    pub fn dead_ratio(&self) -> f64 {
        let total = self.live_bytes + self.dead_bytes;
        if total == 0 {
            0.0
        } else {
            self.dead_bytes as f64 / total as f64
        }
    }
}

/// Cumulative counters for one table's reclamation, readable at any time.
#[derive(Debug, Default)]
pub struct VacuumStats {
    pub runs: AtomicU64,
    pub compactions: AtomicU64,
    pub deferrals: AtomicU64,
    pub last_dead_bytes: AtomicU64,
    pub last_live_bytes: AtomicU64,
    pub last_reclaimed_bytes: AtomicU64,
    pub total_reclaimed_bytes: AtomicU64,
    /// `VACUUM FULL` runs that compacted but could not give the space back
    /// ([`CompactReport::truncation_skipped`]).
    pub full_untruncated: AtomicU64,
    /// Ticks of the background service that panicked and were caught. Each
    /// one is a scan that did not happen; a count that keeps rising means the
    /// table's dead space is not being reclaimed at all.
    pub panics: AtomicU64,
    /// Makes the next this-many service ticks panic. Tests only.
    #[cfg(test)]
    pub inject_panics: AtomicU64,
    /// Rows this instance's inserts wrote, one per row, counted when the row
    /// is written. Monotonic.
    pub inserted_rows: AtomicU64,
    /// Rows this instance's `DELETE`s removed, one per row, counted when the
    /// statement's tombstones are durable. An `UPDATE` moves neither counter:
    /// its row is still one row. Monotonic.
    pub deleted_rows: AtomicU64,
    /// Rows inserted by a transaction that then rolled back: their ids were
    /// handed out, and the unswept live estimate (`ids handed out − rows
    /// gone`) takes them off as it takes deleted ones. Monotonic.
    pub aborted_inserted_rows: AtomicU64,
    /// The transaction system of a versioned table, which settles
    /// [`Self::pending`] (`attach`).
    resolver: Resolver,
    /// Each running transaction's inserts and deletes, `(tx, inserted,
    /// deleted)`: counted into the two counters once it commits, dropped if
    /// it aborts. Counted when written, a rolled-back `DELETE` took its rows
    /// off the live count until the next sweep, and a table not written
    /// again is not swept again: four live rows read 0 live, 4 dead, for
    /// good (`partition_shell_sites` S8).
    pending: Mutex<Vec<(TxId, u64, u64)>>,
    /// What the last complete sweep counted live, and the two counters as
    /// they stood when it did. `None` until a sweep of this instance has seen
    /// every pointer.
    swept: Mutex<Option<SweptLive>>,
    /// The live snapshots the last sweep that saw every pointer judged by,
    /// while the precise horizon was on: a version it already found free by
    /// the precise rule is not counted in `rdb_vacuum_precise_reclaimed_total`
    /// again. A dead pointer stays in the file until compaction, so every
    /// sweep meets it, and the counter rose by all of them each time.
    precise_seen: Mutex<Option<Arc<PreciseSample>>>,
}

/// A complete sweep's live count and the write counters at its end.
#[derive(Debug, Clone, Copy)]
struct SweptLive {
    live: u64,
    inserted: u64,
    deleted: u64,
}

/// The manager [`VacuumStats`] settles its pending counts against.
#[derive(Default)]
struct Resolver(std::sync::OnceLock<std::sync::Arc<TransactionManager>>);

impl std::fmt::Debug for Resolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.get().is_some() { "Resolver(attached)" } else { "Resolver(none)" })
    }
}

impl VacuumStats {
    /// Counts the table's writes by their transactions' outcomes from here
    /// on: a versioned table's.
    pub(crate) fn attach(&self, manager: std::sync::Arc<TransactionManager>) {
        let _ = self.resolver.0.set(manager);
    }

    /// `n` rows inserted by `tx`.
    pub(crate) fn note_inserted(&self, tx: TxId, n: u64) {
        self.note(tx, n, 0);
    }

    /// `n` rows deleted by `tx`.
    pub(crate) fn note_deleted(&self, tx: TxId, n: u64) {
        self.note(tx, 0, n);
    }

    fn note(&self, tx: TxId, inserted: u64, deleted: u64) {
        if self.resolver.0.get().is_none() || tx == NO_TX || tx == FROZEN_TX {
            self.inserted_rows.fetch_add(inserted, Ordering::AcqRel);
            self.deleted_rows.fetch_add(deleted, Ordering::AcqRel);
            return;
        }
        let mut pending = self.pending.lock();
        match pending.iter_mut().find(|(t, _, _)| *t == tx) {
            Some(entry) => {
                entry.1 += inserted;
                entry.2 += deleted;
            }
            None => pending.push((tx, inserted, deleted)),
        }
        drop(pending);
        self.settle();
    }

    /// Counts the pending writes of every transaction that has committed,
    /// and drops those of every one that aborted.
    fn settle(&self) {
        let Some(manager) = self.resolver.0.get() else { return };
        let mut pending = self.pending.lock();
        if pending.is_empty() {
            return;
        }
        pending.retain(|&(tx, inserted, deleted)| match manager.outcome(tx) {
            TxOutcome::Committed => {
                self.inserted_rows.fetch_add(inserted, Ordering::AcqRel);
                self.deleted_rows.fetch_add(deleted, Ordering::AcqRel);
                false
            }
            TxOutcome::Aborted => {
                self.aborted_inserted_rows.fetch_add(inserted, Ordering::AcqRel);
                false
            }
            TxOutcome::InProgress => true,
        });
    }

    /// The table's live rows as last measured: the count a complete sweep
    /// took, plus the rows inserted since and minus the rows deleted since.
    /// `None` until a sweep of this instance has run: what writes alone
    /// maintain cannot tell a deleted row from a live one after a restart, so
    /// it is not offered as a measurement.
    ///
    /// The sweep counts a version live when no deleter has stamped it, or its
    /// deleter is one the horizon has not passed but which has not committed
    /// either. A committed delete still protected by an older snapshot is
    /// dead here, as PostgreSQL's `n_dead_tup` counts it: an update-heavy
    /// table's old versions are the slots this exists to show.
    ///
    /// Still an estimate between sweeps, in both directions and by at most the
    /// writes in flight when it was taken, plus any delete or insert that
    /// rolled back since (counted when written, not when committed). The next
    /// sweep replaces it. Callers clamp it to the slot count.
    pub fn live_rows(&self) -> Option<u64> {
        self.settle();
        let swept = (*self.swept.lock())?;
        let inserted = self.inserted_rows.load(Ordering::Acquire).wrapping_sub(swept.inserted);
        let deleted = self.deleted_rows.load(Ordering::Acquire).wrapping_sub(swept.deleted);
        Some(swept.live.saturating_add(inserted).saturating_sub(deleted))
    }

    /// The two write counters as they stand now, for [`Self::record_live`].
    fn counters(&self) -> (u64, u64) {
        self.settle();
        (self.inserted_rows.load(Ordering::Acquire), self.deleted_rows.load(Ordering::Acquire))
    }

    /// Stores a complete sweep's live count against `counters`, which were
    /// read before the last of the pointers it counts: see
    /// [`count_tail_live`].
    fn record_live(&self, live: u64, (inserted, deleted): (u64, u64)) {
        *self.swept.lock() = Some(SweptLive { live, inserted, deleted });
    }

    fn record(&self, report: &VacuumReport) {
        self.runs.fetch_add(1, Ordering::Relaxed);
        self.last_dead_bytes
            .store(report.dead_bytes, Ordering::Relaxed);
        self.last_live_bytes
            .store(report.live_bytes, Ordering::Relaxed);
        self.last_reclaimed_bytes
            .store(report.reclaimed_bytes, Ordering::Relaxed);
        if report.deferred {
            self.deferrals.fetch_add(1, Ordering::Relaxed);
        }
        if report.reclaimed_bytes > 0 {
            self.compactions.fetch_add(1, Ordering::Relaxed);
            self.total_reclaimed_bytes
                .fetch_add(report.reclaimed_bytes, Ordering::Relaxed);
        }
    }
}

// ---------------------------------------------------------------------------
// The scan
// ---------------------------------------------------------------------------

/// Pointer records read per I/O. Sized to keep the read count low without
/// holding a large buffer for the lifetime of the scan.
const SCAN_RECORDS_PER_CHUNK: usize = 4096;

/// Above this many live rows the scan stops building a map of the whole heap.
/// At 16 bytes an entry, tracking every row of a hundred-million-row table
/// would cost more memory than the space it is trying to give back.
const MAX_TRACKED_LIVE_EXTENTS: usize = 2 << 20;

/// Enough re-reads to catch up with a table under write load; past this the
/// tail is left for the next run rather than spinning here.
///
/// Stopping early cannot free a live extent. A row appended since the sweep
/// began sits past the frontier the sweep observed, and one written into a
/// reclaimed extent is still shielded by its loan, which only a sweep that
/// *sees* its pointer retires.
const MAX_CATCHUP_PASSES: usize = 8;

struct ScanResult {
    slots: u64,
    live_rows: u64,
    dead_rows: u64,
    held_rows: u64,
    /// Kept versions left out of the live count ([`uncounted`]).
    uncounted_rows: u64,
    held_min_xmax: TxId,
    live_bytes: u64,
    live: Vec<Extent>,
    /// Extents of kept records without a creator ([`collect_live`]): cut short
    /// by a power loss, so they may name another row's bytes. No sign of
    /// damage, but no free room either.
    unclaimed: Vec<Extent>,
    /// Extents of tombstoned rows. Always collected: they are the starting
    /// point for the capped path.
    dead: Vec<Extent>,
    /// Slots whose fingerprints this sweep may clear, as `(first, count)`
    /// runs. Collected, not cleared: see [`apply_filter_clears`].
    clear_runs: Vec<(u64, u64)>,
    /// Set when the live map was abandoned for `max_tracked_live_extents`, so
    /// dead space is derived from tombstones rather than from the gaps between
    /// live rows — which does not recover the slack an in-place shrinking
    /// update leaves, and needs the second pass in `run_once` to be sound.
    live_map_dropped: bool,
    /// Highest end offset seen across every pointer, live or dead. Anything
    /// past it belongs to the append frontier and is not ours to hand out.
    frontier: u64,
    /// Reclaimable versions a secondary index still holds: their keys are
    /// read back and forgotten before this run publishes anything.
    index_dead: Vec<(u64, crate::core::row::row_pointer::RowPointer)>,
    /// The instance was retired mid-scan, which stopped there: nothing it
    /// found may be acted on.
    retired: bool,
}

/// Walks every pointer record of `io`, tombstones included, calling `visit` on
/// each.
///
/// Deliberately not `RowPointerIterator`: that skips tombstones, and a tombstone
/// is exactly what marks an extent dead. It also stops at the length it
/// snapshotted on construction, whereas this re-reads the length each pass so a
/// pointer appended mid-sweep is still observed — without which a row written
/// into a just-allocated extent could be missed.
async fn sweep_pointers<S: StorageIO, F: FnMut(&RowPointer)>(
    io: &S,
    visit: F,
) -> std::io::Result<()> {
    sweep_pointers_until(io, SCAN_RECORDS_PER_CHUNK, &|| false, None, None, visit)
        .await
        .map(|_| ())
}

/// [`sweep_pointers`], `records_per_chunk` at a time, asking `stop` after
/// each chunk: `Ok(true)` when it stopped there, with the rest unread.
/// `park_key` names the sweep to the test park points; unused otherwise.
/// `gate` is the table's compaction gate, held shared for each chunk, for a
/// caller that does not hold it: a chunk is copied out of the file's mapping,
/// and a compaction that cut the file meanwhile would end the process.
async fn sweep_pointers_until<S: StorageIO, F: FnMut(&RowPointer)>(
    io: &S,
    records_per_chunk: usize,
    stop: &(dyn Fn() -> bool + Sync),
    park_key: Option<&FreeSpace>,
    gate: Option<&tokio::sync::RwLock<()>>,
    mut visit: F,
) -> std::io::Result<bool> {
    const RECORD: usize = ROW_POINTER_RECORD_LEN;
    #[cfg(not(test))]
    let _ = park_key;

    let mut buffer = vec![0u8; RECORD * records_per_chunk.max(1)];
    let mut scanned_to: u64 = 0;
    let mut caught_up = false;

    for _ in 0..MAX_CATCHUP_PASSES {
        let len = io.get_len().await;
        let boundary = len - (len % RECORD as u64);
        if boundary <= scanned_to {
            caught_up = true;
            break;
        }

        while scanned_to < boundary {
            let want = ((boundary - scanned_to) as usize).min(buffer.len());
            let chunk = &mut buffer[..want];
            let mut position = scanned_to;
            let held = match gate {
                Some(gate) => Some(gate.read().await),
                None => None,
            };
            match io.read_data_into_buffer(&mut position, chunk).await {
                Ok(()) => {}
                // A concurrent append can leave the length ahead of the bytes
                // for an instant. Whatever is missing is past our frontier.
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(false),
                Err(e) => return Err(e),
            }
            drop(held);

            for record in chunk.chunks_exact(RECORD) {
                visit(&RowPointer::from_slice_unknown(record));
            }

            scanned_to += want as u64;

            #[cfg(test)]
            if let Some(free_space) = park_key {
                run_once_test_hooks::reached(free_space, run_once_test_hooks::IN_SCAN).await;
            }
            if stop() {
                return Ok(true);
            }
        }
    }

    if !caught_up {
        log::debug!(
            "Vacuum sweep stopped at {} bytes with the pointer file still growing; \
             the tail is left for the next run",
            scanned_to
        );
    }

    Ok(false)
}

/// Takes reclaimed versions out of the secondary indexes, keyed by what their
/// rows hold. A row that cannot be read is forgotten without its key, which
/// leaves at most a stale entry: a candidate the scan will find invisible.
async fn forget_reclaimed<S: StorageIO>(
    ticket: &gate::WriteTicket,
    indexes: &crate::core::index::TableIndexes,
    fetch: &crate::core::row::row::RowFetch,
    io_rows: &S,
    dead: &[(u64, crate::core::row::row_pointer::RowPointer)],
) {
    // As many at once as their keys may take a few MB each index.
    const AT_ONCE: usize = 1 << 16;
    let mut row = crate::core::row::row::Row::default();
    for dead in dead.chunks(AT_ONCE) {
        let mut gone = Vec::new();
        for (slot, pointer) in dead {
            if pointer.fetch_row_reuse_async(io_rows, fetch, &mut row).await.is_ok() {
                let get = |wo: u32| {
                    row.columns
                        .iter()
                        .find(|c| c.schema_id as u32 == wo)
                        .map(|c| c.data.into_slice())
                };
                indexes.note_gone(&mut gone, *slot, Some(&get));
            } else {
                indexes.note_gone(&mut gone, *slot, None);
            }
        }
        let slots: Vec<u64> = dead.iter().map(|(slot, _)| *slot).collect();
        indexes.forget_many(Proof::from(ticket), &slots, gone);
    }
}

/// Reads every pointer record and reports the live and dead extents.
/// Whether the sweep counts a version it keeps as held: stamped by a deleter
/// the horizon has not passed, in flight or committed while an older
/// transaction runs. A deleter that aborted deleted nothing, wherever it is:
/// the row is live and is not counted. Counted held above the horizon, every
/// row a rolled-back `UPDATE` or `DELETE` had stamped read as dead to a sweep
/// right after it, and a table not written again was never swept again, so
/// `pg_stat_user_tables` said 0 live and 4 dead for four live rows for good
/// (`partition_shell_sites` S8, the twin side).
fn is_held(horizon: &VersionHorizon, pointer: &RowPointer) -> bool {
    horizon.is_versioned()
        && pointer.xmax != NO_TX
        && pointer.xmax >= horizon.oldest_active()
        && !horizon.aborted(pointer.xmax)
}

/// Whether a version the sweep keeps is left out of its live count: deleted
/// by a transaction that committed (held for an older snapshot), or written
/// by one still running. The live count is committed rows: a running
/// transaction's insert is counted when it commits, and a row it deletes
/// stays live until then (`VacuumStats::pending`). An in-flight delete
/// counted held, and a rollback never gave the row back.
fn uncounted(horizon: &VersionHorizon, pointer: &RowPointer) -> bool {
    if !horizon.is_versioned() {
        return false;
    }
    let deleted = pointer.xmax != NO_TX && horizon.committed(pointer.xmax);
    let unborn = horizon.in_progress(pointer.xmin);
    deleted || unborn
}

/// The live rows, less the held ones, among the pointers past the first
/// `from` slots: those appended after the sweep last read the file's length,
/// classified as the sweep classifies. Up to the length as it is now; a
/// record still being written is past it, and so is its insert's count.
async fn count_tail_live<S: StorageIO>(io_pointers: &S, from: u64, horizon: &VersionHorizon) -> std::io::Result<u64> {
    const RECORD: usize = ROW_POINTER_RECORD_LEN;
    let len = io_pointers.get_len().await;
    let end = (len - len % RECORD as u64) / RECORD as u64;
    let mut live = 0u64;
    let mut at = from;
    let mut buffer = vec![0u8; RECORD * 256];
    while at < end {
        let n = ((end - at) as usize).min(256);
        let chunk = &mut buffer[..n * RECORD];
        let mut position = at * RECORD as u64;
        match io_pointers.read_data_into_buffer(&mut position, chunk).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        for record in chunk.chunks_exact(RECORD) {
            let pointer = RowPointer::from_slice_unknown(record);
            if !horizon.is_reclaimable(pointer.deleted, pointer.xmin, pointer.xmax) && !uncounted(horizon, &pointer) {
                live += 1;
            }
        }
        at += n as u64;
    }
    Ok(live)
}

async fn scan_pointers<S: StorageIO>(
    io_pointers: &S,
    free_space: &FreeSpace,
    rows_len: u64,
    max_tracked_live: usize,
    ctx: &ReclaimContext<'_>,
) -> std::io::Result<ScanResult> {
    let horizon = ctx.horizon;
    let previous_bound = ctx.cleared_below.load(Ordering::Acquire);
    let precise_seen = ctx.stats.and_then(|s| s.precise_seen.lock().clone());
    let mut result = ScanResult {
        slots: 0,
        live_rows: 0,
        dead_rows: 0,
        held_rows: 0,
        uncounted_rows: 0,
        held_min_xmax: NO_TX,
        live_bytes: 0,
        live: Vec::new(),
        unclaimed: Vec::new(),
        dead: Vec::new(),
        live_map_dropped: false,
        clear_runs: Vec::new(),
        frontier: 0,
        index_dead: Vec::new(),
        retired: false,
    };

    #[cfg(test)]
    let records_per_chunk = run_once_test_hooks::chunk_records(free_space);
    #[cfg(not(test))]
    let records_per_chunk = SCAN_RECORDS_PER_CHUNK;
    let retired = || ctx.retired();
    result.retired = sweep_pointers_until(io_pointers, records_per_chunk, &retired, Some(free_space), None, |pointer| {
        let slot = result.slots;
        result.slots += 1;

        // Nothing beyond the rows file can be reclaimed, and nothing beyond it
        // should be believed. Handing out an offset past the end would have the
        // write path extend the file — sparsely on disk, and by a `Vec::resize`
        // in memory — to satisfy a length field that a torn or corrupt record
        // made up.
        let extent = clamp_to_file(pointer.position, pointer.length as u64, rows_len);
        result.frontier = result.frontier.max(extent.map_or(0, |e| e.end()));

        // A loan shields an extent until a *record* owns it, and a tombstone is
        // a record. Retiring only on a live pointer leaked the space of any row
        // that was written into a reclaimed extent and then deleted before the
        // next sweep — the loan outlived the row and shielded those bytes from
        // every scan thereafter. Under delete-and-refill churn that is the whole
        // working set, once per cycle. Only a record appended since the loan
        // was taken, though: an older one at the same start is the version
        // whose extent was reclaimed (`Loan::floor`).
        free_space.retire_loan(pointer.position, slot as u64);

        if horizon.is_reclaimable(pointer.deleted, pointer.xmin, pointer.xmax) {
            result.dead_rows += 1;
            if horizon.is_precise()
                && pointer.xmax != NO_TX
                && pointer.xmax >= horizon.oldest_active()
                && !precise_seen.as_ref().is_some_and(|seen| horizon.precise_earlier(seen, pointer.xmin, pointer.xmax))
            {
                PRECISE_FREED.fetch_add(1, Ordering::Relaxed);
            }
            // Whatever retired it (a delete, an update's old version, an
            // aborted insert), an index that still holds it has to let go,
            // or it keeps the entry for good. Checked by the index's own
            // slot bit, so each one is forgotten once.
            if ctx.indexes.is_some_and(|(ix, _)| ix.holds(slot)) {
                result.index_dead.push((slot, pointer.clone()));
            }
            if let Some(extent) = extent {
                push_dead(&mut result.dead, extent);
            }

            // The filter keeps a dead version's fingerprints until nothing can
            // reach it — clearing them earlier makes a scan prune the slot
            // *before decoding the pointer*, so the row goes unreachable
            // underneath the visibility rule rather than invisible through it.
            // Establishing that nothing can reach it is exactly what this sweep
            // just did, so clearing them is now its job.
            //
            // Collected here and cleared only after the scan, once the outcomes
            // this decision read from memory are durable: see
            // `apply_filter_clears`. Clearing here let a checkpoint persist the
            // clear while the deleter's outcome could still be lost.
            //
            // Safe even if this run is later deferred: deferral is about handing
            // out bytes, and this says only that no snapshot sees the version.
            if ctx.should_clear(pointer.xmax, previous_bound) {
                push_run(&mut result.clear_runs, slot);
            }
        } else {
            if is_held(horizon, pointer) {
                result.held_rows += 1;
                if result.held_min_xmax == NO_TX || pointer.xmax < result.held_min_xmax {
                    result.held_min_xmax = pointer.xmax;
                }
            }
            if uncounted(horizon, pointer) {
                result.uncounted_rows += 1;
            }
            result.live_rows += 1;
            result.live_bytes += pointer.length as u64;
            if !result.live_map_dropped {
                if let Some(extent) = extent {
                    if without_creator(horizon, pointer) {
                        result.unclaimed.push(extent);
                    } else {
                        result.live.push(extent);
                    }
                }
                if result.live.len() + result.unclaimed.len() > max_tracked_live {
                    result.live = Vec::new();
                    result.unclaimed = Vec::new();
                    result.live_map_dropped = true;
                }
            }
        }
    })
    .await?;

    // Kept only from a sweep that met every pointer: one stopped part-way
    // never judged the rest, and they would go uncounted.
    if !result.retired
        && let Some(stats) = ctx.stats
    {
        *stats.precise_seen.lock() = horizon.precise.clone();
    }
    Ok(result)
}

/// Appends `slot` to a list of `(first, count)` runs, extending the last run
/// when it is adjacent. Slots arrive in increasing order, so a bulk delete is
/// one entry.
fn push_run(runs: &mut Vec<(u64, u64)>, slot: u64) {
    if let Some(last) = runs.last_mut() {
        if last.0 + last.1 == slot {
            last.1 += 1;
            return;
        }
    }
    runs.push((slot, 1));
}

/// Makes durable everything a sweep's reclaimability decisions read from
/// memory: the deleters' stamps, in the table directory's log, and their
/// outcomes, in the status log's (the root's, for a table on another storage
/// location).
///
/// Syncing the outcome log makes every outcome staged in it durable, not only
/// the deleters', including an asynchronous commit that also wrote rows on a
/// location this sweep never looked at. So every log that is not some
/// database's outcome log is synced first, and then only this database's
/// outcome log, by `flush_all`, the order `Database::sync_durable` and the
/// log writer use. No other database's outcome log is synced here: from the
/// process-wide list this cannot tell which directories belong to that
/// database, so it could not order that one after them.
///
/// That ordering covers outcomes staged before the barrier began. A commit
/// that appends rows to a directory after the loop has synced it, and stages
/// its outcome before `flush_all` runs, still reaches the disk outcome first;
/// the log writer and `Database::sync_durable` share that race, and closing
/// it is a commit-side change (an outcome naming the log positions it
/// depends on), not something a barrier can do.
///
/// A failure to sync the swept table's own log fails the barrier, and the
/// caller acts on nothing: that log holds the stamps the decisions rest on.
/// Another log's failure is logged and the barrier goes on. It cannot order
/// anything that is not already lost: a failed `fdatasync` poisons that log,
/// and the log writer syncs every outcome log on its next round whatever
/// failed before it, as `Database::sync_durable` does after reporting the
/// error. Stopping here would only stop reclamation on every table of every
/// database while one directory anywhere is broken. A directory removed
/// since its log was registered (`NotFound`) is skipped quietly.
///
/// One `fdatasync` per log that owes one, and nothing when none does.
/// Taken once per sweep that found anything reclaimable, before any of it is
/// acted on (see `run_once`), and by `Table::compact` before it decides what
/// is dead.
///
/// Run under `block_in_place` on a multi-threaded runtime, so a slow disk
/// (hundreds of ms per sync on ext4) hands this worker's other tasks to
/// another thread instead of stalling them. Not `spawn_blocking`: the syncs
/// stay on the calling thread, which is how the power-loss tests tell the
/// sweep's syncs from the background log writer's.
pub(crate) fn outcome_barrier<S: StorageIO>(io_pointers: &S, horizon: &VersionHorizon) -> std::io::Result<()> {
    let wal = io_pointers
        .get_location()
        .and_then(|location| crate::core::wal::wal_for(&location));
    let manager = horizon.manager.as_ref();
    if wal.is_none() && manager.is_none() {
        return Ok(());
    }
    let sync_one = |log: &crate::core::wal::Wal| -> std::io::Result<()> {
        #[cfg(test)]
        if barrier_test_hooks::fails(log) {
            return Err(std::io::Error::other("injected failure to sync a log in the vacuum barrier"));
        }
        log.sync_pending()
    };
    let sync = || {
        let Some(manager) = manager else {
            // No outcomes to order against: the stamps are the whole story.
            if let Some(wal) = wal.as_ref() {
                sync_one(&**wal)?;
            }
            return Ok(());
        };
        // Ours by identity, every database's by the directory it registered
        // with the log writer under; either way synced last or not at all.
        let own_outcomes = manager.status().wal();
        let outcome_dirs = crate::core::log_writer::outcome_dirs();
        for (dir, log) in crate::core::wal::registered() {
            if own_outcomes.as_ref().is_some_and(|w| Arc::ptr_eq(w, &log)) || outcome_dirs.contains(&dir) {
                continue;
            }
            if let Err(e) = sync_one(&*log) {
                if wal.as_ref().is_some_and(|w| Arc::ptr_eq(w, &log)) {
                    return Err(e);
                }
                if e.kind() == std::io::ErrorKind::NotFound {
                    log::debug!(
                        "Vacuum barrier: the log at {} is gone ({}); skipped",
                        log.path().display(),
                        e
                    );
                } else {
                    log::error!(
                        "Vacuum barrier: could not sync the log at {} ({}); \
                         the outcomes are made durable without it",
                        log.path().display(),
                        e
                    );
                }
            }
        }
        manager.flush_all()
    };
    match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(sync),
        _ => sync(),
    }
}

/// Fails chosen syncs inside [`outcome_barrier`], on the calling thread.
#[cfg(test)]
pub(crate) mod barrier_test_hooks {
    thread_local! {
        /// The directory whose log the barrier fails to sync.
        pub(crate) static FAIL_SYNC_IN: std::cell::RefCell<Option<std::path::PathBuf>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn fails(log: &crate::core::wal::Wal) -> bool {
        FAIL_SYNC_IN.with(|f| {
            f.borrow()
                .as_deref()
                .is_some_and(|dir| log.path().parent() == Some(dir))
        })
    }
}

/// Clears the fingerprints a sweep found reclaimable, and returns how many,
/// or `None` when none may be counted as cleared, so `cleared_below` must
/// stay where it was and the next sweep finds them again.
///
/// Called only once [`outcome_barrier`] has succeeded. The decision that a
/// version is reclaimable reads its deleter's outcome from memory, and a
/// commit's outcome can still be in the page cache then (an asynchronous
/// commit, or the window before its sync). A cleared slot reaches the
/// filter's checkpoint, and for a table whose directory has its own log that
/// checkpoint can be durable while the outcome is not. A power cut then
/// undoes the delete, the row is visible again, and the trusted sidecar
/// prunes it from every filtered query for good.
///
/// Nor when the slots were renumbered (`VACUUM FULL`) since the sweep began:
/// its slot numbers then name other rows. `epoch` is the filter's
/// renumbering epoch read before the sweep.
fn apply_filter_clears(
    ctx: &ReclaimContext<'_>,
    ticket: Option<&gate::WriteTicket>,
    epoch: Option<u64>,
    runs: &[(u64, u64)],
) -> Option<u64> {
    let n: u64 = runs.iter().map(|r| r.1).sum();
    match (ctx.filters, epoch, ticket) {
        (Some(filters), Some(epoch), Some(ticket)) if n > 0 => filters
            .on_delete_runs_at(Proof::from(ticket), epoch, runs)
            .then_some(n),
        // Nothing to clear: every candidate's fingerprints are already empty
        // (the sweep took no ticket for them), so each counts as cleared and
        // the bound may advance past them.
        _ => Some(0),
    }
}

/// Whether a sweep has anything to change in memory (RV2): a clear candidate
/// whose fingerprints are not all empty yet, or a reclaimed slot an index
/// still holds. A pass with neither takes no ticket and changes nothing.
fn sweep_has_changes(ctx: &ReclaimContext<'_>, scan: &ScanResult) -> bool {
    let clears = ctx
        .filters
        .is_some_and(|f| !scan.clear_runs.is_empty() && f.any_codes_in_runs(&scan.clear_runs));
    let forgets = ctx
        .indexes
        .is_some_and(|(ix, _)| scan.index_dead.iter().any(|(slot, _)| ix.holds(*slot)));
    clears || forgets
}

/// Appends a reclaimable extent to the sweep's dead list, coalescing as it
/// goes.
///
/// The list used to take 16 bytes per reclaimable slot per run, unbounded — a
/// table with ten million dead versions held a 160 MB vector for every sweep.
/// Pointers are visited in slot order and rows are appended in roughly that
/// order, so a bulk delete arrives as a run of adjacent extents and folds into
/// one entry here. Extents that arrive out of order are coalesced by a full
/// sort-and-merge whenever the list doubles past its last merged size, which
/// bounds it by the number of *distinct* holes rather than dead rows.
///
/// The result is the same set of bytes `merge_overlapping` would produce from
/// the unmerged list; `run_once` still merges it before use.
fn push_dead(dead: &mut Vec<Extent>, extent: Extent) {
    if let Some(last) = dead.last_mut() {
        if extent.start >= last.start && extent.start <= last.end() {
            let end = last.end().max(extent.end());
            last.len = end - last.start;
            return;
        }
    }
    dead.push(extent);
    const MERGE_FLOOR: usize = 1 << 16;
    if dead.len() >= MERGE_FLOOR && dead.len().is_power_of_two() {
        let merged = merge_overlapping(std::mem::take(dead));
        *dead = merged;
    }
}

/// Second pass for the capped path: the live extents that overlap `dead`.
///
/// A tombstone is not proof its extent is free. Once an extent has been
/// reclaimed and written into, the tombstone that released it is still on disk
/// pointing at bytes a live row now owns — so a tombstone-derived free set would
/// hand out an occupied extent, and the row that landed there would be
/// overwritten.
///
/// The gap-derived path never has this problem: an extent a live row occupies is
/// not a gap. Only the capped path, which starts from tombstones, needs this.
/// Conflicts are limited to extents this table has previously reclaimed, so the
/// result is small even where the live map was too large to hold.
///
/// `None` when live rows overlap each other: nothing may be handed out then
/// ([`FreeSpace::withhold_all`]). With it, whether every live row was looked
/// at for that ([`LiveRuns`]).
///
/// Runs without the compaction gate, `gate`, and takes it for each chunk. A
/// compaction between two makes the answer worthless, and `FreeSpace::layout`
/// keeps it from being published.
async fn live_extents_overlapping<S: StorageIO>(
    io_pointers: &S,
    gate: Option<&tokio::sync::RwLock<()>>,
    dead: &[Extent],
    rows_len: u64,
    horizon: &VersionHorizon,
) -> std::io::Result<(Option<Vec<Extent>>, bool)> {
    let mut conflicts = Vec::new();
    if dead.is_empty() {
        return Ok((Some(conflicts), true));
    }
    let mut live = LiveRuns::new(MAX_TRACKED_LIVE_EXTENTS);

    sweep_pointers_until(io_pointers, SCAN_RECORDS_PER_CHUNK, &|| false, None, gate, |pointer| {
        if horizon.is_reclaimable(pointer.deleted, pointer.xmin, pointer.xmax) {
            return;
        }
        let Some(extent) = clamp_to_file(pointer.position, pointer.length as u64, rows_len) else {
            return;
        };
        // One without a creator keeps its bytes, but is no sign of damage.
        if !without_creator(horizon, pointer) {
            live.add(extent);
        }
        // `dead` is sorted and disjoint, so at most two entries can overlap:
        // the last one starting at or before this extent, and the first one
        // starting after it.
        let idx = dead.partition_point(|d| d.start <= extent.start);
        let overlaps = (idx > 0 && dead[idx - 1].end() > extent.start)
            || (idx < dead.len() && dead[idx].start < extent.end());
        if overlaps {
            conflicts.push(extent);
        }
    })
    .await?;

    let whole = !live.given_up;
    Ok(((!live.overlap()).then_some(conflicts), whole))
}

/// Finds live rows that overlap without holding one entry a row: rows that
/// follow one another in the file, as a table's rows mostly do in slot order,
/// are one run. A table whose live rows make more than `limit` runs even
/// after merging is not checked to the end; what was found by then stands.
struct LiveRuns {
    runs: Vec<Extent>,
    limit: usize,
    overlap: bool,
    given_up: bool,
}

impl LiveRuns {
    fn new(limit: usize) -> Self {
        Self { runs: Vec::new(), limit: limit.max(2), overlap: false, given_up: false }
    }

    fn add(&mut self, extent: Extent) {
        if self.overlap || self.given_up {
            return;
        }
        if let Some(last) = self.runs.last_mut()
            && extent.start == last.end()
        {
            last.len += extent.len;
            return;
        }
        self.runs.push(extent);
        if self.runs.len() >= self.limit {
            self.merge();
            // Or every row from here on would sort the whole list again.
            self.given_up = self.runs.len() > self.limit / 2;
        }
    }

    fn merge(&mut self) {
        self.runs.sort_unstable_by_key(|e| e.start);
        self.overlap |= self.runs.windows(2).any(|w| w[1].start < w[0].end());
        self.runs = merge_overlapping(std::mem::take(&mut self.runs));
    }

    fn overlap(mut self) -> bool {
        self.merge();
        self.overlap
    }
}

/// The part of `[position, position + len)` that lies inside a file of
/// `file_len` bytes, or `None` if none of it does.
#[inline]
fn clamp_to_file(position: u64, len: u64, file_len: u64) -> Option<Extent> {
    if len == 0 || position >= file_len {
        return None;
    }
    let end = position.saturating_add(len).min(file_len);
    Some(Extent {
        start: position,
        len: end - position,
    })
}

/// Coalesces a list of extents into the smallest equivalent set.
///
/// Tombstoned extents never overlap in practice — each row owns its bytes — but
/// adjacent ones are common after a bulk delete, and merging them turns a run of
/// unusably small holes into one extent a row can actually be placed in.
fn merge_overlapping(mut extents: Vec<Extent>) -> Vec<Extent> {
    if extents.is_empty() {
        return extents;
    }
    extents.sort_unstable_by_key(|e| e.start);

    let mut out: Vec<Extent> = Vec::with_capacity(extents.len());
    for extent in extents {
        match out.last_mut() {
            Some(last) if extent.start <= last.end() => {
                let end = last.end().max(extent.end());
                last.len = end - last.start;
            }
            _ => out.push(extent),
        }
    }
    out
}

/// Byte ranges below `frontier` that no live row occupies.
///
/// Each row owns its bytes outright, so sorting by start and walking the gaps
/// is exact. In-place updates that shrank a row show up here too: their slack
/// is simply a gap no pointer claims.
///
/// `None` when live extents overlap. Then a pointer names bytes that are not
/// its row's, and a gap may be where that row's bytes really are: the last
/// copy of it, which no writer may be given ([`FreeSpace::withhold_all`]).
fn dead_extents(mut live: Vec<Extent>, frontier: u64) -> Option<Vec<Extent>> {
    live.sort_unstable_by_key(|e| e.start);

    let mut gaps = Vec::new();
    let mut cursor = 0u64;
    for extent in &live {
        if extent.start < cursor {
            return None;
        }
        if extent.start > cursor {
            // Adjacent holes have already merged: `cursor` only advances past a
            // live row, so each gap runs from one live row to the next.
            gaps.push(Extent {
                start: cursor,
                len: extent.start - cursor,
            });
        }
        cursor = extent.end();
    }
    if frontier > cursor {
        gaps.push(Extent {
            start: cursor,
            len: frontier - cursor,
        });
    }
    Some(gaps)
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Thresholds for the background service.
#[derive(Debug, Clone, Copy)]
pub struct VacuumConfig {
    /// How long the service sleeps between scans.
    pub interval: std::time::Duration,
    /// Skip publishing below this much dead space: a scan of a table with a few
    /// stale rows is not worth the free-list churn.
    pub min_dead_bytes: u64,
    /// …or below this fraction of the heap.
    pub min_dead_ratio: f64,
    /// How long to keep re-checking whether older queries have drained before
    /// giving up on a batch and leaving it for the next run.
    pub drain_timeout: std::time::Duration,
    /// Live rows above which the scan stops mapping the whole heap and derives
    /// dead space from tombstones instead. Exposed so the capped path can be
    /// exercised without building a table large enough to trip it naturally.
    pub max_tracked_live_extents: usize,
    /// When the background service sweeps at all: once the dead stamps written
    /// since its last sweep reach `min(base + ratio × slots, max)` — the shape
    /// of PostgreSQL's `autovacuum_vacuum_threshold`, `…_scale_factor` and
    /// (PG 18) `…_max_threshold`.
    ///
    /// The `min_dead_*` thresholds above gate only *publishing*, after a sweep
    /// has already read every pointer record. Before this, any `DELETE` or
    /// `UPDATE` at all made the next tick re-read the whole pointer file — a
    /// ten-million-row table taking one update a minute re-read 370 MB every
    /// 30 s to find one dead row.
    ///
    /// The ratio is lower than PostgreSQL's 0.2 because a sweep here reads 37
    /// bytes per slot rather than a heap page per tuple, and because publishing
    /// still waits for `min_dead_ratio`/`min_dead_bytes`: sweeping at 5 % costs
    /// little and catches the 8 MiB case on large tables.
    pub sweep_threshold_base: u64,
    pub sweep_threshold_ratio: f64,
    pub sweep_threshold_max: u64,
}

impl VacuumConfig {
    /// Dead stamps that make a table of `slots` pointer records due.
    pub fn sweep_threshold(&self, slots: u64) -> u64 {
        let scaled = self.sweep_threshold_base as f64 + self.sweep_threshold_ratio * slots as f64;
        (scaled as u64).min(self.sweep_threshold_max).max(1)
    }
}

impl Default for VacuumConfig {
    fn default() -> Self {
        Self {
            interval: std::time::Duration::from_secs(crate::vacuum_interval_secs().max(1)),
            min_dead_bytes: crate::vacuum_min_dead_bytes(),
            min_dead_ratio: crate::vacuum_min_dead_ratio(),
            drain_timeout: std::time::Duration::from_secs(crate::vacuum_drain_timeout_secs()),
            max_tracked_live_extents: MAX_TRACKED_LIVE_EXTENTS,
            sweep_threshold_base: 50,
            sweep_threshold_ratio: 0.05,
            sweep_threshold_max: 100_000,
        }
    }
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

/// Runs one scan and, if it is worth it, publishes the result.
///
/// `force` bypasses the `min_dead_*` thresholds, for an explicit request.
pub async fn run_once<S: StorageIO>(
    io_pointers: &S,
    io_rows: &S,
    free_space: &FreeSpace,
    readers: &ReaderRegistry,
    ctx: &ReclaimContext<'_>,
    config: &VacuumConfig,
    force: bool,
) -> std::io::Result<VacuumReport> {
    let horizon = ctx.horizon;
    // Held until the indexes have forgotten what the sweep found: see
    // `ReclaimContext::compaction_gate`. Released before the drain wait, so a
    // compaction does not queue behind a slow query and stall every new one;
    // what is published after that is fenced by `layout` instead.
    let mut gate = match ctx.compaction_gate {
        Some(gate) => Some(gate.read().await),
        None => None,
    };
    // Under the gate: a compaction that ran before this has finished.
    let layout = free_space.layout();
    // Before the length is read: a row appended from here on whose pointer
    // this sweep misses stays shielded until the sweep ends (`Appends`).
    let _sweep = free_space.begin_sweep();
    // Read before the pointer sweep. A row appended during the scan lands past
    // this, so clamping to it can only ever exclude bytes, never include ones a
    // pointer has since claimed. One appended before it whose pointer the scan
    // missed is not past it: `Appends` shields that one.
    let rows_len = io_rows.get_len().await;
    // Before the sweep reads a slot: clears are applied only if no
    // renumbering began or ended since.
    let clear_epoch = ctx.filters.map(|f| f.renumber_epoch());
    // And forgets only if the indexes were not renumbered either.
    let forget_epoch = ctx.indexes.map(|(ix, _)| ix.epoch());
    let scan = scan_pointers(
        io_pointers,
        free_space,
        rows_len,
        config.max_tracked_live_extents,
        ctx,
    )
    .await?;
    #[cfg(test)]
    run_once_test_hooks::reached(free_space, run_once_test_hooks::AFTER_SCAN).await;
    // Retired mid-scan (or since): the scan is partial, or its instance is
    // going, so nothing is cleared, forgotten or published, and the report
    // says deferred (the sweep has not seen everything).
    if scan.retired || ctx.retired() {
        return Ok(retired_report(&scan));
    }
    // The scan saw every pointer, so its count stands, deferred or not:
    // deferral is about handing out bytes.
    //
    // The counters are read first, and then whatever the pointer file holds
    // past the scan is counted too. An insert counts itself only once its
    // pointer is written, so every insert the counters hold is in the scan or
    // in that tail. Counting the scan alone against counters read after it
    // lost every row appended once the scan had read the file's length: a
    // table's first sweep runs as soon as it opens, so it raced the rows its
    // creator inserted next, and a table only ever inserted into is never
    // swept again, so it reported those rows dead for good.
    if let Some(stats) = ctx.stats {
        let counters = stats.counters();
        match count_tail_live(io_pointers, scan.slots, horizon).await {
            Ok(tail) => stats.record_live(scan.live_rows.saturating_sub(scan.uncounted_rows) + tail, counters),
            Err(e) => log::warn!("vacuum: counting the pointers appended during the sweep: {e}; live rows not measured"),
        }
    }

    // Everything below acts on the sweep's decisions as final: fingerprints
    // cleared (and then checkpointed), extents handed to writers. Those
    // decisions read outcomes from memory, so the outcomes are made durable
    // first. Otherwise a power cut can undo a delete whose slot the filter's
    // sidecar already prunes, or whose bytes a writer given the extent has
    // already overwritten. When that fails, nothing is cleared or published,
    // and the next sweep finds it all again.
    let durable = scan.dead_rows == 0
        || match outcome_barrier(io_pointers, horizon) {
            Ok(()) => true,
            Err(e) => {
                log::error!(
                    "Vacuum: the outcomes behind {} reclaimable versions could not be made \
                     durable ({}); nothing is cleared or reclaimed this run",
                    scan.dead_rows,
                    e
                );
                false
            }
        };
    // A transient ticket, only when there is a change to make (RV2): a
    // reopen restarts the bound at 0 and its first tick sweeps every
    // tombstone, whose fingerprints the open's backfill left empty, so a
    // ticket taken regardless would make every churned table `DIRTY` with no
    // write at all. Taken before the compaction gate (§2 lock order), so the
    // gate is let go and taken again; a compaction that ran in between moved
    // the epochs, and then nothing the scan found is applied.
    let mut ticket = None;
    let mut renumbered = false;
    if durable && sweep_has_changes(ctx, &scan) {
        let detached;
        let file_gate = match ctx.gate {
            Some(g) => g,
            None => {
                detached = crate::core::index_store::file_gate::FileGate::detached();
                &*detached
            }
        };
        let had_gate = gate.take().is_some();
        ticket = Some(gate::ticket(file_gate, None).await?);
        if had_gate {
            gate = match ctx.compaction_gate {
                Some(g) => Some(g.read().await),
                None => None,
            };
        }
        renumbered = ctx.filters.map(|f| f.renumber_epoch()) != clear_epoch
            || ctx.indexes.map(|(ix, _)| ix.epoch()) != forget_epoch;
    }
    let fingerprints_cleared = if durable && !renumbered {
        apply_filter_clears(ctx, ticket.as_ref(), clear_epoch, &scan.clear_runs)
    } else {
        None
    };
    // Only after the sweep has finished and its clears are applied, so a crash
    // part-way, a failed barrier or a renumbering leaves the bound where it was
    // and the next run re-clears rather than skipping.
    if fingerprints_cleared.is_some() {
        ctx.cleared_below
            .fetch_max(horizon.oldest_active(), Ordering::AcqRel);
    }

    // Before anything below can publish an extent: these versions' bytes are
    // still theirs, so their keys read back true. Once published, the space
    // could hold another row's bytes.
    if let (Some((indexes, fetch)), Some(ticket)) = (ctx.indexes, ticket.as_ref())
        && !renumbered
    {
        forget_reclaimed(ticket, indexes, fetch, io_rows, &scan.index_dead).await;
    }
    drop(gate);
    let live_bytes = scan.live_bytes;

    let candidates = if scan.live_map_dropped {
        // Too many live rows to map the heap, so dead space comes from
        // tombstones. That needs a second pass: a tombstone whose extent has
        // since been reclaimed and written into still points at bytes a live
        // row now owns, and handing those out would overwrite it.
        // Info, not warn: this is the normal operating mode for a large table,
        // and it fires every tick. What it costs is the in-place-update slack,
        // not correctness.
        info!(
            "Vacuum: {} live rows exceeds the tracking limit of {}; deriving dead space from \
             tombstones, so slack from in-place updates is left in place",
            scan.live_rows, config.max_tracked_live_extents
        );
        let dead = merge_overlapping(scan.dead);
        let (conflicts, whole) =
            live_extents_overlapping(io_pointers, ctx.compaction_gate, &dead, rows_len, horizon).await?;
        if !whole && conflicts.is_some() && !free_space.unchecked_told.swap(true, Ordering::AcqRel) {
            log::warn!(
                "Table {} ({}): its live rows are too many and too scattered for the sweep to check them all for \
                 overlaps; freed room is reused without that. tools/datacheck checks every row",
                io_rows.get_name(),
                io_rows.get_location().unwrap_or_default()
            );
        }
        conflicts.map(|conflicts| {
            if !conflicts.is_empty() {
                log::debug!(
                    "Vacuum: {} tombstoned extents have since been reused; withholding them",
                    conflicts.len()
                );
            }
            subtract_ranges(dead, &conflicts)
        })
    } else {
        dead_extents(scan.live, scan.frontier).map(|gaps| match scan.unclaimed.as_slice() {
            [] => gaps,
            unclaimed => subtract_ranges(gaps, unclaimed),
        })
    };
    // What an earlier run published goes too, and before the thresholds
    // below, which would keep it.
    let candidates = candidates.unwrap_or_else(|| {
        // The precise horizon freed versions an older transaction holds back
        // now that it is off, and their room was reused: not damage.
        let ours = horizon.is_precise() || precise_freed() == 0;
        // The second pass runs without the gate: rows a compaction moved
        // under it only looked as if they overlapped, and nothing this run
        // found is published after one anyway.
        if free_space.layout() == layout {
            let table = format!("{} ({})", io_rows.get_name(), io_rows.get_location().unwrap_or_default());
            free_space.withhold_all(&table, ours);
        }
        Vec::new()
    });
    // Bytes nothing accounts for look like a gap, and are kept.
    let candidates = match io_rows.unaccounted() {
        kept if kept.is_empty() => candidates,
        kept => {
            let kept: Vec<Extent> = kept.into_iter().map(|(start, len)| Extent { start, len }).collect();
            subtract_ranges(candidates, &kept)
        }
    };
    let dead_bytes: u64 = candidates.iter().map(|e| e.len).sum();

    let mut report = VacuumReport {
        slots: scan.slots,
        live_rows: scan.live_rows,
        dead_rows: scan.dead_rows,
        live_bytes,
        dead_bytes,
        reclaimed_bytes: 0,
        extents: candidates.len() as u64,
        deferred: false,
        fingerprints_cleared: fingerprints_cleared.unwrap_or(0),
        held_rows: scan.held_rows,
        held_min_xmax: scan.held_min_xmax,
    };

    // See `outcome_barrier` above: nothing this run found is handed out.
    // Reported as deferred, so the service sweeps again.
    if !durable {
        report.deferred = true;
        return Ok(report);
    }

    if !force {
        let ratio = report.dead_ratio();
        if dead_bytes < config.min_dead_bytes && ratio < config.min_dead_ratio {
            return Ok(report);
        }
    }

    #[cfg(test)]
    run_once_test_hooks::reached(free_space, run_once_test_hooks::BEFORE_PUBLISH).await;

    // Every append that began before now has recorded its range, so what
    // follows can leave out each one whose pointer the scan may have missed
    // (`Appends`). An append is a write and a length update, so this is short;
    // one that began after now lands past `rows_len`.
    let appended = free_space.append_barrier();
    let mut waits = 0u32;
    while !free_space.appends_landed_before(appended) {
        if ctx.retired() {
            report.deferred = true;
            return Ok(report);
        }
        // A yield is enough for an append between two instructions; one held
        // up by a slow device is waited on without spinning.
        waits += 1;
        if waits < 64 {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    // Stamped after the scan: a query holding a ticket at or beyond this one
    // started after every tombstone the scan relied on was durable, so it
    // cannot be holding a pointer into any of these extents.
    let barrier = readers.barrier();
    let deadline = std::time::Instant::now() + config.drain_timeout;
    let mut drained = true;
    while !readers.drained_past(barrier) {
        // Checked as often as the deadline: a DDL retiring this instance
        // waits for this sweep, so it stops publishing nothing.
        if ctx.retired() {
            report.deferred = true;
            return Ok(report);
        }
        if std::time::Instant::now() >= deadline {
            drained = false;
            break;
        }
        crate::shutdown::pause(std::time::Duration::from_millis(25)).await;
    }

    if !drained {
        // A table whose queries always overlap the scan would otherwise never
        // reclaim anything at all, however long its dead space had been dead.
        //
        // Extents carried over from an earlier run are already safe: they were
        // stamped with a barrier that has since been passed, which is a fact
        // about the past that a query starting now cannot undo. So publish
        // those and hold back only the ones this run just found.
        let ready = free_space.take_matured(readers);
        report.deferred = true;
        if ready.is_empty() {
            log::warn!(
                "Vacuum deferred after {:?}: a query older than epoch {} is still running, \
                 leaving {} bytes unreclaimed",
                config.drain_timeout,
                barrier,
                dead_bytes
            );
            free_space.quarantine_at(candidates, barrier, layout);
            return Ok(report);
        }

        log::info!(
            "Vacuum publishing {} extents held over from an earlier run; a query older than \
             epoch {} is still running, so this run's findings wait",
            ready.len(),
            barrier
        );
        free_space.publish_at(ready, layout);
        free_space.quarantine_at(candidates, barrier, layout);
        report.reclaimed_bytes = free_space.free_bytes();
        report.extents = free_space.len() as u64;
        return Ok(report);
    }

    // A batch an earlier run had to hold back is superseded, not added:
    // nothing could write into it (`FreeSpace::quarantine_at`), so whatever of
    // it is still free this sweep found again, and its barrier is older than
    // this run's. Added to this run's findings, it overlapped them, and two
    // list entries over the same bytes are two rows written over each other.
    let _superseded = free_space.take_matured(readers);
    free_space.publish_at(candidates, layout);
    report.reclaimed_bytes = free_space.free_bytes();
    report.extents = free_space.len() as u64;
    Ok(report)
}

/// The report of a sweep stopped by its instance's retirement: what it
/// counted, deferred, nothing reclaimed.
fn retired_report(scan: &ScanResult) -> VacuumReport {
    VacuumReport {
        slots: scan.slots,
        live_rows: scan.live_rows,
        dead_rows: scan.dead_rows,
        live_bytes: scan.live_bytes,
        dead_bytes: 0,
        reclaimed_bytes: 0,
        extents: 0,
        deferred: true,
        fingerprints_cleared: 0,
        held_rows: scan.held_rows,
        held_min_xmax: scan.held_min_xmax,
    }
}

/// Parks one `run_once` of a chosen table (named by its `FreeSpace`) at a
/// chosen point, for tests that need something to happen there.
#[cfg(test)]
pub(crate) mod run_once_test_hooks {
    use std::sync::Arc;

    /// Once the pointer sweep has finished, before anything acts on it.
    pub(crate) const AFTER_SCAN: u8 = 1;
    /// Before the drain wait and the publish.
    pub(crate) const BEFORE_PUBLISH: u8 = 2;
    /// After each chunk of the pointer sweep (parks once, after the first).
    pub(crate) const IN_SCAN: u8 = 3;

    // One entry per table, keyed by its free-space map's address. Each was a
    // single slot: tests running at once overwrote each other's, so a sweep
    // waited at no park, or read whole-size chunks, and the test that armed
    // it timed out ("the sweep never reached its first chunk", "never
    // reached its park point"). A table's tests hold it for as long as its
    // entries matter, so its address is not reused meanwhile.
    static CHUNK: parking_lot::Mutex<Vec<(usize, usize)>> = parking_lot::Mutex::new(Vec::new());

    /// Sweeps of `free_space`'s table read `records` pointer records a chunk,
    /// so a test can stop one between chunks without writing thousands of
    /// rows.
    pub(crate) fn set_chunk_records(free_space: &super::FreeSpace, records: usize) {
        let at = free_space as *const _ as usize;
        let mut chunks = CHUNK.lock();
        chunks.retain(|(a, _)| *a != at);
        chunks.push((at, records));
    }

    pub(super) fn chunk_records(free_space: &super::FreeSpace) -> usize {
        let at = free_space as *const _ as usize;
        CHUNK
            .lock()
            .iter()
            .find(|(a, _)| *a == at)
            .map_or(super::SCAN_RECORDS_PER_CHUNK, |(_, records)| *records)
    }

    #[derive(Default)]
    pub(crate) struct Park {
        /// Notified once a run is parked.
        pub parked: tokio::sync::Notify,
        /// Notify to let it continue.
        pub release: tokio::sync::Notify,
    }

    static PARK: parking_lot::Mutex<Vec<(usize, u8, Arc<Park>)>> = parking_lot::Mutex::new(Vec::new());

    /// Parks the next run of `free_space`'s table at `point`, once. Arming a
    /// table again replaces its own park, not another table's.
    pub(crate) fn arm(free_space: &super::FreeSpace, point: u8) -> Arc<Park> {
        let at = free_space as *const _ as usize;
        let park = Arc::new(Park::default());
        let mut parks = PARK.lock();
        parks.retain(|(a, _, _)| *a != at);
        parks.push((at, point, park.clone()));
        park
    }

    pub(super) async fn reached(free_space: &super::FreeSpace, point: u8) {
        let park = {
            let at = free_space as *const _ as usize;
            let mut parks = PARK.lock();
            parks
                .iter()
                .position(|(a, p, _)| *a == at && *p == point)
                .map(|i| parks.swap_remove(i).2)
        };
        if let Some(park) = park {
            park.parked.notify_one();
            park.release.notified().await;
        }
    }

    /// Another table's arm leaves this table's park, and its chunk size,
    /// where they were: tests running at once each park their own sweep.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_table_keeps_its_own_park_and_chunk_size() {
        // In an `Arc` before anything is armed: the hooks key a table by its
        // map's address, and moving it would change that.
        let a = Arc::new(super::FreeSpace::new(true));
        let b = super::FreeSpace::new(true);
        set_chunk_records(&a, 8);
        set_chunk_records(&b, 16);
        let park_a = arm(&a, IN_SCAN);
        let park_b = arm(&b, AFTER_SCAN);
        assert_eq!(chunk_records(&a), 8);
        assert_eq!(chunk_records(&b), 16);

        let run = a.clone();
        let parked = tokio::spawn(async move { reached(&run, IN_SCAN).await });
        tokio::time::timeout(std::time::Duration::from_secs(10), park_a.parked.notified())
            .await
            .expect("table a's run parks at its own point");
        park_a.release.notify_one();
        parked.await.unwrap();
        // Taken once: a's next run passes straight through, and b's park is
        // still armed for b.
        tokio::time::timeout(std::time::Duration::from_secs(10), reached(&a, IN_SCAN))
            .await
            .expect("a second run of a does not park");
        let b_at = &b as *const _ as usize;
        assert!(PARK.lock().iter().any(|(at, p, _)| *at == b_at && *p == AFTER_SCAN));
        // Nothing of these two left behind: a table later allocated at one of
        // their addresses would park with no one to release it.
        let a_at = &*a as *const _ as usize;
        PARK.lock().retain(|(at, _, _)| *at != a_at && *at != b_at);
        CHUNK.lock().retain(|(at, _)| *at != a_at && *at != b_at);
        drop(park_b);
    }
}

/// Everything the per-table reclamation service needs to run.
///
/// A struct rather than nine positional parameters: most of them are `Arc`s of
/// similar shape, and at a call site they would be indistinguishable.
pub struct VacuumService<S: StorageIO> {
    pub table_name: String,
    pub io_pointers: rclite::Arc<S>,
    pub io_rows: rclite::Arc<S>,
    pub free_space: Arc<FreeSpace>,
    pub readers: Arc<ReaderRegistry>,
    pub stats: Arc<VacuumStats>,
    /// Cleared when the table is dropped; the loop stops on the next slice.
    pub alive: Arc<CacheGuard<AtomicBool>>,
    /// Held for each piece of work a tick does (a forget sweep, a
    /// reclamation sweep), after its permit: `Table::retire` clears `alive`
    /// and then takes it, so it returns only once no sweep is writing
    /// through this instance's providers (§7 step 2(b), RV14).
    pub tick: Arc<tokio::sync::Mutex<()>>,
    /// Bumped by every committed `DELETE` and `UPDATE`. Nothing else can create
    /// dead space, so an unchanged value means there is nothing new to find.
    pub mutations: Arc<CacheGuard<AtomicU64>>,
    /// Versions stamped dead by the write path — one per row a `DELETE`
    /// removed or an `UPDATE` replaced. Monotonic; the service compares it with
    /// its value at the last sweep against [`VacuumConfig::sweep_threshold`].
    pub dead_stamps: Arc<AtomicU64>,
    /// Picked up whenever it is set: the service starts before versioning can
    /// be wired, so it cannot take a horizon once and keep it.
    pub versions: Arc<arc_swap::ArcSwapOption<TransactionManager>>,
    /// Cleared for versions that have just become unreachable. Shared with the
    /// table so an explicit `VACUUM` and the service agree on what is already
    /// cleared.
    pub filters: Option<Arc<TableFilters>>,
    /// The table's secondary indexes and their key-column fetch.
    pub indexes: Option<(Arc<crate::core::index::TableIndexes>, crate::core::row::row::RowFetch)>,
    pub cleared_below: Arc<CacheGuard<AtomicU64>>,
    pub config: VacuumConfig,
    /// The table's write lock, compaction gate and cache generation, for the
    /// forget sweep. See [`neutralize_aborted`].
    pub write_lock: Arc<tokio::sync::RwLock<()>>,
    pub compaction_gate: Arc<tokio::sync::RwLock<()>>,
    pub cache_generation: Arc<CacheGuard<AtomicU64>>,
    /// Set when versioning is enabled.
    pub forget: Arc<std::sync::OnceLock<crate::core::mvcc::transaction::ForgetHandle>>,
    /// The file set's write gate (`ReclaimContext::gate`), weakly: the
    /// service outlives its table by up to one interval, and a strong
    /// reference would keep the word, and so the registry's entry, alive
    /// past the table, so a later first open of the file set (a database
    /// reopened in the process) would inherit a word it should derive from
    /// `.ixm`. A tick whose gate is gone has no table to sweep.
    pub gate: std::sync::Weak<crate::core::index_store::file_gate::FileGate>,
}

impl<S: StorageIO> VacuumService<S> {
    /// Starts the service on its own task.
    ///
    /// Returns immediately; the loop stops on its own once `alive` goes false,
    /// which `Table::drop` does, so the task cannot outlive the storage it
    /// scans.
    pub fn spawn(self) {
        tokio::spawn(async move {
            let mut state = TickState::new();
            let mut consecutive_panics = 0u32;

            loop {
                if !sleep_until_due(
                    panic_backoff(self.config.interval, consecutive_panics),
                    &self.alive,
                )
                .await
                {
                    break;
                }

                // Supervised, because this task is the table's only reclaimer.
                // A panic used to end it silently: the table went on working,
                // and its dead space simply stopped being given back, with
                // nothing anywhere saying so. Catching it per tick keeps the
                // service alive. What a tick leaves behind is the free list,
                // whose locks do not poison, and the permits and guards it
                // held, which unwinding drops; and a tick that died before
                // publishing has not advanced `state`, so the next one rescans
                // what it missed.
                let tick = std::panic::AssertUnwindSafe(self.tick(&mut state));
                match futures::FutureExt::catch_unwind(tick).await {
                    Ok(ControlFlow::Continue(())) => consecutive_panics = 0,
                    Ok(ControlFlow::Break(())) => break,
                    Err(payload) => {
                        consecutive_panics = consecutive_panics.saturating_add(1);
                        let total = self.stats.panics.fetch_add(1, Ordering::Relaxed) + 1;
                        log::error!(
                            "Vacuum service for {} panicked ({} so far): {}; retrying after {:?}",
                            self.table_name,
                            total,
                            panic_message(&*payload),
                            panic_backoff(self.config.interval, consecutive_panics)
                        );
                    }
                }
            }

            log::debug!("Vacuum service for {} stopped", self.table_name);
        });
    }

    /// Whether a tick now would find nothing to do and nothing is waiting on
    /// time alone: the last completed sweep saw the current mutation count,
    /// held no stamp the horizon still protected, and no loan is out. What
    /// the shared scheduler (`partition::maintenance`, §7.3) asks before it
    /// stops servicing a partition until its next write; a first tick is
    /// never settled, since it always scans.
    ///
    /// Also settled when the last tick found the current mutation count
    /// below the sweep threshold (the tick's due rule): only more dead
    /// stamps make it due, and those come with a write, which pushes the
    /// partition again. Otherwise a partition with a few updates below the
    /// threshold would be serviced every round for good.
    pub(crate) fn settled(&self, state: &TickState) -> bool {
        if !self.free_space.is_enabled() {
            // Reclamation off: every tick returns at once.
            return true;
        }
        let mutations = self.mutations.load(Ordering::Acquire);
        state.scanned_at_mutation != u64::MAX
            && (state.scanned_at_mutation == mutations || state.quiet_at_mutation == mutations)
            && state.held_rows == 0
            && self.free_space.loans_outstanding() == 0
    }

    /// The service's liveness flag: false once its table is retired or gone.
    pub(crate) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    /// One pass of the service: a forget sweep if one is due, then a
    /// reclamation sweep if one is due. `Break` when the table has gone.
    /// Driven by [`Self::spawn`]'s loop for a table with its own
    /// maintenance, or by the shared scheduler for a partition opened
    /// `MaintenanceMode::External` (§7.3), whose `forget` is never set: its
    /// forget sweeps are its slot's (§7.2), run by the scheduler too.
    pub(crate) async fn tick(&self, state: &mut TickState) -> ControlFlow<()> {
        #[cfg(test)]
        if self
            .stats
            .inject_panics
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
        {
            panic!("injected vacuum panic");
        }

        if !self.free_space.is_enabled() {
            return ControlFlow::Continue(());
        }

        // Forgetting: every FORGET_STEP ids, prove this table free of
        // the non-committed ids below the settle bound. A table that
        // never does pins the database's forgotten horizon.
        if let (Some(manager), Some(handle)) = (self.versions.load_full(), self.forget.get()) {
            if manager.status().settles()
                && manager.settle_bound().saturating_sub(handle.horizon()) >= FORGET_STEP
            {
                if let Some(_permit) = sweep_scheduler().acquire(1.0, &self.alive).await {
                    let _tick = self.tick.lock().await;
                    if !self.alive.load(Ordering::Acquire) {
                        return ControlFlow::Break(());
                    }
                    let Some(file_gate) = self.gate.upgrade() else {
                        return ControlFlow::Break(());
                    };
                    let parts = NeutralizeParts {
                        io_pointers: &*self.io_pointers,
                        write_lock: &self.write_lock,
                        compaction_gate: &self.compaction_gate,
                        readers: &self.readers,
                        free_space: &self.free_space,
                        cache_generation: &self.cache_generation,
                        dead_stamps: &self.dead_stamps,
                        drain_timeout: self.config.drain_timeout,
                        alive: Some(&self.alive),
                        gate: Some(&file_gate),
                    };
                    match neutralize_aborted(&parts, &manager, handle).await {
                        Ok(report) if report.tombstoned + report.cleared > 0 => info!(
                            "Forget sweep on {}: {} tombstoned, {} cleared, horizon {:?}",
                            self.table_name,
                            report.tombstoned,
                            report.cleared,
                            report.advanced_to
                        ),
                        Ok(_) => {}
                        Err(e) => log::error!(
                            "Forget sweep failed for {}: {}",
                            self.table_name,
                            e
                        ),
                    }
                }
            }
        }

        // A table that is only read, or only appended to, gains no dead
        // space. Re-reading its whole pointer file every tick would be
        // pure cost — and on a large table, not a small one. Outstanding
        // loans still force a scan: they are what retires them.
        let mutations_now = self.mutations.load(Ordering::Acquire);
        let stamps_now = self.dead_stamps.load(Ordering::Acquire);
        let first = state.scanned_at_mutation == u64::MAX;
        let loans = self.free_space.loans_outstanding() > 0;
        // How far over its threshold this table is, for the shared
        // ordering below. A first sweep or outstanding loans are due
        // regardless and rank as exactly due.
        let mut priority = 1.0f64;
        if !first && !loans {
            // Stamps the last sweep had to leave because the horizon
            // still protected them become findable once it passes the
            // oldest of them — with or without any new write.
            let released = state.held_rows > 0
                && self.versions.load_full().is_some_and(|m| {
                    VersionHorizon::sample(&m).oldest_active() > state.held_min_xmax
                });
            if mutations_now == state.scanned_at_mutation && !released {
                return ControlFlow::Continue(());
            }
            // Is there enough dead space to be worth a full read of the
            // pointer file? Dead stamps since the last sweep, plus the
            // released ones.
            let slots = self.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
            let threshold = self.config.sweep_threshold(slots);
            let fresh = stamps_now.saturating_sub(state.stamps_at_sweep);
            let due = fresh >= threshold || (released && fresh + state.held_rows >= threshold);
            if !due {
                // Below the threshold: nothing to do until more stamps
                // arrive, which only a write brings (`settled`).
                state.quiet_at_mutation = mutations_now;
                return ControlFlow::Continue(());
            }
            let counted = if released { fresh + state.held_rows } else { fresh };
            priority = counted as f64 / threshold as f64;
        }

        // One sweep at a time per few tables, furthest over threshold
        // first. The permit is held for the sweep and released on drop.
        let Some(_permit) = sweep_scheduler().acquire(priority, &self.alive).await else {
            return ControlFlow::Break(());
        };
        // Joined by `Table::retire` (see `tick`).
        let _tick = self.tick.lock().await;
        if !self.alive.load(Ordering::Acquire) {
            return ControlFlow::Break(());
        }

        let Some(file_gate) = self.gate.upgrade() else {
            return ControlFlow::Break(());
        };
        let horizon = match self.versions.load_full() {
            Some(manager) => VersionHorizon::sample(&manager),
            None => VersionHorizon::unversioned(),
        };
        let ctx = ReclaimContext {
            horizon: &horizon,
            filters: self.filters.as_deref(),
            cleared_below: &self.cleared_below,
            indexes: self.indexes.as_ref().map(|(ix, fetch)| (&**ix, fetch)),
            compaction_gate: Some(&self.compaction_gate),
            alive: Some(&self.alive),
            gate: Some(&file_gate),
            stats: Some(&self.stats),
        };

        match run_once(
            &*self.io_pointers,
            &*self.io_rows,
            &self.free_space,
            &self.readers,
            &ctx,
            &self.config,
            false,
        )
        .await
        {
            Ok(report) => {
                self.stats.record(&report);
                // Losing this to a crash costs pruning quality, never
                // correctness: the mask stays a superset, so a
                // checkpoint predating the clearing is merely less
                // selective.
                if let Some(filters) = self
                    .filters
                    .as_ref()
                    .filter(|_| report.fingerprints_cleared > 0)
                {
                    filters.request_checkpoint();
                }
                // Only a run that got as far as publishing has actually
                // seen everything; a deferred one must try again.
                if !report.deferred {
                    state.scanned_at_mutation = mutations_now;
                    state.stamps_at_sweep = stamps_now;
                    state.held_rows = report.held_rows;
                    state.held_min_xmax = report.held_min_xmax;
                }
                if report.reclaimed_bytes > 0 {
                    info!(
                        "Vacuum on {}: {} dead rows, {} bytes reclaimable across {} extents ({:.1}% of heap)",
                        self.table_name,
                        report.dead_rows,
                        report.reclaimed_bytes,
                        report.extents,
                        report.dead_ratio() * 100.0
                    );
                }
            }
            Err(e) => {
                log::error!("Vacuum scan failed for {}: {}", self.table_name, e);
            }
        }
        ControlFlow::Continue(())
    }
}

/// What the service carries from one tick to the next.
pub(crate) struct TickState {
    /// The mutation count as of the last completed sweep.
    scanned_at_mutation: u64,
    /// The dead-stamp count as of the last completed sweep, and what that
    /// sweep found stamped but still protected by the horizon.
    stamps_at_sweep: u64,
    held_rows: u64,
    held_min_xmax: TxId,
    /// The mutation count a tick last found below the sweep threshold.
    quiet_at_mutation: u64,
}

impl TickState {
    pub(crate) fn new() -> Self {
        TickState {
            quiet_at_mutation: u64::MAX,
            // No value of the counter can equal this, so the first tick
            // always scans — a table opened with tombstones already on disk
            // has dead space that no mutation of ours will ever announce.
            scanned_at_mutation: u64::MAX,
            stamps_at_sweep: 0,
            held_rows: 0,
            held_min_xmax: NO_TX,
        }
    }
}

/// How long the service waits before its next tick.
///
/// The ordinary interval, doubled for each panic in a row and capped at ten
/// minutes: a tick that panics deterministically would otherwise fill the log
/// at the scan interval, and one that panicked once should not slow the
/// service down afterwards.
pub(crate) fn panic_backoff(interval: std::time::Duration, consecutive_panics: u32) -> std::time::Duration {
    const CAP: std::time::Duration = std::time::Duration::from_secs(600);
    if consecutive_panics == 0 {
        return interval;
    }
    interval
        .saturating_mul(1u32 << consecutive_panics.min(16))
        .min(CAP.max(interval))
}

/// The text a panic was raised with, when it was raised with text.
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "non-string panic payload"
    }
}

// ---------------------------------------------------------------------------
// Forgetting aborted ids
// ---------------------------------------------------------------------------

/// Ids a table's forget horizon has to fall behind before its service sweeps
/// for it again. A sweep reads the whole pointer file, like a reclamation
/// sweep, so it is paced by transactions rather than by the clock.
pub const FORGET_STEP: u64 = 1 << 20;

/// What one forget sweep did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NeutralizeReport {
    /// Pointer records read.
    pub scanned: u64,
    /// Versions whose creator did not commit, tombstoned.
    pub tombstoned: u64,
    /// Live versions whose deleter did not commit, the stamp cleared.
    pub cleared: u64,
    /// The horizon the table advanced to, if it did.
    pub advanced_to: Option<TxId>,
    /// Records of the last pass whose `xmin` or `xmax` is a transaction id at
    /// or above the sweep's bound: written by a transaction that may still
    /// abort. A partition's sweep is clean (§7.2) only when this is 0.
    pub newer: u64,
}

/// The pieces of a table a forget sweep needs.
pub struct NeutralizeParts<'a, S: StorageIO> {
    pub io_pointers: &'a S,
    /// The table's write lock: every rewrite of an existing pointer record —
    /// `DELETE`, `UPDATE`, a uniqueness check's read — holds it, so a stamp
    /// cleared here can never race one being written.
    pub write_lock: &'a tokio::sync::RwLock<()>,
    /// Held shared for the sweep: compaction moves records.
    pub compaction_gate: &'a tokio::sync::RwLock<()>,
    pub readers: &'a ReaderRegistry,
    pub free_space: &'a FreeSpace,
    /// Bumped after a rewrite, so no cached answer built from the old records
    /// is served.
    pub cache_generation: &'a AtomicU64,
    /// Tombstoned versions are dead space; counted so a reclamation sweep
    /// follows. Aborted inserts were never counted anywhere else.
    pub dead_stamps: &'a AtomicU64,
    pub drain_timeout: std::time::Duration,
    /// The service's liveness flag, checked between batches and while
    /// readers drain: a retired table's sweep stops at the next batch
    /// boundary without advancing (RV14), so retirement waits for one batch,
    /// not one sweep. `None` for an explicit sweep, which runs to its end.
    pub alive: Option<&'a AtomicBool>,
    /// The file set's write gate: one transient ticket per pass that has
    /// something to rewrite, taken before the compaction gate (P24).
    pub gate: Option<&'a crate::core::index_store::file_gate::FileGate>,
}

/// Whether `pointer` carries the id of a transaction below `bound` that did
/// not commit, and so must be rewritten before that id can be forgotten.
fn carries_unfinished(pointer: &RowPointer, bound: TxId, manager: &TransactionManager) -> (bool, bool) {
    if pointer.deleted {
        return (false, false);
    }
    let unfinished = |id: TxId| {
        id != NO_TX && id != FROZEN_TX && id < bound && manager.outcome(id) != TxOutcome::Committed
    };
    (unfinished(pointer.xmin), unfinished(pointer.xmax))
}

/// Proves a table free of every non-committed id below the settle bound, so
/// the status log may forget them — the vacuum half of [`TransactionManager`]'s
/// forget registry.
///
/// 1. `bound` is read first: `TransactionManager::settle_bound`, at or below
///    every running transaction. Every id under it is final, and every record
///    written from now on carries an id at or above it — including records
///    appended past the length this sweep reads.
/// 2. A read pass finds the records carrying a non-committed id under it: a
///    version whose creator aborted (or crashed) is tombstoned, and a live
///    version whose deleter did not commit has `xmax` cleared. Both are what
///    the visibility rule already concluded from the outcome; the rewrite
///    makes it so without the outcome.
/// 3. Each batch is rewritten under the table's write lock, re-reading the
///    record there, in one storage transaction committed durably.
/// 4. Readers that might hold a pointer read before the rewrite drain.
/// 5. Only then does the table's horizon move, and the registry may forget.
///
/// Returns without advancing whenever that chain cannot be completed: the
/// horizon pins, which is safe.
pub async fn neutralize_aborted<S: StorageIO>(
    parts: &NeutralizeParts<'_, S>,
    manager: &Arc<TransactionManager>,
    handle: &crate::core::mvcc::transaction::ForgetHandle,
) -> std::io::Result<NeutralizeReport> {
    let report = neutralize_aborted_from(parts, manager, handle.horizon()).await?;
    // 5.
    if let Some(bound) = report.advanced_to {
        // A column-only table's row groups carry ids too.
        #[cfg(feature = "columnar")]
        if !crate::core::columnar::store::sweep_before_forget(parts.io_pointers, bound, manager).await?
            || parts.alive.is_some_and(|alive| !alive.load(Ordering::Acquire))
        {
            // Someone reads its groups, for as long as a client takes its
            // rows: the next sweep asks again. Or the table went meanwhile,
            // and its groups may not have been found to be looked at.
            return Ok(NeutralizeReport { advanced_to: None, ..report });
        }
        handle.advance(bound);
        manager.try_forget();
    }
    Ok(report)
}

/// Whether `pointer` carries a transaction id at or above `bound` (neither
/// `NO_TX` nor `FROZEN_TX`): a stamp the sweep to `bound` leaves to a later
/// one.
fn carries_newer(pointer: &RowPointer, bound: TxId) -> bool {
    if pointer.deleted {
        return false;
    }
    let newer = |id: TxId| id != NO_TX && id != FROZEN_TX && id >= bound;
    newer(pointer.xmin) || newer(pointer.xmax)
}

/// Steps 1 to 4 of [`neutralize_aborted`] for a table whose horizon is
/// `from`: proves its records free of every non-committed id below the
/// settle bound, and reports the bound in `advanced_to` when the proof is
/// complete, moving nothing. The caller advances whatever horizon it keeps:
/// a plain table its [`ForgetHandle`](crate::core::mvcc::transaction::ForgetHandle),
/// a partition its slot's pin, after the map log's `SWEPT` (§7.2).
pub async fn neutralize_aborted_from<S: StorageIO>(
    parts: &NeutralizeParts<'_, S>,
    manager: &Arc<TransactionManager>,
    from: TxId,
) -> std::io::Result<NeutralizeReport> {
    let mut report = NeutralizeReport::default();
    if !manager.status().settles() || !parts.free_space.is_enabled() {
        return Ok(report);
    }
    let toggles = parts.free_space.toggles();
    let bound = manager.settle_bound();
    if bound <= from {
        return Ok(report);
    }
    let mut _gate = parts.compaction_gate.read().await;

    // 2. Find them.
    let scan = || async {
        let mut candidates: Vec<u64> = Vec::new();
        let mut slot = 0u64;
        let mut newer = 0u64;
        sweep_pointers(parts.io_pointers, |pointer| {
            let (bad_xmin, bad_xmax) = carries_unfinished(pointer, bound, manager);
            if bad_xmin || bad_xmax {
                candidates.push(slot * ROW_POINTER_RECORD_LEN as u64);
            }
            newer += carries_newer(pointer, bound) as u64;
            slot += 1;
        })
        .await
        .map(|()| (candidates, slot, newer))
    };
    let (mut candidates, mut slots, mut newer) = scan().await?;
    // One ticket for the pass, only when it has something to rewrite, and
    // before the compaction gate (P24): a ticket per batch would be taken
    // under it. So the gate is let go, the ticket taken, the gate taken
    // again and the scan repeated under it (a compaction may have moved
    // records in between).
    let _ticket = match parts.gate {
        Some(file_gate) if !candidates.is_empty() => {
            drop(_gate);
            let ticket = gate::ticket(file_gate, None).await?;
            _gate = parts.compaction_gate.read().await;
            (candidates, slots, newer) = scan().await?;
            Some(ticket)
        }
        _ => None,
    };
    report.scanned = slots;
    report.newer = newer;

    // 3. Rewrite them.
    let mut record = vec![0u8; ROW_POINTER_RECORD_LEN];
    let retired = || parts.alive.is_some_and(|alive| !alive.load(Ordering::Acquire));
    for batch in candidates.chunks(1024) {
        // Stopping between batches leaves every batch whole and the horizon
        // where it was, which is safe: it only pins.
        if retired() {
            return Ok(report);
        }
        let _write = parts.write_lock.write().await;
        let txn = parts.io_pointers.begin_txn();
        let mut token = txn;
        let mut wrote = false;
        for &position in batch {
            let mut at = position;
            parts.io_pointers.read_data_into_buffer(&mut at, &mut record).await?;
            let mut pointer = RowPointer::from_slice_unknown(&record);
            let (bad_xmin, bad_xmax) = carries_unfinished(&pointer, bound, manager);
            if bad_xmin {
                pointer.deleted = true;
                pointer.xmax = NO_TX;
                report.tombstoned += 1;
            } else if bad_xmax {
                pointer.xmax = NO_TX;
                report.cleared += 1;
            } else {
                continue;
            }
            match pointer.save_at_in_txn(parts.io_pointers, position, txn).await {
                Ok(t) => {
                    token = t;
                    wrote = true;
                }
                Err(e) => {
                    parts.io_pointers.abort_txn(txn).await;
                    return Err(std::io::Error::other(e.to_string()));
                }
            }
        }
        if wrote {
            parts.io_pointers.commit_durable(token).await?;
            parts.cache_generation.fetch_add(1, Ordering::AcqRel);
        } else {
            parts.io_pointers.abort_txn(txn).await;
        }
    }
    parts
        .dead_stamps
        .fetch_add(report.tombstoned, Ordering::Relaxed);

    // 4. Readers that could hold a pointer from before the rewrite.
    let barrier = parts.readers.barrier();
    let deadline = std::time::Instant::now() + parts.drain_timeout;
    while !parts.readers.drained_past(barrier) {
        if std::time::Instant::now() >= deadline || retired() {
            return Ok(report);
        }
        crate::shutdown::pause(std::time::Duration::from_millis(10)).await;
    }
    // Reader tickets mean nothing across a toggle of reclamation.
    if !parts.free_space.is_enabled() || parts.free_space.toggles() != toggles {
        return Ok(report);
    }
    #[cfg(test)]
    neutralize_test_hooks::park_before_report(parts.io_pointers.get_location()).await;
    report.advanced_to = Some(bound);
    Ok(report)
}

/// Test-only: holds a forget sweep after its scan and drain, before it
/// reports its bound, so a test can write behind the scan.
#[cfg(test)]
pub(crate) mod neutralize_test_hooks {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use tokio::sync::Notify;

    type Park = (PathBuf, Arc<Notify>, Arc<Notify>);
    static PARKS: parking_lot::Mutex<Vec<Park>> = parking_lot::Mutex::new(Vec::new());

    /// Arms one park for sweeps of files under `dir`: the first `Notify` is
    /// signalled when a sweep reaches it, which goes on once the second is.
    pub(crate) fn arm(dir: &Path) -> (Arc<Notify>, Arc<Notify>) {
        let (reached, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PARKS.lock().push((dir.to_path_buf(), reached.clone(), resume.clone()));
        (reached, resume)
    }

    pub(super) async fn park_before_report(location: Option<String>) {
        let Some(location) = location else {
            return;
        };
        let found = {
            let mut parks = PARKS.lock();
            let at = parks.iter().position(|(d, _, _)| Path::new(&location).starts_with(d));
            at.map(|i| parks.remove(i))
        };
        if let Some((_, reached, resume)) = found {
            reached.notify_one();
            resume.notified().await;
        }
    }
}

/// How many tables may sweep at once, process-wide.
///
/// Every table runs its own service on the same interval, so a database with
/// a few hundred tables opened together would otherwise read every pointer
/// file at once each tick it had work for. Bounded, and ordered by how far
/// over its threshold each table is (PostgreSQL d7965d65f), so the worst table
/// goes first. Correctness does not depend on when a sweep runs — only on
/// what it reads — so delaying one changes nothing but its timing.
pub const DEFAULT_CONCURRENT_SWEEPS: usize = 2;

static SWEEP_SCHEDULER: std::sync::OnceLock<SweepScheduler> = std::sync::OnceLock::new();

/// The process-wide sweep scheduler.
pub fn sweep_scheduler() -> &'static SweepScheduler {
    SWEEP_SCHEDULER.get_or_init(|| SweepScheduler::new(DEFAULT_CONCURRENT_SWEEPS))
}

/// Grants sweep permits, at most `max` at once, highest priority first.
pub struct SweepScheduler {
    inner: Mutex<SchedulerState>,
    max: usize,
    /// Most permits ever out at once. Observability: what the bound bounds.
    peak: AtomicUsize,
    granted: AtomicU64,
}

struct SchedulerState {
    running: usize,
    seq: u64,
    /// `(priority, arrival, wake)`. Few entries — one per table that is due —
    /// so a linear scan for the best beats a heap's bookkeeping.
    queue: Vec<(f64, u64, tokio::sync::oneshot::Sender<()>)>,
}

/// A granted sweep. Dropping it hands the slot to the best waiter.
pub struct SweepPermit<'a> {
    scheduler: &'a SweepScheduler,
}

impl SweepScheduler {
    pub fn new(max: usize) -> Self {
        SweepScheduler {
            inner: Mutex::new(SchedulerState {
                running: 0,
                seq: 0,
                queue: Vec::new(),
            }),
            max: max.max(1),
            peak: AtomicUsize::new(0),
            granted: AtomicU64::new(0),
        }
    }

    fn note_grant(&self, running: usize) {
        self.peak.fetch_max(running, Ordering::Relaxed);
        self.granted.fetch_add(1, Ordering::Relaxed);
    }

    /// Waits for a permit. `None` if `alive` goes false while waiting — the
    /// table was dropped and its service is stopping.
    ///
    /// Cancel-safe: dropped while waiting, it leaves the queue, and a slot
    /// already handed to it is handed on. It was not: a grant `release` had
    /// sent to a waiter whose future was then dropped (a partition's service
    /// stopped as the open budget closed it) was never turned into a permit,
    /// so never released, and the process had one sweep slot fewer for good.
    /// With two, two such losses stopped every forget sweep in every
    /// database, waiting on a slot nobody held (the `partition_twin` hang,
    /// 2026-11-09).
    pub async fn acquire(&self, priority: f64, alive: &AtomicBool) -> Option<SweepPermit<'_>> {
        let (seq, wake) = {
            let mut state = self.inner.lock();
            if state.running < self.max && state.queue.is_empty() {
                state.running += 1;
                self.note_grant(state.running);
                return Some(SweepPermit { scheduler: self });
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            state.seq += 1;
            let seq = state.seq;
            state.queue.push((priority, seq, tx));
            (seq, rx)
        };
        let mut waiting = Waiting { scheduler: self, seq, wake: Some(wake) };
        loop {
            let wake = waiting.wake.as_mut().expect("waiting");
            tokio::select! {
                granted = wake => {
                    // A sender is only dropped unsent by `release` when it
                    // failed to send, which needs this receiver gone; so here
                    // it was sent.
                    let _ = granted;
                    waiting.wake = None;
                    return Some(SweepPermit { scheduler: self });
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => {
                    if alive.load(Ordering::Acquire) {
                        continue;
                    }
                    // Leaves the queue, or hands a slot granted meanwhile on
                    // (`Waiting`'s drop).
                    drop(waiting);
                    return None;
                }
            }
        }
    }

    fn release(&self) {
        let mut state = self.inner.lock();
        loop {
            // Highest priority; among equals, the one that has waited longest.
            let best = state
                .queue
                .iter()
                .enumerate()
                .max_by(|(_, a), (_, b)| {
                    a.0.partial_cmp(&b.0)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then(b.1.cmp(&a.1))
                })
                .map(|(i, _)| i);
            let Some(index) = best else {
                state.running -= 1;
                return;
            };
            let (_, _, wake) = state.queue.swap_remove(index);
            if wake.send(()).is_ok() {
                // The slot passes on; `running` is unchanged.
                self.note_grant(state.running);
                return;
            }
            // That waiter is gone; try the next.
        }
    }

    /// Waiters in the queue now.
    pub fn queued(&self) -> usize {
        self.inner.lock().queue.len()
    }

    /// Permits out now.
    pub fn running(&self) -> usize {
        self.inner.lock().running
    }

    /// Most permits ever out at once.
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    /// Permits granted since start.
    pub fn granted(&self) -> u64 {
        self.granted.load(Ordering::Relaxed)
    }
}

impl Drop for SweepPermit<'_> {
    fn drop(&mut self) {
        self.scheduler.release();
    }
}

/// A waiter's place in the queue, until it holds a permit. Dropped first
/// (cancelled, or given up as its table stops), it takes its entry out of
/// the queue; if `release` had already granted it the slot, it releases it,
/// so the slot reaches the next waiter rather than being lost.
struct Waiting<'a> {
    scheduler: &'a SweepScheduler,
    seq: u64,
    /// `None` once it has turned into a permit.
    wake: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let Some(mut wake) = self.wake.take() else { return };
        let mut state = self.scheduler.inner.lock();
        if let Some(at) = state.queue.iter().position(|(_, s, _)| *s == self.seq) {
            state.queue.remove(at);
            return;
        }
        drop(state);
        // Not queued: `release` sent this waiter the slot. Closing the
        // receiver first makes the outcome final; a grant in it is passed on.
        wake.close();
        if wake.try_recv().is_ok() {
            self.scheduler.release();
        }
    }
}

/// Sleeps for `interval`, waking early if the table goes away.
///
/// Returns `false` when the service should stop. Sleeping the whole interval in
/// one call would keep a dropped table's storage alive for up to that long, and
/// have the next tick scan files that are being removed underneath it.
async fn sleep_until_due(interval: std::time::Duration, alive: &AtomicBool) -> bool {
    const SLICE: std::time::Duration = std::time::Duration::from_millis(250);

    let deadline = std::time::Instant::now() + interval;
    loop {
        if !alive.load(Ordering::Relaxed) {
            return false;
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            return alive.load(Ordering::Relaxed);
        }
        crate::shutdown::pause(SLICE.min(deadline - now)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(start: u64, len: u64) -> Extent {
        Extent { start, len }
    }

    /// A panicking tick must be caught, counted and survived: the service is
    /// the table's only reclaimer, and a panic used to end it without a word.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_panicking_tick_is_counted_and_the_service_keeps_running() {
        use crate::core::storage_providers::memory::MemoryStorageProvider;

        let stats = Arc::new(VacuumStats::default());
        stats.inject_panics.store(2, Ordering::Release);
        let alive = Arc::new(CacheGuard::new(AtomicBool::new(true)));
        // Held for the test: the service keeps only a weak reference.
        let detached_gate = crate::core::index_store::file_gate::FileGate::detached();

        VacuumService {
            table_name: "supervised".to_string(),
            io_pointers: rclite::Arc::new(MemoryStorageProvider::new("supervised_pointers")),
            io_rows: rclite::Arc::new(MemoryStorageProvider::new("supervised_rows")),
            free_space: Arc::new(FreeSpace::new(true)),
            readers: Arc::new(ReaderRegistry::new()),
            stats: stats.clone(),
            alive: alive.clone(),
            tick: Arc::new(tokio::sync::Mutex::new(())),
            mutations: Arc::new(CacheGuard::new(AtomicU64::new(0))),
            dead_stamps: Arc::new(AtomicU64::new(0)),
            versions: Arc::new(arc_swap::ArcSwapOption::empty()),
            filters: None,
            indexes: None,
            cleared_below: Arc::new(CacheGuard::new(AtomicU64::new(0))),
            config: VacuumConfig {
                interval: std::time::Duration::from_millis(5),
                ..VacuumConfig::default()
            },
            write_lock: Arc::new(tokio::sync::RwLock::new(())),
            compaction_gate: Arc::new(tokio::sync::RwLock::new(())),
            cache_generation: Arc::new(CacheGuard::new(AtomicU64::new(0))),
            forget: Arc::new(std::sync::OnceLock::new()),
            gate: Arc::downgrade(&detached_gate),
        }
        .spawn();

        // Bounded: two panics back off 10 ms and 20 ms, so a scan should
        // follow well inside this.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while stats.runs.load(Ordering::Acquire) == 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        alive.store(false, Ordering::Release);

        assert_eq!(stats.panics.load(Ordering::Acquire), 2, "each caught panic is counted");
        assert!(
            stats.runs.load(Ordering::Acquire) >= 1,
            "the service must keep scanning after a panicking tick"
        );
    }

    #[test]
    fn panic_backoff_doubles_and_is_capped() {
        let base = std::time::Duration::from_secs(1);
        assert_eq!(panic_backoff(base, 0), base);
        assert_eq!(panic_backoff(base, 1), base * 2);
        assert_eq!(panic_backoff(base, 3), base * 8);
        assert_eq!(panic_backoff(base, 40), std::time::Duration::from_secs(600));
    }

    #[test]
    fn gaps_between_live_extents_are_dead() {
        let live = vec![e(0, 10), e(30, 10), e(60, 10)];
        assert_eq!(dead_extents(live, 70), Some(vec![e(10, 20), e(40, 20)]));
    }

    /// Mutation: taking the gap of overlapping rows fails the asserts.
    #[test]
    fn overlapping_live_extents_leave_no_room() {
        assert_eq!(dead_extents(vec![e(0, 10), e(30, 10), e(35, 10)], 70), None);
        // Two pointers to the same bytes.
        assert_eq!(dead_extents(vec![e(30, 10), e(30, 10)], 70), None);
    }

    #[test]
    fn live_runs_find_an_overlap_in_any_order() {
        let find = |extents: &[Extent], limit| {
            let mut runs = LiveRuns::new(limit);
            extents.iter().for_each(|&x| runs.add(x));
            runs.overlap()
        };
        assert!(!find(&[e(0, 10), e(10, 10), e(40, 10), e(20, 5)], 100));
        assert!(find(&[e(0, 10), e(10, 10), e(40, 10), e(15, 5)], 100));
        assert!(find(&[e(10, 10), e(10, 10)], 100));
        // Merged on the way: the runs seen before still count.
        assert!(find(&[e(0, 10), e(10, 10), e(30, 10), e(20, 10), e(35, 1)], 4));
        // More runs than may be held: what was not looked at is not called an overlap.
        let sparse: Vec<Extent> = (0..50).map(|i| e(i * 20, 10)).collect();
        assert!(!find(&sparse, 10));
    }

    /// A list published before is dropped too.
    #[test]
    fn withholding_drops_what_was_published() {
        let free = FreeSpace::new(true);
        free.publish_at(vec![e(0, 4096)], free.layout());
        assert!(free.free_bytes() > 0);
        free.withhold_all("t", true);
        assert_eq!((free.free_bytes(), free.len()), (0, 0));
        assert!(free.alloc(64).is_none());
    }

    #[test]
    fn trailing_slack_below_the_frontier_is_dead() {
        // A shrinking in-place update leaves the tail of its old extent unowned.
        let live = vec![e(0, 10)];
        assert_eq!(dead_extents(live, 25), Some(vec![e(10, 15)]));
    }

    #[test]
    fn a_fully_live_heap_has_no_gaps() {
        let live = vec![e(0, 10), e(10, 10)];
        assert_eq!(dead_extents(live, 20), Some(Vec::new()));
    }

    #[test]
    fn subtraction_splits_a_partially_lent_extent() {
        let ranges = vec![e(100, 200)];
        let loans = vec![e(100, 60)];
        assert_eq!(subtract_ranges(ranges, &loans), vec![e(160, 140)]);
    }

    #[test]
    fn subtraction_removes_a_fully_lent_extent() {
        assert!(subtract_ranges(vec![e(0, 50)], &[e(0, 50)]).is_empty());
    }

    /// Holes that overlap: one inside another. Sorted by start alone their
    /// ends fall, and the search for the first hole that matters skipped the
    /// one covering the range, leaving it to be published.
    ///
    /// Mutation: dropping the merge of the holes fails the assert.
    #[test]
    fn subtraction_handles_holes_that_overlap() {
        assert_eq!(subtract_ranges(vec![e(50, 10)], &[e(0, 100), e(10, 10)]), Vec::<Extent>::new());
    }

    #[test]
    fn subtraction_handles_multiple_holes_in_one_range() {
        let out = subtract_ranges(vec![e(0, 100)], &[e(10, 10), e(50, 10)]);
        assert_eq!(out, vec![e(0, 10), e(20, 30), e(60, 40)]);
    }

    #[test]
    fn best_fit_prefers_the_smallest_sufficient_extent() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 1000), e(2000, 100), e(3000, 500)]);
        // 90 fits in the 100-byte extent; the split leftover is under
        // MIN_SPLIT_BYTES so the whole extent is consumed.
        assert_eq!(fs.alloc(90), Some(2000));
        assert_eq!(fs.alloc(400), Some(3000));
        assert_eq!(fs.alloc(900), Some(0));
        assert_eq!(fs.alloc(10_000), None);
    }

    #[test]
    fn a_split_returns_its_remainder_to_the_list() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc(100), Some(0));
        // 400 bytes left at offset 100.
        assert_eq!(fs.alloc(400), Some(100));
        assert_eq!(fs.alloc(1), None);
    }

    #[test]
    fn a_disabled_list_never_allocates() {
        let fs = FreeSpace::new(false);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc(10), None);
    }

    #[test]
    fn publishing_excludes_extents_still_on_loan() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc(100), Some(0));
        // A scan that raced the write sees the extent as unowned and offers it
        // again; the loan must keep it out of the new list.
        fs.publish(vec![e(0, 500)]);
        // Only the 400 bytes past the loan come back.
        assert_eq!(fs.free_bytes(), 400);
        assert_eq!(fs.alloc(400), Some(100));
        assert_eq!(
            fs.alloc(1),
            None,
            "the lent 100 bytes must not be handed out twice"
        );
    }

    #[test]
    fn a_retired_loan_stops_shielding_its_extent() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc(100), Some(0));
        fs.retire_loan(0, 0);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc(500), Some(0));
    }

    /// The version whose extent was reclaimed keeps its record, at the same
    /// start the extent is lent from, in every later sweep. That record is
    /// not the loan's owner: retiring on it dropped the loan before the
    /// writer's own record existed, and the extent was published again over
    /// the row just written into it (`reader_miss_stress`, spread writes,
    /// 2026-11-11).
    ///
    /// Mutation: `retire_loan` ignoring the floor fails the second assert.
    #[test]
    fn a_loan_is_retired_only_by_a_record_newer_than_it() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        // Lent while the pointer file held 10 records.
        assert_eq!(fs.alloc_after(500, 10), Some(0));
        // A sweep meets the reclaimed version's record, slot 3, at offset 0,
        // and no record of the writer's yet: the extent looks free.
        fs.retire_loan(0, 3);
        assert_eq!(fs.loans_outstanding(), 1, "an older record retired the loan");
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc_after(500, 11), None, "a lent extent was handed out twice");
        // The writer's record, appended at slot 10 or later, retires it.
        fs.retire_loan(0, 10);
        assert_eq!(fs.loans_outstanding(), 0);
    }

    /// A writer's loan has no owner until its record is written: no record,
    /// however new, retires it before then, and afterwards only that record
    /// or a later one does.
    ///
    /// Mutation: `owned_by` not setting the floor fails the last assert;
    /// `retire_loan` ignoring the floor, the first.
    #[test]
    fn a_loan_is_retired_only_once_its_owner_is_named() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc_after(500, u64::MAX), Some(0));
        fs.retire_loan(0, 1_000_000);
        assert_eq!(fs.loans_outstanding(), 1, "a loan with no owner yet was retired");
        fs.owned_by(0, 7);
        fs.retire_loan(0, 6);
        assert_eq!(fs.loans_outstanding(), 1, "a record older than the owner retired the loan");
        fs.retire_loan(0, 7);
        assert_eq!(fs.loans_outstanding(), 0, "the owner's record did not retire the loan");
    }

    /// A run that could not wait out its readers quarantines what it found.
    /// An extent still on the list was in it, found free as it is; a writer
    /// then took it from the list, a sweep saw the writer's record and
    /// retired the loan, and the matured batch put the extent back on the
    /// list under that row. The quarantine leaves out what is on the list or
    /// on loan, which nothing else can reach.
    ///
    /// Mutation: `quarantine_at` without the subtraction fails the asserts.
    #[test]
    fn a_quarantined_batch_holds_nothing_the_list_or_a_loan_already_holds() {
        let reg = Arc::new(ReaderRegistry::new());
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500), e(1000, 500)]);
        assert_eq!(fs.alloc_after(500, 5), Some(0));

        // The sweep found 0..500 (lent since), 1000..1500 (still listed) and
        // 2000..2500 (newly dead) free, and a query held it back.
        let held = reg.enter();
        fs.quarantine(vec![e(0, 500), e(1000, 500), e(2000, 500)], reg.barrier());
        assert_eq!(fs.quarantined_extents(), 1, "only the newly dead extent waits");

        // The writer's record retires its loan; another takes the listed one.
        fs.retire_loan(0, 5);
        assert_eq!(fs.alloc_after(500, 6), Some(1000));
        fs.retire_loan(1000, 6);

        drop(held);
        let matured = fs.take_matured(&reg);
        assert_eq!(matured, vec![e(2000, 500)], "a matured batch named bytes rows now own");
    }

    /// A row appended at the frontier is in the file before its pointer. A
    /// sweep that missed the pointer finds its bytes free, and published them
    /// to the next writer over the row (`Appends`). They stay out until the
    /// sweep ends, even once the pointer is written: the sweep that missed it
    /// is still the one publishing.
    ///
    /// Mutation: `publish_at` without the subtraction fails the first assert;
    /// the ticket's drop forgetting the range during a sweep, the second.
    #[test]
    fn an_appended_row_a_sweep_may_have_missed_is_not_published() {
        let fs = FreeSpace::new(true);
        let sweep = fs.begin_sweep();
        let mut append = fs.begin_append();
        append.landed(1000, 100);
        // The sweep found 900..1200 owned by nothing.
        fs.publish(vec![e(900, 300)]);
        assert_eq!(fs.free_bytes(), 200, "an appended row's bytes were published");
        assert_eq!(fs.alloc(101), None);

        // Its pointer is written while the sweep still runs.
        drop(append);
        fs.publish(vec![e(900, 300)]);
        assert_eq!(fs.free_bytes(), 200, "the sweep that missed the pointer published its row");

        // A later sweep reads the pointer, so nothing is shielded.
        drop(sweep);
        fs.publish(vec![e(900, 300)]);
        assert_eq!(fs.free_bytes(), 300);
    }

    /// An append whose pointer is written while no sweep runs is forgotten
    /// at once: every later sweep reads that pointer. Kept, a table only ever
    /// appended to (never swept) held one entry per row for good.
    ///
    /// Mutation: the ticket's drop never forgetting fails the assert.
    #[test]
    fn an_append_finished_outside_a_sweep_keeps_nothing() {
        let fs = FreeSpace::new(true);
        for at in 0..100u64 {
            let mut append = fs.begin_append();
            append.landed(at * 100, 100);
        }
        assert!(fs.unseen_appends().is_empty(), "finished appends were kept with no sweep running");
    }

    /// A sweep about to publish waits for each append that took its ticket
    /// before then to record its range; one that takes its ticket afterwards
    /// lands past the length the sweep read and does not hold it up.
    ///
    /// Mutation: `appends_landed_before` always true fails the first assert.
    #[test]
    fn a_sweep_waits_only_for_appends_begun_before_it_publishes() {
        let fs = FreeSpace::new(true);
        let mut early = fs.begin_append();
        let barrier = fs.append_barrier();
        let _late = fs.begin_append();
        assert!(!fs.appends_landed_before(barrier), "an append still writing was taken as recorded");
        early.landed(0, 50);
        assert!(fs.appends_landed_before(barrier), "an append begun after the barrier held it up");
    }

    /// An append under way when reclamation is switched on is shielded as
    /// one that began afterwards: the first sweep waits for its range and
    /// leaves its bytes out.
    ///
    /// Mutation: a ticket that does nothing while reclamation is off fails
    /// the first assert.
    #[test]
    fn an_append_from_before_reclamation_was_switched_on_is_shielded() {
        let fs = FreeSpace::new(false);
        let mut append = fs.begin_append();
        fs.set_enabled(true);
        let sweep = fs.begin_sweep();
        assert!(!fs.appends_landed_before(fs.append_barrier()), "the sweep did not see the append under way");
        append.landed(1000, 100);
        assert!(fs.appends_landed_before(fs.append_barrier()));
        fs.publish(vec![e(900, 300)]);
        assert_eq!(fs.free_bytes(), 200, "an appended row's bytes were published");
        drop(append);
        drop(sweep);
        assert!(fs.unseen_appends().is_empty());
    }

    /// A quarantined batch leaves out appended rows whose pointer the sweep
    /// may have missed, as it leaves out the list and the loans.
    ///
    /// Mutation: `quarantine_at` without `unseen_appends` fails the assert.
    #[test]
    fn a_quarantined_batch_holds_no_appended_row() {
        let reg = Arc::new(ReaderRegistry::new());
        let fs = FreeSpace::new(true);
        let _sweep = fs.begin_sweep();
        let mut append = fs.begin_append();
        append.landed(1000, 100);
        let _held = reg.enter();
        fs.quarantine(vec![e(1000, 100), e(2000, 100)], reg.barrier());
        assert_eq!(fs.quarantined_extents(), 1, "an appended row was quarantined for publication");
    }

    /// Candidates that overlap are listed once: as two entries, the same
    /// bytes were lent to two rows.
    ///
    /// Mutation: `publish_at` without the merge fails the second alloc.
    #[test]
    fn overlapping_candidates_are_listed_once() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 200), e(100, 200)]);
        assert_eq!(fs.free_bytes(), 300);
        assert_eq!(fs.alloc(300), Some(0));
        assert_eq!(fs.alloc(100), None, "overlapping entries lent the same bytes twice");
    }

    #[test]
    fn merging_coalesces_adjacent_holes() {
        // A bulk delete leaves a run of touching extents; as separate entries
        // none of them may fit a row that all of them together would.
        let merged = merge_overlapping(vec![e(0, 10), e(10, 10), e(20, 10)]);
        assert_eq!(merged, vec![e(0, 30)]);
    }

    #[test]
    fn merging_keeps_separated_holes_apart() {
        let merged = merge_overlapping(vec![e(30, 10), e(0, 10)]);
        assert_eq!(merged, vec![e(0, 10), e(30, 10)]);
    }

    #[test]
    fn merging_absorbs_a_contained_extent() {
        assert_eq!(
            merge_overlapping(vec![e(0, 100), e(20, 10)]),
            vec![e(0, 100)]
        );
    }

    #[test]
    fn merging_an_empty_list_is_empty() {
        assert!(merge_overlapping(Vec::new()).is_empty());
    }

    #[test]
    fn an_extent_past_the_end_of_the_file_is_dropped() {
        assert_eq!(clamp_to_file(0, 10, 100), Some(e(0, 10)));
        assert_eq!(clamp_to_file(90, 10, 100), Some(e(90, 10)));
        // A length field that runs past the end is trusted only up to the end.
        assert_eq!(clamp_to_file(90, 1_000, 100), Some(e(90, 10)));
        // A position past the end is not trusted at all.
        assert_eq!(clamp_to_file(200, 10, 100), None);
        assert_eq!(clamp_to_file(100, 10, 100), None);
        assert_eq!(clamp_to_file(0, 0, 100), None);
        // And nothing wraps.
        assert_eq!(clamp_to_file(u64::MAX - 1, u64::MAX, 100), None);
        assert_eq!(clamp_to_file(50, u64::MAX, 100), Some(e(50, 50)));
    }

    #[test]
    fn a_saturating_end_cannot_wrap_into_live_data() {
        assert_eq!(
            Extent {
                start: u64::MAX - 5,
                len: 100
            }
            .end(),
            u64::MAX
        );
    }

    #[test]
    fn a_failed_write_gives_its_extent_back() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        let start = fs.alloc(500).unwrap();
        assert_eq!(fs.loans_outstanding(), 1);

        // The loan would otherwise shield those bytes from every future scan.
        fs.release_failed_loan(start);
        assert_eq!(fs.loans_outstanding(), 0);
        assert_eq!(fs.leaked_loans(), 1);

        // Not straight back on the list — a scan is what re-establishes that
        // nothing owns them.
        assert_eq!(fs.alloc(1), None);
        fs.publish(vec![e(0, 500)]);
        assert_eq!(fs.alloc(500), Some(0));
    }

    #[test]
    fn releasing_a_loan_that_was_never_taken_does_nothing() {
        let fs = FreeSpace::new(true);
        fs.release_failed_loan(1234);
        assert_eq!(fs.leaked_loans(), 0);
    }

    #[test]
    fn disabling_at_runtime_empties_the_list() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500)]);
        fs.set_enabled(false);
        assert!(fs.is_empty());
        assert_eq!(fs.alloc(10), None);
        // And re-enabling does not resurrect what was dropped.
        fs.set_enabled(true);
        assert_eq!(fs.alloc(10), None);
    }

    /// Concurrent allocation must never hand the same byte to two rows.
    ///
    /// The failure this guards against is a torn heap, not a panic: two rows
    /// written over each other read back as plausible values.
    #[test]
    fn concurrent_allocation_never_overlaps() {
        use std::sync::atomic::AtomicUsize;

        const EXTENT: u64 = 4096;
        const ROW: u64 = 64;
        const THREADS: usize = 8;

        let fs = Arc::new(FreeSpace::new(true));
        fs.publish(vec![e(0, EXTENT)]);

        let claimed = Arc::new(Mutex::new(Vec::<u64>::new()));
        let exhausted = Arc::new(AtomicUsize::new(0));

        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let fs = fs.clone();
                let claimed = claimed.clone();
                let exhausted = exhausted.clone();
                scope.spawn(move || {
                    loop {
                        match fs.alloc(ROW) {
                            Some(start) => claimed.lock().push(start),
                            None => {
                                exhausted.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                        }
                    }
                });
            }
        });

        let mut starts = claimed.lock().clone();
        let handed_out = starts.len();
        starts.sort_unstable();
        starts.dedup();
        assert_eq!(starts.len(), handed_out, "an offset was handed out twice");

        // Every claim is a distinct ROW-sized slice of the one extent.
        assert_eq!(handed_out as u64, EXTENT / ROW);
        for pair in starts.windows(2) {
            assert!(
                pair[1] - pair[0] >= ROW,
                "claims at {} and {} overlap",
                pair[0],
                pair[1]
            );
        }
        assert_eq!(exhausted.load(Ordering::Relaxed), THREADS);
    }

    /// Publishing while writers allocate must not put a lent extent back on the
    /// list. With the list and the loans under separate locks this raced: a
    /// writer could claim an extent in the window between publication reading
    /// the loans and installing the list.
    #[test]
    fn publishing_concurrently_with_allocation_never_double_hands_an_extent() {
        const EXTENT: u64 = 8192;
        const ROW: u64 = 64;

        for _ in 0..200 {
            let fs = Arc::new(FreeSpace::new(true));
            fs.publish(vec![e(0, EXTENT)]);

            let claimed = Arc::new(Mutex::new(Vec::<u64>::new()));

            std::thread::scope(|scope| {
                for _ in 0..4 {
                    let fs = fs.clone();
                    let claimed = claimed.clone();
                    scope.spawn(move || {
                        for _ in 0..16 {
                            if let Some(start) = fs.alloc(ROW) {
                                claimed.lock().push(start);
                            }
                        }
                    });
                }
                // A scan that raced every one of those writers and saw the
                // whole extent as unowned.
                let fs = fs.clone();
                scope.spawn(move || {
                    for _ in 0..16 {
                        fs.publish(vec![e(0, EXTENT)]);
                    }
                });
            });

            let mut starts = claimed.lock().clone();
            let handed_out = starts.len();
            starts.sort_unstable();
            starts.dedup();
            assert_eq!(starts.len(), handed_out, "an offset was handed out twice");
        }
    }

    #[test]
    fn a_quarantined_batch_waits_for_its_barrier_then_matures() {
        let reg = Arc::new(ReaderRegistry::new());
        let fs = FreeSpace::new(true);

        let long_running = reg.enter();
        let barrier = reg.barrier();
        fs.quarantine(vec![e(0, 500)], barrier);
        assert_eq!(fs.quarantined_extents(), 1);

        // The query that predates the barrier is still going.
        assert!(fs.take_matured(&reg).is_empty());
        assert_eq!(fs.quarantined_extents(), 1);

        // A query starting now does not hold the batch back — it cannot have a
        // pointer into an extent that was already dead before it began.
        let _later = reg.enter();
        assert!(fs.take_matured(&reg).is_empty());

        drop(long_running);
        assert_eq!(fs.take_matured(&reg), vec![e(0, 500)]);
        assert_eq!(fs.quarantined_extents(), 0);
    }

    #[test]
    fn a_later_batch_supersedes_an_earlier_one() {
        let reg = Arc::new(ReaderRegistry::new());
        let fs = FreeSpace::new(true);
        let _held = reg.enter();

        // Both derive from the same authoritative sweep, so the newer one is a
        // strictly better answer than the older.
        fs.quarantine(vec![e(0, 100)], reg.barrier());
        fs.quarantine(vec![e(0, 100), e(200, 100)], reg.barrier());
        assert_eq!(fs.quarantined_extents(), 2);
    }

    #[test]
    fn quarantining_nothing_stores_nothing() {
        let reg = Arc::new(ReaderRegistry::new());
        let fs = FreeSpace::new(true);
        fs.quarantine(Vec::new(), reg.barrier());
        assert_eq!(fs.quarantined_extents(), 0);
        assert!(fs.take_matured(&reg).is_empty());
    }

    /// A relayout (`VACUUM FULL`) moves rows into the bytes every extent
    /// found before it names: what was quarantined goes, and a sweep that read
    /// the old layout can neither quarantine nor publish afterwards.
    #[test]
    fn a_relayout_drops_quarantined_batches_and_fences_off_older_sweeps() {
        let reg = Arc::new(ReaderRegistry::new());
        let fs = FreeSpace::new(true);
        let old = fs.layout();
        fs.quarantine_at(vec![e(0, 500)], reg.barrier(), old);
        assert_eq!(fs.quarantined_extents(), 1);

        fs.begin_relayout();
        assert_ne!(fs.layout(), old);
        assert_eq!(fs.quarantined_extents(), 0, "a quarantined batch survived the relayout");
        assert!(fs.take_matured(&reg).is_empty());

        fs.quarantine_at(vec![e(1000, 500)], reg.barrier(), old);
        assert_eq!(fs.quarantined_extents(), 0, "a sweep of the old layout quarantined");
        fs.publish_at(vec![e(2000, 500)], old);
        assert_eq!(fs.free_bytes(), 0, "a sweep of the old layout published");
        assert_eq!(fs.alloc(100), None);

        fs.publish_at(vec![e(3000, 500)], fs.layout());
        assert_eq!(fs.alloc(100), Some(3000), "a sweep of the new layout could not publish");
    }

    /// Loans from before a relayout describe offsets the rows have moved away
    /// from, so no scan would ever retire them: they go with the relayout,
    /// and the bytes they named can be published again.
    #[test]
    fn a_relayout_retires_every_loan() {
        let fs = FreeSpace::new(true);
        fs.publish(vec![e(0, 500), e(1000, 500)]);
        assert_eq!(fs.alloc(500), Some(0));
        assert_eq!(fs.alloc(500), Some(1000));
        assert_eq!(fs.loans_outstanding(), 2);

        fs.begin_relayout();
        assert_eq!(fs.loans_outstanding(), 0, "a loan from before the relayout survived it");
        assert_eq!(fs.leaked_loans(), 0, "retired loans were counted as failed writes");

        // A sweep of the new layout that finds those bytes free publishes
        // them whole, rather than withholding them for a loan.
        fs.publish_at(vec![e(0, 500), e(1000, 500)], fs.layout());
        assert_eq!(fs.free_bytes(), 1000, "bytes of a pre-relayout loan were withheld");
    }

    // -----------------------------------------------------------------------
    // Reclamation under versioning
    // -----------------------------------------------------------------------

    use crate::core::mvcc::TransactionManager;
    use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
    use crate::core::mvcc::visibility::Visibility;

    /// Pins the defaults, because nothing else does.
    ///
    /// These were once deleted by an over-broad edit to `lib.rs` and rebuilt
    /// from their call sites — which give names and types but not values, so
    /// every default had to be guessed and three were wrong. A wrong drain
    /// timeout or dead-bytes threshold surfaces as a performance regression or
    /// a flaky test, never as an obvious config error, which is exactly the kind
    /// of thing that survives a long time.
    ///
    /// Changing a value here on purpose is a one-line edit and a note in §9 of
    /// `docs/space-reclamation.md`. Changing one by accident now fails.
    ///
    /// **If this test fails, do not re-derive the number — find out where it
    /// came from.** Most of these are policy rather than measurement and the
    /// justification is in §9. The two that rest on numbers are the interval,
    /// which is set against a sweep cost of ~4.5 ns a row (§15, and re-runnable
    /// with `cargo bench --bench vacuum_benchmarks -- sweep`), and
    /// `max_tracked_live_extents`, which is a memory bound at 16 bytes an entry
    /// rather than a speed one. A threshold that drifts because someone
    /// reasoned about it afresh is the failure this is here to prevent; that is
    /// how the reclamation defaults were once lost and guessed back, three of
    /// seven wrong.
    #[test]
    fn the_reclamation_defaults_are_what_the_documentation_says() {
        assert!(crate::vacuum_enabled(), "reclamation is on by default");
        assert_eq!(crate::vacuum_interval_secs(), 30);
        assert_eq!(crate::vacuum_min_dead_bytes(), 8 * 1024 * 1024);
        assert_eq!(crate::vacuum_min_dead_ratio(), 0.20);
        assert_eq!(crate::vacuum_drain_timeout_secs(), 30);

        // Durability knobs, for the same reason: `core::wal` has no test that
        // pins them either.
        assert!(crate::wal_enabled(), "logging is on by default");
        assert_eq!(crate::wal_checkpoint_bytes(), 64 * 1024 * 1024);

        // And the per-run knob, which is not a static but is just as unpinned.
        let config = VacuumConfig::default();
        assert_eq!(config.interval, std::time::Duration::from_secs(30));
        assert_eq!(config.min_dead_bytes, 8 * 1024 * 1024);
        assert_eq!(config.min_dead_ratio, 0.20);
        assert_eq!(config.drain_timeout, std::time::Duration::from_secs(30));
        assert_eq!(config.max_tracked_live_extents, 2 << 20);
    }

    #[test]
    fn without_versioning_the_deleted_flag_is_the_whole_truth() {
        let horizon = VersionHorizon::unversioned();
        assert!(!horizon.is_versioned());
        assert!(horizon.is_reclaimable(true, FROZEN_TX, NO_TX));
        assert!(!horizon.is_reclaimable(false, FROZEN_TX, NO_TX));
        // Even a stamped `xmax` means nothing without a manager to judge it.
        assert!(!horizon.is_reclaimable(false, FROZEN_TX, 7));
        assert!(horizon.is_reclaimable(true, FROZEN_TX, 7));
    }

    /// A version created and deleted after a long transaction's snapshot was
    /// taken is invisible to it, so with the precise horizon it is freed;
    /// the bound alone holds it for as long as that snapshot lives.
    #[test]
    fn a_long_snapshot_does_not_pin_versions_it_cannot_see() {
        TEST_PRECISE.with(|on| on.set(true));
        let manager = Arc::new(TransactionManager::in_memory());
        let long = manager.begin();
        let held = manager.snapshot_now(long);
        let writer = manager.begin();
        manager.commit(writer);
        let deleter = manager.begin();
        manager.commit(deleter);

        let horizon = VersionHorizon::sample(&manager);
        assert!(horizon.is_precise());
        assert!(horizon.oldest_active() <= long);
        assert!(horizon.is_reclaimable(false, writer, deleter), "created and deleted after the snapshot");
        // A version the long snapshot does see stays.
        assert!(!horizon.is_reclaimable(false, FROZEN_TX, deleter), "the snapshot still sees it");

        TEST_PRECISE.with(|on| on.set(false));
        let plain = VersionHorizon::sample(&manager);
        assert!(!plain.is_precise());
        assert!(!plain.is_reclaimable(false, writer, deleter), "the bound alone holds it");
        drop(held);
        manager.commit(long);
    }

    /// What an earlier sweep's sample already freed is told apart from what
    /// only this sweep frees, so `rdb_vacuum_precise_reclaimed_total` counts
    /// a version once, not at every sweep that meets its dead pointer.
    #[test]
    fn an_earlier_sweep_tells_which_versions_it_already_freed() {
        TEST_PRECISE.with(|on| on.set(true));
        let manager = Arc::new(TransactionManager::in_memory());
        let long = manager.begin();
        let held = manager.snapshot_now(long);
        let (w1, d1) = (manager.begin(), manager.begin());
        manager.commit(w1);
        manager.commit(d1);
        let first = VersionHorizon::sample(&manager);
        assert!(first.is_reclaimable(false, w1, d1));

        let (w2, d2) = (manager.begin(), manager.begin());
        manager.commit(w2);
        manager.commit(d2);
        let second = VersionHorizon::sample(&manager);
        let seen = first.precise.clone().expect("the first sweep was precise");
        assert!(second.is_reclaimable(false, w1, d1) && second.is_reclaimable(false, w2, d2));
        assert!(second.precise_earlier(&seen, w1, d1), "freed by the first sweep already");
        assert!(!second.precise_earlier(&seen, w2, d2), "deleted after the first sweep: new to this one");
        // Nor what the long snapshot sees, at any sweep.
        assert!(!second.precise_earlier(&seen, FROZEN_TX, d2));
        drop(held);
        manager.commit(long);
        TEST_PRECISE.with(|on| on.set(false));
    }

    /// The deleter must have retired, and both stamps be final.
    #[test]
    fn the_precise_horizon_needs_a_retired_deleter_and_a_committed_creator() {
        TEST_PRECISE.with(|on| on.set(true));
        let manager = Arc::new(TransactionManager::in_memory());
        let long = manager.begin();
        let held = manager.snapshot_now(long);
        let writer = manager.begin();
        let deleter = manager.begin();
        let horizon = VersionHorizon::sample(&manager);
        assert!(!horizon.is_reclaimable(false, writer, deleter), "deleter still running");
        manager.commit(deleter);
        let horizon = VersionHorizon::sample(&manager);
        assert!(!horizon.is_reclaimable(false, writer, deleter), "creator still running");
        manager.abort(writer);
        let horizon = VersionHorizon::sample(&manager);
        // An aborted creator: never visible, freed by the older rule too.
        assert!(horizon.is_reclaimable(false, writer, deleter));
        drop(held);
        manager.commit(long);
        TEST_PRECISE.with(|on| on.set(false));
    }

    /// A snapshot taken while the setting was off has no copy, so the bound
    /// decides until it ends.
    #[test]
    fn a_snapshot_without_a_copy_keeps_the_bound_in_charge() {
        let manager = Arc::new(TransactionManager::in_memory());
        let long = manager.begin();
        let blind = manager.snapshot_now(long);
        TEST_PRECISE.with(|on| on.set(true));
        let writer = manager.begin();
        manager.commit(writer);
        let deleter = manager.begin();
        manager.commit(deleter);
        let horizon = VersionHorizon::sample(&manager);
        assert!(!horizon.is_precise());
        assert!(!horizon.is_reclaimable(false, writer, deleter));
        drop(blind);
        let seeing = manager.snapshot_now(long);
        let horizon = VersionHorizon::sample(&manager);
        assert!(horizon.is_precise());
        assert!(horizon.is_reclaimable(false, writer, deleter), "a snapshot taken now sees the delete");
        drop(seeing);
        manager.commit(long);
        TEST_PRECISE.with(|on| on.set(false));
    }

    /// Differential: every version the precise horizon frees is invisible to
    /// every snapshot alive when it decided, over random interleavings.
    #[test]
    fn the_precise_horizon_never_frees_what_a_live_snapshot_sees() {
        TEST_PRECISE.with(|on| on.set(true));
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _round in 0..200 {
            let manager = Arc::new(TransactionManager::in_memory());
            let mut open: Vec<TxId> = Vec::new();
            let mut ended: Vec<TxId> = Vec::new();
            let mut snapshots: Vec<crate::core::mvcc::Snapshot> = Vec::new();
            for _ in 0..40 {
                match next() % 6 {
                    0 | 1 => open.push(manager.begin()),
                    2 if !open.is_empty() => {
                        let tx = open.remove((next() as usize) % open.len());
                        if next() % 4 == 0 { manager.abort(tx) } else { manager.commit(tx) }
                        ended.push(tx);
                    }
                    3 if !open.is_empty() => {
                        let tx = open[(next() as usize) % open.len()];
                        snapshots.push(manager.snapshot_now(tx));
                    }
                    4 if !snapshots.is_empty() => {
                        let i = (next() as usize) % snapshots.len();
                        snapshots.swap_remove(i);
                    }
                    _ => snapshots.push(manager.snapshot_now(NO_TX)),
                }
            }
            let horizon = VersionHorizon::sample(&manager);
            let mut ids: Vec<TxId> = open.iter().chain(ended.iter()).copied().collect();
            ids.push(FROZEN_TX);
            let outcome = |tx: TxId| manager.outcome(tx);
            for &xmin in &ids {
                for &xmax in &ids {
                    if xmax == FROZEN_TX || !horizon.is_reclaimable(false, xmin, xmax) {
                        continue;
                    }
                    for snapshot in &snapshots {
                        assert!(
                            !snapshot.sees(xmin, xmax, &outcome),
                            "freed ({xmin}, {xmax}) that a live snapshot sees"
                        );
                    }
                    // And a snapshot taken from here on.
                    assert!(!manager.snapshot_now(NO_TX).sees(xmin, xmax, &outcome));
                }
            }
            for tx in open {
                manager.commit(tx);
            }
        }
        TEST_PRECISE.with(|on| on.set(false));
    }

    #[test]
    fn a_committed_delete_below_the_bound_is_reclaimable() {
        let manager = Arc::new(TransactionManager::in_memory());
        let deleter = manager.begin();
        manager.commit(deleter);

        // Nothing running, so the bound is past the deleter.
        let horizon = VersionHorizon::sample(&manager);
        assert!(horizon.oldest_active() > deleter);
        assert!(horizon.is_reclaimable(false, FROZEN_TX, deleter));
    }

    #[test]
    fn an_older_running_transaction_holds_the_version() {
        let manager = Arc::new(TransactionManager::in_memory());
        // Begins first, so its id is below the deleter's and it may still be
        // able to see the version.
        let reader = manager.begin();
        let deleter = manager.begin();
        manager.commit(deleter);

        let horizon = VersionHorizon::sample(&manager);
        assert_eq!(horizon.oldest_active(), reader);
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, deleter),
            "freed a version an older transaction can still see"
        );

        // Once it finishes, the bound moves past the deleter.
        manager.commit(reader);
        let horizon = VersionHorizon::sample(&manager);
        assert!(horizon.is_reclaimable(false, FROZEN_TX, deleter));
    }

    #[test]
    fn an_uncommitted_or_aborted_delete_reclaims_nothing() {
        let manager = Arc::new(TransactionManager::in_memory());

        let in_progress = manager.begin();
        let horizon = VersionHorizon::sample(&manager);
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, in_progress),
            "freed a version whose delete has not committed"
        );

        // An aborted delete did not happen: the row is still live, and treating
        // the abort as a delete would discard a row nobody removed.
        let aborted = manager.begin();
        manager.abort(aborted);
        manager.commit(in_progress);
        let horizon = VersionHorizon::sample(&manager);
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, aborted),
            "an aborted DELETE reclaimed the row it failed to delete"
        );
    }

    #[test]
    fn a_horizon_taken_from_a_readers_visibility_can_still_find_rows_dead() {
        // The scan gate is only as good as this: if `for_visibility` handed back
        // an unversioned horizon for a versioned reader, `is_reclaimable` would
        // reduce to the `deleted` flag — which under MVCC is never set — and the
        // gate would be a silent no-op that looks completely correct at the call
        // site. That is the failure this pins.
        let manager = Arc::new(TransactionManager::in_memory());
        let writer = manager.begin();
        manager.commit(writer);
        let deleter = manager.begin();
        manager.commit(deleter);

        let reader = manager.begin();
        let visibility = Visibility::for_snapshot(manager.snapshot(reader), manager.clone());
        let horizon = VersionHorizon::for_visibility(&visibility);
        assert!(
            horizon.is_reclaimable(false, writer, deleter),
            "a reader's horizon could not tell a committed delete was dead, so the \
             scan gate would never fire"
        );

        // And `All` must stay inert: it is the rule vacuum's own scan uses and a
        // database with no manager at all, where nothing can be known to be dead.
        let horizon = VersionHorizon::for_visibility(&Visibility::All);
        assert!(
            !horizon.is_reclaimable(false, writer, deleter),
            "an unversioned horizon claimed to know a row was dead"
        );
        assert!(
            horizon.is_reclaimable(true, writer, NO_TX),
            "the tombstone flag stopped meaning what it means without a manager"
        );
    }

    #[test]
    fn a_row_whose_insert_aborted_is_reclaimed() {
        let manager = Arc::new(TransactionManager::in_memory());

        // A rolled-back `INSERT`: the bytes and the pointer are durably on
        // disk, stamped with a transaction that then aborted. Nothing has
        // deleted the row, so `deleted` is false and `xmax` is `NO_TX` — the
        // two fields reclamation used to consult both say "live".
        let inserter = manager.begin();
        manager.abort(inserter);
        let horizon = VersionHorizon::sample(&manager);
        assert!(
            horizon.is_reclaimable(false, inserter, NO_TX),
            "a rolled-back INSERT leaked its row forever"
        );

        // Still running is not aborted: the transaction may yet commit, and
        // freeing its row underneath it would lose a committed write.
        let running = manager.begin();
        let horizon = VersionHorizon::sample(&manager);
        assert!(
            !horizon.is_reclaimable(false, running, NO_TX),
            "freed a row whose INSERT had not finished"
        );

        // And an open reader does not protect it. Unlike a dead-but-once-live
        // version, a row from an aborted insert was never visible to *any*
        // snapshot, so there is no snapshot to wait out.
        let reader = manager.begin();
        let horizon = VersionHorizon::sample(&manager);
        assert!(
            horizon.is_reclaimable(false, inserter, NO_TX),
            "held an aborted INSERT for a reader that could never see it"
        );
        manager.commit(reader);
        manager.commit(running);
    }

    #[test]
    fn the_sentinel_transactions_are_never_read_as_aborted() {
        // `NO_TX` and `FROZEN_TX` are not transactions to ask about — they mean
        // "older than versioning". Asking anyway is actively dangerous: on a
        // status log with no bits yet, `outcome(NO_TX)` reads off the end of
        // the bitmap and reports `Aborted`, which would hand every live
        // pre-versioning row to reclamation at once.
        //
        // A manager that has never begun a transaction is exactly the state a
        // table is in the moment versioning is switched on, so this is the
        // first sweep after `enable_versioning`, not a corner.
        let manager = Arc::new(TransactionManager::in_memory());
        assert_eq!(
            manager.outcome(NO_TX),
            TxOutcome::Aborted,
            "the hazard this guards has changed shape; re-check the guard"
        );

        let horizon = VersionHorizon::sample(&manager);
        assert!(
            !horizon.is_reclaimable(false, NO_TX, NO_TX),
            "reclaimed a live row that predates versioning"
        );
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, NO_TX),
            "reclaimed a live frozen row"
        );
    }

    #[test]
    fn a_row_that_predates_versioning_is_reclaimable_when_marked() {
        let manager = Arc::new(TransactionManager::in_memory());
        let _running = manager.begin();
        let horizon = VersionHorizon::sample(&manager);

        // No `xmax`: nothing running can hold a snapshot older than versioning
        // itself, so the flag still means what it always did.
        assert!(horizon.is_reclaimable(true, FROZEN_TX, NO_TX));
        assert!(!horizon.is_reclaimable(false, FROZEN_TX, NO_TX));
        // And a frozen `xmin` is not an `xmax` — it says nothing about death.
        assert!(!horizon.is_reclaimable(false, FROZEN_TX, NO_TX));
    }

    /// The flag decides before the stamps: a slot a compaction moved a row out
    /// of may carry that row's, and it names bytes that belong to the row.
    #[test]
    fn an_emptied_slot_is_dead_whatever_its_stamps_say() {
        let manager = Arc::new(TransactionManager::in_memory());
        let reader = manager.begin();
        let _held = manager.snapshot_now(reader);
        let aborted = manager.begin();
        manager.abort(aborted);
        let committed = manager.begin();
        manager.commit(committed);
        let running = manager.begin();
        let horizon = VersionHorizon::sample(&manager);
        for xmax in [aborted, committed, running] {
            assert!(!horizon.is_reclaimable(false, FROZEN_TX, xmax), "a row was freed under xmax {xmax}");
            assert!(horizon.is_reclaimable(true, FROZEN_TX, xmax), "an empty slot is a row under xmax {xmax}");
        }
    }

    /// Two rows over the same bytes cannot be packed in place, and are refused
    /// in every build; rows that only touch, or leave gaps, are packed.
    #[test]
    fn overlapping_rows_are_not_planned() {
        let record = |slot: u64, position: u64, length: u32| {
            let mut pointer = RowPointer::from_slice_unknown(&vec![0u8; ROW_POINTER_RECORD_LEN]);
            pointer.position = position;
            pointer.length = length.into();
            LiveRecord { slot, pointer }
        };
        let (moves, len) = plan_row_moves(&[record(0, 40, 10), record(1, 0, 10), record(2, 10, 10)]).expect("a plan");
        assert_eq!((moves, len), (vec![(0, 20)], 30));
        assert!(plan_row_moves(&[record(0, 0, 10), record(1, 0, 10)]).is_err());
        assert!(plan_row_moves(&[record(0, 0, 10), record(1, 9, 10)]).is_err());
        // Also with free space before them, where each would still move down.
        assert!(plan_row_moves(&[record(0, 100, 10), record(1, 109, 10)]).is_err());
    }

    /// Only records without a creator, and only where their bytes are another
    /// record's too.
    #[test]
    fn a_record_without_a_creator_on_anothers_bytes_is_found() {
        let record = |slot: u64, xmin: TxId, position: u64, length: u32| {
            let mut pointer = RowPointer::from_slice_unknown(&vec![0u8; ROW_POINTER_RECORD_LEN]);
            pointer.position = position;
            pointer.length = length.into();
            pointer.xmin = xmin;
            LiveRecord { slot, pointer }
        };
        let live = [
            record(0, 7, 0, 10),
            record(1, NO_TX, 5, 10), // begins inside slot 0's row
            record(2, NO_TX, 20, 10), // its own bytes
            record(3, NO_TX, 38, 10), // runs into slot 4's row
            record(4, 7, 40, 10),
            record(5, 7, 45, 10), // damage, not ours to drop
        ];
        assert_eq!(without_creator_on_others_bytes(&live), vec![1, 3]);
    }

    #[test]
    fn the_bound_is_taken_once_and_does_not_drift() {
        let manager = Arc::new(TransactionManager::in_memory());
        let reader = manager.begin();
        let deleter = manager.begin();
        manager.commit(deleter);

        // Sampled while the reader is still running.
        let horizon = VersionHorizon::sample(&manager);
        assert!(!horizon.is_reclaimable(false, FROZEN_TX, deleter));

        // The reader finishing mid-sweep must not change what this sweep
        // decided: a horizon is a snapshot of the bound, not a live view.
        manager.commit(reader);
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, deleter),
            "the horizon tracked the bound instead of holding it"
        );
    }

    #[test]
    fn epochs_report_the_oldest_running_read() {
        let reg = Arc::new(ReaderRegistry::new());
        let barrier_before = reg.barrier();
        let first = reg.enter();
        let second = reg.enter();
        assert!(!reg.drained_past(reg.barrier()));
        assert_eq!(reg.oldest_active(), Some(barrier_before));
        drop(first);
        assert_eq!(reg.oldest_active(), Some(barrier_before + 1));
        drop(second);
        assert!(reg.drained_past(reg.barrier()));
    }

    #[test]
    fn a_read_started_after_the_barrier_does_not_block_publication() {
        let reg = Arc::new(ReaderRegistry::new());
        let barrier = reg.barrier();
        let _later = reg.enter();
        assert!(reg.drained_past(barrier));
    }

    #[test]
    fn an_inert_ticket_registers_nothing() {
        let reg = Arc::new(ReaderRegistry::new());
        let barrier = reg.barrier();
        let _t = ReadTicket::inert();
        assert!(reg.drained_past(barrier));
        assert_eq!(reg.oldest_active(), None);
    }

    #[test]
    fn the_sweep_threshold_scales_with_the_table_and_is_capped() {
        let config = VacuumConfig::default();
        assert_eq!(config.sweep_threshold(0), 50);
        assert_eq!(config.sweep_threshold(1_000), 100);
        assert_eq!(config.sweep_threshold(1_000_000), 50_050);
        // Ten million slots would be half a million at 5 %; the cap holds it
        // to a sweep per hundred thousand dead versions.
        assert_eq!(config.sweep_threshold(10_000_000), 100_000);
        let never_zero = VacuumConfig {
            sweep_threshold_base: 0,
            sweep_threshold_ratio: 0.0,
            ..Default::default()
        };
        assert_eq!(never_zero.sweep_threshold(5), 1);
    }

    #[test]
    fn coalescing_while_collecting_gives_the_same_bytes_as_merging_after() {
        // Generated extent streams: runs of adjacent extents (a bulk delete),
        // out-of-order ones (rows placed into reclaimed holes), duplicates and
        // overlaps, with enough of them to cross the periodic full merge.
        let mut rng = 0xD1B5_4A32_D192_ED03u64;
        let mut next = |bound: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % bound
        };
        for round in 0..40 {
            let n = if round % 4 == 0 { 200_000 } else { 2_000 };
            let mut stream = Vec::with_capacity(n);
            let mut cursor = 0u64;
            for _ in 0..n {
                let len = 1 + next(64);
                let start = match next(10) {
                    0..=5 => cursor,                 // adjacent
                    6 => cursor + next(32),          // small gap
                    7 => next(cursor.max(1)),        // out of order, earlier
                    8 => cursor.saturating_sub(next(16)), // overlap
                    _ => cursor + 1000 + next(5000), // far ahead
                };
                cursor = cursor.max(start + len);
                stream.push(e(start, len));
            }
            let mut collected = Vec::new();
            for extent in &stream {
                push_dead(&mut collected, *extent);
            }
            assert_eq!(
                merge_overlapping(collected),
                merge_overlapping(stream),
                "round {}",
                round
            );
        }
    }

    #[test]
    fn a_bulk_delete_collects_into_one_extent() {
        let mut dead = Vec::new();
        for i in 0..1_000_000u64 {
            push_dead(&mut dead, e(i * 40, 40));
        }
        assert_eq!(dead, vec![e(0, 40_000_000)]);
    }

    /// No more than `max` sweeps at once, and a queue drains worst-first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_scheduler_bounds_sweeps_and_takes_the_worst_table_first() {
        // One slot, so each grant waits for the previous holder to finish and
        // the order they record is the order they were granted in.
        let scheduler = std::sync::Arc::new(SweepScheduler::new(1));
        let alive = std::sync::Arc::new(AtomicBool::new(true));
        let order = std::sync::Arc::new(Mutex::new(Vec::new()));
        let concurrent = std::sync::Arc::new(AtomicUsize::new(0));
        let max_seen = std::sync::Arc::new(AtomicUsize::new(0));

        // One holds the slot first, so everything after queues.
        let first = scheduler.acquire(1.0, &alive).await.unwrap();
        let mut handles = Vec::new();
        for (i, priority) in [1.5f64, 9.0, 3.0, 1.0, 6.0, 9.0].into_iter().enumerate() {
            let (s, a, o, c, m) = (
                scheduler.clone(),
                alive.clone(),
                order.clone(),
                concurrent.clone(),
                max_seen.clone(),
            );
            handles.push(tokio::spawn(async move {
                let _permit = s.acquire(priority, &a).await.unwrap();
                let now = c.fetch_add(1, Ordering::SeqCst) + 1;
                m.fetch_max(now, Ordering::SeqCst);
                o.lock().push((priority, i));
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                c.fetch_sub(1, Ordering::SeqCst);
            }));
            // Arrival order is part of the tie-break, so make it definite: the
            // next waiter is not started until this one is in the queue.
            while scheduler.queued() < i + 1 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
        drop(first);
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(max_seen.load(Ordering::SeqCst), 1);
        assert_eq!(scheduler.peak(), 1);
        assert_eq!(scheduler.running(), 0);
        let order: Vec<(f64, usize)> = order.lock().clone();
        // Descending priority; the two 9.0s earlier arrival first.
        let priorities: Vec<f64> = order.iter().map(|(p, _)| *p).collect();
        assert_eq!(priorities, vec![9.0, 9.0, 6.0, 3.0, 1.5, 1.0], "{:?}", order);
        assert_eq!(order[0].1, 1, "ties go to the earlier arrival");
    }

    /// With more waiters than slots, no more than the bound ever sweep at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_scheduler_never_exceeds_its_bound() {
        let scheduler = std::sync::Arc::new(SweepScheduler::new(2));
        let alive = std::sync::Arc::new(AtomicBool::new(true));
        let concurrent = std::sync::Arc::new(AtomicUsize::new(0));
        let max_seen = std::sync::Arc::new(AtomicUsize::new(0));
        let handles: Vec<_> = (0..12)
            .map(|i| {
                let (s, a, c, m) = (
                    scheduler.clone(),
                    alive.clone(),
                    concurrent.clone(),
                    max_seen.clone(),
                );
                tokio::spawn(async move {
                    let _permit = s.acquire(i as f64, &a).await.unwrap();
                    let now = c.fetch_add(1, Ordering::SeqCst) + 1;
                    m.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    c.fetch_sub(1, Ordering::SeqCst);
                })
            })
            .collect();
        for h in handles {
            h.await.unwrap();
        }
        assert!(max_seen.load(Ordering::SeqCst) <= 2);
        assert!(scheduler.peak() <= 2);
        assert_eq!(scheduler.granted(), 12);
        assert_eq!(scheduler.running(), 0);
    }

    /// A service whose table is dropped while it waits leaves the queue, and
    /// its slot — if it was handed one meanwhile — goes to the next waiter.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_tables_wait_leaves_the_queue() {
        let scheduler = std::sync::Arc::new(SweepScheduler::new(1));
        let alive = AtomicBool::new(true);
        let held = scheduler.acquire(1.0, &alive).await.unwrap();
        let dead = std::sync::Arc::new(AtomicBool::new(true));
        let (s, d) = (scheduler.clone(), dead.clone());
        let waiter = tokio::spawn(async move { s.acquire(5.0, &d).await.is_some() });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        dead.store(false, Ordering::Release);
        assert!(!waiter.await.unwrap(), "a stopped service gets no permit");
        drop(held);
        assert_eq!(scheduler.running(), 0);
        assert!(scheduler.acquire(1.0, &alive).await.is_some());
    }

    /// The ordering in `vacuum-frees-visible-versions`: the deleter begins,
    /// the reader begins and snapshots while the deleter runs, the deleter
    /// commits. The reader's snapshot still sees the version; the horizon must
    /// not call it reclaimable until that snapshot is gone.
    #[test]
    fn a_version_an_open_snapshot_sees_is_not_reclaimable() {
        let m = Arc::new(TransactionManager::in_memory());
        let deleter = m.begin();
        let reader = m.begin();
        let snapshot = m.snapshot(reader);
        m.commit(deleter);
        assert!(deleter < m.oldest_active(), "the deleter has retired");
        assert!(
            snapshot.sees(FROZEN_TX, deleter, &|id| m.outcome(id)),
            "the reader's snapshot still sees the version"
        );

        let horizon = VersionHorizon::sample(&m);
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, deleter),
            "reclaimable while an open snapshot sees it (horizon {:?})",
            horizon
        );
        // A plain statement's snapshot outside any transaction pins it too —
        // it is in no running set, so `oldest_active` never knew of it.
        let plain = m.snapshot(NO_TX);
        drop(snapshot);
        m.commit(reader);
        let later = m.begin();
        let stamped_after = later;
        m.commit(later);
        let horizon = VersionHorizon::sample(&m);
        assert!(
            !horizon.is_reclaimable(false, FROZEN_TX, stamped_after),
            "a delete after the plain snapshot was taken is visible to it"
        );
        drop(plain);
        // Every snapshot gone: now it is reclaimable.
        let horizon = VersionHorizon::sample(&m);
        assert!(horizon.is_reclaimable(false, FROZEN_TX, deleter));
        assert!(horizon.is_reclaimable(false, FROZEN_TX, stamped_after));
        assert_eq!(m.live_snapshots(), 0);
    }

    /// The horizon a scan samples never moves backwards, which the sweep's
    /// `cleared_below` bookkeeping relies on.
    #[test]
    fn the_horizon_never_moves_backwards() {
        let m = Arc::new(TransactionManager::in_memory());
        let mut last = 0;
        let mut held: Vec<crate::core::mvcc::transaction::Snapshot> = Vec::new();
        let mut running: Vec<TxId> = Vec::new();
        let mut rng = 0x1234_5678_9ABC_DEF1u64;
        for _ in 0..20_000 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            match rng % 6 {
                0 | 1 => running.push(m.begin()),
                2 if !running.is_empty() => {
                    let tx = running.remove((rng as usize / 7) % running.len());
                    m.commit(tx);
                }
                3 => held.push(m.snapshot(running.last().copied().unwrap_or(NO_TX))),
                4 if !held.is_empty() => {
                    held.remove((rng as usize / 11) % held.len());
                }
                _ => {}
            }
            let now = VersionHorizon::sample(&m).oldest_active();
            assert!(now >= last, "horizon went from {} back to {}", last, now);
            last = now;
        }
    }
}

#[cfg(test)]
mod aborted_insert_tests {
    use super::*;

    /// An insert that rolls back handed out its ids: the unswept live
    /// estimate (`pg_stat_user_tables.n_live_tup`) takes its rows off, as it
    /// does a delete's. Was 1,698 live for 1,100 rows after rolled-back
    /// batches.
    #[test]
    fn rolled_back_inserts_are_counted_apart() {
        let manager = std::sync::Arc::new(TransactionManager::new(crate::core::mvcc::status::StatusLog::in_memory_with(true)));
        let stats = VacuumStats::default();
        stats.attach(manager.clone());
        let (kept, undone) = (manager.begin(), manager.begin());
        stats.note_inserted(kept, 5);
        stats.note_inserted(undone, 3);
        manager.commit(kept);
        manager.abort(undone);
        stats.settle();
        assert_eq!(stats.inserted_rows.load(Ordering::Acquire), 5);
        assert_eq!(stats.aborted_inserted_rows.load(Ordering::Acquire), 3);
        assert_eq!(stats.deleted_rows.load(Ordering::Acquire), 0);
    }
}

#[cfg(test)]
mod push_run_tests {
    use super::push_run;

    fn runs_of(slots: &[u64]) -> Vec<(u64, u64)> {
        let mut runs = Vec::new();
        for &s in slots {
            push_run(&mut runs, s);
        }
        runs
    }

    #[test]
    fn only_adjacent_slots_merge() {
        assert_eq!(runs_of(&[]), vec![]);
        assert_eq!(runs_of(&[7]), vec![(7, 1)]);
        assert_eq!(runs_of(&[0, 1, 2]), vec![(0, 3)]);
        assert_eq!(
            runs_of(&[10, 12, 13, 14, 40]),
            vec![(10, 1), (12, 3), (40, 1)],
            "a run spanned a gap, which clears the live slots inside it"
        );
        assert_eq!(runs_of(&[5, 7, 9]), vec![(5, 1), (7, 1), (9, 1)]);
    }
}

#[cfg(test)]
mod sweep_scheduler_tests {
    use super::*;
    use futures::FutureExt;

    /// A waiter handed the slot and then dropped before it ran gives the
    /// slot on. It kept it: one slot fewer for good, and with them all lost
    /// no sweep anywhere ever ran again.
    #[tokio::test]
    async fn a_waiter_dropped_after_its_grant_gives_the_slot_back() {
        let scheduler = SweepScheduler::new(1);
        let alive = AtomicBool::new(true);
        let held = scheduler.acquire(1.0, &alive).await.expect("the free slot");
        let mut waiter = Box::pin(scheduler.acquire(1.0, &alive));
        assert!((&mut waiter).now_or_never().is_none(), "queued behind the holder");
        assert_eq!(scheduler.queued(), 1);
        drop(held); // granted to the waiter, which has not run since
        assert_eq!(scheduler.running(), 1);
        drop(waiter);
        assert_eq!(scheduler.running(), 0, "the slot granted to a dropped waiter was lost");
        // And the next one gets it.
        let next = scheduler.acquire(1.0, &alive).now_or_never();
        assert!(matches!(next, Some(Some(_))));
    }

    /// A waiter dropped while still queued leaves the queue.
    #[tokio::test]
    async fn a_waiter_dropped_while_queued_leaves_the_queue() {
        let scheduler = SweepScheduler::new(1);
        let alive = AtomicBool::new(true);
        let held = scheduler.acquire(1.0, &alive).await.expect("the free slot");
        let mut waiter = Box::pin(scheduler.acquire(1.0, &alive));
        assert!((&mut waiter).now_or_never().is_none());
        drop(waiter);
        assert_eq!(scheduler.queued(), 0);
        drop(held);
        assert_eq!(scheduler.running(), 0);
    }
}
