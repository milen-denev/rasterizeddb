//! A table's side of seal and publish (docs/persistent-indexes.md §3,
//! slice B13): what [`crate::core::index_store::seal`] needs of one open
//! instance ([`SealParts`]), the seal entry point, retirement's seal cancel,
//! and the idle checkpoint's watcher.
//!
//! The parts are built once per instance in `Table::assemble`, before the
//! `Table` exists, so the idle watcher (a task of the instance, like the
//! filter's and vacuum's) can seal without the `Table`; every part is a
//! shared handle the instance holds too.

use std::io;
use std::path::PathBuf;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use cacheguard::CacheGuard;
use rclite::Arc;

use super::{Table, TableData};
use crate::core::filter::TableFilters;
use crate::core::index::{Method, TableIndexes};
use crate::core::index_store::file_gate::{FileGate, blocking};
use crate::core::index_store::gate::{Proof, WriteTicket};
use crate::core::index_store::gate_word::{GateState, SealKind, Word};
use crate::core::index_store::identity::{Identity, VersionTuple};
use crate::core::index_store::load;
use crate::core::index_store::seal::{self, SealOutcome, SealTarget};
use crate::core::index_store::seal_queue::SealCost;
use crate::core::index_store::kv_snapshot::{self, KvIdentity};
use crate::core::index_store::snapshot::SectionKind;
use crate::core::index_store::snapshot_file::{Kept, PIECE, SectionSink};
use crate::core::mvcc::TransactionManager;
use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
use crate::core::storage_providers::traits::StorageIO;

/// What a seal reads of one open instance: its file set's gate, its
/// providers, its structures and how ready they are.
pub(crate) struct SealParts<S: StorageIO> {
    /// The physical name, for logs.
    pub(super) name: String,
    pub(super) gate: StdArc<FileGate>,
    pub(super) io_pointers: Arc<S>,
    pub(super) io_rows: Arc<S>,
    /// A plain table's own schema and sequence files, landed with the rest;
    /// a partition's are the logical table's and attach to no word.
    pub(super) own: Option<(Arc<S>, Arc<S>)>,
    pub(super) filters: Option<StdArc<TableFilters>>,
    pub(super) indexes: Option<StdArc<TableIndexes>>,
    pub(super) filters_ready: StdArc<CacheGuard<AtomicBool>>,
    pub(super) versions: StdArc<ArcSwapOption<TransactionManager>>,
    pub(super) incarnation: u128,
    /// `index::shape_of(&schema)` at open (C6).
    pub(super) shape_hash: u64,
    /// Vacuum's clear horizon, which the FILTER section records (§2, B14).
    pub(super) cleared_below: StdArc<CacheGuard<AtomicU64>>,
    /// `<stem>_flt.db` may be another table's rows (a legacy pair, P19):
    /// the evidence row of §4 cannot be read, so no snapshot is taken.
    pub(super) legacy_flt: bool,
    /// `outcome_revocations()` at open (N26).
    pub(super) revocations_at_open: u64,
    /// Set by [`Table::retire`]: a retired instance never snapshots.
    pub(super) retired: AtomicBool,
    /// Set when the instance is dropped: a load of its indexes still queued
    /// leaves the queue (`load::closed`).
    pub(super) closed: StdArc<AtomicBool>,
    /// Whether the snapshot this instance stands on holds its INDEX
    /// sections: set by a load of them, and by a capture that wrote them
    /// (B17). A seal asks it before "already clean" (§3 rule 2).
    pub(super) index_sections: StdArc<AtomicBool>,
    /// Whether the snapshot the marker log's last `CLEAN` names is one this
    /// instance loaded (its proof passed at open) or published: what a stop
    /// may keep instead of writing a new one (`seal::kept_base`).
    pub(super) stands_on_snapshot: AtomicBool,
    /// How the indexes came to be at open (`index_store::load::Origin`).
    pub(super) index_origin: StdArc<AtomicU8>,
    /// Whether the rows and pointers are key/value files, sealed by
    /// [`SealParts::seal_on_store`] (docs/kv-partitions.md §2).
    pub(super) on_store: bool,
    /// The store states the snapshot this instance stands on recorded: the
    /// one its open loaded, or its last seal wrote. A seal finding the
    /// files still in them, with the sections it would write in that
    /// snapshot, has nothing to write.
    pub(super) kv_sealed: parking_lot::Mutex<Option<crate::core::index_store::kv_snapshot::KvIdentity>>,
}

impl<S: StorageIO> SealParts<S> {
    fn dir(&self) -> Option<PathBuf> {
        self.gate.dir().map(|d| d.to_path_buf())
    }

    /// Whether a structure is unready only for now: an index building, the
    /// filter backfilling, a renumbering running. Not a filter left with
    /// an unindexed prefix, which nothing completes.
    fn structures_settling(&self) -> bool {
        self.indexes.as_ref().is_some_and(|ix| !ix.is_ready())
            || self.filters.as_ref().is_some_and(|f| {
                !self.filters_ready.load(Ordering::Acquire) || crate::core::filter::renumbering(f.renumber_epoch())
            })
    }

    /// §3 step 3's checks of the structures themselves: the indexes and the
    /// filter complete and current. Shared by a file set's seal and a
    /// key/value table's.
    fn structures_unready(&self) -> Option<String> {
        if let Some(ix) = &self.indexes
            && !ix.is_ready()
        {
            return Some("an index is not ready (building, or demoted by a renumbering)".into());
        }
        if let Some(f) = &self.filters {
            if !self.filters_ready.load(Ordering::Acquire) {
                return Some("the filter is still backfilling".into());
            }
            if crate::core::filter::renumbering(f.renumber_epoch()) {
                return Some("a renumbering is running".into());
            }
            if !f.is_complete() {
                return Some(
                    "the filter has an unindexed prefix (demoted by a failed renumbering, or \
                     filter.backfill_on_open = off)"
                        .into(),
                );
            }
        }
        None
    }

    /// Both files' states once settled (`kv_settled_state`), `None` when
    /// either is not.
    async fn settled_on_store(&self) -> io::Result<Option<KvIdentity>> {
        let Some(pointers) = self.io_pointers.kv_settled_state().await? else {
            return Ok(None);
        };
        let Some(rows) = self.io_rows.kv_settled_state().await? else {
            return Ok(None);
        };
        Ok(Some(KvIdentity { pointers, rows }))
    }

    /// The outcomes the structures were built under, durable: what §3 step
    /// 4's barrier does for a file set, without the directory's log a
    /// key/value table has none of. A version the structures dropped as
    /// dead must stay dead after a crash.
    fn outcomes_barrier(&self) -> io::Result<()> {
        if let Some(tm) = self.versions.load_full() {
            tm.flush()?;
            if let Some(root) = tm.status_wal() {
                root.sync_issued()?;
            }
        }
        Ok(())
    }

    /// Seals a key/value table (docs/kv-partitions.md §2): both files
    /// settled, the sections captured, the outcomes made durable, both
    /// files settled again in the same states, and the snapshot stored as
    /// the rows file's sidecar. The two reads bracket the capture: a write
    /// to either file that started before the first is an open
    /// transaction there (not settled), one that ended between them stored
    /// a batch (a state moved), and one still running at the second is not
    /// settled; any of them abandons the seal, so the sections describe the
    /// bytes those states recover. The caller holds the instance's
    /// maintenance, so no vacuum changes the structures without a write.
    /// A mandatory seal (shutdown's, `rdb_index_checkpoint`'s) tries again
    /// while the files are busy, under `seal_timeout`, as a file set's seal
    /// waits for its tickets: the store's service compacts a file in the
    /// background, and an attempt that overlaps a compaction is abandoned.
    /// An optional one gives up at once.
    pub(super) async fn seal_on_store(&self, kind: SealKind) -> SealOutcome {
        use crate::core::index_store::seal::{Skip, settings};
        let deadline = tokio::time::Instant::now() + settings::seal_timeout();
        loop {
            match self.seal_on_store_once().await {
                SealOutcome::Skipped(Skip::Busy) if kind == SealKind::Mandatory => {
                    if tokio::time::Instant::now() >= deadline {
                        return SealOutcome::Skipped(Skip::Timeout);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                outcome => return outcome,
            }
        }
    }

    async fn seal_on_store_once(&self) -> SealOutcome {
        use crate::core::index_store::seal::Skip;
        if self.retired() {
            return SealOutcome::Skipped(Skip::Retired);
        }
        self.settle().await;
        if let Some(why) = self.structures_unready() {
            return SealOutcome::Skipped(Skip::Ineligible(why));
        }
        if self.revoked_since_open() {
            return SealOutcome::Skipped(Skip::Revoked);
        }
        let before = match self.settled_on_store().await {
            Ok(Some(states)) => states,
            Ok(None) => return SealOutcome::Skipped(Skip::Busy),
            Err(e) => return SealOutcome::Failed(e),
        };
        if *self.kv_sealed.lock() == Some(before) && self.snapshot_current() {
            return SealOutcome::AlreadyClean;
        }
        // Kept in memory: the store takes the snapshot as one value.
        let mut kept = Kept::default();
        let mut identity = match self.capture(&mut kept).await {
            Ok(c) => c,
            Err(e) => return SealOutcome::Failed(e),
        };
        if let Err(e) = self.outcomes_barrier() {
            return SealOutcome::Failed(e);
        }
        match self.settled_on_store().await {
            Ok(Some(after)) if after == before => {}
            Ok(_) => return SealOutcome::Skipped(Skip::Busy),
            Err(e) => return SealOutcome::Failed(e),
        }
        if identity.pointers_len != before.pointers.len || identity.rows_len != before.rows.len {
            return SealOutcome::Skipped(Skip::Busy);
        }
        identity.slot_epoch = 0;
        let bytes = kv_snapshot::encode(&before, &crate::core::index_store::snapshot::encode(identity, &kept.slices()));
        drop(kept);
        if let Err(e) = self.io_rows.kv_write_sidecar(bytes).await {
            log::warn!("index snapshot of {} on its key/value store failed: {e}", self.name);
            return SealOutcome::Failed(e);
        }
        *self.kv_sealed.lock() = Some(before);
        SealOutcome::Published
    }

    /// The identity of files of these lengths (§4).
    fn identity(&self, pointers_len: u64, rows_len: u64) -> Identity {
        Identity {
            incarnation: self.incarnation,
            slot_epoch: self.gate.slot_epoch(),
            n_slots: pointers_len / ROW_POINTER_RECORD_LEN as u64,
            pointers_len,
            rows_len,
            versions: VersionTuple::current(crate::core::filter::persist::FORMAT_VER),
            shape_hash: self.shape_hash,
            filter_config_hash: self.filters.as_ref().map_or(0, |f| f.config_hash()),
        }
    }

    /// Whether a seal of this instance writes INDEX sections now (B17).
    fn captures_indexes(&self) -> bool {
        self.indexes
            .as_ref()
            .is_some_and(|ix| load::captures(ix, load::settings::index_storage_of(self.gate.dir(), &self.name)))
    }
}

impl<S: StorageIO> SealTarget for SealParts<S> {
    fn gate(&self) -> &StdArc<FileGate> {
        &self.gate
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    async fn settle(&self) {
        self.gate.loads().settled().await;
    }

    fn snapshot_current(&self) -> bool {
        !self.captures_indexes() || self.index_sections.load(Ordering::Acquire)
    }

    fn stands_on_snapshot(&self) -> bool {
        self.stands_on_snapshot.load(Ordering::Acquire)
    }

    fn note_published(&self) {
        self.stands_on_snapshot.store(true, Ordering::Release);
    }

    async fn identity_now(&self) -> Identity {
        self.identity(self.io_pointers.get_len().await, self.io_rows.get_len().await)
    }

    fn index_sections_now(&self) -> usize {
        match &self.indexes {
            Some(ix) if self.captures_indexes() => load::section_count(ix),
            _ => 0,
        }
    }

    async fn before_seal(&self, ticket: &WriteTicket) {
        // The filter's checkpoint bookkeeping, reset under the seal's
        // transient ticket: §3 step 7 resets it on publish, but nothing may
        // hold a ticket once `CLEAN` is written, and only the retired
        // `_flt.db` checkpoint ever read it (B14).
        if let Some(f) = &self.filters {
            f.mark_checkpointed(Proof::from(ticket));
        }
    }

    async fn land_staged(&self) -> io::Result<()> {
        self.io_pointers.land_staged().await?;
        self.io_rows.land_staged().await?;
        if let Some((schema, ids)) = &self.own {
            schema.land_staged().await?;
            ids.land_staged().await?;
        }
        Ok(())
    }

    fn ineligible(&self) -> Option<String> {
        if self.legacy_flt {
            return Some(format!(
                "{}_flt.db may be another table's rows, so the evidence a snapshot needs cannot be read",
                self.name
            ));
        }
        if !self.gate.epoch_proven() {
            return Some("rdb.ixe could not be read, so no slot epoch is proven".into());
        }
        if let Some(why) = self.structures_unready() {
            return Some(why);
        }
        let dir = self.dir()?;
        let dir = dir.to_string_lossy();
        if crate::core::bulk_load::is_active(&dir) {
            return Some("the directory is in bulk-load mode (unlogged writes)".into());
        }
        if crate::core::wal::wal_for(&dir).is_none() {
            return Some("the directory has no write-ahead log (wal_enabled = false)".into());
        }
        None
    }

    fn revoked_since_open(&self) -> bool {
        match self.versions.load_full() {
            // Its own database's log: a revocation in another database's
            // cannot make a version of this one visible again.
            Some(tm) => tm.status().revoked_since(self.revocations_at_open),
            // Unversioned, nothing decided on an outcome here; the
            // process-wide count, conservatively, as before.
            None => crate::core::mvcc::status::outcome_revocations() != self.revocations_at_open,
        }
    }

    fn barrier(&self) -> io::Result<()> {
        let dir = self.dir().unwrap_or_default();
        seal::failpoint_at("barrier_root_sync_fails", &dir)?;
        if let Some(tm) = self.versions.load_full() {
            // Stage outcomes; the root sync below makes them durable, poison
            // checked first.
            tm.flush()?;
            if let Some(root) = tm.status_wal() {
                root.sync_issued()?;
            }
        }
        seal::failpoint_at("barrier_dir_sync_fails", &dir)?;
        if let Some(own) = crate::core::wal::wal_for(&dir.to_string_lossy()) {
            own.sync_issued()?;
        }
        Ok(())
    }

    fn root_dir(&self) -> Option<PathBuf> {
        let tm = self.versions.load_full()?;
        let wal = tm.status_wal()?;
        wal.path().parent().map(|p| p.to_path_buf())
    }

    async fn capture(&self, sink: &mut dyn SectionSink) -> io::Result<Identity> {
        let pointers_len = self.io_pointers.get_len().await;
        let rows_len = self.io_rows.get_len().await;
        let identity = self.identity(pointers_len, rows_len);
        // The INDEX sections (B17), one per B-tree, hash and path index, in
        // `for_schema` order; none for a table with a gin index. Decided
        // once: the setting may change meanwhile.
        let indexes = self.indexes.as_ref().filter(|_| self.captures_indexes());
        let filters = self.filters.as_ref();
        sink.expect(filters.is_some() as usize + indexes.map_or(0, |ix| load::section_count(ix)))?;
        if let Some(f) = filters {
            let image = f.sealed_image(identity.n_slots, self.cleared_below.load(Ordering::Acquire));
            blocking(|| sink.whole(SectionKind::Filter, 0, &image))?;
        }
        if let Some(ix) = indexes
            && !load::capture_sections(ix, &self.gate, sink)?
        {
            return Err(io::Error::other("the capture was cancelled"));
        }
        // Read by the next "already clean" only after this seal published;
        // a seal that fails after it leaves the word unvouched, which asks
        // nothing of this.
        self.index_sections.store(indexes.is_some(), Ordering::Release);
        Ok(identity)
    }
}

impl<S: StorageIO> Table<S> {
    /// How this instance's indexes came to be at open (B17).
    pub fn index_origin(&self) -> load::Origin {
        match self.data() {
            Ok(d) => load::Origin::of(d.seal.index_origin.load(Ordering::Acquire)),
            Err(_) => load::Origin::Pending,
        }
    }

    /// Waits for a load of the snapshot's INDEX sections in flight, if any
    /// (B17); after it, the indexes are ready, or a build from rows runs.
    pub async fn index_load_settled(&self) {
        // Someone waits for it: ahead of the loads nobody waits for.
        self.gate.loads().bump();
        self.gate.loads().settled().await;
    }
}

impl<S: StorageIO> TableData<S> {
    /// The parts a seal of this instance reads.
    pub(crate) fn seal_parts(&self) -> &StdArc<SealParts<S>> {
        &self.seal
    }
}

impl<S: StorageIO> Table<S> {
    /// Seals and publishes this table's file set (§3): `Optional` for the
    /// idle checkpoint, `Mandatory` for shutdown and `rdb_index_checkpoint`.
    /// A partition shell has no file set and is excluded.
    pub async fn seal_snapshot(&self, kind: SealKind) -> SealOutcome {
        // A mandatory seal (`rdb_index_checkpoint`) meeting a filter still
        // backfilling, or an index still building, waits for them under
        // `seal_timeout` rather than skipping the table: skipped, its next
        // open rebuilds. Only while maintenance runs, which is what finishes
        // them; shutdown waits before it stops it (`seal_for_shutdown`).
        if kind == SealKind::Mandatory {
            let until = tokio::time::Instant::now() + crate::core::index_store::seal::settings::seal_timeout();
            self.await_sealable(until).await;
        }
        match self.data() {
            // A key/value table (docs/kv-partitions.md §2), under the
            // instance's maintenance: no vacuum sweep between its two reads.
            Ok(d) if d.seal_parts().on_store => {
                let _tick = self.maintenance_tick.lock().await;
                d.seal_parts().seal_on_store(kind).await
            }
            Ok(d) => seal::seal(&**d.seal_parts(), kind).await,
            Err(_) => SealOutcome::Excluded,
        }
    }

    /// A stop's first question of each file set: `Some` when its last
    /// snapshot stands, with a tail short enough for the next open to index
    /// (`seal::kept_base`). Never for a key/value table, whose snapshot
    /// names the exact states of its files.
    pub(crate) async fn keep_snapshot_at_stop(&self) -> Option<SealOutcome> {
        let parts = self.data().ok()?.seal_parts();
        if parts.on_store {
            return None;
        }
        seal::kept_base(&**parts).await.map(|tail| SealOutcome::BaseKept { tail })
    }

    /// Whether a stop now would find nothing to write for this file set, as
    /// far as can be told without holding up its writers: its snapshot is
    /// current, or its tail is short (`seal::base_tail`).
    pub(crate) async fn snapshot_stands(&self) -> bool {
        let Ok(d) = self.data() else { return true };
        let parts = d.seal_parts();
        if parts.on_store {
            return match parts.settled_on_store().await {
                Ok(Some(states)) => *parts.kv_sealed.lock() == Some(states) && parts.snapshot_current(),
                _ => false,
            };
        }
        // Nothing is ever written for it (P33).
        if !parts.gate.has_files() {
            return true;
        }
        if parts.gate.state() == GateState::Clean && parts.gate.vouched() && parts.snapshot_current() {
            return true;
        }
        match seal::base_tail(&**parts).await {
            Some(tail) => seal::settings::delta_stop() && seal::short_tail(tail, parts.identity_now().await.n_slots),
            None => false,
        }
    }

    /// One try at a snapshot while the table is in use: a mandatory one
    /// holds up its writers, and waits for those under way at most
    /// `patience`. For the prepare before a restart (`crate::prepare`).
    pub(crate) async fn seal_in_use(&self, kind: SealKind, patience: Duration) -> SealOutcome {
        match self.data() {
            Ok(d) if d.seal_parts().on_store => {
                let _tick = self.maintenance_tick.lock().await;
                d.seal_parts().seal_on_store(SealKind::Optional).await
            }
            Ok(d) => seal::seal_within(&**d.seal_parts(), kind, patience).await,
            Err(_) => SealOutcome::Excluded,
        }
    }

    /// Whether an index is still being built, or the filter filled.
    pub(crate) fn is_settling(&self) -> bool {
        self.data().is_ok_and(|d| d.seal_parts().structures_settling())
    }

    /// Waits, until `until`, for this instance's indexes and filter to
    /// settle (`SealParts::structures_settling`), while its maintenance
    /// runs: a filter backfill and an index build finish there. Returns at
    /// once once maintenance stopped, since nothing would finish them, and
    /// for a table with nothing to seal.
    pub async fn await_sealable(&self, until: tokio::time::Instant) {
        let parts = match self.data() {
            Ok(d) => StdArc::clone(d.seal_parts()),
            Err(_) => return,
        };
        while parts.structures_settling()
            && self.maintenance_alive.load(Ordering::Acquire)
            && tokio::time::Instant::now() < until
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Stops this instance's background writers for shutdown (§3
    /// Shutdown, P30): vacuum, the filter's backfill, the idle watcher and the providers' background landing, joining any vacuum
    /// work in flight. Unlike [`Table::retire`] the instance may still be
    /// sealed: shutdown seals it next.
    pub async fn quiesce_for_shutdown(&self) {
        self.maintenance_alive.store(false, Ordering::Release);
        // A key/value table's store compacts its files on a service of its
        // own, which `maintenance_alive` does not reach: a compaction after
        // the shutdown seal would move a file's state past the one the
        // snapshot records, and the restart would rebuild every index.
        if let Ok(d) = self.data() {
            d.seal_parts().io_pointers.kv_pause_service();
            d.seal_parts().io_rows.kv_pause_service();
        }
        let _joined = self.maintenance_tick.lock().await;
    }

    /// What a seal of this instance saves and costs, estimated from the slot
    /// count and the last snapshot's size, without walking an index: a stop
    /// orders its seals by it and holds their memory under a budget (§3
    /// "Several at once").
    pub async fn seal_cost(&self) -> SealCost {
        let Ok(d) = self.data() else {
            return SealCost::default();
        };
        let slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let filter = d.filters.as_ref().map_or(0, |f| f.bytes() as u64);
        let (mut indexes, mut in_memory, mut read_out) = (0u64, 0u64, 0u64);
        if let Some(ix) = &d.indexes {
            indexes = ix.len() as u64;
            in_memory = (ix.list.iter().filter(|i| !i.is_paged()).count() + ix.gin.len()) as u64;
            // Read out one index at a time: a hash index's keys, to sort
            // them; a B-tree's block, whose slots are most of the table's
            // when a value repeats that often.
            let hashed = ix.list.iter().any(|i| !i.is_paged() && i.method() == Method::Hash);
            read_out = match (in_memory, hashed) {
                (0, _) => 0,
                (_, true) => slots.saturating_mul(HASH_KEY_BYTES),
                (_, false) => slots.saturating_mul(8),
            };
        }
        let entries = slots.saturating_mul(in_memory).saturating_mul(INDEX_ENTRY_BYTES);
        let snapshot = filter.saturating_add(entries).max(self.index_store_bytes().unwrap_or(0));
        let memory = if d.seal_parts().on_store {
            // The store takes the snapshot as one value: the sections, and
            // the bytes made of them.
            snapshot.saturating_mul(2)
        } else {
            // Written as it is produced: the filter's image, what an index
            // is read out through, and the pieces.
            filter.saturating_add(read_out).saturating_add(slots / 8 + 4 * PIECE as u64)
        };
        SealCost {
            saved: slots.saturating_mul(1 + indexes),
            snapshot,
            memory,
        }
    }
}

/// What a hash index's key takes while a snapshot sorts them, for
/// [`Table::seal_cost`].
const HASH_KEY_BYTES: u64 = 40;

/// What one row takes in one index's section, for [`Table::seal_cost`]: the
/// key's own bytes past those it shares with the key before, its lengths and
/// its slot.
const INDEX_ENTRY_BYTES: u64 = 24;

/// The idle checkpoint's decision for one file set (§3, Q6): a seal is due
/// once the word has been `Dirty`, unsealed and with no ticket counted at
/// every look, and the table's committed-mutation counter has not moved,
/// for the whole threshold. Any look that sees otherwise restarts the
/// clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IdleWatch {
    generation: u64,
    since: tokio::time::Instant,
}

impl IdleWatch {
    pub(crate) fn new(generation: u64, now: tokio::time::Instant) -> IdleWatch {
        IdleWatch { generation, since: now }
    }

    /// Whether a seal is due at `now`.
    pub(crate) fn due(&mut self, now: tokio::time::Instant, generation: u64, word: Word, threshold: Duration) -> bool {
        let quiet = word.state() == GateState::Dirty && word.count() == 0 && !word.sealed();
        if !quiet || generation != self.generation {
            *self = IdleWatch::new(generation, now);
            return false;
        }
        now.duration_since(self.since) >= threshold
    }

    /// After a seal attempt: the clock starts again whatever it did.
    pub(crate) fn restart(&mut self, now: tokio::time::Instant) {
        self.since = now;
    }
}

/// The idle threshold for a file set in `dir`: `index_snapshot.
/// idle_checkpoint_secs`, or a test's override for its directory; `None`
/// when off.
pub(crate) fn idle_threshold(dir: Option<&std::path::Path>) -> Option<Duration> {
    #[cfg(test)]
    if let Some(d) = dir
        && let Some(t) = idle_override::get(d)
    {
        return Some(t);
    }
    let _ = dir;
    match seal::settings::idle_checkpoint_secs() {
        0 => None,
        secs => Some(Duration::from_secs(secs)),
    }
}

/// Test-only: an idle threshold for tables under one directory, so a test
/// can watch the idle checkpoint without changing the process-wide setting
/// other tests run under.
#[cfg(test)]
pub(crate) mod idle_override {
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use parking_lot::Mutex;

    static OVERRIDES: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

    /// Removes the override when dropped.
    pub(crate) struct Guard(PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            OVERRIDES.lock().retain(|(d, _)| *d != self.0);
        }
    }

    pub(crate) fn set(dir: &Path, threshold: Duration) -> Guard {
        OVERRIDES.lock().push((dir.to_path_buf(), threshold));
        Guard(dir.to_path_buf())
    }

    pub(super) fn get(dir: &Path) -> Option<Duration> {
        OVERRIDES
            .lock()
            .iter()
            .find(|(d, _)| dir.starts_with(d))
            .map(|(_, t)| *t)
    }
}

/// Spawns the idle checkpoint's watcher for one instance: it looks every
/// quarter of the threshold (at most every 30 s, at least every 50 ms), and
/// stops with the instance's maintenance. It holds the parts weakly between
/// looks: a strong hold would keep the file set's gate alive after the
/// instance is dropped, and the next open of the file set would then reuse
/// that word instead of deriving it from `.ixm` (§2: only the first open
/// derives it).
pub(super) fn spawn_idle_watcher<S: StorageIO>(
    parts: &StdArc<SealParts<S>>,
    alive: StdArc<CacheGuard<AtomicBool>>,
    generation: StdArc<CacheGuard<AtomicU64>>,
) {
    let Some(mut sealer) = IdleSealer::new(parts, alive, generation) else {
        return;
    };
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(sealer.poll_interval()).await;
            if sealer.look().await == IdleLook::Gone {
                break;
            }
        }
    });
}

/// What one look of an [`IdleSealer`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdleLook {
    /// The instance is retired or dropped: no more looks.
    Gone,
    /// Nothing for the idle checkpoint to do now or later without a write:
    /// the word is not `Dirty`, or idle checkpoints are off.
    Quiet,
    /// The word is `Dirty`: a seal is due once the threshold passes quietly.
    Pending,
}

/// The idle checkpoint's watch over one instance, without a task of its
/// own: [`spawn_idle_watcher`]'s loop looks through one, and so does the
/// shared scheduler for a partition opened `MaintenanceMode::External`
/// (docs/partitioning.md §7.3). Holds the parts weakly, as the watcher
/// always has.
pub(crate) struct IdleSealer<S: StorageIO> {
    parts: std::sync::Weak<SealParts<S>>,
    dir: Option<PathBuf>,
    alive: StdArc<CacheGuard<AtomicBool>>,
    generation: StdArc<CacheGuard<AtomicU64>>,
    watch: IdleWatch,
}

impl<S: StorageIO> IdleSealer<S> {
    /// `None` for a file set with no files to seal.
    pub(super) fn new(
        parts: &StdArc<SealParts<S>>,
        alive: StdArc<CacheGuard<AtomicBool>>,
        generation: StdArc<CacheGuard<AtomicU64>>,
    ) -> Option<Self> {
        if !parts.gate.has_files() {
            return None;
        }
        let watch = IdleWatch::new(generation.load(Ordering::Acquire), tokio::time::Instant::now());
        Some(IdleSealer {
            dir: parts.dir(),
            parts: StdArc::downgrade(parts),
            alive,
            generation,
            watch,
        })
    }

    /// How long a watcher of its own waits between looks.
    pub(crate) fn poll_interval(&self) -> Duration {
        idle_threshold(self.dir.as_deref())
            .map(|t| (t / 4).clamp(Duration::from_millis(50), Duration::from_secs(30)))
            .unwrap_or(Duration::from_secs(30))
    }

    /// One look: seals when the threshold has passed quietly.
    pub(crate) async fn look(&mut self) -> IdleLook {
        let threshold = idle_threshold(self.dir.as_deref());
        let Some(parts) = self.parts.upgrade() else {
            return IdleLook::Gone;
        };
        if !self.alive.load(Ordering::Acquire) || parts.retired() {
            return IdleLook::Gone;
        }
        let Some(threshold) = threshold else {
            return IdleLook::Quiet;
        };
        let now = tokio::time::Instant::now();
        let word = parts.gate.word().load();
        if self.watch.due(now, self.generation.load(Ordering::Acquire), word, threshold) {
            let outcome = seal::seal(&*parts, SealKind::Optional).await;
            log::debug!("idle checkpoint of {}: {}", parts.name, outcome.describe());
            self.watch.restart(tokio::time::Instant::now());
        }
        if parts.gate.word().load().state() == GateState::Dirty {
            IdleLook::Pending
        } else {
            IdleLook::Quiet
        }
    }
}
