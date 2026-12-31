use cacheguard::CacheGuard;
use itertools::Itertools;
use log::{error, info};
use smallvec::SmallVec;
use std::io::Result;
use std::sync::atomic::{AtomicBool, AtomicU64};

use rclite::Arc;

use super::schema::TableSchema;
use crate::core::processor::concurrent_processor::{ConcurrentProcessor, MatchedPointers};
use crate::core::rql::lexer_ct::CreateColumnData;

use crate::core::{
    row::{
        row::{Row, RowFetch, RowWrite},
        row_pointer::{RowPointer, RowPointerIterator},
        schema::SchemaField,
    },
    storage_providers::traits::StorageIO,
};

use crate::core::row::gate_turns::GateTurns;
use crate::core::row::row::{ColumnFetchingData, ColumnWritePayload};
use crate::core::tokenizer::query_tokenizer::Token;

use crate::core::db_type::DbType;
use crate::core::filter::{CandidateBitmap, TableFilters, is_indexable, sarg};
use crate::core::index_store::file_gate::{FileGate, FltAtOpen};
use crate::core::index_store::gate::{self, Proof, WriteTicket};
use crate::core::mvcc::TransactionManager;
use crate::core::mvcc::Visibility;
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX, TxId};
use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
use crate::core::row::written_rows::WrittenRows;

/// [`Table::resident_estimate`]'s fixed part: an open table's providers,
/// caches and empty structures.
const RESIDENT_BASE: u64 = 256 << 10;
/// [`Table::resident_estimate`]'s per-byte part: one byte resident for every
/// this many stored.
const RESIDENT_SHARE: u64 = 8;
use crate::core::row::schema::SchemaCalculator;
use crate::core::vacuum::{
    CompactReport, CompactionPermit, FreeSpace, LiveRecord, ReadTicket, ReaderRegistry, VacuumConfig, VacuumReport,
    FILES_BEING_COPIED, VacuumService, VacuumStats, VersionHorizon, asked_to_stop, collect_live, plan_row_moves,
};
use arc_swap::ArcSwapOption;
use std::sync::Arc as StdArc;
use std::sync::atomic::Ordering as AtomicOrdering;

/// How many row ids are reserved on disk at once.
///
/// The sequence is persisted ahead of use, so a crash loses at most this many
/// ids. Ids only have to be unique, never gapless, so the cost of a crash is
/// nothing and the cost of the guarantee is one small write per this many
/// inserts.
const ID_RESERVATION_CHUNK: u64 = 1024;

pub struct Table<S: StorageIO> {
    pub schema: TableSchema,
    /// Set when this table was *opened* and its stored schema could not be
    /// read, so `schema` above is a fabricated empty one rather than the
    /// table's own.
    ///
    /// A caller must not put such a table into the live map: every column is
    /// missing, so `SELECT *` succeeds and returns rows with no fields, which
    /// reads as "this table has no columns" rather than as a failure. The
    /// database already refuses to open a table whose *backend* is missing, for
    /// the same reason and with the same remedy — leave it out, and let the
    /// query say the table does not exist.
    pub schema_unreadable: bool,
    /// Why, where `schema_unreadable` is set.
    pub schema_unread_why: Option<String>,
    pub io_schema: Arc<S>,
    /// Everything that reads or writes rows. `None` on a partition shell
    /// ([`Table::partition_shell`]), whose rows live in its partitions: every
    /// data method goes through [`Table::data`], which refuses there, so a
    /// path not yet taught about partitioning fails instead of answering from
    /// an empty table.
    data: Option<TableData<S>>,
    /// Updates that wrote only the assigned columns rather than re-encoding the
    /// whole row. Diagnostic: the ratio against rows updated says how much of a
    /// workload the cheap path is actually reaching.
    in_place_column_updates: CacheGuard<AtomicU64>,
    /// The transaction system, once one is attached.
    ///
    /// `None` until [`Table::enable_versioning`] is called, and reclamation then
    /// behaves exactly as it did before MVCC existed. Shared with the
    /// reclamation service, which is spawned before versioning can be wired, so
    /// it has to be able to pick it up afterwards.
    versions: StdArc<ArcSwapOption<TransactionManager>>,
    /// The highest transaction id that has written this table (`note_write`,
    /// before any of its rows): what a statement that read the table asks
    /// to know whether a commit since its snapshot could have changed what
    /// it read (`statement_snapshot::target_visibility`).
    max_writer: StdArc<AtomicU64>,
    /// See [`Table::unchanged_mark`]; 0 once anything is written.
    unchanged: StdArc<AtomicU64>,
    /// Transaction bound at the last sweep that cleared filter fingerprints.
    /// Shared with the service so both agree on what is already cleared.
    cleared_below: StdArc<CacheGuard<AtomicU64>>,
    /// Whether this table carries a `UNIQUE` constraint of any kind — a column
    /// flag, or a table-level constraint in the sidecar.
    ///
    /// Enforcing one means an insert has to look before it writes, and the look
    /// and the write have to be one step or two concurrent inserts both pass.
    /// That costs inserts their concurrency, so it is paid only by tables that
    /// actually have a constraint to enforce.
    ///
    /// It must account for the sidecar as well as the flags: it is what decides
    /// whether the write lock is taken at all, so a table whose only constraints
    /// are table-level would otherwise run the check outside the lock — two
    /// concurrent inserts would each look, each find nothing, and each write.
    has_unique: bool,
    /// Every cell of a legacy `CHAR` column under a UNIQUE or PRIMARY KEY is
    /// in its one stored form (`value_codec::legacy_char_canonical`), as the
    /// open's scan found (`executor::scan_legacy_char_keys`). New writes store
    /// only that form, so while this holds a key's stored bytes are its value
    /// and the uniqueness check may find candidates through the index and the
    /// filter; while it does not (an older build's `'a '` or `' '` cell, or a
    /// table not scanned: any instance a reload makes), it walks the table.
    /// Set once, before the instance is shared.
    pub(crate) legacy_keys_canonical: bool,
    /// The keys over a legacy `CHAR` column the open found holding two rows
    /// of one value, each said as a sentence (`SHOW CHECKS` lists them).
    pub(crate) legacy_char_duplicates: Vec<(String, String)>,
    pub hard_locked: CacheGuard<AtomicBool>,
    pub concurrent_processor: ConcurrentProcessor,
    /// Name this table answers to in the process-wide query cache.
    ///
    /// The cache is one map for the whole process, keyed by `(name, clause,
    /// limit)`, while `cache_generation` — the thing that retires an entry — is
    /// per table. Two databases each holding a `users` table would therefore
    /// share slots and never invalidate each other's, so a scan in one could be
    /// served the other's row pointers. Qualifying the key with the owning
    /// database's id keeps the map global and the entries disjoint.
    ///
    /// Unqualified until [`Table::scope_cache_to_database`] says otherwise, so a
    /// table built outside a `Database` — tests, benchmarks — is unaffected.
    cache_scope: String,
    /// This instance's number among every `Table` the process has opened
    /// (its first cache generation, never reused): appended to
    /// `cache_scope`, so a second instance over the same files (a
    /// partition closed and opened again, a reload, `DROP` then `CREATE`)
    /// never answers from the first's cache entries. A generation alone
    /// cannot keep them apart: each instance climbs from its own floor by
    /// one per write, so a later instance reaches stamps an earlier one
    /// left (phase 3 P5b review: 40 of 40 probes of a reopened partition
    /// were served the old instance's pointers).
    cache_instance: u64,
    /// Serializes the mutating half of `DELETE` and `UPDATE`.
    ///
    /// Both statements scan for matches and then rewrite the pointer records
    /// they found. Without this, two statements matching the same row each act
    /// on their own snapshot: both see it live, both tombstone it, and both
    /// append a replacement, so one logical row becomes two. Scanning stays
    /// concurrent; only the rewrite is serialized, and every rewrite re-reads
    /// the pointer record under the lock so a stale snapshot is caught rather
    /// than acted on.
    ///
    /// Held exclusively by `DELETE`, by an `UPDATE` and by the aborted-write
    /// sweep. A *point* update, one naming its row by a unique key, holds it
    /// shared together with that key's stripe of `unique_lock`: every other
    /// writer of a row with that key holds the same stripe or this lock
    /// exclusively, so the guarantee above holds for the rows it can match,
    /// and point updates of different keys run side by side.
    write_lock: StdArc<tokio::sync::RwLock<()>>,
    /// Makes a uniqueness check atomic with the write it guards.
    ///
    /// Taken by every `INSERT` into a table with a UNIQUE constraint, and by an
    /// `UPDATE` of such a table for its rewrite — but not for its scan.
    ///
    /// Striped by key (`KeyLocks`): an insert takes the stripe of each key it
    /// writes, so inserts of different keys no longer take turns. An `UPDATE`
    /// that assigns a key column takes every stripe, since it learns its rows'
    /// keys only as it rewrites them; one that assigns none takes none. A
    /// point update takes its key's stripe *before* its scan and the stripes
    /// of the row's other keys before its rewrite.
    ///
    /// It used to be `write_lock`, which an `UPDATE` holds across its whole
    /// scan. A multi-row `INSERT` takes the lock once per tuple, so each tuple
    /// queued behind a full update scan: under one session running 500-row
    /// range updates, three inserters spent ~87% of their time waiting for it,
    /// and a 50,000-row statement sat for minutes. An insert does not need to
    /// exclude the scan — on a table without a constraint it never did.
    ///
    /// A rewrite that assigns no key column does not take it either, though it
    /// has a window an insert's check must not fall into. A relocated row's
    /// new version gets its filter entry only once the batch is durable
    /// (`PendingFilterOp`), while the old version keeps the value. A check
    /// that sampled the filter in that window, then read the old version after
    /// the update committed, would find neither version and admit a duplicate
    /// of a key nobody changed. Holding every stripe across the rewrite closed
    /// it, and starved inserts under a stream of range updates (11% of their
    /// pace). The check closes it instead: a version deleted after its
    /// snapshot makes it sample again (`Supersessions`). Order: `write_lock`,
    /// then this.
    unique_lock: StdArc<crate::core::row::key_locks::KeyLocks>,
    /// A columnar table's segment-file reader, kept between queries (a new
    /// one maps the file afresh and faults in every page it reads), with
    /// the file's length and modification time it was opened at. It goes
    /// with the table, so a dropped table's file is not held open.
    #[cfg(feature = "columnar")]
    pub columnar_seg: StdArc<parking_lot::Mutex<Option<StdArc<crate::core::columnar::store::KeptSegment<S>>>>>,
    /// A columnar table's row groups and the rows changed in them since.
    #[cfg(feature = "columnar")]
    pub(crate) columnar_changes: StdArc<crate::core::columnar::store::Changes>,
    /// Held shared by every read and write, exclusively by full compaction.
    ///
    /// Incremental reclamation needs no such gate — it only ever hands out
    /// bytes nothing refers to. Compaction *moves live rows*, so it needs every
    /// other operation stopped, not merely drained: a query that started after
    /// the drain would still be holding a pointer that compaction is about to
    /// invalidate.
    pub(crate) compaction_gate: StdArc<tokio::sync::RwLock<()>>,
    /// Counts the compactions that may have given rows other slots, under
    /// the exclusive gate ([`Within`]).
    renumbered: AtomicU64,
    /// This table's place in the forget registry, set when versioning is
    /// enabled; shared with the vacuum service, which advances it.
    forget: StdArc<std::sync::OnceLock<crate::core::mvcc::transaction::ForgetHandle>>,
    /// Bumped once per completed `DELETE` or `UPDATE`, under the write lock.
    ///
    /// Lets a statement tell whether anything could have changed under it
    /// between its scan and its turn at the lock. Unchanged means its snapshot
    /// is still authoritative and the per-row re-read can be skipped — which is
    /// the usual case, and the one where a bulk `DELETE` would otherwise pay a
    /// pointer read per row for a race that never happened.
    ///
    /// Shared with the reclamation service, which uses it for the other half of
    /// the same observation: nothing but a `DELETE` or an `UPDATE` can create
    /// dead space, so an unchanged value means a scan would find nothing new.
    ///
    /// The `CacheGuard` sits *inside* the `StdArc`, which is where it has to be.
    /// An `Arc<AtomicU64>` is a 24-byte heap allocation — two reference counts
    /// then the value — and these counters are allocated one after another
    /// during `Table::new`, so the allocator hands back addresses in the same
    /// small-object page and `write_generation`, `cleared_below` and
    /// `cache_generation` all landed inside one 64-byte line. That put a counter
    /// incremented by every committed mutation on the same line as the counter
    /// every query loads to validate a cache entry: readers and writers of two
    /// deliberately separated values contending as if they were one.
    write_generation: StdArc<CacheGuard<AtomicU64>>,
    /// Row versions the write path has stamped dead: one per row a `DELETE`
    /// removed and per row an `UPDATE` replaced. The vacuum service sweeps only
    /// once enough have accrued since its last sweep
    /// (`VacuumConfig::sweep_threshold`), rather than on every mutation.
    ///
    /// Plain, not padded: it is bumped once per statement beside
    /// `write_generation`, and padding contended counters measured a loss here.
    dead_stamps: StdArc<AtomicU64>,
    /// Bumped once per committed mutation, and stamped onto every query-cache
    /// entry the table produces. A reader compares the two, so a mutation
    /// strands every entry built before it — including one from a scan still in
    /// flight when the mutation committed, which a sweep of the cache could not
    /// reach. Kept separate from `write_generation`, whose value also drives the
    /// pointer re-read that `DELETE`/`UPDATE` fall back on under contention;
    /// inserts have to move this counter but must not push those onto the slow
    /// path.
    cache_generation: StdArc<CacheGuard<AtomicU64>>,
    /// Cleared once the maintenance task has finished its initial backfill.
    /// Until then the filter is correct but not yet selective.
    filters_ready: StdArc<CacheGuard<AtomicBool>>,
    /// Drop signal for the maintenance task.
    maintenance_alive: StdArc<CacheGuard<AtomicBool>>,
    /// Wakes the providers' service task when the instance is dropped, so
    /// it lets go of the providers' descriptors at once rather than at its
    /// next poll of `maintenance_alive` ([`spawn_provider_services`]).
    services_released: StdArc<tokio::sync::Notify>,
    /// Held by the reclamation service for each piece of work it does on
    /// this instance, and by [`Table::vacuum_now`]: what [`Table::retire`]
    /// waits on, so a retired instance has no vacuum still writing through
    /// its providers (§7 step 2(b), RV14).
    maintenance_tick: StdArc<tokio::sync::Mutex<()>>,
    /// The file set's write gate (docs/persistent-indexes.md §2, slice B11):
    /// one word per file set, shared by every instance of this table, its
    /// map slot and every ticket on it ([`FileGate::open`]). Every write path
    /// takes a ticket on it before its first
    /// in-memory index or filter mutation and its first data-file write
    /// (see [`Table::family`]).
    gate: StdArc<FileGate>,
    /// A partition opened `MaintenanceMode::External` (docs/partitioning.md
    /// §7.2, §7.3): the slot's watch every write path enters before its
    /// ticket ([`Table::enter_write`]), and the maintenance its database's
    /// scheduler runs in place of this instance's own tasks. `None` for every
    /// other table.
    watch: Option<StdArc<crate::core::partition::maintenance::WriteWatch>>,
    /// Owned here and held weakly by the scheduler, so a dropped instance
    /// leaves its round; never read through this field.
    #[allow(dead_code)]
    external: Option<StdArc<table_maintenance::ExternalUnit<S>>>,
    /// Phase 3 P5b-2b: set while a scan-only open's starts wait
    /// ([`Table::ensure_full`]); shared with the unit, which takes no idle
    /// checkpoint meanwhile.
    scan_only: StdArc<AtomicBool>,
    /// The starts a scan-only open deferred; run once, under this lock, by
    /// the first [`Table::ensure_full`].
    deferred_starts: parking_lot::Mutex<Vec<DeferredStart>>,
    /// See [`Self::stream_layout`].
    #[cfg(feature = "logical_replication")]
    stream_layout: std::sync::OnceLock<StdArc<crate::core::cdc::Layout>>,
}

/// A table's row storage and what indexes it: the part a partition shell does
/// not have. Reached only through [`Table::data`].
pub(crate) struct TableData<S: StorageIO> {
    pub(crate) io_pointers: Arc<S>,
    pub(crate) io_rows: Arc<S>,
    /// Where row ids come from. A plain table's own; every partition of one
    /// logical table holds the same one, so ids are unique across the whole
    /// table (§3.5, I12), which `locate_row_by_id` and the unique check's
    /// `exclude_id` rely on.
    pub(crate) ids: StdArc<IdSource<S>>,
    pub(crate) len: CacheGuard<AtomicU64>,
    /// A partition's range guard (§4.5); `None` on a plain table. Also what
    /// marks a table as a partition.
    pub(crate) guard: Option<crate::core::partition::guard::RangeGuard>,
    /// Bit-level filter index. `None` when disabled or when no column of this
    /// table has a filterable type.
    ///
    /// Shared with the maintenance task, which owns backfilling so it never
    /// runs on a caller's thread. Persisted only as a snapshot's FILTER
    /// section, at a clean point (docs/persistent-indexes.md §5, B14).
    pub(crate) filters: Option<StdArc<TableFilters>>,
    /// Secondary indexes: those `CREATE INDEX` declared, and the implicit ones
    /// of `PRIMARY KEY` and `UNIQUE`. `None` when the table has none. See
    /// [`crate::core::index`] for why they may only ever over-report.
    pub(crate) indexes: Option<StdArc<crate::core::index::TableIndexes>>,
    /// Byte ranges of the rows file that deleted or relocated rows left behind
    /// and the write path may reuse. Populated by the reclamation service.
    pub(crate) free_space: StdArc<FreeSpace>,
    /// Epoch tickets for in-flight reads, so reclamation can tell which queries
    /// predate a batch of freed extents.
    pub(crate) readers: StdArc<ReaderRegistry>,
    /// Running totals for the reclamation service.
    pub(crate) vacuum_stats: StdArc<VacuumStats>,
    /// What a seal of this instance reads (`table_seal`, B13).
    pub(crate) seal: StdArc<table_seal::SealParts<S>>,
    /// The row checksum file (`core::row_checksums`), when this table keeps
    /// one. Owned here so it goes with the instance; the write paths find it
    /// through the registry by the rows file.
    pub(crate) checksums: Option<StdArc<crate::core::row_checksums::Sidecar<S>>>,
    /// Checks rows on read (`--data-checksums-verify`) when this table keeps
    /// checksums; scans find it through the pointers file. Held here so it
    /// lives exactly as long as the instance.
    #[allow(dead_code)] // held: keeps the verifier registered for this table
    pub(crate) row_verifier: Option<StdArc<crate::core::row_checksums::Verifier<S>>>,
}

/// A row-id sequence: the counter ids are drawn from and its reservation on
/// disk. A plain table owns one over its `_seq.db`; a partitioned table has
/// one over `__pt_<uid>_ids.db`, shared by every partition (§3.5).
///
/// The counter used to be recovered from the last pointer record, which
/// worked only while ids ascended with file order. They no longer do: a
/// relocated row keeps its id, so the largest id can sit anywhere. Reading
/// the last record would then hand out ids that are already in use.
pub(crate) struct IdSource<S: StorageIO> {
    /// The file holding the reservation: its first eight bytes,
    /// little-endian (a plain table's `SERIAL` record follows).
    pub(crate) io: Arc<S>,
    /// The next id to hand out.
    pub(crate) last_row_id: CacheGuard<AtomicU64>,
    /// Highest id reserved on disk. Ids past this need a fresh reservation
    /// before they are handed out.
    reserved_upto: CacheGuard<AtomicU64>,
    /// Inserts between their reservation check and the id they take. Each
    /// takes at most one, so the reservation must reach past the next id by
    /// this many: two inserts checking at once both see the next id covered
    /// and take it and the one after, and the second is not covered.
    in_flight: AtomicU64,
    /// Serialises raising the reservation, so it only ever goes up: two
    /// writers could otherwise leave the smaller of their values on disk and
    /// the larger in memory.
    reserving: tokio::sync::Mutex<()>,
    /// How far a plain table's `SERIAL` counters may have got, kept in the
    /// same file behind the reservation. Empty and unused for a partitioned
    /// table, which has a file of its own for them.
    pub(crate) serials: serials::SerialRecord,
}

impl<S: StorageIO> IdSource<S> {
    fn starting_at(io: Arc<S>, next: u64) -> Self {
        IdSource {
            io,
            last_row_id: AtomicU64::new(next).into(),
            // Everything up to the recovered value may already be in use, so
            // the first insert reserves before it allocates.
            reserved_upto: AtomicU64::new(next).into(),
            in_flight: AtomicU64::new(0),
            reserving: tokio::sync::Mutex::new(()),
            serials: serials::SerialRecord::default(),
        }
    }

    /// A plain table's sequence, by the rules it has always had: the
    /// persisted reservation if there is one, else the last pointer's id
    /// (exact only for a table written before the sequence existed, when ids
    /// still ascended with file order, and such a table has no reservation to
    /// honour), else 0.
    async fn legacy(io: Arc<S>, last_pointer: Option<&RowPointer>) -> Self {
        let next = match Self::load(&io).await {
            Some(reserved) => reserved,
            None => last_pointer.map_or(0, |p| p.row_id()),
        };
        let mut source = Self::starting_at(io, next);
        source.serials = serials::SerialRecord::load(&source.io).await;
        source
    }

    /// A partitioned table's sequence. A short or unreadable file is an
    /// error, never a fallback (§3.5, I12): no partition's last record says
    /// anything about the ids the others took. A missing file has to be
    /// refused before the provider is built, since providers create.
    // Called from `PartitionedTable` (S3b) on; until then only tests do.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn open_strict(io: Arc<S>) -> std::io::Result<Self> {
        let len = io.get_len().await;
        if len < 8 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "the row-id sequence {} holds {} bytes, not 8; refusing to open the table",
                    io.get_name(),
                    len
                ),
            ));
        }
        let mut buffer = [0u8; 8];
        let mut position = 0u64;
        io.read_data_into_buffer(&mut position, &mut buffer)
            .await
            .map_err(|e| {
                std::io::Error::new(
                    e.kind(),
                    format!("the row-id sequence {} cannot be read: {}", io.get_name(), e),
                )
            })?;
        Ok(Self::starting_at(io, u64::from_le_bytes(buffer)))
    }

    /// A new partitioned table's sequence, starting at 0. Refuses a file that
    /// already holds anything: a new table's ids file is new, and reusing one
    /// could hand out ids already taken.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn create(io: Arc<S>) -> std::io::Result<Self> {
        let len = io.get_len().await;
        if len != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("the row-id sequence {} already holds {} bytes", io.get_name(), len),
            ));
        }
        // Committed here rather than through `write_data`, which only logs a
        // failed commit: the table would be reported created and then refused
        // by `open_strict` at every start after.
        let txn = io.begin_txn();
        let token = io.write_data_txn(txn, 0, &0u64.to_le_bytes()).await;
        io.commit_durable(token).await?;
        Ok(Self::starting_at(io, 0))
    }

    /// The highest id handed out so far, 0 for none: the next row's is one
    /// more ([`RowPointer::new`]).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn handed_out(&self) -> u64 {
        self.last_row_id.load(AtomicOrdering::Acquire)
    }

    /// The persisted reservation, or `None` if there is none yet.
    ///
    /// For a plain table, a sidecar that is present but unreadable is treated
    /// as absent: the caller's fallback is conservative, and refusing to open
    /// a table because eight bytes went bad would be a worse answer than
    /// handing out ids from a slightly higher floor.
    async fn load(io: &Arc<S>) -> Option<u64> {
        if io.get_len().await < 8 {
            return None;
        }
        let mut buffer = [0u8; 8];
        let mut position = 0u64;
        match io.read_data_into_buffer(&mut position, &mut buffer).await {
            Ok(()) => Some(u64::from_le_bytes(buffer)),
            Err(e) => {
                error!(
                    "Could not read the id sequence ({}); recovering from the pointer file",
                    e
                );
                None
            }
        }
    }

    /// Reserves the next block of ids on disk.
    ///
    /// Written before any id in the block is used, so a crash can only ever skip
    /// ids, never repeat one. Ids need to be unique, not gapless.
    async fn reserve(&self, upto: u64) {
        let _one = self.reserving.lock().await;
        if upto <= self.reserved_upto.load(AtomicOrdering::Acquire) {
            return;
        }
        self.io.write_data(0, &upto.to_le_bytes()).await;
        self.reserved_upto.store(upto, AtomicOrdering::Release);
    }

    /// Makes sure the sequence on disk covers the ids about to be handed out.
    ///
    /// Called before an update relocates, whose new versions draw from the
    /// counter but keep their row's own id, so a gap there is harmless. An
    /// insert, which keeps the id it draws, uses [`Self::reserve_insert_id`].
    async fn ensure_reserved(&self) {
        let next = self.last_row_id.load(AtomicOrdering::Acquire);
        if next < self.reserved_upto.load(AtomicOrdering::Acquire) {
            return;
        }
        self.reserve(next + ID_RESERVATION_CHUNK).await;
    }

    /// Covers on disk the id an insert is about to take, counting every other
    /// insert that has checked but not yet taken one. Hold the guard until the
    /// id is taken.
    ///
    /// Inserts used to take turns here under the table's one uniqueness lock;
    /// with that lock striped by key, two of them check and allocate side by
    /// side, and checking `next < reserved` alone let the second take an id the
    /// disk did not cover, which a crash then handed out twice. Partitions
    /// sharing this source are such inserts too, with no lock in common.
    pub(crate) async fn reserve_insert_id(&self) -> IdsInFlight<'_> {
        let in_flight = self.in_flight.fetch_add(1, AtomicOrdering::AcqRel) + 1;
        let guard = IdsInFlight(&self.in_flight);
        let next = self.last_row_id.load(AtomicOrdering::Acquire);
        if next + in_flight > self.reserved_upto.load(AtomicOrdering::Acquire) {
            self.reserve(next + in_flight + ID_RESERVATION_CHUNK).await;
        }
        guard
    }
}

/// What [`Table::open_partition`] builds a partition from (§3.4).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct PartitionOpen<S: StorageIO> {
    /// `__pt_<uid:016x>_<pid:08x>`: the stem its three files hang off.
    pub physical: String,
    /// Opens `<physical>.db` and `_pointers.db` and nothing else.
    /// The caller has already checked they exist (I9): providers create.
    pub seed: Arc<S>,
    /// The directory the two files are in when it is not the seed's: a
    /// partition materialized on another storage location (phase 4).
    pub dir: Option<String>,
    /// The shell's schema provider. Shared, never written through here: the
    /// partition has no schema file of its own.
    pub io_schema: Arc<S>,
    /// A clone of the shell's schema, so write orders agree across
    /// partitions; `name` stays the logical name.
    pub schema: TableSchema,
    /// The logical table's one sequence (§3.5).
    pub ids: StdArc<IdSource<S>>,
    pub guard: crate::core::partition::guard::RangeGuard,
    /// `"<db_id>\0<physical>"` (I20). Derived from the shared `schema.name`,
    /// one partition's cached rows would answer for another's.
    pub cache_scope: String,
    /// `External`: no task of its own, its maintenance a unit `watch` hands
    /// its database's scheduler (§7.3), and no place in the forget registry,
    /// its pin being its slot's (§7.2). `Own` (tests): as a plain table.
    pub mode: crate::core::partition::maintenance::MaintenanceMode,
    /// The slot's write watch; required for `External`.
    pub watch: Option<StdArc<crate::core::partition::maintenance::WriteWatch>>,
    /// Phase 3 P5b-2b: a fan-out's open, which only reads. The FILTER
    /// section loads when the open's proof passes, but the index load or
    /// build, the filter backfill and the load audit wait for
    /// [`Table::ensure_full`] (the first routed access or write), so an
    /// unrouted read wider than the open budget starts no rebuild it then
    /// discards.
    pub scan_only: bool,
    /// With `scan_only`: open full after all when the open's proof finds
    /// the snapshot's INDEX sections loadable (P5b-2b review): a load is
    /// cheap, and deferring it makes the first routed read pay it alone
    /// where a full fan-out loads every partition at once. The caller sets
    /// it while the open budget has room, so the partition is likely to
    /// stay open for the routed reads that follow.
    pub load_if_proven: bool,
}

/// What [`Table::assemble`] finishes a table from.
struct Assembly<'a, S: StorageIO> {
    /// The name filter settings are looked up under: the logical name.
    settings_name: &'a str,
    /// The physical name the rows file uses (a partition's
    /// `__pt_<uid>_<pid>`), which names the file set's index-store files.
    stem: &'a str,
    schema: TableSchema,
    schema_unreadable: bool,
    schema_unread_why: Option<String>,
    io_schema: Arc<S>,
    io_pointers: Arc<S>,
    io_rows: Arc<S>,
    ids: StdArc<IdSource<S>>,
    table_length: u64,
    guard: Option<crate::core::partition::guard::RangeGuard>,
    cache_scope: String,
    maintenance_alive: StdArc<CacheGuard<AtomicBool>>,
    services_released: StdArc<tokio::sync::Notify>,
    /// `Some` for a partition opened `External` (see [`PartitionOpen::mode`]).
    watch: Option<StdArc<crate::core::partition::maintenance::WriteWatch>>,
    /// [`PartitionOpen::scan_only`]; false for every plain table.
    deferred: bool,
    /// [`PartitionOpen::load_if_proven`].
    load_if_proven: bool,
}

/// One of an open's one-shot starts (its index load or build, its filter
/// backfill, its load audit), deferred by a scan-only open to
/// [`Table::ensure_full`]. Each raises what it raises (a load's barrier)
/// before it returns and spawns the rest.
type DeferredStart = Box<dyn FnOnce() + Send>;

tokio::task_local! {
    /// See [`at_most`].
    static AT_MOST: u64;
}

/// Runs `write`, an `UPDATE` or `DELETE` that names its rows by all their
/// values: no more than `rows` of those it finds in the row files are written.
/// Equal rows a statement gives different values are written one by one.
pub(crate) fn at_most<F: std::future::Future>(rows: u64, write: F) -> impl std::future::Future<Output = F::Output> {
    AT_MOST.scope(rows, write)
}

/// What a column-only table refuses `what` with (0A000 on the wire: the
/// text says "not supported").
#[cfg(feature = "columnar")]
pub(crate) fn column_only_refusal(name: &str, what: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!(
            "0A000: {what} is not supported on column-only table \"{name}\": its rows are kept by column, where a row is not found one by one"
        ),
    )
}

/// The `ErrorKind` and text a partition shell refuses data access with. The
/// text says "not supported", which pgwire reports as 0A000.
fn shell_refusal(name: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!(
            "relation \"{}\" is partitioned; this operation is not supported on partitioned tables yet",
            name
        ),
    )
}

/// A `DELETE` of `table`'s rows, as [`Table::delete_rows_as_of`]: that of
/// a column-only table with a condition too, which takes the rows it holds
/// for out of the row groups ([`crate::core::columnar::store::delete_where`])
/// and out of the row files. `written` is the condition as the statement spells it, and the
/// alias the table goes by in it ([`crate::core::rql::lexer_dr::DeleteRow`]).
///
/// With `collect` the rows of the groups are first written as rows
/// ([`crate::core::columnar::store::mark_out`]), where each is read as it is
/// deleted; so are those of a condition no reader of the groups can ask.
pub async fn delete_rows_routed(
    table: &Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    where_clause: &str,
    query_row_fetch: RowFetch,
    limit: Option<u64>,
    deleted_by: TxId,
    visibility: Option<Visibility>,
    collect: Option<&mut WrittenRows>,
    written: Option<&(String, Option<String>)>,
) -> Result<u64> {
    #[cfg(feature = "columnar")]
    if table.schema.special.is_column_only() && limit.is_none() && (collect.is_some() || !where_clause.trim().is_empty()) {
        use crate::core::columnar::store;
        table.data()?;
        crate::core::ledger_hooks::admit_io(&table.schema, crate::core::ledger_hooks::WriteKind::Delete)?;
        // One snapshot for both halves. A snapshot of its own for the row
        // files let rows moved into groups between the two be found in
        // neither: `DELETE 0`, and every row still there.
        let seen = visibility.unwrap_or_else(|| table.target_visibility_under_lock(deleted_by));
        let condition = written_condition(where_clause, written);
        let marked = match condition {
            Some((text, alias)) if collect.is_none() => match Box::pin(store::delete_where(
                table,
                text,
                alias,
                Some((where_clause, &query_row_fetch)),
                &seen,
                deleted_by,
            ))
            .await
            {
                Ok(n) => Some(n),
                Err(e) if e.kind() == std::io::ErrorKind::Unsupported => None,
                Err(e) => return Err(e.into()),
            },
            _ => None,
        };
        let mut collect = collect;
        let mut n = marked.unwrap_or(0);
        let mut taken = match marked {
            Some(_) => None,
            None => {
                Some(Box::pin(store::mark_out(table, condition, Some((where_clause, &query_row_fetch)), &seen, deleted_by, None)).await?)
            }
        };
        let reclaims = n > 0 || taken.as_ref().is_some_and(|t| t.more());
        // Rows the condition has chosen are not asked it again: it is asked
        // of the waiting rows first.
        if let Some(taken) = taken.as_mut().filter(|t| !t.chosen) {
            Box::pin(taken.write(&**table, deleted_by, u64::MAX)).await?;
        }
        n += table
            .delete_rows_stamping(where_clause, query_row_fetch.clone(), limit, deleted_by, Some(seen.clone()), collect.as_deref_mut())
            .await?;
        while let Some(taken) = taken.as_mut().filter(|t| t.more()) {
            let first = table.data()?.ids.handed_out();
            let here = table.slots_from_here().await?;
            Box::pin(taken.write(&**table, deleted_by, store::taken_at_once(&**table, None))).await?;
            let brought = |p: &RowPointer| p.xmin == deleted_by && p.row_id() > first;
            n += Box::pin(table.delete_rows_locked(
                "",
                query_row_fetch.clone(),
                None,
                deleted_by,
                Some(seen.clone()),
                None,
                collect.as_deref_mut(),
                Some(&brought),
                None,
                Some(&here),
            ))
            .await?
            .unwrap_or_default();
        }
        if reclaims {
            store::reclaim_soon(table.clone());
        }
        return Ok(n);
    }
    let _ = written;
    let n = table.delete_rows_as_of(where_clause, query_row_fetch, limit, deleted_by, visibility, collect).await?;
    // The row groups a DELETE of every row dropped give their room back.
    #[cfg(feature = "columnar")]
    if n > 0 && table.schema.special.is_column_only() {
        crate::core::columnar::store::reclaim_soon(table.clone());
    }
    Ok(n)
}

/// The condition a statement asks of a column-only table's row groups:
/// `written`, as the statement spells it, or `where_clause` where no one
/// kept that; `None` for a statement without one.
#[cfg(feature = "columnar")]
fn written_condition<'a>(where_clause: &'a str, written: Option<&'a (String, Option<String>)>) -> Option<(&'a str, Option<&'a str>)> {
    if where_clause.trim().is_empty() {
        return None;
    }
    Some(match written {
        Some((text, alias)) => (text.as_str(), alias.as_deref()),
        None => (where_clause, None),
    })
}

/// An `UPDATE` of `table`'s rows, as [`Table::update_rows_as_of`]: that of a
/// column-only table too. The rows of its row groups that `written` (see
/// [`delete_rows_routed`]) holds for are first written as rows, by the
/// statement's own transaction
/// ([`crate::core::columnar::store::mark_out`]), and changed there as a row
/// table's are. They go into row groups again once it has committed.
///
/// Many of them go from their row groups into new ones instead, when the
/// statement asks for nothing that is done row by row
/// ([`Table::changes_groups`]).
#[allow(clippy::too_many_arguments)]
pub async fn update_rows_routed(
    table: &Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    where_clause: &str,
    query_row_fetch: RowFetch,
    updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
    expressions: &[(u32, crate::core::rql::expr::Expr)],
    written_by: TxId,
    visibility: Option<Visibility>,
    collect: Option<&mut WrittenRows>,
    written: Option<&(String, Option<String>)>,
) -> Result<u64> {
    #[cfg(feature = "columnar")]
    if table.schema.special.is_column_only() {
        use crate::core::columnar::store;
        table.data()?;
        crate::core::ledger_hooks::admit_io(&table.schema, crate::core::ledger_hooks::WriteKind::Update)?;
        // One snapshot for both halves, as in `delete_rows_routed`.
        let seen = visibility.unwrap_or_else(|| table.target_visibility_under_lock(written_by));
        let condition = written_condition(where_clause, written);
        let mut taken =
            Box::pin(store::mark_out(table, condition, Some((where_clause, &query_row_fetch)), &seen, written_by, None)).await?;
        let reclaims = taken.more();
        let mut collect = collect;
        let mut n = 0;
        // Rows the condition has chosen are not asked it again: it is asked
        // of the waiting rows first, and of nothing after that.
        let asked = condition.map(|(text, _)| text).filter(|_| !taken.chosen);
        // So many rows are changed from group to group: no row of them is
        // written to the row files.
        let directly = collect.is_none() && store::regroup::worth(&**table, &taken) && table.changes_groups(&updates, expressions, written_by);
        if taken.chosen || directly {
            n += Box::pin(table.update_rows_body(
                where_clause,
                query_row_fetch.clone(),
                updates.iter().map(copied).collect(),
                expressions,
                None,
                written_by,
                Some(seen.clone()),
                collect.as_deref_mut(),
                None,
                None,
                None,
            ))
            .await?;
            if !taken.more() {
                if store::worth_gathering(&**table, n, asked).await? {
                    Box::pin(store::gather(&**table, written_by, None)).await?;
                }
                return Ok(n);
            }
        }
        if directly {
            let waited = n;
            n += Box::pin(store::regroup::change(&**table, &mut taken, &updates, expressions, written_by)).await?;
            if waited > 0 && store::worth_gathering(&**table, waited, None).await? {
                Box::pin(store::gather(&**table, written_by, None)).await?;
            }
            store::reclaim_soon(table.clone());
            return Ok(n);
        }
        let at_once = store::taken_at_once(&**table, asked);
        // So many rows at a time, however many the statement changes. Those
        // changed are in row groups again before the next are brought out:
        // the row files hold no row then that this statement has written, and
        // none is changed twice. The rows of all slices but the first are
        // looked for in the slots they were brought to: each look through all
        // the slots the earlier ones left cost more than the one before.
        let mut slices = 0u64;
        loop {
            let first = table.data()?.ids.handed_out();
            let here = table.slots_from_here().await?;
            Box::pin(taken.write(&**table, written_by, at_once)).await?;
            let brought = |p: &RowPointer| p.xmin == written_by && p.row_id() > first;
            let changed = Box::pin(table.update_rows_body(
                if taken.chosen { "" } else { where_clause },
                query_row_fetch.clone(),
                updates.iter().map(copied).collect(),
                expressions,
                None,
                written_by,
                Some(seen.clone()),
                collect.as_deref_mut(),
                None,
                taken.chosen.then_some(&brought as &(dyn Fn(&RowPointer) -> bool + Send + Sync)),
                // (The first asks the waiting rows too, unless the condition
                // has been asked of them.)
                (taken.chosen || slices > 0).then_some(&here),
            ))
            .await?;
            n += changed;
            let more = taken.more();
            if more || store::worth_gathering(&**table, changed, asked).await? {
                // (The first takes what earlier statements left too.)
                let gathered = Box::pin(store::gather(&**table, written_by, (slices > 0).then_some(&here))).await?;
                if more && gathered < changed {
                    return Err(std::io::Error::other(format!(
                        "{}: {changed} rows were changed and {gathered} put into row groups again",
                        table.schema.name
                    )));
                }
            }
            if !more {
                break;
            }
            slices += 1;
        }
        if reclaims {
            store::reclaim_soon(table.clone());
        }
        return Ok(n);
    }
    let _ = written;
    table.update_rows_as_of(where_clause, query_row_fetch, updates, expressions, None, written_by, visibility, collect).await
}

/// Locks the rows of column-only `table` that `named` names, as `seen` sees
/// them, by making each a row `own` has written, with the values it had: those
/// of its row groups are brought out of them, those that wait are written
/// again. False when a key has no row there, and none is locked, or when one
/// was changed meanwhile.
///
/// Each row is looked at once, however many are named. `by`: a condition that
/// holds for all of them (as the row files are asked it, its columns, and as
/// it is written), which passes over most row groups when they are few.
#[cfg(feature = "columnar")]
pub(crate) async fn lock_rows_routed(
    table: &Arc<Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    named: &mut crate::core::columnar::store::Named,
    seen: &Visibility,
    own: TxId,
    by: Option<(&str, &RowFetch, Option<&(String, Option<String>)>)>,
) -> Result<bool> {
    use crate::core::columnar::store;
    table.data()?;
    crate::core::ledger_hooks::admit_io(&table.schema, crate::core::ledger_hooks::WriteKind::Update)?;
    let waiting = Box::pin(store::waiting_named(&**table, named, seen)).await?;
    let condition = by.and_then(|(clause, _, written)| written_condition(clause, written));
    let by_row = by.map(|(clause, fetch, _)| (clause, fetch));
    let mut taken = Box::pin(store::mark_out(table, condition, by_row, seen, own, Some(&mut *named))).await?;
    if named.missing() {
        return Ok(false);
    }
    let reclaims = taken.more();
    if !waiting.is_empty() {
        let these = |p: &RowPointer| waiting.contains(&(p.row_id(), p.xmin));
        let written = Box::pin(table.update_rows_body(
            "",
            Table::<crate::core::storage_providers::backend::DbStorageProvider>::build_full_row_fetch(&table.schema.fields),
            smallvec::SmallVec::new(),
            &[],
            None,
            own,
            Some(seen.clone()),
            None,
            None,
            Some(&these),
            None,
        ))
        .await?;
        if written < waiting.len() as u64 {
            return Ok(false);
        }
    }
    // (Once gathered, no row it has written lies before those of the next.)
    let mut gathered = false;
    while taken.more() {
        let here = table.slots_from_here().await?;
        let n = Box::pin(taken.write(&**table, own, store::taken_at_once(&**table, None))).await?;
        if taken.more() || store::worth_gathering(&**table, n, None).await? {
            Box::pin(store::gather(&**table, own, gathered.then_some(&here))).await?;
            gathered = true;
        }
    }
    if reclaims {
        store::reclaim_soon(table.clone());
    }
    Ok(true)
}

/// The slots a write looks for its rows in, when the statement knows them: a
/// new version is always appended, so what it brings in lies past where the
/// pointers ended before. Of use while no compaction has renumbered them.
#[cfg_attr(not(any(feature = "columnar", feature = "sharding_raft")), allow(dead_code))]
pub(crate) struct Within {
    slots: Arc<CandidateBitmap>,
    renumbered: u64,
}

impl Within {
    /// `slots`, in order, and those from `end` on, where the pointers ended
    /// when they were read.
    #[cfg(feature = "sharding_raft")]
    fn at(slots: Vec<u64>, end: u64, renumbered: u64) -> Within {
        Within { slots: Arc::new(CandidateBitmap::sparse(slots, end)), renumbered }
    }

    /// The slots from `slot` on.
    #[cfg(feature = "columnar")]
    fn from(slot: u64, renumbered: u64) -> Within {
        Within { slots: Arc::new(CandidateBitmap::sparse(Vec::new(), slot)), renumbered }
    }
}

/// An assignment once more, for a write that takes its own.
#[cfg(feature = "columnar")]
fn copied(payload: &ColumnWritePayload) -> ColumnWritePayload {
    ColumnWritePayload {
        data: payload.data.clone(),
        write_order: payload.write_order,
        column_type: payload.column_type.clone(),
        size: payload.size,
    }
}

/// The database that owns `table`, as its cache scope names it: nothing for
/// a table built outside one.
#[cfg(feature = "columnar")]
pub(crate) fn database_of<S: StorageIO>(table: &Table<S>) -> &str {
    table.cache_scope.split_once('\0').map_or("", |(database, _)| database)
}

impl<S: StorageIO> Table<S> {
    /// The table's row storage, or an error on a partition shell.
    ///
    /// Every data method starts here (`seam_tests` checks it), so a caller
    /// that has not learned to dispatch to the partitions gets an error rather
    /// than the empty answer a table with no rows would give.
    #[inline]
    pub(crate) fn data(&self) -> std::io::Result<&TableData<S>> {
        self.data.as_ref().ok_or_else(|| shell_refusal(&self.schema.name))
    }

    /// Refuses a read of the row files of a column-only table alone: its
    /// rows are in its row groups, and an answer from the row files would be
    /// short of them. A scan reads both (`columnar::store::scan`), unless
    /// `RDB_COLUMN_ONLY_FALLBACK_ROWS=0` leaves them to the columnar engine.
    #[inline]
    fn row_reads(&self) -> std::io::Result<()> {
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() && !crate::core::columnar::exec::fallback::scans(&self.schema.name) {
            return Err(column_only_refusal(&self.schema.name, "this statement"));
        }
        Ok(())
    }

    /// Refuses what finds a row of a column-only table by its place in the
    /// row files.
    #[inline]
    fn row_writes(&self) -> std::io::Result<()> {
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() {
            return Err(column_only_refusal(&self.schema.name, "this statement"));
        }
        Ok(())
    }

    /// What a scan of a column-only table sees under `visibility`; `None` for
    /// any other table.
    #[cfg(feature = "columnar")]
    #[inline]
    fn column_only_scan(&self, visibility: &Visibility) -> Option<Visibility> {
        if !self.schema.special.is_column_only() {
            return None;
        }
        let passing = crate::core::rql::statement_snapshot::passed_over(&self.max_writer, visibility);
        Some(passing.unwrap_or_else(|| visibility.clone()))
    }

    /// Whether this is a partitioned table's shell: schema only, no rows.
    #[inline]
    pub(crate) fn is_shell(&self) -> bool {
        self.data.is_none()
    }

    /// The rows file.
    pub fn io_rows(&self) -> std::io::Result<&Arc<S>> {
        Ok(&self.data()?.io_rows)
    }

    /// The pointer file.
    pub fn io_pointers(&self) -> std::io::Result<&Arc<S>> {
        Ok(&self.data()?.io_pointers)
    }

    /// Bytes of the file set's index-store files (`.ixs`, `.ixm`): what the
    /// filter (and, from B17, the indexes) costs on disk, for size
    /// reporting (docs/persistent-indexes.md §10, RV21). 0 for a table with
    /// no directory.
    /// What the table's indexes take, for `pg_indexes_size`: their files
    /// once a snapshot has written them, else an estimate of their memory
    /// (per key its bytes' share and the map's overhead, per listed slot 8
    /// bytes). An index held in memory with no file yet read as 0, which
    /// says "no index" to whoever asks.
    pub fn index_bytes(&self) -> std::io::Result<u64> {
        self.data()?;
        let on_disk = self.index_store_bytes()?;
        if on_disk > 0 {
            return Ok(on_disk);
        }
        let Some(view) = self.indexes()? else { return Ok(0) };
        Ok(view
            .list()
            .iter()
            .map(|index| {
                let (keys, slots) = index.sizes();
                (keys as u64) * 48 + (slots as u64) * 8
            })
            .sum())
    }

    pub fn index_store_bytes(&self) -> std::io::Result<u64> {
        let _ = self.data()?;
        let len = |p: Option<std::path::PathBuf>| p.and_then(|p| std::fs::metadata(p).ok()).map_or(0, |m| m.len());
        Ok(len(self.gate.ixs_path()) + len(self.gate.ixm_path()))
    }

    /// The row-id sequence file: a plain table's own, a partition's shared one.
    pub fn io_sequence(&self) -> std::io::Result<&Arc<S>> {
        Ok(&self.data()?.ids.io)
    }

    /// The filter index, `Ok(None)` when the table has none.
    pub fn filters(&self) -> std::io::Result<&Option<StdArc<TableFilters>>> {
        Ok(&self.data()?.filters)
    }

    /// The secondary indexes, read-only, for readers such as the catalog
    /// views. `Ok(None)` when the table has none; a shell errs, never reading
    /// as "no indexes".
    pub fn indexes(&self) -> std::io::Result<Option<crate::core::index::IndexView<'_>>> {
        Ok(self.data()?.indexes.as_deref().map(crate::core::index::TableIndexes::view))
    }

    /// The row-id counter: the next id to hand out.
    pub fn last_row_id(&self) -> std::io::Result<&CacheGuard<AtomicU64>> {
        Ok(&self.data()?.ids.last_row_id)
    }
}

/// Runs a table's provider services (`StorageIO::start_service`, which never
/// return on their own) until the instance is retired or dropped. The task
/// holds a clone of each provider, so it holds their descriptors (five per
/// file), mmap and staging buffer for as long as it runs.
///
/// It used to stop only at a poll of `alive` every two seconds, so every
/// instance a schema change replaced kept its descriptors up to two seconds
/// after it was dropped (P5b-3: a migration's burst of ALTERs held twenty per
/// statement per table until the polls caught up, and review B's probe read
/// that as a leak). The drop now wakes it (`released`); the poll stays for
/// retirement, which signals nothing.
fn spawn_provider_services(
    services: impl std::future::Future<Output = ()> + Send + 'static,
    alive: StdArc<CacheGuard<AtomicBool>>,
    released: StdArc<tokio::sync::Notify>,
) {
    tokio::spawn(async move {
        tokio::select! {
            _ = services => {}
            _ = released.notified() => {}
            _ = async {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    if !alive.load(AtomicOrdering::Relaxed) {
                        break;
                    }
                }
            } => {}
        }
    });
}

impl<S: StorageIO> Drop for Table<S> {
    fn drop(&mut self) {
        // Without this the per-table maintenance task would outlive the table
        // and keep ticking against storage that is going away.
        self.maintenance_alive.store(false, AtomicOrdering::Relaxed);
        // A stored permit if the task is not waiting yet: never lost.
        self.services_released.notify_one();
        if let Ok(d) = self.data() {
            #[cfg(feature = "columnar")]
            if self.schema.special.is_column_only() {
                crate::core::columnar::store::unregister_only(&*d.io_pointers);
            }
            crate::core::index_store::load::closed(&self.gate, &d.seal.closed);
        }
    }
}

unsafe impl<S: StorageIO> Send for Table<S> {}
unsafe impl<S: StorageIO> Sync for Table<S> {}

/// Hands out each `Table`'s starting cache generation. Process-wide, monotonic,
/// never reused.
///
/// Starting every table at 0 was unsound once a table could be dropped and
/// recreated. `cache_scope` is `"<db_id>\0<table_name>"`, so a table recreated
/// under the same name in the same database gets an **identical** key, while the
/// new `Table` begins at generation 0 again — and nothing retires the old
/// entries, since `Database::drop_table` releases the IO handles but never
/// touches the cache. A generation-0 entry cached before the drop therefore
/// matched a lookup after it, and the answer was pointers into the file as it
/// used to be.
///
/// A short fetch abandons the hit and rescans, so an emptied table self-heals;
/// a *repopulated* one does not, and returns rows from the old table's layout.
///
/// **`ALTER TABLE` reaches the same fault by a much shorter route**, and is the
/// reason this matters outside a test. Every `reload_table` caller is an ALTER
/// path (`executor.rs:1532`, `1572`, `1624`, `1656`, `1677`), each reaching it
/// *after* the change is on disk — and `ADD COLUMN` on a populated table
/// rewrites every row under the new layout, drops and recreates the table, and
/// moves the pointers. Entries cached before the ALTER are pointers into the
/// old layout; with the generation restarting at 0 they matched the scan after
/// it. So "ALTER TABLE invalidates the query cache" is a property this counter
/// establishes, not one that was ever true by construction — which is exactly
/// what someone would otherwise assume when reading the ALTER path.
///
/// A global floor alone does **not** keep a new instance off an old one's
/// entries: each instance then climbs by one per write from its own floor,
/// so a later instance reaches the stamps an earlier one left, and entries
/// match on exact equality (the phase 3 P5b review served a reopened
/// partition 40 of 40 stale answers that way). What keeps them apart is the
/// instance number this counter also hands out, appended to the cache scope
/// ([`instance_scope`]): two instances never share a scope, whatever their
/// generations.
/// Candidate slots a `LIMIT` with no order is first handed, at least: a few
/// rows' worth costs the same to read as one.
const LIMIT_WINDOW: usize = 64;

/// Whether a `LIMIT` with no order reads its lowest candidate slots first.
/// On unless `RDB_LIMIT_WINDOWS=0` at start (for A/B) or a test turns it off.
static LIMIT_WINDOWS_ON: std::sync::OnceLock<AtomicBool> = std::sync::OnceLock::new();

fn limit_windows_switch() -> &'static AtomicBool {
    LIMIT_WINDOWS_ON
        .get_or_init(|| AtomicBool::new(std::env::var("RDB_LIMIT_WINDOWS").map_or(true, |v| v != "0")))
}

fn limit_windows_on() -> bool {
    limit_windows_switch().load(AtomicOrdering::Relaxed)
}

/// Turns the lowest-slots-first read of an unordered `LIMIT` on or off.
pub fn set_limit_windows(on: bool) {
    limit_windows_switch().store(on, AtomicOrdering::Relaxed);
}

/// Unordered `LIMIT`s answered from a first part of their candidates.
pub static LIMIT_WINDOWS: AtomicU64 = AtomicU64::new(0);

/// On unless `RDB_POINT_ROWS=0` at start (for A/B) or a test turns it off.
static POINT_ROWS_ON: std::sync::OnceLock<AtomicBool> = std::sync::OnceLock::new();

fn point_rows_switch() -> &'static AtomicBool {
    POINT_ROWS_ON.get_or_init(|| AtomicBool::new(std::env::var("RDB_POINT_ROWS").map_or(true, |v| v != "0")))
}

fn point_rows_on() -> bool {
    point_rows_switch().load(AtomicOrdering::Relaxed)
}

/// Turns the scan-less read of an exact key's rows (`Table::point_rows`) on
/// or off.
pub fn set_point_rows(on: bool) {
    point_rows_switch().store(on, AtomicOrdering::Relaxed);
}

/// Reads answered by `Table::point_rows`, and by the express lane
/// (`Table::express_point`), which reads the same rows the same way. In
/// cells per thread: a lane read cannot share a counter's cache line.
pub static POINT_ROWS: crate::core::striped::Striped = crate::core::striped::Striped::new();

/// The most candidates `Table::point_rows` reads itself.
const POINT_ROWS_MAX: usize = 8;

/// What [`Table::ordered_window_rows`] made of an ordered, limited read.
enum Ordered {
    /// Its rows, read from an index in order.
    Rows(Vec<Row>),
    /// Not read so; the ordinary plan answers.
    Declined,
    /// Not read so, and these are the clause's candidates
    /// (`Table::candidates_for`'s answer), worked out on the way.
    Candidates(Option<Arc<CandidateBitmap>>),
}

/// Whether a `DELETE` naming its row by a unique key runs under the shared
/// write lock and its key's stripe (`Table::delete_rows_locked`). On unless
/// `RDB_POINT_DELETES=0` at start (for A/B) or a test turns it off.
static POINT_DELETES_ON: std::sync::OnceLock<AtomicBool> = std::sync::OnceLock::new();

fn point_deletes_switch() -> &'static AtomicBool {
    POINT_DELETES_ON
        .get_or_init(|| AtomicBool::new(std::env::var("RDB_POINT_DELETES").map_or(true, |v| v != "0")))
}

fn point_deletes_on() -> bool {
    point_deletes_switch().load(AtomicOrdering::Relaxed)
}

/// Turns point deletes on or off for the whole process.
pub fn set_point_deletes(on: bool) {
    point_deletes_switch().store(on, AtomicOrdering::Relaxed);
}

/// Deletes that ran on the point path. For tests and diagnostics.
pub static POINT_DELETES: AtomicU64 = AtomicU64::new(0);

fn next_cache_generation() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, AtomicOrdering::Relaxed)
}

/// `scope` qualified with instance `instance`: the cache key no other
/// instance over the same files can produce.
fn instance_scope(scope: &str, instance: u64) -> String {
    format!("{scope}\u{0}#{instance}")
}

/// Whether a candidate mask earns the per-record test it costs.
///
/// Two independent reasons to keep one, and a mask needs only one of them:
///
/// * it prunes broadly — the classic case, where most of the table is excluded
///   and the saving is spread across the whole scan; or
/// * it prunes *early* and the scan is able to stop early, in which case the
///   cost of the query is how far it walks before its first match rather than
///   what fraction of the table survives.
///
/// The second is the one a global ratio cannot see, and its absence made
/// `WHERE id >= 99995 LIMIT 5` over a million rows fetch ~100,000 rows it
/// immediately discarded: ~90% of the table matched, so the ratio test threw
/// away a mask that would have skipped every one of them.
///
/// `can_stop_early` is what keeps that exception honest. `leading_skipped` is
/// an absolute count, so on a large enough table a lead-in worth one batch is a
/// negligible fraction of the whole — and a scan that reads everything anyway
/// would then pay the per-record test across the entire table to save that one
/// batch of fetches, which is a net loss. A scan that cannot terminate early
/// therefore gets the ratio test and nothing else.
#[inline]
fn mask_is_worth_using(
    ratio: f64,
    max_ratio: f64,
    leading_skipped: u64,
    worth_it: u64,
    can_stop_early: bool,
) -> bool {
    ratio <= max_ratio || (can_stop_early && leading_skipped >= worth_it)
}

/// Slots the mask excludes before its first candidate.
///
/// This is the stretch a scan would otherwise fetch rows for and discard, so it
/// is the part of a mask's value that a global pruning ratio cannot see.
fn leading_excluded(words: &[u64]) -> u64 {
    let mut skipped = 0u64;
    for &word in words {
        if word == 0 {
            skipped += 64;
            continue;
        }
        return skipped + word.trailing_zeros() as u64;
    }
    skipped
}

/// The cache generation to hand a scan.
///
/// The cache used to be opted out of entirely on a versioned table, because an
/// entry held the pointers a scan found *visible* — a set that only the snapshot
/// which built it could answer from. The generation counter could not police
/// that: it bumps on writes, and what changes visibility is a **commit**, which
/// writes nothing.
///
/// The entry now holds the pointers matching the **predicate**, which does not
/// depend on who is asking, and visibility is applied per pointer at serve time.
/// So one entry serves every snapshot correctly, including the case that broke
/// the old design: a transaction that wrote before the entry was cached and
/// commits after is *in* the set, was merely invisible, and becomes visible.
///
/// # Why a reclaimed extent cannot be read through a stale entry
///
/// Entries can now name versions that are dead for everyone, which reclamation
/// does not know about. It is still safe, and the argument is one line:
///
/// > A version is reclaimable only once its `xmax` is committed and below
/// > `oldest_active` — which is exactly the condition that makes it invisible to
/// > every snapshot that can still be taken.
///
/// The serve path tests visibility **before** fetching, so a reclaimed version
/// is skipped rather than read. It is dead weight in the entry, not a hazard.
/// `a_reclaimable_version_is_invisible_to_every_snapshot` pins the lemma; the
/// ordering of the check and the fetch is what depends on it.
/// Reads that skipped building their candidates because the query cache
/// held their answer (`Table::candidates_unless_cached`).
#[cfg(test)]
pub(crate) static CANDIDATES_SKIPPED_FOR_CACHE: AtomicU64 = AtomicU64::new(0);

fn cache_generation_for(_visibility: &Visibility, generation: u64) -> Option<u64> {
    Some(generation)
}

/// Whether a stored value is the one a unique check is looking for. Bytes,
/// except for a document, which is the same value as `=` says: `{"a":1}` and
/// `{"a":1.0}` collide in PostgreSQL's unique index, and the hash index and
/// key stripe a check goes through already key them alike.
#[inline]
pub(crate) fn same_unique_value(db_type: &DbType, stored: &[u8], value: &[u8]) -> bool {
    // A legacy `CHAR` by its one stored form: an older build's `'a '` cell is
    // the `'a'` a new write stores (`value_codec::legacy_char_canonical`), and
    // compared byte for byte a UNIQUE column took the second.
    if *db_type == DbType::CHAR {
        return crate::core::value_codec::legacy_char_canonical(stored)
            == crate::core::value_codec::legacy_char_canonical(value);
    }
    // A float by its value: -0 duplicates 0, and NaN duplicates NaN, as
    // PostgreSQL's unique index has them.
    if matches!(db_type, DbType::F32 | DbType::F64) {
        let one = |b: &[u8]| crate::core::value_codec::canonical_float_cell(db_type, b).unwrap_or_else(|| b.to_vec());
        return one(stored) == one(value);
    }
    // An interval, a range or an array by its value: '24 hours' duplicates
    // '1 day', '[1,2.0)' the numrange '[1.0,2)'.
    if crate::core::pg_types::has_group_key(db_type) {
        return stored == value || crate::core::pg_types::group_key(db_type, stored) == crate::core::pg_types::group_key(db_type, value);
    }
    if *db_type == DbType::JSONB {
        crate::core::jsonb::values_equal(stored, value).unwrap_or_else(|| stored == value)
    } else if *db_type == DbType::DECIMAL && (crate::core::value_codec::is_numeric_cell_with_scale(stored) || crate::core::value_codec::is_numeric_cell_with_scale(value)) {
        // A NUMERIC carrying its own scale by its value: 1.50 duplicates 1.5.
        crate::core::value_codec::numeric_cell_cmp(stored, value) == Some(std::cmp::Ordering::Equal)
    } else {
        stored == value
    }
}

/// A uniqueness violation, naming every unique key the row clashed on.
///
/// Carried inside the `AlreadyExists` error the check returns, so its text
/// is still the first clash's, word for word (the SQLSTATE is read from it),
/// while `INSERT … ON CONFLICT (k) DO NOTHING` can ask whether `k` was among
/// the keys (`executor::conflict_is_on_arbiter`): a clash on another key is
/// raised, as PostgreSQL raises it.
#[derive(Debug)]
pub struct UniqueViolation {
    /// Each clashing key's columns, as declared: one column for a `UNIQUE`
    /// column or a single-column primary key.
    pub keys: Vec<Vec<String>>,
    /// The name of each, empty for a column's own: two partial indexes may
    /// be over the same columns.
    pub names: Vec<String>,
    /// Of each, whether the row that holds it is one the writer's snapshot
    /// does not show.
    pub unseen: Vec<bool>,
    message: String,
}

impl UniqueViolation {
    /// The violation `error` carries, when it is one this check raised.
    pub fn of(error: &std::io::Error) -> Option<&UniqueViolation> {
        error.get_ref()?.downcast_ref::<UniqueViolation>()
    }
}

impl std::fmt::Display for UniqueViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for UniqueViolation {}

/// The clashes one row's check has found so far.
#[derive(Default)]
struct UniqueViolations {
    keys: Vec<Vec<String>>,
    names: Vec<String>,
    unseen: Vec<bool>,
    first_message: Option<String>,
}

impl UniqueViolations {
    fn push(&mut self, key: Vec<String>, name: &str, message: String, unseen: bool) {
        self.first_message.get_or_insert(message);
        self.keys.push(key);
        self.names.push(name.to_string());
        self.unseen.push(unseen);
    }

    fn into_result(self) -> Result<()> {
        match self.first_message {
            None => Ok(()),
            Some(message) => Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                UniqueViolation { keys: self.keys, names: self.names, unseen: self.unseen, message },
            )),
        }
    }
}

/// A row that holds a key another is to be written with.
pub(super) struct Holder {
    pub(super) row: u64,
    /// Whether the transaction that decides about it has not ended.
    pub(super) in_flight: bool,
    /// [`Visibility::hides`].
    pub(super) unseen: bool,
}

/// What one UPDATE has already written, for its uniqueness checks.
///
/// The check probes the table through its index or filter, whose
/// maintenance is staged until the statement's storage transaction commits
/// (`PendingFilterOp`), and an in-place overwrite reaches the data file only
/// at that commit too. So a statement's own earlier rows were invisible to
/// it: `UPDATE t SET n = 1000 WHERE id < 50` on a UNIQUE `n` wrote fifty
/// rows holding 1000 and reported success. PostgreSQL checks each row as it
/// is written, against every row including the statement's own.
#[derive(Default)]
pub(crate) struct OwnKeys {
    /// Per constraint (`constraint_stripe`'s ids), the keys written so far.
    written: std::collections::HashMap<usize, std::collections::HashSet<Vec<u8>>>,
    /// Rows this statement has written. What the table shows of them until
    /// the commit is stale: an in-place overwrite reaches the data file only
    /// then, and an old version's deleting stamp is staged with the
    /// transaction too, so it still looked live and a row taking the value
    /// an earlier row gave up was refused (on disk; in memory it passed).
    /// Their keys are the ones in `written`, so the table's view of them is
    /// skipped.
    updated: std::collections::HashSet<u64>,
    /// Per exclusion constraint and the values of its `=` columns, the keys
    /// written so far: they are compared, not looked up.
    excluding: std::collections::HashMap<(usize, Vec<u8>), Vec<Vec<Vec<u8>>>>,
}

/// A new row's key under an exclusion constraint, and what it met.
struct Excluding<'a> {
    /// Each column, the value written to it, and its operator.
    compared: Vec<(&'a SchemaField, &'a [u8], crate::core::rql::exclusion::Operator)>,
    /// The key of the row it conflicts with.
    existing: Vec<Vec<u8>>,
}

impl Excluding<'_> {
    /// Whether every operator is true of the key and the one `other` gives,
    /// column by column; a NULL (`None`) conflicts with nothing.
    fn conflicts<'v>(&self, other: impl Fn(usize) -> Option<&'v [u8]>) -> std::result::Result<bool, String> {
        for (at, (field, value, operator)) in self.compared.iter().enumerate() {
            let Some(stored) = other(at) else { return Ok(false) };
            if !operator.holds(&field.db_type, stored, value)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// About what the log keeps in memory of a row overwritten in place, until
/// the commit.
const STAGED_OVERWRITE: u64 = 200;

impl OwnKeys {
    /// About what a row takes here.
    const HELD: u64 = 128;

    /// A key as the check compares it: each value length-prefixed, a
    /// document in its canonical form (`same_unique_value` compares documents
    /// by value and everything else by bytes).
    pub(crate) fn key<'a>(values: impl Iterator<Item = (&'a SchemaField, &'a [u8])>) -> Vec<u8> {
        let mut out = Vec::new();
        for (field, value) in values {
            let mut one = Vec::new();
            if field.db_type == DbType::CHAR {
                one.extend_from_slice(&crate::core::value_codec::legacy_char_canonical(value));
            } else if let Some(canonical) = crate::core::value_codec::canonical_float_cell(&field.db_type, value) {
                // -0 is 0 and every NaN one NaN (`same_unique_value`).
                one.extend_from_slice(&canonical);
            } else if field.db_type == DbType::JSONB
                && crate::core::index::key::encode_canonical(&field.db_type, value, &mut one).is_some()
            {
            } else if let Some(canonical) =
                (field.db_type == DbType::DECIMAL).then(|| crate::core::value_codec::canonical_numeric_cell(value)).flatten()
            {
                // 1.50 duplicates 1.5, and 1e40 1e40.0 (`same_unique_value`).
                one.clear();
                one.extend_from_slice(&canonical);
            } else {
                one.clear();
                // '24 hours' duplicates '1 day'; any other type's bytes are its key.
                one.extend_from_slice(&crate::core::pg_types::group_key(&field.db_type, value));
            }
            out.extend_from_slice(&(one.len() as u32).to_le_bytes());
            out.extend_from_slice(&one);
        }
        out
    }

    /// Records `key` for `constraint`; `false` when an earlier row of the
    /// statement already wrote it.
    fn claim(&mut self, constraint: usize, key: Vec<u8>) -> bool {
        self.written.entry(constraint).or_default().insert(key)
    }

    /// Whether an earlier row of the statement wrote a key `row` conflicts
    /// with under the exclusion constraint `constraint`, that key then in
    /// `row.existing`; else `row`'s is kept for the rows to come.
    fn meets(&mut self, constraint: usize, row: &mut Excluding<'_>) -> std::result::Result<bool, String> {
        use crate::core::rql::exclusion::Operator;
        let equal = Self::key(row.compared.iter().filter(|(_, _, op)| *op == Operator::Equal).map(|(f, v, _)| (*f, *v)));
        let earlier = self.excluding.entry((constraint, equal)).or_default();
        for other in earlier.iter() {
            if row.conflicts(|at| other.get(at).map(Vec::as_slice))? {
                row.existing = other.clone();
                return Ok(true);
            }
        }
        earlier.push(row.compared.iter().map(|(_, v, _)| v.to_vec()).collect());
        Ok(false)
    }
}

/// A filter-index change staged until the write it describes is durable.
///
/// The index used to be mutated inside the write loop, before
/// `commit_durable`. Two things went wrong with that. A concurrent scan could
/// see a slot's fingerprints cleared (DELETE) or rewritten to a new value
/// (in-place UPDATE) while the data file still held the old, committed row, so
/// a query for that row was pruned before its pointer was even decoded — a
/// false negative. Worse, `commit_durable` can fail, and nothing rolled the
/// index back, so the false negative became *durable*: the row kept its old
/// value on disk and the index described a different one, unfindable until the
/// next backfill. Staging the change and applying it only after the commit
/// succeeds closes both — a failed commit drops the staged ops with the write.
enum PendingFilterOp {
    /// Clear a slot's fingerprints once its row is gone for everyone.
    Delete(u64),
    /// (Re)fingerprint a slot from the row now durable at it.
    ///
    /// The third field is the slot's secondary-index keys *before* the write,
    /// for an in-place overwrite: the slot keeps its number and changes its
    /// value, so its old keys must go now that the new value is durable.
    /// `None` for a version written at a fresh slot, which has no old keys.
    Insert(u64, StagedCells, Option<Vec<Option<crate::core::index::KeyBuf>>>),
}

/// The values of a written row its filters and indexes read, each with its
/// `write_order`. A [`RowWrite`] has room for 32 columns in itself, over a
/// kilobyte whatever the row holds, and every row of a statement was kept as
/// one until its commit.
struct StagedCells(Box<[(u32, crate::memory_pool::MemoryBlock)]>);

impl StagedCells {
    /// `row`'s values of `columns`, or all of them.
    fn of(row: RowWrite, columns: Option<&[u32]>) -> StagedCells {
        StagedCells(
            row.columns_writing_data
                .into_iter()
                .filter(|c| columns.is_none_or(|columns| columns.contains(&c.write_order)))
                .map(|c| (c.write_order, c.data))
                .collect(),
        )
    }

    /// About what it holds in memory.
    fn bytes(&self) -> usize {
        self.0.iter().map(|(_, data)| std::mem::size_of_val(data) + 8 + data.len()).sum()
    }

    /// The row as filters and indexes take it: they go by a value's column
    /// and its bytes alone.
    fn into_row(self) -> RowWrite {
        RowWrite {
            columns_writing_data: self
                .0
                .into_vec()
                .into_iter()
                .map(|(write_order, data)| ColumnWritePayload {
                    size: data.len() as u32,
                    data,
                    write_order,
                    column_type: DbType::UNKNOWN,
                })
                .collect(),
        }
    }
}

/// What waits for a statement's storage commit may take this much: past it
/// the commit is made in parts, as it is when the log asks for that.
const STAGED_AT_MOST: u64 = 16 << 20;

fn staged_at_most() -> u64 {
    #[cfg(test)]
    match staged_test_hooks::AT_MOST.load(AtomicOrdering::Relaxed) {
        0 => {}
        bytes => return bytes,
    }
    STAGED_AT_MOST
}

#[cfg(test)]
pub(crate) mod staged_test_hooks {
    use super::AtomicU64;

    /// In place of [`super::STAGED_AT_MOST`], for every statement of the
    /// process; 0 is that one.
    pub(crate) static AT_MOST: AtomicU64 = AtomicU64::new(0);
    /// Commits made in parts for it.
    pub(crate) static PARTS: AtomicU64 = AtomicU64::new(0);
}

/// An UPDATE of more rows than this writes new versions, also where it could
/// overwrite the old ones: those are held until the statement's end, as
/// nothing could take a part of them back.
const OVERWRITTEN_AT_MOST: usize = 100_000;

/// And one of more rows than this whose rows are collected: those may lie in
/// a file once they are written. One that cannot be read back fails the
/// statement, and an overwritten row could not be put back then.
const COLLECTED_AT_MOST: usize = 4096;

/// Rows written between two looks at the statement's memory and at whether
/// it is to stop.
const ROWS_BETWEEN_LOOKS: u64 = 256;

impl<S: StorageIO> TableData<S> {
    /// Applies filter-index changes staged during a batch, now that the batch's
    /// `commit_durable` has made the writes they describe durable. A no-op with
    /// no filter index, and it always empties `pending`.
    fn apply_pending_filters(&self, ticket: &WriteTicket, pending: &mut Vec<PendingFilterOp>) {
        if pending.is_empty() {
            return;
        }
        for op in pending.drain(..) {
            match op {
                PendingFilterOp::Delete(slot) => {
                    if let Some(filters) = self.filters.as_ref() {
                        filters.on_delete(Proof::from(ticket), slot);
                    }
                    // A secondary index keeps the slot: vacuum forgets it once
                    // nothing can reach the version, reading its key back then.
                }
                PendingFilterOp::Insert(slot, cells, old_keys) => {
                    let row_write = cells.into_row();
                    if let Some(filters) = self.filters.as_ref() {
                        filters.on_insert(Proof::from(ticket), slot, &row_write);
                    }
                    if let Some(indexes) = self.indexes.as_ref() {
                        match old_keys {
                            Some(old) => {
                                indexes.on_replace(Proof::from(ticket), slot, &old, &row_write)
                            }
                            None => indexes.on_insert(Proof::from(ticket), slot, &row_write),
                        }
                    }
                }
            }
        }
    }

    /// Whether writes have filter or index maintenance to stage.
    #[inline]
    fn maintains_indexes(&self) -> bool {
        self.filters.is_some() || self.indexes.is_some()
    }

    /// The columns that maintenance reads, by `write_order`.
    fn maintained_columns(&self) -> Vec<u32> {
        let mut columns = self.indexes.as_ref().map(|i| i.columns()).unwrap_or_default();
        columns.extend(self.filters.iter().flat_map(|f| f.columns_read()));
        columns.sort_unstable();
        columns.dedup();
        columns
    }

    /// Registers this read with the epoch registry, so reclamation cannot hand
    /// out an extent the read is about to fetch from.
    ///
    /// Inert when reclamation is off: nothing ever moves, so there is nothing
    /// to shield against and no reason to pay for the bookkeeping.
    #[inline]
    fn read_guard(&self) -> ReadTicket {
        if self.free_space.is_enabled() {
            self.readers.enter()
        } else {
            ReadTicket::inert()
        }
    }
}

impl<S: StorageIO> Table<S> {
    /// Retires every query-cache entry this table has produced so far.
    ///
    /// Must be called *after* the mutation is visible: an entry is only safe to
    /// serve if the generation it was stamped with is still current, so the
    /// bump has to follow the write it invalidates.
    ///
    /// This used to sweep the shared slot array instead, which cost a pass over
    /// every slot in the cache — ~460us at the default sizing — on each
    /// mutation, single-row inserts included, and cleared other tables'
    /// entries along the way. It also could not retire an entry that a
    /// concurrent scan had not inserted yet, so a `DELETE` racing a `SELECT`
    /// left the deleted rows cached.
    #[inline]
    pub(crate) fn invalidate_query_caches(&self) {
        self.cache_generation.fetch_add(1, AtomicOrdering::AcqRel);
    }

    /// The generation a scan starting now should stamp its cache entry with.
    #[inline]
    pub fn cache_generation(&self) -> u64 {
        self.cache_generation.load(AtomicOrdering::Acquire)
    }

    /// See the `write_generation` field.
    #[cfg(test)]
    pub(crate) fn write_generation(&self) -> u64 {
        self.write_generation.load(AtomicOrdering::Acquire)
    }

    /// Whether this table's scans consult and fill the query cache. Not a
    /// statement's own CTE or derived table (`cte::TEMP_TABLE_PREFIX`): it is
    /// created under a fresh name for one statement and dropped with it, so
    /// no later scan can ask for what it would store. Each one was a lookup
    /// that could only miss and an entry that could only evict a useful one:
    /// a query over a derived table counted a hit and a miss together.
    pub(crate) fn caches_queries(&self) -> bool {
        !self.schema.name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
    }

    /// Whether the query cache holds this table's answer to `where_clause`
    /// now (`query_cache::holds`, no hit or miss counted): a join then reads
    /// it from there rather than narrow its scan by a neighbour's keys, a
    /// scan the cache does not keep.
    pub(crate) fn scan_is_cached(&self, where_clause: &str) -> Result<bool> {
        self.data()?;
        Ok(self.caches_queries() && crate::cache::query_cache::holds(&self.cache_scope, where_clause, self.cache_generation(), None))
    }

    /// The query-cache scope and current generation: what an entry this
    /// table stores is keyed and stamped with.
    #[cfg(test)]
    pub(crate) fn cache_key(&self) -> (&str, u64) {
        (&self.cache_scope, self.cache_generation())
    }

    /// Qualifies this table's query-cache key with the database that owns it.
    ///
    /// Called once, by [`crate::core::database::Database`], before the table is
    /// shared. See [`Table::cache_scope`] for why the cache needs it.
    ///
    /// A partition keeps the scope [`Table::open_partition`] gave it: its
    /// `schema.name` is the logical table's, shared by every partition, so a
    /// scope derived from it would let one partition's cached rows answer for
    /// another's (I20).
    pub fn scope_cache_to_database(&mut self, database_id: u64) {
        if self.data.as_ref().is_some_and(|d| d.guard.is_some()) {
            log::warn!(
                "scope_cache_to_database called on partition scope {:?}; keeping it",
                self.cache_scope
            );
            return;
        }
        // A separator that cannot occur in an identifier, so `1` + `x_y` and
        // `1_x` + `y` cannot produce the same key; this instance's number
        // after it (see `cache_instance`).
        self.cache_scope = instance_scope(&format!("{}\u{0}{}", database_id, self.schema.name), self.cache_instance);
        // The counters a plain table's record is of are the database's.
        if let Some(d) = &self.data {
            d.ids.serials.set_database(database_id);
        }
    }

    pub async fn new(table_name: &str, initial_io: Arc<S>, columns: Vec<CreateColumnData>) -> Self {
        Self::new_with_constraints(table_name, initial_io, columns, &[]).await
    }

    /// A partitioned table's shell: its schema and nothing else.
    ///
    /// It opens no row, pointer, filter or sequence file, spawns no task and
    /// takes no place in the forget registry (see `enable_versioning`).
    /// Schema-only callers (describe, parameter inference, index and
    /// foreign-key lookups) work on it; every data method refuses with an
    /// error saying the table is partitioned. `io_schema`'s service is the
    /// caller's to run, as the shell owns no task to run it on.
    pub fn partition_shell(io_schema: Arc<S>, schema: TableSchema) -> Self {
        let has_unique = schema.fields.iter().any(|f| f.is_unique && !f.is_deleted)
            || !schema.unique_keys.is_empty();
        let cache_scope = schema.name.clone();
        Self {
            schema,
            schema_unreadable: false,
            schema_unread_why: None,
            io_schema,
            data: None,
            in_place_column_updates: AtomicU64::new(0).into(),
            versions: StdArc::new(ArcSwapOption::empty()),
            max_writer: StdArc::new(AtomicU64::new(0)),
            unchanged: StdArc::new(AtomicU64::new(0)),
            cleared_below: StdArc::new(CacheGuard::new(AtomicU64::new(0))),
            has_unique,
            legacy_keys_canonical: false,
            legacy_char_duplicates: Vec::new(),
            hard_locked: AtomicBool::new(false).into(),
            concurrent_processor: ConcurrentProcessor::new(),
            cache_scope,
            cache_instance: 0,
            write_lock: StdArc::new(tokio::sync::RwLock::new(())),
            unique_lock: StdArc::new(crate::core::row::key_locks::KeyLocks::new()),
            #[cfg(feature = "columnar")]
            columnar_seg: Default::default(),
            #[cfg(feature = "columnar")]
            columnar_changes: Default::default(),
            compaction_gate: StdArc::new(tokio::sync::RwLock::new(())),
            renumbered: AtomicU64::new(0),
            forget: StdArc::new(std::sync::OnceLock::new()),
            write_generation: StdArc::new(CacheGuard::new(AtomicU64::new(0))),
            dead_stamps: StdArc::new(AtomicU64::new(0)),
            cache_generation: StdArc::new(CacheGuard::new(AtomicU64::new(next_cache_generation()))),
            filters_ready: StdArc::new(CacheGuard::new(AtomicBool::new(true))),
            // Nothing watches it: the shell spawns no task.
            maintenance_alive: StdArc::new(CacheGuard::new(AtomicBool::new(false))),
            services_released: StdArc::new(tokio::sync::Notify::new()),
            maintenance_tick: StdArc::new(tokio::sync::Mutex::new(())),
            // No rows, so nothing to gate: its partitions have their own.
            gate: FileGate::detached(),
            watch: None,
            external: None,
            scan_only: StdArc::new(AtomicBool::new(false)),
            deferred_starts: parking_lot::Mutex::new(Vec::new()),
            #[cfg(feature = "logical_replication")]
            stream_layout: std::sync::OnceLock::new(),
        }
    }

    /// As [`Table::new`], but marks the named columns `UNIQUE`.
    ///
    /// Separate from `new` rather than a field on `CreateColumnData` so that
    /// adding constraints does not touch every caller that builds a column list.
    /// The name matching is case-insensitive, as column resolution is elsewhere.
    ///
    /// Uniqueness is enforced from here on: an `INSERT` or `UPDATE` that would
    /// put a duplicate in one of these columns fails instead of writing it.
    pub async fn new_with_constraints(
        table_name: &str,
        initial_io: Arc<S>,
        columns: Vec<CreateColumnData>,
        unique_columns: &[String],
    ) -> Self {
        let creating = !columns.is_empty();
        Self::new_with_constraints_sized(table_name, initial_io, columns, unique_columns, &[], creating).await
    }

    /// [`Self::new_with_constraints`], the NUMERIC columns named in `own_scale`
    /// keeping each value at its own scale ([`Self::create_schema_files_with`]).
    /// `creating`: a schema that is not there is written, of no columns too
    /// (`CREATE TABLE t ()`), where an open takes it for one that is lost.
    pub async fn new_with_constraints_sized(
        table_name: &str,
        initial_io: Arc<S>,
        columns: Vec<CreateColumnData>,
        unique_columns: &[String],
        own_scale: &[String],
        creating: bool,
    ) -> Self {
        let io_pointers = Arc::new(
            initial_io
                .create_new(format!("{}_pointers.db", table_name))
                .await,
        );

        let io_rows = Arc::new(initial_io.create_new(format!("{}.db", table_name)).await);

        let io_schema = Arc::new(
            initial_io
                .create_new(format!("{}_schema.db", table_name))
                .await,
        );

        let io_sequence = Arc::new(
            initial_io
                .create_new(format!("{}_seq.db", table_name))
                .await,
        );

        let io_pointers_clone = io_pointers.clone();
        let io_rows_clone = io_rows.clone();
        let io_schema_clone = io_schema.clone();
        let io_sequence_clone = io_sequence.clone();

        // Cleared by `Drop`. Every task spawned for this table watches it, and
        // this one has to as well: the providers' services never return on
        // their own, so a task that only joined them held an `Arc` to each
        // provider — four files' worth of handles (five before B14 retired
        // `_flt.db`), an mmap and a staging
        // buffer — for the life of the process, for every `Table` ever built.
        // A table rebuilt on each new JSON key leaked a generation per key, and
        // the process ran at the descriptor limit within the hour.
        let maintenance_alive = StdArc::new(CacheGuard::new(AtomicBool::new(true)));
        let services_released = StdArc::new(tokio::sync::Notify::new());
        spawn_provider_services(
            async move {
                tokio::join!(
                    io_rows_clone.start_service(),
                    io_pointers_clone.start_service(),
                    io_schema_clone.start_service(),
                    io_sequence_clone.start_service()
                );
            },
            maintenance_alive.clone(),
            services_released.clone(),
        );

        // Only a CREATE writes a schema. So a load that failed for an open
        // is a table whose schema
        // should have been there and was not — a recovery failure, not a new
        // table — and fabricating one both answers every later query wrongly
        // and *overwrites* whatever was still on disk.
        let mut schema_unreadable = false;
        let mut schema_unread_why = None;
        let schema = {
            let loaded = TableSchema::load(io_schema.clone()).await;
            // Files that are there and could not be read are not written over.
            let unread = loaded.as_ref().is_err_and(|e| !crate::core::torn_tail::says_no_schema(e));
            if let Ok(schema) = loaded {
                schema
            } else if !creating || unread {
                let why = loaded.err().map(|e| e.to_string()).unwrap_or_default();
                error!(
                    "table '{}' was opened but its schema could not be read; it is left \
                     unusable rather than answering queries with no columns: {}",
                    table_name, why
                );
                schema_unread_why = Some(why);
                schema_unreadable = true;
                // Deliberately not saved: the bytes on disk are the only copy
                // of the real schema, and a recovery that could not read them
                // must not replace them with an empty one.
                TableSchema::new(table_name.to_string(), false)
            } else {
                // One write of a `memory:` table's definition for the schema
                // and all its field records, not one per record.
                let _definition = io_schema.hold_definition();
                match Self::create_schema_files_with(io_schema.clone(), table_name, columns, unique_columns, own_scale).await {
                    Ok(schema) => schema,
                    // A CREATE whose schema or a field record could not be
                    // written (a full disk, a file-size limit, a refused
                    // key/value put): unusable, which `add_table` sees and
                    // discards the table for, before its catalogue row. It
                    // used to panic here, and before that the write's failure
                    // was only logged, and the CREATE succeeded with a column
                    // its files did not hold.
                    Err(e) => {
                        error!("table '{}': its schema could not be written: {}", table_name, e);
                        schema_unreadable = true;
                        schema_unread_why = Some(e.to_string());
                        TableSchema::new(table_name.to_string(), false)
                    }
                }
            }
        };

        info!("Loaded schema: {:?}", schema);

        let mut pointer_iterator = RowPointerIterator::new(io_pointers.clone()).await.unwrap();
        let last_pointer = pointer_iterator.read_last().await;
        let ids = StdArc::new(IdSource::legacy(io_sequence, last_pointer.as_ref()).await);
        let table_length = Self::recovered_length(last_pointer.as_ref(), &io_rows).await;
        let cache_scope = schema.name.clone();

        Self::assemble(Assembly {
            settings_name: table_name,
            stem: table_name,
            schema,
            schema_unreadable,
            schema_unread_why,
            io_schema,
            io_pointers,
            io_rows,
            ids,
            table_length,
            guard: None,
            cache_scope,
            maintenance_alive,
            services_released,
            watch: None,
            deferred: false,
            load_if_proven: false,
        })
        .await
    }

    /// A partition of a partitioned table (§3.4): a `Table` over the
    /// partition's three files, with the logical table's schema and id
    /// sequence, its range guard installed and its own cache scope.
    ///
    /// Loads no schema file and no `_seq.db`: the schema is the shell's clone
    /// and the ids are the logical table's. Spawns the services of the three
    /// providers it opens and, as a plain table does, its own filter, index
    /// and reclamation tasks; shared maintenance is phase 3's. A pointer file
    /// it cannot read is an error rather than a panic.
    // Called from `PartitionedTable` (S3b) on; until then only tests do.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn open_partition(p: PartitionOpen<S>) -> std::io::Result<Self> {
        let PartitionOpen {
            physical,
            seed,
            dir,
            io_schema,
            schema,
            ids,
            guard,
            cache_scope,
            mode,
            watch,
            scan_only,
            load_if_proven,
        } = p;
        use crate::core::partition::maintenance::MaintenanceMode;
        let watch = match (mode, watch) {
            (MaintenanceMode::External, Some(w)) => Some(w),
            (MaintenanceMode::External, None) => {
                return Err(std::io::Error::other("internal error: an External partition opened without its write watch"));
            }
            (MaintenanceMode::Own, _) => None,
        };
        // Fallible: a closed partition opens inside a statement (phase 3 P5b),
        // and running out of file descriptors there must fail the statement,
        // not panic it.
        let open = |name: String| {
            let (seed, dir) = (&seed, dir.as_deref());
            async move {
                match dir {
                    Some(dir) => seed.try_create_new_at(dir, name).await,
                    None => seed.try_create_new(name).await,
                }
            }
        };
        let io_pointers = Arc::new(open(format!("{}_pointers.db", physical)).await?);
        let io_rows = Arc::new(open(format!("{}.db", physical)).await?);

        let maintenance_alive = StdArc::new(CacheGuard::new(AtomicBool::new(true)));
        let services_released = StdArc::new(tokio::sync::Notify::new());
        let (rows_task, pointers_task) = (io_rows.clone(), io_pointers.clone());
        // As in `new_with_constraints`: released when the instance drops, so
        // the task does not hold the providers past it. Not for an
        // `External` partition, whose scheduler lands its staged bytes
        // (`StorageIO::land_background`).
        if watch.is_none() {
            spawn_provider_services(
                async move {
                    tokio::join!(rows_task.start_service(), pointers_task.start_service());
                },
                maintenance_alive.clone(),
                services_released.clone(),
            );
        }

        #[cfg(test)]
        let opened = if partition_test_hooks::FAIL_POINTER_OPEN.with(|f| f.replace(false)) {
            Err(std::io::Error::other("injected pointer-file read failure"))
        } else {
            RowPointerIterator::new(io_pointers.clone()).await.map_err(std::io::Error::from)
        };
        #[cfg(not(test))]
        let opened = RowPointerIterator::new(io_pointers.clone()).await.map_err(std::io::Error::from);
        // No `Table` is built on this path, so no `Drop` stops the service
        // task: left `true`, it would hold the three providers for good.
        let mut pointer_iterator = match opened {
            Ok(iterator) => iterator,
            Err(e) => {
                maintenance_alive.store(false, AtomicOrdering::Relaxed);
                services_released.notify_one();
                return Err(e);
            }
        };
        let last_pointer = pointer_iterator.read_last().await;
        let table_length = Self::recovered_length(last_pointer.as_ref(), &io_rows).await;
        // Filter settings are per logical table, like the schema.
        let settings_name = schema.name.clone();

        Ok(Self::assemble(Assembly {
            settings_name: &settings_name,
            stem: &physical,
            schema,
            schema_unreadable: false,
            schema_unread_why: None,
            io_schema,
            io_pointers,
            io_rows,
            ids,
            table_length,
            guard: Some(guard),
            cache_scope,
            maintenance_alive,
            services_released,
            watch,
            deferred: scan_only,
            load_if_proven,
        })
        .await)
    }

    /// Writes a new table's schema and its fields to `io_schema`.
    #[cfg(test)]
    #[cfg(test)]
    pub(crate) async fn create_schema_files(
        io_schema: Arc<S>,
        name: &str,
        columns: Vec<CreateColumnData>,
        unique_columns: &[String],
    ) -> std::io::Result<TableSchema> {
        Self::create_schema_files_with(io_schema, name, columns, unique_columns, &[]).await
    }

    /// [`Self::create_schema_files`], the columns named in `own_scale` (NUMERIC
    /// declared without a precision or scale, `CreateTable::own_scale_numerics`)
    /// keeping each value at its own scale in a seventeen-byte slot.
    pub(crate) async fn create_schema_files_with(
        io_schema: Arc<S>,
        name: &str,
        columns: Vec<CreateColumnData>,
        unique_columns: &[String],
        own_scale: &[String],
    ) -> std::io::Result<TableSchema> {
        let mut schema = TableSchema::new(name.to_string(), false);
        schema.save(io_schema.clone()).await?;
        for column in columns {
            let is_unique = unique_columns
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&column.name));
            let size = if column.data_type == crate::core::db_type::DbType::DECIMAL
                && own_scale.iter().any(|n| n.eq_ignore_ascii_case(&column.name))
            {
                crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE
            } else {
                column.data_type.get_size()
            };
            schema
                .try_add_field_sized(io_schema.clone(), column.name, column.data_type, size, is_unique)
                .await?;
        }
        Ok(schema)
    }

    /// The rows file's high-water mark as an open finds it.
    async fn recovered_length(last_pointer: Option<&RowPointer>, io_rows: &Arc<S>) -> u64 {
        match last_pointer {
            // End of the last row, not its start — the start would place the
            // high-water mark inside a row that already exists. The rows
            // file's own length is the floor: a row written into a
            // reclaimed extent sits below the frontier, so the last pointer
            // on its own no longer bounds the file.
            Some(row_pointer) => (row_pointer.position + row_pointer.length as u64).max(io_rows.get_len().await),
            None => 0,
        }
    }

    /// The part of opening a table that is the same for a plain table and a
    /// partition: everything after the providers, the schema and the ids.
    async fn assemble(a: Assembly<'_, S>) -> Self {
        let Assembly {
            settings_name: table_name,
            stem,
            schema,
            schema_unreadable,
            schema_unread_why,
            io_schema,
            io_pointers,
            io_rows,
            ids,
            table_length,
            guard,
            cache_scope,
            maintenance_alive,
            services_released,
            watch,
            deferred,
            load_if_proven,
        } = a;

        // Here, before the row verifier and the backfill's task: both tell a
        // reclaimed old version from damage by its transactions' outcomes.
        let versions: StdArc<ArcSwapOption<TransactionManager>> =
            StdArc::new(ArcSwapOption::empty());
        let checksums = crate::core::row_checksums::attach(&*io_rows).await;
        let row_verifier = checksums.as_ref().and_then(|sidecar| {
            crate::core::row_checksums::register_verifier(
                &*io_pointers,
                io_rows.clone(),
                sidecar.clone(),
                &table_name,
                versions.clone(),
            )
        });
        let existing_slots = io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        // Before anything is built from rows: a revocation after this point
        // may have removed a version the structures below never saw come
        // back, so a seal of this instance refuses (N26).
        let revocations_at_open = crate::core::mvcc::status::outcome_revocations();

        // The file set's word: the live one when an instance of this file set
        // is still open (a reload), else derived from `.ixm`. Writes nothing.
        let gate = FileGate::open(io_pointers.index_store_dir(), stem, schema.incarnation);
        // Every write of the file set registers on the word, at the provider
        // (`index_store::gated_io`, B12): rows and pointers, and for a plain
        // table its schema family (the sidecars inherit it) and `_seq.db`. A
        // partition's schema and row ids are the logical table's, shared by
        // every partition, so they attach to none of them.
        {
            use crate::core::index_store::gated_io::Policy;
            for io in [&io_pointers, &io_rows] {
                io.attach_write_gate(&gate, Policy::Backstop);
            }
            if guard.is_none() {
                io_schema.attach_write_gate(&gate, Policy::Backstop);
                ids.io.attach_write_gate(&gate, Policy::Backstop);
            }
        }

        // `_flt.db`, retired (docs/persistent-indexes.md §5, B14): deleted at
        // every open before anything is written, after `.ixs` is durably
        // unlinked when an `.ixm` makes it evidence. A file set with no
        // directory has no snapshot and no gate to start `Unknown`; its
        // provider family deletes the file.
        let flt = if gate.has_files() {
            gate.retire_flt()
        } else {
            Self::retire_flt_through_provider(&io_pointers, stem).await;
            FltAtOpen::Absent
        };

        let filter_settings = crate::core::filter::settings::settings();
        // The filter a rebuild starts from, and what a loaded one must match.
        // None for a statement's own temporary (a CTE's or derived
        // table's rows): it is written once and read about once, and
        // keeping a filter over it cost its every insert a hash per column
        // (TPC-H Q21's two grouped reads, 1.5 million rows each, spent a
        // tenth of their time there) for a scan or two.
        // Nor for a column-only table, whose row files hold the few rows
        // that wait to be moved into its row groups, and are read whole.
        let template = (filter_settings.table_enabled(table_name)
            && !schema.special.is_column_only()
            && !table_name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX))
        .then(|| TableFilters::for_table(table_name, &schema.fields))
            .filter(|f| !f.is_empty());
        // Only a file set that can be sealed pays for it: a statement's
        // temporary relation is memory-backed and opens per statement.
        // A key/value table is sealed too, validated by its store
        // (docs/kv-partitions.md §2): its two files' states as recovered,
        // read before anything of this instance writes.
        let on_store = !gate.has_files()
            && match (io_pointers.kv_state_now(), io_rows.kv_state_now()) {
                (Some(_), Some(_)) => true,
                _ => false,
            };
        let shape_hash = if gate.has_files() || on_store { crate::core::index::shape_of(&schema) } else { 0 };
        let mut kv_loaded = None;

        // The open's proof (§4): every check, writing nothing. When it
        // passes, the snapshot's FILTER section is loaded instead of
        // rebuilt, with vacuum's clear horizon; otherwise the filter
        // rebuilds below exactly as before. The word's state stays the
        // marker log's either way (N21): a rejected `CLEAN` is still `Clean`,
        // so the first write makes `DIRTY` durable, and only a load vouches.
        // The INDEX sections a proven snapshot holds (B17), for the index
        // load below.
        let mut proven_indexes = None;
        let loaded: Option<Option<(TableFilters, u64)>> = if gate.has_files() {
            use crate::core::index_store::open_proof::{self, Reject};
            let expected = crate::core::index_store::identity::Identity {
                incarnation: schema.incarnation,
                slot_epoch: gate.slot_epoch(),
                n_slots: existing_slots,
                pointers_len: io_pointers.get_len().await,
                rows_len: io_rows.get_len().await,
                versions: crate::core::index_store::identity::VersionTuple::current(
                    crate::core::filter::persist::FORMAT_VER,
                ),
                shape_hash,
                filter_config_hash: template.as_ref().map_or(0, |f| f.config_hash()),
            };
            let outcome = open_proof::prove(&gate, &flt, &expected, template.is_some()).and_then(|mut proven| {
                let filter = proven.filter.take();
                // A crash delta: the slots after the capture have no codes,
                // whatever frontier the image recorded; the backfill below
                // starts at the capture's count.
                let l = match (filter, template.as_ref()) {
                    (Some(bytes), Some(t)) => t
                        .load_sealed(&bytes, existing_slots, proven.delta_from)
                        .map(Some)
                        .map_err(|e| Reject::FilterLoad(format!("{e:?}")))?,
                    _ => None,
                };
                proven_indexes = Some(proven);
                Ok(l)
            });
            match outcome {
                Ok(l) => {
                    open_proof::note_loaded();
                    info!(
                        "{}: loaded the filter from its index snapshot ({} slots); no rebuild",
                        stem, existing_slots
                    );
                    Some(l)
                }
                Err(why) => {
                    open_proof::note_rejected(stem, &why);
                    #[cfg(test)]
                    open_proof::note_rejected_at(gate.ixm_path(), &why);
                    // This open's structures are not the snapshot's, whatever
                    // a live word said of the instance before it (§3 rule 2).
                    gate.set_vouched(false);
                    None
                }
            }
        } else if on_store {
            use crate::core::index_store::{kv_snapshot, open_proof};
            let now = io_pointers.kv_state_now().zip(io_rows.kv_state_now()).map(|(pointers, rows)| {
                kv_snapshot::KvIdentity { pointers, rows }
            });
            let expected = crate::core::index_store::identity::Identity {
                incarnation: schema.incarnation,
                slot_epoch: 0,
                n_slots: existing_slots,
                pointers_len: io_pointers.get_len().await,
                rows_len: io_rows.get_len().await,
                versions: crate::core::index_store::identity::VersionTuple::current(
                    crate::core::filter::persist::FORMAT_VER,
                ),
                shape_hash,
                filter_config_hash: template.as_ref().map_or(0, |f| f.config_hash()),
            };
            let stored = match io_rows.kv_read_sidecar().await {
                Ok(stored) => Ok(stored),
                Err(e) => Err(open_proof::Reject::SnapshotUnreadable(e.to_string())),
            };
            let outcome = stored.and_then(|stored| {
                let now = now.ok_or(open_proof::Reject::Excluded)?;
                let mut proven = kv_snapshot::prove(stored, &now, &expected, template.is_some())?;
                let filter = proven.filter.take();
                let l = match (filter, template.as_ref()) {
                    (Some(bytes), Some(t)) => t
                        .load_sealed(&bytes, existing_slots, None)
                        .map(Some)
                        .map_err(|e| open_proof::Reject::FilterLoad(format!("{e:?}")))?,
                    _ => None,
                };
                proven_indexes = Some(proven);
                kv_loaded = Some(now);
                Ok(l)
            });
            match outcome {
                Ok(l) => {
                    open_proof::note_loaded();
                    info!(
                        "{}: loaded the filter from its key/value snapshot ({} slots); no rebuild",
                        stem, existing_slots
                    );
                    Some(l)
                }
                Err(why) => {
                    open_proof::note_rejected(stem, &why);
                    None
                }
            }
        } else {
            None
        };
        let was_loaded = loaded.is_some();
        let mut cleared_at_open = 0;
        let filters = match (loaded, template) {
            (Some(Some((f, cleared_below))), _) => {
                cleared_at_open = cleared_below;
                Some(StdArc::new(f))
            }
            (Some(None), _) => None,
            (None, Some(f)) => {
                // Rows already on disk predate the filter, so they stay
                // candidates until a backfill indexes them. Correct from the
                // first query; just not yet selective.
                let build = gate::build_token();
                f.set_unindexed_prefix(Proof::from(&build), existing_slots);
                Some(StdArc::new(f))
            }
            (None, None) => None,
        };

        let filters_ready = StdArc::new(CacheGuard::new(AtomicBool::new(true)));
        let free_space = StdArc::new(FreeSpace::new(crate::vacuum_enabled()));
        let readers = StdArc::new(ReaderRegistry::new());
        let compaction_gate = StdArc::new(tokio::sync::RwLock::new(()));

        // Secondary indexes are built from the table on a task of their own,
        // like the filter backfill: `Table::new` returns at once, writes
        // maintain the indexes from this moment, and queries use them once the
        // build has covered every row that was already there.
        let indexes = {
            // Paged under the table's own directory when the residency asks
            // for it (docs/disk-indexes.md); a table without one (memory,
            // key/value, a mirrored pool) keeps its indexes in memory.
            let placement = io_pointers
                .index_store_dir()
                .filter(|dir| !crate::core::index::paged::memory_forced(dir))
                .map(|dir| crate::core::index::paged::Placement::for_table(&dir, stem));
            let indexes = crate::core::index::for_schema_in(&schema, placement.as_ref());
            (!indexes.is_empty()).then(|| StdArc::new(indexes))
        };
        // Loaded from the snapshot's INDEX sections when the proof passed and
        // `index_snapshot.index_storage` is `snapshot`, else built from rows
        // as before (docs/persistent-indexes.md §4, B17;
        // `index_store::load`). A load raises the file set's barrier here,
        // before the open returns: a write's first ticket waits for it.
        let filter_vouches = was_loaded
            && !filters.as_ref().is_some_and(|f| f.resume_slot() < existing_slots)
            && gate.state() == crate::core::index_store::gate_word::GateState::Clean;
        let index_sections = StdArc::new(AtomicBool::new(false));
        let index_origin = StdArc::new(std::sync::atomic::AtomicU8::new(0));
        let closed = StdArc::new(AtomicBool::new(false));
        let mut indexes_vouch = true;
        let mut index_load = false;
        // The open's one-shot starts: run now, or by `ensure_full` for a
        // scan-only open (`DeferredStart`).
        let mut starts: Vec<DeferredStart> = Vec::new();
        if let Some(indexes) = indexes.clone() {
            use crate::core::index_store::load;
            let storage = load::settings::index_storage_of(gate.dir(), stem);
            let plan = load::plan(&indexes, storage, proven_indexes.as_ref());
            let loading = matches!(plan, load::Plan::Load { .. });
            // A snapshot whose INDEX sections this open does not load is not
            // what a seal would write now (§3 rule 2).
            indexes_vouch = !load::captures(&indexes, storage) || loading;
            index_load = loading;
            // Read now, before any compaction can start: a build may mark the
            // indexes ready only if no renumbering began or ended while it
            // ran, and a load only if none did since the open proved the
            // snapshot.
            let epoch_at_open = indexes.epoch();
            let name = table_name.to_string();
            let gate_task = gate.clone();
            let index_sections_task = index_sections.clone();
            let index_origin_task = index_origin.clone();
            let closed_task = closed.clone();
            let io_pointers_task = io_pointers.clone();
            let io_rows_task = io_rows.clone();
            let fields = schema.fields.clone();
            let readers_task = readers.clone();
            let compactions = compaction_gate.clone();
            let alive = maintenance_alive.clone();
            starts.push(Box::new(move || {
                // A load's barrier is raised here, before the start returns,
                // so a routed read waits for the load (`load_wait`) rather
                // than scan, and a write whose ticket takes the slow path
                // waits too. On a word already `Dirty` a write's ticket takes
                // the fast path and writes during the load: sound, since a
                // load is a union with what writes inserted (`index_store::
                // load`'s module docs: `load_sorted` merges, a paged run is
                // adopted as the oldest, a failed load clears and rebuilds).
                let barrier = matches!(plan, load::Plan::Load { .. }).then(|| gate_task.loads().raise());
                tokio::spawn(async move {
                    if !alive.load(AtomicOrdering::Relaxed) {
                        return;
                    }
                    // Deferred by a scan-only open, a load of the sections its
                    // proof found stands unless the slots moved since: renumbered
                    // (a compaction), or more of them (nothing with a write path
                    // writes before the upgrade, so none should be). A vacuum
                    // tick's reclamation or a forget sweep's neutralizing may
                    // have written meanwhile with no write path; neither adds a
                    // slot or changes what a row's indexed values are, so the
                    // loaded index is still a superset of the rows. Run at the
                    // open, this is the open's own plan.
                    let plan = match plan {
                        load::Plan::Load { .. }
                            if indexes.epoch() != epoch_at_open
                                || io_pointers_task.get_len().await / ROW_POINTER_RECORD_LEN as u64 != existing_slots =>
                        {
                            load::Plan::BuildInstead("the slots changed after its scan-only open")
                        }
                        plan => plan,
                    };
                    let loading = matches!(plan, load::Plan::Load { .. });
                    let opened = load::OpenIndexes {
                        name,
                        indexes: indexes.clone(),
                        epoch: if loading { epoch_at_open } else { indexes.epoch() },
                        n_slots: existing_slots,
                        gate: gate_task.clone(),
                        // A build drops it at once (`open_indexes`).
                        barrier,
                        vouch: filter_vouches,
                        sections_in_snapshot: index_sections_task,
                        origin: index_origin_task,
                        closed: closed_task,
                    };
                    let build = gate::build_token();
                    load::open_indexes(&build, opened, plan, |from| {
                        build_indexes(
                            &indexes,
                            &io_pointers_task,
                            &io_rows_task,
                            &fields,
                            Some(&readers_task),
                            Some(&compactions),
                            from,
                        )
                    })
                    .await;
                });
            }));
        }

        // The filter's backfill, when it has one, runs on this task. No
        // caller ever pays for it: `Table::new` returns immediately.
        // Whether the task has anything to backfill is knowable now, so a table
        // with nothing to do reports ready immediately rather than after the
        // task has been scheduled. Otherwise `filters_ready()` races on a fresh
        // table, where the answer is trivially yes. A loaded filter covers
        // every slot, so it has nothing to do.
        let needs_backfill = filters.as_ref().is_some_and(|f| {
            filter_settings.backfill_on_open() && f.resume_slot() < existing_slots
        });
        // A load vouches for the word only when the loaded filter is all this
        // instance has: one that still backfills differs from the snapshot,
        // which the next clean point rewrites (§3 rule 3). With INDEX
        // sections to load, their load vouches once it succeeds (B17).
        if filter_vouches && indexes_vouch && !index_load {
            gate.set_vouched(true);
        }

        if filters.is_some() {
            filters_ready.store(!needs_backfill, AtomicOrdering::Release);
        }
        if let Some(filters) = filters.clone().filter(|_| needs_backfill) {
            let versions_task = versions.clone();
            let ready = filters_ready.clone();
            let alive = maintenance_alive.clone();
            let io_pointers_task = io_pointers.clone();
            let io_rows_task = io_rows.clone();
            let fields = schema.fields.clone();
            let stem_task = stem.to_string();
            // The backfill reads row bytes by pointer, exactly as a query does,
            // so it has to hold a reader epoch for the same reason: an extent it
            // is fetching from must not be reclaimed underneath it. Indexing
            // another row's bytes would not fail — it would silently build a
            // filter that prunes rows that do match.
            let readers_task = readers.clone();
            let compactions = compaction_gate.clone();
            // Read now, before any compaction can start. One that runs after
            // this demotes the filter, and only its own rebuild, or the next
            // open's backfill, may report it ready again.
            let epoch_at_open = filters.renumber_epoch();

            starts.push(Box::new(move || { tokio::spawn(async move {
                let resume = filters.resume_slot();
                if resume < existing_slots && alive.load(AtomicOrdering::Relaxed) {
                    let started = std::time::Instant::now();
                    match backfill_into(
                        &filters,
                        &io_pointers_task,
                        &io_rows_task,
                        &fields,
                        resume,
                        Some(&readers_task),
                        Some(&compactions),
                        Some(&versions_task),
                    )
                    .await
                    {
                        // Nothing is written: the filter persists only at a
                        // clean point (docs/persistent-indexes.md §5).
                        Ok(_) => info!(
                            "{}: filter backfilled over {} slots in {:.3} s",
                            stem_task,
                            existing_slots - resume,
                            started.elapsed().as_secs_f64()
                        ),
                        Err(e) => {
                            error!("Filter backfill failed, continuing unfiltered: {}", e)
                        }
                    }
                }
                // Queries before this point are correct, just unfiltered.
                if filters.renumber_epoch() == epoch_at_open {
                    ready.store(true, AtomicOrdering::Release);
                }
            }); }));
        }

        // Reclamation runs on its own task for the same reason filter
        // maintenance does: a scan of the whole pointer file is not something a
        // caller should ever find itself waiting behind.
        let vacuum_stats = StdArc::new(VacuumStats::default());
        let write_generation = StdArc::new(CacheGuard::new(AtomicU64::new(0)));
        let dead_stamps = StdArc::new(AtomicU64::new(0));
        // Restored from the snapshot when the filter was loaded (§2), before
        // vacuum's first tick: its codes below the bound are already empty.
        let cleared_below = StdArc::new(CacheGuard::new(AtomicU64::new(cleared_at_open)));
        // The sidecar counts as much as the flags: this is what decides whether
        // the write lock is taken, and a table whose only constraints are
        // table-level would otherwise be checked without it.
        let has_unique = schema.fields.iter().any(|f| f.is_unique && !f.is_deleted)
            || !schema.unique_keys.is_empty();
        let cache_instance = next_cache_generation();
        let cache_generation = StdArc::new(CacheGuard::new(AtomicU64::new(cache_instance)));
        let cache_scope = instance_scope(&cache_scope, cache_instance);
        let write_lock = StdArc::new(tokio::sync::RwLock::new(()));
        let forget = StdArc::new(std::sync::OnceLock::new());
        let maintenance_tick = StdArc::new(tokio::sync::Mutex::new(()));

        let mut vacuum = None;
        if crate::vacuum_enabled() {
            let service = VacuumService {
                table_name: schema.name.clone(),
                io_pointers: io_pointers.clone(),
                io_rows: io_rows.clone(),
                free_space: free_space.clone(),
                readers: readers.clone(),
                stats: vacuum_stats.clone(),
                alive: maintenance_alive.clone(),
                tick: maintenance_tick.clone(),
                mutations: write_generation.clone(),
                dead_stamps: dead_stamps.clone(),
                versions: versions.clone(),
                filters: filters.clone(),
                indexes: indexes
                    .clone()
                    .map(|ix| {
                        let fetch = Self::build_fetch_for(&schema.fields, &ix.columns());
                        (ix, fetch)
                    }),
                cleared_below: cleared_below.clone(),
                config: VacuumConfig::default(),
                write_lock: write_lock.clone(),
                compaction_gate: compaction_gate.clone(),
                cache_generation: cache_generation.clone(),
                forget: forget.clone(),
                gate: StdArc::downgrade(&gate),
            };
            // An `External` partition's service is ticked by its scheduler.
            if watch.is_some() {
                vacuum = Some(service);
            } else {
                service.spawn();
            }
        }

        // What a seal of this instance reads, and the idle checkpoint's
        // watcher over it (docs/persistent-indexes.md §3, B13).
        let seal = StdArc::new(table_seal::SealParts {
            name: stem.to_string(),
            gate: gate.clone(),
            io_pointers: io_pointers.clone(),
            io_rows: io_rows.clone(),
            own: guard.is_none().then(|| (io_schema.clone(), ids.io.clone())),
            filters: filters.clone(),
            indexes: indexes.clone(),
            filters_ready: filters_ready.clone(),
            versions: versions.clone(),
            incarnation: schema.incarnation,
            shape_hash,
            cleared_below: cleared_below.clone(),
            legacy_flt: flt == FltAtOpen::LegacyPair,
            revocations_at_open,
            retired: AtomicBool::new(false),
            closed,
            index_sections,
            stands_on_snapshot: AtomicBool::new(was_loaded && !on_store),
            index_origin,
            on_store,
            kv_sealed: parking_lot::Mutex::new(kv_loaded),
        });
        // A scan-only open whose snapshot proved loadable, with the budget's
        // room, opens full after all (`PartitionOpen::load_if_proven`).
        let deferred = deferred && !(load_if_proven && index_load);
        // Set while a scan-only open's starts wait; the unit reads it.
        let scan_only_unit = StdArc::new(AtomicBool::new(deferred));
        let external = match &watch {
            Some(watch) => {
                let sealer = table_seal::IdleSealer::new(&seal, maintenance_alive.clone(), cache_generation.clone());
                let unit = StdArc::new(table_maintenance::ExternalUnit::new(
                    io_rows.clone(),
                    io_pointers.clone(),
                    maintenance_alive.clone(),
                    watch.clone(),
                    vacuum.take(),
                    sealer,
                    scan_only_unit.clone(),
                ));
                let weak: std::sync::Weak<dyn crate::core::partition::maintenance::Unit> =
                    StdArc::downgrade(&(unit.clone() as StdArc<dyn crate::core::partition::maintenance::Unit>));
                watch.attach(weak);
                Some(unit)
            }
            None => {
                table_seal::spawn_idle_watcher(&seal, maintenance_alive.clone(), cache_generation.clone());
                None
            }
        };
        // The audit of a load, 1 in `index_snapshot.audit_rate` (§4, B18),
        // after the index start that raises the load's barrier.
        {
            let parts = table_audit::AuditParts {
                seal: seal.clone(),
                fields: schema.fields.clone(),
                readers: readers.clone(),
                compactions: compaction_gate.clone(),
                alive: maintenance_alive.clone(),
                cache_generation: cache_generation.clone(),
            };
            starts.push(Box::new(move || table_audit::spawn_after_load(parts)));
        }
        // A full open starts everything now; a scan-only one keeps it for
        // its upgrade (`ensure_full`).
        let scan_only_flag = scan_only_unit;
        let deferred_starts = if deferred {
            starts
        } else {
            for start in starts {
                start();
            }
            Vec::new()
        };
        // A plain table's descriptors come off the partitions' open budget
        // (`partition::budget`, which counts them); on a server the soft
        // limit is raised as they grow. A memory-backed relation holds none.
        if guard.is_none() && io_pointers.index_store_dir().is_some() {
            crate::core::partition::budget::note_plain_open();
        }

        #[cfg(feature = "columnar")]
        let columnar_changes: StdArc<crate::core::columnar::store::Changes> = Default::default();
        // Its row groups carry transaction ids of their own: known to the
        // forget sweep before one can run.
        #[cfg(feature = "columnar")]
        if schema.special.is_column_only() {
            let alive = maintenance_alive.clone();
            crate::core::columnar::store::register_only(
                &*io_pointers,
                columnar_changes.clone(),
                io_schema.clone(),
                compaction_gate.clone(),
                move || alive.load(AtomicOrdering::Acquire),
            );
        }
        Self {
            schema,
            schema_unreadable,
            schema_unread_why,
            io_schema,
            data: Some(TableData {
                seal,
                io_pointers,
                io_rows,
                ids,
                len: AtomicU64::new(table_length).into(),
                guard,
                filters,
                indexes,
                free_space,
                readers,
                vacuum_stats,
                row_verifier,
                checksums,
            }),
            versions,
            max_writer: StdArc::new(AtomicU64::new(0)),
            unchanged: StdArc::new(AtomicU64::new(0)),
            cleared_below,
            has_unique,
            legacy_keys_canonical: false,
            legacy_char_duplicates: Vec::new(),
            in_place_column_updates: AtomicU64::new(0).into(),
            hard_locked: AtomicBool::new(false).into(),
            concurrent_processor: ConcurrentProcessor::new(),
            cache_scope,
            cache_instance,
            write_lock,
            unique_lock: StdArc::new(crate::core::row::key_locks::KeyLocks::new()),
            #[cfg(feature = "columnar")]
            columnar_seg: Default::default(),
            #[cfg(feature = "columnar")]
            columnar_changes,
            compaction_gate,
            renumbered: AtomicU64::new(0),
            forget,
            write_generation,
            dead_stamps,
            cache_generation,
            filters_ready,
            maintenance_alive,
            services_released,
            maintenance_tick,
            gate,
            watch,
            external,
            scan_only: scan_only_flag,
            deferred_starts: parking_lot::Mutex::new(deferred_starts),
            #[cfg(feature = "logical_replication")]
            stream_layout: std::sync::OnceLock::new(),
        }
    }

    /// Whether this instance was opened scan-only and has not been upgraded
    /// yet ([`Self::ensure_full`]): its indexes neither load nor build, and
    /// answer nothing (they are not ready), and its filter prunes only if
    /// the open loaded it from the snapshot.
    pub fn is_scan_only(&self) -> bool {
        self.scan_only.load(AtomicOrdering::Acquire)
    }

    /// Upgrades a scan-only instance (phase 3 P5b-2b): runs the starts its
    /// open deferred (the index load or build, the filter backfill, the
    /// load audit), once. Called before any write takes its ticket
    /// (`enter_write`) and when a routed access reaches the instance, so a
    /// write never touches the indexes before a load's barrier is raised:
    /// the starts run under the lock, and the flag clears only after them,
    /// so a caller that finds it clear, or waited on the lock, sees every
    /// start made. Scans racing it are unaffected: an index answers only
    /// once ready, before and after.
    pub fn ensure_full(&self) {
        if !self.scan_only.load(AtomicOrdering::Acquire) {
            return;
        }
        let mut starts = self.deferred_starts.lock();
        for start in starts.drain(..) {
            start();
        }
        self.scan_only.store(false, AtomicOrdering::Release);
    }

    /// The file set's write gate.
    pub fn gate(&self) -> &StdArc<FileGate> {
        &self.gate
    }

    /// Vacuum's clear horizon now (§2), for tests of its persistence (B14).
    #[cfg(test)]
    pub(crate) fn cleared_below_for_tests(&self) -> u64 {
        self.cleared_below.load(AtomicOrdering::Acquire)
    }

    /// The family a write path's ticket on this file set is kept for (§2
    /// layer 1, Ticket ownership): inside an owner scope of this database,
    /// the scope's lock owner, whose record keeps a ticket on the file set
    /// until the owner is released, after the outcome is final; the ticket a
    /// write path holds is then a second count beside it, for its mutations'
    /// proofs. `None` outside every scope (a table written with no statement
    /// around it: tests, tools): the ticket is transient, given back when the
    /// caller drops it.
    ///
    /// Every write path takes `gate::ticket(&self.gate, self.family())` after
    /// the table lock and before `compaction_gate`, `write_lock`, the key
    /// stripes and row locks, and before its first in-memory index or filter
    /// mutation and its first data-file write. In `Clean` or `Unknown` the
    /// ticket makes `DIRTY` durable first (T1).
    #[inline]
    pub(crate) fn family(&self) -> Option<gate::Family> {
        let manager = self.versions.load_full()?;
        let owner = crate::core::mvcc::owner::family_for(&manager)?;
        Some(gate::Family { manager, owner })
    }

    /// Who gives out this table's transactions: none for a table built
    /// outside a database.
    #[cfg(feature = "columnar")]
    pub(crate) fn transactions(&self) -> Option<StdArc<TransactionManager>> {
        self.versions.load_full()
    }

    /// The addresses of this table's in-memory structures, for the census
    /// (`index_store::census`): the filter, the indexes and every index in
    /// them.
    #[cfg(test)]
    pub(crate) fn census_structures(&self) -> Vec<usize> {
        let Ok(d) = self.data() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(f) = d.filters.as_ref() {
            out.push(StdArc::as_ptr(f) as usize);
        }
        if let Some(ix) = d.indexes.as_ref() {
            out.push(StdArc::as_ptr(ix) as usize);
            out.extend(ix.list.iter().map(|l| StdArc::as_ptr(l) as usize));
            out.extend(ix.gin.iter().map(|g| StdArc::as_ptr(g) as usize));
        }
        out
    }

    /// The paths of this table's own files, for the census: rows, pointers,
    /// filter sidecar and, for a plain table, schema and sequence.
    #[cfg(test)]
    pub(crate) fn census_files(&self) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        let mut push = |io: &S| {
            if let Some(dir) = io.get_location() {
                out.push(std::path::Path::new(&dir).join(io.get_name()));
            }
        };
        push(&self.io_schema);
        if let Ok(d) = self.data() {
            push(&d.io_pointers);
            push(&d.io_rows);
            push(&d.ids.io);
        }
        out
    }

    /// Retires this instance (§7 step 2): its maintenance stops, and any
    /// vacuum work in flight on it (the reclamation service's current
    /// sweep, a manual `VACUUM`) has finished when this returns. Reads
    /// through an instance a statement still holds keep working: retiring
    /// stops only the background writers, so the reload that replaces this
    /// instance never has two maintenance tasks on one set of files.
    ///
    /// Called with ACCESS EXCLUSIVE held on the table's name (or with no
    /// lock owner at all), so no statement is using the instance. The flag
    /// goes first: a sweep in flight checks it between batches and while it
    /// waits for a permit, which bounds the wait below.
    pub async fn retire(&self) {
        self.maintenance_alive.store(false, AtomicOrdering::Release);
        let _joined = self.maintenance_tick.lock().await;
        // §7 step 2(a): a retired instance never snapshots. A running seal
        // of it is cancelled (a no-op once it is publishing) and waited for,
        // so none is still writing the file set's `.ixs` or `.ixm` when the
        // caller goes on to copy, rewrite or drop the files (B13).
        if let Ok(d) = self.data() {
            d.seal.retired.store(true, AtomicOrdering::Release);
            let _ = self.gate.word().cancel_seal();
            let _sealed = self.gate.maintenance().lock().await;
        }
        // A freeze and a compaction check the flag once they hold this gate:
        // after this none writes row groups or moves rows, in files that are
        // another table's by then.
        //
        // A plain table is not waited for. Its compactions (`VACUUM FULL`,
        // `executor::compact_partition`) run under ACCESS EXCLUSIVE on its
        // name, as this does, so none is in flight here; those that hold no
        // lock are of column-only tables. And the gate is held shared by
        // reads, which the caller lets read on and which would be waited for
        // too.
        if self.schema.special.is_columnar() {
            let _frozen = self.compaction_gate.write().await;
            #[cfg(feature = "columnar")]
            crate::core::columnar::store::writes_ended(self).await;
        }
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only()
            && let Ok(d) = self.data()
        {
            crate::core::columnar::store::unregister_only(&*d.io_pointers);
            // The instance that follows this one is told which row groups
            // were made of rows that had waited: an older snapshot still
            // sees them there.
            crate::core::columnar::store::carry_moved(self).await;
        }
    }

    /// The exclusive close of a partition opened `External`
    /// (docs/partitioning.md §7.2, phase 3 P5b), by its partitioned table
    /// once it owns this instance alone: retired as a schema change retires
    /// one, its unit's round in flight waited out, then its staged appends
    /// landed, so the closed file set keeps every byte in its main files and
    /// nothing of this instance writes once its successor opens. An instance
    /// a schema change retired first is left as it was: the successor that
    /// change opened over the same files lands what it staged.
    ///
    /// With `seal`, the file set is sealed first (P5b-2, §7.2 point 3), as
    /// shutdown seals: background writers stopped and joined, the unit's
    /// round waited out, then an optional seal, which writes a snapshot only
    /// when this instance holds something the published one lacks (a
    /// write since, or indexes it rebuilt rather than loaded) and every
    /// index and the filter are ready, and lands the staged appends itself.
    /// Nothing else writes the file set meanwhile: the caller owns the
    /// instance alone. A seal that skips or fails leaves the next open to
    /// rebuild, as before; one cut by a crash leaves a snapshot its marker
    /// log does not vouch for, which no open trusts (`index_store::seal`).
    pub(crate) async fn close_exclusive(&self, seal: bool) {
        let already = self.is_retired();
        // A seal only when it can publish (P5b-2b): an instance whose
        // indexes or filter are not ready (a scan-only one, or one closed
        // before its build or backfill finished) is not eligible, and the
        // seal would first take its transient ticket, marking the file set's
        // snapshot `DIRTY` for nothing: the next open would rebuild instead
        // of loading it.
        let seal = seal && !self.is_scan_only() && self.ready_to_seal();
        if seal && !already {
            self.quiesce_for_shutdown().await;
            if let Some(unit) = &self.external {
                unit.quiesce().await;
            }
            #[cfg(test)]
            let sealed = if close_seal_hooks::skipped() {
                crate::core::index_store::seal::SealOutcome::Excluded
            } else {
                self.seal_snapshot(crate::core::index_store::gate_word::SealKind::Optional).await
            };
            #[cfg(not(test))]
            let sealed = self.seal_snapshot(crate::core::index_store::gate_word::SealKind::Optional).await;
            ::log::debug!("partition {} sealed at close: {sealed:?}", self.schema.name);
        }
        self.retire().await;
        if let Some(unit) = &self.external {
            unit.quiesce().await;
        }
        if already {
            return;
        }
        if let Ok(d) = self.data() {
            // A landing the gate refuses, or one that fails, leaves the bytes
            // in `.tmp`, which the next open of the file set lands.
            for io in [&d.io_rows, &d.io_pointers] {
                for _ in 0..3 {
                    if !io.land_background().await {
                        break;
                    }
                }
            }
        }
    }

    /// Whether this instance's indexes (if any) and filter are ready: what a
    /// seal's eligibility asks of them.
    fn ready_to_seal(&self) -> bool {
        self.filters_ready().unwrap_or(false)
            && self.indexes().ok().and_then(|ix| ix.as_ref().map(|ix| ix.is_ready())).unwrap_or(true)
    }

    /// Whether [`Table::retire`] has run (or the table was dropped, or is a
    /// shell, which runs no maintenance).
    pub fn is_retired(&self) -> bool {
        !self.maintenance_alive.load(AtomicOrdering::Acquire)
    }

    /// The highest id the sequence reservation covers, for tests.
    #[cfg(test)]
    pub(crate) fn ids_reserved_upto(&self) -> Result<u64> {
        Ok(self.data()?.ids.reserved_upto.load(AtomicOrdering::Acquire))
    }

    /// See [`TableData::reserve_insert_id`].
    #[cfg(test)]
    pub(crate) async fn reserve_insert_id(&self) -> Result<IdsInFlight<'_>> {
        Ok(self.data()?.ids.reserve_insert_id().await)
    }

    /// Puts this table under MVCC.
    ///
    /// Until this is called, reclamation treats the `deleted` flag as the whole
    /// truth, which is what it meant before versioning existed.
    ///
    /// # Precondition
    ///
    /// `DELETE` must already stamp `xmax` rather than setting `deleted`. A table
    /// that still writes the flag would have reclamation read it as "deleted
    /// before versioning, so no snapshot can see it" and free rows an open
    /// transaction is about to read. The two changes belong in one step; this is
    /// not a switch to flip ahead of the write path.
    pub fn enable_versioning(&self, manager: StdArc<TransactionManager>) {
        // Registered with the manager's forget registry at the horizon already
        // forgotten — which the files this table opens satisfy, having been
        // part of a registered table when that horizon was reached. Once per
        // table object: a second call would register a second handle.
        //
        // Not for a shell. It has no rows, so no sweep ever advances its
        // handle, and a handle that never advances holds the database's
        // forget horizon down for good: the status bitmap would then grow
        // without limit. Its partitions register for themselves.
        //
        // Nor for a partition opened `External`: its forget horizon is its
        // slot's pin, which its partitioned table's one handle covers
        // (docs/partitioning.md §7.2), so a reopen or close of the partition
        // never moves the registry.
        if !self.is_shell() && self.watch.is_none() {
            let _ = self.forget.set(manager.register_table());
        }
        if let Ok(d) = self.data() {
            d.vacuum_stats.attach(manager.clone());
        }
        self.versions.store(Some(manager));
    }

    /// This table's forget horizon, once versioning is enabled.
    pub fn forget_horizon(&self) -> Option<TxId> {
        self.forget.get().map(|h| h.horizon())
    }

    /// Runs a forget sweep now. See [`crate::core::vacuum::neutralize_aborted`].
    /// A partition opened `External` sweeps through its slot
    /// (`PinBoard::sweep`), which records `SWEPT` and moves the slot's pin.
    pub async fn neutralize_aborted_now(&self) -> std::io::Result<crate::core::vacuum::NeutralizeReport> {
        let d = self.data()?;
        if let Some(watch) = &self.watch {
            return Box::pin(watch.sweep_now()).await;
        }
        let (Some(manager), Some(handle)) = (self.versions.load_full(), self.forget.get()) else {
            return Ok(Default::default());
        };
        let parts = crate::core::vacuum::NeutralizeParts {
            io_pointers: &*d.io_pointers,
            write_lock: &self.write_lock,
            compaction_gate: &self.compaction_gate,
            readers: &d.readers,
            free_space: &d.free_space,
            cache_generation: &self.cache_generation,
            dead_stamps: &self.dead_stamps,
            drain_timeout: std::time::Duration::from_secs(crate::vacuum_drain_timeout_secs()),
            alive: None,
            gate: Some(&self.gate),
        };
        crate::core::vacuum::neutralize_aborted(&parts, &manager, handle).await
    }

    /// Enters a partition's write watch (docs/partitioning.md §7.2, §7.3):
    /// every write path calls this first, before its ticket, and holds the
    /// guard to its end. A clean partition's first writer makes its pin
    /// durable here, before any stamp. `None` on every table but a partition
    /// opened `External`.
    ///
    /// A `SERIAL` value the caller is about to write is covered on disk
    /// here, for a partition by its watch and otherwise by the table itself
    /// ([`Table::cover_serials`]).
    async fn enter_write(&self) -> Result<Option<crate::core::partition::maintenance::WriteGuard<'_>>> {
        // A scan-only instance is upgraded before its first write's ticket,
        // so a load's barrier is up before anything is written (P5b-2b).
        self.ensure_full();
        match &self.watch {
            None => {
                self.cover_serials().await?;
                Ok(None)
            }
            Some(watch) => watch.enter().await.map(Some),
        }
    }

    /// A mark that no other table of this process ever had and that the next
    /// write takes away; 0 when there has been one since the last
    /// [`Table::mark_unchanged`]. Two looks that find the same mark have seen
    /// the same rows, when no writer held the table's lock at the first.
    pub fn unchanged_mark(&self) -> u64 {
        self.unchanged.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The table's mark, a new one if a write has taken it away.
    pub fn mark_unchanged(&self) -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let new = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match self.unchanged.compare_exchange(0, new, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst) {
            Ok(_) => new,
            Err(now) => now,
        }
    }

    /// Notes that `written_by` has stamped a version here.
    ///
    /// Its outcome record has to be on disk before the write is reported as
    /// successful, and only the transactions that reach this need pay for that
    /// — see [`TransactionManager::mark_wrote`]. Called from the write paths
    /// rather than decided from the shape of the statement, because a `SELECT`
    /// with a data-modifying CTE writes rows through exactly these paths.
    /// [`Self::note_write`] for row groups `written_by` adds to or drops
    /// from a column-only table, which no row write announces.
    #[cfg(feature = "columnar")]
    pub(crate) fn note_columnar_write(&self, written_by: TxId) {
        self.note_write(written_by);
        self.invalidate_query_caches();
    }

    /// The database whose change stream this table's rows are reported to.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn stream_database(&self) -> Option<u64> {
        crate::core::cdc::database_of_scope(&self.cache_scope)
    }

    /// The table as its rows' changes are told of it: made with the first
    /// one. A schema change opens the table anew, so it stays right.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn stream_layout(&self) -> &StdArc<crate::core::cdc::Layout> {
        self.stream_layout.get_or_init(|| StdArc::new(crate::core::cdc::Layout::of(&self.schema)))
    }

    /// The database whose Raft group this table's rows are recorded for.
    #[cfg(all(feature = "columnar", feature = "sharding_raft"))]
    pub(crate) fn shard_database(&self) -> Option<u64> {
        crate::core::shard::capture::database_of_scope(&self.cache_scope)
    }

    /// What a shard's Raft group is told of `row`, which goes: the row, or,
    /// of a column-only table, what names it.
    #[cfg(feature = "sharding_raft")]
    fn gone_row(&self, row: &Row) -> crate::core::shard::capture::Op {
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() {
            return crate::core::columnar::store::named::gone_row(self, row);
        }
        crate::core::shard::capture::Op::Delete {
            table: self.schema.name.clone(),
            old: crate::core::shard::capture::image_of_row(row),
        }
    }

    /// Deletes, as `deleted_by`, the rows of a column-only table's row files
    /// that `visibility` sees: those [`crate::core::columnar::store::move_waiting`]
    /// has written as row groups.
    ///
    /// `among`: only those of them it says yes to. `within`: where they are,
    /// if that is known.
    #[cfg(feature = "columnar")]
    pub(crate) async fn delete_waiting_rows(
        &self,
        deleted_by: TxId,
        visibility: Visibility,
        among: Option<&(dyn Fn(&RowPointer) -> bool + Send + Sync)>,
        within: Option<&Within>,
    ) -> Result<u64> {
        self.data()?;
        let fetch = Self::build_full_row_fetch(&self.schema.fields);
        let deleted = self.delete_rows_locked("", fetch, None, deleted_by, Some(visibility), None, None, among, None, within).await?;
        Ok(deleted.unwrap_or_default())
    }

    /// Stamps, as deleted by `tx` too, the rows of a column-only table's row
    /// files that `before`, `tx`'s own snapshot, sees and `now` does not:
    /// others deleted them since. How many. `tx` has put them where it finds
    /// them, or wants none of them, and would read them by another layout
    /// here ([`crate::core::columnar::store::apart`]).
    ///
    /// The stamp of who deleted a row is lost by it: the caller has the files
    /// kept aside, whose copy a rollback puts back.
    #[cfg(feature = "columnar")]
    pub(crate) async fn stamp_replaced(&self, tx: TxId, before: &Visibility, now: &Visibility) -> Result<u64> {
        let d = self.data()?;
        self.note_write(tx);
        // As a DELETE takes them (`delete_rows_locked`).
        let _watch = self.enter_write().await?;
        let _ticket = gate::ticket(&self.gate, self.family()).await?;
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();
        let _write = self.write_lock.write().await;
        let slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let mut txn = d.io_pointers.begin_txn();
        let mut stamped = 0u64;
        let mut at = 0;
        while at < slots {
            let n = (slots - at).min(4096);
            let mut bytes = vec![0u8; n as usize * ROW_POINTER_RECORD_LEN];
            if let Err(e) = d.io_pointers.read_data_into_buffer(&mut (at * ROW_POINTER_RECORD_LEN as u64), &mut bytes).await {
                d.io_pointers.abort_txn(txn).await;
                return Err(e);
            }
            for (record, slot) in bytes.chunks_exact(ROW_POINTER_RECORD_LEN).zip(at..) {
                let mut p = RowPointer::from_slice(record.try_into().expect("one record"));
                if !before.visible(p.deleted, p.xmin, p.xmax) || now.visible(p.deleted, p.xmin, p.xmax) {
                    continue;
                }
                if let Err(e) = p.delete(d.io_pointers.clone(), slot * ROW_POINTER_RECORD_LEN as u64, Some(txn), tx).await {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e.into());
                }
                stamped += 1;
            }
            at += n;
            if crate::core::wal::should_break_transaction(&*d.io_pointers) {
                d.io_pointers.commit_durable(txn).await?;
                txn = d.io_pointers.begin_txn();
            }
        }
        d.io_pointers.commit_durable(txn).await?;
        // (Counted as dead by who deleted them.)
        self.write_generation.fetch_add(1, AtomicOrdering::AcqRel);
        if stamped > 0 {
            self.invalidate_query_caches();
        }
        Ok(stamped)
    }

    /// The slots that rows written from now on are put in.
    #[cfg(feature = "columnar")]
    pub(crate) async fn slots_from_here(&self) -> std::io::Result<Within> {
        let d = self.data()?;
        // (The length and the count are of one numbering.)
        let _gate = self.compaction_gate.read().await;
        Ok(Within::from(d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64, self.renumbered.load(AtomicOrdering::Acquire)))
    }

    /// [`Self::slots_from_here`] from `slot` on. The caller holds the gate
    /// the slot was read under.
    #[cfg(feature = "columnar")]
    pub(crate) fn slots_from(&self, slot: u64) -> Within {
        Within::from(slot, self.renumbered.load(AtomicOrdering::Acquire))
    }

    /// The first slot `within` names; 0 once a compaction has renumbered
    /// them. The caller holds the gate.
    #[cfg(feature = "columnar")]
    pub(crate) fn first_slot_within(&self, within: Option<&Within>) -> u64 {
        within.filter(|w| w.renumbered == self.renumbered.load(AtomicOrdering::Acquire)).map_or(0, |w| w.slots.next_candidate(0))
    }

    /// What a write's scan looks at: the slots `within` names, or what the
    /// indexes and filters give for its clause. The caller holds the gate.
    async fn candidates_of_write(
        &self,
        d: &TableData<S>,
        within: Option<&Within>,
        where_clause: &str,
        limit: Option<u64>,
    ) -> Option<Arc<CandidateBitmap>> {
        if let Some(within) = within
            && within.renumbered == self.renumbered.load(AtomicOrdering::Acquire)
        {
            return Some(within.slots.clone());
        }
        self.candidates_for(d, where_clause, limit).await
    }

    /// A row on its way into a column-only table's row groups, held to what
    /// [`Self::insert_row_in_txn`] holds one to before it writes it.
    #[cfg(feature = "columnar")]
    pub(crate) fn hold_loaded(&self, row: &mut RowWrite) -> std::result::Result<(), String> {
        self.hold_text_lengths(row, |_| true, true)
    }

    fn note_write(&self, written_by: TxId) {
        // Before any row is written, so before the writer can commit: a
        // snapshot that sees the commit is taken after this is visible.
        self.max_writer.fetch_max(written_by, std::sync::atomic::Ordering::SeqCst);
        // Read first: only the first write after a mark was given has the
        // line to itself.
        if self.unchanged.load(std::sync::atomic::Ordering::SeqCst) != 0 {
            self.unchanged.store(0, std::sync::atomic::Ordering::SeqCst);
        }
        if let Some(manager) = self.versions.load().as_ref() {
            manager.mark_wrote(written_by);
        }
    }

    /// Appended to a write-conflict message when the statement had applied
    /// NOTHING before it conflicted.
    ///
    /// PostgreSQL does not abort the second writer of a row: under
    /// `READ COMMITTED` it blocks until the first transaction ends and then
    /// re-evaluates **that statement**, leaving earlier statements of the same
    /// transaction untouched. Re-running a statement that has written nothing
    /// yet is exactly equivalent to having blocked, so the executor may do it;
    /// re-running one that had already applied rows would double-apply them,
    /// which is why the marker is conditional. Stripped before the message
    /// reaches a client.
    pub(crate) const CONFLICT_RETRYABLE: &'static str = " [retryable]";

    /// How a version stands for a uniqueness check by `writer`, judged by
    /// outcome rather than by a snapshot (see `find_row_with_value`), or
    /// `None` when it holds no key: decided before the version's row is
    /// fetched. Only a creator or deleter at or above `floor` (the running
    /// set's minimum, [`RunningFloor`]) can be a commit not yet retired;
    /// that question waits for [`Self::settle_occupancy`], once the
    /// version's value has matched. Below the floor a recorded commit is
    /// retired for good, so a version deleted that long ago is skipped here,
    /// unfetched, as it was before the running set was asked at all.
    fn occupancy(
        manager: &crate::core::mvcc::transaction::TransactionManager,
        pointer: &RowPointer,
        writer: TxId,
        visibility: &crate::core::mvcc::Visibility,
        floor: &mut RunningFloor,
    ) -> Option<Occupancy> {
        use crate::core::mvcc::transaction::TxOutcome;
        let mut creator = manager.outcome(pointer.xmin);
        if pointer.deleted || creator == TxOutcome::Aborted {
            return None;
        }
        #[cfg(test)]
        occupancy_test_hook::between_reads();
        // "In progress" from a transaction this process is not running is one
        // that died with an earlier process (a crash leaves its outcome bits
        // unset): aborted, never in flight. Read as in flight, it held its
        // unique value for ever, and every later write of the value was
        // replayed on 40001 without end.
        //
        // The outcome is read again once `running` says no: the first read
        // can predate a commit that has since finished, since a commit
        // records its outcome and only then leaves `running`. Taken from the
        // first read, a version committed between the two reads counted as
        // a dead process's and was skipped, and a concurrent undelete wrote
        // the same partial key a second time (`partial_unique_index`, CI
        // 2026-12-02; reproduced by a 16-client undelete stress at round
        // 286). Read after `running` is clear, `InProgress` is final.
        if creator == TxOutcome::InProgress
            && !manager.is_running(pointer.xmin)
            && !manager.is_running(manager.top_level(pointer.xmin))
        {
            creator = manager.outcome(pointer.xmin);
            if creator == TxOutcome::InProgress || creator == TxOutcome::Aborted {
                return None;
            }
        }
        if pointer.xmax != NO_TX && !visibility.deleted_by_reader(pointer.xmax) {
            if manager.outcome(pointer.xmax) == TxOutcome::Committed {
                // Deleted, unless the delete's commit is recorded and not yet
                // retired: until then a snapshot still shows the version.
                // Retired, it is free, and decided here, unfetched — unless
                // the check's snapshot does not see the delete: then the
                // version that replaced it may have entered the index after
                // the check sampled it (`Superseded`, `Supersessions`).
                if floor.retired(manager, pointer.xmax) {
                    if visibility.sees_delete(pointer.xmax) {
                        return None;
                    }
                    return Some(Occupancy::Superseded(pointer.xmax));
                }
                return Some(Occupancy::DeletedBy(pointer.xmax));
            }
        } else if pointer.xmax != NO_TX {
            return None;
        }
        // Our own uncommitted row is a real duplicate, not a race: retrying
        // would find it again. Only another transaction's unfinished write is
        // worth waiting out. "Our own" is the whole transaction, savepoints
        // included: a key the block wrote before `SAVEPOINT` (or in one since
        // released) and written again inside one was "being written by
        // another transaction", 40001 where PostgreSQL says 23505, and
        // `transaction()` retries replayed it for nothing. A rolled-back
        // savepoint's rows are `Aborted`, refused above.
        let mine = pointer.xmin == writer || manager.top_level(pointer.xmin) == manager.top_level(writer);
        Some(match creator {
            TxOutcome::InProgress if !mine => Occupancy::InFlight(pointer.xmin),
            TxOutcome::Committed if !mine && !floor.retired(manager, pointer.xmin) => {
                Occupancy::Committed(pointer.xmin)
            }
            _ => Occupancy::Held,
        })
    }

    /// Whether a matched version's key is in flight (`Some(true)`: the
    /// statement replays, waiting on the transaction named to
    /// `conflict_wait`), held (`Some(false)`), or free after all (`None`).
    ///
    /// A commit recorded but not yet retired (`TransactionManager::
    /// unfinished`) is still in flight here, in both directions. An insert of
    /// a key whose own insert was in that window read the key as taken, and
    /// its `ON CONFLICT DO UPDATE` then read at a snapshot that could not see
    /// the row, updated nothing and reported `INSERT 0 0`; an insert of a key
    /// whose delete was in that window wrote it and committed while a
    /// snapshot still showed the deleted row: the key twice
    /// (`rql::row_lock_handover_tests`).
    ///
    /// An insert of a key whose DELETE is still in progress is refused with
    /// 23505 at once, as before (`occupancy` counts the version as held):
    /// PostgreSQL waits for that DELETE instead. Only a delete whose commit
    /// is recorded waits here.
    fn settle_occupancy(
        manager: Option<&crate::core::mvcc::transaction::TransactionManager>,
        occupancy: Option<Occupancy>,
    ) -> Option<bool> {
        let (manager, occupancy) = match (manager, occupancy) {
            (Some(manager), Some(occupancy)) => (manager, occupancy),
            _ => return Some(false),
        };
        let blocker = match occupancy {
            Occupancy::Held => return Some(false),
            Occupancy::InFlight(creator) => creator,
            Occupancy::Committed(creator) if manager.is_running(creator) => creator,
            Occupancy::Committed(_) => return Some(false),
            Occupancy::DeletedBy(deleter) if manager.is_running(deleter) => deleter,
            Occupancy::DeletedBy(_) | Occupancy::Superseded(_) => return None,
        };
        // The writer of a key in flight is the transaction the replay waits
        // for (slice B6, finding L1).
        crate::core::rql::conflict_wait::note_blocker(blocker);
        Some(true)
    }

    /// Refuses a write to a version another transaction has already retired.
    ///
    /// Without this, two transactions can update the same row and both succeed:
    /// the second one's snapshot still shows the *old* version, so it relocates
    /// from the same base and appends a second replacement. Once both commit,
    /// two versions of one row are visible and the row is duplicated — and the
    /// update that was overwritten is silently lost.
    ///
    /// First updater wins. The second is told to retry, naming the transaction
    /// it met (`conflict_wait::note_blocker`); the executor's retry waits for
    /// that transaction to end, with a wait-for edge (slice B6, finding L1),
    /// and replays, which under `READ COMMITTED` is PostgreSQL's block and
    /// re-evaluate, and under `REPEATABLE READ` conflicts again and reports.
    fn check_write_conflict(&self, pointer: &RowPointer, writer: TxId) -> Result<()> {
        if pointer.xmax == NO_TX || pointer.xmax == writer {
            return Ok(());
        }
        let Some(manager) = self.versions.load_full() else {
            return Ok(());
        };
        // An aborted retirement never happened, so the version is still ours to
        // take.
        if manager.outcome(pointer.xmax) == crate::core::mvcc::TxOutcome::Aborted {
            return Ok(());
        }
        // The transaction to wait for, for the retry that replays this
        // (slice B6, finding L1): carried beside the error, not in its text.
        crate::core::rql::conflict_wait::note_blocker(pointer.xmax);
        Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            format!(
                "could not serialize access due to concurrent update of row {} \
                 of relation \"{}\" (transaction {} got there first)",
                pointer.row_id(),
                self.schema.name,
                pointer.xmax
            ),
        )
        .into())
    }

    /// A row another transaction holds `FOR UPDATE`, met as the write loop
    /// marked it (`RowMarker::mark`). The statement is retryable, as a write
    /// conflict is, whatever it wrote before this row (the storage
    /// transaction is given up): the retry waits for the holder to end and
    /// replays, which under `READ COMMITTED` is PostgreSQL's wait for the
    /// lock.
    fn locked_row((message, holder): (String, TxId)) -> std::io::Error {
        if holder != NO_TX {
            crate::core::rql::conflict_wait::note_blocker(holder);
            return std::io::Error::new(std::io::ErrorKind::WouldBlock, format!("{}{}", message, Self::CONFLICT_RETRYABLE));
        }
        std::io::Error::other(message)
    }

    /// The visibility rule for a statement running under `tx`.
    ///
    /// An unversioned table admits every untombstoned row, which is what it did
    /// before MVCC existed. `FROZEN_TX` on a *versioned* table still takes a
    /// snapshot: the statement is outside any transaction, but other
    /// transactions may be in flight and their rows must stay hidden.
    pub fn visibility_for(&self, tx: TxId) -> Visibility {
        self.renewed(self.kept_visibility_for(tx))
    }

    /// [`Self::visibility_for`] before what `tx` has done to this table is
    /// asked: the rule for any table, which a statement may share.
    fn kept_visibility_for(&self, tx: TxId) -> Visibility {
        match self.versions.load_full() {
            Some(manager) => Visibility::for_snapshot(manager.snapshot(tx), manager),
            None => Visibility::All,
        }
    }

    /// `seen` as it is for this table: a block that keeps its snapshot, and
    /// has emptied the table or written every row of it again, reads it as of
    /// then (`TransactionManager::renew`).
    #[inline]
    pub(crate) fn renewed(&self, seen: Visibility) -> Visibility {
        if let Visibility::AsOf { snapshot, manager } = &seen
            && let Some(now) = manager.renewed_as(snapshot, &self.schema.name)
        {
            return Visibility::for_snapshot(now, manager.clone());
        }
        seen
    }

    /// Whether this is a relation a statement made for itself (a CTE's or a
    /// derived table's), read by that statement alone. Not a session's
    /// temporary table, which shares the prefix and outlives the statement.
    pub(crate) fn is_statement_relation(&self) -> bool {
        crate::core::rql::cte::is_statement_relation(&self.schema.name)
    }

    /// [`Table::visibility_for`] for a query: inside a read-only statement,
    /// the snapshot every read of that statement shares
    /// ([`crate::core::rql::statement_snapshot`]). An unversioned table reads
    /// everything, whatever the statement holds.
    pub fn read_visibility_for(&self, tx: TxId) -> Visibility {
        self.renewed(self.shared_visibility_for(tx))
    }

    /// [`Self::read_visibility_for`] for a statement that reads several tables
    /// by the one it gets: each is asked for its own of it ([`Self::renewed`]).
    pub(crate) fn shared_visibility_for(&self, tx: TxId) -> Visibility {
        let versions = self.versions.load();
        let Some(manager) = versions.as_ref() else {
            return Visibility::All;
        };
        // A session's temporary table is read as any table: it outlives the
        // statement, and the transaction that last wrote it.
        if self.is_statement_relation() {
            // It holds this statement's rows and no others, so it is read as
            // the transaction that filled it: the reader's id may be another
            // of the statement's (none at all for a subquery, a savepoint
            // for a write in a block), under which the rows did not show.
            let filled_by = self.last_writer();
            if filled_by > crate::core::mvcc::transaction::FROZEN_TX {
                return self.visibility_for(filled_by);
            }
            return crate::core::rql::statement_snapshot::get_or_take_derived(manager, tx, || self.kept_visibility_for(tx));
        }
        let noting = crate::core::rql::statement_snapshot::Noting::Table(&self.max_writer);
        crate::core::rql::statement_snapshot::get_or_take_noting(manager, noting, || self.kept_visibility_for(tx))
    }

    /// What this table is known by to `statement_snapshot::passing_over`.
    #[cfg(feature = "columnar")]
    pub(crate) fn writer_mark(&self) -> &StdArc<AtomicU64> {
        &self.max_writer
    }

    /// The highest transaction id that ever wrote this table (since it was
    /// opened): a snapshot whose `xmin` is above it sees every write there is.
    pub(crate) fn last_writer(&self) -> TxId {
        self.max_writer.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The snapshot a write's statement already read under, when it read
    /// before writing (its subqueries, CTE bodies, join sources): the rows
    /// it writes are scanned under it, so they are the rows those reads
    /// described ([`crate::core::rql::statement_snapshot::kept`]). `None`
    /// for an unversioned table and for a statement that read nothing yet,
    /// whose write takes its own under the write lock.
    /// [`Self::statement_visibility`] for a write that takes its snapshot
    /// under the write lock and needs none before it (no foreign-key work):
    /// the choice is deferred to the lock ([`Self::target_visibility_under_lock`]),
    /// and `None` comes back, unless the reads' tables are unknown.
    pub fn statement_visibility_deferred(&self, tx: TxId) -> Option<Visibility> {
        let versions = self.versions.load();
        let manager = versions.as_ref()?;
        if crate::core::rql::statement_snapshot::defer_target(manager, tx, &self.max_writer) {
            return None;
        }
        crate::core::rql::statement_snapshot::target_visibility(manager, tx, || self.kept_visibility_for(tx)).map(|seen| self.renewed(seen))
    }

    /// The snapshot a write scans under when its caller passed none: taken
    /// now, under the write lock, and settled against a deferred target
    /// (`statement_snapshot::settle_target`).
    fn target_visibility_under_lock(&self, tx: TxId) -> Visibility {
        self.renewed(crate::core::rql::statement_snapshot::settle_target(&self.max_writer, tx, self.kept_visibility_for(tx)))
    }

    pub fn statement_visibility(&self, tx: TxId) -> Option<Visibility> {
        let versions = self.versions.load();
        let manager = versions.as_ref()?;
        crate::core::rql::statement_snapshot::target_visibility(manager, tx, || self.kept_visibility_for(tx)).map(|seen| self.renewed(seen))
    }

    /// The rule for `tx` as of now, ignoring a snapshot it has pinned.
    ///
    /// For a rewrite of the table rather than a query of it: every row that is
    /// committed now, plus `tx`'s own uncommitted ones. See
    /// `TransactionManager::snapshot_now` for why a pinned snapshot is the
    /// wrong lens for that.
    pub fn visibility_now_for(&self, tx: TxId) -> Visibility {
        match self.versions.load_full() {
            Some(manager) => Visibility::for_snapshot(manager.snapshot_now(tx), manager),
            None => Visibility::All,
        }
    }

    /// Announces a read of the row file: while the ticket is held, no bytes
    /// of a version it may have found are given to another row, and the
    /// outcome of no stamp it may have read is forgotten.
    pub(crate) fn reading(&self) -> std::io::Result<crate::core::vacuum::ReadTicket> {
        Ok(self.data()?.read_guard())
    }

    /// Samples what the transaction system can vouch for, for one sweep.
    #[inline]
    pub fn version_horizon(&self) -> VersionHorizon {
        match self.versions.load_full() {
            Some(manager) => VersionHorizon::sample(&manager),
            None => VersionHorizon::unversioned(),
        }
    }

    /// Runs a reclamation scan now, ignoring the size thresholds the background
    /// service applies.
    ///
    /// Publishing still waits for queries older than the scan to finish; if
    /// they do not within the configured drain timeout the report comes back
    /// with `deferred` set and nothing is published.
    pub async fn vacuum_now(&self) -> Result<VacuumReport> {
        let d = self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Maintenance)?;
        // Joined by `retire`, like the service's own sweeps.
        let _tick = self.maintenance_tick.lock().await;
        let config = VacuumConfig::default();
        let horizon = self.version_horizon();
        let index_fetch = d
            .indexes
            .as_ref()
            .map(|ix| Self::build_fetch_for(&self.schema.fields, &ix.columns()));
        let ctx = crate::core::vacuum::ReclaimContext {
            horizon: &horizon,
            filters: d.filters.as_deref(),
            cleared_below: &self.cleared_below,
            indexes: d.indexes.as_deref().zip(index_fetch.as_ref()),
            compaction_gate: Some(&self.compaction_gate),
            alive: Some(&self.maintenance_alive),
            gate: Some(&self.gate),
            stats: Some(&*d.vacuum_stats),
        };
        let report = crate::core::vacuum::run_once(
            &*d.io_pointers,
            &*d.io_rows,
            &d.free_space,
            &d.readers,
            &ctx,
            &config,
            true,
        )
        .await?;
        Ok(report)
    }

    /// Rewrites the table so live rows and live pointer records sit in one
    /// contiguous run at the front of their files, then gives the tail back to
    /// the filesystem.
    ///
    /// This is the counterpart to the background service, which fills holes but
    /// never closes them: a heap fragmented into holes smaller than the rows
    /// being inserted stays large, tombstoned pointer records are scanned
    /// forever, and neither file ever shrinks. Compaction addresses all three,
    /// at the cost of stopping every other operation on the table for its
    /// duration — the same trade `VACUUM FULL` makes.
    ///
    /// # In place, and safe to interrupt
    ///
    /// No temporary copy of the table is made. Rows are visited in increasing
    /// source position and every target is at or below its source, so a move can
    /// never overwrite bytes a later move still needs.
    ///
    /// Each move is its own transaction, and each leaves the table valid rather
    /// than merely leaving it recoverable:
    ///
    /// * A row move writes the bytes at the new offset and updates the pointer
    ///   to match, together. A pointer never names bytes that are not its own.
    /// * A slot move writes the record at its new slot and tombstones the old
    ///   one, together. The record is live at exactly one slot throughout — a
    ///   copy that left the source live would make the row appear twice.
    ///
    /// So a crash mid-compaction loses only the batch in flight. What is left is
    /// a table that is partly compacted and entirely correct, and the next run
    /// picks up where this one stopped.
    ///
    /// Truncation happens last. The cut is logged, so a replay makes it too,
    /// after the records from before it. The log is checkpointed first where
    /// it can be, which leaves a replay less to do. A provider
    /// that cannot truncate reports `truncation_unsupported` and keeps the
    /// tail — the space is reusable either way, just not returned.
    ///
    /// A retired instance is left as it is, with an empty report: its files
    /// are its successor's, or gone.
    ///
    /// Asked to stop (the statement's timeout, a cancel request, a client
    /// that has gone, the server's stop for an automatic one), it ends with
    /// an `Interrupted` error where the table is valid: before anything
    /// moved, or after the batch it was in is committed.
    ///
    /// Waits for the [`CompactionPermit`], except inside a statement, which
    /// may hold the table's lock (a query that has a column-only table's rows
    /// moved): there it ends at once with [`FILES_BEING_COPIED`] while a copy
    /// is made, and the table is compacted later. A caller that has to have
    /// it done under the lock takes the permit as described there and calls
    /// [`Self::compact_permitted`].
    pub async fn compact(&self) -> Result<CompactReport> {
        self.data()?;
        let permit = if crate::core::mvcc::owner::in_scope() {
            CompactionPermit::try_now().ok_or_else(|| std::io::Error::new(std::io::ErrorKind::WouldBlock, FILES_BEING_COPIED))?
        } else {
            CompactionPermit::wait().await?
        };
        self.compact_permitted(&permit).await
    }

    /// [`Self::compact`] under a permit the caller took.
    pub(crate) async fn compact_permitted(&self, _permit: &CompactionPermit) -> Result<CompactReport> {
        let d = self.data()?;
        // Phase timings for the closing log line: a stall reported against a
        // compaction is told apart (gate wait, moves, checkpoint, rebuild).
        let started = std::time::Instant::now();
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Maintenance)?;
        // A ticket first, before the exclusive gate (§6 step 1, §2 lock order:
        // readers never queue behind a seal through compaction's exclusive
        // hold), so `DIRTY` is durable before anything below is issued.
        let _watch = self.enter_write().await?;
        let ticket = gate::ticket(&self.gate, self.family()).await?;

        // Exclusive: rows are about to move, so nothing may be holding a pointer
        // to one. Every read and write path takes this shared.
        #[cfg(test)]
        compact_test_hooks::gate_point(1);
        let _gate = self.compaction_gate.write().await;
        // Not every caller holds the table's lock: the one after an export's
        // or a move's commit has only this instance, which a schema change
        // may have retired while it waited. Checked with the gate held: such a
        // caller's table is column-only, and there [`Table::retire`] waits for
        // the gate after it sets the flag.
        if self.is_retired() {
            return Ok(CompactReport::default());
        }
        // Before a slot moves: a compaction that fails has moved some.
        self.renumbered.fetch_add(1, AtomicOrdering::AcqRel);
        // The express lane's reads take no part in the gate: their cells
        // are closed and waited empty (`ReaderRegistry::lane_close`).
        let _lanes = d.readers.lane_close().await;
        // (A freeze holds the gate shared: none runs until the rows are
        // where they stay.)
        #[cfg(feature = "columnar")]
        crate::core::columnar::store::unfreeze(self).await?;
        #[cfg(test)]
        compact_test_hooks::gate_point(2);
        let gated = std::time::Instant::now();

        // Sampled before the barrier below, so every deleter this compaction
        // will count as reclaimable had left the running set, and so had its
        // outcome recorded, by the time the barrier ran.
        let horizon = self.version_horizon();
        // What is dead is decided from deleters' outcomes held in memory, and
        // the moves below overwrite those versions' bytes and slots in durable
        // batches. An asynchronous commit's outcome (or a synchronous one's,
        // before its sync) is not on disk yet, and a power cut would undo the
        // delete while the row's bytes already belong to another row. So the
        // outcomes are made durable first, and nothing moves if they cannot be.
        if let Err(e) = crate::core::vacuum::outcome_barrier(&*d.io_pointers, &horizon) {
            error!(
                "Compaction of {}: the outcomes of the deleted rows could not be made durable \
                 ({}); nothing was moved",
                self.schema.name, e
            );
            return Err(e.into());
        }

        // What moves where, and that every row to move can be read, before the
        // first effect. A row that is not whole in the file, two that overlap
        // or one that cannot be read, and the table stays as it is.
        let (live, dead_rows, moves, compacted_rows_len) = match plan_compaction(d, &horizon).await {
            Ok(plan) => plan,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => return Err(e.into()),
            Err(e) => {
                error!("Compaction of {} given up, nothing was moved: {}", self.schema.name, e);
                return Err(e.into());
            }
        };
        if let Some(why) = asked_to_stop() {
            return Err(why.into());
        }

        // The slot epoch, durably, before the first effect (§6 step 2): its
        // own WAL transaction in the directory's `rdb.ixe`, synced with the
        // directory log, so any replay that contains a move contains the
        // bump, and a snapshot taken under the old numbering never matches
        // the data again. Nothing has moved if it fails.
        if let Err(e) = self.gate.bump_epoch(&*d.io_pointers).await {
            error!(
                "Compaction of {}: the slot epoch could not be recorded ({}); nothing was moved",
                self.schema.name, e
            );
            return Err(e);
        }

        // Nothing on the free list survives compaction — every extent it names
        // is about to be somewhere else. Quarantined batches go too, and a
        // vacuum sweep that computed extents from the old layout (it releases
        // this gate before publishing) publishes nothing.
        d.free_space.begin_relayout();

        // Cached answers hold row pointers, and rows are about to move. Retired
        // now rather than only on success: a compaction that fails part-way has
        // already moved rows durably, and a cached pointer would then read
        // whatever another row moved over its old bytes. No query can store a
        // new entry while this gate is held exclusively. The success tail
        // retires them again for the rebuild it did.
        self.invalidate_query_caches();
        self.write_generation.fetch_add(1, AtomicOrdering::AcqRel);

        // From here rows move (phase 1) and slots are renumbered (phase 2), so
        // everything keyed by slot stops being trusted now, not only once the
        // rebuild at the end starts: a failure part-way through phase 2 leaves
        // rows at new slots, and an index or filter still answering by the old
        // numbering prunes them silently. Both stay demoted until a rebuild
        // under the new numbering completes; a failed compaction leaves them
        // demoted (no snapshot is sealed while demoted, so a reopened table
        // rebuilds both).
        // Phase 1 is included because the open-time build and backfill hold
        // this gate only a few rows at a time (`gate_turns`): their epoch
        // check is what stops anything they read before rows moved from being
        // published, and them from reading on in files that were cut.
        //
        // A snapshot on disk describes a slot layout that is about to stop
        // existing: the ticket taken above made `DIRTY` durable and
        // `rdb.ixe`'s epoch moved, so no reopen trusts it.
        let n_slots_before = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let renumbering = self.begin_renumbering(d, n_slots_before, &ticket).await;

        let mut report = CompactReport {
            live_rows: live.len() as u64,
            dead_rows,
            ..Default::default()
        };

        let mut pointers = live;

        // Every way out of the two move phases ends the open storage
        // transaction. One left open after a failed write holds the log's
        // pending count up, and the log can then never be checkpointed again —
        // which is how a deployed node's log grew without bound.
        macro_rules! or_abort {
            ($result:expr, $txn:expr) => {
                match $result {
                    Ok(value) => value,
                    Err(e) => {
                        d.io_pointers.abort_txn($txn).await;
                        return Err(e.into());
                    }
                }
            };
        }

        // --- Phase 1: pack the row bytes ---
        let mut buffer: Vec<u8> = Vec::new();
        let mut txn = d.io_rows.begin_txn();
        // Why the compaction is to stop, once it was asked to. The batch it is
        // in is committed all the same: it is whole after every move.
        let mut stopped: Option<std::io::Error> = None;
        let mut asking = Asking::default();

        for (index, target) in moves {
            #[cfg(test)]
            compact_test_hooks::before_row_move(report.rows_moved);
            stopped = asking.after(buffer.len());
            if stopped.is_some() {
                break;
            }
            let record = &mut pointers[index];
            let length = record.pointer.length as usize;

            // Given up, not skipped: the rows after it are packed over where
            // it is, and the file is cut below it. The batches already
            // committed leave the table valid.
            let read = read_row_to_move(&*d.io_rows, record, &mut buffer).await;
            if let Err(e) = &read {
                error!("Compaction of {} given up part-way: {}", self.schema.name, e);
            }
            or_abort!(read, txn);

            // The row's checksum entry moves with it. Checked first: a row
            // whose bytes no longer match keeps its old CRC, so the move does
            // not bless the damage (`core::row_checksums`).
            if let Some(sums) = d.checksums.as_ref() {
                use crate::core::row_checksums::{Entry, Verdict, check, crc};
                let carried = match check(sums, record.slot, record.pointer.position, &buffer) {
                    Verdict::Match => Some(crc(&buffer)),
                    Verdict::Mismatch { stored, found } => {
                        error!(
                            "Compaction: the row in slot {} at {} does not match its checksum (stored {stored:08x}, \
                             read {found:08x}); moved as it is, still marked",
                            record.slot, record.pointer.position
                        );
                        Some(stored)
                    }
                    // Not checksummed before: from here it is.
                    Verdict::Unchecked => Some(crc(&buffer)),
                };
                if let (Some(c), Ok(length)) = (carried, u32::try_from(length)) {
                    sums.write(txn, record.slot, Entry { position: target, length, crc: c }).await;
                }
            }
            // Bytes and pointer in one transaction: a pointer that survived
            // without its bytes would name someone else's row.
            let _ = d.io_rows.write_data_txn(txn, target, &buffer).await;
            record.pointer.position = target;
            let token = or_abort!(
                record
                    .pointer
                    .save_at_in_txn(
                        &*d.io_pointers,
                        record.slot * ROW_POINTER_RECORD_LEN as u64,
                        txn,
                    )
                    .await,
                txn
            );
            let _ = token;

            report.rows_moved += 1;

            // Test-only: the row moves so far commit as a batch, and the next
            // batch fails, as an ENOSPC part-way through phase 1 would.
            #[cfg(test)]
            if compact_test_hooks::FAIL_PHASE1_AFTER_ROW_MOVES.with(|h| h.get()) == Some(report.rows_moved) {
                compact_test_hooks::FAIL_PHASE1_AFTER_ROW_MOVES.with(|h| h.set(None));
                or_abort!(d.io_pointers.commit_durable(txn).await, txn);
                return Err(std::io::Error::other("injected failure part-way through phase 1"));
            }

            // A failed commit has to stop the compaction, not just be noted.
            // Targets are at or below their sources, so the *next* row's move
            // can land on the bytes this one was supposed to have vacated — if
            // this batch is not durable and the next one is, a restart finds a
            // pointer naming bytes that were overwritten. Interrupting is safe;
            // continuing past a failure is not.
            if crate::core::wal::should_break_transaction(&*d.io_rows) {
                or_abort!(d.io_pointers.commit_durable(txn).await, txn);
                txn = d.io_rows.begin_txn();
            }
        }
        or_abort!(d.io_pointers.commit_durable(txn).await, txn);

        // --- Phase 2: pack the pointer records ---
        //
        // `collect_live` returns records in slot order, and the target lags the
        // source by however many tombstones have been passed, so a destination
        // is always at or below its source and always lands on a slot that holds
        // a tombstone. No live record is ever written over.
        //
        // The filter is not updated per move — every slot address changes, so it
        // is rebuilt wholesale at the end. That renumbering is exactly why this
        // cannot run incrementally in the background alongside a live filter.
        let mut txn = d.io_pointers.begin_txn();
        let mut target_slot = 0u64;

        for record in pointers.iter_mut() {
            if stopped.is_some() {
                break;
            }
            if record.slot == target_slot {
                target_slot += 1;
                continue;
            }
            stopped = asking.after(0);
            if stopped.is_some() {
                break;
            }

            let destination = target_slot * ROW_POINTER_RECORD_LEN as u64;
            let source = record.slot * ROW_POINTER_RECORD_LEN as u64;

            // Write the record at its new slot, then tombstone the old one, in
            // one transaction, so a crash cannot leave the row live at both. The
            // log defers both writes until the commit, so the pair is never
            // half-applied on disk; without a log the two land separately, but
            // nothing can observe the gap — compaction holds the gate
            // exclusively — and a crash without a log has no atomicity anywhere.
            let _ = or_abort!(
                record
                    .pointer
                    .save_at_in_txn(&*d.io_pointers, destination, txn)
                    .await,
                txn
            );

            let mut tombstone = record.pointer.clone();
            tombstone.deleted = true;
            // Its stamps are the moved row's, not this slot's. A server that
            // reads them before the flag counts the slot as a live row when
            // the `xmax` rolled back (`VersionHorizon::is_reclaimable`).
            tombstone.xmax = NO_TX;
            #[cfg(feature = "enable_long_row")]
            {
                tombstone.is_active = false;
            }
            let _ = or_abort!(
                tombstone
                    .save_at_in_txn(&*d.io_pointers, source, txn)
                    .await,
                txn
            );

            // Its checksum entry follows it to the new slot.
            if let Some(sums) = d.checksums.as_ref() {
                if let Some(entry) = sums.read(record.slot) {
                    sums.write(txn, target_slot, entry).await;
                }
                sums.clear(txn, record.slot).await;
            }

            record.slot = target_slot;
            target_slot += 1;
            report.slots_moved += 1;

            // Test-only: the moves so far commit as a batch, and the next batch
            // fails, as an ENOSPC part-way through phase 2 would.
            #[cfg(test)]
            if compact_test_hooks::FAIL_PHASE2_AFTER_SLOT_MOVES.with(|h| h.get())
                == Some(report.slots_moved)
            {
                compact_test_hooks::FAIL_PHASE2_AFTER_SLOT_MOVES.with(|h| h.set(None));
                or_abort!(d.io_pointers.commit_durable(txn).await, txn);
                return Err(std::io::Error::other("injected failure part-way through phase 2"));
            }

            if crate::core::wal::should_break_transaction(&*d.io_pointers) {
                or_abort!(d.io_pointers.commit_durable(txn).await, txn);
                txn = d.io_pointers.begin_txn();
            }
        }
        // Nothing is truncated past this point unless every move is durable.
        or_abort!(d.io_pointers.commit_durable(txn).await, txn);
        // Slot numbers have stopped changing. Ending the renumbering here (and
        // on every early return above, by drop) starts the epoch the rebuild
        // below runs in.
        drop(renumbering);
        if let Some(why) = stopped {
            // Part of the way: no tail is cut, and the filter and the indexes
            // are rebuilt for the slots as they are now.
            info!(
                "Compaction of {} stopped part-way ({why}): {} rows and {} slots moved, the rest is as it was",
                self.schema.name, report.rows_moved, report.slots_moved
            );
            self.rebuild_by_slot(d).await;
            return Err(why.into());
        }
        let moved = std::time::Instant::now();
        let mut checkpoint_attempts = 0u32;

        // --- Phase 3: give the tails back ---
        //
        // After the log is checkpointed, where it can be. Where it cannot, an
        // unreplayed record may still name an offset past the cut: a replay
        // applies it and then the cut itself, which is logged after it.
        let location = d.io_pointers.get_location();
        if let Some(wal) = location.as_deref().and_then(crate::core::wal::wal_for) {
            {
                // A checkpoint declines while another is running or while any
                // transaction holds an in-place write — both routine under
                // write load, where one declined attempt used to make the whole
                // VACUUM FULL a silent no-op. So it is retried for a while
                // before the tails are kept.
                //
                // An automatic compaction bounds the wait
                // (`auto_compact::CHECKPOINT_BUDGET`): the table stays stopped
                // for all of it, and a busy log can decline for seconds.
                const ATTEMPTS: u32 = 40;
                let budget = crate::core::auto_compact::CHECKPOINT_BUDGET.try_with(|b| *b).ok();
                let mut outcome = Ok(false);
                for attempt in 0..ATTEMPTS {
                    if budget.is_some_and(|b| b.is_zero()) {
                        break;
                    }
                    if attempt > 0 && budget.is_some_and(|b| moved.elapsed() >= b) {
                        break;
                    }
                    // Only after a declined one: a checkpoint that ran goes
                    // on to the cut.
                    if attempt > 0 {
                        stopped = asked_to_stop();
                        if stopped.is_some() {
                            break;
                        }
                    }
                    checkpoint_attempts += 1;
                    let w = wal.clone();
                    outcome = tokio::task::spawn_blocking(move || w.checkpoint())
                        .await
                        .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())));
                    if !matches!(outcome, Ok(false)) {
                        break;
                    }
                    if attempt + 1 < ATTEMPTS {
                        let mut pause = std::time::Duration::from_millis(25 * (attempt as u64 + 1).min(8));
                        if let Some(b) = budget {
                            pause = pause.min(b.saturating_sub(moved.elapsed()));
                        }
                        tokio::time::sleep(pause).await;
                    }
                }
                match outcome {
                    Ok(true) => {}
                    Ok(false) if checkpoint_attempts == 0 => {
                        // auto_compact.checkpoint_wait_ms = 0: never tried.
                        report.truncation_unsupported = true;
                        report.truncation_skipped =
                            Some("auto_compact.checkpoint_wait_ms is 0: tails are kept");
                    }
                    // Declined for the whole wait: some transaction always held
                    // an in-place write. New slots go at the end of the
                    // pointer file, so where this went on, keeping the tail
                    // made that file grow without end. Every move is
                    // committed in the log and so is the cut
                    // ([`StorageIO::truncate_logged`]), which a replay makes
                    // at its place among them. Not while a load bypasses the
                    // log, nor under a copy of the files being taken.
                    Ok(false)
                        if !wal.checkpoints_held()
                            && !location.as_deref().is_some_and(crate::core::bulk_load::is_active) => {}
                    Ok(false) => {
                        log::warn!(
                            "Compaction of {}: checkpoint declined ({} attempts in {} ms, log still active); \
                             keeping both tails",
                            self.schema.name,
                            checkpoint_attempts,
                            moved.elapsed().as_millis()
                        );
                        report.truncation_unsupported = true;
                        report.truncation_skipped = Some(
                            "the database's files are being copied, or a load is bypassing the \
                             write-ahead log",
                        );
                    }
                    Err(e) => {
                        error!(
                            "Compaction could not checkpoint the log ({}); keeping both tails",
                            e
                        );
                        report.truncation_unsupported = true;
                        report.truncation_skipped =
                            Some("the write-ahead log could not be checkpointed (see the server log)");
                    }
                }
            }
        }

        let checkpointed = std::time::Instant::now();
        let compacted_pointer_len = target_slot * ROW_POINTER_RECORD_LEN as u64;
        if report.truncation_skipped.is_some() {
            // Counted where `SHOW TABLE STATS` reads it: the statement reports
            // it too, but a scheduled run has no client to tell.
            d.vacuum_stats
                .full_untruncated
                .fetch_add(1, AtomicOrdering::Relaxed);
        }
        if !report.truncation_unsupported {
            report.rows_bytes_freed = self
                .truncate_tail(&d.io_rows, compacted_rows_len, &mut report)
                .await;
            report.pointer_bytes_freed = self
                .truncate_tail(&d.io_pointers, compacted_pointer_len, &mut report)
                .await;
        }

        // The high-water mark and the id sequence both described the old layout.
        d.len.store(compacted_rows_len, AtomicOrdering::Release);
        if let Some(last) = pointers.last() {
            d.ids
                .last_row_id
                .fetch_max(last.pointer.row_id(), AtomicOrdering::AcqRel);
        }

        self.rebuild_by_slot(d).await;

        let done = std::time::Instant::now();
        // Its own log target, so it can be followed without this module's
        // per-query lines (RUST_LOG=...,rasterizeddb_core::compaction=info).
        info!(
            target: "rasterizeddb_core::compaction",
            "Compacted {}: {} live rows kept, {} tombstones dropped, {} rows and {} slots moved, \
             {} + {} bytes returned; gate wait {} ms, moves {} ms, checkpoint {} ms ({} attempts), \
             truncate + rebuild {} ms",
            self.schema.name,
            report.live_rows,
            report.dead_rows,
            report.rows_moved,
            report.slots_moved,
            report.rows_bytes_freed,
            report.pointer_bytes_freed,
            gated.duration_since(started).as_millis(),
            moved.duration_since(gated).as_millis(),
            checkpointed.duration_since(moved).as_millis(),
            checkpoint_attempts,
            done.duration_since(checkpointed).as_millis()
        );

        match stopped {
            // Everything moved and only the tails were kept, but the
            // statement was asked to stop and answers so.
            Some(why) => Err(why.into()),
            None => Ok(report),
        }
    }

    /// Rebuilds what is keyed by slot after [`Self::compact`] moved slots, all
    /// of them or some, under the exclusive gate it still holds.
    ///
    /// Not when the server is stopping: both stay demoted, nothing trusts
    /// them, no snapshot of them is sealed, and the next open builds them.
    async fn rebuild_by_slot(&self, d: &TableData<S>) {
        if !crate::core::auto_compact::ending() {
            self.rebuild_filter_and_indexes(d).await;
        }

        // Every slot address moved and the filter was rebuilt from storage, so
        // nothing has been cleared with respect to the new numbering.
        self.cleared_below.store(0, AtomicOrdering::Release);

        // Slot addresses moved, so every cached answer keyed by one is stale.
        self.invalidate_query_caches();
        self.write_generation.fetch_add(1, AtomicOrdering::AcqRel);
    }

    async fn rebuild_filter_and_indexes(&self, d: &TableData<S>) {
        // Every slot address changed, so the filter now indexes rows by
        // addresses they no longer have. Rebuilding from storage is the only
        // honest answer, and `backfill_row` re-sets each slot rather than
        // merging into it, so the old bits do not survive the rewrite. Slots
        // past the new end keep stale bits, but a query bounds itself by the
        // pointer file's length and never reads them, and a later insert that
        // reaches one overwrites it.
        //
        // The filter has been demoted since the renumbering began. Only a
        // backfill that completes restores it: one that fails leaves the
        // prefix untrusted, so no seal can capture it, rather than reporting
        // ready over planes that still hold the old numbering.
        if d.filters.is_some() {
            match self.backfill_filters_under(None, 0).await {
                Ok(_) => self.filters_ready.store(true, AtomicOrdering::Release),
                Err(e) => error!("Compaction could not rebuild the filter; it stays unused: {}", e),
            }
        }

        // The secondary indexes name slots too, every one of which moved.
        // Rebuilt under the same exclusive gate, so no query can ask a
        // half-built index; one that fails to rebuild stays unready, and
        // queries scan rather than trust slot numbers that no longer exist.
        if let Some(indexes) = d.indexes.as_ref() {
            // Unready since the renumbering began; this epoch is the one it
            // ended in, so only this build can mark them ready again.
            let epoch = indexes.epoch();
            let build = gate::build_token();
            indexes.set_ready(Proof::from(&build), false);
            indexes.clear(Proof::from(&build));
            match build_indexes(
                indexes,
                &d.io_pointers,
                &d.io_rows,
                &self.schema.fields,
                d.free_space.is_enabled().then_some(&d.readers),
                // Held exclusively by the compaction this rebuilds for.
                None,
                0,
            )
            .await
            {
                Ok(_) => {
                    indexes.set_ready_at(Proof::from(&build), epoch);
                }
                Err(e) => error!("Compaction could not rebuild the indexes; queries scan: {}", e),
            }
        }
    }

    /// Demotes everything keyed by slot number before `compact` moves rows
    /// and renumbers slots: the filter stops vouching for `[0, n_slots)`
    /// under a new epoch, in memory and in the sidecar, and the indexes go
    /// unready. The guard ends the renumbering when dropped, starting another
    /// epoch, so work that read slots at any point during it cannot publish
    /// what it read.
    ///
    /// The filter's begin-time epoch is the one that matters: without it a
    /// backfill that started before the compaction could clear the demotion.
    /// For the indexes it is the guard's drop-time invalidate that keeps a
    /// failed or overlapping compaction from leaving them ready (queries
    /// cannot run while `compact` holds its gate, and an open-time build that
    /// publishes ready meanwhile is made unready by the drop); the begin-time
    /// one here is defence in depth.
    async fn begin_renumbering<'a>(
        &'a self,
        d: &'a TableData<S>,
        n_slots: u64,
        ticket: &'a WriteTicket,
    ) -> RenumberingGuard<'a> {
        self.filters_ready.store(false, AtomicOrdering::Release);
        // Built before the demotion, not after: `begin_renumbering` makes the
        // epoch odd, and a compaction dropped after it (a cancelled statement drops its future)
        // would otherwise leave it odd with nothing to end it, refusing every
        // backfill, prefix clear and vacuum clear on this table until the
        // next compaction or a restart. Ending a renumbering that never began
        // only moves the epoch to the next even value, which costs whatever
        // work was in flight a retry.
        let guard = RenumberingGuard {
            filters: d.filters.as_deref(),
            indexes: d.indexes.as_deref(),
            ticket,
        };
        if let Some(filters) = d.filters.as_ref() {
            filters.begin_renumbering(Proof::from(ticket), n_slots);
        }
        if let Some(indexes) = d.indexes.as_ref() {
            indexes.invalidate(Proof::from(ticket));
        }
        guard
    }

    /// Shortens one file, tolerating a provider that cannot.
    async fn truncate_tail(&self, io: &Arc<S>, new_len: u64, report: &mut CompactReport) -> u64 {
        let before = io.get_len().await;
        if new_len >= before {
            return 0;
        }
        // Logged: every move before it was, so a replay — a crash's, a
        // restore's, a standby's — makes the same cut at the same place, and
        // a copy's files end where the primary's do.
        match io.truncate_logged(new_len).await {
            Ok(()) => before - new_len,
            Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                report.truncation_unsupported = true;
                0
            }
            Err(e) => {
                error!("Compaction could not truncate to {}: {}", new_len, e);
                0
            }
        }
    }

    /// Cumulative reclamation counters for this table.
    #[inline]
    pub fn vacuum_stats(&self) -> Result<&VacuumStats> {
        Ok(&self.data()?.vacuum_stats)
    }

    /// Row versions the write path has stamped dead since the table opened.
    /// See the field for what counts.
    /// What this table is estimated to hold in memory once open, for the
    /// partition budget's resident-bytes term (sharding-plan.md B0.5): a
    /// fixed cost per open table plus a share of its stored row bytes, which
    /// is what its in-memory indexes and filters grow with. An estimate taken
    /// at open, not a measurement; 0 for a table that cannot be read.
    pub(crate) fn resident_estimate(&self) -> u64 {
        let Ok(d) = self.data() else {
            return 0;
        };
        let stored = d.len.load(AtomicOrdering::Relaxed);
        RESIDENT_BASE + stored / RESIDENT_SHARE
    }

    pub fn dead_stamps(&self) -> u64 {
        self.dead_stamps.load(AtomicOrdering::Relaxed)
    }

    /// Bytes currently on the free list, waiting to be written into.
    ///
    /// Not the same as dead space: this counts what the last scan published and
    /// no writer has claimed since. Dead space that a scan has not reached, or
    /// withheld because an older query was running, is not included.
    #[inline]
    pub fn reclaimable_bytes(&self) -> Result<u64> {
        Ok(self.data()?.free_space.free_bytes())
    }

    /// Whether reclamation is running for this table.
    ///
    /// Per table rather than per database, which is why it is reported per
    /// table: `SHOW CONFIG` can only answer "per table" for `vacuum.enabled`,
    /// and without this there was nowhere to find out which tables that meant.
    pub fn vacuum_enabled(&self) -> Result<bool> {
        Ok(self.data()?.free_space.is_enabled())
    }

    /// Turns reclamation on or off for this table without restarting.
    ///
    /// Switching off drops the free list, so nothing further is handed out, and
    /// queries stop registering epochs from their next call. Switching back on
    /// starts from an empty list; the next scan repopulates it.
    pub fn set_vacuum_enabled(&self, enabled: bool) -> Result<()> {
        self.data()?.free_space.set_enabled(enabled);
        Ok(())
    }

    /// Writes just the assigned columns' bytes, leaving the rest of the row
    /// where it is.
    ///
    /// Valid only when every assignment is fixed-width: a string's bytes live in
    /// the variable-length region after the fixed columns, so changing one moves
    /// everything after it and the row's length with it.
    ///
    /// Returns `false` if it declines, in which case the caller must take the
    /// general path — declining is always safe, taking it wrongly is not.
    async fn write_columns_in_place(
        &self,
        d: &TableData<S>,
        pointer: &RowPointer,
        updates: &smallvec::SmallVec<[ColumnWritePayload; 32]>,
        txn: u64,
        written_by: TxId,
    ) -> bool {
        // Before a restart the snapshots just written are kept: one overwrite
        // would unlink its table's (`forfeit_snapshot` below).
        if crate::prepare::holds_overwrites(self.gate.dir()) {
            return false;
        }

        // The long-row layout stores a checksum over the whole row, which this
        // path does not have the bytes to recompute. Rewriting the row is what
        // keeps that field honest, so leave it to the general path.
        if cfg!(feature = "enable_long_row") {
            return false;
        }
        // Nor a table that keeps row checksums: the entry covers the whole
        // row, and the general path writes the row and its entry together.
        if d.checksums.is_some() {
            return false;
        }

        // Only where the write waits for the commit. Applied at once (no
        // write-ahead log, an in-memory table), the overwrite is out of the
        // statement's reach: a later row failing the statement left this one
        // changed, and the filter, whose maintenance waits for the commit,
        // kept the old value (`WHERE n = <new>` pruned the row). Putting the
        // old bytes back on failure (940178b) left a window where a reader saw
        // the new ones, a cut mid-restore mixed the two, a failed restore was
        // only logged, and a backfill could read the bytes before the restore.
        // A new version is what an abort undoes.
        if !d.io_rows.defers_in_place_writes() {
            return false;
        }

        // Nor for a statement that has taken a sequence's value which the
        // sequence's row does not cover yet: that is written before the commit
        // (`sequence_catalog::cover_taken`), and undoes the statement if it
        // cannot be.
        if crate::core::rql::sequence::took_past(&self.cache_scope) {
            return false;
        }

        // Under versioning, overwriting bytes of a version that stays visible to
        // the same snapshots is only safe when there are no snapshots — and the
        // check has to be atomic with the write. A transaction beginning between
        // them gets a snapshot that reads the new bytes for a row it is entitled
        // to see unchanged, which is a repeatable-read violation that needs
        // nothing uncommitted to happen.
        //
        // The guard holds `begin` off until the write lands. It owns an `Arc`
        // and a counter, never a lock, so carrying it across the awaits below
        // costs nothing and cannot deadlock.
        // An overwrite keeps no prior version, so it commits through the log
        // its bytes go to, not through a transaction outcome. Every other write
        // commits through its outcome record in the database's own log, and
        // with `synchronous_commit = off` two logs reach the disk in no order a
        // power cut respects: a table on another location could keep this
        // overwrite and lose an earlier statement's outcome, or lose this and
        // keep a later one, which is no suffix of the commits (PostgreSQL's
        // promise for an asynchronous commit is that a crash loses only the
        // most recent ones). In the outcome log itself, the overwrite is one
        // more record in commit order. Elsewhere it is written as a version,
        // whose outcome is.
        if let Some(manager) = self.versions.load_full()
            && let Some(outcomes) = manager.outcome_log()
            && !d
                .io_rows
                .get_location()
                .and_then(|dir| crate::core::wal::wal_for(&dir))
                .is_some_and(|own| std::sync::Arc::ptr_eq(&own, &outcomes))
        {
            return false;
        }

        let _in_place = match self.versions.load_full() {
            // The writer's own transaction is not a reader to be protected from
            // its own write. Testing for an empty `running` set instead would
            // decline every time, because an autocommit statement now runs under
            // a transaction of its own.
            Some(manager) => match manager.try_begin_in_place_for(written_by) {
                Some(guard) => Some(guard),
                // Something is running and may be able to tell. Write a new
                // version instead.
                None => return false,
            },
            None => None,
        };

        let calc = SchemaCalculator;
        let mut writes: smallvec::SmallVec<[(u64, &[u8]); 8]> = smallvec::SmallVec::new();

        for upd in updates.iter() {
            let Some(field) = self
                .schema
                .fields
                .iter()
                .find(|f| f.write_order as u32 == upd.write_order && !f.is_deleted)
            else {
                return false;
            };

            let bytes = upd.data.into_slice();
            // `RowPointer::validate` enforces this on the general path; here the
            // check is what keeps a short payload from leaving the column half
            // written with no way to tell afterwards.
            if bytes.len() != field.size as usize {
                return false;
            }

            let (offset, _) = calc.calculate_schema_offset(&field.name, &self.schema.fields);
            let offset = offset as u64;
            let end = offset.saturating_add(field.size as u64);
            if end > pointer.length as u64 {
                return false;
            }
            writes.push((pointer.position + offset, bytes));
        }

        // These bytes change a slot the index snapshot may hold, which
        // nothing in the data shows afterwards: `.ixs` goes first, so a
        // crash after them rebuilds rather than extends the snapshot
        // (`FileGate::forfeit_snapshot`). Under the statement's ticket,
        // held until `update_rows_locked` commits these writes. Declined if
        // the unlink cannot be made durable: a new version is always safe.
        // Several columns land as one write: the span from the first to the
        // last, with the bytes between them as they are (this statement
        // holds the row, so nothing else changes them). Each write is one
        // step to a reader of the file (`inplace_seq`), two are not: a read
        // between them took one column's new value with another's old one,
        // a row no statement ever wrote. A reader that is not a transaction
        // (`Self::express_point`) is not held off by the latch above, and
        // one that began after it was released is not either.
        let mut span: Vec<u8> = Vec::new();
        let mut span_at = 0u64;
        if writes.len() > 1 {
            let lo = writes.iter().map(|(at, _)| *at).min().expect("more than one");
            let hi = writes.iter().map(|(at, bytes)| *at + bytes.len() as u64).max().expect("more than one");
            span.resize((hi - lo) as usize, 0);
            let mut at = lo;
            if d.io_rows.read_data_into_buffer(&mut at, &mut span).await.is_err() {
                return false;
            }
            for (position, bytes) in writes.iter() {
                let from = (*position - lo) as usize;
                span[from..from + bytes.len()].copy_from_slice(bytes);
            }
            span_at = lo;
        }

        if self.gate.forfeit_snapshot().await.is_err() {
            return false;
        }
        if span.is_empty() {
            for (position, bytes) in writes {
                let _ = d.io_rows.write_data_txn(txn, position, bytes).await;
            }
        } else {
            let _ = d.io_rows.write_data_txn(txn, span_at, &span).await;
        }
        self.in_place_column_updates
            .fetch_add(1, AtomicOrdering::Relaxed);
        true
    }

    /// How many updates so far wrote only their assigned columns.
    #[inline]
    pub fn in_place_column_updates(&self) -> u64 {
        self.in_place_column_updates.load(AtomicOrdering::Relaxed)
    }

    /// Rejects a write that would put a duplicate in a `UNIQUE` column.
    ///
    /// `exclude_id` is the row being updated, which is allowed to keep the value
    /// it already has.
    ///
    /// Probing goes through the filter: a `column = value` predicate narrows the
    /// table to a handful of candidate slots, and each is then compared exactly,
    /// so the answer is never the filter's guess. With no filter — disabled, or
    /// a column type it cannot index — this degrades to a scan, which is slow
    /// but still correct, and says so in the log.
    /// Records a table-level `UNIQUE` constraint on the already-loaded table.
    ///
    /// Also arms `has_unique`. That flag gates whether the write lock is taken
    /// at all, so a constraint that were known but left unarmed would be
    /// checked outside the lock — which is not a check, since two concurrent
    /// inserts would each look, each find nothing, and each write.
    pub fn register_unique_key(&mut self, key: crate::core::rql::unique_key::UniqueKey) {
        self.schema.unique_keys.push(key);
        self.schema.refresh_key_marks();
        self.has_unique = true;
    }

    /// The `__null_` companion of `field`, when the column is nullable.
    fn null_companion(&self, field: &SchemaField) -> Option<&SchemaField> {
        let flag_name = crate::core::rql::nullable::flag_column_name(&field.name);
        self.schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&flag_name))
    }

    /// Whether the value a write carries for a UNIQUE column is SQL NULL.
    ///
    /// Decided by the companion, never by the bytes alone. Emptiness used to
    /// decide it, and an empty *string* is a value: a UNIQUE text column took
    /// `''` any number of times. A NOT NULL column has no companion and no
    /// NULL. Only a nullable column whose write carries no companion falls back
    /// on emptiness — there it is the only evidence there is.
    fn written_value_is_null(&self, row_write: &RowWrite, field: &SchemaField, value: &[u8]) -> bool {
        let Some(flag) = self.null_companion(field) else {
            return false;
        };
        match row_write
            .columns_writing_data
            .iter()
            .find(|c| c.write_order == flag.write_order as u32)
        {
            Some(c) => crate::core::rql::nullable::flag_is_set(c.data.into_slice()),
            None => value.is_empty(),
        }
    }

    /// Ends the key `tuple` of a `NULLS NOT DISTINCT` constraint: the NULL
    /// flags of its columns after their values, and nothing for the value of a
    /// NULL, so that a NULL equals a NULL and neither `''` nor 0. Whoever is
    /// handed the key tells it from a plain one by the flags.
    fn with_null_flags<'a>(&'a self, tuple: &mut Vec<(&'a SchemaField, &'a [u8])>, row_write: &RowWrite) {
        for at in 0..tuple.len() {
            let (field, value) = tuple[at];
            let Some(flag) = self.null_companion(field) else { continue };
            let null = self.written_value_is_null(row_write, field, value);
            if null {
                tuple[at].1 = &[];
            }
            tuple.push((flag, if null { &[1] } else { &[0] }));
        }
    }

    /// Whether the key `tuple` says that its column `field` is NULL.
    fn null_in_key(tuple: &[(&SchemaField, &[u8])], field: &SchemaField) -> bool {
        tuple.iter().any(|(flag, set)| {
            crate::core::rql::nullable::is_flag_name_of(&flag.name, &field.name) && crate::core::rql::nullable::flag_is_set(set)
        })
    }

    /// The constraint a column's own UNIQUE is, as PostgreSQL names it: the
    /// table's `_pkey` when it is the primary key, its `_<column>_key`
    /// otherwise.
    fn column_constraint_name(&self, column: &str) -> String {
        // The key a case-insensitive primary key keeps on its companion
        // (`__ci_v`) is the primary key's, to whoever reads the error.
        let column = match crate::core::rql::collation::companion_of(column) {
            Some((base, _)) if self.schema.primary_key.as_deref().is_some_and(|pk| pk.eq_ignore_ascii_case(base)) => base,
            _ => column,
        };
        if self.schema.primary_key.as_deref().is_some_and(|pk| pk.eq_ignore_ascii_case(column)) {
            crate::core::rql::unique_key::primary_key_of(&self.schema)
                .map_or_else(|| crate::core::rql::unique_key::pkey_name(&self.schema.name), |key| key.name)
        } else {
            crate::core::rql::unique_key::implicit_key_name(&self.schema.name, column)
        }
    }

    /// The constraint a duplicate in `key` is reported against: the primary
    /// key's own name for its case-insensitive companion (a key over
    /// `__ci_x`, `collation::primary_key_companion_unique`), which a client
    /// never declared; else the key's.
    fn shown_key_name(&self, key: &crate::core::rql::unique_key::UniqueKey) -> String {
        if key.primary || !key.columns.iter().any(|c| crate::core::rql::collation::is_companion(c)) {
            return key.name.clone();
        }
        // Its columns, each companion read as its column.
        let base: Vec<String> = key
            .columns
            .iter()
            .map(|c| crate::core::rql::collation::companion_of(c).map_or_else(|| c.clone(), |(b, _)| b.to_string()))
            .collect();
        let pk: Option<(Vec<String>, String)> = crate::core::rql::unique_key::primary_key_of(&self.schema)
            .map(|k| (k.columns.clone(), k.name))
            .or_else(|| {
                self.schema
                    .primary_key
                    .as_deref()
                    .map(|c| (vec![c.to_string()], crate::core::rql::unique_key::pkey_name(&self.schema.name)))
            });
        match pk {
            Some((columns, name))
                if columns.len() == base.len() && columns.iter().zip(&base).all(|(a, b)| a.eq_ignore_ascii_case(b)) =>
            {
                name
            }
            _ => key.name.clone(),
        }
    }

    /// What a clash on `key`, of the constraint `name`, is reported as: the
    /// key after a colon, which pgwire sends as DETAIL (`Key (a, b)=(1, x)
    /// already exists.`), as it does a foreign key's.
    fn duplicate_key(&self, name: &str, key: &[(&SchemaField, &[u8])], row_write: Option<&RowWrite>) -> String {
        let mut columns = Vec::with_capacity(key.len());
        let mut values = Vec::with_capacity(key.len());
        for (field, value) in key.iter().filter(|(f, _)| !crate::core::rql::nullable::is_flag(&f.name)) {
            let null = Self::null_in_key(key, field);
            // A companion holds its column's value folded: the column is
            // named, with the value written to it.
            let base = crate::core::rql::collation::companion_of(&field.name).and_then(|(base, _)| {
                let field = self.schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(base))?;
                let cell = row_write?.columns_writing_data.iter().find(|c| c.write_order == field.write_order as u32)?;
                Some((field, cell.data.into_slice()))
            });
            // (What a collation compares is not the value written.)
            if base.is_none() && crate::core::rql::collation::is_companion(&field.name) {
                let message = format!("duplicate key value violates unique constraint \"{name}\"");
                crate::core::rql::failing_row::note_table(&message, &self.schema.name);
                return message;
            }
            let (field, value) = base.unwrap_or((*field, *value));
            // An expression of a unique index is kept in a hidden column: the
            // client reads the expression it wrote.
            columns.push(if crate::core::rql::expression_key::is_column(&field.name) {
                crate::core::rql::expression_key::shown(&field.name, &self.schema.generated)
            } else {
                crate::core::rql::catalog_views::pg_ident(&field.name)
            });
            values.push(match field.literal_type() {
                _ if null => "null".to_string(),
                // As SQL Server and MySQL write a bit.
                DbType::BOOL if crate::core::statement_clock::front_end() => {
                    value.first().copied().unwrap_or(0).min(1).to_string()
                }
                ty => crate::pgwire::format_column_text_scaled(ty, value, field.scale)
                    .unwrap_or_else(|| format!("{value:02x?}")),
            });
        }
        let message = format!(
            "duplicate key value violates unique constraint \"{name}\": key ({})=({}) already exists",
            columns.join(", "),
            values.join(", ")
        );
        crate::core::rql::failing_row::note_table(&message, &self.schema.name);
        message
    }

    async fn check_unique(
        &self,
        row_write: &RowWrite,
        exclude_id: Option<u64>,
        visibility: &Visibility,
        // Whose write this is, so a value another transaction is still writing
        // is told apart from one that is committed. See the in-flight branch in
        // `find_row_with_value`.
        written_by: TxId,
        // Which columns the statement actually assigns, by `write_order`, or
        // `None` for an insert — where every column is new.
        //
        // A constraint none of whose columns are being assigned cannot be
        // violated by this statement: the row keeps the values it already had,
        // and those already satisfied the constraint. Re-checking them can only
        // produce a false positive, never catch a real violation — which is
        // exactly what it did. An `UPDATE … SET status = …` that never mentions
        // `id` was rejected for a duplicate `id`, on a table where every `id`
        // was unique. PostgreSQL revalidates a constraint only when a column it
        // covers is written, and for the same reason.
        assigned: Option<&std::collections::HashSet<u32>>,
        // What this statement has already written (an UPDATE's earlier rows),
        // or `None` for an insert, whose earlier rows are committed to the
        // storage before the next is checked. See `OwnKeys`.
        mut own: Option<&mut OwnKeys>,
    ) -> Result<()> {
        if !self.has_unique {
            return Ok(());
        }
        // Every key the row clashes on, not the first: `ON CONFLICT (k) DO
        // NOTHING` absorbs a clash on `k` alone, and has to see it even when
        // another key, checked first, clashes too (PostgreSQL checks the
        // arbiter first). A key another transaction is still writing returns
        // at once, as before: the replay waits for it.
        let mut violations = UniqueViolations::default();
        let touches = |write_order: u64| -> bool {
            assigned.is_none_or(|set| set.contains(&(write_order as u32)))
        };

        for field in self
            .schema
            .fields
            .iter()
            .filter(|f| f.is_unique && !f.is_deleted && touches(f.write_order))
        {
            let Some(payload) = row_write
                .columns_writing_data
                .iter()
                .find(|c| c.write_order == field.write_order as u32)
            else {
                continue;
            };

            let value = payload.data.into_slice();
            // An absent value is this engine's stand-in for NULL, and SQL lets a
            // unique column hold any number of those.
            //
            // A *fixed-width* NULL is not absent, though: it is that type's
            // zeroes, and only the `__null_` companion says which it is. Left
            // to emptiness alone, a second row with a NULL uuid collided with
            // the first — they share sixteen zero bytes — and a nullable
            // UNIQUE column could hold exactly one NULL.
            if self.written_value_is_null(row_write, field, value) {
                continue;
            }

            let stale = own.as_deref().map(|o| &o.updated);
            #[cfg(feature = "columnar")]
            let found = if self.schema.special.is_column_only() {
                Box::pin(self.column_only_holder(&[(field, value)], exclude_id, stale, visibility, written_by)).await?
            } else {
                self.find_row_with_value(field, value, exclude_id, stale, visibility, written_by).await?
            };
            #[cfg(not(feature = "columnar"))]
            let found = self.find_row_with_value(field, value, exclude_id, stale, visibility, written_by).await?;
            if let Some(Holder { row: existing, in_flight, unseen }) = found {
                if in_flight {
                    // Another transaction is writing this value and has not
                    // finished. Whether that is a duplicate depends on whether
                    // it commits, and this engine has no lock manager to wait
                    // on it — so the statement is replayed instead, which is
                    // sound here for the reason the autocommit retry already
                    // relies on: the check runs *before* the write, so a
                    // statement rejected by it has applied nothing.
                    //
                    // Reporting `AlreadyExists` instead would be a guess, and
                    // the wrong one whenever the other transaction aborts —
                    // under `ON CONFLICT DO NOTHING` that guess is a silently
                    // skipped row rather than an error anyone would see.
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        format!(
                            "UNIQUE column {:?} is being written by another transaction{}",
                            field.name,
                            Self::CONFLICT_RETRYABLE
                        ),
                    ));
                }
                let name = self.column_constraint_name(&field.name);
                log::debug!("{name}: row {existing} holds the key written (updating {exclude_id:?})");
                violations.push(vec![field.name.clone()], "", self.duplicate_key(&name, &[(field, value)], Some(row_write)), unseen);
                continue;
            }
            if let Some(own) = own.as_deref_mut()
                && !own.claim(field.write_order as usize, OwnKeys::key(std::iter::once((field, value))))
            {
                let name = self.column_constraint_name(&field.name);
                violations.push(vec![field.name.clone()], "", self.duplicate_key(&name, &[(field, value)], Some(row_write)), false);
            }
        }

        // Table-level constraints, which may span several columns. A composite
        // forbids repeating the whole tuple while leaving each column free to
        // repeat on its own, so it cannot be checked one column at a time.
        for (position, key) in self.schema.unique_keys.iter().enumerate() {
            let mut tuple: Vec<(&SchemaField, &[u8])> = Vec::with_capacity(key.columns.len());
            let mut skip = false;

            for name in key.columns.iter() {
                let Some(field) = self
                    .schema
                    .fields
                    .iter()
                    .find(|f| f.name.eq_ignore_ascii_case(name) && !f.is_deleted)
                else {
                    // The column was dropped out from under the constraint.
                    // Enforcing what is left would be a different, stricter
                    // constraint than the one declared.
                    log::warn!(
                        "UNIQUE constraint {:?} names column {:?}, which no longer exists; not enforced",
                        key.name,
                        name
                    );
                    skip = true;
                    break;
                };

                let Some(payload) = row_write
                    .columns_writing_data
                    .iter()
                    .find(|c| c.write_order == field.write_order as u32)
                else {
                    skip = true;
                    break;
                };

                let value = payload.data.into_slice();
                // PostgreSQL's default is NULLS DISTINCT: a tuple containing a
                // NULL never conflicts with anything, however often it repeats.
                //
                // The companion decides, not the bytes. A fixed-width NULL is
                // that type's zeroes, so a second row with a NULL uuid looked
                // like a repeat of the first and a nullable `UNIQUE (col)` could
                // hold exactly one NULL — which is what stopped an import of a
                // table PostgreSQL was perfectly happy with.
                if !key.nulls_equal && self.written_value_is_null(row_write, field, value) {
                    skip = true;
                    break;
                }
                tuple.push((field, value));
            }
            if key.nulls_equal && !skip {
                self.with_null_flags(&mut tuple, row_write);
            }

            // A partial unique index constrains only the rows its predicate
            // holds for; see `unique_key` for how that is judged.
            let partial = match crate::core::stack_limit::caught_now(|| {
                crate::core::rql::unique_key::partial_check(key, &self.schema.fields, row_write)
            }) {
                Ok(partial) => partial,
                Err(e) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, e)),
            };
            let Some((condition, predicate_columns)) = partial else {
                continue;
            };

            // Same rule as the column flags above: a constraint the statement
            // does not write to cannot be violated by it. For a partial key,
            // writing the predicate's columns counts: that is how an undelete
            // brings a row back under the key.
            if skip
                || tuple.is_empty()
                || !(tuple.iter().any(|(f, _)| touches(f.write_order))
                    || predicate_columns.iter().any(|wo| touches(*wo)))
            {
                continue;
            }

            // An exclusion constraint compares by its operators.
            if let Some(exclusion) = &key.exclusion {
                let compared = tuple.iter().zip(&exclusion.operators).map(|((f, v), op)| (*f, *v, *op)).collect();
                let excluding = Excluding { compared, existing: Vec::new() };
                let changes = assigned.is_some();
                let met =
                    Box::pin(self.excluded(position, excluding, exclude_id, visibility, written_by, own.as_deref_mut(), condition, changes))
                        .await?;
                if let Some((message, unseen)) = met {
                    violations.push(key.columns.clone(), &key.name, message, unseen);
                }
                continue;
            }

            let stale = own.as_deref().map(|o| &o.updated);
            #[cfg(feature = "columnar")]
            let found = if self.schema.special.is_column_only() {
                Box::pin(self.column_only_holder(&tuple, exclude_id, stale, visibility, written_by)).await?
            } else {
                self.find_row_with_tuple(&tuple, exclude_id, stale, visibility, written_by, condition, None).await?
            };
            #[cfg(not(feature = "columnar"))]
            let found = self.find_row_with_tuple(&tuple, exclude_id, stale, visibility, written_by, condition, None).await?;
            if let Some(Holder { row: existing, in_flight, unseen }) = found {
                if self.puts_off(key, &tuple, row_write, written_by, assigned.is_some(), in_flight) {
                    continue;
                }
                // Another transaction's unfinished write: replayed, not
                // guessed at — the single-column rule above, for the reason
                // given there.
                if in_flight {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        format!(
                            "UNIQUE constraint {} is being written by another transaction{}",
                            key.describe(),
                            Self::CONFLICT_RETRYABLE
                        ),
                    ));
                }
                // The value is named, not just the rows. A report of "row 634
                // duplicates row 625" is unfalsifiable from outside: it cannot
                // be told apart from data that really does hold a duplicate,
                // and a table with no duplicate values at all has produced it.
                // Printing what the two rows are said to share is what makes
                // the next occurrence diagnosable rather than another hunt.
                // (The rows' ids are the log's: a client has no use for them.)
                let name = self.shown_key_name(key);
                log::debug!("{name}: row {existing} holds the key written (updating {exclude_id:?})");
                violations.push(key.columns.clone(), &key.name, self.duplicate_key(&name, &tuple, Some(row_write)), unseen);
                continue;
            }
            if let Some(own) = own.as_deref_mut()
                && !own.claim(Self::unique_key_constraint(position), OwnKeys::key(tuple.iter().copied()))
                && !self.puts_off(key, &tuple, row_write, written_by, true, false)
            {
                violations.push(key.columns.clone(), &key.name, self.duplicate_key(&self.shown_key_name(key), &tuple, Some(row_write)), false);
            }
        }

        violations.into_result()
    }

    /// What a new row's key is refused for under the exclusion constraint at
    /// `position`: the message of the first row it conflicts with, `None`
    /// when there is none, and whether that row is `unseen`. As a key's own check in [`Self::check_unique`]
    /// has it: the rows under the values of its `=` columns are asked, one
    /// that is not finished yet is waited for, and an UPDATE's own rows count.
    #[allow(clippy::too_many_arguments)]
    async fn excluded(
        &self,
        position: usize,
        mut row: Excluding<'_>,
        exclude_id: Option<u64>,
        visibility: &Visibility,
        written_by: TxId,
        own: Option<&mut OwnKeys>,
        condition: Option<&crate::core::rql::expr::Cond>,
        changes: bool,
    ) -> Result<Option<(String, bool)>> {
        use crate::core::rql::exclusion::Operator;
        let key = &self.schema.unique_keys[position];
        let equal: Vec<(&SchemaField, &[u8])> =
            row.compared.iter().filter(|(_, _, op)| *op == Operator::Equal).map(|(f, v, _)| (*f, *v)).collect();
        let stale = own.as_deref().map(|o| &o.updated);
        // (A column-only table takes none: `Database::add_table`.)
        let found =
            self.find_row_with_tuple(&equal, exclude_id, stale, visibility, written_by, condition, Some(&mut row)).await?;
        let later = |row: &Excluding<'_>, changes: bool, in_flight: bool| {
            let noted = || {
                let values: Vec<(String, Vec<u8>)> = row.compared.iter().map(|(field, value, _)| (field.name.clone(), value.to_vec())).collect();
                (values, self.exclusion_message(key, row))
            };
            self.asked_later(key, noted, written_by, changes, in_flight)
        };
        if let Some(Holder { row: existing, in_flight, unseen }) = found {
            if later(&row, changes, in_flight) {
                return Ok(None);
            }
            if in_flight {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "exclusion constraint {} is being written by another transaction{}",
                        key.describe(),
                        Self::CONFLICT_RETRYABLE
                    ),
                ));
            }
            log::debug!("{}: row {existing} conflicts with the one written (updating {exclude_id:?})", key.name);
            return Ok(Some((self.exclusion_message(key, &row), unseen)));
        }
        if let Some(own) = own
            && own
                .meets(Self::unique_key_constraint(position), &mut row)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
            && !later(&row, true, false)
        {
            return Ok(Some((self.exclusion_message(key, &row), false)));
        }
        Ok(None)
    }

    /// The conflict of `row` with the key it met, which pgwire sends as
    /// PostgreSQL's message and DETAIL (`duplicate_key`).
    fn exclusion_message(&self, key: &crate::core::rql::unique_key::UniqueKey, row: &Excluding<'_>) -> String {
        let mut message = format!("conflicting key value violates exclusion constraint \"{}\"", key.name);
        // (What a collation compares is not the value written.)
        if !row.compared.iter().any(|(f, _, _)| crate::core::rql::collation::is_companion(&f.name)) {
            let shown = |value: &[u8], field: &SchemaField| {
                crate::core::rql::failing_row::text_of(field, value).unwrap_or_else(|| format!("{value:02x?}"))
            };
            let columns: Vec<String> = row
                .compared
                .iter()
                .map(|(f, _, _)| crate::core::rql::exclusion::shown_column(&f.name, &self.schema.generated))
                .collect();
            let written: Vec<String> = row.compared.iter().map(|(f, v, _)| shown(v, f)).collect();
            let existing: Vec<String> = row.compared.iter().zip(&row.existing).map(|((f, _, _), v)| shown(v, f)).collect();
            let columns = columns.join(", ");
            message.push_str(&format!(
                ": key ({columns})=({}) conflicts with existing key ({columns})=({})",
                written.join(", "),
                existing.join(", ")
            ));
        }
        crate::core::rql::failing_row::note_table(&message, &self.schema.name);
        message
    }

    /// Whether the clash of `row_write` on `key`, whose value is `tuple`, is
    /// looked at later ([`deferred_constraints::put_off`]). `changes`: the
    /// statement updates rows.
    ///
    /// [`deferred_constraints::put_off`]: crate::core::rql::deferred_constraints::put_off
    fn puts_off(
        &self,
        key: &crate::core::rql::unique_key::UniqueKey,
        tuple: &[(&SchemaField, &[u8])],
        row_write: &RowWrite,
        written_by: TxId,
        changes: bool,
        in_flight: bool,
    ) -> bool {
        let noted = || {
            let values: Vec<(String, Vec<u8>)> = tuple.iter().map(|(field, value)| (field.name.clone(), value.to_vec())).collect();
            (values, self.duplicate_key(&self.shown_key_name(key), tuple, Some(row_write)))
        };
        self.asked_later(key, noted, written_by, changes, in_flight)
    }

    /// [`Self::puts_off`] of the key and the message `noted` gives.
    fn asked_later(
        &self,
        key: &crate::core::rql::unique_key::UniqueKey,
        noted: impl FnOnce() -> (Vec<(String, Vec<u8>)>, String),
        written_by: TxId,
        changes: bool,
        in_flight: bool,
    ) -> bool {
        use crate::core::rql::deferred_constraints::{KeyValue, put_off};
        if !key.deferral.deferrable() {
            return false;
        }
        let Some(manager) = self.versions.load_full() else { return false };
        // `cache_scope`: the database's id, the table's name, the instance.
        let mut scope = self.cache_scope.split('\0');
        let Some(Ok(database)) = scope.next().map(str::parse::<u64>) else { return false };
        let Some(table) = scope.next() else { return false };
        let value = || {
            let (values, message) = noted();
            KeyValue { table: table.to_string(), name: key.name.clone(), values, message }
        };
        put_off(database, manager.top_level(written_by), key.deferral, changes, in_flight, value, &key.name)
    }

    /// What is said when two rows that `tx` sees have the value `values` of
    /// the key `name`, or conflict where it is an exclusion constraint's:
    /// `None` when they do not, nothing where it is what was noted. An error
    /// to be tried again where the second is of a transaction that has not
    /// ended.
    pub(crate) async fn key_held_twice(&self, name: &str, values: &[(String, Vec<u8>)], tx: TxId) -> Result<Option<String>> {
        self.data()?;
        let found = self.schema.unique_keys.iter().enumerate().find(|(_, k)| !k.is_deleted && k.name.eq_ignore_ascii_case(name));
        let Some((position, key)) = found else { return Ok(None) };
        let mut tuple: Vec<(&SchemaField, &[u8])> = Vec::with_capacity(values.len());
        for (column, value) in values {
            let Some(field) = self.schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)) else {
                return Ok(None);
            };
            tuple.push((field, value.as_slice()));
        }
        if key.exclusion.is_some() {
            return Box::pin(self.still_excluded(position, &tuple, tx)).await;
        }
        // As an insert of the value looks for it (`index_probe`).
        let stripe = Self::constraint_stripe(Self::unique_key_constraint(position), tuple.iter().copied());
        let _write = self.unique_lock.lock(&[stripe]).await;
        let visibility = self.visibility_for(tx);
        let mut met = std::collections::HashSet::new();
        let (mut held, mut waits) = (0, false);
        while let Some(Holder { row, in_flight, .. }) = self.find_row_with_tuple(&tuple, None, Some(&met), &visibility, tx, None, None).await? {
            met.insert(row);
            if in_flight {
                waits = true;
            } else {
                held += 1;
            }
            if held > 1 {
                return Ok(Some(String::new()));
            }
        }
        if held == 1 && waits {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!("UNIQUE constraint {name} is being written by another transaction{}", Self::CONFLICT_RETRYABLE),
            ));
        }
        Ok(None)
    }

    /// [`Self::key_held_twice`] of the exclusion constraint at `position`:
    /// whether a row still has the key `values`, and another conflicts with it.
    async fn still_excluded(&self, position: usize, values: &[(&SchemaField, &[u8])], tx: TxId) -> Result<Option<String>> {
        use crate::core::rql::exclusion::Operator;
        let key = &self.schema.unique_keys[position];
        let operators = match &key.exclusion {
            Some(exclusion) if exclusion.operators.len() == values.len() => &exclusion.operators,
            _ => return Ok(None),
        };
        // (One whose predicate no longer compiles is not enforced.)
        let Ok(condition) = key.condition(&self.schema.fields) else { return Ok(None) };
        let equal: Vec<(&SchemaField, &[u8])> =
            values.iter().zip(operators).filter(|(_, op)| **op == Operator::Equal).map(|(value, _)| *value).collect();
        // As a writer of the key takes it (`excluded`).
        let stripe = Self::constraint_stripe(Self::unique_key_constraint(position), equal.iter().copied());
        let _write = self.unique_lock.lock(&[stripe]).await;
        let visibility = self.visibility_for(tx);
        // The rows with the key itself: `<>` and `-|-` do not find them.
        let mut own = std::collections::HashSet::new();
        let mut met = std::collections::HashSet::new();
        let mut same = Excluding { compared: values.iter().map(|(f, v)| (*f, *v, Operator::Equal)).collect(), existing: Vec::new() };
        while let Some(Holder { row, in_flight, .. }) =
            self.find_row_with_tuple(&equal, None, Some(&met), &visibility, tx, condition, Some(&mut same)).await?
        {
            met.insert(row);
            if !in_flight {
                own.insert(row);
            }
        }
        if own.is_empty() {
            return Ok(None);
        }
        let compared = values.iter().zip(operators).map(|((f, v), op)| (*f, *v, *op)).collect();
        let mut asked = Excluding { compared, existing: Vec::new() };
        let mut waits = false;
        met.clear();
        while let Some(Holder { row, in_flight, .. }) =
            self.find_row_with_tuple(&equal, None, Some(&met), &visibility, tx, condition, Some(&mut asked)).await?
        {
            met.insert(row);
            if in_flight {
                waits = true;
            } else if own.len() > 1 || !own.contains(&row) {
                return Ok(Some(self.exclusion_message(key, &asked)));
            }
        }
        if waits {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!("exclusion constraint {} is being written by another transaction{}", key.describe(), Self::CONFLICT_RETRYABLE),
            ));
        }
        Ok(None)
    }

    /// Id of a live row whose whole tuple equals `tuple`, other than
    /// `exclude_id`.
    ///
    /// `excluding`: of an exclusion constraint, whose `=` columns `tuple` is
    /// (it may have none, and every row is read then), a row conflicts only
    /// when all its operators are true; its key is put there.
    ///
    /// The filter can only narrow on one column at a time, so the probe runs on
    /// the first column it indexes and every surviving candidate is then
    /// compared on *all* the columns. The mask is a superset either way, so
    /// which column is probed changes only how many rows are decoded, never the
    /// answer.
    async fn find_row_with_tuple(
        &self,
        tuple: &[(&SchemaField, &[u8])],
        exclude_id: Option<u64>,
        stale: Option<&std::collections::HashSet<u64>>,
        visibility: &Visibility,
        written_by: TxId,
        predicate: Option<&crate::core::rql::expr::Cond>,
        mut excluding: Option<&mut Excluding<'_>>,
    ) -> Result<Option<Holder>> {
        // As for one column: sampled again while a round meets a version
        // replaced after the snapshot (see `Supersessions`).
        let mut supersessions = Supersessions::default();
        for _ in 0..Supersessions::MAX_ROUNDS {
            let found = self
                .find_row_with_tuple_once(
                    tuple,
                    exclude_id,
                    stale,
                    visibility,
                    written_by,
                    predicate,
                    excluding.as_deref_mut(),
                    &mut supersessions,
                )
                .await?;
            if found.is_some() || !supersessions.take_fresh() {
                return Ok(found);
            }
        }
        Err(Supersessions::exhausted(Self::CONFLICT_RETRYABLE).into())
    }

    /// One sample of [`Self::find_row_with_tuple`].
    #[allow(clippy::too_many_arguments)]
    async fn find_row_with_tuple_once(
        &self,
        tuple: &[(&SchemaField, &[u8])],
        exclude_id: Option<u64>,
        stale: Option<&std::collections::HashSet<u64>>,
        // Only rows this statement can see may block it, exactly as for a
        // single-column check: under MVCC a deleted row keeps its `deleted`
        // flag clear until reclamation, and would otherwise go on reserving the
        // value it held.
        visibility: &Visibility,
        // Whose write this is: see `find_row_with_value`, whose in-flight rule
        // this applies to a whole tuple.
        written_by: TxId,
        // A partial key's predicate: a row holding the tuple conflicts only
        // when the predicate holds for it too.
        predicate: Option<&crate::core::rql::expr::Cond>,
        excluding: Option<&mut Excluding<'_>>,
        supersessions: &mut Supersessions,
    ) -> Result<Option<Holder>> {
        let d = self.data()?;
        use crate::core::filter::sarg::{MaskExpr, SargPredicate, SargProgram};
        use crate::core::filter::zonemap::SargOp;

        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .unwrap();

        // An index over exactly these columns names the candidate slots; the
        // iterator then reads only the chunks holding them, and anything
        // appended since the sample is a candidate by the list's own rule.
        // A legacy `CHAR` column in the tuple: matched by its one stored
        // form, which neither the index nor the filter keys (see
        // `find_row_with_value`), so the table is walked.
        let by_bytes = self.legacy_keys_canonical || tuple.iter().all(|(field, _)| field.db_type != DbType::CHAR);
        let from_index = match if by_bytes { self.index_probe(d, tuple).await } else { None } {
            Some((slots, n_slots)) => {
                let slots: Vec<u64> = slots.into_iter().filter(|s| *s < n_slots).collect();
                iterator.set_candidates(Some(Arc::new(CandidateBitmap::sparse(slots, n_slots))));
                true
            }
            None => false,
        };

        if let (false, Some(filters), true) = (from_index, d.filters.as_ref(), by_bytes) {
            // (A NULL is told by its flag, which no filter holds.)
            match tuple.iter().find(|(field, _)| {
                filters.indexes(field.write_order as u32)
                    && !crate::core::rql::nullable::is_flag(&field.name)
                    && !Self::null_in_key(tuple, field)
            }) {
                Some((field, value)) => {
                    let program = SargProgram {
                        root: MaskExpr::Pred(SargPredicate {
                            write_order: field.write_order as u32,
                            op: SargOp::Eq,
                            value: value.to_vec(),
                        }),
                    };
                    let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
                    if let Some(bitmap) = filters.evaluate(&program, n_slots) {
                        iterator.set_candidates(Some(Arc::new(bitmap)));
                    }
                }
                None => log::debug!(
                    "UNIQUE check on ({}) cannot use the filter; scanning",
                    tuple.iter().map(|(f, _)| f.name.as_str()).join(", ")
                ),
            }
        }

        let calc = SchemaCalculator;
        let mut columns_fetching_data: crate::core::row::row::FetchColumns = SmallVec::new();
        for (field, _) in tuple.iter() {
            let (column_offset, schema_id) =
                calc.calculate_schema_offset(&field.name, &self.schema.fields);
            // By the stored type, as in `find_row_with_value`.
            columns_fetching_data.push(ColumnFetchingData {
                column_offset,
                column_type: field.db_type.physical(),
                size: field.size,
                schema_id,
            });
        }
        // Kept alongside the fetch so the comparison below can match columns by
        // schema id rather than by position.
        let schema_ids: Vec<u64> = columns_fetching_data.iter().map(|c| c.schema_id).collect();
        // A stored NULL holds the type's zeroes — empty bytes for text — so a
        // row whose companion says NULL must not match a written `''`.
        // (The key of a `NULLS NOT DISTINCT` constraint holds the flags.)
        let nulls_equal = tuple.iter().any(|(f, _)| crate::core::rql::nullable::is_flag(&f.name));
        let mut flag_ids: Vec<u64> = Vec::new();
        for (field, _) in tuple.iter().filter(|_| !nulls_equal) {
            if let Some(flag) = self.null_companion(field) {
                let (column_offset, schema_id) =
                    calc.calculate_schema_offset(&flag.name, &self.schema.fields);
                columns_fetching_data.push(ColumnFetchingData {
                    column_offset,
                    column_type: flag.db_type.clone(),
                    size: flag.size,
                    schema_id,
                });
                flag_ids.push(schema_id);
            }
        }
        // The columns an exclusion constraint compares otherwise than by `=`.
        let mut compared_ids: Vec<u64> = Vec::new();
        for (field, _, _) in excluding.as_deref().into_iter().flat_map(|e| e.compared.iter()) {
            let (column_offset, schema_id) = calc.calculate_schema_offset(&field.name, &self.schema.fields);
            compared_ids.push(schema_id);
            if columns_fetching_data.iter().any(|c| c.schema_id == schema_id) {
                continue;
            }
            columns_fetching_data.push(ColumnFetchingData {
                column_offset,
                column_type: field.db_type.physical(),
                size: field.size,
                schema_id,
            });
            if let Some(flag) = self.null_companion(field) {
                let (column_offset, schema_id) = calc.calculate_schema_offset(&flag.name, &self.schema.fields);
                columns_fetching_data.push(ColumnFetchingData {
                    column_offset,
                    column_type: flag.db_type.clone(),
                    size: flag.size,
                    schema_id,
                });
                flag_ids.push(schema_id);
            }
        }
        // The predicate's columns, each with its NULL flag: a value fetched
        // without its flag reads as present, holding its type's zeroes.
        if let Some(predicate) = predicate {
            let read = crate::core::rql::expr::cond_columns(predicate);
            let flags: Vec<SchemaField> = read.iter().filter_map(|f| self.null_companion(f).cloned()).collect();
            for field in read.iter().chain(flags.iter()) {
                let (column_offset, schema_id) =
                    calc.calculate_schema_offset(&field.name, &self.schema.fields);
                if !columns_fetching_data.iter().any(|c| c.schema_id == schema_id) {
                    columns_fetching_data.push(ColumnFetchingData {
                        column_offset,
                        column_type: field.db_type.physical(),
                        size: field.size,
                        schema_id,
                    });
                }
            }
        }
        let fetch = RowFetch {
            columns_fetching_data,
        };

        let mut row = Row::default();
        let mut floor = RunningFloor::default();
        loop {
            // A read that fails is an error, never the end of the table, as
            // in `find_row_with_value`: `while let Ok(..)` ended the walk on
            // one and answered "no duplicate" for a tuple that may be there.
            let pointer = match iterator.next_row_pointer().await {
                Ok(Some(pointer)) => pointer,
                Ok(None) => break,
                Err(e) => return Err(e.into()),
            };
            if Some(pointer.row_id()) == exclude_id || stale.is_some_and(|s| s.contains(&pointer.row_id())) {
                continue;
            }
            // The same occupancy rule as a single column's (see
            // `find_row_with_value`): a row another transaction has written but
            // not committed is invisible to every snapshot, so judging a
            // composite key by the snapshot let concurrent inserts of one tuple
            // each find nothing and each write — 950 rows for 300 pairs from
            // four connections, with no error.
            let manager = self.versions.load_full();
            let occupancy = match (&manager, written_by) {
                (Some(manager), writer) if writer != crate::core::mvcc::transaction::NO_TX => {
                    // A delete this transaction made has happened, for it.
                    match Self::occupancy(manager, &pointer, writer, &visibility, &mut floor) {
                        Some(occupancy) => Some(occupancy),
                        None => continue,
                    }
                }
                _ => {
                    if !visibility.visible(pointer.deleted, pointer.xmin, pointer.xmax) {
                        continue;
                    }
                    None
                }
            };
            let superseded = Occupancy::superseded(occupancy, visibility);
            if pointer
                .fetch_row_reuse_async(&*d.io_rows, &fetch, &mut row)
                .await
                .is_err()
            {
                if superseded {
                    supersessions.note(&pointer);
                }
                continue;
            }

            // A tuple conflicts only when every column matches. Columns are
            // matched by `schema_id` rather than by position, so the comparison
            // does not depend on the fetch preserving the requested order.
            let stored_null = flag_ids.iter().any(|id| {
                row.columns
                    .iter()
                    .find(|c| u64::from(c.schema_id) == *id)
                    .is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()))
            });
            let all_match = !stored_null
                && tuple.iter().zip(schema_ids.iter()).all(|((field, value), id)| {
                    // What a NULL has stored for a value is compared to none.
                    if nulls_equal && Self::null_in_key(tuple, field) {
                        return true;
                    }
                    row.columns
                        .iter()
                        .find(|c| u64::from(c.schema_id) == *id)
                        .is_some_and(|c| {
                            same_unique_value(&field.db_type, c.data.into_slice(), value)
                        })
                });
            if !all_match {
                continue;
            }
            let compared = |at: usize| {
                let id = *compared_ids.get(at)?;
                row.columns.iter().find(|c| u64::from(c.schema_id) == id).map(|c| c.data.into_slice())
            };
            if let Some(excluding) = excluding.as_deref()
                && !excluding
                    .conflicts(compared)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?
            {
                continue;
            }
            if let Some(predicate) = predicate {
                // An unwind is an error here: an UPDATE asks with its storage
                // transaction open.
                let covered = crate::core::stack_limit::caught_now(|| {
                    crate::core::rql::expr::eval_cond(predicate, &row, &self.schema.fields)
                })
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
                if !covered {
                    continue;
                }
            }
            let Some(in_flight) = Self::settle_occupancy(manager.as_deref(), occupancy) else {
                if superseded {
                    supersessions.note(&pointer);
                }
                continue;
            };
            if let Some(excluding) = excluding {
                excluding.existing =
                    (0..compared_ids.len()).map(|at| compared(at).unwrap_or_default().to_vec()).collect();
            }
            return Ok(Some(Holder { row: pointer.row_id(), in_flight, unseen: visibility.hides(pointer.xmin, pointer.xmax) }));
        }

        Ok(None)
    }

    /// The slots that may hold exactly this key, from an index over exactly
    /// these columns, and the table length sampled *before* the index was
    /// asked. A slot at or past that length was appended since and must be
    /// treated as a candidate too; the caller does.
    ///
    /// Sound for a uniqueness check because the check runs under the key's
    /// stripe of `unique_lock`, as does every write that could put that key
    /// under these columns: an earlier writer has finished, its index entry
    /// included, before this one looks.
    async fn index_probe(&self, d: &TableData<S>, columns: &[(&SchemaField, &[u8])]) -> Option<(Vec<u64>, u64)> {
        let indexes = d.indexes.as_ref()?;
        // An index knows no flags: a NULL is under what is stored for its
        // value, the zeroes of a fixed-width type and nothing for any other.
        // A type wider than these has no short cut.
        static ZEROES: [u8; 64] = [0; 64];
        let mut keyed: SmallVec<[(&SchemaField, &[u8]); 4]> = SmallVec::new();
        for (field, value) in columns.iter().filter(|(f, _)| !crate::core::rql::nullable::is_flag(&f.name)) {
            let stored: &[u8] = match Self::null_in_key(columns, field) {
                false => value,
                true if field.db_type.is_variable_width() => &[],
                true => ZEROES.get(..field.size as usize)?,
            };
            keyed.push((*field, stored));
        }
        let columns = &keyed[..];
        let wos: SmallVec<[u32; 4]> = columns.iter().map(|(f, _)| f.write_order as u32).collect();
        let index = indexes.exact(&wos)?;
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let key = index.key_of(|wo| {
            columns
                .iter()
                .find(|(f, _)| f.write_order as u32 == wo)
                .map(|(_, v)| *v)
        })?;
        // `None` (answer without the index) when a paged index's runs could
        // not be read: a short list would pass a duplicate.
        Some((index.try_slots_for_key(&key)?, n_slots))
    }

    /// The `unique_lock` stripe for one constraint's key.
    ///
    /// Two values the uniqueness check calls equal must land on one stripe,
    /// so the key is hashed in the canonical form a hash index is proven to
    /// share with the evaluator's equality. A type without one puts its whole
    /// constraint on a single stripe, which is what the one lock was.
    fn constraint_stripe<'a>(constraint: usize, values: impl Iterator<Item = (&'a SchemaField, &'a [u8])>) -> usize {
        (Self::constraint_hash(constraint, values).unwrap_or_else(|all| all) as usize) % crate::core::row::key_locks::STRIPES
    }

    /// The hash [`Self::constraint_stripe`] cuts its stripe from; `Err` with
    /// the hash every key of the constraint shares when a type of it has no
    /// canonical form.
    fn constraint_hash<'a>(
        constraint: usize,
        values: impl Iterator<Item = (&'a SchemaField, &'a [u8])>,
    ) -> std::result::Result<u64, u64> {
        let mut canonical = Vec::with_capacity(32);
        let mut one = Vec::with_capacity(16);
        for (field, value) in values {
            one.clear();
            // A legacy `CHAR`'s cells of one value take one stripe.
            let legacy;
            let value = if field.db_type == DbType::CHAR {
                legacy = crate::core::value_codec::legacy_char_canonical(value);
                &legacy[..]
            } else {
                value
            };
            if crate::core::index::key::encode_canonical(&field.db_type, value, &mut one).is_none() {
                return Err(crate::core::row::key_locks::KeyLocks::hash_of(constraint, None));
            }
            canonical.extend_from_slice(&(one.len() as u32).to_le_bytes());
            canonical.extend_from_slice(&one);
        }
        Ok(crate::core::row::key_locks::KeyLocks::hash_of(constraint, Some(&canonical)))
    }

    /// The constraint id `constraint_stripe` takes for a table-level key.
    /// Column constraints use their column's `write_order`.
    fn unique_key_constraint(position: usize) -> usize {
        usize::MAX - position
    }

    /// Whether a statement assigning the columns `assigned` (by
    /// `write_order`) can change a unique key: a UNIQUE column, a column of a
    /// table-level key, or a column a partial key's predicate reads, which
    /// may bring a row under it. The same rule `check_unique` uses to decide
    /// which constraints a statement can violate.
    fn assigns_unique(&self, assigned: &std::collections::HashSet<u32>) -> bool {
        self.schema
            .fields
            .iter()
            .any(|f| f.is_unique && !f.is_deleted && assigned.contains(&(f.write_order as u32)))
            || self.schema.unique_keys.iter().any(|key| {
                key.columns.iter().any(|name| {
                    self.schema.fields.iter().any(|f| {
                        !f.is_deleted && f.name.eq_ignore_ascii_case(name) && assigned.contains(&(f.write_order as u32))
                    })
                }) || (key.predicate.is_some()
                    // A partial key also covers the columns its predicate
                    // reads, NULL flags included: writing one can move a row
                    // under the key (an undelete), as `check_unique` judges
                    // it. Every update of a table with a partial key counted
                    // as a key change before, so `SET last_seen = now()`
                    // kept every insert out while it wrote. A predicate that
                    // does not compile still counts, as before.
                    && key
                        .predicate_columns(&self.schema.fields)
                        .map_or(true, |columns| columns.iter().any(|wo| assigned.contains(&(*wo as u32)))))
            })
    }

    /// The columns of a table-level unique key, or `None` when one was
    /// dropped (and the constraint is no longer enforced; see `check_unique`).
    fn unique_key_fields(&self, key: &crate::core::rql::unique_key::UniqueKey) -> Option<SmallVec<[&SchemaField; 4]>> {
        key.columns
            .iter()
            .map(|name| {
                self.schema
                    .fields
                    .iter()
                    .find(|f| f.name.eq_ignore_ascii_case(name) && !f.is_deleted)
            })
            .collect()
    }

    /// Holds each column of `row_write` that `columns` selects (by write
    /// order) and that declares a text length to it, as an assignment does
    /// (`type_modifier::assign_bytes`): a `character(n)` value in its stored
    /// form, without trailing spaces; past the length the reason (22001).
    /// Free for a table that declares none.
    ///
    /// `legacy_char` holds a legacy `CHAR` column's value too, to one
    /// character in its four bytes, for a value being written. Not for a row
    /// a rewrite carries across, whose value an older build stored: it may
    /// hold two characters, and refusing it would refuse the whole rewrite.
    fn hold_text_lengths(
        &self,
        row_write: &mut RowWrite,
        columns: impl Fn(u32) -> bool,
        legacy_char: bool,
    ) -> std::result::Result<(), String> {
        for field in self.schema.fields.iter() {
            let held = field.text_typmod().is_some()
                || field.db_type == DbType::ARRAY
                || (legacy_char && field.db_type == DbType::CHAR);
            if !held || field.is_deleted || !columns(field.write_order as u32) {
                continue;
            }
            let Some(column) = row_write
                .columns_writing_data
                .iter_mut()
                .find(|c| c.write_order as u64 == field.write_order)
            else {
                continue;
            };
            if let Some(held) = crate::core::rql::type_modifier::assign_bytes(field, column.data.into_slice())? {
                let mut mb = crate::memory_pool::MEMORY_POOL.acquire(held.len());
                mb.into_slice_mut().copy_from_slice(&held);
                column.data = mb;
            }
        }
        Ok(())
    }

    /// The `unique_lock` stripes a row's keys fall on: one per constraint it
    /// holds a key for. A NULL key conflicts with nothing, so it needs none.
    fn unique_stripes(&self, row_write: &RowWrite) -> SmallVec<[usize; 4]> {
        self.unique_hashes(row_write)
            .into_iter()
            .map(|h| (h.unwrap_or_else(|all| all) as usize) % crate::core::row::key_locks::STRIPES)
            .collect()
    }

    /// The hash of each key a row holds ([`Self::constraint_hash`]).
    fn unique_hashes(&self, row_write: &RowWrite) -> SmallVec<[std::result::Result<u64, u64>; 4]> {
        let value_of = |wo: u32| {
            row_write
                .columns_writing_data
                .iter()
                .find(|c| c.write_order == wo)
                .map(|c| c.data.into_slice())
        };
        let mut stripes = SmallVec::new();
        for field in self.schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted) {
            let Some(value) = value_of(field.write_order as u32) else {
                continue;
            };
            if self.written_value_is_null(row_write, field, value) {
                continue;
            }
            stripes.push(Self::constraint_hash(
                field.write_order as usize,
                std::iter::once((field, value)),
            ));
        }
        for (position, key) in self.schema.unique_keys.iter().enumerate() {
            let Some(fields) = self.unique_key_fields(key) else {
                continue;
            };
            let values: Option<Vec<(&SchemaField, &[u8])>> = fields
                .iter()
                .map(|f| value_of(f.write_order as u32).map(|v| (*f, v)))
                .collect();
            let Some(mut values) = values else {
                continue;
            };
            // Two rows that may conflict under an exclusion constraint have
            // its `=` columns alike, all rows of one that has none.
            if let Some(exclusion) = &key.exclusion {
                if !values.iter().any(|(f, v)| self.written_value_is_null(row_write, f, v)) {
                    let equal = values
                        .into_iter()
                        .zip(&exclusion.operators)
                        .filter(|(_, op)| **op == crate::core::rql::exclusion::Operator::Equal)
                        .map(|(value, _)| value);
                    stripes.push(Self::constraint_hash(Self::unique_key_constraint(position), equal));
                }
                continue;
            }
            if key.nulls_equal {
                self.with_null_flags(&mut values, row_write);
            } else if values.iter().any(|(f, v)| self.written_value_is_null(row_write, f, v)) {
                continue;
            }
            stripes.push(Self::constraint_hash(
                Self::unique_key_constraint(position),
                values.into_iter(),
            ));
        }
        stripes
    }

    /// When an `UPDATE` names its rows by one unique key's value and assigns
    /// no column of any unique key: the `unique_lock` stripe of that key.
    ///
    /// Every row such a statement can match holds that key, since the
    /// extracted equality is implied by its `WHERE` (the same promise an index
    /// lookup rests on). So holding the stripe from before the scan to after
    /// the rewrite excludes every other writer of the rows it can touch:
    /// inserts and point updates of the key take the stripe, and a statement
    /// that could give some other row this key takes them all.
    fn point_update_stripe(
        &self,
        where_clause: &str,
        updates: &[ColumnWritePayload],
        expressions: &[(u32, crate::core::rql::expr::Expr)],
    ) -> Option<usize> {
        use crate::core::filter::sarg::MaskExpr;
        use crate::core::filter::zonemap::SargOp;

        if !self.has_unique || where_clause.trim().is_empty() {
            return None;
        }
        let mut keyed: SmallVec<[u32; 8]> = self
            .schema
            .fields
            .iter()
            .filter(|f| f.is_unique && !f.is_deleted)
            .map(|f| f.write_order as u32)
            .collect();
        for key in self.schema.unique_keys.iter() {
            keyed.extend(self.unique_key_fields(key)?.iter().map(|f| f.write_order as u32));
        }
        if updates.iter().any(|u| keyed.contains(&u.write_order))
            || expressions.iter().any(|(wo, _)| keyed.contains(wo))
        {
            return None;
        }

        let tokens = crate::core::tokenizer::query_tokenizer::try_tokenize(where_clause, &self.schema.fields).ok()?;
        let program = sarg::extract_gated(&tokens, &|wo| keyed.contains(&wo), &self.decimal_scales())?;
        let conjuncts: &[MaskExpr] = match &program.root {
            MaskExpr::And(children) => children,
            single @ MaskExpr::Pred(_) => std::slice::from_ref(single),
            _ => return None,
        };
        let eq = |wo: u32| {
            conjuncts.iter().find_map(|c| match c {
                MaskExpr::Pred(p) if p.op == SargOp::Eq && p.write_order == wo => Some(p.value.as_slice()),
                _ => None,
            })
        };

        for field in self.schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted) {
            if let Some(value) = eq(field.write_order as u32) {
                return Some(Self::constraint_stripe(
                    field.write_order as usize,
                    std::iter::once((field, value)),
                ));
            }
        }
        for (position, key) in self.schema.unique_keys.iter().enumerate() {
            // A partial key names no single row: every soft-deleted copy
            // shares it. Its stripe is still taken through `lock_more`. (So is
            // that of a key whose NULLs are equal, which has them in it.)
            // An exclusion constraint names no single row either.
            if !key.is_whole() || key.nulls_equal {
                continue;
            }
            let fields = self.unique_key_fields(key)?;
            let values: Option<SmallVec<[(&SchemaField, &[u8]); 4]>> =
                fields.iter().map(|f| eq(f.write_order as u32).map(|v| (*f, v))).collect();
            if let Some(values) = values {
                return Some(Self::constraint_stripe(
                    Self::unique_key_constraint(position),
                    values.into_iter(),
                ));
            }
        }
        None
    }

    /// Id of a live row whose `field` equals `value`, other than `exclude_id`.
    ///
    /// Sampled again while a round meets a version replaced after the
    /// snapshot (see [`Supersessions`]).
    async fn find_row_with_value(
        &self,
        field: &SchemaField,
        value: &[u8],
        exclude_id: Option<u64>,
        stale: Option<&std::collections::HashSet<u64>>,
        visibility: &Visibility,
        written_by: TxId,
    ) -> Result<Option<Holder>> {
        let mut supersessions = Supersessions::default();
        for _ in 0..Supersessions::MAX_ROUNDS {
            let found = self
                .find_row_with_value_once(field, value, exclude_id, stale, visibility, written_by, &mut supersessions)
                .await?;
            if found.is_some() || !supersessions.take_fresh() {
                return Ok(found);
            }
        }
        Err(Supersessions::exhausted(Self::CONFLICT_RETRYABLE).into())
    }

    /// One sample of [`Self::find_row_with_value`].
    #[allow(clippy::too_many_arguments)]
    async fn find_row_with_value_once(
        &self,
        field: &SchemaField,
        value: &[u8],
        exclude_id: Option<u64>,
        // Rows whose stored state is stale (`OwnKeys::updated`): skipped.
        stale: Option<&std::collections::HashSet<u64>>,
        // Only rows this statement can see may block it. A version whose
        // deleting transaction has committed is gone, even though reclamation
        // has not yet reached it and its `deleted` flag is still clear.
        visibility: &Visibility,
        // The transaction doing the writing, so a row *it* wrote is told apart
        // from one a concurrent transaction wrote. `NO_TX` disables the
        // in-flight rule and leaves the plain snapshot test, which is what a
        // database with no transaction manager wants.
        written_by: TxId,
        supersessions: &mut Supersessions,
    ) -> Result<Option<Holder>> {
        let d = self.data()?;
        use crate::core::filter::sarg::{MaskExpr, SargPredicate, SargProgram};
        use crate::core::filter::zonemap::SargOp;

        // Deferred: an index or a narrow filter answers by slot below and
        // never walks the pointer file, and the eager constructor acquired a
        // 320 KB chunk buffer (past the pool's reuse cap, so a fresh
        // allocation) and loaded the first chunk before any of that was
        // known — a tenth of a single-row INSERT, once per unique column.
        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .map_err(std::io::Error::from)?;

        // The slots to probe directly, when the filter narrows the table to
        // few enough of them. `None` walks the pointer file instead.
        //
        // Handing the mask to the iterator was correct but no faster than not
        // having one: the iterator still steps through every record of the
        // pointer file, copying each chunk, to test one bit per record. This
        // check runs once per inserted row, so loading a table with a primary
        // key was quadratic — a 5,000-row INSERT took 67 ms into an empty
        // table and 9.3 s into one of 200k rows, and a 2M-row load ran for
        // over half an hour. Reading the few candidate records by slot makes
        // the check O(candidates), plus a pass over the bitmap's words.
        let mut probe_slots: Option<std::vec::IntoIter<u64>> = None;
        // A legacy `CHAR` is compared by its one stored form, which an older
        // build's cells (`'a '`, `' '`) do not hold: neither the index nor the
        // filter, keyed by the stored bytes, can name the rows that match.
        let by_bytes = field.db_type != DbType::CHAR || self.legacy_keys_canonical;

        // An index over exactly this column names the slots outright: a
        // descent rather than a pass over a bitmap of the whole table, so an
        // insert into a table with a primary key costs the same at a million
        // rows as at a thousand.
        if by_bytes && let Some((slots, n_slots)) = self.index_probe(d, &[(field, value)]).await {
            let now = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
            let mut slots = slots;
            slots.extend(n_slots..now);
            probe_slots = Some(slots.into_iter());
        }

        // The mask is a superset, so a slot it clears genuinely cannot hold the
        // value; every slot it keeps is still compared byte for byte below.
        if let (None, Some(filters), true) = (probe_slots.as_ref(), d.filters.as_ref(), by_bytes) {
            if filters.indexes(field.write_order as u32) {
                let program = SargProgram {
                    root: MaskExpr::Pred(SargPredicate {
                        write_order: field.write_order as u32,
                        op: SargOp::Eq,
                        value: value.to_vec(),
                    }),
                };
                let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
                if let Some(bitmap) = filters.evaluate(&program, n_slots) {
                    // Past `n_slots` the bitmap says nothing, so every slot
                    // appended since it was sampled is a candidate too.
                    let now = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
                    let mut slots: Vec<u64> = Vec::new();
                    if !bitmap.is_nothing() {
                        for (w, &word) in bitmap.words().iter().enumerate() {
                            let mut bits = word;
                            while bits != 0 {
                                let slot = w as u64 * 64 + bits.trailing_zeros() as u64;
                                if slot < n_slots {
                                    slots.push(slot);
                                }
                                bits &= bits - 1;
                            }
                        }
                        slots.extend(n_slots..now);
                    }
                    // Many candidates: the sequential walk reads them in
                    // order and is the cheaper of the two.
                    if (slots.len() as u64) <= now / 64 + 64 {
                        probe_slots = Some(slots.into_iter());
                    } else {
                        iterator.set_candidates(Some(Arc::new(bitmap)));
                    }
                }
            } else {
                log::debug!(
                    "UNIQUE check on {:?} cannot use the filter; scanning",
                    field.name
                );
            }
        }

        let calc = SchemaCalculator;
        let (column_offset, schema_id) =
            calc.calculate_schema_offset(&field.name, &self.schema.fields);
        // Fetched by the type it is stored as, as every scan fetches it. The
        // declared type read a document (or any value stored like text) as
        // something else, so no stored row ever matched and a UNIQUE `jsonb`
        // column accepted the same document twice.
        let mut columns_fetching_data: crate::core::row::row::FetchColumns =
            smallvec::smallvec![ColumnFetchingData {
                column_offset,
                column_type: field.db_type.physical(),
                size: field.size,
                schema_id,
            }];
        // A stored NULL holds the type's zeroes — empty bytes for text — and
        // must not match a written `''`: the companion tells them apart.
        let flag_id = self.null_companion(field).map(|flag| {
            let (column_offset, flag_schema_id) =
                calc.calculate_schema_offset(&flag.name, &self.schema.fields);
            columns_fetching_data.push(ColumnFetchingData {
                column_offset,
                column_type: flag.db_type.clone(),
                size: flag.size,
                schema_id: flag_schema_id,
            });
            flag_schema_id
        });
        let fetch = RowFetch {
            columns_fetching_data,
        };

        let mut row = Row::default();
        let mut record = [0u8; ROW_POINTER_RECORD_LEN];
        let mut floor = RunningFloor::default();
        loop {
            // A read that fails is an error, never the end of the table: ending
            // early answers "no duplicate" for a value that may be there.
            let pointer = match probe_slots.as_mut() {
                Some(slots) => {
                    let Some(slot) = slots.next() else { break };
                    let mut at = slot * ROW_POINTER_RECORD_LEN as u64;
                    match d.io_pointers.read_data_into_buffer(&mut at, &mut record).await {
                        Ok(()) => {}
                        // A slot past the end: an append reserved it and has
                        // not written it yet, exactly what the sequential walk
                        // stops short of too.
                        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
                        Err(e) => return Err(e),
                    }
                    let pointer = RowPointer::from_slice(&record);
                    if pointer.deleted {
                        continue;
                    }
                    pointer
                }
                None => match iterator.next_row_pointer().await {
                    Ok(Some(pointer)) => pointer,
                    Ok(None) => break,
                    Err(e) => return Err(e.into()),
                },
            };
            if Some(pointer.row_id()) == exclude_id || stale.is_some_and(|s| s.contains(&pointer.row_id())) {
                continue;
            }
            // A uniqueness check is not a query, and a snapshot is the wrong
            // rule for it. A row another transaction has written but not yet
            // committed is invisible to every snapshot, so two concurrent
            // inserts of one key each looked, each found nothing, and each
            // wrote — the constraint did not hold, silently. The write lock
            // around the check cannot help: it serialises the writers, not what
            // they are permitted to see.
            //
            // So a row *occupies* the value when its creator has not aborted
            // and no committed transaction has deleted it. Deliberately a local
            // rule rather than a new `Visibility`: nothing outside this check
            // may adopt it, because seeing uncommitted rows is exactly wrong for
            // a scan, the query cache and reclamation.
            let manager = self.versions.load_full();
            let occupancy = match (&manager, written_by) {
                (Some(manager), writer) if writer != crate::core::mvcc::transaction::NO_TX => {
                    // A delete this transaction made has happened, for it:
                    // deleting a row and writing its key again in one
                    // transaction was refused, where PostgreSQL allows it.
                    match Self::occupancy(manager, &pointer, writer, &visibility, &mut floor) {
                        Some(occupancy) => Some(occupancy),
                        None => continue,
                    }
                }
                _ => {
                    if !visibility.visible(pointer.deleted, pointer.xmin, pointer.xmax) {
                        continue;
                    }
                    None
                }
            };
            let superseded = Occupancy::superseded(occupancy, visibility);
            if pointer
                .fetch_row_reuse_async(&*d.io_rows, &fetch, &mut row)
                .await
                .is_err()
            {
                // Its value unknown: it may have been the key's holder.
                if superseded {
                    supersessions.note(&pointer);
                }
                continue;
            }
            let stored_null = flag_id.is_some_and(|id| {
                row.columns
                    .iter()
                    .find(|c| u64::from(c.schema_id) == id)
                    .is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()))
            });
            if !stored_null
                && row
                    .columns
                    .iter()
                    .find(|c| u64::from(c.schema_id) == schema_id)
                    .is_some_and(|column| {
                        same_unique_value(&field.db_type, column.data.into_slice(), value)
                    })
            {
                let Some(in_flight) = Self::settle_occupancy(manager.as_deref(), occupancy) else {
                    if superseded {
                        supersessions.note(&pointer);
                    }
                    continue;
                };
                return Ok(Some(Holder { row: pointer.row_id(), in_flight, unseen: visibility.hides(pointer.xmin, pointer.xmax) }));
            }
        }

        Ok(None)
    }

    /// Finds the live pointer carrying `id`, if the row still exists.
    ///
    /// A row's id is its identity for its whole life: it survives an `UPDATE`
    /// that relocates the row to a new slot, and it survives compaction, which
    /// renumbers every slot. A slot address does neither, so this is the only
    /// handle to a row that stays meaningful across maintenance — what an
    /// external mapping would have to key on.
    ///
    /// Linear in the pointer file. Intended for resolving a handle, not for
    /// query execution, which goes through the filter index.
    pub async fn locate_row_by_id(&self, id: u64) -> Result<Option<(u64, RowPointer)>> {
        self.row_writes()?;
        let d = self.data()?;
        const RECORD: usize = ROW_POINTER_RECORD_LEN;

        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();

        let len = d.io_pointers.get_len().await;
        let end = len - (len % RECORD as u64);
        let mut position = 0u64;

        let mut buffer = [0u8; RECORD];
        while position + RECORD as u64 <= end {
            let mut read_at = position;
            if d
                .io_pointers
                .read_data_into_buffer(&mut read_at, &mut buffer)
                .await
                .is_err()
            {
                break;
            }
            let candidate = RowPointer::from_slice(&buffer);
            // At most one live pointer carries a given id, so the first live
            // match is the answer however many times the row has moved.
            if !candidate.deleted && candidate.row_id() == id {
                return Ok(Some((position, candidate)));
            }
            position += RECORD as u64;
        }
        Ok(None)
    }

    /// True once the maintenance task has finished its initial backfill.
    #[inline]
    pub fn filters_ready(&self) -> Result<bool> {
        self.data()?;
        Ok(self.filters_ready.load(AtomicOrdering::Acquire))
    }

    /// Await the initial backfill. Queries before it completes are correct —
    /// just not yet narrowed by the filter.
    pub async fn wait_filters_ready(&self) -> Result<()> {
        self.data()?;
        while !self.filters_ready.load(AtomicOrdering::Acquire) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        Ok(())
    }

    /// `_flt.db` at the open of a table with no directory (memory, key/value,
    /// a mirrored pool; P33), deleted through the provider family (RV20): a
    /// key/value delete, every copy of a mirror. Such a table has no gate to
    /// start `Unknown` and no snapshot for the file to be evidence against;
    /// it matters only to a downgraded binary, which would trust a filter
    /// image this one no longer maintains. An empty file is left (no binary
    /// trusts one), and so is one that is not a filter image, which may be
    /// the rows of a table named `<stem>_flt` (P19). The delete is the
    /// provider's best effort: it reports no error to retry on.
    async fn retire_flt_through_provider(seed: &Arc<S>, stem: &str) {
        let io = seed.create_new(format!("{stem}_flt.db")).await;
        let len = io.get_len().await;
        if len < 8 {
            return;
        }
        let mut head = [0u8; 8];
        let mut pos = 0u64;
        if io.read_data_into_buffer(&mut pos, &mut head).await.is_err() || &head != b"RDBFLT01" {
            return;
        }
        io.drop_io();
        info!("{}: deleted the retired filter sidecar {}_flt.db", stem, stem);
    }

    /// Row fetch covering only columns the filter can index.
    fn build_indexed_row_fetch(schema_fields: &SmallVec<[SchemaField; 20]>) -> RowFetch {
        let schema_calc = SchemaCalculator::default();
        let mut columns_fetching_data = smallvec::SmallVec::new();
        for field in schema_fields
            .iter()
            .filter(|f| !f.is_deleted && is_indexable(&f.db_type))
            .sorted_by(|a, b| a.write_order.cmp(&b.write_order))
        {
            let offset = schema_calc.calculate_schema_offset(&field.name, schema_fields);
            columns_fetching_data.push(ColumnFetchingData {
                column_offset: offset.0,
                column_type: field.db_type.physical(),
                size: field.size,
                schema_id: offset.1,
            });
        }
        RowFetch {
            columns_fetching_data,
        }
    }

    /// Index every pre-existing row, then start trusting the filter for them.
    ///
    /// One full scan of the indexed columns. Deleted pointers are skipped, so
    /// their slots stay all-zero — which reads as "matches nothing" and lets the
    /// filter prune tombstoned rows before their pointer is even decoded.
    pub async fn backfill_filters(&self) -> Result<u64> {
        self.data()?;
        self.backfill_filters_from(0).await
    }

    /// Index rows from `start_slot` onwards. Resuming from a checkpoint's
    /// frontier makes reopening cost work proportional to what was written
    /// since, not to the size of the table.
    pub async fn backfill_filters_from(&self, start_slot: u64) -> Result<u64> {
        self.data()?;
        self.backfill_filters_under(Some(&self.compaction_gate), start_slot).await
    }

    /// [`Self::backfill_filters_from`], taking turns with compactions on
    /// `compactions`; `None` for the compaction itself.
    async fn backfill_filters_under(
        &self,
        compactions: Option<&tokio::sync::RwLock<()>>,
        start_slot: u64,
    ) -> Result<u64> {
        let d = self.data()?;
        let Some(filters) = d.filters.as_ref() else {
            return Ok(0);
        };
        backfill_into(
            filters,
            &d.io_pointers,
            &d.io_rows,
            &self.schema.fields,
            start_slot,
            d.free_space.is_enabled().then_some(&d.readers),
            compactions,
            Some(&self.versions),
        )
        .await
    }

    /// Persists the filter now: a mandatory seal of the file set
    /// (docs/persistent-indexes.md §3), the clean point
    /// `rdb_index_checkpoint` is. Since B14 the filter persists only as a
    /// snapshot's FILTER section, so this is [`Table::seal_snapshot`] for
    /// callers that predate it. A table that cannot be sealed (no
    /// directory, no write-ahead log, bulk load, a ticket still held, an
    /// unready filter) persists nothing and rebuilds at its next open,
    /// which is `Ok`: nothing is lost but the rebuild's time. An I/O error
    /// of the seal is returned.
    pub async fn checkpoint_filters(&self) -> Result<()> {
        self.data()?;
        match self
            .seal_snapshot(crate::core::index_store::gate_word::SealKind::Mandatory)
            .await
        {
            crate::core::index_store::seal::SealOutcome::Failed(e)
            | crate::core::index_store::seal::SealOutcome::FailedAfterClean(e) => Err(e),
            outcome => {
                log::debug!("{}: filter checkpoint: {}", self.schema.name, outcome.describe());
                Ok(())
            }
        }
    }

    /// The slot ceiling that answers `ORDER BY … LIMIT k` from the leading
    /// slots, or `None` when the ordering has to be produced by sorting.
    ///
    /// Every condition here is a *licence to skip work*, so each one that
    /// cannot be established returns `None` and the ordinary sort runs:
    ///
    /// * a limit, since without one the whole table is the answer regardless;
    /// * exactly one `ORDER BY` key, ascending — two keys order by the second
    ///   within ties of the first, which slot position says nothing about, and
    ///   `DESC` wants the *last* slots, which this does not express;
    /// * a live, non-dropped column of that name;
    /// * a zone map showing that column ascends with slot position, covering
    ///   every slot the scan can reach.
    ///
    /// The ceiling starts at the number of rows actually wanted. Deleted and
    /// invisible rows mean a run of `k` slots may hold fewer than `k` live
    /// rows, which the caller detects and widens.
    async fn monotonic_scan_ceiling(
        &self,
        d: &TableData<S>,
        order_by: &Option<String>,
        limit: Option<u64>,
        n_slots: u64,
    ) -> Option<u64> {
        let wanted = limit?;
        if wanted == 0 || n_slots == 0 {
            return None;
        }
        let filters = d.filters.as_ref()?;
        let spec = order_by.as_ref()?;

        let mut keys = crate::core::rql::order_by::parse_spec(spec).into_iter();
        let (name, descending) = keys.next()?;
        if descending || keys.next().is_some() {
            return None;
        }

        let write_order = self
            .schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&name))
            .map(|f| f.write_order)?;

        if !filters.column_is_monotonic(write_order as u32, n_slots) {
            return None;
        }

        // Rounded up to whole zones. Ascending zone bounds order the zones
        // against each other and say nothing about the rows inside one, so the
        // `k` smallest values are only known to lie within the first
        // `ceil(k / ZONE_ROWS)` zones — not in the first `k` slots. Bounded at
        // `k` slots, a column ascending across zones but not within them
        // (timestamps inserted out of order inside a batch) returned the wrong
        // rows: `ORDER BY f LIMIT 3` over values descending within each zone
        // answered slots 0, 1, 2 instead of 511, 510, 509.
        let zone = crate::core::filter::kernels::ZONE_ROWS as u64;
        let wanted = wanted.div_ceil(zone).saturating_mul(zone);
        // Already scanning everything: the bound would only add a mask.
        if wanted >= n_slots {
            return None;
        }
        Some(wanted)
    }

    /// `ORDER BY … LIMIT` answered by reading an index in the order asked
    /// for (`index::ordered`), or `Ok(None)` when the ordinary plan must
    /// answer: no limit or order, a first key that is nullable and read
    /// descending or of a type whose index order is not its sort order (the
    /// whole numbers, and text where it ends a key), no in-memory B-tree keyed by
    /// columns the clause fixes and then by that key, or an answer the
    /// windows did not reach within the candidate cap.
    ///
    /// The caller took `visibility` before calling, as every reader of an
    /// index must (`index_candidates`): a version that snapshot can see was
    /// listed under its key before it could commit, or sits at or past the
    /// table length sampled here, which the candidate list counts as a
    /// candidate. Each window is read by the ordinary scan, which tests
    /// visibility and the whole clause on every row and applies the whole
    /// `ORDER BY` and the limit; so the rows are the ordinary plan's
    /// whenever the window held enough of them, and a window that did not is
    /// read again larger. The query cache is neither read nor filled: a
    /// window's matches are not the clause's.
    #[allow(clippy::too_many_arguments)]
    async fn ordered_window_rows(
        &self,
        d: &TableData<S>,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: &RowFetch,
        requested_row_fetch: &RowFetch,
        limit: Option<u64>,
        order_by: &Option<String>,
        visibility: &Visibility,
    ) -> Result<Ordered> {
        use crate::core::index::ordered;
        // The clause's own candidates, once they were worked out here: a
        // caller this declines to has no need to work them out again.
        let mut known: Option<Option<Arc<CandidateBitmap>>> = None;
        fn declined(known: Option<Option<Arc<CandidateBitmap>>>) -> Ordered {
            match known {
                Some(candidates) => Ordered::Candidates(candidates),
                None => Ordered::Declined,
            }
        }
        let Some(wanted) = limit.filter(|l| *l > 0) else { return Ok(declined(known)) };
        let Some(spec) = order_by.as_deref() else { return Ok(declined(known)) };
        if !ordered::enabled() || self.gate.loads().loading() {
            return Ok(declined(known));
        }
        let Some(indexes) = d.indexes.as_ref().filter(|i| i.is_ready()) else { return Ok(declined(known)) };
        let fields = &self.schema.fields;
        // The first key decides which rows a window may leave out; the keys
        // after it only order rows that tie on it, which a window never
        // splits.
        let Some((name, descending)) = crate::core::rql::order_by::parse_spec(spec).into_iter().next() else {
            return Ok(declined(known));
        };
        let Some(field) = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&name)) else {
            return Ok(declined(known));
        };
        // A nullable key's NULLs sort above every value, and the index keys
        // them as whatever their stored bytes read as. Ascending, that
        // costs nothing but a check: a page whose last row holds a value
        // holds only values, and every row outside the window holds a
        // greater one or a NULL, both after it. Descending, the NULLs come
        // first and the index does not say where they are.
        let null_flag = crate::core::rql::nullable::flag_field(&name, fields).map(|f| f.write_order);
        if (null_flag.is_some() && descending)
            || !(ordered::orders_as_sorted(&field.db_type) || field.db_type == DbType::STRING)
        {
            return Ok(declined(known));
        }
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        if n_slots == 0 {
            return Ok(declined(known));
        }
        let expr = if query.trim().is_empty() {
            None
        } else {
            let Ok(tokens) = crate::core::tokenizer::query_tokenizer::try_tokenize(query, fields) else {
                return Ok(declined(known));
            };
            if tokens.is_empty() {
                None
            } else {
                if sarg::clause_tokens_are_constant_false(query, &tokens) {
                    return Ok(declined(known));
                }
                let scales = self.decimal_scales();
                let resolve = |document: u32, steps: &[crate::core::jsonb::Step]| indexes.path_column(document, steps);
                sarg::extract_gated_with_paths(&tokens, &|wo| indexes.covers(wo), &scales, &resolve).map(|p| p.root)
            }
        };
        let Some(plan) = indexes.ordered_plan(expr.as_ref(), fields, field.write_order as u32) else {
            return Ok(declined(known));
        };
        let mut cap = crate::core::index::candidate_cap(n_slots);
        let mut want = (wanted as usize).saturating_mul(2).max(ordered::FIRST_WINDOW);
        // The rest of the clause is over columns another index holds, and
        // both can say how many rows they name: the walk is chosen by
        // comparing what each plan would read. Were the rows the rest of
        // the clause admits (`rest` of the table's `n_slots`) spread evenly
        // through the walk, the `wanted`-th of them is `wanted * n_slots /
        // rest` rows in; the ordinary plan fetches the shorter of the two
        // lists and sorts it.
        //
        // A window is read whole, so the walk's first is its expected
        // length and a margin, not more: evenly spread is the hope, and
        // how far short of it a walk falls shrinks with the rows wanted
        // (one row wanted is found within three times the expected length
        // nineteen times in twenty; a hundred within a fifth more). The
        // walk is tried when half as much again is still less than the
        // ordinary plan reads. Where the hope fails (every row the rest
        // admits at the far end of the walk) the windows stop growing at
        // half of what that plan reads, so the walks given up on cost it
        // about a sixth more.
        let estimated = match (plan.whole_clause, plan.estimate()) {
            (false, Some(range)) => indexes.estimate_residual(expr.as_ref(), fields, &plan).map(|rest| (range, rest)),
            _ => None,
        };
        if let Some((range, rest)) = estimated {
            let sorted = rest.min(range);
            let walked = match rest {
                0 => u64::MAX,
                rest => ((wanted as u128 * n_slots as u128 / rest as u128).min(range as u128)) as u64,
            };
            let margin = 1.0 + 2.0 / (wanted as f64).sqrt();
            let first = if walked == u64::MAX { u64::MAX } else { (walked as f64 * margin).ceil() as u64 };
            if first.saturating_add(first / 2) > sorted {
                ordered::ESTIMATE_DECLINED.fetch_add(1, AtomicOrdering::Relaxed);
                return Ok(declined(known));
            }
            ordered::ESTIMATE_WALKED.fetch_add(1, AtomicOrdering::Relaxed);
            want = want.max(first as usize);
            cap = cap.min(((sorted / 2) as usize).max(want));
        } else if !plan.whole_clause {
            // Another index may name the rows outright (`tag = 5 ORDER BY id`):
            // then its few candidates beat any walk of this one.
            let found = self.candidates_for(d, query, limit).await;
            known = Some(found.clone());
            let first_window = (wanted as usize).saturating_mul(2).max(ordered::FIRST_WINDOW) as u64;
            match found {
                // A walk the clause narrows (a column fixed in front, a
                // bound on the ordered one) reads rows the clause is about:
                // it is tried unless the other index already names no more
                // rows than its first window would, and never past what
                // that index names. A walk of a whole index is tried only
                // against a broad answer.
                Some(found) if found.count() <= if plan.narrowed { first_window } else { ordered::NARROW_ENOUGH } => {
                    return Ok(declined(known));
                }
                Some(found) => cap = cap.min(found.count() as usize),
                None => {}
            }
        }
        loop {
            if want > cap {
                return Ok(declined(known));
            }
            let Some(window) = plan.window(descending, want) else { return Ok(declined(known)) };
            // One value of the ordered column held by a large part of the
            // table (`ORDER BY status`): a window cannot end inside it, so
            // this is no shorter than the ordinary read.
            if window.slots.len() > cap {
                return Ok(declined(known));
            }
            let exhausted = window.exhausted;
            let mut slots = window.slots;
            slots.sort_unstable();
            slots.dedup();
            slots.retain(|s| *s < n_slots);
            let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await.unwrap();
            iterator.set_candidates(Some(Arc::new(CandidateBitmap::sparse(slots, n_slots))));
            ordered::WINDOWS_READ.fetch_add(1, AtomicOrdering::Relaxed);
            let rows = self
                .concurrent_processor
                .process(
                    &self.cache_scope,
                    query,
                    query_row_fetch.clone(),
                    requested_row_fetch.clone(),
                    schema_fields,
                    d.io_rows.clone(),
                    &mut iterator,
                    limit,
                    order_by.clone(),
                    None,
                    visibility.clone(),
                )
                .await?;
            // Whether the page is full of rows that hold a value: for a
            // nullable key, read off the last row's NULL flag (the sort
            // read it from the same column). A row that does not carry the
            // flag cannot say, and the ordinary plan answers.
            let full = rows.len() as u64 >= wanted
                && match null_flag {
                    None => true,
                    Some(flag) => {
                        let Some(holds_null) = rows.last().and_then(|row| {
                            row.columns
                                .iter()
                                .find(|c| c.schema_id as u64 == flag)
                                .map(|c| c.data.into_slice().first().is_some_and(|byte| *byte != 0))
                        }) else {
                            return Ok(declined(known));
                        };
                        !holds_null
                    }
                };
            if exhausted || full {
                ordered::ANSWERED.fetch_add(1, AtomicOrdering::Relaxed);
                return Ok(Ordered::Rows(rows));
            }
            want = want.saturating_mul(ordered::WINDOW_GROWTH);
        }
    }

    /// Each `NUMERIC(p, s)` column's scale, where it is not the engine
    /// default, so a literal is bounded where the column stores it.
    fn decimal_scales(&self) -> smallvec::SmallVec<[(u32, u32); 4]> {
        crate::core::value_codec::decimal_scales(&self.schema.fields)
    }

    /// The candidate slots a secondary index gives for a tokenized WHERE
    /// clause, or `None` when no index can narrow it, or none is built yet.
    async fn index_candidates(&self, d: &TableData<S>, tokens: &[Token]) -> Option<Arc<CandidateBitmap>> {
        let indexes = d.indexes.as_ref().filter(|i| i.is_ready())?;
        if tokens.is_empty() {
            return None;
        }
        // Sampled before the index is asked. A version appended after this
        // sits at or past `n_slots`, which the bitmap counts as a candidate;
        // one appended before it was indexed by its writer before it could
        // commit, so a snapshot that can see it finds it here — provided the
        // caller took that snapshot BEFORE calling this. A snapshot taken
        // after can see a commit whose entry this lookup missed; every caller
        // of `build_candidates` takes its snapshot first for that reason.
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let scales = self.decimal_scales();
        let cap = crate::core::index::candidate_cap(n_slots);
        // Key indexes, with `doc->>'k'` read as the virtual column of a path
        // index that keys that path.
        let resolve = |document: u32, steps: &[crate::core::jsonb::Step]| indexes.path_column(document, steps);
        let from_keys = sarg::extract_gated_with_paths(tokens, &|wo| indexes.covers(wo), &scales, &resolve)
            .and_then(|program| indexes.plan(&program.root, &self.schema.fields, cap));
        // `ORDER BY search_score() DESC LIMIT k`: the best rows' slots, from
        // what the columns' indexes rank by, among the rows a key index
        // leaves. They are the candidates: the lists of the search's own
        // words would only be read to say the same of them.
        if let Some(keep) = crate::core::vector::nearest_in_scope().filter(|keep| keep.index_top)
            && let Some(top) = crate::core::index::gin::search_top(
                indexes.gin.iter().map(|g| &**g),
                &keep.key,
                from_keys.as_deref(),
                keep.cap,
                keep.top_factor,
                keep.ties,
                keep.alone,
            )
        {
            if top.cut {
                keep.top_cut.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            let mut slots = top.slots;
            slots.retain(|s| *s < n_slots);
            return Some(Arc::new(CandidateBitmap::sparse(slots, n_slots)));
        }
        // Inverted indexes, for `@>`, `?`, `?|`, `?&` on a document column.
        let json = if indexes.gin.is_empty() {
            None
        } else {
            crate::core::index::gin::parse_json_where(tokens, crate::core::vector::nearest_in_scope().is_some_and(|keep| keep.every))
        };
        // A key index that leaves few rows (a small tenant's) is all a
        // search by meaning needs: they are read and scored, where the
        // other side of the intersection compares every vector there is.
        let read_all = from_keys.as_ref().is_some_and(|rows| crate::core::index::gin::few_rows(rows.len()))
            && json.as_ref().is_some_and(|e| e.compares_every_vector());
        let from_gin = json.as_ref().filter(|_| !read_all).and_then(|e| indexes.plan_json(e, cap));
        // Both are supersets of the matches, so where both narrow, so does
        // their intersection.
        let mut slots = match (from_keys, from_gin) {
            (Some(a), Some(b)) => crate::core::index::intersect_sorted(&a, &b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => {
                // Too broad for a slot list (`doc @> '{"status":"paid"}'`, a
                // fifth of the table) but still most of it left out: a bitmap
                // straight from the posting lists. It covers `n_slots`, so
                // the rule for slots appended since holds as for a list.
                let limit = crate::core::index::dense_cap(n_slots);
                let words = json.as_ref().and_then(|e| indexes.plan_json_dense(e, n_slots, limit))?;
                let bitmap = CandidateBitmap::dense(words, n_slots);
                info!("Index narrowed {} slots to {} candidates, as a bitmap", n_slots, bitmap.count());
                return Some(Arc::new(bitmap));
            }
        };
        slots.retain(|s| *s < n_slots);
        info!(
            "Index narrowed {} slots to {} candidates",
            n_slots,
            slots.len()
        );
        Some(Arc::new(CandidateBitmap::sparse(slots, n_slots)))
    }

    /// The filter index's mask for a clause, and the table length it covers:
    /// every slot that may match, before any judgement of whether a scan is
    /// better off with it.
    async fn filter_mask(&self, d: &TableData<S>, tokens: &[Token]) -> Option<(CandidateBitmap, u64)> {
        let filters = d.filters.as_ref()?;
        if tokens.is_empty() {
            return None;
        }
        // Each `NUMERIC(p, s)` column's scale, so a literal is bounded where
        // the column stores it — see `sarg::extract_with_scales`.
        let scales = self.decimal_scales();
        let program = sarg::extract_with_scales(tokens, filters, &scales)?;
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        if n_slots == 0 {
            return None;
        }
        let bitmap = filters.evaluate(&program, n_slots)?;
        Some((bitmap, n_slots))
    }


    /// Build a candidate mask for a WHERE clause, or `Ok(None)` to scan
    /// normally.
    ///
    /// `pub(crate)` only so `write_path_tests` can assert on what it declines.
    /// The decisions in [`Self::candidates_for`] — the size gate and the ratio
    /// test — are invisible in query results by design, since both fail open
    /// to a full scan, so nothing outside it can tell whether they ran.
    pub(crate) async fn build_candidates(
        &self,
        where_clause: &str,
        limit: Option<u64>,
    ) -> Result<Option<Arc<CandidateBitmap>>> {
        let d = self.data()?;
        Ok(self.candidates_for(d, where_clause, limit).await)
    }

    /// Row slots written, live or not: what a full scan walks.
    pub(crate) async fn row_slots(&self) -> Result<u64> {
        Ok(self.data()?.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64)
    }

    /// [`Self::candidates_for`], skipped when the query cache already holds
    /// the answer to this clause at `cache_generation`.
    ///
    /// The candidates are built before the processor looks in the cache, and
    /// for a clause an index answers only by a key prefix (`tenant_id = …
    /// AND year = … AND month = …` and a column outside the key) building
    /// them walks every row under the prefix: measured at 20k rows under it,
    /// a cache hit cost 550 µs of CPU, three quarters of it that walk, against
    /// 65 µs for a point read. A hit never reads them.
    ///
    /// Not for an ordered read (`ordered`): the processor may decline an
    /// ordered hit on purpose and rescan, and that rescan needs them. Any
    /// other hit that falls through (the entry evicted in between, a pointer
    /// that no longer reads back) rescans without them: every slot, each row
    /// tested against the clause, the same answer more slowly.
    async fn candidates_unless_cached(
        &self,
        d: &TableData<S>,
        where_clause: &str,
        limit: Option<u64>,
        cache_generation: Option<u64>,
        ordered: bool,
    ) -> Option<Arc<CandidateBitmap>> {
        if !ordered
            && let Some(generation) = cache_generation
            && crate::cache::query_cache::holds(&self.cache_scope, where_clause, generation, limit)
        {
            #[cfg(test)]
            CANDIDATES_SKIPPED_FOR_CACHE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
        self.candidates_for(d, where_clause, limit).await
    }

    /// The candidates a unique index gives for a full-key equality, from
    /// the key's stored bytes rather than from a clause's text
    /// ([`crate::core::row::point_key`]): per key column its write order, its
    /// type, the bytes it equals, and (`names`) its name. `Ok(None)` when the
    /// key cannot be answered so (a column not live under that name and type,
    /// a type off [`point_key::key_type_allowed`], a column no index keys,
    /// the indexes not built or loading): the text path is the answer then.
    ///
    /// The predicate is the one the text `col = literal AND …` extracts to,
    /// asked of the same `TableIndexes::plan`. A learned statement checks
    /// that this gives what [`Self::build_candidates`] gives for its rendered
    /// clause before it uses one.
    ///
    /// [`point_key::key_type_allowed`]: crate::core::row::point_key::key_type_allowed
    pub(crate) async fn candidates_for_key(
        &self,
        levels: &[(u32, DbType, &[u8])],
        names: &[&str],
    ) -> Result<Option<Arc<CandidateBitmap>>> {
        let d = self.data()?;
        Ok(self.key_candidates(d, levels, names).await)
    }

    /// The key columns, in key order, of each built unique index whose every
    /// column a bound key can answer ([`Self::candidates_for_key`]): per
    /// column its write order, type and name. What a learned statement
    /// matches its compared columns against. A non-unique index is never
    /// one: a full-key equality on it is not a point.
    pub(crate) fn point_indexes(&self) -> Result<Vec<Vec<(u32, DbType, StdArc<str>)>>> {
        let d = self.data()?;
        // (A column-only table's index knows the rows of its row files alone.)
        if self.schema.special.is_column_only() {
            return Ok(Vec::new());
        }
        let Some(indexes) = d.indexes.as_ref().filter(|i| i.is_ready()) else {
            return Ok(Vec::new());
        };
        let fields = &self.schema.fields;
        Ok(indexes
            .list
            .iter()
            .filter(|index| index.decl.unique && !index.decl.is_deleted && !index.columns.is_empty())
            .filter_map(|index| {
                index
                    .columns
                    .iter()
                    .map(|(wo, t)| {
                        let field = fields.iter().find(|f| !f.is_deleted && f.write_order == u64::from(*wo))?;
                        (field.db_type == *t && crate::core::row::point_key::key_type_allowed(field, fields))
                            .then(|| (*wo, t.clone(), StdArc::<str>::from(field.name.as_str())))
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .collect())
    }

    /// Whether `where_clause` pins every column of `levels` (a key: per
    /// column its write order, type and the stored bytes it is bound to) by
    /// an equality with exactly those bytes, each a conjunct of the clause's
    /// top level: `a = 's' AND b = 7 AND …`. Then every row the clause
    /// matches holds that key, and looking the key up
    /// ([`Self::candidates_for_key`]) loses none of them, whatever the table
    /// holds.
    ///
    /// Read from the clause itself, the way the planner reads it
    /// (`sarg::extract_gated`), never from what the table answers: a learned
    /// statement used to keep a key lookup when the lookup and the clause
    /// named the same candidate rows on its two verifying executions, and two
    /// executions that match nothing agree on that for any operator. `WHERE
    /// id > 0` polled twice over an empty table was then answered by looking
    /// up `id = 0`, for good: no row, however many were inserted.
    pub(crate) fn pins_key_by_equality(&self, where_clause: &str, levels: &[(u32, DbType, &[u8])]) -> bool {
        if self.data().is_err() || levels.is_empty() {
            return false;
        }
        use crate::core::filter::sarg::MaskExpr;
        use crate::core::filter::zonemap::SargOp;
        let Ok(tokens) = crate::core::tokenizer::query_tokenizer::try_tokenize(where_clause, &self.schema.fields) else {
            return false;
        };
        let keyed = |wo: u32| levels.iter().any(|(k, _, _)| *k == wo);
        let Some(program) = sarg::extract_gated(&tokens, &keyed, &self.decimal_scales()) else {
            return false;
        };
        let conjuncts: &[MaskExpr] = match &program.root {
            MaskExpr::And(children) => children,
            single @ MaskExpr::Pred(_) => std::slice::from_ref(single),
            _ => return false,
        };
        levels.iter().all(|(wo, _, bytes)| {
            conjuncts.iter().any(|c| {
                matches!(c, MaskExpr::Pred(p) if p.op == SargOp::Eq && p.write_order == *wo && p.value.as_slice() == *bytes)
            })
        })
    }

    /// [`Self::candidates_for_key`]'s body.
    async fn key_candidates(
        &self,
        d: &TableData<S>,
        levels: &[(u32, DbType, &[u8])],
        names: &[&str],
    ) -> Option<Arc<CandidateBitmap>> {
        use crate::core::filter::sarg::{MaskExpr, SargPredicate};
        use crate::core::filter::zonemap::SargOp;
        if levels.is_empty() || levels.len() != names.len() || self.gate.loads().loading() {
            return None;
        }
        let indexes = d.indexes.as_ref().filter(|i| i.is_ready())?;
        let fields = &self.schema.fields;
        let mut preds = Vec::with_capacity(levels.len());
        for ((wo, db_type, bytes), name) in levels.iter().zip(names) {
            let field = fields.iter().find(|f| !f.is_deleted && f.write_order == u64::from(*wo))?;
            if field.name != *name
                || field.db_type != *db_type
                || !crate::core::row::point_key::key_type_allowed(field, fields)
                || !indexes.covers(*wo)
            {
                return None;
            }
            preds.push(MaskExpr::Pred(SargPredicate { write_order: *wo, op: SargOp::Eq, value: bytes.to_vec() }));
        }
        // As `index_candidates`: the length sampled before the index is
        // asked, so a version appended since stays a candidate.
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let cap = crate::core::index::candidate_cap(n_slots);
        let mut slots = indexes.plan(&MaskExpr::And(preds), fields, cap)?;
        slots.retain(|s| *s < n_slots);
        Some(Arc::new(CandidateBitmap::sparse(slots, n_slots)))
    }

    /// The body of [`Self::build_candidates`], for a caller that already
    /// holds the table's data.
    async fn candidates_for(
        &self,
        d: &TableData<S>,
        where_clause: &str,
        limit: Option<u64>,
    ) -> Option<Arc<CandidateBitmap>> {
        let candidates = self.build_candidates_inner(d, where_clause, limit).await;
        // Test-only: parks the statement once the index and the filter have
        // been asked, on every return path — the window between that lookup
        // and anything the caller does next, a snapshot included.
        #[cfg(test)]
        snapshot_order_tests::candidates_built(&self.schema.name).await;
        candidates
    }

    async fn build_candidates_inner(
        &self,
        d: &TableData<S>,
        where_clause: &str,
        limit: Option<u64>,
    ) -> Option<Arc<CandidateBitmap>> {
        // The constant judgement, the indexes and the filter all read the
        // clause as tokens, so it is tokenized once here for all three, and
        // only when one of them will look. A clause the tokenizer cannot read
        // is not a reason to abandon the query: each of the three is an
        // optimisation, so it just means a full scan, which the evaluator
        // will then reject with a proper message.
        if where_clause.trim().is_empty() {
            return None;
        }
        // A learned point `SELECT`'s own scan: its key asks the index
        // directly, the clause's text unread (`point_key`). Only for the
        // table and the clause it was bound for; anything it cannot answer
        // falls through to the text, below.
        if let Some(key) = crate::core::row::point_key::current()
            && *key.table == *self.schema.name
            && *key.where_clause == *where_clause
        {
            let levels: SmallVec<[(u32, DbType, &[u8]); 3]> =
                key.levels.iter().map(|(wo, t, bytes)| (*wo, t.clone(), bytes.as_slice())).collect();
            let names: SmallVec<[&str; 3]> = key.names.iter().map(|n| &**n).collect();
            if let Some(found) = self.key_candidates(d, &levels, &names).await {
                crate::core::row::point_key::HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Some(found);
            }
        }
        let judge_constant = sarg::worth_judging_constant(where_clause);
        // A load of the snapshot's INDEX sections in flight (B17): waited for
        // up to `index_snapshot.load_wait_ms` rather than scan unpruned. The
        // loaded index lacks nothing the caller's snapshot, taken before
        // this, can see: the snapshot covers every row it was sealed over,
        // and a write that landed during the load (a deferred load on a
        // `Dirty` word) inserted its own entries, which the load merges with
        // and never removes (`index_store::load`'s module docs).
        if self.gate.loads().loading() && d.indexes.as_ref().is_some_and(|i| !i.is_ready()) {
            let wait = crate::core::index_store::load::settings::load_wait();
            self.gate.loads().settled_within(wait).await;
        }
        let indexes_ready = d.indexes.as_ref().is_some_and(|i| i.is_ready());
        if !judge_constant && !indexes_ready && d.filters.is_none() {
            return None;
        }
        let tokens = crate::core::tokenizer::query_tokenizer::try_tokenize(where_clause, &self.schema.fields).ok()?;
        // A clause no row can satisfy — `1 = 0`, `notnull IS NULL`, `x IN ()`,
        // `id != id` — needs no index and no scan. Decided before the index is
        // consulted, so it holds on a table with no filters too.
        if sarg::clause_tokens_are_constant_false(where_clause, &tokens) {
            return Some(Arc::new(CandidateBitmap::nothing()));
        }
        // A secondary index names the candidate slots outright, so it is
        // asked first. When none can answer the clause, or the answer is too
        // broad to be worth a slot list, the filter's mask is the next best.
        //
        // A short answer is taken as it is. A long one is narrowed by the
        // filter as well: an index over `(cat, price)` asked `cat = 5 AND
        // price > 990` without a range on `price` names every `cat = 5` row,
        // while the filter's mask already excludes most of them on `price`.
        // Both are supersets of the matches, so their intersection is too.
        let from_index = self.index_candidates(d, &tokens).await;
        if let Some(found) = &from_index {
            let Some(filters) = d.filters.as_ref() else {
                return from_index;
            };
            if found.count() <= INDEX_ANSWER_TAKEN_AS_IS {
                return from_index;
            }
            // The mask is evaluated over the whole table, predicate by
            // predicate, to save fetches among `found`: a forty-value list
            // over 200,000 slots costs what fetching three thousand rows
            // does, and where the index answered that same list it takes
            // nothing out. So the answer is also taken as it is when it is
            // short beside what the mask would cost.
            let Some(program) = sarg::extract_with_scales(&tokens, filters, &self.decimal_scales()) else {
                return from_index;
            };
            let mask_cost = (program.root.leaves() as u64).saturating_mul(found.n_slots()) / MASK_SLOTS_PER_FETCH;
            if found.count() <= mask_cost {
                return from_index;
            }
            // Bounds on one column that an index has first: the index
            // answered them as a run of its keys, and the mask, which knows
            // that column only by its zones, takes nothing out of that. A
            // thousand rows of a key's range paid a pass over every zone of
            // the table for it. Not for an answer that is a large part of
            // the table, which an index answers so only when it could not
            // use the bounds.
            if let Some(column) = program.root.conjunction_on_one_column()
                && d.indexes.as_ref().is_some_and(|i| i.leads(column))
                && found.count() <= found.n_slots() / 4
            {
                return from_index;
            }
            let Some(mask) = filters.evaluate(&program, found.n_slots().max(1)) else {
                return from_index;
            };
            // Two bitmaps intersect word by word, and a slot past the
            // shorter one's length would read as excluded. The mask is
            // sampled after the index answer, and the table only grows under
            // a query, so it is never the shorter; this keeps it that way.
            if !found.is_sparse() && mask.n_slots() < found.n_slots() {
                return from_index;
            }
            let mut narrowed = (**found).clone();
            narrowed.intersect(&mask);
            info!("Filter narrowed {} index candidates to {}", found.count(), narrowed.count());
            return Some(Arc::new(narrowed));
        }
        let filters = d.filters.as_ref()?;
        let (bitmap, n_slots) = self.filter_mask(d, &tokens).await?;

        // A table small enough to scan outright gains nothing from a mask: the
        // bitmap test per record costs more than the fetches it saves, and
        // building the mask is itself work. Scanning is the cheaper answer, so
        // give the caller no candidates and let it read everything.
        //
        // This is what `min_table_rows` is for. Until it was read here the knob
        // was settable from the CLI and `SET CONFIG` and reported by `SHOW
        // CONFIG` while gating nothing — it accepted a value and had no effect.
        // Slots rather than live rows, because slots are what the scan walks.
        if n_slots < filters.config().min_table_rows {
            return None;
        }

        // A mask that barely prunes costs more (a bitmap test per record) than
        // the fetches it avoids — *when the scan reads everything*. That is the
        // wrong question to ask when the excluded slots sit at the front.
        //
        // `WHERE id >= 99995 LIMIT 5` over a million rows matches ~90% of the
        // table, so the ratio test threw the mask away; the scan then started
        // at slot 0 and fetched row bytes for ~100,000 non-matching rows before
        // its first hit. The mask would have skipped every one of them. What
        // decides the cost of a query like that is not what fraction of the
        // table survives, it is **how far the scan walks before its first
        // match** — and a leading run of excluded slots is exactly that
        // distance, whatever the global ratio says.
        //
        // So a mask is kept when it prunes broadly *or* when it lets the scan
        // start late. The per-record test the comment above worries about is
        // orders of magnitude cheaper than the row fetch it replaces, so a
        // leading run worth a whole batch of fetches pays for the test many
        // times over.
        let ratio = bitmap.count() as f64 / n_slots as f64;
        let max_ratio = crate::core::filter::settings::settings().min_pruning_ratio();
        let skipped = leading_excluded(bitmap.words()).min(n_slots);
        // One batch of avoided fetches is the smallest saving clearly worth
        // paying the per-record test for.
        let worth_it = crate::batch_size() as u64;
        if !mask_is_worth_using(ratio, max_ratio, skipped, worth_it, limit.is_some()) {
            return None;
        }
        if ratio > max_ratio {
            info!(
                "Filter kept despite {:.4} of slots surviving: it skips the leading {} of {} slots",
                ratio, skipped, n_slots
            );
        }

        info!(
            "Filter pruned {} of {} slots ({:.4} remain)",
            n_slots - bitmap.count(),
            n_slots,
            ratio
        );
        Some(Arc::new(bitmap))
    }

    /// Inserts outside any transaction, visible immediately.
    pub async fn insert_row(&self, row_write: RowWrite) -> Result<()> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Insert)?;
        self.insert_row_in_txn(row_write, FROZEN_TX).await
    }

    /// The uniqueness check [`insert_row_in_txn`](Self::insert_row_in_txn)
    /// makes, without the write: `Err` with the violation (or the in-flight
    /// key to replay on) the insert of `row_write` would meet, `Ok` when it
    /// would meet none. For an `INSERT` whose foreign key failed: PostgreSQL
    /// checks a key on the row it inserted, so a row a uniqueness violation
    /// stops (`ON CONFLICT` skipping or updating it, or 23505) never has its
    /// key checked.
    pub(crate) async fn insert_conflict_in_txn(&self, mut row_write: RowWrite, written_by: TxId) -> Result<()> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::InsertOnConflict)?;
        if !self.has_unique {
            return Ok(());
        }
        // The key as the insert would compare it (`character(n)` padding).
        self.hold_text_lengths(&mut row_write, |_| true, true)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        // A column-only table's check reads the pointers of its row files, which
        // a compaction moves. Before the key's stripe, as an insert takes them.
        let _gate = match self.schema.special.is_column_only() {
            true => Some(self.compaction_gate.read().await),
            false => None,
        };
        let _write = self.unique_lock.lock(&self.unique_stripes(&row_write)).await;
        self.check_unique(&row_write, None, &self.visibility_for(written_by), written_by, None, None)
            .await
    }

    /// Inserts a row belonging to `written_by`, visible to nobody else until it
    /// commits.
    pub async fn insert_row_in_txn(&self, mut row_write: RowWrite, written_by: TxId) -> Result<()> {
        let d = self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Insert)?;
        let ledger_ts = if self.schema.special.is_special() {
            Some(self.ledger_stamp(&mut row_write, written_by)?)
        } else {
            None
        };
        // Before a key is taken from the row: every value of a declared text
        // length in its stored form, or the insert refused (22001). The
        // encoders do this already; this is the one place every insert
        // passes, so a path that reached here without them still stores
        // `'b '` in a `character(3)` key as the `'b'` it is.
        self.hold_text_lengths(&mut row_write, |_| true, true)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        // Before the gate below and before anything is written (§2 lock order,
        // T1).
        let _watch = self.enter_write().await?;
        let ticket = gate::ticket(&self.gate, self.family()).await?;
        // Compaction relies on the live set not changing under it, so an insert
        // holds the gate too. It is shared, so concurrent inserts still run.
        let _gate = self.compaction_gate.read().await;

        // A partition stores only rows of its own range (§4.5): a row routed
        // here by mistake fails the statement instead of landing where no
        // routed query looks. Before anything is locked or written.
        if let Some(guard) = d.guard.as_ref() {
            guard.check_insert(&row_write)?;
        }
        crate::core::shard_hooks::check_stamp(
            d.guard.as_ref().and_then(|g| g.stamped_range()),
            crate::core::shard_hooks::StampOp::Insert,
            &self.schema.name,
        )?;

        self.note_write(written_by);

        // A uniqueness check that is not atomic with the write it guards is not
        // a check: two concurrent inserts would each look, each find nothing,
        // and each write. Tables without a constraint never take this.
        //
        // Not `write_lock`: see `unique_lock` for why an insert must not queue
        // behind an update's scan. Only this row's keys' stripes: inserts of
        // other keys cannot conflict with it.
        let _write = if self.has_unique {
            Some(self.unique_lock.lock(&self.unique_stripes(&row_write)).await)
        } else {
            None
        };
        self.check_unique(
            &row_write,
            None,
            &self.visibility_for(written_by),
            written_by,
            None,
            None,
        )
        .await?;

        // The id this row is about to take must already be covered by the
        // reservation on disk, or a crash could hand it out again.
        let _id = d.ids.reserve_insert_id().await;

        info!(
            "Inserting row with {} columns",
            row_write.columns_writing_data.len()
        );

        let result = RowPointer::write_row_with_pointer_record_pos_compressed(
            d.io_pointers.clone(),
            d.io_rows.clone(),
            &d.ids.last_row_id,
            &d.len,
            // Clustering is not implemented; every row goes to cluster 0.
            #[cfg(feature = "enable_long_row")]
            0u32,
            &row_write,
            // The columns that store their values compressed (`core::compression`).
            &self.schema.compression,
            None,
            // A columnar table's row groups name slot ranges (`columnar::store`):
            // a new row written into a freed slot inside one would be missed.
            (!self.schema.special.is_columnar()).then_some(&d.free_space),
            None,
            written_by,
        )
        .await;

        // A failed write used to be reported as a successful insert: the result
        // was consulted only to decide whether to index the row, and `Ok(())`
        // was returned either way. A client would be told its row had landed
        // when nothing had been written.
        let (record_pos, _) = result.map_err(|e| {
            error!("Failed to insert row: {}", e);
            std::io::Error::from(e)
        })?;
        d.vacuum_stats.note_inserted(written_by, 1);
        // A ledger table's row, for its transaction's chain entry
        // (`ledger_hooks::on_insert`): its cells as written.
        if let Some(ts) = ledger_ts {
            let cells: Vec<(u32, &[u8])> = row_write
                .columns_writing_data
                .iter()
                .map(|c| (c.write_order, c.data.into_slice()))
                .collect();
            crate::core::ledger_hooks::on_insert(&self.schema, written_by, ts, &cells);
        }
        // A shard's Raft group carries the new row (B3).
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::capture::active()
            && let Some(db) = crate::core::shard::capture::database_of_scope(&self.cache_scope)
        {
            crate::core::shard::capture::record(
                db,
                written_by,
                crate::core::shard::capture::Op::Insert {
                    table: self.schema.name.clone(),
                    row: crate::core::shard::capture::image_of_write(&row_write),
                },
            );
        }
        // The change stream carries it to the database's slots.
        #[cfg(feature = "logical_replication")]
        if crate::core::cdc::active()
            && let Some(db) = crate::core::cdc::database_of_scope(&self.cache_scope)
        {
            crate::core::cdc::record(
                db,
                written_by,
                self.stream_layout(),
                crate::core::cdc::Raw::Insert {
                    new: crate::core::cdc::image_of_write(&row_write),
                },
            );
        }

        // Index the new slot. The pointer record position IS the slot address
        // (dense fixed-stride file), so no mapping is needed.
        if let Some(filters) = d.filters.as_ref() {
            filters.on_insert(
                Proof::from(&ticket),
                record_pos / ROW_POINTER_RECORD_LEN as u64,
                &row_write,
            );
        }
        // Before this returns, and so before the inserting transaction can
        // commit: no snapshot can see the row without its index entry.
        if let Some(indexes) = d.indexes.as_ref() {
            indexes.on_insert(
                Proof::from(&ticket),
                record_pos / ROW_POINTER_RECORD_LEN as u64,
                &row_write,
            );
        }

        self.invalidate_query_caches();

        Ok(())
    }

    /// Waits until this table's indexes are ready to answer exact lookups,
    /// or `timeout` passes (sharding-plan.md B0.6).
    ///
    /// Covers both ways indexes become ready: a snapshot load (the gate's
    /// load barrier) and a rebuild from the rows, which has no barrier and is
    /// polled. A shard's apply loop and a move address rows by primary key,
    /// so they call this first and fail on its `Err` rather than fall back to
    /// a scan that would silently cost a full read per row. A table with no
    /// indexes has nothing to wait for.
    // Its callers (a shard's apply loop, a move) arrive with B1a and B2.
    #[allow(dead_code)]
    pub(crate) async fn wait_indexes_ready(&self, timeout: std::time::Duration) -> Result<()> {
        let d = self.data()?;
        let Some(indexes) = d.indexes.as_ref() else {
            return Ok(());
        };
        let start = std::time::Instant::now();
        let mut pause = std::time::Duration::from_millis(1);
        loop {
            if indexes.is_ready() {
                return Ok(());
            }
            let left = timeout.saturating_sub(start.elapsed());
            if left.is_zero() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "the indexes of '{}' were not ready within {} ms",
                        self.schema.name,
                        timeout.as_millis()
                    ),
                ));
            }
            if self.gate.loads().loading() {
                self.gate.loads().settled_within(left.min(pause.max(std::time::Duration::from_millis(50)))).await;
            } else {
                tokio::time::sleep(left.min(pause)).await;
            }
            pause = (pause * 2).min(std::time::Duration::from_millis(100));
        }
    }

    /// Writes one row version as another instance of this table's file set
    /// held it: created by `xmin` and, unless `xmax` is `NO_TX`, retired by
    /// `xmax`. For an ALTER rewrite (docs/persistent-indexes.md §7, R5), which
    /// copies every version a snapshot can still see with the stamps it had,
    /// so the rewrite changes no one's view of the rows: a committed row stays
    /// committed, a version the ALTER's own transaction wrote stays its own
    /// (gone if it rolls back), and a row it deleted comes back if it does.
    ///
    /// No uniqueness check: the versions were checked when they were written,
    /// a rewrite changes no key, and two versions of one key (the old one
    /// retired) must both go in. The caller holds ACCESS EXCLUSIVE, so
    /// nothing else writes the table meanwhile. Indexed and filtered like any
    /// insert.
    pub(crate) async fn insert_version(&self, row_write: RowWrite, xmin: TxId, xmax: TxId) -> Result<()> {
        self.row_writes()?;
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::RawVersion)?;
        self.write_version(row_write, xmin, xmax).await
    }

    /// [`Table::insert_version`] of a row out of a column-only table's row
    /// groups, before the table keeps its rows in its row files
    /// (`columnar::store::leave`).
    #[cfg(feature = "columnar")]
    pub(crate) async fn insert_version_of_group(&self, row_write: RowWrite, xmin: TxId, xmax: TxId) -> Result<()> {
        self.data()?;
        self.write_version(row_write, xmin, xmax).await
    }

    async fn write_version(&self, mut row_write: RowWrite, xmin: TxId, xmax: TxId) -> Result<()> {
        let d = self.data()?;
        crate::core::shard_hooks::check_stamp(
            d.guard.as_ref().and_then(|g| g.stamped_range()),
            crate::core::shard_hooks::StampOp::InsertVersion,
            &self.schema.name,
        )?;
        // A rewrite's added column (its DEFAULT) is held to its declared
        // text length as any insert is; the copied columns already hold.
        self.hold_text_lengths(&mut row_write, |_| true, false)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        let _watch = self.enter_write().await?;
        let ticket = gate::ticket(&self.gate, self.family()).await?;
        let _gate = self.compaction_gate.read().await;
        if let Some(manager) = self.versions.load().as_ref() {
            // The transaction that will end these versions must know it wrote
            // here (its commit syncs this table); a committed one is done.
            for id in [xmin, xmax] {
                if id != NO_TX && id != FROZEN_TX && manager.outcome(id) == crate::core::mvcc::TxOutcome::InProgress {
                    manager.mark_wrote(id);
                }
            }
        }
        let _id = d.ids.reserve_insert_id().await;
        let (record_pos, mut pointer) = RowPointer::write_row_with_pointer_record_pos_compressed(
            d.io_pointers.clone(),
            d.io_rows.clone(),
            &d.ids.last_row_id,
            &d.len,
            #[cfg(feature = "enable_long_row")]
            0u32,
            &row_write,
            // The columns that store their values compressed (`core::compression`).
            &self.schema.compression,
            None,
            // Appended, in the order read: a fresh file set has no free space.
            None,
            None,
            xmin,
        )
        .await
        .map_err(std::io::Error::from)?;
        if xmax != NO_TX {
            pointer
                .delete(d.io_pointers.clone(), record_pos, None, xmax)
                .await
                .map_err(std::io::Error::from)?;
        } else {
            d.vacuum_stats.note_inserted(xmin, 1);
        }

        let slot = record_pos / ROW_POINTER_RECORD_LEN as u64;
        if let Some(filters) = d.filters.as_ref() {
            filters.on_insert(Proof::from(&ticket), slot, &row_write);
        }
        if let Some(indexes) = d.indexes.as_ref() {
            indexes.on_insert(Proof::from(&ticket), slot, &row_write);
        }
        self.invalidate_query_caches();
        Ok(())
    }

    /// Queries outside any transaction. On a versioned table this still takes a
    /// snapshot — other transactions may be in flight, and their uncommitted
    /// rows must stay hidden.
    pub async fn query_row(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
    ) -> Result<Vec<Row>> {
        self.row_reads()?;
        self.data()?;
        self.query_row_in_txn(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            FROZEN_TX,
        )
        .await
    }

    /// Queries through `reader`'s snapshot, so it sees its own uncommitted
    /// writes and nobody else's.
    /// How many rows match, for a plan that wants nothing but the count.
    ///
    /// Additive alongside [`Self::query_row_in_txn`] rather than a mode on it:
    /// the two return different things and share only their preamble. See
    /// [`crate::core::rql::aggregate::is_row_count_only`] for which plans may
    /// use it.
    ///
    /// No `limit` and no `order_by` are taken. Both belong to the aggregated
    /// output rather than to its input, so there is nothing here for them to
    /// mean — and the scan-ceiling machinery `query_row_with_visibility` runs
    /// exists to bound an ordered scan, which this never is.
    pub async fn count_rows_in_txn(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        reader: TxId,
    ) -> Result<u64> {
        self.row_reads()?;
        self.data()?;
        let visibility = self.read_visibility_for(reader);
        self.count_rows_with_visibility(query, schema_fields, query_row_fetch, visibility, true)
            .await
    }

    /// [`Self::count_rows_in_txn`] under a rule the caller took, so a
    /// statement reading several partitions sees them all through one
    /// snapshot (§4.4, §8). `cache == false` neither reads nor fills the
    /// query cache.
    pub async fn count_rows_with_visibility(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        visibility: Visibility,
        cache: bool,
    ) -> Result<u64> {
        self.row_reads()?;
        let d = self.data()?;

        // The same two guards the row path takes, for the same reason:
        // reclamation may not hand out an extent while a pointer into it is
        // still in play, even though this path never dereferences one.
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();

        // (Boxed here and below: held inline it would be part of every
        // read's future.)
        #[cfg(feature = "columnar")]
        if let Some(seen) = self.column_only_scan(&visibility) {
            return Box::pin(crate::core::columnar::store::scan::count(self, query, schema_fields, &query_row_fetch, &seen)).await;
        }

        let generation = self.cache_generation();
        let cache_generation = (cache && self.caches_queries()).then(|| cache_generation_for(&visibility, generation)).flatten();
        let base_candidates = self.candidates_unless_cached(d, query, None, cache_generation, false).await;

        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .unwrap();
        iterator.set_candidates(base_candidates);

        self.concurrent_processor
            .process_count(
                &self.cache_scope,
                query,
                query_row_fetch,
                schema_fields,
                d.io_rows.clone(),
                &mut iterator,
                cache_generation,
                visibility,
            )
            .await
    }

    pub async fn query_row_in_txn(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        reader: TxId,
    ) -> Result<Vec<Row>> {
        self.row_reads()?;
        self.data()?;
        let visibility = self.read_visibility_for(reader);
        self.query_row_with_visibility(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            visibility,
        )
        .await
    }

    /// Queries under an explicit rule for which row versions count.
    ///
    /// The entry point the two transaction-scoped readers share. It exists so
    /// a caller can read as of *now* on behalf of a transaction that has
    /// pinned an older snapshot — `visibility_now_for` — which a table rewrite
    /// needs and an ordinary query must never do.
    pub async fn query_row_with_visibility(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        visibility: Visibility,
    ) -> Result<Vec<Row>> {
        self.row_reads()?;
        self.data()?;
        self.query_row_with_visibility_cached(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            visibility,
            true,
        )
        .await
    }

    /// [`Self::query_row_with_visibility`], saying whether the scan may read
    /// and fill the query cache. A fan-out over many partitions passes
    /// `false`, so it cannot flush the cache (§8).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn query_row_with_visibility_cached(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        visibility: Visibility,
        cache: bool,
    ) -> Result<Vec<Row>> {
        self.row_reads()?;
        let d = self.data()?;
        // Implementation for querying a row from the table

        info!("Querying row");

        // Held for the whole query, worker fetches included: reclamation may
        // not hand out an extent while a pointer into it is still in play.
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();

        #[cfg(feature = "columnar")]
        if let Some(seen) = self.column_only_scan(&visibility) {
            return Box::pin(crate::core::columnar::store::scan::rows(
                self,
                query,
                schema_fields,
                query_row_fetch,
                requested_row_fetch,
                limit,
                order_by,
                &seen,
            ))
            .await;
        }

        // Read before the scan, so a mutation that commits while it runs leaves
        // this query's cache entry stamped with a generation nobody will match.
        let generation = self.cache_generation();
        let cache_generation = (cache && self.caches_queries() && !crate::core::vector::proposed_in_scope()).then(|| cache_generation_for(&visibility, generation)).flatten();

        // Read from an index in the statement's order when one holds it
        // (`ordered_window_rows`). Boxed: taken by few statements, and held
        // inline it would be part of every read's future.
        let mut known = None;
        if order_by.is_some() && limit.is_some() {
            match Box::pin(self.ordered_window_rows(
                d,
                query,
                schema_fields,
                &query_row_fetch,
                &requested_row_fetch,
                limit,
                &order_by,
                &visibility,
            ))
            .await?
            {
                Ordered::Rows(rows) => return Ok(rows),
                Ordered::Candidates(candidates) => known = Some(candidates),
                Ordered::Declined => {}
            }
        }

        let base_candidates = match known {
            Some(candidates) => candidates,
            None => self.candidates_unless_cached(d, query, limit, cache_generation, order_by.is_some()).await,
        };
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;

        // `ORDER BY` on a column that already ascends with slot position does
        // not need the table ordered: the first `k` rows by slot *are* the
        // first `k` by value. So the scan is bounded to a leading run of slots
        // and only that much is sorted.
        //
        // Bounded by *position*, never by a count. The workers finish out of
        // order and `drain_rows` appends chunks as they arrive, so stopping
        // after `k` rows have been collected could return slots 0–50 and
        // 1500–1650 rather than the first 200 — the right number of rows and
        // the wrong ones.
        let mut ceiling = self.monotonic_scan_ceiling(d, &order_by, limit, n_slots).await;

        let rows = loop {
            let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
                .await
                .unwrap();
            iterator.set_in_order(order_by.is_none() && crate::core::rql::cte::keeps_order(&self.schema.name));
            iterator.set_candidates(match ceiling {
                Some(upto) => {
                    let mut mask = CandidateBitmap::leading(n_slots, upto);
                    if let Some(base) = base_candidates.as_ref() {
                        mask.intersect(base);
                    }
                    Some(Arc::new(mask))
                }
                None => base_candidates.clone(),
            });

            let rows = self
                .concurrent_processor
                .process(
                    &self.cache_scope,
                    query,
                    query_row_fetch.clone(),
                    requested_row_fetch.clone(),
                    schema_fields,
                    d.io_rows.clone(),
                    &mut iterator,
                    limit,
                    order_by.clone(),
                    cache_generation,
                    visibility.clone(),
                )
                .await?;

            // Short of the limit with slots still unexamined means the ceiling
            // cut the answer, not the data: deleted or invisible rows in the
            // leading run leave fewer live ones than it holds slots. Widen and
            // retry rather than return a short page, which would look exactly
            // like the end of the table.
            match ceiling {
                Some(upto) if upto < n_slots && limit.is_some_and(|k| (rows.len() as u64) < k) => {
                    ceiling = Some(upto.saturating_mul(2).min(n_slots));
                    continue;
                }
                _ => break rows,
            }
        };

        // The limit is logged beside the count because the two together are the
        // whole diagnosis. A count alone cannot distinguish "no limit was
        // parsed" from "the limit was applied and the table really is that
        // small" from "this line belongs to a different statement" — a
        // distinction that cost a round trip to a production log to guess at.
        info!(
            "Query executed, returning {} rows (limit={:?})",
            rows.len(),
            limit
        );

        return Ok(rows);
    }

    /// Bytes-mode counterpart of `query_row`. Workers serialize matched rows
    /// to wire bytes inline; the result is ready for the response with no
    /// extra `rows_into_vec` pass. Used by the SELECT executor hot path.
    pub async fn query_row_bytes(
        &self,
        query: &str,
        schema_fields: &Vec<SchemaField>,
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
    ) -> Result<Vec<u8>> {
        self.row_reads()?;
        self.data()?;
        self.query_row_bytes_in_txn(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            FROZEN_TX,
        )
        .await
    }

    /// Bytes-mode counterpart of [`Table::query_row_in_txn`].
    pub async fn query_row_bytes_in_txn(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        reader: TxId,
    ) -> Result<Vec<u8>> {
        self.row_reads()?;
        self.data()?;
        self.query_row_bytes_reporting_in_txn(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            reader,
        )
        .await
        .map(|(bytes, _)| bytes)
    }

    /// [`Table::query_row_bytes_in_txn`], also saying whether any row may hold
    /// columns beyond `requested_row_fetch` (see
    /// `ConcurrentProcessor::process_into_bytes`). A caller that skips trimming
    /// on `false` must take the flag from here, never work it out from the
    /// parse: only the scan knows which fetch it emitted.
    pub async fn query_row_bytes_reporting_in_txn(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        reader: TxId,
    ) -> Result<(Vec<u8>, bool)> {
        self.row_reads()?;
        self.data()?;
        self.query_row_bytes_reporting(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            reader,
            None,
            true,
        )
        .await
    }

    /// [`Table::query_row_bytes_in_txn`] under a snapshot the caller took.
    ///
    /// For a statement reading several relations, which must read them all
    /// as of one moment: a join that took a snapshot per relation could show
    /// one table from before a transaction committed and another from after.
    /// `cache: false` skips the query cache, for a fan-out read whose pieces
    /// are not worth an entry each.
    pub async fn query_row_bytes_with_visibility(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        visibility: Visibility,
        cache: bool,
    ) -> Result<Vec<u8>> {
        self.row_reads()?;
        self.data()?;
        self.query_row_bytes_reporting(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            FROZEN_TX,
            Some(visibility),
            cache,
        )
        .await
        .map(|(bytes, _)| bytes)
    }

    /// The rows matching `query` among those whose `key_column` holds one of
    /// `keys`, read through an index over that column: for a join, whose
    /// scanned relation names the only keys this one's rows can pair on.
    /// `Ok(None)` when no index lists those rows in few enough to be worth
    /// it, and the caller scans by `query` alone.
    ///
    /// `visibility` is the caller's, taken before this is called, as every
    /// reader of an index must take it (`index_candidates`). The keys only
    /// choose which rows are read: each is tested against `query` as any
    /// scanned row is, and a row whose key is not among `keys` is one the
    /// join would have dropped. The query cache is neither read nor filled.
    #[allow(clippy::too_many_arguments)]
    pub async fn query_row_bytes_among_keys(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        key_column: &str,
        keys: &[i128],
        visibility: Visibility,
    ) -> Result<Option<Vec<u8>>> {
        self.row_reads()?;
        let d = self.data()?;
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() {
            return Ok(None);
        }
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();
        let Some(by_keys) = self.join_key_candidates(d, key_column, keys).await else {
            return Ok(None);
        };
        // A long list is narrowed by the clause's own candidates, where an
        // index or the filter gives any; a shorter one is read as it is:
        // working those out (a tenth of an index read and sorted, for
        // `kind = 3`) costs more than the fetches it saves.
        let candidates = if by_keys.count() <= KEY_LIST_TAKEN_AS_IS || query.trim().is_empty() {
            by_keys
        } else {
            match self.candidates_for(d, query, None).await {
                Some(own) if own.n_slots() >= by_keys.n_slots() => {
                    let mut both = (*by_keys).clone();
                    both.intersect(&own);
                    Arc::new(both)
                }
                _ => by_keys,
            }
        };
        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await.unwrap();
        iterator.set_candidates(Some(candidates));
        let (bytes, _) = self
            .concurrent_processor
            .process_into_bytes(
                &self.cache_scope,
                query,
                query_row_fetch,
                requested_row_fetch,
                schema_fields,
                d.io_rows.clone(),
                &mut iterator,
                None,
                None,
                None,
                visibility,
            )
            .await?;
        Ok(Some(bytes))
    }

    /// The slots an index lists under any of `keys` in `key_column`, or
    /// `None` when no index over the column answers, or the keys are too
    /// many beside the table for a list of slots to beat a scan.
    async fn join_key_candidates(&self, d: &TableData<S>, key_column: &str, keys: &[i128]) -> Option<Arc<CandidateBitmap>> {
        let indexes = d.indexes.as_ref().filter(|i| i.is_ready())?;
        let field = self.schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(key_column))?;
        let column = field.write_order as u32;
        if !indexes.covers(column) {
            return None;
        }
        // Sampled before the index is asked, as in `index_candidates`.
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let cap = crate::core::index::candidate_cap(n_slots);
        if keys.len() > cap {
            return None;
        }
        // Each key as the column stores it. One the column's type cannot
        // hold is in no row.
        let stored = |key: i128| -> Option<Vec<u8>> {
            Some(match field.db_type {
                DbType::I8 => i8::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::I16 => i16::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::I32 => i32::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::I64 => i64::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::U8 => u8::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::U16 => u16::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::U32 => u32::try_from(key).ok()?.to_le_bytes().to_vec(),
                DbType::U64 => u64::try_from(key).ok()?.to_le_bytes().to_vec(),
                _ => return None,
            })
        };
        let integer = matches!(
            field.db_type,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
        );
        if !integer {
            return None;
        }
        let any: Vec<sarg::MaskExpr> = keys
            .iter()
            .filter_map(|key| stored(*key))
            .map(|value| sarg::MaskExpr::Pred(sarg::SargPredicate { write_order: column, op: crate::core::filter::SargOp::Eq, value }))
            .collect();
        let mut slots = match any.len() {
            0 => Vec::new(),
            _ => indexes.plan(&sarg::MaskExpr::Or(any), &self.schema.fields, cap)?,
        };
        slots.retain(|s| *s < n_slots);
        Some(Arc::new(CandidateBitmap::sparse(slots, n_slots)))
    }

    /// [`Self::query_row_bytes_with_visibility`], also reporting over-fetch
    /// as [`Self::query_row_bytes_reporting_in_txn`] does.
    #[allow(clippy::too_many_arguments)]
    pub async fn query_row_bytes_reporting_with_visibility(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        visibility: Visibility,
        cache: bool,
    ) -> Result<(Vec<u8>, bool)> {
        self.row_reads()?;
        self.data()?;
        self.query_row_bytes_reporting(
            query,
            schema_fields,
            query_row_fetch,
            requested_row_fetch,
            limit,
            order_by,
            FROZEN_TX,
            Some(visibility),
            cache,
        )
        .await
    }

    /// [`Self::query_row_bytes_unshaped`], and the rows as the statement's
    /// shape leaves them when one is in scope for this read (`row::shaped`):
    /// written so by the scan where it writes rows from the file's bytes,
    /// and by one pass here for every other way the rows were read.
    #[allow(clippy::too_many_arguments)]
    async fn query_row_bytes_reporting(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        reader: TxId,
        visibility: Option<Visibility>,
        cache: bool,
    ) -> Result<(Vec<u8>, bool)> {
        self.data()?;
        let shape = crate::core::row::shaped::current_for(
            &self.schema.name,
            query,
            requested_row_fetch.columns_fetching_data.len(),
        );
        let Some(shape) = shape else {
            return self
                .query_row_bytes_unshaped(query, schema_fields, query_row_fetch, requested_row_fetch, limit, order_by, reader, visibility, cache)
                .await;
        };
        shape.scan_starts();
        shape.arm(true);
        let read = self
            .query_row_bytes_unshaped(query, schema_fields, query_row_fetch, requested_row_fetch, limit, order_by, reader, visibility, cache)
            .await;
        shape.arm(false);
        let (bytes, _) = read?;
        let bytes = if shape.shaped_by_scan() {
            bytes
        } else {
            let mut out = Vec::with_capacity(bytes.len());
            for row in crate::core::row::row::serialized_rows(&bytes) {
                crate::core::row::row::extend_retyped(row?, &shape.null_flags, shape.visible, shape.always_trim, &mut out)?;
            }
            out
        };
        shape.set_applied();
        crate::core::row::shaped::SHAPED.fetch_add(1, AtomicOrdering::Relaxed);
        Ok((bytes, false))
    }

    /// The one bytes-mode read: as `reader`, whose snapshot is taken once the
    /// read holds its guards, or under `visibility` when the caller took one.
    #[allow(clippy::too_many_arguments)]
    async fn query_row_bytes_unshaped(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        requested_row_fetch: RowFetch,
        limit: Option<u64>,
        order_by: Option<String>,
        reader: TxId,
        visibility: Option<Visibility>,
        cache: bool,
    ) -> Result<(Vec<u8>, bool)> {
        let d = self.data()?;
        info!("Querying row (bytes mode)");

        let _gate = self.compaction_gate.read().await;
        let _told = crate::core::row::row_stream::scan_holds(&self.compaction_gate);
        let _read = d.read_guard();

        // The SNAPSHOT is taken first, then the generation — that order is
        // load-bearing, and the row-mode path already had it by construction.
        //
        // A cached entry holds the pointers that matched the *predicate* at
        // the generation it was stamped with, and `query_cache::lookup` serves
        // it to any reader presenting that same generation. Reading the
        // generation first left a window: a write committing between the two
        // lines is visible to this snapshot but its new row version was never
        // in the cached set, while every older version the set does hold has
        // just been retired by that same committed write — so all of them are
        // invisible and the query returns NOTHING for a row that plainly
        // exists. Taking the snapshot first closes it: anything the snapshot
        // can see committed before the generation was read, so its pointer is
        // in the set, or the entry has been retired and the scan runs for
        // real. Still read before the scan, so an entry this query stamps is
        // retired by a mutation that lands while it runs.
        let visibility = visibility.unwrap_or_else(|| self.read_visibility_for(reader));
        #[cfg(feature = "columnar")]
        if let Some(seen) = self.column_only_scan(&visibility) {
            return Box::pin(crate::core::columnar::store::scan::bytes(
                self,
                query,
                schema_fields,
                query_row_fetch,
                requested_row_fetch,
                limit,
                order_by,
                &seen,
            ))
            .await;
        }
        let generation = self.cache_generation();
        let cache_generation = cache_generation_for(&visibility, generation).filter(|_| cache && self.caches_queries() && !crate::core::vector::proposed_in_scope());

        // As the row-mode read: `ORDER BY … LIMIT` from an index in order.
        // An ordered read is row mode's either way (`process_into_bytes`),
        // serialized at the end, and may hold more than the requested columns.
        let mut known = None;
        if order_by.is_some() && limit.is_some() {
            match Box::pin(self.ordered_window_rows(
                d,
                query,
                schema_fields,
                &query_row_fetch,
                &requested_row_fetch,
                limit,
                &order_by,
                &visibility,
            ))
            .await?
            {
                Ordered::Rows(rows) => return Ok((crate::core::row::row::rows_into_vec(rows), true)),
                Ordered::Candidates(candidates) => known = Some(candidates),
                Ordered::Declined => {}
            }
        }

        // A learned point read whose clause is its key's equalities and
        // nothing else: the few rows the key finds are checked by their key
        // cells and written out here, with no scan set up for them
        // (`point_rows`). Anything it declines is read as before, from the
        // candidates it already has.
        if known.is_none()
            && order_by.is_none()
            && limit != Some(0)
            && point_rows_on()
            && let Some(key) = crate::core::row::point_key::current()
            && key.exact
            && *key.table == *self.schema.name
            && *key.where_clause == *query
        {
            let levels: SmallVec<[(u32, DbType, &[u8]); 3]> =
                key.levels.iter().map(|(wo, t, bytes)| (*wo, t.clone(), bytes.as_slice())).collect();
            let names: SmallVec<[&str; 3]> = key.names.iter().map(|n| &**n).collect();
            if let Some(found) = self.key_candidates(d, &levels, &names).await {
                crate::core::row::point_key::HITS.fetch_add(1, AtomicOrdering::Relaxed);
                #[cfg(test)]
                snapshot_order_tests::candidates_built(&self.schema.name).await;
                if let Some(bytes) = self
                    .point_rows(d, &levels, &names, &found, &query_row_fetch, &requested_row_fetch, limit, &visibility)
                    .await?
                {
                    POINT_ROWS.fetch_add(1, AtomicOrdering::Relaxed);
                    return Ok((bytes, false));
                }
                known = Some(Some(found));
            }
        }

        let candidates = match known {
            Some(candidates) => candidates,
            None => self.candidates_unless_cached(d, query, limit, cache_generation, order_by.is_some()).await,
        };

        // `LIMIT n` with no order asks for any `n` rows the clause admits.
        // Handed every candidate an index names (a store's thousand rows
        // for `WHERE store = $1 LIMIT 1`), the scan's workers each read a
        // batch of them before any sees the limit reached: 600k server
        // instructions to return one row. The candidates are a list in slot
        // order, so the scan is handed its lowest slots first, enough for a
        // few times the limit, and the rest only when those did not hold
        // `n` rows. What it finds there is what a scan in slot order finds
        // first. Slots appended since the list was made are candidates of
        // every round, as of any scan. Not through the query cache: a
        // round's rows are a prefix only once it holds `n` of them.
        if order_by.is_none()
            && limit_windows_on()
            && let Some(wanted) = limit.filter(|l| *l > 0)
            && let Some(listed) = candidates.as_ref()
            && let Some(slots) = listed.sparse_slots()
        {
            let n_slots = listed.n_slots();
            let mut take = (wanted as usize).saturating_mul(4).max(LIMIT_WINDOW);
            while take < slots.len() {
                let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await.unwrap();
                iterator.set_candidates(Some(Arc::new(CandidateBitmap::sparse(slots[..take].to_vec(), n_slots))));
                let (bytes, overfetched) = self
                    .concurrent_processor
                    .process_into_bytes(
                        &self.cache_scope,
                        query,
                        query_row_fetch.clone(),
                        requested_row_fetch.clone(),
                        schema_fields,
                        d.io_rows.clone(),
                        &mut iterator,
                        limit,
                        None,
                        None,
                        visibility.clone(),
                    )
                    .await?;
                if crate::core::row::row::count_serialized_rows(&bytes) >= wanted {
                    LIMIT_WINDOWS.fetch_add(1, AtomicOrdering::Relaxed);
                    return Ok((bytes, overfetched));
                }
                take = take.saturating_mul(8);
            }
        }

        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .unwrap();
        iterator.set_in_order(order_by.is_none() && crate::core::rql::cte::keeps_order(&self.schema.name));
        iterator.set_candidates(candidates);

        let (bytes, overfetched) = self
            .concurrent_processor
            .process_into_bytes(
                &self.cache_scope,
                query,
                query_row_fetch,
                requested_row_fetch,
                schema_fields,
                d.io_rows.clone(),
                &mut iterator,
                limit,
                order_by,
                cache_generation,
                visibility,
            )
            .await?;

        info!(
            "Query executed, returning {} bytes (limit={:?})",
            bytes.len(),
            limit
        );
        Ok((bytes, overfetched))
    }

    /// The rows a full-key equality finds, serialized as `requested` asks,
    /// for a clause that is that equality and nothing else
    /// (`PointKey::exact`): what the scan answers for it, without the scan.
    ///
    /// Each candidate is taken as the scan takes it: a deleted slot and a
    /// version `visibility` does not admit are passed over before anything
    /// of theirs is read, and a row is kept only if its key cells hold the
    /// key's bytes, which for these columns is what the clause says (the
    /// candidates are a superset: an index entry can outlive the value it
    /// was made for). The rows are read through the same iterator a scan
    /// uses, so slots appended since the candidates were listed are looked
    /// at as a scan looks at them.
    ///
    /// `None` when it cannot say so for certain, and the scan answers: more
    /// than a few candidates, a key column the `WHERE` fetch does not hold,
    /// or one that can be NULL (its cell's bytes are then not its value).
    #[allow(clippy::too_many_arguments)]
    async fn point_rows(
        &self,
        d: &TableData<S>,
        levels: &[(u32, DbType, &[u8])],
        names: &[&str],
        found: &Arc<CandidateBitmap>,
        key_fetch: &RowFetch,
        requested: &RowFetch,
        limit: Option<u64>,
        visibility: &Visibility,
    ) -> Result<Option<Vec<u8>>> {
        if found.sparse_slots().is_none_or(|slots| slots.len() > POINT_ROWS_MAX) {
            return Ok(None);
        }
        let fields = &self.schema.fields;
        for ((wo, _, _), name) in levels.iter().zip(names) {
            if !key_fetch.columns_fetching_data.iter().any(|c| c.schema_id == u64::from(*wo))
                || crate::core::rql::nullable::flag_field(name, fields).is_some()
            {
                return Ok(None);
            }
        }
        let shape = crate::core::row::shaped::armed(requested.columns_fetching_data.len());
        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await.unwrap();
        iterator.set_candidates(Some(found.clone()));
        iterator.reset();
        let io_rows: &S = &d.io_rows;
        let mut out: Vec<u8> = Vec::new();
        let mut key_row = Row::default();
        let mut row = Row::default();
        let mut emitted = 0u64;
        let mut looked = 0usize;
        while let Some(pointer) = iterator.next_row_pointer().await? {
            if limit.is_some_and(|l| emitted >= l) {
                break;
            }
            // The slots appended since the candidates were listed: a few on
            // a table being written, and past that a scan's batches are the
            // better way to read them. Nothing was returned yet.
            looked += 1;
            if branches::unlikely(looked > POINT_ROWS_MAX * 8) {
                return Ok(None);
            }
            if pointer.deleted || !visibility.visible(pointer.deleted, pointer.xmin, pointer.xmax) {
                continue;
            }
            // Compared where the cells lie; fetched only when that cannot
            // be done (a compressed value, bytes not resident).
            let holds_key = match pointer.try_holds_key(io_rows, key_fetch, levels) {
                Some(holds) => holds,
                None => {
                    if let Err(e) = pointer.fetch_row_reuse_async(io_rows, key_fetch, &mut key_row).await {
                        // The scan reads it again, and answers for it.
                        error!("Failed to fetch query row for pointer {:?}: {}", pointer, e);
                        return Ok(None);
                    }
                    levels.iter().all(|(wo, _, bytes)| {
                        key_row.columns.iter().any(|c| c.schema_id == *wo && c.data.into_slice() == *bytes)
                    })
                }
            };
            if branches::unlikely(!holds_key) {
                continue;
            }
            if branches::unlikely(!pointer.try_serialize_shaped(io_rows, requested, shape.as_deref(), &mut out)) {
                if pointer.is_large() {
                    let statement = crate::core::cancel::current();
                    if Box::pin(pointer.room_to_read(io_rows, requested, statement.as_ref(), true)).await.is_err() {
                        return Ok(None);
                    }
                }
                if let Err(e) = pointer.fetch_row_reuse_async(io_rows, requested, &mut row).await {
                    error!("Failed to fetch requested row for pointer {:?}: kind={:?} err={}", pointer, e.kind(), e);
                    return Ok(None);
                }
                let mark = out.len();
                row.extend_serialized(&mut out);
                if let Some(shape) = shape.as_deref() {
                    let whole = out.split_off(mark);
                    crate::core::row::row::extend_retyped(&whole, &shape.null_flags, shape.visible, shape.always_trim, &mut out)?;
                }
            }
            emitted += 1;
        }
        if let Some(shape) = shape.as_deref() {
            shape.scan_shaped();
        }
        Ok(Some(out))
    }

    /// The rows a full-key equality on a unique index finds, written to
    /// `out` as `writer` writes them: [`Self::point_rows`] for a caller that
    /// is not a statement (`core::rql::express`), start to end on the
    /// calling thread, awaiting nothing and holding no lock it could wait
    /// for. `Some(rows written)`, or `None`, with `out` as long as it was,
    /// when it cannot answer for certain this way, and the statement path
    /// answers instead.
    ///
    /// The caller holds what a statement's ACCESS SHARE gives it
    /// (`TableLocks::express_enter`), so the instance is the name's and no
    /// DDL acts on it meanwhile. Everything else a read holds is taken
    /// here, in a scan's order: the compaction gate and the read ticket (one
    /// cell of this thread's, `ReaderRegistry::lane_enter`, never waited
    /// for), then the snapshot, then the candidates.
    ///
    /// The snapshot is one taken outside any transaction (`NO_TX`): the
    /// read is a statement of its own that wrote nothing, so no version is
    /// its own, and what it sees is what was committed when it was taken.
    /// It is registered like any other, so reclamation keeps what it sees
    /// until it is dropped.
    ///
    /// The candidates are a scan's for this key: the slots the index lists
    /// under it, and every slot appended since the table's length was
    /// sampled before the index was asked. Each is passed over if it is
    /// deleted or not visible, kept only if its key cells hold the key's
    /// bytes, and written from where it lies. A candidate that cannot be
    /// read where it lies (a staged append, a compressed value, an in-place
    /// write that keeps landing) makes the whole call `None`.
    pub(crate) fn express_point(
        &self,
        levels: &[(u32, DbType, &[u8])],
        key_fetch: &RowFetch,
        writer: &crate::core::row::row_pointer::RowWriter,
        limit: Option<u64>,
        out: &mut Vec<u8>,
    ) -> Option<u64> {
        let d = self.data().ok()?;
        // Nor is a column-only table read by its index, which knows the rows
        // of its row files alone.
        if self.schema.special.is_column_only() {
            return None;
        }
        // A table that checks each row it reads against its checksum reads
        // through its scan, which does.
        // With the scan-less read of a key switched off (`set_point_rows`)
        // the scan answers, here as in the executor.
        if levels.is_empty() || !point_rows_on() || self.gate.loads().loading() || d.row_verifier.is_some() {
            return None;
        }
        let indexes = d.indexes.as_ref().filter(|i| i.is_ready())?;
        let columns: SmallVec<[u32; 3]> = levels.iter().map(|(wo, _, _)| *wo).collect();
        let index = indexes.exact(&columns)?;
        if !index.decl.unique || index.decl.is_deleted || index.path.is_some() {
            return None;
        }
        // The key's bytes are compared as the cells' bytes: the index's own
        // column types say the cells are what the key was bound as.
        if index.columns.iter().any(|(wo, ty)| !levels.iter().any(|(w, t, _)| w == wo && t == ty)) {
            return None;
        }
        let key = index.key_of_values(|wo| levels.iter().find(|(w, _, _)| *w == wo).map(|(_, _, bytes)| *bytes))?;

        // The compaction gate and the read ticket in one: a cell of this
        // thread's, which a compaction waits on and reclamation reads
        // (`ReaderRegistry::lane_enter`).
        let _read = d.readers.lane_enter()?;
        // The snapshot: announced (`TransactionManager::lane_view`), or
        // when that cannot be had, registered as a statement's is.
        let versions = self.versions.load();
        let lane = versions.as_ref().and_then(|manager| manager.lane_view());
        let registered = match (&lane, versions.as_ref()) {
            (None, Some(_)) => Some(self.visibility_for(NO_TX)),
            _ => None,
        };
        let visible = |deleted: bool, xmin: TxId, xmax: TxId| match (&lane, &registered) {
            (Some(lane), _) => lane.visible(deleted, xmin, xmax),
            (None, Some(visibility)) => visibility.visible(deleted, xmin, xmax),
            // An unversioned table: every row that is not a tombstone.
            (None, None) => !deleted,
        };

        let io_pointers: &S = &d.io_pointers;
        let io_rows: &S = &d.io_rows;
        // The length before the index is asked, as `key_candidates` samples
        // it: a version appended since stays a candidate.
        // Lent whole: the count of what is lent is taken for the table's,
        // and a mapping that stops short of the file would leave out the
        // rows appended since it was made.
        let mut sampled = 0usize;
        let mut sample = |bytes: &[u8]| {
            sampled = bytes.len() / ROW_POINTER_RECORD_LEN;
            true
        };
        if !io_pointers.try_with_whole_resident(&mut sample)
            && !(io_pointers.refresh_resident() && io_pointers.try_with_whole_resident(&mut sample))
        {
            return None;
        }
        let mut listed: SmallVec<[u64; 8]> = SmallVec::new();
        if !index.point_slots(&key, &mut listed) || listed.len() > POINT_ROWS_MAX {
            return None;
        }

        // The candidates' records, decoded together under the pointers
        // file's in-place count: the listed slots below the sampled length,
        // then every slot from it to the length now.
        let mut pointers: SmallVec<[RowPointer; 2]> = SmallVec::new();
        let mut certain = true;
        let read = io_pointers.try_with_whole_resident(&mut |bytes: &[u8]| {
            pointers.clear();
            certain = true;
            let now = bytes.len() / ROW_POINTER_RECORD_LEN;
            if now < sampled || now - sampled > POINT_ROWS_MAX * 8 {
                certain = false;
                return true;
            }
            let record = |slot: usize| -> &[u8; ROW_POINTER_RECORD_LEN] {
                let at = slot * ROW_POINTER_RECORD_LEN;
                (&bytes[at..at + ROW_POINTER_RECORD_LEN]).try_into().expect("a record's length")
            };
            let mut seen: SmallVec<[u64; 8]> = SmallVec::new();
            for &slot in listed.iter() {
                if slot as usize >= sampled || seen.contains(&slot) {
                    continue;
                }
                seen.push(slot);
                let pointer = RowPointer::from_slice(record(slot as usize));
                if !pointer.deleted && visible(pointer.deleted, pointer.xmin, pointer.xmax) {
                    pointers.push(pointer);
                }
            }
            for slot in sampled..now {
                let pointer = RowPointer::from_slice(record(slot));
                if !pointer.deleted && visible(pointer.deleted, pointer.xmin, pointer.xmax) {
                    pointers.push(pointer);
                }
            }
            true
        });
        if !read || !certain {
            return None;
        }

        let mark = out.len();
        let mut emitted = 0u64;
        for pointer in pointers.iter() {
            if limit.is_some_and(|l| emitted >= l) {
                break;
            }
            // The key compared and the row written in one pass: the row
            // written is the one whose key was compared.
            let mut wrote = writer.try_write_keyed(pointer, io_rows, Some((key_fetch, levels)), out);
            // A row past the end of the rows file's mapping: once more,
            // if the mapping could be made again.
            if wrote.is_none() && io_rows.refresh_resident() {
                wrote = writer.try_write_keyed(pointer, io_rows, Some((key_fetch, levels)), out);
            }
            match wrote {
                Some(true) => emitted += 1,
                Some(false) => continue,
                None => {
                    out.truncate(mark);
                    return None;
                }
            }
        }
        POINT_ROWS.fetch_add(1, AtomicOrdering::Relaxed);
        Some(emitted)
    }

    /// The cells of the rows matching `query` as `reader` sees them, laid out
    /// as `layout` says: [`ConcurrentProcessor::process_columns`]. For an
    /// aggregate that reads its rows only as fixed-width cells; like
    /// [`Self::count_rows_in_txn`] it takes no limit and no ordering.
    pub async fn query_columns_in_txn(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        layout: std::sync::Arc<crate::core::processor::column_scan::CellLayout>,
        reader: TxId,
    ) -> Result<Vec<crate::core::processor::column_scan::ColumnChunk>> {
        self.row_reads()?;
        self.data()?;
        self.query_columns(query, schema_fields, query_row_fetch, layout, reader, None, true).await
    }

    /// [`Self::query_columns_in_txn`] under a rule the caller took, so a
    /// statement reading several partitions sees them all through one
    /// snapshot. `cache == false` neither reads nor fills the query cache.
    pub async fn query_columns_with_visibility(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        layout: std::sync::Arc<crate::core::processor::column_scan::CellLayout>,
        visibility: Visibility,
        cache: bool,
    ) -> Result<Vec<crate::core::processor::column_scan::ColumnChunk>> {
        self.row_reads()?;
        self.data()?;
        self.query_columns(query, schema_fields, query_row_fetch, layout, FROZEN_TX, Some(visibility), cache)
            .await
    }

    /// The one cell read: as `reader`, whose snapshot is taken once the read
    /// holds its guards, or under `visibility` when the caller took one.
    #[allow(clippy::too_many_arguments)]
    async fn query_columns(
        &self,
        query: &str,
        schema_fields: &[SchemaField],
        query_row_fetch: RowFetch,
        layout: std::sync::Arc<crate::core::processor::column_scan::CellLayout>,
        reader: TxId,
        visibility: Option<Visibility>,
        cache: bool,
    ) -> Result<Vec<crate::core::processor::column_scan::ColumnChunk>> {
        let d = self.data()?;

        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();

        // The snapshot first, then the generation: see
        // `query_row_bytes_reporting`, whose cache rule this shares.
        let visibility = visibility.unwrap_or_else(|| self.read_visibility_for(reader));
        #[cfg(feature = "columnar")]
        if let Some(seen) = self.column_only_scan(&visibility) {
            let scan = crate::core::columnar::store::scan::cells(self, query, schema_fields, query_row_fetch, layout, &seen);
            return Box::pin(scan).await;
        }
        let generation = self.cache_generation();
        let cache_generation = cache_generation_for(&visibility, generation).filter(|_| cache && self.caches_queries());

        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .unwrap();
        iterator.set_in_order(crate::core::rql::cte::keeps_order(&self.schema.name));
        iterator.set_candidates(self.candidates_unless_cached(d, query, None, cache_generation, false).await);

        self.concurrent_processor
            .process_columns(
                &self.cache_scope,
                query,
                query_row_fetch,
                layout,
                schema_fields,
                d.io_rows.clone(),
                &mut iterator,
                cache_generation,
                visibility,
            )
            .await
    }

    /// The schema field of a ledger table's hidden insert time.
    fn ledger_ts_field(&self) -> Result<&SchemaField> {
        self.schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name == crate::core::ledger_hooks::LEDGER_TS)
            .ok_or_else(|| {
                std::io::Error::other(format!(
                    "XX001: \"{}\" is a ledger table without its {} column",
                    self.schema.name,
                    crate::core::ledger_hooks::LEDGER_TS
                ))
            })
    }

    /// Stamps a new row of a ledger table with trusted time, over whatever
    /// the statement gave for the hidden column: a client cannot backdate a
    /// row to delete it early.
    fn ledger_stamp(&self, row_write: &mut RowWrite, written_by: TxId) -> Result<i64> {
        Self::ledger_needs_transaction(&self.schema, written_by)?;
        let order = self.ledger_ts_field()?.write_order as u32;
        let now = crate::core::ledger_hooks::trusted_now(&self.schema).map_err(std::io::Error::other)?;
        let Some(cell) = row_write.columns_writing_data.iter_mut().find(|c| c.write_order == order) else {
            return Err(std::io::Error::other(format!(
                "XX000: an insert into ledger table \"{}\" carried no {} cell",
                self.schema.name,
                crate::core::ledger_hooks::LEDGER_TS
            )));
        };
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(8);
        block.into_slice_mut().copy_from_slice(&now.to_le_bytes());
        cell.data = block;
        cell.size = 8;
        Ok(now)
    }

    /// A ledger table is written only inside a transaction: its chain entry
    /// is written when that commits (`ledger_hooks::prepare_commit`), and a
    /// write outside one never commits through there.
    fn ledger_needs_transaction(schema: &TableSchema, tx: TxId) -> Result<()> {
        if tx == FROZEN_TX {
            return Err(std::io::Error::other(format!(
                "0A000: \"{}\" is a ledger table and takes writes only inside a transaction",
                schema.name
            )));
        }
        Ok(())
    }

    /// Refuses deleting the row `pointer` addresses while the ledger policy
    /// holds it.
    async fn ledger_check_delete(&self, d: &TableData<S>, pointer: &RowPointer, deleted_by: TxId) -> Result<()> {
        Self::ledger_needs_transaction(&self.schema, deleted_by)?;
        let field = self.ledger_ts_field()?;
        let fetch = Self::build_fetch_for(&self.schema.fields, &[field.write_order as u32]);
        let mut row = Row::default();
        pointer.fetch_row_reuse_async(&*d.io_rows, &fetch, &mut row).await?;
        let inserted_at = row
            .columns
            .first()
            .and_then(|c| <[u8; 8]>::try_from(c.data.into_slice()).ok())
            .map(i64::from_le_bytes)
            .ok_or_else(|| {
                std::io::Error::other(format!(
                    "XX001: a row of ledger table \"{}\" has no readable insert time",
                    self.schema.name
                ))
            })?;
        crate::core::ledger_hooks::admit_row_delete(&self.schema, inserted_at).map_err(std::io::Error::other)?;
        crate::core::ledger_hooks::on_delete(&self.schema, deleted_by, inserted_at);
        Ok(())
    }

    /// Admits one row's update of a versioned ledger table and notes its new
    /// version for the chain.
    fn ledger_note_update(&self, row_write: &RowWrite, updates: &[ColumnWritePayload], written_by: TxId) -> Result<()> {
        Self::ledger_needs_transaction(&self.schema, written_by)?;
        let order = self.ledger_ts_field()?.write_order as u32;
        if updates.iter().any(|u| u.write_order == order) {
            return Err(std::io::Error::other(format!(
                "0A000: {} is a ledger row's identity and is never assigned",
                crate::core::ledger_hooks::LEDGER_TS
            )));
        }
        let ts = row_write
            .columns_writing_data
            .iter()
            .find(|c| c.write_order == order)
            .and_then(|c| <[u8; 8]>::try_from(c.data.into_slice()).ok())
            .map(i64::from_le_bytes)
            .ok_or_else(|| std::io::Error::other("XX001: a ledger row has no readable insert time"))?;
        crate::core::ledger_hooks::admit_row_update(&self.schema, ts).map_err(std::io::Error::other)?;
        let cells: Vec<(u32, &[u8])> =
            row_write.columns_writing_data.iter().map(|c| (c.write_order, c.data.into_slice())).collect();
        crate::core::ledger_hooks::on_update(&self.schema, written_by, ts, &cells);
        Ok(())
    }

    /// Every version of the row stamped `ts` still on disk, oldest first:
    /// `(xmin, xmax, stored cells by write order)`. For `SHOW LEDGER
    /// HISTORY` on a versioned ledger table, whose retired versions are never
    /// reclaimed.
    pub async fn ledger_versions(&self, ts: i64) -> Result<Vec<(u64, u64, Vec<(u32, Vec<u8>)>)>> {
        let d = self.data()?;
        let _gate = self.compaction_gate.read().await;
        let ts_order = self.ledger_ts_field()?.write_order as u32;
        let fetch = Self::build_full_row_fetch(&self.schema.fields);
        let mut iterator = RowPointerIterator::new(d.io_pointers.clone()).await?;
        let mut out = Vec::new();
        let mut row = Row::default();
        while let Some(pointer) = iterator.next_row_pointer().await? {
            if pointer.deleted {
                continue;
            }
            pointer.fetch_row_reuse_async(&*d.io_rows, &fetch, &mut row).await?;
            let cells: Vec<(u32, Vec<u8>)> =
                row.columns.iter().map(|c| (c.schema_id, c.data.into_slice().to_vec())).collect();
            let stamp = cells
                .iter()
                .find(|(o, _)| *o == ts_order)
                .and_then(|(_, b)| <[u8; 8]>::try_from(b.as_slice()).ok())
                .map(i64::from_le_bytes);
            if stamp == Some(ts) {
                out.push((pointer.xmin, pointer.xmax, cells));
            }
        }
        out.sort_by_key(|(xmin, _, _)| *xmin);
        Ok(out)
    }

    /// Every row of this ledger table `visibility` sees: its stamp and its
    /// stored cells by write order, for `VERIFY LEDGER` (`ledger_hooks`),
    /// which holds them against the chain as of the same moment
    /// (`database::ledger_moment`). With them, for a table that keeps its
    /// versions, `store`'s leaves of each one superseded or deleted by then.
    #[allow(clippy::type_complexity)]
    pub async fn ledger_rows(
        &self,
        store: &str,
        visibility: &Visibility,
    ) -> Result<(Vec<(i64, Vec<(u32, Vec<u8>)>)>, Vec<crate::core::ledger_hooks::RetiredVersion>)> {
        let d = self.data()?;
        let keeps_versions = crate::core::ledger_hooks::keeps_versions(&self.schema);
        let _gate = self.compaction_gate.read().await;
        let ts_order = self.ledger_ts_field()?.write_order as u32;
        let fetch = Self::build_full_row_fetch(&self.schema.fields);
        let mut iterator = RowPointerIterator::new(d.io_pointers.clone()).await?;
        let (mut out, mut retired) = (Vec::new(), Vec::new());
        let mut row = Row::default();
        while let Some(pointer) = iterator.next_row_pointer().await? {
            let current = visibility.visible(pointer.deleted, pointer.xmin, pointer.xmax);
            if !current && !(keeps_versions && visibility.visible(pointer.deleted, pointer.xmin, NO_TX)) {
                continue;
            }
            pointer.fetch_row_reuse_async(&*d.io_rows, &fetch, &mut row).await?;
            let cells: Vec<(u32, Vec<u8>)> =
                row.columns.iter().map(|c| (c.schema_id, c.data.into_slice().to_vec())).collect();
            let ts = cells
                .iter()
                .find(|(o, _)| *o == ts_order)
                .and_then(|(_, b)| <[u8; 8]>::try_from(b.as_slice()).ok())
                .map(i64::from_le_bytes)
                .unwrap_or(0);
            if current {
                out.push((ts, cells));
            } else {
                let cells: Vec<(u32, &[u8])> = cells.iter().map(|(o, b)| (*o, b.as_slice())).collect();
                retired.push((ts, pointer.xmin, crate::core::ledger_hooks::version_leaves(store, &self.schema, ts, &cells)));
            }
        }
        Ok((out, retired))
    }

    /// A fetch of just the columns named by write order, for the index build
    /// and for vacuum reading a reclaimed version's keys.
    pub(crate) fn build_fetch_for(schema_fields: &SmallVec<[SchemaField; 20]>, columns: &[u32]) -> RowFetch {
        let schema_calc = SchemaCalculator::default();
        let mut columns_fetching_data = smallvec::SmallVec::new();
        for field in schema_fields
            .iter()
            .filter(|f| !f.is_deleted && columns.contains(&(f.write_order as u32)))
            .sorted_by(|a, b| a.write_order.cmp(&b.write_order))
        {
            let offset = schema_calc.calculate_schema_offset(&field.name, schema_fields);
            columns_fetching_data.push(ColumnFetchingData {
                column_offset: offset.0,
                column_type: field.db_type.physical(),
                size: field.size,
                schema_id: offset.1,
            });
        }
        RowFetch {
            columns_fetching_data,
        }
    }

    pub(crate) fn build_full_row_fetch(schema_fields: &SmallVec<[SchemaField; 20]>) -> RowFetch {
        let schema_calc = SchemaCalculator::default();
        let mut columns_fetching_data = smallvec::SmallVec::new();
        for field in schema_fields
            .iter()
            .sorted_by(|a, b| a.write_order.cmp(&b.write_order))
        {
            let offset = schema_calc.calculate_schema_offset(&field.name, schema_fields);
            columns_fetching_data.push(ColumnFetchingData {
                column_offset: offset.0,
                column_type: field.db_type.physical(),
                size: field.size,
                schema_id: offset.1,
            });
        }
        RowFetch {
            columns_fetching_data,
        }
    }

    /// Deletes outside any transaction, tombstoning immediately.
    ///
    /// Correct only for an unversioned table. Once [`Table::enable_versioning`]
    /// has been called, use [`Table::delete_rows_in_txn`]: a tombstone tells
    /// reclamation the row predates versioning and may be reused, which is not
    /// true of a row an open snapshot can still see.
    pub async fn delete_rows(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        limit: Option<u64>,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Delete)?;
        self.delete_rows_in_txn(where_clause, query_row_fetch, limit, FROZEN_TX)
            .await
    }

    /// Deletes the rows `deleted_by` can see, stamping rather than tombstoning.
    pub async fn delete_rows_in_txn(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        limit: Option<u64>,
        deleted_by: TxId,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Delete)?;
        self.delete_rows_as_of(where_clause, query_row_fetch, limit, deleted_by, None, None)
            .await
    }

    /// [`Self::delete_rows_in_txn`], matching rows through `visibility` rather
    /// than a snapshot taken here.
    ///
    /// For a statement that has to know, before it deletes, exactly which rows
    /// it will delete: a `DELETE` of a parent table collects the keys it is
    /// removing to apply its foreign keys' actions, and that collection and
    /// this scan must see the same rows. Taken separately, a parent row
    /// committed between the two was deleted without its children ever being
    /// considered. One snapshot for the statement is also what PostgreSQL does.
    /// `collect`, when given, receives every deleted row as it was (all its
    /// columns), read under the same lock and snapshot as the delete itself:
    /// what `DELETE … RETURNING` reports. Read anywhere else, under another
    /// snapshot, it could name rows this statement did not delete.
    pub async fn delete_rows_as_of(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        limit: Option<u64>,
        deleted_by: TxId,
        visibility: Option<Visibility>,
        collect: Option<&mut WrittenRows>,
    ) -> Result<u64> {
        self.data()?;
        // A column-only table gives up all its rows or none: its row groups
        // as this statement's snapshot sees them, then the rows that wait in
        // its row files.
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() {
            if !where_clause.trim().is_empty() || limit.is_some() || collect.is_some() {
                return Err(column_only_refusal(&self.schema.name, "DELETE with RETURNING or a LIMIT,").into());
            }
            // (One snapshot for both, as in `delete_rows_routed`.)
            let seen = visibility.unwrap_or_else(|| self.target_visibility_under_lock(deleted_by));
            let groups = crate::core::columnar::store::drop_all(self, &seen, deleted_by).await?;
            let rows = self.delete_rows_stamping(where_clause, query_row_fetch, limit, deleted_by, Some(seen), collect).await?;
            return Ok(groups + rows);
        }
        self.delete_rows_stamping(where_clause, query_row_fetch, limit, deleted_by, visibility, collect).await
    }

    /// Deletes one of the rows `where_clause` finds that are written as
    /// `like` is, for an entry of a Raft group's log: of equal rows one is as
    /// good as another. How many went, none or one.
    #[cfg(feature = "sharding_raft")]
    pub(crate) async fn delete_row_like(
        &self,
        where_clause: &str,
        like: &crate::core::row::identifying_key::RowAsWritten,
        deleted_by: TxId,
        visibility: Option<Visibility>,
    ) -> Result<u64> {
        self.data()?;
        let fetch = Self::build_full_row_fetch(&self.schema.fields);
        self.delete_rows_locked(where_clause, fetch, None, deleted_by, visibility, None, None, None, Some(like), None)
            .await
            .map(|n| n.unwrap_or_default())
    }

    /// Whether `n` rows are found sooner one by one than by a look through
    /// the whole table, one of them being one that `clause` finds: a look
    /// through the slots the indexes and filters name for each, and what
    /// asking them costs.
    #[cfg(feature = "sharding_raft")]
    pub(crate) async fn sooner_one_by_one(&self, n: usize, clause: &str) -> Result<bool> {
        let d = self.data()?;
        let _gate = self.compaction_gate.read().await;
        let slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let looked_at = match self.candidates_for(d, clause, None).await {
            Some(c) if c.is_nothing() => 0,
            Some(c) => c.count() + slots.saturating_sub(c.n_slots()),
            None => slots,
        };
        Ok((n as u64).saturating_mul(looked_at + slots / 256 + 64) < slots)
    }

    /// Deletes the rows `alike` names, all in one look through the table, for
    /// an entry of a Raft group's log. How many went; the others are not
    /// here.
    ///
    /// The look takes no lock a writer waits for. The rows it finds are
    /// deleted by their ids, under the locks of any DELETE.
    #[cfg(feature = "sharding_raft")]
    pub(crate) async fn delete_rows_alike(
        &self,
        alike: &mut crate::core::shard::alike::Alike<'_>,
        deleted_by: TxId,
    ) -> Result<u64> {
        let d = self.data()?;
        const SLOTS_AT_ONCE: u64 = 4096;
        let visibility = self.target_visibility_under_lock(deleted_by);
        let fetch = Self::build_full_row_fetch(&self.schema.fields);
        // (An UPDATE keeps a row's id: a version is told by who wrote it too.)
        let mut found: std::collections::HashSet<(u64, TxId)> = std::collections::HashSet::new();
        let within = {
            let _gate = self.compaction_gate.read().await;
            let _read = d.read_guard();
            let mut slots = Vec::new();
            let mut row = Row::default();
            let end = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
            let mut at = 0;
            while at < end && alike.left() > 0 {
                crate::core::cancel::step().await.map_err(|e| std::io::Error::other(e.as_str()))?;
                let n = (end - at).min(SLOTS_AT_ONCE);
                let mut bytes = vec![0u8; n as usize * ROW_POINTER_RECORD_LEN];
                d.io_pointers.read_data_into_buffer(&mut (at * ROW_POINTER_RECORD_LEN as u64), &mut bytes).await?;
                for (i, record) in bytes.chunks_exact(ROW_POINTER_RECORD_LEN).enumerate() {
                    if alike.left() == 0 {
                        break;
                    }
                    let p = RowPointer::from_slice(record.try_into().expect("one record"));
                    if !visibility.visible(p.deleted, p.xmin, p.xmax) {
                        continue;
                    }
                    p.fetch_row_reuse_async(&*d.io_rows, &fetch, &mut row).await?;
                    if alike.take(&row) {
                        found.insert((p.row_id(), p.xmin));
                        slots.push(at + i as u64);
                    }
                }
                at += n;
            }
            Within::at(slots, end, self.renumbered.load(AtomicOrdering::Acquire))
        };
        if found.is_empty() {
            return Ok(0);
        }
        let these = |p: &RowPointer| found.contains(&(p.row_id(), p.xmin));
        self.delete_rows_locked("", fetch, None, deleted_by, Some(visibility), None, None, Some(&these), None, Some(&within))
            .await
            .map(|n| n.unwrap_or_default())
    }

    /// [`Self::delete_rows_as_of`] of the rows in the row files.
    async fn delete_rows_stamping(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        limit: Option<u64>,
        deleted_by: TxId,
        visibility: Option<Visibility>,
        mut collect: Option<&mut WrittenRows>,
    ) -> Result<u64> {
        self.data()?;
        // A statement naming its row by a unique key tries the point path
        // first, as an UPDATE does (`update_rows_body`): the write lock
        // shared and its key's stripe, so deletes of different keys run side
        // by side and their commits share a sync. Held exclusively, the write
        // lock was kept across the statement's sync, and deletes by key ran
        // one at a time however many connections sent them. It falls back
        // here, having stamped nothing, only when another key of the row it
        // found is on a stripe it could not take in order.
        if point_deletes_on()
            && let Some(stripe) = self.point_update_stripe(where_clause, &[], &[])
        {
            if let Some(n) = self
                .delete_rows_locked(
                    where_clause,
                    query_row_fetch.clone(),
                    limit,
                    deleted_by,
                    visibility.clone(),
                    Some(stripe),
                    collect.as_deref_mut(),
                    None,
                    None,
                    None,
                )
                .await?
            {
                POINT_DELETES.fetch_add(1, AtomicOrdering::Relaxed);
                return Ok(n);
            }
            // The point path stamped nothing; neither may it have reported any.
            if let Some(collect) = collect.as_deref_mut() {
                collect.clear();
            }
        }
        self.delete_rows_locked(where_clause, query_row_fetch, limit, deleted_by, visibility, None, collect, None, None, None)
            .await
            .map(|n| n.unwrap_or_default())
    }

    /// The body of [`Self::delete_rows_as_of`], under the locks `point`
    /// chooses, exactly as [`Self::update_rows_locked`] takes them: with
    /// `Some(stripe)`, the write lock shared and that key's stripe, then the
    /// stripes of the found row's other keys; with `None`, the write lock
    /// exclusively. `Ok(None)` when a point delete gave up before stamping.
    ///
    /// A delete does to a row's version what an update does to the version
    /// it replaces (it stamps it), and nothing else, so the rule that makes a
    /// point update's scan valid makes this one's: from the scan to the
    /// stamp, every other writer of a row it can match needs a stripe it
    /// holds, or the write lock exclusively.
    ///
    /// `among`: of the rows found, only those with an id it holds. `like`:
    /// only the first that is written as it is. `within`: the slots they are
    /// in, if that is known.
    #[allow(clippy::too_many_arguments)]
    async fn delete_rows_locked(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        limit: Option<u64>,
        deleted_by: TxId,
        visibility: Option<Visibility>,
        point: Option<usize>,
        mut collect: Option<&mut WrittenRows>,
        among: Option<&(dyn Fn(&RowPointer) -> bool + Send + Sync)>,
        like: Option<&crate::core::row::identifying_key::RowAsWritten>,
        within: Option<&Within>,
    ) -> Result<Option<u64>> {
        let d = self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Delete)?;
        // A change outside any transaction leaves no stamp to find it by.
        #[cfg(feature = "columnar")]
        if deleted_by == FROZEN_TX {
            crate::core::columnar::store::unfreeze(self).await?;
        }
        info!("Deleting rows");
        crate::core::shard_hooks::check_stamp(
            d.guard.as_ref().and_then(|g| g.stamped_range()),
            crate::core::shard_hooks::StampOp::Delete,
            &self.schema.name,
        )?;

        self.note_write(deleted_by);

        // Taken at the statement's entry, before the gate and the write lock
        // (§2 lock order), so a DELETE that matches nothing still takes one.
        let _watch = self.enter_write().await?;
        let ticket = gate::ticket(&self.gate, self.family()).await?;
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();

        // Taken *before* the scan, not between the scan and the rewrite.
        //
        // Scanning outside the lock and re-reading each record under it is not
        // enough. An `UPDATE` that relocates a row tombstones its record and
        // appends the replacement past the end this scan snapshotted, so the
        // scan sees only a tombstone and matches nothing at all — there is no
        // record left for a re-read to correct. The row is then neither deleted
        // nor reported, which is the one outcome a statement must never have.
        //
        // So `DELETE` and `UPDATE` serialize against each other outright. They
        // already serialized for their rewrites; this extends it over the scan,
        // which is the expensive half. `SELECT` and `INSERT` are unaffected —
        // neither rewrites an existing record, and neither takes this lock.
        // A point delete takes its key's stripe instead, which every writer
        // of a row it could match takes too (see `write_lock`).
        let (_write_exclusive, _write_shared) = match point {
            Some(_) => (None, Some(self.write_lock.read().await)),
            None => (Some(self.write_lock.write().await), None),
        };
        let point_keys = match point {
            Some(stripe) => Some(self.unique_lock.lock(&[stripe]).await),
            None => None,
        };

        // The snapshot is taken BEFORE the candidates are built, as every read
        // path takes it. A writer appends its version, then indexes it, then
        // commits; candidates built first could sample a length that includes
        // the new slot, ask the index before its entry lands and leave the slot
        // out, and a snapshot taken after that could then see the committed
        // row: a visible matching row silently not deleted. Taken first, the
        // snapshot either predates the commit, so the row is invisible and
        // leaving it out is right, or follows it, so its entry landed first.
        let visibility = visibility.unwrap_or_else(|| self.target_visibility_under_lock(deleted_by));

        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .unwrap();
        iterator.set_candidates(self.candidates_of_write(d, within, where_clause, limit).await);

        let matches = self
            .concurrent_processor
            .process_row_pointers(
                &self.cache_scope,
                where_clause,
                query_row_fetch,
                &self.schema.fields,
                d.io_rows.clone(),
                &mut iterator,
                limit,
                // A statement may only remove rows it can see. Without this a
                // DELETE would match another transaction's uncommitted rows.
                visibility,
            )
            .await?;

        // A point delete needs the stripes of the found row's other keys
        // too, for the reason a point update does (`update_rows_locked`): a
        // point statement through another key of the same row holds only
        // that key's stripe, and both would stamp the one version.
        let _point_keys = match point_keys {
            None => None,
            Some(mut keys) => {
                let constraints = self.schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted).count()
                    + self.schema.unique_keys.len();
                if constraints > 1 {
                    let full_fetch = Self::build_full_row_fetch(&self.schema.fields);
                    let mut more: SmallVec<[usize; 8]> = SmallVec::new();
                    let mut row = Row::default();
                    for pwo in matches.iter().filter(|m| !m.pointer.deleted) {
                        if pwo.pointer.fetch_row_reuse_async(&*d.io_rows, &full_fetch, &mut row).await.is_ok() {
                            more.extend(self.unique_stripes(&self.row_write_of(&row)));
                        }
                    }
                    if !self.unique_lock.lock_more(&mut keys, &more).await {
                        return Ok(None);
                    }
                }
                Some(keys)
            }
        };

        // Each row is marked as being written before it is stamped, so a
        // `FOR UPDATE` that locks it afterwards waits for this statement's
        // owner (`RowLocks::mark_row_writes`). Its key is read for that.
        let marker = self
            .versions
            .load_full()
            .and_then(|m| crate::core::rql::executor::RowMarker::for_table(&self.schema, &m));
        let marker_fetch = marker.as_ref().map(|m| m.fetch(&self.schema.fields));
        let mut key_row = Row::default();

        // One transaction for the whole statement: every tombstone lands or
        // none does, and the flush is paid once rather than once per row.
        let mut txn = d.io_pointers.begin_txn();
        let mut deleted_count: u64 = 0;
        // As for an UPDATE.
        #[cfg(feature = "columnar")]
        let mut stamped: Vec<u64> = Vec::new();
        // Applied only after each batch's commit — see `PendingFilterOp`.
        let mut pending_filters: Vec<PendingFilterOp> = Vec::new();

        // Many rows are stamped a run at a time (`table_rewrites`).
        let mut stamps = rewrites::in_runs(matches.len(), deleted_by).then(rewrites::Stamps::default);
        // What the statement holds while it writes, on its account.
        let MatchedPointers { chunks, mut held } = matches;
        let versioned = deleted_by != NO_TX && deleted_by != FROZEN_TX;
        let mut holding = 0u64;
        let (mut like_fetch, mut like_row) = (None::<RowFetch>, Row::default());
        let at_most = AT_MOST.try_with(|rows| *rows).ok();

        for pwo in chunks.into_iter().flatten() {
            if at_most.is_some_and(|rows| deleted_count >= rows) {
                break;
            }
            if pwo.pointer.deleted || among.is_some_and(|among| !among(&pwo.pointer)) {
                continue;
            }
            if let Some(like) = like {
                if deleted_count > 0 {
                    break;
                }
                let fetch = like_fetch.get_or_insert_with(|| Self::build_full_row_fetch(&self.schema.fields));
                if let Err(e) = pwo.pointer.fetch_row_reuse_async(&*d.io_rows, fetch, &mut like_row).await {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e.into());
                }
                if !like.is(&like_row) {
                    continue;
                }
            }

            // No re-read: the scan ran under this same lock, so no other
            // statement can have touched this record since.
            let record_pos = pwo.pointer_record_pos;
            let mut pointer = pwo.pointer;

            // Fails the statement rather than skipping the row: a DELETE that
            // silently left a row behind would report a count the caller cannot
            // act on.
            if let Err(e) = self.check_write_conflict(&pointer, deleted_by) {
                // The storage transaction is given up, not left open: one that
                // logged an in-place stamp and never commits holds the log's
                // pending count up, and the log cannot be checkpointed again
                // for the life of the process.
                d.io_pointers.abort_txn(txn).await;
                // Replayable whatever was written before it: a failed
                // statement's writes never become visible (the storage
                // transaction is given up above; `a_conflicting_update_
                // applies_nothing` pins it), so the replay starts clean, as
                // PostgreSQL's DELETE waits at the row and goes on. Only the
                // first row's conflict was replayed, and a later row's
                // reported 40001 at once.
                let _ = deleted_count;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!("{}{}", e, Self::CONFLICT_RETRYABLE),
                )
                .into());
            }

            // A ledger table's row goes only past its retention and with no
            // hold standing (`ledger_hooks`); one locked row fails the whole
            // statement, nothing stamped.
            if self.schema.special.is_special() {
                if let Err(e) = self.ledger_check_delete(d, &pointer, deleted_by).await {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e);
                }
            }

            if let (Some(marker), Some(fetch)) = (marker.as_ref().filter(|m| m.needed()), &marker_fetch) {
                let marked = match pointer.fetch_row_reuse_async(&*d.io_rows, fetch, &mut key_row).await {
                    Ok(()) => marker.mark(&key_row, deleted_by),
                    Err(e) => Err((format!("could not read a row's key to mark it: {}", e), NO_TX)),
                };
                if let Err(refusal) = marked {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(Self::locked_row(refusal));
                }
            }

            // The row as it was, for `RETURNING` (and a shard's Raft group,
            // which carries the old image), read before the tombstone.
            #[cfg(feature = "sharding_raft")]
            let capturing = crate::core::shard::capture::active() && !crate::core::shard::certified::is_uncaptured();
            #[cfg(not(feature = "sharding_raft"))]
            let capturing = false;
            #[cfg(feature = "logical_replication")]
            let streaming = crate::core::cdc::active();
            #[cfg(not(feature = "logical_replication"))]
            let streaming = false;
            let before = match collect.as_ref() {
                _ if collect.is_some() || capturing || streaming => {
                    let mut row = Row::default();
                    let full_fetch = Self::build_full_row_fetch(&self.schema.fields);
                    if let Err(e) = pointer.fetch_row_reuse_async(&*d.io_rows, &full_fetch, &mut row).await {
                        // Given up, not left open, as on a conflict above.
                        d.io_pointers.abort_txn(txn).await;
                        return Err(std::io::Error::other(format!(
                            "could not read a deleted row for RETURNING: {}",
                            e
                        ))
                        .into());
                    }
                    Some(row)
                }
                _ => None,
            };

            let taken = stamps.as_mut().is_some_and(|run| run.take(&mut pointer, record_pos, deleted_by));
            if !taken
                && let Err(e) = pointer
                    .delete(d.io_pointers.clone(), record_pos, Some(txn), deleted_by)
                    .await
            {
                error!("Failed to delete row pointer {:?}: {}", pointer, e);
                d.io_pointers.abort_txn(txn).await;
                return Err(e.into());
            }
            #[cfg(feature = "sharding_raft")]
            if capturing
                && let (Some(db), Some(row)) = (crate::core::shard::capture::database_of_scope(&self.cache_scope), before.as_ref())
            {
                crate::core::shard::capture::record(db, deleted_by, self.gone_row(row));
            }
            #[cfg(feature = "logical_replication")]
            if streaming
                && let (Some(db), Some(row)) = (crate::core::cdc::database_of_scope(&self.cache_scope), before.as_ref())
            {
                crate::core::cdc::record(
                    db,
                    deleted_by,
                    self.stream_layout(),
                    crate::core::cdc::Raw::Delete {
                        old: crate::core::cdc::image_of_row(row),
                    },
                );
            }
            if let (Some(collect), Some(row)) = (collect.as_deref_mut(), before) {
                holding += collect.push(&row, versioned);
            }

            // Exact removal: clearing the slot's fingerprint bits *improves*
            // the false-positive rate, and lets later scans prune the tombstone
            // before its pointer record is decoded.
            //
            // Only once the row is gone for everyone, though. A transactional
            // DELETE stamps `xmax` and leaves the version readable by older
            // snapshots; pruning its slot would hide it from them. Staged until
            // the tombstone is durable — see `PendingFilterOp`.
            if deleted_by == FROZEN_TX && d.filters.is_some() {
                pending_filters.push(PendingFilterOp::Delete(
                    record_pos / ROW_POINTER_RECORD_LEN as u64,
                ));
            }

            deleted_count = deleted_count.saturating_add(1);
            #[cfg(feature = "columnar")]
            if self.schema.special.is_columnar() {
                stamped.push(record_pos / ROW_POINTER_RECORD_LEN as u64);
            }

            // Between two rows, so that a long statement can be ended, and
            // is when it holds too much. One outside a transaction may have
            // committed a part, and goes on.
            if deleted_count % ROWS_BETWEEN_LOOKS == 0
                && let Err(e) = held.more(std::mem::take(&mut holding))
                && versioned
            {
                d.io_pointers.abort_txn(txn).await;
                return Err(e.into());
            }

            // An open transaction blocks checkpointing, so a DELETE running over
            // millions of rows would grow the log without bound — the same
            // reason UPDATE breaks its own. Batching costs the statement its
            // all-or-nothing property, which is the price of a reclaimable log.
            if let Some(run) = stamps.as_mut().filter(|run| run.is_full()) {
                run.write(&*d.io_pointers, txn).await;
            }
            // (Asked once a run, of all its rows.)
            if stamps.as_ref().is_none_or(|run| run.is_empty()) && crate::core::wal::should_break_transaction(&*d.io_pointers) {
                d.io_pointers.commit_durable(txn).await?;
                d.apply_pending_filters(&ticket, &mut pending_filters);
                txn = d.io_pointers.begin_txn();
            }
        }

        if let Some(run) = stamps.as_mut() {
            run.write(&*d.io_pointers, txn).await;
        }
        // End the statement transaction: this is the single flush the whole
        // DELETE pays, and the point at which its tombstones become durable.
        //
        // Failing the statement rather than reporting rows affected: a tombstone
        // that is not durable is a row that comes back, and telling the caller
        // otherwise is the difference between a failed delete and a silent one.
        //
        // The row groups give these rows up before anything can commit.
        #[cfg(feature = "columnar")]
        if let Err(e) = crate::core::columnar::store::note_changes(self, &stamped).await {
            d.io_pointers.abort_txn(txn).await;
            return Err(e.into());
        }
        // The statement's last commit, when its caller has nothing left to
        // fail on either (`mvcc::commit_ahead`).
        let last_commit = collect.is_none()
            .then(|| crate::core::mvcc::commit_ahead::at_last_commit(deleted_by))
            .flatten();
        d.io_pointers.commit_durable(txn).await?;
        drop(last_commit);
        d.apply_pending_filters(&ticket, &mut pending_filters);

        // Published before the lock is released, so anyone who takes it next
        // sees a generation that already accounts for everything above.
        self.dead_stamps
            .fetch_add(deleted_count, AtomicOrdering::Relaxed);
        d.vacuum_stats.note_deleted(deleted_by, deleted_count);
        self.write_generation.fetch_add(1, AtomicOrdering::AcqRel);

        if deleted_count > 0 {
            self.invalidate_query_caches();
        }

        Ok(Some(deleted_count))
    }

    /// Updates outside any transaction. See [`Table::delete_rows`] for when
    /// that is correct.
    pub async fn update_rows(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
        limit: Option<u64>,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Update)?;
        self.update_rows_in_txn(where_clause, query_row_fetch, updates, limit, FROZEN_TX)
            .await
    }

    /// Updates the rows `written_by` can see, writing a new version of each.
    pub async fn update_rows_in_txn(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
        limit: Option<u64>,
        written_by: TxId,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Update)?;
        self.update_rows_with_expressions(
            where_clause,
            query_row_fetch,
            updates,
            &[],
            limit,
            written_by,
        )
        .await
    }

    /// As `update_rows_in_txn`, but some assignments are expressions evaluated
    /// against each row rather than one value shared by all of them.
    ///
    /// `COALESCE(c, x)` keeps `c` where it has a value and substitutes `x`
    /// where it does not, so the answer differs per row. The full row is
    /// already loaded here to merge the update into, which is what makes this
    /// the right place to evaluate rather than a second read.
    pub async fn update_rows_with_expressions(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
        expressions: &[(u32, crate::core::rql::expr::Expr)],
        limit: Option<u64>,
        written_by: TxId,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Update)?;
        self.update_rows_as_of(
            where_clause,
            query_row_fetch,
            updates,
            expressions,
            limit,
            written_by,
            None,
            None,
        )
        .await
    }

    /// [`Self::update_rows_with_expressions`], matching rows through
    /// `visibility` rather than a snapshot taken here — see
    /// [`Self::delete_rows_as_of`] for why a statement needs that.
    /// `collect`, when given, receives every updated row as it was before the
    /// update (all its columns), read under the same lock and snapshot as the
    /// write: what `UPDATE … RETURNING` overlays its assignments on.
    pub async fn update_rows_as_of(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
        expressions: &[(u32, crate::core::rql::expr::Expr)],
        limit: Option<u64>,
        written_by: TxId,
        visibility: Option<Visibility>,
        collect: Option<&mut WrittenRows>,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Update)?;
        // Those of a column-only table's rows that lie in its row groups
        // would be passed over: `update_rows_routed` brings them here first.
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() {
            return Err(column_only_refusal(&self.schema.name, "this UPDATE"));
        }
        self.update_rows_body(where_clause, query_row_fetch, updates, expressions, limit, written_by, visibility, collect, None, None, None)
            .await
    }

    /// [`Self::update_rows_as_of`] on a partition whose assignments may move
    /// a row's point (docs/partitioning.md §9, phase 6 row moves): a matched
    /// version whose merged row has another point is stamped deleted here,
    /// as a DELETE stamps it, counted as updated (and collected, as it was),
    /// and its merged row pushed to `moves` instead of written. The caller
    /// inserts each into the partition its point routes to, after every
    /// partition of the statement was visited, so no later visit matches a
    /// moved row again. A version keeping its point is updated as ever.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn update_rows_moving(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
        expressions: &[(u32, crate::core::rql::expr::Expr)],
        written_by: TxId,
        visibility: Option<Visibility>,
        collect: Option<&mut WrittenRows>,
        moves: &mut Vec<Vec<ColumnWritePayload>>,
    ) -> Result<u64> {
        self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Update)?;
        #[cfg(feature = "columnar")]
        if self.schema.special.is_column_only() {
            return Err(column_only_refusal(&self.schema.name, "this UPDATE"));
        }
        self.update_rows_body(
            where_clause,
            query_row_fetch,
            updates,
            expressions,
            None,
            written_by,
            visibility,
            collect,
            Some(moves),
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    /// The row `RETURNING` reports for a version an `UPDATE` wrote: `row`
    /// (the fetched pre-image) with each column an expression assigns
    /// holding what `row_write` stores, NULL where the write set its
    /// companion. A column the fetch did not carry is left out, as it is
    /// from the pre-image.
    fn returning_image(
        &self,
        row: &Row,
        row_write: &RowWrite,
        expressions: &[(u32, crate::core::rql::expr::Expr)],
    ) -> Row {
        let mut image = row.clone();
        for (write_order, _) in expressions {
            let Some(payload) = row_write.columns_writing_data.iter().find(|c| c.write_order == *write_order) else {
                continue;
            };
            let flag = self
                .schema
                .fields
                .iter()
                .find(|f| !f.is_deleted && f.write_order as u32 == *write_order)
                .and_then(|f| {
                    let flag_name = crate::core::rql::nullable::flag_column_name(&f.name);
                    self.schema.fields.iter().find(|g| !g.is_deleted && g.name.eq_ignore_ascii_case(&flag_name))
                })
                .and_then(|flag| row_write.columns_writing_data.iter().find(|c| c.write_order == flag.write_order as u32));
            let is_null = flag.is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()));
            if let Some(cell) = image.columns.iter_mut().find(|c| u64::from(c.schema_id) == u64::from(*write_order)) {
                cell.data = payload.data.clone();
                cell.column_type = if is_null { crate::core::db_type::DbType::NULL } else { payload.column_type.clone() };
            }
            if let Some(flag) = flag
                && let Some(cell) = image.columns.iter_mut().find(|c| u64::from(c.schema_id) == u64::from(flag.write_order))
            {
                cell.data = flag.data.clone();
            }
        }
        image
    }

    /// `row` with what `row_write` has of its columns `assigned`.
    fn as_assigned(&self, row: &Row, row_write: &RowWrite, assigned: impl Iterator<Item = u32>) -> Row {
        let mut image = row.clone();
        let mut put = |c: &ColumnWritePayload, column_type: DbType| {
            match image.columns.iter_mut().find(|cell| cell.schema_id == c.write_order) {
                Some(cell) => {
                    cell.data = c.data.clone();
                    cell.column_type = column_type;
                }
                None => image.columns.push(crate::core::row::row::Column { schema_id: c.write_order, data: c.data.clone(), column_type }),
            }
        };
        let written = |of: u64| row_write.columns_writing_data.iter().find(|c| u64::from(c.write_order) == of);
        for write_order in assigned {
            let Some(payload) = written(u64::from(write_order)) else { continue };
            let field = self.schema.fields.iter().find(|f| !f.is_deleted && f.write_order as u32 == write_order);
            let flag = field
                .and_then(|f| crate::core::rql::nullable::flag_field(&f.name, &self.schema.fields))
                .and_then(|flag| written(flag.write_order));
            let is_null = flag.is_some_and(|c| crate::core::rql::nullable::flag_is_set(c.data.into_slice()));
            put(payload, if is_null { DbType::NULL } else { payload.column_type.clone() });
            if let Some(flag) = flag {
                put(flag, flag.column_type.clone());
            }
        }
        image
    }

    /// Whether an `UPDATE` as `tx` that assigns this column-only table
    /// `updates` and `expressions` may change the rows of its row groups from
    /// group to group (`store::regroup`): where nobody is to be told of each
    /// row, and none is asked anything once it is changed. What `RETURNING`
    /// and foreign keys want of the rows is for the caller to see.
    #[cfg(feature = "columnar")]
    fn changes_groups(&self, updates: &[ColumnWritePayload], expressions: &[(u32, crate::core::rql::expr::Expr)], tx: TxId) -> bool {
        use crate::core::rql::nullable;
        if !crate::core::columnar::store::regroup::enabled()
            || updates.is_empty()
            || tx == NO_TX
            || tx == FROZEN_TX
            || self.versions.load().is_none()
            || self.schema.special.is_special()
        {
            return false;
        }
        let Ok(d) = self.data() else { return false };
        #[cfg(feature = "logical_replication")]
        if self.stream_database().is_some_and(|db| crate::core::cdc::streams(db, &self.schema.name)) {
            return false;
        }
        // An entry of the group's log names each row by its values.
        #[cfg(feature = "sharding_raft")]
        if self.shard_database().is_some_and(|db| crate::core::shard::capture::records_rows(db, tx, &self.schema.name)) {
            return false;
        }
        let assigned: std::collections::HashSet<u32> = updates.iter().map(|u| u.write_order).chain(expressions.iter().map(|(wo, _)| *wo)).collect();
        // (A row given another key may belong to another partition.)
        if d.guard.as_ref().is_some_and(|g| g.spec().levels().iter().any(|l| assigned.contains(&l.write_order))) {
            return false;
        }
        if self.has_unique && self.assigns_unique(&assigned) {
            return false;
        }
        let live = crate::core::columnar::store::group_fields(&self.schema.fields);
        for f in self.schema.fields.iter().filter(|f| assigned.contains(&(f.write_order as u32))) {
            if live.iter().any(|(l, _)| l.write_order == f.write_order) {
                // A constant says by the flag beside it whether it is NULL.
                let computed = expressions.iter().any(|(wo, _)| u64::from(*wo) == f.write_order);
                let flag = nullable::flag_field(&f.name, &self.schema.fields);
                if !computed && flag.is_some_and(|flag| !assigned.contains(&(flag.write_order as u32))) {
                    return false;
                }
            } else if f.is_deleted || !nullable::is_flag(&f.name) {
                // What the engine keeps beside a column: a key to compare it
                // by, a count of changes.
                return false;
            }
        }
        crate::core::rql::executor::UpdateRowChecks::compile(&self.schema, updates, expressions).is_empty()
    }

    /// Gives the row in `row_write` what an `UPDATE` assigns it: the constants
    /// in `updates`, and `expressions`, each computed from `row`, the row as
    /// it was, and held to its column as an assignment holds it. The reason
    /// when one cannot be computed or is no value of its column.
    ///
    /// `row_write` has the assigned columns and their NULL flags at least.
    /// `whole` makes the row of all columns out of it, for a refusal that
    /// shows it; `None` when it has them all.
    pub(crate) fn assign_to(
        &self,
        row: &Row,
        row_write: &mut RowWrite,
        updates: &[ColumnWritePayload],
        expressions: &[(u32, crate::core::rql::expr::Expr)],
        whole: Option<&dyn Fn(&RowWrite) -> RowWrite>,
    ) -> std::io::Result<()> {
        let refused = |e: String| std::io::Error::new(std::io::ErrorKind::InvalidInput, e);
        // Apply updates in-place in the RowWrite payloads.
        for upd in updates.iter() {
            if let Some(existing) = row_write
                .columns_writing_data
                .iter_mut()
                .find(|c| c.write_order == upd.write_order)
            {
                existing.data = upd.data.clone();
                existing.column_type = upd.column_type.clone();
                existing.size = upd.size;
            }
        }

        // Expressions are evaluated against the row as it was *before* this
        // statement touched it, which is what `COALESCE(c, x)` means, and
        // then overwrite the placeholder their assignment left behind.
        for (write_order, expression) in expressions.iter() {
            // Computed for the target, at its own scale (`eval_into`: a
            // `NUMERIC(p, s)` value exactly, anything else at the engine
            // scale and put back). The declared precision is enforced on
            // the stored value, as PostgreSQL's assignment does: `numeric
            // field overflow`.
            let fields = self.schema.fields.as_slice();
            // A generated column that reads what `nextval` or `random()` gave
            // for this row: computed from the value stored, they gave it once.
            let after;
            let (expression, row) = match crate::core::rql::expr::of_new_row(expression) {
                Some(inner) => {
                    let plain = expressions.iter().filter(|(_, e)| crate::core::rql::expr::of_new_row(e).is_none()).map(|(wo, _)| *wo);
                    after = self.as_assigned(row, row_write, updates.iter().map(|u| u.write_order).chain(plain));
                    (inner, &after)
                }
                None => (expression, row),
            };
            // An unwind out of the expression is its error too: past this
            // loop nothing would give the storage transaction up, and the
            // log could not be checkpointed again.
            let value = crate::core::stack_limit::caught_now(|| match fields.iter().find(|f| f.write_order as u32 == *write_order as u32) {
                Some(target) => crate::core::rql::expr::eval_into(expression, row, fields, target).and_then(|value| {
                    crate::core::rql::expr::check_declared_precision(&value, target, &self.schema.type_modifiers)?;
                    // A declared text length, as an assignment holds it
                    // (`type_modifier::assign_bytes`): `SET c = c || 'zz'`
                    // past it is 22001.
                    crate::core::rql::expr::held_to_text_length(value, target)
                }),
                None => crate::core::rql::expr::eval(expression, row, fields),
            });
            let value = value.map_err(refused)?;

            let Some(slot_index) = row_write
                .columns_writing_data
                .iter()
                .position(|c| c.write_order == *write_order)
            else {
                continue;
            };

            let is_null = matches!(value, crate::core::rql::expr::Value::Null);
            // NULL into a column with no companion (`NOT NULL`: a column
            // is nullable exactly when it has one) is 23502, per row, as
            // in PostgreSQL. The statement-level check
            // (`executor::check_not_null`) only sees a NULL written as a
            // constant; `SET n = m`, `n + m`, `NULLIF(…)` or a `CASE` that
            // is NULL for this row reached here, and the empty value below
            // was stored as the type's zero (or `''`) without a word.
            if is_null
                && let Some(target) = self
                    .schema
                    .fields
                    .iter()
                    .find(|f| !f.is_deleted && f.write_order as u32 == *write_order)
                && !crate::core::rql::nullable::is_hidden(&target.name)
                && crate::core::rql::nullable::flag_field(&target.name, &self.schema.fields).is_none()
            {
                let message = format!(
                    "null value in column \"{}\" of relation \"{}\" violates not-null constraint",
                    target.name, self.schema.name
                );
                // (Before the last of them the row is not made yet.)
                if expressions.last().is_some_and(|(last, _)| last == write_order) {
                    let all = whole.map(|whole| whole(&*row_write));
                    crate::core::rql::failing_row::note_with_nulls(
                        &message,
                        &self.schema.name,
                        &self.schema.fields,
                        &all.as_ref().unwrap_or(&*row_write).columns_writing_data,
                        &[target.name.as_str()],
                    );
                }
                return Err(refused(message));
            }
            let bytes = match value {
                crate::core::rql::expr::Value::Null => Vec::new(),
                crate::core::rql::expr::Value::Data { bytes, .. } => bytes,
            };

            // The companion moves with the value, and per row: an
            // expression may be NULL for one row and not another, which is
            // the whole point of `COALESCE`. Leaving it behind kept a row
            // reading as NULL however real the value written beside it.
            let column_name = self
                .schema
                .fields
                .iter()
                .find(|f| f.write_order as u32 == *write_order)
                .map(|f| f.name.clone());
            if let Some(name) = column_name {
                let flag_name = crate::core::rql::nullable::flag_column_name(&name);
                // Tombstones excluded. A by-name lookup that does not say
                // this resolves to a dropped column whenever one still holds
                // the name, and here that is a *write*: the null flag would
                // be written at a dead column's write_order, so the row's
                // nullability silently stops being recorded. Cheap to say,
                // and it stops depending on a dropped column's name
                // happening to be unique to it.
                if let Some(flag) = self
                    .schema
                    .fields
                    .iter()
                    .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&flag_name))
                {
                    if let Some(flag_payload) = row_write
                        .columns_writing_data
                        .iter_mut()
                        .find(|c| c.write_order == flag.write_order as u32)
                    {
                        let bits = crate::core::rql::nullable::flag_bytes(is_null);
                        let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bits.len());
                        mb.into_slice_mut().copy_from_slice(&bits);
                        flag_payload.data = mb;
                    }
                }
            }
            // A fixed-width column has to fill its slot however short the
            // value is, exactly as the constant path pads it.
            let (width, variable) = {
                let existing = &row_write.columns_writing_data[slot_index];
                (
                    existing.size as usize,
                    existing.column_type.is_variable_width()
                        || (existing.column_type == DbType::DECIMAL
                            && crate::core::value_codec::fits_slot(&existing.column_type, existing.size, &bytes)
                            && bytes.len() != existing.size as usize),
                )
            };
            let mut mb = crate::memory_pool::MEMORY_POOL.acquire(if variable {
                bytes.len()
            } else {
                width
            });
            let slot = mb.into_slice_mut();
            slot.fill(0);
            let n = bytes.len().min(slot.len());
            slot[..n].copy_from_slice(&bytes[..n]);
            row_write.columns_writing_data[slot_index].data = mb;
        }

        // A declared text length holds for the merged row too, whichever
        // encoder produced the assigned value: the assigned columns only,
        // since the rest already hold.
        self.hold_text_lengths(row_write, |wo| updates.iter().any(|u| u.write_order == wo), true).map_err(refused)
    }

    async fn update_rows_body(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: smallvec::SmallVec<[ColumnWritePayload; 32]>,
        expressions: &[(u32, crate::core::rql::expr::Expr)],
        limit: Option<u64>,
        written_by: TxId,
        visibility: Option<Visibility>,
        mut collect: Option<&mut WrittenRows>,
        mut moves: Option<&mut Vec<Vec<ColumnWritePayload>>>,
        among: Option<&(dyn Fn(&RowPointer) -> bool + Send + Sync)>,
        within: Option<&Within>,
    ) -> Result<u64> {
        info!("Updating rows");
        crate::core::shard_hooks::check_stamp(
            self.data()?.guard.as_ref().and_then(|g| g.stamped_range()),
            crate::core::shard_hooks::StampOp::Update,
            &self.schema.name,
        )?;

        // A statement naming its row by a unique key tries the point path
        // first, which lets updates of different keys run side by side. It
        // falls back here, having written nothing, only when another key of
        // the row it found is on a stripe it could not take in order.
        if let Some(stripe) = self.point_update_stripe(where_clause, &updates, expressions) {
            if let Some(n) = self
                .update_rows_locked(
                    where_clause,
                    query_row_fetch.clone(),
                    &updates,
                    expressions,
                    limit,
                    written_by,
                    visibility.clone(),
                    Some(stripe),
                    collect.as_deref_mut(),
                    moves.as_deref_mut(),
                    among,
                    within,
                )
                .await?
            {
                return Ok(n);
            }
            // The point path wrote nothing; neither may it have reported any.
            if let Some(collect) = collect.as_deref_mut() {
                collect.clear();
            }
            if let Some(moves) = moves.as_deref_mut() {
                moves.clear();
            }
        }
        self.update_rows_locked(
            where_clause,
            query_row_fetch,
            &updates,
            expressions,
            limit,
            written_by,
            visibility,
            None,
            collect,
            moves,
            among,
            within,
        )
        .await
        .map(|n| n.unwrap_or_default())
    }

    /// The partition point of a stored row, fetched in full (every column,
    /// as [`Self::build_full_row_fetch`] reads one), by this partition's
    /// guard: what a reshape routes each raw-copied version by
    /// (docs/partitioning.md §6.2). Errs on a table that is no partition.
    pub(crate) fn point_of_row(&self, row: &Row) -> Result<u64> {
        let d = self.data()?;
        let guard = d
            .guard
            .as_ref()
            .ok_or_else(|| std::io::Error::other("internal error: a reshape read a table that is not a partition"))?;
        guard.point_of_write(&self.row_write_of(row)).map_err(std::io::Error::other)
    }

    /// A row's columns as a write, every column keyed by `write_order`.
    fn row_write_of(&self, row: &Row) -> RowWrite {
        let mut row_write = RowWrite {
            columns_writing_data: smallvec::SmallVec::new(),
        };
        for field in self
            .schema
            .fields
            .iter()
            .sorted_by(|a, b| a.write_order.cmp(&b.write_order))
        {
            let write_order = field.write_order as u32;
            let col = row
                .columns
                .iter()
                .find(|c| c.schema_id as u32 == write_order);

            row_write.columns_writing_data.push(ColumnWritePayload {
                // Missing columns shouldn't normally happen for a full fetch;
                // treat as empty.
                data: col.map(|c| c.data.clone()).unwrap_or_default(),
                write_order,
                column_type: field.db_type.physical(),
                size: field.size,
            });
        }
        row_write
    }

    /// The body of [`Self::update_rows_as_of`], under the locks `point`
    /// chooses: with `Some(stripe)`, the write lock shared and that key's
    /// stripe; with `None`, the write lock exclusively and, for the rewrite,
    /// every stripe. `Ok(None)` when a point update gave up before writing.
    /// `among` and `within` as in [`Self::delete_rows_locked`].
    #[allow(clippy::too_many_arguments)]
    async fn update_rows_locked(
        &self,
        where_clause: &str,
        query_row_fetch: RowFetch,
        updates: &smallvec::SmallVec<[ColumnWritePayload; 32]>,
        expressions: &[(u32, crate::core::rql::expr::Expr)],
        limit: Option<u64>,
        written_by: TxId,
        visibility: Option<Visibility>,
        point: Option<usize>,
        mut collect: Option<&mut WrittenRows>,
        mut moves: Option<&mut Vec<Vec<ColumnWritePayload>>>,
        among: Option<&(dyn Fn(&RowPointer) -> bool + Send + Sync)>,
        within: Option<&Within>,
    ) -> Result<Option<u64>> {
        let d = self.data()?;
        // A change outside any transaction leaves no stamp to find it by.
        #[cfg(feature = "columnar")]
        if written_by == FROZEN_TX {
            crate::core::columnar::store::unfreeze(self).await?;
        }
        // A caller that brings its own snapshot is a statement with work left
        // to do after this write — foreign-key actions — and that work can
        // fail it. An in-place overwrite keeps no previous version, so a
        // failure there would leave the new bytes standing in a statement
        // reported as failed. Such a statement always writes a new version.
        let may_fail_after_write = visibility.is_some();
        // The range guard can refuse a later row after earlier ones are
        // written, and an aborted statement cannot undo an in-place overwrite
        // (a batch committed by `should_break_transaction` is past any abort).
        // So a statement whose key assignments might move a row writes new
        // versions only. An expression leaves a placeholder in `updates`, and
        // a key it computes is unproven, so this sees it too.
        //
        // A statement that provably keeps every row's point — each assigned
        // key column gets the constant a top-level `key = v` of its WHERE
        // already pins (an ORM's every-column UPDATE, ON CONFLICT's `SET
        // tenant_id = EXCLUDED.tenant_id`) — cannot be refused by the guard,
        // so it keeps the in-place overwrite exactly as the plain table does.
        // Without this every such statement wrote a version the plain twin
        // overwrote: one dead slot per row per statement.
        let assigns_key = d.guard.as_ref().is_some_and(|g| {
            let assigned: SmallVec<[(u32, &[u8]); 8]> =
                updates.iter().map(|u| (u.write_order, u.data.into_slice())).collect();
            let computed: SmallVec<[u32; 4]> = expressions.iter().map(|(wo, _)| *wo).collect();
            !crate::core::partition::table::assignments_keep_point(
                g.spec(),
                &self.schema,
                where_clause,
                &assigned,
                &computed,
            )
        });

        self.note_write(written_by);

        // As in `delete_rows_as_of`: at entry, before the gate and every lock.
        let _watch = self.enter_write().await?;
        let ticket = gate::ticket(&self.gate, self.family()).await?;
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();

        // Before the scan. See the note in `delete_rows`: a relocation by a
        // concurrent statement leaves nothing at the old record for a later
        // re-read to find, so a snapshot taken outside this lock can silently
        // match nothing. A point update takes its key's stripe instead, which
        // every writer of a row it could match takes too (see `write_lock`).
        let (_write_exclusive, _write_shared) = match point {
            Some(_) => (None, Some(self.write_lock.read().await)),
            None => (Some(self.write_lock.write().await), None),
        };
        let point_keys = match point {
            Some(stripe) => Some(self.unique_lock.lock(&[stripe]).await),
            None => None,
        };

        // The snapshot is taken BEFORE the candidates are built, as every read
        // path takes it. A writer appends its version, then indexes it, then
        // commits; candidates built first could sample a length that includes
        // the new slot, ask the index before its entry lands and leave the slot
        // out, and a snapshot taken after that could then see the committed
        // row: a visible matching row silently not updated. Taken first, the
        // snapshot either predates the commit, so the row is invisible and
        // leaving it out is right, or follows it, so its entry landed first.
        let visibility = visibility.unwrap_or_else(|| self.target_visibility_under_lock(written_by));

        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone())
            .await
            .unwrap();
        iterator.set_candidates(self.candidates_of_write(d, within, where_clause, limit).await);

        let matches = self
            .concurrent_processor
            .process_row_pointers(
                &self.cache_scope,
                where_clause,
                query_row_fetch,
                &self.schema.fields,
                d.io_rows.clone(),
                &mut iterator,
                limit,
                // As in `delete_rows_in_txn`: a statement may only change rows
                // it can see.
                visibility,
            )
            .await?;

        let full_fetch = Self::build_full_row_fetch(&self.schema.fields);

        // The rewrite runs under the lock inserts check uniqueness under; the
        // scan above does not. See `unique_lock` for both halves of that.
        //
        // A point update already holds its key's stripe. It needs the
        // stripes of the row's *other* keys too, for two reasons:
        // - a point update through another key of the same row (`WHERE id`
        //   here, `WHERE email` there) holds only that key's stripe. Without
        //   this both scan the same version and both relocate it, and the row
        //   forks into two live versions;
        // - a relocated row's other keys reach the index only after the
        //   rewrite, so an insert checking one of them in that window would
        //   find neither version.
        // The row cannot change those keys under the stripe held, since
        // giving a row a key takes every stripe. Mutation-tested: without
        // this, `point_update_concurrency.rs` forks rows until it stalls.
        //
        // Any other update takes every stripe only when it assigns a column
        // some unique key covers (or a partial key's predicate may read): its
        // rows' new keys are checked as it writes them, against inserts of
        // the same keys. One that changes no key needs none. It used to take
        // them all regardless, for the window in which a relocated row's new
        // version is not yet in the index and the old one is about to be
        // deleted; an insert's check now samples again when it meets a
        // version deleted that way (`Supersessions`). The write lock above,
        // held exclusively, still keeps every other writer of these rows out.
        let assigned: std::collections::HashSet<u32> = updates.iter().map(|u| u.write_order).collect();
        let changes_keys = self.has_unique && self.assigns_unique(&assigned);
        // The check notices only a version that keeps its deleter in `xmax`
        // until it is retired. A write outside a transaction (no manager,
        // `NO_TX`) or a frozen one marks the old version deleted outright,
        // which the check skips unseen: such an update still keeps inserts out.
        let versioned = written_by != crate::core::mvcc::transaction::NO_TX
            && written_by != FROZEN_TX
            && self.versions.load().is_some();
        let _unique = match point_keys {
            None if changes_keys || (self.has_unique && !versioned) => Some(self.unique_lock.lock_all().await),
            None => None,
            Some(mut keys) => {
                let constraints = self.schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted).count()
                    + self.schema.unique_keys.len();
                if constraints > 1 {
                    let mut more: SmallVec<[usize; 8]> = SmallVec::new();
                    let mut row = Row::default();
                    for pwo in matches.iter().filter(|m| !m.pointer.deleted) {
                        if pwo
                            .pointer
                            .fetch_row_reuse_async(&*d.io_rows, &full_fetch, &mut row)
                            .await
                            .is_ok()
                        {
                            more.extend(self.unique_stripes(&self.row_write_of(&row)));
                        }
                    }
                    if !self.unique_lock.lock_more(&mut keys, &more).await {
                        return Ok(None);
                    }
                }
                Some(keys)
            }
        };

        // A row another transaction is changing ends the statement before any
        // is written: what was written until then stayed in the transaction,
        // and an upsert's `UPDATE`, run again in it, passed those rows over
        // (`executor::HeldUpserts`). No other writer gets in after the scan.
        for pwo in matches.iter() {
            if pwo.pointer.deleted || among.is_some_and(|among| !among(&pwo.pointer)) {
                continue;
            }
            if let Err(e) = self.check_write_conflict(&pwo.pointer, written_by) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!("{}{}", e, Self::CONFLICT_RETRYABLE),
                )
                .into());
            }
        }
        // Each row is marked as being written before it is stamped
        // (`RowLocks::mark_row_writes`); see the DELETE. Of several, all of
        // them before the first is written, for the same reason: one that is
        // locked is waited for and the statement run again. A lone row is
        // marked with the read it is written by.
        let marker = self
            .versions
            .load_full()
            .and_then(|m| crate::core::rql::executor::RowMarker::for_table(&self.schema, &m));
        let marked_ahead = matches.len() > 1;
        if let Some(marker) = marker.as_ref().filter(|_| marked_ahead) {
            let marker_fetch = marker.fetch(&self.schema.fields);
            let mut key_row = Row::default();
            for pwo in matches.iter().filter(|m| !m.pointer.deleted && among.is_none_or(|among| among(&m.pointer))) {
                if !marker.needed() {
                    break;
                }
                let marked = match pwo.pointer.fetch_row_reuse_async(&*d.io_rows, &marker_fetch, &mut key_row).await {
                    Ok(()) => marker.mark(&key_row, written_by),
                    Err(e) => Err((format!("could not read a row's key to mark it: {}", e), NO_TX)),
                };
                if let Err(refusal) = marked {
                    return Err(Self::locked_row(refusal));
                }
            }
        }

        // A relocation allocates from the id counter even though it hands the
        // row back its own id, so the reservation on disk has to cover it.
        d.ids.ensure_reserved().await;

        // One transaction for the statement, subject to the memory bound below.
        let mut txn = d.io_pointers.begin_txn();

        let mut updated_count: u64 = 0;
        // The slots of the versions stamped, for a columnar table's row
        // groups.
        #[cfg(feature = "columnar")]
        let mut stamped: Vec<u64> = Vec::new();
        // Set by the first row overwritten in place, and from then on the
        // statement takes no batch break. A batch's commit is past any abort,
        // and an overwrite keeps no previous version: a row overwritten in a
        // committed batch stayed changed when a later row failed. A new
        // version written in one is undone by the abort, so breaks before the
        // first overwrite are harmless. The cost is a log that cannot be cut
        // while one huge in-place UPDATE runs.
        let mut overwrote_in_place = false;
        // What this statement has written, for its own uniqueness checks:
        // kept only when it writes a column some unique key covers (or a
        // partial key's predicate may), since no other statement's check
        // reads it. Every row id of a large UPDATE was otherwise kept.
        let mut own_keys = OwnKeys::default();
        let checks_own_keys = changes_keys;
        let mut row = Row::default();
        // Applied only after each batch's commit — see `PendingFilterOp`.
        let mut pending_filters: Vec<PendingFilterOp> = Vec::new();
        // Every check the assignments can change the answer of, judged
        // against each row as it will be stored.
        let row_checks =
            crate::core::rql::executor::UpdateRowChecks::compile(&self.schema, updates, expressions);

        // What the statement holds while it writes, on its account: what is
        // staged goes with each part that is committed, the rest stays.
        let count = matches.len();
        let undone = versioned && (may_fail_after_write || (collect.is_some() && count > COLLECTED_AT_MOST));
        let many = versioned && (undone || count > OVERWRITTEN_AT_MOST);
        // Whether any row may be written over where it stands.
        let may_overwrite = !(versioned && (many || may_fail_after_write));
        let maintained = (count > 64 && d.maintains_indexes()).then(|| d.maintained_columns());
        // Not where a key is checked against the rows written before, nor for a
        // table that chains its rows or names slot ranges.
        let mut runs = (rewrites::in_runs(count, written_by)
            && versioned
            && point.is_none()
            && !changes_keys
            && !self.schema.special.is_special()
            && !self.schema.special.is_columnar())
        .then(rewrites::Rewrites::default);
        let MatchedPointers { chunks, mut held } = matches;
        let (mut staged, mut holding, mut charged) = (0u64, 0u64, 0u64);
        let at_most = AT_MOST.try_with(|rows| *rows).ok();

        for pwo in chunks.into_iter().flatten() {
            if at_most.is_some_and(|rows| updated_count >= rows) {
                break;
            }
            if pwo.pointer.deleted || among.is_some_and(|among| !among(&pwo.pointer)) {
                continue;
            }

            // No re-read: the scan ran under this same lock.
            let record_pos = pwo.pointer_record_pos;
            let mut pointer = pwo.pointer;
            let row_id = pointer.row_id();

            if let Err(e) = self.check_write_conflict(&pointer, written_by) {
                // As in the DELETE: an abandoned storage transaction would hold
                // the log's checkpoint off for good.
                d.io_pointers.abort_txn(txn).await;
                // Replayable whatever was written before it: a failed
                // statement's writes never become visible (the storage
                // transaction is given up above; `a_conflicting_update_
                // applies_nothing` pins it), so the replay starts clean, as
                // PostgreSQL's UPDATE waits at the row and goes on. Only the
                // first row's conflict was replayed, and a later row's
                // reported 40001 at once.
                let _ = updated_count;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!("{}{}", e, Self::CONFLICT_RETRYABLE),
                )
                .into());
            }

            // The statement's time, a cancel, its database's storage limit.
            if let Err(why) = crate::core::cancel::turn(crate::core::cancel::A_ROW + pointer.length as usize) {
                d.io_pointers.abort_txn(txn).await;
                return Err(std::io::Error::other(why).into());
            }

            // Load full row so we can merge updates.
            // A row the scan matched and this cannot read fails the statement:
            // passed over, the client was told of one row fewer.
            let read = async {
                if pointer.is_large() {
                    let assigned = |id: u32| updates.iter().any(|u| u.write_order as u32 == id);
                    Box::pin(pointer.room_to_rewrite(&*d.io_rows, &full_fetch, crate::core::cancel::current().as_ref(), assigned))
                        .await?;
                }
                pointer.fetch_row_reuse_async(&*d.io_rows, &full_fetch, &mut row).await.map_err(std::io::Error::from)
            };
            if let Err(e) = read.await {
                error!("UPDATE could not read row {}: {}", row_id, e);
                d.io_pointers.abort_txn(txn).await;
                return Err(e.into());
            }

            if let Some(marker) = marker.as_ref().filter(|_| !marked_ahead) {
                if let Err(refusal) = marker.mark(&row, written_by) {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(Self::locked_row(refusal));
                }
            }

            // Build RowWrite from the existing row (all columns), keyed by write_order.
            let mut row_write = self.row_write_of(&row);

            // The version's index keys as it stands, before the assignments:
            // an in-place overwrite has to take the slot out from under them.
            let old_keys = d.indexes.as_ref().filter(|_| may_overwrite).map(|ix| ix.keys_of(&row_write));

            // A partition's point for the version as it stands, checked
            // against the merged row below.
            let point_before = d.guard.as_ref().map(|g| g.point_of_write(&row_write));

            if let Err(e) = self.assign_to(&row, &mut row_write, updates, expressions, None) {
                d.io_pointers.abort_txn(txn).await;
                return Err(e.into());
            }

            // Refused as an expression that fails to evaluate is refused: the
            // statement's writes so far are abandoned with it.
            // What `RETURNING` reports for this version, when it is asked:
            // the pre-image with each computed assignment as written. Taken
            // from the write, never computed again: a second evaluation of
            // `SET id = nextval('s')` or `SET token = gen_random_uuid()`
            // reported a value the row does not hold.
            let returned_image = collect.is_some().then(|| self.returning_image(&row, &row_write, expressions));
            if !row_checks.is_empty() {
                let held = crate::core::stack_limit::caught_now(|| {
                    row_checks.hold(&self.schema.name, &self.schema.fields, &row_write.columns_writing_data, &row)
                });
                if let Err(e) = held {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, e).into());
                }
            }
            // A versioned ledger table's update (`ledger_hooks`): admitted row
            // by row, never to its hidden insert time (the row's identity),
            // and the new version's cells joined to the transaction's chain
            // entry. Aborted with the statement, the pending item goes too.
            if self.schema.special.is_special() {
                if let Err(e) = self.ledger_note_update(&row_write, updates, written_by) {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e);
                }
            }

            // The range guard (§4.5), on the merged row and ahead of every
            // write branch below. Two of them never relocate (the fixed-width
            // fast path, taken whenever nothing else runs, and the in-place
            // overwrite), so a guard on the relocating branch alone would let
            // `SET tenant_id = 43` overwrite a row in tenant 42's partition,
            // report success, and hide it from routed queries. Assigning the
            // value a key already holds keeps the point and passes.
            if let (Some(guard), Some(before)) = (d.guard.as_ref(), point_before) {
                // A row move (§9): the merged row's point is another, and the
                // caller takes moves. Any changed point moves, even one this
                // partition would still own, so every node, whatever its
                // map, does the same (§4.5). The version is retired here as a
                // DELETE retires one (its key locks were taken above, as an
                // update takes them); its merged row is the caller's to insert.
                if let (Some(moves), Ok(before)) = (moves.as_deref_mut(), before.as_ref())
                    && guard.point_of_write(&row_write).is_ok_and(|after| after != *before)
                {
                    if let Err(e) = pointer.delete(d.io_pointers.clone(), record_pos, Some(txn), written_by).await {
                        d.io_pointers.abort_txn(txn).await;
                        return Err(e.into());
                    }
                    if written_by == FROZEN_TX && d.filters.is_some() {
                        pending_filters.push(PendingFilterOp::Delete(record_pos / ROW_POINTER_RECORD_LEN as u64));
                    }
                    updated_count = updated_count.saturating_add(1);
                    #[cfg(feature = "columnar")]
                    if self.schema.special.is_columnar() {
                        stamped.push(record_pos / ROW_POINTER_RECORD_LEN as u64);
                    }
                    if let Some(collect) = collect.as_deref_mut() {
                        holding += collect.push(returned_image.as_ref().unwrap_or(&row), undone);
                    }
                    // The old version leaves this partition; the caller's
                    // insert of the merged row is captured where it lands.
                    #[cfg(feature = "sharding_raft")]
                    if crate::core::shard::capture::active()
                        && let Some(db) = crate::core::shard::capture::database_of_scope(&self.cache_scope)
                    {
                        crate::core::shard::capture::record(db, written_by, self.gone_row(&row));
                    }
                    #[cfg(feature = "logical_replication")]
                    if crate::core::cdc::active()
                        && let Some(db) = crate::core::cdc::database_of_scope(&self.cache_scope)
                    {
                        crate::core::cdc::record(
                            db,
                            written_by,
                            self.stream_layout(),
                            crate::core::cdc::Raw::Delete {
                                old: crate::core::cdc::image_of_row(&row),
                            },
                        );
                    }
                    // (As a list of its own size: see `StagedCells`.)
                    let moved = row_write.columns_writing_data.into_vec();
                    holding += moved.iter().map(|c| (std::mem::size_of_val(c) + c.data.len()) as u64).sum::<u64>();
                    moves.push(moved);
                    if updated_count % ROWS_BETWEEN_LOOKS == 0
                        && let Err(e) = held.more(std::mem::take(&mut holding))
                        && versioned
                    {
                        d.io_pointers.abort_txn(txn).await;
                        return Err(e.into());
                    }
                    continue;
                }
                let checked = before
                    .map_err(std::io::Error::other)
                    .and_then(|before| guard.check_update_from(before, &row_write));
                if let Err(e) = checked {
                    // As a row check above is refused: the statement fails as
                    // a whole, so its storage transaction is abandoned, and
                    // the earlier rows' pending overwrites with it. Committed
                    // here, a statement reported as failed left those rows
                    // rewritten, durably, outside any transaction that could
                    // take them back. Nothing is marked retryable, since a
                    // retry fails the same way.
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e);
                }
            }

            // The row keeps the value it already holds, so it is excluded from
            // its own check. None to make where no key changes
            // (`assigns_unique`, by the check's own rule): it was asked of
            // every row, with a snapshot taken for each.
            if changes_keys
                && let Err(e) = self
                .check_unique(
                    &row_write,
                    Some(row_id),
                    &self.visibility_for(written_by),
                    written_by,
                    Some(&assigned),
                    Some(&mut own_keys),
                )
                .await
            {
                // An earlier row overwritten in place is applied by the commit,
                // and no abort can take it back afterwards: committed here, the
                // statement failed with 23505 and kept those rows. The storage
                // transaction is abandoned instead, as a CHECK failure abandons
                // it; the versions it holds were invisible either way.
                // A conflict marked retryable keeps its marker, and the
                // executor replays the statement: safe, because nothing of
                // this attempt survives the abort. An overwrite in place is
                // taken only where the storage holds it for the commit
                // (`defers_in_place_writes`: a file with a write-ahead log, a
                // key/value store; never a log-less file, memory or a
                // mirror), so the abort drops it; and the versions are
                // invisible once the transaction aborts.
                if overwrote_in_place {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e);
                }
                // Durability outranks the constraint violation as the thing to
                // report: the caller can retry a rejected UPDATE, but it cannot
                // do anything about rows it was told had landed and had not.
                d.io_pointers.commit_durable(txn).await?;
                d.apply_pending_filters(&ticket, &mut pending_filters);
                self.dead_stamps
                    .fetch_add(updated_count, AtomicOrdering::Relaxed);
                self.write_generation.fetch_add(1, AtomicOrdering::AcqRel);
                if updated_count > 0 {
                    self.invalidate_query_caches();
                }
                // The marker survives only while nothing has been applied,
                // the same rule `check_write_conflict` above follows. Unlike
                // the insert check, this one is reached once per matched row,
                // with earlier rows already written — so *if* partial work
                // ever became visible to a replay, a non-idempotent assignment
                // like `n = n + 1` would count twice.
                //
                // That case could not be produced. A conflicting multi-row
                // UPDATE currently applies nothing at all — whichever matched
                // row conflicts, and whether or not the caller has its own
                // transaction — because the failed statement's writes never
                // become visible. Pinned by `a_conflicting_update_applies_
                // nothing`. So this is a guard on an invariant the function
                // already keeps, not a fix for a reachable bug; it is here so
                // that a change which starts committing partial work does not
                // silently gain a double-apply.
                //
                // A conflict that *is* replayable is not an error anyone needs
                // to see, for the same reason the executor logs one at `debug!`
                // — it is about to be waited out and retried.
                let retryable = e.to_string().ends_with(Self::CONFLICT_RETRYABLE);
                if retryable {
                    log::debug!("UPDATE replayed for row {}: {}", row_id, e);
                    return Err(e);
                }
                error!("UPDATE rejected for row {}: {}", row_id, e);
                let text = e.to_string();
                return Err(match text.strip_suffix(Self::CONFLICT_RETRYABLE) {
                    Some(trimmed) => std::io::Error::new(e.kind(), trimmed.to_string()),
                    None => e,
                });
            }

            // A shard's Raft group carries the update, the old image and the
            // merged new one, whichever branch below writes it (B3).
            #[cfg(feature = "sharding_raft")]
            if crate::core::shard::capture::active()
                && let Some(db) = crate::core::shard::capture::database_of_scope(&self.cache_scope)
            {
                use crate::core::shard::capture::{self, Op};
                let table = self.schema.name.clone();
                let new = capture::image_of_write(&row_write);
                if self.schema.special.is_column_only() {
                    capture::record(db, written_by, self.gone_row(&row));
                    capture::record(db, written_by, Op::Insert { table, row: new });
                } else {
                    capture::record(db, written_by, Op::Update { table, old: capture::image_of_row(&row), new });
                }
            }
            #[cfg(feature = "logical_replication")]
            if crate::core::cdc::active()
                && let Some(db) = crate::core::cdc::database_of_scope(&self.cache_scope)
            {
                crate::core::cdc::record(
                    db,
                    written_by,
                    self.stream_layout(),
                    crate::core::cdc::Raw::Update {
                        old: crate::core::cdc::image_of_row(&row),
                        new: crate::core::cdc::image_of_write(&row_write),
                    },
                );
            }

            // Fast path: when every assigned column is fixed-width, the row's
            // layout and length are unchanged, so only those columns' bytes
            // differ. The general path re-encodes and rewrites the whole row —
            // for a wide row and a one-column SET, almost all of that work
            // produces bytes identical to the ones already there.
            //
            // The filter is fed the same full `row_write` either way, so this
            // needs nothing from it that the general path does not.
            // Never on a ledger table: an overwrite keeps no prior version,
            // which a versioned ledger's history is made of.
            if !updates.is_empty()
                && !may_fail_after_write
                && !many
                && !assigns_key
                && !self.schema.special.is_special()
                // Nor on a columnar one, whose row groups find a change by
                // the old version's stamp.
                && !self.schema.special.is_columnar()
                && updates.iter().all(|u| u.column_type != DbType::STRING)
                && self
                    .write_columns_in_place(d, &pointer, updates, txn, written_by)
                    .await
            {
                if d.maintains_indexes() {
                    let cells = StagedCells::of(row_write, maintained.as_deref());
                    staged += cells.bytes() as u64;
                    pending_filters.push(PendingFilterOp::Insert(record_pos / ROW_POINTER_RECORD_LEN as u64, cells, old_keys));
                }
                updated_count = updated_count.saturating_add(1);
                overwrote_in_place = true;
                if checks_own_keys {
                    own_keys.updated.insert(row_id);
                    holding += OwnKeys::HELD;
                }
                if let Some(collect) = collect.as_deref_mut() {
                    holding += collect.push(returned_image.as_ref().unwrap_or(&row), undone);
                }
                // The overwrites wait in the log's own list as well.
                staged += STAGED_OVERWRITE;
                if updated_count % ROWS_BETWEEN_LOOKS == 0
                    && let Err(e) = held.more(staged - std::mem::replace(&mut charged, staged) + std::mem::take(&mut holding))
                    && versioned
                {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e.into());
                }
                continue;
            }

            // Many rows are written a run at a time (`table_rewrites`).
            let taken = runs.is_some() && rewrites::Rewrites::takes(&row_write);
            // One that is not comes after those before it, as it would alone.
            if let Some(run) = runs.as_mut().filter(|run| !taken && !run.is_empty())
                && let Err(e) = Box::pin(run.write(d, txn, written_by, &mut pending_filters)).await
            {
                d.io_pointers.abort_txn(txn).await;
                return Err(e);
            }
            if let Some(run) = runs.as_mut().filter(|_| taken) {
                let stored = match RowPointer::encode_row(&row_write, Some(&self.schema.compression)) {
                    Ok(stored) => stored,
                    Err(e) => {
                        d.io_pointers.abort_txn(txn).await;
                        return Err(e.into());
                    }
                };
                let cells = d.maintains_indexes().then(|| StagedCells::of(row_write, maintained.as_deref()));
                staged += cells.as_ref().map_or(0, |cells| cells.bytes() as u64);
                if !run.take(&mut pointer, record_pos, stored.into_slice(), cells, written_by)
                    && let Err(e) = Box::pin(pointer.delete(d.io_pointers.clone(), record_pos, Some(txn), written_by)).await
                {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e.into());
                }
                if (run.is_full() || staged > staged_at_most())
                    && let Err(e) = Box::pin(run.write(d, txn, written_by, &mut pending_filters)).await
                {
                    d.io_pointers.abort_txn(txn).await;
                    return Err(e);
                }
            } else {
                // Outside a transaction a row that does not grow is overwritten
                // in place (`RowPointer::update_encoded`): `.ixs` goes first, as
                // for `write_columns_in_place`.
                if written_by == FROZEN_TX {
                    self.gate.forfeit_snapshot().await?;
                }
                let update_result = pointer
                    .update_with_pointer_record_pos_compressed(
                        d.io_pointers.clone(),
                        d.io_rows.clone(),
                        record_pos,
                        &d.ids.last_row_id,
                        &d.len,
                        // Clustering is not implemented; every row goes to cluster 0.
                        #[cfg(feature = "enable_long_row")]
                        0u32,
                        &row_write,
                        // The columns that store their values compressed (`core::compression`).
                        &self.schema.compression,
                        Some(txn),
                        // A columnar table's row groups name slot ranges: a slot
                        // in one is never another row's.
                        (!self.schema.special.is_columnar()).then_some(&d.free_space),
                        written_by,
                    )
                    .await;
                // A version that cannot be stored (a value over the limit) fails
                // the statement: passed over, the client was told `UPDATE 0` and
                // the old value stayed.
                let relocated = match update_result {
                    Ok((_, relocated)) => relocated,
                    Err(e) => {
                        d.io_pointers.abort_txn(txn).await;
                        return Err(e.into());
                    }
                };

                {
                    if d.maintains_indexes() {
                        let old_slot = record_pos / ROW_POINTER_RECORD_LEN as u64;
                        match relocated {
                            // A fresh pointer was appended for the new version.
                            // Index it — but only clear the old slot when the
                            // version it holds is dead for everyone. Under
                            // versioning it is not: a snapshot older than this
                            // update is still entitled to read it, and clearing the
                            // fingerprint makes the scan prune the slot before it
                            // ever decodes the pointer, so the row vanishes for
                            // exactly the readers that should still see it.
                            // Reclamation clears it once no snapshot can reach it.
                            // Staged until the new version is durable — see
                            // `PendingFilterOp`.
                            Some(new_pos) => {
                                if written_by == FROZEN_TX {
                                    pending_filters.push(PendingFilterOp::Delete(old_slot));
                                }
                                let cells = StagedCells::of(row_write, maintained.as_deref());
                                staged += cells.bytes() as u64;
                                pending_filters.push(PendingFilterOp::Insert(new_pos / ROW_POINTER_RECORD_LEN as u64, cells, None));
                            }
                            // Overwritten in place: same slot, new fingerprints,
                            // and the old index keys go.
                            None => {
                                let cells = StagedCells::of(row_write, maintained.as_deref());
                                staged += cells.bytes() as u64;
                                pending_filters.push(PendingFilterOp::Insert(old_slot, cells, old_keys));
                            }
                        }
                    }
                }
            }
            // The rows of an open run are asked about with its last.
            let between_runs = runs.as_ref().is_none_or(|run| run.is_empty());

            updated_count = updated_count.saturating_add(1);
            #[cfg(feature = "columnar")]
            if self.schema.special.is_columnar() {
                stamped.push(record_pos / ROW_POINTER_RECORD_LEN as u64);
            }
            if checks_own_keys {
                own_keys.updated.insert(row_id);
                holding += OwnKeys::HELD;
            }
            if let Some(collect) = collect.as_deref_mut() {
                holding += collect.push(returned_image.as_ref().unwrap_or(&row), undone);
            }
            // As in the DELETE.
            if updated_count % ROWS_BETWEEN_LOOKS == 0
                && let Err(e) = held.more(staged - std::mem::replace(&mut charged, staged) + std::mem::take(&mut holding))
                && versioned
            {
                d.io_pointers.abort_txn(txn).await;
                return Err(e.into());
            }

            // An open transaction blocks checkpointing, so a statement running
            // over millions of rows would grow the log without bound. Break it
            // into batches once the log is due for a checkpoint. The statement
            // stays atomic, since every row written so far is a new version its
            // abort makes invisible, but not after an overwrite in place (see
            // `overwrote_in_place`).
            let full = staged > staged_at_most()
                && versioned
                && !overwrote_in_place
                && crate::core::wal::may_break_transaction(&*d.io_pointers);
            if between_runs && (full || (!overwrote_in_place && crate::core::wal::should_break_transaction(&*d.io_pointers))) {
                d.io_pointers.commit_durable(txn).await?;
                d.apply_pending_filters(&ticket, &mut pending_filters);
                #[cfg(test)]
                if full {
                    staged_test_hooks::PARTS.fetch_add(1, AtomicOrdering::Relaxed);
                }
                held.less(charged);
                (staged, charged) = (0, 0);
                txn = d.io_pointers.begin_txn();
            }
        }

        if let Some(run) = runs.as_mut()
            && let Err(e) = Box::pin(run.write(d, txn, written_by, &mut pending_filters)).await
        {
            d.io_pointers.abort_txn(txn).await;
            return Err(e);
        }
        // The row groups give these rows up before anything can commit.
        #[cfg(feature = "columnar")]
        if let Err(e) = crate::core::columnar::store::note_changes(self, &stamped).await {
            d.io_pointers.abort_txn(txn).await;
            return Err(e.into());
        }
        // The statement's last commit, when its caller has nothing left to
        // fail on either: its outcome record may go into the log ahead of
        // this commit's sync (`mvcc::commit_ahead`).
        let last_commit = (collect.is_none() && moves.is_none())
            .then(|| crate::core::mvcc::commit_ahead::at_last_commit(written_by))
            .flatten();
        d.io_pointers.commit_durable(txn).await?;
        drop(last_commit);
        d.apply_pending_filters(&ticket, &mut pending_filters);
        self.dead_stamps
            .fetch_add(updated_count, AtomicOrdering::Relaxed);
        self.write_generation.fetch_add(1, AtomicOrdering::AcqRel);

        if updated_count > 0 {
            self.invalidate_query_caches();
        }

        Ok(Some(updated_count))
    }
}

/// One insert counted in `IdSource::in_flight` until its id is taken.
pub(crate) struct IdsInFlight<'a>(&'a AtomicU64);

impl Drop for IdsInFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::AcqRel);
    }
}

/// The rows a join's key list names are read as they are up to this many;
/// past it the relation's own clause is asked for candidates to narrow them.
const KEY_LIST_TAKEN_AS_IS: u64 = 4096;

/// A filter predicate evaluated over this many slots costs about what one
/// row fetched and checked does (measured: half an instruction a slot for
/// each predicate, some thousand a row).
const MASK_SLOTS_PER_FETCH: u64 = 2048;

/// An index answer at most this long is scanned as it is; a longer one is
/// intersected with the filter's mask first. Below it, evaluating the mask
/// costs more than the fetches it could save.
const INDEX_ANSWER_TAKEN_AS_IS: u64 = 256;

/// Index rows `[start_slot, ..)` from authoritative storage.
///
/// A free function rather than a `Table` method so the maintenance task can run
/// it without holding a borrow of the table.
///
/// Deleted pointers are skipped, so their slots stay all-zero — which reads as
/// "matches nothing" and lets the filter prune tombstoned rows before their
/// pointer record is even decoded.
async fn backfill_into<S: StorageIO>(
    filters: &TableFilters,
    io_pointers: &Arc<S>,
    io_rows: &Arc<S>,
    fields: &SmallVec<[SchemaField; 20]>,
    start_slot: u64,
    // Epoch registry to register against, or `None` when reclamation is off and
    // nothing can move under the scan.
    readers: Option<&StdArc<ReaderRegistry>>,
    // The table's compaction gate, held a few rows at a time (`gate_turns`),
    // or `None` for a caller that holds it.
    compactions: Option<&tokio::sync::RwLock<()>>,
    // The table's transaction manager, once versioning is on: a row that
    // cannot be read whose deleter committed is an old version whose bytes
    // reclamation reused (below).
    versions: Option<&StdArc<ArcSwapOption<TransactionManager>>>,
) -> Result<u64> {
    // Held for the whole sweep. This reads rows by pointer just as a query does,
    // and is the one such reader that is not a query.
    let _read = match readers {
        Some(readers) => readers.enter(),
        None => ReadTicket::inert(),
    };
    let build = gate::build_token();
    // Before the first row is read: a slot a writer sets from here on keeps
    // the writer's code, never the older one this read (`watch_writers`).
    let _watch = filters.watch_writers(Proof::from(&build));

    // Read before the first slot: a batch is written, and the prefix cleared,
    // only if no renumbering (`Table::compact`, which runs between two turns
    // at its gate) began or ended since, or rows read under one numbering
    // would be indexed under another.
    let epoch = filters.renumber_epoch();
    let renumbered = || std::io::Error::other("slots were renumbered under the filter backfill");
    // Read while a renumbering runs (not worth waiting for): every batch and
    // the prefix clear would be refused anyway, and a scan now reads rows
    // while they move. The renumbering's own rebuild, or the next open's
    // backfill, indexes the table instead.
    if crate::core::filter::renumbering(epoch) {
        return Err(renumbered());
    }

    let fetch = Table::<S>::build_indexed_row_fetch(fields);
    if fetch.columns_fetching_data.is_empty() {
        if start_slot == 0 && !filters.clear_unindexed_prefix_at(Proof::from(&build), epoch) {
            return Err(renumbered());
        }
        return Ok(0);
    }

    // From here on nothing is read, not even the iterator's mapped chunk,
    // unless the epoch still stands at the start of the turn: a compaction
    // that ran between two has cut the files.
    let mut turns = GateTurns::start(compactions).await;
    if filters.renumber_epoch() != epoch {
        return Err(renumbered());
    }
    let mut iterator = RowPointerIterator::new(io_pointers.clone())
        .await
        .map_err(|e| std::io::Error::other(format!("{e:?}")))?;

    if start_slot > 0 {
        iterator
            .seek_to_byte_position(start_slot * ROW_POINTER_RECORD_LEN as u64)
            .await
            .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
    }

    let mut row = Row::default();
    let mut indexed: u64 = 0;
    // Slots whose row could not be read: never given codes, so the prefix
    // that keeps them candidates must not be cleared (below).
    let mut unread: u64 = 0;
    let mut first_unread: Option<(u64, String)> = None;
    // The deleters of rows that could not be read and have one: an old
    // version whose bytes were reclaimed is skipped, not unread (below).
    let mut superseded: Vec<TxId> = Vec::new();
    // The writers of rows that could not be read and have no deleter.
    let mut unborn: Vec<TxId> = Vec::new();
    #[cfg(test)]
    let failing = backfill_test_hooks::failing_slots(io_rows.get_location());

    // Rows are handed to the filter in runs so each column's lock is taken once
    // per run rather than once per row. A whole-table backfill is the largest
    // batch the engine has, and per-row locking is where its cost sits — see
    // `TableFilters::on_insert_batch` for the measurement.
    const BACKFILL_BATCH: usize = 256;
    let mut pending: Vec<(u64, SmallVec<[(u32, Vec<u8>); 32]>)> =
        Vec::with_capacity(BACKFILL_BATCH);

    loop {
        if turns.next().await && filters.renumber_epoch() != epoch {
            return Err(renumbered());
        }
        let next = iterator
            .next_row_pointer_with_offset()
            .await
            .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
        let Some((offset, pointer)) = next else { break };
        if (offset / ROW_POINTER_RECORD_LEN as u64).is_multiple_of(1024) && crate::core::auto_compact::ending() {
            return Err(std::io::Error::other("the server is stopping"));
        }

        #[cfg(test)]
        let injected = failing.contains(&(offset / ROW_POINTER_RECORD_LEN as u64));
        #[cfg(not(test))]
        let injected = false;
        let fetched = if injected {
            Err(std::io::Error::other("injected"))
        } else {
            pointer.fetch_row_reuse_async(&**io_rows, &fetch, &mut row).await.map_err(|e| std::io::Error::other(format!("{e:?}")))
        };
        if let Err(e) = fetched {
            // An old version (an UPDATE's or DELETE's) whose deleter
            // committed, that reclamation has since freed and reused: the
            // bytes at its pointer are another row's. No snapshot that can
            // still be taken sees it, and a query skips it by its xmax before
            // reading, so it is left all-zero ("matches nothing") like a
            // deleted pointer. Counted unread instead, it kept the filter's
            // unindexed prefix for good: on a production shard 899 of 927
            // slots of one table, and every busy table's filter pruned
            // nothing after each restart.
            // Judged after the scan: the open's backfill can start before
            // the table's versioning is switched on.
            if pointer.xmax != 0 {
                if first_unread.is_none() {
                    first_unread = Some((offset / ROW_POINTER_RECORD_LEN as u64, e.to_string()));
                }
                superseded.push(pointer.xmax);
                continue;
            }
            // A row of a transaction that never committed and no longer
            // runs: rolled back, or cut off by a crash between its pointer
            // and its bytes (a kill mid-INSERT leaves exactly this, "likely
            // misread header"). Nothing will ever see it, so it is skipped
            // like the old version above. Counted unread, it kept the prefix
            // at every open until a vacuum removed its pointer.
            if pointer.xmin > crate::core::mvcc::transaction::FROZEN_TX {
                if first_unread.is_none() {
                    first_unread = Some((offset / ROW_POINTER_RECORD_LEN as u64, e.to_string()));
                }
                unborn.push(pointer.xmin);
                continue;
            }
            // Unreadable here is not unreadable to a query, which may read
            // it later (the index build keeps such a slot for the same
            // reason). Skipped, it would read as having no value once the
            // prefix clears, and the filter would prune it: a row the query
            // matches, silently missing. So it stays a candidate.
            if first_unread.is_none() {
                first_unread = Some((offset / ROW_POINTER_RECORD_LEN as u64, e.to_string()));
            }
            unread += 1;
            continue;
        }

        let cols: SmallVec<[(u32, Vec<u8>); 32]> = row
            .columns
            .iter()
            .map(|c| (c.schema_id as u32, c.data.into_slice().to_vec()))
            .collect();

        pending.push((offset / ROW_POINTER_RECORD_LEN as u64, cols));
        if pending.len() == BACKFILL_BATCH {
            if !filters.backfill_batch_at(Proof::from(&build), epoch, &pending) {
                return Err(renumbered());
            }
            pending.clear();
        }
        indexed += 1;
    }
    // Nothing is read below.
    drop(iterator);
    drop(turns);
    #[cfg(test)]
    backfill_test_hooks::before_last_batch(io_rows.get_location()).await;
    if !filters.backfill_batch_at(Proof::from(&build), epoch, &pending) {
        return Err(renumbered());
    }

    let (reclaimed, never_written) = settle_unreadable(versions, &superseded, &unborn).await;
    unread += superseded.len() as u64 - reclaimed + unborn.len() as u64 - never_written;

    // Only a scan that started at the beginning, and read every row, can
    // vouch for the prefix. With a row unread the prefix stays: every slot
    // below it is a candidate (correct, unpruned) until the next open's
    // backfill. A scan from a later slot needs nothing: the frontier stops
    // at the first slot it did not index (`valid_upto`).
    if unread > 0 {
        // Named, with the first failure: the count alone said neither which
        // table nor why (a cloud shard logged it at every open).
        let (slot, why) = first_unread.unwrap_or_default();
        log::warn!(
            "Filter backfill of {} could not read {} rows from slot {} (the first at slot {}: {}); the filter prunes none of them",
            io_rows.get_name(), unread, start_slot, slot, why
        );
    } else if start_slot == 0 && !filters.clear_unindexed_prefix_at(Proof::from(&build), epoch) {
        return Err(renumbered());
    }
    info!(
        "Filter backfill indexed {} rows from slot {} ({} reclaimed old versions and {} rows of transactions that never committed skipped)",
        indexed, start_slot, reclaimed, never_written
    );
    Ok(indexed)
}

/// Of the rows the backfill could not read: how many of `deleters` committed
/// (old versions whose bytes reclamation reused), and how many of `writers`
/// never committed and never will (rolled back, or cut off by a crash).
/// Waits up to ten seconds for the table's versioning to be switched on (an
/// open's backfill starts before it); without it, none of either.
async fn settle_unreadable(
    versions: Option<&StdArc<ArcSwapOption<TransactionManager>>>,
    deleters: &[TxId],
    writers: &[TxId],
) -> (u64, u64) {
    use crate::core::mvcc::transaction::TxOutcome;
    let Some(versions) = versions.filter(|_| !deleters.is_empty() || !writers.is_empty()) else {
        return (0, 0);
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let manager = loop {
        if let Some(m) = versions.load_full() {
            break m;
        }
        if std::time::Instant::now() >= deadline {
            return (0, 0);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    let reclaimed = deleters.iter().filter(|&&x| manager.outcome(x) == TxOutcome::Committed).count() as u64;
    // Read first: nothing below it is in flight, so an outcome read after
    // it that is not "committed" stays so (a crashed run's transaction
    // answers "in progress" for good).
    let oldest_active = manager.oldest_active();
    let never_written =
        writers.iter().filter(|&&x| x < oldest_active && manager.outcome(x) != TxOutcome::Committed).count() as u64;
    (reclaimed, never_written)
}

/// Fills `indexes` from every version on disk.
///
/// Holds a reader epoch for the reason the filter backfill does: it reads row
/// bytes by pointer, and an extent reclaimed underneath it would be keyed
/// with another row's value. Deleted pointers are skipped by the iterator.
/// A version still visible to an old snapshot is indexed like any other,
/// and vacuum forgets it once nothing can reach it.
///
/// Writers maintain the indexes while this runs, so a version written after
/// the scan passed its slot is indexed by its writer. One the scan reaches
/// as well is simply added twice, which a set ignores.
///
/// Stops where a compaction ran between two turns at its gate: the files it
/// was reading were cut. What it indexed is of no use then, and the caller's
/// `set_ready_at` refuses it by the epoch.
async fn build_indexes<S: StorageIO>(
    indexes: &crate::core::index::TableIndexes,
    io_pointers: &Arc<S>,
    io_rows: &Arc<S>,
    fields: &SmallVec<[SchemaField; 20]>,
    readers: Option<&StdArc<ReaderRegistry>>,
    // As in `backfill_into`.
    compactions: Option<&tokio::sync::RwLock<()>>,
    // The first slot to index: 0 for a build, a crash delta's base after a
    // snapshot load (`index_store::load::open_indexes`).
    from_slot: u64,
) -> Result<u64> {
    let _read = match readers {
        Some(readers) => readers.enter(),
        None => ReadTicket::inert(),
    };
    let build = gate::build_token();
    let fetch = Table::<S>::build_fetch_for(fields, &indexes.columns());
    let mut turns = GateTurns::start(compactions).await;
    let epoch = indexes.epoch();
    let mut iterator = RowPointerIterator::new(io_pointers.clone())
        .await
        .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
    if from_slot > 0 {
        iterator
            .seek_to_byte_position(from_slot * ROW_POINTER_RECORD_LEN as u64)
            .await
            .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
    }
    let mut row = Row::default();
    let mut built = 0u64;
    loop {
        if turns.next().await && indexes.epoch() != epoch {
            return Ok(built);
        }
        let next = iterator
            .next_row_pointer_with_offset()
            .await
            .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
        let Some((offset, pointer)) = next else { break };
        let slot = offset / ROW_POINTER_RECORD_LEN as u64;
        if slot.is_multiple_of(1024) && crate::core::auto_compact::ending() {
            return Err(std::io::Error::other("the server is stopping"));
        }
        if pointer
            .fetch_row_reuse_async(&**io_rows, &fetch, &mut row)
            .await
            .is_err()
        {
            // Unreadable here is not unreadable to the query, which may
            // succeed later: kept as a candidate in every index.
            indexes.index_unreadable(Proof::from(&build), slot);
            continue;
        }
        indexes.index_row(Proof::from(&build), slot, &|wo| {
            row.columns
                .iter()
                .find(|c| c.schema_id as u32 == wo)
                .map(|c| c.data.into_slice())
        });
        built += 1;
    }
    Ok(built)
}

/// Ends a renumbering that [`Table::compact`] began, on every way out of it.
struct RenumberingGuard<'a> {
    filters: Option<&'a TableFilters>,
    indexes: Option<&'a crate::core::index::TableIndexes>,
    /// The compaction's ticket, held across the whole renumbering: the end
    /// is a mutation like the beginning.
    ticket: &'a WriteTicket,
}

impl Drop for RenumberingGuard<'_> {
    fn drop(&mut self) {
        let ticket = self.ticket;
        if let Some(filters) = self.filters {
            // A compaction that fails from here on leaves the filter demoted
            // in memory, and no seal captures a demoted filter (§3 step 3).
            filters.end_renumbering(Proof::from(ticket));
        }
        if let Some(indexes) = self.indexes {
            indexes.invalidate(Proof::from(ticket));
        }
    }
}

/// What [`Table::compact`] does, decided before it does any of it: the live
/// records in slot order, how many are dead, the row moves and the length the
/// rows pack to. Every row to move is read once here, so that one that cannot
/// be read is found while the table is still as it was.
async fn plan_compaction<S: StorageIO>(
    d: &TableData<S>,
    horizon: &VersionHorizon,
) -> std::io::Result<(Vec<LiveRecord>, u64, Vec<(usize, u64)>, u64)> {
    // Packing the rows would write over them.
    if let Some((from, len)) = d.io_rows.unaccounted().first() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "{len} bytes at {from} of the rows file are not accounted for, and are kept until the server is \
                 restarted: check the data directory first (docs/checking-a-data-directory.md)"
            ),
        ));
    }
    let rows_len = d.io_rows.get_len().await;
    let (live, dead) = collect_live(&*d.io_pointers, rows_len, horizon).await?;
    let (moves, compacted_rows_len) = plan_row_moves(&live)?;
    let mut buffer: Vec<u8> = Vec::new();
    let mut asking = Asking::default();
    for &(index, _) in &moves {
        if let Some(why) = asking.after(buffer.len()) {
            return Err(why);
        }
        read_row_to_move(&*d.io_rows, &live[index], &mut buffer).await?;
    }
    Ok((live, dead, moves, compacted_rows_len))
}

/// Asks, every so many rows or bytes, whether a compaction is to stop: once
/// a row would cost short rows more than it is worth.
#[derive(Default)]
struct Asking {
    rows: u32,
    bytes: usize,
}

impl Asking {
    const ROWS: u32 = 64;
    const BYTES: usize = 1 << 20;

    /// One more row, after one of `bytes`: why to stop, if so.
    fn after(&mut self, bytes: usize) -> Option<std::io::Error> {
        self.rows += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        if self.rows < Self::ROWS && self.bytes < Self::BYTES {
            return None;
        }
        *self = Self::default();
        asked_to_stop()
    }
}

/// Reads the whole row `record` names into `buffer`.
async fn read_row_to_move<S: StorageIO>(io_rows: &S, record: &LiveRecord, buffer: &mut Vec<u8>) -> std::io::Result<()> {
    buffer.clear();
    buffer.resize(record.pointer.length as usize, 0);
    let mut read_at = record.pointer.position;
    #[cfg(test)]
    let failed = compact_test_hooks::unreadable(record.slot);
    #[cfg(not(test))]
    let failed: std::io::Result<()> = Ok(());
    let read = match failed {
        Ok(()) => io_rows.read_data_into_buffer(&mut read_at, buffer).await,
        Err(e) => Err(e),
    };
    read.map_err(|e| {
        std::io::Error::new(
            e.kind(),
            format!("the row in slot {} at {} could not be read: {e}", record.slot, record.pointer.position),
        )
    })
}

/// Failpoints inside [`Table::compact`], for the tests that need it to fail
/// at a chosen point. Thread-local: the caller runs `compact` on its own task.
#[cfg(test)]
pub(crate) mod compact_test_hooks {
    thread_local! {
        /// Fails `compact` once this many pointer records have moved in phase
        /// 2, after committing those moves.
        pub static FAIL_PHASE2_AFTER_SLOT_MOVES: std::cell::Cell<Option<u64>> =
            const { std::cell::Cell::new(None) };
        /// Fails `compact` once this many rows have moved in phase 1, after
        /// committing those moves.
        pub static FAIL_PHASE1_AFTER_ROW_MOVES: std::cell::Cell<Option<u64>> =
            const { std::cell::Cell::new(None) };
        /// Makes the row at this slot unreadable to `compact` after this many
        /// reads of it that succeed: 0 fails the check before anything moves,
        /// 1 the move itself.
        pub static UNREADABLE_ROW: std::cell::Cell<Option<(u64, u32)>> = const { std::cell::Cell::new(None) };
        /// Called before each row move of phase 1 with how many were made.
        pub static BEFORE_ROW_MOVE: std::cell::RefCell<Option<Box<dyn Fn(u64)>>> =
            const { std::cell::RefCell::new(None) };
        /// Set by `compact` to 1 when it starts waiting for the compaction
        /// gate and to 2 once it holds it, so a test can tell a compaction
        /// that is blocked on the gate from one that is running.
        pub static GATE_PROBE: std::cell::RefCell<Option<std::sync::Arc<std::sync::atomic::AtomicU8>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn unreadable(slot: u64) -> std::io::Result<()> {
        UNREADABLE_ROW.with(|h| match h.get() {
            Some((s, 0)) if s == slot => {
                h.set(None);
                Err(std::io::Error::other("injected read failure"))
            }
            Some((s, n)) if s == slot => {
                h.set(Some((s, n - 1)));
                Ok(())
            }
            _ => Ok(()),
        })
    }

    pub(super) fn before_row_move(made: u64) {
        BEFORE_ROW_MOVE.with(|h| {
            if let Some(h) = h.borrow().as_ref() {
                h(made);
            }
        });
    }

    pub(super) fn gate_point(state: u8) {
        GATE_PROBE.with(|p| {
            if let Some(p) = p.borrow().as_ref() {
                p.store(state, std::sync::atomic::Ordering::Release);
            }
        });
    }
}

/// Parks a filter backfill between the rows it read and the batch it
/// writes, for the tests of writers in that window.
/// Test-only: a close that skips its seal, process-wide while set (P5b-2's
/// mutation of the seal at close, and its tests' baseline).
#[cfg(test)]
pub(crate) mod close_seal_hooks {
    use std::sync::atomic::{AtomicBool, Ordering};

    static SKIP: AtomicBool = AtomicBool::new(false);

    pub(crate) fn set_skipped(skip: bool) {
        SKIP.store(skip, Ordering::SeqCst);
    }

    pub(crate) fn skipped() -> bool {
        SKIP.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
pub(crate) mod backfill_test_hooks {
    use std::sync::Arc;

    #[derive(Default)]
    pub(crate) struct Park {
        /// Notified once the backfill has read its rows and is parked.
        pub read: tokio::sync::Notify,
        /// Notify to let it write them.
        pub release: tokio::sync::Notify,
    }

    static PARK: parking_lot::Mutex<Option<(String, Arc<Park>)>> = parking_lot::Mutex::new(None);

    /// Parks the next backfill of a table whose rows are in `dir` before it
    /// writes its last batch.
    pub(crate) fn arm(dir: &str) -> Arc<Park> {
        let park = Arc::new(Park::default());
        *PARK.lock() = Some((dir.to_string(), park.clone()));
        park
    }

    static FAILING: parking_lot::Mutex<Vec<(String, u64)>> = parking_lot::Mutex::new(Vec::new());

    /// Every backfill of a table whose rows are in `dir` fails to read slot
    /// `slot` until [`clear_failing`].
    pub(crate) fn fail_slot(dir: &str, slot: u64) {
        FAILING.lock().push((dir.to_string(), slot));
    }

    pub(crate) fn clear_failing(dir: &str) {
        FAILING.lock().retain(|(d, _)| d != dir);
    }

    pub(super) fn failing_slots(dir: Option<String>) -> Vec<u64> {
        let Some(dir) = dir else { return Vec::new() };
        FAILING.lock().iter().filter(|(d, _)| *d == dir).map(|(_, s)| *s).collect()
    }

    pub(super) async fn before_last_batch(dir: Option<String>) {
        let park = {
            let mut g = PARK.lock();
            match (g.as_ref(), dir) {
                (Some((at, _)), Some(dir)) if *at == dir => g.take().map(|(_, p)| p),
                _ => None,
            }
        };
        if let Some(park) = park {
            park.read.notify_one();
            park.release.notified().await;
        }
    }
}

/// Failures no file can be made to produce on demand. Thread-local, so set
/// them from a current-thread runtime.
#[cfg(test)]
pub(crate) mod partition_test_hooks {
    thread_local! {
        /// The next `open_partition` fails reading its pointer file.
        pub(crate) static FAIL_POINTER_OPEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
}

#[cfg(test)]
mod cache_generation_tests {
    use super::next_cache_generation;

    /// Two `Table`s over the same files must never share a cache generation.
    ///
    /// Two ways to get a second instance over the same `cache_scope`, and
    /// nothing retires the old entries in either:
    ///
    /// * `DROP TABLE t; CREATE TABLE t;` — rebuilds under an identical scope.
    /// * **`ALTER TABLE`** — every `reload_table` caller is an ALTER path, and
    ///   `ADD COLUMN` rewrites every row under a new layout first, so the
    ///   cached pointers name positions that no longer hold those rows. This is
    ///   the one an application reaches during an ordinary migration.
    ///
    /// If the new instance restarted at 0 it would hit those entries.
    #[test]
    fn every_table_starts_at_a_generation_no_earlier_table_used() {
        let a = next_cache_generation();
        let b = next_cache_generation();
        let c = next_cache_generation();
        assert!(b > a, "{} !> {}", b, a);
        assert!(c > b, "{} !> {}", c, b);
        // Never zero: a stale entry from a table that predates this fix — or a
        // default-constructed generation — must not match a fresh table.
        assert!(a > 0);
    }
}

#[cfg(test)]
mod candidate_mask_tests {
    use super::{leading_excluded, mask_is_worth_using};

    #[test]
    fn leading_excluded_counts_whole_zero_words_then_the_partial_one() {
        // Two empty words, then the first candidate at bit 3 of the third.
        assert_eq!(leading_excluded(&[0, 0, 0b1000, u64::MAX]), 64 + 64 + 3);

        // First slot is a candidate: nothing is skipped.
        assert_eq!(leading_excluded(&[1, u64::MAX]), 0);

        // Nothing survives anywhere: every slot the words cover is skipped.
        assert_eq!(leading_excluded(&[0, 0, 0, 0]), 256);

        // An empty mask has no leading run to speak of.
        assert_eq!(leading_excluded(&[]), 0);

        // The top bit of a word is still found rather than rolled past.
        assert_eq!(leading_excluded(&[1u64 << 63]), 63);
    }

    /// The regression this exists for: a mask that barely prunes overall but
    /// excludes a long leading run must be kept.
    #[test]
    fn a_mask_that_prunes_late_is_kept_even_when_it_barely_prunes_at_all() {
        // The shape of `WHERE id >= 99995 LIMIT 5` over 1M rows: ~90% of the
        // table survives, so the ratio test alone rejects it...
        assert!(!mask_is_worth_using(0.90, 0.5, 0, 10_000, true));
        // ...but the same ratio with ~100k slots skipped up front is exactly
        // the case that was costing a real query 5.6 ms on every repeat.
        assert!(mask_is_worth_using(0.90, 0.5, 99_995, 10_000, true));
    }

    /// The leading-run exception exists for scans that stop early. A scan that
    /// reads the whole table would pay the per-record test across all of it to
    /// save one batch of fetches — so without a limit, only the ratio counts.
    #[test]
    fn a_late_pruning_mask_is_rejected_when_the_scan_cannot_stop_early() {
        // Identical to the accepted case above but for `can_stop_early`.
        assert!(mask_is_worth_using(0.90, 0.5, 99_995, 10_000, true));
        assert!(!mask_is_worth_using(0.90, 0.5, 99_995, 10_000, false));
    }

    #[test]
    fn a_broadly_pruning_mask_is_still_kept_with_no_leading_run() {
        assert!(mask_is_worth_using(0.10, 0.5, 0, 10_000, true));
        // A broad prune needs no help from early termination.
        assert!(mask_is_worth_using(0.10, 0.5, 0, 10_000, false));
    }

    /// A mask that neither prunes broadly nor starts late is still rejected —
    /// the per-record test would not pay for itself.
    #[test]
    fn a_mask_that_does_neither_is_still_rejected() {
        assert!(!mask_is_worth_using(0.99, 0.5, 9_999, 10_000, true));
        // Exactly at the threshold is worth it, one short of it is not.
        assert!(mask_is_worth_using(0.99, 0.5, 10_000, 10_000, true));
    }
}

#[cfg(test)]
#[path = "snapshot_order_tests.rs"]
mod snapshot_order_tests;

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[path = "table_load.rs"]
pub(crate) mod load;
#[cfg(feature = "columnar")]
#[path = "table_column_keys.rs"]
mod column_keys;
#[path = "table_seal.rs"]
pub(crate) mod table_seal;

#[path = "table_audit.rs"]
pub(crate) mod table_audit;
#[path = "table_counts.rs"]
pub mod counts;
#[path = "table_checksums.rs"]
pub(crate) mod table_checksums;
#[path = "table_serials.rs"]
pub(crate) mod serials;
#[path = "table_rewrites.rs"]
mod rewrites;
pub(crate) use rewrites::enabled as write_runs_enabled;

/// A version's standing in a uniqueness check, before the running set is
/// asked about it ([`Table::occupancy`], [`Table::settle_occupancy`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Occupancy {
    /// Holds the key, written by the checking transaction itself.
    Held,
    /// Holds the key; its creator is still in progress.
    InFlight(TxId),
    /// Holds the key; its creator's commit is recorded.
    Committed(TxId),
    /// Its deleter's commit is recorded: free, once that is retired.
    DeletedBy(TxId),
    /// Free: its deleter committed after the check's snapshot and is retired.
    Superseded(TxId),
}

impl Occupancy {
    /// Deleted by a transaction that committed after the check's snapshot was
    /// taken: free, but the version that replaced it may be one the check's
    /// sample of the index or filter predates ([`Supersessions`]). A delete
    /// the snapshot sees was applied, replacement and all, before the sample.
    fn superseded(occupancy: Option<Occupancy>, visibility: &Visibility) -> bool {
        match occupancy {
            Some(Occupancy::Superseded(_)) => true,
            Some(Occupancy::DeletedBy(deleter)) => !visibility.sees_delete(deleter),
            _ => false,
        }
    }
}

/// The versions a uniqueness check skipped as [`Occupancy::superseded`], so
/// the check can tell when its sample may have missed a replacement.
///
/// A check samples the candidates (an index descent, a filter bitmap, the
/// pointer file's length), then reads each. An `UPDATE` relocating a row
/// writes the new version, applies its index and filter entries once its
/// batch is durable, and commits after that. So a delete the check's snapshot
/// shows was applied before the sample and its replacement is among the
/// candidates. One the snapshot does not show may have been applied after the
/// sample: reading the old version then finds it free, and the new one was
/// never a candidate, so the key's holder is missed and a duplicate admitted.
/// Every such version is noted here, and the check samples again whenever a
/// round meets one it had not seen. The new sample starts after the old
/// version read as free, so after its deleter's entries were applied: it
/// finds the replacement, or that replacement superseded in turn, which
/// is new and starts another round. Finitely many, since each needs a commit.
///
/// It replaces holding every key stripe across an `UPDATE`'s rewrite, which
/// closed the same window by keeping inserts out of it: under a stream of
/// range updates, inserts of new keys ran at a tenth of their pace.
#[derive(Default)]
struct Supersessions {
    seen: std::collections::HashSet<(u64, TxId, TxId)>,
    fresh: bool,
}

impl Supersessions {
    /// A bound no real workload reaches: each round needs another commit
    /// replacing a version of this very key while the check runs.
    const MAX_ROUNDS: usize = 1_000;

    fn note(&mut self, pointer: &RowPointer) {
        if self.seen.insert((pointer.row_id(), pointer.xmin, pointer.xmax)) {
            self.fresh = true;
        }
    }

    /// Whether the round just finished met a version it had not seen, and
    /// starts the next one.
    fn take_fresh(&mut self) -> bool {
        std::mem::take(&mut self.fresh)
    }

    /// Retryable, as a key in flight is: the statement replays.
    fn exhausted(retryable: &str) -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            format!(
                "a uniqueness check met a key replaced {} times while it ran{}",
                Self::MAX_ROUNDS,
                retryable
            ),
        )
    }
}

/// The running set's minimum, read once per uniqueness check, the first time
/// a version needs it ([`Table::occupancy`]): every id below it has left the
/// running set for good. `TransactionManager::oldest_active` is that minimum
/// (or the next id when nothing runs), never an oldest snapshot or any other
/// horizon; ids enter the running set only as they are handed out, at the
/// next id, so the minimum never falls below a value once read.
#[derive(Default)]
struct RunningFloor(Option<TxId>);

impl RunningFloor {
    /// Whether `id`'s recorded commit is retired for good: below the floor.
    /// At or above it the running set itself must be asked.
    fn retired(&mut self, manager: &crate::core::mvcc::transaction::TransactionManager, id: TxId) -> bool {
        id < *self.0.get_or_insert_with(|| manager.oldest_active())
    }
}

#[cfg(test)]
mod occupancy_floor_tests {
    use super::*;
    use crate::core::mvcc::transaction::TransactionManager;

    type T = Table<crate::core::storage_providers::file_sync::LocalStorageProvider>;

    fn version(xmin: TxId, xmax: TxId) -> RowPointer {
        let mut pointer = RowPointer::from_slice(&[0u8; ROW_POINTER_RECORD_LEN]);
        pointer.deleted = false;
        pointer.xmin = xmin;
        pointer.xmax = xmax;
        pointer
    }

    /// A version whose creator or deleter is below the running set's minimum
    /// is decided before its row is fetched: a delete retired long ago frees
    /// the key at once, and an old committed insert holds it, with no
    /// question to the running set left for after the fetch. A deleter at or
    /// above the minimum is left to `settle_occupancy`, even one already
    /// retired: the floor is the running set's minimum, not the next id or
    /// any later horizon, which would wave a committing delete through.
    ///
    /// Mutations: `RunningFloor::retired` answers false (the old delete comes
    /// back as `DeletedBy`, to be fetched and asked about, and the old insert
    /// as `Committed`); the floor read is `next_id` (the delete above the
    /// running minimum comes back free, unasked).
    #[test]
    fn versions_below_the_running_floor_are_decided_before_the_fetch() {
        let m = std::sync::Arc::new(TransactionManager::in_memory());
        let inserted = m.begin();
        m.commit(inserted);
        let deleted = m.begin();
        m.commit(deleted);
        // Holds the running set's minimum here, above both.
        let running = m.begin();
        let later = m.begin();
        m.commit(later);
        let writer = m.begin();
        let visibility = crate::core::mvcc::Visibility::for_snapshot(m.snapshot(writer), m.clone());
        assert_eq!(m.oldest_active(), running);

        let mut floor = RunningFloor::default();
        assert_eq!(T::occupancy(&m, &version(inserted, deleted), writer, &visibility, &mut floor), None);
        assert_eq!(
            T::occupancy(&m, &version(inserted, NO_TX), writer, &visibility, &mut floor),
            Some(Occupancy::Held)
        );
        assert_eq!(
            T::occupancy(&m, &version(inserted, later), writer, &visibility, &mut floor),
            Some(Occupancy::DeletedBy(later)),
            "a delete above the running minimum was decided without asking the running set"
        );
        assert_eq!(
            T::occupancy(&m, &version(later, NO_TX), writer, &visibility, &mut floor),
            Some(Occupancy::Committed(later))
        );
        // And settled: both retired, so free and held.
        assert_eq!(T::settle_occupancy(Some(&m), Some(Occupancy::DeletedBy(later))), None);
        assert_eq!(T::settle_occupancy(Some(&m), Some(Occupancy::Committed(later))), Some(false));
        let _ = running;
    }

    /// A retired delete the check's snapshot does not see is `Superseded`,
    /// the one case that makes the check sample again (`Supersessions`); one
    /// it sees is still decided unfetched. Every old delete came back
    /// `Superseded` when this keyed on retirement alone, so every insert of a
    /// key with history fetched dead versions and sampled twice.
    #[test]
    fn only_a_delete_the_snapshot_missed_is_superseded() {
        let m = std::sync::Arc::new(TransactionManager::in_memory());
        let inserted = m.begin();
        m.commit(inserted);
        let seen = m.begin();
        m.commit(seen);
        // Running when the writer's snapshot is taken, committed after it.
        let missed = m.begin();
        let running = m.begin();
        let writer = m.begin();
        let visibility = crate::core::mvcc::Visibility::for_snapshot(m.snapshot(writer), m.clone());
        m.commit(missed);
        assert_eq!(m.oldest_active(), running, "both deletes are below the floor");

        let mut floor = RunningFloor::default();
        assert_eq!(T::occupancy(&m, &version(inserted, seen), writer, &visibility, &mut floor), None);
        assert_eq!(
            T::occupancy(&m, &version(inserted, missed), writer, &visibility, &mut floor),
            Some(Occupancy::Superseded(missed))
        );
        assert!(Occupancy::superseded(Some(Occupancy::Superseded(missed)), &visibility));
        // A recorded delete is told apart the same way once it settles free.
        assert!(Occupancy::superseded(Some(Occupancy::DeletedBy(missed)), &visibility));
        assert!(!Occupancy::superseded(Some(Occupancy::DeletedBy(seen)), &visibility));
        let _ = running;
    }

    /// A creator that commits between `occupancy`'s read of its outcome and
    /// its look at the running set still holds its key. A commit records its
    /// outcome and then leaves the running set, so the first read can say
    /// `InProgress` and the second "not running": read as a dead process's
    /// version, it was skipped, and two concurrent undeletes under a partial
    /// unique index both went live (`partial_unique_index`). One that aborts
    /// in that window holds nothing.
    ///
    /// Mutation: drop the second outcome read (the version comes back `None`).
    #[test]
    fn a_creator_finishing_between_the_reads_is_judged_by_its_outcome() {
        let m = std::sync::Arc::new(TransactionManager::in_memory());
        let committed = m.begin();
        let aborted = m.begin();
        let writer = m.begin();
        let visibility = crate::core::mvcc::Visibility::for_snapshot(m.snapshot(writer), m.clone());

        let committing = m.clone();
        occupancy_test_hook::arm(move || committing.commit(committed));
        let mut floor = RunningFloor::default();
        assert_eq!(
            T::occupancy(&m, &version(committed, NO_TX), writer, &visibility, &mut floor),
            Some(Occupancy::Held),
            "a version whose creator committed between the reads was skipped as a dead process's"
        );

        let aborting = m.clone();
        occupancy_test_hook::arm(move || aborting.abort(aborted));
        let mut floor = RunningFloor::default();
        assert_eq!(T::occupancy(&m, &version(aborted, NO_TX), writer, &visibility, &mut floor), None);
    }
}

/// A step run inside `occupancy` between its read of the creator's outcome
/// and its look at the running set, for one call on this thread.
#[cfg(test)]
pub(crate) mod occupancy_test_hook {
    use std::cell::RefCell;

    thread_local! {
        static HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(crate) fn arm(step: impl FnOnce() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(step)));
    }

    pub(super) fn between_reads() {
        if let Some(step) = HOOK.with(|h| h.borrow_mut().take()) {
            step();
        }
    }
}

#[path = "table_maintenance.rs"]
pub(crate) mod table_maintenance;
