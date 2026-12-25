use std::{any::Any, future::Future, io::SeekFrom, sync::Arc};

pub type IOError = std::io::Error;
pub type IOResult<T> = std::result::Result<T, IOError>;

/// Marks a commit failure as permanent rather than transient.
///
/// The write-ahead log poisons itself when a flush fails, because on Linux the
/// kernel may drop the dirty pages after reporting the error — so a retry could
/// return success while the data is gone. A caller that treats this like a
/// transient failure and retries will never make progress; one that treats a
/// transient failure as permanent gives up too early. The distinction has to
/// survive the trait boundary, and an `io::Error` has nowhere else to carry it.
pub const POISONED_LOG: &str = "wal-poisoned";

/// Whether a commit failure is the permanent kind. See [`POISONED_LOG`].
#[inline]
pub fn is_poisoned(error: &IOError) -> bool {
    error.to_string().contains(POISONED_LOG)
}

/// A read-only window onto a provider's backing storage.
///
/// Lets a caller parse records straight out of a memory map instead of copying
/// a chunk into its own buffer first. The guard owns a handle to whatever backs
/// the bytes, so the region stays mapped even if the provider re-maps the file
/// in the meantime.
pub struct BorrowedBytes {
    /// Keeps the backing store (a mapping, a buffer) alive for our lifetime.
    _owner: Arc<dyn Any + Send + Sync>,
    ptr: *const u8,
    len: usize,
    /// The file's in-place write count, when its bytes can be rewritten under
    /// the borrow: a reader decodes a record between `read_begin` and
    /// `read_valid` and decodes it again if they disagree (`inplace_seq`).
    seq: Option<Arc<super::inplace_seq::InPlaceSeq>>,
}

// SAFETY: the bytes are read-only for the guard's lifetime and `_owner` keeps
// the region alive; no interior mutation is performed through this type.
unsafe impl Send for BorrowedBytes {}
unsafe impl Sync for BorrowedBytes {}

impl BorrowedBytes {
    /// # Safety
    /// `ptr..ptr+len` must remain mapped and readable for as long as `owner` is
    /// held, and must not be deallocated or unmapped while this guard lives.
    #[inline]
    pub unsafe fn new(owner: Arc<dyn Any + Send + Sync>, ptr: *const u8, len: usize) -> Self {
        Self {
            _owner: owner,
            ptr,
            len,
            seq: None,
        }
    }

    /// The same bytes, read under `seq` (see the field).
    #[inline]
    pub fn with_seq(mut self, seq: Arc<super::inplace_seq::InPlaceSeq>) -> Self {
        self.seq = Some(seq);
        self
    }

    /// The count readers of these bytes check, if they can be rewritten.
    #[inline(always)]
    pub fn seq(&self) -> Option<&Arc<super::inplace_seq::InPlaceSeq>> {
        self.seq.as_ref()
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: upheld by the constructor's contract.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

#[allow(async_fn_in_trait)]
pub trait StorageIO: Clone + Sync + Send + 'static {
    fn verify_data(&self, position: u64, buffer: &[u8])
    -> impl Future<Output = bool> + Send + Sync;

    fn write_data(&self, position: u64, buffer: &[u8]) -> impl Future<Output = ()> + Send + Sync;

    fn write_data_seek(
        &self,
        seek: SeekFrom,
        buffer: &[u8],
    ) -> impl Future<Output = ()> + Send + Sync;

    fn read_data_into_buffer(
        &self,
        position: &mut u64,
        buffer: &mut [u8],
    ) -> impl Future<Output = Result<(), std::io::Error>> + Send + Sync;

    fn read_vectored(
        &self,
        reads: &mut [(u64, &mut [u8])],
    ) -> impl Future<Output = Result<(), std::io::Error>> + Send + Sync;

    /// Synchronous fast path for `read_vectored`. Returns `true` if every read
    /// was fully satisfied without blocking (e.g. all data resident in mmap),
    /// in which case callers must NOT call `read_vectored` for the same reads.
    /// Default impl returns `false` (no fast path); the caller must fall back
    /// to the async `read_vectored`.
    #[inline(always)]
    fn try_read_vectored_sync(&self, _reads: &mut [(u64, &mut [u8])]) -> bool {
        false
    }

    /// Runs `read` over this storage's resident bytes (those a
    /// [`Self::try_read_vectored_sync`] would copy from), so a reader that
    /// writes what it reads somewhere else copies each byte once. `None`
    /// when this storage has no such bytes to lend or `read` gives up.
    ///
    /// `read` may run more than once: a pass an in-place write overlapped is
    /// discarded and repeated, so it must start over each time it is called
    /// and leave nothing behind from an earlier call.
    #[inline(always)]
    fn try_with_resident(&self, _read: &mut dyn FnMut(&[u8]) -> bool) -> bool {
        false
    }

    /// [`Self::try_with_resident`] only when the bytes lent are the whole
    /// of the storage, to its length now: `false`, `read` not run, when the
    /// resident bytes stop short of it. A file's mapping does until it is
    /// made again, which appends alone bring about only every few megabytes
    /// ([`Self::refresh_resident`]).
    ///
    /// For a reader that takes the length of what it is lent as the length
    /// of the storage: a table's pointer records, whose count is where the
    /// rows appended since begin.
    #[inline(always)]
    fn try_with_whole_resident(&self, _read: &mut dyn FnMut(&[u8]) -> bool) -> bool {
        false
    }

    /// Brings the resident bytes up to the storage's length, when they stop
    /// short of it and were not brought up within the last few milliseconds.
    /// `true` when it did, and a read that was refused for their being short
    /// is worth trying again.
    fn refresh_resident(&self) -> bool {
        false
    }

    /// [`Self::try_read_vectored_sync`] for a batch of rows' fixed-width
    /// cells. `rows` is each row's start (and its length, which this does
    /// not read); `cells` is each cell's offset within a row and its width.
    /// Cell `c` of every row, in `rows`' order, is appended to `out[c]`.
    ///
    /// `true` when every cell was copied without blocking. `false` when this
    /// storage has no such path or could not serve some cell that way; the
    /// buffers of `out` are then as long as they were, and the caller reads
    /// the cells another way. A scan for cells reads four cells of each of a
    /// few thousand rows at a time, and one position, one slice and one
    /// `memmove` per cell was most of what the read cost.
    #[inline(always)]
    fn try_read_cells_sync(&self, _rows: &[(u64, u64)], _cells: &[(u32, u32)], _out: &mut [&mut Vec<u8>]) -> bool {
        false
    }

    fn append_data(&self, buffer: &[u8], immediate: bool)
    -> impl Future<Output = ()> + Send + Sync;

    /// Appends `buffer` and returns the byte offset the data was written at.
    ///
    /// Implementations MUST determine the offset atomically with the append:
    /// two concurrent callers have to receive distinct offsets that each match
    /// where their own bytes actually landed.
    ///
    /// Anything that records a location to read back later — a row pointer, an
    /// index entry — must obtain it from here. Pairing `get_len()` with
    /// `append_data()` looks equivalent but is not: another task can append
    /// between the two calls, so the offset ends up describing someone else's
    /// bytes.
    fn append_data_returning_offset(
        &self,
        buffer: &[u8],
        immediate: bool,
    ) -> impl Future<Output = u64> + Send + Sync;

    /// Starts a write transaction, or returns 0 when this provider has no log.
    ///
    /// Writes tagged with the same id are applied together or not at all: replay
    /// discards any transaction that never reached its commit.
    fn begin_txn(&self) -> u64 {
        0
    }

    /// Appends `buffer` as part of `txn`, returning its offset and a durability
    /// token.
    ///
    /// The bytes are not durable when this returns; pass the token to
    /// [`StorageIO::commit_durable`], which ends the transaction. That split is
    /// what lets an INSERT — row bytes in one file, pointer record in another —
    /// become durable with a single flush and survive a crash as a unit, and it
    /// lets a whole UPDATE statement do the same across many rows.
    fn append_data_txn(
        &self,
        _txn: u64,
        buffer: &[u8],
    ) -> impl Future<Output = (u64, u64)> + Send + Sync {
        async move { (self.append_data_returning_offset(buffer, true).await, 0) }
    }

    /// The failure a write already made in `txn` left for its commit to
    /// report, if one did, without taking it. For a writer about to name what
    /// it wrote in another file: a pointer to a refused row need not be written
    /// at all.
    fn refused_in_txn(&self, _txn: u64) -> Option<std::io::Error> {
        None
    }

    /// Whether [`StorageIO::write_data_txn`] holds its bytes back until its
    /// transaction commits (`true`), so an abort or a failure before the
    /// commit leaves the old bytes; or applies them at once (`false`), where
    /// nothing can take an in-place overwrite back. An UPDATE overwrites in
    /// place only where this is `true`.
    fn defers_in_place_writes(&self) -> bool {
        false
    }

    /// [`StorageIO::write_data_txn`] for an overwrite that may reach the file
    /// before its log record is durable: logged, then applied at once, so the
    /// transaction holds nothing back and its commit need not sync on the
    /// spot. Only for an overwrite a power cut cannot tear and whose bytes
    /// mean nothing until their transaction's outcome is recorded: a row
    /// pointer's `xmax` stamp lying inside one disk sector
    /// (`RowPointer::stamps_ahead`), or one of bytes nothing reads any more
    /// (`RowPointer::fill_extent`). Storage with no such path writes as
    /// `write_data_txn` does.
    fn write_data_txn_ahead(
        &self,
        txn: u64,
        position: u64,
        buffer: &[u8],
    ) -> impl Future<Output = u64> + Send + Sync {
        self.write_data_txn(txn, position, buffer)
    }

    /// [`StorageIO::write_data_txn_ahead`] of several writes, each an offset
    /// and a length, whose bytes follow one another in `bytes`. Storage that
    /// can logs and applies them together.
    fn write_run_txn_ahead(
        &self,
        txn: u64,
        writes: &[(u64, u32)],
        bytes: &[u8],
    ) -> impl Future<Output = ()> + Send + Sync {
        async move {
            let mut from = 0usize;
            for (position, len) in writes {
                let to = from + *len as usize;
                self.write_data_txn_ahead(txn, *position, &bytes[from..to]).await;
                from = to;
            }
        }
    }

    /// [`StorageIO::write_data_txn_ahead`] for a write that may also lie
    /// past the file's end, which it then extends: a sidecar's entry for a
    /// slot no committed row holds yet (`row_checksums`), which means nothing
    /// until the row's transaction commits and is written again, whole, by
    /// whichever row takes the slot. Storage with no such path writes as
    /// `write_data_txn` does.
    fn write_data_txn_ahead_extending(
        &self,
        txn: u64,
        position: u64,
        buffer: &[u8],
    ) -> impl Future<Output = u64> + Send + Sync {
        self.write_data_txn(txn, position, buffer)
    }

    /// In-place counterpart of [`StorageIO::append_data_txn`].
    fn write_data_txn(
        &self,
        _txn: u64,
        position: u64,
        buffer: &[u8],
    ) -> impl Future<Output = u64> + Send + Sync {
        async move {
            self.write_data(position, buffer).await;
            0
        }
    }

    /// Makes every write up to `token` durable. A token of 0 means the writes
    /// were already made durable individually, so this is a no-op.
    ///
    /// An error means the writes are **not** durable and the caller must not
    /// report success for them. This used to return `()` and log the failure,
    /// which told a caller its data had landed when it had not — the same shape
    /// as a commit record that is written nowhere.
    ///
    /// `ErrorKind::Other` carrying [`POISONED_LOG`] is permanent: a flush has
    /// already failed, so durability cannot be promised for anything after it,
    /// and retrying spins forever. Every other error may be transient.
    fn commit_durable(&self, _token: u64) -> impl Future<Output = IOResult<()>> + Send + Sync {
        async move { Ok(()) }
    }

    /// Rolls back `token`, a transaction that will not be committed: its
    /// writes are taken back out and the provider stops holding anything for
    /// it. The default does nothing, which is right for a provider whose
    /// replay already discards a transaction that never reached its commit.
    ///
    /// For a transaction whose commit was never attempted. A failed
    /// [`StorageIO::commit_durable`] has already settled the transaction one
    /// way or the other; calling this afterwards could roll back one that in
    /// fact committed.
    fn abort_txn(&self, _token: u64) -> impl Future<Output = ()> + Send + Sync {
        async move {}
    }

    /// Borrows `len` bytes at `position` directly from the backing store.
    ///
    /// Returns `None` whenever the range cannot be served as one contiguous,
    /// already-resident region — for example when writes are staged and some
    /// bytes only exist in the staging buffer. Callers must then fall back to
    /// a copying read; this is purely an optimization, never the only path.
    #[inline(always)]
    fn try_borrow_range(&self, _position: u64, _len: usize) -> Option<BorrowedBytes> {
        None
    }

    /// Shortens the backing store to `len` bytes, discarding everything past it.
    ///
    /// Only for callers that have established nothing refers to the discarded
    /// range — compaction, after it has moved every live record below `len`.
    /// Growing is not supported: a larger `len` is an error rather than a
    /// silent zero-fill, because every caller that asks for one has miscounted.
    ///
    /// Implementations that cannot truncate return `ErrorKind::Unsupported`,
    /// which callers must treat as "the space stays allocated" rather than as a
    /// failure of the operation that led here.
    fn truncate(&self, _len: u64) -> impl Future<Output = IOResult<()>> + Send + Sync {
        async move {
            Err(IOError::new(
                std::io::ErrorKind::Unsupported,
                "this storage provider cannot truncate",
            ))
        }
    }

    /// [`StorageIO::truncate`], with the cut written to the log first, where
    /// there is one, so a replay — a crash's, a restore's, a standby's —
    /// makes it too, at its place in log order.
    ///
    /// Only for a caller whose every write to the file after the cut is
    /// logged as well (compaction, a move's logged copy): a replay applies
    /// the cut and then has only the log to rebuild the file from. A cut
    /// followed by writes around the log (a mirror's resync) stays
    /// [`StorageIO::truncate`].
    fn truncate_logged(&self, len: u64) -> impl Future<Output = IOResult<()>> + Send + Sync {
        self.truncate(len)
    }

    fn get_len(&self) -> impl Future<Output = u64> + Send + Sync;

    /// Stretches of the file, as (start, length), that hold bytes nothing
    /// accounts for: found past the counted end since the server started. No
    /// row is written there and no compaction runs over them, so that they
    /// can be looked at.
    fn unaccounted(&self) -> Vec<(u64, u64)> {
        Vec::new()
    }

    fn exists(location: &str, table_name: &str) -> bool;

    fn create_temp(&self) -> impl Future<Output = Self> + Send + Sync;

    fn swap_temp(&self, temp_io_sync: &mut Self) -> impl Future<Output = ()> + Send + Sync;

    fn get_location(&self) -> Option<String>;

    fn create_new(&self, name: String) -> impl Future<Output = Self> + Send + Sync;

    /// [`StorageIO::create_new`] that returns an operating-system failure
    /// (too many open files, permission denied) instead of panicking: what
    /// opening a closed partition calls, since that runs inside a statement
    /// (phase 3 P5b). The default cannot fail.
    fn try_create_new(&self, name: String) -> impl Future<Output = IOResult<Self>> + Send + Sync {
        async move { Ok(self.create_new(name).await) }
    }

    /// [`StorageIO::try_create_new`] rooted at `location`: a partition
    /// materialized on another storage location (phase 4). Unlike
    /// [`StorageIO::create_new_at`] the default refuses rather than ignore
    /// `location`, which would put the partition's files in the seed's
    /// directory while its map says they are elsewhere.
    fn try_create_new_at(
        &self,
        location: &str,
        name: String,
    ) -> impl Future<Output = IOResult<Self>> + Send + Sync {
        let why = format!("{name} cannot be created in {location}: this storage has no directories");
        async move { Err(std::io::Error::new(std::io::ErrorKind::Unsupported, why)) }
    }

    /// As [`StorageIO::create_new`], but rooted at `location` rather than at
    /// this provider's own directory.
    ///
    /// What lets a table's files be created somewhere other than the database
    /// directory: a table is opened from a seed provider, and the seed is this
    /// call against the directory the pool placed the table in.
    ///
    /// The default ignores `location` and defers to `create_new`, which is the
    /// right answer for any provider that has no directory to speak of — an
    /// in-memory one has a name and nothing else.
    fn create_new_at(
        &self,
        _location: &str,
        name: String,
    ) -> impl Future<Output = Self> + Send + Sync {
        self.create_new(name)
    }

    fn drop_io(&self);

    fn get_hash(&self) -> u32;

    /// Holds back the durable copy of a `memory:` table's definition until
    /// the returned hold is dropped, so the changes made meanwhile reach the
    /// disk as one (`memory::DefinitionSink`). `None`, and nothing held, for
    /// every provider whose files are their own durable copy.
    fn hold_definition(&self) -> Option<super::memory::DefinitionHold> {
        None
    }

    fn start_service(&self) -> impl Future<Output = ()> + Send + Sync;

    fn get_name(&self) -> String;

    /// The directory a table on this provider keeps its index-store files in
    /// (`.ixm`, `.ixs`, the directory's `rdb.ixe`;
    /// docs/persistent-indexes.md §1), or `None` for a provider excluded
    /// from snapshots: memory, a key/value store, a mirrored pool (P33).
    /// Such a table's write gate is detached and never `Clean`.
    fn index_store_dir(&self) -> Option<std::path::PathBuf> {
        None
    }

    /// Hands the provider its file set's write gate. A file provider
    /// registers every write it issues on the word (`index_store::gated_io`,
    /// §2 layer 2, B12), judged by `policy`, passes the word on to the
    /// providers it opens for files named after its own (the schema
    /// sidecars), and takes a count for each background landing of staged
    /// bytes (§2: `.tmp` landing passes the gate). The rest ignore it: their
    /// word is detached and never `Clean` (P33).
    fn attach_write_gate(
        &self,
        _gate: &std::sync::Arc<crate::core::index_store::file_gate::FileGate>,
        _policy: crate::core::index_store::gated_io::Policy,
    ) {
    }

    /// Lands every staged append in the main file and makes it durable,
    /// waiting out a background landing already in flight: what a seal does
    /// for each provider of its file set before it samples the file lengths
    /// (docs/persistent-indexes.md §3 step 2), so the background landing has
    /// nothing left to land after a `CLEAN`. A provider that stages nothing
    /// has nothing to do; only a provider with a directory can be sealed.
    fn land_staged(&self) -> impl Future<Output = IOResult<()>> + Send + Sync {
        async move { Ok(()) }
    }

    /// One round of [`Self::start_service`]'s background landing, for a
    /// provider whose service is not started: a partition opened
    /// `MaintenanceMode::External`, whose database's one scheduler lands its
    /// staged appends (docs/partitioning.md §7.3). Lands what is staged, as
    /// the service's loop would, and returns whether staged bytes remain (the
    /// landing was skipped or more arrived meanwhile). A provider that stages
    /// nothing has nothing to do.
    fn land_background(&self) -> impl Future<Output = bool> + Send + Sync {
        async move { false }
    }

    /// A key/value file's state as it stands, without storing anything:
    /// what an open compares a snapshot's record against before anything
    /// wrote (docs/kv-partitions.md §2). `None` for every other provider.
    fn kv_state_now(&self) -> Option<KvState> {
        None
    }

    /// Stops a key/value file's background service from compacting it, so
    /// its state stays what a shutdown seal records until the process ends
    /// (docs/kv-partitions.md §2). Nothing for every other provider.
    fn kv_pause_service(&self) {}

    /// A key/value file's state once everything written to it is stored:
    /// its pending records flushed, and then `Some` only when nothing of it
    /// is in flight or undecided (no open or in-doubt transaction wrote it,
    /// no compaction is folding it). `None` when it is not settled now, and
    /// for every other provider.
    fn kv_settled_state(&self) -> impl Future<Output = IOResult<Option<KvState>>> + Send + Sync {
        async move { Ok(None) }
    }

    /// Stores `bytes` as this key/value file's snapshot sidecar
    /// (`<name>.ixs` in its family), whole: read back only once its own
    /// checks pass. `Unsupported` for every other provider.
    fn kv_write_sidecar(&self, _bytes: Vec<u8>) -> impl Future<Output = IOResult<()>> + Send + Sync {
        async move {
            Err(IOError::new(
                std::io::ErrorKind::Unsupported,
                "only a key/value file keeps a snapshot sidecar",
            ))
        }
    }

    /// The sidecar's bytes, `None` when it does not stand (or this is not a
    /// key/value file). Never makes it.
    fn kv_read_sidecar(&self) -> impl Future<Output = IOResult<Option<Vec<u8>>>> + Send + Sync {
        async move { Ok(None) }
    }
}

/// What a key/value file's snapshot sidecar is named after it: `<name>.ixs`,
/// in the same family (docs/kv-partitions.md §2).
pub const KV_SIDECAR_SUFFIX: &str = ".ixs";

/// A key/value file's durable state, as a snapshot of the indexes over it
/// records it (docs/kv-partitions.md §2). Every record stored for the file
/// takes the next sequence, and a compaction or a new generation moves one
/// of these too, so a file whose state is unchanged holds what it held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvState {
    pub generation: u64,
    pub next_seq: u64,
    pub len: u64,
}
