use std::{io::Cursor, sync::atomic::AtomicU64};

use rclite::Arc;

use super::{error::Result, row::{ColumnWritePayload, RowWrite}};
use byteorder::{LittleEndian, WriteBytesExt};

#[cfg(feature = "enable_long_row")]
use crate::core::storage_providers::CRC;

use itertools::Itertools;
use smallvec::SmallVec;

use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX, TxId};
use crate::{
    core::{
        db_type::DbType,
        filter::CandidateBitmap,
        index::gallop_to,
        row::row::{Column, Row, RowFetch},
        storage_providers::traits::{BorrowedBytes, StorageIO},
        vacuum::FreeSpace,
    },
    memory_pool::{MEMORY_POOL, MemoryBlock},
};
use branches::unlikely;

#[cfg(feature = "enable_long_row")]
const TOTAL_LENGTH : usize = 
    16 + // id (u128)
    8 + // length (u64)
    8 + // position (u64)
    1 + // deleted (bool)
    4 + // checksum (u32)
    4 + // cluster (u32)
    16 + // deleted_at (u128)
    16 + // created_at (u128)
    16 + // updated_at (u128)
    2 + // version (u16)
    1 + // is_active (bool)
    8 + // xmin (u64)
    8   // xmax (u64)
    ;

#[cfg(not(feature = "enable_long_row"))]
const TOTAL_LENGTH : usize = 
    8 + // id (u64)
    4 + // length (u32)
    8 + // position (u64)
    1 + // deleted (bool)
    // The MVCC stamps are appended rather than inserted, so every field above
    // keeps the offset it had before versioning existed.
    8 + // xmin (u64)
    8   // xmax (u64)
    ;

/// Where `xmax` starts in a record: its last eight bytes, in both layouts.
const XMAX_OFFSET: usize = TOTAL_LENGTH - 8;

/// Fixed serialized byte length of a `RowPointer` record in the row-pointer file.
///
/// This depends on the `enable_long_row` feature flag.
pub const ROW_POINTER_RECORD_LEN: usize = TOTAL_LENGTH;

#[cfg(feature = "enable_long_row")]
#[cfg(not(debug_assertions))]
const CHUNK_SIZE: usize = TOTAL_LENGTH * 3047; // ~320KB chunks

#[cfg(feature = "enable_long_row")]
#[cfg(debug_assertions)]
const CHUNK_SIZE: usize = TOTAL_LENGTH * 2; // 92 * 2 bytes chunks for debugging

#[cfg(not(feature = "enable_long_row"))]
const CHUNK_SIZE: usize = TOTAL_LENGTH * 3047; // ~64KB chunks

/// A slot list with fewer than one candidate per this many records of a span
/// a provider cannot lend is read a run of candidates at a time
/// ([`RowPointerIterator::load_next_chunk`]) rather than the span copied.
const SPARSE_RUN_FACTOR: u64 = 8;


/// Iterates over RowPointers from a StorageIO in 64KB chunks
pub struct RowPointerIterator<S: StorageIO> {
    /// Reference to the storage provider
    io: Arc<S>,
    /// Current position in the storage
    position: u64,
    /// Buffer to store 64KB chunks
    buffer: MemoryBlock,
    /// Current index in the buffer
    buffer_index: usize,
    /// Valid data length in the buffer
    buffer_valid_length: usize,
    /// Total length of the storage
    total_length: usize,
    /// End of data flag
    end_of_data: bool,

    /// Start byte position of the currently loaded chunk in the underlying storage.
    chunk_start_position: u64,

    /// When the storage can hand out the chunk directly (a memory map with the
    /// range resident), records are parsed from here instead of being copied
    /// into `buffer` first. A full scan is otherwise partly memcpy-bound on a
    /// copy whose only purpose is to be read once and discarded.
    borrowed_chunk: Option<BorrowedBytes>,

    /// Optional per-slot candidate mask from the filter index. A cleared bit
    /// means the row cannot satisfy the query, so its pointer record is never
    /// decoded and its row bytes are never fetched. The mask is always a
    /// *superset* of true matches, so ignoring it costs only performance.
    candidates: Option<Arc<CandidateBitmap>>,
    /// Pointers handed out per batch, when not `batch_size()`. A slot list
    /// of a few thousand candidates is cut finer so several workers share it;
    /// see `ConcurrentProcessor::spawn_batch_tasks`.
    batch_limit: Option<usize>,
    /// The rows are wanted in the order they stand in: one worker reads them.
    in_order: bool,
    /// `--data-checksums-verify`: every row a batch hands out is first read
    /// whole and compared with its checksum (`row_checksums::Verifier`).
    /// `None` when the knob is off or the table keeps no checksums.
    verifier: Option<std::sync::Arc<crate::core::row_checksums::Verifier<S>>>,
}

/// The pointer-record length before MVCC stamps were added.
///
/// Kept for the upgrade note in `docs/mvcc.md`, which is where the format break
/// is handled: an existing table has to be rebuilt.
///
/// It is deliberately **not** used to detect the old format at runtime. The
/// obvious test — a length that divides by the old stride but not the new one —
/// cannot be told apart from a current file observed mid-append, because a
/// reader may see a partially written record and the trailing bytes are then
/// legitimately ignored. Roughly one torn append in 21 would land on a multiple
/// of the old stride and get a valid table refused. Rejecting good data to catch
/// bad data is the wrong trade, so the check was removed.
pub const PRE_MVCC_RECORD_LEN: usize = TOTAL_LENGTH - 16;

/// Implementation for RowPointerIterator providing methods to create and iterate over RowPointers
impl<S: StorageIO> RowPointerIterator<S> {
    /// Create a new RowPointerIterator for the given StorageIO
    pub async fn new(io: Arc<S>) -> Result<Self> {
        // Only consider fully written pointers; callers may append concurrently.
        let total_length = {
            let len = io.get_len().await as usize;
            len - (len % TOTAL_LENGTH)
        };

        let buffer_size = if total_length > CHUNK_SIZE {
            CHUNK_SIZE
        } else {
            total_length
        };

        let memory_block = MEMORY_POOL.acquire(buffer_size);

        let mut iterator = RowPointerIterator {
            io,
            position: 0,
            buffer: memory_block,
            buffer_index: 0,
            buffer_valid_length: 0,
            total_length,
            end_of_data: false,
            chunk_start_position: 0,
            borrowed_chunk: None,
            candidates: None,
            batch_limit: None,
            in_order: false,
            verifier: None,
        };
        iterator.verifier = crate::core::row_checksums::verifier_for(&*iterator.io);

        // Load the first chunk of data
        iterator.load_next_chunk().await?;

        Ok(iterator)
    }

    /// Like [`Self::new`], but reads nothing until the first record is asked
    /// for.
    ///
    /// For the query paths, which attach a candidate mask and then `reset`
    /// before scanning: the chunk `new` loads up front is thrown away by
    /// that reset and read again, and with a slot list from an index the
    /// first read should be the chunk holding a candidate, not slot 0. A
    /// point lookup paid for two whole chunks to read one record.
    pub async fn new_deferred(io: Arc<S>) -> Result<Self> {
        let total_length = {
            let len = io.get_len().await as usize;
            len - (len % TOTAL_LENGTH)
        };
        let verifier = crate::core::row_checksums::verifier_for(&*io);
        Ok(RowPointerIterator {
            io,
            position: 0,
            buffer: MemoryBlock::default(),
            buffer_index: 0,
            buffer_valid_length: 0,
            total_length,
            end_of_data: false,
            chunk_start_position: 0,
            borrowed_chunk: None,
            candidates: None,
            batch_limit: None,
            in_order: false,
            verifier,
        })
    }

    /// Hands out rows without checking them against their checksums, for the
    /// paths whose job is to look at damage rather than refuse it: the
    /// checksum check itself, the audit, compaction.
    pub fn unverified(mut self) -> Self {
        self.verifier = None;
        self
    }

    /// Whether this iterator checks rows against their checksums.
    pub fn verifies(&self) -> bool {
        self.verifier.is_some()
    }

    /// [`Self::next_row_pointers_into`] for a verifying iterator: the batch
    /// is gathered record by record (the slot of each is needed), then every
    /// row in it is checked in one pass before any is handed out.
    async fn next_verified_into(&mut self, out: &mut Vec<RowPointer>) -> Result<()> {
        let batch_size = self.batch_limit.unwrap_or_else(crate::batch_size);
        let mut at = Vec::with_capacity(batch_size.min(4096));
        while out.len() < batch_size {
            let Some((offset, pointer)) = self.next_row_pointer_with_offset().await? else {
                break;
            };
            if pointer.deleted {
                continue;
            }
            at.push(crate::core::row_checksums::RowAt {
                slot: offset / TOTAL_LENGTH as u64,
                position: pointer.position,
                length: pointer.length as u64,
                xmin: pointer.xmin,
                xmax: pointer.xmax,
            });
            out.push(pointer);
        }
        if let Some(v) = self.verifier.clone() {
            v.check_batch(&at).await?;
        }
        Ok(())
    }

    /// Attach (or clear) a candidate mask for the scan about to run.
    ///
    /// Deliberately survives [`Self::reset`], which the processor calls before
    /// driving a scan — resetting it there would silently discard the mask.
    #[inline]
    pub fn set_candidates(&mut self, candidates: Option<Arc<CandidateBitmap>>) {
        self.candidates = candidates;
        self.end_if_nothing();
    }

    /// Hands out at most `limit` pointers per batch.
    pub fn set_batch_limit(&mut self, limit: usize) {
        self.batch_limit = Some(limit.max(1));
    }

    /// Asks for the rows in the order they stand in.
    pub fn set_in_order(&mut self, in_order: bool) {
        self.in_order = in_order;
    }

    pub fn in_order(&self) -> bool {
        self.in_order
    }

    /// Whether the candidates are a slot list rather than a mask.
    pub fn has_sparse_candidates(&self) -> bool {
        self.candidates.as_ref().is_some_and(|c| c.is_sparse())
    }

    /// A mask admitting nothing (a constant-false `WHERE`) ends the scan before
    /// a single pointer is read.
    #[inline]
    fn end_if_nothing(&mut self) {
        if self.candidates.as_ref().is_some_and(|c| c.is_nothing()) {
            self.end_of_data = true;
        }
    }

    #[inline]
    pub fn has_candidates(&self) -> bool {
        self.candidates.is_some()
    }

    /// Slot index of the record at the current buffer position.
    ///
    /// Pure arithmetic because the pointer file is a dense fixed-stride array —
    /// the structural property the entire filter design rests on.
    #[inline(always)]
    fn current_slot(&self) -> u64 {
        (self.chunk_start_position + self.buffer_index as u64) / TOTAL_LENGTH as u64
    }

    /// Records this iterator is bounded to, fixed when it was constructed.
    #[inline]
    pub fn total_records(&self) -> u64 {
        (self.total_length / TOTAL_LENGTH) as u64
    }

    /// Records the scan will actually hand out at most: the whole table, or
    /// with a slot list from an index, its candidates plus whatever was
    /// appended after the list was made. What the dispatcher sizes its
    /// workers by, so a point lookup does not spawn a worker per core to
    /// read one row.
    pub fn expected_records(&self) -> u64 {
        let total = self.total_records();
        match self.candidates.as_ref() {
            Some(c) if c.is_nothing() => 0,
            Some(c) if c.is_sparse() => c.count() + total.saturating_sub(c.n_slots()),
            _ => total,
        }
    }

    pub fn reset(&mut self) {
        self.position = 0;
        self.buffer_index = 0;
        self.buffer_valid_length = 0;
        self.end_of_data = false;
        self.chunk_start_position = 0;
        self.borrowed_chunk = None;
        self.end_if_nothing();
    }

    /// The in-place count of the mapping the current chunk is borrowed from,
    /// if it is borrowed and can be rewritten under the borrow.
    #[inline(always)]
    fn borrowed_seq(&self) -> Option<&crate::core::storage_providers::inplace_seq::InPlaceSeq> {
        self.borrowed_chunk.as_ref().and_then(|b| b.seq()).map(|seq| &**seq)
    }

    /// Bytes of the currently loaded chunk, from the borrowed mapping when the
    /// storage could provide one and from the owned buffer otherwise.
    #[inline(always)]
    fn chunk_bytes(&self) -> &[u8] {
        match self.borrowed_chunk {
            Some(ref b) => b.as_slice(),
            None => self.buffer.into_slice(),
        }
    }

    #[inline]
    pub fn io(&self) -> Arc<S> {
        Arc::clone(&self.io)
    }

    /// Refreshes the underlying IO length.
    ///
    /// This is important for long-running scans where new pointers may be appended
    /// while the iterator is reading.
    pub async fn refresh_total_length(&mut self) {
        let new_len = self.io.get_len().await as usize;
        let aligned = new_len - (new_len % TOTAL_LENGTH);
        if aligned > self.total_length {
            self.total_length = aligned;
            // If we previously marked end_of_data but there is more data now, continue.
            if self.position < self.total_length as u64 {
                self.end_of_data = false;
            }
        }
    }

    /// Seeks the iterator to an absolute byte offset within the pointers IO.
    ///
    /// The offset must be aligned to `TOTAL_LENGTH`.
    pub async fn seek_to_byte_position(&mut self, byte_pos: u64) -> Result<()> {
        if (byte_pos as usize) % TOTAL_LENGTH != 0 {
            return Err(super::error::RowError::Other(format!(
                "RowPointerIterator seek must be aligned to TOTAL_LENGTH={}, got {}",
                TOTAL_LENGTH, byte_pos
            )));
        }
        self.position = byte_pos;
        self.buffer_index = 0;
        self.buffer_valid_length = 0;
        self.end_of_data = false;
        self.chunk_start_position = byte_pos;
        self.borrowed_chunk = None;
        self.refresh_total_length().await;
        self.load_next_chunk().await
    }

    /// The largest number of whole records, up to `max_records`, that can be
    /// read at `self.position` right now.
    ///
    /// Used only when a read has already failed short. Reads the candidate
    /// prefix rather than asking for a length, because the length is the thing
    /// that turned out to be wrong.
    ///
    /// Only a *short* read (`UnexpectedEof`) narrows the search. Any other
    /// failure is an I/O error and is returned: counting it as "not readable"
    /// shrank the chunk, and with it the scan, without anything reporting it.
    async fn readable_record_prefix(&mut self, max_records: u64) -> std::io::Result<u64> {
        if max_records == 0 {
            return Ok(0);
        }
        // Invariant: `lo` records are readable, `hi` records are not.
        let mut lo = 0u64;
        let mut hi = max_records;
        while lo + 1 < hi {
            let mid = lo + (hi - lo) / 2;
            let bytes = (mid * TOTAL_LENGTH as u64) as usize;
            let mut probe_at = self.position;
            let slice = &mut self.buffer.into_slice_mut()[..bytes];
            match self.io.read_data_into_buffer(&mut probe_at, slice).await {
                Ok(()) => lo = mid,
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => hi = mid,
                Err(e) => return Err(e),
            }
        }
        // `lo` was proven readable by the probe that set it; a `lo` still at 0
        // has not been proven, so check it before claiming it — unless `hi` has
        // narrowed to 1, which is a proof that one record is *not* readable.
        if lo == 0 && hi > 1 {
            let bytes = TOTAL_LENGTH;
            let mut probe_at = self.position;
            let slice = &mut self.buffer.into_slice_mut()[..bytes];
            match self.io.read_data_into_buffer(&mut probe_at, slice).await {
                Ok(()) => lo = 1,
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
                Err(e) => return Err(e),
            }
        }
        Ok(lo)
    }

    /// Load the next chunk of data into the buffer
    async fn load_next_chunk(&mut self) -> Result<()> {
        // Reset buffer index. Drop any previous borrow up front so an early
        // return can never leave a stale mapping paired with a fresh position.
        self.buffer_index = 0;
        self.buffer_valid_length = 0;
        self.borrowed_chunk = None;

        // A slot list from a secondary index names the few slots worth
        // reading. Jump to the chunk holding the next one rather than loading
        // every chunk in between only to skip all of its records: a point
        // lookup over a million rows reads one chunk, not three hundred.
        if let Some(c) = self.candidates.as_ref().filter(|c| c.is_sparse()) {
            let slot = self.position / TOTAL_LENGTH as u64;
            let target = c.next_candidate(slot).saturating_mul(TOTAL_LENGTH as u64);
            if target > self.position {
                self.position = target.min(self.total_length as u64);
            }
        }

        // Check if we've reached the end of the storage
        if self.position >= self.total_length as u64 {
            self.end_of_data = true;
            return Ok(());
        }

        // Calculate how many bytes to read (may be less than CHUNK_SIZE at the end).
        // Always read whole pointer records.
        let bytes_remaining = self.total_length as u64 - self.position;
        if bytes_remaining < TOTAL_LENGTH as u64 {
            self.end_of_data = true;
            return Ok(());
        }

        let mut bytes_to_read_raw = std::cmp::min(bytes_remaining, CHUNK_SIZE as u64);
        // With a slot list, read from this candidate to the last one this
        // chunk would reach, and stop there: the records past it would only
        // be skipped, and the next load jumps straight to the next candidate.
        if let Some(c) = self.candidates.as_ref().filter(|c| c.is_sparse()) {
            let first = self.position / TOTAL_LENGTH as u64;
            let reach = first + (bytes_to_read_raw / TOTAL_LENGTH as u64);
            if let Some(last) = c.last_candidate_below(reach).filter(|l| *l >= first) {
                bytes_to_read_raw = (last - first + 1) * TOTAL_LENGTH as u64;
            }
        }
        let mut bytes_to_read = bytes_to_read_raw - (bytes_to_read_raw % (TOTAL_LENGTH as u64));
        if bytes_to_read == 0 {
            self.end_of_data = true;
            return Ok(());
        }

        // Track the absolute byte position of this chunk.
        self.chunk_start_position = self.position;

        // Fast path: parse straight out of the storage's mapping. Falls through
        // to the copying read whenever the provider declines (staged writes, a
        // range past the mapping, or a provider with nothing to borrow).
        if let Some(borrowed) = self
            .io
            .try_borrow_range(self.position, bytes_to_read as usize)
        {
            self.borrowed_chunk = Some(borrowed);
            self.buffer_valid_length = bytes_to_read as usize;
            self.position += bytes_to_read;
            return Ok(());
        }

        self.borrowed_chunk = None;

        // The provider has nothing to lend (a key/value file), so every byte
        // read here is copied. A slot list spread thin over the span (an
        // index's matches across the whole table: `n = 7` on a hundred thousand
        // rows) would copy every record between its candidates only to skip
        // them, about the whole pointer file per statement. Read only the run
        // of consecutive candidates the span starts at; the next load jumps
        // to the next candidate. A dense list keeps the one copy, cheaper than
        // a read per run.
        if let Some(slots) = self.candidates.as_ref().and_then(|c| c.sparse_slots()) {
            let first = self.position / TOTAL_LENGTH as u64;
            let span = bytes_to_read / TOTAL_LENGTH as u64;
            let lo = slots.partition_point(|s| *s < first);
            let hi = slots.partition_point(|s| *s < first + span);
            let listed = (hi - lo) as u64;
            if listed > 0 && span > SPARSE_RUN_FACTOR * listed && slots[lo] == first {
                let mut run = 1u64;
                while lo + (run as usize) < hi && slots[lo + run as usize] == first + run {
                    run += 1;
                }
                bytes_to_read = run * TOTAL_LENGTH as u64;
            }
        }

        // Clear the buffer and ensure capacity. Reuse existing allocation when sizes match
        // to avoid pool churn on every chunk.
        if self.buffer.len() != bytes_to_read as usize {
            self.buffer = MEMORY_POOL.acquire(bytes_to_read as usize);
        }

        // Read data into the buffer
        let mut read_position = self.position;
        match self
            .io
            .read_data_into_buffer(&mut read_position, &mut self.buffer.into_slice_mut())
            .await
        {
            Ok(()) => {
                self.buffer_valid_length = bytes_to_read as usize;
            }
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                // The declared length ran ahead of the bytes actually there.
                // That happens when a concurrent append has reserved its record
                // but not yet written it, and it is not always caught by the
                // `len % TOTAL_LENGTH` guard above — a reservation is a *whole*
                // record, so the over-reported length stays a clean multiple.
                //
                // Discarding the chunk here would throw away every record in it,
                // not just the missing tail. A chunk holds 3047 records and a
                // small table is one chunk, so a single unwritten record at the
                // end made the whole table read as empty:
                // `ext_cov_concurrent_inserts_keep_row_offsets` saw 0 of 320
                // rows against a pointer file that held all 320.
                //
                // So find the largest whole-record prefix that can actually be
                // read, rather than trusting any length. Binary search costs at
                // most ~12 reads and only on this path.
                let max_records = bytes_to_read / TOTAL_LENGTH as u64;
                let readable = self.readable_record_prefix(max_records).await?;
                if readable == 0 {
                    self.end_of_data = true;
                    self.buffer_valid_length = 0;
                    return Ok(());
                }

                // Re-read the prefix we proved readable. The probe that ended the
                // search may have been a *failure*, which can leave the buffer
                // holding part of a read that did not complete.
                //
                // A failure here is an error, not the end of the table. These
                // records were read successfully a moment ago, so nothing benign
                // explains losing them — and reporting the end of data here
                // returned every record before this chunk as the whole answer.
                let usable = readable * TOTAL_LENGTH as u64;
                let mut read_at = self.position;
                let slice = &mut self.buffer.into_slice_mut()[..usable as usize];
                if let Err(e) = self.io.read_data_into_buffer(&mut read_at, slice).await {
                    self.buffer_valid_length = 0;
                    return Err(e.into());
                }

                self.buffer_valid_length = usable as usize;
                self.position += usable;

                // Deliberately *not* `end_of_data = true`. The caller checks that
                // flag immediately after this returns and gives up if it is set —
                // so setting it here would throw away the chunk this call just
                // filled, which is the bug being fixed. Clamping the declared
                // length instead lets the next call end the iteration cleanly,
                // after these records have been handed out.
                self.total_length = self.position as usize;
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        }

        // Update position for next read
        self.position += bytes_to_read;

        Ok(())
    }

    /// Returns the next non-deleted RowPointer along with its byte offset in the pointers IO.
    ///
    /// The returned offset is the location of the pointer record (aligned to TOTAL_LENGTH)
    /// inside the pointers storage.
    pub async fn next_row_pointer_with_offset(&mut self) -> Result<Option<(u64, RowPointer)>> {
        loop {
            // Both guards fire at most once per *chunk* — 3047 records — so the
            // hint costs nothing and keeps the record-decoding path below as the
            // fall-through the branch predictor and the code layout both assume.
            if unlikely(self.end_of_data) {
                return Ok(None);
            }

            if unlikely(self.buffer_index + TOTAL_LENGTH > self.buffer_valid_length) {
                self.load_next_chunk().await?;
                if unlikely(self.end_of_data) {
                    return Ok(None);
                }
            }

            // Decided before `buffer_index` is touched, so the borrow of
            // `self.candidates` ends with the match rather than having to be
            // dodged by cloning. The clone was an atomic refcount pair *per
            // record examined*, paid on the one path where the mask is supposed
            // to be cheaper than the fetch it replaces — the batch path at
            // `next_row_pointers_into` already hoists it for the same reason.
            //
            // The answer is how many records to pass over before the next one
            // worth decoding. A slot list answers it with one search that
            // lands on the next listed slot, so every record between two
            // candidates is passed in one step instead of a search each, and a
            // candidate costs one search instead of a `get` and then another.
            // `next_candidate` never returns less than the slot it was given,
            // and returns that slot itself past `n_slots`, so an appended row
            // is still decoded.
            let skip = match self.candidates.as_ref() {
                Some(bm) if bm.is_sparse() => {
                    let slot = self.current_slot();
                    bm.next_candidate(slot) - slot
                }
                Some(bm) => u64::from(!bm.get(self.current_slot())),
                None => 0,
            };
            if skip > 0 {
                // Clamped to the chunk: the next load jumps to the candidate.
                self.buffer_index = (self.buffer_index as u64)
                    .saturating_add(skip.saturating_mul(TOTAL_LENGTH as u64))
                    .min(self.buffer_valid_length as u64) as usize;
                continue;
            }

            let record_offset = self.chunk_start_position + self.buffer_index as u64;

            // Cast directly from the buffer slice; from_slice only reads through raw pointers
            // so we can avoid an intermediate stack copy of TOTAL_LENGTH bytes per pointer.
            let buf_slice = self.chunk_bytes();
            let arr_ref: &[u8; TOTAL_LENGTH] = unsafe {
                &*(buf_slice.as_ptr().add(self.buffer_index) as *const [u8; TOTAL_LENGTH])
            };
            let row_pointer = decode_record(self.borrowed_seq(), arr_ref);

            self.buffer_index += TOTAL_LENGTH;

            if unlikely(row_pointer.deleted) {
                continue;
            }

            return Ok(Some((record_offset, row_pointer)));
        }
    }

    /// Get the next RowPointer from the buffer, loading a new chunk if necessary
    pub async fn next_row_pointer(&mut self) -> Result<Option<RowPointer>> {
        Ok(self.next_row_pointer_with_offset().await?.map(|(_, p)| p))
    }

    /// Get multiple RowPointers at once, up to BATCH_SIZE
    pub async fn next_row_pointers(&mut self) -> Result<Vec<RowPointer>> {
        let mut pointers: Vec<RowPointer> = Vec::new();
        self.next_row_pointers_into(&mut pointers).await?;
        Ok(pointers)
    }

    /// Fills `out` with up to BATCH_SIZE pointers, reusing its allocation.
    pub async fn next_row_pointers_into(&mut self, out: &mut Vec<RowPointer>) -> Result<()> {
        out.clear();
        if unlikely(self.verifier.is_some()) {
            return self.next_verified_into(out).await;
        }

        let batch_size = self.batch_limit.unwrap_or_else(crate::batch_size);
        // A caller that sized `out` knows how many pointers to expect: the
        // scan's dispatch sizes it to the rows still expected, so a point
        // read allocates room for one pointer, not a whole batch (10,000 of
        // them, ~0.6 MB, twice a statement). Pushes past it still grow it.
        if out.capacity() == 0 {
            out.reserve(batch_size);
        }

        // Inline the synchronous fast-path of `next_row_pointer_with_offset` so we avoid
        // creating/polling a fresh async future for every pointer. We only `.await` when
        // we actually need to load the next chunk from storage.
        let mut produced = 0usize;
        while produced < batch_size {
            if unlikely(self.end_of_data) {
                break;
            }

            if unlikely(self.buffer_index + TOTAL_LENGTH > self.buffer_valid_length) {
                self.load_next_chunk().await?;
                if unlikely(self.end_of_data) {
                    break;
                }
            }

            // Drain as many records as we can from the currently loaded chunk without awaiting.
            let buf_ptr = self.chunk_bytes().as_ptr();
            // Records decoded straight out of the mapping are read under the
            // file's in-place count (`decode_record`); a copied chunk was
            // checked when it was copied.
            let seq = self.borrowed_chunk.as_ref().and_then(|b| b.seq()).cloned();
            // Cloned once per chunk: holding a borrow of `self.candidates` would
            // conflict with mutating `buffer_index` inside the loop.
            let candidates = self.candidates.clone();

            // A slot list is walked with a cursor into it. Asking the list
            // about each record cost about three binary searches per candidate
            // (`get` on the candidate, `get` missing on the record after it,
            // then `next_candidate`), all in the one dispatcher task, which at
            // 40k candidates is milliseconds of serial work per query.
            //
            // The cursor lives only for this drain of this chunk, so nothing
            // has to be kept in step with `reset`, `seek_to_byte_position`,
            // `load_next_chunk`, a batch limit or a call to the single-record
            // path: each drain finds its place again with one search. Within
            // it the slot only moves forward, so every listed slot before the
            // cursor is below the current slot, which is what `gallop_to`
            // needs to land where a fresh search would.
            if let Some((slots, n_slots)) = candidates
                .as_deref()
                .and_then(|bm| bm.sparse_slots().map(|s| (s, bm.n_slots())))
            {
                let current = self.current_slot();
                let mut at = slots.partition_point(|s| *s < current);
                while produced < batch_size
                    && self.buffer_index + TOTAL_LENGTH <= self.buffer_valid_length
                {
                    let slot = self.current_slot();
                    // Past `n_slots` every record is a candidate: a row
                    // appended after the list was made was never indexed.
                    if slot < n_slots {
                        at = gallop_to(slots, at, slot);
                        let next = slots.get(at).copied().unwrap_or(n_slots);
                        if next != slot {
                            let skip = (next - slot).saturating_mul(TOTAL_LENGTH as u64);
                            self.buffer_index = (self.buffer_index as u64)
                                .saturating_add(skip)
                                .min(self.buffer_valid_length as u64) as usize;
                            continue;
                        }
                    }
                    let arr_ref: &[u8; TOTAL_LENGTH] = unsafe {
                        &*(buf_ptr.add(self.buffer_index) as *const [u8; TOTAL_LENGTH])
                    };
                    let row_pointer = decode_record(seq.as_deref(), arr_ref);
                    self.buffer_index += TOTAL_LENGTH;
                    if unlikely(row_pointer.deleted) {
                        continue;
                    }
                    out.push(row_pointer);
                    produced += 1;
                }
                continue;
            }

            while produced < batch_size
                && self.buffer_index + TOTAL_LENGTH <= self.buffer_valid_length
            {
                if let Some(ref bm) = candidates {
                    let slot = self.current_slot();
                    if !bm.get(slot) {
                        // A slot list never gets here: it was walked above.
                        //
                        // Whole-word skip: when no slot in this 64-row group can
                        // match, 64 pointer records are dismissed without
                        // decoding any of them. Both operands are multiples of
                        // TOTAL_LENGTH, so buffer alignment is preserved.
                        if bm.word((slot / 64) as usize) == 0 {
                            let next_word_slot = (slot / 64 + 1) * 64;
                            let skip = (next_word_slot - slot) as usize * TOTAL_LENGTH;
                            self.buffer_index =
                                (self.buffer_index + skip).min(self.buffer_valid_length);
                            // The one place in this loop where the access stride
                            // breaks. Everywhere else the walk is +37 bytes and
                            // the hardware prefetcher tracks it perfectly; a
                            // whole-word skip jumps ~2.3 KB and leaves it to
                            // re-learn the stream from a cold miss. Naming the
                            // landing address covers that gap. It is a hint, so
                            // an index clamped to the end of the chunk is safe:
                            // the read never happens if nothing follows.
                            //
                            // `_mm_prefetch` (through `prefetch_read_l1`,
                            // `prfm pldl1keep` on aarch64) rather than
                            // `branches::prefetch_read_data`, which looks like
                            // the natural choice and is a trap. That crate
                            // numbers LOCALITY backwards from LLVM on stable
                            // (`0 => prefetcht0 .. _ => prefetchnta`, so the 3
                            // that means "keep this in L1" everywhere else asks
                            // for non-temporal), and on nightly it forwards the
                            // constant to `core::intrinsics`, which uses LLVM's
                            // numbering — the same source silently emitting the
                            // opposite instruction depending on the toolchain,
                            // with no diagnostic either way. `_MM_HINT_T0` has
                            // one meaning on both.
                            //
                            // T0 is the hint we want and non-temporal is the one
                            // we must not give: the landing address begins the
                            // ~2.3 KB this loop walks immediately and in order.
                            if self.buffer_index + TOTAL_LENGTH <= self.buffer_valid_length {
                                let landing = unsafe { buf_ptr.add(self.buffer_index) };
                                crate::instructions::prefetch_read_l1(landing as *const u8);
                            }
                        } else {
                            self.buffer_index += TOTAL_LENGTH;
                        }
                        continue;
                    }
                }

                let arr_ref: &[u8; TOTAL_LENGTH] =
                    unsafe { &*(buf_ptr.add(self.buffer_index) as *const [u8; TOTAL_LENGTH]) };
                let row_pointer = decode_record(seq.as_deref(), arr_ref);
                self.buffer_index += TOTAL_LENGTH;

                if unlikely(row_pointer.deleted) {
                    continue;
                }
                out.push(row_pointer);
                produced += 1;
            }
        }

        Ok(())
    }

    pub async fn next(&mut self) -> Result<Option<RowPointer>> {
        let result = self.next_row_pointer().await;
        result
    }

    pub async fn read_last(&mut self) -> Option<RowPointer> {
        let mut position = self.io.get_len().await;
        let mut slice: [u8; TOTAL_LENGTH] = [0; TOTAL_LENGTH];

        if position < TOTAL_LENGTH as u64 {
            return None;
        }

        position = position - TOTAL_LENGTH as u64;

        _ = self
            .io
            .read_data_into_buffer(&mut position, &mut slice)
            .await;

        let row_pointer = RowPointer::from_slice(&slice);

        Some(row_pointer)
    }
}

/// Where a string column's bytes start: the row's position plus the offset
/// its 12-byte header holds.
///
/// The header is read from disk, and not always from a row: the open-time
/// filter backfill and index build read rows by pointer without the
/// compaction gate (their epoch checks discard what they read while rows
/// move), and a dead slot's extent may hold another row's bytes. An offset
/// that does not fit is a misread header, the error the range check after
/// this reports, not an overflow: `+` panicked in debug builds, killing the
/// backfill and leaving the table unfiltered (`partition_twin` hit it in
/// most runs). In release it wrapped, and the range check refused it.
#[inline]
fn string_position(row_position: u64, header: &[u8]) -> std::io::Result<u64> {
    let offset = u64::from_le_bytes(header[0..8].try_into().unwrap());
    row_position.checked_add(offset).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Invalid string offset {offset} in a row at {row_position} (likely misread header)"),
        )
    })
}

/// The scale byte of a NUMERIC slot whose value lives in the row's tail: no
/// cell this engine writes has a scale past 38. The slot's first twelve bytes
/// are then a string header (offset from the row's start, length word), its
/// next four zero; the tail holds the wide cell (`wide_numeric`).
pub(crate) const WIDE_NUMERIC_ESCAPE: u8 = 0xFF;

/// Whether `column`'s value is stored in the row's tail: a string, or a
/// NUMERIC past 38 digits in an unconstrained column's seventeen-byte slot.
#[inline]
pub(crate) fn in_tail(column: &ColumnWritePayload) -> bool {
    column.column_type == DbType::STRING || is_wide_numeric_write(column)
}

#[inline]
pub(crate) fn is_wide_numeric_write(column: &ColumnWritePayload) -> bool {
    column.column_type == DbType::DECIMAL
        && column.size == crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE
        && crate::core::rql::wide_numeric::is_wide_cell(column.data.into_slice())
}

/// Whether a seventeen-byte NUMERIC slot as stored is the escape to a value
/// in the tail ([`WIDE_NUMERIC_ESCAPE`]).
#[inline]
pub(crate) fn is_wide_numeric_slot(slot: &[u8]) -> bool {
    slot.len() == crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE as usize && slot[16] == WIDE_NUMERIC_ESCAPE
}

/// The length word of a string header: the stored size, and above it the
/// compression flag.
#[inline(always)]
fn stored_length_word(header: &[u8]) -> u32 {
    u32::from_le_bytes(header[8..12].try_into().unwrap())
}

/// One column a [`RowWriter`] writes.
#[derive(Debug, Clone, Copy)]
struct WriterCell {
    /// Where the cell lies in a row, and for a fixed-width one how long it is.
    offset: u32,
    size: u32,
    string: bool,
    type_byte: u8,
    /// Its column id as a serialized row carries it.
    id: u64,
    /// Where in a row the byte holding its NULL flag lies, if it has one.
    flag: Option<u32>,
}

/// How the rows of one fetch are written to a result from the storage's
/// resident bytes, worked out once for a scan: which cells, where each lies,
/// its id and type, and where its NULL flag is ([`RowPointer::
/// try_serialize_shaped`], which makes one per row, says what is written).
/// Per row that leaves the reads, the checks of a string's header and the
/// copies.
#[derive(Debug)]
pub struct RowWriter {
    cells: SmallVec<[WriterCell; 16]>,
    /// What every row comes to before its strings: 17 bytes a cell and each
    /// fixed cell's width. And how many of the cells are strings.
    fixed_bytes: usize,
    strings: usize,
    /// `false` when a row of this fetch cannot be written this way at all.
    usable: bool,
}

impl RowWriter {
    pub fn new(row_fetch: &RowFetch, shape: Option<&crate::core::row::shaped::RowShape>) -> Self {
        let listed = row_fetch.columns_fetching_data.len();
        let kept = shape.map_or(listed, |s| s.kept(listed));
        let mut usable = true;
        let cells = row_fetch
            .columns_fetching_data
            .iter()
            .take(kept)
            .enumerate()
            .map(|(i, column)| {
                // Its NULL flag: the first byte of the companion's cell, as
                // `nullable::flag_is_set` reads the cell once fetched.
                let flag = shape
                    .and_then(|s| s.null_flags.get(i).copied().flatten())
                    .and_then(|at| row_fetch.columns_fetching_data.get(at))
                    .and_then(|f| {
                        if f.column_type == DbType::STRING {
                            usable = false;
                        }
                        (f.size != 0).then_some(f.column_offset)
                    });
                let string = column.column_type == DbType::STRING;
                WriterCell {
                    offset: column.column_offset,
                    size: column.size,
                    string,
                    type_byte: if string { DbType::STRING.to_byte() } else { column.column_type.to_byte() },
                    id: u64::from(crate::core::row::row::schema_id_of(column.schema_id)),
                    flag,
                }
            })
            .collect::<SmallVec<[WriterCell; 16]>>();
        let fixed_bytes = cells.iter().map(|c| 17 + if c.string { 0 } else { c.size as usize }).sum();
        let strings = cells.iter().filter(|c| c.string).count();
        Self { cells, fixed_bytes, strings, usable }
    }

    /// `false` when no row of this fetch can be written this way.
    pub fn usable(&self) -> bool {
        self.usable
    }

    /// Appends `pointer`'s row to `out`; `false`, with `out` as long as it
    /// was, when it cannot be written this way and is to be fetched instead.
    #[inline]
    pub fn try_write<S: StorageIO>(&self, pointer: &RowPointer, io: &S, out: &mut Vec<u8>) -> bool {
        self.try_write_keyed(pointer, io, None, out) == Some(true)
    }

    /// [`Self::try_write`] of a row only if its cells hold `key`
    /// ([`RowPointer::try_holds_key`], whose arguments `key` is), decided
    /// and written in one pass over the storage's resident bytes: the key
    /// compared is the key of the row written. `Some(true)` written,
    /// `Some(false)` another key's row and nothing written, `None` when
    /// either cannot be said this way.
    #[inline]
    pub fn try_write_keyed<S: StorageIO>(
        &self,
        pointer: &RowPointer,
        io: &S,
        key: Option<(&RowFetch, &[(u32, DbType, &[u8])])>,
        out: &mut Vec<u8>,
    ) -> Option<bool> {
        if unlikely(!self.usable) || unlikely(pointer.deleted) || unlikely(pointer.check_column_range().is_err()) {
            return None;
        }
        // A large row may have to wait for memory, which only a fetch can.
        if unlikely(pointer.is_large()) && self.strings > 0 {
            return None;
        }
        let mut holds = true;
        let start = out.len();
        let position = pointer.position;
        let row_length = pointer.length as u64;
        let cells = self.cells.as_slice();
        // Room for the longest this row can come to, taken once: a cell's 17
        // bytes around its data, a fixed cell's width, and for a string no
        // more than the row, since `string_cell` admits only a value lying
        // inside it. So no write below can pass what was reserved.
        let bound = ROW_LEN_HEADER + self.fixed_bytes + self.strings * row_length as usize;
        let written = io.try_with_resident(&mut |bytes: &[u8]| {
            let cell = |at: u64, len: usize| -> Option<&[u8]> {
                let at = usize::try_from(at).ok()?;
                bytes.get(at..at.checked_add(len)?)
            };
            // A pass repeated after an in-place write starts over.
            out.truncate(start);
            if let Some((row_fetch, key)) = key {
                match pointer.holds_key_in(bytes, row_fetch, key) {
                    Some(true) => holds = true,
                    Some(false) => {
                        holds = false;
                        return true;
                    }
                    None => return false,
                }
            }
            out.reserve(bound);
            // SAFETY: `reserve` gave `bound` writable bytes past `start`, and
            // by the argument above the header and every cell written lie
            // inside them; `set_len` then covers exactly what was written.
            // Each source is a slice of `bytes`, which is not `out`.
            unsafe {
                let base = out.as_mut_ptr().add(start);
                let mut w = base.add(ROW_LEN_HEADER);
                for c in cells {
                    let at = position + c.offset as u64;
                    let is_null = match c.flag {
                        None => false,
                        Some(flag) => match cell(position + flag as u64, 1) {
                            Some(byte) => byte[0] != 0,
                            None => return false,
                        },
                    };
                    let data: &[u8] = if c.string {
                        let Some(header) = cell(at, STRING_HEADER_BYTES) else { return false };
                        match string_cell(position, row_length, header) {
                            Ok(StringCell::Bytes { len: 0, frame: false, .. }) => &[],
                            Ok(StringCell::Bytes { at, len, frame: false }) => {
                                let Some(data) = cell(at, len) else { return false };
                                data
                            }
                            _ => return false,
                        }
                    } else {
                        let Some(data) = cell(at, c.size as usize) else { return false };
                        // A NUMERIC whose value is in the tail: a fetch reads it.
                        if unlikely(c.size == 17 && data[16] == WIDE_NUMERIC_ESCAPE && c.type_byte == DbType::DECIMAL.to_byte()) {
                            return false;
                        }
                        data
                    };
                    w.cast::<u64>().write_unaligned((data.len() as u64).to_le());
                    w.add(8).cast::<u64>().write_unaligned(c.id.to_le());
                    w = w.add(16);
                    // The usual widths as a load and a store, not a call.
                    match data.len() {
                        8 => w.cast::<u64>().write_unaligned(data.as_ptr().cast::<u64>().read_unaligned()),
                        1 => *w = *data.as_ptr(),
                        4 => w.cast::<u32>().write_unaligned(data.as_ptr().cast::<u32>().read_unaligned()),
                        0 => {}
                        n => std::ptr::copy_nonoverlapping(data.as_ptr(), w, n),
                    }
                    w = w.add(data.len());
                    *w = if is_null { DbType::NULL.to_byte() } else { c.type_byte };
                    w = w.add(1);
                }
                let total = w as usize - base as usize;
                debug_assert!(total <= bound);
                let payload = total - ROW_LEN_HEADER;
                #[cfg(feature = "enable_long_row")]
                let header = (payload as u64).to_le_bytes();
                #[cfg(not(feature = "enable_long_row"))]
                let header = {
                    if payload > u32::MAX as usize {
                        return false;
                    }
                    (payload as u32).to_le_bytes()
                };
                std::ptr::copy_nonoverlapping(header.as_ptr(), base, ROW_LEN_HEADER);
                out.set_len(start + total);
            }
            true
        });
        if unlikely(!written) {
            out.truncate(start);
            return None;
        }
        Some(holds)
    }
}

/// The length header of a serialized row (`Row::extend_serialized`).
#[cfg(feature = "enable_long_row")]
const ROW_LEN_HEADER: usize = 8;
#[cfg(not(feature = "enable_long_row"))]
const ROW_LEN_HEADER: usize = 4;

/// A string column's cell in a row: where its bytes start, as an offset from
/// the row's start (eight bytes), and how many there are (four).
pub(crate) const STRING_HEADER_BYTES: usize = 12;

/// Where a string's bytes are and how many, from its header in a row of
/// `row_length` bytes at `row_position`. Refused when the size is absurd or
/// the bytes do not lie inside the row, which is a misread header. An empty
/// string has no bytes to place and is not range-checked.
///
/// The checks [`RowPointer::fetch_row_reuse_async`] makes of a string, for a
/// reader of cells (`processor::column_scan`) to make alike.
///
/// The size is of the bytes stored: a compressed value's frame, its flag
/// ([`string_is_compressed`]) masked off (`core::compression`).
#[inline]
pub(crate) fn string_extent(row_position: u64, row_length: u64, header: &[u8]) -> std::io::Result<(u64, usize)> {
    const MAX_REASONABLE_STRING_BYTES: usize = crate::core::compression::MAX_VALUE_BYTES;
    let string_row_position = string_position(row_position, header)?;
    let string_size = (stored_length_word(header) & crate::core::compression::LENGTH_MASK) as usize;
    if string_size == 0 {
        return Ok((string_row_position, 0));
    }
    if string_size > MAX_REASONABLE_STRING_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Invalid string size {} (too large)", string_size),
        ));
    }
    let row_end = row_position.saturating_add(row_length);
    if string_row_position < row_position
        || string_row_position > row_end
        || string_row_position.saturating_add(string_size as u64) > row_end
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "Invalid string range: pos={} size={} row_start={} row_end={} (likely misread header)",
                string_row_position, string_size, row_position, row_end
            ),
        ));
    }
    Ok((string_row_position, string_size))
}

/// What a string header says is stored for its value
/// (`core::compression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StringCell {
    /// The value's bytes, or (`frame`) a frame of them, at `at`.
    Bytes { at: u64, len: usize, frame: bool },
    /// The value is `len` bytes at `pos` of the decompressed bytes of the
    /// row's tail frame, which is the `frame_len` bytes at `frame_at`: the
    /// rest of the row.
    InTail { frame_at: u64, frame_len: usize, pos: usize, len: usize },
}

/// Reads a string header of a row of `row_length` bytes at `row_position`:
/// [`string_extent`]'s checks for bytes stored in the row, and for a value in
/// the row's tail frame that the frame starts inside the row. Where the value
/// lies in the frame is checked once it is decompressed ([`tail_value`]).
#[inline]
pub(crate) fn string_cell(row_position: u64, row_length: u64, header: &[u8]) -> std::io::Result<StringCell> {
    use crate::core::compression::{COMPRESSED, IN_TAIL, LENGTH_MASK, MAX_VALUE_BYTES};
    let word = stored_length_word(header);
    if word & IN_TAIL == 0 {
        let (at, len) = string_extent(row_position, row_length, header)?;
        return Ok(StringCell::Bytes { at, len, frame: word & COMPRESSED != 0 && len != 0 });
    }
    let len = (word & LENGTH_MASK) as usize;
    if word & COMPRESSED != 0 || len > MAX_VALUE_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Invalid string size word {word:#x} (likely misread header)"),
        ));
    }
    let offset = u64::from_le_bytes(header[0..8].try_into().unwrap());
    let frame_start = offset >> 32;
    if frame_start >= row_length {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Invalid tail frame start {frame_start} in a row of {row_length} bytes (likely misread header)"),
        ));
    }
    Ok(StringCell::InTail {
        frame_at: row_position + frame_start,
        frame_len: (row_length - frame_start) as usize,
        pos: (offset & 0xFFFF_FFFF) as usize,
        len,
    })
}

/// The `len` bytes at `pos` of a decompressed tail, or the error a header
/// pointing past it is.
#[inline]
pub(crate) fn tail_value(tail: &[u8], pos: usize, len: usize) -> std::io::Result<&[u8]> {
    tail.get(pos..pos.saturating_add(len)).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("value at {pos}+{len} lies past a row tail of {} bytes (likely misread header)", tail.len()),
        )
    })
}

/// A fetched column whose value is in its row's tail frame
/// ([`StringCell::InTail`]).
pub(crate) struct TailValue {
    pub col_idx: usize,
    pub frame_at: u64,
    pub frame_len: usize,
    pub pos: usize,
    pub len: usize,
}

/// Fills each of `tails`' columns with its value, decompressing the row's
/// tail frame once (a row has one; a misread header naming another is read
/// too, and its value checked against it).
async fn fill_from_tails<S: StorageIO>(
    io: &S,
    columns: &mut crate::core::row::row::RowColumns,
    tails: &[TailValue],
) -> std::io::Result<()> {
    let mut decoded: Option<(u64, MemoryBlock)> = None;
    for t in tails {
        if decoded.as_ref().map(|(at, _)| *at) != Some(t.frame_at) {
            let mut frame = MEMORY_POOL.acquire(t.frame_len);
            let mut at = t.frame_at;
            io.read_data_into_buffer(&mut at, frame.into_slice_mut()).await?;
            decoded = Some((t.frame_at, crate::core::compression::decompress(frame.into_slice())?));
        }
        let tail = &decoded.as_ref().expect("decoded above").1;
        let value = tail_value(tail.into_slice(), t.pos, t.len)?;
        let mut block = MEMORY_POOL.acquire(t.len);
        block.into_slice_mut().copy_from_slice(value);
        columns[t.col_idx].data = block;
    }
    Ok(())
}

/// `row_write` with each string value of a column `policy` compresses
/// replaced by its frame (`core::compression::compress`), and the
/// `write_order`s of the columns that got one. `None` when no value is
/// compressed (no such column, every value short or incompressible), so the
/// row is built as it is, with no copy.
fn encode_values(
    row_write: &RowWrite,
    policy: &crate::core::compression::StoragePolicy,
) -> Option<(RowWrite, SmallVec<[u32; 4]>)> {
    if policy.columns.is_empty() {
        return None;
    }
    let mut frames: SmallVec<[(usize, Vec<u8>); 4]> = SmallVec::new();
    for (i, column) in row_write.columns_writing_data.iter().enumerate() {
        if column.column_type != DbType::STRING {
            continue;
        }
        let Some(codec) = policy.column(column.write_order as u64) else {
            continue;
        };
        let raw = column.data.into_slice();
        if let Some(frame) = crate::core::compression::compress(raw, codec) {
            policy.counters.record(false, raw.len(), frame.len());
            frames.push((i, frame));
        }
    }
    if frames.is_empty() {
        return None;
    }
    let mut compressed: SmallVec<[u32; 4]> = SmallVec::new();
    let mut columns = SmallVec::with_capacity(row_write.columns_writing_data.len());
    for (i, column) in row_write.columns_writing_data.iter().enumerate() {
        let data = match frames.iter_mut().find(|(at, _)| *at == i) {
            Some((_, frame)) => {
                compressed.push(column.write_order);
                MemoryBlock::from_vec(std::mem::take(frame))
            }
            None => column.data.clone(),
        };
        columns.push(ColumnWritePayload {
            data,
            write_order: column.write_order,
            column_type: column.column_type.clone(),
            size: column.size,
        });
    }
    Some((RowWrite { columns_writing_data: columns }, compressed))
}

/// `raw`, a row as [`RowPointer::build_row_data`] lays it out, with its tail
/// (every string's bytes, after the fixed-width region) replaced by one frame
/// of them, and every non-empty string's header saying where in the frame's
/// decompressed bytes it is (`core::compression::IN_TAIL`). `None` when the
/// tail is short, does not compress, or the row is too large to address.
fn compress_tail(raw: &[u8], row_write: &RowWrite, codec: &crate::core::compression::Codec) -> Option<Vec<u8>> {
    let fixed_len: usize = row_write.columns_writing_data.iter().map(|c| c.size as usize).sum();
    if fixed_len > u32::MAX as usize || raw.len() - fixed_len > u32::MAX as usize {
        return None;
    }
    let frame = crate::core::compression::compress(&raw[fixed_len..], codec)?;
    let mut out = Vec::with_capacity(fixed_len + frame.len());
    out.extend_from_slice(&raw[..fixed_len]);
    out.extend_from_slice(&frame);
    let mut at = 0usize;
    for column in row_write.columns_writing_data.iter().sorted_by(|a, b| a.write_order.cmp(&b.write_order)) {
        if column.column_type == DbType::STRING {
            let header = &mut out[at..at + STRING_HEADER_BYTES];
            let offset = u64::from_le_bytes(header[0..8].try_into().unwrap());
            let len = stored_length_word(header);
            if len != 0 {
                let pos = offset - fixed_len as u64;
                header[0..8].copy_from_slice(&(((fixed_len as u64) << 32) | pos).to_le_bytes());
                header[8..12].copy_from_slice(&(len | crate::core::compression::IN_TAIL).to_le_bytes());
            }
        }
        at += column.size as usize;
    }
    Some(out)
}

#[derive(Debug, Clone)]
pub struct RowPointer {
    #[cfg(feature = "enable_long_row")]
    pub id: u128,
    #[cfg(feature = "enable_long_row")]
    pub length: u64,

    #[cfg(not(feature = "enable_long_row"))]
    pub id: u64,
    #[cfg(not(feature = "enable_long_row"))]
    pub length: u32,

    pub position: u64,
    pub deleted: bool,

    #[cfg(feature = "enable_long_row")]
    pub checksum: u32,
    #[cfg(feature = "enable_long_row")]
    pub cluster: u32,
    #[cfg(feature = "enable_long_row")]
    pub deleted_at: u128,
    #[cfg(feature = "enable_long_row")]
    pub created_at: u128,
    #[cfg(feature = "enable_long_row")]
    pub updated_at: u128,
    #[cfg(feature = "enable_long_row")]
    pub version: u16,
    #[cfg(feature = "enable_long_row")]
    pub is_active: bool,

    /// The transaction that created this row version.
    ///
    /// Never zero: a version always has a creator. Rows written before
    /// versioning read as [`FROZEN_TX`], which every snapshot sees.
    pub xmin: TxId,

    /// The transaction that removed this row version, or [`NO_TX`] if none has.
    ///
    /// Set rather than cleared: a delete does not erase the version, because a
    /// snapshot older than the delete must still be able to read it.
    pub xmax: TxId,

    pub writing_data: WritingData,
}

#[derive(Debug, Clone)]
pub struct WritingData {
    #[cfg(feature = "enable_long_row")]
    pub total_columns_size: u64,

    #[cfg(not(feature = "enable_long_row"))]
    pub total_columns_size: u32,

    pub total_strings_size: u32,
}

/// Reads the MVCC stamps from the tail of a pointer record.
///
/// A record shorter than a full one has no stamps to read; it reads as frozen
/// and undeleted, which is the same reading an unversioned record gets.
#[inline]
fn read_stamps(buffer: &[u8]) -> (TxId, TxId) {
    if buffer.len() < TOTAL_LENGTH {
        return (FROZEN_TX, NO_TX);
    }
    let base = TOTAL_LENGTH - 16;
    let xmin = u64::from_le_bytes(buffer[base..base + 8].try_into().expect("8 bytes"));
    let xmax = u64::from_le_bytes(buffer[base + 8..base + 16].try_into().expect("8 bytes"));
    (xmin, xmax)
}

impl RowPointer {
    /// Refuses a row position no column offset can be added to without
    /// overflowing. A column's offset is a `u32`, so below this bound
    /// `position + column_offset` cannot wrap; the position comes from a
    /// pointer record whose checksum is not verified on read, so it is input
    /// like a string header's offset (`string_position`). One compare per
    /// fetch rather than one checked add per column.
    #[inline]
    pub(crate) fn check_column_range(&self) -> std::io::Result<()> {
        if unlikely(self.position > u64::MAX - u32::MAX as u64) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Invalid row position {} (likely a misread pointer)", self.position),
            ));
        }
        Ok(())
    }

    /// Gets the current timestamp in milliseconds since UNIX epoch
    pub fn get_timestamp() -> u128 {
        // Get the current timestamp in milliseconds
        let now = std::time::SystemTime::now();
        let duration = now.duration_since(std::time::UNIX_EPOCH).unwrap();
        let timestamp = duration.as_millis();
        timestamp
    }

    /// Gets the current timestamp in milliseconds since UNIX epoch
    pub fn get_timestamp_seconds() -> u64 {
        // Get the current timestamp in milliseconds
        let now = std::time::SystemTime::now();
        let duration = now.duration_since(std::time::UNIX_EPOCH).unwrap();
        let timestamp = duration.as_secs();
        timestamp
    }

    /// Updates the updated_at
    #[cfg(feature = "enable_long_row")]
    pub fn update_timestamp(&mut self) {
        // Update the created_at and updated_at timestamps
        let timestamp = Self::get_timestamp();
        self.updated_at = timestamp as u128;
    }

    /// The row's identity, narrowed to `u64`.
    ///
    /// `id` widens to `u128` under `enable_long_row`, but it is always allocated
    /// from a `u64` counter, so the narrowing cannot lose anything. Callers use
    /// this rather than casting so the cast lives in one place and is explained
    /// once.
    #[inline]
    #[allow(clippy::unnecessary_cast)]
    pub fn row_id(&self) -> u64 {
        self.id as u64
    }

    /// Carries a row's identity and history across a relocation.
    ///
    /// An `UPDATE` that outgrows its extent tombstones the old pointer and
    /// appends a fresh one. A fresh pointer is born with a new `id`, with
    /// `created_at` set to now and `version` back at zero — so left alone, a
    /// relocation reports the row as a *different row* that was created by the
    /// update which modified it. Both halves of that are wrong: it is the same
    /// row, and it is not new.
    ///
    /// Keeping `id` is what makes a row's identity outlive its address. Two
    /// things depend on it:
    ///
    /// * A concurrent statement that finds its pointer tombstoned can tell
    ///   whether the row was *deleted* or merely *moved*, by looking for a live
    ///   pointer carrying the same id. Without that it cannot distinguish the
    ///   two and has to drop the row — a lost update.
    /// * Compaction renumbers every slot, so a slot address is not an identity
    ///   that survives maintenance. The id is.
    ///
    /// The cost is that ids no longer ascend with file order, so the counter
    /// cannot be recovered from the last record. `Table` persists it instead.
    #[cfg(feature = "enable_long_row")]
    pub fn inherit_metadata(&mut self, previous: &RowPointer) {
        // `xmin`/`xmax` are deliberately not inherited: a relocation writes a
        // new version, and dating it to the original insert would make it
        // visible to snapshots that predate the update.
        self.id = previous.id;
        self.created_at = previous.created_at;
        self.cluster = previous.cluster;
        self.version = previous.version.saturating_add(1);
        self.update_timestamp();
    }

    /// The short-row layout stores no history, but it does store the id.
    #[cfg(not(feature = "enable_long_row"))]
    #[inline]
    pub fn inherit_metadata(&mut self, previous: &RowPointer) {
        self.id = previous.id;
    }

    /// Creates a new RowPointer with the given parameters.
    ///
    /// `position` is left at 0: the row's byte offset is not knowable here.
    /// It has to be the offset the row data actually lands at, which only the
    /// append itself can report, so the caller must assign `position` from
    /// `append_data_returning_offset` before persisting this pointer. See
    /// `write_row_with_pointer_record_pos`.
    pub fn new(
        //TODO Replace with AtomicU128 then stabilized
        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,

        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,

        #[cfg(feature = "enable_long_row")] cluster: u32,

        row_write: &RowWrite,

        // The version this one replaces, or `None` for a genuine insert. A
        // replacement keeps the row's existing id, so it must not draw one from
        // the sequence: `inherit_metadata` would overwrite it, and the number
        // would be spent on nothing. That burn made `last_row_id` — reported as
        // "highest id handed out" — count pointer records rather than rows, and
        // it read 472 401 against ~1 000 live rows on the first deployment it
        // was measured on, which is not a figure anything can use.
        previous: Option<&RowPointer>,

        // The transaction this version belongs to. `FROZEN_TX` for a write
        // outside any transaction, which is visible to everyone immediately.
        written_by: TxId,
    ) -> Self {
        #[cfg(feature = "enable_long_row")]
        let id = match previous {
            Some(previous) => previous.id,
            None => last_id.fetch_add(1, std::sync::atomic::Ordering::Acquire) as u128,
        };

        #[cfg(not(feature = "enable_long_row"))]
        let id = match previous {
            Some(previous) => previous.id,
            None => last_id.fetch_add(1, std::sync::atomic::Ordering::Acquire),
        };

        #[cfg(feature = "enable_long_row")]
        let (total_bytes, total_string_size) = {
            let mut total_bytes = row_write
                .columns_writing_data
                .iter()
                .map(|col| col.size as u64)
                .sum::<u64>();

            let total_string_size = row_write
                .columns_writing_data
                .iter()
                .filter(|col| in_tail(col))
                .map(|col| col.data.into_slice().len() as u32)
                .sum::<u32>();

            total_bytes = total_bytes + total_string_size as u64;

            (total_bytes, total_string_size)
        };

        #[cfg(not(feature = "enable_long_row"))]
        let (total_bytes, total_string_size) = {
            let mut total_bytes = row_write
                .columns_writing_data
                .iter()
                .map(|col| col.size)
                .sum::<u32>();

            let total_string_size = row_write
                .columns_writing_data
                .iter()
                .filter(|col| in_tail(col))
                .map(|col| col.data.into_slice().len() as u32)
                .sum::<u32>();

            total_bytes = total_bytes + total_string_size;

            (total_bytes, total_string_size)
        };

        // Assigned by the caller once the row data has been appended.
        let position = 0u64;

        #[cfg(feature = "enable_long_row")]
        let timestamp = Self::get_timestamp();

        #[cfg(feature = "enable_long_row")]
        let checksum: u32 = {
            let all_data_size = row_write
                .columns_writing_data
                .iter()
                .map(|col| col.data.into_slice().len() as u64)
                .sum::<u64>();

            let mut block = MEMORY_POOL.acquire(all_data_size as usize);
            let slice = block.into_slice_mut();

            let mut position: usize = 0;

            for row_write in &row_write.columns_writing_data {
                let column_slice = row_write.data.into_slice();
                let size = column_slice.len();

                slice[position..position + size].copy_from_slice(column_slice);
                position += size;
            }

            CRC.checksum(slice)
        };

        RowPointer {
            id: id + 1,
            length: total_bytes,
            position,
            deleted: false,

            #[cfg(feature = "enable_long_row")]
            checksum,
            #[cfg(feature = "enable_long_row")]
            cluster,
            #[cfg(feature = "enable_long_row")]
            deleted_at: 0,
            #[cfg(feature = "enable_long_row")]
            created_at: timestamp,
            #[cfg(feature = "enable_long_row")]
            updated_at: 0,
            #[cfg(feature = "enable_long_row")]
            version: 0,
            #[cfg(feature = "enable_long_row")]
            is_active: true,

            xmin: written_by,
            // Nothing has deleted a row that is being created.
            xmax: NO_TX,
            writing_data: WritingData {
                total_columns_size: total_bytes,
                total_strings_size: total_string_size,
            },
        }
    }

    /// Appends this RowPointer as part of `txn`.
    ///
    /// Returns the record's byte offset and a durability token for
    /// `StorageIO::commit_durable`. The offset comes from the append itself, so
    /// it identifies *this* record even when other tasks are appending
    /// concurrently — which is what makes it safe to hand to `save_at` later.
    pub async fn save_in_txn<S: StorageIO>(&self, io: &S, txn: u64) -> Result<(u64, u64)> {
        let block = self.into_memory_block();
        let slice = block.into_slice();
        Ok(io.append_data_txn(txn, slice).await)
    }

    /// Appends this RowPointer as a transaction of its own and makes it durable.
    pub async fn save<S: StorageIO>(&self, io: Arc<S>, _immediate: bool) -> Result<u64> {
        let txn = io.begin_txn();
        let (pos, token) = self.save_in_txn(&*io, txn).await?;
        io.commit_durable(token).await?;
        Ok(pos)
    }

    /// Whether a versioned stamp of the record at `pointer_record_pos` may be
    /// written to the file before its log record is durable
    /// (`StorageIO::write_data_txn_ahead`).
    ///
    /// The stamp rewrites the record with only `xmax` changed. A power cut
    /// keeps or drops whole sectors, so when those eight bytes lie inside one
    /// 512-byte sector the file holds either the old `xmax` or the new one,
    /// never a mix; every other byte of the record is rewritten with the
    /// value it already had. The new `xmax` names a transaction whose
    /// outcome the cut also lost, an id the reservation mark keeps from ever
    /// being issued again, so it reads as an aborted delete: the row as it
    /// was. A stamp across a sector boundary (about one record in seventy)
    /// waits for its log record as before.
    ///
    /// Off with `RDB_STAMP_AHEAD=0`.
    pub fn stamps_ahead(pointer_record_pos: u64) -> bool {
        #[cfg(feature = "enable_long_row")]
        {
            // The long layout's stamp also rewrites `updated_at`.
            let _ = pointer_record_pos;
            false
        }
        #[cfg(not(feature = "enable_long_row"))]
        {
            static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            const SECTOR: u64 = 512;
            let first = pointer_record_pos + XMAX_OFFSET as u64;
            first / SECTOR == (first + 7) / SECTOR
                && *ON.get_or_init(|| std::env::var("RDB_STAMP_AHEAD").map_or(true, |v| v != "0"))
        }
    }

    /// Writes a row's stored bytes into a reclaimed extent, for `txn`.
    ///
    /// They may reach the file before their log record is durable
    /// (`StorageIO::write_data_txn_ahead`), as the bytes of an appended row
    /// do: held back until `txn` commits, they made that commit sync at once,
    /// and an INSERT or a COPY into a table with room in it waited for the
    /// disk once a row. What they go over is a dead version's, dead for good
    /// before the extent was published (`vacuum::outcome_barrier`), which no
    /// reader asks for. A power cut leaves them named by no pointer, or, if
    /// the row's transaction committed, by one whose log record holds the row
    /// whole and is replayed.
    ///
    /// Off with `RDB_FILL_AHEAD=0`.
    pub(crate) async fn fill_extent<S: StorageIO>(io: &S, txn: u64, position: u64, stored: &[u8]) {
        if Self::fills_ahead() {
            let _ = io.write_data_txn_ahead(txn, position, stored).await;
        } else {
            let _ = io.write_data_txn(txn, position, stored).await;
        }
    }

    /// Whether [`Self::fill_extent`] writes before its log record is durable.
    pub(crate) fn fills_ahead() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| std::env::var("RDB_FILL_AHEAD").map_or(true, |v| v != "0"))
    }

    /// [`Self::save_at_in_txn`] through `StorageIO::write_data_txn_ahead`.
    async fn save_at_ahead<S: StorageIO>(
        &self,
        io: &S,
        pointer_record_pos: u64,
        txn: u64,
    ) -> Result<u64> {
        if (pointer_record_pos as usize) % TOTAL_LENGTH != 0 {
            return Err(super::error::RowError::Other(format!(
                "RowPointer save_at must be aligned to TOTAL_LENGTH={}, got {}",
                TOTAL_LENGTH, pointer_record_pos
            )));
        }
        let block = self.into_memory_block();
        let slice = block.into_slice();
        Ok(io.write_data_txn_ahead(txn, pointer_record_pos, slice).await)
    }

    /// Persists this RowPointer into the pointers IO at a specific byte position.
    ///
    /// This is used for in-place updates (e.g., tombstoning / updating length).
    /// In-place counterpart of `save_in_txn`, for rewriting an existing record.
    pub async fn save_at_in_txn<S: StorageIO>(
        &self,
        io: &S,
        pointer_record_pos: u64,
        txn: u64,
    ) -> Result<u64> {
        if (pointer_record_pos as usize) % TOTAL_LENGTH != 0 {
            return Err(super::error::RowError::Other(format!(
                "RowPointer save_at must be aligned to TOTAL_LENGTH={}, got {}",
                TOTAL_LENGTH, pointer_record_pos
            )));
        }

        let block = self.into_memory_block();
        let slice = block.into_slice();
        Ok(io.write_data_txn(txn, pointer_record_pos, slice).await)
    }

    pub async fn save_at<S: StorageIO>(&self, io: Arc<S>, pointer_record_pos: u64) -> Result<()> {
        if (pointer_record_pos as usize) % TOTAL_LENGTH != 0 {
            return Err(super::error::RowError::Other(format!(
                "RowPointer save_at must be aligned to TOTAL_LENGTH={}, got {}",
                TOTAL_LENGTH, pointer_record_pos
            )));
        }

        let block = self.into_memory_block();
        let slice = block.into_slice();
        io.write_data(pointer_record_pos, slice).await;
        Ok(())
    }

    /// Marks this row pointer as deleted (tombstone) and writes the updated pointer record
    /// back to the pointers IO at `pointer_record_pos`.
    pub async fn delete<S: StorageIO>(
        &mut self,
        pointers_io: Arc<S>,
        pointer_record_pos: u64,
        // A transaction to join, or `None` to open and commit one here.
        txn: Option<u64>,

        // The transaction removing this row. `FROZEN_TX` means the table is not
        // versioned, and the row is tombstoned outright as it always was.
        deleted_by: TxId,
    ) -> Result<()> {
        // A tombstoned slot holds nothing to retire, and retiring twice for the
        // same transaction is a no-op.
        //
        // An `xmax` belonging to some *other* transaction is deliberately
        // overwritten rather than treated as already-retired. It can only be
        // there if that transaction aborted — a live or committed one would have
        // been refused by `Table::check_write_conflict` before reaching here —
        // and an aborted retirement never happened. Leaving the stale stamp in
        // place would keep the old version visible alongside the replacement,
        // which is the row appearing twice.
        if self.deleted || (self.xmax != NO_TX && self.xmax == deleted_by) {
            return Ok(());
        }

        if deleted_by == FROZEN_TX {
            // Unversioned: no snapshot can exist to disagree, so the flag is the
            // whole truth and reclamation may act on it immediately.
            self.deleted = true;

            #[cfg(feature = "enable_long_row")]
            {
                self.is_active = false;
                self.deleted_at = Self::get_timestamp();
                self.update_timestamp();
            }
        } else {
            // Versioned: stamp, do not tombstone. A snapshot older than this
            // transaction must still be able to read the row, and reclamation
            // decides when that is no longer possible. Setting `deleted` here
            // would tell it the row predates versioning and is free to reuse.
            self.xmax = deleted_by;

            #[cfg(feature = "enable_long_row")]
            self.update_timestamp();
        }

        let owns_txn = txn.is_none();
        let txn = txn.unwrap_or_else(|| pointers_io.begin_txn());
        // A transaction opened here is ended here on every path: one left open
        // with a logged in-place stamp holds the log's pending count up, and
        // the log cannot be checkpointed again for the life of the process.
        // A versioned stamp changes the record's `xmax` and nothing else, and
        // means nothing until `deleted_by`'s outcome is recorded: where those
        // eight bytes lie inside one disk sector it goes to the file at once
        // (`stamps_ahead`), and the transaction's commit has nothing held
        // back to sync for on the spot.
        let saved = if deleted_by != FROZEN_TX && Self::stamps_ahead(pointer_record_pos) {
            self.save_at_ahead(&*pointers_io, pointer_record_pos, txn).await
        } else {
            self.save_at_in_txn(&*pointers_io, pointer_record_pos, txn).await
        };
        let token = match saved
        {
            Ok(token) => token,
            Err(e) => {
                if owns_txn {
                    pointers_io.abort_txn(txn).await;
                }
                return Err(e);
            }
        };
        if owns_txn {
            // The tombstone is not a tombstone until it is durable. Reporting a
            // row deleted whose deletion may not survive a restart is how a
            // deleted row comes back.
            if let Err(e) = pointers_io.commit_durable(token).await {
                pointers_io.abort_txn(txn).await;
                return Err(e.into());
            }
        }
        Ok(())
    }

    /// Largest row this layout can describe.
    ///
    /// The short-row layout stores a row's length in a `u32`, so a row past that
    /// wraps the field rather than failing. Nothing reachable through SQL gets
    /// near it, but `RowWrite` is a public API and the failure mode — a pointer
    /// claiming a length far smaller than the bytes actually written — is
    /// silent corruption rather than an error.
    #[cfg(not(feature = "enable_long_row"))]
    pub const MAX_ROW_BYTES: u64 = u32::MAX as u64;

    /// The long-row layout stores lengths in a `u64`. The cap here is a sanity
    /// bound, not a format limit: a single row of this size is a bug in the
    /// caller, and accepting it would mean a multi-gigabyte allocation.
    #[cfg(feature = "enable_long_row")]
    pub const MAX_ROW_BYTES: u64 = 1 << 40;

    /// Checks that a `RowWrite` describes a row this layout can actually store.
    ///
    /// Called before anything is allocated or written. Every check here
    /// corresponds to an assumption the encoder makes and would otherwise
    /// discover by panicking part-way through building the row — after the
    /// pointer had already been assigned an id.
    pub fn validate(row_write: &RowWrite) -> Result<()> {
        let mut total: u64 = 0;

        for column in row_write.columns_writing_data.iter() {
            let declared = column.size as u64;
            let actual = column.data.into_slice().len() as u64;

            if is_wide_numeric_write(column) {
                total = total.checked_add(declared).and_then(|t| t.checked_add(actual)).ok_or_else(|| {
                    super::error::RowError::InvalidLength("row length overflows u64".to_string())
                })?;
            } else if column.column_type == DbType::STRING {
                // A string no reader returns (`string_extent` refuses one
                // over this) was stored anyway, and every read of its row
                // failed from then on.
                if actual > crate::core::compression::MAX_VALUE_BYTES as u64 {
                    return Err(super::error::RowError::InvalidLength(format!(
                        "value of {} bytes in column {} exceeds the {}-byte limit of a stored value",
                        actual,
                        column.write_order,
                        crate::core::compression::MAX_VALUE_BYTES
                    )));
                }
                // A string contributes a fixed header plus its bytes, which live
                // in the variable-length region after the fixed columns.
                let header = column.column_type.get_size() as u64;
                if declared != header {
                    return Err(super::error::RowError::InvalidLength(format!(
                        "STRING column {} declares size {}, but its header is always {} bytes",
                        column.write_order, declared, header
                    )));
                }
                total = total
                    .checked_add(declared)
                    .and_then(|t| t.checked_add(actual))
                    .ok_or_else(|| {
                        super::error::RowError::InvalidLength(
                            "row length overflows u64".to_string(),
                        )
                    })?;
            } else {
                // A fixed-width column is copied into a slot of exactly its
                // declared size; a mismatch is a panic in `copy_from_slice`.
                if declared != actual {
                    return Err(super::error::RowError::InvalidLength(format!(
                        "column {} declares size {} but carries {} bytes",
                        column.write_order, declared, actual
                    )));
                }
                total = total.checked_add(declared).ok_or_else(|| {
                    super::error::RowError::InvalidLength("row length overflows u64".to_string())
                })?;
            }
        }

        if total > Self::MAX_ROW_BYTES {
            return Err(super::error::RowError::InvalidLength(format!(
                "row of {} bytes exceeds the {}-byte limit of this row layout",
                total,
                Self::MAX_ROW_BYTES
            )));
        }

        Ok(())
    }

    /// The bytes `row_write` is stored as under `policy`
    /// (`core::compression`), checked first ([`Self::validate`]):
    ///
    /// - no policy, or an empty one: the row as it always was;
    /// - a row codec: the row with its tail as one frame, when that saves
    ///   bytes ([`compress_tail`]);
    /// - column codecs: each such column's value as its own frame, when that
    ///   saves bytes ([`encode_values`]).
    ///
    /// Encoded once per write: an update that relocates stores these bytes,
    /// one that overwrites in place writes them.
    pub(crate) fn encode_row(
        row_write: &RowWrite,
        policy: Option<&crate::core::compression::StoragePolicy>,
    ) -> Result<MemoryBlock> {
        Self::validate(row_write)?;
        // A row holding a NUMERIC in its tail is stored uncompressed: the
        // compressed forms rewrite only strings' headers.
        let wide = row_write.columns_writing_data.iter().any(is_wide_numeric_write);
        if let Some(policy) = policy.filter(|p| !p.is_empty() && !wide) {
            if let Some(codec) = &policy.row {
                let (total, strings) = Self::calculate_total_bytes(row_write);
                let raw = Self::build_row_data(row_write, total as usize, strings as usize, &[]);
                if let Some(stored) = compress_tail(raw.into_slice(), row_write, codec) {
                    let fixed = (total - strings as u64) as usize;
                    policy.counters.record(true, strings as usize, stored.len() - fixed);
                    return Ok(MemoryBlock::from_vec(stored));
                }
                return Ok(raw);
            }
            if let Some((stored, compressed)) = encode_values(row_write, policy) {
                let (total, strings) = Self::calculate_total_bytes(&stored);
                return Ok(Self::build_row_data(&stored, total as usize, strings as usize, &compressed));
            }
        }
        let (total, strings) = Self::calculate_total_bytes(row_write);
        Ok(Self::build_row_data(row_write, total as usize, strings as usize, &[]))
    }

    fn calculate_total_bytes(row_write: &RowWrite) -> (u64, u32) {
        #[cfg(feature = "enable_long_row")]
        {
            let mut total_bytes = row_write
                .columns_writing_data
                .iter()
                .map(|col| col.size as u64)
                .sum::<u64>();

            let total_string_size = row_write
                .columns_writing_data
                .iter()
                .filter(|col| in_tail(col))
                .map(|col| col.data.into_slice().len() as u32)
                .sum::<u32>();

            total_bytes += total_string_size as u64;
            (total_bytes, total_string_size)
        }

        #[cfg(not(feature = "enable_long_row"))]
        {
            let mut total_bytes = row_write
                .columns_writing_data
                .iter()
                .map(|col| col.size as u64)
                .sum::<u64>();

            let total_string_size = row_write
                .columns_writing_data
                .iter()
                .filter(|col| in_tail(col))
                .map(|col| col.data.into_slice().len() as u32)
                .sum::<u32>();

            total_bytes += total_string_size as u64;
            (total_bytes, total_string_size)
        }
    }

    /// The bytes of a row: every column in `write_order`, a fixed-width one
    /// as it is and a string as its 12-byte header, then the strings
    /// (layout in [`RowPointer::write_row_with_pointer_record_pos`]). A
    /// string column whose `write_order` is in `compressed` carries a frame
    /// ([`encode_for_storage`]) and gets the flag in its header's length.
    ///
    /// The one encoder: an insert and an in-place rewrite used to build the
    /// bytes each with a copy of this loop.
    fn build_row_data(
        row_write: &RowWrite,
        total_bytes: usize,
        total_string_size: usize,
        compressed: &[u32],
    ) -> MemoryBlock {
        let mut block = MEMORY_POOL.acquire(total_bytes);
        let slice = block.into_slice_mut();

        let mut row_position: u64 = 0;

        let mut string_block = if total_string_size > 0 {
            MEMORY_POOL.acquire(total_string_size)
        } else {
            MemoryBlock::default()
        };
        let string_slice = string_block.into_slice_mut();

        let mut end_of_row: u64 = row_write
            .columns_writing_data
            .iter()
            .map(|col| col.size as u64)
            .sum();

        let mut string_data_position: u64 = 0;

        for column in row_write
            .columns_writing_data
            .iter()
            .sorted_by(|a, b| a.write_order.cmp(&b.write_order))
        {
            let end_of_column = row_position + column.size as u64;

            if is_wide_numeric_write(column) {
                let cell = column.data.into_slice();
                string_slice[string_data_position as usize..string_data_position as usize + cell.len()]
                    .copy_from_slice(cell);
                string_data_position += cell.len() as u64;
                let slot = &mut slice[row_position as usize..end_of_column as usize];
                slot.fill(0);
                slot[0..8].copy_from_slice(&end_of_row.to_le_bytes());
                slot[8..12].copy_from_slice(&(cell.len() as u32).to_le_bytes());
                slot[16] = WIDE_NUMERIC_ESCAPE;
                end_of_row += cell.len() as u64;
                row_position = end_of_column;
            } else if column.column_type == DbType::STRING {
                let string_column_slice = column.data.into_slice();
                let string_size = string_column_slice.len() as u32;

                if string_size > 0 {
                    string_slice[string_data_position as usize
                        ..string_data_position as usize + string_size as usize]
                        .copy_from_slice(string_column_slice);
                    string_data_position += string_size as u64;
                }

                let end_of_row_bytes = end_of_row.to_le_bytes();

                // Write STRING_POINTER (offset from row start)
                slice[row_position as usize..row_position as usize + 8]
                    .copy_from_slice(&end_of_row_bytes);

                // Write STRING_SIZE, flagged when the bytes are a frame.
                let length_word = if compressed.contains(&column.write_order) {
                    string_size | crate::core::compression::COMPRESSED
                } else {
                    string_size
                };
                slice[row_position as usize + 8..row_position as usize + 4 + 8]
                    .copy_from_slice(&length_word.to_le_bytes());

                end_of_row += string_column_slice.len() as u64;
                row_position = end_of_column;
            } else {
                let column_slice = column.data.into_slice();
                slice[row_position as usize..end_of_column as usize].copy_from_slice(column_slice);
                row_position = end_of_column;
            }
        }

        if total_string_size > 0 {
            slice[row_position as usize..row_position as usize + total_string_size]
                .copy_from_slice(string_slice);
        }

        block
    }

    /// Updates an existing row.
    ///
    /// Rules:
    /// 1) If the new row total length is bigger than the old row length: tombstone this pointer
    ///    and append the updated row at the end, returning the new pointer.
    /// 2) If equal or smaller: overwrite the row data in-place and update this pointer's length
    ///    (and metadata), returning the updated pointer.
    pub async fn update<S: StorageIO>(
        &mut self,
        pointers_io: Arc<S>,
        rows_io: Arc<S>,
        pointer_record_pos: u64,

        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,
        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,

        table_length: &AtomicU64,

        #[cfg(feature = "enable_long_row")] cluster: u32,

        row_write: &RowWrite,
    ) -> Result<RowPointer> {
        let (p, new_pos) = self
            .update_with_pointer_record_pos(
                pointers_io,
                rows_io,
                pointer_record_pos,
                last_id,
                table_length,
                #[cfg(feature = "enable_long_row")]
                cluster,
                row_write,
                None,
                None,
                // No transaction: this wrapper has always meant an immediately
                // visible write.
                FROZEN_TX,
            )
            .await?;
        let _ = new_pos;
        Ok(p)
    }

    /// Same as `update`, but returns the newly appended pointer-record position when the update
    /// requires tombstoning and appending a fresh pointer record.
    pub async fn update_with_pointer_record_pos<S: StorageIO>(
        &mut self,
        pointers_io: Arc<S>,
        rows_io: Arc<S>,
        pointer_record_pos: u64,
        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,
        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,
        table_length: &AtomicU64,
        #[cfg(feature = "enable_long_row")] cluster: u32,
        row_write: &RowWrite,
        txn: Option<u64>,
        free_space: Option<&FreeSpace>,
        written_by: TxId,
    ) -> Result<(RowPointer, Option<u64>)> {
        self.update_encoded(
            pointers_io,
            rows_io,
            pointer_record_pos,
            last_id,
            table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            row_write,
            Self::encode_row(row_write, None)?.into_slice(),
            txn,
            free_space,
            written_by,
        )
        .await
    }

    /// [`Self::update_with_pointer_record_pos`] with a table's compression
    /// applied, as [`Self::write_row_with_pointer_record_pos_compressed`]
    /// applies it. The in-place rewrite and the relocation store the same
    /// bytes, encoded once.
    pub async fn update_with_pointer_record_pos_compressed<S: StorageIO>(
        &mut self,
        pointers_io: Arc<S>,
        rows_io: Arc<S>,
        pointer_record_pos: u64,
        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,
        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,
        table_length: &AtomicU64,
        #[cfg(feature = "enable_long_row")] cluster: u32,
        row_write: &RowWrite,
        policy: &crate::core::compression::StoragePolicy,
        txn: Option<u64>,
        free_space: Option<&FreeSpace>,
        written_by: TxId,
    ) -> Result<(RowPointer, Option<u64>)> {
        let block = Self::encode_row(row_write, Some(policy))?;
        self.update_encoded(
            pointers_io,
            rows_io,
            pointer_record_pos,
            last_id,
            table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            row_write,
            block.into_slice(),
            txn,
            free_space,
            written_by,
        )
        .await
    }

    /// The update itself, of a row already encoded for storage.
    async fn update_encoded<S: StorageIO>(
        &mut self,
        pointers_io: Arc<S>,
        rows_io: Arc<S>,
        pointer_record_pos: u64,

        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,
        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,

        table_length: &AtomicU64,

        #[cfg(feature = "enable_long_row")] cluster: u32,

        row_write: &RowWrite,

        // The row's bytes as stored (`encode_row`).
        stored: &[u8],

        // A transaction to join, or `None` to open and commit one here.
        txn: Option<u64>,

        // Reclaimed extents for the relocation path to draw from.
        free_space: Option<&FreeSpace>,

        // The transaction making the change. The relocation path stamps the
        // replacement version with it.
        written_by: TxId,
    ) -> Result<(RowPointer, Option<u64>)> {
        if unlikely(row_write.columns_writing_data.iter().any(is_wide_numeric_write)) {
            crate::core::rql::wide_numeric::note_stored(rows_io.get_location()).map_err(super::error::RowError::Io)?;
        }
        Self::validate(row_write)?;

        // A transaction opened here is ended here, on every path. The body
        // below has half a dozen ways out, and any of them taken with an
        // in-place write already logged left the transaction open — holding
        // the log's pending count up so it could never be checkpointed again.
        // So the body runs inside the transaction as if a caller had supplied
        // it, and this level commits or aborts.
        if txn.is_none() {
            let txn = rows_io.begin_txn();
            let result = Box::pin(self.update_encoded(
                pointers_io.clone(),
                rows_io.clone(),
                pointer_record_pos,
                last_id,
                table_length,
                #[cfg(feature = "enable_long_row")]
                cluster,
                row_write,
                stored,
                Some(txn),
                free_space,
                written_by,
            ))
            .await;
            return match result {
                Err(e) => {
                    pointers_io.abort_txn(txn).await;
                    Err(e)
                }
                Ok((pointer, moved_to)) => {
                    if let Err(e) = pointers_io.commit_durable(txn).await {
                        // A relocation that is not durable owns no extent that
                        // survives a restart; leaving the loan out would shield
                        // those bytes from every future sweep.
                        if moved_to.is_some() {
                            if let Some(free_space) = free_space {
                                free_space.release_failed_loan(pointer.position);
                            }
                        }
                        pointers_io.abort_txn(txn).await;
                        return Err(e.into());
                    }
                    Ok((pointer, moved_to))
                }
            };
        }

        let new_total_bytes_u64 = stored.len() as u64;
        let old_len_u64 = self.length as u64;

        // One transaction for whichever path we take. Both of them touch two
        // files, and neither half is meaningful on its own.
        let owns_txn = txn.is_none();
        let txn = txn.unwrap_or_else(|| rows_io.begin_txn());
        let pointers_io_for_commit = pointers_io.clone();

        // A row that outgrew its extent has to move. So does *any* row being
        // changed by a transaction: overwriting the bytes in place would leave
        // nothing to roll back to, and a snapshot older than the update would
        // read the new value through a version it is entitled to see unchanged.
        // Only a write outside any transaction — where there is no rollback and
        // no other snapshot — may overwrite.
        let must_relocate = new_total_bytes_u64 > old_len_u64 || written_by != FROZEN_TX;

        if must_relocate {
            // Snapshot before `delete` stamps the tombstone fields over it.
            let previous = self.clone();

            // Retire the old version and append the replacement. Under
            // versioning that is a stamp rather than a tombstone, so a snapshot
            // older than this update still reads the row it was looking at.
            self.delete(
                pointers_io.clone(),
                pointer_record_pos,
                Some(txn),
                written_by,
            )
            .await?;

            let (new_pointer_record_pos, new_pointer) =
                RowPointer::write_encoded_row(
                    pointers_io,
                    rows_io,
                    last_id,
                    table_length,
                    #[cfg(feature = "enable_long_row")]
                    cluster,
                    row_write,
                    stored,
                    // Same transaction: tombstoning the old pointer and appending
                    // the replacement must not be separable by a crash.
                    Some(txn),
                    free_space,
                    // The replacement is the same row, so it keeps the row's
                    // history rather than presenting itself as newly created.
                    Some(&previous),
                    // ...but it is a new *version*, so it is stamped with the
                    // transaction making the change, not the one that inserted it.
                    written_by,
                )
                .await?;

            if owns_txn {
                if let Err(e) = pointers_io_for_commit.commit_durable(txn).await {
                    // The relocation is not durable, so the extent it was
                    // placed in is not owned by anything that survives a
                    // restart. Leaving the loan outstanding would shield those
                    // bytes from every future sweep.
                    if let (Some(free_space), Some(position)) =
                        (free_space, Some(new_pointer.position))
                    {
                        free_space.release_failed_loan(position);
                    }
                    return Err(e.into());
                }
            }

            return Ok((new_pointer, Some(new_pointer_record_pos)));
        }

        // Overwrite in-place.
        let slice = stored;

        // Row bytes and the pointer's new length are one transaction: a crash
        // between them would otherwise leave the row rewritten while the pointer
        // still describes its old length.
        let _ = rows_io.write_data_txn(txn, self.position, slice).await;
        crate::core::row_checksums::record(
            &*rows_io,
            txn,
            pointer_record_pos / ROW_POINTER_RECORD_LEN as u64,
            self.position,
            slice,
        )
        .await;

        #[cfg(feature = "enable_long_row")]
        {
            // Recompute checksum and bump updated_at.
            self.checksum = CRC.checksum(slice);
            self.update_timestamp();
            self.version = self.version.saturating_add(1);
        }

        #[cfg(feature = "enable_long_row")]
        {
            self.length = new_total_bytes_u64;
        }

        #[cfg(not(feature = "enable_long_row"))]
        {
            self.length = u32::try_from(new_total_bytes_u64).map_err(|_| {
                super::error::RowError::Other(format!(
                    "Updated row length {} overflows u32 length field",
                    new_total_bytes_u64
                ))
            })?;
        }

        let token = self
            .save_at_in_txn(&*pointers_io, pointer_record_pos, txn)
            .await?;
        if owns_txn {
            pointers_io.commit_durable(token).await?;
        }
        Ok((self.clone(), None))
    }

    /// Serializes the RowPointer into a Vec<u8>
    pub fn into_memory_block(&self) -> MemoryBlock {
        let mut block = MEMORY_POOL.acquire(TOTAL_LENGTH as usize);
        let slice = block.into_slice_mut();

        debug_assert!(slice.len() == TOTAL_LENGTH, "Buffer size mismatch");

        let mut cursor = Cursor::new(slice);
        cursor.set_position(0);

        // Write all fields in order
        #[cfg(feature = "enable_long_row")]
        cursor.write_u128::<LittleEndian>(self.id).unwrap();
        #[cfg(feature = "enable_long_row")]
        cursor.write_u64::<LittleEndian>(self.length).unwrap();

        #[cfg(not(feature = "enable_long_row"))]
        cursor.write_u64::<LittleEndian>(self.id).unwrap();

        #[cfg(not(feature = "enable_long_row"))]
        cursor.write_u32::<LittleEndian>(self.length).unwrap();

        cursor.write_u64::<LittleEndian>(self.position).unwrap();
        cursor.write_u8(self.deleted as u8).unwrap();

        #[cfg(feature = "enable_long_row")]
        {
            cursor.write_u32::<LittleEndian>(self.checksum).unwrap();
            cursor.write_u32::<LittleEndian>(self.cluster).unwrap();
            cursor.write_u128::<LittleEndian>(self.deleted_at).unwrap();
            cursor.write_u128::<LittleEndian>(self.created_at).unwrap();
            cursor.write_u128::<LittleEndian>(self.updated_at).unwrap();
            cursor.write_u16::<LittleEndian>(self.version).unwrap();
            cursor.write_u8(self.is_active as u8).unwrap();
        }

        cursor.write_u64::<LittleEndian>(self.xmin).unwrap();
        cursor.write_u64::<LittleEndian>(self.xmax).unwrap();

        block
    }

    /// Deserializes a slice of u8 into a RowPointer
    pub fn from_slice(buffer: &[u8; TOTAL_LENGTH]) -> Self {
        // ID field
        #[cfg(feature = "enable_long_row")]
        let id = unsafe { u128::from_le_bytes(*buffer.as_ptr().cast::<[u8; 16]>()) };

        #[cfg(not(feature = "enable_long_row"))]
        let id = unsafe { u64::from_le_bytes(*buffer.as_ptr().cast::<[u8; 8]>()) };

        // Length field
        #[cfg(feature = "enable_long_row")]
        let length = unsafe { u64::from_le_bytes(*buffer.as_ptr().add(16).cast::<[u8; 8]>()) };

        #[cfg(not(feature = "enable_long_row"))]
        let length = unsafe { u32::from_le_bytes(*buffer.as_ptr().add(8).cast::<[u8; 4]>()) };

        // Position field (u64 in both cases)
        #[cfg(feature = "enable_long_row")]
        let position = unsafe { u64::from_le_bytes(*buffer.as_ptr().add(24).cast::<[u8; 8]>()) };

        #[cfg(not(feature = "enable_long_row"))]
        let position = unsafe { u64::from_le_bytes(*buffer.as_ptr().add(12).cast::<[u8; 8]>()) };

        // Deleted field (bool - 1 byte)
        #[cfg(feature = "enable_long_row")]
        let deleted = unsafe { u8::from_le_bytes(*buffer.as_ptr().add(32).cast::<[u8; 1]>()) } != 0;

        #[cfg(not(feature = "enable_long_row"))]
        let deleted = unsafe { u8::from_le_bytes(*buffer.as_ptr().add(20).cast::<[u8; 1]>()) } != 0;

        // The following fields only exist in the long row format
        #[cfg(feature = "enable_long_row")]
        let checksum = unsafe { u32::from_le_bytes(*buffer.as_ptr().add(33).cast::<[u8; 4]>()) };

        #[cfg(feature = "enable_long_row")]
        let cluster = unsafe { u32::from_le_bytes(*buffer.as_ptr().add(37).cast::<[u8; 4]>()) };

        #[cfg(feature = "enable_long_row")]
        let deleted_at =
            unsafe { u128::from_le_bytes(*buffer.as_ptr().add(41).cast::<[u8; 16]>()) };

        #[cfg(feature = "enable_long_row")]
        let created_at =
            unsafe { u128::from_le_bytes(*buffer.as_ptr().add(57).cast::<[u8; 16]>()) };

        #[cfg(feature = "enable_long_row")]
        let updated_at =
            unsafe { u128::from_le_bytes(*buffer.as_ptr().add(73).cast::<[u8; 16]>()) };

        #[cfg(feature = "enable_long_row")]
        let version = unsafe { u16::from_le_bytes(*buffer.as_ptr().add(89).cast::<[u8; 2]>()) };

        #[cfg(feature = "enable_long_row")]
        let is_active =
            unsafe { u8::from_le_bytes(*buffer.as_ptr().add(91).cast::<[u8; 1]>()) } != 0;

        // The stamps sit at the end of the record, so their offsets follow from
        // the record length rather than being another constant to keep in step.
        let (xmin, xmax) = read_stamps(buffer);

        // Create the RowPointer struct from the read values
        let row_pointer = RowPointer {
            xmin,
            xmax,
            id,
            length,
            position,
            deleted,
            #[cfg(feature = "enable_long_row")]
            checksum,
            #[cfg(feature = "enable_long_row")]
            cluster,
            #[cfg(feature = "enable_long_row")]
            deleted_at,
            #[cfg(feature = "enable_long_row")]
            created_at,
            #[cfg(feature = "enable_long_row")]
            updated_at,
            #[cfg(feature = "enable_long_row")]
            version,
            #[cfg(feature = "enable_long_row")]
            is_active,
            writing_data: WritingData {
                total_columns_size: 0, // Placeholder, will be set later
                total_strings_size: 0, // Placeholder, will be set later
            },
        };

        row_pointer
    }

    /// Deserializes a slice of u8 into a RowPointer
    pub fn from_slice_unknown(buffer: &[u8]) -> Self {
        // ID field
        #[cfg(feature = "enable_long_row")]
        let id = unsafe { u128::from_le_bytes(*buffer.as_ptr().cast::<[u8; 16]>()) };

        #[cfg(not(feature = "enable_long_row"))]
        let id = unsafe { u64::from_le_bytes(*buffer.as_ptr().cast::<[u8; 8]>()) };

        // Length field
        #[cfg(feature = "enable_long_row")]
        let length = unsafe { u64::from_le_bytes(*buffer.as_ptr().add(16).cast::<[u8; 8]>()) };

        #[cfg(not(feature = "enable_long_row"))]
        let length = unsafe { u32::from_le_bytes(*buffer.as_ptr().add(8).cast::<[u8; 4]>()) };

        // Position field (u64 in both cases)
        #[cfg(feature = "enable_long_row")]
        let position = unsafe { u64::from_le_bytes(*buffer.as_ptr().add(24).cast::<[u8; 8]>()) };

        #[cfg(not(feature = "enable_long_row"))]
        let position = unsafe { u64::from_le_bytes(*buffer.as_ptr().add(12).cast::<[u8; 8]>()) };

        // Deleted field (bool - 1 byte)
        #[cfg(feature = "enable_long_row")]
        let deleted = unsafe { u8::from_le_bytes(*buffer.as_ptr().add(32).cast::<[u8; 1]>()) } != 0;

        #[cfg(not(feature = "enable_long_row"))]
        let deleted = unsafe { u8::from_le_bytes(*buffer.as_ptr().add(20).cast::<[u8; 1]>()) } != 0;

        // The following fields only exist in the long row format
        #[cfg(feature = "enable_long_row")]
        let checksum = unsafe { u32::from_le_bytes(*buffer.as_ptr().add(33).cast::<[u8; 4]>()) };

        #[cfg(feature = "enable_long_row")]
        let cluster = unsafe { u32::from_le_bytes(*buffer.as_ptr().add(37).cast::<[u8; 4]>()) };

        #[cfg(feature = "enable_long_row")]
        let deleted_at =
            unsafe { u128::from_le_bytes(*buffer.as_ptr().add(41).cast::<[u8; 16]>()) };

        #[cfg(feature = "enable_long_row")]
        let created_at =
            unsafe { u128::from_le_bytes(*buffer.as_ptr().add(57).cast::<[u8; 16]>()) };

        #[cfg(feature = "enable_long_row")]
        let updated_at =
            unsafe { u128::from_le_bytes(*buffer.as_ptr().add(73).cast::<[u8; 16]>()) };

        #[cfg(feature = "enable_long_row")]
        let version = unsafe { u16::from_le_bytes(*buffer.as_ptr().add(89).cast::<[u8; 2]>()) };

        #[cfg(feature = "enable_long_row")]
        let is_active =
            unsafe { u8::from_le_bytes(*buffer.as_ptr().add(91).cast::<[u8; 1]>()) } != 0;

        // The stamps sit at the end of the record, so their offsets follow from
        // the record length rather than being another constant to keep in step.
        let (xmin, xmax) = read_stamps(buffer);

        // Create the RowPointer struct from the read values
        let row_pointer = RowPointer {
            xmin,
            xmax,
            id,
            length,
            position,
            deleted,
            #[cfg(feature = "enable_long_row")]
            checksum,
            #[cfg(feature = "enable_long_row")]
            cluster,
            #[cfg(feature = "enable_long_row")]
            deleted_at,
            #[cfg(feature = "enable_long_row")]
            created_at,
            #[cfg(feature = "enable_long_row")]
            updated_at,
            #[cfg(feature = "enable_long_row")]
            version,
            #[cfg(feature = "enable_long_row")]
            is_active,
            writing_data: WritingData {
                total_columns_size: 0, // Placeholder, will be set later
                total_strings_size: 0, // Placeholder, will be set later
            },
        };

        row_pointer
    }

    /// Reads a RowPointer from the given StorageIO at the specified position
    pub async fn read_from_io<S: StorageIO>(io: &mut S, position: &mut u64) -> Result<Self> {
        let mut slice: [u8; TOTAL_LENGTH] = [0; TOTAL_LENGTH];

        // A failed read leaves `slice` zeroed, and a zeroed record decodes as a
        // live pointer at offset 0 — so the error is returned, not discarded.
        io.read_data_into_buffer(position, &mut slice)
            .await
            .map_err(super::error::RowError::Io)?;

        let row_pointer = Self::from_slice(&slice);

        Ok(row_pointer)
    }

    /// Fetches specific columns of a row based on the RowFetch specification
    ///
    /// This method reads only the columns specified in the RowFetch rather than the entire row,
    /// which can be more efficient for queries that only need specific columns.
    ///
    /// # Arguments
    ///
    /// * `io` - The storage I/O provider to read from
    /// * `row_fetch` - Specification of which columns to fetch and their positions/sizes
    ///
    /// # Returns
    ///
    /// A Result containing the constructed Row with only the requested columns
    pub async fn fetch_row<S: StorageIO>(&self, io: Arc<S>, row_fetch: &RowFetch) -> Result<Row> {
        // Skip fetching if the row is marked as deleted
        if self.deleted {
            return Err(super::error::RowError::NotFound(
                "Row is marked as deleted".into(),
            ));
        }
        if let Err(e) = self.check_column_range() {
            return Err(super::error::RowError::InvalidData(e.to_string()));
        }

        // Create a vector to hold all the columns
        let mut columns: crate::core::row::row::RowColumns =
            SmallVec::with_capacity(row_fetch.columns_fetching_data.len());

        // Pre-allocate columns with placeholders
        for _ in 0..row_fetch.columns_fetching_data.len() {
            columns.push(Column {
                schema_id: 0,
                data: MemoryBlock::default(),
                column_type: DbType::U8,
            });
        }

        let mut string_headers_buffer: SmallVec<[u8; 128]> = SmallVec::new();
        let mut first_pass_reads: SmallVec<[(u64, &mut [u8]); 32]> = SmallVec::new();
        let mut string_col_indices: SmallVec<[usize; 8]> = SmallVec::new();

        for (i, column_data) in row_fetch.columns_fetching_data.iter().enumerate() {
            if column_data.column_type == DbType::STRING {
                string_col_indices.push(i);
            } else {
                let position = self.position + column_data.column_offset as u64;
                let c_size = column_data.size as usize;

                let block = MEMORY_POOL.acquire(c_size);
                let col = &mut columns[i];
                col.data = block;
                col.schema_id = crate::core::row::row::schema_id_of(column_data.schema_id);
                col.column_type = column_data.column_type.clone();

                let ptr = col.data.as_mut_ptr();
                let len = col.data.len();
                let buf = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
                first_pass_reads.push((position, buf));
            }
        }

        if !string_col_indices.is_empty() {
            string_headers_buffer.resize(string_col_indices.len() * 12, 0);

            for (chunk, &col_idx) in string_headers_buffer
                .chunks_exact_mut(12)
                .zip(string_col_indices.iter())
            {
                let column_data = &row_fetch.columns_fetching_data[col_idx];
                let position = self.position + column_data.column_offset as u64;
                first_pass_reads.push((position, chunk));
            }
        }

        // Not discarded: the column buffers come from the pool unzeroed, so a
        // read that failed or fell short would hand back whatever the buffer
        // last held — another row's bytes — as this row, with no error.
        if !first_pass_reads.is_empty() {
            io.read_vectored(&mut first_pass_reads)
                .await
                .map_err(super::error::RowError::Io)?;
        }

        drop(first_pass_reads);

        if !string_col_indices.is_empty() {
            let mut second_pass_reads: SmallVec<[(u64, &mut [u8]); 8]> = SmallVec::new();
            // The columns whose stored bytes are a frame, decoded once read,
            // and those whose value is in the row's tail frame.
            let mut compressed: SmallVec<[usize; 4]> = SmallVec::new();
            let mut tails: SmallVec<[TailValue; 4]> = SmallVec::new();

            for (chunk, &col_idx) in string_headers_buffer
                .chunks_exact(12)
                .zip(string_col_indices.iter())
            {
                // The checks every string reader makes (`string_cell`): this
                // copy of them predated it.
                let cell = string_cell(self.position, self.length as u64, chunk)
                    .map_err(|e| super::error::RowError::InvalidData(e.to_string()))?;

                let col = &mut columns[col_idx];
                col.schema_id = crate::core::row::row::schema_id_of(row_fetch.columns_fetching_data[col_idx].schema_id);
                col.column_type = DbType::STRING;

                let (string_row_position, string_size) = match cell {
                    StringCell::Bytes { at, len, frame } => {
                        if frame {
                            compressed.push(col_idx);
                        }
                        (at, len)
                    }
                    StringCell::InTail { frame_at, frame_len, pos, len } => {
                        col.data = MemoryBlock::default();
                        if len != 0 {
                            tails.push(TailValue { col_idx, frame_at, frame_len, pos, len });
                        }
                        continue;
                    }
                };

                if string_size == 0 {
                    col.data = MemoryBlock::default();
                    continue;
                }

                col.data = MEMORY_POOL.acquire(string_size);
                let ptr = col.data.as_mut_ptr();
                let len = col.data.len();
                let buf = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
                second_pass_reads.push((string_row_position, buf));
            }

            if !second_pass_reads.is_empty() {
                io.read_vectored(&mut second_pass_reads)
                    .await
                    .map_err(super::error::RowError::Io)?;
            }
            drop(second_pass_reads);
            for col_idx in compressed {
                let col = &mut columns[col_idx];
                col.data = crate::core::compression::decompress(col.data.into_slice())
                    .map_err(|e| super::error::RowError::InvalidData(e.to_string()))?;
            }
            if !tails.is_empty() {
                fill_from_tails(&*io, &mut columns, &tails)
                    .await
                    .map_err(|e| super::error::RowError::InvalidData(e.to_string()))?;
            }
        }

        if crate::core::rql::wide_numeric::STORED.load(std::sync::atomic::Ordering::Relaxed) {
            self.resolve_wide_numerics(&*io, &mut columns).await?;
        }
        // Create and return the Row with just the fetched columns
        Ok(Row {
            position: self.position,
            columns,
            length: self.length,
        })
    }

    /// Each fetched NUMERIC slot that is the escape to a value in the row's
    /// tail ([`WIDE_NUMERIC_ESCAPE`]) replaced by that value's wide cell.
    async fn resolve_wide_numerics<S: StorageIO>(
        &self,
        io: &S,
        columns: &mut crate::core::row::row::RowColumns,
    ) -> Result<()> {
        for col in columns.iter_mut() {
            if col.column_type != DbType::DECIMAL || !is_wide_numeric_slot(col.data.into_slice()) {
                continue;
            }
            let header: [u8; STRING_HEADER_BYTES] = col.data.into_slice()[..STRING_HEADER_BYTES].try_into().unwrap();
            let (at, len) = match string_cell(self.position, self.length as u64, &header)
                .map_err(|e| super::error::RowError::InvalidData(e.to_string()))?
            {
                StringCell::Bytes { at, len, frame: false } if len >= 20 => (at, len),
                _ => {
                    return Err(super::error::RowError::InvalidData(
                        "a NUMERIC slot points at no value in its row".to_string(),
                    ));
                }
            };
            let mut block = MEMORY_POOL.acquire(len);
            {
                let ptr = block.as_mut_ptr();
                let buf = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
                let mut reads: SmallVec<[(u64, &mut [u8]); 1]> = SmallVec::new();
                reads.push((at, buf));
                io.read_vectored(&mut reads).await.map_err(super::error::RowError::Io)?;
            }
            if !crate::core::rql::wide_numeric::is_wide_cell(block.into_slice()) {
                return Err(super::error::RowError::InvalidData("a NUMERIC in a row's tail is damaged".to_string()));
            }
            col.data = block;
        }
        Ok(())
    }

    /// Whether a fetch of this row may take enough memory to wait for
    /// ([`Self::room_to_read`]).
    #[inline]
    pub fn is_large(&self) -> bool {
        self.length as usize >= crate::core::large_memory::LARGE
    }

    /// Waits until `statement` has the memory to fetch `row_fetch`'s strings
    /// of this large row (`large_memory::room_to_read`). `kept`: the row goes
    /// into the result, rather than being looked at and let go.
    pub async fn room_to_read<S: StorageIO>(
        &self,
        io: &S,
        row_fetch: &RowFetch,
        statement: Option<&std::sync::Arc<crate::core::cancel::StatementCancel>>,
        kept: bool,
    ) -> std::io::Result<()> {
        let Some(statement) = statement else { return Ok(()) };
        let bytes = self.string_bytes(io, row_fetch, |_| true).await?;
        if bytes >= crate::core::large_memory::LARGE {
            crate::core::large_memory::room_to_read(statement, bytes as u64).await?;
            if kept {
                statement.note_large_result(bytes as u64);
            }
        }
        Ok(())
    }

    /// Waits until `statement` has the memory to write this large row anew
    /// with other values in the columns `assigned` (by schema id): the rest
    /// is read, merged and encoded again (`large_memory::room_to_rewrite`).
    pub async fn room_to_rewrite<S: StorageIO>(
        &self,
        io: &S,
        full_fetch: &RowFetch,
        statement: Option<&std::sync::Arc<crate::core::cancel::StatementCancel>>,
        assigned: impl Fn(u32) -> bool,
    ) -> std::io::Result<()> {
        let Some(statement) = statement else { return Ok(()) };
        let bytes = self.string_bytes(io, full_fetch, |schema_id| !assigned(schema_id)).await?;
        if bytes >= crate::core::large_memory::LARGE {
            crate::core::large_memory::room_to_rewrite(statement, bytes as u64).await?;
        }
        Ok(())
    }

    /// The stored length of the strings of `row_fetch` whose schema id `which`
    /// picks.
    async fn string_bytes<S: StorageIO>(
        &self,
        io: &S,
        row_fetch: &RowFetch,
        which: impl Fn(u32) -> bool,
    ) -> std::io::Result<usize> {
        let mut bytes = 0usize;
        for column in
            row_fetch.columns_fetching_data.iter().filter(|c| c.column_type == DbType::STRING && which(c.schema_id as u32))
        {
            let mut header = [0u8; STRING_HEADER_BYTES];
            io.read_vectored(&mut [(self.position + column.column_offset as u64, &mut header[..])]).await?;
            bytes += match string_cell(self.position, self.length as u64, &header)? {
                StringCell::Bytes { len, .. } | StringCell::InTail { len, .. } => len,
            };
        }
        Ok(bytes)
    }

    pub async fn fetch_row_reuse_async<S: StorageIO>(
        &self,
        io: &S,
        row_fetch: &RowFetch,
        row_reuse: &mut Row,
    ) -> std::io::Result<()> {
        // Every scan path filters deleted pointers out before it gets here, so
        // this is a guard against a caller bug, not a case that occurs.
        if unlikely(self.deleted) {
            return Err(std::io::Error::other("row is marked as deleted"));
        }
        self.check_column_range()?;

        let columns = &mut row_reuse.columns;

        // Ensure we have exactly the needed number of column slots without dropping reusable ones unnecessarily.
        let needed = row_fetch.columns_fetching_data.len();
        let current_len = columns.len();

        // Both arms are the resize case. `row_reuse` is threaded through a whole
        // scan against one `RowFetch`, so `needed` is fixed for the entire loop
        // and only the very first row of a scan takes either branch.
        if unlikely(current_len < needed) {
            // Grow columns with cheap placeholders; these will be overwritten below.
            columns.reserve(needed - current_len);
            for _ in 0..(needed - current_len) {
                columns.push(Column {
                    schema_id: 0,
                    data: MemoryBlock::default(),
                    column_type: DbType::U8, // placeholder, will be set properly
                });
            }
        } else if unlikely(current_len > needed) {
            // Drop only the excess; common case keeps length stable so this won't happen often.
            columns.truncate(needed);
        }

        // Reuse buffers in-place when sizes match; otherwise, replace the MemoryBlock.
        // This avoids frequent drop+alloc cycles and SmallVec push/clear overhead.
        let mut string_headers_buffer: SmallVec<[u8; 128]> = SmallVec::new();
        let mut first_pass_reads: SmallVec<[(u64, &mut [u8]); 32]> = SmallVec::new();
        let mut string_col_indices: SmallVec<[usize; 8]> = SmallVec::new();

        for (i, column_data) in row_fetch.columns_fetching_data.iter().enumerate() {
            if column_data.column_type == DbType::STRING {
                string_col_indices.push(i);
            } else {
                let position = self.position + column_data.column_offset as u64;
                let col = &mut columns[i];
                let c_size = column_data.size as usize;

                // The reuse hit. For a fixed-width column `c_size` is the same
                // on every row of the scan, so after the first row this block is
                // dead — which is exactly what the reuse buffer exists for, and
                // the pool acquire it guards is the expensive half of the loop.
                if unlikely(col.data.into_slice().len() != c_size) {
                    col.data = MEMORY_POOL.acquire(c_size);
                }

                col.schema_id = crate::core::row::row::schema_id_of(column_data.schema_id);
                col.column_type = column_data.column_type.clone();

                let ptr = col.data.as_mut_ptr();
                let len = col.data.len();
                let buf = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
                first_pass_reads.push((position, buf));
            }
        }

        if !string_col_indices.is_empty() {
            string_headers_buffer.resize(string_col_indices.len() * 12, 0);

            for (chunk, &col_idx) in string_headers_buffer
                .chunks_exact_mut(12)
                .zip(string_col_indices.iter())
            {
                let column_data = &row_fetch.columns_fetching_data[col_idx];
                let position = self.position + column_data.column_offset as u64;
                first_pass_reads.push((position, chunk));
            }
        }

        if !first_pass_reads.is_empty() {
            if !io.try_read_vectored_sync(&mut first_pass_reads) {
                io.read_vectored(&mut first_pass_reads).await?;
            }
        }

        drop(first_pass_reads);

        if !string_col_indices.is_empty() {
            let mut second_pass_reads: SmallVec<[(u64, &mut [u8]); 8]> = SmallVec::new();
            // The columns whose stored bytes are a frame, decoded once read,
            // and those whose value is in the row's tail frame.
            let mut compressed: SmallVec<[usize; 4]> = SmallVec::new();
            let mut tails: SmallVec<[TailValue; 4]> = SmallVec::new();

            for (chunk, &col_idx) in string_headers_buffer
                .chunks_exact(12)
                .zip(string_col_indices.iter())
            {
                let (string_row_position, string_size) = match string_cell(self.position, self.length as u64, chunk)? {
                    StringCell::Bytes { at, len, frame } => {
                        if unlikely(frame) {
                            compressed.push(col_idx);
                        }
                        (at, len)
                    }
                    StringCell::InTail { frame_at, frame_len, pos, len } => {
                        let col = &mut columns[col_idx];
                        col.data = MemoryBlock::default();
                        col.schema_id = crate::core::row::row::schema_id_of(row_fetch.columns_fetching_data[col_idx].schema_id);
                        col.column_type = DbType::STRING;
                        if len != 0 {
                            tails.push(TailValue { col_idx, frame_at, frame_len, pos, len });
                        }
                        continue;
                    }
                };

                let col = &mut columns[col_idx];

                if string_size == 0 {
                    col.data = MemoryBlock::default();
                    col.schema_id = crate::core::row::row::schema_id_of(row_fetch.columns_fetching_data[col_idx].schema_id);
                    col.column_type = DbType::STRING;
                    continue;
                }

                if col.data.into_slice().len() != string_size {
                    col.data = MEMORY_POOL.acquire(string_size);
                }

                col.schema_id = crate::core::row::row::schema_id_of(row_fetch.columns_fetching_data[col_idx].schema_id);
                col.column_type = DbType::STRING;

                let ptr = col.data.as_mut_ptr();
                let len = col.data.len();
                let buf = unsafe { std::slice::from_raw_parts_mut(ptr, len) };
                second_pass_reads.push((string_row_position, buf));
            }

            if !second_pass_reads.is_empty() {
                if !io.try_read_vectored_sync(&mut second_pass_reads) {
                    io.read_vectored(&mut second_pass_reads).await?;
                }
            }
            drop(second_pass_reads);
            for col_idx in compressed {
                let col = &mut columns[col_idx];
                col.data = crate::core::compression::decompress(col.data.into_slice())?;
            }
            if unlikely(!tails.is_empty()) {
                fill_from_tails(io, columns, &tails).await?;
            }
        }

        if unlikely(crate::core::rql::wide_numeric::STORED.load(std::sync::atomic::Ordering::Relaxed)) {
            self.resolve_wide_numerics(io, &mut row_reuse.columns).await.map_err(|e| std::io::Error::other(e.to_string()))?;
        }

        row_reuse.position = self.position;
        row_reuse.length = self.length;

        Ok(())
    }

    /// Whether this row's cells hold `key`: per column of `key` (a write
    /// order and the stored bytes it must equal), the cell `row_fetch` names
    /// for that write order, compared where it lies in the storage's
    /// resident bytes. Nothing is copied and no buffer is taken.
    ///
    /// `None` when that cannot be said this way (bytes not resident, a value
    /// stored compressed or in the row's tail frame, a column `row_fetch`
    /// does not name, anything that would be refused): the caller fetches
    /// the row and compares it.
    pub fn try_holds_key<S: StorageIO>(&self, io: &S, row_fetch: &RowFetch, key: &[(u32, DbType, &[u8])]) -> Option<bool> {
        if unlikely(self.deleted) || unlikely(self.check_column_range().is_err()) {
            return None;
        }
        let mut holds = None;
        let read = io.try_with_resident(&mut |bytes: &[u8]| {
            holds = self.holds_key_in(bytes, row_fetch, key);
            holds.is_some()
        });
        if read { holds } else { None }
    }

    /// [`Self::try_holds_key`] over `bytes`, the storage's resident bytes,
    /// for a caller already reading them.
    #[inline]
    pub(crate) fn holds_key_in(&self, bytes: &[u8], row_fetch: &RowFetch, key: &[(u32, DbType, &[u8])]) -> Option<bool> {
        let position = self.position;
        let row_length = self.length as u64;
        let cell = |at: u64, len: usize| -> Option<&[u8]> {
            if len == 0 {
                return Some(&[]);
            }
            let at = usize::try_from(at).ok()?;
            bytes.get(at..at.checked_add(len)?)
        };
        let mut holds = true;
        for (write_order, _, value) in key {
            let column = row_fetch.columns_fetching_data.iter().find(|c| c.schema_id == u64::from(*write_order))?;
            let at = position + column.column_offset as u64;
            let data = if column.column_type == DbType::STRING {
                let header = cell(at, STRING_HEADER_BYTES)?;
                match string_cell(position, row_length, header) {
                    Ok(StringCell::Bytes { at, len, frame: false }) => cell(at, len)?,
                    _ => return None,
                }
            } else {
                let data = cell(at, column.size as usize)?;
                if column.column_type == DbType::DECIMAL && is_wide_numeric_slot(data) {
                    return None;
                }
                data
            };
            holds &= data == *value;
        }
        Some(holds)
    }

    /// Appends this row's `row_fetch` columns to `out` in the serialized form
    /// (`Row::extend_serialized`), read straight from the storage's resident
    /// bytes: what [`Self::fetch_row_reuse_async`] into a `Row` and then
    /// serializing that row writes, each value copied once and no buffer
    /// taken per column.
    ///
    /// `false`, with `out` as long as it was, when the row cannot be written
    /// this way: its bytes are not all resident, a value is stored compressed
    /// or in the row's tail frame, or anything about it would be refused. The
    /// caller then fetches it the other way, which also decides the error.
    pub fn try_serialize_into<S: StorageIO>(&self, io: &S, row_fetch: &RowFetch, out: &mut Vec<u8>) -> bool {
        self.try_serialize_shaped(io, row_fetch, None, out)
    }

    /// [`Self::try_serialize_into`], the row written as `shape` leaves it
    /// (`row::shaped`): only its leading cells, and a cell typed `NULL` where
    /// the companion column named for it is set. What serializing the whole
    /// fetch and then `row::extend_retyped` writes. A reader of many rows
    /// makes the [`RowWriter`] once instead.
    pub fn try_serialize_shaped<S: StorageIO>(
        &self,
        io: &S,
        row_fetch: &RowFetch,
        shape: Option<&crate::core::row::shaped::RowShape>,
        out: &mut Vec<u8>,
    ) -> bool {
        RowWriter::new(row_fetch, shape).try_write(self, io, out)
    }

    /// Writes a row to storage using the given RowWrite payload
    ///
    /// This function writes row data to the rows_io storage and creates a row pointer in pointers_io.
    ///
    /// # Arguments
    ///
    /// * `pointers_io` - The storage IO for row pointers
    /// * `rows_io` - The storage IO for row data
    /// * `row_write` - The row write payload containing column data to write
    ///
    /// # Returns
    ///
    /// A Result containing the created RowPointer on success
    pub async fn write_row<S: StorageIO>(
        pointers_io: Arc<S>,
        rows_io: Arc<S>,

        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,

        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,

        table_length: &AtomicU64,

        #[cfg(feature = "enable_long_row")] cluster: u32,

        row_write: &RowWrite,
    ) -> Result<RowPointer> {
        let (_pointer_record_pos, p) = RowPointer::write_row_with_pointer_record_pos(
            pointers_io,
            rows_io,
            last_id,
            table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            row_write,
            None,
            None,
            None,
            // No transaction: the row is visible as soon as it is written,
            // which is what this wrapper has always meant.
            FROZEN_TX,
        )
        .await?;
        Ok(p)
    }

    /// Writes a row and returns the pointer-record byte offset where the RowPointer was appended.
    ///
    /// Every value stored as it is: a table's column compression is applied
    /// by [`Self::write_row_with_pointer_record_pos_compressed`].
    pub async fn write_row_with_pointer_record_pos<S: StorageIO>(
        pointers_io: Arc<S>,
        rows_io: Arc<S>,
        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,
        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,
        table_length: &AtomicU64,
        #[cfg(feature = "enable_long_row")] cluster: u32,
        row_write: &RowWrite,
        txn: Option<u64>,
        free_space: Option<&FreeSpace>,
        previous: Option<&RowPointer>,
        written_by: TxId,
    ) -> Result<(u64, RowPointer)> {
        Self::write_encoded_row(
            pointers_io,
            rows_io,
            last_id,
            table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            row_write,
            Self::encode_row(row_write, None)?.into_slice(),
            txn,
            free_space,
            previous,
            written_by,
        )
        .await
    }

    /// [`Self::write_row_with_pointer_record_pos`], each string value of a
    /// column `policy` names stored as a frame when that saves bytes
    /// (`core::compression`). An empty `policy` is the plain write, with no
    /// copy of the row.
    pub async fn write_row_with_pointer_record_pos_compressed<S: StorageIO>(
        pointers_io: Arc<S>,
        rows_io: Arc<S>,
        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,
        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,
        table_length: &AtomicU64,
        #[cfg(feature = "enable_long_row")] cluster: u32,
        row_write: &RowWrite,
        policy: &crate::core::compression::StoragePolicy,
        txn: Option<u64>,
        free_space: Option<&FreeSpace>,
        previous: Option<&RowPointer>,
        written_by: TxId,
    ) -> Result<(u64, RowPointer)> {
        let block = Self::encode_row(row_write, Some(policy))?;
        Self::write_encoded_row(
            pointers_io,
            rows_io,
            last_id,
            table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            row_write,
            block.into_slice(),
            txn,
            free_space,
            previous,
            written_by,
        )
        .await
    }

    /// The write itself, of a row already encoded for storage (`encode_row`):
    /// `row_write` gives the pointer its id, `stored` is what is written.
    async fn write_encoded_row<S: StorageIO>(
        pointers_io: Arc<S>,
        rows_io: Arc<S>,

        #[cfg(feature = "enable_long_row")] last_id: &AtomicU64,

        #[cfg(not(feature = "enable_long_row"))] last_id: &AtomicU64,

        table_length: &AtomicU64,

        #[cfg(feature = "enable_long_row")] cluster: u32,

        row_write: &RowWrite,

        // The row's bytes as stored.
        stored: &[u8],

        // A transaction to join, or `None` to open and commit one here. A
        // statement writing many rows passes the same id for all of them so
        // they land together or not at all.
        txn: Option<u64>,

        // Reclaimed extents to place the row in before extending the file, or
        // `None` to always append.
        free_space: Option<&FreeSpace>,

        // The pointer this row is replacing, when the write is a relocation
        // rather than a fresh insert. Its history is carried over.
        previous: Option<&RowPointer>,

        // The transaction this version belongs to, stamped as its `xmin`.
        // `FROZEN_TX` for a write outside any transaction.
        written_by: TxId,
    ) -> Result<(u64, RowPointer)> {
        if unlikely(row_write.columns_writing_data.iter().any(is_wide_numeric_write)) {
            crate::core::rql::wide_numeric::note_stored(rows_io.get_location()).map_err(super::error::RowError::Io)?;
        }
        // Before an id is allocated or a byte is written: every check inside is
        // an assumption the encoder below would otherwise discover by panicking
        // part-way through.
        Self::validate(row_write)?;

        let mut row_pointer = RowPointer::new(
            last_id,
            #[cfg(feature = "enable_long_row")]
            cluster,
            row_write,
            previous,
            written_by,
        );

        // `new` has already taken the id from `previous`; this carries the rest
        // of the metadata across. Left as a separate step so `inherit_metadata`
        // stays correct on its own terms rather than depending on `new` having
        // done half of it.
        if let Some(previous) = previous {
            row_pointer.inherit_metadata(previous);
        }

        // The row's length is the bytes stored, which compression makes
        // shorter than `new` computed from the values.
        let total_bytes = stored.len();
        #[cfg(feature = "enable_long_row")]
        {
            row_pointer.length = total_bytes as u64;
        }
        #[cfg(not(feature = "enable_long_row"))]
        {
            row_pointer.length = u32::try_from(total_bytes).map_err(|_| {
                super::error::RowError::InvalidLength(format!("row of {total_bytes} bytes overflows the u32 length field"))
            })?;
        }

        // Data Layout Description (built by `build_row_data`):
        //
        // For fixed-size data types (integers, floats, booleans, etc.),
        // the value is placed directly into the main data buffer.
        //
        // For variable-length data types, such as strings, a 64-bit pointer
        // and a 32-bit size field are used. The pointer references the
        // location where the string's binary data is stored, which is
        // typically at the end of the buffer, after the fixed-size fields.
        //
        // Example:
        //              U64 POINTER | U32 SIZE             U64 POINTER | U32 SIZE     BINARY DATA | BINARY DATA
        //    4 bytes | 8 bytes | 4 bytes | 4 bytes | 16 bytes |  8 bytes  |  4 bytes  |   X bytes   |   X bytes
        // ROW: [I32|STRING_POINTER_1|STRING_SIZE|I32|U128|STRING_POINTER_2|STRING_SIZE|STRING_DATA_1|STRING_DATA_2]
        //
        // A string whose bytes are a compressed frame has bit 31 of its size
        // set (`core::compression`).
        // A value in a row whose tail is one frame has bit 30 of its size set
        // instead, and its offset says where the frame starts and where in
        // the frame's bytes the value is (`encode_row`).
        let slice = stored;

        // Write the row data to the rows_io.
        //
        // The row's `position` is whatever offset the append reports, never a
        // separately reserved counter value. Reserving from a counter and then
        // appending are two steps with no lock between them, so two concurrent
        // inserts could reserve in one order and append in the other, leaving
        // each pointer describing the other row's bytes. Nothing inside `slice`
        // depends on the absolute position — string pointers are row-relative —
        // so the buffer can be built first and placed afterwards.
        // Deferred: the row bytes and the pointer record below are made durable
        // together. An INSERT is only meaningful once both are on stable
        // storage, so flushing after each one costs two flushes for one
        // logically atomic write.
        // One transaction spans both files. Replay applies a transaction only if
        // it reached its commit record, so a crash between the row bytes and the
        // pointer leaves neither — the row cannot become visible half-written.
        let owns_txn = txn.is_none();
        let txn = txn.unwrap_or_else(|| rows_io.begin_txn());

        // A reclaimed extent is preferred over the append frontier: without it
        // a table that deletes and reinserts the same working set grows its
        // rows file by the whole working set every cycle. The extent is only on
        // the free list because no live pointer refers to it and every query
        // that could have held one has finished, so writing into it cannot
        // disturb a read in progress.
        //
        // Lent with no owner yet: only the record below, once written, may
        // retire the loan, not an older record at the same start
        // (`vacuum::Loan::floor`, `FreeSpace::owned_by`).
        let reclaimed = free_space.and_then(|f| f.alloc_after(total_bytes as u64, u64::MAX));

        // An append is shielded from sweeps from before it writes until its
        // pointer below is written, when the ticket drops: its bytes are in
        // the file first, owned by nothing a sweep can see (`vacuum::Appends`).
        let mut appending = match (reclaimed, free_space) {
            (None, Some(f)) => Some(f.begin_append()),
            _ => None,
        };
        let io_position = match reclaimed {
            Some(position) => {
                Self::fill_extent(&*rows_io, txn, position, slice).await;
                position
            }
            None => {
                let position = rows_io.append_data_txn(txn, slice).await.0;
                if let Some(ticket) = appending.as_mut() {
                    ticket.landed(position, total_bytes as u64);
                }
                position
            }
        };
        row_pointer.position = io_position;

        // The log would not take the row's bytes: no pointer names them. The
        // statement fails here, and its commit would.
        if let Some(e) = rows_io.refused_in_txn(txn) {
            drop(appending);
            if let (Some(free_space), Some(position)) = (free_space, reclaimed) {
                free_space.release_failed_loan(position);
            }
            if owns_txn {
                rows_io.abort_txn(txn).await;
            }
            return Err(super::error::RowError::Io(e));
        }

        // Keep the table's length as a high-water mark of the rows file. It is
        // only bookkeeping now that positions come from the append.
        table_length.fetch_max(
            io_position.saturating_add(total_bytes as u64),
            std::sync::atomic::Ordering::AcqRel,
        );

        // Tests: a writer held here has its bytes in place and no pointer yet,
        // the window a sweep must not publish (`write_park`).
        #[cfg(test)]
        if let Some(f) = free_space {
            write_park::reached(f).await;
        }

        // Write the pointer last, taking its record offset from the same append
        // so later `save_at` / `delete` calls target this record and no other.
        //
        // A failure here leaves a reclaimed extent lent out with no pointer that
        // will ever own it. The loan shields those bytes from every future scan,
        // so without giving it back the space is lost for the life of the
        // process.
        let saved = row_pointer.save_in_txn(&*pointers_io, txn).await;
        drop(appending);
        if let (Some(free_space), Some(position), Ok((record, _))) = (free_space, reclaimed, &saved) {
            free_space.owned_by(position, record / ROW_POINTER_RECORD_LEN as u64);
        }
        let (pointer_record_pos, token) = match saved {
            Ok(result) => result,
            Err(e) => {
                if let (Some(free_space), Some(position)) = (free_space, reclaimed) {
                    free_space.release_failed_loan(position);
                }
                // A reclaimed extent was an in-place write: the transaction
                // holds a pending payload until it ends, and pins the log.
                if owns_txn {
                    rows_io.abort_txn(txn).await;
                }
                return Err(e);
            }
        };
        // The row's checksum entry, in the same transaction as its bytes and
        // pointer (`core::row_checksums`); nothing for a table without one.
        // The slot is this row's alone until its transaction commits.
        crate::core::row_checksums::record_new(
            &*rows_io,
            txn,
            pointer_record_pos / ROW_POINTER_RECORD_LEN as u64,
            io_position,
            slice,
        )
        .await;

        // Only end the transaction when we opened it. A caller that supplied one
        // is batching several rows and will commit them together.
        if owns_txn {
            if let Err(e) = pointers_io.commit_durable(token).await {
                // Same reasoning as a failed `save_in_txn`: nothing will ever
                // own this extent, so the loan has to go back or those bytes
                // are shielded from every future sweep.
                if let (Some(free_space), Some(position)) = (free_space, reclaimed) {
                    free_space.release_failed_loan(position);
                }
                pointers_io.abort_txn(txn).await;
                return Err(e.into());
            }
        }

        #[cfg(feature = "enable_data_verification")]
        // The bytes are durable via the log by this point, so a read-back
        // comparison is all that is left to check.
        let write_result = rows_io.verify_data(io_position, slice).await;

        #[cfg(feature = "enable_data_verification")]
        if !write_result {
            if let (Some(free_space), Some(position)) = (free_space, reclaimed) {
                free_space.release_failed_loan(position);
            }
            // Rollback the transaction if verification fails
            // TODO
            return Err(super::error::RowError::SavingFailed(
                "Failed to save data, rolling back the transaction.".into(),
            ));
        }

        Ok((pointer_record_pos, row_pointer))
    }
}

/// Decodes a pointer record. One straight out of a mapping is decoded under
/// the file's in-place count, `seq`, and again if a write landed meanwhile:
/// an UPDATE's `xmax` stamp rewrites it in place, and a decode that caught
/// half of it read a version as deleted by some older, committed transaction
/// (`storage_providers::inplace_seq`).
#[inline(always)]
fn decode_record(
    seq: Option<&crate::core::storage_providers::inplace_seq::InPlaceSeq>,
    record: &[u8; TOTAL_LENGTH],
) -> RowPointer {
    match seq {
        None => RowPointer::from_slice(record),
        Some(seq) => seq.read(|| RowPointer::from_slice(record)),
    }
}

/// Holds one writer of a table between its row bytes and its pointer record,
/// for tests of what a sweep may publish meanwhile.
#[cfg(test)]
pub(crate) mod write_park {
    use std::sync::Arc;

    use crate::core::vacuum::FreeSpace;

    #[derive(Default)]
    pub(crate) struct Park {
        /// Notified once the writer is held.
        pub parked: tokio::sync::Notify,
        /// Notify to let it write its pointer.
        pub release: tokio::sync::Notify,
    }

    static PARK: parking_lot::Mutex<Option<(usize, Arc<Park>)>> = parking_lot::Mutex::new(None);

    /// Holds the next writer of the table `free_space` belongs to, once.
    pub(crate) fn arm(free_space: &FreeSpace) -> Arc<Park> {
        let park = Arc::new(Park::default());
        *PARK.lock() = Some((free_space as *const _ as usize, park.clone()));
        park
    }

    pub(crate) async fn reached(free_space: &FreeSpace) {
        let park = {
            let mut armed = PARK.lock();
            match armed.as_ref() {
                Some((at, _)) if *at == free_space as *const _ as usize => armed.take().map(|(_, p)| p),
                _ => None,
            }
        };
        if let Some(park) = park {
            park.parked.notify_one();
            park.release.notified().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{
        row::row::{ColumnFetchingData, ColumnWritePayload},
        storage_providers::mock_file_sync::MockStorageProvider,
    };

    #[derive(Clone)]
    pub(super) struct InMemoryIo {
        pub(super) data: std::sync::Arc<Vec<u8>>,
        /// A length to report instead of `data.len()`.
        ///
        /// Real providers can report a length ahead of the bytes actually
        /// written — a concurrent append reserves its record before filling it —
        /// and the iterator has to cope rather than trusting it.
        pub(super) declared_len: Option<u64>,
        /// Bytes copied out by `read_data_into_buffer`, for the tests that
        /// check what a read costs on a provider that lends nothing.
        pub(super) read_bytes: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl crate::core::storage_providers::traits::StorageIO for InMemoryIo {
        async fn verify_data(&self, _position: u64, _buffer: &[u8]) -> bool {
            true
        }

        async fn write_data(&self, _position: u64, _buffer: &[u8]) {}

        async fn write_data_seek(&self, _seek: std::io::SeekFrom, _buffer: &[u8]) {}

        async fn read_data_into_buffer(
            &self,
            position: &mut u64,
            buffer: &mut [u8],
        ) -> std::result::Result<(), std::io::Error> {
            let start = *position as usize;
            let end = start.saturating_add(buffer.len());
            if end > self.data.len() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "InMemoryIo EOF",
                ));
            }
            buffer.copy_from_slice(&self.data[start..end]);
            self.read_bytes.fetch_add(buffer.len() as u64, std::sync::atomic::Ordering::Relaxed);
            *position += buffer.len() as u64;
            Ok(())
        }

        async fn read_vectored(
            &self,
            reads: &mut [(u64, &mut [u8])],
        ) -> std::result::Result<(), std::io::Error> {
            for (pos, buf) in reads {
                let mut p = *pos;
                self.read_data_into_buffer(&mut p, buf).await?;
            }
            Ok(())
        }

        async fn append_data(&self, _buffer: &[u8], _immediate: bool) {}

        async fn append_data_returning_offset(&self, _buffer: &[u8], _immediate: bool) -> u64 {
            self.data.len() as u64
        }

        async fn get_len(&self) -> u64 {
            self.declared_len.unwrap_or(self.data.len() as u64)
        }

        fn exists(_location: &str, _table_name: &str) -> bool {
            false
        }

        async fn create_temp(&self) -> Self {
            self.clone()
        }

        async fn swap_temp(&self, _temp_io_sync: &mut Self) {}

        fn get_location(&self) -> Option<String> {
            None
        }

        async fn create_new(&self, _name: String) -> Self {
            self.clone()
        }

        fn drop_io(&self) {}

        fn get_hash(&self) -> u32 {
            0
        }

        async fn start_service(&self) {}

        fn get_name(&self) -> String {
            "InMemoryIo".to_string()
        }
    }

    #[tokio::test]
    async fn test_row_pointer_iterator_ignores_partial_trailing_bytes() {
        // One valid pointer record, then some trailing bytes that don't make a full record.
        let pointer = create_test_row_pointer(1, 100, 50, false);
        let block = pointer.into_memory_block();
        let mut bytes = block.into_slice().to_vec();
        bytes.extend_from_slice(&[1, 2, 3, 4, 5]);

        let io = Arc::new(InMemoryIo {
            declared_len: None,
            data: std::sync::Arc::new(bytes),
            read_bytes: Default::default(),
        });
        let mut iterator = RowPointerIterator::new(io).await.unwrap();

        let p1 = iterator.next_row_pointer().await.unwrap().unwrap();
        assert_eq!(p1.id, 1);
        assert_eq!(p1.position, 100);
        assert_eq!(p1.deleted, false);

        let p2 = iterator.next_row_pointer().await.unwrap();
        assert!(p2.is_none());
    }

    #[tokio::test]
    async fn test_row_pointer_iterator_stops_on_unexpected_eof_without_garbage() {
        #[derive(Clone)]
        struct AlwaysEofIo;

        impl crate::core::storage_providers::traits::StorageIO for AlwaysEofIo {
            async fn verify_data(&self, _position: u64, _buffer: &[u8]) -> bool {
                true
            }
            async fn write_data(&self, _position: u64, _buffer: &[u8]) {}
            async fn write_data_seek(&self, _seek: std::io::SeekFrom, _buffer: &[u8]) {}
            async fn read_data_into_buffer(
                &self,
                _position: &mut u64,
                _buffer: &mut [u8],
            ) -> std::result::Result<(), std::io::Error> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "AlwaysEofIo",
                ))
            }
            async fn read_vectored(
                &self,
                _reads: &mut [(u64, &mut [u8])],
            ) -> std::result::Result<(), std::io::Error> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "AlwaysEofIo",
                ))
            }
            async fn append_data(&self, _buffer: &[u8], _immediate: bool) {}
            async fn append_data_returning_offset(&self, _buffer: &[u8], _immediate: bool) -> u64 {
                0
            }
            async fn get_len(&self) -> u64 {
                TOTAL_LENGTH as u64
            }
            fn exists(_location: &str, _table_name: &str) -> bool {
                false
            }
            async fn create_temp(&self) -> Self {
                self.clone()
            }
            async fn swap_temp(&self, _temp_io_sync: &mut Self) {}
            fn get_location(&self) -> Option<String> {
                None
            }
            async fn create_new(&self, _name: String) -> Self {
                self.clone()
            }
            fn drop_io(&self) {}
            fn get_hash(&self) -> u32 {
                0
            }
            async fn start_service(&self) {}
            fn get_name(&self) -> String {
                "AlwaysEofIo".to_string()
            }
        }

        let io = Arc::new(AlwaysEofIo);
        let mut iterator = RowPointerIterator::new(io).await.unwrap();
        let next = iterator.next_row_pointer().await.unwrap();
        assert!(next.is_none());
    }

    fn create_string_column(data: &str, write_order: u32) -> ColumnWritePayload {
        let string_bytes = data.as_bytes();

        let mut string_data = MEMORY_POOL.acquire(string_bytes.len());
        let string_slice = string_data.into_slice_mut();

        string_slice[0..].copy_from_slice(string_bytes);

        ColumnWritePayload {
            data: string_data,
            write_order,
            column_type: DbType::STRING,
            size: 4 + 8,
        }
    }

    fn create_u8_column(data: u8, write_order: u32) -> ColumnWritePayload {
        let mut u8_data = MEMORY_POOL.acquire(1);
        let u8_slice = u8_data.into_slice_mut();
        u8_slice.copy_from_slice(&data.to_le_bytes());

        ColumnWritePayload {
            data: u8_data,
            write_order,
            column_type: DbType::U8,
            size: 1,
        }
    }

    fn create_u64_column(data: u64, write_order: u32) -> ColumnWritePayload {
        let mut u64_data = MEMORY_POOL.acquire(8);
        let u64_slice = u64_data.into_slice_mut();
        u64_slice.copy_from_slice(&data.to_le_bytes());

        ColumnWritePayload {
            data: u64_data,
            write_order,
            column_type: DbType::U64,
            size: 8,
        }
    }

    fn create_f32_column(data: f32, write_order: u32) -> ColumnWritePayload {
        let mut f32_data = MEMORY_POOL.acquire(4);
        let f32_slice = f32_data.into_slice_mut();
        f32_slice.copy_from_slice(&data.to_le_bytes());

        ColumnWritePayload {
            data: f32_data,
            write_order,
            column_type: DbType::F32,
            size: 4,
        }
    }

    fn create_f64_column(data: f64, write_order: u32) -> ColumnWritePayload {
        let mut f64_data = MEMORY_POOL.acquire(8);
        let f64_slice = f64_data.into_slice_mut();
        f64_slice.copy_from_slice(&data.to_le_bytes());

        ColumnWritePayload {
            data: f64_data,
            write_order,
            column_type: DbType::F64,
            size: 8,
        }
    }

    fn create_row_write(id: u64) -> RowWrite {
        RowWrite {
            columns_writing_data: smallvec::smallvec![
                create_u64_column(id, 0),
                create_string_column("John Doe", 1),
                create_u8_column(30, 2),
                create_string_column("john.doe@example.com", 3),
                create_string_column("123 Main St", 4),
                create_string_column("555-1234", 5),
                create_u8_column(1, 6),
                create_f64_column(1000.50, 7),
                create_u8_column(0, 8),
                create_string_column("1990-01-01", 9),
                create_string_column("2023-10-01", 10),
                create_string_column("Sunsung Phone Andomega 10", 11),
                create_f32_column(100.0, 12),
                create_string_column("2023-10-01", 13),
                create_string_column("New York", 14),
                create_string_column("Credit Card", 15),
                create_string_column("Electronics", 16),
                create_string_column("Smartphones", 17),
                create_string_column("Latest model", 18),
                create_string_column("No notes", 19),
            ],
        }
    }

    // Helper function to create a row pointer and return its serialized form
    fn create_test_row_pointer(id: u64, position: u64, length: u32, deleted: bool) -> RowPointer {
        #[cfg(feature = "enable_long_row")]
        {
            RowPointer {
                id: id as u128,
                length: length as u64,
                position,
                deleted,
                xmin: crate::core::mvcc::transaction::FROZEN_TX,
                xmax: crate::core::mvcc::transaction::NO_TX,
                checksum: 0,
                cluster: 0,
                deleted_at: 0,
                created_at: 0,
                updated_at: 0,
                version: 0,
                is_active: true,
                writing_data: WritingData {
                    total_columns_size: 0,
                    total_strings_size: 0,
                },
            }
        }

        #[cfg(not(feature = "enable_long_row"))]
        {
            RowPointer {
                id,
                length,
                position,
                deleted,
                xmin: crate::core::mvcc::transaction::FROZEN_TX,
                xmax: crate::core::mvcc::transaction::NO_TX,
                writing_data: WritingData {
                    total_columns_size: 0,
                    total_strings_size: 0,
                },
            }
        }
    }

    /// A pointer whose position no column offset can be added to is a
    /// misread pointer, refused by both fetch paths before any add.
    ///
    /// Mutation: `check_column_range` always `Ok` panics on the add.
    #[tokio::test]
    async fn a_row_position_past_u64_is_an_error_not_an_overflow() {
        let io = InMemoryIo { data: std::sync::Arc::new(vec![0u8; 64]), declared_len: None, read_bytes: Default::default() };
        let pointer = create_test_row_pointer(1, u64::MAX - 4, 16, false);
        let fetch = RowFetch {
            columns_fetching_data: smallvec::smallvec![ColumnFetchingData {
                column_offset: 8,
                column_type: DbType::I64,
                size: 8,
                schema_id: 0,
            }],
        };
        let mut row = Row::default();
        let reused = pointer.fetch_row_reuse_async(&io, &fetch, &mut row).await;
        assert_eq!(reused.err().map(|e| e.kind()), Some(std::io::ErrorKind::InvalidData));
        assert!(pointer.fetch_row(Arc::new(io), &fetch).await.is_err());
    }

    /// A string header whose offset does not fit past the row's position is
    /// a misread header, refused as one by both fetch paths, not an add that
    /// overflows (a panic in debug builds, killing the filter backfill).
    #[tokio::test]
    async fn a_string_header_offset_past_u64_is_an_error_not_an_overflow() {
        let position = 64u64;
        let mut data = vec![0u8; 128];
        data[64..72].copy_from_slice(&(u64::MAX - 8).to_le_bytes());
        data[72..76].copy_from_slice(&5u32.to_le_bytes());
        let io = InMemoryIo { data: std::sync::Arc::new(data), declared_len: None, read_bytes: Default::default() };
        let pointer = create_test_row_pointer(1, position, 32, false);
        let fetch = RowFetch {
            columns_fetching_data: smallvec::smallvec![ColumnFetchingData {
                column_offset: 0,
                column_type: DbType::STRING,
                size: 12,
                schema_id: 0,
            }],
        };
        let mut row = Row::default();
        let reused = pointer.fetch_row_reuse_async(&io, &fetch, &mut row).await;
        assert_eq!(reused.err().map(|e| e.kind()), Some(std::io::ErrorKind::InvalidData));
        let fetched = pointer.fetch_row(Arc::new(io), &fetch).await;
        assert!(fetched.is_err(), "fetch_row read a header past u64 as a string");
    }

    #[tokio::test]
    async fn test_row_pointer_iterator_empty() {
        let mock_io = Arc::new(MockStorageProvider::new().await);

        let mut iterator = RowPointerIterator::new(mock_io.clone()).await.unwrap();

        // Should return None for an empty storage
        assert!(iterator.next_row_pointer().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_row_pointer_iterator_single_pointer() {
        // Create a single row pointer
        let row_pointer = create_test_row_pointer(1, 100, 50, false);

        let mock_io = Arc::new(MockStorageProvider::new().await);

        row_pointer.save(mock_io.clone(), true).await.unwrap();

        let mut row_pointer_iterator = RowPointerIterator::new(mock_io.clone()).await.unwrap();

        // Should return our row pointer
        let read_pointer = row_pointer_iterator
            .next_row_pointer()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(read_pointer.id, 1);
        assert_eq!(read_pointer.position, 100);
        assert_eq!(read_pointer.length, 50);
        assert_eq!(read_pointer.deleted, false);

        assert!(
            row_pointer_iterator
                .next_row_pointer()
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_row_pointer_delete_persists_flag() {
        let row_pointer = create_test_row_pointer(1, 100, 50, false);
        let mock_io = Arc::new(MockStorageProvider::new().await);
        row_pointer.save(mock_io.clone(), true).await.unwrap();

        let mut it = RowPointerIterator::new(mock_io.clone()).await.unwrap();
        let (pos, mut p) = it.next_row_pointer_with_offset().await.unwrap().unwrap();
        assert_eq!(p.deleted, false);

        p.delete(mock_io.clone(), pos, None, FROZEN_TX)
            .await
            .unwrap();

        let mut read_pos = pos;
        let mut slice: [u8; TOTAL_LENGTH] = [0; TOTAL_LENGTH];
        mock_io
            .read_data_into_buffer(&mut read_pos, &mut slice)
            .await
            .unwrap();

        let reread = RowPointer::from_slice(&slice);
        assert!(reread.deleted);
    }

    #[tokio::test]
    async fn test_row_pointer_update_overwrite_in_place_when_smaller() {
        let mock_io_pointers = Arc::new(MockStorageProvider::new().await);
        let mock_io_rows = Arc::new(MockStorageProvider::new().await);

        #[cfg(feature = "enable_long_row")]
        let cluster = 0;

        let last_id = AtomicU64::new(0);
        let table_length = AtomicU64::new(0);

        // Initial write with a longer string.
        let initial = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &create_row_write(0),
        )
        .await
        .unwrap();

        // Find pointer record offset.
        let mut it = RowPointerIterator::new(mock_io_pointers.clone())
            .await
            .unwrap();
        let (pos, mut p) = it.next_row_pointer_with_offset().await.unwrap().unwrap();
        assert_eq!(p.id, initial.id);

        // Update with a smaller payload (shorter strings).
        let smaller = {
            let mut rw = create_row_write(0);
            // Replace the first string column with a tiny string.
            for col in rw.columns_writing_data.iter_mut() {
                if col.column_type == DbType::STRING {
                    let bytes = b"x";
                    let mut mb = MEMORY_POOL.acquire(bytes.len());
                    mb.into_slice_mut().copy_from_slice(bytes);
                    col.data = mb;
                    break;
                }
            }
            rw
        };

        let updated = p
            .update(
                mock_io_pointers.clone(),
                mock_io_rows.clone(),
                pos,
                &last_id,
                &table_length,
                #[cfg(feature = "enable_long_row")]
                cluster,
                &smaller,
            )
            .await
            .unwrap();

        assert!(!updated.deleted);
        assert!(updated.length as u64 <= initial.length as u64);
    }

    #[tokio::test]
    async fn test_row_pointer_update_appends_when_bigger() {
        let mock_io_pointers = Arc::new(MockStorageProvider::new().await);
        let mock_io_rows = Arc::new(MockStorageProvider::new().await);

        #[cfg(feature = "enable_long_row")]
        let cluster = 0;

        let last_id = AtomicU64::new(0);
        let table_length = AtomicU64::new(0);

        // Initial write with a small row.
        let mut small = create_row_write(0);
        for col in small.columns_writing_data.iter_mut() {
            if col.column_type == DbType::STRING {
                let bytes = b"x";
                let mut mb = MEMORY_POOL.acquire(bytes.len());
                mb.into_slice_mut().copy_from_slice(bytes);
                col.data = mb;
            }
        }

        let _initial = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &small,
        )
        .await
        .unwrap();

        // Locate pointer record.
        let mut it = RowPointerIterator::new(mock_io_pointers.clone())
            .await
            .unwrap();
        let (pos, mut p) = it.next_row_pointer_with_offset().await.unwrap().unwrap();

        // Bigger update: expand a string.
        let mut big = create_row_write(0);
        for col in big.columns_writing_data.iter_mut() {
            if col.column_type == DbType::STRING {
                let bytes = vec![b'a'; 1024];
                let mut mb = MEMORY_POOL.acquire(bytes.len());
                mb.into_slice_mut().copy_from_slice(&bytes);
                col.data = mb;
                break;
            }
        }

        let new_pointer = p
            .update(
                mock_io_pointers.clone(),
                mock_io_rows.clone(),
                pos,
                &last_id,
                &table_length,
                #[cfg(feature = "enable_long_row")]
                cluster,
                &big,
            )
            .await
            .unwrap();

        assert!(p.deleted);
        assert!(!new_pointer.deleted);

        // Iterating should see at least one non-deleted pointer (the appended one).
        let mut it2 = RowPointerIterator::new(mock_io_pointers.clone())
            .await
            .unwrap();
        let mut count = 0usize;
        while let Some(_p) = it2.next_row_pointer().await.unwrap() {
            count += 1;
        }
        assert!(count >= 1);
    }

    #[tokio::test]
    async fn test_row_pointer_iterator_2_pointers() {
        // Create a single row pointer
        let row_pointer = create_test_row_pointer(1, 100, 50, false);

        let mock_io = Arc::new(MockStorageProvider::new().await);

        row_pointer.save(mock_io.clone(), true).await.unwrap();
        row_pointer.save(mock_io.clone(), true).await.unwrap();

        let mut row_pointer_iterator = RowPointerIterator::new(mock_io.clone()).await.unwrap();

        // Should return our row pointer
        let read_pointer = row_pointer_iterator
            .next_row_pointer()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(read_pointer.id, 1);
        assert_eq!(read_pointer.position, 100);
        assert_eq!(read_pointer.length, 50);
        assert_eq!(read_pointer.deleted, false);

        // Next call should return None
        assert!(
            row_pointer_iterator
                .next_row_pointer()
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            row_pointer_iterator
                .next_row_pointer()
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_row_pointer_iterator_3_pointers() {
        // Create a single row pointer
        let row_pointer = create_test_row_pointer(1, 100, 50, false);
        let row_pointer2 = create_test_row_pointer(2, 150, 100, false);

        let mock_io = Arc::new(MockStorageProvider::new().await);

        row_pointer.save(mock_io.clone(), true).await.unwrap();
        row_pointer2.save(mock_io.clone(), true).await.unwrap();
        row_pointer.save(mock_io.clone(), true).await.unwrap();

        let mut row_pointer_iterator = RowPointerIterator::new(mock_io.clone()).await.unwrap();

        // Should return our row pointer
        let read_pointer = row_pointer_iterator
            .next_row_pointer()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(read_pointer.id, 1);
        assert_eq!(read_pointer.position, 100);
        assert_eq!(read_pointer.length, 50);
        assert_eq!(read_pointer.deleted, false);

        let read_pointer = row_pointer_iterator
            .next_row_pointer()
            .await
            .unwrap()
            .unwrap();

        assert_eq!(read_pointer.id, 2);
        assert_eq!(read_pointer.position, 150);
        assert_eq!(read_pointer.length, 100);
        assert_eq!(read_pointer.deleted, false);

        // Next call should return None
        assert!(
            row_pointer_iterator
                .next_row_pointer()
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            row_pointer_iterator
                .next_row_pointer()
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_save_row_pointers() {
        let mock_io_pointers = Arc::new(MockStorageProvider::new().await);
        let mock_io_rows = Arc::new(MockStorageProvider::new().await);

        #[cfg(feature = "enable_long_row")]
        let cluster = 0;

        let last_id = AtomicU64::new(0);
        let table_length = AtomicU64::new(0);

        let string_bytes = b"Hello, world!";

        let mut string_data = MEMORY_POOL.acquire(string_bytes.len());
        let string_slice = string_data.into_slice_mut();

        string_slice[0..].copy_from_slice(string_bytes);

        let i32_bytes = 42_i32.to_le_bytes();
        let mut i32_data = MEMORY_POOL.acquire(i32_bytes.len());
        let i32_slice = i32_data.into_slice_mut();
        i32_slice.copy_from_slice(&i32_bytes);

        let row_write = RowWrite {
            columns_writing_data: smallvec::smallvec![
                ColumnWritePayload {
                    data: string_data,
                    write_order: 0,
                    column_type: DbType::STRING,
                    size: 4 + 8 // String Size + String Pointer
                },
                ColumnWritePayload {
                    data: i32_data,
                    write_order: 1,
                    column_type: DbType::I32,
                    size: i32_bytes.len() as u32
                },
            ],
        };

        let result = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &row_write,
        )
        .await;

        assert!(result.is_ok())
    }

    #[tokio::test]
    async fn test_save_and_read_row_pointers() {
        let mock_io_pointers = Arc::new(MockStorageProvider::new().await);
        let mock_io_rows = Arc::new(MockStorageProvider::new().await);

        #[cfg(feature = "enable_long_row")]
        let cluster = 0;

        let last_id = AtomicU64::new(0);
        let table_length = AtomicU64::new(0);

        let string_bytes = b"Hello, world!";

        let mut string_data = MEMORY_POOL.acquire(string_bytes.len());
        let string_slice = string_data.into_slice_mut();
        string_slice[0..].copy_from_slice(string_bytes);

        let i32_bytes = 42_i32.to_le_bytes();
        let mut i32_data = MEMORY_POOL.acquire(i32_bytes.len());
        let i32_slice = i32_data.into_slice_mut();
        i32_slice.copy_from_slice(&i32_bytes);

        let row_write = RowWrite {
            columns_writing_data: smallvec::smallvec![
                ColumnWritePayload {
                    data: string_data,
                    write_order: 0,
                    column_type: DbType::STRING,
                    size: 4 + 8 // String Size + String Pointer
                },
                ColumnWritePayload {
                    data: i32_data,
                    write_order: 1,
                    column_type: DbType::I32,
                    size: i32_bytes.len() as u32
                },
            ],
        };

        let _result = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &row_write,
        )
        .await;

        let result = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &row_write,
        )
        .await;

        assert!(result.is_ok());

        let mut iterator = RowPointerIterator::new(mock_io_pointers.clone())
            .await
            .unwrap();

        let next_pointer = iterator.next_row_pointer().await.unwrap().unwrap();

        let row_fetch = RowFetch {
            columns_fetching_data: smallvec::smallvec![
                ColumnFetchingData {
                    column_offset: 0,
                    column_type: DbType::STRING,
                    size: string_bytes.len() as u32 + 4,
                    schema_id: 0,
                },
                ColumnFetchingData {
                    column_offset: 8 + 4,
                    column_type: DbType::I32,
                    size: i32_bytes.len() as u32,
                    schema_id: 1,
                },
            ],
        };

        let row = next_pointer
            .fetch_row(mock_io_rows.clone(), &row_fetch)
            .await
            .unwrap();

        row.columns
            .iter()
            .for_each(|column| match column.column_type {
                DbType::STRING => {
                    let string_slice = column.data.into_slice();
                    assert_eq!(&string_slice[0..], string_bytes);
                }
                DbType::I32 => {
                    let i32_slice = column.data.into_slice();
                    assert_eq!(i32_slice, i32_bytes);
                }
                _ => {}
            });
    }

    #[tokio::test]
    async fn test_save_and_read_row_pointers_async() {
        let mock_io_pointers = Arc::new(MockStorageProvider::new().await);
        let mock_io_rows = Arc::new(MockStorageProvider::new().await);

        #[cfg(feature = "enable_long_row")]
        let cluster = 0;

        let last_id = AtomicU64::new(0);
        let table_length = AtomicU64::new(0);

        let _result = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &create_row_write(0),
        )
        .await;

        let result = RowPointer::write_row(
            mock_io_pointers.clone(),
            mock_io_rows.clone(),
            &last_id,
            &table_length,
            #[cfg(feature = "enable_long_row")]
            cluster,
            &create_row_write(1),
        )
        .await;
        assert!(result.is_ok());

        let mut iterator = RowPointerIterator::new(mock_io_pointers.clone())
            .await
            .unwrap();

        let next_pointer = iterator.next_row_pointer().await.unwrap().unwrap();

        let row_fetch = RowFetch {
            columns_fetching_data: smallvec::smallvec![
                ColumnFetchingData {
                    column_offset: 0,
                    column_type: DbType::U64,
                    size: 8,
                    schema_id: 0
                },
                ColumnFetchingData {
                    column_offset: 8,
                    column_type: DbType::STRING,
                    size: 4 + 8,
                    schema_id: 1
                },
                ColumnFetchingData {
                    column_offset: 8 + 4 + 8,
                    column_type: DbType::U8,
                    size: 1,
                    schema_id: 2
                }
            ],
        };

        let row = next_pointer
            .fetch_row(mock_io_rows.clone(), &row_fetch)
            .await
            .unwrap();

        row.columns
            .iter()
            .for_each(|column| match column.column_type {
                DbType::U8 => {
                    let u8_slice = column.data.into_slice();
                    assert_eq!(u8_slice, &[30]);
                }
                DbType::STRING => {
                    let string_slice = column.data.into_slice();
                    assert_eq!(&string_slice[0..], b"John Doe");
                }
                DbType::U64 => {
                    let u64_bytes = 0_u64.to_le_bytes();
                    let u64_slice = column.data.into_slice();
                    assert_eq!(u64_slice, u64_bytes);
                }
                _ => {}
            });
    }
}

#[cfg(test)]
mod layout_invariants {
    use super::*;

    /// The stamps must survive a round trip through the record.
    ///
    /// Pinned because the encoder writes them at the end and the decoder reads
    /// them at `TOTAL_LENGTH - 16`; if those two ever disagree, the failure is a
    /// row that reads as belonging to some other transaction — silent, and
    /// indistinguishable from data loss.
    #[test]
    fn the_version_stamps_round_trip_through_a_record() {
        // Built from a zeroed record rather than a test helper, so this test
        // depends on nothing but the encoder and the decoder it is checking.
        let mut pointer = RowPointer::from_slice(&[0u8; TOTAL_LENGTH]);
        pointer.id = 7;
        pointer.position = 1234;
        pointer.length = 56;
        pointer.deleted = false;
        pointer.xmin = 0x0102_0304_0506_0708;
        pointer.xmax = 0x1112_1314_1516_1718;

        let block = pointer.into_memory_block();
        let slice = block.into_slice();
        assert_eq!(slice.len(), TOTAL_LENGTH);

        let decoded = RowPointer::from_slice(slice.try_into().expect("record length"));
        assert_eq!(decoded.xmin, pointer.xmin);
        assert_eq!(decoded.xmax, pointer.xmax);
        // The stamps must not have landed on top of anything else.
        assert_eq!(decoded.id, pointer.id);
        assert_eq!(decoded.position, pointer.position);
        assert_eq!(decoded.length, pointer.length);
        assert_eq!(decoded.deleted, pointer.deleted);
    }

    /// The record grew by exactly two `u64`s, and the pre-MVCC length names the
    /// old size for the upgrade note.
    #[test]
    fn the_record_grew_by_exactly_the_two_stamps() {
        assert_eq!(TOTAL_LENGTH, PRE_MVCC_RECORD_LEN + 16);
        assert_eq!(ROW_POINTER_RECORD_LEN, TOTAL_LENGTH);
    }
}

#[cfg(test)]
mod over_reported_length {
    use super::tests::InMemoryIo;
    use super::*;
    use rclite::Arc;

    /// `n` valid records, with the provider claiming there are `n + extra`.
    async fn iterator_over(n: usize, extra: usize) -> Vec<RowPointer> {
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024);

        let mut bytes = Vec::with_capacity(n * TOTAL_LENGTH);
        for id in 0..n {
            let mut p = RowPointer::from_slice(&[0u8; TOTAL_LENGTH]);
            // `.into()` rather than a cast: `id` is `u128` under
            // `enable_long_row` and `u64` otherwise, and `From` holds both ways.
            p.id = (id as u64 + 1).into();
            p.position = (id * 16) as u64;
            p.length = 16;
            p.xmin = FROZEN_TX;
            bytes.extend_from_slice(p.into_memory_block().into_slice());
        }

        let io = Arc::new(InMemoryIo {
            declared_len: Some(((n + extra) * TOTAL_LENGTH) as u64),
            data: std::sync::Arc::new(bytes),
            read_bytes: Default::default(),
        });

        let mut it = RowPointerIterator::new(io).await.expect("iterator");
        let mut out = Vec::new();
        loop {
            let batch = it.next_row_pointers().await.expect("batch");
            if batch.is_empty() {
                break;
            }
            out.extend(batch);
        }
        out
    }

    /// A provider reporting one record more than it holds must not cost the
    /// records it *does* hold.
    ///
    /// This is what `ext_cov_concurrent_inserts_keep_row_offsets` was failing
    /// on: a concurrent append reserves a whole record before writing it, so the
    /// over-reported length stays a clean multiple of the record size and the
    /// `len % TOTAL_LENGTH` guard does not catch it. The short read then
    /// discarded the entire chunk — and a small table is one chunk, so all 320
    /// rows read back as zero against a file that held every one of them.
    #[tokio::test]
    async fn an_over_reported_length_does_not_discard_the_records_that_exist() {
        let rows = iterator_over(320, 1).await;
        assert_eq!(rows.len(), 320, "the readable records were thrown away");
        assert_eq!(rows.first().map(|p| p.id), Some(1));
        assert_eq!(rows.last().map(|p| p.id), Some(320));
    }

    /// The binary search has to land on the exact boundary, not near it.
    #[tokio::test]
    async fn the_readable_prefix_is_exact() {
        for extra in [1usize, 2, 7, 64] {
            let rows = iterator_over(100, extra).await;
            assert_eq!(rows.len(), 100, "over-reported by {} records", extra);
        }
    }

    /// An honest length still reads everything, and reads nothing extra.
    #[tokio::test]
    async fn an_honest_length_is_unaffected() {
        assert_eq!(iterator_over(50, 0).await.len(), 50);
        assert_eq!(iterator_over(0, 0).await.len(), 0);
    }

    /// A file that claims records but holds none must yield none rather than
    /// looping or panicking.
    #[tokio::test]
    async fn a_wholly_absent_file_yields_nothing() {
        assert_eq!(iterator_over(0, 4).await.len(), 0);
    }
}

#[cfg(test)]
mod failed_prefix_reads {
    //! A chunk whose declared length runs past the bytes there is recovered by
    //! probing for the readable prefix and re-reading it. A *failed* read on
    //! that path — as opposed to a short one — must fail the iteration. It used
    //! to count as "not readable" (a probe) or as the end of the table (the
    //! re-read), and either way the scan came back short and successful.
    use super::*;
    use rclite::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// `data` holds whole records and the length reported is one more record.
    /// Reads past `data` are short (`UnexpectedEof`). Once the first short read
    /// has happened, the `fail_at`-th read after it fails outright.
    #[derive(Clone)]
    struct FlakyIo {
        data: std::sync::Arc<Vec<u8>>,
        reads_since_eof: std::sync::Arc<AtomicU32>,
        fail_at: u32,
    }

    impl crate::core::storage_providers::traits::StorageIO for FlakyIo {
        async fn verify_data(&self, _position: u64, _buffer: &[u8]) -> bool {
            true
        }
        async fn write_data(&self, _position: u64, _buffer: &[u8]) {}
        async fn write_data_seek(&self, _seek: std::io::SeekFrom, _buffer: &[u8]) {}
        async fn read_data_into_buffer(
            &self,
            position: &mut u64,
            buffer: &mut [u8],
        ) -> std::result::Result<(), std::io::Error> {
            let seen = self.reads_since_eof.load(Ordering::SeqCst);
            if seen > 0 {
                self.reads_since_eof.store(seen + 1, Ordering::SeqCst);
                if seen == self.fail_at {
                    return Err(std::io::Error::other("injected read failure"));
                }
            }
            let start = *position as usize;
            let end = start.saturating_add(buffer.len());
            if end > self.data.len() {
                if seen == 0 {
                    self.reads_since_eof.store(1, Ordering::SeqCst);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "short read",
                ));
            }
            buffer.copy_from_slice(&self.data[start..end]);
            *position += buffer.len() as u64;
            Ok(())
        }
        async fn read_vectored(
            &self,
            reads: &mut [(u64, &mut [u8])],
        ) -> std::result::Result<(), std::io::Error> {
            for (pos, buf) in reads {
                let mut p = *pos;
                self.read_data_into_buffer(&mut p, buf).await?;
            }
            Ok(())
        }
        async fn append_data(&self, _buffer: &[u8], _immediate: bool) {}
        async fn append_data_returning_offset(&self, _buffer: &[u8], _immediate: bool) -> u64 {
            self.data.len() as u64
        }
        async fn get_len(&self) -> u64 {
            (self.data.len() + TOTAL_LENGTH) as u64
        }
        fn exists(_location: &str, _table_name: &str) -> bool {
            false
        }
        async fn create_temp(&self) -> Self {
            self.clone()
        }
        async fn swap_temp(&self, _temp_io_sync: &mut Self) {}
        fn get_location(&self) -> Option<String> {
            None
        }
        async fn create_new(&self, _name: String) -> Self {
            self.clone()
        }
        fn drop_io(&self) {}
        fn get_hash(&self) -> u32 {
            0
        }
        async fn start_service(&self) {}
        fn get_name(&self) -> String {
            "FlakyIo".to_string()
        }
    }

    async fn scan(n: usize, fail_at: u32) -> Result<Vec<RowPointer>> {
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024);
        let mut bytes = Vec::with_capacity(n * TOTAL_LENGTH);
        for id in 0..n {
            let mut p = RowPointer::from_slice(&[0u8; TOTAL_LENGTH]);
            p.id = (id as u64 + 1).into();
            p.position = (id * 16) as u64;
            p.length = 16;
            p.xmin = FROZEN_TX;
            bytes.extend_from_slice(p.into_memory_block().into_slice());
        }
        let io = Arc::new(FlakyIo {
            data: std::sync::Arc::new(bytes),
            reads_since_eof: std::sync::Arc::new(AtomicU32::new(0)),
            fail_at,
        });
        let mut it = RowPointerIterator::new(io).await?;
        let mut out = Vec::new();
        loop {
            let batch = it.next_row_pointers().await?;
            if batch.is_empty() {
                return Ok(out);
            }
            out.extend(batch);
        }
    }

    /// Every position a failure can land on — each probe of the search and the
    /// re-read after it — gives either the whole table or an error.
    #[tokio::test]
    async fn a_failed_read_while_recovering_a_short_chunk_is_an_error() {
        let n = 320;
        let mut errors = 0;
        for fail_at in 1..=24 {
            match scan(n, fail_at).await {
                Ok(rows) => assert_eq!(
                    rows.len(),
                    n,
                    "fail_at {fail_at}: a failed read returned {} of {n} records as success",
                    rows.len()
                ),
                Err(e) => {
                    assert!(e.to_string().contains("injected"), "fail_at {fail_at}: {e}");
                    errors += 1;
                }
            }
        }
        // Some positions must actually have hit the recovery path.
        assert!(errors >= 5, "only {errors} injected failures were reached");
    }
}

#[cfg(test)]
mod sparse_candidate_walk {
    //! The iterator walks a slot list from an index with a cursor that lives
    //! for one drain of one chunk. A cursor that lands one candidate late is a
    //! row silently dropped from a result, so this drives the iterator through
    //! everything that repositions it — `reset`, `seek_to_byte_position`, a
    //! batch limit changed mid-scan, the single-record path interleaved with
    //! batches, chunk reloads, rows appended and picked up by
    //! `refresh_total_length` — and checks every record it hands out against a
    //! model of what the candidates admit.
    use super::*;
    use rclite::Arc;
    use std::sync::atomic::Ordering;

    /// Every record of the table is present in `data`; `len` is how many
    /// bytes the provider currently reports, so rows can be "appended" by
    /// raising it. With `borrow` the chunks come from the provider's own
    /// bytes, the path a memory map takes.
    #[derive(Clone)]
    struct GrowingIo {
        data: std::sync::Arc<Vec<u8>>,
        len: std::sync::Arc<AtomicU64>,
        borrow: bool,
    }

    impl crate::core::storage_providers::traits::StorageIO for GrowingIo {
        async fn verify_data(&self, _position: u64, _buffer: &[u8]) -> bool {
            true
        }
        async fn write_data(&self, _position: u64, _buffer: &[u8]) {}
        async fn write_data_seek(&self, _seek: std::io::SeekFrom, _buffer: &[u8]) {}
        async fn read_data_into_buffer(
            &self,
            position: &mut u64,
            buffer: &mut [u8],
        ) -> std::result::Result<(), std::io::Error> {
            let start = *position as usize;
            let end = start.saturating_add(buffer.len());
            if end > self.len.load(Ordering::SeqCst) as usize {
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "EOF"));
            }
            buffer.copy_from_slice(&self.data[start..end]);
            *position += buffer.len() as u64;
            Ok(())
        }
        async fn read_vectored(
            &self,
            reads: &mut [(u64, &mut [u8])],
        ) -> std::result::Result<(), std::io::Error> {
            for (pos, buf) in reads {
                let mut p = *pos;
                self.read_data_into_buffer(&mut p, buf).await?;
            }
            Ok(())
        }
        fn try_borrow_range(&self, position: u64, len: usize) -> Option<BorrowedBytes> {
            let end = (position as usize).checked_add(len)?;
            if !self.borrow || end > self.len.load(Ordering::SeqCst) as usize {
                return None;
            }
            let owner: std::sync::Arc<dyn std::any::Any + Send + Sync> = self.data.clone();
            // SAFETY: `owner` keeps the vector alive and it is never mutated.
            Some(unsafe { BorrowedBytes::new(owner, self.data.as_ptr().add(position as usize), len) })
        }
        async fn append_data(&self, _buffer: &[u8], _immediate: bool) {}
        async fn append_data_returning_offset(&self, _buffer: &[u8], _immediate: bool) -> u64 {
            self.len.load(Ordering::SeqCst)
        }
        async fn get_len(&self) -> u64 {
            self.len.load(Ordering::SeqCst)
        }
        fn exists(_location: &str, _table_name: &str) -> bool {
            false
        }
        async fn create_temp(&self) -> Self {
            self.clone()
        }
        async fn swap_temp(&self, _temp_io_sync: &mut Self) {}
        fn get_location(&self) -> Option<String> {
            None
        }
        async fn create_new(&self, _name: String) -> Self {
            self.clone()
        }
        fn drop_io(&self) {}
        fn get_hash(&self) -> u32 {
            0
        }
        async fn start_service(&self) {}
        fn get_name(&self) -> String {
            "GrowingIo".to_string()
        }
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            if n == 0 { 0 } else { self.next() % n }
        }
    }

    /// Records per chunk, so candidates can be placed on chunk edges.
    const CHUNK_RECORDS: u64 = (CHUNK_SIZE / TOTAL_LENGTH) as u64;

    /// What the candidates admit at a slot.
    enum Model {
        Sparse { listed: std::collections::HashSet<u64>, n_slots: u64 },
        Leading { upto: u64, n_slots: u64 },
        Unfiltered,
    }

    impl Model {
        fn admits(&self, slot: u64) -> bool {
            match self {
                Model::Sparse { listed, n_slots } => slot >= *n_slots || listed.contains(&slot),
                Model::Leading { upto, n_slots } => slot >= *n_slots || slot < *upto,
                Model::Unfiltered => true,
            }
        }
    }

    fn slot_of(p: &RowPointer) -> u64 {
        // `id` is `u128` under `enable_long_row`; ids here are small.
        p.id as u64 - 1
    }

    /// One random table, candidate set and script of iterator calls.
    async fn run_case(seed: u64) {
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);

        // Mostly within one or two chunks, sometimes across several.
        let max_records = match r.below(4) {
            0 => 1 + r.below(40),
            1 => 1 + r.below(CHUNK_RECORDS * 2),
            _ => CHUNK_RECORDS + r.below(CHUNK_RECORDS * 3),
        };
        let deleted_one_in = [0u64, 2, 7, 50][r.below(4) as usize];
        let mut deleted = vec![false; max_records as usize];
        let mut bytes = Vec::with_capacity(max_records as usize * TOTAL_LENGTH);
        for slot in 0..max_records {
            let mut p = RowPointer::from_slice(&[0u8; TOTAL_LENGTH]);
            p.id = (slot + 1).into();
            p.position = slot * 16;
            p.length = 16;
            p.xmin = FROZEN_TX;
            p.deleted = deleted_one_in != 0 && r.below(deleted_one_in) == 0;
            deleted[slot as usize] = p.deleted;
            bytes.extend_from_slice(p.into_memory_block().into_slice());
        }

        // The table as it was when the iterator was made; the rest arrives
        // later. `n_slots` is when the index was asked, which may be a little
        // before or after that.
        let mut visible = if r.below(3) == 0 { r.below(max_records + 1) } else { max_records };
        let n_slots = (visible + r.below(4)).saturating_sub(r.below(4) * r.below(visible / 4 + 1));

        let model = match r.below(6) {
            0 => Model::Unfiltered,
            1 => Model::Leading { upto: r.below(n_slots + 1), n_slots },
            _ => {
                // Densities from a handful of slots to all of them, plus the
                // slots where a chunk or the list begins and ends.
                let one_in = [1u64, 2, 3, 40, 500, 5000][r.below(6) as usize];
                let mut listed = std::collections::HashSet::new();
                for slot in 0..n_slots {
                    if r.below(one_in) == 0 {
                        listed.insert(slot);
                    }
                }
                let edges = [
                    0,
                    1,
                    CHUNK_RECORDS - 1,
                    CHUNK_RECORDS,
                    CHUNK_RECORDS + 1,
                    2 * CHUNK_RECORDS - 1,
                    2 * CHUNK_RECORDS,
                    n_slots.saturating_sub(1),
                ];
                for edge in edges {
                    if edge < n_slots && r.below(2) == 0 {
                        listed.insert(edge);
                    }
                }
                Model::Sparse { listed, n_slots }
            }
        };
        let bitmap = match &model {
            Model::Sparse { listed, n_slots } => {
                let mut slots: Vec<u64> = listed.iter().copied().collect();
                slots.sort_unstable();
                Some(Arc::new(CandidateBitmap::sparse(slots, *n_slots)))
            }
            Model::Leading { upto, n_slots } => {
                Some(Arc::new(CandidateBitmap::leading(*n_slots, *upto)))
            }
            Model::Unfiltered => None,
        };

        let io = Arc::new(GrowingIo {
            data: std::sync::Arc::new(bytes),
            len: std::sync::Arc::new(AtomicU64::new(visible * TOTAL_LENGTH as u64)),
            borrow: r.below(2) == 0,
        });
        let mut it = if r.below(2) == 0 {
            RowPointerIterator::new_deferred(Arc::clone(&io)).await.unwrap()
        } else {
            RowPointerIterator::new(Arc::clone(&io)).await.unwrap()
        };
        it.set_candidates(bitmap);
        it.reset();
        if r.below(2) == 0 {
            it.set_batch_limit(1 + r.below(64) as usize);
        }

        // Where the current pass started, and what it has handed out.
        let mut start = 0u64;
        let mut got: Vec<u64> = Vec::new();
        let mut out = Vec::new();
        let ctx = |start: u64, visible: u64| {
            format!("seed {seed}: pass from slot {start}, {visible} of {max_records} records")
        };
        // Repositionings are capped so a pass always gets to finish.
        let mut moves = 0;
        loop {
            let op = r.below(40);
            if op <= 1 {
                moves += 1;
            }
            match op {
                // Start over, as the processor does before driving a scan.
                0 if moves <= 4 => {
                    it.reset();
                    start = 0;
                    got.clear();
                }
                // Jump to a slot, as a ranged scan does.
                1 if moves <= 4 => {
                    start = r.below(visible + 1);
                    it.seek_to_byte_position(start * TOTAL_LENGTH as u64).await.unwrap();
                    got.clear();
                }
                // Rows appended since the iterator was made.
                2 => {
                    visible = (visible + 1 + r.below(CHUNK_RECORDS / 2)).min(max_records);
                    io.len.store(visible * TOTAL_LENGTH as u64, Ordering::SeqCst);
                    it.refresh_total_length().await;
                }
                3 => it.set_batch_limit(1 + r.below(300) as usize),
                0 | 1 => {}
                // The single-record path, between batches.
                4..=11 => match it.next_row_pointer_with_offset().await.unwrap() {
                    Some((offset, p)) => {
                        let slot = slot_of(&p);
                        assert_eq!(offset, slot * TOTAL_LENGTH as u64, "{}", ctx(start, visible));
                        got.push(slot);
                    }
                    // Rows may still be appended after the end was seen.
                    None if r.below(3) != 0 => break,
                    None => {}
                },
                _ => {
                    it.next_row_pointers_into(&mut out).await.unwrap();
                    if out.is_empty() && r.below(3) != 0 {
                        break;
                    }
                    got.extend(out.iter().map(slot_of));
                }
            }
        }
        // Drained: nothing more on either path.
        assert!(
            it.next_row_pointer_with_offset().await.unwrap().is_none(),
            "{}",
            ctx(start, visible)
        );
        it.next_row_pointers_into(&mut out).await.unwrap();
        assert!(out.is_empty(), "{}", ctx(start, visible));

        let want: Vec<u64> = (start..visible)
            .filter(|s| model.admits(*s) && !deleted[*s as usize])
            .collect();
        if got != want {
            let dropped: Vec<u64> =
                want.iter().filter(|s| !got.contains(s)).copied().take(10).collect();
            let extra: Vec<u64> =
                got.iter().filter(|s| !want.contains(s)).copied().take(10).collect();
            panic!(
                "{}: handed out {} records, expected {}; first dropped {dropped:?}, first unexpected {extra:?}",
                ctx(start, visible),
                got.len(),
                want.len()
            );
        }
    }

    /// The iterator hands out exactly the records the candidates admit, in
    /// slot order: every listed slot that is not deleted, and every slot at
    /// or past `n_slots`, whatever repositioned it along the way.
    #[tokio::test]
    async fn the_walk_yields_exactly_the_candidates() {
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024);
        for seed in 1..=600u64 {
            run_case(seed).await;
        }
    }
}

#[cfg(test)]
mod sparse_candidates_on_a_copying_provider {
    use super::tests::InMemoryIo;
    use super::*;
    use crate::core::filter::CandidateBitmap;
    use rclite::Arc;

    /// An index's slot list spread thin over a pointer file the provider
    /// cannot lend (a key/value file copies every byte it reads) reads its
    /// candidates' records, a run at a time, not every record between them:
    /// it used to copy about the whole file per statement, and an indexed
    /// lookup on a key/value table cost 3.5 times one on files. Every
    /// candidate still comes back, a run of adjacent ones in one read, and
    /// every slot past the list's `n_slots` (rows appended since) too.
    ///
    /// Mutation: drop the run read (`SPARSE_RUN_FACTOR` huge): the bytes
    /// read are the whole span again.
    #[tokio::test]
    async fn a_thin_slot_list_reads_its_runs_not_the_span() {
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024);
        let n = 20_000usize;
        let n_slots = 15_000u64;
        let mut bytes = Vec::with_capacity(n * TOTAL_LENGTH);
        for id in 0..n {
            let mut p = RowPointer::from_slice(&[0u8; TOTAL_LENGTH]);
            p.id = (id as u64 + 1).into();
            p.position = (id * 16) as u64;
            p.length = 16;
            p.xmin = crate::core::mvcc::transaction::FROZEN_TX;
            bytes.extend_from_slice(p.into_memory_block().into_slice());
        }
        let read_bytes: std::sync::Arc<std::sync::atomic::AtomicU64> = Default::default();
        let io = Arc::new(InMemoryIo { declared_len: None, data: std::sync::Arc::new(bytes), read_bytes: read_bytes.clone() });

        // Every 1000th slot, and a run of three adjacent ones.
        let mut listed: Vec<u64> = (0..n_slots).step_by(1000).collect();
        listed.extend([5001, 5002]);
        listed.sort_unstable();
        // As the query paths build it: nothing read until the mask is on.
        let mut it = RowPointerIterator::new_deferred(io).await.expect("iterator");
        it.set_candidates(Some(Arc::new(CandidateBitmap::sparse(listed.clone(), n_slots))));
        it.reset();
        let mut seen: Vec<u64> = Vec::new();
        loop {
            let batch = it.next_row_pointers().await.expect("batch");
            if batch.is_empty() {
                break;
            }
            seen.extend(batch.iter().map(|p| (p.id as u64) - 1));
        }
        for slot in listed.iter().copied().chain(n_slots..n as u64) {
            assert!(seen.contains(&slot), "candidate slot {slot} was not read");
        }
        // The listed records, plus the unlisted tail read as one span.
        let want = (listed.len() as u64 + (n as u64 - n_slots)) * TOTAL_LENGTH as u64;
        let read = read_bytes.load(std::sync::atomic::Ordering::Relaxed);
        assert!(read <= want + TOTAL_LENGTH as u64, "read {read} bytes for {want} of candidates");
    }
}

#[cfg(all(test, not(feature = "enable_long_row")))]
mod stamp_ahead_tests {
    use super::*;

    /// A stamp goes to the file early only where its `xmax` cannot be torn:
    /// inside one 512-byte sector, so inside one page as well.
    #[test]
    fn a_stamp_across_a_sector_boundary_is_not_written_ahead() {
        if std::env::var("RDB_STAMP_AHEAD").is_ok_and(|v| v == "0") {
            return;
        }
        let mut across = 0;
        for record in 0..100_000u64 {
            let pos = record * TOTAL_LENGTH as u64;
            let (first, last) = (pos + XMAX_OFFSET as u64, pos + TOTAL_LENGTH as u64 - 1);
            let whole = first / 512 == last / 512;
            assert_eq!(RowPointer::stamps_ahead(pos), whole, "record {record}");
            if !whole {
                across += 1;
                continue;
            }
            assert_eq!(first / 4096, last / 4096, "record {record}: inside a sector, across a page");
        }
        // Record 13 is the first whose `xmax` crosses a sector; 442 the
        // first to cross a page.
        assert!(!RowPointer::stamps_ahead(13 * TOTAL_LENGTH as u64));
        assert!(!RowPointer::stamps_ahead(442 * TOTAL_LENGTH as u64));
        assert!(across > 1000 && across < 2000, "{across}");
    }
}
