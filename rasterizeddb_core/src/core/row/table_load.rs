//! Many rows written as one: a bulk load's rows, encoded off the connection's
//! thread ([`Table::pack`], on as many threads as the load has) and written
//! to a table's files in one write each ([`Table::append_packed`]) instead of
//! three writes and three log records a row.
//!
//! A batch is one run of slots. Its bytes are one run at the rows file's end
//! too, but for the rows a row table has reclaimed room for: those go there
//! one by one, as an INSERT places them, or a table emptied and loaded again
//! would grow by the whole load each time.

use std::collections::HashSet;

use super::*;
use crate::core::row_checksums::{self, Entry};

/// Rows encoded and ready to be appended together.
#[derive(Default)]
pub(crate) struct Packed {
    /// The rows themselves, for what reads a row as it is written (an index,
    /// a key's check, a change stream); empty when nothing does.
    rows: Vec<RowWrite>,
    /// Their stored bytes, one after another, and each one's length.
    bytes: Vec<u8>,
    lengths: Vec<u32>,
    /// Each one's checksum; empty for a table that keeps none.
    crcs: Vec<u32>,
    /// The unique keys they hold (`Table::unique_hashes`).
    keys: Vec<std::result::Result<u64, u64>>,
}

impl Packed {
    pub(crate) fn len(&self) -> usize {
        self.lengths.len()
    }

    /// The rows, for one to write alone; empty when they were not kept.
    pub(crate) fn into_rows(self) -> Vec<RowWrite> {
        self.rows
    }
}

/// What became of a batch.
pub(crate) enum Appended {
    Written,
    /// Nothing is written: a row of it clashes, or may, with another of the
    /// batch or of the table. Written one by one, the rows before it land
    /// and it reports why.
    Clash,
}

impl<S: StorageIO> Table<S> {
    /// Whether [`Self::pack`] and [`Self::append_packed`] may be used: not on
    /// a ledger table or a vault, whose rows are stamped and chained one by
    /// one, nor on a partition a range guard keeps.
    pub(crate) fn takes_batches(&self) -> bool {
        self.takes_routed_batches() && self.data().is_ok_and(|d| d.guard.is_none())
    }

    /// The same for one who routes each row himself: a partition's range
    /// guard is asked about every row of the batch ([`Self::pack`]).
    pub(crate) fn takes_routed_batches(&self) -> bool {
        !self.schema.special.is_special() && !self.schema.is_immutable
    }

    /// `rows` encoded as [`Self::insert_row_in_txn`] would store them;
    /// `Err` when one cannot be. Writes nothing.
    pub(crate) fn pack(&self, rows: Vec<RowWrite>) -> std::result::Result<Packed, String> {
        let d = self.data().map_err(|e| e.to_string())?;
        let sums = d.checksums.is_some();
        let mut out = Packed { lengths: Vec::with_capacity(rows.len()), ..Packed::default() };
        let mut rows = rows;
        for row in &mut rows {
            self.hold_text_lengths(row, |_| true, true)?;
            if let Some(guard) = d.guard.as_ref() {
                guard.check_insert(row).map_err(|e| e.to_string())?;
            }
            if row.columns_writing_data.iter().any(crate::core::row::row_pointer::is_wide_numeric_write) {
                crate::core::rql::wide_numeric::note_stored(d.io_rows.get_location()).map_err(|e| e.to_string())?;
            }
            let stored = RowPointer::encode_row(row, Some(&self.schema.compression)).map_err(|e| e.to_string())?;
            let stored = stored.into_slice();
            if out.bytes.is_empty() {
                out.bytes.reserve(stored.len() * self.batch_room(out.lengths.capacity()));
            }
            out.bytes.extend_from_slice(stored);
            out.lengths.push(u32::try_from(stored.len()).map_err(|_| "row is too long".to_string())?);
            if sums {
                out.crcs.push(row_checksums::crc(stored));
            }
            if self.has_unique {
                out.keys.extend(self.unique_hashes(row));
            }
        }
        if self.reads_written_rows(d) {
            out.rows = rows;
        }
        Ok(out)
    }

    /// The rows room is made for at first: the batch's, a little over.
    fn batch_room(&self, rows: usize) -> usize {
        (rows + rows / 8).clamp(1, 1 << 16)
    }

    /// Whether anything reads a row's cells as it is written.
    fn reads_written_rows(&self, d: &TableData<S>) -> bool {
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::capture::active() {
            return true;
        }
        #[cfg(feature = "logical_replication")]
        if crate::core::cdc::active() {
            return true;
        }
        self.has_unique || d.filters.is_some() || d.indexes.is_some()
    }

    /// Writes the rows of `batch`, encoded by [`Self::pack`] of this same
    /// instance, for `written_by`: what [`Self::insert_row_in_txn`] does for
    /// one row, once for all of them.
    pub(crate) async fn append_packed(&self, batch: &Packed, written_by: TxId) -> Result<Appended> {
        let count = batch.len();
        if count == 0 {
            return Ok(Appended::Written);
        }
        let d = self.data()?;
        crate::core::ledger_hooks::admit_io(&self.schema, crate::core::ledger_hooks::WriteKind::Insert)?;
        // The order `insert_row_in_txn` takes them in.
        let _watch = self.enter_write().await?;
        let ticket = gate::ticket(&self.gate, self.family()).await?;
        let _gate = self.compaction_gate.read().await;
        crate::core::shard_hooks::check_stamp(
            d.guard.as_ref().and_then(|g| g.stamped_range()),
            crate::core::shard_hooks::StampOp::Insert,
            &self.schema.name,
        )?;
        self.note_write(written_by);
        // Something started to read written rows since they were packed. Asked
        // once the transaction counts as a writer: a new replication slot
        // waits for those, and has the changes of any other.
        if batch.rows.is_empty() && self.reads_written_rows(d) {
            return Ok(Appended::Clash);
        }

        let _write = if self.has_unique {
            // Two rows of the batch with one key: the second has to see the
            // first, so they are written in turn.
            let mut seen = HashSet::with_capacity(batch.keys.len());
            if !batch.keys.iter().all(|k| k.is_ok_and(|h| seen.insert(h))) {
                return Ok(Appended::Clash);
            }
            let mut stripes: Vec<usize> =
                seen.iter().map(|h| (*h as usize) % crate::core::row::key_locks::STRIPES).collect();
            stripes.sort_unstable();
            stripes.dedup();
            let held = self.unique_lock.lock(&stripes).await;
            let visibility = self.visibility_for(written_by);
            for row in &batch.rows {
                if self.check_unique(row, None, &visibility, written_by, None, None).await.is_err() {
                    return Ok(Appended::Clash);
                }
            }
            Some(held)
        } else {
            None
        };

        let first = {
            let _ids = d.ids.reserve_insert_ids(count as u64).await;
            // A columnar table's row groups name slot ranges and its rows are
            // appended alone, as `insert_row_in_txn` does.
            let free_space = (!self.schema.special.is_columnar()).then_some(&*d.free_space);
            RowPointer::append_rows(&*d.io_pointers, &*d.io_rows, &d.ids.last_row_id, &d.len, free_space, &batch.bytes, &batch.lengths, &batch.crcs, written_by)
                .await
                .map_err(|e| {
                    error!("Failed to append {count} rows: {}", e);
                    std::io::Error::from(e)
                })?
        };
        d.vacuum_stats.note_inserted(written_by, count as u64);

        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::capture::active()
            && let Some(db) = crate::core::shard::capture::database_of_scope(&self.cache_scope)
        {
            for row in &batch.rows {
                let row = crate::core::shard::capture::image_of_write(row);
                crate::core::shard::capture::record(
                    db,
                    written_by,
                    crate::core::shard::capture::Op::Insert { table: self.schema.name.clone(), row },
                );
            }
        }
        #[cfg(feature = "logical_replication")]
        if crate::core::cdc::active()
            && let Some(db) = crate::core::cdc::database_of_scope(&self.cache_scope)
        {
            for row in &batch.rows {
                let new = crate::core::cdc::image_of_write(row);
                crate::core::cdc::record(db, written_by, self.stream_layout(), crate::core::cdc::Raw::Insert { new });
            }
        }

        if let Some(filters) = d.filters.as_ref() {
            let rows: Vec<(u64, &RowWrite)> = batch.rows.iter().enumerate().map(|(i, r)| (first + i as u64, r)).collect();
            filters.on_insert_batch(Proof::from(&ticket), &rows);
        }
        // Before this returns, as for one row: no snapshot sees a row its
        // index does not know.
        if let Some(indexes) = d.indexes.as_ref() {
            for (i, row) in batch.rows.iter().enumerate() {
                indexes.on_insert(Proof::from(&ticket), first + i as u64, row);
            }
        }
        self.invalidate_query_caches();
        Ok(Appended::Written)
    }

    /// The rows of a batch that clashed, one by one: a key another
    /// transaction is still writing is waited for, and a row that cannot be
    /// written ends it with its reason.
    pub(crate) async fn insert_packed(&self, batch: Packed, written_by: TxId) -> std::result::Result<(), String> {
        if batch.rows.is_empty() {
            return Err(format!("the table \"{}\" changed while rows were loaded into it", self.schema.name));
        }
        for row in batch.rows {
            let mut pause = std::time::Duration::from_millis(1);
            let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let again = RowWrite {
                    columns_writing_data: row
                        .columns_writing_data
                        .iter()
                        .map(|c| ColumnWritePayload {
                            data: c.data.clone(),
                            write_order: c.write_order,
                            column_type: c.column_type.clone(),
                            size: c.size,
                        })
                        .collect(),
                };
                let Err(e) = self.insert_row_in_txn(again, written_by).await else { break };
                let message = e.to_string();
                let Some(reason) = message.strip_suffix(Self::CONFLICT_RETRYABLE) else { return Err(message) };
                if std::time::Instant::now() >= until || crate::core::cancel::tripped().is_some() {
                    return Err(reason.to_string());
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(std::time::Duration::from_millis(50));
            }
        }
        Ok(())
    }
}

impl<S: StorageIO> IdSource<S> {
    /// [`Self::reserve_insert_id`] for `count` rows' ids.
    async fn reserve_insert_ids(&self, count: u64) -> Ids<'_> {
        let in_flight = self.in_flight.fetch_add(count, AtomicOrdering::AcqRel) + count;
        let guard = Ids(&self.in_flight, count);
        let next = self.last_row_id.load(AtomicOrdering::Acquire);
        if next + in_flight > self.reserved_upto.load(AtomicOrdering::Acquire) {
            // A load's batches follow one another: room for some more.
            self.reserve(next + in_flight + ID_RESERVATION_CHUNK.max(8 * count)).await;
        }
        guard
    }
}

struct Ids<'a>(&'a AtomicU64, u64);

impl Drop for Ids<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, AtomicOrdering::AcqRel);
    }
}

impl RowPointer {
    /// Writes the rows whose stored bytes `bytes` holds one after another,
    /// each as long as `lengths` says, and answers the slot of the first:
    /// the bytes, then their pointers, then their checksums (`crcs`, when the
    /// table keeps them), in one logged transaction, so a crash leaves all of
    /// them or none.
    ///
    /// A row goes into an extent of `free_space` when one fits it, and is
    /// appended with the others when none does: each with the loan or the
    /// ticket `write_encoded_row` takes for one row, and given back as there.
    #[allow(clippy::too_many_arguments)]
    async fn append_rows<S: StorageIO>(
        pointers_io: &S,
        rows_io: &S,
        last_id: &AtomicU64,
        table_length: &AtomicU64,
        free_space: Option<&crate::core::vacuum::FreeSpace>,
        bytes: &[u8],
        lengths: &[u32],
        crcs: &[u32],
        written_by: TxId,
    ) -> std::result::Result<u64, crate::core::row::error::RowError> {
        let txn = rows_io.begin_txn();
        // The rows placed in reclaimed extents, by their place in the batch,
        // and the bytes of the rest when there are any such.
        let mut lent: Vec<(usize, u64)> = Vec::new();
        let mut rest: Vec<u8> = Vec::new();
        if let Some(f) = free_space.filter(|f| f.free_bytes() > 0) {
            let mut from = 0;
            for (i, length) in lengths.iter().enumerate() {
                let row = &bytes[from..from + *length as usize];
                from += row.len();
                match f.alloc_after(row.len() as u64, u64::MAX) {
                    Some(start) => {
                        if lent.is_empty() {
                            rest.reserve(bytes.len() - row.len());
                            rest.extend_from_slice(&bytes[..from - row.len()]);
                        }
                        lent.push((i, start));
                        Self::fill_extent(rows_io, txn, start, row).await;
                        table_length.fetch_max(start.saturating_add(row.len() as u64), std::sync::atomic::Ordering::AcqRel);
                    }
                    None if !lent.is_empty() => rest.extend_from_slice(row),
                    None => {}
                }
            }
        }
        let appended: &[u8] = if lent.is_empty() { bytes } else { &rest };
        // Shielded from sweeps until the pointers below are written
        // (`vacuum::Appends`).
        let mut appending = None;
        let mut position = 0;
        if !appended.is_empty() {
            appending = free_space.map(|f| f.begin_append());
            position = rows_io.append_data_txn(txn, appended).await.0;
            if let Some(ticket) = appending.as_mut() {
                ticket.landed(position, appended.len() as u64);
            }
            table_length.fetch_max(position.saturating_add(appended.len() as u64), std::sync::atomic::Ordering::AcqRel);
        }
        // As in `RowPointer::write_encoded_row`: no pointer names bytes the
        // log would not take.
        if let Some(e) = rows_io.refused_in_txn(txn) {
            drop(appending);
            if let Some(f) = free_space {
                for (_, start) in &lent {
                    f.release_failed_loan(*start);
                }
            }
            rows_io.abort_txn(txn).await;
            return Err(e.into());
        }
        let nothing = RowWrite { columns_writing_data: SmallVec::new() };
        let mut pointers = Vec::with_capacity(lengths.len() * ROW_POINTER_RECORD_LEN);
        let mut entries = Vec::with_capacity(crcs.len());
        let mut placed = lent.iter().copied().peekable();
        for (i, length) in lengths.iter().enumerate() {
            let mut pointer = RowPointer::new(last_id, &nothing, None, written_by);
            let position = match placed.next_if(|(row, _)| *row == i) {
                Some((_, start)) => start,
                None => {
                    let next = position;
                    position += u64::from(*length);
                    next
                }
            };
            pointer.position = position;
            pointer.length = *length;
            pointers.extend_from_slice(pointer.into_memory_block().into_slice());
            if let Some(crc) = crcs.get(i) {
                entries.push(Entry { position, length: *length, crc: *crc });
            }
        }
        let (record, token) = pointers_io.append_data_txn(txn, &pointers).await;
        drop(appending);
        let first = record / ROW_POINTER_RECORD_LEN as u64;
        if let Some(f) = free_space {
            for (i, start) in &lent {
                f.owned_by(*start, first + *i as u64);
            }
        }
        row_checksums::record_run(rows_io, txn, first, &entries).await;
        if let Err(e) = pointers_io.commit_durable(token).await {
            if let Some(f) = free_space {
                for (_, start) in &lent {
                    f.release_failed_loan(*start);
                }
            }
            pointers_io.abort_txn(txn).await;
            return Err(e.into());
        }
        Ok(first)
    }
}
