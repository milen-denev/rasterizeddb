//! The rows of a large UPDATE or DELETE written many at a time.
//!
//! A row updated is three writes: its old version's `xmax` stamp, the new
//! version's bytes and their pointer. Each was a record of the log by a system
//! call of its own and a write of a file by another, six calls a row and more
//! than half the time of `UPDATE t SET v = v + 1`. Here a run of rows makes
//! the same records of the same storage transaction, by one call for each file.
//!
//! A run is written before the storage transaction it belongs to commits, and
//! one that is given up takes nothing back: nothing of it was written.
//! `RDB_WRITE_RUNS=0` writes row by row.

use super::*;
use crate::core::row::row_pointer::is_wide_numeric_write;
use crate::core::row_checksums::{self, Entry};

/// A statement of no more rows than this writes them one by one.
pub(super) const RUN_FROM: usize = 64;
/// A run is written at this many rows, or this many bytes of them.
const RUN_ROWS: usize = 512;
const RUN_BYTES: usize = 1 << 20;
/// A longer row is written alone.
const ROW_BYTES: usize = 16 << 10;

/// Whether a statement by `written_by` that writes `rows` rows does it in runs.
pub(super) fn in_runs(rows: usize, written_by: TxId) -> bool {
    rows > RUN_FROM
        && written_by != FROZEN_TX
        && written_by != NO_TX
        // The long layout's pointers keep more than a run writes.
        && cfg!(not(feature = "enable_long_row"))
        && enabled()
}

/// Whether many rows are written together (`RDB_WRITE_RUNS`).
pub(crate) fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_WRITE_RUNS").map_or(true, |v| v != "0"))
}

/// The `xmax` stamps of a run: what [`RowPointer::delete`] writes of each.
#[derive(Default)]
pub(super) struct Stamps {
    writes: Vec<(u64, u32)>,
    bytes: Vec<u8>,
}

impl Stamps {
    /// Takes the stamp of `pointer`, the record at `record_pos`, or leaves it
    /// to `RowPointer::delete`: one that has to wait for its log record.
    pub(super) fn take(&mut self, pointer: &mut RowPointer, record_pos: u64, by: TxId) -> bool {
        if pointer.deleted
            || pointer.xmax == by
            || record_pos % ROW_POINTER_RECORD_LEN as u64 != 0
            || !RowPointer::stamps_ahead(record_pos)
        {
            return false;
        }
        pointer.xmax = by;
        self.bytes.extend_from_slice(pointer.into_memory_block().into_slice());
        self.writes.push((record_pos, ROW_POINTER_RECORD_LEN as u32));
        true
    }

    pub(super) fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(super) fn is_full(&self) -> bool {
        self.writes.len() >= RUN_ROWS
    }

    /// Writes them for `txn`, whose commit fails if this does.
    pub(super) async fn write<S: StorageIO>(&mut self, pointers: &S, txn: u64) {
        if !self.is_empty() {
            pointers.write_run_txn_ahead(txn, &self.writes, &self.bytes).await;
            self.writes.clear();
            self.bytes.clear();
        }
    }
}

/// The new versions of a run, with the stamps of those they replace.
#[derive(Default)]
pub(super) struct Rewrites {
    stamps: Stamps,
    /// Each one's old version, its stored length, and what the filters and
    /// indexes read of it when there are any.
    rows: Vec<(RowPointer, u32, Option<StagedCells>)>,
    /// Their stored bytes, one after another.
    bytes: Vec<u8>,
}

impl Rewrites {
    /// Whether a row's new version may go into a run.
    pub(super) fn takes(row: &RowWrite) -> bool {
        let columns = &row.columns_writing_data;
        columns.iter().map(|c| c.size as usize + c.data.len()).sum::<usize>() <= ROW_BYTES
            && !columns.iter().any(is_wide_numeric_write)
    }

    /// Takes `stored`, the new version of `pointer`'s row at `record_pos`.
    /// `false` when the caller is to stamp the old one
    /// ([`RowPointer::delete`]).
    pub(super) fn take(
        &mut self,
        pointer: &mut RowPointer,
        record_pos: u64,
        stored: &[u8],
        cells: Option<StagedCells>,
        by: TxId,
    ) -> bool {
        // (`takes` bounds it.)
        self.rows.push((pointer.clone(), stored.len() as u32, cells));
        self.bytes.extend_from_slice(stored);
        self.stamps.take(pointer, record_pos, by)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(super) fn is_full(&self) -> bool {
        self.rows.len() >= RUN_ROWS || self.bytes.len() >= RUN_BYTES
    }

    /// Writes the run for `txn`: the stamps, the rows, their pointers and
    /// their checksums, each row where `RowPointer::write_encoded_row` would
    /// place it. What the indexes are to learn goes to `pending`. On an error
    /// the caller gives `txn` up.
    pub(super) async fn write<S: StorageIO>(
        &mut self,
        d: &TableData<S>,
        txn: u64,
        written_by: TxId,
        pending: &mut Vec<PendingFilterOp>,
    ) -> Result<()> {
        self.stamps.write(&*d.io_pointers, txn).await;
        let rows = std::mem::take(&mut self.rows);
        let bytes = std::mem::take(&mut self.bytes);
        if rows.is_empty() {
            return Ok(());
        }

        // Where each one goes: a reclaimed extent, lent with no owner yet, or
        // the end, with the others that found none.
        let reclaims = d.free_space.free_bytes() > 0;
        let mut lent: Vec<Option<u64>> = Vec::with_capacity(rows.len());
        let mut fills: Vec<(u64, u32)> = Vec::new();
        let (mut filling, mut appended) = (Vec::new(), Vec::new());
        let mut rest = bytes.as_slice();
        for (_, length, _) in &rows {
            let (row, after) = rest.split_at(*length as usize);
            rest = after;
            let extent = if reclaims { d.free_space.alloc_after(u64::from(*length), u64::MAX) } else { None };
            match extent {
                Some(start) => {
                    fills.push((start, *length));
                    filling.extend_from_slice(row);
                }
                None if reclaims => appended.extend_from_slice(row),
                None => {}
            }
            lent.push(extent);
        }
        let appended: &[u8] = if reclaims { &appended } else { &bytes };

        if !fills.is_empty() {
            if RowPointer::fills_ahead() {
                d.io_rows.write_run_txn_ahead(txn, &fills, &filling).await;
            } else {
                let mut from = 0;
                for (start, length) in &fills {
                    let to = from + *length as usize;
                    RowPointer::fill_extent(&*d.io_rows, txn, *start, &filling[from..to]).await;
                    from = to;
                }
            }
        }
        // Shielded from sweeps until the pointers are written
        // (`vacuum::Appends`).
        let mut appending = None;
        let mut next = 0u64;
        if !appended.is_empty() {
            let mut ticket = d.free_space.begin_append();
            next = d.io_rows.append_data_txn(txn, appended).await.0;
            ticket.landed(next, appended.len() as u64);
            appending = Some(ticket);
        }
        // No pointer names bytes the log would not take.
        if let Some(e) = d.io_rows.refused_in_txn(txn) {
            drop(appending);
            for (start, _) in &fills {
                d.free_space.release_failed_loan(*start);
            }
            return Err(e);
        }
        let end = fills.iter().map(|(start, length)| start + u64::from(*length)).max().unwrap_or(0);
        d.len.fetch_max(end.max(next + appended.len() as u64), AtomicOrdering::AcqRel);
        #[cfg(test)]
        crate::core::row::row_pointer::write_park::reached(&d.free_space).await;

        let sums = d.checksums.is_some();
        let nothing = RowWrite { columns_writing_data: SmallVec::new() };
        let mut pointers = Vec::with_capacity(rows.len() * ROW_POINTER_RECORD_LEN);
        let mut entries = Vec::with_capacity(if sums { rows.len() } else { 0 });
        let mut rest = bytes.as_slice();
        for ((previous, length, _), extent) in rows.iter().zip(&lent) {
            let (row, after) = rest.split_at(*length as usize);
            rest = after;
            let position = extent.unwrap_or_else(|| {
                next += u64::from(*length);
                next - u64::from(*length)
            });
            let mut pointer = RowPointer::new(
                &d.ids.last_row_id,
                #[cfg(feature = "enable_long_row")]
                0u32,
                &nothing,
                Some(previous),
                written_by,
            );
            pointer.inherit_metadata(previous);
            pointer.position = position;
            pointer.length = (*length).into();
            pointers.extend_from_slice(pointer.into_memory_block().into_slice());
            if sums {
                entries.push(Entry { position, length: *length, crc: row_checksums::crc(row) });
            }
        }
        let (record, _) = d.io_pointers.append_data_txn(txn, &pointers).await;
        drop(appending);
        let first = record / ROW_POINTER_RECORD_LEN as u64;
        for (slot, extent) in (first..).zip(&lent) {
            if let Some(start) = extent {
                d.free_space.owned_by(*start, slot);
            }
        }
        row_checksums::record_run(&*d.io_rows, txn, first, &entries).await;
        for (slot, (_, _, cells)) in (first..).zip(rows) {
            if let Some(cells) = cells {
                pending.push(PendingFilterOp::Insert(slot, cells, None));
            }
        }
        Ok(())
    }
}
