//! The largest whole number a column holds, for the counters behind `SERIAL`
//! and identity columns (`rql::sequence`): the first insert after a restart
//! has to know it before it takes a value.
//!
//! The rows were gathered for it as a query's are, about 900 bytes each
//! whatever they hold, by every session whose first insert came at the same
//! time: 1.8 GB for one insert into a table of two million rows, and a server
//! killed for memory at eight. Here a batch of rows is looked at and let go
//! before the next, and of each only the columns asked about are read.

use super::*;
use crate::core::filter::SargOp;
use crate::core::filter::sarg::{MaskExpr, SargPredicate};
use crate::core::index::ordered;
use crate::core::processor::column_scan::{CellLayout, Gather};
use crate::core::rql::sequence;

/// Rows looked at before the next ones are fetched: what one read holds in
/// memory, whatever the table's size.
const BATCH: usize = 4096;

/// Rows looked at from the top of an index before the table is read instead:
/// rows deleted or rolled back stay listed until a vacuum, and there may be
/// any number of them.
const FROM_THE_TOP: usize = 4096;

/// Tables and partitions read from end to end for their counters, since the
/// process started. For tests and diagnostics.
pub static TABLES_READ: AtomicU64 = AtomicU64::new(0);

/// Counters found from the top of an index. For tests and diagnostics.
pub static FOUND_BY_INDEX: AtomicU64 = AtomicU64::new(0);

impl<S: StorageIO> Table<S> {
    /// For each of `fields`, columns of this table, the largest count its
    /// rows hold (`sequence::count_of`): the committed ones, as of now.
    /// `None` for a column without one, and for a type no counter fills. A
    /// row that cannot be read is logged and left out, as a scan leaves it.
    ///
    /// From the top of an index that leads with the column where one is
    /// there, else from the rows.
    pub(crate) async fn largest_counts(&self, fields: &[SchemaField]) -> Result<Vec<Option<i64>>> {
        self.row_reads()?;
        let d = self.data()?;
        let mut largest: Vec<Option<i64>> = vec![None; fields.len()];
        // The columns to count, and where the answer of each goes.
        let mut places: Vec<usize> = Vec::with_capacity(fields.len());
        let mut counted: Vec<SchemaField> = Vec::with_capacity(fields.len());
        for (i, field) in fields.iter().enumerate() {
            if matches!(field.db_type, DbType::I16 | DbType::I32 | DbType::I64) {
                places.push(i);
                counted.push(field.clone());
            }
        }
        // An index being loaded from its file is there in a moment, and a
        // write waits for it in any case.
        if self.gate.loads().loading()
            && d.indexes.as_ref().is_some_and(|ix| counted.iter().any(|f| ix.leads(f.write_order as u32)))
        {
            self.gate.loads().settled_within(crate::core::index_store::load::settings::load_wait()).await;
        }

        // As every scan: no slot is renumbered, and no byte of a row given to
        // another, while it is read.
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();
        // Before the index is looked at, as every reader of one takes it.
        let visibility = self.visibility_now_for(FROZEN_TX);
        let mut left_places: Vec<usize> = Vec::new();
        let mut left: Vec<SchemaField> = Vec::new();
        for (place, field) in places.into_iter().zip(counted) {
            match self.largest_by_index(d, &field, &visibility).await? {
                Some(found) => {
                    FOUND_BY_INDEX.fetch_add(1, AtomicOrdering::Relaxed);
                    largest[place] = found;
                }
                None => {
                    left_places.push(place);
                    left.push(field);
                }
            }
        }
        if !left.is_empty() {
            TABLES_READ.fetch_add(1, AtomicOrdering::Relaxed);
            let found = self.largest_among(d, &left, &visibility, None).await?;
            for (place, found) in left_places.into_iter().zip(found) {
                largest[place] = found;
            }
        }
        Ok(largest)
    }

    /// The largest count in `field` as an index says it, or `None` when none
    /// can: not ready, on disk, or its top all rows that are gone.
    ///
    /// The index says only where to look. An id that was rolled back or
    /// deleted is still listed, and a counter that went on from 2147483647
    /// would have no next value; so the rows are read, and the answer is what
    /// a visible one holds.
    async fn largest_by_index(
        &self,
        d: &TableData<S>,
        field: &SchemaField,
        visibility: &Visibility,
    ) -> Result<Option<Option<i64>>> {
        if !ordered::enabled() || self.gate.loads().loading() {
            return Ok(None);
        }
        let Some(indexes) = d.indexes.as_ref().filter(|i| i.is_ready()) else {
            return Ok(None);
        };
        // A shard's own values: another shard's rows moved here may hold any
        // number of higher ones.
        let own = match sequence::own_values() {
            None => None,
            Some(_) if field.db_type != DbType::I64 => return Ok(None),
            Some((first, last)) => {
                let bound = |op: SargOp, value: i64| {
                    MaskExpr::Pred(SargPredicate {
                        write_order: field.write_order as u32,
                        op,
                        value: value.to_le_bytes().to_vec(),
                    })
                };
                Some(MaskExpr::And(vec![bound(SargOp::Ge, first), bound(SargOp::Le, last)]))
            }
        };
        // Before the index is asked: a row added since is looked at whether
        // or not it is listed (`CandidateBitmap::sparse`).
        let n_slots = d.io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        let Some(top) = indexes
            .ordered_plan(own.as_ref(), &self.schema.fields, field.write_order as u32)
            .filter(|plan| plan.whole_clause)
            .and_then(|plan| plan.highest(FROM_THE_TOP))
        else {
            return Ok(None);
        };
        let ordered::Highest { mut slots, lowest, exhausted } = top;
        slots.sort_unstable();
        slots.dedup();
        slots.retain(|s| *s < n_slots);
        let among = Arc::new(CandidateBitmap::sparse(slots, n_slots));
        let found =
            self.largest_among(d, std::slice::from_ref(field), visibility, Some(among)).await?.first().copied().flatten();
        if exhausted {
            return Ok(Some(found));
        }
        // What was not looked at is listed under values below `lowest`. A row
        // may be listed under a value it no longer holds as well, so a row
        // found is the answer only when it holds one of those looked at.
        let lowest = lowest.and_then(|key| keyed_value(&key)).and_then(sequence::count_of);
        Ok(match (found, lowest) {
            (Some(found), Some(lowest)) if found >= lowest => Some(Some(found)),
            _ => None,
        })
    }

    /// The largest count in each of `fields`, whole-number columns, among
    /// the rows `visibility` sees: all, or those in `among`'s slots. Under
    /// the caller's compaction gate and read ticket.
    async fn largest_among(
        &self,
        d: &TableData<S>,
        fields: &[SchemaField],
        visibility: &Visibility,
        among: Option<Arc<CandidateBitmap>>,
    ) -> Result<Vec<Option<i64>>> {
        let mut largest: Vec<Option<i64>> = vec![None; fields.len()];
        let fetch = crate::core::rql::join::fetch_for(fields, &self.schema.fields);
        let layout = CellLayout::of(&fetch)
            .ok_or_else(|| std::io::Error::other(format!("a counter's column of \"{}\" has no width", self.schema.name)))?;
        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await?;
        iterator.set_candidates(among);
        iterator.set_batch_limit(BATCH);
        let mut pointers: Vec<RowPointer> = Vec::with_capacity(iterator.expected_records().clamp(1, BATCH as u64) as usize);
        loop {
            iterator.next_row_pointers_into(&mut pointers).await?;
            if pointers.is_empty() {
                return Ok(largest);
            }
            if let Some(reason) = crate::core::cancel::tripped() {
                return Err(reason.eval_error().into());
            }
            #[cfg(feature = "query_stats")]
            crate::core::query_stats::note_rows_scanned(pointers.len() as u64);
            let mut gather = Gather::new(&layout);
            for p in &pointers {
                if visibility.visible(p.deleted, p.xmin, p.xmax) && p.check_column_range().is_ok() {
                    gather.note(p.position, p.length as u64);
                }
            }
            gather.flush_readable(&*d.io_rows).await;
            let cells = gather.finish();
            for (((most, field), column), cells) in largest.iter_mut().zip(fields).zip(&layout.columns).zip(&cells.cols) {
                let found = cells
                    .chunks_exact(column.width as usize)
                    .filter_map(|cell| sequence::value_in(cell, &field.db_type).and_then(sequence::count_of))
                    .max();
                *most = (*most).max(found);
            }
            // Rows in memory are read without ever waiting: the worker's
            // other tasks get their turn here.
            tokio::task::yield_now().await;
        }
    }

    /// Hands `each` every committed row, one at a time and `fetch`'s columns
    /// of it, for a question about the whole table whose answer is small. A
    /// row that cannot be read is logged and left out, as a scan leaves it.
    pub(crate) async fn for_each_row(&self, fetch: &RowFetch, mut each: impl FnMut(&Row) + Send) -> Result<()> {
        self.row_reads()?;
        let d = self.data()?;
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();
        let visibility = self.visibility_now_for(FROZEN_TX);
        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await?;
        iterator.set_batch_limit(BATCH);
        let mut pointers: Vec<RowPointer> = Vec::with_capacity(iterator.expected_records().clamp(1, BATCH as u64) as usize);
        let mut row = Row::default();
        loop {
            iterator.next_row_pointers_into(&mut pointers).await?;
            if pointers.is_empty() {
                return Ok(());
            }
            if let Some(reason) = crate::core::cancel::tripped() {
                return Err(reason.eval_error().into());
            }
            for p in &pointers {
                if !visibility.visible(p.deleted, p.xmin, p.xmax) {
                    continue;
                }
                match p.fetch_row_reuse_async(&*d.io_rows, fetch, &mut row).await {
                    Ok(()) => each(&row),
                    Err(e) => error!("{}: the row at {} could not be read: {e}", self.schema.name, p.position),
                }
            }
            tokio::task::yield_now().await;
        }
    }
}

/// The whole number an index holds as `key`: big-endian, the sign flipped so
/// that keys sort as the numbers do (`index::key::encode_ordered`).
fn keyed_value(key: &[u8]) -> Option<i64> {
    let first = *key.first()? ^ 0x80;
    let at = 8usize.checked_sub(key.len())?;
    let mut wide = [if first & 0x80 == 0 { 0 } else { 0xff }; 8];
    wide[at..].copy_from_slice(key);
    wide[at] = first;
    Some(i64::from_be_bytes(wide))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_reads_back_as_its_number() {
        use crate::core::index::key::encode_ordered;
        let key = |ty: DbType, bytes: &[u8]| {
            let mut out = Vec::new();
            encode_ordered(&ty, bytes, false, &mut out).expect("a key");
            keyed_value(&out)
        };
        for v in [0i64, 1, -1, 700, -700, i64::from(i16::MAX), i64::from(i16::MIN)] {
            assert_eq!(key(DbType::I16, &(v as i16).to_le_bytes()), Some(v));
        }
        for v in [0i64, 1, -1, 80_000, i64::from(i32::MAX), i64::from(i32::MIN)] {
            assert_eq!(key(DbType::I32, &(v as i32).to_le_bytes()), Some(v));
        }
        for v in [0i64, 1, -1, 5_000_000_000, i64::MAX, i64::MIN] {
            assert_eq!(key(DbType::I64, &v.to_le_bytes()), Some(v));
        }
        assert_eq!(keyed_value(&[]), None);
        assert_eq!(keyed_value(&[0; 9]), None);
    }
}
