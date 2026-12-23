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
use crate::core::processor::column_scan::{CellLayout, Gather};
use crate::core::rql::sequence;

/// Rows looked at before the next ones are fetched: what one read holds in
/// memory, whatever the table's size.
const BATCH: usize = 4096;

/// Tables and partitions read from end to end for their counters, since the
/// process started. For tests and diagnostics.
pub static TABLES_READ: AtomicU64 = AtomicU64::new(0);

impl<S: StorageIO> Table<S> {
    /// For each of `fields`, columns of this table, the largest count its
    /// rows hold (`sequence::count_of`): the committed ones, as of now.
    /// `None` for a column without one, and for a type no counter fills. A
    /// row that cannot be read is logged and left out, as a scan leaves it.
    pub(crate) async fn largest_counts(&self, fields: &[SchemaField]) -> Result<Vec<Option<i64>>> {
        self.row_reads()?;
        let d = self.data()?;
        let mut largest: Vec<Option<i64>> = vec![None; fields.len()];
        // Where each column's answer goes.
        let mut places: Vec<usize> = Vec::with_capacity(fields.len());
        let mut counted: Vec<SchemaField> = Vec::with_capacity(fields.len());
        for (i, field) in fields.iter().enumerate() {
            if matches!(field.db_type, DbType::I16 | DbType::I32 | DbType::I64) {
                places.push(i);
                counted.push(field.clone());
            }
        }
        if counted.is_empty() {
            return Ok(largest);
        }
        let fetch = crate::core::rql::join::fetch_for(&counted, &self.schema.fields);
        let layout = CellLayout::of(&fetch)
            .ok_or_else(|| std::io::Error::other(format!("a counter's column of \"{}\" has no width", self.schema.name)))?;

        // As every scan: no slot is renumbered, and no byte of a row given to
        // another, while it is read.
        let _gate = self.compaction_gate.read().await;
        let _read = d.read_guard();
        let visibility = self.visibility_now_for(FROZEN_TX);
        let mut iterator = RowPointerIterator::new_deferred(d.io_pointers.clone()).await?;
        iterator.set_batch_limit(BATCH);
        let mut pointers: Vec<RowPointer> = Vec::with_capacity(BATCH);
        TABLES_READ.fetch_add(1, AtomicOrdering::Relaxed);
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
            for (((place, field), column), cells) in places.iter().zip(&counted).zip(&layout.columns).zip(&cells.cols) {
                let found = cells
                    .chunks_exact(column.width as usize)
                    .filter_map(|cell| sequence::value_in(cell, &field.db_type).and_then(sequence::count_of))
                    .max();
                largest[*place] = largest[*place].max(found);
            }
            // Rows in memory are read without ever waiting: the worker's
            // other tasks get their turn here.
            tokio::task::yield_now().await;
        }
    }
}
