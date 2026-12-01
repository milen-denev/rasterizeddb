//! `Table::checksum_check`: every visible row read whole and compared with
//! its entry in the table's checksum file (`core::row_checksums`).

use log::error;

use super::Table;
use crate::core::mvcc::Visibility;
use crate::core::mvcc::transaction::FROZEN_TX;
use crate::core::row::row_pointer::{ROW_POINTER_RECORD_LEN, RowPointerIterator};
use crate::core::row_checksums::{Verdict, check};
use crate::core::storage_providers::traits::StorageIO;

/// What a check found.
#[derive(Debug, Clone, Default)]
pub struct ChecksumReport {
    /// Whether the table keeps checksums at all.
    pub enabled: bool,
    /// Visible rows whose bytes matched their entry.
    pub matched: u64,
    /// Visible rows with no entry describing them (written before the table
    /// kept checksums, or moved by a path that did not carry the entry).
    pub unchecked: u64,
    /// Visible rows whose bytes differ from what was written.
    pub mismatched: u64,
    /// Rows whose bytes could not be read at all.
    pub unreadable: u64,
    /// The first few mismatches, for the report.
    pub examples: Vec<String>,
}

impl<S: StorageIO> Table<S> {
    /// Reads every row visible now and compares it with its checksum entry.
    /// A mismatch is confirmed by reading the pointer again: a row that an
    /// update moved meanwhile is not reported.
    pub async fn checksum_check(&self) -> ChecksumReport {
        let mut report = ChecksumReport::default();
        let Ok(d) = self.data() else {
            return report;
        };
        let Some(sums) = d.checksums.clone() else {
            return report;
        };
        report.enabled = true;
        let visibility = self
            .versions
            .load_full()
            .map(|manager| Visibility::for_snapshot(manager.snapshot(FROZEN_TX), manager));
        let _read = d.readers.enter();
        let Ok(mut iterator) = RowPointerIterator::new(d.io_pointers.clone()).await else {
            report.examples.push("the pointers could not be read".to_string());
            report.unreadable += 1;
            return report;
        };
        let mut buffer = Vec::new();
        let mut seen = 0u64;
        loop {
            let next = match iterator.next_row_pointer_with_offset().await {
                Ok(Some(next)) => next,
                Ok(None) => break,
                Err(e) => {
                    report.examples.push(format!("the pointers could not be read: {e:?}"));
                    report.unreadable += 1;
                    break;
                }
            };
            let (offset, pointer) = next;
            let visible = match &visibility {
                Some(v) => v.visible(pointer.deleted, pointer.xmin, pointer.xmax),
                None => !pointer.deleted,
            };
            if !visible {
                continue;
            }
            seen += 1;
            if seen % 4096 == 0 {
                tokio::task::yield_now().await;
            }
            let slot = offset / ROW_POINTER_RECORD_LEN as u64;
            let length = pointer.length as usize;
            buffer.clear();
            buffer.resize(length, 0);
            let mut at = pointer.position;
            if d.io_rows.read_data_into_buffer(&mut at, &mut buffer).await.is_err() {
                report.unreadable += 1;
                continue;
            }
            match check(&sums, slot, pointer.position, &buffer) {
                Verdict::Match => report.matched += 1,
                Verdict::Unchecked => report.unchecked += 1,
                Verdict::Mismatch { stored, found } => {
                    // Confirmed against the pointer as it is now: a row an
                    // update relocated after the iterator read its record is
                    // not damage.
                    let mut rec = vec![0u8; ROW_POINTER_RECORD_LEN];
                    let mut at = offset;
                    let still = d.io_pointers.read_data_into_buffer(&mut at, &mut rec).await.is_ok() && {
                        let p = crate::core::row::row_pointer::RowPointer::from_slice_unknown(&rec);
                        p.position == pointer.position && p.length == pointer.length
                    };
                    if !still {
                        report.unchecked += 1;
                        continue;
                    }
                    report.mismatched += 1;
                    let line = format!(
                        "slot {slot} (row at {}, {length} bytes): checksum {stored:08x} written, {found:08x} read",
                        pointer.position
                    );
                    error!("{}: row checksum mismatch: {line}", self.schema.name);
                    if report.examples.len() < 8 {
                        report.examples.push(line);
                    }
                }
            }
        }
        report
    }
}
