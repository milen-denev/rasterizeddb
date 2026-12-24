//! `Table::checksum_check`: every visible row read whole and compared with
//! its entry in the table's checksum file (`core::row_checksums`).

use log::error;

use super::Table;
use crate::core::index_store::gate;
use crate::core::mvcc::Visibility;
use crate::core::mvcc::transaction::FROZEN_TX;
use crate::core::row::gate_turns::GateTurns;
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
    /// Where each mismatch is and what its bytes should hash to, up to
    /// [`DAMAGED_KEPT`]: what a repair from a peer asks for.
    pub damaged: Vec<DamagedRow>,
}

/// How many damaged rows one check keeps for repair.
pub const DAMAGED_KEPT: usize = 4096;

/// A row whose bytes no longer match its checksum entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DamagedRow {
    pub slot: u64,
    pub position: u64,
    pub length: u32,
    /// The CRC its entry holds: what the bytes were when written.
    pub crc: u32,
}

/// What [`Table::repair_row`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepairOutcome {
    /// The row's bytes were written back and now match their checksum.
    Repaired,
    /// The row matches its checksum already, or moved since it was found.
    NothingToDo,
    /// No candidate has the row's length and checksum.
    NoCopy,
    /// Several do, and none is clearly the row (see `choose`).
    Ambiguous,
}

/// Picks which of the peer's rows with the damaged row's length and CRC is
/// that row, or `None`.
///
/// A CRC is 32 bits, so across a large table two different rows can share
/// one; the local damaged bytes break the tie. Bit rot and torn writes leave
/// most of a row as it was, so the copy that agrees with most of the local
/// bytes is the row, and a lone match must agree with at least half of them.
/// Except where the local bytes are wiped (90% one value: a zeroed or erased
/// sector), which say nothing: then only a lone match is taken.
fn choose<'a>(local: &[u8], candidates: &'a [Vec<u8>]) -> Option<&'a [u8]> {
    let mut distinct: Vec<&[u8]> = Vec::new();
    for c in candidates {
        if c.len() == local.len() && !distinct.iter().any(|d| *d == c.as_slice()) {
            distinct.push(c);
        }
    }
    let len = local.len().max(1);
    let wiped = {
        let mut counts = [0usize; 256];
        for &b in local {
            counts[b as usize] += 1;
        }
        counts.iter().copied().max().unwrap_or(0) * 10 >= len * 9
    };
    let agree = |c: &[u8]| c.iter().zip(local).filter(|(a, b)| a == b).count();
    match distinct.as_slice() {
        [] => None,
        [only] if wiped || agree(only) * 2 >= len => Some(only),
        [_] => None,
        many if wiped => {
            let _ = many;
            None
        }
        many => {
            let mut scored: Vec<(usize, &[u8])> = many.iter().map(|c| (agree(c), *c)).collect();
            scored.sort_by(|a, b| b.0.cmp(&a.0));
            (scored[0].0 > scored[1].0 && scored[0].0 * 2 >= len).then_some(scored[0].1)
        }
    }
}

/// The peer's copies of a damaged row that this node cannot account for.
///
/// Replication puts every row on every node, so a copy that is some *other*
/// row with the same length and CRC (a 32-bit collision) is also here,
/// intact. Counted: the damaged row's bytes are on the peer once more than
/// they are intact here, a colliding row's are not. So a copy is kept only
/// where the peer has more of those bytes than `local` (this node's intact
/// rows with the same length and CRC) does. `local_capped`: the local count
/// stopped at its cap and is no proof of anything; nothing is kept.
pub fn unaccounted(peer: &[Vec<u8>], local: &[Vec<u8>], local_capped: bool) -> Vec<Vec<u8>> {
    if local_capped {
        return Vec::new();
    }
    let mut kept: Vec<Vec<u8>> = Vec::new();
    for copy in peer {
        if kept.iter().any(|k| k == copy) {
            continue;
        }
        let there = peer.iter().filter(|p| *p == copy).count();
        let here = local.iter().filter(|l| *l == copy).count();
        if there > here {
            kept.push(copy.clone());
        }
    }
    kept
}

impl<S: StorageIO> Table<S> {
    /// Reads every row visible now and compares it with its checksum entry.
    /// A mismatch is confirmed by reading the pointer again: a row that an
    /// update moved meanwhile is not reported.
    pub async fn checksum_check(&self) -> ChecksumReport {
        self.scan_checksums(None, false).await
    }

    /// [`Table::checksum_check`] paced to `pacer`'s byte rate, and with
    /// `read_unkept`, reading every visible row of a table that keeps no
    /// checksums too: a sector the disk can no longer read is found then
    /// (counted `unreadable`), not by the query that next needs it. What the
    /// background scrub runs (`core::scrub`).
    ///
    /// Takes turns with compactions (`gate_turns`): one that ran between two
    /// moved the rows and cut the files, and the scan starts over.
    pub async fn scan_checksums(
        &self,
        mut pacer: Option<&mut crate::core::scrub::Pacer>,
        read_unkept: bool,
    ) -> ChecksumReport {
        let mut report = ChecksumReport::default();
        let Ok(d) = self.data() else {
            return report;
        };
        let sums = d.checksums.clone();
        if sums.is_none() && !read_unkept {
            return report;
        }
        let _read = d.readers.enter();
        let mut turns = GateTurns::start(Some(&self.compaction_gate)).await;
        'scan: loop {
            report = ChecksumReport { enabled: sums.is_some(), ..Default::default() };
            let layout = d.free_space.layout();
            let visibility = self
                .versions
                .load_full()
                .map(|manager| Visibility::for_snapshot(manager.snapshot(FROZEN_TX), manager));
            let Ok(mut iterator) = RowPointerIterator::new(d.io_pointers.clone()).await else {
                report.examples.push("the pointers could not be read".to_string());
                report.unreadable += 1;
                return report;
            };
            let mut buffer = Vec::new();
            let mut seen = 0u64;
            loop {
                if turns.next().await && d.free_space.layout() != layout {
                    continue 'scan;
                }
                let next = match iterator.next_row_pointer_with_offset().await {
                    Ok(Some(next)) => next,
                    Ok(None) => return report,
                    Err(e) => {
                        report.examples.push(format!("the pointers could not be read: {e:?}"));
                        report.unreadable += 1;
                        return report;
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
                if let Some(p) = pacer.as_deref_mut() {
                    // Not while it sleeps.
                    turns.pause();
                    p.pace(length).await;
                    turns.again().await;
                    if d.free_space.layout() != layout {
                        continue 'scan;
                    }
                }
                if let Err(e) = d.io_rows.read_data_into_buffer(&mut at, &mut buffer).await {
                    report.unreadable += 1;
                    if report.examples.len() < 8 {
                        report.examples.push(format!("slot {slot} (row at {}, {length} bytes) could not be read: {e:?}", pointer.position));
                    }
                    continue;
                }
                let Some(sums) = sums.as_ref() else {
                    report.unchecked += 1;
                    continue;
                };
                match check(sums, slot, pointer.position, &buffer) {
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
                        if report.damaged.len() < DAMAGED_KEPT {
                            report.damaged.push(DamagedRow { slot, position: pointer.position, length: pointer.length, crc: stored });
                        }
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
        }
    }

    /// Rows visible now whose bytes have one of `wanted`'s (length, CRC), at
    /// most `per` for each: what this node sends a peer repairing those rows
    /// (`replication::repair`). Reads the whole table; only rows of a wanted
    /// length are hashed.
    pub async fn rows_with_checksums(&self, wanted: &[(u32, u32)], per: usize) -> Vec<Vec<Vec<u8>>> {
        let nothing: Vec<Vec<Vec<u8>>> = vec![Vec::new(); wanted.len()];
        let Ok(d) = self.data() else {
            return nothing;
        };
        let lengths: std::collections::HashSet<u32> = wanted.iter().map(|w| w.0).collect();
        let mut by_key: std::collections::HashMap<(u32, u32), Vec<usize>> = std::collections::HashMap::new();
        for (i, w) in wanted.iter().enumerate() {
            by_key.entry(*w).or_default().push(i);
        }
        let _read = d.readers.enter();
        // Over again after a compaction, as `scan_checksums`.
        let mut turns = GateTurns::start(Some(&self.compaction_gate)).await;
        'scan: loop {
            let mut found = nothing.clone();
            let layout = d.free_space.layout();
            let visibility = self
                .versions
                .load_full()
                .map(|manager| Visibility::for_snapshot(manager.snapshot(FROZEN_TX), manager));
            let Ok(mut iterator) = RowPointerIterator::new(d.io_pointers.clone()).await else {
                return found;
            };
            let mut buffer = Vec::new();
            let mut seen = 0u64;
            loop {
                if turns.next().await && d.free_space.layout() != layout {
                    continue 'scan;
                }
                let Ok(Some((_, pointer))) = iterator.next_row_pointer_with_offset().await else {
                    return found;
                };
                let visible = match &visibility {
                    Some(v) => v.visible(pointer.deleted, pointer.xmin, pointer.xmax),
                    None => !pointer.deleted,
                };
                if !visible || !lengths.contains(&pointer.length) {
                    continue;
                }
                seen += 1;
                if seen % 1024 == 0 {
                    tokio::task::yield_now().await;
                }
                buffer.clear();
                buffer.resize(pointer.length as usize, 0);
                let mut at = pointer.position;
                if d.io_rows.read_data_into_buffer(&mut at, &mut buffer).await.is_err() {
                    continue;
                }
                let crc = crate::core::row_checksums::crc(&buffer);
                if let Some(indexes) = by_key.get(&(pointer.length, crc)) {
                    for &i in indexes {
                        if found[i].len() < per {
                            found[i].push(buffer.clone());
                        }
                    }
                }
            }
        }
    }

    /// Writes a peer's copy of a damaged row back over it.
    ///
    /// Only a copy whose bytes hash to the row's checksum entry, as it is now,
    /// and that `choose` takes for the row. A write path like the others: the
    /// write watch, a ticket and the compaction gate, in their order, before
    /// the pointer is read and until the bytes are read back. A compaction
    /// waits for no reader, and one that moved another row to this position
    /// meanwhile had that row written over. Inside the reader barrier too, and
    /// on a pointer read again here: a row still visible cannot have its extent
    /// handed to another row until this leaves, and a row an update moved is
    /// left alone. The bytes go through the table's log like any in-place
    /// write and are durable when this returns `Repaired`; read back after.
    ///
    /// The caller holds none of those locks (`replication::repair`, which
    /// asks the peers first).
    pub async fn repair_row(&self, row: DamagedRow, candidates: &[Vec<u8>]) -> Result<RepairOutcome, String> {
        let d = self.data().map_err(|e| format!("{e:?}"))?;
        let Some(sums) = d.checksums.clone() else {
            return Ok(RepairOutcome::NothingToDo);
        };
        let _watch = self.enter_write().await.map_err(|e| format!("{e:?}"))?;
        let _ticket = gate::ticket(&self.gate, self.family()).await.map_err(|e| e.to_string())?;
        let _gate = self.compaction_gate.read().await;
        // Its files are another instance's, or about to be deleted.
        if d.seal.retired.load(std::sync::atomic::Ordering::Acquire) {
            return Err("the table was changed or dropped since the damage was found".to_string());
        }
        let _read = d.readers.enter();
        let mut rec = vec![0u8; ROW_POINTER_RECORD_LEN];
        let mut at = row.slot * ROW_POINTER_RECORD_LEN as u64;
        d.io_pointers
            .read_data_into_buffer(&mut at, &mut rec)
            .await
            .map_err(|e| format!("the pointer could not be read: {e:?}"))?;
        let pointer = crate::core::row::row_pointer::RowPointer::from_slice_unknown(&rec);
        let visible = match self.versions.load_full() {
            Some(manager) => Visibility::for_snapshot(manager.snapshot(FROZEN_TX), manager).visible(
                pointer.deleted,
                pointer.xmin,
                pointer.xmax,
            ),
            None => !pointer.deleted,
        };
        if !visible || pointer.position != row.position || pointer.length != row.length {
            return Ok(RepairOutcome::NothingToDo);
        }
        let mut local = vec![0u8; row.length as usize];
        let mut at = row.position;
        // An unreadable row is repaired from the wiped rule alone.
        if d.io_rows.read_data_into_buffer(&mut at, &mut local).await.is_err() {
            local.iter_mut().for_each(|b| *b = 0);
        }
        if matches!(check(&sums, row.slot, row.position, &local), Verdict::Match) {
            return Ok(RepairOutcome::NothingToDo);
        }
        let fitting: Vec<Vec<u8>> = candidates
            .iter()
            .filter(|c| c.len() == local.len() && matches!(check(&sums, row.slot, row.position, c), Verdict::Match))
            .cloned()
            .collect();
        if fitting.is_empty() {
            return Ok(RepairOutcome::NoCopy);
        }
        let Some(bytes) = choose(&local, &fitting) else {
            return Ok(RepairOutcome::Ambiguous);
        };
        let txn = d.io_rows.begin_txn();
        let token = d.io_rows.write_data_txn(txn, row.position, bytes).await;
        d.io_rows
            .commit_durable(token)
            .await
            .map_err(|e| format!("the repaired row could not be made durable: {e}"))?;
        let mut back = vec![0u8; row.length as usize];
        let mut at = row.position;
        d.io_rows
            .read_data_into_buffer(&mut at, &mut back)
            .await
            .map_err(|e| format!("the repaired row could not be read back: {e:?}"))?;
        if !matches!(check(&sums, row.slot, row.position, &back), Verdict::Match) {
            return Err("the repaired row does not read back as written".to_string());
        }
        log::warn!(
            "{}: repaired the row in slot {} (at {}, {} bytes) from a peer's copy",
            self.schema.name,
            row.slot,
            row.position,
            row.length
        );
        Ok(RepairOutcome::Repaired)
    }
}

#[cfg(test)]
mod choose_tests {
    use super::{choose, unaccounted};

    #[test]
    fn a_colliding_row_intact_here_is_not_a_copy() {
        let row = b"the damaged row!".to_vec();
        let other = b"another row, crc".to_vec();
        // The peer holds the row and a row sharing its CRC; this node holds
        // the other row intact: only the row is left.
        assert_eq!(unaccounted(&[other.clone(), row.clone()], &[other.clone()], false), vec![row.clone()]);
        // A row present twice on the peer and once intact here is the
        // damaged one's duplicate: kept.
        assert_eq!(unaccounted(&[row.clone(), row.clone()], &[row.clone()], false), vec![row.clone()]);
        // As many intact here as on the peer: none of them is missing here.
        assert!(unaccounted(&[row.clone()], &[row.clone()], false).is_empty());
        // A peer lagging behind (no copy of the row) offers nothing.
        assert!(unaccounted(&[other.clone()], &[other.clone()], false).is_empty());
        // A local count that hit its cap proves nothing.
        assert!(unaccounted(&[row.clone()], &[], true).is_empty());
    }

    #[test]
    fn the_copy_closest_to_the_damaged_bytes_is_taken() {
        let row = b"0123456789abcdef".to_vec();
        let mut rotted = row.clone();
        rotted[3] ^= 0x10;
        let other = b"zzzzzzzzzzzzzzzz".to_vec();
        assert_eq!(choose(&rotted, &[row.clone()]), Some(&row[..]));
        assert_eq!(choose(&rotted, &[other.clone(), row.clone()]), Some(&row[..]));
        // A lone copy that agrees with too little of the row is refused.
        assert_eq!(choose(&rotted, &[other.clone()]), None);
        // The same copy twice is one copy.
        assert_eq!(choose(&rotted, &[row.clone(), row.clone()]), Some(&row[..]));
    }

    #[test]
    fn wiped_bytes_take_only_a_lone_copy() {
        let row = b"0123456789abcdef".to_vec();
        let other = b"zzzzzzzzzzzzzzzz".to_vec();
        let wiped = vec![0u8; 16];
        assert_eq!(choose(&wiped, &[row.clone()]), Some(&row[..]));
        assert_eq!(choose(&wiped, &[row, other]), None);
        assert_eq!(choose(&wiped, &[]), None);
    }
}
