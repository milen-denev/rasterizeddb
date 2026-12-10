//! Repairing damaged rows from a peer (`--repair-from-peers`).
//!
//! A row whose bytes no longer match its checksum (found by the scrub,
//! `core::scrub`) is asked of each peer by what its bytes should be: its
//! length and the CRC its checksum entry holds. A peer answers with every row
//! of its own copy of the table with that length and CRC; replication applies
//! the same statements on every node, with `random()`, the clock functions and
//! defaults written in as their values (`rql::replicated_values`), so the same
//! row has the same bytes there. One a peer computed again (a volatile
//! function of the user's own) has no matching copy and stays reported. A
//! copy that is some other row sharing the CRC is also intact on this node,
//! so a copy counts only where the peer holds more of those bytes than this
//! node does (`unaccounted`). The local side checks each copy against the
//! checksum entry again, picks the one that is the row (`Table::repair_row`),
//! and writes it back through the table's log.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::row::table::table_checksums::{DamagedRow, RepairOutcome, unaccounted};

use super::protocol::{self, FrameKind, Reader};

/// Copies a peer sends for one row at most. More than one only when rows of
/// the same length share a CRC; the local bytes choose between them.
const COPIES_PER_ROW: usize = 4;
/// Rows asked of a peer in one request.
const ROWS_PER_REQUEST: usize = 256;

/// Answers a peer's `Repair`.
pub async fn answer(database: &Arc<Database>, payload: &[u8]) -> Vec<u8> {
    let (table, wanted) = match protocol::decode_repair_request(&mut Reader::new(payload)) {
        Ok(request) => request,
        Err(e) => return protocol::error_frame(&format!("unreadable REPAIR: {e}")),
    };
    if wanted.len() > ROWS_PER_REQUEST * 4 {
        return protocol::error_frame(&format!("a REPAIR may ask for {} rows at most", ROWS_PER_REQUEST * 4));
    }
    match database.rows_with_checksums(&table, &wanted, COPIES_PER_ROW).await {
        Ok(found) => {
            let mut out = Vec::new();
            protocol::encode_repair_answer(&found, &mut out);
            protocol::plain_frame(FrameKind::RepairAck, 0, &out)
        }
        Err(e) => protocol::error_frame(&format!("REPAIR of {table}: {e}")),
    }
}

/// What one repair run did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Repaired {
    pub repaired: u64,
    /// Rows no peer had a copy of, or whose copies were ambiguous, or that
    /// failed to write.
    pub left: u64,
}

/// Repairs `damaged` rows of the table a scrub labelled `label` (`name`, or a
/// partition of it) from this database's peers, one peer after another until
/// none is left.
pub async fn repair(database: &Database, name: &str, label: &str, damaged: &[DamagedRow]) -> Repaired {
    let mut done = Repaired::default();
    let Some(table) = database.scrub_target(name, label).await else {
        done.left = damaged.len() as u64;
        return done;
    };
    let replication = database.replication.clone();
    // This node's own intact rows with each damaged row's length and CRC,
    // counted against the peer's (`unaccounted`): one more than the peer's
    // cap tells a capped count from an exact one.
    let wanted_all: Vec<(u32, u32)> = damaged.iter().map(|r| (r.length, r.crc)).collect();
    let here = match database.rows_with_checksums(name, &wanted_all, COPIES_PER_ROW + 1).await {
        Ok(here) => here,
        Err(e) => {
            log::warn!("repair: reading {label}'s own rows failed: {e}");
            done.left = damaged.len() as u64;
            return done;
        }
    };
    let here: std::collections::HashMap<(u64, u64), Vec<Vec<u8>>> = damaged
        .iter()
        .zip(here)
        .map(|(r, copies)| ((r.slot, r.position), copies))
        .collect();
    let mut pending: Vec<DamagedRow> = damaged.to_vec();
    for peer in replication.peers() {
        if pending.is_empty() {
            break;
        }
        let mut still = Vec::new();
        for batch in pending.chunks(ROWS_PER_REQUEST) {
            let wanted: Vec<(u32, u32)> = batch.iter().map(|r| (r.length, r.crc)).collect();
            let mut request = Vec::new();
            protocol::encode_repair_request(name, &wanted, &mut request);
            let copies = match super::peer::ask(&replication, &peer, FrameKind::Repair, &request).await {
                Ok((FrameKind::RepairAck, body)) => match protocol::decode_repair_answer(&mut Reader::new(&body)) {
                    Ok(copies) if copies.len() == batch.len() => copies,
                    _ => {
                        log::warn!("repair: {} sent an unreadable REPAIR-ACK for {label}", peer.name);
                        still.extend_from_slice(batch);
                        continue;
                    }
                },
                Ok((kind, _)) => {
                    log::warn!("repair: {} answered a REPAIR with {kind}", peer.name);
                    still.extend_from_slice(batch);
                    continue;
                }
                Err(e) => {
                    log::warn!("repair: asking {} for rows of {label} failed: {e}", peer.name);
                    still.extend_from_slice(batch);
                    continue;
                }
            };
            for (row, copies) in batch.iter().zip(copies) {
                let local = here.get(&(row.slot, row.position)).map(Vec::as_slice).unwrap_or(&[]);
                let copies = unaccounted(&copies, local, local.len() > COPIES_PER_ROW);
                match table.repair_row(*row, &copies).await {
                    Ok(RepairOutcome::Repaired) => done.repaired += 1,
                    Ok(RepairOutcome::NothingToDo) => {}
                    Ok(RepairOutcome::NoCopy) | Ok(RepairOutcome::Ambiguous) => still.push(*row),
                    Err(e) => {
                        log::error!("repair: the row in slot {} of {label}: {e}", row.slot);
                        still.push(*row);
                    }
                }
            }
        }
        pending = still;
    }
    done.left = pending.len() as u64;
    done
}

#[cfg(test)]
mod tests {
    use super::protocol;
    use super::Reader;

    #[test]
    fn requests_and_answers_round_trip() {
        let mut out = Vec::new();
        protocol::encode_repair_request("t", &[(16, 0xdead_beef), (8, 7)], &mut out);
        let (table, wanted) = protocol::decode_repair_request(&mut Reader::new(&out)).unwrap();
        assert_eq!(table, "t");
        assert_eq!(wanted, vec![(16, 0xdead_beef), (8, 7)]);

        let found = vec![vec![b"abc".to_vec(), b"abd".to_vec()], vec![]];
        let mut out = Vec::new();
        protocol::encode_repair_answer(&found, &mut out);
        assert_eq!(protocol::decode_repair_answer(&mut Reader::new(&out)).unwrap(), found);
        // A truncated answer is an error, not a panic.
        assert!(protocol::decode_repair_answer(&mut Reader::new(&out[..out.len() - 1])).is_err());
    }
}
