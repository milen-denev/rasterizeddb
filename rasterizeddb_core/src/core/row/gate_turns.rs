//! The compaction gate for a scan that runs beside statements and holds no
//! table lock: the index build and the filter backfill of an open, the audit,
//! the checksum scrub.
//!
//! A compaction cuts the pointer and rows files. A scan reads both through
//! their mappings, and a page past a cut is a SIGBUS, which ends the process,
//! not a failed read. A statement holds the gate for as long as it scans;
//! these scans last as long as the table is large, and would hold up a
//! compaction, and every statement queued behind it, for all of that. So they
//! hold it a few rows at a time.
//!
//! Whoever lets go must assume a compaction ran: [`GateTurns::next`] says when
//! it did let go, and the scan then asks what tells it (a slot epoch, the
//! layout) before it reads anything it had read a place for, a chunk of the
//! pointer file that is still mapped included.

use tokio::sync::{RwLock, RwLockReadGuard};

/// Rows read between two turns.
const ROWS: u32 = 256;

/// The gate held shared, in turns. Without a gate (`None`: the caller is the
/// compaction, and holds it) it does nothing.
pub(crate) struct GateTurns<'a> {
    gate: Option<&'a RwLock<()>>,
    held: Option<RwLockReadGuard<'a, ()>>,
    rows: u32,
}

impl<'a> GateTurns<'a> {
    /// Takes the gate for the first turn: before the first read, and before
    /// the epoch the later turns are compared with is confirmed.
    pub(crate) async fn start(gate: Option<&'a RwLock<()>>) -> GateTurns<'a> {
        let mut turns = GateTurns { gate, held: None, rows: 0 };
        turns.again().await;
        turns
    }

    /// Counts a row, and after enough of them lets a waiting compaction run.
    /// `true` when it let go of the gate.
    #[inline]
    pub(crate) async fn next(&mut self) -> bool {
        self.rows += 1;
        if self.rows < ROWS || self.gate.is_none() {
            return false;
        }
        self.again().await;
        true
    }

    /// Lets go until [`GateTurns::again`], for a wait that is not a read.
    pub(crate) fn pause(&mut self) {
        self.held = None;
    }

    /// Takes the gate again, behind a compaction that waits for it: the lock
    /// is fair.
    pub(crate) async fn again(&mut self) {
        self.pause();
        self.rows = 0;
        if let Some(gate) = self.gate {
            self.held = Some(gate.read().await);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::core::storage_providers::file_sync::LocalStorageProvider;
    use crate::core::storage_providers::traits::StorageIO;

    /// A compaction that cuts the file while a scan holds a borrowed chunk of
    /// it: it waits for the turn, and the scan sees the epoch before it
    /// touches the chunk again.
    ///
    /// Mutation: a `next` that does not take the gate ends the test process
    /// with SIGBUS.
    ///
    /// Not on Windows, which maps no file.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cut_waits_for_the_turn_and_the_next_one_sees_it() {
        let dir = tempfile::tempdir().unwrap();
        let location = dir.path().to_str().unwrap().to_string();
        LocalStorageProvider::new(&location, Some("t_pointers.db")).await.append_data(&[7u8; 1 << 20], true).await;
        let io = Arc::new(LocalStorageProvider::new(&location, Some("t_pointers.db")).await);
        let gate = Arc::new(RwLock::new(()));
        let epoch = Arc::new(AtomicU64::new(0));

        let mut turns = GateTurns::start(Some(&gate)).await;
        let chunk = io.try_borrow_range(1 << 19, 1 << 16).expect("a mapped file lends its bytes");
        let compaction = {
            let (io, gate, epoch) = (io.clone(), gate.clone(), epoch.clone());
            tokio::spawn(async move {
                let _gate = gate.write().await;
                epoch.fetch_add(1, Ordering::AcqRel);
                io.truncate(4096).await.unwrap();
            })
        };
        let mut read = 0u32;
        loop {
            assert_eq!(chunk.as_slice()[(read as usize * 257) % (1 << 16)], 7);
            read += 1;
            if read == ROWS / 2 {
                // Refused once the compaction is queued for the gate.
                let queued = async {
                    while gate.try_read().is_ok() {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                };
                tokio::time::timeout(std::time::Duration::from_secs(30), queued).await.expect("the compaction asks for the gate");
                assert_eq!(io.get_len().await, 1 << 20, "the file was cut inside a turn");
            }
            if turns.next().await && epoch.load(Ordering::Acquire) != 0 {
                break;
            }
        }
        assert_eq!(read, ROWS, "a waiting compaction ran at the end of the turn");
        assert_eq!(io.get_len().await, 4096);
        compaction.await.unwrap();
    }

    /// Without a gate there is nothing to take turns with.
    #[tokio::test]
    async fn without_a_gate_no_turn_ends() {
        let mut none = GateTurns::start(None).await;
        for _ in 0..2 * ROWS {
            assert!(!none.next().await);
        }
    }
}
