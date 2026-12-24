//! The moment a ledger statement reads its tables at: one snapshot for every
//! table of the statement, and for the chain entries they are held against.
//!
//! An entry is chained before its transaction commits, and the chain is read
//! after the rows. `VERIFY LEDGER` took a snapshot for each table and then
//! asked of an entry only whether its transaction had aborted, so every row
//! committed (or deleted) in between was reported missing (or present after
//! its deletion), and an untouched ledger `TAMPERED`.
//!
//! The other way round nothing is missed: a transaction this moment sees had
//! committed before it, and had chained its entry before that.

use std::sync::Arc;

use crate::core::ledger_hooks::Chained;
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX, Snapshot, TransactionManager};
use crate::core::mvcc::visibility::Visibility;
use crate::core::mvcc::{TxId, TxOutcome};

/// See the module docs. While it lives, no version it sees is reclaimed.
pub struct LedgerMoment {
    snapshot: Snapshot,
    manager: Arc<TransactionManager>,
    /// The outcomes are in a file, which keeps those vacuum lets be forgotten.
    on_disk: bool,
}

impl LedgerMoment {
    /// Now. Taken once every table of the statement is locked: a rewrite of
    /// one that ended before keeps no version for an older snapshot.
    ///
    /// Outside any transaction, whatever the statement runs in: rows that
    /// did not commit are not chained.
    pub fn now(manager: &Arc<TransactionManager>, on_disk: bool) -> Self {
        LedgerMoment { snapshot: manager.snapshot_now(FROZEN_TX), manager: Arc::clone(manager), on_disk }
    }

    /// Which row versions are read.
    pub fn visibility(&self) -> Visibility {
        Visibility::for_snapshot(self.snapshot.clone(), Arc::clone(&self.manager))
    }

    /// How transaction `tx`, which the chain names, stands at this moment, by
    /// the rule its rows are read by. `Err` says why that cannot be told.
    pub fn chained(&self, tx: TxId) -> Result<Chained, String> {
        // A policy change or an acknowledged rollback: in no transaction.
        if tx == NO_TX {
            return Ok(Chained::Committed);
        }
        if !self.snapshot.sees(tx, NO_TX, &|_| TxOutcome::Committed) {
            // Still running at this moment (a prepared one too), or begun after.
            return if tx < self.manager.next_id() {
                Ok(Chained::Later)
            } else {
                Err(format!("the chain is newer than this database, which never began transaction {tx}"))
            };
        }
        let outcome = if self.on_disk {
            // As recorded on disk: the chain keeps its entries for good, and
            // an outcome vacuum let be forgotten reads as committed.
            self.manager.recorded_outcome(tx).map_err(|e| e.to_string())?
        } else {
            self.manager.outcome(tx)
        };
        Ok(if outcome == TxOutcome::Committed { Chained::Committed } else { Chained::NotCommitted })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the rows and the chain say of `tx` at `at` agree.
    fn agrees(at: &LedgerMoment, writer: TxId, root: TxId) -> Chained {
        let chained = at.chained(root).unwrap();
        assert_eq!(at.visibility().visible(false, writer, NO_TX), chained == Chained::Committed, "row of {writer}");
        chained
    }

    #[test]
    fn an_entry_counts_when_its_rows_are_seen_and_only_then() {
        let m = Arc::new(TransactionManager::in_memory());
        let (before, lost, during) = (m.begin(), m.begin(), m.begin());
        let savepoint = m.begin_savepoint(during);
        m.commit(before);
        m.abort(lost);
        let at = LedgerMoment::now(&m, false);
        let after = m.begin();
        // Before and after the two that were open end.
        for ended in [false, true] {
            if ended {
                m.commit(during);
                m.commit(after);
            }
            assert_eq!(agrees(&at, before, before), Chained::Committed);
            assert_eq!(agrees(&at, lost, lost), Chained::NotCommitted);
            assert_eq!(agrees(&at, during, during), Chained::Later, "ended: {ended}");
            assert_eq!(agrees(&at, savepoint, during), Chained::Later);
            assert_eq!(agrees(&at, after, after), Chained::Later);
        }
        // The next one has them.
        let next = LedgerMoment::now(&m, false);
        for (writer, root) in [(during, during), (savepoint, during), (after, after)] {
            assert_eq!(agrees(&next, writer, root), Chained::Committed);
        }
    }

    #[test]
    fn a_change_outside_transactions_counts_and_an_id_never_given_out_is_said() {
        let m = Arc::new(TransactionManager::in_memory());
        let at = LedgerMoment::now(&m, false);
        assert_eq!(at.chained(NO_TX), Ok(Chained::Committed));
        assert!(at.chained(m.next_id()).unwrap_err().contains("never began"));
    }

    #[test]
    fn a_deleted_row_is_kept_for_the_moment_that_sees_it() {
        let m = Arc::new(TransactionManager::in_memory());
        let writer = m.begin();
        m.commit(writer);
        let at = LedgerMoment::now(&m, false);
        let deleter = m.begin();
        m.commit(deleter);
        assert!(at.visibility().visible(false, writer, deleter));
        assert_eq!(at.chained(deleter), Ok(Chained::Later));
        assert!(m.settle_bound() <= deleter, "vacuum may not pass the deletion while the moment lives");
    }

    /// Writers insert and delete, chain it and then commit or not, as
    /// `Database::commit_written_transaction` does, beside a check that reads
    /// the rows and then the chain.
    #[test]
    fn rows_and_chain_agree_at_every_moment_beside_writers() {
        use std::collections::BTreeSet;
        use std::sync::atomic::{AtomicBool, Ordering};
        let m = Arc::new(TransactionManager::in_memory());
        // Rows by number with their stamps; entries (transaction, inserted, deleted).
        let rows = parking_lot::Mutex::new(Vec::<(TxId, TxId)>::new());
        let chain = parking_lot::Mutex::new(Vec::<(TxId, usize, Option<usize>)>::new());
        let over = AtomicBool::new(false);
        std::thread::scope(|s| {
            for _ in 0..2 {
                s.spawn(|| {
                    let mut mine: Option<usize> = None;
                    for n in 0..4000 {
                        let tx = m.begin();
                        let deleted = mine.take_if(|_| n % 3 == 0);
                        let inserted = {
                            let mut rows = rows.lock();
                            if let Some(at) = deleted {
                                rows[at] = (rows[at].0, tx);
                            }
                            rows.push((tx, NO_TX));
                            rows.len() - 1
                        };
                        chain.lock().push((tx, inserted, deleted));
                        if n % 5 == 4 {
                            m.abort(tx);
                        } else {
                            m.commit(tx);
                            mine = Some(inserted);
                        }
                    }
                    over.store(true, Ordering::Release);
                });
            }
            while !over.load(Ordering::Acquire) {
                let at = LedgerMoment::now(&m, false);
                let sees = at.visibility();
                let read: BTreeSet<usize> = (rows.lock().iter().enumerate())
                    .filter(|(_, (xmin, xmax))| sees.visible(false, *xmin, *xmax))
                    .map(|(n, _)| n)
                    .collect();
                let mut chained = BTreeSet::new();
                let entries = chain.lock().clone();
                for (tx, inserted, deleted) in entries {
                    if at.chained(tx) == Ok(Chained::Committed) {
                        chained.insert(inserted);
                        deleted.map(|n| chained.remove(&n));
                    }
                }
                assert_eq!(read, chained);
            }
        });
    }
}
