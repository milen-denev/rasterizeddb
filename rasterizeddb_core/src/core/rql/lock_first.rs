//! The rows a joined write lost, locked before it is run again.
//!
//! An `UPDATE … FROM` or `DELETE … USING` whose value or condition only the
//! join can work out is written under the join's snapshot
//! (`executor::run_per_row_write`, `as_joined`): a row changed since is a
//! conflict, and the statement runs again. Beside a writer of the same row
//! that never pauses, each run lost the same race: the row changed between
//! the join and the write, and the statement ended in 40001 where PostgreSQL
//! waits for the row and goes on.
//!
//! So the rows such an attempt was about to write are kept ([`note`]), and
//! the next attempt locks them ([`Targets::lock`]) before it takes its
//! snapshot. Nobody can change them from then on: the join reads them as
//! they are, and its write finds them so. A row that no longer matches is
//! left out by the join, as it is by any new run. One that matches only now
//! is not locked; if it is lost, the next attempt locks it too.
//!
//! A statement that meets no conflict notes nothing and locks nothing here.
//!
//! **Deadlocks.** The wait-for graph never sees a wait made here: the locks
//! are given back after [`PATIENCE`], sooner than `deadlock_timeout`, and the
//! holder is then waited for as any conflict's is (`conflict_wait`), with
//! none of them held. So a session that wants these rows in another order is
//! held up for a moment and does not fail for it. (In a block, one that met
//! such a lock waits for the block's end, as in PostgreSQL, where the block
//! would hold the row; a cycle through that is a deadlock there too.) The row
//! that was not given is asked for first the next time, with nothing else
//! held.
//!
//! Not under a pinned snapshot (`REPEATABLE READ`, `SERIALIZABLE`): a row
//! changed since it was taken is a serialization failure there, whoever holds
//! the row. Nor inside a write scope the wire opened for the whole statement,
//! whose snapshot is older than any lock taken now. And a table with no key
//! has no row to name in a lock.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::mvcc::row_locks::Acquired;
use crate::core::rql::row_lock::LockStrength;

/// How long one attempt asks for its rows before it gives them all back.
/// Less than `deadlock_timeout` (see the module comment).
const PATIENCE: Duration = Duration::from_millis(700);

/// How often a row that is not free is asked for again when no transaction's
/// end wakes the wait.
const POLL: Duration = Duration::from_millis(5);

/// A write of more rows than this is replayed as it was, without locks.
const MOST_ROWS: usize = 10_000;

/// The rows of one table to lock, by their row-lock keys
/// (`IdentifyingKey::row_key`). In key order, so that two such statements ask
/// in the same one.
#[derive(Debug, Default)]
pub(crate) struct Targets {
    table: String,
    keys: BTreeSet<Vec<u8>>,
    /// The row the last attempt waited for in vain.
    first: Option<Vec<u8>>,
}

/// What [`Targets::lock`] came to.
#[derive(Debug)]
pub(crate) enum Taken {
    /// Every row is locked. The ones not held before, for
    /// [`Targets::give_back`].
    Rows(Vec<Vec<u8>>),
    /// This transaction has one of them and did not end in time. Nothing
    /// taken here is held.
    Busy(TxId),
    /// The statement ends with this message: cancelled, or `lock_timeout`.
    Failed(String),
}

/// Keeps `keys`, the rows of `table` a joined write failed to write, for the
/// statement's next attempt.
pub(crate) fn note(table: &str, keys: &ahash::HashSet<Vec<u8>>) {
    if keys.is_empty() || keys.len() > MOST_ROWS {
        return;
    }
    crate::core::rql::conflict_wait::note_targets(Box::new(Targets {
        table: table.to_string(),
        keys: keys.iter().cloned().collect(),
        first: None,
    }));
}

/// The rows to lock before the next attempt of a statement whose transaction
/// is `tx`: those lost now and those lost before.
pub(crate) fn next(
    database: &Database,
    tx: TxId,
    before: Option<Box<Targets>>,
    lost: Option<Box<Targets>>,
) -> Option<Box<Targets>> {
    let Some(mut lost) = lost else { return before };
    if tx == crate::core::mvcc::transaction::FROZEN_TX
        || crate::core::rql::statement_snapshot::in_write_scope()
        || database.transactions.has_pinned_snapshot(database.row_locks.txn_of(tx))
    {
        return None;
    }
    if let Some(before) = before
        && before.table == lost.table
        && before.keys.len() + lost.keys.len() <= MOST_ROWS
    {
        lost.keys.extend(before.keys);
        lost.first = before.first;
    }
    Some(lost)
}

impl Targets {
    /// Locks every row for `tx`'s transaction, waiting [`PATIENCE`] in all
    /// for the ones other transactions hold or are writing.
    pub(crate) async fn lock(&mut self, database: &Database, tx: TxId) -> Taken {
        let mut held = GiveBack { database, table: &self.table, tx, keys: Vec::new() };
        let started = Instant::now();
        let limit = crate::core::cancel::lock_timeout().limit();
        let watch = database.transactions.watch_ends();
        let locks = &database.row_locks;
        // As in `executor::acquire_row_lock`: until it is retired, a snapshot
        // taken now still does not show what a transaction wrote.
        let live = |t: TxId| database.transactions.unfinished(t);
        let owner_live = |o: TxId| database.transactions.owner_live(o) || database.transactions.is_running(o);
        let mut order: Vec<Vec<u8>> = Vec::with_capacity(self.keys.len());
        order.extend(self.first.clone());
        order.extend(self.keys.iter().filter(|key| Some(*key) != self.first.as_ref()).cloned());
        for key in &order {
            let mut newly = !locks.holds(&self.table, key, tx);
            let asked = Instant::now();
            loop {
                let ended = watch.notified();
                tokio::pin!(ended);
                // Before the row is asked for, so an end in between wakes it.
                ended.as_mut().enable();
                let holder = match locks.acquire(&self.table, key, tx, LockStrength::Update, &live) {
                    Acquired::Held(holder) => holder,
                    Acquired::Yes => {
                        if std::mem::take(&mut newly) {
                            held.keys.push(key.clone());
                        }
                        // The lock is kept while a writer that marked the row
                        // before it ends: the next writer meets the lock, and
                        // this is how a writer that never pauses is passed.
                        match locks.row_writer_on(&self.table, key, tx, &owner_live) {
                            Some(writer) => writer,
                            None => break,
                        }
                    }
                };
                if let Some(reason) = crate::core::cancel::tripped() {
                    return Taken::Failed(reason.eval_error().as_str().to_string());
                }
                if limit.is_some_and(|limit| asked.elapsed() >= limit) {
                    return Taken::Failed(crate::core::mvcc::table_locks::LockError::Timeout.to_string());
                }
                if started.elapsed() >= PATIENCE {
                    drop(held);
                    self.first = Some(key.clone());
                    // A row's mark names its writer's owner; what ends is the
                    // transaction acting for it.
                    return Taken::Busy(locks.acting_for(holder, &live).unwrap_or(holder));
                }
                tokio::select! {
                    _ = &mut ended => {}
                    _ = tokio::time::sleep(POLL) => {}
                }
            }
        }
        Taken::Rows(std::mem::take(&mut held.keys))
    }

    /// Gives back `taken`, the locks [`Targets::lock`] took, after an attempt
    /// in a block that failed: the block goes on, and need not keep rows it
    /// did not write while it waits for another transaction.
    pub(crate) fn give_back(&self, database: &Database, taken: Vec<Vec<u8>>, tx: TxId) {
        drop(GiveBack { database, table: &self.table, tx, keys: taken });
    }
}

/// Gives the locks on `keys` back when dropped, so also when the wait for the
/// next one is.
struct GiveBack<'a> {
    database: &'a Database,
    table: &'a str,
    tx: TxId,
    keys: Vec<Vec<u8>>,
}

impl Drop for GiveBack<'_> {
    fn drop(&mut self) {
        for key in &self.keys {
            self.database.row_locks.release_row(self.table, key, self.tx);
        }
    }
}

/// Aborts an autocommit attempt that locked rows and was then dropped before
/// it ended (a cancelled task): nothing else ends an attempt that is not the
/// statement's first, and its locks would stay.
pub(crate) struct EndIfDropped<'a> {
    database: &'a Database,
    tx: TxId,
}

impl<'a> EndIfDropped<'a> {
    pub(crate) fn new(database: &'a Database, tx: TxId) -> Self {
        EndIfDropped { database, tx }
    }
}

impl Drop for EndIfDropped<'_> {
    fn drop(&mut self) {
        if self.database.transactions.outcome(self.tx) == crate::core::mvcc::TxOutcome::InProgress {
            self.database.abort_transaction(self.tx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn targets(keys: &[u8]) -> Targets {
        Targets { table: "lf".to_string(), keys: keys.iter().map(|k| vec![*k]).collect(), first: None }
    }

    async fn db() -> rclite::Arc<Database> {
        crate::replication::test_support::in_memory_database().await
    }

    fn holder_of(db: &Database, key: u8, asker: TxId) -> Option<TxId> {
        let live = |t: TxId| db.transactions.unfinished(t);
        db.row_locks.conflict("lf", &[key], asker, LockStrength::Update, &live)
    }

    /// Mutation: `Busy` without giving back: the holder's next row is locked.
    #[tokio::test]
    async fn rows_not_all_given_are_given_back_and_the_missing_one_is_asked_first() {
        let db = db().await;
        let (me, other) = (db.transactions.begin(), db.transactions.begin());
        let live = |t: TxId| db.transactions.unfinished(t);
        assert_eq!(db.row_locks.acquire("lf", &[2], other, LockStrength::Update, &live), Acquired::Yes);
        let mut targets = targets(&[1, 2, 3]);
        let taken = targets.lock(&db, me).await;
        assert!(matches!(taken, Taken::Busy(holder) if holder == other), "{taken:?}");
        assert_eq!(holder_of(&db, 1, other), None, "a row was kept while its holder is waited for");
        assert_eq!(targets.first, Some(vec![2]));
        db.abort_transaction(other);
        let taken = targets.lock(&db, me).await;
        assert!(matches!(&taken, Taken::Rows(rows) if *rows == [vec![2], vec![1], vec![3]]), "{taken:?}");
        let other = db.transactions.begin();
        assert_eq!(holder_of(&db, 3, other), Some(me));
        db.abort_transaction(me);
        assert_eq!(holder_of(&db, 3, other), None);
        db.abort_transaction(other);
    }

    /// A row the block had locked before stays locked.
    #[tokio::test]
    async fn only_what_was_taken_here_is_given_back() {
        let db = db().await;
        let (me, other) = (db.transactions.begin(), db.transactions.begin());
        let live = |t: TxId| db.transactions.unfinished(t);
        assert_eq!(db.row_locks.acquire("lf", &[1], me, LockStrength::Update, &live), Acquired::Yes);
        let mut targets = targets(&[1, 2]);
        let Taken::Rows(rows) = targets.lock(&db, me).await else { panic!("free rows were not given") };
        assert_eq!(rows, [vec![2]]);
        targets.give_back(&db, rows, me);
        assert_eq!(holder_of(&db, 1, other), Some(me));
        assert_eq!(holder_of(&db, 2, other), None);
        db.abort_transaction(me);
        db.abort_transaction(other);
    }

    /// A writer that marked the row before the lock came is waited for, and
    /// the lock is kept meanwhile.
    #[tokio::test]
    async fn a_writer_already_at_the_row_is_waited_for() {
        let db = db().await;
        let (me, writer) = (db.transactions.begin(), db.transactions.begin());
        let live = |t: TxId| db.transactions.unfinished(t);
        assert!(db.row_locks.mark_row_writes("lf", &[&[1u8][..]], writer, &live).is_ok());
        let ends = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(holder_of(&db, 1, writer), Some(me), "the place in front of the next writer was lost");
            db.commit_transaction(writer);
        };
        let mut targets = targets(&[1]);
        let (taken, ()) = tokio::join!(targets.lock(&db, me), ends);
        assert!(matches!(taken, Taken::Rows(_)), "{taken:?}");
        assert!(!db.transactions.unfinished(writer));
        db.abort_transaction(me);
    }

    #[tokio::test]
    async fn rows_lost_later_join_those_lost_before() {
        let db = db().await;
        let tx = db.transactions.begin();
        let next = next(&db, tx, Some(Box::new(targets(&[1, 3]))), Some(Box::new(targets(&[2])))).expect("rows");
        assert_eq!(next.keys.iter().map(|k| k[0]).collect::<Vec<_>>(), [1, 2, 3]);
        db.transactions.pin_snapshot(tx);
        assert!(super::next(&db, tx, None, Some(next)).is_none(), "locked under a pinned snapshot");
        db.abort_transaction(tx);
    }
}
