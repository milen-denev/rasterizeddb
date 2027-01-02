//! Conflict retries as real waits (slice B6, finding L1;
//! docs/persistent-indexes.md §7 "As built (B6)").
//!
//! A write that meets another transaction's unfinished work (a version it
//! retired, `Table::check_write_conflict`; a key it is writing, the in-flight
//! UNIQUE checks) fails with the `[retryable]` marker, having applied nothing,
//! and the three retry sites replay it: the autocommit loop
//! (`execute_with_sync`), the block loop (`execute_in_txn`) and a multi-row
//! insert's per-tuple loop (`insert_values_batch`). Each used to sleep blind
//! between attempts, outside the wait-for graph, so a cycle through a retry
//! and a table or row lock was invisible: in V10 case 9 the autocommit writer
//! spun out its budget and got 40001 while the block's CREATE INDEX waited on
//! its ROW EXCLUSIVE.
//!
//! Now the failing check names the transaction it met (the **blocker**)
//! through a task-local side channel ([`note_blocker`], read back by
//! [`capture`]; never parsed out of the message), and the retry waits on that
//! transaction as PostgreSQL's `XactLockTableWait` does:
//! - woken when it ends (`TransactionManager::watch_ends`), then replayed;
//! - with a wait-for edge to the blocker's owner once the wait has lasted
//!   `deadlock_timeout`, checked on every poll (`RowLocks::
//!   conflict_deadlock_victim`), so a cycle through it and a table or row
//!   lock ends in one 40P01, to the victim the owner-first rule picks;
//! - ended by cancellation (57014) and by the session's `lock_timeout`
//!   (55P03), as any lock wait.
//!
//! **A wait lasts as long as its blocker** (2026-11-09), as PostgreSQL's
//! does: bounded only by `lock_timeout` (55P03), `statement_timeout` and
//! cancellation (57014), and the deadlock check. It used to be bounded by a
//! 1.5 s budget, after which the conflict was reported (40001): under READ
//! COMMITTED, where PostgreSQL waits and proceeds, any transaction holding a
//! row longer than that failed its waiters. A client that waits on itself
//! (a block it will only commit after this statement returns) hangs, as it
//! does on PostgreSQL; `lock_timeout` is its way out
//! (`write_conflicts::a_conflict_inside_an_explicit_block_is_reported`).
//! [`CONFLICT_WAIT_BUDGET`] now bounds only the replays that waited for
//! nothing, with the retry sites' `MAX_CONFLICT_RETRIES`: a blocker that had already ended
//! (a `REPEATABLE READ` block replaying against a committed version, which
//! conflicts again and reports 40001), or a conflict that named none, which
//! falls back to the blind back-off.

use std::cell::Cell;
use std::future::Future;
use std::time::{Duration, Instant};

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::rql::lock_first::Targets;

/// How long a statement's blind replays (no live blocker to wait on) may go
/// on, from its first conflict: twelve doublings capped at 250 ms.
pub(crate) const CONFLICT_WAIT_BUDGET: Duration = Duration::from_millis(1500);

/// How often a wait re-checks its blocker, cancellation and the graph when
/// no transaction end wakes it.
const POLL: Duration = Duration::from_millis(5);

/// The retry sites, indexing `RowLocks::conflict_waits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Site {
    /// `execute_with_sync`'s autocommit loop.
    Autocommit = 0,
    /// `execute_in_txn`'s block loop.
    Block = 1,
    /// `insert_values_batch`'s per-tuple loop.
    Batch = 2,
}

/// What one attempt noted for its retry site.
struct Noted {
    blocker: Cell<TxId>,
    /// The rows a joined write lost ([`note_targets`]).
    targets: Cell<Option<Box<Targets>>>,
}

tokio::task_local! {
    static NOTED: Noted;
}

/// Records the transaction a write conflict met: the `xmax` of the version it
/// could not retire, or the creator of a key in flight. A no-op outside a
/// [`capture`]. Nothing in a statement spawns a task (`owner` module), so the
/// write paths run in the capturing task.
pub(crate) fn note_blocker(tx: TxId) {
    if tx == NO_TX || tx == FROZEN_TX {
        return;
    }
    let _ = NOTED.try_with(|noted| noted.blocker.set(tx));
}

/// Records the rows a joined write failed to write, for the retry site to
/// lock before the next attempt (`lock_first`). A no-op outside a
/// [`capture`].
pub(crate) fn note_targets(targets: Box<Targets>) {
    let _ = NOTED.try_with(|noted| noted.targets.set(Some(targets)));
}

/// What an attempt's conflict met, as [`capture`] read it.
#[derive(Default)]
pub(crate) struct Met {
    /// The last blocker noted.
    pub blocker: Option<TxId>,
    /// The rows a joined write lost, to lock before the next attempt.
    pub targets: Option<Box<Targets>>,
}

/// Runs `fut` (one attempt), returning its output and what was noted inside
/// it. The last blocker is noted in an enclosing capture too, so a retry
/// site further out (a block loop around a batch whose tuple gave up) still
/// knows whom the conflict was with. The rows to lock are not: they are the
/// statement's that lost them.
pub(crate) async fn capture<F: Future>(fut: F) -> (F::Output, Met) {
    let (out, met) = NOTED
        .scope(Noted { blocker: Cell::new(NO_TX), targets: Cell::new(None) }, async {
            let out = fut.await;
            let met = NOTED.with(|noted| {
                let blocker = noted.blocker.get();
                Met { blocker: (blocker != NO_TX).then_some(blocker), targets: noted.targets.take() }
            });
            (out, met)
        })
        .await;
    if let Some(b) = met.blocker {
        note_blocker(b);
    }
    (out, met)
}

/// What a retry site does after a conflict, as [`Pacing::pause`] decides.
#[derive(Debug)]
pub(crate) enum Pause {
    /// Replay the statement (or tuple) now.
    Retry,
    /// Report the conflict: the budget or the replay count ran out.
    GiveUp,
    /// Fail with this message instead: a deadlock (40P01), cancellation
    /// (57014) or `lock_timeout` (55P03).
    Fail(String),
}

/// One retry site's pacing across a statement's attempts.
pub(crate) struct Pacing {
    site: Site,
    /// When the first conflict was met: the budget and `deadlock_timeout`
    /// are measured from it.
    since: Option<Instant>,
    /// Replays not preceded by a wait on a live blocker.
    blind: usize,
    /// The blocker that had already ended when the last blind replay met it.
    ended: Option<TxId>,
    /// Races in a row lost to one finished writer after another.
    lost: usize,
    /// The replays lock the rows they lost first ([`Pacing::locks_first`]).
    locks_first: bool,
    /// The blocker that had given marks back when this last tried again for
    /// it, and how often it had (`RowLocks::gave_back`).
    gave_back: Option<(TxId, u64)>,
}

/// How many races in a row an autocommit write may lose before it is refused.
/// Far more than chance gives a write that can win; but one that works its
/// values out under a snapshot of its own never wins beside a writer that
/// does not pause, and without a bound its statement never ended. (A joined
/// write locks the rows it lost, `lock_first`, and wins; one on a table with
/// no key, or with a value from an uncorrelated subquery, does not.)
const LOST_RACES: usize = 200;

impl Pacing {
    pub(crate) fn new(site: Site) -> Pacing {
        Pacing { site, since: None, blind: 0, ended: None, lost: 0, locks_first: false, gave_back: None }
    }

    /// The statement's snapshot is not fixed and its next attempts lock the
    /// rows they lost: a race lost to another writer than last time is a new
    /// one in a block too.
    pub(crate) fn locks_first(&mut self) {
        self.locks_first = true;
    }

    /// After a conflict that `waiter` (an owner id: a block's root, an
    /// autocommit statement's O) met with `blocker`: waits for the blocker
    /// to end, or backs off blind when there is none to wait for, and says
    /// what to do next. `max_blind` bounds the replays that waited for
    /// nothing.
    pub(crate) async fn pause(
        &mut self,
        database: &Database,
        waiter: TxId,
        blocker: Option<TxId>,
        max_blind: usize,
    ) -> Pause {
        let since = *self.since.get_or_insert_with(Instant::now);
        let transactions = &database.transactions;
        // Until the blocker is retired (`TransactionManager::unfinished`):
        // a replay inside its commit's window reads at a snapshot that still
        // cannot see the commit, meets the same version, and the replays ran
        // out at once with 40001 (`row_lock_handover_tests`).
        let live = |tx: TxId| transactions.unfinished(tx);
        // A blocker of the waiter's own family (a savepoint's key in flight,
        // met by a later savepoint of the same block) never ends while the
        // waiter waits.
        let blocker = blocker.filter(|b| database.row_locks.owner_of(*b) != waiter);
        match blocker {
            // As PostgreSQL's `XactLockTableWait`: for as long as the blocker
            // lives, bounded only by `lock_timeout`, `statement_timeout`,
            // cancellation and the deadlock detector. A fixed budget turned
            // every wait past it into 40001 under READ COMMITTED, where
            // PostgreSQL waits and proceeds.
            // A wait that ended with its blocker starts the budget and the
            // blind count again: the replay after it is a new race, and a
            // writer that slipped in and finished meanwhile is not the old
            // conflict running long. Counted from the first conflict, every
            // waiter behind a holder kept for more than the budget failed
            // its next blind replay at once (40001 under READ COMMITTED with
            // three or more writers on one row; pms's case loads).
            Some(blocker) if live(blocker) => {
                let pause = wait_for(database, self.site, waiter, blocker, since, &mut self.gave_back).await;
                if matches!(pause, Pause::Retry) {
                    self.since = None;
                    self.blind = 0;
                }
                pause
            }
            known => {
                // Another writer than last time took the row and finished: a
                // new race lost, not the old conflict still standing. Counted
                // together, twelve lost in a row refused an autocommit write
                // to a contended row that PostgreSQL makes (734 of 800
                // `ON CONFLICT DO UPDATE` answered on a loaded server). Not
                // in a block, whose snapshot may be fixed: there every
                // replay meets a newer winner and none can succeed.
                if (self.site == Site::Autocommit || self.locks_first) && known.is_some() && known != self.ended && self.lost < LOST_RACES {
                    self.lost += 1;
                    self.ended = known;
                    self.blind = 0;
                    self.since = None;
                    if let Some(reason) = crate::core::cancel::tripped() {
                        return Pause::Fail(reason.eval_error().as_str().to_string());
                    }
                    tokio::task::yield_now().await;
                    return Pause::Retry;
                }
                self.blind += 1;
                if self.blind > max_blind || since.elapsed() >= CONFLICT_WAIT_BUDGET {
                    return Pause::GiveUp;
                }
                // A blocker that has already ended: the replay can run now.
                // None named: the old blind back-off.
                if known.is_none() {
                    tokio::time::sleep(blind_backoff(self.blind)).await;
                }
                Pause::Retry
            }
        }
    }
}

/// The blind back-off before replay `n`: doubling, capped per sleep.
fn blind_backoff(n: usize) -> Duration {
    Duration::from_millis((1u64 << n.min(8)).min(250))
}

/// Waits for `blocker` to end, or to give back what it had marked: see the
/// module comment.
async fn wait_for(
    database: &Database,
    site: Site,
    waiter: TxId,
    blocker: TxId,
    since: Instant,
    gave_back: &mut Option<(TxId, u64)>,
) -> Pause {
    wait_between(&database.transactions, &database.row_locks, site, waiter, blocker, since, Some(gave_back)).await
}

/// Waits until `blocker` has ended for a write of `tx` that cannot be run
/// again, a load, and so waits where it met it: as the retry sites do, or the
/// message it fails with.
#[cfg(feature = "columnar")]
pub(crate) async fn wait_out(
    transactions: &crate::core::mvcc::TransactionManager,
    tx: TxId,
    blocker: TxId,
) -> Result<(), String> {
    let Some(row_locks) = transactions.row_locks() else {
        return Err(format!("transaction {blocker} cannot be waited for"));
    };
    let waiter = row_locks.owner_of(tx);
    match wait_between(transactions, &row_locks, Site::Batch, waiter, blocker, Instant::now(), None).await {
        Pause::Fail(message) => Err(message),
        Pause::Retry | Pause::GiveUp => Ok(()),
    }
}

/// [`wait_for`], of the two it needs.
async fn wait_between(
    transactions: &crate::core::mvcc::TransactionManager,
    row_locks: &crate::core::mvcc::row_locks::RowLocks,
    site: Site,
    waiter: TxId,
    blocker: TxId,
    since: Instant,
    mut gave_back: Option<&mut Option<(TxId, u64)>>,
) -> Pause {
    // As in `Pacing::pause`. `watch_ends` is signalled after retirement
    // (`TransactionManager::commit`), so the wait wakes when this changes.
    let live = |tx: TxId| transactions.unfinished(tx);
    // One from before this start that has not ended is a prepared one, which
    // ends when its coordinator says so: a step that waits only briefly
    // (`cancel::locks_at_most`) does not begin to. The start of a server and
    // the end of each statement have such steps.
    if crate::core::cancel::locks_most().is_some() && blocker < transactions.opened_at() && live(blocker) {
        return Pause::Fail(format!(
            "canceling statement due to lock timeout (waiting for transaction {blocker})"
        ));
    }
    row_locks.conflict_waits.waits[site as usize].fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    let started = Instant::now();
    let lock_timeout = crate::core::cancel::lock_timeout();
    let watch = transactions.watch_ends();
    // The edge goes when the wait does, however it ends.
    let _edge = row_locks.waiting_guard(waiter);
    let mut log = crate::core::mvcc::row_locks::WaitLog::new(row_locks, waiter, "(a version it writes)", "write conflict");
    loop {
        let notified = watch.notified();
        tokio::pin!(notified);
        // Enabled before the blocker is checked, so an end between the check
        // and the await still wakes this wait.
        notified.as_mut().enable();
        if !live(blocker) {
            row_locks.conflict_waits.woken[site as usize].fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            return Pause::Retry;
        }
        // The mark that was met may be gone, and its writer waiting for this
        // one (40P01). Once for each time it gave marks back.
        if let Some(tried) = gave_back.as_deref_mut() {
            let met = (blocker, row_locks.gave_back(blocker));
            if met.1 > 0 && *tried != Some(met) {
                *tried = Some(met);
                return Pause::Retry;
            }
        }
        if let Some(reason) = crate::core::cancel::tripped() {
            return Pause::Fail(reason.eval_error().as_str().to_string());
        }
        if let Some(limit) = lock_timeout.limit()
            && started.elapsed() >= limit
        {
            return Pause::Fail(format!(
                "canceling statement due to lock timeout (waiting for transaction {blocker})"
            ));
        }
        log.check(|| smallvec::smallvec![blocker]);
        if since.elapsed() >= crate::core::mvcc::row_locks::DEADLOCK_TIMEOUT {
            row_locks.set_waiting(waiter, &[blocker]);
            if row_locks.conflict_deadlock_victim(waiter, &live) {
                return Pause::Fail(format!(
                    "deadlock detected: transaction {waiter} waits for transaction {blocker}, \
                     which is waiting, through a cycle, for transaction {waiter}"
                ));
            }
        }
        tokio::select! {
            _ = &mut notified => {}
            _ = tokio::time::sleep(POLL) => {}
        }
    }
}

#[cfg(test)]
#[path = "conflict_wait_tests.rs"]
mod tests;
