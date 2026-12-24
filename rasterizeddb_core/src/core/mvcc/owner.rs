//! Lock owners: who a statement's table locks belong to
//! (docs/persistent-indexes.md §7 Owner; slice B2).
//!
//! # One owner per statement
//!
//! Every statement and every block has exactly one lock owner, from its first
//! lock to its last durability step:
//! - a block's owner is its root transaction ([`LockOwner::block`]);
//! - an autocommit statement's is **O**, its first attempt's transaction
//!   (slice B8b; [`claim_attempt`]), begun before its first lock. A later
//!   conflict-retry attempt runs under an id of its own, aliased to O
//!   (`RowLocks::owner_alias`), so the statement's table locks and its node in
//!   the wait-for graph survive its retries. A `WITH` statement's own
//!   transaction *is* O ([`adopt_transaction`]; Q1);
//! - replication apply, login role lookups, the importer and the native
//!   protocol run under named owners ([`OwnerKind`]), never under `FROZEN_TX`,
//!   which [`LockOwner`] cannot be built from: its constructors refuse it,
//!   and nothing converts a bare id.
//!
//! ```compile_fail
//! use rasterizeddb_core::core::mvcc::owner::LockOwner;
//! let owner: LockOwner = 1u64.into();
//! ```
//!
//! The owner is carried in a task-local [`OwnerScope`], so every
//! sub-execution of a statement (CTE and derived-table bodies, catalog
//! relations and their `DROP`, subqueries, `RETURNING` bodies, `ON CONFLICT`'s
//! update, foreign-key checks and cascades, a multi-row insert's tuples, JSON
//! shadow DDL) finds the statement's owner however its call reached it. A
//! nested entry point (`execute`, `execute_in_txn`) joins the scope it finds
//! instead of opening another: two owners in one task deadlock with
//! themselves where no graph can see it (§7). Nothing in a statement spawns a
//! task, so the scope reaches every piece of it.
//!
//! # Lazily minted
//!
//! An autocommit scope begins O the first time something asks for the owner
//! ([`ensure`]): the executor's attempt loop, and from B3b every table lookup.
//! A statement that never reaches the engine (`SET`, `SHOW`, `BEGIN`) costs no
//! id. O is begun before the first attempt, so it is older than every attempt
//! id the statement uses, and the graph ages the statement by it.
//!
//! # O is the first attempt (slice B8b)
//!
//! O is begun as an ordinary autocommit transaction, and the first attempt
//! of the statement's attempt loop runs as it ([`claim_attempt`]): one id
//! per statement, not two. So O's *transaction* can end before its *scope*
//! does: a conflict aborts attempt 1 and the statement retries under a fresh
//! id aliased to O, still holding O's table locks; a failed statement aborts
//! it and then reports. Whatever asks whether an owner can still hold or
//! wait must therefore not read O's outcome alone: before O's transaction is
//! aborted while its scope goes on, the scope registers it ([`outlive`],
//! `TransactionManager::owner_outlives`), and the lock manager's prune and
//! the wait-for graph ask `TransactionManager::outlives` first. A scope that
//! acts for O again after O's transaction committed registers it then
//! ([`ensure`]). The scope's end releases O's locks and only then
//! unregisters it.
//!
//! An O that no attempt claimed (a statement that took locks but ran no
//! attempt loop) wrote nothing and is committed by the scope's end, as
//! before. A claimed O the statement never ended (its future dropped
//! mid-attempt) is aborted by the scope's end.
//!
//! # Released by space
//!
//! A transaction's end releases its row and referenced-key locks only
//! (`RowLocks::release_rows`). The owner's table locks are released when its
//! scope ends ([`statement`]'s guard), or for a block when the session's
//! block ends, after the last durability step in both cases (finding L4), on
//! every exit path: success, error, cancellation, a departed client, a panic
//! unwinding, the future being dropped.
//!
//! # Representation
//!
//! O is a `TxId` per autocommit statement, as §7 decides; since B8b it is
//! the first attempt's (Q4's alternative, taken after B8's perf gate found
//! the second id the largest single cost). Standalone owners that never
//! write (a bare `VACUUM`'s per-table owner, tests) still come from
//! [`TransactionManager::begin_owner`].

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use super::TxId;
use super::row_locks::RowLocks;
pub use super::table_locks::LockOwner;
use super::transaction::TransactionManager;

/// Who an owner acts for. Diagnostic, and what the tests pin: no path runs
/// under `FROZEN_TX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OwnerKind {
    /// An autocommit statement's O, from the wire or from `execute`.
    Statement,
    /// A `BEGIN` block: its root transaction.
    Block,
    /// A replication apply's transaction.
    Replication,
    /// Login role lookups and the role catalogue's bootstrap.
    Auth,
    /// `IMPORT … FROM POSTGRES`: its DDL statements and batch transactions.
    Importer,
    /// The native protocol's statements.
    Native,
}

/// A resolved owner and what it acts for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatementOwner {
    pub owner: LockOwner,
    pub kind: OwnerKind,
}

/// One statement's (or one block statement's) owner, held in the task-local.
///
/// Dropping an autocommit scope ends it: what O holds is released, then O is
/// ended unless the statement adopted it as its transaction (which it ended
/// itself). The task-local future drops its value when it is dropped, which
/// is right after the statement's future completes, or when it is dropped
/// unfinished (a cancelled task) or unwound through (a panic): every way out.
pub struct OwnerScope {
    kind: OwnerKind,
    /// A block's root or a named transaction's id: nothing to mint or end.
    fixed: Option<LockOwner>,
    /// O, once something asked for it.
    minted: OnceLock<LockOwner>,
    /// O's transaction was taken by the statement: adopted as a `WITH`
    /// statement's ([`adopt_transaction`]) or claimed by the attempt loop
    /// ([`claim_attempt`]). Its outcome is the statement's to decide.
    taken: AtomicBool,
    /// Taken by [`adopt_transaction`]: the scope's end only releases it.
    adopted: AtomicBool,
    /// The attempt that claimed O has ended (committed or aborted), so a
    /// later ask for the owner acts for an ended transaction ([`ensure`]).
    ended: AtomicBool,
    /// O is registered with `TransactionManager::owner_outlives`.
    outlived: AtomicBool,
    transactions: Arc<TransactionManager>,
    /// Set for an autocommit scope, which releases O when it ends.
    row_locks: Option<Arc<RowLocks>>,
}

impl Drop for OwnerScope {
    fn drop(&mut self) {
        let Some(row_locks) = &self.row_locks else {
            return;
        };
        let Some(owner) = self.minted.get().copied() else {
            return;
        };
        let id = owner.id();
        if !self.taken.load(Ordering::Acquire) {
            // No attempt ran as O: it only held locks, and wrote nothing.
            row_locks.release_owner(owner);
            self.transactions.end_owner(id);
        } else {
            // `ended` is set by the attempt loop once it has decided O's end,
            // with no await before the commit or abort it then makes; unset,
            // the outcome says whether the attempt ever ended.
            if !self.adopted.load(Ordering::Acquire)
                && !self.ended.load(Ordering::Acquire)
                && self.transactions.outcome(id) == super::TxOutcome::InProgress
            {
                // The attempt running as O never ended: the statement's
                // future was dropped mid-attempt. Its writes must not stand.
                self.transactions.abort(id);
            }
            row_locks.release_owner(owner);
        }
        // After the release: until then O's locks are held, and must read as
        // a live owner's.
        if self.outlived.load(Ordering::Acquire) {
            self.transactions.owner_released(id);
        }
    }
}

impl OwnerScope {
    fn resolved(&self) -> Option<LockOwner> {
        self.fixed.or_else(|| self.minted.get().copied())
    }

    fn mint(&self) -> LockOwner {
        *self.minted.get_or_init(|| {
            let owner = LockOwner::autocommit(self.transactions.begin_autocommit())
                .expect("a begun id is a real transaction");
            // For a wait on an advisory lock the session holds.
            crate::core::cancel::note_owner(owner.id());
            owner
        })
    }

    fn ensure(&self) -> LockOwner {
        if let Some(owner) = self.fixed {
            return owner;
        }
        let owner = self.mint();
        // Acting for O after its attempt ended (a later statement of the same
        // scope, a lookup after the commit): O must read live from here on.
        if self.ended.load(Ordering::Acquire) {
            self.register_outliving(owner);
        }
        owner
    }

    fn register_outliving(&self, owner: LockOwner) {
        if !self.outlived.swap(true, Ordering::AcqRel) {
            self.transactions.owner_outlives(owner.id());
        }
    }

    /// Takes O's transaction for the statement, once per scope.
    fn take(&self, adopt: bool) -> Option<TxId> {
        if self.fixed.is_some() || self.row_locks.is_none() {
            return None;
        }
        if self.taken.swap(true, Ordering::AcqRel) {
            return None;
        }
        if adopt {
            self.adopted.store(true, Ordering::Release);
        }
        Some(self.mint().id())
    }
}

tokio::task_local! {
    /// `None` inside [`apart`]: no scope, whatever is around it.
    static SCOPE: Option<OwnerScope>;
}

/// `f` of the scope the caller runs in; `None` outside every one.
fn with_scope<R>(f: impl FnOnce(&OwnerScope) -> R) -> Option<R> {
    SCOPE.try_with(|scope| scope.as_ref().map(f)).ok().flatten()
}

/// Runs `fut` outside the owner scope around it, for a session of the
/// server's own that commits its work beside the statement it runs in (a
/// partition made for a row, `declared_partition_statements::analytics`):
/// its statements get owners of their own, so its locks go at its own
/// `COMMIT`. Joined to the statement's owner, they were held to the end of
/// the statement, or of its block. The caller tells the wait-for graph that
/// the statement waits for it (`RowLocks::set_waiting`).
pub fn apart<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    SCOPE.scope(None, fut)
}

/// Whether the caller runs inside an owner scope.
pub fn in_scope() -> bool {
    with_scope(|_| ()).is_some()
}

/// Whether the caller runs inside an owner scope of the database whose
/// transactions `transactions` are: an owner is one database's transaction,
/// so a sub-execution against another database never joins it.
fn in_scope_of(transactions: &Arc<TransactionManager>) -> bool {
    with_scope(|scope| Arc::ptr_eq(&scope.transactions, transactions)).unwrap_or(false)
}

/// The scope's owner if it has one already; `None` outside a scope or before
/// a lazy one is minted. Never mints.
pub fn current() -> Option<StatementOwner> {
    with_scope(|scope| {
        scope.resolved().map(|owner| StatementOwner {
            owner,
            kind: scope.kind,
        })
    })
    .flatten()
}

/// The family a write in this task belongs to, for the database whose
/// transactions `transactions` are: the scope's owner id (a block's root, a
/// statement's O, a named owner), whose lock-owner record keeps the family's
/// write tickets (docs/persistent-indexes.md §2 Ticket ownership). `None`
/// outside a scope of that database, or before a lazy scope minted O (a
/// table is always looked up, and O minted, before it is written). Never
/// mints. One task-local read.
#[inline]
pub fn family_for(transactions: &TransactionManager) -> Option<TxId> {
    with_scope(|scope| {
        if std::ptr::eq(Arc::as_ptr(&scope.transactions), transactions) {
            scope.resolved().map(|o| o.id())
        } else {
            None
        }
    })
    .flatten()
}

/// The scope's owner, beginning O now if this is an autocommit scope that has
/// none yet. `None` only outside every scope.
pub fn ensure() -> Option<StatementOwner> {
    with_scope(|scope| StatementOwner {
        owner: scope.ensure(),
        kind: scope.kind,
    })
}

/// Makes `tx`, a block an autocommit statement opened for the statements it
/// runs, act for that statement's O until O is released: the statement's
/// table locks are O's and its row waits were `tx`'s, two nodes of the
/// wait-for graph with nothing between them, so a cycle through both was
/// never found and hung for ever. A no-op in a client's block, whose
/// transaction is its owner.
pub fn adopt_block(row_locks: &RowLocks, tx: TxId) {
    if with_scope(|scope| scope.row_locks.is_some()).unwrap_or(false)
        && let Some(o) = ensure()
    {
        // `RowLocks::release_owner` ends the alias.
        std::mem::forget(row_locks.owner_alias(tx, o.owner));
    }
}

/// Between two transactions of one statement (a `DO` block's `COMMIT`): what
/// the ended one locked as O goes, as at the end of any transaction. A no-op
/// unless O only holds locks ([`adopt_block`]).
pub fn release_between(row_locks: &RowLocks) {
    let _ = with_scope(|scope| {
        if scope.row_locks.is_some()
            && !scope.taken.load(Ordering::Acquire)
            && let Some(o) = scope.minted.get().copied()
        {
            row_locks.release_owner(o);
        }
    });
}

/// Takes O as the statement's own transaction, for a `WITH` statement whose
/// CTE bodies and outer statement share one (Q1: the `WITH` transaction is
/// O, never a second owner), beginning it if nothing asked for it yet. The
/// statement ends it; the scope's end only releases its locks. `None` when
/// the scope is not an autocommit one or O's transaction was already taken;
/// the caller then begins its own transaction and aliases it to [`ensure`]'s
/// owner.
pub fn adopt_transaction() -> Option<TxId> {
    with_scope(|scope| scope.take(true)).flatten()
}

/// The transaction the attempt loop's first attempt runs as: O itself
/// (slice B8b), begun now if nothing asked for it yet, so an autocommit
/// statement costs one id. `None` outside an autocommit scope, or when O's
/// transaction was already taken (a nested statement's loop, a second
/// statement of the scope, an adopted `WITH` transaction): that loop begins
/// its attempts under ids of their own and aliases them to O.
///
/// The loop ends the claimed transaction itself, and calls [`outlive`]
/// before it aborts it and [`attempt_ended`] once it is done with it.
pub fn claim_attempt() -> Option<TxId> {
    with_scope(|scope| scope.take(false)).flatten()
}

/// Called before the attempt loop aborts `tx`: when `tx` is the scope's O
/// (the claimed first attempt), registers O as live past its transaction
/// (`TransactionManager::owner_outlives`), so neither a blocked lock
/// request (the prune of an aborted holder) nor the wait-for graph takes the
/// still-running statement's locks or node for a dead one. A no-op for any
/// other id.
pub fn outlive(tx: TxId) {
    let _ = with_scope(|scope| {
        if scope.fixed.is_none()
            && !scope.adopted.load(Ordering::Acquire)
            && let Some(owner) = scope.minted.get().copied()
            && owner.id() == tx
        {
            scope.ended.store(true, Ordering::Release);
            scope.register_outliving(owner);
        }
    });
}

/// [`outlive`] for a statement the wire replays whole after aborting its
/// transaction (a CTE- or derived-fed write's 40001): `tx` may be the scope's
/// O adopted as that transaction ([`adopt_transaction`]), which [`outlive`]
/// leaves alone because an adopted O normally ends with its statement. The
/// replay then acts for O through an alias of its own transaction, as a
/// later attempt of the autocommit loop does, so O must stay live. A no-op
/// for any other id.
pub fn outlive_adopted(tx: TxId) {
    let _ = with_scope(|scope| {
        if scope.fixed.is_none()
            && let Some(owner) = scope.minted.get().copied()
            && owner.id() == tx
        {
            scope.ended.store(true, Ordering::Release);
            scope.register_outliving(owner);
        }
    });
}

/// Called once the attempt loop has decided `tx`'s end, with no await
/// between this and the commit or abort: when `tx` is the scope's O, a later
/// ask for the owner registers O then ([`ensure`]), and the scope's end
/// knows the attempt was ended. One atomic store, so the committing path
/// registers nothing.
pub fn attempt_ended(tx: TxId) {
    let _ = with_scope(|scope| {
        if scope.fixed.is_none() && scope.minted.get().is_some_and(|o| o.id() == tx) {
            scope.ended.store(true, Ordering::Release);
        }
    });
}

/// Runs `fut` as one autocommit statement of `kind`: under the scope already
/// in place if there is one (a sub-execution joins its statement's owner),
/// otherwise under a new scope whose O is begun lazily and ended, its locks
/// released, when the returned future completes or is dropped.
///
/// Not an `async fn`, so `fut` is stored once, not once as an argument and
/// again inside the scope: the statement futures it wraps are the largest in
/// the process. Whether a scope is in place is decided when this is called,
/// which is where it is awaited.
pub fn statement<F: Future>(
    transactions: &Arc<TransactionManager>,
    row_locks: &Arc<RowLocks>,
    kind: OwnerKind,
    fut: F,
) -> impl Future<Output = F::Output> {
    if in_scope_of(transactions) {
        return futures::future::Either::Left(fut);
    }
    futures::future::Either::Right(SCOPE.scope(
        Some(OwnerScope {
            kind,
            fixed: None,
            minted: OnceLock::new(),
            taken: AtomicBool::new(false),
            adopted: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            outlived: AtomicBool::new(false),
            transactions: transactions.clone(),
            row_locks: Some(row_locks.clone()),
        }),
        fut,
    ))
}

/// Runs `fut` under `root`'s owner (a block, or a named internal transaction
/// such as a replication apply or an import batch), unless a scope is already
/// in place. Nothing is released when `fut` ends: the transaction outlives
/// the statement, and whoever ends it releases its owner
/// ([`OwnerRelease`]). `FROZEN_TX` has no owner and runs unscoped. Not an
/// `async fn`, for [`statement`]'s reason.
pub fn under<F: Future>(
    transactions: &Arc<TransactionManager>,
    root: TxId,
    kind: OwnerKind,
    fut: F,
) -> impl Future<Output = F::Output> {
    let owner = LockOwner::block(transactions.top_level(root));
    if let Some(owner) = owner {
        crate::core::cancel::note_block(owner.id());
    }
    match owner {
        Some(owner) if !in_scope_of(transactions) => futures::future::Either::Right(SCOPE.scope(
            Some(OwnerScope {
                kind,
                fixed: Some(owner),
                minted: OnceLock::new(),
                taken: AtomicBool::new(false),
                adopted: AtomicBool::new(false),
                ended: AtomicBool::new(false),
                outlived: AtomicBool::new(false),
                transactions: transactions.clone(),
                row_locks: None,
            }),
            fut,
        )),
        _ => futures::future::Either::Left(fut),
    }
}

/// Releases a block's (or named transaction's) owner when dropped, or
/// earlier through [`OwnerRelease::release`]: after the transaction's last
/// durability step and before its outcome is reported, on every exit path.
pub struct OwnerRelease {
    row_locks: Arc<RowLocks>,
    owner: Option<LockOwner>,
}

impl OwnerRelease {
    pub fn new(row_locks: &Arc<RowLocks>, owner: LockOwner) -> OwnerRelease {
        OwnerRelease {
            row_locks: row_locks.clone(),
            owner: Some(owner),
        }
    }

    /// For a transaction's root id; holds nothing for `FROZEN_TX` or `NO_TX`.
    pub fn for_root(row_locks: &Arc<RowLocks>, root: TxId) -> OwnerRelease {
        OwnerRelease {
            row_locks: row_locks.clone(),
            owner: LockOwner::block(root),
        }
    }

    pub fn owner(&self) -> Option<LockOwner> {
        self.owner
    }

    /// Releases now.
    pub fn release(mut self) {
        self.release_now();
    }

    /// Releases what the owner holds now and stays armed, so the drop (or a
    /// later [`OwnerRelease::release`]) releases again whatever was taken
    /// since: a failed block's owner gives everything back at the error (R3,
    /// slice B6) and again when the block is closed.
    pub fn release_held(&self) {
        if let Some(owner) = self.owner {
            self.row_locks.release_owner(owner);
        }
    }

    /// The block was prepared: its locks are its prepared transaction's now,
    /// and go with its outcome, from whatever session that comes
    /// (`Database::finish_prepared`).
    #[cfg(feature = "sharding_2pc")]
    pub fn leave_prepared(mut self) {
        if let Some(owner) = self.owner.take() {
            self.row_locks.leave_prepared(owner.id());
        }
    }

    fn release_now(&mut self) {
        if let Some(owner) = self.owner.take() {
            self.row_locks.release_owner(owner);
        }
    }
}

impl Drop for OwnerRelease {
    fn drop(&mut self) {
        self.release_now();
    }
}

impl std::fmt::Debug for OwnerRelease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OwnerRelease").field(&self.owner).finish()
    }
}

/// Test probes: each sub-execution site records the owner it ran under, so a
/// test can check that one statement's pieces all ran under one owner. Off in
/// every server build.
#[cfg(any(test, feature = "test_tokens"))]
pub mod probe {
    use super::*;

    /// Where a piece of a statement ran.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub enum Site {
        /// `execute_with_context` (any statement, any depth: a cascade is
        /// depth > 0).
        Dispatch { depth: usize },
        /// An autocommit attempt, in `execute_with_sync`'s retry loop.
        Attempt,
        /// A statement run inside a caller's transaction, in
        /// `execute_in_txn`'s retry loop.
        InTxnAttempt,
        /// `substitute_in_subqueries`.
        Subquery,
        /// `run_returning_rows` (a data-modifying CTE body).
        ReturningBody,
        /// `returning_rows_for_write` (a write's `RETURNING` evaluation).
        Returning,
        /// `apply_conflict_update` (`ON CONFLICT DO UPDATE`).
        ConflictUpdate,
        /// A foreign-key check.
        ForeignKeyCheck,
        /// A multi-row insert's tuple.
        BatchTuple,
        /// JSON shadow DDL (`run_ddl`).
        ShadowDdl,
        /// A JSON default's reference.
        JsonDefault,
        /// `cte::materialize`.
        Cte,
        /// `cte::materialize_derived`.
        Derived,
        /// `catalog_views::materialize`.
        Catalog,
        /// `cte::drop_temps`.
        DropTemps,
    }

    /// One record.
    #[derive(Debug, Clone, Copy)]
    pub struct Record {
        pub site: Site,
        /// The scope's owner, resolved (minted if lazy) at the site: what a
        /// lock taken there would be held by.
        pub owner: Option<StatementOwner>,
        /// The transaction the piece read and wrote under.
        pub tx: TxId,
        /// `RowLocks::owner_of(tx)`: whom that transaction's table locks and
        /// edges belong to.
        pub owner_of_tx: TxId,
        /// Whether the owner was live at the site
        /// (`TransactionManager::owner_live`: in progress, or its scope open
        /// past its transaction's end, slice B8b).
        pub owner_live: bool,
    }

    tokio::task_local! {
        static RECORDS: parking_lot::Mutex<Vec<Record>>;
    }

    /// Runs `fut`, returning what every probe inside it recorded.
    pub async fn capture<F: Future>(fut: F) -> (F::Output, Vec<Record>) {
        RECORDS
            .scope(parking_lot::Mutex::new(Vec::new()), async {
                let out = fut.await;
                let records = RECORDS.with(|r| std::mem::take(&mut *r.lock()));
                (out, records)
            })
            .await
    }

    /// Records `site`, outside a capture a no-op.
    pub fn note(site: Site, tx: TxId, transactions: &TransactionManager, row_locks: &RowLocks) {
        if RECORDS.try_with(|_| ()).is_err() {
            return;
        }
        let owner = ensure();
        let record = Record {
            site,
            owner,
            tx,
            owner_of_tx: row_locks.owner_of(tx),
            owner_live: owner.is_some_and(|o| transactions.owner_live(o.owner.id())),
        };
        let _ = RECORDS.try_with(|r| r.lock().push(record));
    }
}

/// [`probe::note`] at a site, compiled out of server builds.
#[macro_export]
#[doc(hidden)]
macro_rules! owner_probe {
    ($site:expr, $tx:expr, $database:expr) => {
        #[cfg(any(test, feature = "test_tokens"))]
        {
            let database = &$database;
            $crate::core::mvcc::owner::probe::note(
                $site,
                $tx,
                &database.transactions,
                &database.row_locks,
            );
        }
    };
}

#[cfg(test)]
#[path = "owner_tests.rs"]
mod tests;
