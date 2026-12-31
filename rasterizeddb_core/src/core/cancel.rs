//! Stopping a statement that should not go on running.
//!
//! Two things can decide that: `statement_timeout` expiring, and the client
//! that asked for the statement going away. Both need the same thing — a signal
//! the scan can see — so they share one.
//!
//! # Why cooperative, and not a dropped future
//!
//! Dropping the future would cancel at the next await point, which is simpler
//! and wrong here. A statement holds things that must be put back: a CTE
//! materialises into temporary tables its caller is obliged to drop on every
//! exit path, and an autocommit statement owns a transaction that must be
//! aborted rather than left `InProgress` holding back reclamation. A dropped
//! future runs none of that cleanup.
//!
//! So the scan is asked to stop, and the statement then fails through the same
//! path any other scan error takes — which already unwinds correctly, because
//! every one of those obligations is discharged on the error path today.
//!
//! # Why an error and never a short answer
//!
//! A cancelled scan must never return the rows it happened to reach. Setting
//! the scan's stop flag alone would do exactly that: the caller cannot tell a
//! scan that finished from one that gave up, so a cancelled `SELECT` would look
//! like a complete result with fewer rows. The trip therefore records an error
//! *before* it sets the stop flag, and the ordering is the point.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::Instant;

use crate::core::row::error::EvalError;

/// Why a statement was asked to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelReason {
    /// `statement_timeout` elapsed.
    Timeout,
    /// The connection that asked for it closed.
    ClientWentAway,
    /// A `CancelRequest` carrying this session's key arrived.
    UserRequest,
    /// The cluster found this transaction on a cycle of lock waits across
    /// shards and chose it to end (sharding-plan.md B4.2).
    Deadlock,
    /// The server passed `--memory-limit` and chose this statement to end
    /// (`core::memory_guard`).
    OutOfMemory,
    /// The statement's charged memory passed its `statement_memory` budget
    /// ([`StatementCancel::charge`]).
    MemoryBudget,
    /// Its database passed its storage limit while it wrote
    /// (`core::tenant_limits`).
    StorageLimit,
}

impl CancelReason {
    /// The scan-side error this reason is reported as.
    pub const fn eval_error(self) -> EvalError {
        match self {
            CancelReason::Timeout => EvalError::StatementTimeout,
            CancelReason::ClientWentAway => EvalError::ClientWentAway,
            CancelReason::UserRequest => EvalError::UserCanceled,
            CancelReason::Deadlock => EvalError::DistributedDeadlock,
            CancelReason::OutOfMemory => EvalError::OutOfMemory,
            CancelReason::MemoryBudget => EvalError::StatementMemory,
            CancelReason::StorageLimit => EvalError::StorageLimit,
        }
    }
}

/// The database and lock owner a session's statements act for (0: none yet),
/// which its advisory locks carry, so a wait for one is an edge to it.
pub type OwnerCell = Arc<parking_lot::Mutex<(u64, crate::core::mvcc::TxId)>>;

/// One statement's reason to stop, shared with whatever is executing it.
pub struct StatementCancel {
    /// When this statement stops being allowed to run. `None` disables it,
    /// which is what `statement_timeout = 0` means.
    deadline: Option<Instant>,
    /// The deadline has passed and a PL/pgSQL handler took the error
    /// ([`Self::taken_by_a_handler`]): it is not met again.
    past_deadline: std::sync::atomic::AtomicBool,
    /// Set out of band — by the connection noticing its client left. 0 is
    /// "not cancelled"; otherwise it is a `CancelReason` discriminant.
    flagged: AtomicU8,
    /// Answers "has the client gone?", cheaply and **without blocking**.
    ///
    /// A predicate rather than a socket, so this module stays unaware of how a
    /// connection is made; the wire layer supplies one that peeks at a
    /// duplicate of its own descriptor.
    ///
    /// It has to be synchronous. The obvious design — race the statement
    /// against a future watching the socket — cannot work: a scan served from
    /// memory never returns `Pending`, so the whole statement runs inside a
    /// single poll and the racing future is never polled at all. Asking here,
    /// from inside the scan, is the same place and the same reason the deadline
    /// is checked.
    gone: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    /// When `gone` is first worth asking: [`PEER_ASK_AFTER`] past the moment
    /// the statement began to be watched.
    ask_gone_from: Option<Instant>,
    /// What its client leaving means for it, and when that was first seen
    /// (milliseconds since it began, and one).
    when_left: WhenLeft,
    left_at: AtomicU64,
    /// The session's `lock_timeout` in milliseconds, for any table-lock wait
    /// the statement makes; `0`, the default, is no bound (PostgreSQL's
    /// meaning, never "fail at once").
    lock_timeout_ms: u64,
    /// The levels a recursive CTE of the statement may fill
    /// (`cte::RECURSION_PARAMETER`); `None` is no limit of the session's.
    recursion_levels: Option<u32>,
    /// Set for an autocommit statement of a session that may hold advisory
    /// locks: told the statement's owner when it begins ([`note_owner`]).
    owner_cell: Option<OwnerCell>,
    /// The lock owner the statement acts for: its block's transaction, or its
    /// own once it has begun (0 until then). `pg_locks` finds a lock's
    /// session by it.
    acts_for: AtomicU64,
    /// The end of the statement's wire reply, held until its lock owner has
    /// released (pgwire's `ReplyHold`); `None` when nothing is held back.
    held_reply: Option<parking_lot::Mutex<HeldReply>>,
    /// The statement's notices, for a native client that asked for them
    /// ([`Self::collecting_notices`]); `None` when nobody will read them.
    /// Carried here for the reason `held_reply` is: the signal is already
    /// scoped to exactly the statement, and a scope of its own would wrap
    /// (and copy) the statement's future once more.
    notices: Option<parking_lot::Mutex<Vec<crate::core::notice::Notice>>>,
    /// The row the last integrity error of the statement is about
    /// (`rql::failing_row`).
    failing_row: parking_lot::Mutex<Option<Box<crate::core::rql::failing_row::FailingRow>>>,
    /// When the statement began: the memory guard ends the oldest first
    /// among statements that charged nothing.
    started: Instant,
    /// This statement's number in the process, never used again.
    id: u64,
    /// Bytes this statement has charged ([`Self::charge`]): what its scans
    /// accumulated, its groups, its materialized results. An estimate taken
    /// at coarse points (per scan batch, per thousand groups), never per
    /// allocation, so it costs an atomic add per batch.
    charged: AtomicU64,
    /// Memory given to the statement to read its large text
    /// (`core::large_memory`): what it may hold outside [`Self::charged`].
    reserved: u64,
    /// Past this many charged bytes the statement ends with 53200; 0 is no
    /// budget (`statement_memory`, `--statement-memory`).
    budget: u64,
    /// The overrun watch has logged this statement ([`overrun_lines`]):
    /// once each, however long it goes on.
    overrun_logged: std::sync::atomic::AtomicBool,
    /// What the statement keeps until it ends ([`Self::hold`]).
    held: parking_lot::Mutex<Vec<Arc<dyn std::any::Any + Send + Sync>>>,
    /// What its passes read of long texts ([`text_read`]).
    text_read: AtomicU64,
    /// It adds rows or objects ([`note_adds`]).
    adds: std::sync::atomic::AtomicBool,
    /// Expressions and conditions its readers were called for
    /// ([`expression_read`]), and whether they were told to stop.
    expressions_read: AtomicU64,
    ended_reading: std::sync::atomic::AtomicBool,
    /// One of them was read out of all proportion to its text ([`TOO_FAR`]).
    read_too_far: std::sync::atomic::AtomicBool,
    /// Bodies and turns of loops its PL/pgSQL ran ([`body_turn`]).
    turns: AtomicU64,
    /// How many of them there were when a body last wrote ([`has_written`]).
    wrote_at: AtomicU64,
    /// Steps under way that [`text_read`] may not end ([`unbroken`]).
    unbroken: std::sync::atomic::AtomicU32,
    /// A [`turn`] was told to stop ([`stopped_short`]).
    stopped: std::sync::atomic::AtomicBool,
    /// Relations made for this statement alone and not dropped yet
    /// ([`note_temporary`]).
    temporaries: parking_lot::Mutex<Vec<Temporary>>,
    /// Bytes of large rows among its results, and the room asked for to read
    /// large rows (`large_memory::room_to_read`).
    large_results: AtomicU64,
    large_room: AtomicU64,
    /// The statement this one runs in, when the server runs it for that one
    /// ([`Self::within`]).
    within: Option<Arc<StatementCancel>>,
    /// Every worker is held by a statement: this one is to hand its worker's
    /// queue to another thread at its next look ([`ask_to_step_aside`]), and
    /// has done so (counted in [`STEPPED_ASIDE`]).
    step_aside: std::sync::atomic::AtomicBool,
    stepped_aside: std::sync::atomic::AtomicBool,
    /// When it last did (milliseconds since it began, and one), and on which
    /// thread ([`this_thread`]).
    aside_at: AtomicU64,
    aside_on: std::sync::atomic::AtomicUsize,
    /// How many times it is published now ([`SessionCancel::publish`]).
    published: std::sync::atomic::AtomicU32,
    /// Its database's limit on a statement holds for it as that is now, and
    /// not as it was when it began ([`Self::held_to_limit`]).
    held_to_limit: bool,
    /// What its rows' `pg_sleep` calls are to wait, where the statement makes
    /// the wait itself ([`sleeping_after`]); `None` where nobody would.
    owed_sleep: parking_lot::Mutex<Option<OwedSleep>>,
}

/// The waits of a statement's rows: spans one after the other, and the
/// latest instant one waits until (`pg_sleep_until`: the next row's is past).
#[derive(Clone, Copy, Debug, Default)]
struct OwedSleep {
    span: std::time::Duration,
    until: Option<Instant>,
}

/// What a statement's client leaving means for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WhenLeft {
    Ends,
    GoesOn,
    GoesOnFor(std::time::Duration),
}

/// How long a write with no limit of its own goes on for a client that left,
/// where customers share the server.
const LEFT_WRITE_FOR: std::time::Duration = std::time::Duration::from_secs(60);

/// Whether `sql` is a statement to finish though nobody waits for its answer
/// ([`StatementCancel::finishing`]): one that changes something. A query has
/// nothing left to do then, and what is interpreted (`DO`, `CALL`, a function
/// in a query) could go on for ever.
pub fn writes(sql: &str) -> bool {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    let sql = after_leading_comments(sql).trim_start_matches(|c: char| c == '(' || c.is_whitespace());
    let is = |word: &str| starts_with_keyword(sql, word);
    if is("INSERT") || is("UPDATE") || is("DELETE") {
        return true;
    }
    if is("WITH") {
        return !crate::core::rql::statement_snapshot::is_read_only(sql);
    }
    if is("SELECT") {
        // `SELECT … INTO t`.
        return contains_ignore_ascii_case(sql, b"INTO") && !crate::core::rql::statement_snapshot::is_read_only(sql);
    }
    // `COPY … TO` is read by the client that left.
    if is("COPY") {
        return crate::core::rql::join::find_keyword(sql, "FROM", 0).is_some();
    }
    // `VACUUM` changes no row, and `FULL` stops the table for as long as it
    // runs: not for a client that has gone.
    const READS: [&str; 14] = [
        "VALUES", "TABLE", "SHOW", "EXPLAIN", "DO", "CALL", "DECLARE", "FETCH", "MOVE", "CLOSE", "DESCRIBE", "DESC", "SUMMARIZE",
        "VACUUM",
    ];
    !sql.is_empty() && !READS.iter().any(|w| is(w))
}

/// What a write fails with whose database passed its storage limit meanwhile.
pub const OVER_STORAGE: &str = "this database passed its storage limit while the statement wrote to it, and the \
                                statement was undone; reads continue, and DELETE with VACUUM, DROP TABLE and \
                                TRUNCATE make room";

/// What a statement over its `statement_memory` budget fails with.
pub const OVER_BUDGET: &str = "out of memory: this statement held more than its statement_memory budget \
                               (SET statement_memory, --statement-memory); narrow it, or raise the budget";

/// The server's `--statement-memory`, in bytes; 0 is none. Every statement
/// starts with it; a session's `SET statement_memory` replaces it.
static DEFAULT_BUDGET: AtomicU64 = AtomicU64::new(0);

/// Sets the budget every statement starts with (`--statement-memory`).
pub fn set_default_memory_budget(bytes: u64) {
    DEFAULT_BUDGET.store(bytes, Ordering::Relaxed);
}

/// The budget every statement starts with; 0 is none.
pub fn default_memory_budget() -> u64 {
    DEFAULT_BUDGET.load(Ordering::Relaxed)
}

/// Wire bytes a statement's reply ends with, kept back until the statement's
/// table locks are released (see `pgwire::ReplyHold`). Carried by the
/// statement's signal because the signal is already scoped to exactly the
/// statement, outside its lock owner's scope: a scope of its own would wrap
/// (and copy) the statement's future once more.
#[derive(Debug, Default)]
pub struct HeldReply {
    pub bytes: Vec<u8>,
    /// Holding has begun: every later message is held too.
    pub holding: bool,
    /// An `ErrorResponse` is among the held bytes.
    pub error: bool,
}

impl std::fmt::Debug for StatementCancel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementCancel")
            .field("deadline", &self.deadline)
            .field("flagged", &self.flagged)
            .field("watching", &self.gone.is_some())
            .field("lock_timeout_ms", &self.lock_timeout_ms)
            .finish()
    }
}

static NEXT_STATEMENT: AtomicU64 = AtomicU64::new(1);

impl StatementCancel {
    pub fn new(deadline: Option<Instant>) -> Self {
        Self {
            deadline,
            past_deadline: std::sync::atomic::AtomicBool::new(false),
            flagged: AtomicU8::new(0),
            gone: None,
            ask_gone_from: None,
            when_left: WhenLeft::Ends,
            left_at: AtomicU64::new(0),
            lock_timeout_ms: 0,
            recursion_levels: None,
            owner_cell: None,
            acts_for: AtomicU64::new(crate::core::mvcc::transaction::NO_TX),
            held_reply: None,
            notices: None,
            failing_row: parking_lot::Mutex::new(None),
            started: Instant::now(),
            id: NEXT_STATEMENT.fetch_add(1, Ordering::Relaxed),
            charged: AtomicU64::new(0),
            reserved: 0,
            budget: DEFAULT_BUDGET.load(Ordering::Relaxed),
            overrun_logged: std::sync::atomic::AtomicBool::new(false),
            held: parking_lot::Mutex::new(Vec::new()),
            text_read: AtomicU64::new(0),
            adds: std::sync::atomic::AtomicBool::new(false),
            expressions_read: AtomicU64::new(0),
            ended_reading: std::sync::atomic::AtomicBool::new(false),
            read_too_far: std::sync::atomic::AtomicBool::new(false),
            turns: AtomicU64::new(0),
            wrote_at: AtomicU64::new(0),
            unbroken: std::sync::atomic::AtomicU32::new(0),
            stopped: std::sync::atomic::AtomicBool::new(false),
            temporaries: parking_lot::Mutex::new(Vec::new()),
            large_results: AtomicU64::new(0),
            large_room: AtomicU64::new(0),
            within: None,
            step_aside: std::sync::atomic::AtomicBool::new(false),
            stepped_aside: std::sync::atomic::AtomicBool::new(false),
            aside_at: AtomicU64::new(0),
            aside_on: std::sync::atomic::AtomicUsize::new(0),
            published: std::sync::atomic::AtomicU32::new(0),
            held_to_limit: false,
            owed_sleep: parking_lot::Mutex::new(None),
        }
    }

    /// `held`: the statement is a customer's, and ends too when its database
    /// is given less time than it has run already (`core::tenant_limits`).
    pub(crate) fn held_to_limit(mut self, held: bool) -> Self {
        self.held_to_limit = held;
        self
    }

    /// Stops when `outer` does, by its timeout, its client or a cancel: for
    /// a statement of the server's own that `outer` waits for.
    pub fn within(mut self, outer: Option<Arc<StatementCancel>>) -> Self {
        self.within = outer;
        self
    }

    /// Whether it adds rows or objects ([`note_adds`]).
    pub(crate) fn adds(&self) -> bool {
        self.adds.load(Ordering::Relaxed)
    }

    /// Keeps `value` until the statement ends: a subquery's keys its scan
    /// tests rows against (`rql::key_set`).
    pub fn hold(&self, value: Arc<dyn std::any::Any + Send + Sync>) {
        self.held.lock().push(value);
    }

    /// Whether the statement holds a `T` for which `test` is true.
    pub fn holds<T: std::any::Any>(&self, test: impl Fn(&T) -> bool) -> bool {
        self.held.lock().iter().any(|v| v.downcast_ref::<T>().is_some_and(&test))
    }

    /// The `T` the statement holds, if it holds one.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn held<T: std::any::Any + Send + Sync>(&self) -> Option<Arc<T>> {
        let held = self.held.lock().iter().find(|v| (***v).is::<T>()).cloned();
        held.and_then(|v| v.downcast::<T>().ok())
    }

    /// The client's own statement: this one, or the one it runs in at last.
    #[cfg(feature = "logical_replication")]
    pub(crate) fn outermost(self: &Arc<Self>) -> Arc<Self> {
        let mut statement = self;
        while let Some(outer) = &statement.within {
            statement = outer;
        }
        statement.clone()
    }

    /// A large row of `bytes` bytes went into the result.
    pub fn note_large_result(&self, bytes: u64) {
        self.large_results.fetch_add(bytes, Ordering::Relaxed);
    }

    /// How much more room the statement is to ask for before it reads a row
    /// that takes `bytes` while it is handled: 0 when what it has will do.
    pub(crate) fn more_room_for(&self, bytes: u64) -> u64 {
        let need = self.large_results.load(Ordering::Relaxed).saturating_add(bytes);
        need.saturating_sub(self.large_room.fetch_max(need, Ordering::Relaxed))
    }

    /// Bounds the memory this statement may charge (bytes; 0 is no bound),
    /// in place of the server's `--statement-memory`.
    pub fn with_memory_budget(mut self, bytes: u64) -> Self {
        self.budget = bytes;
        self
    }

    /// This statement's budget in bytes; 0 is none.
    pub fn memory_budget(&self) -> u64 {
        self.budget
    }

    /// The statement was given `bytes` of memory to read its text with.
    pub fn with_reserved(mut self, bytes: u64) -> Self {
        self.reserved = bytes;
        self
    }

    /// What the statement is taken to hold: what it charged, what it was
    /// given for its text, and the trees its readers made of expressions.
    pub fn holding(&self) -> u64 {
        // (Counted only past what any statement reads: the guard ends the
        // oldest of those that hold nothing counted.)
        let trees = self.expressions_read.load(Ordering::Relaxed).saturating_sub(EXPRESSIONS_FREELY).saturating_mul(EXPRESSION_BYTES);
        self.charged().saturating_add(self.reserved).saturating_add(trees)
    }

    /// The error of a statement whose expressions were not read to the end,
    /// for it was asked to stop ([`expression_read`]). `None` within an
    /// [`unbroken`] step, whose expressions are read whole.
    pub(crate) fn ended_reading(&self) -> Option<&'static str> {
        let too_far = self.read_too_far.load(Ordering::Relaxed);
        if !(too_far || self.ended_reading.load(Ordering::Relaxed)) || self.unbroken.load(Ordering::Relaxed) != 0 {
            return None;
        }
        if too_far {
            return Some(TOO_FAR);
        }
        self.tripped().map(|reason| reason.eval_error().as_str())
    }

    /// Bytes this statement has charged so far.
    pub fn charged(&self) -> u64 {
        self.charged.load(Ordering::Relaxed)
    }

    /// Adds `bytes` to what this statement holds. Past its budget it is
    /// flagged ([`CancelReason::MemoryBudget`]): the scan stops at its next
    /// batch check and the statement fails with 53200, never with a short
    /// answer.
    pub fn charge(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let now = self.charged.fetch_add(bytes, Ordering::Relaxed).saturating_add(bytes);
        if self.budget > 0 && now > self.budget {
            self.flag(CancelReason::MemoryBudget);
        }
    }

    /// Takes `bytes` charged before off again: an operator let go of them.
    pub fn give_back(&self, bytes: u64) {
        let _ = self.charged.try_update(Ordering::Relaxed, Ordering::Relaxed, |now| Some(now.saturating_sub(bytes)));
    }

    /// When this statement began.
    pub fn started(&self) -> Instant {
        self.started
    }

    /// Keeps the notices the statement raises outside any notice scope
    /// (`core::notice::push`), for [`Self::take_notices`].
    pub fn collecting_notices(mut self) -> Self {
        self.notices = Some(parking_lot::Mutex::new(Vec::new()));
        self
    }

    /// Whether this signal collects notices.
    pub(crate) fn keeps_notices(&self) -> bool {
        self.notices.is_some()
    }

    /// Keeps `notice` if this signal collects notices; gives it back if not.
    pub(crate) fn keep_notice(
        &self,
        notice: crate::core::notice::Notice,
    ) -> Result<(), crate::core::notice::Notice> {
        match &self.notices {
            Some(kept) => {
                kept.lock().push(notice);
                Ok(())
            }
            None => Err(notice),
        }
    }

    /// The notices kept so far, in the order they were raised.
    pub fn take_notices(&self) -> Vec<crate::core::notice::Notice> {
        self.notices
            .as_ref()
            .map(|kept| std::mem::take(&mut *kept.lock()))
            .unwrap_or_default()
    }

    /// Keeps the row of an integrity error for whoever tells the error.
    pub(crate) fn keep_failing_row(&self, row: crate::core::rql::failing_row::FailingRow) {
        *self.failing_row.lock() = Some(Box::new(row));
    }

    pub(crate) fn take_failing_row(&self) -> Option<Box<crate::core::rql::failing_row::FailingRow>> {
        self.failing_row.lock().take()
    }

    /// Holds back the end of this statement's reply (see [`HeldReply`]).
    pub fn holding_reply(mut self) -> Self {
        self.held_reply = Some(parking_lot::Mutex::new(HeldReply::default()));
        self
    }

    /// The held reply, when this statement holds one back.
    pub fn held_reply(&self) -> Option<&parking_lot::Mutex<HeldReply>> {
        self.held_reply.as_ref()
    }

    /// Bounds this statement's table-lock waits by `lock_timeout`
    /// (milliseconds; `0` is no bound).
    pub fn with_lock_timeout(mut self, ms: u64) -> Self {
        self.lock_timeout_ms = ms;
        self
    }

    /// Bounds this statement's recursive CTEs, those of a view it reads too.
    pub(crate) fn with_recursion_levels(mut self, levels: Option<u32>) -> Self {
        self.recursion_levels = levels;
        self
    }

    /// The statement acts for the lock owner `id`: the first one said, as a
    /// later scope's within it is another's.
    fn act_for(&self, id: crate::core::mvcc::TxId) {
        let _ = self.acts_for.compare_exchange(
            crate::core::mvcc::transaction::NO_TX,
            id,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    /// Tells `cell` the statement's lock owner once it has one.
    pub fn with_owner_cell(mut self, cell: Option<OwnerCell>) -> Self {
        self.owner_cell = cell;
        self
    }

    /// This statement's `lock_timeout`, as a wait reads it.
    pub fn lock_timeout(&self) -> crate::core::mvcc::table_locks::LockTimeout {
        crate::core::mvcc::table_locks::LockTimeout::from_setting_ms(self.lock_timeout_ms)
    }

    /// Also stop when `gone()` reports the client has left.
    ///
    /// Asked only once the statement has run for [`PEER_ASK_AFTER`].
    pub fn watching(self, gone: Box<dyn Fn() -> bool + Send + Sync>) -> Self {
        self.watching_from(gone, Instant::now() + PEER_ASK_AFTER)
    }

    /// [`Self::watching`], with the moment `gone` is first asked given.
    fn watching_from(mut self, gone: Box<dyn Fn() -> bool + Send + Sync>, from: Instant) -> Self {
        self.gone = Some(gone);
        self.ask_gone_from = Some(from);
        self
    }

    /// A statement that `writes` ([`writes`]) is finished though its client
    /// has left, as PostgreSQL finishes it: many send one and close. Its own
    /// limit still ends it; where customers share the server and it has none,
    /// [`LEFT_WRITE_FOR`] does.
    pub fn finishing(mut self, writes: bool) -> Self {
        self.when_left = match writes {
            false => WhenLeft::Ends,
            true if self.deadline.is_none() && crate::core::policy_hooks::installed() => WhenLeft::GoesOnFor(LEFT_WRITE_FOR),
            true => WhenLeft::GoesOn,
        };
        self
    }

    /// Whether the statement, whose client has left, ends now.
    fn ends_left(&self) -> bool {
        let WhenLeft::GoesOnFor(span) = self.when_left else { return true };
        let now = self.ran_ms() + 1;
        let first = match self.left_at.compare_exchange(0, now, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => now,
            Err(first) => first,
        };
        u128::from(now.saturating_sub(first)) >= span.as_millis()
    }

    /// Its client has left, told by whoever holds the connection (a gateway):
    /// it ends or goes on as one whose own client is seen to be gone.
    fn client_left(&self) {
        match self.when_left {
            // One that has just begun may be done within the moment
            // ([`PEER_ASK_AFTER`]): the writes beside it are kept then.
            WhenLeft::Ends if self.started.elapsed() < PEER_ASK_AFTER => self.left_at.store(1, Ordering::Relaxed),
            WhenLeft::Ends => self.flag(CancelReason::ClientWentAway),
            // Its span starts now.
            WhenLeft::GoesOnFor(_) => {
                self.ends_left();
            }
            WhenLeft::GoesOn => {}
        }
    }

    /// Whether it ends now for a client it was told has left
    /// ([`Self::client_left`]).
    fn told_to_end(&self) -> bool {
        match self.when_left {
            WhenLeft::Ends => self.started.elapsed() >= PEER_ASK_AFTER,
            WhenLeft::GoesOnFor(_) => self.ends_left(),
            WhenLeft::GoesOn => false,
        }
    }

    /// A signal that never trips, for callers with nothing to enforce.
    pub fn disabled() -> Arc<Self> {
        Arc::new(Self::new(None))
    }

    /// Asks this statement to stop for a reason that is not the clock.
    pub fn flag(&self, reason: CancelReason) {
        let code = match reason {
            CancelReason::Timeout => 1,
            CancelReason::ClientWentAway => 2,
            CancelReason::UserRequest => 3,
            CancelReason::Deadlock => 4,
            CancelReason::OutOfMemory => 5,
            CancelReason::MemoryBudget => 6,
            CancelReason::StorageLimit => 7,
        };
        // First writer wins: the first reason is the true one, and a later
        // deadline should not relabel a client that had already gone.
        let _ = self
            .flagged
            .compare_exchange(0, code, Ordering::AcqRel, Ordering::Acquire);
    }

    /// A `WHEN query_canceled` took the timeout or the cancel that this
    /// statement was to stop for: it goes on, with no deadline, as in
    /// PostgreSQL. `false` for one that has to end all the same: held to a
    /// limit that is not its session's own, or stopped for another reason.
    pub(crate) fn taken_by_a_handler(&self) -> bool {
        if self.held_to_limit || self.within.is_some() {
            return false;
        }
        for code in [1, 3] {
            let _ = self.flagged.compare_exchange(code, 0, Ordering::AcqRel, Ordering::Acquire);
        }
        if self.deadline.is_some_and(|at| Instant::now() >= at) {
            self.past_deadline.store(true, Ordering::Relaxed);
        }
        self.tripped().is_none()
    }

    /// Why it was asked to stop ([`Self::flag`]), its clock and its client
    /// aside.
    #[inline]
    pub(crate) fn asked(&self) -> Option<CancelReason> {
        match self.flagged.load(Ordering::Acquire) {
            1 => Some(CancelReason::Timeout),
            2 => Some(CancelReason::ClientWentAway),
            3 => Some(CancelReason::UserRequest),
            4 => Some(CancelReason::Deadlock),
            5 => Some(CancelReason::OutOfMemory),
            6 => Some(CancelReason::MemoryBudget),
            7 => Some(CancelReason::StorageLimit),
            _ => None,
        }
    }

    /// Why this statement should stop, if it should.
    ///
    /// Cheap enough for a per-batch check: an atomic load, and a clock read
    /// only when a deadline was actually set.
    pub fn tripped(&self) -> Option<CancelReason> {
        if let Some(reason) = self.asked() {
            return Some(reason);
        }
        if self.step_aside.load(Ordering::Relaxed) {
            self.hand_worker_over();
        }
        if let Some(at) = self.deadline {
            if Instant::now() >= at && !self.past_deadline.load(Ordering::Relaxed) {
                return Some(CancelReason::Timeout);
            }
        }
        // A write whose client is known to have left has its span and no more.
        if self.left_at.load(Ordering::Relaxed) != 0 && self.told_to_end() {
            return Some(CancelReason::ClientWentAway);
        }
        match &self.gone {
            Some(check)
                if self.when_left != WhenLeft::GoesOn
                    && self.ask_gone_from.is_none_or(|from| Instant::now() >= from)
                    && check()
                    && self.ends_left() =>
            {
                Some(CancelReason::ClientWentAway)
            }
            _ => self.within.as_ref().and_then(|outer| outer.tripped()),
        }
    }
}

impl StatementCancel {
    /// Gives the runtime worker this statement computes on back to the
    /// others: its queue goes to another thread, and the statement goes on
    /// here. The short wait lets that thread take the queue, which is handed
    /// back to this one otherwise.
    #[cold]
    fn hand_worker_over(&self) {
        // Only where it can be: elsewhere (a scan's own thread, the memory
        // guard, a runtime of one thread) the request stays for the
        // statement's own task to find.
        if !matches!(tokio::runtime::Handle::try_current(), Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
            || !self.step_aside.swap(false, Ordering::AcqRel)
        {
            return;
        }
        if !self.stepped_aside.swap(true, Ordering::AcqRel)
            && STEPPED_ASIDE.fetch_add(1, Ordering::AcqRel) >= MAX_STEPPED_ASIDE
        {
            STEPPED_ASIDE.fetch_sub(1, Ordering::AcqRel);
            self.stepped_aside.store(false, Ordering::Release);
            return;
        }
        tokio::task::block_in_place(|| std::thread::sleep(std::time::Duration::from_micros(200)));
        self.aside_at.store(self.ran_ms() + 1, Ordering::Relaxed);
        self.aside_on.store(this_thread(), Ordering::Relaxed);
    }

    fn ran_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    /// Whether it gave its worker away on this thread within the last
    /// [`ASIDE_AGAIN`] milliseconds: most likely it still computes on a
    /// thread that is nobody's worker, and giving way costs a sleep.
    fn is_aside(&self) -> bool {
        let at = self.aside_at.load(Ordering::Relaxed);
        at != 0 && self.ran_ms() < at + ASIDE_AGAIN && self.aside_on.load(Ordering::Relaxed) == this_thread()
    }
}

/// How long one hand-over does for the next large values a statement
/// computes on: a cheap function over ten thousand documents slept longer
/// than it worked.
const ASIDE_AGAIN: u64 = 10;

/// A number for the running thread, while it lives.
fn this_thread() -> usize {
    thread_local! {
        static HERE: u8 = const { 0 };
    }
    HERE.with(|here| std::ptr::from_ref(here) as usize)
}

impl Drop for StatementCancel {
    fn drop(&mut self) {
        if *self.stepped_aside.get_mut() {
            STEPPED_ASIDE.fetch_sub(1, Ordering::AcqRel);
        }
        let left = std::mem::take(self.temporaries.get_mut());
        if !left.is_empty() {
            drop_left(left);
        }
    }
}

/// A relation made for one statement (a CTE's, a derived table's, a
/// catalogue view's).
struct Temporary {
    database: rclite::Arc<crate::core::database::Database>,
    name: String,
    /// Where it can be dropped: the last holder of the signal may be a thread
    /// of no runtime.
    runtime: tokio::runtime::Handle,
    /// The room its rows take: they are in memory until it is dropped.
    held: crate::core::large_memory::Growth,
}

/// The running statement is about to make the relation `name` for itself.
/// What it has not dropped when it ends, an unwind included, is dropped then.
pub(crate) fn note_temporary(database: &rclite::Arc<crate::core::database::Database>, name: &str) {
    let _ = STATEMENT_CANCEL.try_with(|c| {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            c.temporaries.lock().push(Temporary { database: database.clone(), name: name.to_string(), runtime, held: Default::default() });
        }
    });
}

/// The rows of the relation `name` ([`note_temporary`]) take `held`: charged
/// until it is dropped.
pub(crate) fn temporary_holds(name: &str, held: crate::core::large_memory::Growth) {
    let mut held = Some(held);
    let _ = STATEMENT_CANCEL.try_with(|c| {
        if let Some(t) = c.temporaries.lock().iter_mut().find(|t| t.name == name)
            && let Some(held) = held.take()
        {
            t.held = held;
        }
    });
}

/// The relation `name` ([`note_temporary`]) is gone.
pub(crate) fn temporary_dropped(name: &str) {
    let _ = STATEMENT_CANCEL.try_with(|c| c.temporaries.lock().retain(|t| t.name != name));
}

/// Whether relation `name` was made for another statement that runs now, a
/// client's ([`running_statements`]), and not for this one.
pub(crate) fn is_temporary_of_another(name: &str) -> bool {
    fn made_it(statement: &StatementCancel, name: &str) -> bool {
        statement.temporaries.lock().iter().any(|t| t.name.eq_ignore_ascii_case(name))
    }
    !STATEMENT_CANCEL.try_with(|c| made_it(c, name)).unwrap_or(false) && running_statements().iter().any(|s| made_it(s, name))
}

#[cold]
fn drop_left(left: Vec<Temporary>) {
    let Some(runtime) = left.first().map(|t| t.runtime.clone()) else { return };
    runtime.spawn(async move {
        for t in left {
            let sql = format!("DROP TABLE IF EXISTS {}", t.name);
            let tx = crate::core::mvcc::transaction::FROZEN_TX;
            if let Err(e) = crate::core::rql::executor::run_statement(&sql, &t.database, tx).await {
                log::warn!("could not drop the temporary table {} of a statement that ended: {}", t.name, e);
            }
        }
    });
}

/// Statements running now that gave their worker away: each keeps a thread
/// of the blocking pool (512) as a worker, so only so many may.
static STEPPED_ASIDE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
const MAX_STEPPED_ASIDE: usize = 128;

/// Asks every statement that has run for `age` to give its runtime worker
/// away: all of them are held (`core::pulse`).
pub(crate) fn ask_to_step_aside(age: std::time::Duration) {
    for statement in running_statements() {
        if statement.started.elapsed() >= age {
            statement.step_aside.store(true, Ordering::Release);
        }
    }
}

/// How long a statement runs before its client is asked after.
///
/// The question is a system call (the wire layer peeks at the socket), and it
/// is put once per scan batch by the dispatch loop and again by each worker.
/// It exists to stop a statement nobody is waiting for any more, which saves
/// nothing when the statement would have ended within the millisecond anyway:
/// a point lookup made two such calls to learn that the client which had just
/// sent it was still there. A clock read stands in for them until the
/// statement has run long enough to be worth abandoning.
pub const PEER_ASK_AFTER: std::time::Duration = std::time::Duration::from_millis(1);

tokio::task_local! {
    /// The cancel signal for the statement this task is running.
    ///
    /// A task-local rather than a parameter threaded through the executor: the
    /// scan is reached through a long chain of calls that would each have to
    /// carry it, and the alternative — a registry keyed by transaction id —
    /// would outlive the statement if any exit path forgot to remove it.
    ///
    /// It does **not** cross `task::spawn`, nor a thread: what a statement
    /// spawns is given it ([`inherit`], [`on_thread`]), or its loops hear
    /// nothing.
    pub static STATEMENT_CANCEL: Arc<StatementCancel>;
}

tokio::task_local! {
    /// Who the running session is: what the statement-history reads
    /// (`SHOW QUERIES`, `SHOW QUERY STATS`) filter by. Set by each front
    /// end around a session (pgwire, the proxied MySQL and SQL Server ones)
    /// or a request (native).
    pub static VIEWER: Viewer;
}

/// The role a session runs as, for what it may read of others' work.
#[derive(Debug, Clone)]
pub struct Viewer {
    pub user: String,
    pub superuser: bool,
}

/// The running session's [`Viewer`], or `None` outside one (an internal
/// statement, a test): readers then show only the statement's own
/// database's, never another's.
pub fn viewer() -> Option<Viewer> {
    VIEWER.try_with(Clone::clone).ok()
}

tokio::task_local! {
    /// The role a statement runs as where that is not its session's
    /// [`VIEWER`]: after a `SET ROLE`, and in a `SECURITY DEFINER` body.
    static READER: Viewer;
}

/// The role whose rights decide what the running statement is shown and may
/// do: `current_user`. [`viewer`] is who logged in, which the server's own
/// limits go by.
pub fn reader() -> Option<Viewer> {
    READER.try_with(Clone::clone).ok().or_else(viewer)
}

/// The role `user` for [`reading_as`], where it is not the [`reader`]
/// already. `None` outside a session too.
pub(crate) fn other_reader(user: &str, superuser: bool) -> Option<Viewer> {
    let other = |now: &Viewer| now.user != user || now.superuser != superuser;
    READER
        .try_with(other)
        .or_else(|_| VIEWER.try_with(other))
        .unwrap_or(false)
        .then(|| Viewer { user: user.to_string(), superuser })
}

/// Runs `run` with `reader` for [`reader`]; `None` leaves the one there is.
pub(crate) async fn reading_as<F: std::future::Future>(reader: Option<Viewer>, run: F) -> F::Output {
    match reader {
        Some(reader) => READER.scope(reader, run).await,
        None => run.await,
    }
}

/// The running statement adds rows or objects: one its database's storage
/// limit ends when it is passed.
pub(crate) fn note_adds() {
    let _ = STATEMENT_CANCEL.try_with(|c| c.adds.store(true, Ordering::Relaxed));
}

/// This statement's cancel signal, or `None` outside a statement.
pub fn current() -> Option<Arc<StatementCancel>> {
    STATEMENT_CANCEL.try_with(Arc::clone).ok()
}

/// Charges `bytes` to the current statement ([`StatementCancel::charge`]),
/// and fails with the reason it must stop, if it must: a loop that holds
/// what it builds (groups, a materialized result) stops at its own pace
/// rather than at the next scan batch. Nothing outside a statement.
pub fn charge(bytes: u64) -> Result<(), EvalError> {
    match STATEMENT_CANCEL.try_with(|c| {
        c.charge(bytes);
        c.tripped()
    }) {
        Ok(Some(reason)) => Err(reason.eval_error()),
        _ => Ok(()),
    }
}

/// What a step of the running statement holds, on the statement's account
/// until it is dropped: a write's rows and what waits for its commit. A
/// function may run a million writes, so each gives back what it charged.
pub(crate) struct Holds {
    statement: Option<Arc<StatementCancel>>,
    bytes: u64,
}

impl Holds {
    pub(crate) fn new() -> Holds {
        Holds { statement: current(), bytes: 0 }
    }

    /// `bytes` more are held; the reason the statement must stop, if it must.
    pub(crate) fn more(&mut self, bytes: u64) -> Result<(), EvalError> {
        let Some(statement) = &self.statement else { return Ok(()) };
        statement.charge(bytes);
        self.bytes += bytes;
        match statement.tripped() {
            Some(reason) => Err(reason.eval_error()),
            None => Ok(()),
        }
    }

    /// `bytes` of them are let go.
    pub(crate) fn less(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        if let Some(statement) = &self.statement {
            statement.give_back(bytes);
        }
    }
}

impl Drop for Holds {
    fn drop(&mut self) {
        self.less(self.bytes);
    }
}

/// The signal of the statement this task or thread works for: its own, or
/// the one it was handed ([`inherit`], [`on_thread`]).
pub(crate) fn working_for() -> Option<Arc<StatementCancel>> {
    current()
}

/// The number of the statement this thread or task works for, where it is
/// known: no two statements of the process have the same.
pub fn statement_id() -> Option<u64> {
    STATEMENT_CANCEL.try_with(|c| c.id).ok()
}

/// [`tripped`], on a worker's task or thread too.
pub fn tripped_anywhere() -> Option<CancelReason> {
    working_for().and_then(|c| c.tripped())
}

/// Why the current statement should stop, if there is a signal and it tripped.
pub fn tripped() -> Option<CancelReason> {
    STATEMENT_CANCEL.try_with(|c| c.tripped()).ok().flatten()
}

/// Between two parts of a statement that reads no table there (the turns of
/// a PL/pgSQL loop, one nested query and the next): the reason's error when
/// it was asked to stop, and now and then the other tasks of this worker
/// get their turn. Work that never waits is never put aside otherwise, and
/// kept its worker, the sockets it was to look after with it.
pub async fn step() -> Result<(), EvalError> {
    if let Some(reason) = tripped() {
        return Err(reason.eval_error());
    }
    give_turn().await;
    Ok(())
}

/// The half of [`step`] that asks nothing: other tasks get their turn.
pub(crate) async fn give_turn() {
    read_afresh();
    tokio::task::consume_budget().await;
}

/// What a statement read of expressions before this is done with: only one
/// reading that goes on is asked ([`expression_read`]).
fn read_afresh() {
    let _ = STATEMENT_CANCEL.try_with(|c| c.expressions_read.store(0, Ordering::Relaxed));
}

/// What a statement's PL/pgSQL may run of bodies and turns of loops before
/// they ask.
const TURNS_FREELY: u64 = 100;

/// [`step`] for the body of a function, or a turn of a loop in one or in a
/// `DO` block, outside a transaction block. What the body wrote is committed
/// as it goes, so one that has all but ended is not failed for the time its
/// last write took: only one that runs on, turn after turn, is. And one that
/// has written is ended by who asks for it (a cancel), not by its time or a
/// client that left: that would leave half of what it does, and done again
/// it is there twice. Where customers share the server it still is once it
/// runs on without writing.
pub async fn body_turn() -> Result<(), EvalError> {
    turn_where(crate::core::policy_hooks::installed()).await
}

pub(crate) async fn turn_where(shared: bool) -> Result<(), EvalError> {
    let asks = STATEMENT_CANCEL
        .try_with(|c| {
            let turns = c.turns.fetch_add(1, Ordering::Relaxed);
            let wrote_at = c.wrote_at.load(Ordering::Relaxed);
            let told = || !matches!(c.asked(), None | Some(CancelReason::Timeout | CancelReason::ClientWentAway));
            turns >= TURNS_FREELY && (wrote_at == 0 || told() || (shared && turns.saturating_sub(wrote_at) >= TURNS_FREELY))
        })
        .unwrap_or(false);
    if asks {
        return step().await;
    }
    give_turn().await;
    Ok(())
}

/// A body outside a transaction block has run `sql`: what that wrote stays,
/// whatever becomes of the body ([`body_turn`]).
pub(crate) fn has_written(sql: &str) {
    let _ = STATEMENT_CANCEL.try_with(|c| {
        if writes(sql) {
            c.wrote_at.store(c.turns.load(Ordering::Relaxed).max(1), Ordering::Relaxed);
        }
    });
}

/// The same from inside one long computation of a value (a power of a
/// thousand digits), which cannot give way: asked every so many turns.
pub fn go_on() -> Result<(), String> {
    match tripped() {
        Some(reason) => Err(reason.eval_error().as_str().to_string()),
        None => Ok(()),
    }
}

// ------------------------------------------------------------------- turns

/// What a loop over rows, pairs or values adds to its count for each: about
/// a byte of work for a byte read or written, and this for one row however
/// small.
pub const A_ROW: usize = 64;
/// Counted work after which the clock is read: some tens of microseconds of
/// it, so a loop pays an addition a turn and a clock read every thousand.
const LOOK_AFTER: usize = 64 << 10;
/// Between two questions to the statement's signal on one thread.
const LOOK_EVERY: std::time::Duration = std::time::Duration::from_millis(1);
/// How long an async loop keeps its worker before it lets others have it.
const GIVE_WAY_AFTER: std::time::Duration = std::time::Duration::from_millis(5);

thread_local! {
    /// Work counted on this thread since the clock was last read.
    static WORKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// When the signal was last asked here, and a worker last given back.
    static LOOKED: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    static GAVE_WAY: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    /// An async loop on this thread is to give its worker back.
    static OWES_WAY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[inline(always)]
fn counted(work: usize) -> bool {
    WORKED.with(|w| {
        let now = w.get().saturating_add(work);
        let look = now >= LOOK_AFTER;
        w.set(if look { 0 } else { now });
        look
    })
}

/// Whether a millisecond has passed here since the signal was last asked.
#[cold]
#[inline(never)]
fn due() -> bool {
    let now = Instant::now();
    if LOOKED.with(|l| l.get()).is_some_and(|at| now.saturating_duration_since(at) < LOOK_EVERY) {
        return false;
    }
    LOOKED.with(|l| l.set(Some(now)));
    match GAVE_WAY.with(|g| g.get()) {
        None => GAVE_WAY.with(|g| g.set(Some(now))),
        Some(at) if now.saturating_duration_since(at) >= GIVE_WAY_AFTER => OWES_WAY.with(|o| o.set(true)),
        Some(_) => {}
    }
    true
}

/// One turn of a loop that works for a statement, of `work` units (a byte
/// read or written, [`A_ROW`] for a row): about every millisecond of them
/// the statement is asked whether it may go on, and its error is given when
/// it may not. Everything that goes over rows, pairs or the parts of one
/// value a client chose the number of calls this or [`must_turn`].
#[inline(always)]
pub fn turn(work: usize) -> Result<(), String> {
    if counted(work) { look() } else { Ok(()) }
}

/// Counts `work` done by one step that ends soon but may be called for ever
/// (a number read, an element compared), and cannot fail: the loop that
/// calls it hears of it at its next [`turn`].
#[inline(always)]
pub fn worked(work: usize) {
    WORKED.with(|w| w.set(w.get().saturating_add(work)));
}

#[cold]
#[inline(never)]
fn look() -> Result<(), String> {
    if !due() {
        return Ok(());
    }
    go_on().inspect_err(|_| {
        let _ = STATEMENT_CANCEL.try_with(|c| c.stopped.store(true, Ordering::Relaxed));
    })
}

/// The error of a statement whose loop was told to stop ([`turn`]), asked
/// when it has an answer: a caller that took the error for something else
/// ("this is no expression") would give one that is not whole.
pub(crate) fn stopped_short() -> Option<String> {
    STATEMENT_CANCEL.try_with(|c| c.stopped.load(Ordering::Relaxed)).unwrap_or(false).then(go_on)?.err()
}

/// [`turn`] for a loop that has no way to fail (a sort's comparisons): it
/// unwinds to the statement, but not out of a step that is finished or
/// undone by hand ([`unbroken`]).
#[inline(always)]
pub fn must_turn(work: usize) {
    if counted(work) {
        must_look();
    }
}

#[cold]
#[inline(never)]
fn must_look() {
    if due() && !STATEMENT_CANCEL.try_with(|c| c.unbroken.load(Ordering::Relaxed) != 0).unwrap_or(false) {
        must_go_on();
    }
}

/// [`turn`] in async code, whose worker others may wait for: it also gives
/// the worker back every few milliseconds.
#[inline(always)]
pub async fn turn_async(work: usize) -> Result<(), String> {
    turn(work)?;
    if owes_way() {
        give_way().await;
    }
    Ok(())
}

/// Whether this thread has worked for so long that an async loop is to call
/// [`give_way`]. The turns are counted by what it calls, or by its own.
#[inline(always)]
pub fn owes_way() -> bool {
    OWES_WAY.with(|o| o.get())
}

/// Lets the other tasks of this worker run.
#[cold]
pub async fn give_way() {
    read_afresh();
    OWES_WAY.with(|o| o.set(false));
    tokio::task::yield_now().await;
    // The thread that took it up again may be another one.
    GAVE_WAY.with(|g| g.set(Some(Instant::now())));
    OWES_WAY.with(|o| o.set(false));
}

/// Runs `work`, a long computation that waits for nothing (a large sort, the
/// frames of a window), off the async worker it is called on: the tasks
/// behind it go to another thread. `large` is whether it is long enough for
/// that to be worth it.
pub fn computing<T>(large: bool, work: impl FnOnce() -> T) -> T {
    let multi_thread = || {
        tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    };
    if large && multi_thread() { tokio::task::block_in_place(work) } else { work() }
}

/// `fut`, to be spawned, under the signal of the statement spawning it: what
/// its rows are computed with asks the signal too ([`turn`]).
pub fn inherit<F: std::future::Future>(fut: F) -> impl std::future::Future<Output = F::Output> {
    use futures::future::Either;
    match current() {
        Some(signal) => Either::Left(STATEMENT_CANCEL.scope(signal, fut)),
        None => Either::Right(fut),
    }
}

/// `work`, run on a thread of its own, under `signal`: [`current`] as read on
/// the thread that made it.
pub fn on_thread<T>(signal: Option<Arc<StatementCancel>>, work: impl FnOnce() -> T) -> T {
    match signal {
        Some(signal) => STATEMENT_CANCEL.sync_scope(signal, work),
        None => work(),
    }
}

/// Before one computation over `bytes` bytes that asks nothing until it ends
/// (a search with a regular expression, a document's lexemes). Where
/// customers share the server a statement gives its worker away for a large
/// one rather than when it is asked: it would not hear.
#[inline]
pub fn long_work(bytes: usize) -> Result<(), String> {
    if bytes < crate::core::large_memory::LARGE { Ok(()) } else { give_way_and_go_on() }
}

#[cold]
#[inline(never)]
fn give_way_and_go_on() -> Result<(), String> {
    if crate::core::policy_hooks::installed() {
        let _ = STATEMENT_CANCEL.try_with(|c| {
            if !c.is_aside() {
                c.step_aside.store(true, Ordering::Release);
            }
        });
    }
    go_on()
}

/// [`go_on`] for a computation that has no way to fail
/// (`stack_limit::unwind_with`).
pub fn must_go_on() {
    if let Err(message) = go_on() {
        crate::core::stack_limit::unwind_with(message);
    }
}

/// A text shorter than this is not counted by [`text_read`]: every point
/// statement, and what a pass over one costs.
pub(crate) const COUNTED_TEXT: usize = 512;
/// What one thread reads of long texts between two looks at the statement.
const READ_STEP: usize = 1 << 20;
/// What a statement may read of its own text, over all passes, before it is
/// asked whether it may go on. No pass over a text ends a statement that has
/// read less, so one is not ended between two steps of its work for the few
/// passes every statement makes.
const READ_FREELY: u64 = 256 << 20;

/// A pass read `bytes` bytes of a statement's text. Readers that go over a
/// text once for each of its parts take time that grows with the square of
/// its length, wait for nothing and cannot fail: `statement_timeout`, a
/// `CancelRequest` and a client that left all went unheard for as long as
/// they took. Called by the readers the others are made of; past
/// [`READ_FREELY`] a statement that is to stop ends there ([`must_go_on`]),
/// and one asked to step aside does.
#[inline]
pub fn text_read(bytes: usize) {
    if bytes >= COUNTED_TEXT {
        count_text(bytes);
    }
}

/// [`text_read`] for the reader of an expression, which calls itself for each
/// part: some nested forms are read again at every level, and take for ever
/// with a text that is short. Not an error, which many callers take for "this
/// is no expression" and go on.
#[inline]
pub fn part_read(bytes: usize) {
    /// What reading a part costs beside its bytes.
    const A_PART: usize = 1 << 10;
    add_text(A_PART + bytes);
}

#[inline(never)]
fn count_text(bytes: usize) {
    #[cfg(test)]
    unwind_tests::read();
    add_text(bytes);
}

fn add_text(bytes: usize) {
    thread_local! {
        static READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    let read = READ.with(|r| {
        let read = r.get().saturating_add(bytes);
        r.set(if read < READ_STEP { read } else { 0 });
        read
    });
    if read < READ_STEP {
        return;
    }
    let far = STATEMENT_CANCEL
        .try_with(|c| {
            c.text_read.fetch_add(read as u64, Ordering::Relaxed).saturating_add(read as u64) > READ_FREELY
                && c.unbroken.load(Ordering::Relaxed) == 0
        })
        .unwrap_or(false);
    if far {
        must_go_on();
    }
}

/// Calls of the expression readers on one thread between two looks at the
/// statement.
const EXPRESSION_STEP: u32 = 1024;
/// What a statement may read of expressions, from one [`step`] to the next,
/// before it is asked whether it may go on: more than any written one has.
const EXPRESSIONS_FREELY: u64 = 64 * EXPRESSION_STEP as u64;
/// How long one hand-over of the worker does for such a reading, in
/// milliseconds: it most often goes on in the same turn of its task, and a
/// long list of values, which does not, hardly notices one in a while.
const READING_ASIDE_AGAIN: u64 = 100;
/// What one of them is taken to leave in memory ([`StatementCancel::holding`]).
const EXPRESSION_BYTES: u64 = 300;

/// A reader of expressions was called (`rql::expr::parse`, `parse_cond`). It
/// calls itself for each part, and for some shapes more than once for the
/// same part, so that a short text nested a few dozen deep is work without an
/// end, of texts too short for [`text_read`] to count. Past
/// [`EXPRESSIONS_FREELY`] the statement gives its worker to the others and is
/// asked now and then; once it is to stop, every later call fails at once,
/// for some callers take an error for "not this shape" and try the next.
/// What they make of it is not the statement's error: that is
/// [`ended_reading`].
///
/// `bytes` is the length of the text to read, and the answer is held for as
/// long as it is read. An expression that takes more calls than one of its
/// length has parts for is refused ([`TOO_FAR`]): nobody asks a statement
/// without a time limit to stop, and its trees would fill the memory.
#[inline]
pub(crate) fn expression_read(bytes: usize) -> Result<Reading, String> {
    let far = READING.with(|r| {
        let (depth, calls, most) = r.get();
        let (calls, most) = if depth == 0 { (0, CALLS_FREELY + CALLS_A_BYTE * bytes as u64) } else { (calls, most) };
        r.set((depth + 1, calls + 1, most));
        calls >= most
    });
    let reading = Reading(());
    if far {
        read_too_far()?;
    }
    let calls = EXPRESSION_CALLS.with(|calls| {
        let n = calls.get() + 1;
        calls.set(n);
        n
    });
    if calls >= EXPRESSION_STEP {
        count_expressions()?;
    }
    Ok(reading)
}

/// The error of an expression read out of all proportion: 54001, as
/// PostgreSQL's `statement_too_complex`.
const TOO_FAR: &str = "stack depth limit exceeded: an expression of the statement is too complex";
/// The calls of the readers that one expression may take: these, and so many
/// for each byte of it. One read once at every level takes less than one a
/// byte.
const CALLS_FREELY: u64 = 1 << 20;
const CALLS_A_BYTE: u64 = 64;

/// One expression, or a part of one, is being read ([`expression_read`]).
#[must_use]
pub(crate) struct Reading(());

impl Drop for Reading {
    fn drop(&mut self) {
        READING.with(|r| {
            let (depth, calls, most) = r.get();
            r.set((depth.saturating_sub(1), calls, most));
        });
    }
}

#[cold]
#[inline(never)]
fn read_too_far() -> Result<(), String> {
    let whole = STATEMENT_CANCEL
        .try_with(|c| {
            let whole = c.unbroken.load(Ordering::Relaxed) != 0;
            if !whole {
                c.read_too_far.store(true, Ordering::Relaxed);
            }
            whole
        })
        .unwrap_or(false);
    if whole {
        return Ok(());
    }
    // Every later call of the statement looks, and fails.
    EXPRESSION_CALLS.with(|calls| calls.set(EXPRESSION_STEP - 1));
    Err(TOO_FAR.to_string())
}

thread_local! {
    /// Calls of [`expression_read`] here not counted to a statement yet.
    static EXPRESSION_CALLS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// How deep the readers are in the expression this thread reads, their
    /// calls for it so far, and the most it may take.
    static READING: std::cell::Cell<(u32, u64, u64)> = const { std::cell::Cell::new((0, 0, 0)) };
}

#[cold]
#[inline(never)]
fn count_expressions() -> Result<(), String> {
    let ended = STATEMENT_CANCEL
        .try_with(|c| {
            let read = c.expressions_read.fetch_add(u64::from(EXPRESSION_STEP), Ordering::Relaxed);
            if c.unbroken.load(Ordering::Relaxed) != 0 {
                return None;
            }
            if c.read_too_far.load(Ordering::Relaxed) {
                return Some(TOO_FAR.to_string());
            }
            if read < EXPRESSIONS_FREELY {
                return None;
            }
            let aside = c.aside_at.load(Ordering::Relaxed);
            if aside == 0 || c.ran_ms() >= aside + READING_ASIDE_AGAIN {
                c.step_aside.store(true, Ordering::Release);
            }
            let reason = c.tripped()?;
            c.ended_reading.store(true, Ordering::Relaxed);
            Some(reason.eval_error().as_str().to_string())
        })
        .ok()
        .flatten();
    // Left one short of the next look when it is to stop: every call looks.
    EXPRESSION_CALLS.with(|calls| calls.set(if ended.is_some() { EXPRESSION_STEP - 1 } else { 0 }));
    ended.map_or(Ok(()), Err)
}

/// [`StatementCancel::ended_reading`] of the current statement.
#[inline]
pub(crate) fn ended_reading() -> Option<&'static str> {
    STATEMENT_CANCEL.try_with(|c| c.ended_reading()).ok().flatten()
}

/// While it lives, neither [`text_read`] nor [`expression_read`] ends the
/// statement: one that is to stop does so at its next ordinary check, as an
/// error.
#[must_use]
pub(crate) struct Unbroken(Option<Arc<StatementCancel>>);

/// Held over a step that is finished or undone by hand (a table's files
/// replaced, a commit): an unwind out of it skipped the undoing. And over the
/// reading of a stored CHECK for a write, which goes on without one that
/// cannot be read.
pub(crate) fn unbroken() -> Unbroken {
    let statement = current();
    if let Some(s) = &statement {
        s.unbroken.fetch_add(1, Ordering::Relaxed);
    }
    Unbroken(statement)
}

impl Drop for Unbroken {
    fn drop(&mut self) {
        if let Some(s) = &self.0 {
            s.unbroken.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Asks a statement to stop at a chosen read of its text, so a test need not
/// read 256 MB first: it unwinds there, or goes on to its next ordinary
/// check where nothing may break it.
#[cfg(test)]
pub(crate) mod unwind_tests {
    use super::*;

    tokio::task_local! {
        /// Counted reads still to come before the statement ends; 0 is never.
        static LEFT: Arc<AtomicU64>;
    }

    pub(super) fn read() {
        let Some(statement) = current() else { return };
        let ends = LEFT
            .try_with(|left| {
                let n = left.load(Ordering::Relaxed);
                left.store(n.saturating_sub(1), Ordering::Relaxed);
                n == 1
            })
            .unwrap_or(false);
        if ends {
            statement.flag(CancelReason::Timeout);
            if statement.unbroken.load(Ordering::Relaxed) == 0 {
                must_go_on();
            }
        }
    }

    /// `work`, its statement asked to stop at the `at`th counted read (from
    /// 1); whether it got that far.
    pub(crate) async fn ending_at<F: std::future::Future>(at: u64, work: F) -> (F::Output, bool) {
        let left = Arc::new(AtomicU64::new(at));
        let out = LEFT.scope(left.clone(), work).await;
        (out, left.load(Ordering::Relaxed) == 0)
    }

    /// A step that must finish is not ended by its reads, and the statement
    /// is once the step is over.
    #[test]
    fn an_unbroken_step_is_not_ended() {
        let signal = Arc::new(StatementCancel::new(None));
        STATEMENT_CANCEL.sync_scope(signal.clone(), || {
            signal.flag(CancelReason::UserRequest);
            let step = unbroken();
            text_read(300 << 20);
            drop(step);
            let ended = std::panic::catch_unwind(|| text_read(300 << 20)).unwrap_err();
            assert!(crate::core::stack_limit::said(&*ended).is_some());
        });
    }
}

/// The error of a statement the memory guard ended, if this one was, or of
/// one whose reading was ended ([`expression_read`]). Asked between the steps
/// of reading a large text, and before a write: a step that failed for it may
/// have been taken for a text that is no expression.
pub fn out_of_memory() -> Option<&'static str> {
    STATEMENT_CANCEL
        .try_with(|c| {
            if c.flagged.load(Ordering::Acquire) == 5 {
                return Some(crate::core::memory_guard::CANCELLED);
            }
            c.ended_reading()
        })
        .ok()
        .flatten()
}

/// Waits `span` without holding a runtime worker (`pg_sleep`), and stops
/// early with the reason's error when the current statement is cancelled:
/// `statement_timeout`, a `CancelRequest`, the client leaving. The signal is
/// polled, as a scan polls it, every [`SLEEP_SLICE`] at most.
pub async fn sleep(span: std::time::Duration) -> Result<(), EvalError> {
    let end = Instant::now().checked_add(span);
    loop {
        if let Some(reason) = tripped() {
            return Err(reason.eval_error());
        }
        let left = match end {
            Some(end) => end.saturating_duration_since(Instant::now()),
            None => SLEEP_SLICE,
        };
        if left.is_zero() {
            return Ok(());
        }
        tokio::time::sleep(left.min(SLEEP_SLICE)).await;
    }
}

/// A row's `pg_sleep` of `span` (`until`: to an instant that far off), left
/// for the statement to wait ([`sleeping_after`]). `false`: nobody would.
pub(crate) fn owe_sleep(span: std::time::Duration, until: bool) -> bool {
    STATEMENT_CANCEL
        .try_with(|c| {
            let mut owed = c.owed_sleep.lock();
            let Some(owed) = owed.as_mut() else { return false };
            match until.then(|| Instant::now().checked_add(span)).flatten() {
                Some(at) => owed.until = owed.until.max(Some(at)),
                None => owed.span = owed.span.saturating_add(span),
            }
            true
        })
        .unwrap_or(false)
}

/// Runs `read`, a query whose select list sleeps for each row
/// (`no_from::sleeps_per_row`), then waits as long as its rows' calls ask:
/// the evaluator cannot wait without holding its worker. By then the read has
/// let go of its locks. An answer (tag 3) that failed waits nothing.
pub(crate) async fn sleeping_after<F: std::future::Future<Output = Vec<u8>>>(read: F) -> Vec<u8> {
    // Not learned: a learned run does not come this way, and nobody would wait.
    crate::core::rql::prepared::note_rewritten();
    match current() {
        Some(statement) => slept(&statement, read).await,
        None => {
            let own = Arc::new(StatementCancel::new(None));
            STATEMENT_CANCEL.scope(own.clone(), slept(&own, read)).await
        }
    }
}

async fn slept<F: std::future::Future<Output = Vec<u8>>>(statement: &StatementCancel, read: F) -> Vec<u8> {
    *statement.owed_sleep.lock() = Some(OwedSleep::default());
    let answer = read.await;
    let owed = statement.owed_sleep.lock().take().unwrap_or_default();
    if answer.first() == Some(&3) {
        return answer;
    }
    let until = owed.until.map_or(std::time::Duration::ZERO, |at| at.saturating_duration_since(Instant::now()));
    match sleep(owed.span.max(until)).await {
        Ok(()) => answer,
        Err(e) => {
            let mut failed = vec![3u8];
            failed.extend_from_slice(e.as_str().as_bytes());
            failed
        }
    }
}

/// How often [`sleep`] looks at the statement's cancel signal.
pub const SLEEP_SLICE: std::time::Duration = std::time::Duration::from_millis(10);

/// Runs `fut` as a statement whose table-lock waits are bounded by
/// `lock_timeout = ms`, for tests driving the engine below the wire.
#[cfg(any(test, feature = "test_tokens"))]
pub async fn with_lock_timeout<F: std::future::Future>(ms: u64, fut: F) -> F::Output {
    STATEMENT_CANCEL
        .scope(Arc::new(StatementCancel::new(None).with_lock_timeout(ms)), fut)
        .await
}

/// The current statement's owner has begun as `id`. The first one is the
/// statement's; a later scope's within it is another's.
pub fn note_owner(id: crate::core::mvcc::TxId) {
    let _ = STATEMENT_CANCEL.try_with(|c| {
        c.act_for(id);
        if let Some(cell) = &c.owner_cell {
            let mut owner = cell.lock();
            if owner.1 == crate::core::mvcc::transaction::NO_TX {
                owner.1 = id;
            }
        }
    });
}

/// The current statement runs in the block whose transaction is `id`
/// (`owner::under`), for [`lock_owners`].
pub fn note_block(id: crate::core::mvcc::TxId) {
    let _ = STATEMENT_CANCEL.try_with(|c| c.act_for(id));
}

/// Whom each connection's statements act for: the process id, the database,
/// and the lock owners of its running statement and of its last one (an idle
/// block's). An id that has ended owns nothing, so a stale one names no lock.
pub fn lock_owners() -> Vec<(i32, String, [crate::core::mvcc::TxId; 2])> {
    let sessions: Vec<Arc<SessionCancel>> =
        registry().lock().unwrap_or_else(|e| e.into_inner()).values().cloned().collect();
    sessions
        .into_iter()
        .map(|s| {
            let running = s
                .current
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map_or(crate::core::mvcc::transaction::NO_TX, |c| c.acts_for.load(Ordering::Relaxed));
            let database = s.activity.lock().unwrap_or_else(|e| e.into_inner()).database.clone();
            (s.pid, database, [running, s.acted_for.load(Ordering::Relaxed)])
        })
        .collect()
}

/// The current statement's `lock_timeout`; no bound outside a statement.
pub fn lock_timeout() -> crate::core::mvcc::table_locks::LockTimeout {
    use crate::core::mvcc::table_locks::LockTimeout;
    let own = STATEMENT_CANCEL.try_with(|c| c.lock_timeout()).unwrap_or(LockTimeout::Unbounded);
    match (LOCKS_AT_MOST.try_with(|most| *most), own) {
        (Ok(most), LockTimeout::After(own)) => LockTimeout::After(own.min(most)),
        (Ok(most), LockTimeout::Unbounded) => LockTimeout::After(most),
        (Err(_), own) => own,
    }
}

tokio::task_local! {
    /// The longest a lock is waited for by a step of the statement
    /// ([`locks_at_most`]).
    static LOCKS_AT_MOST: std::time::Duration;
}

/// Runs `fut`, whose waits for a lock end after `most` as they do at
/// `lock_timeout`, or at that when it is shorter.
pub(crate) async fn locks_at_most<F: std::future::Future>(most: std::time::Duration, fut: F) -> F::Output {
    LOCKS_AT_MOST.scope(most, fut).await
}

/// The limit of the [`locks_at_most`] this runs under: for a step on a task
/// of its own, which does not inherit it.
pub(crate) fn locks_most() -> Option<std::time::Duration> {
    LOCKS_AT_MOST.try_with(|most| *most).ok()
}

/// The levels a recursive CTE of the current statement may fill; `None` for
/// no limit of its session's.
pub(crate) fn recursion_levels() -> Option<u32> {
    STATEMENT_CANCEL.try_with(|c| c.recursion_levels).ok().flatten()
}

// ------------------------------------------------------------ CancelRequest

/// One connection's cancellation target: the secret key it was handed in
/// `BackendKeyData`, and the statement it is running right now, if any.
///
/// The slot holds the running statement's own [`StatementCancel`], never a
/// session-wide flag. A `CancelRequest` flags exactly the statement it found in
/// the slot, so one that arrives after that statement has finished trips a
/// signal nothing reads any more — it can never stop the *next* statement.
pub struct SessionCancel {
    key: [u8; 4],
    /// The process id it is registered under; 0 for a native token's.
    pid: i32,
    current: std::sync::Mutex<Option<Arc<StatementCancel>>>,
    /// Whom its last statement acted for: the owner of an idle block's locks.
    acted_for: AtomicU64,
    /// The connection's own session, for a native token's: a statement run
    /// under a token is the connection's too, so `pg_stat_activity` shows it
    /// and `pg_cancel_backend` finds it.
    outer: Option<Arc<SessionCancel>>,
    /// `pg_terminate_backend` ended this session ([`SessionCancel::terminate`]).
    terminated: std::sync::atomic::AtomicBool,
    /// Wakes the session's read, which then ends as at the end of its input.
    reading: futures::task::AtomicWaker,
    /// What a session without a read to wake does when it is ended (native).
    ended: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// What the session's statements are the parts of: a procedure or a batch
    /// another protocol's front end runs here one statement at a time
    /// (`proxied::PgBridge::begin_whole`). A cancel stops it with the
    /// statement running, and none of them runs past its end.
    whole: std::sync::Mutex<Option<Arc<StatementCancel>>>,
    /// What `pg_stat_activity` reports for this session.
    pub activity: std::sync::Mutex<Activity>,
    /// Its client has left ([`client_left`]): so it has for every statement
    /// that starts now.
    left: std::sync::atomic::AtomicBool,
    /// How this session's next aggregate fold ends, for a shard taking part
    /// in a cluster fan-out (sharding-plan.md B1c). Set by the shard's
    /// rshard endpoint between statements, read by the fold.
    #[cfg(feature = "sharding")]
    pub fold: std::sync::Mutex<Fold>,
    /// The session is running one shard's part of a fan-out: a keyless read
    /// may read just the ranges this shard owns. Otherwise such a read fails
    /// RDB02, since inside a routed statement it would silently miss every
    /// other shard's rows (sharding-plan.md B1a.4).
    #[cfg(feature = "sharding")]
    pub fan_out_part: std::sync::atomic::AtomicBool,
    /// ...of a write of a reference table, which every shard makes alike.
    #[cfg(feature = "sharding")]
    pub on_every_copy: std::sync::atomic::AtomicBool,
    /// The shard's ownership a fan-out part is answered under: the one in
    /// force when the request carrying the part was accepted at its map
    /// epoch. A map installed while the part runs changes nothing it reads,
    /// so every shard's part of one fan-out answers for one epoch's ranges.
    #[cfg(feature = "sharding")]
    pub part_owned: std::sync::Mutex<Option<std::sync::Arc<crate::core::shard::ownership::Ownership>>>,
    /// A gateway opened the session, for a client of its own.
    #[cfg(feature = "sharding")]
    by_gateway: std::sync::atomic::AtomicBool,
    /// ...whose login is kept to this shard: it has no other.
    #[cfg(feature = "sharding")]
    pinned: std::sync::atomic::AtomicBool,
    /// That client named this shard, by a route key of its own
    /// (`SET rdb.shard_named`).
    #[cfg(feature = "sharding")]
    named: std::sync::atomic::AtomicBool,
    /// ...or its gateway did, as no other shard has the database.
    #[cfg(feature = "sharding")]
    alone: std::sync::atomic::AtomicBool,
    /// The session's zone, and whether it is a MySQL or SQL Server client's
    /// (`statement_clock::front_end`), and may sum a boolean
    /// (`aggregate::booleans_are_numbers`): what its statements' parts on the
    /// other shards are read by. And how deep they may recurse
    /// (`cte::RECURSION_PARAMETER`).
    #[cfg(feature = "sharding")]
    pub read_by: std::sync::Mutex<(crate::core::session_zone::SessionZone, bool, bool, Option<u32>)>,
    /// What the session has to tell its gateway, sent with its next answer
    /// (`pgwire::gateway_report`); `None` for one whose gateway did not ask.
    #[cfg(feature = "sharding")]
    reports: std::sync::Mutex<Option<Vec<(&'static str, String)>>>,
}

/// One session as `pg_stat_activity` lists it: who it is, where from, and
/// what it is doing. The statement text is kept redacted
/// (`core::redact::statement`), as every other place statement text reaches.
#[derive(Debug, Clone)]
pub struct Activity {
    pub user: String,
    pub database: String,
    pub application_name: String,
    pub client_addr: Option<std::net::IpAddr>,
    pub client_port: Option<u16>,
    pub backend_start: std::time::SystemTime,
    pub xact_start: Option<std::time::SystemTime>,
    pub query_start: Option<std::time::SystemTime>,
    pub state_change: std::time::SystemTime,
    /// `active`, `idle`, `idle in transaction` or `idle in transaction
    /// (aborted)`; `starting` until the session is established.
    pub state: &'static str,
    pub query: String,
    /// The protocol the client speaks: `postgres`, `native`, `mysql` or
    /// `tds` (both run through a pgwire session), or `proxied` for a
    /// session a gateway opened.
    pub protocol: &'static str,
}

impl Activity {
    fn started() -> Self {
        let now = std::time::SystemTime::now();
        Activity {
            user: String::new(),
            database: String::new(),
            application_name: String::new(),
            client_addr: None,
            client_port: None,
            backend_start: now,
            xact_start: None,
            query_start: None,
            state_change: now,
            state: "starting",
            query: String::new(),
            protocol: "postgres",
        }
    }
}

impl SessionCancel {
    fn new(key: [u8; 4], pid: i32, outer: Option<Arc<SessionCancel>>) -> Self {
        SessionCancel {
            key,
            pid,
            current: std::sync::Mutex::new(None),
            whole: std::sync::Mutex::new(None),
            left: std::sync::atomic::AtomicBool::new(false),
            acted_for: AtomicU64::new(crate::core::mvcc::transaction::NO_TX),
            outer,
            terminated: std::sync::atomic::AtomicBool::new(false),
            reading: futures::task::AtomicWaker::new(),
            ended: std::sync::Mutex::new(None),
            activity: std::sync::Mutex::new(Activity::started()),
            #[cfg(feature = "sharding")]
            fold: std::sync::Mutex::new(Fold::Normal),
            #[cfg(feature = "sharding")]
            fan_out_part: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "sharding")]
            on_every_copy: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "sharding")]
            part_owned: std::sync::Mutex::new(None),
            #[cfg(feature = "sharding")]
            by_gateway: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "sharding")]
            pinned: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "sharding")]
            named: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "sharding")]
            alone: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "sharding")]
            read_by: std::sync::Mutex::new(Default::default()),
            #[cfg(feature = "sharding")]
            reports: std::sync::Mutex::new(None),
        }
    }

    /// The session's gateway asked to be told what it holds.
    #[cfg(feature = "sharding")]
    pub(crate) fn ask_reports(&self) {
        self.reports.lock().unwrap_or_else(|e| e.into_inner()).get_or_insert_with(Vec::new);
    }

    #[cfg(feature = "sharding")]
    pub(crate) fn reports_asked(&self) -> bool {
        self.reports.lock().unwrap_or_else(|e| e.into_inner()).is_some()
    }

    /// Leaves `more` to be sent with the session's next answer.
    #[cfg(feature = "sharding")]
    pub(crate) fn report(&self, more: Vec<(&'static str, String)>) {
        if let Some(waiting) = self.reports.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            waiting.extend(more);
        }
    }

    /// Takes what [`Self::report`] left.
    #[cfg(feature = "sharding")]
    pub(crate) fn take_reports(&self) -> Vec<(&'static str, String)> {
        self.reports.lock().unwrap_or_else(|e| e.into_inner()).as_mut().map(std::mem::take).unwrap_or_default()
    }

    /// The session of the connection: itself, or the one a native token's
    /// belongs to.
    fn connection(&self) -> &SessionCancel {
        self.outer.as_deref().unwrap_or(self)
    }

    /// The session is a gateway's, for a client of its own. `pinned`: one
    /// whose login is kept to this shard.
    #[cfg(feature = "sharding")]
    pub(crate) fn opened_by_a_gateway(&self, pinned: bool) {
        self.pinned.store(pinned, std::sync::atomic::Ordering::Release);
        self.by_gateway.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Whether the session is a gateway's whose login may run on any shard.
    #[cfg(feature = "sharding")]
    pub(crate) fn roams(&self) -> bool {
        use std::sync::atomic::Ordering::Acquire;
        let c = self.connection();
        c.by_gateway.load(Acquire) && !c.pinned.load(Acquire)
    }

    /// Whether the gateway's client named this shard itself.
    #[cfg(feature = "sharding")]
    pub(crate) fn shard_named(&self, named: bool) {
        let c = self.connection();
        c.alone.store(false, std::sync::atomic::Ordering::Release);
        c.named.store(named, std::sync::atomic::Ordering::Release);
    }

    /// The gateway found the database on this shard alone: as if its client
    /// had named the shard, but for what concerns more than the database.
    #[cfg(feature = "sharding")]
    pub(crate) fn has_the_database_alone(&self) {
        let c = self.connection();
        c.alone.store(true, std::sync::atomic::Ordering::Release);
        c.named.store(true, std::sync::atomic::Ordering::Release);
    }

    /// See [`Self::has_the_database_alone`].
    #[cfg(feature = "sharding")]
    pub(crate) fn is_for_a_database_alone(&self) -> bool {
        self.connection().alone.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Whether a gateway chose this shard for its client, who does not know
    /// that its statement runs on one shard alone.
    #[cfg(feature = "sharding")]
    pub(crate) fn sent_by_the_gateways_choice(&self) -> bool {
        use std::sync::atomic::Ordering::Acquire;
        let c = self.connection();
        c.by_gateway.load(Acquire) && !c.named.load(Acquire)
    }

    /// The process id `pg_stat_activity` lists this session under; 0 outside
    /// a registered one.
    pub fn pid(&self) -> i32 {
        self.connection().pid
    }

    /// Ends the session, as `pg_terminate_backend` does: the statement it is
    /// running is cancelled, its open block rolled back, and nothing more is
    /// taken from it.
    pub fn terminate(&self) {
        let session = self.connection();
        session.terminated.store(true, Ordering::Release);
        session.flag_current(CancelReason::UserRequest);
        session.reading.wake();
        let ended = session.ended.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(ended) = ended {
            ended();
        }
    }

    /// Whether [`Self::terminate`] ended the session.
    pub fn is_terminated(&self) -> bool {
        self.connection().terminated.load(Ordering::Acquire)
    }

    /// Notes the task whose read waits for this session's client. The caller
    /// asks [`Self::is_terminated`] after it, so an end between the two is
    /// not missed.
    pub fn reading(&self, waker: &std::task::Waker) {
        self.connection().reading.register(waker);
    }

    /// Runs `then` when the session is ended; at once if it has been.
    pub fn when_terminated(&self, then: Box<dyn FnOnce() + Send>) {
        let session = self.connection();
        {
            let mut ended = session.ended.lock().unwrap_or_else(|e| e.into_inner());
            if !session.terminated.load(Ordering::Acquire) {
                *ended = Some(then);
                return;
            }
        }
        then();
    }

    /// `SET application_name`, for `pg_stat_activity`.
    pub fn set_application_name(&self, name: &str) {
        let mut a = self.connection().activity.lock().unwrap_or_else(|e| e.into_inner());
        if a.application_name != name {
            a.application_name = name.to_string();
        }
    }

    /// Records the statement this session starts running, for
    /// `pg_stat_activity`.
    pub fn statement_started(&self, text: &str) {
        if let Some(outer) = &self.outer {
            return outer.statement_started(text);
        }
        let now = std::time::SystemTime::now();
        // Its own database's encrypted columns alone decide what is cut.
        // Outside the lock, since that looks the database up.
        let query = if crate::core::column_crypto::any() {
            let database = self.activity.lock().unwrap_or_else(|e| e.into_inner()).database.clone();
            crate::core::redact::in_database(&database, || crate::core::redact::statement(text))
        } else {
            crate::core::redact::statement(text)
        };
        let mut a = self.activity.lock().unwrap_or_else(|e| e.into_inner());
        a.query = query;
        a.query_start = Some(now);
        a.state = "active";
        a.state_change = now;
        if a.xact_start.is_none() {
            a.xact_start = Some(now);
        }
    }

    /// Records the session waiting for its client again, with the
    /// transaction status its `ReadyForQuery` carries (`I`, `T` or `E`).
    pub fn became_idle(&self, status: u8) {
        if let Some(outer) = &self.outer {
            return outer.became_idle(status);
        }
        let now = std::time::SystemTime::now();
        // Between two statements of what a front end runs as one: its client
        // is still waiting.
        let goes_on = self.whole.lock().unwrap_or_else(|e| e.into_inner()).is_some();
        let mut a = self.activity.lock().unwrap_or_else(|e| e.into_inner());
        if status == b'I' {
            a.xact_start = None;
        } else if a.xact_start.is_none() {
            a.xact_start = Some(now);
        }
        if goes_on {
            return;
        }
        a.state = match status {
            b'T' => "idle in transaction",
            b'E' => "idle in transaction (aborted)",
            _ => "idle",
        };
        a.state_change = now;
    }
}

/// Every live pgwire session's process id and activity, for
/// `pg_stat_activity`.
/// How far past its deadline a statement runs before the watch logs it: its
/// cancel was not seen (a wait or a loop that does not ask), or it is
/// finishing work it cannot leave half done.
pub const OVERRUN_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a statement with no deadline runs before the watch logs it.
pub const UNBOUNDED_LOG_AFTER: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// One line per running statement: who runs it, where, for how long, and
/// its text with its literals blanked (`redact::blank_literals`), so the
/// log never holds a customer's values.
fn describe(pid: i32, s: &SessionCancel, statement: &StatementCancel, now: Instant) -> String {
    let a = s.activity.lock().unwrap_or_else(|e| e.into_inner());
    let mut text = crate::core::redact::blank_literals(&a.query);
    if text.len() > 300 {
        let mut cut = 300;
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
        text.push('…');
    }
    let ran = now.saturating_duration_since(statement.started).as_secs();
    let limit = match statement.deadline {
        Some(at) => format!("{} s", at.saturating_duration_since(statement.started).as_secs()),
        None => "none".to_string(),
    };
    format!(
        "pid {pid}, {} {}@{}: running {ran} s (limit {limit}), {}: {text}",
        a.protocol, a.user, a.database, a.state
    )
}

/// Statements that should have ended and have not, each once: past their
/// deadline by [`OVERRUN_GRACE`], or with no deadline past
/// [`UNBOUNDED_LOG_AFTER`]. A statement that never sees its cancel holds its
/// locks for ever, and everything behind them waits: on 2026-12-12 a hosted
/// database refused every statement for an hour, and nothing in its log
/// said why.
pub fn overrun_lines() -> Vec<String> {
    let now = Instant::now();
    let sessions: Vec<(i32, Arc<SessionCancel>)> =
        registry().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(pid, s)| (*pid, s.clone())).collect();
    let mut out = Vec::new();
    for (pid, s) in sessions {
        let Some(statement) = s.running() else { continue };
        let over = match statement.deadline {
            Some(at) => now >= at + OVERRUN_GRACE,
            None => now.saturating_duration_since(statement.started) >= UNBOUNDED_LOG_AFTER,
        };
        if over && !statement.overrun_logged.swap(true, Ordering::AcqRel) {
            out.push(describe(pid, &s, &statement, now));
        }
    }
    out
}

/// Every statement running now, described as [`overrun_lines`] does: what
/// a shutdown that cannot drain logs, so a stuck one is named before the
/// process is killed.
pub fn running_lines() -> Vec<String> {
    let now = Instant::now();
    let sessions: Vec<(i32, Arc<SessionCancel>)> =
        registry().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(pid, s)| (*pid, s.clone())).collect();
    let mut out = Vec::new();
    for (pid, s) in sessions {
        if let Some(statement) = s.running() {
            out.push(describe(pid, &s, &statement, now));
        }
    }
    out
}

/// Starts the overrun watch, once per process, on the running runtime:
/// every 5 s, [`overrun_lines`] go to the log at warn, which every
/// deployment keeps.
pub fn start_overrun_watch() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
    STARTED.call_once(|| {
        runtime.spawn(async {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                for line in overrun_lines() {
                    log::warn!("statement past its limit and still running: {line}");
                }
            }
        });
    });
}

/// The transactions open now, blocks and single statements alike, by session
/// and start: what a handover waits for ([`crate::handover`]). A session's
/// next transaction has another start.
pub fn open_transactions() -> Vec<(i32, std::time::SystemTime)> {
    let sessions: Vec<(i32, Arc<SessionCancel>)> =
        registry().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(pid, s)| (*pid, s.clone())).collect();
    sessions
        .into_iter()
        .filter(|(_, s)| !s.is_terminated())
        .filter_map(|(pid, s)| s.activity.lock().unwrap_or_else(|e| e.into_inner()).xact_start.map(|at| (pid, at)))
        .collect()
}

pub fn activities() -> Vec<(i32, Activity)> {
    let sessions: Vec<(i32, Arc<SessionCancel>)> =
        registry().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(pid, s)| (*pid, s.clone())).collect();
    let mut out: Vec<(i32, Activity)> = sessions
        .into_iter()
        // An ended session is gone, though its client may not have hung up.
        .filter(|(_, s)| !s.is_terminated())
        .map(|(pid, s)| (pid, s.activity.lock().unwrap_or_else(|e| e.into_inner()).clone()))
        .collect();
    out.sort_by_key(|(pid, _)| *pid);
    out
}

/// Where the client of the session `pid` speaks from: `None` when it is not
/// over TCP, and for no session.
pub(crate) fn client_of(pid: i32) -> Option<(std::net::IpAddr, u16)> {
    let session = registry().lock().unwrap_or_else(|e| e.into_inner()).get(&pid).cloned()?;
    let activity = session.activity.lock().unwrap_or_else(|e| e.into_inner());
    Some((activity.client_addr?.to_canonical(), activity.client_port?))
}

/// See [`SessionCancel::fold`].
#[cfg(feature = "sharding")]
#[derive(Debug, Default)]
pub enum Fold {
    /// Finish as usual.
    #[default]
    Normal,
    /// Stop before finishing: the folder's partial goes here
    /// (`Folder::export_partial`) and the statement returns no group.
    Partial(Option<Vec<u8>>),
    /// Merge these peers' partials before finishing; emptied (and marked
    /// consumed) by the fold that merged them.
    Coordinator { partials: Vec<Vec<u8>>, consumed: bool },
}

impl SessionCancel {
    /// Stops the statement running now, if one is, for `reason`, and what it
    /// is a part of. `false` when none is running. A deadlock's victim is the
    /// statement that waits and no more: a procedure's handler or a CATCH
    /// takes that error, and tries again.
    pub fn flag_current(&self, reason: CancelReason) -> bool {
        // The whole first: a part that starts meanwhile finds it asked to
        // stop ([`Self::publish`]).
        let mut stopped = false;
        for slot in [&self.whole, &self.current] {
            if reason == CancelReason::Deadlock && std::ptr::eq(slot, &self.whole) {
                continue;
            }
            if let Some(statement) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
                statement.flag(reason);
                stopped = true;
            }
        }
        stopped
    }

    /// Makes the statements to come parts of `whole`, or with `None` of
    /// nothing. One that was asked to stop passes that on to the next.
    #[cfg_attr(not(any(feature = "mysql_wire", feature = "mssql_wire", feature = "sharding")), allow(dead_code))]
    pub(crate) fn set_whole(&self, whole: Option<Arc<StatementCancel>>) {
        let mut slot = self.whole.lock().unwrap_or_else(|e| e.into_inner());
        if let (Some(old), Some(new)) = (slot.as_ref(), whole.as_ref()) {
            if let Some(reason) = old.asked() {
                new.flag(reason);
            }
        }
        *slot = whole;
    }

    /// When what the session's statements are parts of must have ended.
    pub(crate) fn whole_ends(&self) -> Option<Instant> {
        self.whole.lock().unwrap_or_else(|e| e.into_inner()).as_ref().and_then(|w| w.deadline)
    }

    /// Whether the client of this session, or of the connection it is
    /// within, has left ([`client_left`]).
    fn has_left(&self) -> bool {
        self.left.load(Ordering::Acquire) || self.connection().left.load(Ordering::Acquire)
    }

    /// Tells what runs now that its client has left. Whether anything runs.
    fn tell_left(&self) -> bool {
        let mut any = false;
        for slot in [&self.whole, &self.current] {
            if let Some(statement) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
                statement.client_left();
                any = true;
            }
        }
        any
    }

    /// The statement running, or what it is a part of.
    fn running(&self) -> Option<Arc<StatementCancel>> {
        let whole = self.whole.lock().unwrap_or_else(|e| e.into_inner()).clone();
        whole.or_else(|| self.current.lock().unwrap_or_else(|e| e.into_inner()).clone())
    }

    /// Makes `statement` the one a `CancelRequest` for this session stops,
    /// until the returned guard is dropped.
    ///
    /// The guard clears the slot on every way out of the statement — a
    /// return, an error, the future being dropped — and only if the slot
    /// still holds *this* statement, so a guard outliving its statement
    /// cannot clear its successor.
    pub fn publish(self: &Arc<Self>, statement: Arc<StatementCancel>) -> PublishedStatement {
        statement.published.fetch_add(1, Ordering::Relaxed);
        let put = |session: &SessionCancel| {
            let was = session.current.lock().unwrap_or_else(|e| e.into_inner()).replace(statement.clone());
            was.as_ref().map(Arc::downgrade)
        };
        let around = [put(self), self.outer.as_deref().and_then(put)];
        for session in std::iter::once(self).chain(self.outer.as_ref()) {
            let stopped = session.whole.lock().unwrap_or_else(|e| e.into_inner()).as_ref().and_then(|w| w.asked());
            if let Some(reason) = stopped {
                statement.flag(reason);
            }
        }
        // After the slots are set: who ends the session, or says that its
        // client has left, finds the statement there, or the statement finds
        // that it was said. (Ended while its last statement was finishing:
        // this one is not run.)
        if self.is_terminated() {
            statement.flag(CancelReason::UserRequest);
        }
        if self.has_left() {
            statement.client_left();
        }
        PublishedStatement {
            session: self.clone(),
            statement,
            around,
        }
    }
}

/// Clears a session's cancel slot when its statement ends. See
/// [`SessionCancel::publish`].
pub struct PublishedStatement {
    session: Arc<SessionCancel>,
    statement: Arc<StatementCancel>,
    /// The statement this one runs inside of: it is the session's again when
    /// this one is done. With nothing put back it ran on unseen by a cancel
    /// request and by the memory guard. The session's own, and that of the
    /// connection a token's session belongs to.
    around: [Option<std::sync::Weak<StatementCancel>>; 2],
}

impl Drop for PublishedStatement {
    fn drop(&mut self) {
        self.statement.published.fetch_sub(1, Ordering::Relaxed);
        let owner = self.statement.acts_for.load(Ordering::Relaxed);
        let around = std::mem::take(&mut self.around);
        for (session, around) in std::iter::once(&self.session).chain(self.session.outer.as_ref()).zip(around) {
            if owner != crate::core::mvcc::transaction::NO_TX {
                session.acted_for.store(owner, Ordering::Relaxed);
            }
            let mut slot = session.current.lock().unwrap_or_else(|e| e.into_inner());
            if slot.as_ref().is_some_and(|s| Arc::ptr_eq(s, &self.statement)) {
                // One that has ended meanwhile is not the session's again.
                let around = around.and_then(|s| s.upgrade());
                *slot = around.filter(|s| s.published.load(Ordering::Relaxed) > 0);
            }
        }
    }
}

/// A connection's entry in the cancel registry, removed when dropped.
pub struct CancelRegistration {
    /// The "process id" sent in `BackendKeyData`: unique per live session in
    /// this process, which a real process id is not — every session here
    /// shares one.
    pub pid: i32,
    /// The secret half, as sent.
    pub key: i32,
    pub session: Arc<SessionCancel>,
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        registry().lock().unwrap_or_else(|e| e.into_inner()).remove(&self.pid);
    }
}

/// The live session registered under `pid`.
pub fn session_by_pid(pid: i32) -> Option<Arc<SessionCancel>> {
    registry().lock().unwrap_or_else(|e| e.into_inner()).get(&pid).cloned()
}

/// Every client statement running now, from pgwire (and the protocols it
/// fronts) and from native queries run under a token: what the memory guard
/// chooses among. Internal work (replication and Raft apply, vacuum) is not
/// here and is never chosen.
pub fn running_statements() -> Vec<Arc<StatementCancel>> {
    running_by_database().into_iter().map(|(_, statement)| statement).collect()
}

/// [`running_statements`], each with the database it runs in.
pub(crate) fn running_by_database() -> Vec<(String, Arc<StatementCancel>)> {
    let running = |session: &SessionCancel| session.current.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut out = Vec::new();
    let mut take = |session: &SessionCancel, statement| {
        out.push((session.activity.lock().unwrap_or_else(|e| e.into_inner()).database.clone(), statement));
    };
    for session in registry().lock().unwrap_or_else(|e| e.into_inner()).values() {
        if let Some(statement) = running(session) {
            take(session, statement);
        }
    }
    for session in tokens().lock().unwrap_or_else(|e| e.into_inner()).values() {
        let Some(statement) = running(session) else { continue };
        // The last one a registered connection began is that connection's
        // above; another it runs under a second token is not.
        let outer = session.outer.as_deref();
        let above = outer.is_some_and(|o| o.pid != 0 && running(o).is_some_and(|s| Arc::ptr_eq(&s, &statement)));
        if !above {
            take(session, statement);
        }
    }
    out
}

/// Ends what has run longer than its database allows a statement now
/// ([`StatementCancel::held_to_limit`]): `limit` is what one allows, in
/// milliseconds. A statement has the end it was given when it began, which a
/// limit set since does not move. A front end's loop that sends its session
/// nothing is among them.
pub(crate) fn end_past_limits(limit: impl Fn(&str) -> Option<u64>) {
    let mut running: Vec<(String, Arc<StatementCancel>)> = Vec::new();
    let mut look = |session: &SessionCancel| {
        for slot in [&session.whole, &session.current] {
            let Some(statement) = slot.lock().unwrap_or_else(|e| e.into_inner()).clone() else { continue };
            if statement.held_to_limit && statement.asked().is_none() {
                running.push((session.activity.lock().unwrap_or_else(|e| e.into_inner()).database.clone(), statement));
            }
        }
    };
    registry().lock().unwrap_or_else(|e| e.into_inner()).values().for_each(|s| look(s));
    tokens().lock().unwrap_or_else(|e| e.into_inner()).values().for_each(|s| look(s));
    // Asked for with no lock of this module held: the policy has its own.
    for (database, statement) in running {
        if limit(&database).is_some_and(|ms| ms > 0 && statement.started.elapsed().as_millis() > u128::from(ms)) {
            statement.flag(CancelReason::Timeout);
        }
    }
}

/// The client of the connection of `session` has left, as a gateway tells it:
/// what the connection runs, under a token too ([`register_token`]), and what
/// it still starts, ends, but for a write, which is finished
/// ([`StatementCancel::finishing`]). Whether anything was running.
pub(crate) fn client_left(session: &Arc<SessionCancel>) -> bool {
    session.left.store(true, Ordering::Release);
    let mut running = session.tell_left();
    for inner in tokens().lock().unwrap_or_else(|e| e.into_inner()).values() {
        if inner.outer.as_ref().is_some_and(|o| Arc::ptr_eq(o, session)) {
            running |= inner.tell_left();
        }
    }
    running
}

fn registry() -> &'static std::sync::Mutex<std::collections::HashMap<i32, Arc<SessionCancel>>> {
    static REGISTRY: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<i32, Arc<SessionCancel>>>,
    > = std::sync::OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// Process ids that name a connection and not a session of it: a MySQL
/// client's connection number, which outlives the sessions a `USE` opens. In
/// one numbering with the sessions', so that `KILL` of a number means one
/// thing. Locked after [`registry`].
fn numbers() -> &'static std::sync::Mutex<std::collections::HashSet<i32>> {
    static NUMBERS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<i32>>> = std::sync::OnceLock::new();
    NUMBERS.get_or_init(Default::default)
}

/// A connection's own number, given back when dropped.
pub(crate) struct ConnectionNumber(i32);

impl ConnectionNumber {
    #[cfg_attr(not(feature = "mysql_wire"), allow(dead_code))]
    pub(crate) fn new() -> Self {
        let map = registry().lock().unwrap_or_else(|e| e.into_inner());
        let mut numbers = numbers().lock().unwrap_or_else(|e| e.into_inner());
        let number = fresh_pid(crate::core::policy_hooks::installed(), |n| map.contains_key(&n) || numbers.contains(&n));
        numbers.insert(number);
        ConnectionNumber(number)
    }

    #[cfg_attr(not(feature = "mysql_wire"), allow(dead_code))]
    pub(crate) fn get(&self) -> u32 {
        self.0 as u32
    }
}

impl Drop for ConnectionNumber {
    fn drop(&mut self) {
        numbers().lock().unwrap_or_else(|e| e.into_inner()).remove(&self.0);
    }
}

/// Registers a new session under a fresh `(pid, key)`. `key` must come from a
/// cryptographic generator: it is all that stands between any client able to
/// open a connection and every other session's running statement.
pub fn register_session(key: [u8; 4]) -> CancelRegistration {
    start_overrun_watch();
    let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
    let pid = {
        let numbers = numbers().lock().unwrap_or_else(|e| e.into_inner());
        fresh_pid(crate::core::policy_hooks::installed(), |pid| map.contains_key(&pid) || numbers.contains(&pid))
    };
    let session = Arc::new(SessionCancel::new(key, pid, None));
    map.insert(pid, session.clone());
    CancelRegistration {
        pid,
        key: i32::from_be_bytes(key),
        session,
    }
}

/// A process id for a new session: positive, and not one `taken` says a live
/// session holds. Counted up, or drawn at random (`unordered`) where customers
/// share the process: the gap between two of one's own sessions counted the
/// sessions everybody else opened in between.
fn fresh_pid(unordered: bool, taken: impl Fn(i32) -> bool) -> i32 {
    static NEXT_PID: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(1);
    loop {
        let next = if unordered {
            let mut bytes = [0u8; 4];
            crate::auth::fill_random(&mut bytes);
            i32::from_be_bytes(bytes)
        } else {
            NEXT_PID.fetch_add(1, Ordering::Relaxed)
        };
        let candidate = next & 0x7fff_ffff;
        if candidate != 0 && !taken(candidate) {
            return candidate;
        }
    }
}

/// Answers a `CancelRequest`: stops the statement session `pid` is running, if
/// `key` is that session's key and a statement is running. Returns whether one
/// was flagged.
///
/// The key is compared in constant time, so the time a refusal takes says
/// nothing about how much of a guess was right. Nothing is reported back to
/// the requester either way, as in PostgreSQL.
pub fn cancel_request(pid: i32, key: i32) -> bool {
    let Some(session) = registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&pid)
        .cloned()
    else {
        return false;
    };
    if !keys_match(&session.key, &key.to_be_bytes()) {
        return false;
    }
    session.flag_current(CancelReason::UserRequest)
}

fn keys_match(a: &[u8; 4], b: &[u8; 4]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

// ------------------------------------------------- native cancel tokens

/// A native simple query's cancellation target, published under the token
/// its client chose (`\x01SIMPLE:cancel=<token>;`), for a `\x01CANCEL;<token>`
/// request on any connection of the same user to find.
///
/// The native protocol has no `BackendKeyData` to hand a key out in before
/// the statement runs, so the client picks the key itself. Tokens are scoped
/// by the database and the user that registered them, so two users choosing
/// the same token never meet, and a cancel can only ever stop its own user's
/// statement. The database is part of the user: roles are per database, and
/// `app` of one is not `app` of another.
/// While the token is registered the slot behaves exactly as a pgwire
/// session's does (see [`SessionCancel`]): each statement of the query
/// publishes itself in turn, and a cancel flags the one running.
pub struct TokenRegistration {
    key: TokenKey,
    session: Arc<SessionCancel>,
}

impl TokenRegistration {
    /// The slot a statement run under this token publishes itself in.
    pub fn session(&self) -> Arc<SessionCancel> {
        self.session.clone()
    }
}

impl Drop for TokenRegistration {
    fn drop(&mut self) {
        let mut map = tokens().lock().unwrap_or_else(|e| e.into_inner());
        if map
            .get(&self.key)
            .is_some_and(|s| Arc::ptr_eq(s, &self.session))
        {
            map.remove(&self.key);
        }
    }
}

/// The database's id (`Database::id`, never its name, which can be used
/// again), the user and the token.
type TokenKey = (u64, String, String);

type TokenMap = std::collections::HashMap<TokenKey, Arc<SessionCancel>>;

fn tokens() -> &'static std::sync::Mutex<TokenMap> {
    static TOKENS: std::sync::OnceLock<std::sync::Mutex<TokenMap>> = std::sync::OnceLock::new();
    TOKENS.get_or_init(Default::default)
}

/// Registers `token` for `user` of the database whose id is `database` until
/// the returned guard is dropped; `None` when that user already has a query
/// running under it (a client reusing a token it is still waiting on).
pub fn register_token(database: u64, user: &str, token: &str) -> Option<TokenRegistration> {
    let key = (database, user.to_string(), token.to_string());
    let mut map = tokens().lock().unwrap_or_else(|e| e.into_inner());
    if map.contains_key(&key) {
        return None;
    }
    // The connection's session when the request came over one, so that the
    // statement shows and can be stopped under its process id too, and its
    // database, limits and end of the connection hold for it.
    let outer = crate::pgwire::current_session_cancel().map(|s| s.outer.clone().unwrap_or(s));
    let activity = outer.as_ref().map(|o| o.activity.lock().unwrap_or_else(|e| e.into_inner()).clone());
    let session = SessionCancel::new([0; 4], 0, outer);
    if let Some(activity) = activity {
        *session.activity.lock().unwrap_or_else(|e| e.into_inner()) = activity;
    }
    let session = Arc::new(session);
    map.insert(key.clone(), session.clone());
    Some(TokenRegistration { key, session })
}

/// Answers a native `CANCEL`: stops the statement `user`'s query registered
/// under `token` in database `database` is running. Returns whether one was
/// flagged; `false` when no query holds the token, or one does but is between
/// two statements.
pub fn cancel_token(database: u64, user: &str, token: &str) -> bool {
    let session = tokens()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&(database, user.to_string(), token.to_string()))
        .cloned();
    let Some(session) = session else {
        return false;
    };
    session.flag_current(CancelReason::UserRequest)
}

#[cfg(test)]
mod peer_ask_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn counting(asked: &Arc<AtomicUsize>) -> Box<dyn Fn() -> bool + Send + Sync> {
        let asked = asked.clone();
        Box::new(move || {
            asked.fetch_add(1, Ordering::Relaxed);
            true
        })
    }

    /// A statement that has not yet run for `PEER_ASK_AFTER` puts no question
    /// to the socket, whatever the socket would have said.
    #[test]
    fn a_young_statement_does_not_ask_after_its_client() {
        let asked = Arc::new(AtomicUsize::new(0));
        let later = Instant::now() + std::time::Duration::from_secs(3600);
        let cancel = StatementCancel::new(None).watching_from(counting(&asked), later);
        for _ in 0..3 {
            assert!(cancel.tripped().is_none());
        }
        assert_eq!(asked.load(Ordering::Relaxed), 0);
        // Flagged out of band, it still stops: the delay is on the question only.
        cancel.flag(CancelReason::UserRequest);
        assert!(matches!(cancel.tripped(), Some(CancelReason::UserRequest)));
    }

    /// A handler that took its timeout lets it go on, but for one under a
    /// limit that is not its own.
    #[test]
    fn a_taken_timeout_is_not_met_again() {
        let late = || StatementCancel::new(Some(Instant::now()));
        let own = late();
        assert!(own.tripped().is_some());
        assert!(own.taken_by_a_handler());
        assert!(own.tripped().is_none());
        own.flag(CancelReason::MemoryBudget);
        assert!(!own.taken_by_a_handler());
        let held = late().held_to_limit(true);
        assert!(!held.taken_by_a_handler());
        assert!(held.tripped().is_some());
    }

    /// Once it has, every check asks, and a client that left stops it.
    #[test]
    fn a_statement_past_the_delay_asks_every_time() {
        let asked = Arc::new(AtomicUsize::new(0));
        let cancel = StatementCancel::new(None).watching_from(counting(&asked), Instant::now());
        assert!(matches!(cancel.tripped(), Some(CancelReason::ClientWentAway)));
        assert!(matches!(cancel.tripped(), Some(CancelReason::ClientWentAway)));
        assert_eq!(asked.load(Ordering::Relaxed), 2);
    }

    /// A write is finished for a client that left: without end on a server of
    /// one owner, for a while where customers share it.
    #[test]
    fn a_write_goes_on_without_its_client() {
        let asked = Arc::new(AtomicUsize::new(0));
        let left = |writes: bool| StatementCancel::new(None).finishing(writes).watching_from(counting(&asked), Instant::now());
        assert_eq!(left(true).tripped(), None);
        assert_eq!(left(false).tripped(), Some(CancelReason::ClientWentAway));
        let mut shared = left(true);
        shared.when_left = WhenLeft::GoesOnFor(std::time::Duration::from_millis(30));
        assert_eq!(shared.tripped(), None);
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(shared.tripped(), Some(CancelReason::ClientWentAway));
        // Its own limit and a cancel hold.
        let late = StatementCancel::new(Some(Instant::now())).finishing(true).watching_from(counting(&asked), Instant::now());
        assert_eq!(late.tripped(), Some(CancelReason::Timeout));
        let cancelled = left(true);
        cancelled.flag(CancelReason::UserRequest);
        assert_eq!(cancelled.tripped(), Some(CancelReason::UserRequest));
    }

    #[test]
    fn what_changes_something_is_told_from_what_reads() {
        for sql in [
            "INSERT INTO t SELECT g FROM generate_series(1, 9) g",
            "/* a */ update t set a = 1",
            "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
            "CREATE TABLE a AS SELECT 1",
            "SELECT 1 INTO a",
            "COPY t FROM STDIN",
            "COMMIT",
            "ALTER TABLE t ADD c int",
        ] {
            assert!(writes(sql), "{sql}");
        }
        for sql in [
            "SELECT 'x into y'",
            "(SELECT 1)",
            "with a as (select 1) select * from a",
            "DO $$ BEGIN LOOP END LOOP; END $$",
            "CALL p()",
            "EXPLAIN ANALYZE SELECT 1",
            "DECLARE c CURSOR WITH HOLD FOR SELECT 1",
            "MOVE ALL FROM c",
            "VACUUM FULL t",
            "COPY (SELECT 1) TO STDOUT",
            "",
        ] {
            assert!(!writes(sql), "{sql}");
        }
    }

    /// `watching` starts the delay at the statement, not at zero or never.
    #[test]
    fn watching_delays_the_first_question_by_the_constant() {
        let before = Instant::now();
        let cancel = StatementCancel::new(None).watching(Box::new(|| false));
        let from = cancel.ask_gone_from.expect("watching sets the moment");
        assert!(from >= before + PEER_ASK_AFTER);
        assert!(from <= Instant::now() + PEER_ASK_AFTER);
    }
}

#[cfg(test)]
mod turn_tests {
    use super::*;

    fn past() -> Arc<StatementCancel> {
        Arc::new(StatementCancel::new(Some(Instant::now())))
    }

    /// Turns until one ends, of at most a second's worth.
    fn turned() -> Result<(), String> {
        let until = Instant::now() + std::time::Duration::from_secs(1);
        while Instant::now() < until {
            turn(LOOK_AFTER)?;
        }
        Ok(())
    }

    #[test]
    fn a_loop_hears_its_statement() {
        let said = STATEMENT_CANCEL.sync_scope(past(), turned).unwrap_err();
        assert_eq!(said, CancelReason::Timeout.eval_error().as_str());
        assert!(turn(LOOK_AFTER).is_ok(), "nothing ends it outside a statement");
    }

    /// A caller that took the error for something else and answered all the
    /// same is found out.
    #[test]
    fn an_answer_cut_short_is_known() {
        STATEMENT_CANCEL.sync_scope(past(), || {
            assert_eq!(stopped_short(), None, "no loop was told to stop");
            let _ = turned();
            assert_eq!(stopped_short().as_deref(), Some(CancelReason::Timeout.eval_error().as_str()));
        });
    }

    /// A long computation on the only worker leaves it to the other tasks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_long_computation_leaves_its_worker() {
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let statement = tokio::spawn(async move {
            let other = ran.clone();
            tokio::spawn(async move { other.store(true, Ordering::Relaxed) });
            computing(true, || {
                let until = Instant::now() + std::time::Duration::from_secs(10);
                while !ran.load(Ordering::Relaxed) && Instant::now() < until {
                    std::thread::sleep(LOOK_EVERY);
                }
                ran.load(Ordering::Relaxed)
            })
        });
        assert!(statement.await.unwrap());
    }

    #[test]
    fn a_loop_that_cannot_fail_unwinds_but_not_out_of_an_unbroken_step() {
        STATEMENT_CANCEL.sync_scope(past(), || {
            let step = unbroken();
            for _ in 0..20 {
                must_turn(LOOK_AFTER);
                std::thread::sleep(LOOK_EVERY);
            }
            drop(step);
            let ended = std::panic::catch_unwind(|| {
                for _ in 0..1000 {
                    must_turn(LOOK_AFTER);
                    std::thread::sleep(LOOK_EVERY);
                }
            })
            .unwrap_err();
            assert!(crate::core::stack_limit::said(&*ended).is_some());
        });
    }

    /// Reading short parts for ever ends too.
    #[test]
    fn an_expression_read_again_and_again_ends() {
        let ended = std::panic::catch_unwind(|| {
            STATEMENT_CANCEL.sync_scope(past(), || (0..1_000_000).for_each(|_| part_read(10)))
        });
        assert!(ended.is_err_and(|e| crate::core::stack_limit::said(&*e).is_some()));
    }

    /// What is spawned for a statement, and a thread of its own, hear it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_statement_goes_with_its_workers() {
        let heard = STATEMENT_CANCEL
            .scope(past(), async {
                let signal = current();
                let thread = std::thread::scope(|s| s.spawn(|| on_thread(signal, turned)).join().unwrap());
                (tokio::spawn(inherit(async { turned() })).await.unwrap(), thread)
            })
            .await;
        assert!(heard.0.is_err() && heard.1.is_err());
        assert!(tokio::spawn(inherit(async { current().is_none() })).await.unwrap());
    }

    /// A loop that computes without a pause lets another task of its only
    /// worker run.
    #[tokio::test]
    async fn an_async_loop_gives_its_worker_back() {
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let other = ran.clone();
        tokio::spawn(async move { other.store(true, Ordering::Relaxed) });
        let until = Instant::now() + std::time::Duration::from_secs(5);
        while !ran.load(Ordering::Relaxed) && Instant::now() < until {
            turn_async(LOOK_AFTER).await.unwrap();
        }
        assert!(ran.load(Ordering::Relaxed));
    }
}

#[cfg(test)]
mod step_aside_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_hand_over_does_for_the_next_values() {
        let c = StatementCancel::new(None);
        assert!(!c.is_aside());
        c.step_aside.store(true, Ordering::Release);
        assert_eq!(c.tripped(), None);
        assert_ne!(c.aside_at.load(Ordering::Relaxed), 0, "it gave its worker away");
        // As if that were this moment, whatever the machine is busy with.
        c.aside_at.store(60_000, Ordering::Relaxed);
        assert!(c.is_aside());
        let elsewhere = std::thread::scope(|s| s.spawn(|| c.is_aside()).join().unwrap());
        assert!(!elsewhere, "another thread is another worker");
        c.aside_at.store(1, Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(2 * ASIDE_AGAIN));
        assert!(!c.is_aside(), "only for a while");
    }
}

#[cfg(test)]
mod cancel_request_tests {
    use super::*;

    #[test]
    fn a_request_stops_only_the_statement_running_when_it_arrives() {
        let reg = register_session([1, 2, 3, 4]);
        // Nothing running: nothing to stop.
        assert!(!cancel_request(reg.pid, reg.key));

        let first = Arc::new(StatementCancel::new(None));
        let published = reg.session.publish(first.clone());
        // A wrong key does nothing.
        assert!(!cancel_request(reg.pid, reg.key ^ 1));
        assert_eq!(first.tripped(), None);
        assert!(cancel_request(reg.pid, reg.key));
        assert_eq!(first.tripped(), Some(CancelReason::UserRequest));
        drop(published);

        // The next statement starts clean, and a late request finds nothing.
        let second = Arc::new(StatementCancel::new(None));
        let _p2 = reg.session.publish(second.clone());
        assert_eq!(second.tripped(), None);
        drop(_p2);
        assert!(!cancel_request(reg.pid, reg.key));
        assert_eq!(second.tripped(), None);
    }

    #[test]
    fn a_stale_guard_does_not_clear_its_successor() {
        let reg = register_session([9, 9, 9, 9]);
        let a = Arc::new(StatementCancel::new(None));
        let b = Arc::new(StatementCancel::new(None));
        let guard_a = reg.session.publish(a.clone());
        let _guard_b = reg.session.publish(b.clone());
        drop(guard_a);
        assert!(cancel_request(reg.pid, reg.key), "b is still published");
        assert_eq!(b.tripped(), Some(CancelReason::UserRequest));
        drop(_guard_b);
        assert!(!cancel_request(reg.pid, reg.key), "a ended before b, and does not come back");
    }

    /// The statement around another is the session's again after it.
    #[test]
    fn the_statement_around_a_finished_one_is_found_again() {
        let reg = register_session([9, 8, 9, 8]);
        let outer = Arc::new(StatementCancel::new(None));
        let published = reg.session.publish(outer.clone());
        drop(reg.session.publish(Arc::new(StatementCancel::new(None))));
        assert!(cancel_request(reg.pid, reg.key), "the outer one runs on");
        assert_eq!(outer.tripped(), Some(CancelReason::UserRequest));
        drop(published);
        assert!(!cancel_request(reg.pid, reg.key));
    }

    /// A request that comes between two statements of a procedure stops the
    /// procedure and the next statement of it, and nothing after it.
    #[test]
    fn a_request_stops_what_the_statement_is_a_part_of() {
        let reg = register_session([5; 4]);
        let end = Instant::now() + std::time::Duration::from_secs(60);
        let whole = Arc::new(StatementCancel::new(Some(end)));
        reg.session.set_whole(Some(whole.clone()));
        assert_eq!(reg.session.whole_ends(), Some(end));
        let victim = Arc::new(StatementCancel::new(None));
        let published = reg.session.publish(victim.clone());
        assert!(reg.session.flag_current(CancelReason::Deadlock));
        assert_eq!(victim.tripped(), Some(CancelReason::Deadlock));
        assert_eq!(whole.tripped(), None, "a deadlock ends the statement that waits, not the procedure");
        drop(published);
        assert!(cancel_request(reg.pid, reg.key), "between two of its statements");
        assert_eq!(whole.tripped(), Some(CancelReason::UserRequest));
        let part = Arc::new(StatementCancel::new(None));
        let published = reg.session.publish(part.clone());
        assert_eq!(part.tripped(), Some(CancelReason::UserRequest));
        drop(published);
        let next = Arc::new(StatementCancel::new(None));
        reg.session.set_whole(Some(next.clone()));
        assert_eq!(next.tripped(), Some(CancelReason::UserRequest), "asked while one took the other's place");

        reg.session.set_whole(None);
        assert_eq!(reg.session.whole_ends(), None);
        let after = Arc::new(StatementCancel::new(None));
        let _published = reg.session.publish(after.clone());
        assert_eq!(after.tripped(), None);
    }

    /// Catches a terminated session that is still listed, or whose next
    /// statement still runs.
    #[test]
    fn a_terminated_session_runs_nothing_more() {
        let reg = register_session([5, 5, 5, 5]);
        let running = Arc::new(StatementCancel::new(None));
        let published = reg.session.publish(running.clone());
        let told = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let note = told.clone();
        reg.session.when_terminated(Box::new(move || note.store(true, Ordering::Release)));
        assert!(!reg.session.is_terminated());
        assert_eq!(session_by_pid(reg.pid).map(|s| s.pid()), Some(reg.pid));
        reg.session.terminate();
        assert_eq!(running.tripped(), Some(CancelReason::UserRequest));
        assert!(told.load(Ordering::Acquire) && reg.session.is_terminated());
        drop(published);
        let next = Arc::new(StatementCancel::new(None));
        let _p = reg.session.publish(next.clone());
        assert_eq!(next.tripped(), Some(CancelReason::UserRequest));
        assert!(activities().iter().all(|(pid, _)| *pid != reg.pid));
    }

    /// Catches a statement run under a native token that its connection's
    /// process id does not find.
    #[test]
    fn a_statement_under_a_token_is_its_connections_too() {
        let reg = register_session([6, 6, 6, 6]);
        let token = Arc::new(SessionCancel::new([0; 4], 0, Some(reg.session.clone())));
        let statement = Arc::new(StatementCancel::new(None));
        let published = token.publish(statement.clone());
        assert_eq!(token.pid(), reg.pid);
        assert!(reg.session.flag_current(CancelReason::UserRequest));
        assert_eq!(statement.tripped(), Some(CancelReason::UserRequest));
        drop(published);
        assert!(!reg.session.flag_current(CancelReason::UserRequest));
    }

    /// Catches a connection's number that is also some session's: `KILL` of
    /// it would mean two things.
    #[test]
    fn a_connections_number_is_no_sessions() {
        let numbers: Vec<ConnectionNumber> = (0..64).map(|_| ConnectionNumber::new()).collect();
        let sessions: Vec<CancelRegistration> = (0..64).map(|_| register_session([0; 4])).collect();
        let mut all: Vec<i32> = numbers.iter().map(|n| n.0).chain(sessions.iter().map(|s| s.pid)).collect();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), 128);
        assert!(all[0] > 0);
        let gone = numbers[0].0;
        drop(numbers);
        assert!(!super::numbers().lock().unwrap().contains(&gone));
    }

    /// Catches a session shown idle between two statements of what its front
    /// end runs as one.
    #[test]
    fn a_session_is_at_work_until_all_of_it_is_done() {
        let reg = register_session([7; 4]);
        let state = || reg.session.activity.lock().unwrap().state;
        reg.session.set_whole(Some(Arc::new(StatementCancel::new(None))));
        reg.session.statement_started("SELECT 1");
        reg.session.became_idle(b'I');
        assert_eq!(state(), "active");
        assert!(reg.session.activity.lock().unwrap().xact_start.is_none());
        reg.session.set_whole(None);
        reg.session.became_idle(b'T');
        assert_eq!(state(), "idle in transaction");
    }

    #[test]
    fn pids_are_unique_and_deregistered() {
        let a = register_session([0; 4]);
        let b = register_session([0; 4]);
        assert_ne!(a.pid, b.pid);
        let pid = a.pid;
        let key = a.key;
        drop(a);
        assert!(!cancel_request(pid, key));
    }

    /// Where customers share the process a pid says nothing of how many
    /// sessions the others opened: consecutive ones are not neighbours.
    #[test]
    fn unordered_pids_do_not_count_sessions() {
        let pids: Vec<i32> = (0..8).map(|_| fresh_pid(true, |_| false)).collect();
        assert!(pids.iter().all(|p| *p > 0), "{pids:?}");
        assert!(pids.windows(2).any(|w| (i64::from(w[1]) - i64::from(w[0])).abs() > 1000), "{pids:?}");
        // One a live session holds is never given out again.
        let first = std::cell::Cell::new(None);
        let pid = fresh_pid(true, |p| {
            let refused = first.get().is_none();
            if refused {
                first.set(Some(p));
            }
            refused
        });
        assert_ne!(Some(pid), first.get());
    }
}

#[cfg(test)]
mod token_tests {
    use super::*;

    /// A role of the same name in another database neither stops a statement
    /// by its token, nor finds the token taken, nor learns that it is in use.
    #[test]
    fn a_token_belongs_to_its_database() {
        let (a, b) = (0xCA9C_0001u64, 0xCA9C_0002u64);
        let victim = register_token(a, "app", "job-1").expect("free");
        let statement = Arc::new(StatementCancel::new(None));
        let published = victim.session().publish(statement.clone());

        assert!(!cancel_token(b, "app", "job-1"), "another database's role stopped it");
        assert_eq!(statement.tripped(), None);
        let other = register_token(b, "app", "job-1").expect("the token is free in another database");
        assert!(register_token(a, "app", "job-1").is_none(), "taken in its own");
        drop(other);

        assert!(cancel_token(a, "app", "job-1"));
        assert_eq!(statement.tripped(), Some(CancelReason::UserRequest));
        drop(published);
        drop(victim);
        assert!(register_token(a, "app", "job-1").is_some(), "free again");
    }

    /// A statement under a token is its connection's: counted in the same
    /// database, and stopped with the connection. A gateway that closed one
    /// left the statement running.
    #[tokio::test]
    async fn a_statement_under_a_token_ends_with_its_connection() {
        let connection = register_session([7; 4]);
        connection.session.activity.lock().unwrap().database = "token_shop".to_string();
        let other = register_session([8; 4]);
        crate::pgwire::with_session_cancel(connection.session.clone(), async {
            let token = register_token(0xCA9C_0003, "app", "job-2").expect("free");
            let statement = Arc::new(StatementCancel::new(None));
            let _published = token.session().publish(statement.clone());
            let running = running_by_database();
            assert!(running.iter().any(|(db, s)| db == "token_shop" && Arc::ptr_eq(s, &statement)));
            assert!(!client_left(&other.session), "another connection's");
            assert_eq!(statement.tripped(), None);
            assert!(client_left(&connection.session));
            std::thread::sleep(PEER_ASK_AFTER * 2);
            assert_eq!(statement.tripped(), Some(CancelReason::ClientWentAway));
            let next = Arc::new(StatementCancel::new(None));
            let _published = token.session().publish(next.clone());
            std::thread::sleep(PEER_ASK_AFTER * 2);
            assert_eq!(next.tripped(), Some(CancelReason::ClientWentAway), "one it starts afterwards");
        })
        .await;
    }

    /// A limit set while a statement runs ends it once it has run that long;
    /// the operator's, and another database's, go on.
    #[test]
    fn a_limit_set_meanwhile_ends_what_runs() {
        let session = |key: [u8; 4], database: &str| {
            let registration = register_session(key);
            registration.session.activity.lock().unwrap().database = database.to_string();
            registration
        };
        let (shop, other, operator) = (session(*b"lim1", "limit_shop"), session(*b"lim2", "limit_other"), session(*b"lim3", "limit_shop"));
        let signal = |held: bool| Arc::new(StatementCancel::new(None).held_to_limit(held));
        let (mine, theirs, exempt) = (signal(true), signal(true), signal(false));
        let _published = [
            shop.session.publish(mine.clone()),
            other.session.publish(theirs.clone()),
            operator.session.publish(exempt.clone()),
        ];
        // Sent to the session by nobody: a loop of a front end's own.
        let looping = signal(true);
        shop.session.set_whole(Some(looping.clone()));
        std::thread::sleep(std::time::Duration::from_millis(30));
        let limit = |ms: u64| move |database: &str| (database == "limit_shop").then_some(ms);
        end_past_limits(limit(60_000));
        end_past_limits(limit(0));
        assert_eq!((mine.tripped(), looping.tripped()), (None, None), "within the limit, and with none");
        end_past_limits(limit(10));
        assert_eq!((mine.tripped(), looping.tripped()), (Some(CancelReason::Timeout), Some(CancelReason::Timeout)));
        assert_eq!((theirs.tripped(), exempt.tripped()), (None, None));
    }

    /// A gateway that says its client left ends what the client's own
    /// connection would: a query, never a write under way or still to start.
    #[test]
    fn a_write_is_finished_for_a_client_a_gateway_says_has_left() {
        let connection = register_session([9; 4]);
        let write = || {
            let mut write = StatementCancel::new(None);
            write.when_left = WhenLeft::GoesOn;
            write
        };
        let running = Arc::new(write());
        let published = connection.session.publish(running.clone());
        assert!(client_left(&connection.session));
        assert_eq!(running.tripped(), None, "a write under way");
        drop(published);
        assert!(!client_left(&connection.session), "nothing runs");

        let later = Arc::new(write());
        let published = connection.session.publish(later.clone());
        assert_eq!(later.tripped(), None, "a write of the same batch");
        later.flag(CancelReason::UserRequest);
        assert_eq!(later.tripped(), Some(CancelReason::UserRequest), "a cancel ends it");
        drop(published);

        // A query between two writes that is done at once undoes neither.
        let mut brief = StatementCancel::new(None);
        brief.started = Instant::now() + std::time::Duration::from_secs(60);
        let brief = Arc::new(brief);
        let published = connection.session.publish(brief.clone());
        assert_eq!(brief.tripped(), None, "a query that has only begun");
        drop(published);

        let query = Arc::new(StatementCancel::new(None).finishing(false));
        let _published = connection.session.publish(query.clone());
        std::thread::sleep(PEER_ASK_AFTER * 2);
        assert_eq!(query.tripped(), Some(CancelReason::ClientWentAway), "a query of the same batch");
    }

    /// Where customers share the server, a write without a limit of its own
    /// goes on for its span and no longer.
    #[test]
    fn a_write_whose_client_left_has_its_span() {
        let connection = register_session([10; 4]);
        let span = std::time::Duration::from_millis(300);
        let mut write = StatementCancel::new(None);
        write.when_left = WhenLeft::GoesOnFor(span);
        let write = Arc::new(write);
        let _published = connection.session.publish(write.clone());
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(write.tripped(), None, "its client is there");
        assert!(client_left(&connection.session));
        assert_eq!(write.tripped(), None);
        std::thread::sleep(span + std::time::Duration::from_millis(50));
        assert_eq!(write.tripped(), Some(CancelReason::ClientWentAway));
    }
}

#[cfg(test)]
mod memory_budget_tests {
    use super::*;

    /// Charges add up; past the budget the statement is flagged with the
    /// budget's reason, whose error is 53200's words. No budget, no flag.
    #[test]
    fn charges_past_the_budget_flag_the_statement() {
        let unbounded = StatementCancel::new(None).with_memory_budget(0);
        unbounded.charge(1 << 40);
        assert_eq!(unbounded.tripped(), None);
        assert_eq!(unbounded.charged(), 1 << 40);

        let bounded = StatementCancel::new(None).with_memory_budget(1000);
        bounded.charge(600);
        assert_eq!(bounded.tripped(), None);
        bounded.charge(600);
        assert_eq!(bounded.tripped(), Some(CancelReason::MemoryBudget));
        let err = CancelReason::MemoryBudget.eval_error();
        assert_eq!(EvalError::from_code(err.to_code()), Some(err));
        assert!(err.as_str().starts_with("out of memory: this statement held more than"));
    }
}

#[cfg(test)]
mod overrun_tests {
    use super::*;

    /// A statement past its deadline that has not ended is named once, its
    /// literals blanked; one inside its deadline is not.
    #[tokio::test]
    async fn an_overrunning_statement_is_named_once_without_its_values() {
        let registration = register_session(*b"ovr1");
        {
            let mut a = registration.session.activity.lock().unwrap();
            a.user = "alice".into();
            a.database = "shop".into();
            a.protocol = "native";
            a.query = "UPDATE cards SET pan = '4111111111111111' WHERE id = 7".into();
        }
        let past = Instant::now() - OVERRUN_GRACE - std::time::Duration::from_secs(1);
        let statement = Arc::new(StatementCancel::new(Some(past)));
        let _published = registration.session.publish(statement);
        let lines: Vec<String> = overrun_lines().into_iter().filter(|l| l.contains("alice@shop")).collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(!lines[0].contains("4111111111111111"), "a value reached the log: {}", lines[0]);
        assert!(lines[0].contains("UPDATE cards"), "{}", lines[0]);
        assert!(overrun_lines().iter().all(|l| !l.contains("alice@shop")), "logged twice");
        assert!(running_lines().iter().any(|l| l.contains("alice@shop")));

        let fresh = register_session(*b"ovr2");
        fresh.session.activity.lock().unwrap().user = "bob".into();
        let _p = fresh.session.publish(Arc::new(StatementCancel::new(Some(Instant::now() + std::time::Duration::from_secs(60)))));
        assert!(overrun_lines().iter().all(|l| !l.contains("bob@")));
    }
}

#[cfg(test)]
mod open_transaction_tests {
    use super::{open_transactions, register_session};

    #[test]
    fn a_transaction_is_open_from_its_first_statement_to_its_end() {
        let r = register_session([1, 2, 3, 4]);
        let mine = || open_transactions().into_iter().find(|(pid, _)| *pid == r.pid).map(|(_, at)| at);
        assert_eq!(mine(), None);
        r.session.statement_started("BEGIN");
        r.session.became_idle(b'T');
        let first = mine().expect("a block is open");
        r.session.statement_started("SELECT 1");
        r.session.became_idle(b'E');
        assert_eq!(mine(), Some(first), "one transaction, failed or not");
        r.session.became_idle(b'I');
        assert_eq!(mine(), None);

        // One whose start only its status tells: a gateway's session.
        r.session.became_idle(b'T');
        assert!(mine().is_some());
        r.session.terminate();
        assert_eq!(mine(), None, "an ended session holds nothing up");
    }
}
