//! The two instants PostgreSQL's date/time functions are read from.
//!
//! `now()`, `CURRENT_TIMESTAMP`, `transaction_timestamp()`, `LOCALTIMESTAMP`
//! and `CURRENT_DATE`/`CURRENT_TIME` are the time the *transaction* started:
//! one value for every row and every statement of it. `statement_timestamp()`
//! is the time the current statement started. Only `clock_timestamp()` reads
//! the wall clock at the call. Every one of them read the wall clock here, so
//! `INSERT … VALUES (now()), (now())` stored a different time in each row and
//! two statements of one `BEGIN` block disagreed about what "now" was.
//!
//! The session sets both instants for each statement it runs ([`scope`]): the
//! open block's start for the transaction, or the statement's own start under
//! autocommit, which is PostgreSQL's answer too. A task-local, as the
//! statement's cancel signal is, because the readers are deep in the
//! evaluator and the default-value code; it does not cross `task::spawn`, so a
//! spawned worker that evaluates expressions takes the statement's clock with
//! it ([`inherit`]). Outside a statement (a test driving the engine directly,
//! a background task) each reads the wall clock, as before.

use std::future::Future;

/// One statement's instants, microseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatementClock {
    /// When the transaction began: `now()`.
    pub transaction_us: i64,
    /// When the statement began: `statement_timestamp()`.
    pub statement_us: i64,
    /// The session's `TimeZone` (`session_zone`).
    pub zone: crate::core::session_zone::SessionZone,
    /// The statement came through the MySQL or SQL Server protocol, whose
    /// dates are not read by PostgreSQL's rules everywhere ([`front_end`]).
    pub front_end: bool,
    /// The statement's text is run again on another node, at another time:
    /// `'today'` in it would be another day there.
    pub shipped: bool,
}

impl StatementClock {
    /// A statement starting now, in a transaction that started at
    /// `transaction_us`, or now when it has none of its own yet.
    pub fn starting(transaction_us: Option<i64>) -> StatementClock {
        let statement_us = wall_us();
        StatementClock {
            transaction_us: transaction_us.unwrap_or(statement_us),
            statement_us,
            zone: Default::default(),
            front_end: front_end(),
            shipped: false,
        }
    }
}

/// Whose session it is, as [`front_end`] tells it.
#[derive(Default)]
struct Session {
    /// The client came to this server's own MySQL or SQL Server port.
    own: bool,
    /// The session says it runs for such a client ([`FRONT_END_PARAMETER`]).
    asked: std::cell::Cell<bool>,
    /// It says so of a boolean too ([`BOOLEANS_PARAMETER`]).
    booleans: std::cell::Cell<bool>,
}

tokio::task_local! {
    static CLOCK: Option<StatementClock>;
    /// Set for the whole of a session, of any protocol.
    static SESSION: Session;
}

/// The session parameter that says the session runs for a client of the
/// MySQL or SQL Server protocol: a front-end node's sessions run on the
/// cluster, where no task-local of that node reaches. Any client may set it.
/// It chooses how that client's own statements are read, and must never
/// decide what a role may do.
pub(crate) const FRONT_END_PARAMETER: &str = "rdb.front_end";

/// The session parameter that says a boolean is a number to the client, as it
/// is to a MySQL one (`SUM(active)`). Told as [`FRONT_END_PARAMETER`] is, and
/// apart from it: SQL Server refuses such a sum.
pub(crate) const BOOLEANS_PARAMETER: &str = "rdb.lenient_booleans";

/// Runs `f`, a session; `front_end` for one of the MySQL or SQL Server
/// protocol.
pub fn session<F: Future>(front_end: bool, f: F) -> impl Future<Output = F::Output> {
    SESSION.scope(Session { own: front_end, ..Default::default() }, f)
}

/// The session's [`FRONT_END_PARAMETER`], from here on. Nothing outside
/// [`session`].
pub(crate) fn ask_front_end(on: bool) {
    let _ = SESSION.try_with(|s| s.asked.set(on));
}

/// The session's [`BOOLEANS_PARAMETER`], as [`ask_front_end`].
pub(crate) fn ask_lenient_booleans(on: bool) {
    let _ = SESSION.try_with(|s| s.booleans.set(on));
}

/// Whether a boolean may be summed as a number here: the session said so, or
/// the text was sent by the node that ran it for a front end (the clock says
/// that, and no session does), where it passed.
pub(crate) fn lenient_booleans() -> bool {
    SESSION.try_with(|s| s.booleans.get()).unwrap_or(false)
        || (!session_front_end() && current().is_some_and(|c| c.front_end))
}

/// Whether the session, whatever statement it is in, is a MySQL or SQL
/// Server client's.
pub(crate) fn session_front_end() -> bool {
    SESSION.try_with(|s| s.own || s.asked.get()).unwrap_or(false)
}

/// `f`, the engine's own work, whatever client's session it is done in: no
/// statement's clock, no zone and no front end.
pub(crate) fn for_no_client<R>(f: impl FnOnce() -> R) -> R {
    SESSION.sync_scope(Session::default(), || on_thread(None, || crate::core::session_zone::in_utc(f)))
}

/// Whether this runs for a MySQL or SQL Server client, whose statements keep
/// what those servers answer: `IFNULL(d, '')` is no refusal there. Read from
/// the statement's clock too, which a worker has and the session's mark it
/// has not.
pub fn front_end() -> bool {
    session_front_end() || current().is_some_and(|c| c.front_end)
}

/// Whether a literal may say `now` or `today` here (`date_input`).
pub fn reads_relative_words() -> bool {
    !front_end() && !current().is_some_and(|c| c.shipped)
}

/// The wall clock, microseconds since the Unix epoch: `clock_timestamp()`.
pub fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// The running statement's clock, if one is set.
pub fn current() -> Option<StatementClock> {
    CLOCK.try_with(|c| *c).ok().flatten()
}

/// `now()`: the transaction's start, or the wall clock outside a statement.
pub fn transaction_us() -> i64 {
    current().map_or_else(wall_us, |c| c.transaction_us)
}

/// `statement_timestamp()`: the statement's start, or the wall clock outside
/// a statement.
pub fn statement_us() -> i64 {
    current().map_or_else(wall_us, |c| c.statement_us)
}

/// Runs `f` as a statement reading `clock`.
pub fn scope<F: Future>(clock: StatementClock, f: F) -> impl Future<Output = F::Output> {
    CLOCK.scope(Some(clock), f)
}

/// `f`, run on a thread of its own (a `std::thread::scope` worker), under
/// `clock`, the statement's as [`current`] read it on the thread that spawned
/// the worker. A task-local is not there otherwise: a parallel aggregate's
/// fold workers read `now()` off the wall clock, so `count(*) FILTER (WHERE t
/// = now())` counted only the rows its own thread folded.
pub fn on_thread<R>(clock: Option<StatementClock>, f: impl FnOnce() -> R) -> R {
    CLOCK.sync_scope(clock, f)
}

/// `f`, to be spawned, under the clock of the statement spawning it (if any):
/// a worker evaluating `now()` for its rows reads the statement's instant.
/// The statement's sequences go with it (`sequence::session::inherit`): a
/// worker evaluating `nextval('s')` for its rows draws from them. So does its
/// cancel signal (`cancel::inherit`): an expression a worker computes, and
/// what one row can take long over (`core::js`), ends with the statement. And
/// so does whose session it is, for what runs with no clock set.
pub fn inherit<F: Future>(f: F) -> impl Future<Output = F::Output> {
    let f = crate::core::cancel::inherit(crate::core::rql::sequence::session::inherit(f));
    session(front_end(), CLOCK.scope(current(), f))
}

/// `f`, a statement of its own that the session's asked for, to be spawned:
/// the clock and whose session it is go with it, and with them the mark its
/// text has on another node (`session_zone::marked`). Not the statement's
/// sequences and cancel signal, as [`inherit`]: it is not part of it.
pub(crate) fn as_the_session<F: Future>(f: F) -> impl Future<Output = F::Output> {
    session(front_end(), CLOCK.scope(current(), Box::pin(f)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_statement_reads_its_own_instants_and_a_spawned_worker_inherits_them() {
        let clock = StatementClock { transaction_us: 1_000, statement_us: 2_000, ..Default::default() };
        scope(clock, async {
            assert_eq!((transaction_us(), statement_us()), (1_000, 2_000));
            let worker = tokio::spawn(inherit(async { (transaction_us(), statement_us()) }));
            assert_eq!(worker.await.unwrap(), (1_000, 2_000));
            // Without `inherit` a spawned task has no statement.
            let bare = tokio::spawn(async { current() });
            assert_eq!(bare.await.unwrap(), None);
        })
        .await;
        // Outside a statement: the wall clock.
        assert!(transaction_us() > 1_600_000_000_000_000);
        assert_eq!(current(), None);
    }

    #[tokio::test]
    async fn a_front_ends_session_is_known_with_and_without_a_clock() {
        assert!(!front_end());
        session(false, async {
            assert!(!front_end(), "a PostgreSQL client's");
            ask_front_end(true);
            assert!(front_end(), "until it says otherwise");
            assert!(tokio::spawn(inherit(async { front_end() })).await.unwrap(), "a worker has it before a clock is set");
            assert!(!for_no_client(front_end));
            assert!(front_end());
            ask_front_end(false);
            assert!(!front_end());
        })
        .await;
        session(true, async {
            ask_front_end(false);
            assert!(front_end(), "its own port decides");
            let clock = StatementClock::starting(None);
            assert!(clock.front_end);
            // A thread has the clock alone.
            assert!(std::thread::scope(|s| s.spawn(|| on_thread(Some(clock), front_end)).join().unwrap()));
        })
        .await;
        ask_front_end(true);
        assert!(!front_end(), "outside a session there is nothing to tell");
        session(false, async {
            ask_front_end(true);
            assert!(!lenient_booleans(), "SQL Server's client is one too");
            ask_lenient_booleans(true);
            assert!(lenient_booleans());
            assert!(!for_no_client(lenient_booleans));
            ask_lenient_booleans(false);
            assert!(!lenient_booleans());
        })
        .await;
        // A text another node ran for a front end, run again here.
        let clock = StatementClock { front_end: true, ..Default::default() };
        assert!(on_thread(Some(clock), lenient_booleans) && !on_thread(Some(Default::default()), lenient_booleans));
    }

    /// A statement that a session's own runs on a task of its own is the
    /// session's too.
    #[tokio::test]
    async fn a_statement_on_its_own_task_is_still_the_sessions() {
        session(true, async {
            assert!(!tokio::spawn(async { front_end() }).await.unwrap());
            assert!(tokio::spawn(as_the_session(async { front_end() })).await.unwrap());
            let clock = StatementClock { transaction_us: 5, ..Default::default() };
            let read = scope(clock, async { tokio::spawn(as_the_session(async { transaction_us() })).await.unwrap() });
            assert_eq!(read.await, 5);
        })
        .await;
        assert!(!tokio::spawn(as_the_session(async { front_end() })).await.unwrap());
    }

    #[test]
    fn a_statement_with_no_transaction_of_its_own_starts_one() {
        let c = StatementClock::starting(None);
        assert_eq!(c.transaction_us, c.statement_us);
        let c = StatementClock::starting(Some(5));
        assert_eq!(c.transaction_us, 5);
        assert!(c.statement_us > 5);
    }
}
