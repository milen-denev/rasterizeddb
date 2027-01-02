//! PostgreSQL's advisory locks: `pg_advisory_lock`, `pg_try_advisory_lock`,
//! `pg_advisory_unlock`, `pg_advisory_unlock_all` and the `_xact_` forms,
//! on a `bigint` key or a pair of `integer`s.
//!
//! Migrators take one before they run (Grafana's `pg_try_advisory_lock`,
//! n8n's `pg_advisory_xact_lock`, golang-migrate, Flyway, Prisma), and each
//! refused to start on "function … is not supported yet".
//!
//! A lock is held by a session, per database and key, and counts: taken
//! twice by its session it is released by the second unlock. A session lock
//! lasts until unlocked or the session ends ([`Held`]'s `Drop`); an xact lock
//! until its transaction ends ([`Held::end_block`]): the block, or outside
//! one the client's whole statement ([`Held::end_statement`]), so a lock a
//! `DO` block or a function took guards the rest of its body. The `_shared`
//! forms are taken as exclusive: stricter than PostgreSQL, never weaker.
//! Process-wide: one server, every session of it.
//!
//! A wait ends as a row lock's does: `lock_timeout`, `statement_timeout`, a
//! cancel, a client that left. Past `deadlock_timeout` it is an edge of the
//! wait-for graph row and table locks share, so a crossed wait ends in 40P01.
//!
//! The lock is taken when the statement runs, never when it is described:
//! the statement is answered as a constant of its result's shape
//! ([`shape`]), which a describe reads without taking anything.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::mvcc::transaction::NO_TX;

/// A key: a `bigint` one, or a pair of `integer`s (PostgreSQL keeps the two
/// spaces apart).
type Key = (u64, bool, i64);

struct Lock {
    session: u64,
    /// The holder's backend process id, for `pg_locks`.
    pid: i32,
    session_count: u32,
    xact_count: u32,
    /// Whom the holder's statements act for now, for the wait-for graph.
    owner: crate::core::cancel::OwnerCell,
}

/// The sessions waiting for a key, each with its backend process id.
fn waiting() -> &'static Mutex<Vec<(u64, Key, i32)>> {
    static WAITING: OnceLock<Mutex<Vec<(u64, Key, i32)>>> = OnceLock::new();
    WAITING.get_or_init(|| Mutex::new(Vec::new()))
}

/// A session's place among the waiting, left when the wait ends however it
/// ends (the lock taken, or the statement cancelled).
struct Waits(u64);

impl Drop for Waits {
    fn drop(&mut self) {
        waiting().lock().expect("advisory waiters").retain(|(session, ..)| *session != self.0);
    }
}

/// One row of `pg_locks`: an advisory lock held, or waited for.
pub(crate) struct Listed {
    pub database: u64,
    /// A pair of `integer`s (`objsubid` 2), not one `bigint` (1).
    pub pair: bool,
    pub key: i64,
    pub pid: i32,
    pub granted: bool,
}

/// Every advisory lock held or waited for, the server's named locks
/// (MySQL's `GET_LOCK`) left out.
pub(crate) fn listed() -> Vec<Listed> {
    let mut out: Vec<Listed> = table()
        .0
        .lock()
        .expect("advisory lock table")
        .iter()
        .filter(|(key, l)| key.0 != NAMED && l.session_count + l.xact_count > 0)
        .map(|(key, l)| Listed { database: key.0, pair: key.1, key: key.2, pid: l.pid, granted: true })
        .collect();
    out.extend(
        waiting()
            .lock()
            .expect("advisory waiters")
            .iter()
            .filter(|(_, key, _)| key.0 != NAMED)
            .map(|(_, key, pid)| Listed { database: key.0, pair: key.1, key: key.2, pid: *pid, granted: false }),
    );
    out.sort_by_key(|l| (l.database, l.pair, l.key, !l.granted, l.pid));
    out
}

fn table() -> &'static (Mutex<HashMap<Key, Lock>>, tokio::sync::Notify) {
    static TABLE: OnceLock<(Mutex<HashMap<Key, Lock>>, tokio::sync::Notify)> = OnceLock::new();
    TABLE.get_or_init(|| (Mutex::new(HashMap::new()), tokio::sync::Notify::new()))
}

/// How often a wait looks at the statement's cancel signal and timeouts. A
/// lock let go wakes it at once.
const POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// The locks one session holds; dropping it releases every one.
pub(crate) struct Held {
    session: u64,
    pid: std::sync::atomic::AtomicI32,
    /// The transaction-level locks, one entry per time taken, in the order
    /// taken: a savepoint is a length of it ([`Held::mark`]).
    xact: Mutex<Vec<Key>>,
    /// The database and lock owner the session's statements act for. Kept
    /// up to date only once the session has taken a lock.
    owner: crate::core::cancel::OwnerCell,
    /// The session has taken a lock at some time.
    used: AtomicBool,
    /// A client statement is running outside a block: a block that a part of
    /// it opens and ends does not end the statement, so the locks stay.
    in_statement: AtomicBool,
    /// The transaction of a block opened within that statement (a triggered
    /// write's), which its row locks and waits belong to while it is open.
    nested: AtomicU64,
}

impl Held {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Held {
            session: NEXT.fetch_add(1, Ordering::Relaxed),
            pid: std::sync::atomic::AtomicI32::new(0),
            xact: Mutex::new(Vec::new()),
            owner: Default::default(),
            used: AtomicBool::new(false),
            in_statement: AtomicBool::new(false),
            nested: AtomicU64::new(NO_TX),
        }
    }

    /// The session's backend process id, once it has one.
    pub(crate) fn set_pid(&self, pid: i32) {
        self.pid.store(pid, Ordering::Relaxed);
    }

    fn xact(&self) -> std::sync::MutexGuard<'_, Vec<Key>> {
        self.xact.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A client statement begins, in the block whose transaction is `root` or
    /// outside one. The cell to put on the statement's signal, for a session
    /// that may hold locks: its owner is written there once it has one.
    pub(crate) fn begin_statement(&self, database: &Database, root: Option<TxId>) -> Option<crate::core::cancel::OwnerCell> {
        self.in_statement.store(root.is_none(), Ordering::Relaxed);
        self.nested.store(NO_TX, Ordering::Relaxed);
        if !self.used.load(Ordering::Relaxed) {
            return None;
        }
        *self.owner.lock() = (database.id, root.unwrap_or(NO_TX));
        root.is_none().then(|| self.owner.clone())
    }

    /// The client statement has ended, its own transaction committed and seen
    /// by every session: outside a block, its transaction-level locks go.
    pub(crate) fn end_statement(&self, in_block: bool) {
        self.in_statement.store(false, Ordering::Relaxed);
        if !in_block {
            self.end_block();
        }
    }

    /// A block began whose transaction is `root`.
    pub(crate) fn block_opened(&self, database: &Database, root: TxId) {
        if self.in_statement.load(Ordering::Relaxed) {
            self.nested.store(root, Ordering::Relaxed);
        }
        if self.used.load(Ordering::Relaxed) {
            *self.owner.lock() = (database.id, root);
        }
    }

    /// The node of the wait-for graph the session is now.
    fn acting(&self) -> Option<TxId> {
        match self.nested.load(Ordering::Relaxed) {
            NO_TX => crate::core::mvcc::owner::ensure().map(|o| o.owner.id()),
            root => Some(root),
        }
    }

    /// Takes `key` if no other session holds it; else whom its holder acts
    /// for, as (database, owner).
    fn take(&self, key: Key, xact: bool) -> Result<(), (u64, TxId)> {
        {
            let mut locks = table().0.lock().expect("advisory lock table");
            if let Some(l) = locks.get(&key)
                && l.session != self.session
            {
                return Err(*l.owner.lock());
            }
            let entry = locks.entry(key).or_insert_with(|| Lock {
                session: self.session,
                pid: self.pid.load(Ordering::Relaxed),
                session_count: 0,
                xact_count: 0,
                owner: self.owner.clone(),
            });
            if xact {
                entry.xact_count += 1;
            } else {
                entry.session_count += 1;
            }
        }
        if xact {
            self.xact().push(key);
        }
        self.used.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Takes `key` for this session: `true` when held. With `wait`, waits
    /// for another session to let go; an error when the wait must end first.
    async fn lock(&self, database: &Database, key: Key, xact: bool, wait: bool) -> Result<bool, String> {
        #[cfg(feature = "sharding_2pc")]
        prepared::restore(database)?;
        let taken = match self.take(key, xact) {
            Ok(()) => true,
            Err(_) if wait => {
                self.wait(database, key, xact).await?;
                true
            }
            Err(_) => false,
        };
        // Whom the session acts for from here on, should a waiter ask: the
        // statement may go on and wait for a row (a `DO` block).
        if taken && let Some(owner) = self.acting() {
            *self.owner.lock() = (database.id, owner);
        }
        Ok(taken)
    }

    /// Waits until `key` is this session's.
    async fn wait(&self, database: &Database, key: Key, xact: bool) -> Result<(), String> {
        use crate::core::mvcc::row_locks::{DEADLOCK_TIMEOUT, WaitingGuard};

        let started = std::time::Instant::now();
        // MySQL's `GET_LOCK` has a timeout of its own.
        let limit = if key.0 == NAMED { None } else { crate::core::cancel::lock_timeout().limit() };
        waiting().lock().expect("advisory waiters").push((self.session, key, self.pid.load(Ordering::Relaxed)));
        let _waits = Waits(self.session);
        let mut edge: Option<WaitingGuard<'_>> = None;
        loop {
            let notified = table().1.notified();
            tokio::pin!(notified);
            // Enabled before the lock is asked for, so one let go between
            // the asking and the await still wakes this wait.
            notified.as_mut().enable();
            let Err((holder_database, holder)) = self.take(key, xact) else { return Ok(()) };
            if let Some(reason) = crate::core::cancel::tripped() {
                return Err(reason.eval_error().as_str().to_string());
            }
            if limit.is_some_and(|limit| started.elapsed() >= limit) {
                return Err("canceling statement due to lock timeout (waiting for an advisory lock)".to_string());
            }
            // The holder's owner is read on every poll: a session's lock
            // outlives its transactions, and its next statement may be the
            // one that waits for this session.
            if started.elapsed() >= DEADLOCK_TIMEOUT
                && let Some(waiter) = self.acting()
            {
                *self.owner.lock() = (database.id, waiter);
                let row_locks = &database.row_locks;
                if edge.is_none() {
                    edge = Some(row_locks.waiting_guard(waiter));
                }
                // An owner is one database's transaction: a named lock's
                // holder in another database is no node of this graph.
                let known = holder_database == database.id && holder != NO_TX;
                row_locks.set_waiting(waiter, if known { std::slice::from_ref(&holder) } else { &[] });
                if known && row_locks.deadlock_victim(waiter, &|tx| database.transactions.unfinished(tx)) {
                    return Err(format!(
                        "deadlock detected: transaction {waiter} waits for an advisory lock of transaction {holder}, \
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

    /// Releases one session-level hold of `key`: `false` when this session
    /// held none (PostgreSQL warns and answers false).
    fn unlock(&self, key: Key) -> bool {
        let mut locks = table().0.lock().expect("advisory lock table");
        let released = match locks.get_mut(&key) {
            Some(l) if l.session == self.session && l.session_count > 0 => {
                l.session_count -= 1;
                if l.session_count + l.xact_count == 0 {
                    locks.remove(&key);
                }
                true
            }
            _ => false,
        };
        drop(locks);
        if released {
            table().1.notify_waiters();
        }
        released
    }

    /// Releases the session-level holds of the keys `which` picks. A
    /// transaction-level hold of the same key stays.
    fn release_session(&self, which: impl Fn(&Key) -> bool) {
        if !self.used.load(Ordering::Relaxed) {
            return;
        }
        let mut locks = table().0.lock().expect("advisory lock table");
        let before = locks.len();
        locks.retain(|key, l| {
            if l.session == self.session && which(key) {
                l.session_count = 0;
            }
            l.session_count + l.xact_count > 0
        });
        let changed = locks.len() != before;
        drop(locks);
        if changed {
            table().1.notify_waiters();
        }
    }

    /// Releases the transaction-level holds taken since `mark`.
    fn release_xact(&self, mark: usize) {
        let keys = {
            let mut xact = self.xact();
            if xact.len() <= mark {
                return;
            }
            xact.split_off(mark)
        };
        let mut locks = table().0.lock().expect("advisory lock table");
        for key in keys {
            if let Some(l) = locks.get_mut(&key)
                && l.session == self.session
            {
                l.xact_count = l.xact_count.saturating_sub(1);
                if l.session_count + l.xact_count == 0 {
                    locks.remove(&key);
                }
            }
        }
        drop(locks);
        table().1.notify_waiters();
    }

    /// `DISCARD ALL`, which includes `pg_advisory_unlock_all()`: a pool's
    /// connection keeps no lock of the client that left it.
    pub(crate) fn unlock_all(&self) {
        self.release_session(|_| true);
    }

    /// Whether a lock is held that only an unlock or the session's end lets
    /// go.
    pub(crate) fn holds_session_lock(&self) -> bool {
        self.used.load(Ordering::Relaxed)
            && table()
                .0
                .lock()
                .expect("advisory lock table")
                .values()
                .any(|l| l.session == self.session && l.session_count > 0)
    }

    /// The block ended: its xact locks go. Called once its commit is seen by
    /// every session, never before: whoever takes the lock next reads what
    /// this block wrote. Nothing for a block a part of an autocommit
    /// statement opened: the locks go with the statement.
    pub(crate) fn end_block(&self) {
        if !self.in_statement.load(Ordering::Relaxed) {
            self.release_xact(0);
            return;
        }
        // The statement goes on as its own owner.
        self.nested.store(NO_TX, Ordering::Relaxed);
        if self.used.load(Ordering::Relaxed) {
            self.owner.lock().1 = crate::core::mvcc::owner::current().map_or(NO_TX, |o| o.owner.id());
        }
    }

    /// Where a savepoint stands among the transaction-level locks.
    pub(crate) fn mark(&self) -> usize {
        self.xact().len()
    }

    /// The work since the savepoint at `mark` is undone: the locks taken
    /// since go, as PostgreSQL lets go of a subtransaction's.
    pub(crate) fn rollback_to(&self, mark: usize) {
        self.release_xact(mark);
    }

    /// Whether the open transaction holds a lock of its own level.
    #[cfg(feature = "sharding_2pc")]
    pub(crate) fn holds_xact(&self) -> bool {
        !self.xact().is_empty()
    }

    /// Whether a key is held at both levels, which PostgreSQL cannot prepare.
    #[cfg(feature = "sharding_2pc")]
    pub(crate) fn holds_both_levels(&self) -> bool {
        let keys = self.xact().clone();
        let locks = table().0.lock().expect("advisory lock table");
        keys.iter().any(|key| locks.get(key).is_some_and(|l| l.session == self.session && l.session_count > 0))
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.release_xact(0);
        self.release_session(|_| true);
    }
}

/// What an advisory-lock statement asks.
#[derive(Debug, PartialEq)]
pub(crate) enum Call {
    Lock { key: (bool, i64), xact: bool, wait: bool },
    Unlock((bool, i64)),
    UnlockAll,
    /// MySQL's `GET_LOCK(name, timeout)`: a named lock ([`named_key`]), waited
    /// for up to `timeout` seconds (a negative one: for ever).
    Named { name: String, timeout: f64 },
    /// `RELEASE_LOCK(name)`.
    ReleaseNamed(String),
    /// `IS_FREE_LOCK(name)`.
    IsFree(String),
    /// `RELEASE_ALL_LOCKS()`.
    ReleaseAllNamed,
}

/// The key space of MySQL's named locks: no database's, as they are the
/// server's.
const NAMED: u64 = u64::MAX;

/// The key of the named lock `name` as `database`'s sessions mean it. The
/// server's, as in MySQL, where one owner's sessions in several databases
/// meet on it; under a tenancy policy a server is many customers', and a name
/// is its database's: one customer's `GET_LOCK` neither holds another's up
/// nor says when it runs.
fn named_key(database: &Database, name: &str) -> Key {
    named_key_in(crate::core::policy_hooks::installed().then_some(database.id), name)
}

/// [`named_key`] among the names of database `database`, or the server's.
fn named_key_in(database: Option<u64>, name: &str) -> Key {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    database.hash(&mut h);
    name.to_ascii_lowercase().hash(&mut h);
    (NAMED, false, h.finish() as i64)
}

impl Held {
    fn holds(&self, key: Key) -> Option<bool> {
        let locks = table().0.lock().expect("advisory lock table");
        locks.get(&key).filter(|l| l.session_count + l.xact_count > 0).map(|l| l.session == self.session)
    }
}

/// What a statement `SELECT pg_…advisory…(args)[::type…][ = true] [AS label]`
/// says.
struct Parts {
    /// The function it calls.
    name: String,
    args: Vec<String>,
    label: String,
    /// What is made of the call's answer, as SQL to go behind it: its casts,
    /// and a comparison.
    tail: String,
    compared: bool,
    /// Why the answer has no such cast. Said before anything is locked.
    refusal: Option<String>,
}

impl Parts {
    /// `value`, an answer of the call, as the statement gives it.
    fn made_of(&self, value: &str) -> String {
        match (self.tail.is_empty(), self.compared) {
            (true, _) => value.to_string(),
            (_, true) => format!("(({value}){})", self.tail),
            _ => format!("({value}){}", self.tail),
        }
    }

    /// The statement that gives `value`, an answer of the call.
    fn answer(&self, value: &str) -> String {
        format!("SELECT {} AS {}", self.made_of(value), self.quoted_label())
    }

    fn quoted_label(&self) -> String {
        format!("\"{}\"", self.label.replace('"', "\"\""))
    }

    /// Whether the call answers true or false, and not the void
    /// `pg_advisory_lock` returns, an empty text.
    fn boolean(&self) -> bool {
        answers_boolean(&self.name)
    }
}

fn answers_boolean(name: &str) -> bool {
    name.contains("try_") || (name.contains("unlock") && name != "pg_advisory_unlock_all")
}

/// The type `text` starts with, by PostgreSQL's name, and the length of its
/// spelling; `None` for one a lock's answer is not cast to here.
fn type_at(text: &str) -> Option<(&'static str, usize)> {
    let word_at = |at: usize| text[at..].bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
    let blank_at = |at: usize| text[at..].len() - text[at..].trim_start().len();
    let mut end = word_at(0);
    let ty = match text[..end].to_ascii_lowercase().as_str() {
        "bool" | "boolean" => "boolean",
        "int" | "int4" | "integer" => "integer",
        "int2" | "smallint" => "smallint",
        "int8" | "bigint" => "bigint",
        "float4" | "real" => "real",
        "float8" => "double precision",
        "numeric" | "decimal" => "numeric",
        "text" => "text",
        "varchar" => "character varying",
        "bpchar" => "bpchar",
        "char" | "character" => {
            let next = end + blank_at(end);
            let word = word_at(next);
            if text[next..next + word].eq_ignore_ascii_case("varying") {
                end = next + word;
                "character varying"
            } else {
                "character"
            }
        }
        _ => return None,
    };
    let open = end + blank_at(end);
    if text[open..].starts_with('(') {
        let close = open + text[open..].find(')')?;
        let length = text[open + 1..close].trim();
        if !is_text(ty) || length.is_empty() || !length.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        end = close + 1;
    }
    Some((ty, end))
}

fn is_text(ty: &str) -> bool {
    matches!(ty, "text" | "character varying" | "character" | "bpchar")
}

/// Whether PostgreSQL casts a value of `from` to `to`, of the types
/// [`type_at`] knows and `void`.
fn casts(from: &str, to: &str) -> bool {
    is_text(to)
        || is_text(from)
        || match from {
            "void" => false,
            "boolean" => matches!(to, "boolean" | "integer"),
            "integer" => true,
            _ => to != "boolean",
        }
}

/// The parts of a statement that is one lock call, `None` for any other.
fn parts(stmt: &str) -> Option<Parts> {
    let s = stmt.trim().trim_end_matches(';').trim();
    let rest = s.get(..6).filter(|w| w.eq_ignore_ascii_case("SELECT")).map(|_| s[6..].trim_start())?;
    // `CAST(call AS type)`: the call with `::type` behind it.
    if let Some(open) = rest.get(..4).filter(|w| w.eq_ignore_ascii_case("CAST")).map(|_| rest.len() - rest[4..].trim_start().len())
        && rest[open..].starts_with('(')
    {
        let close = crate::core::sql_scan::matching_close(rest, open)?;
        let inner = &rest[open + 1..close];
        let at = crate::core::rql::join::find_keyword(inner, "AS", 0)?;
        return parts(&format!("SELECT {}::{}{}", inner[..at].trim(), inner[at + 2..].trim(), &rest[close + 1..]));
    }
    let rest = rest.strip_prefix("pg_catalog.").unwrap_or(rest);
    let open = rest.find('(')?;
    let name = rest[..open].trim().to_ascii_lowercase();
    let mysql = matches!(name.as_str(), "get_lock" | "release_lock" | "is_free_lock" | "release_all_locks");
    if !mysql && !(name.starts_with("pg_") && name.contains("advisory_") && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')) {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(rest, open)?;
    let args: Vec<String> = crate::core::sql_scan::split_top_level(&rest[open + 1..close], b',')
        .into_iter()
        .map(|a| a.trim().to_string())
        .filter(|a| !a.is_empty())
        .collect();
    let mut after = rest[close + 1..].trim();
    let (mut tail, mut compared, mut refusal) = (String::new(), false, None);
    if !mysql {
        let mut from = if answers_boolean(&name) { "boolean" } else { "void" };
        while let Some(cast) = after.strip_prefix("::").map(str::trim_start) {
            let (to, len) = type_at(cast)?;
            if refusal.is_none() && !casts(from, to) {
                refusal = Some(format!("cannot cast type {from} to {to}"));
            }
            tail.push_str("::");
            tail.push_str(&cast[..len]);
            from = to;
            after = cast[len..].trim_start();
        }
        if from == "boolean"
            && let Some(with) = after.strip_prefix('=').map(str::trim_start)
        {
            let word = with.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
            let value = ["TRUE", "FALSE"].into_iter().find(|v| with[..word].eq_ignore_ascii_case(v))?;
            tail.push_str(" = ");
            tail.push_str(value);
            compared = true;
            after = with[word..].trim_start();
        }
    }
    let label = if after.is_empty() {
        if compared { "?column?".to_string() } else { name.clone() }
    } else {
        let alias = match after.get(..2).filter(|w| w.eq_ignore_ascii_case("AS")) {
            Some(_) if after[2..].starts_with(|c: char| c.is_whitespace() || c == '"') => after[2..].trim_start(),
            _ => after,
        };
        // One label and nothing more: another select item (`,id`) read as
        // one would be dropped, a second lock with it.
        match alias.strip_prefix('"').and_then(|a| a.strip_suffix('"')) {
            Some(inner) if !inner.is_empty() && !inner.replace("\"\"", "").contains('"') => inner.replace("\"\"", "\""),
            None if alias.starts_with(|c: char| c.is_alphabetic() || c == '_')
                && alias.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$') =>
            {
                alias.to_string()
            }
            _ => return None,
        }
    };
    Some(Parts { name, args, label, tail, compared, refusal })
}

/// `stmt` without its comments, when it may be a lock call: a `FROM` or a
/// quote in one is no part of the statement. Any other statement as it is.
fn uncommented(stmt: &str) -> std::borrow::Cow<'_, str> {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    if starts_with_keyword(after_leading_comments(stmt), "SELECT")
        && (contains_ignore_ascii_case(stmt, b"advisory_") || contains_ignore_ascii_case(stmt, b"_lock"))
        && (stmt.contains("--") || stmt.contains("/*"))
    {
        return std::borrow::Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(stmt));
    }
    std::borrow::Cow::Borrowed(stmt)
}

/// `stmt` up to its `FROM`, and from it on: a call over a relation's rows
/// (`SELECT pg_advisory_xact_lock(k) FROM unnest(…) v(k)`).
fn before_from(stmt: &str) -> (&str, &str) {
    let stmt = stmt.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"advisory_") {
        return (stmt, "");
    }
    match crate::core::rql::join::find_keyword(stmt, "FROM", 0) {
        Some(at) => (stmt[..at].trim_end(), &stmt[at..]),
        None => (stmt, ""),
    }
}

/// The calls of a select list that is nothing but two or more of them
/// (`SELECT pg_advisory_lock(1), pg_advisory_lock(2)`), each as a statement
/// of its own, in the order PostgreSQL makes them; `None` for any other.
fn several(stmt: &str) -> Option<Vec<String>> {
    let (head, rest) = before_from(stmt);
    if !rest.is_empty() || !head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    let items = crate::core::sql_scan::split_top_level(&head[6..], b',');
    if items.len() < 2 {
        return None;
    }
    items
        .into_iter()
        .map(|item| {
            let one = format!("SELECT {}", item.trim());
            let name = parts(&one)?.name;
            (name == "pg_advisory_unlock_all" || named(&name, (false, 0)).is_some()).then_some(one)
        })
        .collect()
}

/// Runs a call whose keys are read from a relation's rows or are more than
/// constant arithmetic (`hashtextextended('job', 0)`): the keys are computed
/// by the session's own statement path, and the lock taken for each row in
/// order. The statement that gives the answer; `None` for any other
/// statement.
pub(super) async fn computed(
    database: &rclite::Arc<Database>,
    state: &mut super::SessionState,
    stmt: &str,
) -> std::io::Result<Option<Result<String, String>>> {
    let stmt = &*uncommented(stmt);
    if let Some(calls) = several(stmt) {
        // Before the first of them locks anything.
        if let Some(refusal) = calls.iter().find_map(|one| parts(one)?.refusal) {
            return Ok(Some(Err(refusal)));
        }
        let mut answers = Vec::with_capacity(calls.len());
        for one in &calls {
            let answer = match (call(one), parts(one)) {
                (Some(Ok(asked)), Some(p)) => run(&state.advisory, database, asked).await.map(|value| p.answer(value)),
                _ => match Box::pin(computed(database, state, one)).await? {
                    Some(answer) => answer,
                    None => return Ok(None),
                },
            };
            match answer {
                Ok(answer) => answers.push(answer["SELECT ".len()..].to_string()),
                Err(e) => return Ok(Some(Err(e))),
            }
        }
        return Ok(Some(Ok(format!("SELECT {}", answers.join(", ")))));
    }
    let (head, rest) = before_from(stmt);
    let Some(p) = parts(head) else { return Ok(None) };
    if let Some(refusal) = &p.refusal {
        return Ok(Some(Err(refusal.clone())));
    }
    let (name, args) = (&p.name, &p.args);
    if !name.starts_with("pg_") || args.is_empty() || (rest.is_empty() && !matches!(call(stmt), Some(Err(_)))) {
        return Ok(None);
    }
    let keys = match args.as_slice() {
        [key] => format!("({key})::bigint"),
        [a, b] => format!("({a})::integer, ({b})::integer"),
        _ => return Ok(None),
    };
    // A function this module does not have, before anything is computed.
    if named(name, (false, 0)).is_none() {
        return Ok(None);
    }
    let rows = match super::trigger_exec::query_as_session(database, state, &format!("SELECT {keys} {rest}")).await? {
        Ok(rows) => rows.rows,
        Err(e) => return Ok(Some(Err(e))),
    };
    let void = !p.boolean();
    let mut answers = Vec::with_capacity(rows.len());
    for row in rows {
        let read: Option<Vec<i64>> = row.iter().map(|cell| cell.as_deref().and_then(|v| v.parse().ok())).collect();
        let key = match read.as_deref() {
            Some([key]) => (false, *key),
            Some([a, b]) => (true, (a << 32) | (*b as u32 as i64)),
            // A strict function: a NULL key takes nothing and answers NULL.
            _ => {
                answers.push(if void { "NULL::text" } else { "NULL::boolean" });
                continue;
            }
        };
        let Some(asked) = named(name, key) else { return Ok(None) };
        // A row whose lock is free waits for nothing, so asks nothing there.
        if let Some(reason) = crate::core::cancel::tripped() {
            return Ok(Some(Err(reason.eval_error().as_str().to_string())));
        }
        match run(&state.advisory, database, asked).await {
            Ok(answer) => answers.push(answer),
            Err(e) => return Ok(Some(Err(e))),
        }
    }
    Ok(Some(Ok(match answers.as_slice() {
        [one] => p.answer(one),
        [] => format!("{} WHERE FALSE", p.answer(if void { "''" } else { "TRUE" })),
        many => {
            let tuples: Vec<String> = many.iter().enumerate().map(|(n, v)| format!("({n}, {v})")).collect();
            format!("{} FROM (VALUES {}) AS v(n, answer) ORDER BY v.n", p.answer("v.answer"), tuples.join(", "))
        }
    })))
}

/// The call the PostgreSQL function `name` makes on `key`; `None` for a name
/// that is none of them.
fn named(name: &str, key: (bool, i64)) -> Option<Call> {
    Some(match name.trim_end_matches("_shared") {
        "pg_advisory_unlock" => Call::Unlock(key),
        "pg_advisory_lock" => Call::Lock { key, xact: false, wait: true },
        "pg_advisory_xact_lock" => Call::Lock { key, xact: true, wait: true },
        "pg_try_advisory_lock" => Call::Lock { key, xact: false, wait: false },
        "pg_try_advisory_xact_lock" => Call::Lock { key, xact: true, wait: false },
        _ => return None,
    })
}

/// The answer's shape, for a describe and for the reply: a statement that
/// returns the constant the call would (`TRUE`, or the void PostgreSQL's
/// `pg_advisory_lock` returns, an empty text), cast as the call's answer is
/// and under its label.
pub(crate) fn shape(stmt: &str) -> Option<String> {
    let stmt = &*uncommented(stmt);
    if let Some(calls) = several(stmt) {
        let answers = calls.iter().map(|one| Some(shape(one)?["SELECT ".len()..].to_string())).collect::<Option<Vec<_>>>()?;
        return Some(format!("SELECT {}", answers.join(", ")));
    }
    let p = parts(before_from(stmt).0)?;
    // MySQL's answer 1 or 0 (NULL for a lock no one holds).
    if matches!(p.name.as_str(), "get_lock" | "release_lock" | "is_free_lock" | "release_all_locks") {
        return Some(p.answer("1"));
    }
    let void = matches!(p.name.as_str(), "pg_advisory_lock" | "pg_advisory_xact_lock" | "pg_advisory_lock_shared" | "pg_advisory_xact_lock_shared" | "pg_advisory_unlock_all");
    if !p.boolean() && !void {
        return None;
    }
    // One that is refused is described all the same: running it says why.
    if p.refusal.is_some() {
        return Some(format!("SELECT NULL::text AS {}", p.quoted_label()));
    }
    Some(p.answer(if void { "''" } else { "TRUE" }))
}

/// The statement that gives `value`, what [`run`] answered for `stmt`'s call.
pub(crate) fn answer(stmt: &str, value: &str) -> Option<String> {
    Some(parts(&uncommented(stmt))?.answer(value))
}

/// A key's value: a number, quoted or not, or a bound one, or integer
/// arithmetic over such numbers (`923456 + 1`, `(7 * 100) % 13`, `-(5)`).
/// `None` for anything else, and for arithmetic out of a `bigint`'s range.
fn number(text: &str) -> Option<i64> {
    let mut at = Arithmetic { rest: text.as_bytes() };
    let value = at.sum()?;
    at.blank();
    at.rest.is_empty().then_some(value)
}

/// PostgreSQL's `hashtext`.
fn hashtext(key: &[u8]) -> i32 {
    crate::core::rql::pg_functions::hash_bytes(key, 0) as i32
}

struct Arithmetic<'a> {
    rest: &'a [u8],
}

impl Arithmetic<'_> {
    fn blank(&mut self) {
        while let [b, rest @ ..] = self.rest
            && b.is_ascii_whitespace()
        {
            self.rest = rest;
        }
    }

    fn eat(&mut self, byte: u8) -> bool {
        self.blank();
        match self.rest {
            [b, rest @ ..] if *b == byte => {
                self.rest = rest;
                true
            }
            _ => false,
        }
    }

    /// Takes `word` (any case) when it is next and a whole word.
    fn word(&mut self, word: &str) -> bool {
        self.blank();
        let n = word.len();
        let found = self.rest.len() >= n
            && self.rest[..n].eq_ignore_ascii_case(word.as_bytes())
            && !self.rest.get(n).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
        if found {
            self.rest = &self.rest[n..];
        }
        found
    }

    fn sum(&mut self) -> Option<i64> {
        crate::core::stack_limit::must();
        let mut value = self.product()?;
        loop {
            if self.eat(b'+') {
                value = value.checked_add(self.product()?)?;
            } else if self.eat(b'-') {
                value = value.checked_sub(self.product()?)?;
            } else {
                return Some(value);
            }
        }
    }

    fn product(&mut self) -> Option<i64> {
        let mut value = self.term()?;
        loop {
            if self.eat(b'*') {
                value = value.checked_mul(self.term()?)?;
            } else if self.eat(b'/') {
                value = value.checked_div(self.term()?)?;
            } else if self.eat(b'%') {
                value = value.checked_rem(self.term()?)?;
            } else {
                return Some(value);
            }
        }
    }

    fn term(&mut self) -> Option<i64> {
        let value = if self.eat(b'-') {
            self.term()?.checked_neg()?
        } else if self.eat(b'+') {
            self.term()?
        } else if self.eat(b'(') {
            let inner = self.sum()?;
            if !self.eat(b')') {
                return None;
            }
            inner
        } else if self.word("hashtext") {
            // `hashtext('name')`, how a migrator turns a name into a key.
            if !(self.eat(b'(') && self.eat(b'\'')) {
                return None;
            }
            let mut text = Vec::new();
            loop {
                match self.rest {
                    [b'\'', b'\'', rest @ ..] => {
                        text.push(b'\'');
                        self.rest = rest;
                    }
                    [b'\'', rest @ ..] => {
                        self.rest = rest;
                        break;
                    }
                    [b, rest @ ..] => {
                        text.push(*b);
                        self.rest = rest;
                    }
                    [] => return None,
                }
            }
            if self.rest.starts_with(b"::text") {
                self.rest = &self.rest[6..];
            }
            if !self.eat(b')') {
                return None;
            }
            hashtext(&text) as i64
        } else if self.eat(b'\'') {
            let end = self.rest.iter().position(|b| *b == b'\'')?;
            let inner = std::str::from_utf8(&self.rest[..end]).ok()?.trim().parse::<i64>().ok()?;
            self.rest = &self.rest[end + 1..];
            inner
        } else {
            let digits = self.rest.iter().take_while(|b| b.is_ascii_digit()).count();
            let found = std::str::from_utf8(&self.rest[..digits]).ok()?.parse::<i64>().ok()?;
            self.rest = &self.rest[digits..];
            found
        };
        // An integer cast changes nothing here, in its type's range.
        loop {
            self.blank();
            let Some(after) = self.rest.strip_prefix(b"::") else { return Some(value) };
            let name = after.iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_').count();
            let cast = std::str::from_utf8(&after[..name]).ok()?.to_ascii_lowercase();
            let fits = match cast.as_str() {
                "bigint" | "int8" => true,
                "integer" | "int" | "int4" => i32::try_from(value).is_ok(),
                "smallint" | "int2" => i16::try_from(value).is_ok(),
                _ => false,
            };
            if !fits {
                return None;
            }
            self.rest = &after[name..];
        }
    }
}

/// The call `stmt` makes, `Some(Err)` for one with arguments that are no
/// key, `None` for any other statement.
pub(crate) fn call(stmt: &str) -> Option<Result<Call, String>> {
    let Parts { name, args, .. } = parts(&uncommented(stmt))?;
    let key = || -> Result<(bool, i64), String> {
        match args.as_slice() {
            [k] => number(k).map(|k| (false, k)).ok_or_else(|| format!("{name} needs a bigint key")),
            [a, b] => match (number(a), number(b)) {
                // Out of `integer`'s range it is no key: cut to 32 bits it
                // was another one's.
                (Some(a), Some(b)) if i32::try_from(a).is_ok() && i32::try_from(b).is_ok() => Ok((true, (a << 32) | (b as u32 as i64))),
                _ => Err(format!("{name} needs two integer keys")),
            },
            _ => Err(format!("function {name} takes one bigint or two integer keys")),
        }
    };
    let text = |at: usize| -> Option<String> {
        let a = args.get(at)?.trim();
        let a = a.split("::").next().unwrap_or(a).trim();
        Some(if a.starts_with('\'') && a.ends_with('\'') && a.len() >= 2 { a[1..a.len() - 1].replace("''", "'") } else { a.to_string() })
    };
    match name.as_str() {
        "get_lock" => {
            let (Some(lock), Some(timeout)) = (text(0), text(1)) else {
                return Some(Err("GET_LOCK takes a name and a timeout".to_string()));
            };
            return Some(Ok(Call::Named { name: lock, timeout: timeout.trim().parse::<f64>().unwrap_or(0.0) }));
        }
        "release_lock" => return Some(text(0).map(Call::ReleaseNamed).ok_or_else(|| "RELEASE_LOCK takes a name".to_string())),
        "is_free_lock" => return Some(text(0).map(Call::IsFree).ok_or_else(|| "IS_FREE_LOCK takes a name".to_string())),
        "release_all_locks" => return Some(Ok(Call::ReleaseAllNamed)),
        _ => {}
    }
    if name == "pg_advisory_unlock_all" {
        return Some(Ok(Call::UnlockAll));
    }
    named(&name, (false, 0))?;
    Some(key().map(|key| named(&name, key).expect("a name checked above")))
}

/// Runs `call` for the session in database `database`: the value the
/// statement answers (`TRUE`/`FALSE`, or `''` for a void). A transaction-level
/// lock is kept to the end of the block or, outside one, of the client's
/// statement ([`Held::end_statement`]).
pub(crate) async fn run(held: &Held, database: &Database, call: Call) -> Result<&'static str, String> {
    let of = |key: (bool, i64)| (database.id, key.0, key.1);
    Ok(match call {
        Call::Lock { key, xact, wait } => {
            let got = held.lock(database, of(key), xact, wait).await?;
            if wait { "''" } else if got { "TRUE" } else { "FALSE" }
        }
        Call::Unlock(key) => {
            if held.unlock(of(key)) {
                "TRUE"
            } else {
                crate::core::notice::push("WARNING", "01000", "you don't own a lock of type ExclusiveLock".to_string());
                "FALSE"
            }
        }
        Call::UnlockAll => {
            // Session-level locks only: the open transaction keeps its own.
            held.release_session(|key| key.0 != NAMED);
            "''"
        }
        Call::Named { name, timeout } => {
            let key = named_key(database, &name);
            let got = if timeout == 0.0 {
                held.lock(database, key, false, false).await?
            } else if timeout < 0.0 {
                held.lock(database, key, false, true).await?
            } else {
                let span = std::time::Duration::try_from_secs_f64(timeout).unwrap_or(std::time::Duration::MAX);
                match tokio::time::timeout(span, held.lock(database, key, false, true)).await {
                    Ok(got) => got?,
                    Err(_) => false,
                }
            };
            if got { "1" } else { "0" }
        }
        Call::ReleaseNamed(name) => {
            let key = named_key(database, &name);
            match held.holds(key) {
                None => "NULL",
                Some(false) => "0",
                Some(true) => {
                    held.unlock(key);
                    "1"
                }
            }
        }
        Call::IsFree(name) => {
            if held.holds(named_key(database, &name)).is_some() { "0" } else { "1" }
        }
        Call::ReleaseAllNamed => {
            held.release_session(|key| key.0 == NAMED);
            "1"
        }
    })
}

/// The transaction-level locks of prepared transactions (`PREPARE
/// TRANSACTION`), held until `COMMIT PREPARED` or `ROLLBACK PREPARED`: until
/// then what the transaction wrote is seen by nobody. Kept across a restart
/// in a synced file per transaction, `prepared_advisory/<id>`, a line per key.
#[cfg(feature = "sharding_2pc")]
pub(crate) mod prepared {
    use std::collections::HashSet;
    use std::io::Write;
    use std::path::PathBuf;

    use super::*;

    #[derive(Default)]
    struct Holders {
        /// The databases whose files have been read since the start.
        restored: HashSet<u64>,
        /// By database and transaction.
        held: HashMap<(u64, TxId), Held>,
    }

    fn holders() -> std::sync::MutexGuard<'static, Holders> {
        static HOLDERS: OnceLock<Mutex<Holders>> = OnceLock::new();
        HOLDERS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner())
    }

    fn dir(database: &Database) -> Option<PathBuf> {
        database.location.as_ref().map(|l| PathBuf::from(l).join("prepared_advisory"))
    }

    /// Moves the transaction-level locks of `from` to the transaction `tx`
    /// about to be prepared. Before the prepare, so whoever finishes it finds
    /// them; [`release`] when the prepare then fails.
    pub(crate) fn keep(database: &Database, tx: TxId, from: &Held) -> std::io::Result<()> {
        let mut keys = from.xact().clone();
        if keys.is_empty() {
            return Ok(());
        }
        keys.sort_unstable();
        keys.dedup();
        if let Some(dir) = dir(database) {
            std::fs::create_dir_all(&dir)?;
            let text: String = keys.iter().map(|(_, pair, key)| format!("{} {key}\n", u8::from(*pair))).collect();
            let tmp = dir.join(format!("{tx}.tmp"));
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, dir.join(tx.to_string()))?;
            crate::core::sync_path::sync_dir(&dir)?;
            if let Some(parent) = dir.parent() {
                crate::core::sync_path::sync_dir(parent)?;
            }
        }
        let holder = Held::new();
        *holder.owner.lock() = (database.id, tx);
        {
            // In one step under the table's lock: never free between the two.
            let mut locks = table().0.lock().expect("advisory lock table");
            for key in &keys {
                if let Some(l) = locks.get_mut(key)
                    && l.session == from.session
                {
                    l.session = holder.session;
                    l.pid = 0;
                    l.xact_count = 1;
                    l.owner = holder.owner.clone();
                }
            }
        }
        from.xact().clear();
        *holder.xact() = keys;
        holder.used.store(true, Ordering::Relaxed);
        holders().held.insert((database.id, tx), holder);
        Ok(())
    }

    /// The prepared transaction `tx` has ended, its commit seen by every
    /// session: its locks go.
    pub(crate) fn release(database: &Database, tx: TxId) {
        let mut all = holders();
        drop(all.held.remove(&(database.id, tx)));
        // Under the same lock, so `restore` never reads a file whose
        // transaction has ended. One a crash leaves is not taken up again.
        if let Some(dir) = dir(database) {
            let _ = std::fs::remove_file(dir.join(tx.to_string()));
        }
    }

    /// Takes the locks of the transactions still prepared from before a
    /// restart, once, before the first lock is asked for in `database`.
    pub(super) fn restore(database: &Database) -> Result<(), String> {
        let mut all = holders();
        if all.restored.contains(&database.id) {
            return Ok(());
        }
        if let Some(dir) = dir(database).filter(|d| d.is_dir()) {
            let failed = |e: String| format!("could not read the advisory locks of the prepared transactions: {e}");
            let still: HashSet<TxId> = database.prepared().map_err(failed)?.into_values().collect();
            for entry in std::fs::read_dir(&dir).map_err(|e| failed(e.to_string()))? {
                let path = entry.map_err(|e| failed(e.to_string()))?.path();
                let Some(tx) = path.file_name().and_then(|n| n.to_str()).and_then(|n| n.parse::<TxId>().ok()) else { continue };
                if !still.contains(&tx) {
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
                let text = std::fs::read_to_string(&path).map_err(|e| failed(e.to_string()))?;
                let holder = Held::new();
                *holder.owner.lock() = (database.id, tx);
                for line in text.lines() {
                    let key = line
                        .split_once(' ')
                        .and_then(|(pair, key)| Some((database.id, pair == "1", key.parse::<i64>().ok()?)))
                        .ok_or_else(|| failed(format!("{}: a malformed line", path.display())))?;
                    let _ = holder.take(key, true);
                }
                all.held.insert((database.id, tx), holder);
            }
        }
        all.restored.insert(database.id);
        Ok(())
    }

    /// As after a restart: the locks of `database`'s prepared transactions
    /// are only in their files.
    #[cfg(test)]
    pub(crate) fn forget(database: &Database) {
        let mut all = holders();
        all.restored.remove(&database.id);
        all.held.retain(|(id, _), _| *id != database.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `DISCARD ALL` lets go of the session's locks, as PostgreSQL's does: a
    /// pool resets a connection with it, and the client that left held one
    /// on the pooled connection until the pool restarted.
    #[tokio::test(flavor = "multi_thread")]
    async fn discard_all_releases_the_sessions_locks() {
        use crate::pgwire::correlated_subquery_tests::pg_rows;
        use crate::pgwire::owner_tests::{ok, session};
        let db = crate::replication::test_support::in_memory_database().await;
        let (mut a, mut b) = (session(&db), session(&db));
        let try_lock = "SELECT pg_try_advisory_lock(880000 + 17)";
        ok(&db, &mut a, "SELECT pg_advisory_lock(880017)").await;
        ok(&db, &mut a, "SELECT pg_advisory_lock(880017)").await;
        assert_eq!(pg_rows(&db, &mut b, try_lock).await[0][0].as_deref(), Some("f"));
        ok(&db, &mut a, "DISCARD ALL").await;
        assert_eq!(pg_rows(&db, &mut b, try_lock).await[0][0].as_deref(), Some("t"));
        assert_eq!(pg_rows(&db, &mut a, try_lock).await[0][0].as_deref(), Some("f"));
        // Empty, it is still compared by its columns' types.
        assert_eq!(pg_rows(&db, &mut a, "SELECT count(*) FROM pg_locks WHERE objid = 424242 AND granted AND locktype = 'advisory'").await[0][0].as_deref(), Some("0"));
        // `pg_locks` shows who holds it: the key's two halves, and granted.
        ok(&db, &mut b, "SELECT pg_advisory_lock(7, 9)").await;
        let held = pg_rows(
            &db,
            &mut a,
            "SELECT locktype, classid, objid, objsubid, mode, granted FROM pg_locks WHERE locktype = 'advisory' AND objid IN (880017, 9) ORDER BY objid",
        )
        .await;
        let cells = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or_default()).collect::<Vec<_>>().join(" ");
        assert_eq!(held.iter().map(cells).collect::<Vec<_>>(), ["advisory 7 9 2 ExclusiveLock t", "advisory 0 880017 1 ExclusiveLock t"]);
        // One waited for is listed as not granted, until the wait ends.
        let waiter = tokio::spawn({
            let db = db.clone();
            async move {
                let mut c = session(&db);
                ok(&db, &mut c, "SELECT pg_advisory_lock(880017)").await;
            }
        });
        let count = "SELECT count(*) FROM pg_locks WHERE objid = 880017 AND NOT granted";
        for _ in 0..200 {
            if pg_rows(&db, &mut a, count).await[0][0].as_deref() == Some("1") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(pg_rows(&db, &mut a, count).await[0][0].as_deref(), Some("1"));
        ok(&db, &mut b, "SELECT pg_advisory_unlock_all()").await;
        waiter.await.unwrap();
        assert_eq!(pg_rows(&db, &mut a, count).await[0][0].as_deref(), Some("0"));
        assert_eq!(pg_rows(&db, &mut a, "SELECT count(*) FROM pg_locks WHERE objid = 9").await[0][0].as_deref(), Some("0"));
    }

    #[test]
    fn calls_are_read() {
        assert_eq!(call("SELECT pg_try_advisory_lock(12345)"), Some(Ok(Call::Lock { key: (false, 12345), xact: false, wait: false })));
        assert_eq!(
            call("SELECT pg_advisory_xact_lock(1005, 349025233)"),
            Some(Ok(Call::Lock { key: (true, (1005 << 32) | 349025233), xact: true, wait: true }))
        );
        assert_eq!(call("select pg_advisory_unlock('7')"), Some(Ok(Call::Unlock((false, 7)))));
        assert_eq!(call("SELECT pg_advisory_unlock_all()"), Some(Ok(Call::UnlockAll)));
        assert_eq!(call("SELECT 1"), None);
        // A key computed from integers, as PostgreSQL takes one.
        assert_eq!(call("SELECT pg_try_advisory_lock(923456+1)"), Some(Ok(Call::Lock { key: (false, 923457), xact: false, wait: false })));
        assert_eq!(call("SELECT pg_advisory_lock((7 * 100) % 13 - -2)"), Some(Ok(Call::Lock { key: (false, 13), xact: false, wait: true })));
        assert_eq!(call("SELECT pg_advisory_unlock('42'::bigint + 1::int)"), Some(Ok(Call::Unlock((false, 43)))));
        assert_eq!(call("SELECT pg_advisory_unlock(-9223372036854775807 - 1)"), Some(Ok(Call::Unlock((false, i64::MIN)))));
        // PostgreSQL 18's own values.
        for (text, hash) in [
            ("", -1477818771),
            ("a", 1075015857),
            ("abc", -785388649),
            ("migrations", 331260518),
            ("hello world, this is a longer string!", -1018346466),
            ("abcdefghijkl", -1586087212),
            ("abcdefghijklm", 405849808),
            ("süß", -2145690921),
        ] {
            assert_eq!(hashtext(text.as_bytes()), hash, "{text}");
        }
        assert_eq!(call("SELECT pg_advisory_lock(hashtext('migrations'))"), Some(Ok(Call::Lock { key: (false, 331260518), xact: false, wait: true })));
        assert_eq!(call("SELECT pg_try_advisory_lock(42, HASHTEXT('abc'::text))"), Some(Ok(Call::Lock { key: (true, (42 << 32) | (-785388649i32 as u32 as i64)), xact: false, wait: false })));
        for bad in ["hashtext(1)", "hashtext('a' || 'b')", "hashtexts('a')", "1 +", "9223372036854775807 + 1", "1 / 0", "now()", "1 2", "'a'", "1::text", "5000000000::int", "40000::int2", "5000000000, 1", "1, 2147483648"] {
            assert!(matches!(call(&format!("SELECT pg_advisory_lock({bad})")), Some(Err(_))), "{bad}");
        }
        assert_eq!(
            call("SELECT pg_advisory_lock(-2147483648, -1)"),
            Some(Ok(Call::Lock { key: (true, ((i32::MIN as i64) << 32) | 0xffff_ffff), xact: false, wait: true }))
        );
        assert_eq!(
            call("SELECT get_lock('1667824628', '0') AS \"GET_LOCK(?, ?)\""),
            Some(Ok(Call::Named { name: "1667824628".into(), timeout: 0.0 }))
        );
        assert_eq!(shape("SELECT pg_try_advisory_lock($1)").as_deref(), Some("SELECT TRUE AS \"pg_try_advisory_lock\""));
        assert_eq!(shape("SELECT pg_advisory_lock(1) AS l").as_deref(), Some("SELECT '' AS \"l\""));
        assert_eq!(
            shape("select pg_try_advisory_xact_lock(k) as ok from unnest(array[1,2]::bigint[]) as v(k)").as_deref(),
            Some("SELECT TRUE AS \"ok\"")
        );
        assert_eq!(
            shape("SELECT pg_advisory_lock(11), pg_try_advisory_lock(12, 3) AS b;").as_deref(),
            Some("SELECT '' AS \"pg_advisory_lock\", TRUE AS \"b\"")
        );
        for other in ["SELECT pg_advisory_lock(1), 2", "SELECT pg_advisory_lock(1), id FROM t"] {
            assert!(shape(other).is_none(), "{other}");
        }
        // PostgreSQL 18's `hashtextextended`.
        use crate::core::rql::pg_functions::hash_bytes;
        for (text, seed, hash) in [
            ("", 0i64, -6939563903564495251i64),
            ("", 8589934597, 1814713441143525911),
            ("x", 0, -474845166489675639),
            ("x", 1, -504344683840945215),
            ("x", -5, 8755650322980372983),
            ("abcdefghijkl", 0, -7556637188122330412),
            ("abcdefghijkl", -5, -4048106374316729991),
            ("hello world, this is a longer string!", 1, 3820174191426116858),
            ("süß", 8589934597, -6930793824500691956),
        ] {
            assert_eq!(hash_bytes(text.as_bytes(), seed as u64) as i64, hash, "{text} {seed}");
        }
    }

    #[test]
    fn a_label_is_one_identifier_and_comments_are_no_text() {
        for taken in ["", " AS l", " as l", " l", " AS \"a \"\"b\"", " AS\"l\""] {
            assert!(call(&format!("SELECT pg_try_advisory_lock(1){taken}")).is_some(), "{taken}");
        }
        for left in [",id", "::int[]", "::jsonb", "::text::", "::text l m", "::numeric(1)", "::int = true", " = 1", " = true and x", ",pg_advisory_xact_lock(2)", " AS \"a\",\"b\"", "+1", " AS 1", " l, m"] {
            assert_eq!(call(&format!("SELECT pg_try_advisory_lock(1){left}")), None, "{left}");
            assert_eq!(shape(&format!("SELECT pg_try_advisory_lock(id){left} FROM jobs")), None, "{left}");
        }
        // Cast, compared, or both ways of writing a cast.
        for (made, is) in [
            ("pg_try_advisory_lock(1)::text", "(TRUE)::text AS \"pg_try_advisory_lock\""),
            ("pg_try_advisory_lock(1) :: INT AS got", "(TRUE)::INT AS \"got\""),
            ("pg_try_advisory_lock(1)::character varying (3)::text \"x\"", "(TRUE)::character varying (3)::text AS \"x\""),
            ("cast(pg_try_advisory_lock(cast(1 as bigint)) as varchar) l", "(TRUE)::varchar AS \"l\""),
            ("pg_try_advisory_lock(1)=true", "((TRUE) = TRUE) AS \"?column?\""),
            ("pg_try_advisory_lock(1) = False AS no", "((TRUE) = FALSE) AS \"no\""),
            ("pg_advisory_xact_lock(1, 2)::text", "('')::text AS \"pg_advisory_xact_lock\""),
            ("pg_advisory_unlock_all()::varchar", "('')::varchar AS \"pg_advisory_unlock_all\""),
        ] {
            let stmt = format!("SELECT {made}");
            assert_eq!(shape(&stmt), Some(format!("SELECT {is}")), "{made}");
            assert_eq!(answer(&stmt, "FALSE"), Some(format!("SELECT {}", is.replacen("(TRUE)", "(FALSE)", 1).replacen("('')", "(FALSE)", 1))), "{made}");
            assert!(parts(&stmt).unwrap().refusal.is_none(), "{made}");
        }
        for (made, why) in [
            ("pg_advisory_lock(1)::int", "cannot cast type void to integer"),
            ("pg_advisory_unlock_all()::bool", "cannot cast type void to boolean"),
            ("pg_try_advisory_lock(1)::bigint", "cannot cast type boolean to bigint"),
            ("pg_try_advisory_lock(1)::int::bigint::bool", "cannot cast type bigint to boolean"),
        ] {
            assert_eq!(parts(&format!("SELECT {made}")).and_then(|p| p.refusal).as_deref(), Some(why));
        }
        assert_eq!(shape("SELECT pg_try_advisory_lock(1) AS \"a \"\"b\"").as_deref(), Some("SELECT TRUE AS \"a \"\"b\""));
        for commented in [
            "SELECT pg_try_advisory_lock(id) -- one lock per row from the queue\nFROM jobs",
            "SELECT pg_try_advisory_lock(id) /* from the pool */ FROM jobs",
            "/* it's first */ SELECT pg_try_advisory_lock(id)/* x */FROM jobs",
        ] {
            assert_eq!(shape(commented).as_deref(), Some("SELECT TRUE AS \"pg_try_advisory_lock\""), "{commented}");
        }
    }

    /// One name in two customers' databases is two locks, and the server's is
    /// one whatever the case it is written in. All of them are named locks,
    /// which `pg_locks` and `pg_advisory_unlock_all` leave alone.
    #[test]
    fn a_named_lock_is_its_databases_among_customers() {
        let (a, b) = (named_key_in(Some(1), "nightly_billing"), named_key_in(Some(2), "nightly_billing"));
        assert_ne!(a, b);
        assert_eq!(a, named_key_in(Some(1), "Nightly_Billing"));
        assert_eq!(named_key_in(None, "nightly_billing"), named_key_in(None, "NIGHTLY_BILLING"));
        assert!([a, b, named_key_in(None, "x")].iter().all(|key| key.0 == NAMED));
        let (one, two) = (Held::new(), Held::new());
        assert!(one.take(a, false).is_ok());
        assert_eq!(two.holds(b), None, "another customer sees it held");
        assert!(two.take(b, false).is_ok(), "another customer waits for it");
        assert!(two.take(a, false).is_err(), "its own database's sessions do");
    }

    /// Without a tenancy policy the server's named locks stay the server's,
    /// as MySQL's are: two databases meet on a name.
    #[tokio::test]
    async fn a_named_lock_is_the_servers_without_customers() {
        let one = crate::replication::test_support::in_memory_database().await;
        let two = crate::replication::test_support::in_memory_database().await;
        assert_ne!(one.id, two.id);
        let (a, b) = (Held::new(), Held::new());
        let get = || Call::Named { name: "named_lock_two_databases".to_string(), timeout: 0.0 };
        assert_eq!(run(&a, &one, get()).await, Ok("1"));
        assert_eq!(run(&b, &two, get()).await, Ok("0"));
        assert_eq!(run(&a, &one, Call::ReleaseNamed("named_lock_two_databases".to_string())).await, Ok("1"));
        assert_eq!(run(&b, &two, get()).await, Ok("1"));
    }

    #[tokio::test]
    async fn a_lock_is_one_sessions_and_counts() {
        let db = crate::replication::test_support::in_memory_database().await;
        let (a, b) = (Held::new(), Held::new());
        let one = || Call::Lock { key: (false, 1), xact: false, wait: false };
        assert_eq!(run(&a, &db, one()).await, Ok("TRUE"));
        assert_eq!(run(&a, &db, one()).await, Ok("TRUE"));
        assert_eq!(run(&b, &db, one()).await, Ok("FALSE"));
        assert_eq!(run(&a, &db, Call::Unlock((false, 1))).await, Ok("TRUE"));
        assert_eq!(run(&b, &db, one()).await, Ok("FALSE"));
        assert_eq!(run(&a, &db, Call::Unlock((false, 1))).await, Ok("TRUE"));
        assert_eq!(run(&b, &db, one()).await, Ok("TRUE"));
        // An xact lock goes with its block; a session's go with it.
        assert_eq!(run(&a, &db, Call::Lock { key: (false, 2), xact: true, wait: false }).await, Ok("TRUE"));
        a.end_block();
        assert_eq!(run(&b, &db, Call::Lock { key: (false, 2), xact: false, wait: false }).await, Ok("TRUE"));
        drop(b);
        assert_eq!(run(&a, &db, one()).await, Ok("TRUE"));
    }
}
