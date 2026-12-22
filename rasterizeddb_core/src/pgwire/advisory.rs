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
//! until its block ends ([`Held::end_block`]). The `_shared` forms are taken
//! as exclusive: stricter than PostgreSQL, never weaker. Process-wide: one
//! server, every session of it.
//!
//! The lock is taken when the statement runs, never when it is described:
//! the statement is answered as a constant of its result's shape
//! ([`shape`]), which a describe reads without taking anything.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

/// A key: a `bigint` one, or a pair of `integer`s (PostgreSQL keeps the two
/// spaces apart).
type Key = (u64, bool, i64);

struct Lock {
    session: u64,
    /// The holder's backend process id, for `pg_locks`.
    pid: i32,
    session_count: u32,
    xact_count: u32,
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

/// The locks one session holds; dropping it releases every one.
pub(crate) struct Held {
    session: u64,
    pid: std::sync::atomic::AtomicI32,
}

impl Held {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Held { session: NEXT.fetch_add(1, Ordering::Relaxed), pid: std::sync::atomic::AtomicI32::new(0) }
    }

    /// The session's backend process id, once it has one.
    pub(crate) fn set_pid(&self, pid: i32) {
        self.pid.store(pid, Ordering::Relaxed);
    }

    /// Takes `key` for this session: `true` when held. With `wait`, waits
    /// for another session to let go.
    async fn lock(&self, key: Key, xact: bool, wait: bool) -> bool {
        let pid = self.pid.load(Ordering::Relaxed);
        let mut waits = None;
        loop {
            let notified = table().1.notified();
            {
                let mut locks = table().0.lock().expect("advisory lock table");
                let entry = locks.entry(key).or_insert(Lock { session: self.session, pid, session_count: 0, xact_count: 0 });
                if entry.session == self.session || entry.session_count + entry.xact_count == 0 {
                    entry.session = self.session;
                    entry.pid = pid;
                    if xact {
                        entry.xact_count += 1;
                    } else {
                        entry.session_count += 1;
                    }
                    return true;
                }
            }
            if !wait {
                return false;
            }
            if waits.is_none() {
                waiting().lock().expect("advisory waiters").push((self.session, key, pid));
                waits = Some(Waits(self.session));
            }
            notified.await;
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

    fn release(&self, xact_only: bool) {
        let mut locks = table().0.lock().expect("advisory lock table");
        let before = locks.len();
        locks.retain(|_, l| {
            if l.session != self.session {
                return true;
            }
            l.xact_count = 0;
            if !xact_only {
                l.session_count = 0;
            }
            l.session_count > 0
        });
        let changed = locks.len() != before;
        drop(locks);
        if changed {
            table().1.notify_waiters();
        }
    }

    /// `DISCARD ALL`, which includes `pg_advisory_unlock_all()`: a pool's
    /// connection keeps no lock of the client that left it.
    pub(crate) fn unlock_all(&self) {
        self.release(false);
    }

    /// The block ended: its xact locks go. Called once its commit is seen by
    /// every session, never before: whoever takes the lock next reads what
    /// this block wrote.
    pub(crate) fn end_block(&self) {
        self.release(true);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.release(false);
    }
}

/// What an advisory-lock statement asks.
#[derive(Debug, PartialEq)]
pub(crate) enum Call {
    Lock { key: (bool, i64), xact: bool, wait: bool },
    Unlock((bool, i64)),
    UnlockAll,
    /// MySQL's `GET_LOCK(name, timeout)`: a named lock, server-wide, waited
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

fn named_key(name: &str) -> Key {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    name.to_ascii_lowercase().hash(&mut h);
    (NAMED, false, h.finish() as i64)
}

impl Held {
    fn holds(&self, key: Key) -> Option<bool> {
        let locks = table().0.lock().expect("advisory lock table");
        locks.get(&key).filter(|l| l.session_count + l.xact_count > 0).map(|l| l.session == self.session)
    }
}

/// The function a statement `SELECT pg_…advisory…(args) [AS label]` calls,
/// its arguments' text and its label; `None` for any other statement.
fn parts(stmt: &str) -> Option<(String, Vec<String>, String)> {
    let s = stmt.trim().trim_end_matches(';').trim();
    let rest = s.get(..6).filter(|w| w.eq_ignore_ascii_case("SELECT")).map(|_| s[6..].trim_start())?;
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
    let after = rest[close + 1..].trim();
    let label = if after.is_empty() {
        name.clone()
    } else {
        let alias = after.strip_prefix("AS ").or_else(|| after.strip_prefix("as ")).unwrap_or(after).trim();
        let quoted = alias.len() >= 2 && alias.starts_with('"') && alias.ends_with('"');
        if !quoted && alias.contains(char::is_whitespace) {
            return None;
        }
        if quoted { alias[1..alias.len() - 1].replace("\"\"", "\"") } else { alias.to_string() }
    };
    Some((name, args, label))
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

/// Runs a call whose keys are read from a relation's rows or are more than
/// constant arithmetic (`hashtextextended('job', 0)`): the keys are computed
/// by the session's own statement path, and the lock taken for each row in
/// order. The statement that gives the answer; `None` for any other
/// statement.
pub(super) async fn computed(
    database: &std::sync::Arc<crate::core::database::Database>,
    state: &mut super::SessionState,
    stmt: &str,
) -> std::io::Result<Option<Result<String, String>>> {
    let (head, rest) = before_from(stmt);
    let Some((name, args, label)) = parts(head) else { return Ok(None) };
    if !name.starts_with("pg_") || args.is_empty() || (rest.is_empty() && !matches!(call(stmt), Some(Err(_)))) {
        return Ok(None);
    }
    let keys = match args.as_slice() {
        [key] => format!("({key})::bigint"),
        [a, b] => format!("({a})::integer, ({b})::integer"),
        _ => return Ok(None),
    };
    // A function this module does not have, before anything is computed.
    if named(&name, (false, 0)).is_none() {
        return Ok(None);
    }
    let rows = match super::trigger_exec::query_as_session(database, state, &format!("SELECT {keys} {rest}")).await? {
        Ok(rows) => rows.rows,
        Err(e) => return Ok(Some(Err(e))),
    };
    let void = !(name.contains("try_") || name.contains("unlock"));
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
        let Some(asked) = named(&name, key) else { return Ok(None) };
        match run(&state.advisory, database.id, asked, state.transaction.is_some()).await {
            Ok(answer) => answers.push(answer),
            Err(e) => return Ok(Some(Err(e))),
        }
    }
    let label = label.replace('"', "\"\"");
    Ok(Some(Ok(match answers.as_slice() {
        [one] => format!("SELECT {one} AS \"{label}\""),
        [] => format!("SELECT {} AS \"{label}\" WHERE FALSE", if void { "''" } else { "TRUE" }),
        many => {
            let tuples: Vec<String> = many.iter().enumerate().map(|(n, v)| format!("({n}, {v})")).collect();
            format!("SELECT v.answer AS \"{label}\" FROM (VALUES {}) AS v(n, answer) ORDER BY v.n", tuples.join(", "))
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
/// `pg_advisory_lock` returns, an empty text), under the call's label.
pub(crate) fn shape(stmt: &str) -> Option<String> {
    let (name, _, label) = parts(before_from(stmt).0)?;
    // MySQL's answer 1 or 0 (NULL for a lock no one holds).
    if matches!(name.as_str(), "get_lock" | "release_lock" | "is_free_lock" | "release_all_locks") {
        return Some(format!("SELECT 1 AS \"{}\"", label.replace('"', "\"\"")));
    }
    let boolean = name.contains("try_") || name.contains("unlock");
    let void = matches!(name.as_str(), "pg_advisory_lock" | "pg_advisory_xact_lock" | "pg_advisory_lock_shared" | "pg_advisory_xact_lock_shared" | "pg_advisory_unlock_all");
    if !boolean && !void {
        return None;
    }
    let value = if name == "pg_advisory_unlock_all" || void { "''" } else { "TRUE" };
    Some(format!("SELECT {value} AS \"{}\"", label.replace('"', "\"\"")))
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
        // An integer cast changes nothing here.
        loop {
            self.blank();
            let Some(after) = self.rest.strip_prefix(b"::") else { return Some(value) };
            let name = after.iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_').count();
            let cast = std::str::from_utf8(&after[..name]).ok()?.to_ascii_lowercase();
            if !matches!(cast.as_str(), "bigint" | "int8" | "integer" | "int" | "int4" | "smallint" | "int2") {
                return None;
            }
            self.rest = &after[name..];
        }
    }
}

/// The call `stmt` makes, `Some(Err)` for one with arguments that are no
/// key, `None` for any other statement.
pub(crate) fn call(stmt: &str) -> Option<Result<Call, String>> {
    let (name, args, _) = parts(stmt)?;
    let key = || -> Result<(bool, i64), String> {
        match args.as_slice() {
            [k] => number(k).map(|k| (false, k)).ok_or_else(|| format!("{name} needs a bigint key")),
            [a, b] => match (number(a), number(b)) {
                (Some(a), Some(b)) => Ok((true, ((a as i64) << 32) | (b as u32 as i64))),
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
/// statement answers (`TRUE`/`FALSE`, or `''` for a void).
pub(crate) async fn run(held: &Held, database: u64, call: Call, in_block: bool) -> Result<&'static str, String> {
    Ok(match call {
        Call::Lock { key, xact, wait } => {
            if xact && !in_block {
                // Outside a block the statement is its own transaction: the
                // lock is taken and let go at its end, as in PostgreSQL.
                let got = held.lock((database, key.0, key.1), true, wait).await;
                held.end_block();
                return Ok(if wait { "''" } else if got { "TRUE" } else { "FALSE" });
            }
            let got = held.lock((database, key.0, key.1), xact, wait).await;
            if wait { "''" } else if got { "TRUE" } else { "FALSE" }
        }
        Call::Unlock(key) => {
            if held.unlock((database, key.0, key.1)) {
                "TRUE"
            } else {
                crate::core::notice::push("WARNING", "01000", "you don't own a lock of type ExclusiveLock".to_string());
                "FALSE"
            }
        }
        Call::UnlockAll => {
            held.release(false);
            "''"
        }
        Call::Named { name, timeout } => {
            let key = named_key(&name);
            let got = if timeout == 0.0 {
                held.lock(key, false, false).await
            } else if timeout < 0.0 {
                held.lock(key, false, true).await
            } else {
                tokio::time::timeout(std::time::Duration::from_secs_f64(timeout), held.lock(key, false, true))
                    .await
                    .unwrap_or(false)
            };
            if got { "1" } else { "0" }
        }
        Call::ReleaseNamed(name) => {
            let key = named_key(&name);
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
            if held.holds(named_key(&name)).is_some() { "0" } else { "1" }
        }
        Call::ReleaseAllNamed => {
            held.release(false);
            "1"
        }
    })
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
        for bad in ["hashtext(1)", "hashtext('a' || 'b')", "hashtexts('a')", "1 +", "9223372036854775807 + 1", "1 / 0", "now()", "1 2", "'a'", "1::text"] {
            assert!(matches!(call(&format!("SELECT pg_advisory_lock({bad})")), Some(Err(_))), "{bad}");
        }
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
        // PostgreSQL 18's `hashtextextended`.
        use crate::core::rql::pg_functions::hash_bytes;
        for (text, seed, hash) in [
            ("", 0, -6939563903564495251i64),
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

    #[tokio::test]
    async fn a_lock_is_one_sessions_and_counts() {
        let (a, b) = (Held::new(), Held::new());
        let db = u64::MAX - 1;
        assert_eq!(run(&a, db, Call::Lock { key: (false, 1), xact: false, wait: false }, false).await, Ok("TRUE"));
        assert_eq!(run(&a, db, Call::Lock { key: (false, 1), xact: false, wait: false }, false).await, Ok("TRUE"));
        assert_eq!(run(&b, db, Call::Lock { key: (false, 1), xact: false, wait: false }, false).await, Ok("FALSE"));
        assert_eq!(run(&a, db, Call::Unlock((false, 1)), false).await, Ok("TRUE"));
        assert_eq!(run(&b, db, Call::Lock { key: (false, 1), xact: false, wait: false }, false).await, Ok("FALSE"));
        assert_eq!(run(&a, db, Call::Unlock((false, 1)), false).await, Ok("TRUE"));
        assert_eq!(run(&b, db, Call::Lock { key: (false, 1), xact: false, wait: false }, false).await, Ok("TRUE"));
        // An xact lock goes with its block; a session's go with it.
        assert_eq!(run(&a, db, Call::Lock { key: (false, 2), xact: true, wait: false }, true).await, Ok("TRUE"));
        a.end_block();
        assert_eq!(run(&b, db, Call::Lock { key: (false, 2), xact: false, wait: false }, false).await, Ok("TRUE"));
        drop(b);
        assert_eq!(run(&a, db, Call::Lock { key: (false, 1), xact: false, wait: false }, false).await, Ok("TRUE"));
    }
}
