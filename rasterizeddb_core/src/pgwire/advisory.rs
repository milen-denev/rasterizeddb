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
    session_count: u32,
    xact_count: u32,
}

fn table() -> &'static (Mutex<HashMap<Key, Lock>>, tokio::sync::Notify) {
    static TABLE: OnceLock<(Mutex<HashMap<Key, Lock>>, tokio::sync::Notify)> = OnceLock::new();
    TABLE.get_or_init(|| (Mutex::new(HashMap::new()), tokio::sync::Notify::new()))
}

/// The locks one session holds; dropping it releases every one.
pub(crate) struct Held {
    session: u64,
}

impl Held {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Held { session: NEXT.fetch_add(1, Ordering::Relaxed) }
    }

    /// Takes `key` for this session: `true` when held. With `wait`, waits
    /// for another session to let go.
    async fn lock(&self, key: Key, xact: bool, wait: bool) -> bool {
        loop {
            let notified = table().1.notified();
            {
                let mut locks = table().0.lock().expect("advisory lock table");
                let entry = locks.entry(key).or_insert(Lock { session: self.session, session_count: 0, xact_count: 0 });
                if entry.session == self.session || entry.session_count + entry.xact_count == 0 {
                    entry.session = self.session;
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

    /// The block ended (COMMIT or ROLLBACK): its xact locks go.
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

/// The answer's shape, for a describe and for the reply: a statement that
/// returns the constant the call would (`TRUE`, or the void PostgreSQL's
/// `pg_advisory_lock` returns, an empty text), under the call's label.
pub(crate) fn shape(stmt: &str) -> Option<String> {
    let (name, _, label) = parts(stmt)?;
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

/// A key's value: a number, quoted or not, or a bound one.
fn number(text: &str) -> Option<i64> {
    let t = text.trim();
    let t = t.split("::").next().unwrap_or(t).trim();
    t.trim_matches('\'').trim().parse::<i64>().ok()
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
    let base = name.trim_end_matches("_shared");
    Some(match base {
        "pg_advisory_unlock_all" => Ok(Call::UnlockAll),
        "pg_advisory_unlock" => key().map(Call::Unlock),
        "pg_advisory_lock" => key().map(|key| Call::Lock { key, xact: false, wait: true }),
        "pg_advisory_xact_lock" => key().map(|key| Call::Lock { key, xact: true, wait: true }),
        "pg_try_advisory_lock" => key().map(|key| Call::Lock { key, xact: false, wait: false }),
        "pg_try_advisory_xact_lock" => key().map(|key| Call::Lock { key, xact: true, wait: false }),
        _ => return None,
    })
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
        assert_eq!(
            call("SELECT get_lock('1667824628', '0') AS \"GET_LOCK(?, ?)\""),
            Some(Ok(Call::Named { name: "1667824628".into(), timeout: 0.0 }))
        );
        assert_eq!(shape("SELECT pg_try_advisory_lock($1)").as_deref(), Some("SELECT TRUE AS \"pg_try_advisory_lock\""));
        assert_eq!(shape("SELECT pg_advisory_lock(1) AS l").as_deref(), Some("SELECT '' AS \"l\""));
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
