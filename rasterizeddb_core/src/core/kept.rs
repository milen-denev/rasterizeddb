//! What a session keeps until it ends or gives it back: its prepared
//! statements (their text, their plan, what they were described as) and its
//! user variables.
//!
//! Where a tenancy policy is installed they have a total for each session,
//! and one for each database, which the memory guard counts when it looks for
//! the database that holds the most (`core::memory_guard`). A server of one
//! owner counts nothing: [`Account::keep`] is one look at a flag there.
//!
//! A session counts under its own lock and takes its share of the database's
//! total a quarter of a megabyte at a time, so small statements never meet at
//! the total.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The most one session's prepared statements may take together.
const MOST: u64 = 64 << 20;
/// What a session takes of its database's total at once.
const STEP: u64 = 256 << 10;
/// What a statement takes besides its text and its plan.
const STATEMENT_ITSELF: u64 = 1 << 10;

/// Why something is not kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Full {
    Session,
    Database,
}

impl Full {
    pub(crate) const SQLSTATE: &'static str = "53400";

    pub(crate) fn message(self) -> &'static str {
        match self {
            Full::Session => "this session's prepared statements take all the memory they may: close some of them first",
            Full::Database => {
                "the prepared statements and variables of this database's sessions take all the memory they may: close \
                 some of them first"
            }
        }
    }
}

/// What a prepared statement of `text` bytes with `params` declared
/// parameters takes: the text, and its plan, which is a few times the text.
pub(crate) fn statement_bytes(text: usize, params: usize) -> u64 {
    STATEMENT_ITSELF + 4 * text as u64 + 8 * params as u64
}

static DATABASES: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What one database's sessions may keep together: a quarter of what the
/// server may use. A pool of 200 sessions with 100 statements of 4 KB each
/// counts 350 MB, though equal texts are in memory once.
fn database_total() -> u64 {
    crate::core::large_memory::limit().map_or(512 << 20, |l| (l / 4).max(512 << 20))
}

/// What each database's sessions keep, in steps of [`STEP`]; a session that
/// keeps less than one is not in it.
pub(crate) fn by_database() -> HashMap<String, u64> {
    lock(&DATABASES).clone().unwrap_or_default()
}

fn claim(database: &str, more: u64) -> Result<(), Full> {
    let mut all = lock(&DATABASES);
    let all = all.get_or_insert_with(HashMap::new);
    let held = all.get(database).copied().unwrap_or(0);
    if held.saturating_add(more) > database_total() {
        return Err(Full::Database);
    }
    all.insert(database.to_string(), held + more);
    Ok(())
}

fn give_back(database: &str, less: u64) {
    let mut all = lock(&DATABASES);
    let Some(all) = all.as_mut() else { return };
    if let Some(held) = all.get_mut(database) {
        *held = held.saturating_sub(less);
        if *held == 0 {
            all.remove(database);
        }
    }
}

/// One session's account.
#[derive(Default)]
pub(crate) struct Account {
    session: Option<Arc<Session>>,
    /// A test's: counted without a policy, up to this many bytes.
    #[cfg(test)]
    pub(crate) most: Option<u64>,
}

#[derive(Debug)]
struct Session {
    database: String,
    most: u64,
    counted: Mutex<Counted>,
}

#[derive(Debug, Default)]
struct Counted {
    /// Everything kept.
    bytes: u64,
    /// The part of it the session's own limit is for.
    limited: u64,
    /// What was taken of the database's total for it.
    claimed: u64,
}

impl Account {
    /// The session's limit, `None` where nothing is counted.
    fn most(&self) -> Option<u64> {
        #[cfg(test)]
        if self.most.is_some() {
            return self.most;
        }
        crate::core::policy_hooks::installed().then_some(MOST)
    }

    /// Counts `bytes` for a session of `database` until what is returned is
    /// dropped; `None` where nothing is counted. `limited`: in the session's
    /// limit too, and not in its database's total alone.
    #[inline]
    pub(crate) fn keep(&mut self, database: &str, bytes: u64, limited: bool) -> Result<Option<Kept>, Full> {
        match self.most() {
            None => Ok(None),
            Some(most) => self.keep_counted(database, bytes, limited, most).map(Some),
        }
    }

    fn keep_counted(&mut self, database: &str, bytes: u64, limited: bool, most: u64) -> Result<Kept, Full> {
        let session = match &self.session {
            // One that keeps something stays with its first database, also
            // when the session has gone to another: its limit is one.
            Some(s) if s.database == database || lock(&s.counted).bytes > 0 => s.clone(),
            _ => {
                let new = Arc::new(Session { database: database.to_string(), most, counted: Mutex::default() });
                self.session = Some(new.clone());
                new
            }
        };
        let mut kept = Kept { session, bytes: 0, limited };
        kept.resize(bytes)?;
        Ok(kept)
    }
}

/// Something kept, counted until it is dropped.
#[derive(Debug)]
pub(crate) struct Kept {
    session: Arc<Session>,
    bytes: u64,
    limited: bool,
}

impl Kept {
    /// Whether it is in the session's limit.
    pub(crate) fn limited(&self) -> bool {
        self.limited
    }

    /// Counts it as `bytes` from now on; an error leaves it as it was. To
    /// take less never fails.
    pub(crate) fn resize(&mut self, bytes: u64) -> Result<(), Full> {
        let mut counted = lock(&self.session.counted);
        let limited = match self.limited {
            true => counted.limited - self.bytes + bytes,
            false => counted.limited,
        };
        if bytes > self.bytes && self.limited && limited > self.session.most {
            return Err(Full::Session);
        }
        let all = counted.bytes - self.bytes + bytes;
        let share = if all < STEP { 0 } else { all.next_multiple_of(STEP) };
        if share > counted.claimed {
            claim(&self.session.database, share - counted.claimed)?;
            counted.claimed = share;
        } else if share == 0 || counted.claimed - share > STEP {
            // One step is kept, so that a statement prepared and closed over
            // and over at the edge of one does not come back each time.
            if counted.claimed > share {
                give_back(&self.session.database, counted.claimed - share);
            }
            counted.claimed = share;
        }
        counted.bytes = all;
        counted.limited = limited;
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        let _ = self.resize(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(database: &str) -> u64 {
        by_database().get(database).copied().unwrap_or(0)
    }

    #[test]
    fn a_session_keeps_so_much_and_gets_it_back() {
        let mut account = Account { most: Some(10 << 20), ..Default::default() };
        let a = account.keep("kept_session", 6 << 20, true).unwrap().unwrap();
        assert_eq!(account.keep("kept_session", 5 << 20, true).err(), Some(Full::Session));
        // What its limit is not for is in the database's total alone.
        let large = account.keep("kept_session", 20 << 20, false).unwrap();
        assert_eq!(of("kept_session"), 26 << 20);
        let mut b = account.keep("kept_session", 4 << 20, true).unwrap().unwrap();
        assert_eq!(b.resize(5 << 20), Err(Full::Session));
        assert_eq!(b.bytes, 4 << 20, "as it was");
        drop(a);
        b.resize(5 << 20).unwrap();
        drop((b, large));
        assert_eq!(of("kept_session"), 0);
    }

    /// Going from one database to another does not start the count again.
    #[test]
    fn a_session_has_one_limit_over_its_databases() {
        let mut account = Account { most: Some(1000), ..Default::default() };
        let a = account.keep("kept_first", 600, true).unwrap();
        assert_eq!(account.keep("kept_second", 600, true).err(), Some(Full::Session));
        drop(a);
        assert!(account.keep("kept_second", 600, true).is_ok());
    }

    #[test]
    fn a_databases_sessions_have_a_total() {
        let total = database_total();
        let mut one = Account { most: Some(u64::MAX), ..Default::default() };
        let mut two = Account { most: Some(u64::MAX), ..Default::default() };
        let held = one.keep("kept_total", total - (1 << 20), true).unwrap();
        assert_eq!(two.keep("kept_total", 3 << 20, true).err(), Some(Full::Database));
        assert!(two.keep("kept_total", 1000, true).is_ok(), "a small one is not in it");
        assert!(two.keep("kept_other", 3 << 20, true).is_ok(), "another database has its own");
        // Gone with the session.
        drop((held, one));
        assert!(two.keep("kept_total", 3 << 20, true).is_ok());
        assert_eq!(of("kept_total"), 0);
    }

    /// What an ORM's pool keeps: 200 sessions, 100 statements of 4 KB each.
    #[test]
    fn a_large_pool_of_prepared_statements_is_kept() {
        let mut pool = Vec::new();
        for _ in 0..200 {
            let mut account = Account { most: Some(MOST), ..Default::default() };
            let kept: Vec<_> = (0..100).map(|_| account.keep("kept_pool", statement_bytes(4096, 5), true).unwrap()).collect();
            pool.push((account, kept));
        }
        assert!(of("kept_pool") < 400 << 20, "{}", of("kept_pool"));
        drop(pool);
        assert_eq!(of("kept_pool"), 0);
    }

    #[test]
    fn nothing_is_counted_without_a_policy() {
        if !crate::core::policy_hooks::installed() {
            assert!(Account::default().keep("kept_none", u64::MAX, true).unwrap().is_none());
            assert_eq!(of("kept_none"), 0);
        }
    }
}
