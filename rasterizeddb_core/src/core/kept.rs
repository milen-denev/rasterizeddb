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
//!
//! A text many sessions prepared is in memory once ([`Account::text`]) and is
//! once in the database's total, for as long as one of them has it: a pool of
//! any size counts little more than its largest member. Each session's own
//! limit counts it whole.
//!
//! A session that holds next to nothing is not refused a statement because
//! the others filled the total: it could close nothing to make room. What it
//! takes is counted beside the total ([`Pool::first`]).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The most one session's prepared statements may take together.
const MOST: u64 = 64 << 20;
/// What a session takes of its database's total at once.
const STEP: u64 = 256 << 10;
/// What a statement takes besides its text and its plan.
const STATEMENT_ITSELF: u64 = 1 << 10;
/// From this length on a text sessions share is counted once. A shorter one
/// is not worth the look at the database's texts.
const SHARED_FROM: usize = 256;
/// Up to this length `pgwire::statement_intern` has one copy of a text for
/// every session. It keeps what no session holds until it sweeps, which a
/// longer one is too large for: that is found among those counted.
pub(crate) const INTERNED: usize = 16 << 10;
/// The first statement of a session that holds nothing is taken up to this
/// size, whatever the others hold.
const FIRST: u64 = 1 << 20;

/// Why something is not kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Full {
    Session,
    Database,
    /// The session holds nothing it could close: the others' first
    /// statements take what there is for those.
    Others,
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
            Full::Others => {
                "the statements of this database's other sessions take all the memory they may, and this one is a long \
                 one: try again when some of them have ended"
            }
        }
    }
}

/// What a prepared statement of `text` bytes with `params` declared
/// parameters takes: the text, and its plan, which is a few times the text.
pub(crate) fn statement_bytes(text: usize, params: usize) -> u64 {
    STATEMENT_ITSELF + 4 * text as u64 + 8 * params as u64
}

/// What of [`statement_bytes`] is there once though many sessions hold the
/// text. The rest, half the text's length and what a statement takes itself,
/// each has of its own: 4 KB of text prepared by one more session took some
/// 3 KB.
fn once(text: usize) -> u64 {
    4 * text as u64 - text as u64 / 2
}

/// What one database's sessions keep.
#[derive(Default)]
struct Pool {
    /// In steps of [`STEP`]; a session that keeps less than one is not in it.
    claimed: u64,
    /// The texts sessions share, by where each is: how many hold it, and what
    /// it counts. Whoever is counted here keeps it in place.
    texts: HashMap<usize, (u32, u64)>,
    texts_bytes: u64,
    /// Those of [`Self::texts`] past [`INTERNED`], by the hash of what they
    /// say, for the next session that prepares one.
    long: HashMap<u64, Vec<Arc<str>>>,
    /// What sessions that held nothing were given though the total was taken.
    first: u64,
}

impl Pool {
    fn full(&self, more: u64) -> bool {
        self.claimed.saturating_add(self.texts_bytes).saturating_add(more) > database_total()
    }
}

static DATABASES: Mutex<Option<HashMap<String, Pool>>> = Mutex::new(None);

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What one database's sessions may keep together: a quarter of what the
/// server may use. A pool of 200 sessions with 100 statements of 4 KB each
/// counts 100 MB when the texts are the same, 350 MB when each has its own.
fn database_total() -> u64 {
    crate::core::large_memory::limit().map_or(512 << 20, |l| (l / 4).max(512 << 20))
}

/// What each database's sessions keep.
pub(crate) fn by_database() -> HashMap<String, u64> {
    let all = lock(&DATABASES);
    let sum = |p: &Pool| p.claimed + p.texts_bytes + p.first;
    all.iter().flatten().map(|(name, pool)| (name.clone(), sum(pool))).filter(|(_, bytes)| *bytes > 0).collect()
}

/// Runs `with` on what `database` keeps, which is forgotten when it is empty.
fn pool<T>(database: &str, with: impl FnOnce(&mut Pool) -> T) -> T {
    let mut all = lock(&DATABASES);
    let all = all.get_or_insert_with(HashMap::new);
    if !all.contains_key(database) {
        all.insert(database.to_string(), Pool::default());
    }
    let pool = all.get_mut(database).expect("put there above");
    let done = with(pool);
    if pool.claimed == 0 && pool.first == 0 && pool.texts.is_empty() {
        all.remove(database);
    }
    done
}

fn claim(database: &str, more: u64) -> Result<(), Full> {
    pool(database, |p| {
        if p.full(more) {
            return Err(Full::Database);
        }
        p.claimed += more;
        Ok(())
    })
}

fn give_back(database: &str, less: u64) {
    pool(database, |p| p.claimed = p.claimed.saturating_sub(less));
}

/// Counts a first statement as `now` bytes that was `was`.
fn claim_first(database: &str, was: u64, now: u64) -> Result<(), Full> {
    pool(database, |p| {
        let first = p.first.saturating_sub(was).saturating_add(now);
        if now > was && now > FIRST && first > database_total() / 2 {
            return Err(Full::Others);
        }
        p.first = first;
        Ok(())
    })
}

/// A shared text in one more statement. `few`: its session holds next to
/// nothing, and has it also when the total is taken.
fn hold_text(database: &str, text: &Arc<str>, bytes: u64, few: bool) -> Result<(), Full> {
    let hash = long_hash(text);
    pool(database, |p| {
        if let Some((holders, _)) = p.texts.get_mut(&at(text)) {
            *holders += 1;
            return Ok(());
        }
        if !few && p.full(bytes) {
            return Err(Full::Database);
        }
        p.texts.insert(at(text), (1, bytes));
        p.texts_bytes += bytes;
        if let Some(hash) = hash {
            p.long.entry(hash).or_default().push(text.clone());
        }
        Ok(())
    })
}

/// A long text's hash; `None` for one `statement_intern` has.
fn long_hash(text: &str) -> Option<u64> {
    static STATE: std::sync::OnceLock<ahash::RandomState> = std::sync::OnceLock::new();
    (text.len() > INTERNED).then(|| STATE.get_or_init(ahash::RandomState::new).hash_one(text))
}

fn let_go_of_text(database: &str, text: &Arc<str>) {
    let hash = long_hash(text);
    pool(database, |p| {
        let Some((holders, bytes)) = p.texts.get_mut(&at(text)) else { return };
        *holders -= 1;
        if *holders == 0 {
            p.texts_bytes -= *bytes;
            p.texts.remove(&at(text));
            if let Some(hash) = hash
                && let Some(same) = p.long.get_mut(&hash)
            {
                same.retain(|t| !Arc::ptr_eq(t, text));
                if same.is_empty() {
                    p.long.remove(&hash);
                }
            }
        }
    });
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
    /// Everything kept, shared texts and first statements included.
    bytes: u64,
    /// What of it the session has to itself and in its database's total.
    own: u64,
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

    /// `text` of a statement a session of `database` prepares, for
    /// [`Self::keep_statement`]: the copy the other sessions that prepared
    /// the same hold. A long one is looked for where it is counted.
    pub(crate) fn text(&self, database: &str, text: &str) -> Arc<str> {
        if text.len() <= INTERNED {
            return crate::pgwire::shared_text(text);
        }
        let held = self.most().and_then(|_| long_hash(text)).and_then(|hash| {
            pool(database, |p| p.long.get(&hash).and_then(|same| same.iter().find(|t| ***t == *text)).cloned())
        });
        held.unwrap_or_else(|| Arc::from(text))
    }

    /// Counts `bytes` for a session of `database` until what is returned is
    /// dropped; `None` where nothing is counted. `limited`: in the session's
    /// limit too, and not in its database's total alone.
    #[inline]
    pub(crate) fn keep(&mut self, database: &str, bytes: u64, limited: bool) -> Result<Option<Kept>, Full> {
        match self.most() {
            None => Ok(None),
            Some(most) => self.keep_counted(database, bytes, limited, None, most).map(Some),
        }
    }

    /// [`Self::keep`] for a prepared statement. `shared` is its text where
    /// other sessions that prepared the same hold the same allocation.
    #[inline]
    pub(crate) fn keep_statement(
        &mut self,
        database: &str,
        bytes: u64,
        limited: bool,
        shared: Option<&Arc<str>>,
    ) -> Result<Option<Kept>, Full> {
        match self.most() {
            None => Ok(None),
            Some(most) => self.keep_counted(database, bytes, limited, Some(shared), most).map(Some),
        }
    }

    /// `statement`: it is one, with its text where that is shared.
    fn keep_counted(
        &mut self,
        database: &str,
        bytes: u64,
        limited: bool,
        statement: Option<Option<&Arc<str>>>,
        most: u64,
    ) -> Result<Kept, Full> {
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
        let mut kept = Kept { session, bytes: 0, limited, statement: statement.is_some(), first: false, text: None };
        if let Some(text) = statement.flatten().filter(|t| t.len() >= SHARED_FROM) {
            let shared = once(text.len()).min(bytes);
            let few = lock(&kept.session.counted).bytes < STEP;
            hold_text(&kept.session.database, text, shared, few)?;
            // From here on its drop lets go of the text.
            kept.text = Some((text.clone(), shared));
        }
        kept.resize(bytes)?;
        Ok(kept)
    }
}

/// Where a shared text is, which tells it from every other while it is held.
fn at(text: &Arc<str>) -> usize {
    Arc::as_ptr(text).cast::<u8>() as usize
}

/// Something kept, counted until it is dropped.
#[derive(Debug)]
pub(crate) struct Kept {
    session: Arc<Session>,
    bytes: u64,
    limited: bool,
    /// A prepared statement, which a session that holds nothing is given.
    statement: bool,
    /// It was given so, and is in [`Pool::first`].
    first: bool,
    /// The text it shares, held so that it stays where it is, and what of
    /// `bytes` is counted once for all who have it.
    text: Option<(Arc<str>, u64)>,
}

impl Kept {
    /// Whether it is in the session's limit.
    pub(crate) fn limited(&self) -> bool {
        self.limited
    }

    /// What of `bytes` is the session's own.
    fn own(&self, bytes: u64) -> u64 {
        bytes.saturating_sub(self.text.as_ref().map_or(0, |(_, shared)| *shared))
    }

    /// Counts it as `bytes` from now on; an error leaves it as it was. To
    /// take less never fails.
    pub(crate) fn resize(&mut self, bytes: u64) -> Result<(), Full> {
        let session = &self.session;
        let mut counted = lock(&session.counted);
        let limited = match self.limited {
            true => counted.limited - self.bytes + bytes,
            false => counted.limited,
        };
        if bytes > self.bytes && self.limited && limited > session.most {
            return Err(Full::Session);
        }
        let others = counted.bytes - self.bytes;
        let (was, now) = (self.own(self.bytes), self.own(bytes));
        if self.first {
            claim_first(&session.database, was, now)?;
        } else {
            let own = counted.own - was + now;
            match counted.set_own(&session.database, own) {
                Ok(()) => {}
                Err(_) if self.statement && others < STEP => {
                    claim_first(&session.database, 0, now)?;
                    // What it had of the total goes back now: when it is
                    // dropped, nothing of it is there any more. To take less
                    // never fails.
                    let _ = counted.set_own(&session.database, own - now);
                    self.first = true;
                }
                Err(full) => return Err(full),
            }
        }
        counted.bytes = others + bytes;
        counted.limited = limited;
        self.bytes = bytes;
        Ok(())
    }
}

impl Counted {
    /// Takes what `own` bytes need of the database's total, or gives back.
    fn set_own(&mut self, database: &str, own: u64) -> Result<(), Full> {
        let share = if own < STEP { 0 } else { own.next_multiple_of(STEP) };
        if share > self.claimed {
            claim(database, share - self.claimed)?;
            self.claimed = share;
        } else if share == 0 || self.claimed - share > STEP {
            // One step is kept, so that a statement prepared and closed over
            // and over at the edge of one does not come back each time.
            if self.claimed > share {
                give_back(database, self.claimed - share);
            }
            self.claimed = share;
        }
        self.own = own;
        Ok(())
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        let _ = self.resize(0);
        if let Some((text, _)) = self.text.take() {
            let_go_of_text(&self.session.database, &text);
        }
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
        let total = database_total() / STEP * STEP;
        let mut one = Account { most: Some(u64::MAX), ..Default::default() };
        let mut two = Account { most: Some(u64::MAX), ..Default::default() };
        let held = one.keep("kept_total", total - (1 << 20), true).unwrap();
        assert_eq!(two.keep("kept_total", 3 << 20, true).err(), Some(Full::Database));
        assert!(two.keep("kept_total", 1000, true).is_ok(), "a small one is not in it");

        // A statement of a session that holds nothing is taken all the same,
        // and one more after it is not.
        let mut first = two.keep_statement("kept_total", 3 << 20, true, None).unwrap().unwrap();
        assert_eq!(of("kept_total"), total + (2 << 20));
        first.resize(4 << 20).unwrap();
        assert_eq!(two.keep_statement("kept_total", 3 << 20, true, None).err(), Some(Full::Database));
        assert_eq!(two.keep("kept_total", 3 << 20, true).err(), Some(Full::Database));
        drop(first);
        assert_eq!(of("kept_total"), total - (1 << 20));
        assert!(two.keep("kept_other", 3 << 20, true).is_ok(), "another database has its own");
        // Gone with the session.
        drop((held, one));
        assert!(two.keep("kept_total", 3 << 20, true).is_ok());
        assert_eq!(of("kept_total"), 0);
    }

    /// Catches the place in the total of a statement that grew past it: it
    /// was the database's for ever.
    #[test]
    fn a_first_statement_that_grows_past_the_total_leaves_nothing_in_it() {
        let total = database_total() / STEP * STEP;
        let mut one = Account { most: Some(u64::MAX), ..Default::default() };
        let mut two = Account { most: Some(u64::MAX), ..Default::default() };
        let mut grows = two.keep_statement("kept_grown", 300 << 10, true, None).unwrap().unwrap();
        let held = one.keep("kept_grown", total - 2 * STEP, true).unwrap();
        assert_eq!(of("kept_grown"), total);
        grows.resize(800 << 10).unwrap();
        assert_eq!(of("kept_grown"), total - 2 * STEP + (800 << 10));
        drop((grows, two));
        assert_eq!(of("kept_grown"), total - 2 * STEP);
        drop((held, one));
        assert_eq!(of("kept_grown"), 0);
    }

    /// What sessions that hold nothing are given past the total has an end
    /// for the long ones, and small ones are always taken.
    #[test]
    fn first_statements_are_bounded_together() {
        let total = database_total() / STEP * STEP;
        let mut all = Account { most: Some(u64::MAX), ..Default::default() };
        let _held = all.keep("kept_first_ones", total, true).unwrap();
        let mut sessions = Vec::new();
        let mut take = |bytes: u64| -> Result<(), Full> {
            let mut account = Account { most: Some(u64::MAX), ..Default::default() };
            let kept = account.keep_statement("kept_first_ones", bytes, false, None)?;
            sessions.push((account, kept));
            Ok(())
        };
        assert_eq!(take(total / 2), Ok(()));
        assert_eq!(take(2 << 20), Err(Full::Others));
        assert_eq!(take(FIRST), Ok(()));
        assert_eq!(of("kept_first_ones"), total + total / 2 + FIRST);
        drop(sessions);
        assert_eq!(of("kept_first_ones"), total);
    }

    /// Catches a text counted for each session that has it, and one that is
    /// still counted when the last of them has let go.
    #[test]
    fn a_shared_text_counts_once() {
        let texts: Vec<Arc<str>> = (0..100).map(|i| format!("{i:4096}").into()).collect();
        let bytes = statement_bytes(4096, 5);
        let mut pool = Vec::new();
        for _ in 0..600 {
            let mut account = Account { most: Some(MOST), ..Default::default() };
            let kept: Vec<_> =
                texts.iter().map(|t| account.keep_statement("kept_shared", bytes, true, Some(t)).unwrap()).collect();
            pool.push((account, kept));
        }
        // Counted for each it would be 1 GB, past the total.
        let (all, once) = (of("kept_shared"), once(4096) * 100);
        assert!(all < 600 * 100 * bytes / 3, "{all}");
        assert_eq!(all - once, 600 * (100 * (bytes - self::once(4096))).next_multiple_of(STEP));

        let last = pool.pop().unwrap();
        drop(pool);
        assert!(of("kept_shared") > once, "one has them still");
        drop(last);
        assert_eq!(of("kept_shared"), 0);
        assert!(texts.iter().all(|t| Arc::strong_count(t) == 1));

        // The session's own limit counts it whole.
        let mut account = Account { most: Some(bytes + 100), ..Default::default() };
        let _one = account.keep_statement("kept_shared", bytes, true, Some(&texts[0])).unwrap();
        assert_eq!(account.keep_statement("kept_shared", bytes, true, Some(&texts[0])).err(), Some(Full::Session));
        assert_eq!(of("kept_shared"), self::once(4096));
    }

    /// Catches a long text each session has a copy of, and one kept when no
    /// session holds it any more.
    #[test]
    fn a_long_text_is_shared_while_it_is_held() {
        let long = "x".repeat(INTERNED + 1);
        let bytes = statement_bytes(long.len(), 0);
        let mut pool = Vec::new();
        for _ in 0..50 {
            let mut account = Account { most: Some(MOST), ..Default::default() };
            let text = account.text("kept_long", &long);
            let kept = account.keep_statement("kept_long", bytes, true, Some(&text)).unwrap();
            pool.push((account, text, kept));
        }
        assert!(pool.iter().all(|(_, text, _)| Arc::ptr_eq(text, &pool[0].1)));
        assert_eq!(of("kept_long"), once(long.len()));
        let account = Account { most: Some(MOST), ..Default::default() };
        assert!(!Arc::ptr_eq(&account.text("kept_long", &"y".repeat(INTERNED + 1)), &pool[0].1));
        assert!(!Arc::ptr_eq(&account.text("kept_long_other", &long), &pool[0].1), "another database's");

        let (_, text, _) = pool.pop().unwrap();
        drop(pool);
        assert_eq!(Arc::strong_count(&text), 1, "nothing else has it");
        assert_eq!(of("kept_long"), 0);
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
