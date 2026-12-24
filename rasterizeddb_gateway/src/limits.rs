//! Per-database fair use: how many client sessions a database may hold on
//! this gateway, and how many of its statements may be in flight at once.
//! A saturated gateway then serves every database a share, and one
//! customer's burst queues behind its own cap instead of in front of
//! everyone else.
//!
//! # Where the counts live
//!
//! One [`DbLimit`] per database, found once per session (at login) and held
//! by it: a statement touches only its own database's counters, so a
//! database's traffic contends with itself and never with another's, and no
//! lock or count is shared across databases per statement. With the
//! statement cap off (0, the default) a statement does one relaxed load of
//! a word nobody writes.
//!
//! # Limits
//!
//! - Sessions: counted at login, after the password (a client that cannot
//!   log in takes no slot), released when the session ends however it ends
//!   (the slot is a guard the session owns). Over the cap the login is
//!   refused: `53300` "too many connections for database", PostgreSQL's
//!   own code and wording.
//! - Statements in flight: a statement over the cap waits, in arrival order
//!   (a fair semaphore), for at most the wait (`database_in_flight_wait_ms`),
//!   then is refused with `53400` (configuration_limit_exceeded). Class 53
//!   is "insufficient resources", which drivers and pools treat as
//!   transient; `57014` (query_canceled) would read as a cancel the client
//!   asked for. A refused statement had no effect: it never left the
//!   gateway.
//!
//! The defaults come from the configuration (`database_max_sessions`,
//! `database_max_in_flight`, 0 = unlimited); a database's own values
//! (the configuration API, `/v1/databases/{db}/limits`) override them.
//! A changed cap applies to the next statement and the next login; sessions
//! already over a lowered session cap are not closed.
//!
//! # A customer's part of a link
//!
//! The clients of every database on a shard share a link to it, which takes
//! `max_in_flight` requests at once. On a gateway with routed logins one
//! database has a part of them ([`LinkShare`]), whatever its own limits: past
//! it its statements wait, and the others' do not.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// One database's own values; `None` takes the gateway's default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Override {
    pub max_sessions: Option<usize>,
    pub max_in_flight: Option<usize>,
    pub wait_ms: Option<u64>,
}

/// The gateway's defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Defaults {
    pub max_sessions: usize,
    pub max_in_flight: usize,
    pub wait_ms: u64,
}

/// One database's limits and counts on this gateway.
pub struct DbLimit {
    max_sessions: AtomicUsize,
    sessions: AtomicUsize,
    /// Its sessions on the process this one took over from
    /// ([`Limits::set_elsewhere`]): they take their places in the cap.
    elsewhere: AtomicUsize,
    max_in_flight: AtomicUsize,
    wait_ms: AtomicU64,
    /// Waiting statements, in order. Its capacity follows `max_in_flight`
    /// (`set_in_flight`): permits are added, or forgotten, and a lowered
    /// cap that could not forget permits held right now owes them
    /// (`owed`): the next ones released are dropped instead of returned.
    sem: Arc<Semaphore>,
    capacity: Mutex<usize>,
    owed: AtomicUsize,
    /// Statements that waited for the cap, and that were refused after the
    /// wait: what `GET …/limits` reports.
    waited: AtomicU64,
    refused: AtomicU64,
    refused_logins: AtomicU64,
    /// What its clients' messages take of this gateway's memory (pg.rs).
    large: Arc<crate::pg::Share>,
    /// The same for answers its clients have not taken, and for what its
    /// sessions keep between statements. Apart from `large`: a bulk load does
    /// not stop the database's reads, nor a pool's prepared statements both.
    replies: Arc<crate::pg::Share>,
    kept: Arc<crate::pg::Share>,
}

/// One database's shares of the memory for large messages (bytes).
#[derive(Clone, Copy, Debug)]
pub struct Shares {
    pub messages: usize,
    pub replies: usize,
    pub kept: usize,
}

impl DbLimit {
    fn new(d: Defaults, o: Override, shares: Shares) -> DbLimit {
        let l = DbLimit {
            max_sessions: AtomicUsize::new(0),
            sessions: AtomicUsize::new(0),
            elsewhere: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            wait_ms: AtomicU64::new(0),
            sem: Arc::new(Semaphore::new(0)),
            capacity: Mutex::new(0),
            owed: AtomicUsize::new(0),
            waited: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            refused_logins: AtomicU64::new(0),
            large: Arc::new(crate::pg::Share::new(shares.messages)),
            replies: Arc::new(crate::pg::Share::new(shares.replies)),
            kept: Arc::new(crate::pg::Share::new(shares.kept)),
        };
        l.apply(d, o);
        l
    }

    fn apply(&self, d: Defaults, o: Override) {
        self.max_sessions.store(o.max_sessions.unwrap_or(d.max_sessions), Ordering::Relaxed);
        self.wait_ms.store(o.wait_ms.unwrap_or(d.wait_ms), Ordering::Relaxed);
        self.set_in_flight(o.max_in_flight.unwrap_or(d.max_in_flight));
    }

    fn set_in_flight(&self, n: usize) {
        let mut cap = self.capacity.lock().unwrap_or_else(|e| e.into_inner());
        let old = *cap;
        if n > old {
            // Owed permits are paid out of the increase first.
            let mut add = n - old;
            let mut owed = self.owed.load(Ordering::Acquire);
            loop {
                let pay = owed.min(add);
                match self.owed.compare_exchange(owed, owed - pay, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => {
                        add -= pay;
                        break;
                    }
                    Err(now) => owed = now,
                }
            }
            self.sem.add_permits(add);
        } else if n < old {
            let less = old - n;
            let forgotten = self.sem.forget_permits(less);
            self.owed.fetch_add(less - forgotten, Ordering::AcqRel);
        }
        *cap = n;
        // Published last: a statement that sees the cap on finds the
        // permits there.
        self.max_in_flight.store(n, Ordering::Release);
    }

    /// A login's slot, or `Err` when the database holds its cap already.
    pub fn session(self: &Arc<Self>) -> Result<SessionSlot, ()> {
        let max = self.max_sessions.load(Ordering::Relaxed);
        let before = self.sessions.fetch_add(1, Ordering::AcqRel);
        if max > 0 && before.saturating_add(self.elsewhere.load(Ordering::Relaxed)) >= max {
            self.sessions.fetch_sub(1, Ordering::AcqRel);
            self.refused_logins.fetch_add(1, Ordering::Relaxed);
            return Err(());
        }
        Ok(SessionSlot(self.clone()))
    }

    /// A statement's turn: at once when the cap is off or has room, else
    /// after waiting (in order) for one to end; `Err` after the wait.
    pub async fn statement(self: &Arc<Self>) -> Result<Option<InFlight>, Refused> {
        if self.max_in_flight.load(Ordering::Acquire) == 0 {
            return Ok(None);
        }
        if let Ok(p) = self.sem.clone().try_acquire_owned() {
            return Ok(Some(InFlight { permit: Some(p), db: self.clone() }));
        }
        self.waited.fetch_add(1, Ordering::Relaxed);
        let wait = Duration::from_millis(self.wait_ms.load(Ordering::Relaxed));
        match tokio::time::timeout(wait, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => Ok(Some(InFlight { permit: Some(p), db: self.clone() })),
            // Closed never happens (the semaphore lives as long as this);
            // treated as no cap rather than as a refusal.
            Ok(Err(_)) => Ok(None),
            Err(_) => {
                self.refused.fetch_add(1, Ordering::Relaxed);
                Err(Refused { wait })
            }
        }
    }

    /// How long a statement waits for its turn.
    pub fn wait(&self) -> Duration {
        Duration::from_millis(self.wait_ms.load(Ordering::Relaxed))
    }

    /// The database's share of the memory for large messages.
    pub fn large(&self) -> &Arc<crate::pg::Share> {
        &self.large
    }

    /// Its share for answers its clients have not taken.
    pub fn replies(&self) -> &Arc<crate::pg::Share> {
        &self.replies
    }

    /// Its share for what its sessions keep between statements.
    pub fn kept(&self) -> &Arc<crate::pg::Share> {
        &self.kept
    }

    pub fn sessions(&self) -> usize {
        self.sessions.load(Ordering::Relaxed)
    }

    /// Whether the cap is reached, and would not be without the sessions
    /// elsewhere.
    pub fn is_full_with_others(&self) -> bool {
        let others = self.elsewhere.load(Ordering::Relaxed);
        if others == 0 {
            return false;
        }
        let max = self.max_sessions.load(Ordering::Relaxed);
        max > 0 && self.sessions() < max && self.sessions() + others >= max
    }

    /// Statements holding a turn now.
    pub fn in_flight(&self) -> usize {
        let cap = *self.capacity.lock().unwrap_or_else(|e| e.into_inner());
        (cap + self.owed.load(Ordering::Acquire)).saturating_sub(self.sem.available_permits())
    }
}

/// What one database's statements may take of a link that takes `takes`
/// requests at once: a quarter for work that starts, and half more for the
/// statements of transactions open on the shard. Those have places of their
/// own, as the transaction the others wait for is one of them.
pub struct LinkShare {
    starts: Semaphore,
    inside: Semaphore,
}

impl LinkShare {
    pub fn new(takes: usize) -> LinkShare {
        LinkShare { starts: Semaphore::new((takes / 4).max(1)), inside: Semaphore::new((takes / 2).max(1)) }
    }

    /// A statement's place, held until its answer is there: at once, or after
    /// one of the database's others has ended; `Err` after `wait`.
    pub async fn place(&self, inside: bool, wait: Duration) -> Result<tokio::sync::SemaphorePermit<'_>, Refused> {
        let places = if inside { &self.inside } else { &self.starts };
        if let Ok(place) = places.try_acquire() {
            return Ok(place);
        }
        // (Never closed.)
        tokio::time::timeout(wait, places.acquire()).await.ok().and_then(Result::ok).ok_or(Refused { wait })
    }
}

/// The [`LinkShare`]s of one front end's links, by shard and database: found
/// once per session.
#[derive(Default)]
pub struct LinkShares(Mutex<HashMap<(u32, String), Arc<LinkShare>>>);

impl LinkShares {
    pub fn of(&self, shard: u32, database: &str, takes: usize) -> Arc<LinkShare> {
        let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        // Those no session has any more.
        if all.len() >= 64 && all.len().is_power_of_two() {
            all.retain(|_, share| Arc::strong_count(share) > 1);
        }
        all.entry((shard, database.to_string())).or_insert_with(|| Arc::new(LinkShare::new(takes))).clone()
    }
}

/// A statement refused after waiting for its database's cap.
#[derive(Debug)]
pub struct Refused {
    pub wait: Duration,
}

impl Refused {
    pub const SQLSTATE: &'static str = "53400";

    pub fn message(&self, database: &str) -> String {
        format!(
            "too many statements in flight for database \"{database}\": none ended within {} ms; retry shortly",
            self.wait.as_millis()
        )
    }
}

/// The refusal of a login over its database's session cap.
pub fn too_many_sessions(database: &str) -> String {
    format!("too many connections for database \"{database}\"")
}

/// The sessions at a port of the gateway's that has no other number for them
/// (the native one), counted over all cores: as a shard counts those at its
/// own ports (`core::tenant_limits`), so that no customer, and no two of
/// them, shut the others out.
#[cfg(feature = "native")]
#[derive(Default)]
pub struct Port(Mutex<AtPort>);

#[cfg(feature = "native")]
#[derive(Default)]
struct AtPort {
    /// All of them, the operator's too.
    sessions: usize,
    /// The customers'. None is kept at zero.
    by_database: HashMap<String, usize>,
}

/// A database that holds fewer sessions at a port than this may have one of
/// its last places.
#[cfg(feature = "native")]
const FEW: usize = 5;

#[cfg(feature = "native")]
impl Port {
    /// A place for a session of `customer`'s, a database, or of the operator
    /// (`None`), at a port that takes `takes`; or why there is none. A
    /// customer has three quarters of them at most. The last fifth is for
    /// databases with few there, and the very last two are the operator's.
    pub fn seat(self: &Arc<Self>, takes: usize, customer: Option<&str>) -> Result<Seat, String> {
        let mut at = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let most = match customer {
            None => takes,
            Some(database) => {
                let held = at.by_database.get(database).copied().unwrap_or(0);
                let max = (takes - takes / 4).max(1);
                if held >= max {
                    return Err(format!("too many connections for database \"{database}\" (its limit is {max})"));
                }
                let few = takes - [0, 1, 2][usize::from(takes > 3) + usize::from(takes > 9)];
                if held < FEW { few } else { few.min(takes - takes / 5) }
            }
        };
        // Said as a full server says it: not who fills it.
        if at.sessions >= most {
            return Err("sorry, too many clients already".to_string());
        }
        at.sessions += 1;
        if let Some(database) = customer {
            *at.by_database.entry(database.to_string()).or_default() += 1;
        }
        Ok(Seat { port: self.clone(), database: customer.map(str::to_string) })
    }
}

/// One of a [`Port`]'s sessions; given back when dropped.
#[cfg(feature = "native")]
pub struct Seat {
    port: Arc<Port>,
    database: Option<String>,
}

#[cfg(feature = "native")]
impl Drop for Seat {
    fn drop(&mut self) {
        let mut at = self.port.0.lock().unwrap_or_else(|e| e.into_inner());
        at.sessions -= 1;
        if let Some(database) = &self.database
            && let Some(n) = at.by_database.get_mut(database)
        {
            *n -= 1;
            if *n == 0 {
                at.by_database.remove(database);
            }
        }
    }
}

/// A session's place in its database's count; released when dropped.
pub struct SessionSlot(Arc<DbLimit>);

impl SessionSlot {
    pub fn limit(&self) -> &Arc<DbLimit> {
        &self.0
    }
}

impl Drop for SessionSlot {
    fn drop(&mut self) {
        self.0.sessions.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A statement's turn; released when dropped (the statement ended, its
/// session went, or its future was cancelled).
pub struct InFlight {
    permit: Option<OwnedSemaphorePermit>,
    db: Arc<DbLimit>,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let Some(p) = self.permit.take() else { return };
        // A lowered cap owes permits: this one is forgotten, not returned.
        let mut owed = self.db.owed.load(Ordering::Acquire);
        while owed > 0 {
            match self.db.owed.compare_exchange(owed, owed - 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    p.forget();
                    return;
                }
                Err(now) => owed = now,
            }
        }
        drop(p);
    }
}

/// Every database's limits on this gateway.
pub struct Limits {
    defaults: RwLock<Defaults>,
    by_db: RwLock<HashMap<String, Arc<DbLimit>>>,
    overrides: RwLock<HashMap<String, Override>>,
    /// Sessions on another process of this gateway, by database.
    elsewhere: RwLock<HashMap<String, usize>>,
    /// Each database's shares of the memory for large messages
    /// (`Config::database_large_share` and its neighbours).
    shares: RwLock<Shares>,
}

impl Limits {
    pub fn new(defaults: Defaults) -> Limits {
        Limits { defaults: RwLock::new(defaults), by_db: RwLock::new(HashMap::new()), overrides: RwLock::new(HashMap::new()), elsewhere: RwLock::default(), shares: RwLock::new(Shares { messages: usize::MAX, replies: usize::MAX, kept: usize::MAX }) }
    }

    /// Each database's shares of the memory for large messages (at start).
    pub fn set_shares(&self, shares: Shares) {
        *self.shares.write().unwrap_or_else(|e| e.into_inner()) = shares;
        for l in self.by_db.read().unwrap_or_else(|e| e.into_inner()).values() {
            l.large.set_limit(shares.messages);
            l.replies.set_limit(shares.replies);
            l.kept.set_limit(shares.kept);
        }
    }

    pub fn defaults(&self) -> Defaults {
        *self.defaults.read().unwrap_or_else(|e| e.into_inner())
    }

    /// The configured defaults (at start), applied to every database that
    /// has no value of its own.
    pub fn set_defaults(&self, d: Defaults) {
        *self.defaults.write().unwrap_or_else(|e| e.into_inner()) = d;
        let overrides = self.overrides();
        for (db, l) in self.by_db.read().unwrap_or_else(|e| e.into_inner()).iter() {
            l.apply(d, overrides.get(db).copied().unwrap_or_default());
        }
    }

    /// `database`'s limits: once per session, at login.
    pub fn of(&self, database: &str) -> Arc<DbLimit> {
        if let Some(l) = self.by_db.read().unwrap_or_else(|e| e.into_inner()).get(database) {
            return l.clone();
        }
        let o = self.overrides.read().unwrap_or_else(|e| e.into_inner()).get(database).copied().unwrap_or_default();
        let mut g = self.by_db.write().unwrap_or_else(|e| e.into_inner());
        let d = self.defaults();
        let shares = *self.shares.read().unwrap_or_else(|e| e.into_inner());
        // Read under the table's lock, which `set_elsewhere` takes after it has
        // written this: one of the two reaches the new entry.
        let others = self.elsewhere.read().unwrap_or_else(|e| e.into_inner()).get(database).copied().unwrap_or(0);
        g.entry(database.to_string())
            .or_insert_with(|| {
                let l = DbLimit::new(d, o, shares);
                l.elsewhere.store(others, Ordering::Relaxed);
                Arc::new(l)
            })
            .clone()
    }

    /// The sessions each database has on the process this one took over from,
    /// all of them (none for a database not named).
    pub fn set_elsewhere(&self, sessions: HashMap<String, usize>) {
        {
            let mut g = self.elsewhere.write().unwrap_or_else(|e| e.into_inner());
            if *g == sessions {
                return;
            }
            *g = sessions.clone();
        }
        for (db, l) in self.by_db.read().unwrap_or_else(|e| e.into_inner()).iter() {
            l.elsewhere.store(sessions.get(db).copied().unwrap_or(0), Ordering::Relaxed);
        }
    }

    /// The sessions here of each database that has any.
    pub fn sessions(&self) -> HashMap<String, usize> {
        let g = self.by_db.read().unwrap_or_else(|e| e.into_inner());
        g.iter().map(|(db, l)| (db.clone(), l.sessions())).filter(|(_, n)| *n > 0).collect()
    }

    /// `database` was dropped: its own values and its counts go, and the
    /// next database of the name starts with the defaults and none.
    /// Sessions still ending keep the old counts.
    pub fn forget(&self, database: &str) {
        self.overrides.write().unwrap_or_else(|e| e.into_inner()).remove(database);
        self.by_db.write().unwrap_or_else(|e| e.into_inner()).remove(database);
    }

    /// `database`'s own values (`None`: back to the defaults).
    pub fn set(&self, database: &str, o: Option<Override>) {
        {
            let mut g = self.overrides.write().unwrap_or_else(|e| e.into_inner());
            match o {
                Some(o) => {
                    g.insert(database.to_string(), o);
                }
                None => {
                    g.remove(database);
                }
            }
        }
        if let Some(l) = self.by_db.read().unwrap_or_else(|e| e.into_inner()).get(database) {
            l.apply(self.defaults(), o.unwrap_or_default());
        }
    }

    /// Every database's own values, all at once (a reload from the store).
    pub fn set_all(&self, all: HashMap<String, Override>) {
        let old: Vec<String> = self.overrides.read().unwrap_or_else(|e| e.into_inner()).keys().cloned().collect();
        for db in old.iter().filter(|d| !all.contains_key(*d)) {
            self.set(db, None);
        }
        for (db, o) in all {
            self.set(&db, Some(o));
        }
    }

    pub fn override_of(&self, database: &str) -> Option<Override> {
        self.overrides.read().unwrap_or_else(|e| e.into_inner()).get(database).copied()
    }

    pub fn overrides(&self) -> HashMap<String, Override> {
        self.overrides.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// What `database` is held to now, and its counts.
    pub fn report(&self, database: &str) -> Report {
        let own = self.override_of(database);
        let eff = own.unwrap_or_default();
        let d = self.defaults();
        let live = self.by_db.read().unwrap_or_else(|e| e.into_inner()).get(database).cloned();
        let n = |f: fn(&DbLimit) -> u64| live.as_deref().map_or(0, f);
        Report {
            max_sessions: eff.max_sessions.unwrap_or(d.max_sessions),
            max_in_flight: eff.max_in_flight.unwrap_or(d.max_in_flight),
            wait_ms: eff.wait_ms.unwrap_or(d.wait_ms),
            own,
            sessions: n(|l| (l.sessions() + l.elsewhere.load(Ordering::Relaxed)) as u64),
            in_flight: n(|l| l.in_flight() as u64),
            waited: n(|l| l.waited.load(Ordering::Relaxed)),
            refused_statements: n(|l| l.refused.load(Ordering::Relaxed)),
            refused_logins: n(|l| l.refused_logins.load(Ordering::Relaxed)),
        }
    }
}

/// [`Limits::report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub max_sessions: usize,
    pub max_in_flight: usize,
    pub wait_ms: u64,
    /// The database's own values, when it has any.
    pub own: Option<Override>,
    pub sessions: u64,
    pub in_flight: u64,
    pub waited: u64,
    pub refused_statements: u64,
    pub refused_logins: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: usize, f: usize, w: u64) -> Defaults {
        Defaults { max_sessions: s, max_in_flight: f, wait_ms: w }
    }

    #[test]
    fn sessions_are_counted_exactly_from_many_threads_and_released_on_drop() {
        let limits = Arc::new(Limits::new(d(100, 0, 0)));
        let refused = Arc::new(AtomicUsize::new(0));
        let held = Arc::new(Mutex::new(Vec::new()));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (limits, refused, held) = (limits.clone(), refused.clone(), held.clone());
                std::thread::spawn(move || {
                    for _ in 0..50 {
                        match limits.of("a").session() {
                            Ok(s) => held.lock().unwrap().push(s),
                            Err(()) => {
                                refused.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        // 400 tried, exactly 100 admitted, exactly 300 refused.
        assert_eq!(held.lock().unwrap().len(), 100);
        assert_eq!(refused.load(Ordering::Relaxed), 300);
        assert_eq!(limits.of("a").sessions(), 100);
        // Another database is not touched by "a"'s cap.
        let other = limits.of("b").session();
        assert!(other.is_ok());
        held.lock().unwrap().clear();
        assert_eq!(limits.of("a").sessions(), 0);
        drop(other);
        assert_eq!(limits.of("b").sessions(), 0);
    }

    #[test]
    fn sessions_elsewhere_take_their_places() {
        let limits = Limits::new(d(3, 0, 0));
        let a = limits.of("a");
        limits.set_elsewhere([("a".to_string(), 2), ("b".to_string(), 3)].into());
        assert!(!a.is_full_with_others());
        let one = a.session().unwrap();
        assert!(a.session().is_err() && a.is_full_with_others());
        assert!(limits.of("b").session().is_err(), "an entry made later has them too");
        assert_eq!((limits.report("a").sessions, limits.sessions()), (3, [("a".to_string(), 1)].into()));
        limits.set_elsewhere(HashMap::new());
        let _more = (a.session().unwrap(), a.session().unwrap());
        assert!(a.session().is_err() && !a.is_full_with_others(), "full by itself");
        drop(one);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_in_flight_cap_holds_under_concurrency_and_every_statement_runs() {
        let limits = Arc::new(Limits::new(d(0, 3, 10_000)));
        let l = limits.of("a");
        let now = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..64)
            .map(|_| {
                let (l, now, peak) = (l.clone(), now.clone(), peak.clone());
                tokio::spawn(async move {
                    let turn = l.statement().await.expect("waits, is not refused");
                    assert!(turn.is_some());
                    let n = now.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(n, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    now.fetch_sub(1, Ordering::SeqCst);
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(peak.load(Ordering::SeqCst), 3);
        assert_eq!(l.in_flight(), 0);
    }

    #[tokio::test]
    async fn waiting_statements_run_in_arrival_order() {
        let limits = Limits::new(d(0, 1, 10_000));
        let l = limits.of("a");
        let first = l.statement().await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for i in 0..5 {
            let (l, order) = (l.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                let _t = l.statement().await.unwrap();
                order.lock().unwrap().push(i);
            }));
            // Each is queued before the next arrives.
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(first);
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(*order.lock().unwrap(), vec![0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn a_statement_is_refused_after_the_wait_and_takes_no_turn() {
        let limits = Limits::new(d(0, 1, 30));
        let l = limits.of("a");
        let held = l.statement().await.unwrap();
        let r = l.statement().await;
        assert!(matches!(r, Err(Refused { .. })));
        assert_eq!(l.in_flight(), 1);
        drop(held);
        assert_eq!(l.in_flight(), 0);
        assert!(l.statement().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_cancelled_waiter_and_a_panicking_holder_release_their_turn() {
        let limits = Limits::new(d(0, 1, 10_000));
        let l = limits.of("a");
        let held = l.statement().await.unwrap();
        // A waiter whose future is dropped (a client gone mid-wait).
        let waiter = {
            let l = l.clone();
            tokio::spawn(async move { l.statement().await.map(|_| ()) })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        waiter.abort();
        let _ = waiter.await;
        drop(held);
        // A holder that panics: its turn is released by the unwind.
        let l2 = l.clone();
        let r = tokio::spawn(async move {
            let _t = l2.statement().await.unwrap();
            panic!("a statement panicked");
        })
        .await;
        assert!(r.is_err());
        assert_eq!(l.in_flight(), 0);
        // The cap still admits exactly one.
        let a = l.statement().await.unwrap();
        assert!(a.is_some());
        assert_eq!(l.in_flight(), 1);
    }

    #[tokio::test]
    async fn a_changed_cap_applies_at_once_and_a_lowered_one_owes_its_held_turns() {
        let limits = Limits::new(d(0, 3, 20));
        let l = limits.of("a");
        let t1 = l.statement().await.unwrap();
        let t2 = l.statement().await.unwrap();
        let t3 = l.statement().await.unwrap();
        // Lowered to 1 while 3 are held: none more until two have ended.
        limits.set("a", Some(Override { max_in_flight: Some(1), ..Default::default() }));
        drop(t1);
        assert!(l.statement().await.is_err());
        drop(t2);
        assert!(l.statement().await.is_err());
        drop(t3);
        let one = l.statement().await.unwrap();
        assert!(l.statement().await.is_err());
        drop(one);
        // Raised to 2, then off: off admits everything at once.
        limits.set("a", Some(Override { max_in_flight: Some(2), ..Default::default() }));
        let (a, b) = (l.statement().await.unwrap(), l.statement().await.unwrap());
        assert!(l.statement().await.is_err());
        limits.set("a", Some(Override { max_in_flight: Some(0), ..Default::default() }));
        assert!(l.statement().await.unwrap().is_none());
        drop((a, b));
        // Back to the defaults (3).
        limits.set("a", None);
        let held: Vec<_> = vec![l.statement().await.unwrap(), l.statement().await.unwrap(), l.statement().await.unwrap()];
        assert!(l.statement().await.is_err());
        drop(held);
        assert_eq!(l.in_flight(), 0);
    }

    #[test]
    fn a_dropped_databases_limits_and_counts_are_not_the_next_ones() {
        let limits = Limits::new(d(1, 0, 0));
        limits.set("shop", Some(Override { max_sessions: Some(5), ..Default::default() }));
        let old = limits.of("shop").session().unwrap();
        limits.forget("shop");
        assert_eq!(limits.override_of("shop"), None);
        assert_eq!((limits.report("shop").max_sessions, limits.report("shop").sessions), (1, 0));
        let new = limits.of("shop").session().expect("the old session holds none of its slots");
        drop(old);
        assert_eq!(limits.of("shop").sessions(), 1, "nor gives one back");
        drop(new);
    }

    #[test]
    fn a_lowered_session_cap_refuses_the_next_login_only() {
        let limits = Limits::new(d(0, 0, 0));
        let l = limits.of("a");
        let s: Vec<_> = (0..3).map(|_| l.session().unwrap()).collect();
        limits.set("a", Some(Override { max_sessions: Some(2), ..Default::default() }));
        assert!(l.session().is_err());
        assert_eq!(l.sessions(), 3);
        drop(s);
        let _a = l.session().unwrap();
        let _b = l.session().unwrap();
        assert!(l.session().is_err());
    }

    #[tokio::test]
    async fn a_database_takes_a_part_of_a_link() {
        let all = LinkShares::default();
        let shop = all.of(1, "shop", 16);
        assert!(Arc::ptr_eq(&shop, &all.of(1, "shop", 16)) && !Arc::ptr_eq(&shop, &all.of(2, "shop", 16)));
        let wait = Duration::from_millis(20);
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(shop.place(false, wait).await.unwrap());
        }
        let refused = shop.place(false, wait).await.unwrap_err();
        assert!(refused.message("shop").contains("too many statements in flight for database \"shop\""));
        assert!(all.of(1, "other", 16).place(false, wait).await.is_ok(), "another database has its own");
        // The transaction that would end their wait goes on.
        let commit = shop.place(true, wait).await.unwrap();
        held.pop();
        assert!(shop.place(false, wait).await.is_ok(), "one ended");
        drop((commit, held));
        for i in 0..200 {
            all.of(1, &format!("d{i}"), 16);
        }
        let kept = all.0.lock().unwrap();
        assert!(kept.len() < 200 && kept.contains_key(&(1, "shop".to_string())), "{}", kept.len());
    }
}
