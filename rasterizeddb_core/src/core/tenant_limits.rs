//! A database's own limits (T7), the same on every way in.
//!
//! A tenancy policy gives a database a number of connections, a longest
//! statement and a number of bytes on disk
//! ([`TenantLimits`](crate::core::policy_hooks::TenantLimits)). They were
//! asked for where a PostgreSQL client logs in and nowhere else, so a
//! customer behind the gateway, or on the MySQL port, had none. Every front
//! end now opens a session with [`open`], and keeps the [`Place`] it was
//! given for as long as the session lives.
//!
//! - **Connections** are places taken under one lock, so two logins cannot
//!   both have the last one, and taken after the login: a socket that proved
//!   nothing uses none. A superuser of a customer's database is the operator,
//!   who set the limit; it takes no place and is never turned away.
//!   Whatever its number is, it may hold three quarters of what a port takes
//!   ([`share`]), each port for itself, and a port's last places are only for
//!   databases that hold few there, the very last for the operator ([`seat`]):
//!   no customer, and no two of them, shut the others out. The ports that
//!   have no number of connections of their own (Redis, Kafka, AMQP, MQTT,
//!   the broker's) are given one from the files the process may open
//!   ([`unnumbered`]).
//! - **Statement time** is a ceiling: [`Opened::statement_timeout_ms`] is
//!   what the session's own `statement_timeout` is held under. It is asked
//!   for as each statement starts, and what is running already is held to a
//!   shorter one too (`cancel::end_past_limits`); a longer one begins with
//!   the next statement.
//! - **Bytes** are measured in the background ([`start`]), more often the
//!   nearer a database is to its limit. A write asks one flag that is set
//!   while any database is past its own; only then is the session's looked
//!   up. Refused with `53100` are the statements the write floor refuses
//!   (`core::write_floor`): what gives space back still runs, and one that
//!   was let in and is still writing when its database passes the limit is
//!   ended ([`end_writes`]). Files do not
//!   shrink when a VACUUM frees rows in them, so what it freed for new rows
//!   is taken off.
//!
//! Without a policy nothing here is counted.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::policy_hooks::{self, SessionContext};

/// Why a session was not opened: its SQLSTATE and message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
}

/// A session a database's limits let in.
#[derive(Debug)]
pub struct Opened {
    pub statement_timeout_ms: Option<u64>,
    /// Kept while the session lives.
    pub place: Place,
}

/// The places taken in each database, by its id (a name can be used again).
static PLACES: Taken = Mutex::new(BTreeMap::new());

/// The sessions of clients that came to a port of this server's own, by the
/// port's name. A gateway's do not use up a port.
static AT_PORTS: Mutex<BTreeMap<&'static str, AtPort>> = Mutex::new(BTreeMap::new());

/// The sessions at one port.
#[derive(Debug, Default)]
struct AtPort {
    /// All of them, the operator's too.
    sessions: u32,
    /// The customers', by their database's id. None is kept at zero.
    by_database: BTreeMap<u64, u32>,
}

/// A database's id. The word is `""`; the tests have their own.
type Key = (u64, &'static str);
type Taken = Mutex<BTreeMap<Key, u32>>;

/// A port that takes so many connections, and its name.
#[derive(Clone, Copy, Debug)]
pub struct Port {
    pub name: &'static str,
    pub takes: usize,
}

fn lock(taken: &'static Taken) -> std::sync::MutexGuard<'static, BTreeMap<Key, u32>> {
    taken.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One of a database's connections, given back when dropped.
#[derive(Debug, Default)]
pub struct Place {
    of: Option<Held>,
    at_port: Option<Seat>,
}

/// One of the sessions at a port, given back when dropped.
#[derive(Debug)]
struct Seat {
    port: &'static str,
    /// `None` for the operator's.
    database: Option<u64>,
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut all = AT_PORTS.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(at) = all.get_mut(self.port) else { return };
        at.sessions = at.sessions.saturating_sub(1);
        if let Some(id) = self.database
            && let Some(n) = at.by_database.get_mut(&id)
        {
            *n -= 1;
            if *n == 0 {
                at.by_database.remove(&id);
            }
        }
    }
}

#[derive(Debug)]
struct Held(&'static Taken, Key);

impl Drop for Held {
    fn drop(&mut self) {
        let mut all = lock(self.0);
        if let Some(n) = all.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                all.remove(&self.1);
            }
        }
    }
}

/// What a database may hold of a port that takes `connections`, whatever its
/// own number is: all but a quarter, and never none.
fn share(connections: usize) -> u32 {
    u32::try_from(connections - connections / 4).unwrap_or(u32::MAX).max(1)
}

/// A database that holds fewer connections at a port than this may have one
/// of its last places.
const FEW: u32 = 5;

/// How many sessions a port that takes `takes` may have for a customer who
/// holds `held` of them to be let in: all but a fifth, and for one who holds
/// few all but the couple that are the operator's.
fn open_to(takes: u32, held: u32) -> u32 {
    let operators = match takes {
        0..=3 => 0,
        4..=9 => 1,
        _ => 2,
    };
    let few = takes - operators;
    if held < FEW { few } else { few.min(takes - takes / 5) }
}

/// A place at `port` for a session of `customer`, a database's id and name,
/// or of the operator (`None`).
fn seat(port: Port, customer: Option<(u64, &str)>) -> Result<Seat, Refused> {
    let takes = u32::try_from(port.takes).unwrap_or(u32::MAX).max(1);
    let mut all = AT_PORTS.lock().unwrap_or_else(PoisonError::into_inner);
    let at = all.entry(port.name).or_default();
    let most = match customer {
        None => takes,
        Some((id, name)) => {
            let held = at.by_database.get(&id).copied().unwrap_or(0);
            let max = share(port.takes);
            if held >= max {
                return Err(Refused {
                    code: "53300",
                    message: format!("too many connections for database \"{name}\" (its limit is {max})"),
                });
            }
            open_to(takes, held)
        }
    };
    // Said as a full server says it: not who fills it.
    if at.sessions >= most {
        return Err(Refused { code: "53300", message: "sorry, too many clients already".to_string() });
    }
    at.sessions += 1;
    let database = customer.map(|(id, _)| id);
    if let Some(id) = database {
        *at.by_database.entry(id).or_insert(0) += 1;
    }
    Ok(Seat { port: port.name, database })
}

/// What a port that has no number of connections of its own takes where
/// customers share the server: without one, the first to open enough of them
/// leaves the process no file to open for anybody.
#[cfg_attr(not(any(feature = "kv_cache", feature = "broker")), allow(dead_code))]
pub(crate) fn unnumbered() -> usize {
    static TAKES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *TAKES.get_or_init(|| part_of_files(open_files()))
}

/// The most such a port takes: Redis's own default.
const UNNUMBERED: u64 = 10_000;
/// Files kept out of it for everything else, and how many parts the rest
/// has: there are five such ports.
const OTHER_FILES: u64 = 1024;
const PARTS: u64 = 8;

fn part_of_files(files: u64) -> usize {
    (files.saturating_sub(OTHER_FILES) / PARTS).clamp(64, UNNUMBERED) as usize
}

/// How many files the process may have open, the soft limit raised first as
/// far as those ports need.
#[cfg(unix)]
fn open_files() -> u64 {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: a valid out-pointer to an `rlimit`.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return 0;
    }
    let (soft, hard) = (limit.rlim_cur as u64, limit.rlim_max as u64);
    let wanted = (UNNUMBERED * PARTS + OTHER_FILES).min(hard);
    if soft >= wanted {
        return soft;
    }
    let raised = libc::rlimit { rlim_cur: wanted as libc::rlim_t, rlim_max: limit.rlim_max };
    // SAFETY: a valid pointer to an `rlimit`; a soft limit at or below the
    // hard one is always permitted.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 { wanted } else { soft }
}

#[cfg(not(unix))]
fn open_files() -> u64 {
    u64::MAX
}

fn take(taken: &'static Taken, key: Key, name: &str, max: Option<u32>) -> Result<Held, Refused> {
    let mut all = lock(taken);
    let held = all.entry(key).or_insert(0);
    if let Some(max) = max
        && *held >= max
    {
        if *held == 0 {
            all.remove(&key);
        }
        return Err(Refused {
            code: "53300",
            message: format!("too many connections for database \"{name}\" (its limit is {max})"),
        });
    }
    *held += 1;
    Ok(Held(taken, key))
}

/// A place for a session already admitted: one a gateway kept and hands to
/// its next client.
pub fn place(database: &Database, superuser: bool) -> Result<Place, Refused> {
    if superuser || !policy_hooks::installed() {
        return Ok(Place::default());
    }
    let max = policy_hooks::tenancy().limits(&database.name).max_connections;
    Ok(Place { of: Some(take(&PLACES, (database.id, ""), &database.name, max)?), at_port: None })
}

/// [`place`], for a client that came to a `port` of this server's own.
fn place_at_port(database: &Database, superuser: bool, port: Port) -> Result<Place, Refused> {
    let mut place = place(database, superuser)?;
    place.at_port = at_port(database, superuser, port)?.at_port;
    Ok(place)
}

/// One of the places at `port` alone, for a client that has logged in: one of
/// the database's connections ([`place`]) it takes when it opens its session.
pub(crate) fn at_port(database: &Database, superuser: bool, port: Port) -> Result<Place, Refused> {
    if !policy_hooks::installed() {
        return Ok(Place::default());
    }
    let customer = if superuser { None } else { Some((database.id, &*database.name)) };
    Ok(Place { of: None, at_port: Some(seat(port, customer)?) })
}

/// [`place`], waited for up to a second: a client that comes as another
/// leaves may be here before the other's session has ended.
pub(crate) async fn place_soon(database: &Database, superuser: bool) -> Result<Place, Refused> {
    let until = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        match place(database, superuser) {
            Err(_) if tokio::time::Instant::now() < until => tokio::time::sleep(Duration::from_millis(20)).await,
            decided => return decided,
        }
    }
}

/// Admits a session of `role`, which has logged in, to `database` under the
/// policy, without a place of its own: its caller holds that.
pub fn admit(database: &Database, role: &str, protocol: &str, superuser: bool) -> Result<Opened, Refused> {
    let ctx = SessionContext { role, database: &database.name, protocol, superuser };
    policy_hooks::tenancy()
        .admit(&ctx)
        .map_err(|e| Refused { code: "28000", message: e.trim_start_matches("28000: ").to_string() })?;
    Ok(Opened {
        place: Place::default(),
        statement_timeout_ms: crate::pgwire::tenant_timeout_cap(&database.name, superuser),
    })
}

/// Opens a session of `role`, which has logged in, in `database`: the policy
/// admits it, and it takes one of the database's connections, of `port`'s
/// too where that has a number of them.
pub fn open(
    database: &Database,
    role: &str,
    protocol: &str,
    superuser: bool,
    port: Option<Port>,
) -> Result<Opened, Refused> {
    let admitted = admit(database, role, protocol, superuser)?;
    let place = match port {
        Some(port) => place_at_port(database, superuser, port)?,
        None => place(database, superuser)?,
    };
    Ok(Opened { place, ..admitted })
}

// ----------------------------------------------------------------- bytes

/// Set while some database is past its limit.
static ANY_OVER: AtomicBool = AtomicBool::new(false);
/// Those that are: what each holds, and may hold.
static OVER: RwLock<BTreeMap<String, (u64, u64)>> = RwLock::new(BTreeMap::new());

/// How often a database near its limit is measured, and one far from it.
const NEAR: Duration = Duration::from_secs(5);
const FAR: Duration = Duration::from_secs(60);
/// What one is taken to write in a second at most.
const FILL_RATE: u64 = 200 << 20;

/// How often one is measured whose statements write as it nears its limit.
const WRITING: Duration = Duration::from_secs(1);
/// How often what runs is held against its database's statement time as it is
/// now: a limit set while a statement runs ends it this much later at most.
const LOWERED: Duration = Duration::from_secs(1);

/// When a database that holds `bytes` of `limit` is measured again: before
/// it could have filled what is left. `writing`: a statement adds to it now.
fn again_after(bytes: u64, limit: u64, writing: bool) -> Duration {
    if bytes > limit {
        return NEAR;
    }
    Duration::from_secs((limit - bytes) / FILL_RATE).clamp(if writing { WRITING } else { NEAR }, FAR)
}

/// When a database was measured last, and the bytes found.
type Measured = HashMap<u64, (Instant, u64)>;

/// Measures the databases that have a limit, for as long as the server runs.
/// Called once, on its runtime.
pub fn start(catalog: Arc<DatabaseCatalog>) {
    if !policy_hooks::installed() {
        return;
    }
    // On its own: a look at the files of many databases takes a while.
    tokio::spawn(hold_running());
    tokio::spawn(async move {
        let mut last = Measured::new();
        loop {
            measure(&catalog, &mut last).await;
            tokio::time::sleep(WRITING).await;
        }
    });
}

/// Holds what runs to the time its database gives a statement now.
pub async fn hold_running() {
    loop {
        tokio::time::sleep(LOWERED).await;
        crate::core::cancel::end_past_limits(|name| policy_hooks::tenancy().limits(name).statement_timeout_ms);
    }
}

async fn measure(catalog: &Arc<DatabaseCatalog>, last: &mut Measured) {
    let databases = catalog.all();
    let running = crate::core::cancel::running_by_database();
    last.retain(|id, _| databases.iter().any(|d| d.id == *id));
    let known: Vec<String> = OVER.read().unwrap_or_else(PoisonError::into_inner).keys().cloned().collect();
    for name in known.iter().filter(|n| !databases.iter().any(|d| d.name == **n)) {
        note(name, 0, None);
    }
    for database in databases {
        let Some(limit) = policy_hooks::tenancy().limits(&database.name).max_bytes else {
            note(&database.name, 0, None);
            last.remove(&database.id);
            continue;
        };
        let writing = running.iter().any(|(name, s)| s.adds() && *name == *database.name);
        let known = last.get(&database.id).filter(|(at, bytes)| at.elapsed() < again_after(*bytes, limit, writing));
        let bytes = match known {
            Some((_, bytes)) => *bytes,
            None => {
                let bytes = stored_bytes(&database).await;
                last.insert(database.id, (Instant::now(), bytes));
                bytes
            }
        };
        // Judged each time: the limit may have changed since, and a write
        // that was let in may have begun after the last look.
        note(&database.name, bytes, Some(limit));
        if bytes > limit {
            end_writes(&database.name, &running);
        }
    }
}

/// Ends the statements that add to `database`, which is past its limit: they
/// were let in before it was, and may write for as long as they like.
fn end_writes(database: &str, running: &[(String, std::sync::Arc<crate::core::cancel::StatementCancel>)]) {
    for (name, statement) in running {
        if name == database && statement.adds() {
            statement.flag(crate::core::cancel::CancelReason::StorageLimit);
        }
    }
}

/// The running statement, which was let in, adds rows or objects: it is
/// among those [`end_writes`] ends. Never the operator's.
#[inline]
pub(crate) fn adding() {
    if policy_hooks::installed() && !crate::core::cancel::VIEWER.try_with(|v| v.superuser).unwrap_or(false) {
        crate::core::cancel::note_adds();
    }
}

/// What `database` holds on disk: its relations, as `pg_database_size`
/// counts them, less what a VACUUM freed in them for new rows, and its
/// broker's topics.
pub(crate) async fn stored_bytes(database: &Arc<Database>) -> u64 {
    let mut bytes = 0u64;
    for name in database.relation_names() {
        // Not a running statement's own, as there.
        if name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
            || name.starts_with(crate::core::rql::catalog_views::TEMP_PREFIX)
        {
            continue;
        }
        if let Some(view) = database.schema_view(&name)
            && let Ok(totals) = view.stats().totals().await
        {
            bytes = bytes.saturating_add(totals.bytes.saturating_sub(view.stats().reclaimable()));
        }
    }
    #[cfg(feature = "broker")]
    if let Some(broker) = database.broker.existing() {
        bytes = bytes.saturating_add(broker.stored_bytes());
    }
    bytes
}

/// Records that `name` holds `bytes`, of `limit` if it has one.
pub(crate) fn note(name: &str, bytes: u64, limit: Option<u64>) {
    let mut over = OVER.write().unwrap_or_else(PoisonError::into_inner);
    let changed = match limit {
        Some(limit) if bytes > limit => over.insert(name.to_string(), (bytes, limit)).is_none(),
        _ => over.remove(name).is_some(),
    };
    ANY_OVER.store(!over.is_empty(), Ordering::Relaxed);
    if changed {
        if over.contains_key(name) {
            log::warn!("database {name:?} holds {bytes} bytes, past its limit: its writes are refused until it holds less");
        } else {
            log::info!("database {name:?} is within its storage limit: its writes are taken");
        }
    }
}

/// Why `database` takes no writes, led by `53100`; `None` while it does.
/// One load while no database is past its limit.
#[inline]
pub fn refused_in(database: &str) -> Option<String> {
    if !ANY_OVER.load(Ordering::Relaxed) {
        return None;
    }
    let over = OVER.read().unwrap_or_else(PoisonError::into_inner);
    let (bytes, limit) = over.get(database)?;
    Some(format!(
        "53100: database \"{database}\" holds {}, past its limit of {}: its writes are refused; reads continue. \
         DELETE and then VACUUM make room for new rows, and DROP TABLE, TRUNCATE and VACUUM FULL give space back; \
         writes are taken again some seconds later",
        crate::core::write_floor::human(*bytes),
        crate::core::write_floor::human(*limit)
    ))
}

/// Whether some database is past its limit. One load.
#[inline]
pub(crate) fn any_over() -> bool {
    ANY_OVER.load(Ordering::Relaxed)
}

/// [`refused_in`] the database of the session the running task belongs to.
/// Work of the server's own, which has no session, is never refused, and
/// neither is the operator's.
#[cold]
pub(crate) fn refused_here() -> Option<String> {
    if crate::core::cancel::viewer().is_some_and(|v| v.superuser) {
        return None;
    }
    let session = crate::pgwire::current_session_cancel()?;
    let database = session.activity.lock().unwrap_or_else(PoisonError::into_inner).database.clone();
    refused_in(&database)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_are_a_reservation_and_come_back() {
        let id = (u64::MAX - 56, "");
        let first = take(&PLACES, id, "shop", Some(2)).unwrap();
        let second = take(&PLACES, id, "shop", Some(2)).unwrap();
        let refused = take(&PLACES, id, "shop", Some(2)).unwrap_err();
        assert_eq!(refused.code, "53300");
        assert_eq!(refused.message, "too many connections for database \"shop\" (its limit is 2)");
        assert!(take(&PLACES, (id.0 - 1, ""), "other", Some(1)).is_ok(), "another database has its own");
        drop(first);
        let third = take(&PLACES, id, "shop", Some(2)).unwrap();
        assert!(take(&PLACES, id, "shop", None).is_ok(), "no limit");
        drop((second, third));
        assert!(!lock(&PLACES).contains_key(&id), "nothing kept for a database nobody is in");
        assert!(take(&PLACES, id, "shop", Some(0)).is_err());
        assert!(!lock(&PLACES).contains_key(&id));
        // Many at once: never one more than there are.
        let taken: Vec<_> = std::thread::scope(|s| {
            let threads: Vec<_> = (0..16).map(|_| s.spawn(|| take(&PLACES, id, "shop", Some(5)).ok())).collect();
            threads.into_iter().filter_map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(taken.len(), 5);
    }

    /// As many places at `port` as `customer` gets, of `asked`.
    fn seats(port: Port, customer: Option<(u64, &str)>, asked: usize) -> Vec<Seat> {
        (0..asked).filter_map(|_| seat(port, customer).ok()).collect()
    }

    /// Each port's places are counted for themselves, and come back.
    #[test]
    fn a_database_has_a_share_of_a_port() {
        assert_eq!((share(500), share(4), share(1), share(0)), (375, 3, 1, 1));
        let port = Port { name: "test share", takes: 500 };
        let shop = Some((1, "shop"));
        let held = seats(port, shop, 520);
        assert_eq!(held.len(), 375);
        let refused = seat(port, shop).unwrap_err();
        assert_eq!(refused.code, "53300");
        assert_eq!(refused.message, "too many connections for database \"shop\" (its limit is 375)");
        assert!(seat(Port { name: "test share 2", takes: 500 }, shop).is_ok(), "another port has its own");
        drop(held);
        let all = AT_PORTS.lock().unwrap();
        let at = &all["test share"];
        assert_eq!((at.sessions, at.by_database.len()), (0, 0));
    }

    /// Two customers who take all they can leave places to one who holds
    /// few, and to the operator.
    #[test]
    fn a_ports_last_places_are_for_those_who_hold_few() {
        let port = Port { name: "test last", takes: 500 };
        let first = seats(port, Some((1, "a")), 520);
        let second = seats(port, Some((2, "b")), 520);
        assert_eq!((first.len(), second.len()), (375, 25));
        let third = seats(port, Some((3, "c")), 520);
        assert_eq!(third.len(), FEW as usize, "a few, past the fifth kept back");
        // Many small ones may fill what is left, but for the operator's.
        let mut small = Vec::new();
        for id in 10..60 {
            small.extend(seats(port, Some((id, "s")), 4));
        }
        assert_eq!(400 + third.len() + small.len(), 498);
        assert_eq!(seat(port, Some((99, "z"))).unwrap_err().message, "sorry, too many clients already");
        let operator = seats(port, None, 5);
        assert_eq!(operator.len(), 2);
        assert!(seat(port, None).is_err(), "the port is full");
        drop(small);
        assert!(seat(port, Some((99, "z"))).is_ok());
    }

    /// The operator's sessions fill a port as the customers' do, and are held
    /// to no share of it.
    #[test]
    fn a_small_port_still_admits() {
        for takes in 0..12usize {
            let port = Port { name: "test small", takes };
            assert!(seat(port, Some((1, "a"))).is_ok(), "{takes}");
            assert_eq!(seats(port, None, 20).len(), takes.max(1), "{takes}");
        }
        assert_eq!((open_to(500, 0), open_to(500, 5), open_to(1, 0), open_to(4, 9)), (498, 400, 1, 3));
    }

    #[test]
    fn a_port_without_a_number_takes_what_the_files_allow() {
        assert_eq!(part_of_files(0), 64);
        assert_eq!(part_of_files(1024 + 8 * 500), 500);
        assert_eq!(part_of_files(u64::MAX), 10_000);
    }

    #[test]
    fn a_database_past_its_limit_is_refused_until_it_holds_less() {
        let name = "tenant_limits_full";
        assert_eq!(refused_in(name), None);
        note(name, 100 << 20, Some(100 << 20));
        assert_eq!(refused_in(name), None, "at its limit, not past it");
        note(name, (100 << 20) + 1, Some(100 << 20));
        assert!(any_over());
        let why = refused_in(name).unwrap();
        assert!(why.starts_with("53100: database \"tenant_limits_full\" holds 100.0 MiB"), "{why}");
        assert_eq!(refused_in("tenant_limits_other"), None, "only its own");
        assert_eq!(refused_here(), None, "the server's own work has no session");
        note(name, 1, Some(100 << 20));
        assert_eq!(refused_in(name), None);
        note(name, 1 << 40, None);
        assert_eq!(refused_in(name), None, "no limit any more");
    }

    #[tokio::test]
    async fn a_session_of_a_full_database_is_told_so_and_the_operator_is_not() {
        let name = "tenant_limits_session";
        note(name, 2, Some(1));
        let registration = crate::core::cancel::register_session(*b"full");
        registration.session.activity.lock().unwrap().database = name.to_string();
        let session = registration.session.clone();
        crate::pgwire::with_session_cancel(session.clone(), async {
            assert!(crate::core::write_floor::is_low());
            assert!(crate::core::write_floor::refusal().starts_with("53100: database"));
            let operator = crate::core::cancel::Viewer { user: "root".into(), superuser: true };
            crate::core::cancel::VIEWER.scope(operator, async { assert_eq!(refused_here(), None) }).await;
        })
        .await;
        note(name, 0, None);
        crate::pgwire::with_session_cancel(session, async { assert_eq!(refused_here(), None) }).await;
    }

    /// A write that was let in is ended when its database passes the limit;
    /// a read, and another database's write, are not.
    #[tokio::test]
    async fn a_long_write_ends_when_its_database_is_full() {
        use crate::core::cancel::{CancelReason, STATEMENT_CANCEL, StatementCancel, go_on, note_adds};
        let signal = || std::sync::Arc::new(StatementCancel::new(None));
        let (write, read, other) = (signal(), signal(), signal());
        for adding in [&write, &other] {
            STATEMENT_CANCEL.scope(adding.clone(), async { note_adds() }).await;
        }
        let running = [("full", &write), ("full", &read), ("not full", &other)].map(|(d, s)| (d.to_string(), s.clone()));
        end_writes("full", &running);
        assert_eq!(write.tripped(), Some(CancelReason::StorageLimit));
        assert_eq!((read.tripped(), other.tripped()), (None, None));
        let said = STATEMENT_CANCEL.scope(write, async { go_on() }).await.unwrap_err();
        assert_eq!(crate::pgwire::sqlstate_for(&said), "53100");
        assert_eq!(crate::pgwire::sqlstate_for(&format!("could not materialise g: {said}")), "53100");
    }

    #[test]
    fn a_database_is_measured_before_it_could_have_filled_up() {
        assert_eq!(again_after(0, 1 << 40, false), FAR);
        assert_eq!(again_after(0, 1 << 30, false), NEAR);
        assert_eq!(again_after(0, 1 << 28, true), WRITING);
        assert_eq!(again_after(2, 1, true), NEAR);
        assert_eq!(again_after(0, 20 * FILL_RATE, true), Duration::from_secs(20));
    }
}
