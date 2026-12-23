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
//!   A database with no number of its own may hold three quarters of what a
//!   PostgreSQL, MySQL or SQL Server port takes ([`share`]), each port for
//!   itself, so that it cannot shut the other databases out of it. The other
//!   protocols' ports take any number, and have no such share.
//! - **Statement time** is a ceiling: [`Opened::statement_timeout_ms`] is
//!   what the session's own `statement_timeout` is held under.
//! - **Bytes** are measured in the background ([`start`]), more often the
//!   nearer a database is to its limit. A write asks one flag that is set
//!   while any database is past its own; only then is the session's looked
//!   up. Refused with `53100` are the statements the write floor refuses
//!   (`core::write_floor`): what gives space back still runs. Files do not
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

/// Those of them held by clients that came to a port with a number of
/// connections, by the database and the port's name, of the databases with
/// no number set. A gateway's do not use up a port.
static AT_PORTS: Taken = Mutex::new(BTreeMap::new());

/// A database's id and a port's name (`""` in [`PLACES`]).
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
    at_port: Option<Held>,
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

/// What a database with no number of its own may hold of a port that takes
/// `connections`: all but a quarter, and never none.
fn share(connections: usize) -> u32 {
    u32::try_from(connections - connections / 4).unwrap_or(u32::MAX).max(1)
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
    if place.of.is_some() && policy_hooks::tenancy().limits(&database.name).max_connections.is_none() {
        place.at_port = Some(take(&AT_PORTS, (database.id, port.name), &database.name, Some(share(port.takes)))?);
    }
    Ok(place)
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

/// When a database that holds `bytes` of `limit` is measured again: before
/// it could have filled what is left.
fn again_after(bytes: u64, limit: u64) -> Duration {
    if bytes > limit {
        return NEAR;
    }
    Duration::from_secs((limit - bytes) / FILL_RATE).clamp(NEAR, FAR)
}

/// Measures the databases that have a limit, for as long as the server runs.
/// Called once, on its runtime.
pub fn start(catalog: Arc<DatabaseCatalog>) {
    if !policy_hooks::installed() {
        return;
    }
    tokio::spawn(async move {
        let mut due: HashMap<u64, Instant> = HashMap::new();
        loop {
            measure(&catalog, &mut due).await;
            tokio::time::sleep(NEAR).await;
        }
    });
}

async fn measure(catalog: &Arc<DatabaseCatalog>, due: &mut HashMap<u64, Instant>) {
    let databases = catalog.all();
    due.retain(|id, _| databases.iter().any(|d| d.id == *id));
    let known: Vec<String> = OVER.read().unwrap_or_else(PoisonError::into_inner).keys().cloned().collect();
    for name in known.iter().filter(|n| !databases.iter().any(|d| d.name == **n)) {
        note(name, 0, None);
    }
    for database in databases {
        let Some(limit) = policy_hooks::tenancy().limits(&database.name).max_bytes else {
            note(&database.name, 0, None);
            due.remove(&database.id);
            continue;
        };
        // One past its limit is judged at once by a limit raised since.
        if due.get(&database.id).is_some_and(|at| Instant::now() < *at) {
            continue;
        }
        let bytes = stored_bytes(&database).await;
        note(&database.name, bytes, Some(limit));
        due.insert(database.id, Instant::now() + again_after(bytes, limit));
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

    /// Without a number of its own a database still leaves places at a port
    /// to the others, and those are counted apart from the gateway's and
    /// from another port's.
    #[test]
    fn a_database_without_a_limit_has_a_share_of_a_port() {
        assert_eq!((share(500), share(4), share(1), share(0)), (375, 3, 1, 1));
        let id = (u64::MAX - 156, "");
        let (pgwire, mysql) = ((id.0, "pgwire"), (id.0, "mysql"));
        let gateway: Vec<_> = (0..10).map(|_| take(&PLACES, id, "shop", None).unwrap()).collect();
        let direct: Vec<_> = (0..3).map(|_| take(&AT_PORTS, pgwire, "shop", Some(share(4))).unwrap()).collect();
        assert_eq!(take(&AT_PORTS, pgwire, "shop", Some(share(4))).unwrap_err().code, "53300");
        assert!(take(&AT_PORTS, mysql, "shop", Some(share(4))).is_ok(), "another port has its own");
        assert!(take(&PLACES, id, "shop", None).is_ok());
        drop(direct);
        assert!(!lock(&AT_PORTS).contains_key(&pgwire));
        assert_eq!(lock(&PLACES).get(&id), Some(&10));
        drop(gateway);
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

    #[test]
    fn a_database_is_measured_before_it_could_have_filled_up() {
        assert_eq!(again_after(0, 1 << 40), FAR);
        assert_eq!(again_after(0, 1 << 30), NEAR);
        assert_eq!(again_after(2, 1), NEAR);
        assert_eq!(again_after(0, 20 * FILL_RATE), Duration::from_secs(20));
    }
}
