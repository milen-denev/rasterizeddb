//! What every core shares, read-mostly (§4.9 G2): the map, the template
//! cache's second level, the role keys, the cancel registry, the counter
//! board and the hooks.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use rasterizeddb_router::rshard::{AuthKeys, RouteTemplate};
use rasterizeddb_router::shard_map::ShardMap;

use crate::config::Config;
use crate::counters::Board;
use crate::hooks::Hooks;

/// The cluster map. A core holds its own `Arc` and compares
/// [`MapHolder::epoch`] (one relaxed load) before each statement; only a
/// change takes the lock.
pub struct MapHolder {
    map: RwLock<Arc<ShardMap>>,
    epoch: AtomicU64,
    /// Where the highest epoch seen is persisted (R6: the gateway's only
    /// durable state), next to the map file.
    epoch_file: Option<String>,
    /// The file is written by the process that took over from this one.
    handed_over: std::sync::atomic::AtomicBool,
}

impl MapHolder {
    pub fn new(map: ShardMap, epoch_file: Option<String>) -> Result<MapHolder, String> {
        MapHolder::check(&map, epoch_file.as_deref())?;
        let h = MapHolder { epoch: AtomicU64::new(map.epoch()), map: RwLock::new(Arc::new(map)), epoch_file, handed_over: Default::default() };
        h.persist();
        Ok(h)
    }

    /// Whether a gateway may start with `map`: not when it routed with a
    /// newer one before.
    pub fn check(map: &ShardMap, epoch_file: Option<&str>) -> Result<(), String> {
        if let Some(f) = epoch_file
            && let Ok(text) = std::fs::read_to_string(f)
            && let Ok(seen) = text.trim().parse::<u64>()
            && seen > map.epoch()
        {
            return Err(format!(
                "the map is at epoch {}, but this gateway has already routed with epoch {seen} ({f}); \
                 epochs never go down: fetch a current map (map_from) or remove {f} deliberately",
                map.epoch()
            ));
        }
        Ok(())
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub fn get(&self) -> Arc<ShardMap> {
        self.map.read().map(|m| m.clone()).unwrap_or_else(|e| e.into_inner().clone())
    }

    /// A copy of the map of the caller's own, not shared with any other
    /// thread: cloning and dropping its `Arc` touches a count no other core
    /// writes. [`MapHolder::get`]'s `Arc` is every core's, and a core that
    /// clones it per statement bounces that count's cache line between
    /// cores.
    pub fn own(&self) -> Arc<ShardMap> {
        Arc::new((*self.get()).clone())
    }

    /// This thread's own copy of the current map ([`MapHolder::own`]),
    /// kept per thread and replaced when the epoch moves: one load per
    /// call otherwise, no lock. For the front ends that run outside the
    /// cores (native, KV, forwards).
    pub fn local(&self) -> Arc<ShardMap> {
        thread_local! {
            static LOCAL: std::cell::RefCell<Option<(usize, Arc<ShardMap>)>> = const { std::cell::RefCell::new(None) };
        }
        let me = self as *const MapHolder as usize;
        let epoch = self.epoch();
        LOCAL.with(|l| {
            if let Some((holder, m)) = &*l.borrow()
                && *holder == me
                && m.epoch() == epoch
            {
                return m.clone();
            }
            let m = self.own();
            *l.borrow_mut() = Some((me, m.clone()));
            m
        })
    }

    /// Installs `m` when it is of this cluster and newer. `Ok(true)` when it
    /// replaced the map.
    pub fn install(&self, m: ShardMap) -> Result<bool, String> {
        let mut cur = self.map.write().unwrap_or_else(|e| e.into_inner());
        if m.cluster_id() != cur.cluster_id() {
            return Err(format!(
                "a shard sent a map of cluster {:032x}, but this gateway serves {:032x}",
                m.cluster_id(),
                cur.cluster_id()
            ));
        }
        if m.epoch() <= cur.epoch() {
            if m.epoch() == cur.epoch() && m.digest() != cur.digest() {
                return Err(format!(
                    "two maps at epoch {} with different digests: refusing both until an operator publishes a newer one",
                    m.epoch()
                ));
            }
            return Ok(false);
        }
        let e = m.epoch();
        *cur = Arc::new(m);
        self.epoch.store(e, Ordering::Release);
        drop(cur);
        self.persist();
        Ok(true)
    }

    /// The epoch's file is another process's from here on: this one, which may
    /// hear of a new map later, must not put a lower epoch back.
    pub fn handed_over(&self) {
        self.handed_over.store(true, Ordering::SeqCst);
    }

    fn persist(&self) {
        if self.handed_over.load(Ordering::SeqCst) {
            return;
        }
        if let Some(f) = &self.epoch_file
            && let Err(e) = write_atomic(f, format!("{}\n", self.epoch()).as_bytes())
        {
            log::warn!("{f}: {e}");
        }
    }
}

/// Writes `bytes` to `path` so a crash leaves the old file or the new one,
/// never a part of either: a temporary file of this process and write
/// alone (two writers never share one), synced, renamed over `path`, and
/// the directory synced so the rename itself survives a power loss.
pub fn write_atomic(path: &str, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let tmp = format!("{path}.tmp.{}.{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed));
    let written = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
        return written;
    }
    #[cfg(unix)]
    {
        let dir = std::path::Path::new(path).parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(std::path::Path::new("."));
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// One cached route template.
#[derive(Clone, Debug)]
pub struct TemplateEntry {
    pub template: RouteTemplate,
    pub schema_epoch: u64,
    /// The database's schema generation it was looked up in
    /// ([`crate::schema`]): it is good in no other.
    pub generation: u64,
    /// The shards that read the statement the same way.
    pub seen: Arc<Mutex<Vec<u32>>>,
}

/// The template cache's shared second level: filled on a per-core miss,
/// read on the next core's miss.
pub struct SharedTemplates {
    /// `database → (shapes, parse texts)`.
    inner: Mutex<HashMap<String, (HashMap<String, TemplateEntry>, HashMap<String, TemplateEntry>)>>,
    count: AtomicUsize,
    cap: usize,
}

impl SharedTemplates {
    pub fn new(cap: usize) -> SharedTemplates {
        SharedTemplates { inner: Mutex::new(HashMap::new()), count: AtomicUsize::new(0), cap }
    }

    pub fn get(&self, database: &str, parse: bool, text: &str, min_epoch: u64, generation: u64) -> Option<TemplateEntry> {
        let g = self.inner.lock().ok()?;
        let (shapes, parses) = g.get(database)?;
        let e = if parse { parses.get(text) } else { shapes.get(text) }?;
        (e.schema_epoch >= min_epoch && e.generation == generation).then(|| e.clone())
    }

    pub fn put(&self, database: &str, parse: bool, text: &str, e: TemplateEntry) {
        let Ok(mut g) = self.inner.lock() else { return };
        if self.count.load(Ordering::Relaxed) >= self.cap {
            // Full: start over rather than track recency on a shared map.
            g.clear();
            self.count.store(0, Ordering::Relaxed);
        }
        let (shapes, parses) = g.entry(database.to_string()).or_default();
        let m = if parse { parses } else { shapes };
        if m.insert(text.to_string(), e).is_none() {
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn remove(&self, database: &str, parse: bool, text: &str) {
        let Ok(mut g) = self.inner.lock() else { return };
        if let Some((shapes, parses)) = g.get_mut(database) {
            let m = if parse { parses } else { shapes };
            if m.remove(text).is_some() {
                self.count.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

/// The compression each shard's link is wanted at, where it differs from
/// the gateway's `shard_compression` (on a dedicated shard, the customer's
/// own setting). Each core's [`crate::core::Link`] compares [`epoch`]
/// (one relaxed load) before a call, and asks its shard again
/// (`Request::Compression`) when the level it wants moved: a change takes
/// effect on every core's next call to that shard, without a reconnect.
///
/// [`epoch`]: LinkCompression::epoch
#[derive(Default)]
pub struct LinkCompression {
    /// shard → zstd level, 0 for off.
    levels: RwLock<HashMap<u32, i32>>,
    epoch: AtomicU64,
}

impl LinkCompression {
    /// Replaces every shard's setting (the store's table, read again).
    pub fn set_all(&self, levels: HashMap<u32, i32>) {
        let mut g = self.levels.write().unwrap_or_else(|e| e.into_inner());
        if *g != levels {
            *g = levels;
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Every shard's own setting.
    pub fn levels(&self) -> HashMap<u32, i32> {
        self.levels.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Shard `shard`'s own setting (0: off), if it has one.
    pub fn level(&self, shard: u32) -> Option<i32> {
        self.levels.read().unwrap_or_else(|e| e.into_inner()).get(&shard).copied()
    }

    /// Raised by every change.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// The level `shard`'s link compresses at: its own setting, else
    /// `default` (the gateway's `shard_compression`); `None` is off.
    pub fn effective(&self, shard: u32, default: Option<i32>) -> Option<i32> {
        match self.level(shard) {
            Some(0) => None,
            Some(l) => Some(l),
            None => default,
        }
    }
}

/// The most logins whose keys are kept, and the longest names of one: a
/// client may name what it likes, and must not fill the memory with it.
const MOST_KEYS: usize = 100_000;
const LONGEST_NAMES: usize = 256;

/// Role keys fetched from their shard (G9), per `(database, role)`, for a
/// login the shard does not answer (`login_keys`). Names that do not exist
/// are kept as those that do.
pub struct AuthCache {
    inner: Mutex<HashMap<(String, String), (AuthKeys, Instant)>>,
    ttl: Duration,
}

impl AuthCache {
    pub fn new(ttl: Duration) -> AuthCache {
        AuthCache { inner: Mutex::new(HashMap::new()), ttl }
    }

    pub fn get(&self, database: &str, role: &str) -> Option<AuthKeys> {
        let g = self.inner.lock().ok()?;
        let (k, at) = g.get(&(database.to_string(), role.to_string()))?;
        (at.elapsed() < self.ttl).then(|| k.clone())
    }

    pub fn put(&self, database: &str, role: &str, k: AuthKeys) {
        if let Ok(mut g) = self.inner.lock() {
            // The latest answer stands. A role epoch is a digest of the
            // role's credentials (`rshard`'s `role_epoch`), so which of two
            // is newer cannot be read from them.
            if database.len() + role.len() > LONGEST_NAMES {
                return;
            }
            let key = (database.to_string(), role.to_string());
            if g.len() >= MOST_KEYS && !g.contains_key(&key) {
                // Made-up names go first. When that frees little, all go: a
                // pass over the whole table is not for every login.
                g.retain(|_, (k, at)| k.found && at.elapsed() < self.ttl);
                if g.len() > MOST_KEYS / 2 {
                    g.clear();
                }
            }
            g.insert(key, (k, Instant::now()));
        }
    }

    pub fn forget(&self, database: &str, role: &str) {
        if let Ok(mut g) = self.inner.lock() {
            g.remove(&(database.to_string(), role.to_string()));
        }
    }

    /// Every key of `database`: it was dropped, or its name was given to
    /// another, whose roles of the same names have passwords of their own.
    pub fn forget_database(&self, database: &str) {
        if let Ok(mut g) = self.inner.lock() {
            g.retain(|(d, _), _| d != database);
        }
    }

    /// Every cached key: a role statement changed some role's credentials
    /// or attributes, and the next login of each reads them afresh.
    pub fn clear(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.clear();
        }
    }
}

/// The databases dropped (or unrouted) while this gateway ran, and when,
/// counted in changes: a session whose login began before its database's
/// drop is of the database that is gone, and ends, whoever has the name now.
/// Sessions watch the count as they watch the firewall's.
pub struct Ended {
    version: tokio::sync::watch::Sender<u64>,
    at: RwLock<HashMap<String, u64>>,
}

impl Default for Ended {
    fn default() -> Ended {
        Ended { version: tokio::sync::watch::Sender::new(0), at: RwLock::default() }
    }
}

impl Ended {
    /// The count now: what a login keeps, taken before its keys are read.
    pub fn now(&self) -> u64 {
        *self.version.borrow()
    }

    /// Every login of `database` up to now is of a database that is gone.
    pub fn end(&self, database: &str) {
        let mut at = self.at.write().unwrap_or_else(|e| e.into_inner());
        // Written before the count moves, both under the lock: a session
        // that sees the new count finds its database here.
        self.version.send_modify(|v| {
            *v += 1;
            at.insert(database.to_string(), *v);
        });
    }

    /// Whether `database` was dropped after the login that kept `since`.
    pub fn is_over(&self, database: &str, since: u64) -> bool {
        // Nothing dropped since: the names are not looked at.
        self.now() > since && self.at.read().unwrap_or_else(|e| e.into_inner()).get(database).is_some_and(|at| *at > since)
    }

    /// Moves at every drop.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.version.subscribe()
    }

    /// Until `database` is dropped after the login that kept `since`.
    pub async fn until_over(&self, database: &str, since: u64) {
        let mut rx = self.subscribe();
        while !self.is_over(database, since) {
            if rx.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }
}

/// What a session of a database that is gone is told.
pub fn ended_message(database: &str) -> String {
    format!("terminating connection: database \"{database}\" was removed or its credentials changed; reconnect")
}

/// How the native login's proof reaches its session, which rastcp opens
/// with the principal alone: by the client's address, taken once.
#[derive(Default)]
pub struct Proven {
    inner: Mutex<HashMap<std::net::SocketAddr, (Identity, Instant)>>,
}

/// Whose keys a login was proven against: the role's epoch then, and
/// [`Ended::now`] before they were read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub role_epoch: u64,
    pub since: u64,
}

impl Proven {
    pub fn keep(&self, client: std::net::SocketAddr, who: Identity) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // Left by a client that went between its proof and its session.
        if g.len() > 1024 {
            g.retain(|_, (_, at)| at.elapsed() < Duration::from_secs(60));
        }
        g.insert(client, (who, Instant::now()));
    }

    pub fn take(&self, client: std::net::SocketAddr) -> Option<Identity> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).remove(&client).map(|(who, _)| who)
    }
}

/// The connections that have not logged in yet, in all and by address.
/// They are counted apart from the sessions, so a flood of connections that
/// never log in keeps out other logins at most, and never a customer who
/// is logged in. Nor does it keep those out for long: some places are for
/// addresses with few unfinished logins alone, and when all are taken the
/// login that has kept the gateway waiting and is oldest makes room for one
/// from such an address.
#[derive(Default)]
pub struct Logins {
    all: AtomicUsize,
    /// Those of them at the native port, which are not in `Shared::sessions`.
    pub(crate) native: AtomicUsize,
    unfinished: Mutex<Unfinished>,
}

#[derive(Default)]
struct Unfinished {
    by_address: HashMap<std::net::IpAddr, usize>,
    /// In the order they came.
    places: std::collections::BTreeMap<u64, Unanswered>,
    /// The places at the native port, by client: its login knows no more.
    by_client: HashMap<std::net::SocketAddr, u64>,
    next: u64,
}

struct Unanswered {
    address: Option<std::net::IpAddr>,
    /// The gateway waits for its client, not the client for the gateway.
    silent: bool,
    end: Arc<tokio::sync::Notify>,
    client: Option<std::net::SocketAddr>,
}

impl Unfinished {
    fn remove(&mut self, id: u64) -> Option<Unanswered> {
        let gone = self.places.remove(&id)?;
        if let Some(client) = gone.client
            && self.by_client.get(&client) == Some(&id)
        {
            self.by_client.remove(&client);
        }
        if let Some(a) = gone.address
            && let Some(n) = self.by_address.get_mut(&a)
        {
            *n -= 1;
            if *n == 0 {
                self.by_address.remove(&a);
            }
        }
        Some(gone)
    }
}

/// An address with fewer unfinished logins than this has few. A pool that
/// starts seldom has more of them at one time.
const FEW_LOGINS: usize = 16;

/// A connection's place among them ([`Logins::enter`]), given back when
/// dropped: at the end of the login, or of the connection.
pub struct LoggingIn {
    of: Arc<Shared>,
    id: u64,
    end: Arc<tokio::sync::Notify>,
}

impl Logins {
    pub fn count(&self) -> usize {
        self.all.load(Ordering::Acquire)
    }

    /// Those that `Shared::sessions` counts too: what `max_sessions`, which is
    /// for who is logged in, is raised by.
    pub fn among_sessions(&self) -> usize {
        self.count().saturating_sub(self.native.load(Ordering::Acquire))
    }

    /// An address as it is counted: an IPv6 client owns a /64 of them.
    pub(crate) fn counted(ip: std::net::IpAddr) -> std::net::IpAddr {
        match ip {
            std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => v4.into(),
                None => std::net::Ipv6Addr::from(u128::from(v6) & (u128::MAX << 64)).into(),
            },
            v4 => v4,
        }
    }

    /// A place, or `None` when the address's (`max_logins_per_address`) are
    /// taken, or all that it may have (`max_logins`, `max_logins_kept`) and
    /// no login is silent that could make room.
    pub fn enter(shared: &Arc<Shared>, ip: Option<std::net::IpAddr>) -> Option<LoggingIn> {
        let (max, each) = (shared.cfg.max_logins, shared.cfg.max_logins_per_address);
        let address = ip.map(Self::counted);
        let logins = &shared.logins;
        let mut g = logins.unfinished.lock().unwrap_or_else(|e| e.into_inner());
        let own = address.and_then(|a| g.by_address.get(&a).copied()).unwrap_or(0);
        if each > 0 && own >= each {
            return None;
        }
        if max > 0 {
            let few = own < FEW_LOGINS;
            if !few && g.places.len() >= max - shared.cfg.max_logins_kept.min(max / 2) {
                return None;
            }
            if g.places.len() >= max {
                let oldest = g.places.iter().find(|(_, p)| p.silent).map(|(id, _)| *id)?;
                if let Some(gone) = g.remove(oldest) {
                    gone.end.notify_one();
                }
            }
        }
        let id = g.next;
        g.next += 1;
        if let Some(a) = address {
            *g.by_address.entry(a).or_default() += 1;
        }
        let end: Arc<tokio::sync::Notify> = Arc::default();
        g.places.insert(id, Unanswered { address, silent: false, end: end.clone(), client: None });
        logins.all.store(g.places.len(), Ordering::Release);
        Some(LoggingIn { of: shared.clone(), id, end })
    }
}

impl Logins {
    /// Whether the gateway waits for the native `client` from now on, and not
    /// the client for the gateway.
    #[cfg(feature = "native")]
    pub(crate) fn set_silent(&self, client: std::net::SocketAddr, silent: bool) {
        let mut g = self.unfinished.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = g.by_client.get(&client).copied()
            && let Some(p) = g.places.get_mut(&id)
        {
            p.silent = silent;
        }
    }
}

impl LoggingIn {
    /// The place is `client`'s, which [`Logins::set_silent`] finds it by.
    #[cfg(feature = "native")]
    pub(crate) fn is_of(&self, client: std::net::SocketAddr) {
        let mut g = self.of.logins.unfinished.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = g.places.get_mut(&self.id) {
            p.client = Some(client);
            g.by_client.insert(client, self.id);
        }
    }

    /// Until the answer is dropped, the gateway waits for this client.
    pub(crate) fn silent(&self) -> Silent<'_> {
        self.set_silent(true);
        Silent(self)
    }

    pub(crate) fn set_silent(&self, silent: bool) {
        let mut g = self.of.logins.unfinished.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = g.places.get_mut(&self.id) {
            p.silent = silent;
        }
    }

    /// Returns when its place was given to another login.
    pub(crate) async fn ended(&self) {
        self.end.notified().await
    }
}

/// [`LoggingIn::silent`].
pub(crate) struct Silent<'a>(&'a LoggingIn);

impl Drop for Silent<'_> {
    fn drop(&mut self) {
        self.0.set_silent(false);
    }
}

impl Drop for LoggingIn {
    fn drop(&mut self) {
        let logins = &self.of.logins;
        let mut g = logins.unfinished.lock().unwrap_or_else(|e| e.into_inner());
        g.remove(self.id);
        logins.all.store(g.places.len(), Ordering::Release);
    }
}

/// The virtual sessions a client session has open, by shard, for its
/// CancelRequest.
pub type CancelTargets = Arc<Mutex<Vec<(u32, u64)>>>;

/// The gateway's own BackendKeyData `(pid, secret)` → the backends to cancel.
#[derive(Default)]
pub struct CancelRegistry {
    inner: Mutex<HashMap<(i32, i32), CancelTargets>>,
}

impl CancelRegistry {
    pub fn register(&self, key: (i32, i32)) -> CancelTargets {
        let t: CancelTargets = Arc::new(Mutex::new(Vec::new()));
        if let Ok(mut g) = self.inner.lock() {
            g.insert(key, t.clone());
        }
        t
    }

    pub fn remove(&self, key: (i32, i32)) {
        if let Ok(mut g) = self.inner.lock() {
            g.remove(&key);
        }
    }

    pub fn targets(&self, key: (i32, i32)) -> Vec<(u32, u64)> {
        let t = self.inner.lock().ok().and_then(|g| g.get(&key).cloned());
        t.and_then(|t| t.lock().ok().map(|v| v.clone())).unwrap_or_default()
    }
}

/// Client-facing TLS, when configured.
#[cfg(feature = "tls")]
pub struct ClientTls {
    /// Takes the certificate from `cert` at each handshake.
    pub acceptor: tokio_rustls::TlsAcceptor,
    /// The certificate in use, replaced when its files are renewed; the
    /// native front end serves the same one.
    pub cert: Arc<rastcp::tls::ReloadingCert>,
}

/// Shards held for a planned restart (`shard_hold`): work that would
/// start on a held shard waits, and work already running is counted so
/// the operator can wait for it to end before stopping the shard.
///
/// A session counts itself busy **before** it looks at the hold, and a
/// hold is set before the count is read: one of the two always sees the
/// other, so a count of zero under a hold means nothing of this gateway
/// runs on the shard and nothing will start.
pub struct Holds {
    /// Holds in force: the one load a statement pays when there are none.
    active: AtomicUsize,
    held: Mutex<HashMap<u32, Hold>>,
    /// Tells one hold of a shard from the next.
    next: AtomicU64,
    /// Raised when a hold begins or ends.
    version: tokio::sync::watch::Sender<u64>,
    /// Sessions running a statement or a transaction, by the shard they
    /// are locked to (`None`: routed by statement, so any shard).
    busy: Mutex<HashMap<Option<u32>, Arc<AtomicUsize>>>,
    waiting: AtomicUsize,
    /// What each session runs, where holds are counted (`shard_hold`).
    works: Arc<Mutex<HashMap<u64, Arc<Work>>>>,
    /// Raised when the operator ends what runs on a shard ([`Holds::end`]).
    ends: tokio::sync::watch::Sender<u64>,
}

struct Hold {
    until: Instant,
    id: u64,
    /// The run of the shard it was placed on, when it ends with the next
    /// (`until_restarted`).
    run: Option<u64>,
}

/// What one session has running or open: whose it is, and since when. The
/// session's own, written as it starts and ends work; read only for a hold.
pub struct Work {
    database: String,
    role: String,
    /// As in [`Holds::counter`].
    key: Option<u32>,
    /// When its work began, in microseconds of this process ([`now_micros`]);
    /// 0 while it has none.
    began: AtomicU64,
    /// The `began` of the work the operator ended.
    ended: AtomicU64,
    /// Where the session runs, to stop a statement there.
    targets: Option<CancelTargets>,
}

/// Microseconds since this process first asked, never 0.
fn now_micros() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_micros() as u64 + 1
}

impl Work {
    pub fn start(&self) {
        if self.began.load(Ordering::Relaxed) == 0 {
            self.began.store(now_micros(), Ordering::Release);
        }
    }

    pub fn stop(&self) {
        self.began.store(0, Ordering::Release);
    }

    /// Whether the operator ended what it is doing now; work that began
    /// later is another's.
    pub fn is_ended(&self) -> bool {
        let began = self.began.load(Ordering::Acquire);
        began != 0 && self.ended.load(Ordering::Acquire) == began
    }

    /// The shard sessions it runs on, by shard and backend key.
    pub fn targets(&self) -> Vec<(u32, u64)> {
        self.targets.as_ref().and_then(|t| t.lock().ok().map(|v| v.clone())).unwrap_or_default()
    }

    /// `{database, role, ms}`'s parts, `None` while it has no work.
    fn running(&self, now: u64) -> Option<Running> {
        let began = self.began.load(Ordering::Acquire);
        (began != 0).then(|| Running { database: self.database.clone(), role: self.role.clone(), ms: now.saturating_sub(began) / 1000 })
    }
}

/// A session's work a hold waits for, as its status shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Running {
    pub database: String,
    pub role: String,
    pub ms: u64,
}

/// A session's [`Work`], known to [`Holds`] while this lives.
pub struct Working {
    work: Arc<Work>,
    id: u64,
    all: Arc<Mutex<HashMap<u64, Arc<Work>>>>,
}

impl std::ops::Deref for Working {
    type Target = Work;
    fn deref(&self) -> &Work {
        &self.work
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.all.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.id);
    }
}

/// What a session says when the operator ended its work ([`Holds::end`]).
pub const ENDED_FOR_RESTART: &str = "terminating connection: the operator is restarting this database's server and ended the transaction that was open; reconnect";

impl Default for Holds {
    fn default() -> Holds {
        Holds {
            active: AtomicUsize::new(0),
            held: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            version: tokio::sync::watch::Sender::new(0),
            busy: Mutex::new(HashMap::new()),
            waiting: AtomicUsize::new(0),
            works: Default::default(),
            ends: tokio::sync::watch::Sender::new(0),
        }
    }
}

impl Holds {
    /// The longest a hold lasts, whatever is asked: a shard whose restart
    /// went wrong must not hold its clients for ever.
    pub const MAX: Duration = Duration::from_secs(120);

    /// The counter of the sessions locked to `key`.
    pub fn counter(&self, key: Option<u32>) -> Arc<AtomicUsize> {
        self.busy.lock().unwrap().entry(key).or_default().clone()
    }

    /// Holds `shard` for `time` from now (a second hold replaces the first).
    /// Returns the hold's number, for [`Self::until_restarted`].
    pub fn hold(&self, shard: u32, time: Duration) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut held = self.held.lock().unwrap();
        held.insert(shard, Hold { until: Instant::now() + time.min(Self::MAX), id, run: None });
        self.active.store(held.len(), Ordering::SeqCst);
        drop(held);
        self.version.send_modify(|v| *v += 1);
        id
    }

    /// The holds in force, and how long each still lasts.
    pub fn left(&self) -> Vec<(u32, Duration)> {
        let now = Instant::now();
        let held = self.held.lock().unwrap();
        held.iter().filter(|(_, h)| h.until > now).map(|(s, h)| (*s, h.until - now)).collect()
    }

    /// The holds of another process ([`Self::left`]) are this one's: exactly
    /// these shards are held, for as long.
    pub fn mirror(&self, holds: &[(u32, Duration)]) {
        let now = Instant::now();
        let changed = {
            let mut held = self.held.lock().unwrap();
            let before = held.len();
            held.retain(|s, _| holds.iter().any(|(x, _)| x == s));
            let mut changed = held.len() != before;
            for (shard, time) in holds {
                let until = now + (*time).min(Self::MAX);
                match held.get_mut(shard) {
                    Some(h) => h.until = until,
                    None => {
                        let id = self.next.fetch_add(1, Ordering::Relaxed);
                        held.insert(*shard, Hold { until, id, run: None });
                        changed = true;
                    }
                }
            }
            self.active.store(held.len(), Ordering::SeqCst);
            changed
        };
        if changed {
            self.version.send_modify(|v| *v += 1);
        }
    }

    /// The hold of `shard` in force lasts for `time` from now at least;
    /// `false` when there is none, and none is made: one that ended must not
    /// stop the shard's clients again.
    pub fn renew(&self, shard: u32, time: Duration) -> bool {
        let now = Instant::now();
        match self.held.lock().unwrap().get_mut(&shard) {
            Some(h) if h.until > now => {
                h.until = h.until.max(now + time.min(Self::MAX));
                true
            }
            _ => false,
        }
    }

    /// The hold `id` of `shard` ends when another run of it than `run`
    /// answers ([`Self::restarted`]).
    pub fn until_restarted(&self, shard: u32, id: u64, run: u64) {
        if let Some(h) = self.held.lock().unwrap().get_mut(&shard)
            && h.id == id
        {
            h.run = Some(run);
        }
    }

    /// Whether the hold of `shard` in force ends by itself with its restart.
    pub fn ends_with_restart(&self, shard: u32) -> bool {
        self.until(Some(shard)).is_some() && self.held.lock().unwrap().get(&shard).is_some_and(|h| h.run.is_some())
    }

    /// Whether the hold `id` of `shard` is the one in force.
    pub fn in_force(&self, shard: u32, id: u64) -> bool {
        self.until(Some(shard)).is_some() && self.held.lock().unwrap().get(&shard).is_some_and(|h| h.id == id)
    }

    /// `run` of `shard` answered: ends the hold `id` when it was placed on
    /// another run. Whether it did.
    pub fn restarted(&self, shard: u32, id: u64, run: u64) -> bool {
        {
            let mut held = self.held.lock().unwrap();
            if !held.get(&shard).is_some_and(|h| h.id == id && h.run.is_some_and(|r| r != run)) {
                return false;
            }
            held.remove(&shard);
            self.active.store(held.len(), Ordering::SeqCst);
        }
        self.version.send_modify(|v| *v += 1);
        true
    }

    /// For [`Self::resting`].
    pub fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.version.subscribe()
    }

    /// Waits until a shard is held on which nothing of this gateway runs,
    /// and names each such shard; every 20 ms while there is one. Waits
    /// without waking while no shard is held.
    pub async fn resting(&self, changes: &mut tokio::sync::watch::Receiver<u64>) -> Vec<u32> {
        loop {
            changes.borrow_and_update();
            if self.until(None).is_none() {
                if changes.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
                continue;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            let held: Vec<u32> = self.held.lock().unwrap().keys().copied().collect();
            let resting: Vec<u32> = held.into_iter().filter(|s| matches!(self.status(*s), (Some(_), 0, _))).collect();
            if !resting.is_empty() {
                return resting;
            }
        }
    }

    /// A session of `database` as `role`, locked to `key`: what it runs is
    /// shown to a hold, and can be ended.
    pub fn work(&self, database: &str, role: &str, key: Option<u32>, targets: Option<CancelTargets>) -> Working {
        let work = Arc::new(Work {
            database: database.to_string(),
            role: role.to_string(),
            key,
            began: AtomicU64::new(0),
            ended: AtomicU64::new(0),
            targets,
        });
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.works.lock().unwrap_or_else(|e| e.into_inner()).insert(id, work.clone());
        Working { work, id, all: self.works.clone() }
    }

    fn works_on(&self, shard: u32) -> Vec<Arc<Work>> {
        let works = self.works.lock().unwrap_or_else(|e| e.into_inner());
        works.values().filter(|w| w.key.is_none_or(|k| k == shard)).cloned().collect()
    }

    /// What runs or is open on `shard`, the `most` oldest first.
    pub fn oldest(&self, shard: u32, most: usize) -> Vec<Running> {
        let now = now_micros();
        let mut all: Vec<Running> = self.works_on(shard).iter().filter_map(|w| w.running(now)).collect();
        all.sort_by(|a, b| b.ms.cmp(&a.ms));
        all.truncate(most);
        all
    }

    /// Ends what has run on `shard` for `older_than` or longer: its sessions
    /// are told so and end. The caller stops their statements on the shard.
    pub fn end(&self, shard: u32, older_than: Duration) -> Vec<(Running, Arc<Work>)> {
        let now = now_micros();
        let mut out = Vec::new();
        for w in self.works_on(shard) {
            let began = w.began.load(Ordering::Acquire);
            if began == 0 || now.saturating_sub(began) < older_than.as_micros() as u64 {
                continue;
            }
            w.ended.store(began, Ordering::Release);
            let running = Running { database: w.database.clone(), role: w.role.clone(), ms: now.saturating_sub(began) / 1000 };
            out.push((running, w));
        }
        if !out.is_empty() {
            self.ends.send_modify(|v| *v += 1);
        }
        out
    }

    /// Raised at each [`Self::end`].
    pub fn ends(&self) -> tokio::sync::watch::Receiver<u64> {
        self.ends.subscribe()
    }

    /// Ends the hold of `shard`; whether there was one.
    pub fn release(&self, shard: u32) -> bool {
        let mut held = self.held.lock().unwrap();
        let was = held.remove(&shard).is_some_and(|h| h.until > Instant::now());
        self.active.store(held.len(), Ordering::SeqCst);
        drop(held);
        self.version.send_modify(|v| *v += 1);
        was
    }

    /// When the hold that stops a session locked to `key` ends, if one is
    /// in force. Holds past their time are dropped here.
    pub fn until(&self, key: Option<u32>) -> Option<Instant> {
        if self.active.load(Ordering::SeqCst) == 0 {
            return None;
        }
        let mut held = self.held.lock().unwrap();
        let now = Instant::now();
        held.retain(|_, h| h.until > now);
        self.active.store(held.len(), Ordering::SeqCst);
        match key {
            Some(shard) => held.get(&shard).map(|h| h.until),
            None => held.values().map(|h| h.until).max(),
        }
    }

    /// Waits while a hold stops `key`. Returns at once when none does.
    pub async fn pass(&self, key: Option<u32>) {
        let mut counted = false;
        let mut changes = self.version.subscribe();
        while let Some(until) = self.until(key) {
            if !counted {
                counted = true;
                self.waiting.fetch_add(1, Ordering::AcqRel);
            }
            let _ = tokio::time::timeout(until.saturating_duration_since(Instant::now()), changes.changed()).await;
        }
        if counted {
            self.waiting.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Counts the caller busy on `key`, after any hold that stops it has
    /// ended: the gate every front end passes work that starts through.
    /// The count is given back when the guard drops.
    pub async fn enter(&self, key: Option<u32>) -> Busy {
        let counter = self.counter(key);
        loop {
            counter.fetch_add(1, Ordering::SeqCst);
            if self.until(key).is_none() {
                return Busy(counter);
            }
            counter.fetch_sub(1, Ordering::SeqCst);
            self.pass(key).await;
        }
    }

    /// `(time left, sessions busy on it, statements waiting)` for `shard`.
    pub fn status(&self, shard: u32) -> (Option<Duration>, usize, usize) {
        let left = self.until(Some(shard)).map(|u| u.saturating_duration_since(Instant::now()));
        let busy = self.busy.lock().unwrap().iter().filter(|(k, _)| k.is_none() || **k == Some(shard)).map(|(_, c)| c.load(Ordering::SeqCst)).sum();
        (left, busy, self.waiting.load(Ordering::Acquire))
    }
}

/// One unit of work counted busy on a shard ([`Holds::enter`]).
pub struct Busy(Arc<AtomicUsize>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct Shared {
    pub holds: Holds,
    pub cfg: Config,
    pub map: MapHolder,
    pub templates: SharedTemplates,
    pub auth: AuthCache,
    pub cancels: CancelRegistry,
    pub board: Board,
    pub hooks: Hooks,
    /// The highest cluster schema epoch any shard reported: templates of an
    /// older one are dropped on lookup.
    pub schema_epoch: AtomicU64,
    /// Each database's schema versions, by shard.
    pub schemas: crate::schema::Schemas,
    /// Idle sessions close and nothing waits for a shard any more
    /// ([`crate::drain`] has the steps before and after).
    pub draining: AtomicBool,
    pub drain: crate::drain::Drain,
    pub sessions: AtomicUsize,
    /// Large client messages and batches in memory now (`large_message_memory`).
    pub large: Arc<crate::pg::LargeMemory>,
    /// Transactions open under a global id (`rdb.global_txn`): the only
    /// ones the deadlock detector can follow, so it asks the shards
    /// nothing while there are none.
    pub tagged_txns: AtomicUsize,
    /// This process's own: what a proven password is remembered under.
    pub secret: [u8; 32],
    /// Keys the stand-in SCRAM salts of unknown roles: the same on every
    /// gateway of the cluster (`scram::salt_secret`).
    pub salt_secret: [u8; 32],
    /// The databases dropped since the start.
    pub ended: Ended,
    pub proven: Proven,
    pub logins: Logins,
    /// The sessions of the native front end.
    #[cfg(feature = "native")]
    pub native_port: Arc<crate::limits::Port>,
    #[cfg(feature = "tls")]
    pub tls: Option<ClientTls>,
}

impl Shared {
    /// The home shard: configured, or the lowest id in the map.
    pub fn home(&self, map: &ShardMap) -> u32 {
        self.cfg.home_shard.unwrap_or_else(|| map.shards().first().map_or(0, |s| s.id))
    }

    /// `database` was dropped, or lost its route: every session of it here
    /// ends, its pooled shard sessions are not handed out again, and its
    /// roles' keys are read afresh. The name may be another customer's next.
    pub fn end_database(&self, database: &str) {
        // The keys first, and again after: a login that read them in
        // between began before the count moved, so it ends.
        self.auth.forget_database(database);
        self.ended.end(database);
        self.auth.forget_database(database);
        #[cfg(feature = "config_api")]
        self.drain.elsewhere.database_ended(database);
    }

    /// Before a session of `database` is counted: when only the sessions left
    /// on the process this one took over from ([`crate::linger`]) keep it out,
    /// they are counted again first. One of them may just have been closed by
    /// the client that now connects.
    pub async fn count_elsewhere(&self, database: &str) {
        #[cfg(feature = "config_api")]
        if self.hooks.limits.of(database).is_full_with_others() {
            let _ = Box::pin(crate::linger::ask(self, crate::linger::Ask::default(), Duration::from_secs(1))).await;
        }
        #[cfg(not(feature = "config_api"))]
        let _ = database;
    }

    /// Whether a login's keys are checked again when it opens a session on a
    /// shard: on a gateway that serves many owners' databases (its logins
    /// are routed), where a name can pass from one to another.
    pub fn checks_identity(&self) -> bool {
        self.cfg.user_routing != crate::config::UserRoutingMode::Off && self.cfg.auth == crate::config::AuthMode::Scram
    }

    pub fn note_schema_epoch(&self, e: u64) {
        self.schema_epoch.fetch_max(e, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn write_atomic_replaces_whole_and_leaves_no_temporary() {
        let dir = std::env::temp_dir().join(format!("rdb-gw-write-atomic-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cluster.map");
        let p = path.to_str().unwrap();
        super::write_atomic(p, b"epoch 1\n").unwrap();
        super::write_atomic(p, b"epoch 2\n").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"epoch 2\n");
        let left: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left, vec![std::ffi::OsString::from("cluster.map")], "no temporary left behind");
        // A write that cannot happen leaves the file as it was.
        assert!(super::write_atomic(dir.join("missing/x").to_str().unwrap(), b"y").is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"epoch 2\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[cfg(test)]
mod hold_tests {
    use super::*;

    #[tokio::test]
    async fn a_hold_stops_its_shard_until_released_or_over() {
        let h = Holds::default();
        assert!(h.until(Some(1)).is_none() && h.until(None).is_none());
        h.hold(1, Duration::from_secs(30));
        // Its own sessions and those routed by statement wait; another
        // shard's do not.
        assert!(h.until(Some(1)).is_some() && h.until(None).is_some() && h.until(Some(2)).is_none());
        let busy = h.counter(Some(1));
        busy.fetch_add(1, Ordering::SeqCst);
        // Work that starts on another shard is counted at once, and given
        // back when it ends.
        let other = tokio::time::timeout(Duration::from_secs(1), h.enter(Some(7))).await.expect("not held");
        assert_eq!(h.status(7).1, 1);
        drop(other);
        assert_eq!(h.status(7).1, 0);
        h.counter(Some(2)).fetch_add(5, Ordering::SeqCst);
        h.counter(None).fetch_add(2, Ordering::SeqCst);
        let (left, n, waiting) = h.status(1);
        assert!(left.is_some_and(|d| d > Duration::from_secs(28)));
        assert_eq!((n, waiting), (3, 0));
        // A waiter is let through by the release, not before.
        let h = Arc::new(h);
        let h2 = h.clone();
        let waiter = tokio::spawn(async move { h2.pass(Some(1)).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());
        assert_eq!(h.status(1).2, 1);
        assert!(h.release(1));
        tokio::time::timeout(Duration::from_secs(2), waiter).await.expect("released").unwrap();
        assert_eq!(h.status(1), (None, 3, 0));
        assert!(!h.release(1));
        // A hold ends by itself, and is never longer than MAX.
        h.hold(1, Duration::from_millis(40));
        let started = Instant::now();
        h.pass(Some(1)).await;
        assert!(started.elapsed() >= Duration::from_millis(35) && h.until(Some(1)).is_none());
        h.hold(1, Duration::from_secs(100_000));
        assert!(h.status(1).0.unwrap() <= Holds::MAX);
    }

    #[test]
    fn another_processes_holds_are_followed() {
        let (new, old) = (Holds::default(), Holds::default());
        new.hold(1, Duration::from_secs(30));
        new.hold(2, Duration::from_secs(5));
        old.hold(9, Duration::from_secs(30));
        let mut changes = old.changes();
        old.mirror(&new.left());
        assert!(changes.has_changed().unwrap());
        assert!(old.until(Some(1)).is_some() && old.until(Some(2)).is_some() && old.until(Some(9)).is_none());
        changes.borrow_and_update();
        // The same again, and one shorter: nobody is woken for it.
        old.mirror(&[(1, Duration::from_secs(1)), (2, Duration::from_secs(5))]);
        assert!(!changes.has_changed().unwrap());
        assert!(old.status(1).0.unwrap() <= Duration::from_secs(1));
        new.release(1);
        new.release(2);
        old.mirror(&new.left());
        assert!(changes.has_changed().unwrap() && old.until(None).is_none());
    }

    #[test]
    fn a_renewal_extends_a_hold_and_never_places_one() {
        let h = Holds::default();
        assert!(!h.renew(1, Duration::from_secs(30)) && h.until(Some(1)).is_none());
        h.hold(1, Duration::from_secs(5));
        assert!(h.renew(1, Duration::from_secs(60)));
        assert!(h.status(1).0.unwrap() > Duration::from_secs(50));
        assert!(h.renew(1, Duration::from_secs(1)));
        assert!(h.status(1).0.unwrap() > Duration::from_secs(50), "never shorter");
        h.release(1);
        assert!(!h.renew(1, Duration::from_secs(30)) && h.until(Some(1)).is_none());
        h.hold(1, Duration::ZERO);
        assert!(!h.renew(1, Duration::from_secs(30)), "one that is over is not in force");
    }

    #[test]
    fn a_hold_ends_with_another_run_of_its_shard_and_no_other_way() {
        let h = Holds::default();
        let plain = h.hold(1, Duration::from_secs(30));
        assert!(!h.restarted(1, plain, 9), "not asked for");
        let first = h.hold(1, Duration::from_secs(30));
        h.until_restarted(1, first, 7);
        assert!(h.ends_with_restart(1) && h.in_force(1, first) && !h.in_force(1, plain));
        assert!(!h.restarted(1, first, 7), "the same run: a connection lost, no restart");
        assert!(h.until(Some(1)).is_some());
        let second = h.hold(1, Duration::from_secs(30));
        assert!(!h.restarted(1, first, 8), "the hold before this one");
        h.until_restarted(1, second, 7);
        assert!(h.restarted(1, second, 8));
        assert!(h.until(Some(1)).is_none());
    }

    #[test]
    fn what_runs_is_shown_oldest_first_and_only_what_was_ended_is() {
        let h = Holds::default();
        let (a, b, c) = (h.work("shop", "ana", Some(1), None), h.work("shop", "bo", None, None), h.work("other", "cy", Some(2), None));
        assert!(h.oldest(1, 10).is_empty(), "nothing runs");
        a.start();
        std::thread::sleep(Duration::from_millis(30));
        b.start();
        c.start();
        let roles = |shard| h.oldest(shard, 10).into_iter().map(|r| r.role).collect::<Vec<_>>();
        assert_eq!(roles(1), ["ana", "bo"], "its own, and one routed by statement");
        assert_eq!(h.oldest(1, 1).len(), 1);
        let ended = h.end(1, Duration::from_millis(20));
        assert_eq!(ended.len(), 1);
        assert!(a.is_ended() && !b.is_ended() && !c.is_ended());
        // What the session does next is not what was ended.
        a.stop();
        assert!(!a.is_ended());
        std::thread::sleep(Duration::from_millis(1));
        a.start();
        assert!(!a.is_ended());
        drop((a, b));
        assert!(roles(1).is_empty(), "a session that left is forgotten");
        assert_eq!(roles(2), ["cy"]);
    }

    #[tokio::test]
    async fn a_held_shard_rests_once_nothing_runs_on_it() {
        let h = Holds::default();
        let mut changes = h.changes();
        let soon = Duration::from_millis(100);
        assert!(tokio::time::timeout(soon, h.resting(&mut changes)).await.is_err(), "nothing is held");
        let busy = h.enter(Some(1)).await;
        h.hold(1, Duration::from_secs(30));
        assert!(tokio::time::timeout(soon, h.resting(&mut changes)).await.is_err(), "something runs");
        drop(busy);
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), h.resting(&mut changes)).await.expect("it rests"), [1]);
    }
}

#[cfg(test)]
mod ended_tests {
    use super::*;
    use crate::config::Config;

    fn keys(role_epoch: u64) -> AuthKeys {
        AuthKeys { role_epoch, found: true, can_login: true, iterations: 4096, salt: vec![1; 16], stored_key: [0; 32], server_key: [0; 32] }
    }

    #[test]
    fn a_dropped_database_ends_the_logins_before_it_and_no_others() {
        let s = crate::probe_shared(Config::default());
        s.auth.put("shop", "ana", keys(9));
        s.auth.put("other", "ana", keys(9));
        let before = s.ended.now();
        s.end_database("shop");
        assert!(s.ended.is_over("shop", before) && !s.ended.is_over("other", before));
        assert!(s.auth.get("shop", "ana").is_none(), "its keys are read afresh");
        assert!(s.auth.get("other", "ana").is_some());
        // The name's next owner logs in after the drop.
        let after = s.ended.now();
        assert!(!s.ended.is_over("shop", after));
        s.end_database("other");
        assert!(!s.ended.is_over("shop", after), "another database's drop");
    }

    #[test]
    fn a_re_created_roles_keys_replace_the_cached_ones_whatever_their_epoch() {
        let c = AuthCache::new(Duration::from_secs(60));
        c.put("shop", "ana", keys(u64::MAX));
        c.put("shop", "ana", keys(1));
        assert_eq!(c.get("shop", "ana").unwrap().role_epoch, 1);
    }

    #[test]
    fn made_up_names_neither_fill_the_kept_keys_nor_push_out_a_roles() {
        let c = AuthCache::new(Duration::from_secs(600));
        c.put("shop", "ana", keys(1));
        let none = AuthKeys { found: false, can_login: false, ..keys(0) };
        for i in 0..MOST_KEYS + 10 {
            c.put("made_up", &format!("r{i}"), none.clone());
        }
        assert!(c.inner.lock().unwrap().len() <= MOST_KEYS);
        assert_eq!(c.get("shop", "ana").map(|k| k.role_epoch), Some(1), "a role that is there stays");
        c.put("shop", &"r".repeat(LONGEST_NAMES), none);
        assert!(c.get("shop", &"r".repeat(LONGEST_NAMES)).is_none(), "nor a long name");
    }

    #[test]
    fn logins_are_bounded_in_all_and_by_address() {
        let mut cfg = Config::default();
        (cfg.max_logins, cfg.max_logins_per_address) = (3, 2);
        let s = Arc::new(crate::probe_shared(cfg));
        let ip = |t: &str| Some(t.parse::<std::net::IpAddr>().unwrap());
        let a = Logins::enter(&s, ip("192.0.2.1")).unwrap();
        let b = Logins::enter(&s, ip("::ffff:192.0.2.1")).unwrap();
        assert!(Logins::enter(&s, ip("192.0.2.1")).is_none(), "two of one address");
        let c = Logins::enter(&s, ip("2001:db8::1")).unwrap();
        assert!(Logins::enter(&s, ip("192.0.2.9")).is_none(), "three in all");
        assert_eq!(s.logins.count(), 3, "a refused one is not counted");
        drop((a, c));
        let _d = Logins::enter(&s, ip("2001:db8::2")).unwrap();
        let _e = Logins::enter(&s, ip("192.0.2.1")).unwrap();
        drop(b);
        assert_eq!(s.logins.count(), 2);
        assert!(!s.logins.unfinished.lock().unwrap().by_address.is_empty());
        drop((_d, _e));
        assert!(s.logins.unfinished.lock().unwrap().by_address.is_empty(), "nothing is kept of an address that left");
    }

    /// A native login that waits for its shard makes room for nobody.
    #[cfg(feature = "native")]
    #[tokio::test]
    async fn a_native_login_the_gateway_works_on_keeps_its_place() {
        let mut cfg = crate::config::Config::default();
        (cfg.max_logins, cfg.max_logins_kept, cfg.max_logins_per_address) = (2, 0, 0);
        let s = Arc::new(crate::probe_shared(cfg));
        let client = |n: u8| std::net::SocketAddr::from(([198, 51, 100, n], 4000));
        let native = |n: u8| {
            let place = Logins::enter(&s, Some(client(n).ip())).expect("there is a place");
            place.set_silent(true);
            place.is_of(client(n));
            place
        };
        let (first, second) = (native(1), native(2));
        s.logins.set_silent(client(1), false);
        let third = native(3);
        tokio::time::timeout(Duration::from_secs(1), second.ended()).await.expect("the one that is waited for makes room");
        assert!(tokio::time::timeout(Duration::from_millis(50), first.ended()).await.is_err());
        // Waited for again, it is the oldest.
        s.logins.set_silent(client(1), true);
        let fourth = native(4);
        tokio::time::timeout(Duration::from_secs(1), first.ended()).await.expect("its turn now");
        drop((first, second, third, fourth));
        assert!(s.logins.unfinished.lock().unwrap().by_client.is_empty());
    }

    #[tokio::test]
    async fn a_flood_of_silent_logins_makes_room_for_an_address_with_few() {
        let mut cfg = Config::default();
        (cfg.max_logins, cfg.max_logins_per_address, cfg.max_logins_kept) = (100, 90, 20);
        let s = Arc::new(crate::probe_shared(cfg));
        let ip = |t: &str| Some(t.parse::<std::net::IpAddr>().unwrap());
        let mut flood = Vec::new();
        while let Some(p) = Logins::enter(&s, ip("192.0.2.1")) {
            flood.push(p);
        }
        assert_eq!(flood.len(), 80, "the rest is for others");
        let customers: Vec<_> = (0..20).map(|_| Logins::enter(&s, None).expect("a kept place")).collect();
        // All are taken, and none of them waits for its client.
        assert!(Logins::enter(&s, ip("198.51.100.1")).is_none());
        let silent: Vec<_> = flood.iter().skip(3).map(|p| p.silent()).collect();
        let one = Logins::enter(&s, ip("198.51.100.1")).expect("the oldest silent one makes room");
        assert_eq!(s.logins.count(), 100);
        let soon = std::time::Duration::from_millis(20);
        assert!(tokio::time::timeout(soon, flood[3].ended()).await.is_ok(), "it is told");
        assert!(tokio::time::timeout(soon, flood[4].ended()).await.is_err(), "and no other");
        assert!(Logins::enter(&s, ip("192.0.2.1")).is_none(), "an address with many gets no more");
        drop(silent);
        drop((flood, customers));
        assert_eq!(s.logins.count(), 1);
        drop(one);
        assert_eq!(s.logins.count(), 0);
        assert!(s.logins.unfinished.lock().unwrap().by_address.is_empty());
    }
}
