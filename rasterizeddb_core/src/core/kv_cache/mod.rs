//! An in-process key/value store that speaks Redis.
//!
//! Two ways in, one store:
//!
//! - **The Redis protocol** on `--kv-port`. RESP2 and RESP3, pipelining,
//!   `MULTI`/`EXEC`/`WATCH`, pub/sub, blocking list pops. Any Redis client
//!   connects unchanged. See [`resp`].
//! - **SQL** on the PostgreSQL port: `KV SET session:42 '{"user":7}' EX 3600`,
//!   `KV GET session:42`, and every other command after a leading `KV`,
//!   answered as rows. See [`sql`].
//!
//! # What it is built on
//!
//! [`store`] is 1024 lock-striped shards of a hashbrown table. Redis runs one
//! thread, so it never pays for a lock, but it also never uses a second core.
//! This store lets every core in at once. A read takes one shard's read lock,
//! and a write takes one shard's write lock. Nothing is shared across shards
//! on the hot path: no global counter, no global clock read per command, no
//! allocation beyond the key and value themselves. Every command is atomic
//! on its key. Commands on several keys (`MSET`, `RENAME`, `SINTERSTORE`, …)
//! and `EXEC` take every shard they touch, in index order, so they are atomic
//! too and cannot deadlock.
//!
//! # Memory
//!
//! Unbounded by default, like Redis. `maxmemory` (`--kv-max-memory`,
//! `CONFIG SET maxmemory`, `SET CONFIG kv.max_memory`) bounds it. Each shard
//! enforces its share, `maxmemory / 1024`, under its own lock, so the bound
//! costs no shared state. `maxmemory-policy` chooses what goes when a shard is
//! full, from Redis's set: `noeviction` (refuse writes with `OOM`),
//! `allkeys-lru`, `volatile-lru`, `allkeys-random`, `volatile-random`,
//! `volatile-ttl`. Eviction samples five keys and takes the best by the
//! policy, as Redis does. One value larger than a shard's whole share is
//! still stored, into an otherwise emptied shard. The split never refuses
//! what the store as a whole has room for.
//!
//! The bound is each numbered store's (`SELECT 0` to `15`) own. Under a
//! tenancy policy it is the database's: the sixteen count together, and
//! writes that grow a store are refused with `OOM` while the server is near
//! its memory limit (`--memory-limit`).
//!
//! # Lifetimes
//!
//! An expiry is an absolute millisecond timestamp on the key. A read treats an
//! expired key as absent. A write, or the background sweep (ten times a
//! second, only over shards that hold keys with a lifetime), removes it.
//! `TTL` is exact; `DBSIZE` may count keys that have expired and not yet been
//! swept, as Redis's does.
//!
//! # Persistence
//!
//! Off by default: this is a cache. `SAVE`/`BGSAVE` (or `KV SAVE`) writes every
//! database to `db_kv_cache.snap` beside the database's files, and an open that
//! finds the file loads it. With `kv.persist` on, the sweeper also saves every
//! `kv.save_interval_secs` when anything changed, and a clean shutdown saves.
//! That is Redis's RDB without the AOF: a crash loses what changed since the
//! last save.
//!
//! With `kv.warm_restart` on instead (`--kv-warm-restart`), only a clean stop
//! writes the stores, to a file the next open uses once (`core::warm_file`):
//! an update keeps the cache, a crash empties it.
//!
//! A large file loads behind the database's open. Until all of it is in, the
//! Redis port answers `LOADING` and `KV` statements and replicated writes
//! wait: nothing runs against half a cache, and nothing loaded is laid over
//! a newer write.
//!
//! # Replication
//!
//! On a node that replicates, every write is shipped to the peers over the
//! table data's link, in the order it ran, as the effect it had: absolute
//! lifetimes, the members a pop took, the result of a float increment. See
//! [`repl`].

pub mod blocking;
pub mod commands;
pub mod glob;
pub mod pubsub;
pub mod reply;
pub mod repl;
pub mod resp;
pub mod server;
pub mod snapshot;
pub mod sql;
pub mod store;
pub mod values;
#[cfg(test)]
pub(crate) mod tests;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use log::{error, info, warn};
use parking_lot::Mutex;

use crate::core::warm_file;

pub use store::KvCache;

/// Databases a client may `SELECT`, as Redis's default `databases 16`.
pub const DATABASES: usize = 16;

/// Where a database keeps its snapshot, beside its tables.
pub const SNAPSHOT_FILE: &str = "db_kv_cache.snap";

/// The Redis version this server answers as in `INFO` and `HELLO`. Clients
/// gate features on it (Sidekiq refuses anything below 6.2), and every
/// command they may then send is implemented.
pub const REDIS_VERSION: &str = "7.4.0";

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

static MAX_MEMORY: AtomicUsize = AtomicUsize::new(0);
static EVICTION: AtomicU8 = AtomicU8::new(EvictionPolicy::NoEviction as u8);
static PERSIST: AtomicBool = AtomicBool::new(false);
static SAVE_INTERVAL_SECS: AtomicU64 = AtomicU64::new(300);
static WARM_RESTART: AtomicBool = AtomicBool::new(false);

/// What a handle's stores may be used for ([`Inner::state`]).
const READY: u8 = 0;
/// A file is being loaded into them.
const LOADING: u8 = 1;
/// The process is stopping and they are being written: nothing answered from
/// here on would be in the file.
const CLOSING: u8 = 2;

/// Files up to this size load within the database's open, in a few
/// milliseconds; a larger one behind it.
const LOAD_WITHIN_OPEN: u64 = 1 << 20;

/// How long a stop waits for stores still loading, all together. What has not
/// loaded by then is not written.
pub(crate) const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// What a command is refused with while the stores load, as Redis says it.
pub const LOADING_ERROR: &str = "LOADING Redis is loading the dataset in memory";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum EvictionPolicy {
    NoEviction = 0,
    AllKeysLru = 1,
    VolatileLru = 2,
    AllKeysRandom = 3,
    VolatileRandom = 4,
    VolatileTtl = 5,
}

impl EvictionPolicy {
    pub fn name(self) -> &'static str {
        match self {
            EvictionPolicy::NoEviction => "noeviction",
            EvictionPolicy::AllKeysLru => "allkeys-lru",
            EvictionPolicy::VolatileLru => "volatile-lru",
            EvictionPolicy::AllKeysRandom => "allkeys-random",
            EvictionPolicy::VolatileRandom => "volatile-random",
            EvictionPolicy::VolatileTtl => "volatile-ttl",
        }
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        Ok(match text.trim().to_ascii_lowercase().as_str() {
            "noeviction" => EvictionPolicy::NoEviction,
            "allkeys-lru" => EvictionPolicy::AllKeysLru,
            "volatile-lru" => EvictionPolicy::VolatileLru,
            "allkeys-random" => EvictionPolicy::AllKeysRandom,
            "volatile-random" => EvictionPolicy::VolatileRandom,
            "volatile-ttl" => EvictionPolicy::VolatileTtl,
            lfu @ ("allkeys-lfu" | "volatile-lfu") => {
                return Err(format!(
                    "{lfu} is not supported: access frequency is not tracked; use allkeys-lru or volatile-lru"
                ));
            }
            other => {
                return Err(format!(
                    "`{other}` is not an eviction policy; use noeviction, allkeys-lru, volatile-lru, \
                     allkeys-random, volatile-random or volatile-ttl"
                ));
            }
        })
    }

    fn from_u8(v: u8) -> Self {
        match v {
            1 => EvictionPolicy::AllKeysLru,
            2 => EvictionPolicy::VolatileLru,
            3 => EvictionPolicy::AllKeysRandom,
            4 => EvictionPolicy::VolatileRandom,
            5 => EvictionPolicy::VolatileTtl,
            _ => EvictionPolicy::NoEviction,
        }
    }
}

/// Bytes the store may hold; 0 is unbounded.
pub fn max_memory() -> usize {
    MAX_MEMORY.load(Ordering::Relaxed)
}

pub fn set_max_memory(bytes: usize) {
    MAX_MEMORY.store(bytes, Ordering::Relaxed);
}

pub fn eviction_policy() -> EvictionPolicy {
    EvictionPolicy::from_u8(EVICTION.load(Ordering::Relaxed))
}

pub fn set_eviction_policy(policy: EvictionPolicy) {
    EVICTION.store(policy as u8, Ordering::Relaxed);
}

pub fn persist() -> bool {
    PERSIST.load(Ordering::Relaxed)
}

pub fn set_persist(on: bool) {
    PERSIST.store(on, Ordering::Relaxed);
}

/// Whether a clean stop hands the stores to the next start.
pub fn warm_restart() -> bool {
    WARM_RESTART.load(Ordering::Relaxed)
}

/// Before a database is opened: its open reads it.
pub fn set_warm_restart(on: bool) {
    WARM_RESTART.store(on, Ordering::Relaxed);
}

pub fn save_interval_secs() -> u64 {
    SAVE_INTERVAL_SECS.load(Ordering::Relaxed)
}

pub fn set_save_interval_secs(secs: u64) -> Result<(), String> {
    if secs == 0 {
        return Err("kv.save_interval_secs must be at least 1; turn saving off with kv.persist = off".into());
    }
    SAVE_INTERVAL_SECS.store(secs, Ordering::Relaxed);
    Ok(())
}

/// A byte size as Redis writes one: `100`, `64mb`, `1gb`, `512k`.
pub fn parse_bytes(text: &str) -> Result<usize, String> {
    let t = text.trim().to_ascii_lowercase();
    let split = t.find(|c: char| !c.is_ascii_digit()).unwrap_or(t.len());
    let (digits, unit) = t.split_at(split);
    let n: usize = digits
        .parse()
        .map_err(|_| format!("`{text}` is not a size (e.g. 0, 1048576, 512mb, 2gb)"))?;
    let mult: usize = match unit {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return Err(format!("`{text}` has an unknown unit; use b, kb, mb or gb")),
    };
    n.checked_mul(mult).ok_or_else(|| format!("`{text}` is too large"))
}

pub fn human_bytes(n: usize) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut v = n as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    format!("{v:.2}{}", UNITS[u])
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// What a command can fail with. Rendered with Redis's prefixes and wording,
/// so a client ported from Redis recognises them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvError {
    WrongType,
    NotInteger,
    NotFloat,
    Overflow,
    OutOfMemory,
    NoSuchKey,
    /// `SAVE` on a database that has no directory.
    NoLocation,
    /// Rendered as `ERR <message>`.
    Other(String),
}

impl std::fmt::Display for KvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KvError::WrongType => write!(f, "WRONGTYPE Operation against a key holding the wrong kind of value"),
            KvError::NotInteger => write!(f, "ERR value is not an integer or out of range"),
            KvError::NotFloat => write!(f, "ERR value is not a valid float"),
            KvError::Overflow => write!(f, "ERR increment or decrement would overflow"),
            KvError::OutOfMemory => write!(f, "OOM command not allowed when used memory > 'maxmemory'."),
            KvError::NoSuchKey => write!(f, "ERR no such key"),
            KvError::NoLocation => write!(
                f,
                "ERR this database is in memory and has no directory to save a snapshot into"
            ),
            KvError::Other(message) => write!(f, "ERR {message}"),
        }
    }
}

// ---------------------------------------------------------------------------
// The handle a database holds
// ---------------------------------------------------------------------------

/// Counters the RESP server keeps for `INFO`. The command count is striped by
/// thread so counting is not a line every core writes.
#[derive(Default)]
pub struct ServerStats {
    pub connected: AtomicUsize,
    pub connections_total: AtomicU64,
    pub blocked: AtomicUsize,
    pub rejected: AtomicU64,
    /// Commands a second, as last sampled by the sweeper.
    pub ops_per_sec: AtomicU64,
    /// The most bytes the stores were seen to hold, sampled once a second.
    peak: AtomicUsize,
    commands: [cacheguard::CacheGuard<AtomicU64>; 32],
}

impl ServerStats {
    #[inline]
    pub fn count_commands(&self, n: u64) {
        thread_local! {
            static SLOT: usize = {
                static NEXT: AtomicUsize = AtomicUsize::new(0);
                NEXT.fetch_add(1, Ordering::Relaxed) % 32
            };
        }
        SLOT.with(|slot| self.commands[*slot].fetch_add(n, Ordering::Relaxed));
    }

    /// Takes `used` into the peak, and returns the peak.
    pub fn note_memory(&self, used: usize) -> usize {
        self.peak.fetch_max(used, Ordering::Relaxed).max(used)
    }

    pub fn commands(&self) -> u64 {
        self.commands.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }

    pub fn reset(&self) {
        for c in &self.commands {
            c.store(0, Ordering::Relaxed);
        }
        self.connections_total.store(0, Ordering::Relaxed);
        self.rejected.store(0, Ordering::Relaxed);
        self.peak.store(0, Ordering::Relaxed);
    }
}

pub struct Inner {
    dbs: [OnceLock<Arc<KvCache>>; DATABASES],
    /// [`READY`], [`LOADING`] or [`CLOSING`].
    state: AtomicU8,
    /// Woken when a load ends.
    loaded: tokio::sync::Notify,
    /// Replicated records being applied, which [`KvCacheHandle::close`] waits
    /// for ([`KvCacheHandle::begin_apply`]).
    applying: AtomicUsize,
    /// What the numbered stores hold together, where they share one bound
    /// (see `store::Held`): each of the sixteen had the whole `maxmemory`,
    /// so a customer could hold sixteen times what the operator allowed.
    held: Option<Arc<[AtomicUsize]>>,
    location: Option<PathBuf>,
    pub pubsub: pubsub::PubSub,
    pub stats: ServerStats,
    /// Unix seconds of the last successful save.
    pub last_save: AtomicU64,
    pub saving: AtomicBool,
    pub last_save_ok: AtomicBool,
    pub started: std::time::Instant,
    /// The RESP port, for `INFO` and `CONFIG GET port` (0 when not listening).
    pub port: AtomicU64,
    /// Serialises saves, so a `SAVE` and the periodic one never write the
    /// same temporary file at once.
    save_lock: Mutex<()>,
    sweeper: OnceLock<()>,
    /// The database's replication, which every write to these stores is
    /// recorded for while it is active. Set once, by the database that owns
    /// the handle; a handle made on its own (a test of the store) has none.
    replication: OnceLock<Arc<crate::replication::Replication>>,
}

/// The database's key/value store, built on first use.
///
/// The stores are created lazily, so a database that never issues a `KV`
/// statement or opens the RESP port never allocates one. Cloning is cheap; it
/// is one `Arc`.
#[derive(Clone)]
pub struct KvCacheHandle {
    inner: Arc<Inner>,
}

impl Default for KvCacheHandle {
    fn default() -> Self {
        Self::new(None)
    }
}

/// Every handle in the process, for the save on shutdown.
static ALL: Mutex<Vec<Weak<Inner>>> = Mutex::new(Vec::new());

impl KvCacheHandle {
    pub fn new(location: Option<&str>) -> Self {
        Self::build(location, crate::core::policy_hooks::installed())
    }

    /// [`KvCacheHandle::new`] whose numbered stores share one bound
    /// (`shared`) or have the whole of it each.
    fn build(location: Option<&str>, shared: bool) -> Self {
        let inner = Arc::new(Inner {
            dbs: std::array::from_fn(|_| OnceLock::new()),
            state: AtomicU8::new(READY),
            loaded: tokio::sync::Notify::new(),
            applying: AtomicUsize::new(0),
            held: shared.then(store::stripes),
            location: location.map(PathBuf::from),
            pubsub: pubsub::PubSub::default(),
            stats: ServerStats::default(),
            last_save: AtomicU64::new(store::now_ms() / 1000),
            saving: AtomicBool::new(false),
            last_save_ok: AtomicBool::new(true),
            started: std::time::Instant::now(),
            port: AtomicU64::new(0),
            save_lock: Mutex::new(()),
            sweeper: OnceLock::new(),
            replication: OnceLock::new(),
        });
        {
            // Every database opened registers here, so drop the ones that are
            // gone: a long-running test suite opens thousands.
            let mut all = ALL.lock();
            all.retain(|w| w.strong_count() > 0);
            all.push(Arc::downgrade(&inner));
        }
        KvCacheHandle { inner }
    }

    pub fn inner(&self) -> &Arc<Inner> {
        &self.inner
    }

    /// Records this handle's writes for `replication` while it is active
    /// (see [`repl`]). Once; a second call is ignored.
    pub fn attach_replication(&self, replication: Arc<crate::replication::Replication>) {
        let _ = self.inner.replication.set(replication);
    }

    /// The replication this handle's writes are recorded for, if any.
    #[inline]
    pub fn replication(&self) -> Option<&Arc<crate::replication::Replication>> {
        self.inner.replication.get()
    }

    /// Database `db`, building it if this is its first use.
    pub fn db(&self, db: usize) -> &Arc<KvCache> {
        let store = self.inner.dbs[db].get_or_init(|| {
            Arc::new(match &self.inner.held {
                Some(held) => KvCache::sharing(db, held.clone()),
                None => KvCache::new(db),
            })
        });
        self.start_sweeper();
        store
    }

    /// Database `db` if it has been built.
    pub fn existing(&self, db: usize) -> Option<&Arc<KvCache>> {
        self.inner.dbs.get(db)?.get()
    }

    pub fn snapshot_path(&self) -> Result<PathBuf, KvError> {
        self.inner
            .location
            .as_ref()
            .map(|dir| dir.join(SNAPSHOT_FILE))
            .ok_or(KvError::NoLocation)
    }

    /// Writes every database to the snapshot file. Returns how many keys.
    pub fn save(&self) -> Result<usize, KvError> {
        // Half of the file being loaded would replace all of it.
        if self.loading() {
            return Err(KvError::Other("the cache is still being loaded".into()));
        }
        let _one_at_a_time = self.inner.save_lock.lock();
        let result = snapshot::save(self);
        self.inner.last_save_ok.store(result.is_ok(), Ordering::Relaxed);
        if result.is_ok() {
            self.inner
                .last_save
                .store(store::now_ms() / 1000, Ordering::Relaxed);
        }
        result
    }

    /// Whether anything changed since the last save.
    pub fn is_dirty(&self) -> bool {
        self.inner.dbs.iter().filter_map(|d| d.get()).any(|store| {
            store.total_version() != store.saved_version.load(Ordering::Relaxed)
        })
    }

    /// Writes since the last save, summed over every database, for `INFO`.
    pub fn changes_since_save(&self) -> u64 {
        self.inner
            .dbs
            .iter()
            .filter_map(|d| d.get())
            .map(|store| {
                store
                    .total_version()
                    .wrapping_sub(store.saved_version.load(Ordering::Relaxed))
            })
            .sum()
    }

    /// Loads the snapshot beside the database, if there is one. A snapshot
    /// that fails to load is reported and left where it is; the store starts
    /// empty.
    pub fn load_snapshot_if_present(&self) {
        self.load_snapshot(false);
    }

    /// [`Self::load_snapshot_if_present`], which with `behind` is a load
    /// behind the open ([`snapshot::load`]).
    fn load_snapshot(&self, behind: bool) {
        let Ok(path) = self.snapshot_path() else {
            return;
        };
        if !path.exists() {
            return;
        }
        match snapshot::load(self, &path, behind) {
            Ok((loaded, skipped)) => info!(
                "kv cache: loaded {loaded} keys from {}{}",
                path.display(),
                if skipped > 0 {
                    format!(" ({skipped} had expired)")
                } else {
                    String::new()
                }
            ),
            Err(e) => warn!(
                "kv cache: could not load {}: {e}; starting empty and leaving the file",
                path.display()
            ),
        }
    }

    /// Fills the stores at the database's open: from what the last clean stop
    /// handed over (`--kv-warm-restart`), if this is the open it was for
    /// (`opened_at`, see `core::warm_file`), and otherwise from the snapshot,
    /// if there is one. A large file loads behind the open.
    pub(crate) fn fill(&self, opened_at: u64) {
        self.fill_from(opened_at, LOAD_WITHIN_OPEN);
    }

    /// [`Self::fill`], with the size a file loads behind the open from.
    fn fill_from(&self, opened_at: u64, within: u64) {
        let Some(dir) = self.inner.location.clone() else {
            return;
        };
        let found = if warm_restart() {
            warm_file::find(&dir, warm_file::Kind::KvCache, opened_at)
        } else {
            warm_file::discard(&dir, warm_file::Kind::KvCache);
            None
        };
        let snapshot = || std::fs::metadata(dir.join(SNAPSHOT_FILE)).ok().map(|m| m.len());
        let Some(bytes) = found.as_ref().map(|f| f.payload_len()).or_else(snapshot) else {
            return;
        };
        if bytes <= within {
            return self.load_files(found, false);
        }
        // On the runtime this open runs on: the thread below has none, and
        // the first store it builds would start none for good.
        self.start_sweeper();
        self.inner.state.store(LOADING, Ordering::SeqCst);
        let load = Load(self.clone());
        // A thread of its own rather than the runtime's: a runtime waits for
        // its blocking tasks when it ends.
        let started = std::thread::Builder::new().name("kv-load".into()).spawn(move || {
            // Whole, so that it is dropped when the load has ended.
            let load = load;
            load.0.load_files(found, true);
        });
        if let Err(e) = started {
            // Its closure is gone, and with it the `Load`: ready, and empty.
            error!("kv cache: the thread to load {} could not be started ({e}); starting empty", dir.display());
        }
    }

    fn load_files(&self, found: Option<warm_file::Found>, behind: bool) {
        if let Some(found) = found {
            let (started, by) = (std::time::Instant::now(), found.written_by().to_string());
            if let Some(payload) = found.take() {
                match snapshot::load_handed_over(self, payload, behind) {
                    Ok(l) => {
                        info!(
                            "kv cache: {} keys kept over the restart, loaded in {:?} (written by {by}; {} had expired, {} had no room)",
                            l.restored,
                            started.elapsed(),
                            l.expired,
                            l.no_room
                        );
                        return;
                    }
                    Err(e) => warn!("kv cache: what the last stop handed over could not be loaded: {e}"),
                }
            }
        }
        self.load_snapshot(behind);
    }

    /// Whether a file is still being loaded into the stores.
    pub fn loading(&self) -> bool {
        self.inner.state.load(Ordering::Acquire) == LOADING
    }

    /// Whether a command that reads or writes keys is refused now: the stores
    /// are loading, or the process is stopping.
    #[inline]
    pub fn unready(&self) -> bool {
        self.inner.state.load(Ordering::Acquire) != READY
    }

    /// Whether the stores are being written for the last time.
    ///
    /// Asked after a command has run and before its answer is sent, an answer
    /// that is sent is of a write the file holds: had the writer read the
    /// key's shard before the command, it had closed the stores before that,
    /// and this says so.
    #[inline]
    pub fn closing(&self) -> bool {
        self.inner.state.load(Ordering::SeqCst) == CLOSING
    }

    /// Waits until nothing is being loaded into the stores.
    pub async fn loaded(&self) {
        while self.loading() {
            let woken = self.inner.loaded.notified();
            tokio::pin!(woken);
            // Listed before the state is asked again, so an end in between
            // is not missed.
            woken.as_mut().enable();
            if !self.loading() {
                return;
            }
            woken.await;
        }
    }

    /// Lets a peer's record be applied, once the stores are loaded: `None`
    /// when they are being written for the last time, and the record has to
    /// come again after the restart. Held while it is applied.
    pub async fn begin_apply(&self) -> Option<Applying> {
        self.loaded().await;
        // Counted before the state is asked, as `close` sets the state before
        // it reads the count: one of the two sees the other.
        self.inner.applying.fetch_add(1, Ordering::SeqCst);
        let applying = Applying(self.inner.clone());
        if self.closing() {
            return None;
        }
        Some(applying)
    }

    /// Ends the stores' use, for a stop that is about to write them: from
    /// here no command's answer is sent. `false` when they were still loading
    /// at `by`, or a peer's record was still being applied: they must not be
    /// written then.
    ///
    /// Every handle to be written is closed before the first is read: a
    /// connection can have run commands on two databases since its last
    /// answer, and asks only the second.
    pub(crate) fn close(&self, by: std::time::Instant) -> bool {
        let until = |done: &dyn Fn() -> bool| {
            while !done() {
                if std::time::Instant::now() >= by {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            true
        };
        if !until(&|| !self.loading()) {
            warn!("kv cache: the stop did not wait for the cache to finish loading; it is not written");
            return false;
        }
        self.inner.state.store(CLOSING, Ordering::SeqCst);
        until(&|| self.inner.applying.load(Ordering::SeqCst) == 0)
    }

    /// Whether a stop has nothing to tell the next start: no store was used,
    /// or they are empty and no snapshot is there to be loaded in their place.
    pub(crate) fn nothing_to_hand_over(&self) -> bool {
        let mut stores = self.inner.dbs.iter().filter_map(|d| d.get()).peekable();
        if stores.peek().is_none() {
            return true;
        }
        let snapshot = self.snapshot_path().is_ok_and(|p| p.exists());
        !snapshot && stores.all(|s| s.is_empty())
    }

    /// Writes the closed stores for the next start (`core::warm_file`).
    pub(crate) fn write_warm(&self, dir: &std::path::Path, mark: u64, until: std::time::Instant) {
        let started = std::time::Instant::now();
        let used: usize = self.inner.dbs.iter().filter_map(|d| d.get()).map(|s| s.stats().used).sum();
        for _ in 0..3 {
            let written = warm_file::write(dir, warm_file::Kind::KvCache, mark, used as u64, until, |out| {
                snapshot::write_stream(self, out)
            });
            match written {
                // A command or a sweep that was under way when the stores
                // closed wrote behind the walk: once more, now that it is
                // over. Nothing of it was answered, but half of one that
                // writes several keys could be in the file.
                Ok((_, versions)) if versions.iter().any(|(store, v)| store.total_version() != *v) => {
                    warm_file::discard(dir, warm_file::Kind::KvCache);
                }
                Ok((keys, _)) => {
                    info!("kv cache: {keys} keys written for the next start in {:?}", started.elapsed());
                    return;
                }
                Err(e) => {
                    warn!("kv cache: the cache is not kept over this restart: {}: {e}", dir.display());
                    return;
                }
            }
        }
        warn!("kv cache: the cache is not kept over this restart: {} was still being written", dir.display());
    }

    /// The sweeper: active expiry, the LRU clock, and the periodic save. One
    /// per handle, started with the first store; ends when the handle goes.
    fn start_sweeper(&self) {
        self.inner.sweeper.get_or_init(|| {
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                // No runtime (a unit test of the store): reads still check
                // lifetimes themselves, so only memory reclaim is lost.
                return;
            };
            let weak = Arc::downgrade(&self.inner);
            runtime.spawn(async move {
                let mut since_save = std::time::Instant::now();
                let mut sampled = (std::time::Instant::now(), 0u64);
                loop {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    store::tick_lru_clock();
                    // Loading, or being written for the last time.
                    if inner.state.load(Ordering::Acquire) != READY {
                        continue;
                    }
                    for store in inner.dbs.iter().filter_map(|d| d.get()) {
                        // Keep going while a pass finds a quarter of what it
                        // examines expired: a burst of keys that expire
                        // together goes together, not over the next minute.
                        for _ in 0..16 {
                            let (removed, examined) = store.sweep(64 * 1024);
                            if examined == 0 || removed * 4 < examined {
                                break;
                            }
                        }
                    }
                    // Once a second: what INFO says of the last second.
                    let elapsed = sampled.0.elapsed();
                    if elapsed >= Duration::from_secs(1) {
                        let commands = inner.stats.commands();
                        let rate = commands.saturating_sub(sampled.1) as f64 / elapsed.as_secs_f64();
                        inner.stats.ops_per_sec.store(rate.round() as u64, Ordering::Relaxed);
                        sampled = (std::time::Instant::now(), commands);
                        let used: usize = inner.dbs.iter().filter_map(|d| d.get()).map(|s| s.stats().used).sum();
                        inner.stats.note_memory(used);
                    }
                    if persist()
                        && inner.location.is_some()
                        && since_save.elapsed().as_secs() >= save_interval_secs()
                    {
                        since_save = std::time::Instant::now();
                        let handle = KvCacheHandle { inner: inner.clone() };
                        if handle.is_dirty() && !inner.saving.swap(true, Ordering::AcqRel) {
                            let outcome = tokio::task::spawn_blocking(move || handle.save()).await;
                            inner.saving.store(false, Ordering::Release);
                            match outcome {
                                Ok(Ok(keys)) => info!("kv cache: saved {keys} keys"),
                                Ok(Err(e)) => error!("kv cache: periodic save failed: {e}"),
                                Err(e) => error!("kv cache: periodic save panicked: {e}"),
                            }
                        }
                    }
                }
            });
        });
    }
}

/// A load behind the open. The stores are ready when it goes, however the
/// load ended.
struct Load(KvCacheHandle);

impl Drop for Load {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Never half a file.
            snapshot::empty(&self.0);
            error!("kv cache: loading the cache panicked; starting empty");
        }
        let _ = self.0.inner.state.compare_exchange(LOADING, READY, Ordering::SeqCst, Ordering::SeqCst);
        self.0.inner.loaded.notify_waiters();
    }
}

/// A peer's record being applied ([`KvCacheHandle::begin_apply`]).
pub struct Applying(Arc<Inner>);

impl Drop for Applying {
    fn drop(&mut self) {
        self.0.applying.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Saves every persisting store, for the process's clean shutdown. Only with
/// `kv.persist` on: a store never asked to persist is a cache, and a cache
/// that writes a file on exit is a surprise on the next start.
pub fn save_all_on_exit() {
    if !persist() {
        return;
    }
    let handles: Vec<KvCacheHandle> = ALL
        .lock()
        .iter()
        .filter_map(Weak::upgrade)
        .map(|inner| KvCacheHandle { inner })
        .collect();
    // All of them before the first is read (`KvCacheHandle::close`).
    let by = std::time::Instant::now() + CLOSE_WAIT;
    let closed: Vec<bool> = handles.iter().map(|h| h.inner.location.is_some() && h.close(by)).collect();
    for (handle, closed) in handles.iter().zip(closed) {
        // One still loading keeps the file it was loading.
        if handle.inner.location.is_none() || !handle.is_dirty() || !(closed || handle.closing()) {
            continue;
        }
        match handle.save() {
            Ok(keys) => info!("kv cache: saved {keys} keys on shutdown"),
            Err(e) => error!("kv cache: save on shutdown failed: {e}"),
        }
    }
}
