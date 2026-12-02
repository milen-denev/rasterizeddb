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
}

impl MapHolder {
    pub fn new(map: ShardMap, epoch_file: Option<String>) -> Result<MapHolder, String> {
        if let Some(f) = &epoch_file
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
        let h = MapHolder { epoch: AtomicU64::new(map.epoch()), map: RwLock::new(Arc::new(map)), epoch_file };
        h.persist();
        Ok(h)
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

    fn persist(&self) {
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

    pub fn get(&self, database: &str, parse: bool, text: &str, min_epoch: u64) -> Option<TemplateEntry> {
        let g = self.inner.lock().ok()?;
        let (shapes, parses) = g.get(database)?;
        let e = if parse { parses.get(text) } else { shapes.get(text) }?;
        (e.schema_epoch >= min_epoch).then(|| e.clone())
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

/// Role keys fetched from the home shard (G9), per `(database, role)`.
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
            // A key of an older role epoch never replaces a newer one.
            let key = (database.to_string(), role.to_string());
            if let Some((old, _)) = g.get(&key)
                && old.role_epoch > k.role_epoch
            {
                return;
            }
            if g.len() > 100_000 {
                g.clear();
            }
            g.insert(key, (k, Instant::now()));
        }
    }

    pub fn forget(&self, database: &str, role: &str) {
        if let Ok(mut g) = self.inner.lock() {
            g.remove(&(database.to_string(), role.to_string()));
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

pub struct Shared {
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
    pub draining: AtomicBool,
    pub sessions: AtomicUsize,
    /// Transactions open under a global id (`rdb.global_txn`): the only
    /// ones the deadlock detector can follow, so it asks the shards
    /// nothing while there are none.
    pub tagged_txns: AtomicUsize,
    /// Keys the fake SCRAM salts of unknown roles.
    pub secret: [u8; 32],
    #[cfg(feature = "tls")]
    pub tls: Option<ClientTls>,
}

impl Shared {
    /// The home shard: configured, or the lowest id in the map.
    pub fn home(&self, map: &ShardMap) -> u32 {
        self.cfg.home_shard.unwrap_or_else(|| map.shards().first().map_or(0, |s| s.id))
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
