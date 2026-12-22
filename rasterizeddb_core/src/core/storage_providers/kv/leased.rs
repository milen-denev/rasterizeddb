//! One writer at a time for a prefix: a lease, and object names no two holders
//! can share.
//!
//! # The problem
//!
//! The provider overwrites objects: a compaction rewrites a base chunk and
//! `META` under the names they already had, and deletes the deltas it folded.
//! Two servers doing that to one prefix destroy each other's tables, and a
//! lock alone does not stop it: the server that held the lock can be paused —
//! a frozen virtual machine, a request stuck in a proxy — and carry on after
//! somebody else took the lock over. An object store has no way to refuse a
//! PUT for coming from the wrong server.
//!
//! # What this does
//!
//! [`LeasedStore`] is a [`KvStore`] the provider runs on unchanged. Beneath it
//! nothing is ever overwritten: each PUT of `k` creates `k@<epoch>-<n>`, where
//! the epoch is this holder's and no other's, and the wrapper keeps the map
//! from the provider's names to those. The lease is one small object, changed
//! only by conditional PUT, so exactly one server wins each epoch.
//!
//! - **A write counts once the lease was read back after it.** The object is
//!   stored, *then* the lease is fetched; only when it still names this holder
//!   is the PUT reported successful. No clock is consulted: a holder paused
//!   for an hour at any point finds out at that read, and refuses every write
//!   from then on.
//! - **A takeover fixes what it inherits.** The new holder raises the epoch,
//!   *then* lists the prefix, writes that listing down as an *inventory*, and
//!   names it in the lease. From then on an object of an older epoch counts
//!   only if the inventory lists it. An acknowledged write read the lease back
//!   before the epoch rose, so it is in the listing; a PUT the old holder
//!   launched and that lands later is in no inventory, and is nothing.
//! - **A delete is written down first.** The objects of a delete are named in a
//!   *tombstone*, the lease is read back, and only then are they removed. An
//!   old holder therefore cannot remove an object its successor inherited, and
//!   half a delete is finished rather than inherited.
//!
//! The lease's time-to-live decides only how long a takeover *waits*, never
//! whether it is safe: too short a one costs a slow holder its lease, not its
//! data. The waiter counts on its own monotonic clock from when it first saw
//! the lease unchanged, so no two servers' clocks are compared. It waits not at
//! all when the holder let go cleanly, or was a process on this machine that
//! is gone.
//!
//! Reads take no part in this. The holder reads by its map, and a copy for a
//! backup or a branch ([`LeaseView`]) reads the lease and the inventory without
//! holding anything.
//!
//! A build without this would list the prefix, recognise no name, and take
//! every table for empty. So the prefix also holds a *guard*: an object where
//! such a build looks for a delta, of a format version it refuses.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use log::{info, warn};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use super::store::{BoxFuture, KvStore, ObjectInfo, PutIf};
use crate::core::fips::Sha256;

/// The directory under a prefix that holds the lease and its papers.
pub const LEASE_DIR: &str = "_lease";

const LEASE_FORMAT: u32 = 1;

/// The shortest time-to-live taken: three renewals have to fit in it over a
/// slow link.
pub const MIN_TTL_SECS: u64 = 5;
pub const MAX_TTL_SECS: u64 = 3600;

/// Superseded objects removed per request once this many wait.
const GARBAGE_BATCH: usize = 256;

// ---- names -----------------------------------------------------------------

fn lease_key(root: &str) -> String {
    format!("{root}/{LEASE_DIR}/lease")
}

fn guard_key(root: &str) -> String {
    format!("{root}/{LEASE_DIR}/d/{:016x}", 0)
}

fn inventory_prefix(root: &str) -> String {
    format!("{root}/{LEASE_DIR}/inventory/")
}

fn tombstone_prefix(root: &str) -> String {
    format!("{root}/{LEASE_DIR}/tombstone/")
}

/// Whether `key` is one of the lease's own objects under `root`.
pub fn is_lease_object(root: &str, key: &str) -> bool {
    key.strip_prefix(root)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.strip_prefix(LEASE_DIR))
        .is_some_and(|rest| rest.starts_with('/'))
}

/// `(epoch, n)`: later is larger. `(0, 0)` is an object from before the prefix
/// had a lease, under the provider's own name.
type Version = (u64, u64);

fn physical(key: &str, (epoch, n): Version) -> String {
    if epoch == 0 { key.to_string() } else { format!("{key}@{epoch:x}-{n:x}") }
}

fn split(name: &str) -> (&str, Version) {
    if let Some((key, tail)) = name.rsplit_once('@')
        && let Some((epoch, n)) = tail.split_once('-')
        && let (Ok(epoch), Ok(n)) = (u64::from_str_radix(epoch, 16), u64::from_str_radix(n, 16))
        && epoch > 0
    {
        return (key, (epoch, n));
    }
    (name, (0, 0))
}

// ---- the lease object ------------------------------------------------------

/// What the lease object says.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Lease {
    format: u32,
    /// This prefix's identity, chosen when the lease was first taken and kept
    /// through every takeover. The disk cache keys on it.
    store: String,
    /// Raised by every takeover; the fencing token.
    epoch: u64,
    /// One acquisition of the lease, and no other.
    holder: String,
    /// Who that is, for a person: host and process.
    host: String,
    /// The holder's process, as [`Process::here`] writes it.
    process: String,
    ttl_ms: u64,
    /// Changes at each renewal, which is what a waiter watches for.
    renewal: u64,
    /// The holder let go: nothing of its is in flight.
    released: bool,
    /// The epoch whose takeover completed last. Objects of an earlier one
    /// count only if `inventory` lists them.
    settled: u64,
    /// The inventory `settled` wrote, or empty before the first.
    inventory: String,
}

impl Lease {
    fn encode(&self) -> io::Result<Vec<u8>> {
        serde_json::to_vec_pretty(self).map_err(io::Error::other)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        #[derive(Deserialize)]
        struct Format {
            format: u32,
        }
        let bad = |e: serde_json::Error| io::Error::new(io::ErrorKind::InvalidData, format!("the store's writer lease is not readable: {e}"));
        let format: Format = serde_json::from_slice(bytes).map_err(bad)?;
        if format.format > LEASE_FORMAT {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("the store's writer lease is of format {}, and this build knows up to {LEASE_FORMAT}", format.format),
            ));
        }
        serde_json::from_slice(bytes).map_err(bad)
    }
}

/// Which process, so that a restart on the same machine need not wait for the
/// lease of the process it replaces.
struct Process;

impl Process {
    /// `boot id / pid namespace / pid / start time` on Linux; empty elsewhere,
    /// where a takeover always waits.
    fn here() -> String {
        #[cfg(target_os = "linux")]
        {
            let pid = std::process::id();
            if let (Some(place), Some(start)) = (Self::place(), Self::started(pid)) {
                return format!("{place}/{pid}/{start}");
            }
        }
        String::new()
    }

    #[cfg(target_os = "linux")]
    fn place() -> Option<String> {
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
        let namespace = std::fs::read_link("/proc/self/ns/pid").ok()?;
        Some(format!("{}/{}", boot.trim(), namespace.to_string_lossy()))
    }

    /// Field 22 of `/proc/<pid>/stat`. The name in field 2 may hold anything,
    /// so the fields are counted from its closing bracket.
    #[cfg(target_os = "linux")]
    fn started(pid: u32) -> Option<String> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        stat.rsplit_once(')')?.1.split_whitespace().nth(19).map(str::to_string)
    }

    /// Whether the process `id` names is known to be gone. False whenever that
    /// cannot be told.
    fn gone(id: &str) -> bool {
        #[cfg(target_os = "linux")]
        {
            let mut parts = id.rsplitn(3, '/');
            let (Some(start), Some(pid), Some(place)) = (parts.next(), parts.next(), parts.next()) else {
                return false;
            };
            let Ok(pid) = pid.parse::<u32>() else { return false };
            if Self::place().as_deref() != Some(place) {
                return false;
            }
            return match std::fs::metadata(format!("/proc/{pid}")) {
                Ok(_) => Self::started(pid).is_some_and(|now| now != start),
                Err(e) => e.kind() == io::ErrorKind::NotFound,
            };
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = id;
            false
        }
    }
}

fn host_name() -> String {
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_default();
    let host = host.trim();
    format!("{} (process {})", if host.is_empty() { "an unnamed host" } else { host }, std::process::id())
}

/// The acquisitions of this process still held, so a store closed and opened
/// again in one process is not taken for somebody else's.
static HELD: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// An entry of [`HELD`] that an acquisition which fails takes back.
struct Claim(String);

impl Claim {
    fn new() -> Self {
        let id = random_id();
        HELD.lock().insert(id.clone());
        Self(id)
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        HELD.lock().remove(&self.0);
    }
}

fn random_id() -> String {
    format!("{:032x}", rand::random::<u128>())
}

fn sha256_hex(parts: &[&[u8]]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// A list of names with its own checksum: what inventories and tombstones are.
fn encode_names(names: impl Iterator<Item = (String, u64)>) -> Vec<u8> {
    let mut body = String::new();
    for (name, size) in names {
        body.push_str(&format!("{size}\t{name}\n"));
    }
    let mut out = format!("rdb-lease-names 1 {}\n", sha256_hex(&[body.as_bytes()])).into_bytes();
    out.extend_from_slice(body.as_bytes());
    out
}

fn decode_names(key: &str, bytes: &[u8]) -> io::Result<Vec<(String, u64)>> {
    let damaged = || io::Error::new(io::ErrorKind::InvalidData, format!("{key} is damaged: its checksum does not match"));
    let text = std::str::from_utf8(bytes).map_err(|_| damaged())?;
    let (header, body) = text.split_once('\n').ok_or_else(damaged)?;
    let digest = header.strip_prefix("rdb-lease-names 1 ").ok_or_else(damaged)?;
    if digest != sha256_hex(&[body.as_bytes()]) {
        return Err(damaged());
    }
    body.lines()
        .map(|line| {
            let (size, name) = line.split_once('\t').ok_or_else(damaged)?;
            Ok((name.to_string(), size.parse().map_err(|_| damaged())?))
        })
        .collect()
}

// ---- what a prefix holds ---------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct Entry {
    version: Version,
    size: u64,
}

type Names = BTreeMap<String, Entry>;

/// What a listing amounts to under a lease.
struct Contents {
    live: Names,
    /// Objects that are nothing: superseded, deleted, or landed too late.
    debris: Vec<String>,
    guarded: bool,
}

/// Reads `root` as `lease` says it is to be read.
async fn contents(store: &dyn KvStore, root: &str, lease: &Lease) -> io::Result<Contents> {
    let listed = store.list(&format!("{root}/")).await?;
    let inherited: HashSet<String> = if lease.inventory.is_empty() {
        HashSet::new()
    } else {
        let bytes = store
            .get(&lease.inventory)
            .await?
            .ok_or_else(|| io::Error::other(format!("{} is gone: which of the store's objects count is not known", lease.inventory)))?;
        decode_names(&lease.inventory, &bytes)?.into_iter().map(|(name, _)| name).collect()
    };
    // Before the first inventory everything there is counts.
    let counts = |name: &str, version: Version| version.0 >= lease.settled || inherited.contains(name);

    let (inventories, tombstones, guard) = (inventory_prefix(root), tombstone_prefix(root), guard_key(root));
    let mut out = Contents { live: Names::new(), debris: Vec::new(), guarded: false };
    let mut deleted: HashSet<String> = HashSet::new();
    let mut objects = Vec::new();
    for object in listed {
        if !is_lease_object(root, &object.key) {
            objects.push(object);
        } else if object.key == guard {
            out.guarded = true;
        } else if object.key.starts_with(&inventories) {
            if object.key != lease.inventory {
                out.debris.push(object.key);
            }
        } else if let Some(name) = object.key.strip_prefix(&tombstones) {
            // One of an epoch already settled was honoured when that epoch's
            // inventory was made, or landed after it and is nothing.
            let epoch = name.split_once('-').and_then(|(epoch, _)| u64::from_str_radix(epoch, 16).ok());
            if epoch.is_some_and(|epoch| epoch >= lease.settled)
                && let Some(bytes) = store.get(&object.key).await?
            {
                deleted.extend(decode_names(&object.key, &bytes)?.into_iter().map(|(name, _)| name));
            }
            out.debris.push(object.key);
        }
    }
    for object in objects {
        let (key, version) = split(&object.key);
        if !counts(&object.key, version) || deleted.contains(&object.key) {
            out.debris.push(object.key);
            continue;
        }
        let entry = Entry { version, size: object.size };
        match out.live.get_mut(key) {
            Some(held) if held.version > version => out.debris.push(object.key),
            Some(held) => out.debris.push(physical(key, std::mem::replace(held, entry).version)),
            None => {
                out.live.insert(key.to_string(), entry);
            }
        }
    }
    Ok(out)
}

fn missing(name: &str) -> io::Error {
    // Never `Ok(None)`: the provider reads that as a hole, which is zeros.
    io::Error::other(format!(
        "{name} is gone from the store. If another server took this store over since it was opened here, restart this one"
    ))
}

fn listing(names: &Names, prefix: &str) -> Vec<ObjectInfo> {
    names
        .range(prefix.to_string()..)
        .take_while(|(key, _)| key.starts_with(prefix))
        .map(|(key, entry)| ObjectInfo { key: key.clone(), size: entry.size })
        .collect()
}

/// Reads the lease; `None` when the prefix never had one.
async fn read_lease(store: &dyn KvStore, root: &str) -> io::Result<Option<(Lease, String)>> {
    match store.get_tagged(&lease_key(root)).await? {
        Some((bytes, tag)) => Ok(Some((Lease::decode(&bytes)?, tag))),
        None => Ok(None),
    }
}

/// Replaces the lease if it is still the one `condition` describes. `None`
/// when it is not.
///
/// A conditional PUT whose answer was lost, or that the client sent again,
/// reports a conflict with itself; the body says who wrote it, so the lease is
/// read back before a conflict is believed.
async fn swap_lease(store: &dyn KvStore, root: &str, lease: &Lease, condition: PutIf<'_>) -> io::Result<Option<String>> {
    let key = lease_key(root);
    let body = lease.encode()?;
    let answer = store.put_if(&key, body.clone(), condition).await;
    if let Ok(Some(tag)) = answer {
        return Ok(Some(tag));
    }
    match store.get_tagged(&key).await {
        Ok(Some((found, tag))) if found == body => Ok(Some(tag)),
        Ok(_) => answer,
        Err(e) => Err(answer.err().unwrap_or(e)),
    }
}

/// Refuses a store that takes a conditional PUT and ignores its condition: the
/// lease would be a file two servers take turns overwriting.
async fn probe(store: &dyn KvStore, root: &str) -> io::Result<()> {
    let key = format!("{root}/{LEASE_DIR}/probe-{}", random_id());
    let outcome = async {
        let first = store.put_if(&key, b"1".to_vec(), PutIf::Absent).await?;
        let Some(first) = first else {
            return Ok(false);
        };
        let onto_existing = store.put_if(&key, b"2".to_vec(), PutIf::Absent).await?;
        let second = store.put_if(&key, b"3".to_vec(), PutIf::Tag(&first)).await?;
        let onto_changed = store.put_if(&key, b"4".to_vec(), PutIf::Tag(&first)).await?;
        Ok::<bool, io::Error>(onto_existing.is_none() && second.is_some() && onto_changed.is_none())
    }
    .await;
    let _ = store.delete(vec![key]).await;
    match outcome {
        Ok(true) => Ok(()),
        Ok(false) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "{} does not honour conditional writes (If-Match, If-None-Match), so a writer lease on it would \
                 protect nothing. Set LEASE_SECS = 0 and keep to one server per prefix",
                store.describe()
            ),
        )),
        Err(e) => Err(io::Error::new(e.kind(), format!("checking that {} honours conditional writes: {e}", store.describe()))),
    }
}

// ---- holding the lease -----------------------------------------------------

/// What `SHOW STORAGE STORES` says of a held lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseStatus {
    pub epoch: u64,
    /// Why this server may no longer write, once it may not.
    pub lost: Option<String>,
}

struct Holder {
    store: Arc<dyn KvStore>,
    root: String,
    ttl: Duration,
    epoch: u64,
    holder: String,
    /// The lease as this holder last wrote it, and its tag. The lock is held
    /// across a renewal, so two cannot cross.
    lease: tokio::sync::Mutex<(Lease, String)>,
    names: RwLock<Names>,
    /// PUTs that reported failure: each may be there all the same.
    doubt: Mutex<HashMap<String, Vec<Entry>>>,
    /// Superseded objects waiting to be removed.
    garbage: Mutex<Vec<String>>,
    next: AtomicU64,
    fenced: AtomicBool,
    why: Mutex<String>,
    /// Checks asked for, and the last one a finished read covers.
    asked: AtomicU64,
    checked: tokio::sync::Mutex<u64>,
}

/// A store this server holds the writer lease of. See the module comment.
pub struct LeasedStore {
    held: Arc<Holder>,
    renewer: Option<tokio::task::JoinHandle<()>>,
}

impl LeasedStore {
    /// Takes the lease of `root` in `store`, waiting out a holder that may be
    /// dead, and refusing at once when it shows it is not.
    pub async fn acquire(store: Arc<dyn KvStore>, root: &str, ttl: Duration) -> io::Result<Self> {
        Self::acquire_through(store, root, ttl, |store, _| store).await
    }

    /// As [`Self::acquire`], with the objects then read through what `wrap`
    /// makes of the store and its identity: the disk cache goes there.
    pub async fn acquire_through(
        store: Arc<dyn KvStore>,
        root: &str,
        ttl: Duration,
        wrap: impl FnOnce(Arc<dyn KvStore>, &str) -> Arc<dyn KvStore>,
    ) -> io::Result<Self> {
        probe(store.as_ref(), root).await?;
        let claim = Claim::new();
        let holder = claim.0.clone();
        let (mut lease, mut tag) = Self::take(store.as_ref(), root, ttl, &holder).await?;

        // The epoch is this server's: everything acknowledged under an earlier
        // one is in the listing that starts now.
        let found = contents(store.as_ref(), root, &lease).await?;
        if !found.guarded {
            store.put(&guard_key(root), guard()).await?;
        }
        let inventory = format!("{}{:x}-{holder}", inventory_prefix(root), lease.epoch);
        let names = found.live.iter().map(|(key, entry)| (physical(key, entry.version), entry.size));
        store.put(&inventory, encode_names(names)).await?;
        let previous = std::mem::replace(&mut lease.inventory, inventory);
        lease.settled = lease.epoch;
        lease.renewal += 1;
        tag = match swap_lease(store.as_ref(), root, &lease, PutIf::Tag(&tag)).await? {
            Some(tag) => tag,
            None => return Err(io::Error::other(format!("another server took over the store {} while this one was opening it", store.describe()))),
        };

        // Nothing here counts any more, whoever reads it.
        let mut garbage = found.debris;
        if !previous.is_empty() {
            garbage.push(previous);
        }
        let epoch = lease.epoch;
        info!("{}: writer lease of {root} taken, epoch {epoch}, {} object(s)", store.describe(), found.live.len());
        let through = wrap(store, &lease.store);
        // Held until this is dropped, from here on.
        std::mem::forget(claim);
        let held = Arc::new(Holder {
            store: through,
            root: root.to_string(),
            ttl,
            epoch,
            holder,
            lease: tokio::sync::Mutex::new((lease, tag)),
            names: RwLock::new(found.live),
            doubt: Mutex::new(HashMap::new()),
            garbage: Mutex::new(garbage),
            next: AtomicU64::new(1),
            fenced: AtomicBool::new(false),
            why: Mutex::new(String::new()),
            asked: AtomicU64::new(0),
            checked: tokio::sync::Mutex::new(0),
        });
        let renewer = tokio::spawn(renew(Arc::downgrade(&held), ttl / 3));
        Ok(Self { held, renewer: Some(renewer) })
    }

    /// The conditional PUT that makes the lease this server's.
    async fn take(store: &dyn KvStore, root: &str, ttl: Duration, holder: &str) -> io::Result<(Lease, String)> {
        let mine = |store_id: String, epoch: u64, settled: u64, inventory: String| Lease {
            format: LEASE_FORMAT,
            store: store_id,
            epoch,
            holder: holder.to_string(),
            host: host_name(),
            process: Process::here(),
            ttl_ms: ttl.as_millis() as u64,
            renewal: 0,
            released: false,
            settled,
            inventory,
        };
        let mut seen: Option<(String, Instant)> = None;
        loop {
            let Some((lease, tag)) = read_lease(store, root).await? else {
                // No lease, but objects only a lease holder makes: it was
                // deleted, and with it which epochs are spent.
                let orphans = store.list(&format!("{root}/")).await?;
                if orphans.iter().any(|o| split(&o.key).1.0 > 0 || o.key == guard_key(root)) {
                    return Err(io::Error::other(format!(
                        "{} holds objects written under a writer lease, and {} is gone. Restore it; without it \
                         which of them count is not known",
                        store.describe(),
                        lease_key(root)
                    )));
                }
                let first = mine(random_id(), 1, 0, String::new());
                match swap_lease(store, root, &first, PutIf::Absent).await? {
                    Some(tag) => return Ok((first, tag)),
                    None => continue,
                }
            };

            // Somebody else's, unless it was let go or its process is gone.
            let here = Process::here();
            let vacant = lease.released
                || Process::gone(&lease.process)
                || (!here.is_empty() && lease.process == here && !HELD.lock().contains(&lease.holder));
            if !vacant {
                let patience = Duration::from_millis(lease.ttl_ms);
                match &seen {
                    Some((first, _)) if *first != tag => {
                        return Err(io::Error::new(
                            io::ErrorKind::ResourceBusy,
                            format!(
                                "{} is being written by {}, which holds its writer lease and is renewing it. Stop \
                                 that server, or move its tables, before opening the store here",
                                store.describe(),
                                lease.host
                            ),
                        ));
                    }
                    Some((_, since)) if since.elapsed() >= patience => {
                        warn!("{}: {} has not renewed its writer lease for {patience:?}; taking it over", store.describe(), lease.host);
                    }
                    _ => {
                        if seen.is_none() {
                            info!("{}: waiting up to {patience:?} for the writer lease {} holds", store.describe(), lease.host);
                            seen = Some((tag, Instant::now()));
                        }
                        tokio::time::sleep((patience / 20).clamp(Duration::from_millis(10), Duration::from_secs(1))).await;
                        continue;
                    }
                }
            }
            let next = mine(lease.store, lease.epoch + 1, lease.settled, lease.inventory);
            match swap_lease(store, root, &next, PutIf::Tag(&tag)).await? {
                Some(tag) => return Ok((next, tag)),
                // Renewed, or taken by a third, in between: look again.
                None => continue,
            }
        }
    }

    pub fn status(&self) -> LeaseStatus {
        self.held.status()
    }

    /// Lets go of the lease, so the next server need not wait. Nothing may be
    /// writing; whatever still tries is refused.
    pub async fn release(&self) -> io::Result<()> {
        self.held.release().await
    }
}

impl Drop for LeasedStore {
    fn drop(&mut self) {
        if let Some(renewer) = self.renewer.take() {
            renewer.abort();
        }
        HELD.lock().remove(&self.held.holder);
        // Best effort: without it the next server waits the time-to-live out.
        if !self.held.fenced.load(Ordering::Acquire)
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let held = self.held.clone();
            runtime.spawn(async move { held.release().await });
        }
    }
}

/// The guard: a delta of a version no build reads. See the module comment.
fn guard() -> Vec<u8> {
    super::layout::unreadable_delta()
}

async fn renew(held: std::sync::Weak<Holder>, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        let Some(held) = held.upgrade() else { return };
        match held.renew().await {
            Ok(()) => held.sweep(1).await,
            Err(_) if held.fenced.load(Ordering::Acquire) => return,
            // Nothing is unsafe meanwhile: every write reads the lease back.
            Err(e) => warn!("{}: the writer lease could not be renewed: {e}", held.store.describe()),
        }
    }
}

impl Holder {
    fn status(&self) -> LeaseStatus {
        LeaseStatus {
            epoch: self.epoch,
            lost: self.fenced.load(Ordering::Acquire).then(|| self.why.lock().clone()),
        }
    }

    fn fence(&self, why: String) -> io::Error {
        let mut kept = self.why.lock();
        if kept.is_empty() {
            log::error!("{}: {why}", self.store.describe());
            *kept = why;
        }
        self.fenced.store(true, Ordering::Release);
        drop(kept);
        self.refusal()
    }

    fn refusal(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("nothing more is written to {}: {}", self.store.describe(), self.why.lock()),
        )
    }

    fn allowed(&self) -> io::Result<()> {
        if self.fenced.load(Ordering::Acquire) { Err(self.refusal()) } else { Ok(()) }
    }

    /// Judges a lease just read. Fences this holder for good when it is
    /// somebody else's.
    fn judge(&self, found: Option<&Lease>) -> io::Result<()> {
        match found {
            Some(lease) if lease.epoch == self.epoch && lease.holder == self.holder => Ok(()),
            Some(lease) => Err(self.fence(format!(
                "{} took over its writer lease (epoch {}, this server's was {}). Restart this server to take it back",
                lease.host, lease.epoch, self.epoch
            ))),
            None => Err(self.fence("its writer lease was deleted".to_string())),
        }
    }

    /// Reads the lease from the store, after everything the caller stored.
    ///
    /// One read answers every caller that was waiting when it began, so a
    /// commit across many files costs one or two and not one each.
    async fn confirm(&self) -> io::Result<()> {
        self.allowed()?;
        let ticket = self.asked.fetch_add(1, Ordering::AcqRel) + 1;
        let mut checked = self.checked.lock().await;
        self.allowed()?;
        if *checked >= ticket {
            return Ok(());
        }
        let covers = self.asked.load(Ordering::Acquire);
        let found = read_lease(self.store.as_ref(), &self.root)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("the writer lease could not be confirmed: {e}")))?;
        self.judge(found.as_ref().map(|(lease, _)| lease))?;
        *checked = covers;
        Ok(())
    }

    async fn renew(&self) -> io::Result<()> {
        let mut current = self.lease.lock().await;
        self.allowed()?;
        let mut next = current.0.clone();
        next.renewal += 1;
        next.ttl_ms = self.ttl.as_millis() as u64;
        if let Some(tag) = swap_lease(self.store.as_ref(), &self.root, &next, PutIf::Tag(&current.1)).await? {
            *current = (next, tag);
            return Ok(());
        }
        // Not the lease last written: an earlier renewal that reported failure
        // may have landed, or it is somebody else's.
        let found = read_lease(self.store.as_ref(), &self.root).await?;
        self.judge(found.as_ref().map(|(lease, _)| lease))?;
        if let Some(found) = found {
            *current = found;
        }
        Ok(())
    }

    async fn release(&self) -> io::Result<()> {
        self.renew().await?;
        let mut current = self.lease.lock().await;
        self.allowed()?;
        let mut next = current.0.clone();
        next.renewal += 1;
        next.released = true;
        *self.why.lock() = "this server let its writer lease go".to_string();
        self.fenced.store(true, Ordering::Release);
        HELD.lock().remove(&self.holder);
        match swap_lease(self.store.as_ref(), &self.root, &next, PutIf::Tag(&current.1)).await? {
            Some(tag) => {
                *current = (next, tag);
                Ok(())
            }
            None => Err(io::Error::other("the writer lease changed while it was being let go")),
        }
    }

    /// Removes superseded objects once `at_least` wait. Nothing reads them, so
    /// a failure only leaves them for the next takeover.
    async fn sweep(&self, at_least: usize) {
        let names = {
            let mut garbage = self.garbage.lock();
            if garbage.len() < at_least {
                return;
            }
            std::mem::take(&mut *garbage)
        };
        if let Err(e) = self.store.delete(names.clone()).await {
            log::debug!("{}: superseded objects were not removed: {e}", self.store.describe());
            self.garbage.lock().extend(names);
        }
    }

    fn version(&self) -> Version {
        (self.epoch, self.next.fetch_add(1, Ordering::Relaxed))
    }

    /// Makes `entry` what `key` is, unless something later already is.
    fn install(&self, key: &str, entry: Entry) {
        let superseded = {
            let mut names = self.names.write();
            match names.get_mut(key) {
                Some(held) if held.version >= entry.version => (held.version != entry.version).then_some(entry),
                Some(held) => Some(std::mem::replace(held, entry)),
                None => {
                    names.insert(key.to_string(), entry);
                    None
                }
            }
        };
        let mut garbage = self.garbage.lock();
        garbage.extend(superseded.map(|old| physical(key, old.version)));
        // An earlier attempt that may have landed is superseded too.
        let mut doubt = self.doubt.lock();
        if let Some(entries) = doubt.get_mut(key) {
            entries.retain(|old| {
                let later = old.version > entry.version;
                if !later && old.version != entry.version {
                    garbage.push(physical(key, old.version));
                }
                later
            });
            if entries.is_empty() {
                doubt.remove(key);
            }
        }
    }

    /// The name `key` is stored under now, or `None` when it is not there.
    ///
    /// A key whose last PUT reported failure is looked for first: the provider
    /// asks precisely to learn whether a commit landed.
    async fn resolve(&self, key: &str) -> io::Result<Option<String>> {
        let doubted = self.doubt.lock().get(key).cloned().unwrap_or_default();
        for entry in doubted.into_iter().rev() {
            if self.store.get_range(&physical(key, entry.version), 0, 1).await?.is_some() {
                // There now is not enough: it has to have been there while the
                // lease was still this server's.
                self.confirm().await?;
                self.install(key, entry);
                break;
            }
        }
        Ok(self.names.read().get(key).map(|entry| physical(key, entry.version)))
    }

    async fn put(&self, key: &str, body: Vec<u8>) -> io::Result<()> {
        self.allowed()?;
        let entry = Entry { version: self.version(), size: body.len() as u64 };
        // Noted before the request: a caller that gives up on this future may
        // leave the object behind.
        self.doubt.lock().entry(key.to_string()).or_default().push(entry);
        self.store.put(&physical(key, entry.version), body).await?;
        self.confirm().await?;
        self.install(key, entry);
        self.sweep(GARBAGE_BATCH).await;
        Ok(())
    }

    async fn delete(&self, keys: Vec<String>) -> io::Result<()> {
        self.allowed()?;
        let mut doomed: Vec<(String, u64)> = Vec::new();
        {
            let names = self.names.read();
            let doubt = self.doubt.lock();
            for key in &keys {
                let entries = names.get(key).into_iter().chain(doubt.get(key).into_iter().flatten());
                doomed.extend(entries.map(|entry| (physical(key, entry.version), entry.size)));
            }
        }
        if doomed.is_empty() {
            return Ok(());
        }
        let (epoch, n) = self.version();
        let tombstone = format!("{}{epoch:x}-{n:x}", tombstone_prefix(&self.root));
        self.store.put(&tombstone, encode_names(doomed.iter().cloned())).await?;
        self.confirm().await?;
        // Deleted from here on, whatever becomes of the requests below: a
        // takeover honours the tombstone.
        {
            let gone: HashSet<&str> = doomed.iter().map(|(name, _)| name.as_str()).collect();
            let mut names = self.names.write();
            let mut doubt = self.doubt.lock();
            for key in &keys {
                if names.get(key).is_some_and(|entry| gone.contains(physical(key, entry.version).as_str())) {
                    names.remove(key);
                }
                if let Some(entries) = doubt.get_mut(key) {
                    entries.retain(|entry| !gone.contains(physical(key, entry.version).as_str()));
                    if entries.is_empty() {
                        doubt.remove(key);
                    }
                }
            }
        }
        self.store.delete(doomed.into_iter().map(|(name, _)| name).collect()).await?;
        // Only once they are all gone.
        self.store.delete(vec![tombstone]).await?;
        self.sweep(1).await;
        Ok(())
    }
}

impl KvStore for LeasedStore {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let Some(name) = self.held.resolve(key).await? else { return Ok(None) };
            match self.held.store.get(&name).await? {
                Some(bytes) => Ok(Some(bytes)),
                // Replaced since the name was looked up, or really gone.
                None => match self.held.resolve(key).await? {
                    None => Ok(None),
                    Some(now) if now != name => self.held.store.get(&now).await?.map(Some).ok_or_else(|| missing(&now)),
                    Some(_) => Err(missing(&name)),
                },
            }
        })
    }

    fn get_range<'a>(&'a self, key: &'a str, offset: u64, len: usize) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let Some(name) = self.held.resolve(key).await? else { return Ok(None) };
            match self.held.store.get_range(&name, offset, len).await? {
                Some(bytes) => Ok(Some(bytes)),
                None => match self.held.resolve(key).await? {
                    None => Ok(None),
                    Some(now) if now != name => {
                        self.held.store.get_range(&now, offset, len).await?.map(Some).ok_or_else(|| missing(&now))
                    }
                    Some(_) => Err(missing(&name)),
                },
            }
        })
    }

    fn put<'a>(&'a self, key: &'a str, body: Vec<u8>) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(self.held.put(key, body))
    }

    fn delete<'a>(&'a self, keys: Vec<String>) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(self.held.delete(keys))
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, io::Result<Vec<ObjectInfo>>> {
        Box::pin(async move { Ok(listing(&self.held.names.read(), prefix)) })
    }

    fn concurrency(&self) -> usize {
        self.held.store.concurrency()
    }

    fn describe(&self) -> String {
        self.held.store.describe()
    }

    fn kind(&self) -> &'static str {
        self.held.store.kind()
    }
}

// ---- reading without it ----------------------------------------------------

/// A leased prefix read without holding its lease, for a copy of its tables.
///
/// Each listing reads the lease, its inventory and the prefix again, and what
/// is fetched afterwards is what that listing named. The holder removes what it
/// supersedes, so a copy pauses its maintenance ([`super::export`]); where it
/// cannot, an object gone meanwhile is an error, never a hole.
pub struct LeaseView {
    store: Arc<dyn KvStore>,
    root: String,
    names: RwLock<Names>,
}

impl LeaseView {
    pub fn new(store: Arc<dyn KvStore>, root: &str) -> Self {
        Self { store, root: root.to_string(), names: RwLock::new(Names::new()) }
    }

    async fn read(&self) -> io::Result<Names> {
        // A takeover meanwhile changes which objects count; the listing is
        // only good if the lease before it is the lease after it.
        for _ in 0..10 {
            let before = read_lease(self.store.as_ref(), &self.root).await?;
            let standing = |lease: &Option<(Lease, String)>| lease.as_ref().map(|(l, _)| (l.epoch, l.settled, l.inventory.clone()));
            let lease = match &before {
                Some((lease, _)) => lease.clone(),
                None => Lease {
                    format: LEASE_FORMAT,
                    store: String::new(),
                    epoch: 0,
                    holder: String::new(),
                    host: String::new(),
                    process: String::new(),
                    ttl_ms: 0,
                    renewal: 0,
                    released: true,
                    settled: 0,
                    inventory: String::new(),
                },
            };
            let found = contents(self.store.as_ref(), &self.root, &lease).await;
            let after = read_lease(self.store.as_ref(), &self.root).await?;
            if standing(&before) == standing(&after) {
                return Ok(found?.live);
            }
        }
        Err(io::Error::other(format!("{}: its writer lease keeps changing hands", self.store.describe())))
    }

    fn name(&self, key: &str) -> Option<String> {
        self.names.read().get(key).map(|entry| physical(key, entry.version))
    }
}

fn read_only<'a, T: Send + 'a>(what: String) -> BoxFuture<'a, io::Result<T>> {
    Box::pin(async move { Err(io::Error::new(io::ErrorKind::PermissionDenied, format!("{what} was opened for reading only"))) })
}

impl KvStore for LeaseView {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let Some(name) = self.name(key) else { return Ok(None) };
            self.store.get(&name).await?.map(Some).ok_or_else(|| missing(&name))
        })
    }

    fn get_range<'a>(&'a self, key: &'a str, offset: u64, len: usize) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let Some(name) = self.name(key) else { return Ok(None) };
            self.store.get_range(&name, offset, len).await?.map(Some).ok_or_else(|| missing(&name))
        })
    }

    fn put<'a>(&'a self, _key: &'a str, _body: Vec<u8>) -> BoxFuture<'a, io::Result<()>> {
        read_only(self.describe())
    }

    fn delete<'a>(&'a self, _keys: Vec<String>) -> BoxFuture<'a, io::Result<()>> {
        read_only(self.describe())
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, io::Result<Vec<ObjectInfo>>> {
        Box::pin(async move {
            let names = self.read().await?;
            let out = listing(&names, prefix);
            *self.names.write() = names;
            Ok(out)
        })
    }

    fn concurrency(&self) -> usize {
        self.store.concurrency()
    }

    fn describe(&self) -> String {
        self.store.describe()
    }

    fn kind(&self) -> &'static str {
        self.store.kind()
    }
}
