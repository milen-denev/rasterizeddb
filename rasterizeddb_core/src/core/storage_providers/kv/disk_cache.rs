//! A cache of a store's objects on local disk.
//!
//! The page cache in memory ([`super::cache`]) is gone at every restart and no
//! larger than memory; what it does not hold costs a request. This keeps what
//! was fetched on a local disk, up to a size, so a restart and a scan larger
//! than memory read the disk instead of the bucket.
//!
//! # It cannot be stale
//!
//! It stands under a writer lease only ([`super::leased`]), where an object's
//! name is written once and never again. The key is that name together with the
//! store's own identity, so an entry is right for as long as anybody can ask
//! for it, over any number of restarts and changes of holder. The lease's own
//! objects do change, and are never kept.
//!
//! # It cannot be in the way
//!
//! Everything here is a copy. An entry that fails its checksum is removed and
//! fetched again; a disk that is full or failing stops the *caching*, not the
//! read; writing happens behind the read that caused it. Free space is left on
//! the disk, because by default it is the database's own.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use log::{info, warn};
use parking_lot::Mutex;

use super::super::CRC;
use super::store::{BoxFuture, KvStore, ObjectInfo, PutIf};

/// The caches of a database's stores, in its directory. Left out of backups
/// and branches.
pub const CACHE_DIR: &str = ".rdb_kv_cache";

/// `RDKC`, little-endian.
const MAGIC: u32 = 0x434B_4452;
const VERSION: u32 = 1;
/// magic + version + object + offset + length + body length.
const HEADER: usize = 4 + 4 + 16 + 8 + 8 + 8;
/// What one checksum covers: a page read from a whole object checks its pages,
/// not the object.
const BLOCK: usize = 64 * 1024;

/// Entries written behind at once; past it a fetched object is not kept.
const MAX_PENDING: u64 = 64 << 20;

/// How long a disk that refused a write is left alone.
const REST: Duration = Duration::from_secs(30);

/// Counters and sizes, for `SHOW STORAGE CACHES`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub hit_bytes: u64,
    /// Entries written.
    pub writes: u64,
    pub evictions: u64,
    /// Entries that failed their checksum, each removed and fetched again.
    pub corrupt: u64,
    /// Entries the disk would not take.
    pub write_errors: u64,
    /// Fetched and not kept: too large, or the disk was busy, resting or short
    /// of space.
    pub skipped: u64,
    pub entries: u64,
    pub bytes: u64,
    pub max_bytes: u64,
}

/// Which bytes of which object. `WHOLE` for all of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    object: [u8; 16],
    offset: u64,
    len: u64,
}

const WHOLE: (u64, u64) = (u64::MAX, u64::MAX);

impl Key {
    fn whole(object: [u8; 16]) -> Self {
        Self { object, offset: WHOLE.0, len: WHOLE.1 }
    }

    fn file(&self) -> String {
        let object: String = self.object.iter().map(|b| format!("{b:02x}")).collect();
        format!("{object}-{:x}-{:x}", self.offset, self.len)
    }

    fn parse(name: &str) -> Option<Self> {
        let mut parts = name.split('-');
        let (hex, offset, len) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || hex.len() != 32 || !hex.is_ascii() {
            return None;
        }
        let mut object = [0u8; 16];
        for (i, byte) in object.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Self { object, offset: u64::from_str_radix(offset, 16).ok()?, len: u64::from_str_radix(len, 16).ok()? })
    }
}

#[derive(Default)]
struct Index {
    /// Size on disk, and when it was last used.
    entries: BTreeMap<Key, (u64, u64)>,
    by_use: BTreeMap<u64, Key>,
    /// Of the entries and of those being written.
    bytes: u64,
    clock: u64,
}

impl Index {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn touch(&mut self, key: &Key) -> bool {
        let now = self.tick();
        let Some((_, used)) = self.entries.get_mut(key) else { return false };
        let before = std::mem::replace(used, now);
        self.by_use.remove(&before);
        self.by_use.insert(now, *key);
        true
    }

    /// Records a file whose size `bytes` already counts.
    fn insert(&mut self, key: Key, size: u64) {
        self.remove(&key);
        let now = self.tick();
        self.entries.insert(key, (size, now));
        self.by_use.insert(now, key);
    }

    fn remove(&mut self, key: &Key) -> bool {
        let Some((size, used)) = self.entries.remove(key) else { return false };
        self.by_use.remove(&used);
        self.bytes = self.bytes.saturating_sub(size);
        true
    }

    fn oldest(&self) -> Option<Key> {
        self.by_use.first_key_value().map(|(_, key)| *key)
    }
}

/// One directory of cached objects. See the module comment.
pub struct DiskCache {
    dir: PathBuf,
    max_bytes: u64,
    /// Free space left to everybody else on the disk.
    reserve: u64,
    index: Mutex<Index>,
    resting: Mutex<Option<Instant>>,
    pending: AtomicU64,
    names: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    hit_bytes: AtomicU64,
    writes: AtomicU64,
    evictions: AtomicU64,
    corrupt: AtomicU64,
    write_errors: AtomicU64,
    skipped: AtomicU64,
}

enum Found {
    Bytes(Vec<u8>),
    Absent,
    Damaged,
}

impl DiskCache {
    /// Opens the cache in `dir`, keeping what an earlier run left there. Reads
    /// the directory, so it blocks.
    pub fn open(dir: impl Into<PathBuf>, max_bytes: u64) -> io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            // Table contents, in the clear.
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
        }
        let total = crate::core::storage::total_bytes(&dir.to_string_lossy()).unwrap_or(0);
        let cache = Self {
            max_bytes,
            reserve: (total / 20).min(1 << 30),
            index: Mutex::new(Index::default()),
            resting: Mutex::new(None),
            pending: AtomicU64::new(0),
            names: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            hit_bytes: AtomicU64::new(0),
            writes: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            corrupt: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            dir,
        };
        cache.recover()?;
        Ok(cache)
    }

    #[cfg(test)]
    pub(super) fn with_reserve(mut self, reserve: u64) -> Self {
        self.reserve = reserve;
        self
    }

    fn recover(&self) -> io::Result<()> {
        let mut found = Vec::new();
        for shard in std::fs::read_dir(&self.dir)?.flatten() {
            let Ok(files) = std::fs::read_dir(shard.path()) else { continue };
            for file in files.flatten() {
                let name = file.file_name();
                let name = name.to_string_lossy();
                if let Some(key) = Key::parse(&name) {
                    if let Ok(meta) = file.metadata() {
                        found.push((meta.modified().ok(), key, meta.len()));
                    }
                } else if name.ends_with(".tmp") {
                    // Half an entry, from a stop in the middle of writing it.
                    let _ = std::fs::remove_file(file.path());
                }
            }
        }
        found.sort_unstable_by_key(|(modified, key, _)| (*modified, *key));
        let kept = found.len();
        {
            let mut index = self.index.lock();
            for (_, key, size) in found {
                index.bytes += size;
                index.insert(key, size);
            }
        }
        self.make_room(0);
        if kept > 0 {
            let stats = self.stats();
            info!("disk cache {}: {} entries, {} bytes kept from before", self.dir.display(), stats.entries, stats.bytes);
        }
        Ok(())
    }

    pub fn stats(&self) -> DiskCacheStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let index = self.index.lock();
        DiskCacheStats {
            hits: load(&self.hits),
            misses: load(&self.misses),
            hit_bytes: load(&self.hit_bytes),
            writes: load(&self.writes),
            evictions: load(&self.evictions),
            corrupt: load(&self.corrupt),
            write_errors: load(&self.write_errors),
            skipped: load(&self.skipped),
            entries: index.entries.len() as u64,
            bytes: index.bytes,
            max_bytes: self.max_bytes,
        }
    }

    /// Waits until nothing is being written behind. For tests.
    #[cfg(test)]
    pub(super) async fn settle(&self) {
        while self.pending.load(Ordering::Acquire) > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn path(&self, key: &Key) -> PathBuf {
        self.dir.join(format!("{:02x}", key.object[0])).join(key.file())
    }

    fn drop_entry(&self, key: &Key) {
        self.index.lock().remove(key);
        let _ = std::fs::remove_file(self.path(key));
    }

    /// Evicts until `size` more bytes fit.
    fn make_room(&self, size: u64) {
        loop {
            let oldest = {
                let mut index = self.index.lock();
                if index.bytes.saturating_add(size) <= self.max_bytes {
                    return;
                }
                let Some(key) = index.oldest() else { return };
                index.remove(&key);
                key
            };
            let _ = std::fs::remove_file(self.path(&oldest));
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The bytes of `object` asked for, if they are here.
    async fn read(self: &Arc<Self>, object: [u8; 16], range: Option<(u64, usize)>) -> Option<Vec<u8>> {
        let whole = Key::whole(object);
        let (key, slice) = {
            let mut index = self.index.lock();
            match range {
                _ if index.touch(&whole) => (Some(whole), range),
                Some((offset, len)) => {
                    let key = Key { object, offset, len: len as u64 };
                    (index.touch(&key).then_some(key), None)
                }
                None => (None, None),
            }
        };
        let found = match key {
            Some(key) => {
                let cache = self.clone();
                tokio::task::spawn_blocking(move || {
                    let found = read_entry(&cache.path(&key), &key, slice);
                    match &found {
                        Found::Bytes(_) => {}
                        Found::Absent => cache.drop_entry(&key),
                        Found::Damaged => {
                            warn!("disk cache {}: {} is damaged; fetching it again", cache.dir.display(), key.file());
                            cache.corrupt.fetch_add(1, Ordering::Relaxed);
                            cache.drop_entry(&key);
                        }
                    }
                    found
                })
                .await
                .unwrap_or(Found::Absent)
            }
            None => Found::Absent,
        };
        if let Found::Bytes(bytes) = found {
            self.hits.fetch_add(1, Ordering::Relaxed);
            self.hit_bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            return Some(bytes);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Keeps `body`, behind the caller.
    fn keep(self: &Arc<Self>, key: Key, body: &[u8]) {
        let size = (HEADER + 4 + body.len().div_ceil(BLOCK) * 4 + body.len()) as u64;
        let resting = {
            let mut resting = self.resting.lock();
            if resting.is_some_and(|until| Instant::now() >= until) {
                *resting = None;
            }
            resting.is_some()
        };
        if resting || size > self.max_bytes || self.pending.fetch_add(size, Ordering::AcqRel) + size > MAX_PENDING.max(size) {
            if !resting && size <= self.max_bytes {
                self.pending.fetch_sub(size, Ordering::AcqRel);
            }
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let entry = encode(&key, body);
        let cache = self.clone();
        tokio::task::spawn_blocking(move || {
            cache.store(key, entry, size);
            cache.pending.fetch_sub(size, Ordering::AcqRel);
        });
    }

    fn store(&self, key: Key, entry: Vec<u8>, size: u64) {
        if self.index.lock().entries.contains_key(&key) {
            return;
        }
        if let Some(free) = crate::core::storage::available_bytes(&self.dir.to_string_lossy())
            && free < self.reserve.saturating_add(size)
        {
            // The space is somebody else's: give some back, and stop taking.
            let held = self.index.lock().bytes;
            self.make_room(self.max_bytes.saturating_sub(held.saturating_sub(held / 10 + 1)));
            self.skipped.fetch_add(1, Ordering::Relaxed);
            self.rest(&format!("only {free} bytes are free"));
            return;
        }
        self.make_room(size);
        // Counted before it is written, so two at once do not both fit.
        self.index.lock().bytes += size;
        match self.write(&key, &entry) {
            Ok(()) => {
                self.index.lock().insert(key, size);
                self.writes.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                let mut index = self.index.lock();
                index.bytes = index.bytes.saturating_sub(size);
                drop(index);
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                self.rest(&e.to_string());
            }
        }
    }

    fn write(&self, key: &Key, entry: &[u8]) -> io::Result<()> {
        use std::io::Write;
        let path = self.path(key);
        let shard = path.parent().unwrap_or(&self.dir);
        std::fs::create_dir_all(shard)?;
        let temp = shard.join(format!("{}.{}.tmp", key.file(), self.names.fetch_add(1, Ordering::Relaxed)));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        // Not synced: what a crash tears fails its checksum.
        let written = options
            .open(&temp)
            .and_then(|mut file| file.write_all(entry))
            .and_then(|()| std::fs::rename(&temp, &path));
        if written.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        written
    }

    fn rest(&self, why: &str) {
        let mut resting = self.resting.lock();
        if resting.is_none() {
            warn!("disk cache {}: nothing is added for {REST:?}: {why}", self.dir.display());
        }
        *resting = Some(Instant::now() + REST);
    }

    /// Forgets everything of `objects`.
    fn forget(&self, objects: &[[u8; 16]]) {
        for &object in objects {
            let keys: Vec<Key> = {
                let mut index = self.index.lock();
                let keys: Vec<Key> = index
                    .entries
                    .range(Key { object, offset: 0, len: 0 }..=Key::whole(object))
                    .map(|(key, _)| *key)
                    .collect();
                for key in &keys {
                    index.remove(key);
                }
                keys
            };
            for key in keys {
                let _ = std::fs::remove_file(self.path(&key));
            }
        }
    }
}

/// Header, one checksum a block, a checksum of both, the body.
fn encode(key: &Key, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER + 4 + body.len().div_ceil(BLOCK) * 4 + body.len());
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&key.object);
    out.extend_from_slice(&key.offset.to_le_bytes());
    out.extend_from_slice(&key.len.to_le_bytes());
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    for block in body.chunks(BLOCK) {
        out.extend_from_slice(&CRC.checksum(block).to_le_bytes());
    }
    let crc = CRC.checksum(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(body);
    out
}

/// Reads an entry, or `slice` of it, checking every block it touches.
fn read_entry(path: &Path, key: &Key, slice: Option<(u64, usize)>) -> Found {
    match try_read(path, key, slice) {
        Ok(Some(bytes)) => Found::Bytes(bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Found::Absent,
        Ok(None) | Err(_) => Found::Damaged,
    }
}

fn try_read(path: &Path, key: &Key, slice: Option<(u64, usize)>) -> io::Result<Option<Vec<u8>>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    let mut head = vec![0u8; HEADER];
    file.read_exact(&mut head)?;
    let body_len = u64::from_le_bytes(head[HEADER - 8..].try_into().unwrap());
    let blocks = body_len.div_ceil(BLOCK as u64);
    // Against the file's size first: a damaged length must not size a buffer.
    if (HEADER as u64 + 4).checked_add(blocks * 4).and_then(|n| n.checked_add(body_len)) != Some(size) {
        return Ok(None);
    }
    head.resize(HEADER + blocks as usize * 4 + 4, 0);
    file.read_exact(&mut head[HEADER..])?;
    let (table, crc) = head.split_at(head.len() - 4);
    let mut expected = Vec::with_capacity(HEADER);
    expected.extend_from_slice(&MAGIC.to_le_bytes());
    expected.extend_from_slice(&VERSION.to_le_bytes());
    expected.extend_from_slice(&key.object);
    expected.extend_from_slice(&key.offset.to_le_bytes());
    expected.extend_from_slice(&key.len.to_le_bytes());
    if CRC.checksum(table).to_le_bytes() != crc || table[..HEADER - 8] != expected[..] {
        return Ok(None);
    }

    let (start, end) = match slice {
        Some((offset, len)) => (offset.min(body_len), offset.saturating_add(len as u64).min(body_len)),
        None => (0, body_len),
    };
    if start == end {
        return Ok(Some(Vec::new()));
    }
    let first = start / BLOCK as u64;
    let from = first * BLOCK as u64;
    let to = end.next_multiple_of(BLOCK as u64).min(body_len);
    file.seek(SeekFrom::Start(head.len() as u64 + from))?;
    let mut body = vec![0u8; (to - from) as usize];
    file.read_exact(&mut body)?;
    for (i, block) in body.chunks(BLOCK).enumerate() {
        let at = HEADER + (first as usize + i) * 4;
        if CRC.checksum(block).to_le_bytes() != table[at..at + 4] {
            return Ok(None);
        }
    }
    body.truncate((end - from) as usize);
    body.drain(..(start - from) as usize);
    Ok(Some(body))
}

/// A store read through a [`DiskCache`]. Only for one whose objects never
/// change: see the module comment.
pub struct DiskCacheStore {
    store: Arc<dyn KvStore>,
    cache: Arc<DiskCache>,
    /// The leased store's identity: two stores with the same names in them
    /// must not answer for each other.
    identity: String,
    root: String,
}

impl DiskCacheStore {
    pub fn new(store: Arc<dyn KvStore>, cache: Arc<DiskCache>, identity: &str, root: &str) -> Self {
        Self { store, cache, identity: identity.to_string(), root: root.to_string() }
    }

    /// `None` for an object that may change.
    fn object(&self, key: &str) -> Option<[u8; 16]> {
        if super::leased::is_lease_object(&self.root, key) {
            return None;
        }
        let mut hash = crate::core::fips::Sha256::new();
        hash.update(self.identity.as_bytes());
        hash.update(&[0]);
        hash.update(key.as_bytes());
        hash.finalize()[..16].try_into().ok()
    }
}

impl KvStore for DiskCacheStore {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let Some(object) = self.object(key) else { return self.store.get(key).await };
            if let Some(bytes) = self.cache.read(object, None).await {
                return Ok(Some(bytes));
            }
            let found = self.store.get(key).await?;
            if let Some(bytes) = &found {
                self.cache.keep(Key::whole(object), bytes);
            }
            Ok(found)
        })
    }

    fn get_range<'a>(&'a self, key: &'a str, offset: u64, len: usize) -> BoxFuture<'a, io::Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let Some(object) = self.object(key) else { return self.store.get_range(key, offset, len).await };
            if let Some(bytes) = self.cache.read(object, Some((offset, len))).await {
                return Ok(Some(bytes));
            }
            let found = self.store.get_range(key, offset, len).await?;
            if let Some(bytes) = &found {
                self.cache.keep(Key { object, offset, len: len as u64 }, bytes);
            }
            Ok(found)
        })
    }

    fn put<'a>(&'a self, key: &'a str, body: Vec<u8>) -> BoxFuture<'a, io::Result<()>> {
        self.store.put(key, body)
    }

    fn delete<'a>(&'a self, keys: Vec<String>) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let objects: Vec<[u8; 16]> = keys.iter().filter_map(|key| self.object(key)).collect();
            let cache = self.cache.clone();
            let _ = tokio::task::spawn_blocking(move || cache.forget(&objects)).await;
            self.store.delete(keys).await
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, io::Result<Vec<ObjectInfo>>> {
        self.store.list(prefix)
    }

    fn get_tagged<'a>(&'a self, key: &'a str) -> BoxFuture<'a, io::Result<Option<(Vec<u8>, String)>>> {
        self.store.get_tagged(key)
    }

    fn put_if<'a>(&'a self, key: &'a str, body: Vec<u8>, condition: PutIf<'a>) -> BoxFuture<'a, io::Result<Option<String>>> {
        self.store.put_if(key, body, condition)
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
