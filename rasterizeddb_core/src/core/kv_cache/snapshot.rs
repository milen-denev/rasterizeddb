//! `SAVE` and the load at open: every database as one file.
//!
//! ```text
//! magic      "RDBKVC01"
//! section*   db u32, then entry* each led by the byte 1, then the byte 0
//! end        db = u32::MAX
//! crc32      over everything above (IEEE, crc32fast)
//!
//! entry      key_len u32, key, expires_at u64, tag u8, payload
//!            tag 0 string   len u32, bytes
//!            tag 1 integer  i64
//!            tag 2 hash     n u64, (len u32, field, len u32, value)*
//!            tag 3 list     n u64, (len u32, bytes)*
//!            tag 4 set      n u64, (len u32, bytes)*
//!            tag 5 zset     n u64, (len u32, member, score f64)*
//!            tag 6 hash     n u64, (len u32, field, len u32, value, at u64)*
//!                           with fields that expire: at 0 is one that does not
//! ```
//!
//! Little-endian throughout, like the engine's other files.
//!
//! **Writing streams.** One shard is encoded under its read lock into a
//! buffer, the buffer goes to the file, and the next shard follows. The save
//! never holds more than one shard's bytes. Writers wait only on the one
//! shard being encoded, never on the whole store. The file is a sibling
//! renamed into place after an fsync, and the directory is fsynced after the
//! rename, so a crash leaves the previous snapshot whole.
//!
//! **Loading verifies first.** The CRC is checked in a first pass over the
//! file before a single key is stored. A torn or truncated snapshot is
//! refused, never loaded in part.
//!
//! The same stream is what `--kv-warm-restart` hands to the next start, inside
//! the file `core::warm_file` describes, which checks it.
//!
//! Like Redis's `BGSAVE`, this is a walk of a live store, not a frozen moment.
//! Each key is consistent, and keys in different shards may come from
//! slightly different instants.

use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::store::{KvCache, Slot, Value, now_ms};
use super::values::{HashVal, ListVal, SetVal, ZSet};
use super::{DATABASES, KvCacheHandle, KvError};

const MAGIC: &[u8; 8] = b"RDBKVC01";
const END: u32 = u32::MAX;

const TAG_STRING: u8 = 0;
const TAG_INTEGER: u8 = 1;
const TAG_HASH: u8 = 2;
const TAG_LIST: u8 = 3;
const TAG_SET: u8 = 4;
const TAG_ZSET: u8 = 5;
/// A hash some of whose fields have a lifetime. A server older than this tag
/// refuses the file rather than load the fields as lasting ones.
const TAG_HASH_DEADLINES: u8 = 6;

/// A writer that keeps the running CRC of what passed through it.
struct Crc<W: Write> {
    inner: W,
    hasher: crc32fast::Hasher,
}

impl<W: Write> Write for Crc<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn encode(out: &mut Vec<u8>, slot: &Slot) {
    out.push(1);
    put_bytes(out, slot.key());
    out.extend_from_slice(&slot.expires_at.to_le_bytes());
    match &slot.value {
        Value::Str => {
            out.push(TAG_STRING);
            put_bytes(out, slot.str_bytes());
        }
        Value::Int(n) => {
            out.push(TAG_INTEGER);
            out.extend_from_slice(&n.to_le_bytes());
        }
        Value::Hash(map) if map.has_deadlines() => {
            out.push(TAG_HASH_DEADLINES);
            out.extend_from_slice(&(map.len() as u64).to_le_bytes());
            for (f, v) in map.iter() {
                put_bytes(out, f);
                put_bytes(out, v);
                out.extend_from_slice(&map.deadline(f).unwrap_or(0).to_le_bytes());
            }
        }
        Value::Hash(map) => {
            out.push(TAG_HASH);
            out.extend_from_slice(&(map.len() as u64).to_le_bytes());
            for (f, v) in map.iter() {
                put_bytes(out, f);
                put_bytes(out, v);
            }
        }
        Value::List(list) => {
            out.push(TAG_LIST);
            out.extend_from_slice(&(list.len() as u64).to_le_bytes());
            for v in list.iter() {
                put_bytes(out, v);
            }
        }
        Value::Set(set) => {
            out.push(TAG_SET);
            out.extend_from_slice(&(set.len() as u64).to_le_bytes());
            for m in set.iter() {
                put_bytes(out, m);
            }
        }
        Value::ZSet(z) => {
            out.push(TAG_ZSET);
            out.extend_from_slice(&(z.len() as u64).to_le_bytes());
            for (score, m) in z.iter() {
                put_bytes(out, m);
                out.extend_from_slice(&score.to_le_bytes());
            }
        }
    }
}

/// Each store as [`write_stream`] found it, with its version as its walk
/// began.
pub(super) type Walked = Vec<(Arc<KvCache>, u64)>;

/// Writes every database's live keys to `out`, in the format above. Returns
/// how many keys.
pub(super) fn write_stream(handle: &KvCacheHandle, out: &mut dyn Write) -> std::io::Result<(usize, Walked)> {
    let now = now_ms();
    let mut keys = 0usize;
    let mut versions = Vec::new();
    let mut w = Crc { inner: out, hasher: crc32fast::Hasher::new() };
    w.write_all(MAGIC)?;
    let mut buf = Vec::with_capacity(64 * 1024);
    for db in 0..DATABASES {
        let Some(store) = handle.existing(db) else {
            continue;
        };
        let version = store.total_version();
        w.write_all(&(db as u32).to_le_bytes())?;
        for cell in store.cells() {
            buf.clear();
            {
                let shard = cell.lock.read();
                for slot in shard.iter() {
                    if !slot.is_expired(now) {
                        encode(&mut buf, slot);
                        keys += 1;
                    }
                }
            }
            w.write_all(&buf)?;
        }
        w.write_all(&[0])?;
        versions.push((store.clone(), version));
    }
    w.write_all(&END.to_le_bytes())?;
    let crc = w.hasher.clone().finalize();
    w.inner.write_all(&crc.to_le_bytes())?;
    Ok((keys, versions))
}

/// Writes every database's live keys. Returns how many keys.
pub fn save(handle: &KvCacheHandle) -> Result<usize, KvError> {
    let path = handle.snapshot_path()?;
    let tmp = path.with_extension("snap.tmp");
    let io = |e: std::io::Error| KvError::Other(format!("{}: {e}", path.display()));
    let (keys, versions) = {
        let file = File::create(&tmp).map_err(io)?;
        let mut out = BufWriter::with_capacity(1 << 20, file);
        let walked = write_stream(handle, &mut out).map_err(io)?;
        let file = out.into_inner().map_err(|e| io(e.into_error()))?;
        file.sync_all().map_err(io)?;
        walked
    };
    fs::rename(&tmp, &path).map_err(io)?;
    if let Some(dir) = path.parent() {
        // The rename is what makes the new file the snapshot; a directory
        // that has not been synced can forget it happened.
        crate::core::sync_path::sync_dir(dir).map_err(io)?;
    }
    // Recorded as saved only once the file is in place.
    for (store, version) in versions {
        store.saved_version.store(version, Ordering::Relaxed);
    }
    Ok(keys)
}

/// Checks a snapshot's magic and CRC without loading it.
fn verify(path: &Path) -> Result<(), KvError> {
    let corrupt = |what: &str| KvError::Other(format!("{} is not a snapshot: {what}", path.display()));
    let io = |e: std::io::Error| KvError::Other(format!("{}: {e}", path.display()));
    let len = fs::metadata(path).map_err(io)?.len();
    if len < (MAGIC.len() + 4 + 4) as u64 {
        return Err(corrupt("too short"));
    }
    let mut r = BufReader::with_capacity(1 << 20, File::open(path).map_err(io)?);
    let mut hasher = crc32fast::Hasher::new();
    let mut remaining = len - 4;
    let mut buf = vec![0u8; 1 << 20];
    let mut first = true;
    while remaining > 0 {
        let n = (remaining as usize).min(buf.len());
        r.read_exact(&mut buf[..n]).map_err(io)?;
        if first {
            if n < MAGIC.len() || &buf[..MAGIC.len()] != MAGIC {
                return Err(corrupt("wrong magic"));
            }
            first = false;
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    let mut trailer = [0u8; 4];
    r.read_exact(&mut trailer).map_err(io)?;
    if hasher.finalize() != u32::from_le_bytes(trailer) {
        return Err(corrupt("checksum mismatch, so it is torn or truncated"));
    }
    Ok(())
}

struct Reader<R: Read> {
    r: R,
}

impl<R: Read> Reader<R> {
    fn exact<const N: usize>(&mut self) -> Option<[u8; N]> {
        let mut b = [0u8; N];
        self.r.read_exact(&mut b).ok()?;
        Some(b)
    }
    fn u8(&mut self) -> Option<u8> {
        self.exact::<1>().map(|b| b[0])
    }
    fn u32(&mut self) -> Option<u32> {
        self.exact::<4>().map(u32::from_le_bytes)
    }
    fn u64(&mut self) -> Option<u64> {
        self.exact::<8>().map(u64::from_le_bytes)
    }
    fn bytes(&mut self) -> Option<Vec<u8>> {
        let len = self.u32()? as usize;
        let mut v = Vec::new();
        // `take` bounds the read by what the file actually holds, so a
        // corrupt length cannot make this allocate gigabytes up front.
        (&mut self.r).take(len as u64).read_to_end(&mut v).ok()?;
        (v.len() == len).then_some(v)
    }
}

fn decode<R: Read>(r: &mut Reader<R>) -> Option<Slot> {
    let key = r.bytes()?;
    let expires_at = r.u64()?;
    let tag = r.u8()?;
    let cap = |n: u64| (n as usize).min(1 << 16);
    Some(match tag {
        TAG_STRING => Slot::string(&key, &r.bytes()?, expires_at),
        TAG_INTEGER => Slot::with_value(&key, Value::Int(r.u64()? as i64), expires_at),
        TAG_HASH | TAG_HASH_DEADLINES => {
            let n = r.u64()?;
            let mut map = HashVal::with_capacity(cap(n));
            for _ in 0..n {
                let f = r.bytes()?;
                let v = r.bytes()?;
                map.insert(&f, &v);
                if tag == TAG_HASH_DEADLINES {
                    let at = r.u64()?;
                    if at != 0 {
                        map.set_deadline(&f, at);
                    }
                }
            }
            Slot::with_value(&key, Value::Hash(Box::new(map)), expires_at)
        }
        TAG_LIST => {
            let n = r.u64()?;
            let mut list = ListVal::new();
            for _ in 0..n {
                list.push_back(&r.bytes()?);
            }
            Slot::with_value(&key, Value::List(Box::new(list)), expires_at)
        }
        TAG_SET => {
            let n = r.u64()?;
            let mut set = SetVal::with_capacity(cap(n));
            for _ in 0..n {
                set.insert(&r.bytes()?);
            }
            Slot::with_value(&key, Value::Set(Box::new(set)), expires_at)
        }
        TAG_ZSET => {
            let n = r.u64()?;
            let mut z = ZSet::new();
            for _ in 0..n {
                let m = r.bytes()?;
                let score = f64::from_le_bytes(r.exact::<8>()?);
                if score.is_nan() {
                    return None;
                }
                z.insert(&m, score);
            }
            Slot::with_value(&key, Value::ZSet(Box::new(z)), expires_at)
        }
        _ => return None,
    })
}

/// What a load came to, in keys.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Loaded {
    pub restored: usize,
    /// Expired since they were written.
    pub expired: usize,
    /// Past `maxmemory`, or the server is near its memory limit.
    pub no_room: usize,
}

/// Loads `path` into the handle's databases. Returns how many keys were
/// restored and how many had expired since the save. `behind`: on a thread
/// that alone may hold the handle by now, and stops when it does.
pub fn load(handle: &KvCacheHandle, path: &Path, behind: bool) -> Result<(usize, usize), KvError> {
    verify(path)?;
    let file = File::open(path).map_err(|e| KvError::Other(format!("{}: {e}", path.display())))?;
    let loaded = read_stream(handle, file, false, behind)
        .map_err(|what| KvError::Other(format!("{} is not a snapshot: {what}", path.display())))?;
    Ok((loaded.restored, loaded.expired))
}

/// Loads what a stop handed over (`core::warm_file`, which has checked it)
/// into the handle's databases, within the bounds of now: this start may have
/// been given less memory. The stores count as not saved, for no file of
/// theirs is left.
pub(super) fn load_handed_over(handle: &KvCacheHandle, payload: impl Read, behind: bool) -> Result<Loaded, String> {
    read_stream(handle, payload, true, behind)
}

/// Empties every store: a load that did not succeed leaves none of its keys.
pub(super) fn empty(handle: &KvCacheHandle) {
    for db in 0..DATABASES {
        if let Some(store) = handle.existing(db) {
            store.flush();
        }
    }
}

/// Reads a whole stream into the handle's databases, or leaves them empty.
fn read_stream(handle: &KvCacheHandle, stream: impl Read, handed_over: bool, behind: bool) -> Result<Loaded, String> {
    let loaded = read_entries(handle, stream, handed_over, behind);
    if loaded.is_err() {
        empty(handle);
    }
    loaded
}

fn read_entries(handle: &KvCacheHandle, stream: impl Read, handed_over: bool, behind: bool) -> Result<Loaded, String> {
    let mut r = Reader { r: BufReader::with_capacity(1 << 20, stream) };
    if r.exact::<8>().as_ref() != Some(MAGIC) {
        return Err("no magic".into());
    }
    let now = now_ms();
    let mut loaded = Loaded::default();
    // What the bound counts: a store, or the sixteen where they share one.
    let shared = handle.inner().held.is_some();
    let mut used = 0usize;
    loop {
        let db = r.u32().ok_or("missing database header")?;
        if db == END {
            break;
        }
        let db = db as usize;
        if db >= DATABASES {
            return Err(format!("database {db} is out of range"));
        }
        let store = handle.db(db);
        if !shared {
            used = 0;
        }
        let mut entries = 0u32;
        loop {
            match r.u8() {
                Some(0) => break,
                Some(1) => {}
                _ => return Err(format!("database {db}: malformed entry marker")),
            }
            entries = entries.wrapping_add(1);
            if behind && entries % 1024 == 0 && Arc::strong_count(handle.inner()) == 1 {
                return Err("the database was closed meanwhile".into());
            }
            let slot = decode(&mut r).ok_or_else(|| format!("database {db}: malformed entry"))?;
            if slot.is_expired(now) {
                loaded.expired += 1;
                continue;
            }
            if handed_over {
                let (cost, max) = (slot.cost(), super::max_memory());
                if (max != 0 && used.saturating_add(cost) > max) || crate::core::memory_guard::near_limit(cost) {
                    loaded.no_room += 1;
                    continue;
                }
                used += cost;
            }
            let h = store.hash(slot.key());
            store.cell(h).lock.write().put(h, slot);
            loaded.restored += 1;
        }
        if !handed_over {
            store
                .saved_version
                .store(store.total_version(), Ordering::Relaxed);
        }
    }
    Ok(loaded)
}
