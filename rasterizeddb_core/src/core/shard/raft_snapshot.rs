//! In-band snapshots and log compaction for a Raft group's replicas
//! (docs/certified-replication.md §9, "Snapshots and log compaction").
//!
//! **What a snapshot is.** The leader's data directory copied live, one
//! database at a time, each copy made consistent by replaying its own log
//! (the branch copy, `copy_live`), plus the machine's *point*: the log index
//! it reflects at least (`index`) and what the machine keeps besides the
//! data (certified replication's window). Each copy may also hold entries
//! after `index`; replay sorts them out exactly once, as after a restart:
//! - an entry applied by an apply transaction carries its index in the
//!   database's `__rdb_shard_applied`, which the copy holds;
//! - an entry of the leader's own commit is in the copy when its
//!   transaction committed there, which the copied transaction status says,
//!   for every transaction id below the first id the replica issues after
//!   the install (its *horizon*, [`Installed`]). That id is also past every
//!   one this node had issued before the install: its entries of that time may
//!   still be in the log, and an id used twice would answer for both.
//!
//! **How it travels.** The Raft `Snapshot` message carries a descriptor
//! ([`SnapData::Transfer`]): the snapshot's id, the leader's root, the
//! machine's point, every file with its length and SHA-256. The replica
//! fetches the files in chunks over the group's own mTLS link ([`serve_chunk`],
//! [`fetch`]), resuming a file it already holds whole, verifies each, and
//! only then hands the message to Raft.
//!
//! **How it is installed.** Raft's contract installs a snapshot before it
//! persists it; the data cannot be swapped under an open catalogue, so the
//! install is a record ([`INSTALL`], synced) and a restart. At the next
//! start, before the catalogue opens, [`finish_install`] moves the old data
//! aside and the fetched copy in, in two phases each redone whole after a
//! crash, then forgets the old data.
//!
//! **Compaction.** The log is cut through a *checkpoint* (an index and the
//! machine's point there, recorded every so many entries) once the data is
//! synced through it and every own commit at or below it settled; a leader
//! keeps what its followers still need, unless one is far behind (it will
//! take a snapshot). `--raft-log-keep 0` turns compaction off.

use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use rasterizeddb_raft::{Index, NodeId};
use crate::core::fips::Sha256;
use crate::core::ledger_hooks::{SIDECAR_SUBDIR, SidecarPart, claim_sidecar_dir, default_sidecar_dir, is_key_file, sidecar_dir};

/// The tag of a chunk request on the Raft link: never a Raft message's
/// first byte (the codec's tags are small).
pub const CHUNK_MAGIC: &[u8; 4] = b"\xF7RSC";
const DATA_MAGIC: &[u8; 4] = b"RSNP";
const DATA_VERSION: u8 = 1;
const CHUNK: u64 = 4 << 20;

/// Under `<root>/raft/`: what this node built, what it fetches, the
/// install in progress, the record of the last one, the old data on its way
/// out.
const BUILT_DIR: &str = "snapshots";
const INCOMING_DIR: &str = "incoming";
pub const INSTALL: &str = "install";
const SWAPPED: &str = "install.swapped";
pub const INSTALLED: &str = "installed";
/// An install whose copied prepared transactions are still to be dropped.
const FRESH: &str = "installed.fresh";
const RETIRED_DIR: &str = "retired";
/// An install whose ledger files are still to be put in place
/// ([`adopt_ledgers`]), and what this node's own data had of them.
const ADOPT: &str = "installed.ledgers";
const OWN_LEDGERS: &str = "ledgers.own";
/// An install whose vaults' keys are still to be held against their rows
/// ([`settle_vaults`]).
const SETTLE: &str = "installed.vaults";
const COMPLETE: &str = ".complete";
/// In a snapshot, beside the databases: which snapshot, and where the leader's
/// own transaction ids begin in each database ([`Installed::floors`]).
const FLOORS: &str = "rdb_raft_floors";

/// One file of a snapshot, relative to the root (`/`-separated).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileEntry {
    pub path: String,
    pub len: u64,
    pub sha256: [u8; 32],
}

/// What a snapshot's data holds (the Raft store keeps it as the snapshot's
/// data, and the `Snapshot` message carries it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapData {
    /// A local compaction's: the machine's point only.
    Point { point: Vec<u8> },
    /// One to send: where to fetch the copy, and the point.
    /// `beside`: the ledger files that go where the replica keeps its own.
    /// Last in the descriptor, where an older build does not look: it would
    /// put them with its data, wherever it keeps its own.
    Transfer { id: String, source: NodeId, source_root: String, point: Vec<u8>, files: Vec<FileEntry>, beside: Vec<FileEntry> },
}

struct W(Vec<u8>);
impl W {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.u64(b.len() as u64);
        self.0.extend_from_slice(b);
    }
    fn marks(&mut self, marks: &HashMap<String, u64>) {
        let mut all: Vec<_> = marks.iter().collect();
        all.sort();
        self.u64(all.len() as u64);
        for (name, at) in all {
            self.bytes(name.as_bytes());
            self.u64(*at);
        }
    }
    fn files(&mut self, files: &[FileEntry]) {
        self.u64(files.len() as u64);
        for f in files {
            self.bytes(f.path.as_bytes());
            self.u64(f.len);
            self.0.extend_from_slice(&f.sha256);
        }
    }
}

struct R<'a>(&'a [u8], usize);
impl R<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], String> {
        let end = self.1.checked_add(n).filter(|e| *e <= self.0.len()).ok_or("a truncated raft snapshot descriptor")?;
        let s = &self.0[self.1..end];
        self.1 = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let n = self.u64()?;
        if n > (1 << 34) {
            return Err("a raft snapshot descriptor field is implausibly long".into());
        }
        Ok(self.take(n as usize)?.to_vec())
    }
    /// `None` at the end: an older build wrote none.
    fn marks(&mut self) -> Result<Option<HashMap<String, u64>>, String> {
        if self.1 == self.0.len() {
            return Ok(None);
        }
        let n = self.u64()?;
        (0..n).map(|_| Ok((self.string()?, self.u64()?))).collect::<Result<_, String>>().map(Some)
    }
    fn files(&mut self) -> Result<Vec<FileEntry>, String> {
        let n = self.u64()?;
        let mut files = Vec::with_capacity(n.min(1 << 16) as usize);
        for _ in 0..n {
            let path = self.string()?;
            let len = self.u64()?;
            let sha256: [u8; 32] = self.take(32)?.try_into().unwrap();
            if !safe_relative(&path) {
                return Err(format!("a raft snapshot names an unsafe path: {path:?}"));
            }
            files.push(FileEntry { path, len, sha256 });
        }
        Ok(files)
    }
    fn string(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?).map_err(|_| "a raft snapshot descriptor holds a name that is not UTF-8".to_string())
    }
}

impl SnapData {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = W(DATA_MAGIC.to_vec());
        w.u8(DATA_VERSION);
        match self {
            SnapData::Point { point } => {
                w.u8(0);
                w.bytes(point);
            }
            SnapData::Transfer { id, source, source_root, point, files, beside } => {
                w.u8(1);
                w.bytes(id.as_bytes());
                w.u64(*source);
                w.bytes(source_root.as_bytes());
                w.bytes(point);
                w.files(files);
                if !beside.is_empty() {
                    w.files(beside);
                }
            }
        }
        w.0
    }

    /// `None` for empty data (a witness's position-only snapshot, or no
    /// snapshot data at all).
    pub fn decode(b: &[u8]) -> Result<Option<SnapData>, String> {
        if b.is_empty() {
            return Ok(None);
        }
        let mut r = R(b, 0);
        if r.take(4)? != DATA_MAGIC {
            return Err("not a raft snapshot descriptor".into());
        }
        let v = r.u8()?;
        if v != DATA_VERSION {
            return Err(format!("a raft snapshot descriptor of version {v}; this build reads {DATA_VERSION}"));
        }
        let d = match r.u8()? {
            0 => SnapData::Point { point: r.bytes()? },
            1 => {
                let id = r.string()?;
                let source = r.u64()?;
                let source_root = r.string()?;
                let point = r.bytes()?;
                let files = r.files()?;
                let beside = if r.1 < b.len() { r.files()? } else { Vec::new() };
                SnapData::Transfer { id, source, source_root, point, files, beside }
            }
            k => return Err(format!("a raft snapshot descriptor of kind {k}")),
        };
        Ok(Some(d))
    }

    pub fn point(&self) -> &[u8] {
        match self {
            SnapData::Point { point } | SnapData::Transfer { point, .. } => point,
        }
    }
}

/// A relative path with no way out of the directory it is joined to.
fn safe_relative(p: &str) -> bool {
    !p.is_empty()
        && !p.starts_with('/')
        && !p.contains('\\')
        && !p.contains('\0')
        && p.split('/').all(|c| !c.is_empty() && c != "." && c != "..")
        && !p.contains(':')
}

pub(super) fn raft_dir(root: &Path) -> PathBuf {
    root.join("raft")
}

fn io_err(path: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |e| format!("{}: {e}", path.display())
}

fn sha_of(path: &Path) -> Result<(u64, [u8; 32]), String> {
    sha_of_reader(std::fs::File::open(path).map_err(io_err(path))?).map_err(io_err(path))
}

fn sha_of_reader(mut f: impl Read) -> std::io::Result<(u64, [u8; 32])> {
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    let mut len = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        len += n as u64;
    }
    Ok((len, h.finalize()))
}

/// Every file under `dir`, relative and `/`-separated, sorted.
fn walk(dir: &Path) -> Result<Vec<String>, String> {
    fn go(base: &Path, at: &Path, out: &mut Vec<String>) -> Result<(), String> {
        for e in std::fs::read_dir(at).map_err(io_err(at))?.flatten() {
            let p = e.path();
            let t = e.file_type().map_err(io_err(&p))?;
            if t.is_dir() {
                go(base, &p, out)?;
            } else if t.is_file() {
                let rel = p.strip_prefix(base).map_err(|e| e.to_string())?;
                let s: Vec<String> = rel.components().map(|c| c.as_os_str().to_string_lossy().into_owned()).collect();
                out.push(s.join("/"));
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    go(dir, dir, &mut out)?;
    out.sort();
    Ok(out)
}

fn sync_dir(dir: &Path) -> Result<(), String> {
    crate::core::sync_path::sync_dir(dir).map(|_| ()).map_err(io_err(dir))
}

/// Writes `dir/name` durably, replacing it whole.
pub(super) fn write_durably(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(io_err(dir))?;
    let tmp = dir.join(format!("{name}.tmp"));
    let path = dir.join(name);
    let mut f = std::fs::File::create(&tmp).map_err(io_err(&tmp))?;
    f.write_all(bytes).map_err(io_err(&tmp))?;
    f.sync_all().map_err(io_err(&tmp))?;
    drop(f);
    std::fs::rename(&tmp, &path).map_err(io_err(&path))?;
    sync_dir(dir)
}

// ------------------------------------------------------------ the leader

/// A snapshot this node built: its directory, the files it may hand out, and
/// those handed out that are not in it (wrapped keys, which are not copied
/// onto another disk for this).
struct Built {
    dir: PathBuf,
    files: HashMap<String, u64>,
    beside: HashMap<String, SidecarPart>,
}

/// Snapshots this node built and serves, by id.
static BUILT: std::sync::LazyLock<std::sync::Mutex<HashMap<String, Built>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

/// Builds a snapshot of every database of `catalog` at least as of `index`
/// (the machine's point `point` there): the live copies under
/// `<root>/raft/snapshots/<id>/`, and the descriptor to send.
#[cfg(feature = "db_branching")]
pub async fn build(
    catalog: &crate::core::database::catalog::DatabaseCatalog,
    node: NodeId,
    index: Index,
    point: Vec<u8>,
) -> Result<Vec<u8>, String> {
    let root = PathBuf::from(catalog.root_path().ok_or("a raft snapshot needs a catalogue on disk")?);
    // Every own commit at or below the point has landed: the copy then
    // holds each of them, as the point says.
    let waited = std::time::Instant::now();
    while !super::raft_apply::settled_through(index) {
        if waited.elapsed() > std::time::Duration::from_secs(60) {
            return Err(format!("this node's own commits through {index} did not settle within a minute"));
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let id = format!("snap-{index}-{:08x}", fastrand::u32(..));
    let base = raft_dir(&root).join(BUILT_DIR);
    // One built snapshot at a time: older ones go (a replica still
    // fetching one asks again and gets this).
    retire_built(&base);
    let out = base.join(&id);
    std::fs::create_dir_all(&out).map_err(io_err(&out))?;
    let mut names = catalog.names();
    names.sort();
    let mut beside: HashMap<String, SidecarPart> = HashMap::new();
    for name in &names {
        #[cfg(feature = "tde")]
        if crate::core::tde::is_customer_controlled(&root, name) {
            return Err(format!(
                "database {name} is customer-controlled: its files are encrypted under its own key, which a \
                 snapshot cannot carry; relocate the replica from a backup"
            ));
        }
        let src = catalog.directory_of(name).ok_or("a raft snapshot needs a catalogue on disk")?;
        let rel = if name == catalog.default_name() { PathBuf::new() } else { PathBuf::from(name) };
        let dest = out.join(&rel);
        std::fs::create_dir_all(&dest).map_err(io_err(&dest))?;
        let store = src.to_string_lossy();
        let mut parts = crate::core::ledger_hooks::member_logs(&store)?;
        crate::core::database::catalog::branch::copy_for_snapshot(&src, &dest)
            .await
            .map_err(|e| format!("copying database {name} for a raft snapshot: {e}"))?;
        // After the rows, or a row could come without its key.
        parts.extend(crate::core::ledger_hooks::member_keys(&store)?);
        let under = if rel.as_os_str().is_empty() { String::new() } else { format!("{name}/") };
        beside.extend(parts.into_iter().map(|(file, part)| (format!("{under}{SIDECAR_SUBDIR}/{file}"), part)));
    }
    // An older build's replica left the file among its data, and it came along
    // with the copy: written over, or the next one reads it.
    let own = Installed::load(&root)?.unwrap_or_default().horizons;
    let own = own.into_iter().map(|(name, at)| (if name == catalog.default_name() { String::new() } else { name }, at)).collect();
    let mut w = W(Vec::new());
    w.bytes(id.as_bytes());
    w.marks(&own);
    std::fs::write(out.join(FLOORS), &w.0).map_err(io_err(&out))?;
    let (out2, id2) = (out.clone(), id.clone());
    let (files, listed, beside) = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let mut files = Vec::new();
        for path in walk(&out2)? {
            let (len, sha256) = sha_of(&out2.join(&path))?;
            files.push(FileEntry { path, len, sha256 });
        }
        let mut listed = Vec::new();
        for (path, part) in &beside {
            let (len, sha256) = match part {
                SidecarPart::Bytes(b) => (b.len() as u64, sha_of_reader(b.as_slice()).map_err(|e| e.to_string())?.1),
                SidecarPart::Start(file, len) => {
                    let f = std::fs::File::open(file).map_err(io_err(file))?;
                    let (read, sha256) = sha_of_reader(f.take(*len)).map_err(io_err(file))?;
                    if read != *len {
                        return Err(format!("{}: it was cut while a raft snapshot was made", file.display()));
                    }
                    (read, sha256)
                }
            };
            listed.push(FileEntry { path: path.clone(), len, sha256 });
        }
        Ok((files, listed, beside))
    })
    .await
    .map_err(|e| e.to_string())??;
    let bytes: u64 = files.iter().chain(&listed).map(|f| f.len).sum();
    log::info!("raft snapshot {id2} built at index {index}: {} databases, {} files, {bytes} bytes", names.len(), files.len() + listed.len());
    let served = files.iter().chain(&listed).map(|f| (f.path.clone(), f.len)).collect();
    BUILT.lock().unwrap().insert(id.clone(), Built { dir: out, files: served, beside });
    Ok(SnapData::Transfer { id, source: node, source_root: root.to_string_lossy().into_owned(), point, files, beside: listed }.encode())
}

#[cfg(not(feature = "db_branching"))]
pub async fn build(
    _catalog: &crate::core::database::catalog::DatabaseCatalog,
    _node: NodeId,
    _index: Index,
    _point: Vec<u8>,
) -> Result<Vec<u8>, String> {
    Err("raft snapshots need a build with db_branching (the live copy)".to_string())
}

fn retire_built(base: &Path) {
    let mut built = BUILT.lock().unwrap();
    for (_, b) in built.drain() {
        let _ = std::fs::remove_dir_all(b.dir);
    }
    // And any a previous run left.
    if let Ok(rd) = std::fs::read_dir(base) {
        for e in rd.flatten() {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}

/// Answers a chunk request from a peer (the link is mTLS between the
/// group's members, so only they ask): `0` and the bytes, or `1` and why.
pub fn serve_chunk(req: &[u8]) -> Vec<u8> {
    let answer = (|| -> Result<Vec<u8>, String> {
        let mut r = R(req, 0);
        if r.take(4)? != CHUNK_MAGIC {
            return Err("not a chunk request".into());
        }
        let id = r.string()?;
        let path = r.string()?;
        let offset = r.u64()?;
        let len = r.u64()?.min(CHUNK);
        let (full, n) = {
            let built = BUILT.lock().unwrap();
            let b = built.get(&id).ok_or_else(|| format!("snapshot {id} is no longer served here"))?;
            let size = *b.files.get(&path).ok_or_else(|| format!("{path} is not part of snapshot {id}"))?;
            if offset > size {
                return Err(format!("{path}: offset {offset} past its end"));
            }
            let n = len.min(size - offset) as usize;
            match b.beside.get(&path) {
                Some(SidecarPart::Bytes(all)) => return Ok(all[offset as usize..][..n].to_vec()),
                Some(SidecarPart::Start(file, _)) => (file.clone(), n),
                None => (b.dir.join(&path), n),
            }
        };
        let mut f = std::fs::File::open(&full).map_err(io_err(&full))?;
        f.seek(SeekFrom::Start(offset)).map_err(io_err(&full))?;
        let mut buf = vec![0u8; n];
        f.read_exact(&mut buf).map_err(io_err(&full))?;
        Ok(buf)
    })();
    match answer {
        Ok(mut b) => {
            b.insert(0, 0);
            b
        }
        Err(e) => {
            let mut b = vec![1u8];
            b.extend_from_slice(e.as_bytes());
            b
        }
    }
}

fn chunk_request(id: &str, path: &str, offset: u64) -> Vec<u8> {
    let mut w = W(CHUNK_MAGIC.to_vec());
    w.bytes(id.as_bytes());
    w.bytes(path.as_bytes());
    w.u64(offset);
    w.u64(CHUNK);
    w.0
}

// ------------------------------------------------------------ the replica

/// Asks a peer for one chunk: the bytes, or why not.
pub type ChunkFetcher = std::sync::Arc<
    dyn Fn(NodeId, Vec<u8>) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> + Send + Sync,
>;

fn incoming(root: &Path, id: &str) -> PathBuf {
    raft_dir(root).join(INCOMING_DIR).join(id)
}

/// Where another member's wrapped keys for the database at `store` wait for
/// the restart, when this node keeps such files outside its data
/// (`RDB_LEDGER_DIR`): beside them, not with the data.
fn keys_outside(store: &Path) -> Option<PathBuf> {
    let dir = sidecar_dir(&store.to_string_lossy());
    if dir.starts_with(store) {
        return None;
    }
    let mut name = dir.file_name()?.to_os_string();
    name.push(".incoming");
    Some(dir.with_file_name(name))
}

/// The database directory of a ledger file `path` of a snapshot.
fn ledger_store(root: &Path, path: &str) -> Option<PathBuf> {
    match path.split('/').collect::<Vec<_>>()[..] {
        [SIDECAR_SUBDIR, _] => Some(root.to_path_buf()),
        [db, SIDECAR_SUBDIR, _] => Some(root.join(db)),
        _ => None,
    }
}

/// What of this node's root holds the ledger files of `stores`, when they are
/// kept elsewhere (`dir_of`, [`sidecar_dir`]) but still under the root: an
/// install leaves it. Refused where a database's directory holds them, which
/// goes with the old data.
fn ledgers_in_root(root: &Path, stores: &BTreeSet<PathBuf>, dir_of: impl Fn(&Path) -> PathBuf) -> Result<BTreeSet<String>, String> {
    use crate::core::database::copy_check::STATUS_FILE;
    // Neither need be there yet, nor be spelled alike.
    fn real(p: &Path) -> PathBuf {
        let p = std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
        p.ancestors()
            .find_map(|a| Some(a.canonicalize().ok()?.join(p.strip_prefix(a).ok()?)))
            .unwrap_or_else(|| p.clone())
    }
    let base = real(root);
    let mut kept = BTreeSet::new();
    for store in stores {
        let dir = dir_of(store);
        if dir == default_sidecar_dir(&store.to_string_lossy()) {
            continue;
        }
        let dir = real(&dir);
        let Ok(rest) = dir.strip_prefix(&base) else { continue };
        let Some(first) = rest.components().next().map(|c| c.as_os_str().to_string_lossy().into_owned()) else { continue };
        let at = root.join(&first);
        if stores.contains(&at) || at.join(STATUS_FILE).is_file() {
            return Err(format!(
                "this node keeps its ledger files in {}, inside the directory of database {first}, which a raft \
                 snapshot replaces: set RDB_LEDGER_DIR (or `ledger_dir`) to a directory outside {} and move them there",
                dir.display(),
                root.display()
            ));
        }
        if rest.components().count() == 1 {
            kept.insert(format!("{first}.incoming"));
        }
        kept.insert(first);
    }
    Ok(kept)
}

/// Every database directory of a snapshot with `files`, and of this node.
fn stores_of<'a>(root: &Path, files: impl Iterator<Item = &'a FileEntry>) -> Result<BTreeSet<PathBuf>, String> {
    use crate::core::database::copy_check::STATUS_FILE;
    let mut stores: BTreeSet<PathBuf> =
        files.filter_map(|f| f.path.split_once('/')).map(|(db, _)| root.join(db)).chain([root.to_path_buf()]).collect();
    stores.remove(&root.join(SIDECAR_SUBDIR));
    for e in std::fs::read_dir(root).map_err(io_err(root))?.flatten() {
        if e.path().join(STATUS_FILE).is_file() {
            stores.insert(e.path());
        }
    }
    Ok(stores)
}

/// Where the fetched file `path` of a snapshot goes: into `dir`, but keys.
fn place(root: &Path, dir: &Path, path: &str) -> PathBuf {
    let name = path.rsplit('/').next().unwrap_or(path);
    match ledger_store(root, path).filter(|_| is_key_file(name)).and_then(|store| keys_outside(&store)) {
        Some(outside) => outside.join(name),
        None => dir.join(path),
    }
}

/// Fetches every file `data` names from `from` into this node's incoming
/// directory, verifying each, then points the copies' storage at this
/// node's own root. Idempotent: a file already held whole is kept.
pub async fn fetch(root: &Path, from: NodeId, data: &[u8], ask: ChunkFetcher) -> Result<(), String> {
    let Some(SnapData::Transfer { id, source_root, files, beside, .. }) = SnapData::decode(data)? else {
        return Err("a raft snapshot with nothing to fetch".into());
    };
    let dir = incoming(root, &id);
    if dir.join(COMPLETE).is_file() {
        return Ok(());
    }
    // Only this snapshot's directory stays: an older one's fetch is dead.
    if let Ok(rd) = std::fs::read_dir(raft_dir(root).join(INCOMING_DIR)) {
        for e in rd.flatten() {
            if e.path() != dir {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
    let total: u64 = files.iter().chain(&beside).map(|f| f.len).sum();
    log::info!("raft snapshot {id}: fetching {} files, {total} bytes, from node {from}", files.len() + beside.len());
    let started = std::time::Instant::now();
    // Each its own directory before anything goes there: the paths of two
    // databases can give one name.
    for store in files.iter().chain(&beside).filter_map(|f| ledger_store(root, &f.path)).collect::<BTreeSet<_>>() {
        claim_sidecar_dir(&store.to_string_lossy())?;
    }
    let stores = stores_of(root, files.iter().chain(&beside))?;
    ledgers_in_root(root, &stores, |s| sidecar_dir(&s.to_string_lossy()))?;
    // Keys of a fetch that came to nothing: not this snapshot's.
    for old in stores.iter().filter_map(|s| keys_outside(s)).filter(|d| d.is_dir()) {
        std::fs::remove_dir_all(&old).map_err(io_err(&old))?;
    }
    for f in files.iter().chain(&beside) {
        let dest = place(root, &dir, &f.path);
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent).map_err(io_err(parent))?;
        }
        if dest.is_file() && sha_of(&dest).ok() == Some((f.len, f.sha256)) {
            continue;
        }
        let part = dest.with_extension("rsnp-part");
        let mut out = std::fs::File::create(&part).map_err(io_err(&part))?;
        let mut offset = 0u64;
        while offset < f.len {
            let answer = ask(from, chunk_request(&id, &f.path, offset)).await?;
            match answer.split_first() {
                Some((0, bytes)) if !bytes.is_empty() => {
                    out.write_all(bytes).map_err(io_err(&part))?;
                    offset += bytes.len() as u64;
                }
                Some((1, why)) => return Err(format!("node {from}: {}", String::from_utf8_lossy(why))),
                _ => return Err(format!("node {from} sent an empty or malformed chunk of {}", f.path)),
            }
        }
        out.sync_all().map_err(io_err(&part))?;
        drop(out);
        if sha_of(&part)? != (f.len, f.sha256) {
            let _ = std::fs::remove_file(&part);
            return Err(format!("{} arrived damaged (its SHA-256 does not match)", f.path));
        }
        std::fs::rename(&part, &dest).map_err(io_err(&dest))?;
    }
    // The copies name the leader's directories; here they live under this
    // root.
    let mut dbs: Vec<String> = files.iter().filter_map(|f| f.path.split_once('/').map(|(d, _)| d.to_string())).collect();
    dbs.sort();
    dbs.dedup();
    #[cfg(feature = "db_branching")]
    {
        use crate::core::database::catalog::branch::repoint_copy;
        repoint_copy(&dir, root, Path::new(&source_root)).map_err(|e| e.to_string())?;
        for d in &dbs {
            if dir.join(d).is_dir() {
                repoint_copy(&dir.join(d), &root.join(d), &Path::new(&source_root).join(d)).map_err(|e| e.to_string())?;
            }
        }
    }
    let _ = (&dbs, &source_root);
    write_durably(&dir, COMPLETE, b"")?;
    log::info!("raft snapshot {id}: fetched in {:.1}s", started.elapsed().as_secs_f64());
    Ok(())
}

/// The install record: written (synced) by the machine's `restore`,
/// before Raft persists the snapshot, and acted on at the next start.
/// `issued`: per database, by directory relative to the root (empty: the
/// root), an id past every one this node has issued.
pub fn record_install(root: &Path, index: Index, data: &[u8], issued: &HashMap<String, u64>) -> Result<(), String> {
    let Some(SnapData::Transfer { id, source, files, beside, .. }) = SnapData::decode(data)? else {
        return Err("a raft snapshot with no data to install".into());
    };
    // Said here: the start that installs does not know where they are.
    let stores = stores_of(root, files.iter().chain(&beside))?;
    let ledgers = ledgers_in_root(root, &stores, |s| sidecar_dir(&s.to_string_lossy()))?;
    if !incoming(root, &id).join(COMPLETE).is_file() {
        return Err(format!("raft snapshot {id} is not fetched whole"));
    }
    let mut w = W(Vec::new());
    w.bytes(id.as_bytes());
    w.u64(source);
    w.u64(index);
    w.marks(issued);
    w.marks(&ledgers.into_iter().map(|name| (name, 0)).collect());
    write_durably(&raft_dir(root), INSTALL, &w.0)
}

/// What [`record_install`] is told of this node's ids.
pub fn issued(catalog: &crate::core::database::catalog::DatabaseCatalog) -> HashMap<String, u64> {
    let relative = |name: &str| if name == catalog.default_name() { String::new() } else { name.to_string() };
    catalog.all().iter().map(|db| (relative(&db.name), db.transactions.next_id())).collect()
}

/// What the last install left: whose copy it was, as of which index, and
/// per database the first transaction id this node issued after it (ids
/// below it are the source's, and their outcome is in the copy).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Installed {
    pub source: NodeId,
    pub index: Index,
    /// From an install to the first start after it, the default database is
    /// under the empty name.
    pub horizons: HashMap<String, u64>,
    /// The same of the source: its own ids begin here, where it had installed
    /// a snapshot itself. The ids below are in its copy with the outcomes of
    /// the node that one came from.
    pub floors: HashMap<String, u64>,
}

impl Installed {
    /// Whether the outcome recorded here for transaction `tx` of `node` says
    /// if its entry is in the data this node installed.
    pub fn copy_decides(&self, node: NodeId, database: &str, tx: u64) -> bool {
        self.source == node
            && self.horizons.get(database).is_some_and(|h| tx < *h)
            && self.floors.get(database).is_none_or(|floor| tx >= *floor)
    }

    fn encode(&self) -> Vec<u8> {
        let mut w = W(Vec::new());
        w.u64(self.source);
        w.u64(self.index);
        w.marks(&self.horizons);
        w.marks(&self.floors);
        w.0
    }

    fn decode(b: &[u8]) -> Result<Installed, String> {
        let mut r = R(b, 0);
        let source = r.u64()?;
        let index = r.u64()?;
        let horizons = r.marks()?.ok_or("a truncated record of the installed raft snapshot")?;
        Ok(Installed { source, index, horizons, floors: r.marks()?.unwrap_or_default() })
    }

    /// Reads the record under `root`, if an install ever happened.
    pub fn load(root: &Path) -> Result<Option<Installed>, String> {
        match std::fs::read(raft_dir(root).join(INSTALLED)) {
            Ok(b) => Installed::decode(&b).map(Some),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", raft_dir(root).join(INSTALLED).display())),
        }
    }
}

/// At start, before the catalogue opens: finishes an install a snapshot
/// left (the old data aside, the fetched copy in), redoing a phase a crash
/// cut short. `true` when one was finished; [`record_horizons`] must then
/// run once the catalogue is open, before anything else starts a
/// transaction.
///
/// `clone`: this node copies another shard, whose place in the cluster it
/// does not take: its own map, epoch and ranges stay ([`OF_THE_SHARD`]).
pub fn finish_install(root: &Path, clone: bool) -> Result<bool, String> {
    let rdir = raft_dir(root);
    let rec = match std::fs::read(rdir.join(INSTALL)) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("{}: {e}", rdir.join(INSTALL).display())),
    };
    let mut r = R(&rec, 0);
    let id = r.string()?;
    let source = r.u64()?;
    let index = r.u64()?;
    let issued = r.marks()?.unwrap_or_default();
    let ledgers = r.marks()?.unwrap_or_default();
    let kept = |name: &std::ffi::OsStr| {
        KEPT.iter().any(|k| name == *k)
            || (clone && OF_THE_SHARD.iter().any(|k| name == *k))
            || ledgers.keys().any(|k| name == k.as_str())
    };
    let staged = incoming(root, &id);
    let retired = rdir.join(RETIRED_DIR);
    if !rdir.join(SWAPPED).is_file() {
        if !staged.join(COMPLETE).is_file() {
            return Err(format!("the raft snapshot {id} to install is not in {}", staged.display()));
        }
        // Phase 1: everything of the old data aside (the raft directory
        // stays). Redone whole: nothing of the new copy is in place yet.
        std::fs::create_dir_all(&retired).map_err(io_err(&retired))?;
        for e in std::fs::read_dir(root).map_err(io_err(root))?.flatten() {
            if kept(&e.file_name()) {
                continue;
            }
            let to = retired.join(e.file_name());
            if to.exists() {
                remove_any(&to)?;
            }
            std::fs::rename(e.path(), &to).map_err(io_err(&e.path()))?;
        }
        sync_dir(root)?;
        write_durably(&rdir, SWAPPED, b"")?;
    }
    let floors = read_floors(&staged.join(FLOORS), &id)?;
    // Phase 2: the copy in. Redone: what was moved is gone from `staged`.
    if staged.is_dir() {
        for e in std::fs::read_dir(&staged).map_err(io_err(&staged))?.flatten() {
            if e.file_name() == COMPLETE || e.file_name() == FLOORS || kept(&e.file_name()) {
                continue;
            }
            let to = root.join(e.file_name());
            std::fs::rename(e.path(), &to).map_err(io_err(&e.path()))?;
        }
        sync_dir(root)?;
    }
    // Before the old data goes: keys may be in it that are nowhere else.
    keep_own_ledgers(&rdir, &retired)?;
    write_durably(&rdir, ADOPT, b"")?;
    // The record of what came in. The horizons are settled here, before a
    // database opens: read after, a crash in between had the next start take
    // a higher one, and ids this node had used itself went as the source's.
    let installed = Installed { source, index, horizons: first_ids(root, &retired, &issued)?, floors };
    write_durably(&rdir, FRESH, b"")?;
    write_durably(&rdir, INSTALLED, &installed.encode())?;
    std::fs::remove_file(rdir.join(INSTALL)).map_err(io_err(&rdir.join(INSTALL)))?;
    let _ = std::fs::remove_file(rdir.join(SWAPPED));
    sync_dir(&rdir)?;
    let _ = std::fs::remove_dir_all(&retired);
    let _ = std::fs::remove_dir_all(rdir.join(INCOMING_DIR));
    log::info!("raft snapshot {id} from node {source} installed (index {index})");
    Ok(true)
}

/// Moves the ledger files of this node's old data (`retired`, on its way
/// out) under [`OWN_LEDGERS`], for [`adopt_ledgers`]. Those of an earlier
/// install that nobody took from there stay: `<n>/<database>/rdb_ledger`.
fn keep_own_ledgers(rdir: &Path, retired: &Path) -> Result<(), String> {
    let mut found = vec![(PathBuf::new(), retired.join(SIDECAR_SUBDIR))];
    if let Ok(rd) = std::fs::read_dir(retired) {
        found.extend(rd.flatten().map(|e| (PathBuf::from(e.file_name()), e.path().join(SIDECAR_SUBDIR))));
    }
    for (db, from) in found.into_iter().filter(|(_, from)| from.is_dir()) {
        let own = rdir.join(OWN_LEDGERS);
        let to = (0u32..)
            .map(|n| own.join(n.to_string()).join(&db).join(SIDECAR_SUBDIR))
            .find(|to| !to.exists())
            .expect("a free name");
        let parent = to.parent().expect("a directory of ours");
        std::fs::create_dir_all(parent).map_err(io_err(parent))?;
        std::fs::rename(&from, &to).map_err(io_err(&from))?;
        for dir in parent.ancestors().take_while(|d| d.starts_with(rdir)) {
            sync_dir(dir)?;
        }
    }
    Ok(())
}

/// After an install, once it is known where ledger files live and before a
/// database opens: the other member's chains and wrapped keys go there, and
/// this node's own keys back with them. `finish_install` runs too early for
/// it. Left for a later start by a build that has no ledgers.
pub fn adopt_ledgers(root: &Path) -> Result<(), String> {
    let rdir = raft_dir(root);
    if !rdir.join(ADOPT).is_file() || !crate::core::ledger_hooks::installed() {
        return Ok(());
    }
    let own = rdir.join(OWN_LEDGERS);
    let mut stores = vec![PathBuf::new()];
    for e in std::fs::read_dir(root).map_err(io_err(root))?.flatten() {
        if e.path().is_dir() && e.file_name() != "raft" {
            stores.push(PathBuf::from(e.file_name()));
        }
    }
    for db in stores {
        // Not `join("")`, which ends in a slash: the store's name is its path.
        let store = if db.as_os_str().is_empty() { root.to_path_buf() } else { root.join(&db) };
        let mut shipped = vec![store.join(SIDECAR_SUBDIR)];
        shipped.extend(keys_outside(&store));
        let had: Vec<PathBuf> =
            (0u32..).map(|n| own.join(n.to_string())).take_while(|d| d.is_dir()).map(|d| d.join(&db).join(SIDECAR_SUBDIR)).filter(|d| d.is_dir()).collect();
        if had.is_empty() && !shipped.iter().any(|d| d.is_dir()) {
            continue;
        }
        crate::core::ledger_hooks::adopt_sidecars(&store.to_string_lossy(), &shipped, &had)?;
    }
    if own.is_dir() {
        std::fs::remove_dir_all(&own).map_err(io_err(&own))?;
    }
    std::fs::rename(rdir.join(ADOPT), rdir.join(SETTLE)).map_err(io_err(&rdir.join(ADOPT)))?;
    sync_dir(&rdir)
}

/// After [`adopt_ledgers`], with the catalogue open and before the group
/// starts: the keys of secrets that were purged go. A key this node had
/// itself, or that a member had which the purge did not reach, is among those
/// just put together, and only the rows say.
pub async fn settle_vaults(root: &Path, catalog: &crate::core::database::catalog::DatabaseCatalog) -> Result<(), String> {
    use crate::core::database::relation::Relation;
    let mark = raft_dir(root).join(SETTLE);
    if !mark.is_file() || !crate::core::ledger_hooks::installed() {
        return Ok(());
    }
    for db in catalog.all() {
        let store = db.ledger_store();
        for name in db.relation_names() {
            let Some(Relation::Plain(table)) = db.relation(&name) else { continue };
            if table.schema.special != crate::core::row::schema::SpecialTable::Vault {
                continue;
            }
            let moment = db.ledger_moment();
            let (rows, _) = table.ledger_rows(&store, &moment.visibility()).await.map_err(|e| format!("vault {name}: {e}"))?;
            crate::core::ledger_hooks::settle_vault(&store, &table.schema, &rows).map_err(|e| format!("vault {name}: {e}"))?;
        }
    }
    std::fs::remove_file(&mark).map_err(io_err(&mark))
}

/// The leader's [`FLOORS`]; none from an older build's, or left by another
/// snapshot.
fn read_floors(path: &Path, id: &str) -> Result<HashMap<String, u64>, String> {
    let b = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut r = R(&b, 0);
    if r.string()? != id {
        return Ok(HashMap::new());
    }
    Ok(r.marks()?.unwrap_or_default())
}

/// For each database of the copy now in `root`, by its directory: the first
/// transaction id this node issues in it, past every id of the copy and every
/// one this node had issued in the database it replaces (`issued`, or its own
/// mark under `retired`). Made to hold by the database's reservation mark,
/// which its open begins at. Run again, it gives the same.
fn first_ids(root: &Path, retired: &Path, issued: &HashMap<String, u64>) -> Result<HashMap<String, u64>, String> {
    use crate::core::database::copy_check::STATUS_FILE;
    use crate::core::mvcc::status::{IdReservation, StatusLog, read_reservation};
    let mut dirs = vec![String::new()];
    for e in std::fs::read_dir(root).map_err(io_err(root))?.flatten() {
        if let Some(name) = e.file_name().to_str().filter(|n| *n != "raft")
            && e.path().is_dir()
        {
            dirs.push(name.to_string());
        }
    }
    let mut first = HashMap::new();
    for dir in dirs {
        let path = root.join(&dir).join(STATUS_FILE);
        if !path.is_file() {
            // Without the default database's, `record_horizons` settles all.
            if dir.is_empty() {
                return Ok(HashMap::new());
            }
            continue;
        }
        let status = StatusLog::open(&path).map_err(io_err(&path))?;
        let reservation = IdReservation::open_for(&status);
        let old = issued.get(&dir).copied().max(read_reservation(&retired.join(&dir).join(STATUS_FILE)));
        let at = reservation.reserved().max(status.highest_recorded() + 1).max(old.unwrap_or(0));
        if at > reservation.reserved() {
            reservation.write_mark(at, None).map_err(io_err(&path))?;
        }
        first.insert(dir, at);
    }
    Ok(first)
}

/// What an install leaves of this node's own root: the Raft directory, and
/// the settings saved with `SET CONFIG` (this node's, not the leader's).
const KEPT: &[&str] = &["raft", crate::configuration::saved::FILE_NAME];

/// What says which shard a directory is and what it serves, and what only
/// the shard it was copied from decides.
const OF_THE_SHARD: &[&str] = &[
    super::start::EPOCH_FILE,
    super::start::INSTALLED_MAP_FILE,
    "rdb_shard_map.sig",
    super::ownership::STATE_FILE,
    super::clock::FILE,
    "rdb_2pc_decisions",
    SPLIT_FILE,
];

/// A copy's prepared transactions are the source's to decide: rolled back
/// here, as the source's decision arrives with its rows in the log. Left
/// prepared, they would hold their rows' locks against that very entry.
/// Once after an install ([`FRESH`]), before the group starts: later ones
/// are this node's own, prepared while it led.
pub fn drop_prepared_once(root: &Path, catalog: &crate::core::database::catalog::DatabaseCatalog) -> Result<(), String> {
    let mark = raft_dir(root).join(FRESH);
    if !mark.exists() {
        return Ok(());
    }
    drop_prepared(catalog)?;
    std::fs::remove_file(&mark).map_err(io_err(&mark))
}

fn drop_prepared(catalog: &crate::core::database::catalog::DatabaseCatalog) -> Result<(), String> {
    #[cfg(feature = "sharding_2pc")]
    for db in catalog.all() {
        for gid in db.prepared()?.into_keys() {
            // The notifications kept for it are dropped with it.
            let ended = || drop(crate::pgwire::prepared_notes::take(&db, &gid));
            db.finish_prepared(&gid, false, None, ended).map_err(|e| format!("database {}: {gid}: {e}", db.name))?;
        }
    }
    let _ = catalog;
    Ok(())
}

// ------------------------------------------------------------ clone splits

/// Under the Raft directory: this node left the source's group, and has not
/// started as its own yet.
const DETACHED: &str = "detached";
/// Beside the data, for good: the split this shard came from.
pub const SPLIT_FILE: &str = "rdb_shard_split";
/// The source group's log and state, on their way out.
const SOURCE_DIR: &str = "raft.source";

/// How a shard made by a clone split came to be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitOff {
    /// The Split entry's index in the source's log.
    pub index: Index,
    pub split: super::ownership::Split,
    /// The source group's members then, whose messages this node refuses.
    pub source: Vec<NodeId>,
    /// Every database, by directory relative to the root (empty: the root).
    databases: Vec<String>,
}

impl SplitOff {
    fn encode(&self) -> String {
        let s = &self.split;
        let ids: Vec<String> = self.source.iter().map(u64::to_string).collect();
        let mut out = format!("split {} {:#x} {:#x} {} {}\nsource {}\n", self.index, s.lo, s.hi, s.to, s.id, ids.join(" "));
        for d in &self.databases {
            out.push_str(&format!("db {d}\n"));
        }
        out
    }

    fn decode(text: &str) -> Option<SplitOff> {
        let hex = |s: &str| u64::from_str_radix(s.strip_prefix("0x")?, 16).ok();
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next()?.split(' ').collect();
        let ["split", index, lo, hi, to, id] = head.as_slice() else { return None };
        let split = super::ownership::Split { lo: hex(lo)?, hi: hex(hi)?, to: to.parse().ok()?, id: id.to_string() };
        let source = lines.next()?.strip_prefix("source")?.split_whitespace().map(|n| n.parse().ok()).collect::<Option<_>>()?;
        let databases = lines.map(|l| l.strip_prefix("db ").map(str::to_string)).collect::<Option<_>>()?;
        Some(SplitOff { index: index.parse().ok()?, split, source, databases })
    }

    /// The split the shard at `root` came from, if it came from one.
    pub fn load(root: &Path) -> Result<Option<SplitOff>, String> {
        read_split(&root.join(SPLIT_FILE))
    }
}

fn read_split(path: &Path) -> Result<Option<SplitOff>, String> {
    match std::fs::read_to_string(path) {
        Ok(t) => SplitOff::decode(&t).map(Some).ok_or_else(|| format!("{} is malformed", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// Records that this node left the source's group at `index`; the data is
/// durable through it. The start that follows acts on it.
pub fn record_detach(
    root: &Path,
    catalog: &crate::core::database::catalog::DatabaseCatalog,
    index: Index,
    split: &super::ownership::Split,
    source: &[NodeId],
) -> Result<(), String> {
    let default = catalog.default_name();
    let databases = catalog.names().into_iter().map(|n| if n == default { String::new() } else { n }).collect();
    let off = SplitOff { index, split: split.clone(), source: source.to_vec(), databases };
    write_durably(&raft_dir(root), DETACHED, off.encode().as_bytes())
}

/// At start, before the catalogue opens: finishes leaving the source's
/// group, redone whole after a crash until the group's directory is gone.
/// The split this node came from, now or at an earlier start.
pub fn finish_detach(root: &Path) -> Result<Option<SplitOff>, String> {
    let rdir = raft_dir(root);
    if let Some(off) = read_split(&rdir.join(DETACHED))? {
        write_durably(root, SPLIT_FILE, off.encode().as_bytes())?;
        for d in &off.databases {
            let dir = root.join(d);
            if dir.is_dir() {
                write_durably(&dir, super::raft_apply::RESET_APPLIED_FILE, b"")?;
            }
        }
        // The group's log, vote and configuration go in one step.
        let gone = root.join(SOURCE_DIR);
        if gone.exists() {
            remove_any(&gone)?;
        }
        std::fs::rename(&rdir, &gone).map_err(io_err(&rdir))?;
        sync_dir(root)?;
    }
    let gone = root.join(SOURCE_DIR);
    if gone.exists() {
        let _ = remove_any(&gone);
    }
    SplitOff::load(root)
}

fn remove_any(p: &Path) -> Result<(), String> {
    if p.is_dir() { std::fs::remove_dir_all(p) } else { std::fs::remove_file(p) }.map_err(io_err(p))
}

/// After [`finish_install`], with the catalogue open: gives the default
/// database's horizon its name. An install finished by an older build left
/// none: then where this run's ids began.
pub fn record_horizons(root: &Path, catalog: &crate::core::database::catalog::DatabaseCatalog) -> Result<(), String> {
    let Some(mut installed) = Installed::load(root)? else {
        return Ok(());
    };
    if !installed.horizons.is_empty() && !installed.horizons.contains_key("") {
        return Ok(());
    }
    for marks in [&mut installed.horizons, &mut installed.floors] {
        if let Some(at) = marks.remove("") {
            marks.insert(catalog.default_name().to_string(), at);
        }
    }
    for name in catalog.names() {
        if let Some(db) = catalog.get(&name) {
            // Where this run's ids began, not where they are now: the
            // catalogue's own opening may have used some, and the source's
            // later transactions share those numbers.
            installed.horizons.entry(name).or_insert_with(|| db.transactions.opened_at());
        }
    }
    write_durably(&raft_dir(root), INSTALLED, &installed.encode())
}

/// Syncs every database's data and outcomes, so the log may be cut
/// through what is applied.
pub fn make_durable(catalog: &crate::core::database::catalog::DatabaseCatalog) -> Result<(), String> {
    for db in catalog.all() {
        db.transactions.flush_deferred().map_err(|e| format!("database {}: {e}", db.name))?;
        db.sync_own_location().map_err(|e| format!("database {}: {e}", db.name))?;
    }
    Ok(())
}

/// The node's [`super::raft_group::Snapshots`]: copies of `catalog`'s
/// databases, fetched from peers through `ask`.
pub struct NodeSnapshots {
    pub catalog: rclite::Arc<crate::core::database::catalog::DatabaseCatalog>,
    pub node: NodeId,
    pub ask: ChunkFetcher,
}

impl super::raft_group::Snapshots for NodeSnapshots {
    fn build(&self, index: Index, point: Vec<u8>) -> super::raft_group::BoxFuture<Result<Vec<u8>, String>> {
        let (catalog, node) = (self.catalog.clone(), self.node);
        Box::pin(async move { build(&catalog, node, index, point).await })
    }

    fn fetch(&self, from: NodeId, data: Vec<u8>) -> super::raft_group::BoxFuture<Result<(), String>> {
        let (catalog, ask) = (self.catalog.clone(), self.ask.clone());
        Box::pin(async move {
            let root = catalog.root_path().ok_or("a raft snapshot needs a catalogue on disk")?;
            fetch(&root, from, &data, ask).await
        })
    }

    fn make_durable(&self) -> super::raft_group::BoxFuture<Result<(), String>> {
        let catalog = self.catalog.clone();
        Box::pin(async move { tokio::task::spawn_blocking(move || make_durable(&catalog)).await.map_err(|e| e.to_string())? })
    }

    fn restart(&self) {
        restart()
    }
}

/// Restarts this process in place, to install a snapshot
/// ([`finish_install`] runs at the start) or to leave a group
/// ([`finish_detach`]). On Unix the same process id
/// runs the same binary with the same arguments; elsewhere the process
/// exits for its supervisor to start again.
pub fn restart() -> ! {
    log::warn!("restarting in place");
    // Waited for here: the next image would not know them as its children.
    crate::core::js::stop();
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Nothing of this image may reach the next: a listener or a
        // connection left open blocks its binds and talks to no one, a file
        // pins the old data. Standard input, output and error stay.
        if let Ok(rd) = std::fs::read_dir("/proc/self/fd").or_else(|_| std::fs::read_dir("/dev/fd")) {
            let fds: Vec<i32> = rd.flatten().filter_map(|e| e.file_name().to_str()?.parse().ok()).filter(|fd| *fd > 2).collect();
            for fd in fds {
                // SAFETY: fcntl on a descriptor number; one already closed
                // (the directory's own) only returns EBADF.
                unsafe {
                    let flags = libc::fcntl(fd, libc::F_GETFD);
                    if flags >= 0 {
                        libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
                    }
                }
            }
        }
        if let Ok(exe) = std::env::current_exe() {
            let err = std::process::Command::new(exe).args(std::env::args_os().skip(1)).exec();
            log::error!("could not restart in place ({err}); exiting for the supervisor to start this node again");
        }
    }
    std::process::exit(75)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptors_round_trip_and_refuse_paths_that_escape() {
        let t = SnapData::Transfer {
            id: "snap-9-1".into(),
            source: 2,
            source_root: "/data".into(),
            point: vec![1, 2, 3],
            files: vec![FileEntry { path: "shop/t.db".into(), len: 9, sha256: [7; 32] }],
            beside: vec![],
        };
        assert_eq!(SnapData::decode(&t.encode()).unwrap(), Some(t.clone()));
        // The keys come after all an older build reads, which leaves them.
        let mut with_keys = t.clone();
        let SnapData::Transfer { beside, .. } = &mut with_keys else { unreachable!() };
        beside.push(FileEntry { path: "shop/rdb_ledger/encrypted_columns".into(), len: 3, sha256: [8; 32] });
        assert!(with_keys.encode().starts_with(&t.encode()));
        assert_eq!(SnapData::decode(&with_keys.encode()).unwrap(), Some(with_keys));
        let p = SnapData::Point { point: vec![] };
        assert_eq!(SnapData::decode(&p.encode()).unwrap(), Some(p));
        assert_eq!(SnapData::decode(&[]).unwrap(), None);
        for bad in ["../x", "/etc/passwd", "a/../../b", "a//b", "c:\\x", "a\\b", ""] {
            let t = SnapData::Transfer {
                id: "s".into(),
                source: 1,
                source_root: "/r".into(),
                point: vec![],
                files: vec![FileEntry { path: bad.into(), len: 0, sha256: [0; 32] }],
                beside: vec![],
            };
            assert!(SnapData::decode(&t.encode()).is_err(), "{bad:?} accepted");
            let SnapData::Transfer { id, source, source_root, point, files, .. } = t else { unreachable!() };
            let t = SnapData::Transfer { id, source, source_root, point, files: vec![], beside: files };
            assert!(SnapData::decode(&t.encode()).is_err(), "{bad:?} accepted beside the data");
        }
    }

    #[test]
    fn a_chunk_is_served_only_from_a_built_snapshot_s_own_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.db"), b"hello world").unwrap();
        std::fs::write(dir.path().join("secret"), b"no").unwrap();
        let log = dir.path().join("grows");
        std::fs::write(&log, b"one line and more").unwrap();
        let sizes = [("a.db", 11u64), ("rdb_ledger/k", 4), ("rdb_ledger/l", 8)];
        let beside = [
            ("rdb_ledger/k".to_string(), SidecarPart::Bytes(b"keys".to_vec())),
            ("rdb_ledger/l".to_string(), SidecarPart::Start(log, 8)),
        ];
        let files = sizes.map(|(n, len)| (n.to_string(), len)).into();
        BUILT.lock().unwrap().insert("t-serve".into(), Built { dir: dir.path().to_path_buf(), files, beside: beside.into() });
        let got = serve_chunk(&chunk_request("t-serve", "a.db", 6));
        assert_eq!(got, b"\0world");
        assert_eq!(serve_chunk(&chunk_request("t-serve", "rdb_ledger/k", 1)), b"\0eys");
        assert_eq!(serve_chunk(&chunk_request("t-serve", "rdb_ledger/l", 4)), b"\0line");
        assert_eq!(serve_chunk(&chunk_request("t-serve", "rdb_ledger/k", 5))[0], 1);
        assert_eq!(serve_chunk(&chunk_request("t-serve", "secret", 0))[0], 1);
        assert_eq!(serve_chunk(&chunk_request("nope", "a.db", 0))[0], 1);
        BUILT.lock().unwrap().remove("t-serve");
    }

    /// A fetch through a fake link, then an install at "start": the old
    /// data goes aside, the copy comes in, the raft directory stays; a
    /// crash between the phases is redone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fetched_snapshot_installs_at_the_next_start_and_survives_a_crash_between_phases() {
        let leader = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(leader.path().join("shop")).unwrap();
        std::fs::write(leader.path().join("root.db"), vec![5u8; (CHUNK + 10) as usize]).unwrap();
        std::fs::write(leader.path().join("shop/t.db"), b"shop rows").unwrap();
        let mut files = Vec::new();
        for path in walk(leader.path()).unwrap() {
            let (len, sha256) = sha_of(&leader.path().join(&path)).unwrap();
            files.push(FileEntry { path, len, sha256 });
        }
        BUILT.lock().unwrap().insert(
            "t-install".into(),
            Built {
                dir: leader.path().to_path_buf(),
                files: files.iter().map(|f| (f.path.clone(), f.len)).collect(),
                beside: HashMap::new(),
            },
        );
        let data = SnapData::Transfer {
            id: "t-install".into(),
            source: 1,
            source_root: leader.path().to_string_lossy().into_owned(),
            point: vec![],
            files,
            beside: vec![],
        }
        .encode();
        let replica = tempfile::tempdir().unwrap();
        let root = replica.path();
        std::fs::create_dir_all(root.join("raft")).unwrap();
        std::fs::write(root.join("raft/raft_log"), b"keep me").unwrap();
        std::fs::write(root.join("old.db"), b"old").unwrap();
        std::fs::create_dir_all(root.join("gone")).unwrap();
        let ask: ChunkFetcher = std::sync::Arc::new(|_, req| Box::pin(async move { Ok(serve_chunk(&req)) }));
        fetch(root, 1, &data, ask.clone()).await.unwrap();
        // Again: nothing to do.
        fetch(root, 1, &data, ask).await.unwrap();
        record_install(root, 42, &data, &HashMap::new()).unwrap();
        // A crash after phase 1: the marker is there, the copy not yet in.
        {
            let rdir = root.join("raft");
            std::fs::create_dir_all(rdir.join(RETIRED_DIR)).unwrap();
            for name in ["old.db", "gone"] {
                std::fs::rename(root.join(name), rdir.join(RETIRED_DIR).join(name)).unwrap();
            }
            write_durably(&rdir, SWAPPED, b"").unwrap();
        }
        assert!(finish_install(root, false).unwrap());
        assert!(!finish_install(root, false).unwrap(), "nothing left to install");
        assert_eq!(std::fs::read(root.join("raft/raft_log")).unwrap(), b"keep me");
        assert!(!root.join("old.db").exists() && !root.join("gone").exists());
        assert_eq!(std::fs::read(root.join("shop/t.db")).unwrap(), b"shop rows");
        assert_eq!(std::fs::metadata(root.join("root.db")).unwrap().len(), CHUNK + 10);
        let installed = Installed::load(root).unwrap().unwrap();
        assert_eq!((installed.source, installed.index), (1, 42));
        BUILT.lock().unwrap().remove("t-install");
    }

    fn status(dir: &Path) -> crate::core::mvcc::status::StatusLog {
        crate::core::mvcc::status::StatusLog::open(dir.join(crate::core::database::copy_check::STATUS_FILE)).unwrap()
    }

    /// The copy of node 2 with `used` ids in the default database, staged as
    /// snapshot `id` for the next start of `root`; its last id.
    fn staged_copy(root: &Path, id: &str, used: u64, floors: Option<(&str, u64)>, issued: &HashMap<String, u64>) -> u64 {
        let staged = incoming(root, id);
        std::fs::create_dir_all(&staged).unwrap();
        let ids = crate::core::mvcc::TransactionManager::new(status(&staged));
        let last = (0..used).map(|_| ids.begin()).inspect(|tx| ids.commit(*tx)).last().unwrap();
        ids.flush().unwrap();
        if let Some((of, at)) = floors {
            let mut w = W(Vec::new());
            w.bytes(of.as_bytes());
            w.marks(&[(String::new(), at)].into());
            std::fs::write(staged.join(FLOORS), &w.0).unwrap();
        }
        std::fs::write(staged.join(COMPLETE), b"").unwrap();
        let data = SnapData::Transfer { id: id.into(), source: 2, source_root: "/2".into(), point: vec![], files: vec![], beside: vec![] };
        record_install(root, 42, &data.encode(), issued).unwrap();
        last
    }

    /// The ids of an installed copy begin past the copy's and past every one
    /// this node had issued before, and that is settled before a database
    /// opens: a start cut short after it does not move it.
    #[test]
    fn an_install_settles_where_this_nodes_ids_begin() {
        use crate::core::mvcc::{TransactionManager, TxOutcome};
        for told in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            // This node's own data had used far more ids than the copy.
            let old = {
                let ids = TransactionManager::new(status(root));
                let last = (0..200_000).map(|_| ids.begin()).last().unwrap();
                ids.flush().unwrap();
                last
            };
            // By the running node, or by the mark in its old data where an
            // older build recorded the install.
            let issued = if told { [(String::new(), old + 1)].into() } else { HashMap::new() };
            let theirs = staged_copy(root, "s", 10, None, &issued);
            assert!(finish_install(root, false).unwrap());
            let horizon = Installed::load(root).unwrap().unwrap().horizons[""];
            assert!(horizon > old && horizon > theirs, "told {told}: {horizon}, {old}");
            // The first start uses some, and ends before it wrote anything.
            let first = {
                let ids = TransactionManager::new(status(root));
                assert_eq!(ids.opened_at(), horizon, "told {told}");
                assert_eq!(ids.outcome(theirs), TxOutcome::Committed);
                let tx = ids.begin();
                ids.commit(tx);
                ids.flush().unwrap();
                tx
            };
            assert!(TransactionManager::new(status(root)).opened_at() > first);
            let installed = Installed::load(root).unwrap().unwrap();
            assert_eq!(installed.horizons[""], horizon);
            assert!(!installed.copy_decides(2, "", first), "told {told}: this node's own id goes as the source's");
            assert!(installed.copy_decides(2, "", theirs) && !installed.copy_decides(3, "", theirs));
        }
    }

    /// The source's ids from before it installed a snapshot itself are in its
    /// copy with another node's outcomes: they decide nothing. Only what this
    /// very snapshot says of it counts.
    #[test]
    fn a_copy_does_not_decide_what_its_source_had_before_an_install() {
        for (of, below) in [("s", false), ("another", true)] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            staged_copy(root, "s", 20, Some((of, 15)), &HashMap::new());
            assert!(finish_install(root, false).unwrap());
            assert!(!root.join(FLOORS).exists());
            let installed = Installed::load(root).unwrap().unwrap();
            assert_eq!((installed.copy_decides(2, "", 14), installed.copy_decides(2, "", 15)), (below, true), "{of}");
        }
    }

    /// The records older builds wrote are read, and they read ours: what was
    /// added comes last.
    #[test]
    fn older_install_records_are_read() {
        let old = {
            let mut w = W(Vec::new());
            w.u64(2);
            w.u64(9);
            w.marks(&[("shop".to_string(), 5)].into());
            w.0
        };
        let read = Installed::decode(&old).unwrap();
        assert_eq!((read.source, read.index, read.horizons["shop"], read.floors.len()), (2, 9, 5, 0));
        let new = Installed { floors: [("shop".to_string(), 3)].into(), ..read };
        assert!(new.encode().starts_with(&old));
        assert_eq!(Installed::decode(&new.encode()).unwrap(), new);
    }

    /// A clone that recorded its split leaves the source's group whole at
    /// the next start, however often that start is cut short, and keeps who
    /// it came from.
    #[test]
    fn a_detached_clone_leaves_its_group() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("raft")).unwrap();
        std::fs::create_dir_all(root.join("shop")).unwrap();
        std::fs::write(root.join("raft/log"), b"the source's").unwrap();
        assert_eq!(finish_detach(root).unwrap(), None);
        assert!(root.join("raft/log").exists());

        let off = SplitOff {
            index: 42,
            split: super::super::ownership::Split { lo: 0x10, hi: 0x20, to: 7, id: "a-1".into() },
            source: vec![1, 2, 3],
            databases: vec![String::new(), "shop".into()],
        };
        assert_eq!(SplitOff::decode(&off.encode()), Some(off.clone()));
        write_durably(&raft_dir(root), DETACHED, off.encode().as_bytes()).unwrap();
        // Cut short after its first steps: the group is still there.
        write_durably(root, SPLIT_FILE, off.encode().as_bytes()).unwrap();
        assert_eq!(finish_detach(root).unwrap(), Some(off.clone()));
        assert!(!root.join("raft").exists() && !root.join(SOURCE_DIR).exists());
        for d in ["", "shop"] {
            assert!(root.join(d).join(super::super::raft_apply::RESET_APPLIED_FILE).exists(), "{d:?}");
        }
        // Its own group's directory, from then on, is left alone.
        std::fs::create_dir_all(root.join("raft")).unwrap();
        assert_eq!(finish_detach(root).unwrap(), Some(off));
        assert!(root.join("raft").exists());
    }

    /// The keys in a node's old data may be nowhere else (made while it led):
    /// an install does not delete them, however often it is cut short. They
    /// wait for the start that knows where ledger files go.
    #[test]
    fn an_install_keeps_this_nodes_own_ledger_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for run in 0..2 {
            for db in ["", "shop"] {
                let own = root.join(db).join(SIDECAR_SUBDIR);
                std::fs::create_dir_all(&own).unwrap();
                std::fs::write(own.join("vault-1.keys"), format!("{db}{run}")).unwrap();
            }
            staged_copy(root, "s", 3, None, &HashMap::new());
            assert!(finish_install(root, false).unwrap());
            assert!(root.join("raft").join(ADOPT).is_file() && !root.join("raft").join(RETIRED_DIR).exists());
        }
        for run in 0..2 {
            for db in ["", "shop"] {
                let kept = root.join("raft").join(OWN_LEDGERS).join(run.to_string()).join(db).join(SIDECAR_SUBDIR);
                assert_eq!(std::fs::read_to_string(kept.join("vault-1.keys")).unwrap(), format!("{db}{run}"));
            }
        }
    }

    /// A ledger directory of its own inside the data root is not old data:
    /// an install leaves it, with the keys that wait there. Inside a
    /// database's directory it would go, and is refused.
    #[test]
    fn a_ledger_directory_inside_the_root_outlives_an_install() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let stores: BTreeSet<PathBuf> = [root.to_path_buf(), root.join("shop")].into();
        let under = |at: PathBuf| move |s: &Path| at.join(s.file_name().unwrap());
        let none = BTreeSet::new();
        assert_eq!(ledgers_in_root(root, &stores, |s| s.join(SIDECAR_SUBDIR)).unwrap(), none, "with the data");
        assert_eq!(ledgers_in_root(root, &stores, under(root.with_extension("other"))).unwrap(), none);
        assert!(ledgers_in_root(root, &stores, under(root.join("shop/ledger"))).unwrap_err().contains("database shop"));
        let kept = ledgers_in_root(root, &stores, under(root.join("ledger"))).unwrap();
        assert_eq!(kept, ["ledger".to_string()].into());

        std::fs::create_dir_all(root.join("ledger/d_shop.incoming")).unwrap();
        std::fs::write(root.join("ledger/d_shop.incoming/k"), b"key").unwrap();
        std::fs::create_dir_all(root.join("old")).unwrap();
        staged_copy(root, "s", 3, None, &HashMap::new());
        // As `record_install` writes it on a node that keeps them there.
        let mut w = W(Vec::new());
        w.bytes(b"s");
        w.u64(2);
        w.u64(42);
        w.marks(&HashMap::new());
        w.marks(&kept.into_iter().map(|name| (name, 0)).collect());
        write_durably(&raft_dir(root), INSTALL, &w.0).unwrap();
        assert!(finish_install(root, false).unwrap());
        assert_eq!(std::fs::read(root.join("ledger/d_shop.incoming/k")).unwrap(), b"key");
        assert!(!root.join("old").exists());
    }

    /// A clone's install keeps the clone's own place in the cluster; a
    /// replica's takes the leader's.
    #[test]
    fn a_clone_keeps_its_own_map() {
        for clone in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let own = super::super::start::EPOCH_FILE;
            std::fs::write(root.join(own), b"mine").unwrap();
            std::fs::write(root.join("rows"), b"old").unwrap();
            let staged = incoming(root, "snap");
            std::fs::create_dir_all(&staged).unwrap();
            std::fs::write(staged.join(own), b"the leader's").unwrap();
            std::fs::write(staged.join("rows"), b"new").unwrap();
            std::fs::write(staged.join(COMPLETE), b"").unwrap();
            let mut w = W(Vec::new());
            w.bytes(b"snap");
            w.u64(1);
            w.u64(9);
            write_durably(&raft_dir(root), INSTALL, &w.0).unwrap();
            assert!(finish_install(root, clone).unwrap());
            assert_eq!(std::fs::read(root.join("rows")).unwrap(), b"new");
            let kept: &[u8] = if clone { b"mine" } else { b"the leader's" };
            assert_eq!(std::fs::read(root.join(own)).unwrap(), kept);
        }
    }
}
