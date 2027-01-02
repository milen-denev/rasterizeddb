//! The digest store: one hash-chained log per database
//! (docs/ledger-and-vault-plan.md §3.4).
//!
//! Every committed transaction that wrote a ledger table appends one entry.
//! The entry lists, for each row inserted, the table's ledger id, the
//! row's stamp, how many columns it had, and the row's **leaf** (a SHA-256
//! of its cells). For each row deleted, it lists the id and the stamp.
//! Policy changes and acknowledged rollbacks are entries too. Each entry's
//! hash covers the one before it:
//!
//! ```text
//! frame = "RDBC" | u32 LE payload length | payload | entry hash (32)
//! entry hash = SHA-256("rdb-chain-v1" ‖ previous entry hash ‖ SHA-256(payload))
//! payload = u64 seq | u64 txid | i64 time | u32 items | items…
//! item    = u8 op | u128 ledger id | i64 row stamp | u32 width | leaf (32)
//! ```
//!
//! So editing, removing or reordering any entry breaks every hash after
//! it. Only an outside copy of the newest hash (an anchor, L3) catches the
//! whole chain being recomputed.
//!
//! The file lives under `ledger_dir/<store>/chain.log`, where `ledger_dir`
//! comes from `RDB_LEDGER_DIR` or the enterprise configuration ([`chain_dir`]). It should be
//! another disk. Without one it lives in the database's directory, and the
//! start-up log says so. Appends are synced before the commit they belong
//! to, so a commit never outlives its entry.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

/// SHA-256 over `parts` in order: through the core's FIPS backend, so a
/// `fips` build hashes the chain inside the validated module.
fn sha256(parts: &[&[u8]]) -> Hash {
    let mut buf = Vec::with_capacity(parts.iter().map(|p| p.len()).sum());
    for p in parts {
        buf.extend_from_slice(p);
    }
    rasterizeddb_core::core::fips::sha256(&buf)
}

const MAGIC: &[u8; 4] = b"RDBC";
const DOMAIN: &[u8] = b"rdb-chain-v1";
const LEAF_DOMAIN: &[u8] = b"rdb-leaf-v1";

pub const OP_INSERT: u8 = 1;
pub const OP_DELETE: u8 = 2;
pub const OP_EVENT: u8 = 3;
/// A new version of a row of a versioned ledger table: its stamp, and the
/// new version's width and leaf.
pub const OP_UPDATE: u8 = 4;
/// A record added to a table's policy (`ALTER LEDGER TABLE`): its leaf is
/// the record's payload hash ([`policy_leaf`]), chained once the record is
/// written, so VERIFY finds a record cut from the policy sidecar.
pub const OP_POLICY: u8 = 5;

pub type Hash = [u8; 32];

/// One item of an entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub op: u8,
    pub ledger: u128,
    pub row_ts: i64,
    pub width: u32,
    pub leaf: Hash,
}

const ITEM_LEN: usize = 1 + 16 + 8 + 4 + 32;

/// One entry, read back.
#[derive(Clone, Debug)]
pub struct Entry {
    pub seq: u64,
    pub txid: u64,
    pub time: i64,
    pub items: Vec<Item>,
    pub hash: Hash,
    /// The hash before it, and its payload: what a receipt carries.
    pub prev: Hash,
    pub payload: Vec<u8>,
}

/// A row's leaf: its table's ledger id, its stamp, and its cells (by write
/// order, up to `width`, ascending).
pub fn leaf(ledger: u128, row_ts: i64, cells: &[(u32, &[u8])]) -> (u32, Hash) {
    let mut sorted: Vec<&(u32, &[u8])> = cells.iter().collect();
    sorted.sort_by_key(|(o, _)| *o);
    let width = sorted.last().map_or(0, |(o, _)| *o + 1);
    (width, leaf_upto(ledger, row_ts, width, &sorted.iter().map(|(o, b)| (*o, *b)).collect::<Vec<_>>()))
}

/// The leaf over the cells with write order below `width`, as a row read
/// back after columns were added is checked against what it had.
pub fn leaf_upto(ledger: u128, row_ts: i64, width: u32, cells: &[(u32, &[u8])]) -> Hash {
    let mut sorted: Vec<&(u32, &[u8])> = cells.iter().filter(|(o, _)| *o < width).collect();
    sorted.sort_by_key(|(o, _)| *o);
    let mut buf = Vec::new();
    buf.extend_from_slice(LEAF_DOMAIN);
    buf.extend_from_slice(&ledger.to_le_bytes());
    buf.extend_from_slice(&row_ts.to_le_bytes());
    buf.extend_from_slice(&width.to_le_bytes());
    for (order, bytes) in sorted {
        buf.extend_from_slice(&order.to_le_bytes());
        buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        buf.extend_from_slice(bytes);
    }
    sha256(&[&buf])
}

/// A policy record's leaf: a hash of its payload.
pub fn policy_leaf(payload: &str) -> Hash {
    sha256(&[b"rdb-policy-v1", payload.as_bytes()])
}

/// An event's leaf: a hash of its text.
pub fn event_leaf(text: &str) -> Hash {
    sha256(&[b"rdb-event-v1", text.as_bytes()])
}

/// An entry's hash, from the one before it and its payload's digest. Over
/// the digest rather than the payload, so a receipt proves one entry's place
/// with 32 bytes per later entry instead of their payloads.
pub fn entry_hash(prev: &Hash, payload: &[u8]) -> Hash {
    entry_hash_of_digest(prev, &payload_digest(payload))
}

pub fn payload_digest(payload: &[u8]) -> Hash {
    sha256(&[payload])
}

pub fn entry_hash_of_digest(prev: &Hash, digest: &Hash) -> Hash {
    sha256(&[DOMAIN, prev, digest])
}

pub(super) fn encode(seq: u64, txid: u64, time: i64, items: &[Item]) -> Vec<u8> {
    let mut p = Vec::with_capacity(28 + items.len() * ITEM_LEN);
    p.extend_from_slice(&seq.to_le_bytes());
    p.extend_from_slice(&txid.to_le_bytes());
    p.extend_from_slice(&time.to_le_bytes());
    p.extend_from_slice(&(items.len() as u32).to_le_bytes());
    for i in items {
        p.push(i.op);
        p.extend_from_slice(&i.ledger.to_le_bytes());
        p.extend_from_slice(&i.row_ts.to_le_bytes());
        p.extend_from_slice(&i.width.to_le_bytes());
        p.extend_from_slice(&i.leaf);
    }
    p
}

pub(super) fn decode(p: &[u8]) -> Option<(u64, u64, i64, Vec<Item>)> {
    let seq = u64::from_le_bytes(p.get(0..8)?.try_into().ok()?);
    let txid = u64::from_le_bytes(p.get(8..16)?.try_into().ok()?);
    let time = i64::from_le_bytes(p.get(16..24)?.try_into().ok()?);
    let n = u32::from_le_bytes(p.get(24..28)?.try_into().ok()?) as usize;
    if p.len() != 28 + n * ITEM_LEN {
        return None;
    }
    let mut items = Vec::with_capacity(n);
    for k in 0..n {
        let b = &p[28 + k * ITEM_LEN..28 + (k + 1) * ITEM_LEN];
        items.push(Item {
            op: b[0],
            ledger: u128::from_le_bytes(b[1..17].try_into().ok()?),
            row_ts: i64::from_le_bytes(b[17..25].try_into().ok()?),
            width: u32::from_le_bytes(b[25..29].try_into().ok()?),
            leaf: b[29..61].try_into().ok()?,
        });
    }
    Some((seq, txid, time, items))
}

/// What reading a chain found.
#[derive(Debug, Default)]
pub struct ChainRead {
    pub entries: Vec<Entry>,
    /// Where the chain stops holding: the first entry whose frame, sequence
    /// or hash is wrong, and why. Entries after it are not read.
    pub broken: Option<(u64, String)>,
    /// A last frame cut short by a crash during its append, dropped.
    pub torn_tail: bool,
    /// The byte length of the good prefix.
    pub good_len: u64,
}

/// Reads and checks a chain's bytes.
pub fn read(bytes: &[u8]) -> ChainRead {
    let mut out = ChainRead::default();
    let mut prev: Hash = [0; 32];
    let mut at = 0usize;
    let mut expect_seq = 1u64;
    while at < bytes.len() {
        let rest = &bytes[at..];
        if rest.len() < 8 || &rest[..4] != MAGIC {
            // Nothing but the start of a frame, if that, and zeros after it.
            let written = rest.len() - rest.iter().rev().take_while(|b| **b == 0).count();
            if rest.len() < 8 || MAGIC.starts_with(&rest[..written]) {
                out.torn_tail = true;
            } else {
                out.broken = Some((expect_seq, format!("no entry frame at byte {at}")));
            }
            break;
        }
        let len = u32::from_le_bytes(rest[4..8].try_into().unwrap()) as usize;
        let Some(frame) = rest.get(8..8 + len + 32) else {
            // Past the end: the last append cut short by a crash, if nothing
            // after it looks like another entry. With another entry's frame
            // after it, the length was altered: truncating there would
            // throw away every later entry and hide the edit.
            if rest[4..].windows(MAGIC.len()).any(|w| w == MAGIC) {
                out.broken = Some((expect_seq, format!("entry {expect_seq}'s length runs past the end, with entries after it")));
            } else {
                out.torn_tail = true;
            }
            break;
        };
        let (payload, stored) = frame.split_at(len);
        let hash = entry_hash(&prev, payload);
        if hash.as_slice() != stored {
            // A last append whose end a power cut left as zeros: the file
            // had grown, and its last blocks were not written yet. A hash is
            // never zeros, and dropping it shows no more than cutting the
            // file does. Any other broken last entry is reported.
            if rest.ends_with(&[0; 32]) && !rest[4..].windows(MAGIC.len()).any(|w| w == MAGIC) {
                out.torn_tail = true;
                break;
            }
            out.broken = Some((expect_seq, format!("entry {expect_seq}'s hash does not follow from the one before it")));
            break;
        }
        let Some((seq, txid, time, items)) = decode(payload) else {
            out.broken = Some((expect_seq, format!("entry {expect_seq} does not decode")));
            break;
        };
        if seq != expect_seq {
            out.broken = Some((expect_seq, format!("entry {expect_seq} is numbered {seq}")));
            break;
        }
        out.entries.push(Entry { seq, txid, time, items, hash, prev, payload: payload.to_vec() });
        prev = hash;
        expect_seq += 1;
        at += 8 + len + 32;
        out.good_len = at as u64;
    }
    out
}

/// An open chain: its file (none for a database in memory) and its head.
pub struct Chain {
    file: Option<File>,
    pub path: Option<PathBuf>,
    pub head: Hash,
    pub seq: u64,
    len: u64,
    /// For a database in memory: the bytes a file would hold.
    memory: Vec<u8>,
    /// Ledger id → newest row stamp seen (drop-idle checks).
    pub last_insert: HashMap<u128, i64>,
    /// The highest transaction id an entry names. A restored database's log
    /// may end below it (a point-in-time restore, a promoted standby: the
    /// chain shipped with the log can hold entries of transactions past the
    /// restore point), and one of those ids handed out again would make its
    /// stale entry read as committed (`LedgerHooks::highest_chained_tx`).
    pub max_txid: u64,
    /// Ledger id → the widths its rows were chained with: more than one once
    /// columns were added.
    pub widths: HashMap<u128, BTreeSet<u32>>,
    /// The rest of an append that did not end is past `len`.
    untrimmed: bool,
}

/// Cuts the chain's file back to `at`. Windows grants a handle opened to
/// append no right to shorten its file, so the cut has a handle of its own
/// there: without it, the next entry after a torn one was refused, and every
/// one after it.
fn cut(append: &File, path: Option<&std::path::Path>, at: u64) -> std::io::Result<()> {
    match path {
        Some(path) if cfg!(windows) => OpenOptions::new().write(true).open(path)?.set_len(at),
        _ => append.set_len(at),
    }
}

impl Chain {
    /// Opens (creating) the chain for `store`.
    fn open(store: &str) -> Result<Chain, String> {
        if store.starts_with("memory:") {
            return Ok(Chain {
                file: None,
                path: None,
                head: [0; 32],
                seq: 0,
                len: 0,
                memory: Vec::new(),
                last_insert: HashMap::new(),
                max_txid: 0,
                widths: HashMap::new(),
                untrimmed: false,
            });
        }
        let dir = chain_dir(store);
        std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let path = dir.join("chain.log");
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(|e| format!("{}: {e}", path.display()))?;
        let r = read(&bytes);
        if let Some((seq, why)) = &r.broken {
            return Err(format!(
                "XX001: the ledger chain {} is broken at entry {seq}: {why}; ledger writes stop until it is examined",
                path.display()
            ));
        }
        let mut c = Chain {
            file: Some(file),
            path: Some(path),
            head: r.entries.last().map_or([0; 32], |e| e.hash),
            seq: r.entries.last().map_or(0, |e| e.seq),
            len: r.good_len,
            memory: Vec::new(),
            last_insert: HashMap::new(),
            max_txid: r.entries.iter().map(|e| e.txid).max().unwrap_or(0),
            widths: HashMap::new(),
            // A crash during an append: its commit never happened (the append
            // is synced before the commit), so the partial frame goes. With
            // the next entry, not here: rdb-ledger-verify may read the chain
            // of a running server, whose append this is.
            untrimmed: r.torn_tail,
        };
        for e in &r.entries {
            super::clock::raise_high_water(e.time);
            for i in &e.items {
                super::clock::raise_high_water(i.row_ts);
            }
            c.note(&e.items);
        }
        Ok(c)
    }

    /// What is kept at hand of an entry's items.
    fn note(&mut self, items: &[Item]) {
        for i in items {
            if i.op == OP_INSERT {
                let t = self.last_insert.entry(i.ledger).or_insert(i.row_ts);
                *t = (*t).max(i.row_ts);
            }
            if matches!(i.op, OP_INSERT | OP_UPDATE) {
                self.widths.entry(i.ledger).or_default().insert(i.width);
            }
        }
    }

    /// Appends one entry and syncs it.
    pub fn append(&mut self, txid: u64, items: &[Item]) -> Result<Hash, String> {
        let seq = self.seq + 1;
        let time = super::clock::now_micros();
        let payload = encode(seq, txid, time, items);
        let hash = entry_hash(&self.head, &payload);
        let mut frame = Vec::with_capacity(8 + payload.len() + 32);
        frame.extend_from_slice(MAGIC);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        frame.extend_from_slice(&hash);
        match self.file.as_mut() {
            None => self.memory.extend_from_slice(&frame),
            Some(file) => {
                if self.untrimmed {
                    // Written behind them, this entry would read as broken.
                    cut(file, self.path.as_deref(), self.len).map_err(|e| format!("the ledger chain has the rest of a failed write at its end: {e}"))?;
                    self.untrimmed = false;
                }
                let written = file.write_all(&frame).and_then(|()| file.sync_data());
                if let Err(e) = written {
                    // Taken back: the commit it was for will not happen.
                    self.untrimmed = cut(file, self.path.as_deref(), self.len).is_err();
                    return Err(format!("the ledger chain could not be written: {e}"));
                }
            }
        }
        self.len += frame.len() as u64;
        self.seq = seq;
        self.head = hash;
        self.max_txid = self.max_txid.max(txid);
        self.note(items);
        Ok(hash)
    }

    /// The whole chain, read again from its file and checked.
    pub fn reread(&self) -> Result<ChainRead, String> {
        match &self.path {
            None => Ok(read(&self.memory)),
            Some(p) => std::fs::read(p).map(|b| read(&b)).map_err(|e| format!("{}: {e}", p.display())),
        }
    }

    /// Why `read`, just now the whole file, is not what this server wrote:
    /// cut back or replaced while it ran. A chain cut between two entries
    /// holds in itself, and only the rows of the entries cut would tell, if
    /// they have any.
    ///
    /// `another_writes`: the chain is of a server that runs elsewhere
    /// ([`another_server_writes`]), whose appends since it was opened here
    /// are no fault. What was there then must still be.
    pub fn not_as_written(&self, read: &ChainRead, another_writes: bool) -> Option<String> {
        let there = read.entries.len() as u64;
        let at_head = match self.seq {
            0 => [0; 32],
            seq => read.entries.get(seq as usize - 1).map_or([0; 32], |e| e.hash),
        };
        if read.broken.is_some() || (at_head == self.head && (there == self.seq || another_writes)) {
            return None;
        }
        if another_writes {
            return Some(format!("entry {} is not there any more as it was read before: the file was cut or replaced", self.seq));
        }
        Some(format!("the file ends at entry {there}, not as this server wrote it (entry {}): it was cut or replaced", self.seq))
    }
}

static ANOTHER_WRITES: AtomicBool = AtomicBool::new(false);

/// Says that this process only reads chains, which a running server may
/// append to meanwhile: for `rdb-ledger-verify`, before it opens one.
pub fn another_server_writes() {
    ANOTHER_WRITES.store(true, Ordering::Relaxed);
}

/// Whether [`another_server_writes`] was said.
pub(crate) fn does_another_write() -> bool {
    ANOTHER_WRITES.load(Ordering::Relaxed)
}

static LEDGER_DIR: OnceLock<Option<PathBuf>> = OnceLock::new();

/// Sets the directory chains live under (from the enterprise configuration);
/// once, before the first chain opens.
pub fn set_ledger_dir(dir: PathBuf) {
    let _ = LEDGER_DIR.set(Some(dir));
}

fn ledger_dir() -> Option<&'static Path> {
    LEDGER_DIR
        .get_or_init(|| std::env::var_os("RDB_LEDGER_DIR").map(PathBuf::from))
        .as_deref()
}

/// Under a ledger directory: the store whose open chain is in each.
static TAKEN: Mutex<BTreeMap<PathBuf, String>> = Mutex::new(BTreeMap::new());

/// The directory `store`'s chain lives in.
pub fn chain_dir(store: &str) -> PathBuf {
    match ledger_dir() {
        Some(root) => dir_under(root, store),
        None => Path::new(store).join("rdb_ledger"),
    }
}

/// One directory per database, named from its path. Two paths can give one
/// name (`…/a` and `…/a_`): the one that comes second has a hash of its path
/// after it, from then on. Sharing one, each took the other's entries for a
/// broken chain.
fn dir_under(root: &Path, store: &str) -> PathBuf {
    let store = store.trim_end_matches('/');
    let key: String = store
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let plain = root.join(key.trim_matches('_'));
    let apart = root.join(format!("{}-{}", key.trim_matches('_'), &hex(&sha256(&[store.as_bytes()]))[..16]));
    if apart.is_dir() || TAKEN.lock().get(&plain).is_some_and(|by| by != store) { apart } else { plain }
}

/// [`chain_dir`], held for `store` from now on: for files that are put there
/// before a chain is open. Another database whose path gives the same name
/// gets the other directory, and keeps it after a restart.
pub fn claim_dir(store: &str) -> Result<PathBuf, String> {
    match ledger_dir() {
        Some(root) => claim_under(root, store),
        None => Ok(chain_dir(store)),
    }
}

fn claim_under(root: &Path, store: &str) -> Result<PathBuf, String> {
    let store = store.trim_end_matches('/');
    loop {
        let dir = dir_under(root, store);
        let mut taken = TAKEN.lock();
        if taken.get(&dir).is_some_and(|by| by != store) {
            continue;
        }
        taken.insert(dir.clone(), store.to_string());
        drop(taken);
        let at = |e: std::io::Error| format!("{}: {e}", dir.display());
        std::fs::create_dir_all(&dir).map_err(at)?;
        // It is by being there that the second one is told from the first.
        #[cfg(unix)]
        File::open(root).and_then(|d| d.sync_all()).map_err(at)?;
        return Ok(dir);
    }
}

/// Whether `store`'s chain shares a device with its data: an attacker or a
/// failure that takes one takes both.
pub fn same_device(store: &str) -> Option<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let data = std::fs::metadata(store).ok()?.dev();
        let chain = std::fs::metadata(chain_dir(store)).ok()?.dev();
        Some(data == chain)
    }
    #[cfg(not(unix))]
    {
        let _ = store;
        None
    }
}

static CHAINS: OnceLock<Mutex<HashMap<String, Arc<Mutex<Chain>>>>> = OnceLock::new();

/// The open chain of `store`, opened on first use.
pub fn chain(store: &str) -> Result<Arc<Mutex<Chain>>, String> {
    let chains = CHAINS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = chains.lock();
    if let Some(c) = map.get(store) {
        return Ok(c.clone());
    }
    let c = Chain::open(store)?;
    if ledger_dir().is_some() && !store.starts_with("memory:") {
        // Before the lock, which `chain_dir` takes itself: asked under it,
        // the first chain opened with a ledger directory waited for ever.
        let dir = chain_dir(store);
        TAKEN.lock().insert(dir, store.trim_end_matches('/').to_string());
    }
    super::anchor::load_acks(store);
    if same_device(store) == Some(true) {
        log::warn!(
            "the ledger chain of {store} is on the same device as its data ({}); set RDB_LEDGER_DIR or \
             `ledger_dir` to another disk so one failure or one attacker cannot take both",
            c.path.as_ref().map_or_else(String::new, |p| p.display().to_string())
        );
    }
    let c = Arc::new(Mutex::new(c));
    map.insert(store.to_string(), c.clone());
    Ok(c)
}

/// Reads `store`'s chain from disk again, replacing any copy this process
/// held: a database opened (again) must check the file as it is now, not
/// trust a head from before it closed.
pub fn reopen(store: &str) -> Result<Arc<Mutex<Chain>>, String> {
    if let Some(chains) = CHAINS.get() {
        chains.lock().remove(store);
    }
    chain(store)
}

/// Forgets the chain of the database that was at `store`. Its file may be
/// gone or moved, and appending to it still works: after a DROP DATABASE and
/// a CREATE under the same name, every entry went to a deleted file.
pub fn forget(store: &str) {
    if let Some(chains) = CHAINS.get() {
        chains.lock().remove(store);
    }
    TAKEN.lock().retain(|_, by| by != store.trim_end_matches('/'));
}

/// Copies `store`'s chain, as it is now, into the directory `into`
/// (`LedgerHooks::copy_chain`). A broken one as it is: the copy is no better.
pub fn copy_chain(store: &str, into: &Path) -> Result<(), String> {
    if store.starts_with("memory:") {
        return Ok(());
    }
    let from = chain_dir(store).join("chain.log");
    let at = |p: &Path, e: std::io::Error| format!("{}: {e}", p.display());
    // Not in the middle of an append.
    let open = CHAINS.get().and_then(|chains| chains.lock().get(store).cloned());
    let held = open.as_ref().map(|c| c.lock());
    let mut bytes = match std::fs::read(&from) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(at(&from, e)),
    };
    drop(held);
    let r = read(&bytes);
    if r.torn_tail {
        bytes.truncate(r.good_len as usize);
    }
    std::fs::create_dir_all(into).map_err(|e| at(into, e))?;
    let to = into.join("chain.log");
    let written = File::create(&to).and_then(|mut f| f.write_all(&bytes).and_then(|()| f.sync_all()));
    written.map_err(|e| at(&to, e))?;
    #[cfg(unix)]
    File::open(into).and_then(|d| d.sync_all()).map_err(|e| at(into, e))?;
    Ok(())
}

/// The newest stamp inserted under `ledger` in any open chain.
pub fn last_insert(ledger: u128) -> Option<i64> {
    let chains = CHAINS.get()?;
    chains.lock().values().filter_map(|c| c.lock().last_insert.get(&ledger).copied()).max()
}

pub fn hex(h: &[u8]) -> String {
    h.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(ts: i64) -> Item {
        let (width, leaf) = leaf(7, ts, &[(0, b"a"), (1, &ts.to_le_bytes())]);
        Item { op: OP_INSERT, ledger: 7, row_ts: ts, width, leaf }
    }

    #[test]
    fn a_chain_reads_back_and_any_edit_breaks_it() {
        let mut c = Chain::open("memory:t").unwrap();
        c.append(5, &[item(1), item(2)]).unwrap();
        c.append(6, &[item(3)]).unwrap();
        let r = c.reread().unwrap();
        assert!(r.broken.is_none());
        assert_eq!(r.entries.len(), 2);
        let mut bytes = c.memory.clone();
        bytes[40] ^= 1;
        assert!(read(&bytes).broken.is_some());
        let first_len = 8 + 28 + 2 * ITEM_LEN + 32;
        let without_first = c.memory[first_len..].to_vec();
        assert!(read(&without_first).broken.is_some(), "a dropped entry breaks the chain");
    }

    #[test]
    fn an_altered_length_is_not_taken_for_a_torn_tail() {
        let mut c = Chain::open("memory:len").unwrap();
        c.append(1, &[item(1)]).unwrap();
        c.append(2, &[item(2)]).unwrap();
        let mut bytes = c.memory.clone();
        bytes[5] = 0x7f; // the first entry's length, now far past the end
        let r = read(&bytes);
        assert!(r.broken.is_some() && !r.torn_tail, "{r:?}");
        // A genuinely torn last append is still dropped.
        let cut = c.memory[..c.memory.len() - 10].to_vec();
        let r = read(&cut);
        assert!(r.broken.is_none() && r.torn_tail && r.entries.len() == 1);
    }

    #[test]
    fn a_last_append_that_ends_in_zeros_is_a_torn_one() {
        let mut c = Chain::open("memory:zeros").unwrap();
        c.append(1, &[item(1)]).unwrap();
        let first = c.memory.len();
        c.append(2, &[item(2), item(3)]).unwrap();
        // Its blocks written up to some point: from inside the frame's head
        // to inside its hash.
        for written in [first + 2, first + 6, first + 20, c.memory.len() - 40, c.memory.len() - 32] {
            let mut bytes = c.memory.clone();
            bytes[written..].fill(0);
            let r = read(&bytes);
            assert!(r.broken.is_none() && r.torn_tail && r.entries.len() == 1, "{written}: {r:?}");
            assert_eq!(r.good_len as usize, first);
        }
        // Not the last one, and not one with its hash there.
        let mut bytes = c.memory.clone();
        bytes[first - 32..first].fill(0);
        assert!(read(&bytes).broken.is_some());
        let mut bytes = c.memory.clone();
        bytes[first + 40] ^= 1;
        assert!(read(&bytes).broken.is_some());
    }

    #[test]
    fn a_torn_append_goes_with_the_next_one_and_not_by_reading() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().to_str().unwrap();
        let file = dir.path().join("rdb_ledger/chain.log");
        Chain::open(store).unwrap().append(1, &[item(1)]).unwrap();
        let torn = [&std::fs::read(&file).unwrap()[..], &MAGIC[..], &[9, 0, 0, 0, 1]].concat();
        std::fs::write(&file, &torn).unwrap();
        let mut c = Chain::open(store).unwrap();
        assert_eq!(c.not_as_written(&c.reread().unwrap(), false), None);
        assert_eq!(std::fs::read(&file).unwrap(), torn, "opened to be read alone");
        c.append(2, &[item(2)]).unwrap();
        let r = c.reread().unwrap();
        assert!(r.broken.is_none() && !r.torn_tail && r.entries.len() == 2, "{r:?}");
    }

    #[test]
    fn a_file_cut_or_replaced_under_a_running_server_is_told() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().to_str().unwrap();
        let c = chain(store).unwrap();
        c.lock().append(1, &[item(1)]).unwrap();
        let one = std::fs::read(dir.path().join("rdb_ledger/chain.log")).unwrap();
        c.lock().append(2, &[item(2)]).unwrap();
        let said = || {
            let c = c.lock();
            c.not_as_written(&c.reread().unwrap(), false)
        };
        assert_eq!(said(), None);
        // Between two entries: what is left holds in itself.
        std::fs::write(dir.path().join("rdb_ledger/chain.log"), &one).unwrap();
        assert!(said().unwrap().contains("ends at entry 1"));
        std::fs::write(dir.path().join("rdb_ledger/chain.log"), b"").unwrap();
        assert!(said().is_some());
    }

    /// `rdb-ledger-verify` beside a server that goes on writing: longer is
    /// no fault, shorter or another chain is.
    #[test]
    fn a_chain_another_server_writes_may_have_grown() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().to_str().unwrap();
        let file = dir.path().join("rdb_ledger/chain.log");
        let mut server = Chain::open(store).unwrap();
        let empty = Chain::open(store).unwrap();
        server.append(1, &[item(1)]).unwrap();
        let one = std::fs::read(&file).unwrap();
        server.append(2, &[item(2)]).unwrap();
        let verifier = Chain::open(store).unwrap();
        assert_eq!(verifier.not_as_written(&verifier.reread().unwrap(), true), None);
        server.append(3, &[item(3)]).unwrap();
        for c in [&verifier, &empty] {
            let grown = c.reread().unwrap();
            assert_eq!(c.not_as_written(&grown, true), None);
            // In the server itself an entry it did not write is one.
            assert!(c.not_as_written(&grown, false).unwrap().contains("ends at entry 3"));
        }
        // Cut, and cut and gone on from there.
        std::fs::write(&file, &one).unwrap();
        assert!(verifier.not_as_written(&verifier.reread().unwrap(), true).is_some());
        let mut other = Chain::open(store).unwrap();
        for n in 4..7 {
            other.append(n, &[item(n as i64)]).unwrap();
        }
        assert!(verifier.not_as_written(&verifier.reread().unwrap(), true).unwrap().contains("entry 2"));
    }

    /// With a ledger directory, which is set once for a process: this test
    /// again, in one of its own.
    #[test]
    fn a_chain_opens_under_a_ledger_directory() {
        const ROOT: &str = "RDB_TEST_LEDGER_ROOT";
        if let Some(root) = std::env::var_os(ROOT) {
            let root = PathBuf::from(root);
            let keys = ["a", "a_"].map(|n| root.join("data").join(n).to_str().unwrap().to_string());
            for (n, key) in keys.iter().enumerate() {
                chain(key).unwrap().lock().append(1, &[item(n as i64)]).unwrap();
            }
            for (n, key) in keys.iter().enumerate() {
                let c = reopen(key).unwrap();
                let r = c.lock().reread().unwrap();
                assert_eq!((r.entries.len(), r.entries[0].items[0].row_ts), (1, n as i64), "{key}");
                assert!(c.lock().path.as_ref().unwrap().starts_with(root.join("ledger")));
            }
            forget(&keys[0]);
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut again = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["a_chain_opens_under_a_ledger_directory", "--nocapture"])
            .env(ROOT, dir.path())
            .env("RDB_LEDGER_DIR", dir.path().join("ledger"))
            .spawn()
            .unwrap();
        for _ in 0..300 {
            if let Some(ended) = again.try_wait().unwrap() {
                assert!(ended.success(), "{ended}");
                assert_eq!(std::fs::read_dir(dir.path().join("ledger")).unwrap().count(), 2);
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        again.kill().unwrap();
        again.wait().unwrap();
        panic!("no chain opens under a ledger directory");
    }

    #[test]
    fn a_database_made_again_under_a_name_has_a_chain_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("x");
        let key = store.to_str().unwrap();
        chain(key).unwrap().lock().append(1, &[item(1)]).unwrap();
        std::fs::remove_dir_all(&store).unwrap();
        forget(key);
        chain(key).unwrap().lock().append(1, &[item(2)]).unwrap();
        let r = chain(key).unwrap().lock().reread().unwrap();
        assert_eq!((r.entries.len(), r.entries[0].items[0].row_ts), (1, 2));
    }

    #[test]
    fn a_copy_has_every_whole_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("a"), dir.path().join("b/rdb_ledger"));
        let key = from.to_str().unwrap();
        copy_chain(key, &to).unwrap();
        assert!(!to.exists(), "no chain, no copy");
        let c = chain(key).unwrap();
        c.lock().append(1, &[item(1)]).unwrap();
        c.lock().append(2, &[item(2)]).unwrap();
        let file = from.join("rdb_ledger/chain.log");
        let whole = std::fs::read(&file).unwrap();
        std::fs::write(&file, [&whole[..], &MAGIC[..]].concat()).unwrap();
        copy_chain(key, &to).unwrap();
        assert_eq!(std::fs::read(to.join("chain.log")).unwrap(), whole);
    }

    #[test]
    fn two_paths_that_give_one_name_do_not_share_a_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (a, b) = (dir_under(root, "/d/a"), dir_under(root, "/d/a_"));
        assert_eq!((&a, dir_under(root, "/d/a/")), (&b, a.clone()), "either has the plain name alone");
        TAKEN.lock().insert(a.clone(), "/d/a".to_string());
        let second = dir_under(root, "/d/a_");
        assert_ne!(second, a);
        assert_eq!(dir_under(root, "/d/a"), a);
        // After a restart, whichever is opened first.
        std::fs::create_dir_all(&second).unwrap();
        TAKEN.lock().remove(&a);
        assert_eq!((dir_under(root, "/d/a_"), dir_under(root, "/d/a")), (second, a));
    }

    /// Files put into the directories of two such databases before either has
    /// a chain open stay apart, after a restart too.
    #[test]
    fn a_claimed_directory_is_of_one_database() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("ledger");
        let first = claim_under(&root, "/d/a.b").unwrap();
        let second = claim_under(&root, "/d/a_b").unwrap();
        assert_ne!(first, second);
        assert_eq!((claim_under(&root, "/d/a.b/").unwrap(), claim_under(&root, "/d/a_b").unwrap()), (first.clone(), second.clone()));
        TAKEN.lock().retain(|d, _| !d.starts_with(&root));
        assert_eq!((claim_under(&root, "/d/a_b").unwrap(), claim_under(&root, "/d/a.b").unwrap()), (second, first));
        TAKEN.lock().retain(|d, _| !d.starts_with(&root));
    }

    #[test]
    fn a_leaf_ignores_columns_added_later_and_sees_any_change() {
        let (w, l) = leaf(1, 10, &[(0, b"x"), (1, b"y")]);
        assert_eq!(leaf_upto(1, 10, w, &[(0, b"x"), (1, b"y"), (2, b"new")]), l);
        assert_ne!(leaf_upto(1, 10, w, &[(0, b"x"), (1, b"z")]), l);
        assert_ne!(leaf_upto(1, 11, w, &[(0, b"x"), (1, b"y")]), l);
    }
}
