//! Anchors: copies of a chain's head kept where the database host cannot
//! rewrite them (docs/ledger-and-vault-plan.md §3.4, phase L3).
//!
//! The chain catches any edit of one entry, but not someone who rewrites the
//! data, the chain and every hash together. An anchor is an outside copy of
//! "entry N had hash H at time T". Once that copy exists, the chain can no
//! longer be recomputed or cut back unnoticed.
//!
//! Sinks:
//!
//! - **`dir:<path>`**: a file per anchor under `<path>/<store>/`, written
//!   once and synced, never overwritten. It belongs on another disk, or a
//!   mount this host can only append to.
//! - **`s3://bucket/prefix`** (feature `ledger_s3`): an object per anchor
//!   under S3 Object Lock in COMPLIANCE mode, which not even the bucket's
//!   owner can delete before the retention date. The response's `Date`
//!   becomes the trusted clock's witness.
//!
//! Sinks come from `RDB_LEDGER_ANCHORS` (comma-separated), the enterprise
//! configuration's `ledger_anchor` lines, and each ledger table's
//! `ANCHOR TO`.
//!
//! **Async by default.** A thread anchors each store's head about once a
//! second. A commit does not wait, but the unanchored window is bounded by
//! `RDB_LEDGER_MAX_UNANCHORED_SECS` (default 60). Past it, ledger writes are
//! refused (`refuse_writes`, the default) or go on with an error in the log
//! every time (`RDB_LEDGER_ON_ANCHOR_FAILURE=continue`). With
//! `RDB_LEDGER_ANCHOR_MODE=sync`, every commit's head is anchored before the
//! commit returns.
//!
//! An anchor's text, one line per field:
//!
//! ```text
//! rdb-anchor-v1
//! store <store>
//! seq <n>
//! head <hex>
//! time <micros>
//! ```

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::store::{self, Chain, Hash, Item, OP_EVENT};

/// One store's anchoring state.
#[derive(Default)]
struct State {
    sinks: Vec<String>,
    /// The newest appended head not yet anchored everywhere: seq, hash, when.
    pending: Option<(u64, Hash, Instant)>,
    /// The head the store was opened with, until the worker has asked the
    /// sinks for it ([`anchor_opened`]).
    opened: Option<(u64, Hash)>,
    /// The newest anchored seq per sink.
    anchored: HashMap<String, u64>,
    /// Held by the one that writes anchors: the worker, or a commit in sync
    /// mode ([`anchor_now`]).
    writing: Arc<Mutex<()>>,
    last_error: Option<String>,
}

static STATES: OnceLock<Mutex<HashMap<String, State>>> = OnceLock::new();
static GLOBAL_SINKS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
static WORKER: OnceLock<()> = OnceLock::new();

fn states() -> &'static Mutex<HashMap<String, State>> {
    STATES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn global_sinks() -> &'static Mutex<Vec<String>> {
    GLOBAL_SINKS.get_or_init(|| {
        let from_env: Vec<String> = std::env::var("RDB_LEDGER_ANCHORS")
            .map(|v| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        Mutex::new(from_env)
    })
}

/// Adds a sink every store anchors to (the enterprise configuration's
/// `ledger_anchor` lines).
pub fn add_global_sink(sink: String) {
    let mut g = global_sinks().lock();
    if !g.contains(&sink) {
        g.push(sink);
    }
}

/// Adds sinks a ledger table's policy names to its store's set.
pub fn add_sinks(store_key: &str, sinks: &[String]) {
    if sinks.is_empty() {
        return;
    }
    let mut s = states().lock();
    let st = s.entry(store_key.to_string()).or_default();
    for sink in sinks {
        if !st.sinks.contains(sink) {
            st.sinks.push(sink.clone());
        }
    }
}

/// Forgets every store's sinks and marks, as a new process would not have
/// them: for tests that reopen a database in the same process.
#[doc(hidden)]
pub fn forget_process_state() {
    states().lock().clear();
}

/// Forgets what `store_key`'s sinks were found or made to hold: another
/// database is opened there now ([`store::forget`]).
pub fn forget(store_key: &str) {
    states().lock().remove(store_key);
}

fn sinks_of(store_key: &str) -> Vec<String> {
    let mut all = global_sinks().lock().clone();
    if let Some(st) = states().lock().get(store_key) {
        for s in &st.sinks {
            if !all.contains(s) {
                all.push(s.clone());
            }
        }
    }
    all
}

fn sync_mode() -> bool {
    std::env::var("RDB_LEDGER_ANCHOR_MODE").is_ok_and(|v| v.eq_ignore_ascii_case("sync"))
}

fn max_unanchored() -> Duration {
    Duration::from_secs(
        std::env::var("RDB_LEDGER_MAX_UNANCHORED_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(60),
    )
}

fn refuse_on_failure() -> bool {
    !std::env::var("RDB_LEDGER_ON_ANCHOR_FAILURE").is_ok_and(|v| v.eq_ignore_ascii_case("continue"))
}

/// Refuses ledger writes to `store_key` once its head has gone unanchored
/// longer than the bound and the policy is to stop.
pub fn admit_writes(store_key: &str) -> Result<(), String> {
    if sinks_of(store_key).is_empty() {
        return Ok(());
    }
    // Overdue: one attempt now before refusing. The head may have gone
    // unanchored only because no sink was known yet (vault audits chained
    // before the first ledger-table write named its sinks), not because a
    // sink failed.
    let overdue = states().lock().get(store_key).and_then(|st| st.pending).is_some_and(|(_, _, since)| since.elapsed() > max_unanchored());
    if overdue {
        anchor_now(store_key);
    }
    let s = states().lock();
    let Some(st) = s.get(store_key) else { return Ok(()) };
    let Some((seq, _, since)) = st.pending else { return Ok(()) };
    if since.elapsed() <= max_unanchored() {
        return Ok(());
    }
    let why = format!(
        "the ledger head (entry {seq}) has not been anchored for {} s{}",
        since.elapsed().as_secs(),
        // It names the sink and the file: not for a tenant.
        st.last_error
            .as_ref()
            .filter(|_| !crate::server_names::held())
            .map_or_else(String::new, |e| format!(": {e}"))
    );
    if refuse_on_failure() {
        Err(format!("55000: {why}; ledger writes stop until an anchor succeeds"))
    } else {
        log::error!("{why}; writing on (RDB_LEDGER_ON_ANCHOR_FAILURE=continue)");
        Ok(())
    }
}

/// Notes a new head of `store_key`'s chain, anchoring it now in sync mode.
///
/// The head as it is now: another commit's entry may be past the caller's
/// already, and anchoring it covers both.
pub fn note_append(store_key: &str, chain: &Arc<Mutex<Chain>>) {
    let (seq, hash) = {
        let c = chain.lock();
        (c.seq, c.head)
    };
    {
        let mut s = states().lock();
        let st = s.entry(store_key.to_string()).or_default();
        let since = st.pending.map_or_else(Instant::now, |(_, _, t)| t);
        st.pending = Some((seq, hash, since));
    }
    if sync_mode() {
        anchor_now(store_key);
    } else {
        start_worker();
    }
}

/// At open: the chain's head is to be anchored to every sink not holding it
/// yet ([`anchor_opened`]). A head the last run did not anchor (it stopped,
/// or its sink was away), or a sink named after the last entry was written
/// (`RDB_LEDGER_ANCHORS` added to a running service), was otherwise anchored
/// only with the next entry. By the worker, in sync mode too: a sink may be
/// slow to answer, and the start does not wait for it.
pub fn note_open(store_key: &str, chain: &Arc<Mutex<Chain>>) {
    let (seq, head) = {
        let c = chain.lock();
        (c.seq, c.head)
    };
    if seq == 0 || sinks_of(store_key).is_empty() {
        return;
    }
    {
        let mut s = states().lock();
        let st = s.entry(store_key.to_string()).or_default();
        // What the sink holds is the truth at open, not what this process
        // remembers: the directory may be a restored one.
        st.anchored.clear();
        st.opened = Some((seq, head));
    }
    start_worker();
}

/// Anchors the head `store_key` was opened with ([`note_open`]), where a
/// sink does not hold it. What each sink holds already is read first, so a
/// restart writes nothing new.
fn anchor_opened(store_key: &str) {
    let Some((seq, head)) = states().lock().get_mut(store_key).and_then(|st| st.opened.take()) else { return };
    let mut behind = false;
    for sink in sinks_of(store_key) {
        // Asked with no lock held. One that cannot be read counts as behind:
        // writing it says why, or gives it the head.
        let held = read_sink(&sink, store_key).map(|v| v.iter().map(|(n, _, _)| *n).max().unwrap_or(0));
        let mut s = states().lock();
        let mark = s.entry(store_key.to_string()).or_default().anchored.entry(sink).or_insert(0);
        // (An entry written meanwhile may be anchored by now.)
        *mark = held.unwrap_or(0).max(*mark);
        behind |= *mark < seq;
    }
    if behind {
        let mut s = states().lock();
        let st = s.entry(store_key.to_string()).or_default();
        if st.pending.is_none_or(|(p, _, _)| p < seq) {
            st.pending = Some((seq, head, Instant::now()));
        }
    }
}

fn start_worker() {
    WORKER.get_or_init(|| {
        let _ = std::thread::Builder::new().name("rdb-ledger-anchor".into()).spawn(|| loop {
            std::thread::sleep(Duration::from_secs(1));
            let keys: Vec<String> = states().lock().keys().cloned().collect();
            for k in keys {
                anchor_opened(&k);
                anchor_now(&k);
            }
        });
    });
}

fn anchor_text(store_key: &str, seq: u64, head: &Hash, time: i64) -> String {
    let text = format!("rdb-anchor-v1\nstore {store_key}\nseq {seq}\nhead {}\ntime {time}\n", store::hex(head));
    // Signed (ML-DSA-65) unless signing is off (`sign`'s docs): the
    // signature covers every line above it.
    #[cfg(feature = "pqc")]
    if let Some(sig) = super::sign::sign(store_key, &text) {
        return text + &sig;
    }
    text
}

/// Whether an anchor's signature, if it has one, holds: `Some(false)` for a
/// bad one, `None` for none or no key to check it with.
fn signature_holds(store_key: &str, text: &str) -> Option<bool> {
    let at = text.find("sig-mldsa65 ")?;
    #[cfg(feature = "pqc")]
    {
        let sig = text[at + "sig-mldsa65 ".len()..].trim();
        super::sign::verify(store_key, &text[..at], sig)
    }
    #[cfg(not(feature = "pqc"))]
    {
        let _ = (at, store_key);
        None
    }
}

/// Anchors `store_key`'s pending head to every sink that does not have it.
/// One at a time for each store: a commit in sync mode must not take a file
/// the worker has only begun for its anchor. What is pending is read after
/// the wait, which may have been for this very entry.
fn anchor_now(store_key: &str) {
    let writing = states().lock().get(store_key).filter(|s| s.pending.is_some()).map(|s| s.writing.clone());
    let Some(writing) = writing else { return };
    let _writing = writing.lock();
    let Some((seq, head, _)) = states().lock().get(store_key).and_then(|s| s.pending) else { return };
    let sinks = sinks_of(store_key);
    if sinks.is_empty() {
        return;
    }
    let time = super::clock::now_micros();
    let text = anchor_text(store_key, seq, &head, time);
    let mut failed: Option<String> = None;
    for sink in &sinks {
        let done = states().lock().get(store_key).and_then(|s| s.anchored.get(sink).copied()).unwrap_or(0);
        if done >= seq {
            continue;
        }
        match write(sink, store_key, seq, &head, &text) {
            Ok(()) => {
                if let Some(st) = states().lock().get_mut(store_key) {
                    st.anchored.insert(sink.clone(), seq);
                }
            }
            Err(e) => failed = Some(format!("{sink}: {e}")),
        }
    }
    let mut s = states().lock();
    if let Some(st) = s.get_mut(store_key) {
        st.last_error = failed.clone();
        let everywhere = sinks.iter().all(|k| st.anchored.get(k).copied().unwrap_or(0) >= seq);
        if everywhere && st.pending.is_some_and(|(p, _, _)| p == seq) {
            st.pending = None;
        }
    }
    if let Some(e) = failed {
        log::warn!("ledger anchor of {store_key} entry {seq} failed: {e}");
    }
}

fn store_dir_name(store_key: &str) -> String {
    store_key
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect::<String>()
        .trim_matches('_')
        .to_string()
}

/// An anchor's name in its sink.
fn anchor_name(seq: u64, head: &Hash) -> String {
    format!("anchor-{seq:020}-{}", &store::hex(head)[..16])
}

/// The files of a `dir:` sink an entry's anchor may be in, in the order they
/// are tried: after the first, one more for each that was cut short (a full
/// disk, a power cut), since none is written over.
fn anchor_files(dir: PathBuf, name: String) -> impl Iterator<Item = PathBuf> {
    (1..=100).map(move |n| dir.join(if n == 1 { name.clone() } else { format!("{name}-{n}") }))
}

/// Whether `text` is the whole anchor of exactly this entry.
fn is_anchor_of(store_key: &str, text: &str, seq: u64, head: &Hash) -> bool {
    text.ends_with('\n')
        && signature_holds(store_key, text) != Some(false)
        && parse(text).is_some_and(|(n, h, _)| n == seq && h == store::hex(head))
}

fn write(sink: &str, store_key: &str, seq: u64, head: &Hash, text: &str) -> Result<(), String> {
    let name = anchor_name(seq, head);
    if let Some(path) = sink.strip_prefix("dir:") {
        use std::io::Write;
        let dir = PathBuf::from(path).join(store_dir_name(store_key));
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        for file in anchor_files(dir.clone(), name) {
            // Never over an existing file. One of this name is this entry's
            // (its seq and head are the name), written by an earlier run,
            // which may have stopped before it was whole or synced.
            match std::fs::OpenOptions::new().write(true).create_new(true).open(&file) {
                Ok(mut f) => {
                    if let Err(e) = f.write_all(text.as_bytes()).and_then(|()| f.sync_all()) {
                        drop(f);
                        let _ = std::fs::remove_file(&file);
                        return Err(e.to_string());
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let there = std::fs::read(&file).map_err(|e| e.to_string())?;
                    if !is_anchor_of(store_key, &String::from_utf8_lossy(&there), seq, head) {
                        continue;
                    }
                    // (Windows syncs no file opened to be read.)
                    #[cfg(unix)]
                    std::fs::File::open(&file).and_then(|f| f.sync_all()).map_err(|e| e.to_string())?;
                }
                Err(e) => return Err(e.to_string()),
            }
            if let Ok(d) = std::fs::File::open(&dir) {
                let _ = d.sync_all();
            }
            return Ok(());
        }
        return Err(format!("no file of entry {seq} there is whole"));
    }
    if sink.starts_with("s3://") {
        return s3::put(sink, &format!("{}/{name}", store_dir_name(store_key)), text.as_bytes());
    }
    Err(format!("unknown anchor sink {sink}"))
}

/// Every anchor `sink` holds for `store_key`: (seq, head hex, time).
fn read_sink(sink: &str, store_key: &str) -> Result<Vec<(u64, String, i64)>, String> {
    let texts: Vec<String> = if let Some(path) = sink.strip_prefix("dir:") {
        let dir = PathBuf::from(path).join(store_dir_name(store_key));
        match std::fs::read_dir(&dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.to_string()),
            Ok(entries) => entries
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().starts_with("anchor-"))
                .filter_map(|e| std::fs::read_to_string(e.path()).ok())
                .collect(),
        }
    } else if sink.starts_with("s3://") {
        s3::read_all(sink, &store_dir_name(store_key))?
    } else {
        return Err(format!("unknown anchor sink {sink}"));
    };
    // An anchor whose signature does not verify is not an anchor this
    // database wrote: it is reported as such rather than read.
    let mut out = Vec::new();
    for t in texts.iter().filter(|t| !is_of_another(store_key, t)) {
        if signature_holds(store_key, t) == Some(false) {
            return Err("an anchor's ML-DSA signature does not verify: it was not written by this database's key".to_string());
        }
        out.extend(parse(t));
    }
    Ok(out)
}

/// Whether an anchor names another store than `store_key`. Two may share a
/// directory in the sink, whose name keeps letters and digits of the path
/// alone (databases `a` and `a_`), and each read the other's anchors as
/// entries gone from its own chain.
fn is_of_another(store_key: &str, text: &str) -> bool {
    let named = text.lines().find_map(|l| l.strip_prefix("store "));
    named.is_some_and(|named| named.trim_matches('/') != store_key.trim_matches('/'))
}

fn parse(text: &str) -> Option<(u64, String, i64)> {
    let mut lines = text.lines();
    if lines.next()? != "rdb-anchor-v1" {
        return None;
    }
    let (mut seq, mut head, mut time) = (None, None, None);
    for l in lines {
        match l.split_once(' ') {
            Some(("seq", v)) => seq = v.parse().ok(),
            Some(("head", v)) => head = Some(v.to_string()),
            Some(("time", v)) => time = v.parse().ok(),
            _ => {}
        }
    }
    Some((seq?, head?, time?))
}

/// What one sink holds: its name, and every anchor as [`read_sink`] gives them.
pub type SinkRead = (String, Result<Vec<(u64, String, i64)>, String>);

/// Every sink of `store_key` read, for [`verify_lines`]. Before the chain is:
/// an entry is anchored only once it is in the chain, so a chain read after
/// the anchors has every entry they name. Read before them, an entry written
/// and anchored in between read as gone from the chain.
pub fn read_sinks(store_key: &str) -> Vec<SinkRead> {
    sinks_of(store_key)
        .into_iter()
        .map(|sink| {
            let found = read_sink(&sink, store_key);
            (sink, found)
        })
        .collect()
}

/// What `VERIFY LEDGER` says about each sink: the newest anchor it holds,
/// and whether the chain, read after them, still has that entry with that
/// hash.
pub fn verify_lines(sinks: Vec<SinkRead>, read: &store::ChainRead) -> Vec<String> {
    let mut lines = Vec::new();
    if sinks.is_empty() {
        lines.push(
            "WARNING   no anchors: the chain proves entries were not edited one by one, not that the whole \
             chain was not rewritten (set ANCHOR TO, RDB_LEDGER_ANCHORS or ledger_anchor)"
                .to_string(),
        );
        return lines;
    }
    let acknowledged = acknowledged_heads(read);
    // A sink is a path or a bucket of the operator's: a tenant sees which
    // one by its number.
    let held = crate::server_names::held();
    for (n, (sink, found)) in sinks.into_iter().enumerate() {
        let sink = if held { (n + 1).to_string() } else { sink };
        match found {
            Err(_) if held => lines.push(format!("UNKNOWN   anchor {sink}: could not be read")),
            Err(e) => lines.push(format!("UNKNOWN   anchor {sink}: could not be read: {e}")),
            Ok(anchors) => {
                let Some(newest) = anchors.iter().max_by_key(|a| (a.2, a.0)) else {
                    lines.push(format!("WARNING   anchor {sink}: holds no anchor yet"));
                    continue;
                };
                // Every anchor must name an entry the chain still has, unless a
                // rollback past it was acknowledged.
                let mut bad = Vec::new();
                for (seq, head, _) in &anchors {
                    let ok = read.entries.get((*seq as usize).wrapping_sub(1)).is_some_and(|e| store::hex(&e.hash) == *head);
                    if !ok && !acknowledged.contains(head) {
                        bad.push(*seq);
                    }
                }
                if bad.is_empty() {
                    lines.push(format!("OK        anchor {sink}: newest entry {} matches the chain", newest.0));
                } else {
                    bad.sort_unstable();
                    lines.push(format!(
                        "TAMPERED  anchor {sink}: entries {:?} were anchored with other hashes or are gone from the \
                         chain: it was rewritten or rolled back (ACKNOWLEDGE LEDGER ROLLBACK records a restore, or a \
                         database made again where another one was)",
                        &bad[..bad.len().min(10)]
                    ));
                }
            }
        }
    }
    lines
}

/// The anchored heads an acknowledged rollback names.
fn acknowledged_heads(read: &store::ChainRead) -> HashSet<String> {
    let mut out = HashSet::new();
    let acks = ACKS.get_or_init(|| Mutex::new(HashMap::new())).lock();
    for e in &read.entries {
        for i in e.items.iter().filter(|i| i.op == OP_EVENT) {
            if let Some(heads) = acks.get(&i.leaf) {
                out.extend(heads.iter().cloned());
            }
        }
    }
    out
}

/// Acknowledged rollbacks' texts by their event leaf, so `VERIFY` can tell
/// which anchors they cover. Kept beside the chain as `acks.log`.
static ACKS: OnceLock<Mutex<HashMap<Hash, Vec<String>>>> = OnceLock::new();

fn acks_path(store_key: &str) -> Option<PathBuf> {
    if store_key.starts_with("memory:") { None } else { Some(store::chain_dir(store_key).join("acks.log")) }
}

/// Loads `store_key`'s acknowledged rollbacks (each line `<leaf hex> <head hex>…`).
pub fn load_acks(store_key: &str) {
    let Some(path) = acks_path(store_key) else { return };
    let Ok(text) = std::fs::read_to_string(path) else { return };
    let mut acks = ACKS.get_or_init(|| Mutex::new(HashMap::new())).lock();
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(leaf) = parts.next().and_then(unhex) else { continue };
        acks.insert(leaf, parts.map(str::to_string).collect());
    }
}

fn unhex(s: &str) -> Option<Hash> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

/// What a customer is told when an anchor of the operator's cannot be read.
const UNREAD: &str = "an anchor of this ledger could not be read, so nothing was acknowledged; the server's log says why";

/// `ACKNOWLEDGE LEDGER ROLLBACK`: records, in the chain itself, that the
/// anchors past its head are a restore's and not tampering, with who said
/// so and why. Verification then accepts those anchors; the event stays in
/// the chain, and is itself anchored, for good.
pub fn acknowledge_rollback(store_key: &str, reason: &str, role: &str) -> Result<Vec<String>, String> {
    let chain = store::chain(store_key)?;
    let sinks = read_sinks(store_key);
    let read = chain.lock().reread()?;
    let mut orphaned = Vec::new();
    for (sink, found) in sinks {
        // A customer is not told which path, bucket or host was asked.
        let anchors = found.map_err(|e| {
            if !crate::server_names::held() {
                return e;
            }
            log::warn!("ledger {store_key}: anchor {sink}: {e}");
            UNREAD.to_string()
        })?;
        for (seq, head, _) in anchors {
            let ok = read.entries.get((seq as usize).wrapping_sub(1)).is_some_and(|e| store::hex(&e.hash) == head);
            if !ok && !orphaned.contains(&head) {
                orphaned.push(head);
            }
        }
    }
    if orphaned.is_empty() {
        return Ok(vec!["nothing to acknowledge: every anchor matches the chain".to_string()]);
    }
    let text = format!(
        "rollback acknowledged by {}: {} anchored head(s) past the restored chain; reason: {reason}",
        if role.is_empty() { "?" } else { role },
        orphaned.len()
    );
    let leaf = store::event_leaf(&text);
    if let Some(path) = acks_path(store_key) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&path).map_err(|e| e.to_string())?;
        writeln!(f, "{} {}", store::hex(&leaf), orphaned.join(" ")).and_then(|()| f.sync_all()).map_err(|e| e.to_string())?;
    }
    ACKS.get_or_init(|| Mutex::new(HashMap::new())).lock().insert(leaf, orphaned.clone());
    let item = Item { op: OP_EVENT, ledger: 0, row_ts: super::clock::now_micros(), width: 0, leaf };
    chain.lock().append(0, &[item])?;
    note_append(store_key, &chain);
    log::warn!("ledger {store_key}: {text}");
    Ok(vec![text])
}

/// Whether `sink` holds the anchor of exactly this entry, asked for by its
/// name: one file or one key, not everything the sink holds.
fn holds(sink: &str, store_key: &str, seq: u64, head: &Hash) -> Result<bool, String> {
    let name = anchor_name(seq, head);
    if let Some(path) = sink.strip_prefix("dir:") {
        for file in anchor_files(PathBuf::from(path).join(store_dir_name(store_key)), name) {
            match std::fs::read(file) {
                Ok(text) if is_anchor_of(store_key, &String::from_utf8_lossy(&text), seq, head) => return Ok(true),
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.to_string()),
            }
        }
        return Ok(false);
    }
    if sink.starts_with("s3://") {
        return s3::has(sink, &format!("{}/{name}", store_dir_name(store_key)));
    }
    Err(format!("unknown anchor sink {sink}"))
}

/// Learns which sinks hold the chain's head already, of those this process
/// has written nothing to and read nothing from yet: after a restart it
/// knows only the anchors it wrote itself. Returned: how many hold another
/// head or none, and how many could not be asked.
pub fn note_held(store_key: &str, seq: u64, head: &Hash) -> (usize, usize) {
    let (mut behind, mut unread) = (0, 0);
    if seq == 0 {
        return (behind, unread);
    }
    for sink in sinks_of(store_key) {
        let mark = states().lock().get(store_key).and_then(|st| st.anchored.get(&sink).copied());
        if let Some(mark) = mark {
            behind += usize::from(mark < seq);
            continue;
        }
        // Asked with no lock held: a sink may be slow to answer.
        match holds(&sink, store_key, seq, head) {
            Ok(true) => {
                let mut s = states().lock();
                let mark = s.entry(store_key.to_string()).or_default().anchored.entry(sink).or_insert(seq);
                *mark = seq.max(*mark);
            }
            Ok(false) => behind += 1,
            Err(e) => {
                log::warn!("ledger {store_key}: anchor {sink}: {e}");
                unread += 1;
            }
        }
    }
    (behind, unread)
}

/// The newest seq every sink of `store_key` has anchored, as this process
/// wrote or read them (`None` before the first, or with no sinks).
pub fn anchored_seq(store_key: &str) -> Option<u64> {
    let sinks = sinks_of(store_key);
    if sinks.is_empty() {
        return None;
    }
    let s = states().lock();
    let st = s.get(store_key)?;
    sinks.iter().map(|k| st.anchored.get(k).copied().unwrap_or(0)).min()
}

/// What `SHOW LEDGER` says about anchoring, for a chain whose head is
/// entry `seq`.
pub fn show_lines(store_key: &str, seq: u64, head: &Hash) -> Vec<String> {
    let sinks = sinks_of(store_key);
    if sinks.is_empty() {
        return vec!["anchors: none".to_string()];
    }
    let (behind, unread) = note_held(store_key, seq, head);
    let held = crate::server_names::held();
    let s = states().lock();
    let st = s.get(store_key);
    // The verify key on a line of its own: 3,904 hex characters.
    #[cfg(feature = "pqc")]
    let key = super::sign::public_hex(store_key);
    #[cfg(not(feature = "pqc"))]
    let key: Option<String> = None;
    let signed = if key.is_some() { ", signed ML-DSA-65" } else { ", unsigned" };
    let mut lines = vec![format!(
        "anchors: {} ({}{signed}), unanchored: {}",
        if held { sinks.len().to_string() } else { sinks.join(" ") },
        if sync_mode() { "sync" } else { "async" },
        st.and_then(|st| st.pending).map_or_else(
            || match (behind, unread) {
                (0, 0) => "none".to_string(),
                _ if st.is_some_and(|st| st.opened.is_some()) => format!("entry {seq}, being anchored since the start"),
                (0, _) => format!("not known, {unread} anchor(s) could not be read"),
                _ => format!("entry {seq}, until the next entry is written"),
            },
            |(seq, _, since)| format!("entry {seq} for {} s", since.elapsed().as_secs())
        )
    )];
    if let Some(k) = key {
        lines.push(format!("anchor verify key: {k}"));
    }
    if let Some(e) = st.and_then(|st| st.last_error.as_ref()) {
        lines.push(if held { "last anchor failed".to_string() } else { format!("last anchor error: {e}") });
    }
    lines
}

#[cfg(feature = "ledger_s3")]
mod s3 {
    use rasterizeddb_core::core::backup::s3::{Credentials, Endpoint, S3Client, S3Config};

    /// How long an anchor object is locked: `RDB_LEDGER_ANCHOR_LOCK_DAYS`,
    /// ten years by default.
    fn lock_days() -> i64 {
        std::env::var("RDB_LEDGER_ANCHOR_LOCK_DAYS").ok().and_then(|v| v.parse().ok()).unwrap_or(3660)
    }

    fn client(sink: &str) -> Result<(S3Client, String), String> {
        let rest = sink.strip_prefix("s3://").ok_or("not an s3:// sink")?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        let region = std::env::var("AWS_REGION").or_else(|_| std::env::var("AWS_DEFAULT_REGION")).unwrap_or_else(|_| "us-east-1".into());
        let endpoint_url = std::env::var("RDB_LEDGER_S3_ENDPOINT")
            .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
            .unwrap_or_else(|_| format!("https://s3.{region}.amazonaws.com"));
        let path_style = !endpoint_url.contains("amazonaws.com");
        let endpoint = Endpoint::parse(&endpoint_url)?;
        let credentials = Credentials::from_env().ok_or("no AWS credentials in the environment for the anchor sink")?;
        let config = S3Config { endpoint, region, bucket: bucket.to_string(), credentials, path_style, max_attempts: 3 };
        let client = S3Client::new(config).map_err(|e| e.to_string())?;
        Ok((client, prefix.trim_matches('/').to_string()))
    }

    fn runtime() -> Result<tokio::runtime::Runtime, String> {
        tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())
    }

    /// Runs `f` on a thread of its own. The S3 calls block on a runtime
    /// they make, and the caller may already be on one: `VERIFY LEDGER`
    /// and a sync-mode anchor run on the statement's worker, where starting
    /// a runtime panics ("Cannot start a runtime from within a runtime").
    fn off_runtime<T: Send>(f: impl FnOnce() -> Result<T, String> + Send) -> Result<T, String> {
        std::thread::scope(|s| s.spawn(f).join().unwrap_or_else(|_| Err("the anchor store call panicked".to_string())))
    }

    pub fn put(sink: &str, key: &str, body: &[u8]) -> Result<(), String> {
        off_runtime(|| {
            let (client, prefix) = client(sink)?;
            let full = if prefix.is_empty() { key.to_string() } else { format!("{prefix}/{key}") };
            let until = super::super::clock::rfc3339_days_from_now(lock_days());
            let date = runtime()?.block_on(client.put_object_locked(&full, body, &until)).map_err(|e| e.to_string())?;
            if let Some(micros) = date.as_deref().and_then(super::super::clock::parse_http_date) {
                super::super::clock::witness(micros);
            }
            Ok(())
        })
    }

    /// Whether the object `key` is there.
    pub fn has(sink: &str, key: &str) -> Result<bool, String> {
        off_runtime(|| {
            let (client, prefix) = client(sink)?;
            let full = if prefix.is_empty() { key.to_string() } else { format!("{prefix}/{key}") };
            let keys = runtime()?.block_on(client.list_prefix(&full)).map_err(|e| e.to_string())?;
            Ok(!keys.is_empty())
        })
    }

    pub fn read_all(sink: &str, dir: &str) -> Result<Vec<String>, String> {
        off_runtime(|| {
            let (client, prefix) = client(sink)?;
            let full = if prefix.is_empty() { format!("{dir}/") } else { format!("{prefix}/{dir}/") };
            let rt = runtime()?;
            let keys = rt.block_on(client.list_prefix(&full)).map_err(|e| e.to_string())?;
            let mut out = Vec::new();
            for (key, _) in keys {
                let bytes = rt.block_on(client.get_object(&key)).map_err(|e| e.to_string())?;
                out.push(String::from_utf8_lossy(&bytes).into_owned());
            }
            Ok(out)
        })
    }
}

#[cfg(not(feature = "ledger_s3"))]
mod s3 {
    pub fn put(sink: &str, _key: &str, _body: &[u8]) -> Result<(), String> {
        Err(format!("{sink}: this build has no S3 anchors (feature `ledger_s3`)"))
    }

    pub fn has(sink: &str, _key: &str) -> Result<bool, String> {
        Err(format!("{sink}: this build has no S3 anchors (feature `ledger_s3`)"))
    }

    pub fn read_all(sink: &str, _dir: &str) -> Result<Vec<String>, String> {
        Err(format!("{sink}: this build has no S3 anchors (feature `ledger_s3`)"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dir_anchor_round_trips_and_a_rewritten_chain_is_caught() {
        let dir = std::env::temp_dir().join(format!("rdb-anchor-test-{}", std::process::id()));
        let sink = format!("dir:{}", dir.display());
        let key = "memory:anchor-test";
        add_sinks(key, &[sink.clone()]);
        let chain = store::chain(key).unwrap();
        let item = Item { op: super::super::store::OP_INSERT, ledger: 1, row_ts: 1, width: 1, leaf: [7; 32] };
        let h = chain.lock().append(1, &[item]).unwrap();
        {
            let mut s = states().lock();
            s.get_mut(key).unwrap().pending = Some((1, h, Instant::now()));
        }
        anchor_now(key);
        let read = chain.lock().reread().unwrap();
        assert!(verify_lines(read_sinks(key), &read).iter().any(|l| l.starts_with("OK        anchor")));
        // A different chain under the same store: the anchor no longer matches.
        let other = store::read(&[]);
        assert!(verify_lines(read_sinks(key), &other).iter().any(|l| l.starts_with("TAMPERED")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_sink_learned_after_a_restart_is_asked_what_it_holds() {
        let dir = std::env::temp_dir().join(format!("rdb-anchor-held-test-{}", std::process::id()));
        let sink = format!("dir:{}", dir.display());
        let key = "memory:anchor-held-test";
        let (one, two) = ([1u8; 32], [2u8; 32]);
        let said = |seq, head: &Hash| show_lines(key, seq, head).remove(0);
        // As a restart leaves it: the sink named, nothing known of it.
        let restart = || {
            states().lock().remove(key);
            add_sinks(key, &[sink.clone()]);
        };
        restart();
        assert!(said(1, &one).contains("unanchored: entry 1"), "{}", said(1, &one));
        write(&sink, key, 1, &one, &anchor_text(key, 1, &one, 5)).unwrap();
        assert!(said(1, &one).ends_with("unanchored: none"), "{}", said(1, &one));
        assert_eq!(anchored_seq(key), Some(1));
        // Another head of the same entry, and a later one, are not held.
        restart();
        assert!(said(1, &two).contains("unanchored: entry 1"), "{}", said(1, &two));
        assert!(said(2, &two).contains("unanchored: entry 2"), "{}", said(2, &two));
        assert_eq!(anchored_seq(key), Some(0));
        // One that cannot be asked is neither.
        states().lock().remove(key);
        add_sinks(key, &["nowhere:/x".to_string()]);
        assert!(said(1, &one).contains("unanchored: not known"), "{}", said(1, &one));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_head_the_last_run_left_is_anchored_after_the_start() {
        let dir = std::env::temp_dir().join(format!("rdb-anchor-open-test-{}", std::process::id()));
        let sink = format!("dir:{}", dir.display());
        let key = "memory:anchor-open-test";
        let chain = store::chain(key).unwrap();
        let item = Item { op: super::super::store::OP_INSERT, ledger: 1, row_ts: 1, width: 1, leaf: [7; 32] };
        let head = chain.lock().append(1, &[item]).unwrap();
        let opened = || {
            states().lock().remove(key);
            add_sinks(key, &[sink.clone()]);
            note_open(key, &chain);
            // The worker's, which may be some seconds behind other tests' sinks.
            for _ in 0..600 {
                if anchored_seq(key) == Some(1) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            panic!("not anchored: {}", show_lines(key, 1, &head).remove(0));
        };
        opened();
        assert_eq!(holds(&sink, key, 1, &head), Ok(true));
        // The next start finds it there, and writes nothing.
        opened();
        assert!(states().lock().get(key).unwrap().pending.is_none());
        assert_eq!(read_sink(&sink, key).unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_anchor_cut_short_is_written_again_beside_it() {
        let dir = std::env::temp_dir().join(format!("rdb-anchor-cut-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sink = format!("dir:{}", dir.display());
        let (key, head) = ("memory:anchor-cut-test", [3u8; 32]);
        let text = anchor_text(key, 1, &head, 5);
        let there = dir.join(store_dir_name(key));
        let files = || std::fs::read_dir(&there).unwrap().count();
        std::fs::create_dir_all(&there).unwrap();
        // As power cuts leave them: nothing of it, and a part.
        let mut names = anchor_files(there.clone(), anchor_name(1, &head));
        std::fs::write(names.next().unwrap(), "").unwrap();
        std::fs::write(names.next().unwrap(), &text[..text.len() - 1]).unwrap();
        assert_eq!(holds(&sink, key, 1, &head), Ok(false));
        write(&sink, key, 1, &head, &text).unwrap();
        assert_eq!(holds(&sink, key, 1, &head), Ok(true));
        assert_eq!(files(), 3);
        // The whole one is found from now on.
        write(&sink, key, 1, &head, &text).unwrap();
        assert_eq!(files(), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_stores_in_one_directory_of_a_sink_read_their_own_anchors() {
        let dir = std::env::temp_dir().join(format!("rdb-anchor-two-test-{}", std::process::id()));
        let sink = format!("dir:{}", dir.display());
        assert_eq!(store_dir_name("/d/a"), store_dir_name("/d/a_"));
        for (key, head) in [("/d/a", [1u8; 32]), ("/d/a_", [2u8; 32])] {
            write(&sink, key, 1, &head, &anchor_text(key, 1, &head, 5)).unwrap();
        }
        for (key, head) in [("/d/a", [1u8; 32]), ("/d/a/", [1u8; 32]), ("/d/a_", [2u8; 32])] {
            assert_eq!(read_sink(&sink, key).unwrap(), [(1, store::hex(&head), 5)], "{key}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn one_writes_a_stores_anchors_at_a_time() {
        let dir = std::env::temp_dir().join(format!("rdb-anchor-turn-test-{}", std::process::id()));
        let sink = format!("dir:{}", dir.display());
        let (key, head) = ("memory:anchor-turn-test", [4u8; 32]);
        add_sinks(key, &[sink.clone()]);
        let writing = {
            let mut s = states().lock();
            let st = s.get_mut(key).unwrap();
            st.pending = Some((1, head, Instant::now()));
            st.writing.clone()
        };
        // As the worker, in the middle of this entry.
        let turn = writing.lock();
        let commit = std::thread::spawn(move || anchor_now(key));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!commit.is_finished(), "a commit waits for the one that writes");
        assert_eq!(holds(&sink, key, 1, &head), Ok(false));
        drop(turn);
        commit.join().unwrap();
        assert_eq!(holds(&sink, key, 1, &head), Ok(true));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_customer_is_not_told_which_sink_could_not_be_read() {
        use crate::server_names::{Asker, run_as};
        let key = "memory:anchor-unread-test";
        add_sinks(key, &["nowhere:/srv/private/anchors".to_string()]);
        let told = run_as(Asker::Customer, || acknowledge_rollback(key, "restored", "shop_owner")).unwrap_err();
        assert_eq!(told, UNREAD);
        let told = run_as(Asker::Operator, || acknowledge_rollback(key, "restored", "root")).unwrap_err();
        assert!(told.contains("/srv/private/anchors"), "{told}");
    }
}
