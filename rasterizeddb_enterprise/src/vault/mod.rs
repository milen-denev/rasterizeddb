//! Secret vaults: a replacement for Azure Key Vault, AWS Secrets Manager and
//! HashiCorp Vault's KV engine (docs/ledger-and-vault-plan.md §4).
//!
//! A vault is a ledger table of fixed shape (`ledger_ddl::VAULT_COLUMNS`)
//! that only these statements write:
//!
//! ```sql
//! VAULT v SET SECRET 'name' = '<value>' [CONTENT TYPE '<t>'] [EXPIRES '<time>'] [NOT BEFORE '<time>'] [TAGS '<text>']
//! VAULT v GET SECRET 'name' [VERSION <n>]
//! VAULT v LIST
//! VAULT v VERSIONS SECRET 'name'
//! VAULT v DISABLE | ENABLE | DELETE | RECOVER | PURGE SECRET 'name'
//! VAULT v ROTATE KEY [TO '<provider>']
//! VAULT v AUDIT [SECRET 'name']
//! ```
//!
//! - **Keys.** Each secret version is sealed (AES-256-GCM) under a data key
//!   of its own. The data key is kept only wrapped, by the vault's key
//!   provider (an HSM or TPM through PKCS#11, a post-quantum hybrid key, or a
//!   file for tests), in the vault's keyring beside its chain. The sealed
//!   value is bound to the vault, the name and the version, so it cannot be
//!   moved to another secret.
//! - **Versions.** A `SET` is a new row. Nothing is updated, so every
//!   version stays readable until it is purged.
//! - **Soft delete, purge protection.** `DELETE` writes a state row.
//!   `RECOVER` undoes it. `PURGE` is refused until the vault's
//!   `RETAIN DELETED` time has passed since the delete. It then
//!   **crypto-shreds** the secret: its data keys leave the keyring and its
//!   sealed values can never be opened again. The rows and their digests
//!   stay, so the ledger still verifies.
//! - **Audit.** Every `GET`, served or refused, and every change is written
//!   to the vault's audit log and chained, *before* a value is returned. If
//!   the audit cannot be written, nothing is returned. A change whose
//!   transaction did not commit after all reads `undone` in the audit, and
//!   `open` while it is prepared.
//! - **Exposure.** The value is never in the WAL, a replication stream or a
//!   backup in plaintext: only ciphertext is inserted. A statement carrying
//!   it is cut at `SECRET` wherever statement text is kept
//!   (`core::redact`). Data keys and plaintext live in locked memory
//!   ([`crate::crypto::secure`]), and core dumps are off once a vault is used.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use parking_lot::{Condvar, Mutex};
use rasterizeddb_core::core::ledger_hooks::{LedgerReply, LedgerRequest};
use rasterizeddb_core::core::row::schema::TableSchema;

use crate::crypto::{self, KeyProvider, secure};
use crate::ledger::store::{self, Item, OP_EVENT, OP_POLICY};
use crate::ledger::{LedgerGuard, clock};
use crate::server_names;

/// One row of a vault, decoded.
#[derive(Clone, Debug, Default)]
struct VRow {
    name: String,
    version: i64,
    value: String,
    state: String,
    content_type: String,
    not_before: i64,
    expires_at: i64,
    created_by: String,
    created_at: i64,
    tags: String,
    ts: i64,
}

fn text(b: &[u8]) -> String {
    let end = b.iter().rposition(|x| *x != 0).map_or(0, |i| i + 1);
    String::from_utf8_lossy(&b[..end]).into_owned()
}

fn int(b: &[u8]) -> i64 {
    let mut w = [0u8; 8];
    let n = b.len().min(8);
    w[..n].copy_from_slice(&b[..n]);
    i64::from_le_bytes(w)
}

fn decode(table: &TableSchema, rows: &[(i64, Vec<(u32, Vec<u8>)>)]) -> Vec<VRow> {
    let order: HashMap<&str, u32> = table
        .fields
        .iter()
        .filter(|f| !f.is_deleted)
        .map(|f| (f.name.as_str(), f.write_order as u32))
        .collect();
    let mut out: Vec<VRow> = rows
        .iter()
        .map(|(ts, cells)| {
            let get = |col: &str| order.get(col).and_then(|o| cells.iter().find(|(c, _)| c == o)).map(|(_, b)| b.as_slice()).unwrap_or(&[]);
            VRow {
                name: text(get("name")),
                version: int(get("version")),
                value: text(get("value")),
                state: text(get("state")),
                content_type: text(get("content_type")),
                not_before: int(get("not_before")),
                expires_at: int(get("expires_at")),
                created_by: text(get("created_by")),
                created_at: int(get("created_at")),
                tags: text(get("tags")),
                ts: *ts,
            }
        })
        .collect();
    out.sort_by_key(|r| r.ts);
    out
}

/// Words, with quoted strings kept whole (leading `'`, closing dropped).
fn words(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = sql.trim().trim_end_matches(';').chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if c == '\'' {
            chars.next();
            let mut v = String::from("'");
            while let Some(ch) = chars.next() {
                if ch == '\'' {
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                        v.push('\'');
                        continue;
                    }
                    break;
                }
                v.push(ch);
            }
            out.push(v);
        } else if c == '=' {
            chars.next();
            out.push("=".to_string());
        } else {
            let mut w = String::new();
            while let Some(&ch) = chars.peek() {
                if ch.is_whitespace() || ch == '\'' || ch == '=' {
                    break;
                }
                w.push(ch);
                chars.next();
            }
            out.push(w);
        }
    }
    out
}

fn quoted(w: Option<&String>, what: &str) -> Result<String, String> {
    w.and_then(|w| w.strip_prefix('\'')).map(str::to_string).ok_or_else(|| format!("42601: expected {what} in quotes"))
}

fn valid_name(n: &str) -> Result<(), String> {
    if n.is_empty() || n.len() > 256 || !n.chars().all(|c| c.is_ascii_alphanumeric() || "._-/:".contains(c)) {
        return Err(format!("42602: a secret name is 1 to 256 of A-Z a-z 0-9 . _ - / : (got {n:?})"));
    }
    Ok(())
}

/// `s` as a JSON string literal.
fn json_str(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}

fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// `YYYY-MM-DD` or `YYYY-MM-DDTHH:MM:SS[Z]` (UTC) as microseconds.
fn parse_time(s: &str) -> Result<i64, String> {
    let bad = || format!("22007: {s:?} is not a time (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ, UTC)");
    let s = s.trim().trim_end_matches('Z');
    let (date, time) = s.split_once(['T', ' ']).unwrap_or((s, "00:00:00"));
    let d: Vec<i64> = date.split('-').map(|x| x.parse().ok()).collect::<Option<_>>().ok_or_else(bad)?;
    let t: Vec<i64> = time.split(':').map(|x| x.parse().ok()).collect::<Option<_>>().ok_or_else(bad)?;
    let ([y, m, dd], [h, mi, se]) = (d.as_slice(), t.as_slice()) else { return Err(bad()) };
    if !(1..=12).contains(m) || !(1..=31).contains(dd) || *h > 23 || *mi > 59 || *se > 60 {
        return Err(bad());
    }
    Ok((clock::days_from_civil(*y, *m, *dd) * 86_400 + h * 3600 + mi * 60 + se) * 1_000_000)
}

// ---- keyring --------------------------------------------------------------

/// A vault's wrapped data keys: `(name, version) → wrapped key`. Beside the
/// chain as `vault-<id>.keys`, rewritten whole (temporary file, sync,
/// rename) when a purge removes keys or a rotation rewraps them.
struct Keyring {
    path: Option<std::path::PathBuf>,
    keys: BTreeMap<(String, i64), Vec<u8>>,
    /// The provider that wrapped its keys (`provider <uri>`, its first
    /// line), written by the same rename that rewraps them: a ROTATE KEY
    /// is then one atomic step. Before, the keys were rewrapped and the
    /// policy record naming the new provider written after; a failure or a
    /// crash between left every key wrapped under one provider and the
    /// policy naming the other, and nothing could be unwrapped. `None` for
    /// a keyring never rotated: the policy's provider wrapped it.
    provider: Option<String>,
}

static KEYRINGS: OnceLock<Mutex<HashMap<(String, u128), Arc<Mutex<Keyring>>>>> = OnceLock::new();

fn keyring(store_key: &str, vault: u128) -> Result<Arc<Mutex<Keyring>>, String> {
    let all = KEYRINGS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = all.lock();
    if let Some(k) = map.get(&(store_key.to_string(), vault)) {
        return Ok(k.clone());
    }
    let path = (!store_key.starts_with("memory:")).then(|| store::chain_dir(store_key).join(format!("vault-{vault:032x}.keys")));
    // The store's directory, which nothing may have made yet: a vault's first
    // SET can come before any ledger row opened its chain.
    if let Some(dir) = path.as_ref().and_then(|p| p.parent()) {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let mut keys = BTreeMap::new();
    let mut wrapped_by = None;
    if let Some(p) = &path {
        match std::fs::read_to_string(p) {
            Ok(t) => {
                for line in t.lines() {
                    if let Some(uri) = line.strip_prefix("provider ") {
                        wrapped_by = Some(uri.trim().to_string());
                        continue;
                    }
                    let mut f = line.split_whitespace();
                    let (Some(name), Some(v), Some(w)) = (f.next(), f.next(), f.next()) else { continue };
                    let name = unhex(name).and_then(|b| String::from_utf8(b).ok()).ok_or("XX001: the vault keyring is damaged")?;
                    let v: i64 = v.parse().map_err(|_| "XX001: the vault keyring is damaged")?;
                    keys.insert((name, v), unhex(w).ok_or("XX001: the vault keyring is damaged")?);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{}: {e}", p.display())),
        }
    }
    let k = Arc::new(Mutex::new(Keyring { path, keys, provider: wrapped_by }));
    map.insert((store_key.to_string(), vault), k.clone());
    Ok(k)
}

fn hexs(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()).collect()
}

impl Keyring {
    fn line(name: &str, v: i64, w: &[u8]) -> String {
        format!("{} {v} {}\n", hexs(name.as_bytes()), hexs(w))
    }

    /// Adds one key, appended and synced.
    fn add(&mut self, name: &str, v: i64, wrapped: Vec<u8>) -> Result<(), String> {
        if let Some(p) = &self.path {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().create(true).append(true).open(p).map_err(|e| format!("{}: {e}", p.display()))?;
            f.write_all(Self::line(name, v, &wrapped).as_bytes())
                .and_then(|()| f.sync_data())
                .map_err(|e| format!("{}: {e}", p.display()))?;
        }
        self.keys.insert((name.to_string(), v), wrapped);
        Ok(())
    }

    /// Writes the whole keyring again (after a purge or a rotation).
    fn rewrite(&self) -> Result<(), String> {
        let Some(p) = &self.path else { return Ok(()) };
        use std::io::Write;
        let tmp = p.with_extension("keys.tmp");
        let mut f = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
        if let Some(uri) = &self.provider {
            f.write_all(format!("provider {uri}\n").as_bytes()).map_err(|e| e.to_string())?;
        }
        for ((n, v), w) in &self.keys {
            f.write_all(Self::line(n, *v, w).as_bytes()).map_err(|e| e.to_string())?;
        }
        f.sync_all().map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, p).map_err(|e| e.to_string())?;
        if let Some(d) = p.parent().and_then(|d| std::fs::File::open(d).ok()) {
            let _ = d.sync_all();
        }
        Ok(())
    }
}

// ---- purged keys ----------------------------------------------------------

/// The tags of a purge's row: the newest version it is of, for a replica,
/// which has the row alone. A `SET` after it takes a later one.
const PURGED_THROUGH: &str = "versions to ";

/// If a row written into the vault `table` is a purge's: the secret, and its
/// newest version then. An older build's row does not say it; the rows
/// before it do ([`purged`]).
pub(crate) fn purge_in(table: &TableSchema, cells: &[(u32, &[u8])]) -> Option<(String, i64)> {
    let cell = |col: &str| {
        let order = table.fields.iter().find(|f| !f.is_deleted && f.name == col)?.write_order as u32;
        cells.iter().find(|(o, _)| *o == order).map(|(_, b)| text(b))
    };
    if cell("state")? != "purged" {
        return None;
    }
    Some((cell("name")?, cell("tags")?.strip_prefix(PURGED_THROUGH)?.parse().ok()?))
}

/// The secrets `rows` say were purged, each with the newest version it had.
fn purged(rows: &[VRow]) -> HashMap<String, i64> {
    let mut newest: HashMap<&str, i64> = HashMap::new();
    let mut out: HashMap<String, i64> = HashMap::new();
    for r in rows {
        if r.version > 0 {
            let v = newest.entry(&r.name).or_default();
            *v = (*v).max(r.version);
        } else if r.state == "purged" {
            let said = r.tags.strip_prefix(PURGED_THROUGH).and_then(|v| v.parse().ok());
            let through = said.unwrap_or_else(|| newest.get(r.name.as_str()).copied().unwrap_or(0));
            let v = out.entry(r.name.clone()).or_default();
            *v = (*v).max(through);
        }
    }
    out
}

/// Destroys what this node has of the keys of `purged` in `vault`: in the
/// keyring, and in those a snapshot's install kept aside
/// (`ledger::member`). Returns how many the keyring had.
pub(crate) fn destroy(store_key: &str, vault: u128, purged: &HashMap<String, i64>) -> Result<usize, String> {
    if purged.is_empty() {
        return Ok(0);
    }
    let ring = keyring(store_key, vault)?;
    let gone = destroy_in(&mut ring.lock(), purged)?;
    destroy_aside(store_key, vault, purged)?;
    if gone > 0 {
        log::info!("vault {vault:032x}: {gone} key(s) of purged secrets destroyed");
    }
    Ok(gone)
}

fn destroy_in(ring: &mut Keyring, purged: &HashMap<String, i64>) -> Result<usize, String> {
    let doomed = |name: &str, v: i64| purged.get(name).is_some_and(|through| v <= *through);
    if !ring.keys.keys().any(|(n, v)| doomed(n, *v)) {
        return Ok(0);
    }
    let left: BTreeMap<_, _> = ring.keys.iter().filter(|((n, v), _)| !doomed(n, *v)).map(|(k, w)| (k.clone(), w.clone())).collect();
    let before = std::mem::replace(&mut ring.keys, left);
    if let Err(e) = ring.rewrite() {
        // Still in the file: tried again.
        ring.keys = before;
        return Err(e);
    }
    Ok(before.len() - ring.keys.len())
}

/// The keyrings of `vault` that were kept aside.
fn destroy_aside(store_key: &str, vault: u128, purged: &HashMap<String, i64>) -> Result<(), String> {
    if store_key.starts_with("memory:") {
        return Ok(());
    }
    let dir = store::chain_dir(store_key);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("{}: {e}", dir.display())),
    };
    let of = format!("vault-{vault:032x}.keys.before-");
    for path in entries.flatten().map(|e| e.path()) {
        if !path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(&of) && !n.ends_with(".tmp")) {
            continue;
        }
        let at = |e: std::io::Error| format!("{}: {e}", path.display());
        let whole = std::fs::read_to_string(&path).map_err(at)?;
        let doomed = |line: &str| {
            let mut f = line.split_whitespace();
            let name = f.next().and_then(unhex).and_then(|b| String::from_utf8(b).ok());
            let version = f.next().and_then(|v| v.parse::<i64>().ok());
            name.zip(version).is_some_and(|(n, v)| purged.get(&n).is_some_and(|through| v <= *through))
        };
        let left: String = whole.split_inclusive('\n').filter(|line| !doomed(line)).collect();
        if left.len() == whole.len() {
            continue;
        }
        use std::io::Write;
        let mut name = path.clone().into_os_string();
        name.push(".tmp");
        let tmp = std::path::PathBuf::from(name);
        std::fs::File::create(&tmp).and_then(|mut f| f.write_all(left.as_bytes()).and_then(|()| f.sync_all())).map_err(at)?;
        std::fs::rename(&tmp, &path).map_err(at)?;
        if let Ok(d) = std::fs::File::open(&dir) {
            let _ = d.sync_all();
        }
    }
    Ok(())
}

/// Once after this node's data was replaced by another member's: of the keys
/// that came with it or were its own, those go whose secret the rows of the
/// vault `table` say was purged.
pub(crate) fn settle(g: &LedgerGuard, store_key: &str, table: &TableSchema, rows: &[(i64, Vec<(u32, Vec<u8>)>)]) -> Result<(), String> {
    let vault = g.policy(table)?.id;
    destroy(store_key, vault, &purged(&decode(table, rows))).map(drop)
}

// ---- providers ------------------------------------------------------------

/// Open providers by (database, URI): under a tenancy policy each database
/// opens its own, so none is served through what another one opened. Without
/// one the first half is empty.
static PROVIDERS: OnceLock<Mutex<HashMap<(String, String), Arc<dyn KeyProvider>>>> = OnceLock::new();

/// A provider whose errors and description a tenant does not see: they name
/// the operator's files, hosts and variables.
struct Quiet(Box<dyn KeyProvider>);

fn quiet(e: String) -> String {
    if !server_names::held() {
        return e;
    }
    log::warn!("a vault's key provider failed: {e}");
    "58030: the vault's key provider is not available".to_string()
}

impl KeyProvider for Quiet {
    fn describe(&self) -> String {
        if server_names::held() { "the operator's key provider".to_string() } else { self.0.describe() }
    }
    fn wrap(&self, dek: &[u8; 32]) -> Result<Vec<u8>, String> {
        self.0.wrap(dek).map_err(quiet)
    }
    fn unwrap(&self, wrapped: &[u8]) -> Result<crypto::Dek, String> {
        self.0.unwrap(wrapped).map_err(quiet)
    }
    fn hsm(&self) -> Option<&dyn crypto::HsmKeys> {
        self.0.hsm()
    }
}

/// How many operations one database's vaults run at once under a tenancy
/// policy. One can wait minutes on a key service that does not answer, or on
/// the keyring another one holds, and each keeps a thread.
const AT_ONCE: usize = 8;

/// How long an operation waits for its turn before it is refused: a pool's
/// connections that all open one column's key after a restart take turns,
/// instead of failing their queries.
const TURN_WAIT: Duration = if cfg!(test) { Duration::from_secs(1) } else { Duration::from_secs(5) };

/// How many operations wait for a turn at once, of one database and of all.
/// A waiting one keeps a thread, and the runtime has 512 for everything.
const WAITING_OF_ONE: usize = 64;
const WAITING_OF_ALL: usize = 256;

#[derive(Default)]
struct Turns {
    /// Operations running, by what bounds them: a database, or one key of it.
    running: HashMap<String, usize>,
    /// Operations waiting, by database.
    waiting: HashMap<String, usize>,
}

impl Turns {
    fn full(&self, gate: &str, at_once: usize) -> bool {
        self.running.get(gate).is_some_and(|n| *n >= at_once)
    }
}

static TURNS: OnceLock<Mutex<Turns>> = OnceLock::new();
static TURN_ENDED: Condvar = Condvar::new();

fn turns() -> &'static Mutex<Turns> {
    TURNS.get_or_init(Default::default)
}

fn less_one(counts: &mut HashMap<String, usize>, key: &str) {
    if let Some(n) = counts.get_mut(key) {
        *n -= 1;
        if *n == 0 {
            counts.remove(key);
        }
    }
}

struct Slot(String);

impl Slot {
    /// A turn at `gate`, which `at_once` hold at a time, for an operation of
    /// the database `store_key`. Waits for it ([`TURN_WAIT`]): called off the
    /// runtime's workers.
    fn take(gate: &str, store_key: &str, at_once: usize) -> Result<Slot, String> {
        let mut t = turns().lock();
        if t.full(gate, at_once) {
            let room = t.waiting.get(store_key).is_none_or(|n| *n < WAITING_OF_ONE) && t.waiting.values().sum::<usize>() < WAITING_OF_ALL;
            if room {
                *t.waiting.entry(store_key.to_string()).or_insert(0) += 1;
                let until = Instant::now() + TURN_WAIT;
                while t.full(gate, at_once) && !TURN_ENDED.wait_until(&mut t, until).timed_out() {}
                less_one(&mut t.waiting, store_key);
            }
            if t.full(gate, at_once) {
                return Err(
                    "53000: too many vault operations of this database are running already: run this one again when one has ended".to_string()
                );
            }
        }
        *t.running.entry(gate.to_string()).or_insert(0) += 1;
        Ok(Slot(gate.to_string()))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        less_one(&mut turns().lock().running, &self.0);
        // All of them: they wait for different turns.
        TURN_ENDED.notify_all();
    }
}

/// Runs `f`, which may wait on a key service or on another operation's
/// keyring, without keeping a runtime worker: the tasks behind it, other
/// databases' above all, move to another thread. Four statements against a
/// key service that never answered stopped the whole server.
fn off_worker<R>(f: impl FnOnce() -> R) -> R {
    if tokio::runtime::Handle::try_current().is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread) {
        return tokio::task::block_in_place(f);
    }
    f()
}

/// One vault operation of the database `store_key`: bounded ([`AT_ONCE`]),
/// off the runtime's workers, its errors without the server's paths.
fn operation<R>(store_key: &str, f: impl FnOnce() -> Result<R, String>) -> Result<R, String> {
    off_worker(|| {
        let _slot = if server_names::tenancy() { Some(Slot::take(store_key, store_key, AT_ONCE)?) } else { None };
        f()
    })
    .map_err(|e| server_names::without_paths(store_key, e))
}

/// Runs `f`, which opens the key `what` of the database `store_key` unless
/// one before it has, one caller at a time under a tenancy policy: a pool's
/// first reads of an encrypted column share one call to the key service
/// rather than take every slot of their database.
pub(crate) fn one_at_a_time<R>(store_key: &str, what: &str, f: impl FnOnce() -> Result<R, String>) -> Result<R, String> {
    if !server_names::tenancy() {
        return f();
    }
    off_worker(|| {
        let _turn = Slot::take(&format!("{store_key}\0{what}"), store_key, 1)?;
        f()
    })
}

fn provider(store_key: &str, uri: &str) -> Result<Arc<dyn KeyProvider>, String> {
    if uri.starts_with("file:") && std::env::var("RDB_VAULT_ALLOW_FILE_KEY").as_deref() != Ok("1") {
        return Err(
            "55000: this vault's key is a file on the database host; set RDB_VAULT_ALLOW_FILE_KEY=1 to allow it \
             (tests and development only), or move it to pkcs11: or mlkem:"
                .to_string(),
        );
    }
    let all = PROVIDERS.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (if server_names::tenancy() { store_key.to_string() } else { String::new() }, uri.to_string());
    if let Some(p) = all.lock().get(&key) {
        return Ok(p.clone());
    }
    let p: Arc<dyn KeyProvider> = Arc::new(Quiet(crypto::provider(uri).map_err(quiet)?));
    all.lock().insert(key, p.clone());
    Ok(p)
}

/// Opens the key provider `uri` names (and keeps it, as a first use
/// would): `CREATE VAULT` refuses one that cannot open, with its SQLSTATE.
pub(crate) fn check_provider(uri: &str) -> Result<(), String> {
    // No database is known here. Under a tenancy policy the vault's own
    // opens it again.
    provider("", uri).map(drop).map_err(|e| {
        if e.get(5..7) == Some(": ") && e[..5].bytes().all(|b| b.is_ascii_alphanumeric()) {
            e
        } else {
            format!("58030: the vault's key provider does not open: {e}")
        }
    })
}

/// The provider `ring`'s keys are wrapped by: the one its header names, or
/// the policy's for a keyring never rotated. Under a tenancy policy only one
/// the operator named is opened, whoever asks: a keyring or a policy from an
/// earlier build may name a file of the server's and a customer's own host,
/// which would be sent it.
fn wrapped_by(store_key: &str, ring: &Keyring, policy: &crate::ledger::policy::LedgerPolicy) -> Result<Arc<dyn KeyProvider>, String> {
    let uri = ring.provider.as_deref().or(policy.key_provider.as_deref()).ok_or("XX001: the vault has no key provider")?;
    if !server_names::provider_approved(policy, uri) {
        return Err(
            "42501: this vault's key provider is not opened: the operator of this server has not approved it \
             (VAULT … ROTATE KEY, run by the operator, approves it)"
                .to_string(),
        );
    }
    provider(store_key, uri)
}

/// What the keyring records for a key that lives in the HSM.
const HSM_MARKER: &[u8] = b"hsm";

/// The label of a vault's key on the token.
fn hsm_label(vault: u128, name: &str) -> String {
    format!("rdb:{vault:032x}:{name}")
}

fn aad(vault: u128, name: &str, version: i64) -> Vec<u8> {
    let mut a = b"rdb-vault-v1".to_vec();
    a.extend_from_slice(&vault.to_le_bytes());
    a.extend_from_slice(&(name.len() as u32).to_le_bytes());
    a.extend_from_slice(name.as_bytes());
    a.extend_from_slice(&version.to_le_bytes());
    a
}

// ---- keys lent to encrypted columns --------------------------------------

/// What the vault key `name` (`aes256-gcm`, or `hsm-aes256-gcm` inside the
/// vault's HSM) seals with: the material, or the HSM label.
enum KeyUse {
    Material(crypto::Dek),
    Hsm(Arc<dyn KeyProvider>, String),
}

fn key_use(g: &LedgerGuard, store_key: &str, vault: &TableSchema, name: &str) -> Result<KeyUse, String> {
    let policy = g.policy(vault)?;
    if policy.kind != rasterizeddb_core::core::row::schema::SpecialTable::Vault {
        return Err(format!("42809: \"{}\" is not a vault", vault.name));
    }
    let full = format!("key:{name}");
    let wrapped = keyring(store_key, policy.id)?
        .lock()
        .keys
        .get(&(full, 1))
        .cloned()
        .ok_or_else(|| format!("42704: vault \"{}\" has no key '{name}' (VAULT {} CREATE KEY '{name}')", vault.name, vault.name))?;
    let provider = wrapped_by(store_key, &keyring(store_key, policy.id)?.lock(), &policy)?;
    if wrapped == HSM_MARKER {
        provider.hsm().ok_or("0A000: the vault's key provider has no HSM")?;
        return Ok(KeyUse::Hsm(provider, hsm_label(policy.id, name)));
    }
    Ok(KeyUse::Material(provider.unwrap(&wrapped)?))
}

/// `plain` sealed under the vault key `name`, bound to `aad`: how an
/// encrypted column's data key is wrapped (`crate::columns`).
pub(crate) fn key_seal(g: &LedgerGuard, store_key: &str, vault: &TableSchema, name: &str, plain: &[u8], aad: &[u8]) -> Result<Vec<u8>, String> {
    operation(store_key, || match key_use(g, store_key, vault, name)? {
        KeyUse::Material(m) => crypto::seal(&m, plain, aad),
        KeyUse::Hsm(p, label) => p.hsm().ok_or("0A000: no HSM")?.aes_encrypt(&label, plain, aad),
    })
}

/// [`key_seal`] undone.
pub(crate) fn key_open(g: &LedgerGuard, store_key: &str, vault: &TableSchema, name: &str, sealed: &[u8], aad: &[u8]) -> Result<zeroize::Zeroizing<Vec<u8>>, String> {
    operation(store_key, || match key_use(g, store_key, vault, name)? {
        KeyUse::Material(m) => crypto::open(&m, sealed, aad),
        KeyUse::Hsm(p, label) => p.hsm().ok_or("0A000: no HSM")?.aes_decrypt(&label, sealed, aad),
    })
}

// ---- audit ----------------------------------------------------------------

static AUDIT_MEMORY: OnceLock<Mutex<HashMap<String, Vec<String>>>> = OnceLock::new();

fn audit_path(store_key: &str) -> Option<std::path::PathBuf> {
    (!store_key.starts_with("memory:")).then(|| store::chain_dir(store_key).join("vault-audit.log"))
}

/// Writes one audit line and chains it. An error means it was not recorded,
/// and the caller returns nothing.
/// Audits `line` now: written and chained at once. For what is done the
/// moment it runs (a read, a key used, a purge), whatever the transaction's
/// outcome; a change to the vault is audited at its commit instead
/// (`LedgerGuard::audit_at_commit`).
pub(crate) fn audit_now(store_key: &str, vault: u128, line: &str) -> Result<(), String> {
    let item = audit_line(store_key, vault, line)?;
    let chain = store::chain(store_key)?;
    chain.lock().append(0, &[item]).map_err(|e| format!("55000: the vault audit could not be chained ({e})"))?;
    crate::ledger::anchor::note_append(store_key, &chain);
    Ok(())
}

fn audit(store_key: &str, vault: u128, line: &str) -> Result<(), String> {
    audit_now(store_key, vault, line)
}

/// Writes `line`, stamped, to the audit and returns the chain item that
/// covers it, for the caller to chain.
pub(crate) fn audit_line(store_key: &str, vault: u128, line: &str) -> Result<Item, String> {
    let stamped = format!("{} {line}", clock::now_micros());
    match audit_path(store_key) {
        Some(p) => {
            use std::io::Write;
            if let Some(dir) = p.parent() {
                std::fs::create_dir_all(dir)
                    .map_err(|e| format!("55000: the vault audit could not be written ({e}); nothing is returned"))?;
            }
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&p)
                .map_err(|e| format!("55000: the vault audit could not be written ({e}); nothing is returned"))?;
            writeln!(f, "{stamped}")
                .and_then(|()| f.sync_data())
                .map_err(|e| format!("55000: the vault audit could not be written ({e}); nothing is returned"))?;
        }
        None => AUDIT_MEMORY.get_or_init(Default::default).lock().entry(store_key.to_string()).or_default().push(stamped.clone()),
    }
    Ok(Item { op: OP_EVENT, ledger: vault, row_ts: clock::now_micros(), width: 0, leaf: store::event_leaf(&stamped) })
}

fn audit_lines(store_key: &str) -> Result<Vec<String>, String> {
    match audit_path(store_key) {
        Some(p) => match std::fs::read_to_string(&p) {
            Ok(t) => Ok(t.lines().map(str::to_string).collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.to_string()),
        },
        None => Ok(AUDIT_MEMORY.get_or_init(Default::default).lock().get(store_key).cloned().unwrap_or_default()),
    }
}

// ---- statements -----------------------------------------------------------

/// The newest state of each secret: (newest value row, state now).
fn current(rows: &[VRow]) -> BTreeMap<String, (Option<VRow>, String)> {
    let mut out: BTreeMap<String, (Option<VRow>, String)> = BTreeMap::new();
    for r in rows {
        let e = out.entry(r.name.clone()).or_insert((None, String::new()));
        if r.version > 0 {
            e.0 = Some(r.clone());
        }
        e.1 = r.state.clone();
    }
    out
}

/// PURGE destroys keys and ROTATE KEY rewraps them, at once: a ROLLBACK
/// could not bring either back, so neither runs inside a transaction block
/// (25001, as PostgreSQL refuses VACUUM there). A batch holding one runs
/// statement by statement (`pgwire::opens_an_implicit_block`).
/// The secret verbs do not apply to a key (`key:<name>`, `CREATE KEY`):
/// disabling, deleting or purging one changed only its row, and the
/// encrypted columns its material wraps went on encrypting and decrypting
/// (from their cached data keys, after a purge too).
fn not_a_key(name: &str) -> Result<(), String> {
    if name.starts_with("key:") {
        return Err(format!(
            "42602: '{name}' is one of the vault's keys, not a secret: DISABLE, ENABLE, DELETE, RECOVER, PURGE and GET \
             SECRET do not apply to it"
        ));
    }
    Ok(())
}

fn refuse_in_block(what: &str) -> Result<(), String> {
    use rasterizeddb_core::core::mvcc::owner::{OwnerKind, current};
    if current().is_some_and(|o| o.kind == OwnerKind::Block) {
        return Err(format!(
            "25001: VAULT … {what} cannot run inside a transaction block: it changes the vault's keys at once, \
             which a ROLLBACK could not undo; run it on its own"
        ));
    }
    Ok(())
}

pub fn run(g: &LedgerGuard, store_key: &str, req: &LedgerRequest<'_>) -> Result<LedgerReply, String> {
    operation(store_key, || run_here(g, store_key, req))
}

fn run_here(g: &LedgerGuard, store_key: &str, req: &LedgerRequest<'_>) -> Result<LedgerReply, String> {
    secure::harden_process();
    let Some((table, raw)) = req.tables.first() else {
        return Err("42P01: VAULT names no vault".to_string());
    };
    let policy = g.policy(table)?;
    let vault = policy.id;
    let rows = decode(table, raw);
    let w = words(req.sql);
    let up: Vec<String> = w.iter().map(|x| x.to_ascii_uppercase()).collect();
    let at = |i: usize| up.get(i).map(String::as_str).unwrap_or("");
    let role = if req.role.is_empty() { "?" } else { req.role };
    let reply = |lines: Vec<String>, inserts: Vec<String>| LedgerReply { lines, records: Vec::new(), inserts };
    let insert = |name: &str, version: i64, value: &str, state: &str, ct: &str, nb: i64, exp: i64, tags: &str| {
        format!(
            "INSERT INTO {} (name, version, value, state, content_type, not_before, expires_at, tags, created_by, created_at) \
             VALUES ({}, {version}, {}, {}, {}, {nb}, {exp}, {}, {}, {})",
            table.name,
            sql_text(name),
            sql_text(value),
            sql_text(state),
            sql_text(ct),
            sql_text(tags),
            sql_text(role),
            clock::now_micros()
        )
    };
    let secrets = current(&rows);
    // A key the rows say was purged is not used, however it came here: a
    // purge on an older build's member does not reach this one's keyring.
    let gone = purged(&rows);
    if !gone.is_empty() && destroy_in(&mut keyring(store_key, vault)?.lock(), &gone)? > 0 {
        destroy_aside(store_key, vault, &gone)?;
    }
    match at(2) {
        "SET" => {
            if at(3) != "SECRET" || w.get(5).map(String::as_str) != Some("=") {
                return Err("42601: VAULT v SET SECRET 'name' = '<value>' [CONTENT TYPE …] [EXPIRES …] [NOT BEFORE …] [TAGS …]".to_string());
            }
            let name = quoted(w.get(4), "the secret's name")?;
            valid_name(&name)?;
            if name.starts_with("key:") {
                return Err("42602: names starting key: are the vault's keys (VAULT v CREATE KEY)".to_string());
            }
            // The value, only ever in locked memory from here.
            let value = secure::SecretBuf::from_slice(quoted(w.get(6), "the value")?.as_bytes())?;
            let (mut ct, mut exp, mut nb, mut tags) = (String::new(), 0i64, 0i64, String::new());
            let mut i = 7;
            while i < up.len() {
                match (at(i), at(i + 1)) {
                    ("CONTENT", "TYPE") => {
                        ct = quoted(w.get(i + 2), "a content type")?;
                        i += 3;
                    }
                    ("EXPIRES", _) => {
                        exp = parse_time(&quoted(w.get(i + 1), "a time")?)?;
                        i += 2;
                    }
                    ("NOT", "BEFORE") => {
                        nb = parse_time(&quoted(w.get(i + 2), "a time")?)?;
                        i += 3;
                    }
                    ("TAGS", _) => {
                        tags = quoted(w.get(i + 1), "tags")?;
                        i += 2;
                    }
                    _ => return Err(format!("42601: unexpected {} in VAULT SET", w[i])),
                }
            }
            if secrets.get(&name).is_some_and(|(_, s)| s == "deleted") {
                return Err(format!("55000: secret '{name}' is deleted; RECOVER it or PURGE it first"));
            }
            // Wrapped and added under the keyring's lock, by the provider it
            // names then: a ROTATE KEY between the two would leave this key
            // wrapped by the provider it replaced.
            let ring = keyring(store_key, vault)?;
            let mut ring = ring.lock();
            // Past every version the rows and the keyring know: the rows
            // show committed ones only, so two SETs at once took the same
            // number and the later one's key replaced the earlier's in the
            // keyring (the earlier version unreadable once it committed). A
            // version a rollback left in the keyring is skipped, never reused.
            let version = rows
                .iter()
                .filter(|r| r.name == name)
                .map(|r| r.version)
                .chain(ring.keys.keys().filter(|(n, _)| *n == name).map(|(_, v)| *v))
                .max()
                .unwrap_or(0)
                + 1;
            let provider = wrapped_by(store_key, &ring, &policy)?;
            let dek = crypto::new_dek()?;
            let wrapped = provider.wrap(&dek)?;
            let sealed = crypto::seal(&dek, value.as_slice(), &aad(vault, &name, version))?;
            drop(dek);
            ring.add(&name, version, wrapped)?;
            drop(ring);
            g.audit_at_commit(store_key, vault, req.tx, format!("SET {} '{name}' v{version} by {role}", table.name))?;
            let b64 = base64::engine::general_purpose::STANDARD.encode(sealed);
            Ok(reply(vec![format!("{name} version {version}")], vec![insert(&name, version, &b64, "active", &ct, nb, exp, &tags)]))
        }
        // Every active, current secret at once (an application loading its
        // configuration): one row each, `{"name":…,"version":…,"value":…}`,
        // each read audited as a GET of its own. Keys (`key:…`) are not
        // secrets and are left out.
        "GET" if at(3) == "ALL" => {
            let prefix = match at(4) {
                "PREFIX" => Some(quoted(w.get(5), "a name prefix")?),
                "" => None,
                other => return Err(format!("42601: unexpected {other} in VAULT GET ALL")),
            };
            let now = clock::now_micros();
            let ring = keyring(store_key, vault)?;
            let provider = wrapped_by(store_key, &ring.lock(), &policy)?;
            let mut out = Vec::new();
            for (name, (newest, state)) in &secrets {
                if name.starts_with("key:") || state != "active" || prefix.as_ref().is_some_and(|p| !name.starts_with(p.as_str())) {
                    continue;
                }
                let Some(row) = newest else { continue };
                if (row.expires_at != 0 && now >= row.expires_at) || (row.not_before != 0 && now < row.not_before) {
                    continue;
                }
                let Some(wrapped) = ring.lock().keys.get(&(name.clone(), row.version)).cloned() else { continue };
                let dek = provider.unwrap(&wrapped)?;
                let sealed = base64::engine::general_purpose::STANDARD
                    .decode(row.value.as_bytes())
                    .map_err(|_| "XX001: a sealed value is not base64".to_string())?;
                let plain = crypto::open(&dek, &sealed, &aad(vault, name, row.version))?;
                let text = String::from_utf8(plain.to_vec()).map_err(|_| format!("22021: secret '{name}' is not UTF-8 text"))?;
                audit(store_key, vault, &format!("GET {} '{name}' v{} by {role} (GET ALL)", table.name, row.version))?;
                out.push(format!("{{\"name\":{},\"version\":{},\"value\":{}}}", json_str(name), row.version, json_str(&text)));
            }
            Ok(reply(out, Vec::new()))
        }
        "GET" => {
            if at(3) != "SECRET" {
                return Err("42601: VAULT v GET SECRET 'name' [VERSION n]".to_string());
            }
            let name = quoted(w.get(4), "the secret's name")?;
            not_a_key(&name)?;
            let wanted: Option<i64> = match at(5) {
                "VERSION" => Some(at(6).parse().map_err(|_| "42601: VERSION takes a number")?),
                "" => None,
                other => return Err(format!("42601: unexpected {other} in VAULT GET")),
            };
            let refuse = |why: &str| -> Result<LedgerReply, String> {
                audit(store_key, vault, &format!("GET {} '{name}' by {role} REFUSED: {why}", table.name))?;
                Err(format!("55000: secret '{name}': {why}"))
            };
            let Some((newest, state)) = secrets.get(&name) else {
                return refuse("no such secret");
            };
            if state != "active" {
                return refuse(&format!("it is {state}"));
            }
            let row = match wanted {
                None => newest.clone(),
                Some(v) => rows.iter().rev().find(|r| r.name == name && r.version == v).cloned(),
            };
            let Some(row) = row else { return refuse("no such version") };
            let now = clock::now_micros();
            if row.expires_at != 0 && now >= row.expires_at {
                return refuse("it has expired");
            }
            if row.not_before != 0 && now < row.not_before {
                return refuse("it is not valid yet");
            }
            let Some(wrapped) = keyring(store_key, vault)?.lock().keys.get(&(name.clone(), row.version)).cloned() else {
                return refuse("its key was purged; it can no longer be read");
            };
            let provider = wrapped_by(store_key, &keyring(store_key, vault)?.lock(), &policy)?;
            let dek = provider.unwrap(&wrapped)?;
            let sealed = base64::engine::general_purpose::STANDARD
                .decode(row.value.as_bytes())
                .map_err(|_| "XX001: a sealed value is not base64".to_string())?;
            let plain = crypto::open(&dek, &sealed, &aad(vault, &name, row.version))?;
            let plain = secure::SecretBuf::from_slice(&plain)?;
            // Recorded before anything is returned: no audit, no value.
            audit(store_key, vault, &format!("GET {} '{name}' v{} by {role}", table.name, row.version))?;
            let text = String::from_utf8(plain.as_slice().to_vec()).map_err(|_| "22021: the secret is not UTF-8 text".to_string())?;
            Ok(reply(vec![text], Vec::new()))
        }
        "LIST" => {
            let mut lines = Vec::new();
            for (name, (newest, state)) in &secrets {
                let v = newest.as_ref();
                // `updated_us`: when the newest version was set.
                lines.push(format!(
                    "{name} v{} {state}{}{}{}",
                    v.map_or(0, |r| r.version),
                    v.filter(|r| !r.content_type.is_empty()).map_or_else(String::new, |r| format!(" type={}", r.content_type)),
                    v.filter(|r| r.expires_at != 0).map_or_else(String::new, |r| format!(" expires_us={}", r.expires_at)),
                    v.filter(|r| r.created_at != 0).map_or_else(String::new, |r| format!(" updated_us={}", r.created_at)),
                ));
            }
            Ok(reply(lines, Vec::new()))
        }
        "VERSIONS" => {
            let name = quoted(w.get(4), "the secret's name")?;
            let ring = keyring(store_key, vault)?;
            let ring = ring.lock();
            let lines = rows
                .iter()
                .filter(|r| r.name == name)
                .map(|r| {
                    if r.version > 0 {
                        format!(
                            "v{} set by {} at {}{}",
                            r.version,
                            r.created_by,
                            r.created_at,
                            if ring.keys.contains_key(&(name.clone(), r.version)) { "" } else { " (purged)" }
                        )
                    } else {
                        format!("{} by {} at {}", r.state, r.created_by, r.created_at)
                    }
                })
                .collect();
            Ok(reply(lines, Vec::new()))
        }
        verb @ ("DISABLE" | "ENABLE" | "DELETE" | "RECOVER") => {
            let name = quoted(w.get(4), "the secret's name")?;
            not_a_key(&name)?;
            let Some((_, state)) = secrets.get(&name) else {
                return Err(format!("42704: no secret '{name}'"));
            };
            let (from_ok, to) = match verb {
                "DISABLE" => (state == "active", "disabled"),
                "ENABLE" => (state == "disabled", "active"),
                // Not a purged one: a RECOVER would then mark active versions
                // that can never be read.
                "DELETE" => (state != "deleted" && state != "purged", "deleted"),
                _ => (state == "deleted", "active"),
            };
            if !from_ok {
                return Err(format!("55000: secret '{name}' is {state}; {verb} does not apply"));
            }
            g.audit_at_commit(store_key, vault, req.tx, format!("{verb} {} '{name}' by {role}", table.name))?;
            Ok(reply(vec![format!("{name} {to}")], vec![insert(&name, 0, "", to, "", 0, 0, "")]))
        }
        "PURGE" => {
            refuse_in_block("PURGE")?;
            let name = quoted(w.get(4), "the secret's name")?;
            not_a_key(&name)?;
            let Some((_, state)) = secrets.get(&name) else {
                return Err(format!("42704: no secret '{name}'"));
            };
            if state != "deleted" {
                return Err(format!("55000: secret '{name}' is {state}; only a deleted secret is purged"));
            }
            let deleted_at = rows.iter().rev().find(|r| r.name == name && r.version == 0).map_or(i64::MAX, |r| r.ts);
            if !clock::retention_passed(deleted_at, policy.retention_us) {
                return Err(format!(
                    "55000: secret '{name}' is purge-protected for {} s after its deletion",
                    policy.retention_us / 1_000_000
                ));
            }
            let ring = keyring(store_key, vault)?;
            let mut ring = ring.lock();
            let before = ring.keys.len();
            ring.keys.retain(|(n, _), _| n != &name);
            let gone = before - ring.keys.len();
            ring.rewrite()?;
            let through = rows.iter().filter(|r| r.name == name).map(|r| r.version).max().unwrap_or(0);
            destroy_aside(store_key, vault, &HashMap::from([(name.clone(), through)]))?;
            audit(store_key, vault, &format!("PURGE {} '{name}' by {role}: {gone} key(s) destroyed", table.name))?;
            // Its state is `purged` from now: it stayed `deleted`, which SET
            // refused for good ("RECOVER it or PURGE it first") and a second
            // PURGE took as one more to do.
            Ok(reply(
                vec![format!("{name} purged: {gone} version(s) can never be decrypted again")],
                vec![insert(&name, 0, "", "purged", "", 0, 0, &format!("{PURGED_THROUGH}{through}"))],
            ))
        }
        "ROTATE" => {
            if at(3) != "KEY" {
                return Err("42601: VAULT v ROTATE KEY [TO '<provider>']".to_string());
            }
            refuse_in_block("ROTATE KEY")?;
            let old_uri = {
                let ring = keyring(store_key, vault)?;
                let ring = ring.lock();
                ring.provider.clone().or(policy.key_provider.clone()).ok_or("XX001: the vault has no key provider")?
            };
            // Under a tenancy policy naming a provider is the operator's,
            // and so is opening one it has not approved: this statement, run
            // by the operator, approves it.
            if server_names::tenancy() && (at(4) == "TO" || !server_names::provider_approved(&policy, &old_uri)) {
                server_names::may_name()?;
            }
            let approves = server_names::tenancy() && server_names::asker() == server_names::Asker::Operator;
            let new_uri = match at(4) {
                "TO" => quoted(w.get(5), "a key provider")?,
                _ => old_uri.clone(),
            };
            // Without one the vault's owner may name the provider it has.
            if new_uri != old_uri {
                server_names::may_name()?;
            }
            // The policy keeps it on a line of its own: a line break in it
            // would write other lines there.
            if new_uri.is_empty() || new_uri.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err("42601: a key provider has no spaces or control characters".to_string());
            }
            let old = provider(store_key, &old_uri)?;
            let new = provider(store_key, &new_uri)?;
            let ring = keyring(store_key, vault)?;
            let mut ring = ring.lock();
            let mut rewrapped = BTreeMap::new();
            for (k, wrapped) in &ring.keys {
                // A key inside the HSM is not wrapped by the provider: it stays.
                if wrapped.as_slice() == HSM_MARKER {
                    rewrapped.insert(k.clone(), wrapped.clone());
                    continue;
                }
                let dek = old.unwrap(wrapped)?;
                rewrapped.insert(k.clone(), new.wrap(&dek)?);
            }
            let n = rewrapped.len();
            // The keys and the provider that wrapped them, in one rename;
            // undone in memory if it fails, so this process goes on
            // unwrapping with the old one.
            let (old_keys, old_by) = (std::mem::replace(&mut ring.keys, rewrapped), ring.provider.replace(new_uri.clone()));
            if let Err(e) = ring.rewrite() {
                ring.keys = old_keys;
                ring.provider = old_by;
                return Err(e);
            }
            drop(ring);
            // The vault's owner reads the audit: under a tenancy policy it
            // does not say where the operator's key is.
            let under = if server_names::tenancy() { "the operator's key provider".to_string() } else { new.describe() };
            audit(store_key, vault, &format!("ROTATE KEY {} by {role}: {n} key(s) rewrapped under {under}", table.name))?;
            let mut out = reply(vec![format!("{n} data key(s) rewrapped under {}", new.describe())], Vec::new());
            if approves {
                let payload = format!("v1\nkey_provider {new_uri}\n{}", crate::ledger::policy::operator_mark(vault));
                let record = crate::ledger::policy::record(&payload);
                // In force in this process once core has written it, as an
                // `ALTER LEDGER TABLE`'s is: the vault opens it from now.
                let item = Item { op: OP_POLICY, ledger: vault, row_ts: clock::now_micros(), width: 0, leaf: store::policy_leaf(&payload) };
                g.stash_policy_record(store_key, vault, record.clone(), vec![item]);
                out.records.push((table.name.clone(), record));
            } else if new_uri != old_uri {
                out.records.push((
                    table.name.clone(),
                    crate::ledger::policy::record(&format!("v1\nkey_provider {new_uri}\n")),
                ));
            }
            Ok(out)
        }
        "AUDIT" => {
            let only: Option<String> = if at(3) == "SECRET" { Some(quoted(w.get(4), "the secret's name")?) } else { None };
            // The lines before the chain, where each comes after its line.
            let audit = audit_lines(store_key)?;
            let read = store::chain(store_key)?.lock().reread()?;
            let chained = crate::ledger::audited(&read, vault, req);
            let mut lines = Vec::new();
            for l in audit {
                if !l.contains(&format!(" {} ", table.name)) {
                    continue;
                }
                if let Some(n) = &only {
                    if !l.contains(&format!("'{n}'")) {
                        continue;
                    }
                }
                lines.push(format!("{} {l}", chained.get(&store::event_leaf(&l)).unwrap_or(&"UNCHAINED")));
            }
            Ok(reply(lines, Vec::new()))
        }
        // Keys used in place (Key Vault's "keys"): created here, used by
        // the server, never returned. Stored as a secret named `key:<name>`
        // whose content type is the key's type and whose material is a data
        // key in the keyring, wrapped like every other.
        "CREATE" if at(3) == "KEY" => {
            let name = quoted(w.get(4), "the key's name")?;
            valid_name(&name)?;
            if name.contains(':') {
                return Err("42602: a key's name has no ':'".to_string());
            }
            let kind = match (at(5), w.get(6).and_then(|t| t.strip_prefix('\''))) {
                ("TYPE", Some(t)) => t.to_ascii_lowercase(),
                _ => "aes256-gcm".to_string(),
            };
            if !matches!(kind.as_str(), "aes256-gcm" | "mldsa65" | "hsm-aes256-gcm" | "hsm-ecdsa-p256") {
                return Err(format!(
                    "22023: key type {kind:?}: aes256-gcm, mldsa65 (feature `pqc`), or inside the vault's HSM: \
                     hsm-aes256-gcm, hsm-ecdsa-p256"
                ));
            }
            #[cfg(not(feature = "pqc"))]
            if kind == "mldsa65" {
                return Err("0A000: mldsa65 keys need the `pqc` feature".to_string());
            }
            let full = format!("key:{name}");
            if secrets.contains_key(&full) {
                return Err(format!("42710: key '{name}' exists"));
            }
            // The keyring can hold the key with no row naming it: the
            // statement that made it was rolled back, its row with the
            // transaction, while the keyring (a file) kept the material.
            // Encrypted columns declared in the meantime wrap their data
            // keys with it, so it is never replaced: the row is put back and
            // the material kept. Minting new material here made every such
            // column unreadable, with no error until a value was read.
            let kept = keyring(store_key, vault)?.lock().keys.get(&(full.clone(), 1)).cloned();
            if let Some(kept) = kept {
                let in_hsm = kept == HSM_MARKER;
                if in_hsm != kind.starts_with("hsm-") {
                    return Err(format!(
                        "42710: key '{name}' is already in the vault's keyring as {} key, from a statement that \
                         rolled back; create it again with an {} TYPE to keep it, or under another name",
                        if in_hsm { "an HSM" } else { "a software" },
                        if in_hsm { "hsm-…" } else { "aes256-gcm or mldsa65" }
                    ));
                }
                g.audit_at_commit(store_key, vault, req.tx, format!("CREATE KEY {} '{name}' {kind} (kept) by {role}", table.name))?;
                return Ok(reply(
                    vec![format!("key {name} ({kind}, kept: the keyring held it from a statement that rolled back)")],
                    vec![insert(&full, 1, "", "active", &kind, 0, 0, "")],
                ));
            }
            let provider = wrapped_by(store_key, &keyring(store_key, vault)?.lock(), &policy)?;
            if kind.starts_with("hsm-") {
                // Made inside the token and used there; the keyring only
                // records that it exists.
                let hsm = provider.hsm().ok_or("0A000: hsm-… keys need a vault whose KEY PROVIDER is pkcs11:")?;
                let label = hsm_label(vault, &name);
                if kind == "hsm-aes256-gcm" { hsm.generate_aes(&label)? } else { hsm.generate_ec(&label)? }
                keyring(store_key, vault)?.lock().add(&full, 1, HSM_MARKER.to_vec())?;
                g.audit_at_commit(store_key, vault, req.tx, format!("CREATE KEY {} '{name}' {kind} by {role}", table.name))?;
                return Ok(reply(vec![format!("key {name} ({kind}, inside the HSM)")], vec![insert(&full, 1, "", "active", &kind, 0, 0, "")]));
            }
            let material = crypto::new_dek()?;
            {
                let ring = keyring(store_key, vault)?;
                let mut ring = ring.lock();
                let provider = wrapped_by(store_key, &ring, &policy)?;
                ring.add(&full, 1, provider.wrap(&material)?)?;
            }
            g.audit_at_commit(store_key, vault, req.tx, format!("CREATE KEY {} '{name}' {kind} by {role}", table.name))?;
            Ok(reply(vec![format!("key {name} ({kind})")], vec![insert(&full, 1, "", "active", &kind, 0, 0, "")]))
        }
        op @ ("ENCRYPT" | "DECRYPT" | "SIGN" | "VERIFY" | "PUBLIC") if at(3) == "KEY" => {
            let name = quoted(w.get(4), "the key's name")?;
            let full = format!("key:{name}");
            let Some((Some(row), state)) = secrets.get(&full) else {
                return Err(format!("42704: no key '{name}'"));
            };
            if state != "active" {
                return Err(format!("55000: key '{name}' is {state}"));
            }
            let kind = row.content_type.clone();
            let wrapped = keyring(store_key, vault)?
                .lock()
                .keys
                .get(&(full.clone(), 1))
                .cloned()
                .ok_or_else(|| format!("55000: key '{name}' was purged"))?;
            let provider = wrapped_by(store_key, &keyring(store_key, vault)?.lock(), &policy)?;
            let value = || quoted(w.get(6), "a value").map(|v| (v, at(5) == "VALUE"));
            let aad_k = aad(vault, &full, 1);
            if kind.starts_with("hsm-") {
                let hsm = provider.hsm().ok_or("0A000: the vault's key provider has no HSM")?;
                let label = hsm_label(vault, &name);
                let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
                let out = match (op, kind.as_str()) {
                    ("ENCRYPT", "hsm-aes256-gcm") => base64::engine::general_purpose::STANDARD.encode(hsm.aes_encrypt(&label, value()?.0.as_bytes(), &aad_k)?),
                    ("DECRYPT", "hsm-aes256-gcm") => {
                        let sealed = base64::engine::general_purpose::STANDARD
                            .decode(value()?.0.trim().as_bytes())
                            .map_err(|_| "22023: DECRYPT takes base64 from ENCRYPT".to_string())?;
                        String::from_utf8(hsm.aes_decrypt(&label, &sealed, &aad_k)?.to_vec())
                            .map_err(|_| "22021: the plaintext is not UTF-8 text".to_string())?
                    }
                    ("SIGN", "hsm-ecdsa-p256") => hex(&hsm.ec_sign(&label, value()?.0.as_bytes())?),
                    ("VERIFY", "hsm-ecdsa-p256") => {
                        let sig = match (at(7), w.get(8).and_then(|x| x.strip_prefix('\''))) {
                            ("SIGNATURE", Some(sig)) => unhex(sig).ok_or("22023: SIGNATURE is hex")?,
                            _ => return Err("42601: VAULT v VERIFY KEY 'k' VALUE '…' SIGNATURE '<hex>'".to_string()),
                        };
                        hsm.ec_verify(&label, value()?.0.as_bytes(), &sig)?.to_string()
                    }
                    ("PUBLIC", "hsm-ecdsa-p256") => hex(&hsm.ec_public(&label)?),
                    (op, kind) => return Err(format!("0A000: {op} does not apply to a {kind} key")),
                };
                audit(store_key, vault, &format!("{op} KEY {} '{name}' by {role} (in the HSM)", table.name))?;
                return Ok(reply(vec![out], Vec::new()));
            }
            let material = provider.unwrap(&wrapped)?;
            let out = match (op, kind.as_str()) {
                ("ENCRYPT", "aes256-gcm") => {
                    let (v, _) = value()?;
                    base64::engine::general_purpose::STANDARD.encode(crypto::seal(&material, v.as_bytes(), &aad_k)?)
                }
                ("DECRYPT", "aes256-gcm") => {
                    let (v, _) = value()?;
                    let sealed = base64::engine::general_purpose::STANDARD
                        .decode(v.trim().as_bytes())
                        .map_err(|_| "22023: DECRYPT takes base64 from ENCRYPT".to_string())?;
                    let plain = crypto::open(&material, &sealed, &aad_k)?;
                    String::from_utf8(plain.to_vec()).map_err(|_| "22021: the plaintext is not UTF-8 text".to_string())?
                }
                #[cfg(feature = "pqc")]
                ("SIGN", "mldsa65") => {
                    let (v, _) = value()?;
                    crate::crypto::pqc_sign::sign(&material, v.as_bytes())
                }
                #[cfg(feature = "pqc")]
                ("VERIFY", "mldsa65") => {
                    let (v, _) = value()?;
                    let sig = match (at(7), w.get(8).and_then(|x| x.strip_prefix('\''))) {
                        ("SIGNATURE", Some(sig)) => sig.to_string(),
                        _ => return Err("42601: VAULT v VERIFY KEY 'k' VALUE '…' SIGNATURE '<hex>'".to_string()),
                    };
                    crate::crypto::pqc_sign::verify(&material, v.as_bytes(), &sig).to_string()
                }
                #[cfg(feature = "pqc")]
                ("PUBLIC", "mldsa65") => crate::crypto::pqc_sign::public(&material),
                (op, kind) => return Err(format!("0A000: {op} does not apply to a {kind} key")),
            };
            // Decrypting hands data back; everything else is recorded too.
            audit(store_key, vault, &format!("{op} KEY {} '{name}' by {role}", table.name))?;
            Ok(reply(vec![out], Vec::new()))
        }
        _ => Err("42601: VAULT v SET | GET | LIST | VERSIONS | DISABLE | ENABLE | DELETE | RECOVER | PURGE | ROTATE KEY | AUDIT | CREATE KEY | ENCRYPT | DECRYPT | SIGN | VERIFY | PUBLIC KEY".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_words() {
        assert_eq!(
            words("VAULT v SET SECRET 'db' = 'p''w=1' EXPIRES '2027-01-01'"),
            vec!["VAULT", "v", "SET", "SECRET", "'db", "=", "'p'w=1", "EXPIRES", "'2027-01-01"]
        );
    }

    /// A change is written and chained at its PREPARE. Rolled back, it read
    /// as done.
    #[test]
    fn the_audit_says_how_a_prepared_change_ended() {
        use crate::ledger::policy::{self, LedgerPolicy};
        use rasterizeddb_core::core::ledger_hooks::{Chained, LedgerHooks};
        use rasterizeddb_core::core::row::schema::SpecialTable;
        const STORE: &str = "memory:audit-prepared";
        let g = LedgerGuard::new();
        let mut t = TableSchema::new("hv".into(), false);
        t.special = SpecialTable::Vault;
        t.ledger_policy = policy::record(&LedgerPolicy::new(SpecialTable::Vault, 0, 0).creation_payload());
        let vault = g.policy(&t).unwrap().id;
        g.audit_at_commit(STORE, vault, 10, "SET hv 'one' v1 by a".to_string()).unwrap();
        let audit = |stands: Chained| {
            let request = LedgerRequest {
                sql: "VAULT hv AUDIT",
                tables: vec![(&t, Vec::new())],
                retired: Vec::new(),
                others: Vec::new(),
                versions: Vec::new(),
                role: "auditor",
                superuser: true,
                tx: 0,
                chained: Some(&move |_| Ok(stands)),
            };
            let lines = run(&g, STORE, &request).unwrap().lines;
            lines.iter().map(|l| l.split_whitespace().next().unwrap().to_string()).collect::<Vec<_>>()
        };
        assert!(audit(Chained::Committed).is_empty(), "before its PREPARE");
        g.prepare_commit(STORE, &[(10, true)]).unwrap();
        assert_eq!(audit(Chained::Later), ["open"]);
        assert_eq!(audit(Chained::NotCommitted), ["undone"]);
        assert_eq!(audit(Chained::Committed), ["chained"]);
    }

    /// A vault, and rows of it as its table has them.
    fn vault_and_rows(rows: &[(&str, i64, &str, &str)]) -> (TableSchema, Vec<(i64, Vec<(u32, Vec<u8>)>)>) {
        use crate::ledger::policy::{self, LedgerPolicy};
        use rasterizeddb_core::core::db_type::DbType;
        use rasterizeddb_core::core::row::schema::{SchemaField, SpecialTable};
        let mut t = TableSchema::new("pv".into(), false);
        t.special = SpecialTable::Vault;
        t.ledger_policy = policy::record(&LedgerPolicy::new(SpecialTable::Vault, 0, 0).creation_payload());
        for (n, name) in ["name", "version", "state", "tags"].into_iter().enumerate() {
            let kind = if name == "version" { DbType::I64 } else { DbType::STRING };
            t.fields.push(SchemaField::new(name.into(), kind, 8, 0, n as u64, false));
        }
        let cells = |r: &(&str, i64, &str, &str)| {
            let all = [r.0.as_bytes().to_vec(), r.1.to_le_bytes().to_vec(), r.2.as_bytes().to_vec(), r.3.as_bytes().to_vec()];
            (0u32..).zip(all).collect::<Vec<_>>()
        };
        (t, (1i64..).zip(rows.iter().map(cells)).collect())
    }

    /// The keyring of `vault` in a store of its own, and one kept aside.
    fn keyring_files(vault: u128, ring: &str, aside: &str) -> (tempfile::TempDir, String, [std::path::PathBuf; 2]) {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("shop").to_str().unwrap().to_string();
        let files = [".keys", ".keys.before-9"].map(|end| store::chain_dir(&store).join(format!("vault-{vault:032x}{end}")));
        std::fs::create_dir_all(store::chain_dir(&store)).unwrap();
        for (file, text) in files.iter().zip([ring, aside]) {
            std::fs::write(file, text).unwrap();
        }
        (dir, store, files)
    }

    fn vault_statement(g: &LedgerGuard, store: &str, t: &TableSchema, rows: &[(i64, Vec<(u32, Vec<u8>)>)], sql: &str) -> Result<LedgerReply, String> {
        let request = LedgerRequest {
            sql,
            tables: vec![(t, rows.to_vec())],
            retired: Vec::new(),
            others: Vec::new(),
            versions: Vec::new(),
            role: "admin",
            superuser: true,
            tx: 0,
            chained: None,
        };
        run(g, store, &request)
    }

    /// What a purge promises holds on every member: its row, applied, takes
    /// the keys with it that a snapshot had brought. A key of a later version
    /// stays, and so does another secret's.
    #[test]
    fn an_applied_purge_destroys_the_keys_of_that_member() {
        use rasterizeddb_core::core::ledger_hooks::LedgerHooks;
        let (t, rows) = vault_and_rows(&[("s", 1, "active", ""), ("s", 0, "deleted", "")]);
        let g = LedgerGuard::new();
        let vault = g.policy(&t).unwrap().id;
        let line = |name: &str, v: i64| Keyring::line(name, v, b"k");
        let ring = [line("other", 1), line("s", 1)].concat();
        let (_leader, on_leader, files) = keyring_files(vault, &ring, &ring);
        let reply = vault_statement(&g, &on_leader, &t, &rows, "VAULT pv PURGE SECRET 's'").unwrap();
        assert!(reply.inserts[0].contains("'purged'") && reply.inserts[0].contains("'versions to 1'"), "{}", reply.inserts[0]);
        assert!(files.iter().all(|f| std::fs::read_to_string(f).unwrap() == line("other", 1)));

        // Its row on a member that already has the key of the next version.
        let ring = format!("{ring}{}", line("s", 2));
        let (_member, member, files) = keyring_files(vault, &ring, &ring);
        let row = [(0, &b"s"[..]), (1, &[0u8; 8]), (2, b"purged"), (3, b"versions to 1")];
        let read = |f: &std::path::PathBuf| std::fs::read_to_string(f).unwrap();
        g.on_insert(&t, 7, 3, &row);
        g.discard(7);
        g.on_insert(&t, 8, 3, &row);
        g.prepare_commit(&member, &[(8, false)]).unwrap();
        assert_eq!(read(&files[0]), ring, "not one that did not commit");
        g.on_insert(&t, 9, 3, &row);
        g.prepare_commit(&member, &[(9, true)]).unwrap();
        for f in &files {
            assert_eq!(read(f), [line("other", 1), line("s", 2)].concat(), "{}", f.display());
        }
    }

    /// A purged key that is back in a keyring, from a member the purge did not
    /// reach or this node's own old files, goes by what the rows say, also
    /// those of a purge by an older build, and is never used.
    #[test]
    fn a_purged_key_that_came_back_is_destroyed_and_not_used() {
        let line = |name: &str, v: i64| Keyring::line(name, v, b"k");
        for said in ["", "versions to 2"] {
            let (t, rows) = vault_and_rows(&[
                ("s", 1, "active", ""),
                ("s", 2, "active", ""),
                ("s", 0, "deleted", ""),
                ("s", 0, "purged", said),
                ("s", 3, "active", ""),
                ("kept", 1, "active", ""),
                ("kept", 0, "deleted", ""),
            ]);
            let g = LedgerGuard::new();
            let vault = g.policy(&t).unwrap().id;
            let ring: String = [("kept", 1), ("s", 1), ("s", 2), ("s", 3)].iter().map(|(n, v)| line(n, *v)).collect();
            let left = [line("kept", 1), line("s", 3)].concat();
            let (_a, settled, files) = keyring_files(vault, &ring, &ring);
            settle(&g, &settled, &t, &rows).unwrap();
            assert!(files.iter().all(|f| std::fs::read_to_string(f).unwrap() == left), "{said:?}");
            // Without that, at the first statement.
            let (_b, store, files) = keyring_files(vault, &ring, &ring);
            let e = vault_statement(&g, &store, &t, &rows, "VAULT pv GET SECRET 's' VERSION 1").map(drop).unwrap_err();
            assert!(e.contains("its key was purged"), "{e}");
            assert!(files.iter().all(|f| std::fs::read_to_string(f).unwrap() == left), "{said:?}");
        }
    }

    #[test]
    fn a_database_runs_a_bounded_number_of_operations_at_once() {
        fn nested(store: &str, n: usize) -> Result<(), String> {
            if n == 0 { Ok(()) } else { operation(store, || nested(store, n - 1)) }
        }
        server_names::run_as(server_names::Asker::Customer, || {
            nested("memory:slots", AT_ONCE).unwrap();
            assert!(nested("memory:slots", AT_ONCE + 1).unwrap_err().starts_with("53000"));
            nested("memory:slots", AT_ONCE).expect("every slot was given back");
            operation("memory:slots", || nested("memory:slots-b", AT_ONCE)).expect("another database has its own");
        });
        nested("memory:slots", AT_ONCE + 1).expect("no bound without a tenancy policy");
    }

    #[test]
    fn an_operation_waits_for_its_turn() {
        const STORE: &str = "memory:turns";
        let slots: Vec<Slot> = (0..AT_ONCE).map(|_| Slot::take(STORE, STORE, AT_ONCE).unwrap()).collect();
        let ninth = std::thread::spawn(|| Slot::take(STORE, STORE, AT_ONCE).map(drop));
        while !ninth.is_finished() && !turns().lock().waiting.contains_key(STORE) {
            std::thread::yield_now();
        }
        drop(slots);
        ninth.join().unwrap().expect("a turn that ended was given to it");
        let t = turns().lock();
        assert!(!t.waiting.contains_key(STORE) && !t.running.contains_key(STORE), "nothing is left counted");
    }

    #[test]
    fn a_bounded_number_of_operations_waits() {
        const STORE: &str = "memory:turns-full";
        let _held = Slot::take(STORE, STORE, 1).unwrap();
        turns().lock().waiting.insert(STORE.to_string(), WAITING_OF_ONE);
        let asked = Instant::now();
        let refused = Slot::take(STORE, STORE, 1).map(drop).unwrap_err();
        turns().lock().waiting.remove(STORE);
        assert!(refused.starts_with("53000") && asked.elapsed() < TURN_WAIT, "{refused}");
    }

    #[test]
    fn a_key_many_ask_for_is_opened_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static OPENED: AtomicUsize = AtomicUsize::new(0);
        static KEY: Mutex<Option<u8>> = Mutex::new(None);
        // More than run at once, as a pool's connections after a restart.
        let readers: Vec<_> = (0..3 * AT_ONCE)
            .map(|_| {
                std::thread::spawn(|| {
                    server_names::run_as(server_names::Asker::Customer, || {
                        one_at_a_time("memory:one-key", "column 1", || {
                            if let Some(k) = *KEY.lock() {
                                return Ok(k);
                            }
                            OPENED.fetch_add(1, Ordering::Relaxed);
                            *KEY.lock() = Some(7);
                            Ok(7)
                        })
                    })
                })
            })
            .collect();
        for r in readers {
            assert_eq!(r.join().unwrap(), Ok(7));
        }
        assert_eq!(OPENED.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn json_strings_escape() {
        assert_eq!(json_str("a\"b\\c\nd\u{1}"), "\"a\\\"b\\\\c\\nd\\u0001\"");
    }

    #[test]
    fn times_and_names() {
        assert_eq!(parse_time("1970-01-02").unwrap(), 86_400_000_000);
        assert_eq!(parse_time("1970-01-01T00:00:01Z").unwrap(), 1_000_000);
        assert!(parse_time("tomorrow").is_err());
        assert!(valid_name("db/password-1").is_ok());
        assert!(valid_name("x y").is_err());
        assert!(valid_name("").is_err());
    }

    #[test]
    fn a_sealed_value_is_bound_to_its_name_and_version() {
        let dek = crypto::new_dek().unwrap();
        let s = crypto::seal(&dek, b"v", &aad(1, "a", 1)).unwrap();
        assert!(crypto::open(&dek, &s, &aad(1, "a", 1)).is_ok());
        assert!(crypto::open(&dek, &s, &aad(1, "b", 1)).is_err());
        assert!(crypto::open(&dek, &s, &aad(1, "a", 2)).is_err());
        assert!(crypto::open(&dek, &s, &aad(2, "a", 1)).is_err());
    }
}
