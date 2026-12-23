//! Customer-held keys at rest: a customer-controlled database's directory is
//! encrypted by the kernel under the database's own data key, which is
//! wrapped by a key-encryption key the customer controls
//! (docs/customer-keys.md).
//!
//! The pieces:
//! - [`fscrypt`]: the kernel's per-directory encryption, which encrypts at
//!   the disk boundary (block writeback and page-in), so a read from the page
//!   cache or a memory map costs exactly what it costs unencrypted.
//! - [`kek`]: the key-encryption-key providers.
//! - [`envelope`]: AES-256-GCM for the bytes that leave the process (log
//!   bundles, snapshot entries).
//! - Here: the key record each such database has in `<root>/.rdb_tde/`, and
//!   the registry of the databases whose key this process holds.
//!
//! A database in "managed" mode has no record and no policy: no code here
//! runs for it, on any path.
//!
//! **The data key.** 32 random bytes per database (a fresh one at each mode
//! switch). From it, by HKDF: the 64-byte fscrypt master key (added to the
//! kernel, then wiped here) and the 32-byte backup key (kept, wiped on drop,
//! for sealing what is uploaded). The data key itself is held only while it
//! is derived from.
//!
//! **The fence.** The catalogue root carries `customer_keys_v1` in its
//! `incompat_features` from the first such database on, so a build without
//! this feature refuses the whole root rather than open it and quietly not
//! see (or, worse, re-create) the databases it cannot read.

pub mod envelope;
#[cfg(target_os = "linux")]
pub mod fscrypt;
#[cfg(not(target_os = "linux"))]
pub mod fscrypt {
    //! fscrypt is Linux's: elsewhere every call refuses.
    use std::io;
    use std::path::Path;
    pub const MASTER_KEY_LEN: usize = 64;
    pub const REMOVAL_FILES_BUSY: u32 = 1;
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Policy {
        None,
        V2([u8; 16]),
        Other,
    }
    fn no() -> io::Error {
        io::Error::new(io::ErrorKind::Unsupported, "customer-held keys at rest need Linux fscrypt")
    }
    pub fn add_key(_: &Path, _: &[u8; MASTER_KEY_LEN]) -> io::Result<[u8; 16]> {
        Err(no())
    }
    pub fn remove_key(_: &Path, _: &[u8; 16]) -> io::Result<u32> {
        Err(no())
    }
    pub fn set_policy(_: &Path, _: &[u8; 16]) -> io::Result<()> {
        Err(no())
    }
    pub fn policy(_: &Path) -> io::Result<Policy> {
        Err(no())
    }
    pub fn supported(_: &Path) -> bool {
        false
    }
}
pub mod approval;
pub mod kek;
#[cfg(test)]
mod tests;
#[cfg(all(test, feature = "s3_backup"))]
mod catalog_tests;

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aws_lc_rs::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use parking_lot::RwLock;
use zeroize::Zeroizing;

use self::fscrypt::Policy;
use self::kek::{DataKey, KekError};

/// Where the key records live, in the catalogue root (which is never
/// encrypted itself: it is the default database, and fscrypt cannot nest a
/// second policy under a first).
pub const TDE_DIR: &str = ".rdb_tde";
const RECORD_SUFFIX: &str = ".key";
/// A mode switch's new record, before it commits.
const NEXT_SUFFIX: &str = ".key.next";
/// A mode switch in progress (`switch.rs`).
pub(crate) const SWITCH_SUFFIX: &str = ".switch";
const HEADER: &str = "rasterizeddb customer-keys 1";
const SALT: &[u8] = b"rasterizeddb customer keys v1";

// ---- primitives ----------------------------------------------------------

pub(crate) fn fill_random(out: &mut [u8]) -> io::Result<()> {
    aws_lc_rs::rand::fill(out).map_err(|_| io::Error::other("the system random source failed"))
}

struct Len(usize);
impl aws_lc_rs::hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

pub(crate) fn hkdf_sha256(ikm: &[u8], salt: &[u8], info: &[&[u8]], out: &mut [u8]) -> io::Result<()> {
    let prk = aws_lc_rs::hkdf::Salt::new(aws_lc_rs::hkdf::HKDF_SHA256, salt).extract(ikm);
    prk.expand(info, Len(out.len()))
        .and_then(|okm| okm.fill(out))
        .map_err(|_| io::Error::other("HKDF"))
}

fn hkdf_sha512(ikm: &[u8], salt: &[u8], info: &[&[u8]], out: &mut [u8]) -> io::Result<()> {
    let prk = aws_lc_rs::hkdf::Salt::new(aws_lc_rs::hkdf::HKDF_SHA512, salt).extract(ikm);
    prk.expand(info, Len(out.len()))
        .and_then(|okm| okm.fill(out))
        .map_err(|_| io::Error::other("HKDF"))
}

pub(crate) fn aead_seal(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], plain: &[u8]) -> io::Result<Vec<u8>> {
    let key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).map_err(|_| io::Error::other("key"))?);
    let mut buf = plain.to_vec();
    key.seal_in_place_append_tag(Nonce::assume_unique_for_key(*nonce), Aad::from(aad), &mut buf)
        .map_err(|_| io::Error::other("AES-GCM seal"))?;
    Ok(buf)
}

pub(crate) fn aead_open(key: &[u8; 32], nonce: &[u8], aad: &[u8], sealed: &[u8]) -> io::Result<Zeroizing<Vec<u8>>> {
    let key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).map_err(|_| io::Error::other("key"))?);
    let nonce: [u8; 12] = nonce.try_into().map_err(|_| io::Error::other("nonce"))?;
    let mut buf = Zeroizing::new(sealed.to_vec());
    let len = key
        .open_in_place(Nonce::assume_unique_for_key(nonce), Aad::from(aad), &mut buf[..])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "AES-GCM open"))?
        .len();
    buf.truncate(len);
    Ok(buf)
}

fn master_key(data_key: &[u8; 32]) -> io::Result<Zeroizing<[u8; fscrypt::MASTER_KEY_LEN]>> {
    let mut master = Zeroizing::new([0u8; fscrypt::MASTER_KEY_LEN]);
    hkdf_sha512(data_key, SALT, &[b"fscrypt master key"], &mut master[..])?;
    Ok(master)
}

fn backup_key(data_key: &[u8; 32]) -> io::Result<Zeroizing<[u8; 32]>> {
    let mut key = Zeroizing::new([0u8; 32]);
    hkdf_sha256(data_key, SALT, &[b"backup key"], &mut key[..])?;
    Ok(key)
}

/// What a wrap is bound to: one database's key does not unwrap as another's.
pub fn context(name: &str) -> String {
    format!("rasterizeddb:{name}")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex16(text: &str) -> Option<[u8; 16]> {
    if text.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(text.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

// ---- the key record ------------------------------------------------------

/// A customer-controlled database's key record, `<root>/.rdb_tde/<name>.key`.
/// Holds nothing secret: the data key only as the customer's KEK wrapped it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub database: String,
    pub provider: String,
    /// The fscrypt key identifier: what the directory's policy names, and how
    /// an unwrap that produced some other key is caught before it is used.
    pub identifier: [u8; 16],
    pub wrapped: Vec<u8>,
}

impl Record {
    fn to_text(&self) -> String {
        use base64::Engine;
        format!(
            "{HEADER}\ndatabase {}\nprovider {}\nidentifier {}\nwrapped {}\n",
            self.database,
            self.provider,
            hex(&self.identifier),
            base64::engine::general_purpose::STANDARD.encode(&self.wrapped)
        )
    }

    fn parse(text: &str) -> Result<Self, String> {
        use base64::Engine;
        let mut lines = text.lines();
        match lines.next() {
            Some(HEADER) => {}
            Some(other) if other.starts_with("rasterizeddb customer-keys ") => {
                return Err(format!("a key record of a newer format ({other}): this build reads version 1"));
            }
            _ => return Err("not a key record".into()),
        }
        let (mut database, mut provider, mut identifier, mut wrapped) = (None, None, None, None);
        for line in lines.filter(|l| !l.trim().is_empty()) {
            let (field, value) = line.split_once(' ').ok_or("a malformed key record line")?;
            match field {
                "database" => database = Some(value.to_string()),
                "provider" => provider = Some(value.to_string()),
                "identifier" => identifier = Some(unhex16(value).ok_or("a malformed key identifier")?),
                "wrapped" => {
                    wrapped = Some(
                        base64::engine::general_purpose::STANDARD
                            .decode(value)
                            .map_err(|_| "a malformed wrapped key")?,
                    )
                }
                other => return Err(format!("an unknown key record field '{other}'")),
            }
        }
        Ok(Self {
            database: database.ok_or("a key record without its database")?,
            provider: provider.ok_or("a key record without its provider")?,
            identifier: identifier.ok_or("a key record without its identifier")?,
            wrapped: wrapped.ok_or("a key record without its key")?,
        })
    }

    fn read_at(path: &Path) -> io::Result<Option<Self>> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::parse(&text)
                .map(Some)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}: {e}", path.display()))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn read(root: &Path, name: &str) -> io::Result<Option<Self>> {
        Self::read_at(&record_path(root, name))
    }

    /// Written whole beside its final name, synced, renamed into place and
    /// the directory synced: a crash leaves the old record or the new one.
    fn write_at(&self, path: &Path) -> io::Result<()> {
        let dir = path.parent().expect("a record has a directory");
        if !dir.exists() {
            std::fs::create_dir_all(dir)?;
            crate::core::wal::sync_parent_dir(dir)?;
        }
        let temp = path.with_extension("tmp");
        {
            let mut file = std::fs::File::create(&temp)?;
            file.write_all(self.to_text().as_bytes())?;
            let _synced = crate::core::sync_audit::note("tde.record", &temp);
            file.sync_all()?;
        }
        std::fs::rename(&temp, path)?;
        crate::core::wal::sync_parent_dir(path)
    }
}

pub fn record_path(root: &Path, name: &str) -> PathBuf {
    root.join(TDE_DIR).join(format!("{name}{RECORD_SUFFIX}"))
}

fn next_path(root: &Path, name: &str) -> PathBuf {
    root.join(TDE_DIR).join(format!("{name}{NEXT_SUFFIX}"))
}

fn remove_durably(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => crate::core::wal::sync_parent_dir(path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Whether `name` under `root` is a customer-controlled database: it has a
/// key record. One `stat`; asked by statements that would copy a database's
/// bytes somewhere (branching, storage locations, replication), never on a
/// read or write path.
pub fn is_customer_controlled(root: &Path, name: &str) -> bool {
    record_path(root, name).exists()
}

/// [`is_customer_controlled`] of the database whose directory is `dir`.
pub fn is_customer_controlled_dir(dir: &Path) -> bool {
    match (dir.parent(), dir.file_name().and_then(|n| n.to_str())) {
        (Some(root), Some(name)) => is_customer_controlled(root, name),
        _ => false,
    }
}

/// The names of every database under `root` with a key record.
pub fn recorded(root: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(root.join(TDE_DIR)) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().to_str().and_then(|n| n.strip_suffix(RECORD_SUFFIX)).map(str::to_string))
        .collect();
    names.sort();
    names
}

// ---- the registry --------------------------------------------------------

/// A database whose key this process holds.
pub struct Unlocked {
    pub identifier: [u8; 16],
    pub provider: String,
    backup_key: Zeroizing<[u8; 32]>,
}

impl Unlocked {
    /// The key a snapshot entry or log bundle of this database is sealed
    /// under ([`envelope`]).
    pub fn backup_key(&self) -> &[u8; 32] {
        &self.backup_key
    }
}

impl std::fmt::Debug for Unlocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the key.
        write!(f, "Unlocked({}, {})", hex(&self.identifier), self.provider)
    }
}

type Name = (PathBuf, String);

static OPEN: RwLock<Option<HashMap<Name, Arc<Unlocked>>>> = RwLock::new(None);
static LOCKED: RwLock<Option<HashMap<Name, String>>> = RwLock::new(None);

/// The root as every caller spells it the same: canonical when it exists.
fn norm(root: &Path) -> PathBuf {
    std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
}

fn key_of(root: &Path, name: &str) -> Name {
    (norm(root), name.to_string())
}

/// The key of `name` under `root`, when this process holds it.
pub fn unlocked(root: &Path, name: &str) -> Option<Arc<Unlocked>> {
    OPEN.read().as_ref()?.get(&key_of(root, name)).cloned()
}

/// Why `name` under `root` is closed: its key could not be had, or was
/// revoked while it ran. `None` when it is not.
pub fn locked_reason(root: &Path, name: &str) -> Option<String> {
    LOCKED.read().as_ref()?.get(&key_of(root, name)).cloned()
}

/// Every locked database under `root`, with why.
pub fn locked(root: &Path) -> Vec<(String, String)> {
    let root = norm(root);
    let mut out: Vec<(String, String)> = LOCKED
        .read()
        .as_ref()
        .map(|m| m.iter().filter(|((r, _), _)| *r == root).map(|((_, n), w)| (n.clone(), w.clone())).collect())
        .unwrap_or_default();
    out.sort();
    out
}

fn register(root: &Path, name: &str, unlocked: Unlocked) -> Arc<Unlocked> {
    let unlocked = Arc::new(unlocked);
    let key = key_of(root, name);
    LOCKED.write().get_or_insert_with(HashMap::new).remove(&key);
    OPEN.write().get_or_insert_with(HashMap::new).insert(key, unlocked.clone());
    unlocked
}

fn mark_locked(root: &Path, name: &str, why: String) {
    let key = key_of(root, name);
    OPEN.write().get_or_insert_with(HashMap::new).remove(&key);
    LOCKED.write().get_or_insert_with(HashMap::new).insert(key, why);
}

/// Derives both keys from `data_key`, adds the master key to the kernel and
/// returns what to register. The master key is wiped before this returns.
fn install_key(root: &Path, data_key: &DataKey, provider: &str) -> io::Result<Unlocked> {
    let master = master_key(data_key)?;
    let identifier = fscrypt::add_key(root, &master)?;
    drop(master);
    Ok(Unlocked { identifier, provider: provider.to_string(), backup_key: backup_key(data_key)? })
}

fn new_data_key() -> io::Result<DataKey> {
    let mut key = Zeroizing::new([0u8; 32]);
    fill_random(&mut key[..])?;
    Ok(key)
}

fn kek_error(name: &str, e: KekError) -> String {
    format!("the key of database \"{name}\" could not be had: {e}")
}

/// Refuses a root whose filesystem cannot encrypt, before anything is made.
pub fn check_supported(root: &Path) -> Result<(), String> {
    if fscrypt::supported(root) {
        Ok(())
    } else {
        Err(format!(
            "{} is on a filesystem without encryption: a customer-controlled database needs ext4 or f2fs \
             with the `encrypt` feature (tune2fs -O encrypt) on Linux 5.4 or later",
            root.display()
        ))
    }
}

/// Makes the directory of a new customer-controlled database `name` under
/// `root`, encrypted under a fresh data key that `provider` wraps. On return
/// the directory exists, is empty, and anything made in it is encrypted; the
/// key record is durable before the directory exists, so a crash leaves
/// either no directory (and a record [`prepare_root`] removes) or an
/// encrypted one.
pub fn create_database_dir(root: &Path, name: &str, provider: &str) -> Result<PathBuf, String> {
    check_supported(root)?;
    kek::check_uri(provider)?;
    let dir = root.join(name);
    if dir.exists() {
        return Err(format!(
            "could not create database \"{name}\" with customer-held keys: {} already exists",
            dir.display()
        ));
    }
    crate::core::database::incompat::require(root, crate::core::database::incompat::CUSTOMER_KEYS_V1)
        .map_err(|e| format!("could not fence {}: {e}", root.display()))?;
    let kek = kek::provider(provider)?;
    let data_key = new_data_key().map_err(|e| e.to_string())?;
    let wrapped = kek.wrap(&data_key, &context(name)).map_err(|e| kek_error(name, e))?;
    let unlocked = install_key(root, &data_key, provider).map_err(|e| format!("the kernel would not take the key: {e}"))?;
    drop(data_key);
    let record = Record { database: name.to_string(), provider: provider.to_string(), identifier: unlocked.identifier, wrapped };
    let undo_key = |why: String| {
        let _ = fscrypt::remove_key(root, &unlocked.identifier);
        why
    };
    record
        .write_at(&record_path(root, name))
        .map_err(|e| undo_key(format!("could not store the key record: {e}")))?;
    let made = std::fs::create_dir(&dir)
        .and_then(|()| fscrypt::set_policy(&dir, &unlocked.identifier))
        .and_then(|()| crate::core::wal::sync_parent_dir(&dir));
    if let Err(e) = made {
        let _ = std::fs::remove_dir(&dir);
        let _ = remove_durably(&record_path(root, name));
        return Err(undo_key(format!("could not make the encrypted directory {}: {e}", dir.display())));
    }
    register(root, name, unlocked);
    log::info!("Database \"{name}\" is encrypted at rest under a key held by {}", redact_uri(provider));
    Ok(dir)
}

/// The provider URI as it is safe to print: no query (file paths of tokens
/// and certificates are not secrets, but nothing is lost by not printing).
pub fn redact_uri(uri: &str) -> String {
    uri.split('?').next().unwrap_or(uri).to_string()
}

/// Unwraps `name`'s data key through its provider and gives it to the
/// kernel: the database's directory reads from here on. Checks the key is
/// the one its record and its directory name before anything is opened.
pub fn unlock(root: &Path, name: &str) -> Result<Arc<Unlocked>, String> {
    let record = Record::read(root, name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("database \"{name}\" has no key record"))?;
    unlock_record(root, name, &record)
}

fn unlock_record(root: &Path, name: &str, record: &Record) -> Result<Arc<Unlocked>, String> {
    if record.database != name {
        return Err(format!("the key record of \"{name}\" names database \"{}\"", record.database));
    }
    let kek = kek::provider(&record.provider)?;
    let data_key = kek.unwrap(&record.wrapped, &context(name)).map_err(|e| kek_error(name, e))?;
    let unlocked = install_key(root, &data_key, &record.provider).map_err(|e| format!("the kernel would not take the key: {e}"))?;
    drop(data_key);
    if unlocked.identifier != record.identifier {
        let _ = fscrypt::remove_key(root, &unlocked.identifier);
        return Err(format!("the key unwrapped for \"{name}\" is not the one its record names"));
    }
    Ok(register(root, name, unlocked))
}

/// Re-asks `name`'s provider for its key and compares it with the one held:
/// what a periodic check runs, so a key the customer revoked closes the
/// database while it runs and not only at the next start.
pub fn verify(root: &Path, name: &str) -> Result<(), KekError> {
    let record = Record::read(root, name)
        .map_err(|e| KekError::Invalid(e.to_string()))?
        .ok_or_else(|| KekError::Invalid(format!("database \"{name}\" has no key record")))?;
    let held = unlocked(root, name).ok_or_else(|| KekError::Invalid(format!("the key of \"{name}\" is not held")))?;
    let kek = kek::provider(&record.provider).map_err(KekError::Invalid)?;
    let data_key = kek.unwrap(&record.wrapped, &context(name))?;
    let fresh = backup_key(&data_key).map_err(|e| KekError::Invalid(e.to_string()))?;
    if !constant_time_eq(&fresh[..], &held.backup_key[..]) {
        return Err(KekError::Denied(format!("the provider now unwraps another key for \"{name}\"")));
    }
    Ok(())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Takes `name`'s key out of the kernel and forgets it here: its files read
/// as `ENOKEY` once every handle on them is closed (the caller closes the
/// database first). Returns `false` when files were still open, so the
/// removal finishes only when they close: retried by the caller.
pub fn lock(root: &Path, name: &str, why: &str) -> bool {
    let identifier = unlocked(root, name).map(|u| u.identifier).or_else(|| {
        Record::read(root, name).ok().flatten().map(|r| r.identifier)
    });
    mark_locked(root, name, why.to_string());
    match identifier {
        Some(id) => remove_kernel_key(root, &id),
        None => true,
    }
}

fn remove_kernel_key(root: &Path, identifier: &[u8; 16]) -> bool {
    match fscrypt::remove_key(root, identifier) {
        Ok(flags) => flags & fscrypt::REMOVAL_FILES_BUSY == 0,
        Err(e) => {
            log::warn!("removing an encryption key from the kernel failed: {e}");
            false
        }
    }
}

/// Retries [`lock`]'s removal in the background until the files close (a
/// dropped database's last handles go with its tasks), for up to a minute.
pub fn finish_removal_later(root: &Path, identifier: [u8; 16]) {
    let root = root.to_path_buf();
    std::thread::spawn(move || {
        for _ in 0..120 {
            std::thread::sleep(std::time::Duration::from_millis(500));
            if remove_kernel_key(&root, &identifier) {
                return;
            }
        }
        log::warn!(
            "an encryption key is still in use a minute after its database closed; its files read until \
             the process ends"
        );
    });
}

/// `name` was dropped: its key leaves the kernel, its record goes, and this
/// process forgets it. After the directory is gone (or set aside): a record
/// without a directory is a stale one [`prepare_root`] sweeps, a directory
/// without its record would be unreadable forever.
pub fn forget(root: &Path, name: &str) {
    let identifier = unlocked(root, name).map(|u| u.identifier).or_else(|| {
        Record::read(root, name).ok().flatten().map(|r| r.identifier)
    });
    let key = key_of(root, name);
    OPEN.write().get_or_insert_with(HashMap::new).remove(&key);
    LOCKED.write().get_or_insert_with(HashMap::new).remove(&key);
    if let Some(id) = identifier {
        if !remove_kernel_key(root, &id) {
            finish_removal_later(root, id);
        }
    }
    if let Err(e) = remove_durably(&record_path(root, name)) {
        log::warn!("the key record of dropped database \"{name}\" could not be removed: {e}");
    }
}

/// Run by the catalogue's open before it looks for databases: unlocks every
/// customer-controlled database under `root` whose key can be had, so its
/// directory reads; the rest stay closed, each with why, and the server
/// serves everything else. Also settles a mode switch a crash interrupted
/// and sweeps a record a crash left without its directory.
pub fn prepare_root(root: &Path) -> Result<(), String> {
    if !root.join(TDE_DIR).exists() {
        return Ok(());
    }
    switch::recover(root)?;
    // Each key is a call to its customer's key service, so several are asked
    // at once: one that takes its whole timeout keeps no other waiting.
    let names = recorded(root);
    let workers = crate::core::database::opening::keys_at_once().min(names.len());
    if workers <= 1 {
        return names.iter().try_for_each(|name| prepare_database(root, name));
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed: parking_lot::Mutex<Vec<(usize, String)>> = parking_lot::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                while let Some((at, name)) = {
                    let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    names.get(at).map(|name| (at, name))
                } {
                    if let Err(e) = prepare_database(root, name) {
                        failed.lock().push((at, e));
                    }
                }
            });
        }
    });
    // The first by name, as one after the other would say it.
    match failed.into_inner().into_iter().min() {
        Some((_, e)) => Err(e),
        None => Ok(()),
    }
}

/// [`prepare_root`] for one database with a key record. An error is one that
/// stops the start; a key that cannot be had closes the database alone.
fn prepare_database(root: &Path, name: &str) -> Result<(), String> {
    let dir = root.join(name);
    let record = match Record::read(root, name) {
        Ok(Some(record)) => record,
        Ok(None) => return Ok(()),
        Err(e) => {
            mark_locked(root, name, e.to_string());
            log::error!("Database \"{name}\" stays closed: {e}");
            return Ok(());
        }
    };
    if !dir.exists() {
        // A create that crashed between its record and its directory,
        // or a drop between its directory and its record. Nothing was
        // ever written under this key.
        log::warn!("Removing the key record of \"{name}\", which has no directory");
        let _ = remove_durably(&record_path(root, name));
        return Ok(());
    }
    let policy = match fscrypt::policy(&dir) {
        Ok(policy) => policy,
        Err(e) => {
            let why = format!("its directory's encryption cannot be read ({e})");
            log::error!("Database \"{name}\" stays closed: {why}");
            mark_locked(root, name, why);
            return Ok(());
        }
    };
    match policy {
        Policy::V2(id) if id == record.identifier => {}
        Policy::None if is_empty_dir(&dir) => {
            // The create crashed between making the directory and
            // encrypting it: nothing is in it, so it is encrypted now.
        }
        _ => {
            let why = "its directory is not encrypted under the key its record names; it is left as it is"
                .to_string();
            log::error!("Database \"{name}\" stays closed: {why}");
            mark_locked(root, name, why);
            return Ok(());
        }
    }
    match unlock_record(root, name, &record) {
        Ok(unlocked) => {
            if policy == Policy::None {
                fscrypt::set_policy(&dir, &unlocked.identifier)
                    .map_err(|e| format!("could not encrypt the empty directory of \"{name}\": {e}"))?;
            }
            log::info!("Database \"{name}\": key unwrapped by {}", redact_uri(&record.provider));
        }
        Err(why) => {
            log::error!("Database \"{name}\" stays closed: {why}");
            mark_locked(root, name, why);
            // A key an earlier open in this process gave the kernel must
            // not keep it readable.
            remove_kernel_key(root, &record.identifier);
        }
    }
    Ok(())
}

/// Whether a database's key can be had now ([`try_keys`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTrial {
    pub database: String,
    /// Why it cannot, as the open would say it.
    pub result: Result<(), String>,
}

/// Asks for the key of every customer-controlled database under `root`,
/// several at once, and answers within `within`, in the order of their names:
/// a service that has not answered by then has failed.
///
/// For a process about to take over the directory, before it says so: it reads
/// the key records and asks the key services, with this process's own tokens
/// and certificates. Nothing is given to the kernel, registered or written,
/// and each key is wiped as soon as it is known to come, so this may run while
/// another process serves the databases. The open asks again: a key may be
/// revoked in between.
pub fn try_keys(root: &Path, within: std::time::Duration) -> Vec<KeyTrial> {
    let until = std::time::Instant::now() + within;
    // One without its directory has nothing to open (`prepare_root`).
    let names: Vec<String> = recorded(root).into_iter().filter(|name| root.join(name).exists()).collect();
    let workers = crate::core::database::opening::keys_at_once().min(names.len());
    let unanswered = || Err(format!("its key service did not answer within {} ms", within.as_millis()));
    let mut trials: Vec<KeyTrial> =
        names.iter().map(|name| KeyTrial { database: name.clone(), result: unanswered() }).collect();

    // Threads of their own rather than scoped ones: a call still waiting at
    // the end is left to its own timeout. They begin nothing after it.
    let (names, next) = (Arc::new(names), Arc::new(std::sync::atomic::AtomicUsize::new(0)));
    let (answers, answered) = std::sync::mpsc::channel();
    for _ in 0..workers {
        let (root, names, next, answers) = (root.to_path_buf(), names.clone(), next.clone(), answers.clone());
        let started = std::thread::Builder::new().name("key-trial".to_string()).spawn(move || {
            while std::time::Instant::now() < until {
                let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(name) = names.get(at) else { return };
                if answers.send((at, try_key(&root, name))).is_err() {
                    return;
                }
            }
        });
        if let Err(e) = started {
            log::warn!("A thread to ask for customers' keys could not be started: {e}");
        }
    }
    drop(answers);
    // Ends early when every thread has: all have answered.
    while let Ok((at, result)) = answered.recv_timeout(until.saturating_duration_since(std::time::Instant::now())) {
        trials[at].result = result;
    }
    trials
}

fn try_key(root: &Path, name: &str) -> Result<(), String> {
    let record = Record::read(root, name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("database \"{name}\" has no key record"))?;
    if record.database != name {
        return Err(format!("the key record of \"{name}\" names database \"{}\"", record.database));
    }
    kek::provider(&record.provider)?
        .unwrap(&record.wrapped, &context(name))
        .map(drop)
        .map_err(|e| kek_error(name, e))
}

/// Why a server that has the databases `open` open must not be replaced after
/// `trials`: one of them would stay closed. `None` when all would open; one
/// that is closed already keeps nothing from being replaced.
pub fn replacement_refused(trials: &[KeyTrial], open: &[String]) -> Option<String> {
    let mut lost: Vec<String> = Vec::new();
    for name in open {
        match trials.iter().find(|t| t.database == *name) {
            Some(KeyTrial { result: Ok(()), .. }) => {}
            Some(KeyTrial { result: Err(why), .. }) => lost.push(format!("\"{name}\": {why}")),
            None => lost.push(format!("\"{name}\": its key was not tried")),
        }
    }
    (!lost.is_empty()).then(|| format!("the new server could not open what is open now: {}", lost.join("; ")))
}

fn is_empty_dir(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|mut e| e.next().is_none())
}

/// Makes `dir` (which must not exist, or be empty) a directory encrypted
/// under `name`'s key: for every place outside its own directory where a
/// customer-controlled database's bytes are kept on disk — its staged log
/// segments, a standby's copy of it, a restore's staging. `Ok(false)` when
/// `name` is not customer-controlled (nothing done).
pub fn encrypt_dir(root: &Path, name: &str, dir: &Path) -> io::Result<bool> {
    if !is_customer_controlled(root, name) {
        return Ok(false);
    }
    let held = unlocked(root, name).ok_or_else(|| {
        io::Error::new(io::ErrorKind::PermissionDenied, format!("the key of database \"{name}\" is not held"))
    })?;
    encrypt_dir_with(dir, &held.identifier)?;
    Ok(true)
}

pub(crate) fn encrypt_dir_with(dir: &Path, identifier: &[u8; 16]) -> io::Result<()> {
    match std::fs::create_dir(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    match fscrypt::policy(dir)? {
        Policy::V2(id) if id == *identifier => Ok(()),
        Policy::None if is_empty_dir(dir) => {
            fscrypt::set_policy(dir, identifier)?;
            crate::core::wal::sync_parent_dir(dir)
        }
        _ => Err(io::Error::other(format!(
            "{} already holds data that is not encrypted under this database's key",
            dir.display()
        ))),
    }
}

/// Wraps `name`'s data key under `provider` instead of its current one: a
/// rotation of the customer's key-encryption key. The data key and the files
/// stay; only the record changes, atomically. Needs the current provider to
/// still unwrap.
pub fn rewrap(root: &Path, name: &str, provider: &str) -> Result<(), String> {
    kek::check_uri(provider)?;
    let record = Record::read(root, name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("database \"{name}\" is not customer-controlled"))?;
    let data_key = kek::provider(&record.provider)?
        .unwrap(&record.wrapped, &context(name))
        .map_err(|e| kek_error(name, e))?;
    let wrapped = kek::provider(provider)?.wrap(&data_key, &context(name)).map_err(|e| kek_error(name, e))?;
    // Proved before it replaces the record: the new provider must give back
    // this very key.
    let back = kek::provider(provider)?.unwrap(&wrapped, &context(name)).map_err(|e| kek_error(name, e))?;
    if !constant_time_eq(&back[..], &data_key[..]) {
        return Err("the new key provider does not unwrap what it wrapped".into());
    }
    let record = Record { provider: provider.to_string(), wrapped, ..record };
    record.write_at(&record_path(root, name)).map_err(|e| format!("could not store the key record: {e}"))?;
    if let Some(held) = unlocked(root, name) {
        let refreshed = Unlocked { identifier: held.identifier, provider: provider.to_string(), backup_key: held.backup_key.clone() };
        register(root, name, refreshed);
    }
    Ok(())
}

/// Backup keys unwrapped for a restore or a standby (a process reading a
/// database's backup, not serving it), by key identifier: one key-service
/// call per database per process, not one per object.
/// Kept for [`BACKUP_KEY_TTL`] only: a key the customer revokes stops
/// opening backups within that long, in this process as in any other.
static BACKUP_KEYS: RwLock<Option<HashMap<[u8; 16], (std::time::Instant, Arc<Zeroizing<[u8; 32]>>)>>> = RwLock::new(None);
const BACKUP_KEY_TTL: std::time::Duration = std::time::Duration::from_secs(60);

/// Forgets every backup key unwrapped for a restore (tests; and what a
/// revocation notice would call).
pub fn forget_backup_keys() {
    *BACKUP_KEYS.write() = None;
}

/// The backup key of the database `record` describes, for opening what its
/// backups hold. The record comes from the backup itself (the snapshot
/// carries `.rdb_tde/<db>.key`): it holds the data key only wrapped, so the
/// customer's key service decides, here as anywhere, whether this node may
/// read it. When `kernel_fs` is given, the data key is also given to the
/// kernel on that filesystem (and checked against the record), so a
/// directory can be encrypted under it ([`encrypt_dir_with`]).
pub fn backup_key_of(record: &Record, kernel_fs: Option<&Path>) -> Result<Arc<Zeroizing<[u8; 32]>>, String> {
    if kernel_fs.is_none() {
        if let Some((at, key)) = BACKUP_KEYS.read().as_ref().and_then(|m| m.get(&record.identifier)).cloned()
            && at.elapsed() < BACKUP_KEY_TTL
        {
            return Ok(key);
        }
    }
    let kek = kek::provider(&record.provider)?;
    let data_key = kek
        .unwrap(&record.wrapped, &context(&record.database))
        .map_err(|e| kek_error(&record.database, e))?;
    if let Some(fs) = kernel_fs {
        let master = master_key(&data_key).map_err(|e| e.to_string())?;
        let identifier = fscrypt::add_key(fs, &master).map_err(|e| format!("the kernel would not take the key: {e}"))?;
        if identifier != record.identifier {
            let _ = fscrypt::remove_key(fs, &identifier);
            return Err(format!("the key unwrapped for \"{}\" is not the one its record names", record.database));
        }
    }
    let key = Arc::new(backup_key(&data_key).map_err(|e| e.to_string())?);
    BACKUP_KEYS
        .write()
        .get_or_insert_with(HashMap::new)
        .insert(record.identifier, (std::time::Instant::now(), key.clone()));
    Ok(key)
}

/// The backup key of `name` under `root`: the one held when the database is
/// served here, else unwrapped from its record (a restore's staging, a
/// standby's copy).
pub fn backup_key_for(root: &Path, name: &str) -> Result<Arc<Zeroizing<[u8; 32]>>, String> {
    if let Some(held) = unlocked(root, name) {
        return Ok(Arc::new(held.backup_key.clone()));
    }
    let record = Record::read(root, name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("database \"{name}\" has no key record"))?;
    backup_key_of(&record, None)
}

/// Parses a key record's text (as a backup carries it).
pub fn parse_record(text: &str) -> Result<Record, String> {
    Record::parse(text)
}

/// Stores `record` as `name`'s key record under `root` (a standby adopting
/// the record its source's backup carries).
pub fn store_record(root: &Path, record: &Record) -> io::Result<()> {
    record.write_at(&record_path(root, &record.database))
}

/// The archive name a key record travels under in a snapshot.
pub fn record_entry_name(name: &str) -> String {
    format!("{TDE_DIR}/{name}{RECORD_SUFFIX}")
}

pub mod switch;
