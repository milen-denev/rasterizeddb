//! Anchor signatures (docs/ledger-and-vault-plan.md §4.5, feature `pqc`):
//! ML-DSA-65 (FIPS 204), so an anchor proves which database wrote it, and
//! keeps proving it after quantum computers can forge today's signatures.
//!
//! On by default. Which key signs is set by `RDB_LEDGER_SIGNING_KEY`:
//!
//! - unset: each database's own key, `signing.key` in its chain directory
//!   (beside `chain.log`, so `RDB_LEDGER_DIR` moves both), made on the
//!   first anchor: 64 hex characters, a seed the key is derived from,
//!   readable by its owner only. A copy of the chain directory carries its
//!   key, so a restored database keeps checking its old anchors. Anyone who
//!   can write the chain directory can also sign with this key: a key kept
//!   elsewhere (the next form) is stronger.
//! - `<file>`: that seed file, for every database of the process. It must
//!   be readable by its owner only.
//! - `off`: anchors go unsigned. Each anchor then costs one ML-DSA-65
//!   signature less (about 0.3 ms).
//!
//! Every signed anchor carries a `sig-mldsa65` line.
//! `RDB_LEDGER_VERIFY_KEY=<hex>` is the public key an auditor checks the
//! signatures with, printed by `SHOW LEDGER`. Without it, a signed anchor
//! is checked against the signing key, when one exists; checking never
//! makes a key.
//!
//! ML-DSA-65 is AWS-LC's (`crypto::pqc_sign`): in a `fips` build, the
//! validated module's.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use aws_lc_rs::signature::PqdsaKeyPair as SigningKey;
use parking_lot::Mutex;

use crate::crypto::pqc_sign;
use zeroize::Zeroizing;

/// The name of a database's own signing key in its chain directory.
pub const KEY_FILE: &str = "signing.key";

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()).collect()
}

enum Mode {
    /// Each database's own key.
    PerDatabase,
    /// One key file for the process.
    File(String),
    Off,
}

fn mode() -> &'static Mode {
    static MODE: OnceLock<Mode> = OnceLock::new();
    MODE.get_or_init(|| {
        match std::env::var("RDB_LEDGER_SIGNING_KEY") {
            Err(_) => Mode::PerDatabase,
            Ok(v) if v.trim().is_empty() => Mode::PerDatabase,
            Ok(v) if v.trim().eq_ignore_ascii_case("off") => {
                log::warn!("RDB_LEDGER_SIGNING_KEY=off: ledger anchors go unsigned");
                Mode::Off
            }
            Ok(v) => Mode::File(v),
        }
    })
}

/// Reads a seed file; `None` (logged, unless it is missing) when it cannot
/// be used.
fn load(path: &Path) -> Option<SigningKey> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = std::fs::metadata(path).ok()?;
        if meta.permissions().mode() & 0o077 != 0 {
            log::error!("{}: the ledger signing key must be readable by its owner only; anchors go unsigned", path.display());
            return None;
        }
    }
    let text = Zeroizing::new(std::fs::read_to_string(path).ok()?);
    let Some(seed) = unhex(text.trim()).map(Zeroizing::new) else {
        log::error!("{}: not a ledger signing key (64 hex characters); anchors go unsigned", path.display());
        return None;
    };
    let Ok(seed) = <[u8; 32]>::try_from(seed.as_slice()).map(Zeroizing::new) else {
        log::error!("{}: not a ledger signing key (64 hex characters); anchors go unsigned", path.display());
        return None;
    };
    Some(pqc_sign::key(&seed))
}

/// Makes a database's own key file. `None` (logged) when it cannot.
fn create(path: &Path) -> Option<SigningKey> {
    let mut seed = Zeroizing::new([0u8; 32]);
    if let Err(e) = crate::crypto::fill_random(seed.as_mut()) {
        log::error!("ledger signing key: {e}; anchors go unsigned");
        return None;
    }
    let text = Zeroizing::new(format!("{}\n", hex(seed.as_ref())));
    let written = (|| -> std::io::Result<()> {
        use std::io::Write;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("key.tmp");
        let _ = std::fs::remove_file(&tmp);
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        drop(f);
        // Never over an existing key: the data directory's lock keeps a
        // second engine out, so nothing makes one between this check and
        // the rename.
        if path.exists() {
            let _ = std::fs::remove_file(&tmp);
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        if let Err(e) = std::fs::rename(&tmp, path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        if let Some(d) = path.parent().and_then(|d| std::fs::File::open(d).ok()) {
            let _ = d.sync_all();
        }
        Ok(())
    })();
    match written {
        Ok(()) => {
            log::info!("ledger anchors are signed with ML-DSA-65; the key was made at {}", path.display());
            load(path)
        }
        // Made by someone else between the check and here: use theirs.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => load(path),
        Err(e) => {
            log::error!("{}: cannot make the ledger signing key ({e}); anchors go unsigned", path.display());
            None
        }
    }
}

/// `store`'s key file, or `None` for an in-memory store.
fn key_path(store: &str) -> Option<PathBuf> {
    (!store.starts_with("memory:")).then(|| super::store::chain_dir(store).join(KEY_FILE))
}

/// The key that signs `store`'s anchors; with `make`, made when it does not
/// exist yet.
fn key(store: &str, make: bool) -> Option<Arc<SigningKey>> {
    static PROCESS: OnceLock<Option<Arc<SigningKey>>> = OnceLock::new();
    static PER_DB: OnceLock<Mutex<HashMap<String, Arc<SigningKey>>>> = OnceLock::new();
    match mode() {
        Mode::Off => None,
        Mode::File(path) => PROCESS.get_or_init(|| load(Path::new(path)).map(Arc::new)).clone(),
        Mode::PerDatabase => {
            let all = PER_DB.get_or_init(|| Mutex::new(HashMap::new()));
            let mut all = all.lock();
            if let Some(k) = all.get(store) {
                return Some(k.clone());
            }
            let k = match key_path(store) {
                // An in-memory database: a key for this process's life.
                None if make => {
                    let mut seed = Zeroizing::new([0u8; 32]);
                    crate::crypto::fill_random(seed.as_mut()).ok()?;
                    pqc_sign::key(&seed)
                }
                None => return None,
                Some(path) if path.exists() => load(&path)?,
                Some(path) if make => create(&path)?,
                Some(_) => return None,
            };
            let k = Arc::new(k);
            all.insert(store.to_string(), k.clone());
            Some(k)
        }
    }
}

/// The verifying key of `store`'s anchors, hex, when they are signed.
pub fn public_hex(store: &str) -> Option<String> {
    key(store, true).map(|k| hex(&pqc_sign::public_bytes(&k)))
}

/// The signature line for `text`, an anchor of `store`, when signing is on.
pub fn sign(store: &str, text: &str) -> Option<String> {
    let sig = pqc_sign::sign_bytes(&*key(store, true)?, text.as_bytes());
    Some(format!("sig-mldsa65 {}\n", hex(&sig)))
}

/// Whether `sig_hex` signs `text`, an anchor of `store`: `None` when there
/// is no key to check with.
pub fn verify(store: &str, text: &str, sig_hex: &str) -> Option<bool> {
    let public = match std::env::var("RDB_LEDGER_VERIFY_KEY") {
        Ok(h) => unhex(h.trim())?,
        Err(_) => pqc_sign::public_bytes(&*key(store, false)?),
    };
    let Some(sig) = unhex(sig_hex) else { return Some(false) };
    Some(pqc_sign::verify_bytes(&public, text.as_bytes(), &sig))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_database_key_is_made_once_and_signs() {
        let dir = std::env::temp_dir().join(format!("rdb-ledger-sign-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(super::KEY_FILE);
        let made = super::create(&path).expect("made");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        }
        // A second maker finds the first one's key rather than replacing it.
        let again = super::create(&path).expect("loaded");
        assert_eq!(super::pqc_sign::public_bytes(&made), super::pqc_sign::public_bytes(&again));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
