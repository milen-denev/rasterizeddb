//! Signed cluster maps (sharding-plan.md B2).
//!
//! The authority signs a map's canonical bytes (`ShardMap::to_binary`, which
//! carries the cluster, the epoch, every shard and range, and the digest)
//! with ML-DSA-65 (FIPS 204), which a quantum computer cannot forge. Keys
//! made before it are Ed25519 and still accepted: the key's length says
//! which (32 bytes Ed25519, 1952 ML-DSA-65). A shard started with
//! `--authority-key` refuses a map whose signature is missing or does not
//! verify, at start and at `SHARD MAP INSTALL`, so nobody who can reach a
//! shard's admin port alone can hand it a map. A map file's signature is the
//! hex in `<map>.sig` beside it.

use std::sync::OnceLock;

use aws_lc_rs::signature::{ED25519, ML_DSA_65, UnparsedPublicKey, VerificationAlgorithm};
use rasterizeddb_router::ShardMap;

static AUTHORITY: OnceLock<Vec<u8>> = OnceLock::new();

/// An Ed25519 public key's length.
pub const ED25519_KEY_LEN: usize = 32;
/// An ML-DSA-65 public key's length.
pub const ML_DSA_65_KEY_LEN: usize = 1952;

/// Sets the authority's public key; once, at start.
pub fn set_authority(key: Vec<u8>) {
    let _ = AUTHORITY.set(key);
}

/// Whether maps must be signed.
pub fn required() -> bool {
    AUTHORITY.get().is_some()
}

/// The algorithm a public key of this length is for.
fn algorithm(key: &[u8]) -> Option<&'static dyn VerificationAlgorithm> {
    match key.len() {
        ED25519_KEY_LEN => Some(&ED25519),
        ML_DSA_65_KEY_LEN => Some(&ML_DSA_65),
        _ => None,
    }
}

/// Parses a public key: hex (3904 digits for ML-DSA-65, 64 for Ed25519),
/// or the path of a file holding that hex.
pub fn parse_key(value: &str) -> Result<Vec<u8>, String> {
    let value = value.trim();
    let bytes = match parse_hex(value) {
        Ok(b) => b,
        Err(_) => {
            let text = std::fs::read_to_string(value)
                .map_err(|e| format!("the authority key is neither hex nor a readable file ({value}: {e})"))?;
            parse_hex(text.trim()).map_err(|e| format!("{value}: {e}"))?
        }
    };
    if algorithm(&bytes).is_none() {
        return Err(format!(
            "an authority public key is ML-DSA-65 ({ML_DSA_65_KEY_LEN} bytes, {} hex digits) or Ed25519 \
             ({ED25519_KEY_LEN} bytes, 64 hex digits), not {} bytes",
            ML_DSA_65_KEY_LEN * 2,
            bytes.len()
        ));
    }
    Ok(bytes)
}

pub fn parse_hex(hex: &str) -> Result<Vec<u8>, String> {
    if hex.len() % 2 != 0 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("not hex".to_string());
    }
    Ok((0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect())
}

/// `Ok` when no authority is configured, or `signature` is the authority's
/// over `map`.
pub fn check(map: &ShardMap, signature: Option<&[u8]>) -> Result<(), String> {
    let Some(key) = AUTHORITY.get() else {
        return Ok(());
    };
    let Some(sig) = signature else {
        return Err(format!(
            "the cluster map at epoch {} is not signed, and this shard accepts only maps the authority signed",
            map.epoch()
        ));
    };
    let alg = algorithm(key).ok_or("the authority's key has no known algorithm")?;
    UnparsedPublicKey::new(alg, key.as_slice())
        .verify(&map.to_binary(), sig)
        .map_err(|_| format!("the cluster map at epoch {}'s signature does not verify against the authority's key", map.epoch()))
}

/// The signature beside a map file (`<path>.sig`, hex), if there is one.
pub fn read_signature(path: &std::path::Path) -> Result<Option<Vec<u8>>, String> {
    let mut sig = path.as_os_str().to_owned();
    sig.push(".sig");
    match std::fs::read_to_string(&sig) {
        Ok(t) => parse_hex(t.trim()).map(Some).map_err(|e| format!("{}: {e}", std::path::Path::new(&sig).display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("{}: {e}", std::path::Path::new(&sig).display())),
    }
}
