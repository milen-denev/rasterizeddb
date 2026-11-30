//! The wrap format.
//!
//! A ciphertext is `format (1) ‖ key version (u32, big-endian) ‖ nonce (12)
//! ‖ AES-256-GCM output (ciphertext ‖ 16-byte tag)`. The version is in the
//! clear so an unwrap finds the material it was made with: a rotation adds a
//! version and never re-encrypts anything, and every older ciphertext stays
//! readable.
//!
//! The AAD binds the key and the caller's context:
//! `len‖"rdb-kms-v1" ‖ len‖key_id ‖ len‖version ‖ len‖context`, each length
//! a u32, big-endian. A ciphertext made under one context, one key or one
//! version never opens under another, and the format and version bytes are
//! covered too (they are in the AAD as the version, and a changed format
//! byte is refused before anything is tried).
//!
//! The AEAD itself is the vault's (`rasterizeddb_enterprise::crypto`):
//! `aes-gcm`, or AWS-LC's FIPS module under `fips`, with a random 96-bit nonce
//! from the operating system (or the module's DRBG) per wrap.

use zeroize::Zeroizing;

pub const FORMAT: u8 = 1;
const DOMAIN: &[u8] = b"rdb-kms-v1";
const HEADER: usize = 1 + 4;
const NONCE: usize = 12;
const TAG: usize = 16;

/// The largest plaintext a wrap takes: a data key is 32 bytes, 4 KiB is room
/// for anything a caller could reasonably wrap.
pub const MAX_PLAINTEXT: usize = 4096;

pub fn aad(key_id: &str, version: u32, context: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + key_id.len() + context.len());
    for part in [DOMAIN, key_id.as_bytes(), &version.to_be_bytes(), context.as_bytes()] {
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

/// `plaintext` wrapped under `material` (version `version` of `key_id`),
/// bound to `context`.
pub fn wrap(material: &[u8; 32], key_id: &str, version: u32, context: &str, plaintext: &[u8]) -> Result<Vec<u8>, String> {
    if plaintext.len() > MAX_PLAINTEXT {
        return Err("the plaintext is over 4 KiB".to_string());
    }
    let sealed = rasterizeddb_enterprise::crypto::seal(material, plaintext, &aad(key_id, version, context))?;
    let mut out = Vec::with_capacity(HEADER + sealed.len());
    out.push(FORMAT);
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// The key version a ciphertext names, or `None` when it is not one this
/// service made.
pub fn version_of(ciphertext: &[u8]) -> Option<u32> {
    if ciphertext.len() < HEADER + NONCE + TAG || ciphertext[0] != FORMAT {
        return None;
    }
    let v = u32::from_be_bytes(ciphertext[1..5].try_into().ok()?);
    (v != 0).then_some(v)
}

/// The plaintext, or `None` when the ciphertext does not authenticate under
/// this material, key, version and context (one bit changed, another
/// context): the service answers that as a refusal.
pub fn unwrap(material: &[u8; 32], key_id: &str, context: &str, ciphertext: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
    let version = version_of(ciphertext)?;
    rasterizeddb_enterprise::crypto::open(material, &ciphertext[HEADER..], &aad(key_id, version, context)).ok()
}

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

pub fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len() / 2).map(|i| u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()).collect()
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex(&sha2::Sha256::digest(bytes))
}

/// `n` random bytes as hex: request ids, token ids.
pub fn random_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    rasterizeddb_enterprise::crypto::fill_random(&mut b).expect("the OS random source");
    hex(&b)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> [u8; 32] {
        let mut k = [0u8; 32];
        rasterizeddb_enterprise::crypto::fill_random(&mut k).unwrap();
        k
    }

    #[test]
    fn a_wrap_round_trips_and_names_its_version() {
        let k = key();
        let c = wrap(&k, "k1", 3, "rasterizeddb:db", b"0123456789abcdef0123456789abcdef").unwrap();
        assert_eq!(c[0], FORMAT);
        assert_eq!(version_of(&c), Some(3));
        assert_eq!(c.len(), 1 + 4 + 12 + 32 + 16);
        assert_eq!(&unwrap(&k, "k1", "rasterizeddb:db", &c).unwrap()[..], b"0123456789abcdef0123456789abcdef");
        // A fresh nonce per wrap.
        assert_ne!(c, wrap(&k, "k1", 3, "rasterizeddb:db", b"0123456789abcdef0123456789abcdef").unwrap());
    }

    #[test]
    fn context_key_version_and_bytes_are_bound() {
        let k = key();
        let c = wrap(&k, "k1", 1, "ctx-a", b"secret").unwrap();
        assert!(unwrap(&k, "k1", "ctx-b", &c).is_none(), "another context");
        assert!(unwrap(&k, "k2", "ctx-a", &c).is_none(), "another key id");
        assert!(unwrap(&key(), "k1", "ctx-a", &c).is_none(), "other material");
        let mut v = c.clone();
        v[4] = 2;
        assert!(unwrap(&k, "k1", "ctx-a", &v).is_none(), "the version byte");
        let mut f = c.clone();
        f[0] = 2;
        assert!(unwrap(&k, "k1", "ctx-a", &f).is_none(), "the format byte");
        for i in 5..c.len() {
            let mut t = c.clone();
            t[i] ^= 0x01;
            assert!(unwrap(&k, "k1", "ctx-a", &t).is_none(), "byte {i}");
        }
        assert!(unwrap(&k, "k1", "ctx-a", &c[..20]).is_none());
        // Length prefixes: moving a byte between fields changes the AAD.
        assert_ne!(aad("ab", 1, "c"), aad("a", 1, "bc"));
    }

    #[test]
    fn limits() {
        assert!(wrap(&key(), "k", 1, "", &[0u8; MAX_PLAINTEXT + 1]).is_err());
        assert!(wrap(&key(), "k", 1, "", &[0u8; MAX_PLAINTEXT]).is_ok());
        assert_eq!(unhex(&hex(&[0, 1, 0xfe, 0xff])).unwrap(), vec![0, 1, 0xfe, 0xff]);
        assert!(unhex("abc").is_none());
    }
}
