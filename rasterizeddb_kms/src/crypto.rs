//! The wrap formats, and the keyed hashes the service signs its records with.
//!
//! A ciphertext starts `format (1) ‖ key version (u32, big-endian)`, in the
//! clear so an unwrap finds the material it was made with: a rotation adds a
//! version and never re-encrypts anything.
//!
//! - **Format 2** (every wrap since the hardening): `‖ salt (32) ‖ nonce (12)
//!   ‖ ciphertext ‖ tag`. The AES-256-GCM key is not the key version's
//!   material but `HKDF-SHA256(material, salt, "rdb-kms-wrap-v2")`, a fresh
//!   key per wrap. A random 96-bit nonce under one key is safe for about 2³²
//!   uses (NIST SP 800-38D); with a key per wrap that limit is per wrap, so a
//!   key version can be used without counting.
//! - **Format 1** (the first release): `‖ nonce ‖ ciphertext ‖ tag` under
//!   the material itself. Still unwrapped, never made.
//! - **Format 3**: a key held in an HSM. `‖ the token's iv ‖ ciphertext ‖
//!   tag`: AES-256-GCM run inside the token, the material never leaves it.
//!
//! The AAD binds the format, the key and the caller's context:
//! `len‖domain ‖ len‖key_id ‖ len‖version ‖ len‖context`, each length a u32,
//! big-endian, the domain naming the format. A ciphertext made under one
//! context, key, version or format never opens under another.

use aws_lc_rs::{hkdf, hmac};
use zeroize::Zeroizing;

pub const FORMAT_V1: u8 = 1;
pub const FORMAT_V2: u8 = 2;
pub const FORMAT_HSM: u8 = 3;
const DOMAIN_V1: &[u8] = b"rdb-kms-v1";
const DOMAIN_V2: &[u8] = b"rdb-kms-v2";
const DOMAIN_HSM: &[u8] = b"rdb-kms-hsm-v1";
const HEADER: usize = 1 + 4;
const SALT: usize = 32;
const NONCE: usize = 12;
const TAG: usize = 16;

/// The largest plaintext a wrap takes: a data key is 32 bytes, 4 KiB is room
/// for anything a caller could reasonably wrap.
pub const MAX_PLAINTEXT: usize = 4096;

fn domain(format: u8) -> &'static [u8] {
    match format {
        FORMAT_V1 => DOMAIN_V1,
        FORMAT_V2 => DOMAIN_V2,
        _ => DOMAIN_HSM,
    }
}

pub fn aad(format: u8, key_id: &str, version: u32, context: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(48 + key_id.len() + context.len());
    for part in [domain(format), key_id.as_bytes(), &version.to_be_bytes(), context.as_bytes()] {
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

struct Len(usize);

impl hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

/// HKDF-SHA256 of `ikm` with `salt`, for `info`: 32 bytes.
pub fn hkdf32(ikm: &[u8], salt: &[u8], info: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut out = Zeroizing::new([0u8; 32]);
    let info = [info];
    hkdf::Salt::new(hkdf::HKDF_SHA256, salt)
        .extract(ikm)
        .expand(&info, Len(32))
        .and_then(|okm| okm.fill(&mut out[..]))
        .expect("HKDF-SHA256 of 32 bytes");
    out
}

/// HMAC-SHA256 of `data` under `key`, hex.
pub fn hmac_hex(key: &[u8], data: &[u8]) -> String {
    hex(hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data).as_ref())
}

/// Whether `tag` (hex) is `data`'s HMAC under `key`, compared in constant time.
pub fn hmac_ok(key: &[u8], data: &[u8], tag: &str) -> bool {
    match unhex(tag) {
        Some(t) => hmac::verify(&hmac::Key::new(hmac::HMAC_SHA256, key), data, &t).is_ok(),
        None => false,
    }
}

/// `plaintext` wrapped under a key derived from `material` (version
/// `version` of `key_id`), bound to `context`: format 2.
pub fn wrap(material: &[u8; 32], key_id: &str, version: u32, context: &str, plaintext: &[u8]) -> Result<Vec<u8>, String> {
    if plaintext.len() > MAX_PLAINTEXT {
        return Err("the plaintext is over 4 KiB".to_string());
    }
    let mut salt = [0u8; SALT];
    rasterizeddb_enterprise::crypto::fill_random(&mut salt)?;
    let key = hkdf32(material, &salt, b"rdb-kms-wrap-v2");
    let sealed = rasterizeddb_enterprise::crypto::seal(&key, plaintext, &aad(FORMAT_V2, key_id, version, context))?;
    let mut out = Vec::with_capacity(HEADER + SALT + sealed.len());
    out.push(FORMAT_V2);
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(&salt);
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// The format and key version a ciphertext names, or `None` when it is not
/// one this service made.
pub fn header(ciphertext: &[u8]) -> Option<(u8, u32)> {
    let format = *ciphertext.first()?;
    let min = match format {
        FORMAT_V1 | FORMAT_HSM => HEADER + NONCE + TAG,
        FORMAT_V2 => HEADER + SALT + NONCE + TAG,
        _ => return None,
    };
    if ciphertext.len() < min {
        return None;
    }
    let v = u32::from_be_bytes(ciphertext[1..5].try_into().ok()?);
    (v != 0).then_some((format, v))
}

/// The plaintext of a software ciphertext (format 1 or 2), or `None` when it
/// does not authenticate under this material, key, version and context.
pub fn unwrap(material: &[u8; 32], key_id: &str, context: &str, ciphertext: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
    let (format, version) = header(ciphertext)?;
    match format {
        FORMAT_V1 => rasterizeddb_enterprise::crypto::open(material, &ciphertext[HEADER..], &aad(FORMAT_V1, key_id, version, context)).ok(),
        FORMAT_V2 => {
            let salt = &ciphertext[HEADER..HEADER + SALT];
            let key = hkdf32(material, salt, b"rdb-kms-wrap-v2");
            rasterizeddb_enterprise::crypto::open(&key, &ciphertext[HEADER + SALT..], &aad(FORMAT_V2, key_id, version, context)).ok()
        }
        _ => None,
    }
}

/// The header of a format 3 ciphertext, before the token's output.
pub fn hsm_header(version: u32) -> Vec<u8> {
    let mut out = vec![FORMAT_HSM];
    out.extend_from_slice(&version.to_be_bytes());
    out
}

/// The token's part of a format 3 ciphertext.
pub fn hsm_body(ciphertext: &[u8]) -> &[u8] {
    &ciphertext[HEADER..]
}

/// The label of an HSM-held key version on the token.
pub fn hsm_label(key_id: &str, version: u32) -> String {
    format!("rdbkms-{key_id}-v{version}")
}

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(DIGITS[(b >> 4) as usize] as char);
        s.push(DIGITS[(b & 15) as usize] as char);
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
    hex(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes).as_ref())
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
        assert_eq!(c[0], FORMAT_V2);
        assert_eq!(header(&c), Some((FORMAT_V2, 3)));
        assert_eq!(c.len(), 1 + 4 + 32 + 12 + 32 + 16);
        assert_eq!(&unwrap(&k, "k1", "rasterizeddb:db", &c).unwrap()[..], b"0123456789abcdef0123456789abcdef");
        // A fresh salt and nonce per wrap.
        assert_ne!(c, wrap(&k, "k1", 3, "rasterizeddb:db", b"0123456789abcdef0123456789abcdef").unwrap());
    }

    #[test]
    fn a_format_1_ciphertext_still_unwraps() {
        let k = key();
        let sealed = rasterizeddb_enterprise::crypto::seal(&k, b"old", &aad(FORMAT_V1, "k1", 2, "ctx")).unwrap();
        let mut c = vec![FORMAT_V1];
        c.extend_from_slice(&2u32.to_be_bytes());
        c.extend_from_slice(&sealed);
        assert_eq!(&unwrap(&k, "k1", "ctx", &c).unwrap()[..], b"old");
        // The same bytes called format 2 do not open.
        c[0] = FORMAT_V2;
        assert!(unwrap(&k, "k1", "ctx", &c).is_none());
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
        f[0] = FORMAT_V1;
        assert!(unwrap(&k, "k1", "ctx-a", &f).is_none(), "the format byte");
        for i in 5..c.len() {
            let mut t = c.clone();
            t[i] ^= 0x01;
            assert!(unwrap(&k, "k1", "ctx-a", &t).is_none(), "byte {i}");
        }
        assert!(unwrap(&k, "k1", "ctx-a", &c[..20]).is_none());
        // Length prefixes: moving a byte between fields changes the AAD.
        assert_ne!(aad(FORMAT_V2, "ab", 1, "c"), aad(FORMAT_V2, "a", 1, "bc"));
        assert_ne!(aad(FORMAT_V1, "a", 1, "c"), aad(FORMAT_V2, "a", 1, "c"));
    }

    #[test]
    fn keyed_hashes() {
        let k = key();
        let t = hmac_hex(&k, b"row");
        assert!(hmac_ok(&k, b"row", &t));
        assert!(!hmac_ok(&k, b"rox", &t));
        assert!(!hmac_ok(&key(), b"row", &t));
        assert!(!hmac_ok(&k, b"row", "zz"));
        assert_ne!(*hkdf32(&k, b"", b"a"), *hkdf32(&k, b"", b"b"));
        assert_eq!(*hkdf32(&k, b"s", b"a"), *hkdf32(&k, b"s", b"a"));
    }

    #[test]
    fn limits() {
        assert!(wrap(&key(), "k", 1, "", &[0u8; MAX_PLAINTEXT + 1]).is_err());
        assert!(wrap(&key(), "k", 1, "", &[0u8; MAX_PLAINTEXT]).is_ok());
        assert_eq!(unhex(&hex(&[0, 1, 0xfe, 0xff])).unwrap(), vec![0, 1, 0xfe, 0xff]);
        assert!(unhex("abc").is_none());
        assert!(header(&[9, 0, 0, 0, 1]).is_none());
    }
}
