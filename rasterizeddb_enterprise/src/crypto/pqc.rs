//! Post-quantum key wrapping (docs/ledger-and-vault-plan.md §4.5, feature
//! `pqc`).
//!
//! What a quantum computer threatens here is public-key cryptography. AES-256
//! (data) and SHA-256 (the chain) keep a margin of about 128 bits even
//! against Grover's search. So the post-quantum option replaces the one
//! place a key could travel under public-key cryptography: wrapping data keys
//! for a holder of a private key that is not on this host.
//!
//! The `mlkem:<key file>` provider wraps each data key with a **hybrid**
//! KEM: ML-KEM-768 (FIPS 203) *and* X25519, both AWS-LC's. The wrapping key
//! is derived from both shared secrets, so breaking it needs breaking both.
//! A flaw found in the young post-quantum scheme still leaves X25519, and a
//! quantum computer still faces ML-KEM:
//!
//! ```text
//! kek     = SHA-256("rdb-hybrid-kem-v1" ‖ ss_mlkem ‖ ss_x25519 ‖ ct_mlkem ‖ x25519_ephemeral_public)
//! wrapped = ct_mlkem (1088) ‖ x25519_ephemeral_public (32) ‖ AES-256-GCM(kek, dek)
//! ```
//!
//! The key file holds ML-KEM-768's decapsulation key in FIPS 203's encoding
//! (2400 bytes, the encapsulation key inside it) and then X25519's 32-byte
//! secret, as 4864 hex characters, and must be readable by its owner only.
//! `mlkem:<path>;create` makes one when none exists.
//!
//! Files made before AWS-LC held 192 hex characters instead: the seeds the
//! keys are derived from (ML-KEM's `d` and `z`, then X25519's secret).
//! AWS-LC cannot derive a key from its seed, so those are expanded by the
//! `ml-kem` crate, kept for that alone, and a file opened by path is
//! rewritten in the new form (same keys, so every wrapped data key still
//! opens). A `fips` build refuses the old form: its key derivation would run
//! outside the validated module.

use aws_lc_rs::agreement::{self, PrivateKey, UnparsedPublicKey, X25519};
use aws_lc_rs::kem::{Ciphertext, DecapsulationKey, EncapsulationKey, ML_KEM_768};
use zeroize::Zeroizing;

use super::{Dek, KeyProvider, fill_random, open, seal};

const CT_LEN: usize = 1088;
const AAD: &[u8] = b"rdb-hybrid-wrap-v1";
/// ML-KEM-768's decapsulation key, in bytes (FIPS 203).
const DK_LEN: usize = 2400;
/// ML-KEM-768's encapsulation key, in bytes.
const EK_LEN: usize = 1184;
/// Where the encapsulation key sits inside the decapsulation key: after
/// the K-PKE secret (384 bytes per each of k = 3 polynomials).
const EK_AT: usize = 1152;
/// A key file's content, in bytes: the decapsulation key, then X25519's
/// secret.
pub const KEY_LEN: usize = DK_LEN + 32;
/// A key file's content in the form made before AWS-LC: three seeds.
pub const LEGACY_KEY_LEN: usize = 96;

pub struct MlKemKey {
    path: String,
    dk: DecapsulationKey,
    ek: Vec<u8>,
    x_secret: PrivateKey,
    x_public: [u8; 32],
}

fn unhex(t: &str) -> Option<Zeroizing<Vec<u8>>> {
    if t.len() % 2 != 0 {
        return None;
    }
    let mut out = Zeroizing::new(Vec::with_capacity(t.len() / 2));
    for i in 0..t.len() / 2 {
        out.push(u8::from_str_radix(t.get(2 * i..2 * i + 2)?, 16).ok()?);
    }
    Some(out)
}

fn hex(b: &[u8]) -> Zeroizing<String> {
    Zeroizing::new(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// An old key file's seeds, expanded to the current form.
#[cfg(not(feature = "fips"))]
fn expand_legacy(seeds: &[u8]) -> Result<Zeroizing<Vec<u8>>, String> {
    use ml_kem::{B32, EncodedSizeUser, KemCore, MlKem768};
    let d: [u8; 32] = seeds[0..32].try_into().unwrap();
    let z: [u8; 32] = seeds[32..64].try_into().unwrap();
    let (dk, _) = MlKem768::generate_deterministic(&B32::from(d), &B32::from(z));
    let encoded = Zeroizing::new(dk.as_bytes().to_vec());
    if encoded.len() != DK_LEN {
        return Err("an old ML-KEM key did not expand to 2400 bytes".to_string());
    }
    let mut out = Zeroizing::new(Vec::with_capacity(KEY_LEN));
    out.extend_from_slice(&encoded);
    out.extend_from_slice(&seeds[64..96]);
    Ok(out)
}

#[cfg(feature = "fips")]
fn expand_legacy(_seeds: &[u8]) -> Result<Zeroizing<Vec<u8>>, String> {
    Err("an ML-KEM key file of 192 hex characters (made before AWS-LC) is not opened in FIPS mode: its key \
         derivation would run outside the validated module; open it once with a build without `fips`, which \
         rewrites it"
        .to_string())
}

/// `ours`' X25519 agreement with `peer`.
fn x25519(ours: &PrivateKey, peer: &[u8]) -> Result<Zeroizing<Vec<u8>>, String> {
    agreement::agree(ours, UnparsedPublicKey::new(&X25519, peer), "X25519 agreement failed".to_string(), |ss| {
        Ok(Zeroizing::new(ss.to_vec()))
    })
}

fn x25519_public(k: &PrivateKey) -> Result<[u8; 32], String> {
    let p = k.compute_public_key().map_err(|_| "X25519 public key failed".to_string())?;
    p.as_ref().try_into().map_err(|_| "X25519 public key is not 32 bytes".to_string())
}

impl MlKemKey {
    pub fn open(spec: &str) -> Result<MlKemKey, String> {
        let (path, create) = match spec.strip_suffix(";create") {
            Some(p) => (p, true),
            None => (spec, false),
        };
        if create && !std::path::Path::new(path).exists() {
            let dk = DecapsulationKey::generate(&ML_KEM_768).map_err(|_| "ML-KEM key generation failed".to_string())?;
            let dk_bytes = dk.key_bytes().map_err(|_| "ML-KEM key export failed".to_string())?;
            let mut content = Zeroizing::new(Vec::with_capacity(KEY_LEN));
            content.extend_from_slice(dk_bytes.as_ref());
            let mut x = Zeroizing::new([0u8; 32]);
            fill_random(&mut x[..])?;
            content.extend_from_slice(&x[..]);
            write_new(path, &hex(&content))?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).map_err(|e| format!("{path}: {e}"))?.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(format!("{path}: a key file must be readable by its owner only (chmod 600)"));
            }
        }
        let text = Zeroizing::new(std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?);
        let key = MlKemKey::from_hex(&text, path)?;
        // An old file: rewritten in the current form, the same keys.
        if text.trim().len() == 2 * LEGACY_KEY_LEN {
            let content = key.content()?;
            let tmp = format!("{path}.rewrite");
            let _ = std::fs::remove_file(&tmp);
            write_new(&tmp, &hex(&content))?;
            std::fs::rename(&tmp, path).map_err(|e| format!("{path}: {e}"))?;
            log::info!("{path}: the ML-KEM key file was rewritten in the AWS-LC form (the same keys)");
        }
        Ok(key)
    }

    /// From a key file's text (4864 hex characters: ML-KEM's decapsulation
    /// key, then X25519's secret; or the 192 of the old seed form),
    /// wherever it was held: a key put back together from shares never has
    /// to touch a disk. `source` names it in messages.
    pub fn from_hex(text: &str, source: &str) -> Result<MlKemKey, String> {
        let bytes = unhex(text.trim()).ok_or_else(|| format!("{source}: an ML-KEM key file holds hex"))?;
        MlKemKey::from_bytes(&bytes, source)
    }

    /// From a key file's content in bytes ([`KEY_LEN`], or the old
    /// [`LEGACY_KEY_LEN`]).
    pub fn from_bytes(bytes: &[u8], source: &str) -> Result<MlKemKey, String> {
        let expanded;
        let bytes = match bytes.len() {
            KEY_LEN => bytes,
            LEGACY_KEY_LEN => {
                expanded = expand_legacy(bytes).map_err(|e| format!("{source}: {e}"))?;
                &expanded[..]
            }
            _ => {
                return Err(format!(
                    "{source}: an ML-KEM key file holds {} hex characters ({} in the old form)",
                    2 * KEY_LEN,
                    2 * LEGACY_KEY_LEN
                ));
            }
        };
        let (dk_bytes, x) = bytes.split_at(DK_LEN);
        let dk = DecapsulationKey::new(&ML_KEM_768, dk_bytes).map_err(|_| format!("{source}: bad ML-KEM key"))?;
        let ek = dk_bytes[EK_AT..EK_AT + EK_LEN].to_vec();
        EncapsulationKey::new(&ML_KEM_768, &ek).map_err(|_| format!("{source}: bad ML-KEM key"))?;
        let x_secret = PrivateKey::from_private_key(&X25519, x).map_err(|_| format!("{source}: bad X25519 key"))?;
        let x_public = x25519_public(&x_secret)?;
        Ok(MlKemKey { path: source.to_string(), dk, ek, x_secret, x_public })
    }

    /// The key file's content in bytes, the current form.
    pub fn content(&self) -> Result<Zeroizing<Vec<u8>>, String> {
        let dk = self.dk.key_bytes().map_err(|_| "ML-KEM key export failed".to_string())?;
        use aws_lc_rs::encoding::{AsBigEndian, Curve25519SeedBin};
        let x: Curve25519SeedBin = self.x_secret.as_be_bytes().map_err(|_| "X25519 key export failed".to_string())?;
        let mut out = Zeroizing::new(Vec::with_capacity(KEY_LEN));
        out.extend_from_slice(dk.as_ref());
        out.extend_from_slice(x.as_ref());
        Ok(out)
    }

    fn kek(ss_kem: &[u8], ss_x: &[u8], ct: &[u8], eph: &[u8]) -> Zeroizing<[u8; 32]> {
        let mut h = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        h.update(b"rdb-hybrid-kem-v1");
        h.update(ss_kem);
        h.update(ss_x);
        h.update(ct);
        h.update(eph);
        Zeroizing::new(h.finish().as_ref().try_into().expect("SHA-256 is 32 bytes"))
    }

    /// The public half, for a wrapper on another host: ML-KEM's encapsulation
    /// key then X25519's public key, hex.
    pub fn public_hex(&self) -> String {
        let mut out: String = self.ek.iter().map(|b| format!("{b:02x}")).collect();
        out.extend(self.x_public.iter().map(|b| format!("{b:02x}")));
        out
    }
}

/// Writes a new owner-only file.
fn write_new(path: &str, text: &str) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| format!("{path}: {e}"))?;
        f.write_all(text.as_bytes()).and_then(|()| f.sync_all()).map_err(|e| format!("{path}: {e}"))
    }
    #[cfg(not(unix))]
    std::fs::write(path, text.as_bytes()).map_err(|e| format!("{path}: {e}"))
}

/// `dek` wrapped for the holder of the private half of (`ek`, `x_public`).
fn hybrid_wrap(ek: &[u8], x_public: &[u8; 32], dek: &[u8; 32]) -> Result<Vec<u8>, String> {
    let ek = EncapsulationKey::new(&ML_KEM_768, ek).map_err(|_| "bad ML-KEM key".to_string())?;
    let (ct, ss_kem) = ek.encapsulate().map_err(|_| "ML-KEM encapsulation failed".to_string())?;
    let eph = PrivateKey::generate(&X25519).map_err(|_| "X25519 key generation failed".to_string())?;
    let eph_public = x25519_public(&eph)?;
    let ss_x = x25519(&eph, x_public)?;
    let kek = MlKemKey::kek(ss_kem.as_ref(), &ss_x, ct.as_ref(), &eph_public);
    let sealed = seal(&kek, dek, AAD)?;
    let mut out = Vec::with_capacity(CT_LEN + 32 + sealed.len());
    out.extend_from_slice(ct.as_ref());
    out.extend_from_slice(&eph_public);
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// The public half of an `mlkem:` key alone ([`MlKemKey::public_hex`]): it
/// wraps, and only the private key file's holder unwraps. An escrow: the
/// private half stays offline, and a host that wraps to it cannot undo that.
pub struct MlKemPublic {
    source: String,
    ek: Vec<u8>,
    x_public: [u8; 32],
}

impl MlKemPublic {
    /// From [`MlKemKey::public_hex`]'s text (whitespace ignored).
    pub fn from_hex(text: &str, source: &str) -> Result<MlKemPublic, String> {
        let t: String = text.chars().filter(|c| !c.is_whitespace()).collect();
        if t.len() != 2 * (EK_LEN + 32) || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("{source}: an ML-KEM public key is {} hex characters", 2 * (EK_LEN + 32)));
        }
        let bytes = unhex(&t).ok_or_else(|| format!("{source}: bad ML-KEM key"))?;
        let ek = bytes[..EK_LEN].to_vec();
        EncapsulationKey::new(&ML_KEM_768, &ek).map_err(|_| format!("{source}: bad ML-KEM key"))?;
        let x_public: [u8; 32] = bytes[EK_LEN..].try_into().unwrap();
        Ok(MlKemPublic { source: source.to_string(), ek, x_public })
    }

    /// From a file holding that text.
    pub fn open(path: &str) -> Result<MlKemPublic, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        MlKemPublic::from_hex(&text, path)
    }

    /// A short fingerprint of the public key, to name it in records.
    pub fn fingerprint(&self) -> String {
        let mut h = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        h.update(&self.ek);
        h.update(&self.x_public);
        h.finish().as_ref().iter().take(8).map(|b| format!("{b:02x}")).collect()
    }
}

impl KeyProvider for MlKemPublic {
    fn describe(&self) -> String {
        format!("mlkem-public:{} (ML-KEM-768 + X25519, wrap only)", self.source)
    }

    fn wrap(&self, dek: &[u8; 32]) -> Result<Vec<u8>, String> {
        hybrid_wrap(&self.ek, &self.x_public, dek)
    }

    fn unwrap(&self, _wrapped: &[u8]) -> Result<Dek, String> {
        Err("a public key only wraps: unwrapping needs the private key file".to_string())
    }
}

impl KeyProvider for MlKemKey {
    fn describe(&self) -> String {
        format!("mlkem:{} (ML-KEM-768 + X25519)", self.path)
    }

    fn wrap(&self, dek: &[u8; 32]) -> Result<Vec<u8>, String> {
        hybrid_wrap(&self.ek, &self.x_public, dek)
    }

    fn unwrap(&self, wrapped: &[u8]) -> Result<Dek, String> {
        if wrapped.len() < CT_LEN + 32 + 28 {
            return Err("XX001: a hybrid-wrapped data key is too short".to_string());
        }
        let (ct, rest) = wrapped.split_at(CT_LEN);
        let (eph, sealed) = rest.split_at(32);
        let ss_kem = self.dk.decapsulate(Ciphertext::from(ct)).map_err(|_| "XX001: ML-KEM decapsulation failed".to_string())?;
        let ss_x = x25519(&self.x_secret, eph).map_err(|e| format!("XX001: {e}"))?;
        let kek = Self::kek(ss_kem.as_ref(), &ss_x, ct, eph);
        let plain = open(&kek, sealed, AAD)?;
        if plain.len() != 32 {
            return Err("XX001: an unwrapped data key is not 32 bytes".to_string());
        }
        let mut k = Zeroizing::new([0u8; 32]);
        k.copy_from_slice(&plain);
        Ok(k)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hybrid_wrap_round_trips_and_resists_tampering() {
        let path = std::env::temp_dir().join(format!("rdb-mlkem-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let k = MlKemKey::open(&format!("{};create", path.display())).unwrap();
        let dek = super::super::new_dek().unwrap();
        let w = k.wrap(&dek).unwrap();
        assert_eq!(*k.unwrap(&w).unwrap(), *dek);
        let mut bad = w.clone();
        bad[5] ^= 1; // the ML-KEM ciphertext: implicit rejection gives another key
        assert!(k.unwrap(&bad).is_err());
        let mut bad = w.clone();
        bad[CT_LEN + 3] ^= 1; // the X25519 ephemeral key
        assert!(k.unwrap(&bad).is_err());
        let again = MlKemKey::open(path.to_str().unwrap()).unwrap();
        assert_eq!(*again.unwrap(&w).unwrap(), *dek, "the key file gives back the same keys");
        // The public half alone wraps for the private half, and cannot unwrap.
        let public = MlKemPublic::from_hex(&k.public_hex(), "test").unwrap();
        let escrowed = public.wrap(&dek).unwrap();
        assert_eq!(*k.unwrap(&escrowed).unwrap(), *dek);
        assert!(public.unwrap(&escrowed).is_err());
        assert!(MlKemPublic::from_hex("abcd", "test").is_err());
        let _ = std::fs::remove_file(&path);
    }

    /// A key file made before AWS-LC (three seeds) opens to the same keys
    /// the `ml-kem` crate derived from them, unwraps what that crate
    /// wrapped, and is rewritten in the current form.
    #[cfg(not(feature = "fips"))]
    #[test]
    fn an_old_seed_file_opens_unwraps_and_is_rewritten() {
        use ml_kem::{B32, EncapsulateDeterministic, EncodedSizeUser, KemCore, MlKem768};
        // ML-KEM's d and z, then RFC 7748 §6.1's X25519 private key (Alice's).
        let mut seeds: Vec<u8> = (0..64u8).map(|i| i.wrapping_mul(29) ^ 0xa5).collect();
        seeds.extend_from_slice(&unhex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a").unwrap());
        let path = std::env::temp_dir().join(format!("rdb-mlkem-old-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        write_new(path.to_str().unwrap(), &hex(&seeds)).unwrap();
        let k = MlKemKey::open(path.to_str().unwrap()).unwrap();
        // The same encapsulation key the old code made.
        let d: [u8; 32] = seeds[..32].try_into().unwrap();
        let z: [u8; 32] = seeds[32..64].try_into().unwrap();
        let (_, old_ek) = MlKem768::generate_deterministic(&B32::from(d), &B32::from(z));
        assert_eq!(k.ek, old_ek.as_bytes().to_vec());
        // What the old ML-KEM encapsulated, AWS-LC decapsulates to the same secret.
        let (ct, ss) = old_ek.encapsulate_deterministic(&B32::from([3u8; 32])).unwrap();
        let ours = k.dk.decapsulate(Ciphertext::from(ct.as_slice())).unwrap();
        assert_eq!(ours.as_ref(), ss.as_slice());
        // And X25519 is the same key: RFC 7748's public half for it.
        assert_eq!(k.x_public[..], unhex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a").unwrap()[..]);
        // Rewritten in the current form, the same keys.
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.trim().len(), 2 * KEY_LEN);
        let again = MlKemKey::open(path.to_str().unwrap()).unwrap();
        assert_eq!(again.public_hex(), k.public_hex());
        let dek = super::super::new_dek().unwrap();
        assert_eq!(*again.unwrap(&k.wrap(&dek).unwrap()).unwrap(), *dek);
        let _ = std::fs::remove_file(&path);
    }
}
