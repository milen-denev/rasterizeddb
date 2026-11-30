//! The service's master key.
//!
//! The store is a database engine: large, and run by another user. Before
//! the hardening, every key version's material went into it in plaintext
//! (`VAULT SET SECRET`) and came back out at each start (`VAULT GET ALL`),
//! through the engine's parse and reply buffers, which are ordinary memory.
//! Now the service has a key of its own that the store never sees:
//!
//! - It is 32 random bytes, made at the first start, kept in locked pages,
//!   and stored only wrapped: by the `master_key` provider (an HSM over
//!   PKCS#11, a TPM, OVHcloud KMS; a file in development), and, with
//!   `escrow_key` set, also to an offline public key (ML-KEM-768 + X25519)
//!   for disaster recovery. Both wrapped forms are in the store's
//!   `kms_master` row: neither opens without its provider.
//! - Subkeys are derived from it with HKDF, one per use: sealing key
//!   material and the CA's key before they reach the vault, sealing the
//!   recovery copies, and the HMACs on the metadata document, each audit row
//!   and the lease row.
//!
//! So the engine holds ciphertext only, and the metadata it stores cannot be
//! changed without the service noticing.

use zeroize::Zeroizing;

use crate::crypto::{hkdf32, hmac_hex, hmac_ok};
use crate::state::Material;

pub struct Master {
    material: Material,
    seal: Material,
    recovery: Material,
    meta: Material,
    audit: Material,
    lease: Material,
}

fn sub(mk: &[u8; 32], info: &str) -> Result<Material, String> {
    Material::new(&hkdf32(mk, b"rdb-kms-master-v1", info.as_bytes()))
}

fn seal_aad(kind: &str, name: &str) -> Vec<u8> {
    let mut out = Vec::new();
    for part in [b"rdb-kms-sealed-v1".as_slice(), kind.as_bytes(), name.as_bytes()] {
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

impl Master {
    pub fn new(mk: &[u8; 32]) -> Result<Master, String> {
        Ok(Master {
            material: Material::new(mk)?,
            seal: sub(mk, "seal")?,
            recovery: sub(mk, "recovery")?,
            meta: sub(mk, "meta-mac")?,
            audit: sub(mk, "audit-mac")?,
            lease: sub(mk, "lease-mac")?,
        })
    }

    /// A fresh master key.
    pub fn generate() -> Result<Master, String> {
        let mut mk = Zeroizing::new([0u8; 32]);
        rasterizeddb_enterprise::crypto::fill_random(&mut mk[..])?;
        Master::new(&mk)
    }

    pub fn key(&self) -> &[u8; 32] {
        self.material.bytes()
    }

    /// A check value stored beside the wrapped key: the wrong key (another
    /// store's, a provider that answers garbage) is caught before anything is
    /// read with it.
    pub fn check_value(&self) -> String {
        hmac_hex(self.meta.bytes(), b"rdb-kms-master-check")
    }

    pub fn check_ok(&self, value: &str) -> bool {
        hmac_ok(self.meta.bytes(), b"rdb-kms-master-check", value)
    }

    /// `plain` sealed for the vault under `kind` and `name` (a secret's
    /// name): it opens only as that.
    pub fn seal(&self, kind: &str, name: &str, plain: &[u8]) -> Result<Vec<u8>, String> {
        rasterizeddb_enterprise::crypto::seal(self.seal.bytes(), plain, &seal_aad(kind, name))
    }

    pub fn open(&self, kind: &str, name: &str, sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, String> {
        rasterizeddb_enterprise::crypto::open(self.seal.bytes(), sealed, &seal_aad(kind, name))
            .map_err(|_| format!("{name}: does not open under the master key (altered, or another store's)"))
    }

    /// A recovery copy of a key version's material.
    pub fn seal_recovery(&self, name: &str, plain: &[u8]) -> Result<Vec<u8>, String> {
        rasterizeddb_enterprise::crypto::seal(self.recovery.bytes(), plain, &seal_aad("recovery", name))
    }

    pub fn open_recovery(&self, name: &str, sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, String> {
        rasterizeddb_enterprise::crypto::open(self.recovery.bytes(), sealed, &seal_aad("recovery", name))
            .map_err(|_| format!("the recovery copy of {name} does not open"))
    }

    pub fn meta_mac(&self, canonical: &[u8]) -> String {
        hmac_hex(self.meta.bytes(), canonical)
    }

    pub fn meta_ok(&self, canonical: &[u8], mac: &str) -> bool {
        hmac_ok(self.meta.bytes(), canonical, mac)
    }

    pub fn audit_mac(&self, hash: &str) -> String {
        hmac_hex(self.audit.bytes(), hash.as_bytes())
    }

    pub fn audit_ok(&self, hash: &str, mac: &str) -> bool {
        hmac_ok(self.audit.bytes(), hash.as_bytes(), mac)
    }

    pub fn lease_mac(&self, text: &str) -> String {
        hmac_hex(self.lease.bytes(), text.as_bytes())
    }

    pub fn lease_ok(&self, text: &str, mac: &str) -> bool {
        hmac_ok(self.lease.bytes(), text.as_bytes(), mac)
    }

    /// A high-water mark's MAC (the audit key, another domain).
    pub fn mark_mac(&self, text: &str) -> String {
        hmac_hex(self.audit.bytes(), format!("high-water\n{text}").as_bytes())
    }

    pub fn mark_ok(&self, text: &str, mac: &str) -> bool {
        hmac_ok(self.audit.bytes(), format!("high-water\n{text}").as_bytes(), mac)
    }
}

/// The escrow's public key, from `escrow_key`.
pub fn escrow(path: &std::path::Path) -> Result<rasterizeddb_enterprise::crypto::pqc::MlKemPublic, String> {
    rasterizeddb_enterprise::crypto::pqc::MlKemPublic::open(&path.display().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealing_is_bound_to_its_name_and_keys_are_separate() {
        let m = Master::generate().unwrap();
        let s = m.seal("material", "kms/k/1", b"0123").unwrap();
        assert_eq!(&m.open("material", "kms/k/1", &s).unwrap()[..], b"0123");
        assert!(m.open("material", "kms/k/2", &s).is_err());
        assert!(m.open("ca", "kms/k/1", &s).is_err());
        assert!(m.open_recovery("kms/k/1", &s).is_err(), "the recovery key is another key");
        assert!(Master::generate().unwrap().open("material", "kms/k/1", &s).is_err());
        let again = Master::new(m.key()).unwrap();
        assert!(again.check_ok(&m.check_value()));
        assert!(!Master::generate().unwrap().check_ok(&m.check_value()));
        let mac = m.meta_mac(b"doc");
        assert!(again.meta_ok(b"doc", &mac));
        assert!(!m.audit_ok("doc", &mac), "the audit key is not the metadata key");
    }
}
