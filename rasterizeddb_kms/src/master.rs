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
//!
//! **Generations.** `admin master-rekey` makes a new master key (the next
//! generation, `kms_master.id`) and seals everything again under it. What
//! cannot be sealed again is the audit: its rows are append-only for years.
//! So a row's MAC names its generation (`g2:<hex>`; none: the first), and
//! the earlier generations' audit keys are kept, sealed under the current
//! master key, in the metadata (`retired_audit_keys`). A row signed long ago
//! still verifies, and only by a key the current master key opens.

use zeroize::Zeroizing;

use crate::crypto::{hkdf32, hmac_hex, hmac_ok};
use crate::state::Material;

pub struct Master {
    /// The generation: `kms_master.id`, 1 for the first.
    pub generation: u64,
    /// Earlier generations' audit keys.
    retired: std::collections::HashMap<u64, Material>,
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
    pub fn new(mk: &[u8; 32], generation: u64) -> Result<Master, String> {
        Ok(Master {
            generation: generation.max(1),
            retired: std::collections::HashMap::new(),
            material: Material::new(mk)?,
            seal: sub(mk, "seal")?,
            recovery: sub(mk, "recovery")?,
            meta: sub(mk, "meta-mac")?,
            audit: sub(mk, "audit-mac")?,
            lease: sub(mk, "lease-mac")?,
        })
    }

    /// A fresh master key.
    pub fn generate(generation: u64) -> Result<Master, String> {
        let mut mk = Zeroizing::new([0u8; 32]);
        rasterizeddb_enterprise::crypto::fill_random(&mut mk[..])?;
        Master::new(&mk, generation)
    }

    /// Takes in the earlier generations' audit keys from the metadata
    /// (`generation → sealed key, hex`): each must open under this key.
    pub fn with_retired(mut self, sealed: &std::collections::BTreeMap<String, String>) -> Result<Master, String> {
        for (generation, hex) in sealed {
            let g: u64 = generation.parse().map_err(|_| format!("retired audit key '{generation}': not a generation"))?;
            let bytes = crate::crypto::unhex(hex).ok_or_else(|| format!("retired audit key {g}: not hex"))?;
            let plain = self.open("audit-key", &format!("g{g}"), &bytes)?;
            let arr: &[u8; 32] = plain.as_slice().try_into().map_err(|_| format!("retired audit key {g}: not 32 bytes"))?;
            self.retired.insert(g, Material::new(arr)?);
        }
        Ok(self)
    }

    /// What a later generation keeps of this one and of those before it:
    /// their audit keys, sealed under `next`.
    pub fn retire_into(&self, next: &Master) -> Result<std::collections::BTreeMap<String, String>, String> {
        let mut out = std::collections::BTreeMap::new();
        let seal = |g: u64, key: &Material| next.seal("audit-key", &format!("g{g}"), key.bytes()).map(|s| crate::crypto::hex(&s));
        out.insert(self.generation.to_string(), seal(self.generation, &self.audit)?);
        for (g, key) in &self.retired {
            out.insert(g.to_string(), seal(*g, key)?);
        }
        Ok(out)
    }

    /// A MAC's generation and its hex: `g3:<hex>`, or a bare `<hex>` of the
    /// first generation.
    fn split_mac(mac: &str) -> (u64, &str) {
        match mac.strip_prefix('g').and_then(|r| r.split_once(':')) {
            Some((g, hex)) => (g.parse().unwrap_or(0), hex),
            None => (1, mac),
        }
    }

    fn tag(&self, hex: String) -> String {
        if self.generation > 1 { format!("g{}:{hex}", self.generation) } else { hex }
    }

    fn audit_key_of(&self, generation: u64) -> Option<&Material> {
        if generation == self.generation { Some(&self.audit) } else { self.retired.get(&generation) }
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
        self.tag(hmac_hex(self.audit.bytes(), hash.as_bytes()))
    }

    /// Whether `mac` is `hash`'s, under the generation it names.
    pub fn audit_ok(&self, hash: &str, mac: &str) -> bool {
        let (generation, hex) = Master::split_mac(mac);
        self.audit_key_of(generation).is_some_and(|k| hmac_ok(k.bytes(), hash.as_bytes(), hex))
    }

    pub fn lease_mac(&self, text: &str) -> String {
        hmac_hex(self.lease.bytes(), text.as_bytes())
    }

    pub fn lease_ok(&self, text: &str, mac: &str) -> bool {
        hmac_ok(self.lease.bytes(), text.as_bytes(), mac)
    }

    /// A high-water mark's MAC (the audit key, another domain).
    pub fn mark_mac(&self, text: &str) -> String {
        self.tag(hmac_hex(self.audit.bytes(), format!("high-water\n{text}").as_bytes()))
    }

    /// A mark written under an earlier generation (a stop between a rekey
    /// and the next mark) is still this service's.
    pub fn mark_ok(&self, text: &str, mac: &str) -> bool {
        let (generation, hex) = Master::split_mac(mac);
        self.audit_key_of(generation).is_some_and(|k| hmac_ok(k.bytes(), format!("high-water\n{text}").as_bytes(), hex))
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
        let m = Master::generate(1).unwrap();
        let s = m.seal("material", "kms/k/1", b"0123").unwrap();
        assert_eq!(&m.open("material", "kms/k/1", &s).unwrap()[..], b"0123");
        assert!(m.open("material", "kms/k/2", &s).is_err());
        assert!(m.open("ca", "kms/k/1", &s).is_err());
        assert!(m.open_recovery("kms/k/1", &s).is_err(), "the recovery key is another key");
        assert!(Master::generate(1).unwrap().open("material", "kms/k/1", &s).is_err());
        let again = Master::new(m.key(), 1).unwrap();
        assert!(again.check_ok(&m.check_value()));
        assert!(!Master::generate(1).unwrap().check_ok(&m.check_value()));
        let mac = m.meta_mac(b"doc");
        assert!(again.meta_ok(b"doc", &mac));
        assert!(!m.audit_ok("doc", &mac), "the audit key is not the metadata key");
    }

    #[test]
    fn a_later_generation_still_verifies_what_earlier_ones_signed() {
        let one = Master::generate(1).unwrap();
        let (row1, mark1) = (one.audit_mac("h1"), one.mark_mac("5 abc 2"));
        assert!(!row1.contains(':'), "the first generation's MACs are bare hex");
        let two = Master::generate(2).unwrap();
        let kept = one.retire_into(&two).unwrap();
        let two = two.with_retired(&kept).unwrap();
        let row2 = two.audit_mac("h2");
        assert!(row2.starts_with("g2:"));
        assert!(two.audit_ok("h1", &row1) && two.audit_ok("h2", &row2) && two.mark_ok("5 abc 2", &mark1));
        assert!(!two.audit_ok("h2", &row1) && !two.audit_ok("h1", &format!("g2:{row1}")));
        // The first generation knows nothing of the second, and a third
        // carries both.
        assert!(!one.audit_ok("h2", &row2));
        let three = Master::generate(3).unwrap();
        let kept = two.retire_into(&three).unwrap();
        assert_eq!(kept.keys().map(String::as_str).collect::<Vec<_>>(), ["1", "2"]);
        let three = three.with_retired(&kept).unwrap();
        assert!(three.audit_ok("h1", &row1) && three.audit_ok("h2", &row2));
        // A retired key sealed under another master key does not open.
        assert!(Master::generate(3).unwrap().with_retired(&kept).is_err());
        assert!(!three.audit_ok("h1", "g9:00") && !three.audit_ok("h1", "gx:00"));
    }
}
