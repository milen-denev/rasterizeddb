//! What the service knows.
//!
//! **The metadata** ([`Meta`]: keys, grants, identities, certificates,
//! tokens, pending approvals, the CA's certificate, recovery copies) is one
//! document. Every change writes a whole new version of it, numbered
//! (`epoch`) and signed with an HMAC under a key derived from the master key
//! (`store::save_meta`), in one INSERT: a change is all there or not there,
//! and nobody without the master key can make a version the service will
//! load. A grant, a certificate fingerprint or a token hash slipped into the
//! store's files, or an old version put back, is refused at start: the
//! document's MAC fails, or its epoch is older than the audit chain says it
//! reached.
//!
//! **The material** (software keys) is held in locked pages by version, and
//! kept in the store's vault sealed under the master key.

use std::collections::{BTreeMap, HashMap};

use rasterizeddb_enterprise::crypto::secure::SecretBuf;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyState {
    Enabled,
    /// Every call refused (403); reversible.
    Disabled,
    /// Every call refused; the material is erased once `destroy_after` passes.
    PendingDestruction,
    /// The material is gone; the key's record and its audit stay.
    Destroyed,
}

impl KeyState {
    pub fn as_str(self) -> &'static str {
        match self {
            KeyState::Enabled => "enabled",
            KeyState::Disabled => "disabled",
            KeyState::PendingDestruction => "pending_destruction",
            KeyState::Destroyed => "destroyed",
        }
    }
}

/// Where a key's versions live.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Backend {
    /// Material generated here, held in locked memory, sealed in the vault.
    #[default]
    Software,
    /// Generated inside the master key's PKCS#11 token, used there, never
    /// exported: wrap and unwrap are AES-256-GCM on the token.
    Hsm,
}

impl Backend {
    pub fn as_str(self) -> &'static str {
        match self {
            Backend::Software => "software",
            Backend::Hsm => "hsm",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KeyMeta {
    pub id: String,
    pub state: KeyState,
    /// The version a wrap uses.
    pub latest: u32,
    pub created_at: i64,
    /// Microseconds; 0 unless pending destruction.
    pub destroy_after: i64,
    pub description: String,
    #[serde(default)]
    pub backend: Backend,
    /// A new version every this many days (0: never by itself).
    #[serde(default)]
    pub rotate_days: u32,
    /// When the latest version was made.
    #[serde(default)]
    pub rotated_at: i64,
}

/// One right: `identity` may `op` (wrap or unwrap) with `key`, for contexts
/// matching `context`: `*` any, `prefix*` those starting so, else exactly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Grant {
    pub key: String,
    pub identity: String,
    pub op: String,
    pub context: String,
}

pub fn context_matches(pattern: &str, context: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => context.starts_with(prefix),
        None => pattern == context,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Identity {
    pub name: String,
    pub created_at: i64,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Cert {
    pub fingerprint: String,
    pub identity: String,
    pub subject: String,
    pub serial: String,
    pub not_after: i64,
    pub issued_at: i64,
    pub revoked_at: i64,
    /// The fingerprint of the CA certificate that signed it (empty: the
    /// service's first CA, before any rollover).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ca: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Token {
    pub id: String,
    pub identity: String,
    /// SHA-256 of the token, hex. The token itself is never kept.
    pub hash: String,
    pub issued_at: i64,
    pub revoked_at: i64,
    /// Microseconds; past it the token is refused.
    #[serde(default)]
    pub expires_at: i64,
}

/// An operation that needs more than one administrator, waiting for them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Pending {
    pub id: String,
    pub op: String,
    pub args: serde_json::Value,
    pub requested_by: String,
    pub created_at: i64,
    pub expires_at: i64,
    /// Every administrator that approved, the requester first.
    pub approvals: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Meta {
    pub epoch: u64,
    /// The vault the material is in (another after a recovery).
    pub vault: String,
    pub keys: BTreeMap<String, KeyMeta>,
    /// Sorted, so the document's bytes are one function of its content.
    pub grants: Vec<Grant>,
    pub identities: BTreeMap<String, Identity>,
    /// By fingerprint (SHA-256 of the certificate's DER, hex).
    pub certs: BTreeMap<String, Cert>,
    /// By the token's hash.
    pub tokens: BTreeMap<String, Token>,
    pub pending: BTreeMap<String, Pending>,
    /// The service CA's certificate, DER as hex.
    pub ca_cert: String,
    /// `key/version` → that version's material sealed under the recovery
    /// key (kept only with an escrow configured).
    pub recovery: BTreeMap<String, String>,
    // What follows came after the first signed documents: each is left out
    // of the document while it is empty, so a document written before it
    // existed still has its canonical bytes.
    /// The master key's generation (`kms_master.id`) this document is signed
    /// under; 0 and 1 are the first. A rekey (`admin master-rekey`) moves it.
    #[serde(default, skip_serializing_if = "first_generation")]
    pub master_gen: u64,
    /// Earlier generations' audit keys, sealed under the current master key
    /// (hex), by generation: the rows they signed still verify.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub retired_audit_keys: BTreeMap<String, String>,
    /// Vaults a master key rekey left behind: their secrets (sealed under
    /// the retired key) are deleted, and purged by the sweep once the
    /// vault's retention of deleted secrets (`destroy_min_days`) has passed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retired_vaults: Vec<RetiredVault>,
    /// The vault secret holding the issuing CA's key (empty: `ca/key`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ca_key_name: String,
    /// Earlier CAs (DER, hex) whose client certificates are still accepted,
    /// until `admin ca retire`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ca_trusted: Vec<String>,
    /// A CA made by `admin ca prepare` and not yet issuing (DER, hex): it is
    /// in `ca.pem` already, so callers can trust it before the switch.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ca_next: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ca_next_key: String,
}

fn first_generation(g: &u64) -> bool {
    *g <= 1
}

impl Meta {
    /// The bytes the MAC covers.
    pub fn canonical(&self) -> Vec<u8> {
        let mut out = b"rdb-kms-meta-v1\n".to_vec();
        out.extend_from_slice(&serde_json::to_vec(self).expect("the metadata serializes"));
        out
    }

    pub fn allowed(&self, key: &str, identity: &str, op: &str, context: &str) -> bool {
        self.grants.iter().any(|g| g.key == key && g.identity == identity && g.op == op && context_matches(&g.context, context))
    }

    pub fn has_grant(&self, key: &str, identity: &str) -> bool {
        self.grants.iter().any(|g| g.key == key && g.identity == identity)
    }

    /// The master key generation this document is signed under.
    pub fn generation(&self) -> u64 {
        self.master_gen.max(1)
    }

    /// The vault secret that holds the issuing CA's key.
    pub fn ca_key(&self) -> &str {
        if self.ca_key_name.is_empty() { "ca/key" } else { &self.ca_key_name }
    }

    /// The vault secrets holding CA keys: the issuing CA's, and a prepared
    /// next one's.
    pub fn ca_key_names(&self) -> Vec<String> {
        let mut out = vec![self.ca_key().to_string()];
        if !self.ca_next_key.is_empty() {
            out.push(self.ca_next_key.clone());
        }
        out
    }

    /// Every CA certificate a client certificate may chain to, the issuing
    /// one first, then the next, then the earlier ones (DER, hex).
    pub fn ca_roots(&self) -> Vec<&str> {
        let mut out = vec![self.ca_cert.as_str()];
        if !self.ca_next.is_empty() {
            out.push(&self.ca_next);
        }
        out.extend(self.ca_trusted.iter().map(String::as_str));
        out
    }
}

/// 32 bytes of key material, in pages kept out of swap, core dumps and (with
/// `memfd_secret`) the kernel's direct map.
pub struct Material(SecretBuf);

impl Material {
    pub fn new(bytes: &[u8; 32]) -> Result<Material, String> {
        Ok(Material(SecretBuf::from_slice(bytes)?))
    }

    pub fn bytes(&self) -> &[u8; 32] {
        self.0.as_slice().try_into().expect("32 bytes")
    }

    pub fn is_locked(&self) -> bool {
        self.0.is_locked()
    }
}

#[derive(Default)]
pub struct State {
    pub meta: Meta,
    /// Software keys' material, by (key, version).
    pub materials: HashMap<(String, u32), Material>,
    /// Wraps per HSM key version since this process started: the token picks
    /// a random IV per call, so a version is rotated before 2³⁰ of them.
    pub hsm_wraps: HashMap<(String, u32), u64>,
}

/// A key id, an identity name: 1 to 128 of `A-Z a-z 0-9 . _ -`, starting
/// with a letter or digit. They go into secret names, token labels and audit
/// rows, so nothing else is taken.
pub fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
}

pub fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

pub const DAY_US: i64 = 86_400 * 1_000_000;

/// A vault no longer in use, and what is left to purge from it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredVault {
    pub vault: String,
    /// When the rekey deleted its secrets (µs).
    pub at_us: i64,
    pub secrets: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert!(valid_name("customer-1.db_key"));
        assert!(!valid_name(""));
        assert!(!valid_name("-x"));
        assert!(!valid_name("a/b"));
        assert!(!valid_name("a b"));
        assert!(!valid_name("ключ"));
        assert!(!valid_name(&"a".repeat(129)));
    }

    #[test]
    fn material_is_held() {
        let m = Material::new(&[7u8; 32]).unwrap();
        assert_eq!(m.bytes(), &[7u8; 32]);
    }

    #[test]
    fn grants_match_contexts() {
        assert!(context_matches("*", "anything"));
        assert!(context_matches("tenant-1:*", "tenant-1:db"));
        assert!(!context_matches("tenant-1:*", "tenant-2:db"));
        assert!(context_matches("exact", "exact"));
        assert!(!context_matches("exact", "exact2"));
        let mut m = Meta::default();
        m.grants.push(Grant { key: "k".into(), identity: "a".into(), op: "unwrap".into(), context: "t1:*".into() });
        assert!(m.allowed("k", "a", "unwrap", "t1:x"));
        assert!(!m.allowed("k", "a", "wrap", "t1:x"));
        assert!(!m.allowed("k", "a", "unwrap", "t2:x"));
        assert!(!m.allowed("k", "b", "unwrap", "t1:x"));
    }

    #[test]
    fn the_canonical_form_is_stable_and_sensitive() {
        let mut m = Meta { epoch: 3, vault: "v".into(), ..Default::default() };
        m.identities.insert("b".into(), Identity { name: "b".into(), created_at: 1, note: String::new() });
        m.identities.insert("a".into(), Identity { name: "a".into(), created_at: 1, note: String::new() });
        let one = m.canonical();
        let back: Meta = serde_json::from_slice(&one[16..]).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.canonical(), one);
        m.epoch = 4;
        assert_ne!(m.canonical(), one);
    }

    #[test]
    fn later_fields_leave_an_earlier_document_as_it_was() {
        // A document signed before rekeys and CA rollovers existed: the same
        // bytes come back, so its MAC still holds.
        let old = r#"{"epoch":2,"vault":"kms_vault","keys":{},"grants":[],"identities":{},"certs":{"ab":{"fingerprint":"ab","identity":"i","subject":"s","serial":"1","not_after":5,"issued_at":1,"revoked_at":0}},"tokens":{},"pending":{},"ca_cert":"00","recovery":{}}"#;
        let m: Meta = serde_json::from_str(old).unwrap();
        assert_eq!(std::str::from_utf8(&m.canonical()[16..]).unwrap(), old);
        assert_eq!((m.generation(), m.ca_key()), (1, "ca/key"));
        let mut n = m.clone();
        n.master_gen = 2;
        n.ca_next = "11".into();
        let text = String::from_utf8(n.canonical()).unwrap();
        assert!(text.contains("\"master_gen\":2") && text.contains("\"ca_next\":\"11\""));
        assert_eq!(n.ca_roots(), vec!["00", "11"]);
        assert_eq!(serde_json::from_str::<Meta>(&text[16..]).unwrap(), n);
    }
}
