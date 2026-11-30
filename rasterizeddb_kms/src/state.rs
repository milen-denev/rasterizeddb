//! What the service knows, in memory: the keys (their material in locked
//! pages), the grants, the identities and their credentials. The store is
//! the record; this is loaded from it at start and changed only after the
//! store took a change, by the admin operations, one at a time.

use std::collections::{BTreeMap, HashMap};

use rasterizeddb_enterprise::crypto::secure::SecretBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyState {
    Enabled,
    /// Every call refused (403); reversible.
    Disabled,
    /// Every call refused; the material is erased once `destroy_after` passes.
    PendingDestruction,
    /// The material is gone; the key's rows and its audit stay.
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

    pub fn parse(s: &str) -> Option<KeyState> {
        Some(match s {
            "enabled" => KeyState::Enabled,
            "disabled" => KeyState::Disabled,
            "pending_destruction" => KeyState::PendingDestruction,
            "destroyed" => KeyState::Destroyed,
            _ => return None,
        })
    }
}

/// 32 bytes of key material, in pages kept out of swap and core dumps.
pub struct Material(SecretBuf);

impl Material {
    pub fn new(bytes: &[u8; 32]) -> Result<Material, String> {
        Ok(Material(SecretBuf::from_slice(bytes)?))
    }

    pub fn bytes(&self) -> &[u8; 32] {
        self.0.as_slice().try_into().expect("32 bytes")
    }
}

pub struct Key {
    pub id: String,
    pub state: KeyState,
    /// The version a wrap uses.
    pub latest: u32,
    pub created_at: i64,
    /// Microseconds; 0 unless pending destruction.
    pub destroy_after: i64,
    pub description: String,
    /// Material by version: every version while the key is enabled or
    /// disabled, none once its destruction is scheduled.
    pub versions: BTreeMap<u32, Material>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Ops {
    pub wrap: bool,
    pub unwrap: bool,
}

#[derive(Debug, Clone)]
pub struct Identity {
    pub name: String,
    pub created_at: i64,
    pub note: String,
}

#[derive(Debug, Clone)]
pub struct Cert {
    pub fingerprint: String,
    pub identity: String,
    pub subject: String,
    pub serial: String,
    pub not_after: i64,
    pub issued_at: i64,
    pub revoked_at: i64,
}

#[derive(Debug, Clone)]
pub struct Token {
    pub id: String,
    pub identity: String,
    /// SHA-256 of the token, hex. The token itself is never kept.
    pub hash: String,
    pub issued_at: i64,
    pub revoked_at: i64,
}

#[derive(Default)]
pub struct State {
    pub keys: HashMap<String, Key>,
    /// (key, identity) → what it may do.
    pub grants: HashMap<(String, String), Ops>,
    pub identities: BTreeMap<String, Identity>,
    /// By fingerprint (SHA-256 of the certificate's DER, hex).
    pub certs: HashMap<String, Cert>,
    /// By the token's hash.
    pub tokens: HashMap<String, Token>,
}

/// A key id, an identity name: 1 to 128 of `A-Z a-z 0-9 . _ -`, starting
/// with a letter or digit. They go into secret names and audit rows, so
/// nothing else is taken.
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
        for s in [KeyState::Enabled, KeyState::Disabled, KeyState::PendingDestruction, KeyState::Destroyed] {
            assert_eq!(KeyState::parse(s.as_str()), Some(s));
        }
    }

    #[test]
    fn material_is_held() {
        let m = Material::new(&[7u8; 32]).unwrap();
        assert_eq!(m.bytes(), &[7u8; 32]);
    }
}
