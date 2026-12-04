//! The customer's approval of an operator action on a customer-controlled
//! database (docs/customer-keys.md §3): a signature, by a key whose public
//! half the customer registered with its tenant, over exactly that action.
//! ML-DSA-65 (FIPS 204, `mldsa65:<base64>`), which a quantum computer cannot
//! forge; Ed25519 (`ed25519:<base64>`) is still accepted for approvers
//! registered before.
//!
//! ```text
//! token   = "rdbapprove1." base64url(payload) "." base64url(signature)
//! payload = {"tenant":…,"action":…,"digest":hex(SHA-256 of the action's argument),
//!            "expires":unix seconds,"nonce":hex(16 random bytes)}
//! signed  = "rasterizeddb approval v1\n" || payload bytes
//! ```
//!
//! Actions: `reset-password` (the argument: the stored password, a SCRAM
//! verifier the customer computed, so the operator relays it without ever
//! knowing the password), `mode-managed` (none: the empty string), `rekey`
//! (the new key provider URI). A token is good for one action on one
//! tenant, for at most an hour, once: its nonce is spent where it is used
//! (the caller records it).

use aws_lc_rs::signature::{ED25519, ML_DSA_65, UnparsedPublicKey, VerificationAlgorithm};
use base64::Engine;

const PREFIX: &str = "rdbapprove1.";
const SIGNED_PREFIX: &[u8] = b"rasterizeddb approval v1\n";
/// The longest a token may be good for.
pub const MAX_LIFETIME_SECS: u64 = 3600;

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
}

/// SHA-256 of `argument`, hex: what a token's `digest` holds.
pub fn digest(argument: &str) -> String {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, argument.as_bytes());
    d.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// A registered approver's public key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Approver {
    MlDsa65(Vec<u8>),
    Ed25519([u8; 32]),
}

impl Approver {
    fn algorithm(&self) -> &'static dyn VerificationAlgorithm {
        match self {
            Approver::MlDsa65(_) => &ML_DSA_65,
            Approver::Ed25519(_) => &ED25519,
        }
    }

    fn bytes(&self) -> &[u8] {
        match self {
            Approver::MlDsa65(k) => k,
            Approver::Ed25519(k) => k,
        }
    }
}

/// An ML-DSA-65 public key's length.
const ML_DSA_65_KEY_LEN: usize = 1952;

/// Parses an approver as a tenant registers it: `mldsa65:<base64 of the
/// 1952-byte public key>`, or `ed25519:<base64 of the 32-byte public key>`.
pub fn parse_approver(approver: &str) -> Result<Approver, String> {
    let (kind, key) = approver
        .split_once(':')
        .filter(|(k, _)| matches!(*k, "mldsa65" | "ed25519"))
        .ok_or("an approver is `mldsa65:<base64 public key>` (or `ed25519:<base64 public key>`)")?;
    let raw = base64::engine::general_purpose::STANDARD
        .decode(key.trim())
        .or_else(|_| b64().decode(key.trim()))
        .map_err(|_| "the approver's key is not base64")?;
    if kind == "mldsa65" {
        if raw.len() != ML_DSA_65_KEY_LEN {
            return Err(format!("an ML-DSA-65 public key is {ML_DSA_65_KEY_LEN} bytes"));
        }
        return Ok(Approver::MlDsa65(raw));
    }
    raw.try_into().map(Approver::Ed25519).map_err(|_| "an Ed25519 public key is 32 bytes".to_string())
}

/// What a verified token approved: its nonce (to spend) and expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Approved {
    pub nonce: String,
    pub expires: u64,
}

/// Checks `token` approves `action` with `argument` on `tenant`, signed by
/// `approver`, now (`now`, unix seconds). The caller then spends the nonce.
pub fn verify(approver: &str, token: &str, tenant: &str, action: &str, argument: &str, now: u64) -> Result<Approved, String> {
    let public = parse_approver(approver)?;
    let rest = token.trim().strip_prefix(PREFIX).ok_or("not an approval token (rdbapprove1.…)")?;
    let (payload_b64, signature_b64) = rest.split_once('.').ok_or("a malformed approval token")?;
    let payload = b64().decode(payload_b64).map_err(|_| "a malformed approval token")?;
    let signature = b64().decode(signature_b64).map_err(|_| "a malformed approval token")?;
    let mut signed = SIGNED_PREFIX.to_vec();
    signed.extend_from_slice(&payload);
    UnparsedPublicKey::new(public.algorithm(), public.bytes())
        .verify(&signed, &signature)
        .map_err(|_| "the approval token is not signed by the tenant's approver".to_string())?;
    let v: serde_json::Value = serde_json::from_slice(&payload).map_err(|_| "a malformed approval token")?;
    let field = |name: &str| v.get(name).and_then(|f| f.as_str()).map(str::to_string);
    if field("tenant").as_deref() != Some(tenant) {
        return Err(format!("the approval token is for another tenant, not \"{tenant}\""));
    }
    if field("action").as_deref() != Some(action) {
        return Err(format!("the approval token approves another action, not {action}"));
    }
    if field("digest").as_deref() != Some(digest(argument).as_str()) {
        return Err(format!("the approval token approves {action} with another argument"));
    }
    let expires = v.get("expires").and_then(|e| e.as_u64()).ok_or("a malformed approval token")?;
    if expires <= now {
        return Err("the approval token has expired".to_string());
    }
    if expires > now + MAX_LIFETIME_SECS {
        return Err(format!("the approval token is good for more than {MAX_LIFETIME_SECS} seconds; ask for a shorter one"));
    }
    let nonce = field("nonce").filter(|n| n.len() >= 16 && n.len() <= 64 && n.bytes().all(|b| b.is_ascii_hexdigit()));
    let nonce = nonce.ok_or("the approval token has no nonce")?;
    Ok(Approved { nonce, expires })
}

/// The payload and the bytes to sign for a new token.
fn payload(tenant: &str, action: &str, argument: &str, expires: u64) -> Result<(String, Vec<u8>), String> {
    let mut nonce = [0u8; 16];
    super::fill_random(&mut nonce).map_err(|e| e.to_string())?;
    let payload = serde_json::json!({
        "tenant": tenant,
        "action": action,
        "digest": digest(argument),
        "expires": expires,
        "nonce": nonce.iter().map(|b| format!("{b:02x}")).collect::<String>(),
    })
    .to_string();
    let mut signed = SIGNED_PREFIX.to_vec();
    signed.extend_from_slice(payload.as_bytes());
    Ok((payload, signed))
}

fn token(payload: &str, signature: &[u8]) -> String {
    format!("{PREFIX}{}.{}", b64().encode(payload.as_bytes()), b64().encode(signature))
}

fn mldsa65_pair(seed: &[u8; 32]) -> Result<aws_lc_rs::signature::PqdsaKeyPair, String> {
    aws_lc_rs::signature::PqdsaKeyPair::from_seed(&aws_lc_rs::signature::ML_DSA_65_SIGNING, seed)
        .map_err(|_| "a bad ML-DSA-65 seed".to_string())
}

/// Makes a token: what the customer's tooling does with its private key
/// (`seed`, the 32-byte ML-DSA-65 seed, FIPS 204's ξ). Here for tests and
/// for the `rdb-approve` helper.
pub fn sign(seed: &[u8; 32], tenant: &str, action: &str, argument: &str, expires: u64) -> Result<String, String> {
    let pair = mldsa65_pair(seed)?;
    let (payload, signed) = payload(tenant, action, argument, expires)?;
    let mut signature = vec![0u8; aws_lc_rs::signature::ML_DSA_65_SIGNING.signature_len()];
    let n = pair.sign(&signed, &mut signature).map_err(|_| "ML-DSA-65 signing failed")?;
    Ok(token(&payload, &signature[..n]))
}

/// The approver string of the ML-DSA-65 key `seed` makes.
pub fn approver_of(seed: &[u8; 32]) -> Result<String, String> {
    use aws_lc_rs::signature::KeyPair;
    let pair = mldsa65_pair(seed)?;
    Ok(format!("mldsa65:{}", base64::engine::general_purpose::STANDARD.encode(pair.public_key().as_ref())))
}

/// [`sign`] with an Ed25519 key (`seed`, its 32-byte seed): for approvers
/// registered before ML-DSA.
pub fn sign_ed25519(seed: &[u8; 32], tenant: &str, action: &str, argument: &str, expires: u64) -> Result<String, String> {
    use aws_lc_rs::signature::Ed25519KeyPair;
    let pair = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| "a bad Ed25519 seed")?;
    let (payload, signed) = payload(tenant, action, argument, expires)?;
    Ok(token(&payload, pair.sign(&signed).as_ref()))
}

/// The approver string of the Ed25519 key `seed` makes.
pub fn approver_of_ed25519(seed: &[u8; 32]) -> Result<String, String> {
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
    let pair = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| "a bad Ed25519 seed")?;
    Ok(format!("ed25519:{}", base64::engine::general_purpose::STANDARD.encode(pair.public_key().as_ref())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tde_approval_binds_tenant_action_argument_and_time() {
        let seed = [7u8; 32];
        let approver = approver_of(&seed).unwrap();
        let now = 1_000_000;
        let token = sign(&seed, "acme", "reset-password", "SCRAM-SHA-256$x", now + 600).unwrap();
        let ok = verify(&approver, &token, "acme", "reset-password", "SCRAM-SHA-256$x", now).unwrap();
        assert!(ok.nonce.len() == 32 && ok.expires == now + 600);
        assert!(verify(&approver, &token, "other", "reset-password", "SCRAM-SHA-256$x", now).is_err());
        assert!(verify(&approver, &token, "acme", "mode-managed", "SCRAM-SHA-256$x", now).is_err());
        assert!(verify(&approver, &token, "acme", "reset-password", "SCRAM-SHA-256$y", now).is_err());
        assert!(verify(&approver, &token, "acme", "reset-password", "SCRAM-SHA-256$x", now + 601).is_err());
        let long = sign(&seed, "acme", "reset-password", "a", now + MAX_LIFETIME_SECS + 10).unwrap();
        assert!(verify(&approver, &long, "acme", "reset-password", "a", now).unwrap_err().contains("more than"));
        // Another key's signature, a flipped byte.
        let other = approver_of(&[8u8; 32]).unwrap();
        assert!(verify(&other, &token, "acme", "reset-password", "SCRAM-SHA-256$x", now).is_err());
        let mut bad = token.clone().into_bytes();
        let at = bad.len() - 3;
        bad[at] = if bad[at] == b'A' { b'B' } else { b'A' };
        assert!(verify(&approver, &String::from_utf8(bad).unwrap(), "acme", "reset-password", "SCRAM-SHA-256$x", now).is_err());
        assert!(parse_approver("rsa:abc").is_err());
        assert!(approver.starts_with("mldsa65:"));
    }

    #[test]
    fn tde_approval_still_takes_ed25519_approvers() {
        let seed = [9u8; 32];
        let approver = approver_of_ed25519(&seed).unwrap();
        let now = 1_000_000;
        let token = sign_ed25519(&seed, "acme", "rekey", "kms+https://k", now + 60).unwrap();
        assert!(verify(&approver, &token, "acme", "rekey", "kms+https://k", now).is_ok());
        // An ML-DSA approver does not take an Ed25519 token, nor the reverse.
        let pq = approver_of(&seed).unwrap();
        assert!(verify(&pq, &token, "acme", "rekey", "kms+https://k", now).is_err());
        let pq_token = sign(&seed, "acme", "rekey", "kms+https://k", now + 60).unwrap();
        assert!(verify(&approver, &pq_token, "acme", "rekey", "kms+https://k", now).is_err());
    }
}
