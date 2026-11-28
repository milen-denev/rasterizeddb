//! The customer's approval of an operator action on a customer-controlled
//! database (docs/customer-keys.md §3): an Ed25519 signature, by a key whose
//! public half the customer registered with its tenant, over exactly that
//! action.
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

use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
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

/// Parses an approver as a tenant registers it: `ed25519:<base64 of the
/// 32-byte public key>`.
pub fn parse_approver(approver: &str) -> Result<[u8; 32], String> {
    let key = approver
        .strip_prefix("ed25519:")
        .ok_or("an approver is `ed25519:<base64 public key>`")?;
    let raw = base64::engine::general_purpose::STANDARD
        .decode(key.trim())
        .or_else(|_| b64().decode(key.trim()))
        .map_err(|_| "the approver's key is not base64")?;
    raw.try_into().map_err(|_| "an Ed25519 public key is 32 bytes".to_string())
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
    UnparsedPublicKey::new(&ED25519, &public)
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

/// Makes a token: what the customer's tooling does with its private key
/// (`seed`, the 32-byte Ed25519 seed). Here for tests and for the
/// `rdb-approve` helper.
pub fn sign(seed: &[u8; 32], tenant: &str, action: &str, argument: &str, expires: u64) -> Result<String, String> {
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
    let pair = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| "a bad Ed25519 seed")?;
    let _ = pair.public_key();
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
    let signature = pair.sign(&signed);
    Ok(format!("{PREFIX}{}.{}", b64().encode(payload.as_bytes()), b64().encode(signature.as_ref())))
}

/// The approver string of the key `seed` makes.
pub fn approver_of(seed: &[u8; 32]) -> Result<String, String> {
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
    }
}
