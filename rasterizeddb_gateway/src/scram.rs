//! SCRAM-SHA-256 and SCRAM-SHA-256-PLUS, server side (RFC 5802, RFC 7677;
//! §4.9 G9).
//!
//! The gateway verifies a client's proof itself, against the role's
//! StoredKey and ServerKey fetched from the home shard (`rshard::AuthFetch`)
//! and cached. It never sees or holds a password. Channel binding is
//! `tls-server-end-point`, the SHA-256 of the certificate the gateway
//! presents, which works because the gateway terminates the client's TLS.

pub const MECHANISM: &str = "SCRAM-SHA-256";
pub const MECHANISM_PLUS: &str = "SCRAM-SHA-256-PLUS";

/// SHA-256, AWS-LC's.
pub fn sha256(b: &[u8]) -> [u8; 32] {
    aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, b).as_ref().try_into().expect("SHA-256 is 32 bytes")
}

/// HMAC-SHA-256, AWS-LC's.
pub fn hmac(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let k = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, key);
    aws_lc_rs::hmac::sign(&k, msg).as_ref().try_into().expect("HMAC-SHA-256 is 32 bytes")
}

/// Constant-time equality.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn b64_encode(b: &[u8]) -> String {
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for chunk in b.chunks(3) {
        let n = (chunk[0] as u32) << 16 | (*chunk.get(1).unwrap_or(&0) as u32) << 8 | *chunk.get(2).unwrap_or(&0) as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { B64[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { B64[n as usize & 63] as char } else { '=' });
    }
    out
}

pub fn b64_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.trim_end_matches('=');
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let mut acc = 0u32;
    let mut bits = 0u32;
    for c in s.bytes() {
        let v = B64.iter().position(|&x| x == c)? as u32;
        acc = acc << 6 | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// What the server knows about the role being authenticated.
pub struct Verifier {
    pub iterations: u32,
    pub salt: Vec<u8>,
    pub stored_key: [u8; 32],
    pub server_key: [u8; 32],
    /// False for an unknown role or one without a SCRAM verifier: the
    /// exchange runs to its end anyway and fails there, so a client cannot
    /// tell an unknown role from a wrong password.
    pub real: bool,
}

impl Verifier {
    /// A stand-in for an unknown role: a salt of the length and with the
    /// iterations the engine gives a real one, derived from the database, the
    /// role and `secret`. Of the database too, or one role tried in two
    /// databases tells which of them has it; and of a secret every gateway
    /// shares ([`salt_secret`]), or two gateways' answers tell the same.
    pub fn fake(database: &str, role: &str, secret: &[u8; 32]) -> Verifier {
        // A NUL cannot be in either name, so no two pairs read the same.
        let salt = hmac(secret, format!("{database}\0{role}").as_bytes())[..16].to_vec();
        Verifier { iterations: 4096, salt, stored_key: [0; 32], server_key: [0; 32], real: false }
    }
}

/// The secret of the stand-in salts, and whether it is one: `false` when only
/// the cluster's id was there to make it of, which shards and maps show.
///
/// It is made of `file`'s contents when the configuration names one, else of
/// the configuration API's token (`token_file`), which every gateway of a
/// cluster is given and no customer has, else of the cluster's id. All are the
/// same on every gateway and after a restart: a salt that changed with either
/// would mark the roles that do not exist.
pub fn salt_secret(file: Option<&str>, token_file: Option<&std::path::Path>, cluster_id: u128) -> Result<([u8; 32], bool), String> {
    const FOR: &[u8] = b"rasterizeddb gateway stand-in salt";
    if let Some(f) = file {
        let bytes = std::fs::read(f).map_err(|e| format!("login_salt_secret_file {f}: {e}"))?;
        let text = bytes.trim_ascii();
        if text.len() < 16 {
            return Err(format!("login_salt_secret_file {f}: at least 16 bytes are needed"));
        }
        return Ok((hmac(text, FOR), true));
    }
    if let Some(f) = token_file {
        let text = std::fs::read_to_string(f).map_err(|e| format!("api_token_file {}: {e}", f.display()))?;
        // As the API reads it. A salt is shown to anyone who asks, and a short
        // token could be guessed from one, so only a long one is used.
        let token = text.lines().next().unwrap_or("").trim();
        if token.len() >= 32 {
            let mut of = FOR.to_vec();
            of.extend_from_slice(&cluster_id.to_le_bytes());
            return Ok((hmac(token.as_bytes(), &of), true));
        }
    }
    Ok((hmac(&cluster_id.to_le_bytes(), FOR), false))
}

/// One exchange's state between its messages.
pub struct Exchange {
    client_first_bare: String,
    server_first: String,
    nonce: String,
    gs2_header: String,
    /// The channel binding the client asked for.
    plus: bool,
}

/// The first client message: `(mechanism, client-first-message)` as sent in
/// SASLInitialResponse, checked and answered. `cbind` is the end-point hash
/// when the connection is TLS.
pub fn server_first(
    mechanism: &str,
    client_first: &str,
    verifier: &Verifier,
    cbind: Option<&[u8; 32]>,
    server_nonce: &str,
) -> Result<(Exchange, String), String> {
    let plus = match mechanism {
        MECHANISM => false,
        MECHANISM_PLUS => true,
        m => return Err(format!("SASL mechanism {m:?} is not offered")),
    };
    // gs2-header: cbind-flag "," [authzid] ","
    let mut parts = client_first.splitn(3, ',');
    let flag = parts.next().ok_or("malformed SCRAM client-first-message")?;
    let authz = parts.next().ok_or("malformed SCRAM client-first-message")?;
    let bare = parts.next().ok_or("malformed SCRAM client-first-message")?;
    match (flag, plus) {
        ("n", false) => {}
        // The client could bind but thinks the server cannot: a downgrade
        // when the server offered -PLUS (RFC 5802 §6).
        ("y", false) if cbind.is_some() => return Err("SCRAM channel binding downgrade refused".into()),
        ("y", false) => {}
        (f, true) if f == "p=tls-server-end-point" && cbind.is_some() => {}
        (f, true) if f.starts_with("p=") => return Err(format!("SCRAM channel binding {:?} is not supported", &f[2..])),
        _ => return Err("SCRAM channel binding flag does not match the mechanism".into()),
    }
    if !authz.is_empty() {
        return Err("SCRAM authorization identity is not supported".into());
    }
    let cnonce = bare
        .split(',')
        .find_map(|a| a.strip_prefix("r="))
        .ok_or("SCRAM client-first-message has no nonce")?;
    if cnonce.is_empty() || !cnonce.bytes().all(|c| (0x21..=0x7e).contains(&c) && c != b',') {
        return Err("SCRAM client nonce is malformed".into());
    }
    let nonce = format!("{cnonce}{server_nonce}");
    let server_first = format!("r={nonce},s={},i={}", b64_encode(&verifier.salt), verifier.iterations);
    let ex = Exchange {
        client_first_bare: bare.to_string(),
        server_first: server_first.clone(),
        nonce,
        gs2_header: format!("{flag},{authz},"),
        plus,
    };
    Ok((ex, server_first))
}

/// The first client message of a native-protocol login (`docs/native-protocol.md`,
/// Login): channel binding is mandatory there and is always `tls-exporter`
/// (RFC 9266), the 32 bytes the connection's TLS exporter gives. The final
/// message is checked by [`server_final`] with those bytes.
pub fn server_first_exporter(client_first: &str, verifier: &Verifier, server_nonce: &str) -> Result<(Exchange, String), String> {
    let mut parts = client_first.splitn(3, ',');
    let flag = parts.next().ok_or("malformed SCRAM client-first-message")?;
    let authz = parts.next().ok_or("malformed SCRAM client-first-message")?;
    let bare = parts.next().ok_or("malformed SCRAM client-first-message")?;
    if flag != "p=tls-exporter" {
        return Err("a native login binds to its connection with tls-exporter (p=tls-exporter)".into());
    }
    if !authz.is_empty() {
        return Err("SCRAM authorization identity is not supported".into());
    }
    let cnonce = bare
        .split(',')
        .find_map(|a| a.strip_prefix("r="))
        .ok_or("SCRAM client-first-message has no nonce")?;
    if cnonce.is_empty() || !cnonce.bytes().all(|c| (0x21..=0x7e).contains(&c) && c != b',') {
        return Err("SCRAM client nonce is malformed".into());
    }
    let nonce = format!("{cnonce}{server_nonce}");
    let server_first = format!("r={nonce},s={},i={}", b64_encode(&verifier.salt), verifier.iterations);
    let ex = Exchange {
        client_first_bare: bare.to_string(),
        server_first: server_first.clone(),
        nonce,
        gs2_header: format!("{flag},{authz},"),
        plus: true,
    };
    Ok((ex, server_first))
}

/// The client's final message, verified: `Ok(server-final-message)` when the
/// proof is right.
pub fn server_final(ex: &Exchange, client_final: &str, verifier: &Verifier, cbind: Option<&[u8; 32]>) -> Result<String, String> {
    let (without_proof, proof) = client_final.rsplit_once(",p=").ok_or("SCRAM client-final-message has no proof")?;
    let mut channel = None;
    let mut nonce = None;
    for a in without_proof.split(',') {
        if let Some(v) = a.strip_prefix("c=") {
            channel = Some(v);
        } else if let Some(v) = a.strip_prefix("r=") {
            nonce = Some(v);
        }
    }
    if nonce != Some(ex.nonce.as_str()) {
        return Err("SCRAM nonce does not match".into());
    }
    let mut expected = ex.gs2_header.as_bytes().to_vec();
    if ex.plus {
        expected.extend_from_slice(cbind.ok_or("SCRAM channel binding without TLS")?);
    }
    let channel = b64_decode(channel.ok_or("SCRAM client-final-message has no channel binding")?).ok_or("bad base64")?;
    if !ct_eq(&channel, &expected) {
        return Err("SCRAM channel binding does not match".into());
    }
    let proof = b64_decode(proof).ok_or("bad base64 in SCRAM proof")?;
    if proof.len() != 32 {
        return Err("SCRAM proof has the wrong length".into());
    }
    let auth_message = format!("{},{},{}", ex.client_first_bare, ex.server_first, without_proof);
    let client_signature = hmac(&verifier.stored_key, auth_message.as_bytes());
    let mut client_key = [0u8; 32];
    for i in 0..32 {
        client_key[i] = proof[i] ^ client_signature[i];
    }
    let ok = ct_eq(&sha256(&client_key), &verifier.stored_key);
    if !ok || !verifier.real {
        return Err("password authentication failed".into());
    }
    let server_signature = hmac(&verifier.server_key, auth_message.as_bytes());
    Ok(format!("v={}", b64_encode(&server_signature)))
}

/// A fresh server nonce: 18 random bytes, base64.
pub fn nonce() -> String {
    b64_encode(&random_bytes::<18>())
}

/// Random bytes from AWS-LC's generator (seeded from the operating system on
/// every platform), for nonces and cancel keys.
pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    aws_lc_rs::rand::fill(&mut out).expect("AWS-LC's random generator failed");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stand_in_salt_is_the_databases_and_the_roles_own() {
        let (s, _) = salt_secret(None, None, 7).unwrap();
        let salt = |d: &str, r: &str| Verifier::fake(d, r, &s).salt;
        assert_ne!(salt("shop", "ana"), salt("other", "ana"), "one role in two databases");
        assert_ne!(salt("shop", "ana"), salt("shop", "bob"));
        assert_ne!(salt("ab", "c"), salt("a", "bc"));
        assert_eq!(salt("shop", "ana"), salt("shop", "ana"));
        let v = Verifier::fake("shop", "ana", &s);
        assert_eq!((v.salt.len(), v.iterations, v.real), (16, 4096, false), "as the engine makes them");
    }

    #[test]
    fn every_gateway_of_a_cluster_has_the_same_salt_secret() {
        let (by_id, secret) = salt_secret(None, None, 7).unwrap();
        assert!(!secret, "the cluster's id is no secret");
        assert_eq!(salt_secret(None, None, 7), Ok((by_id, false)));
        assert_ne!(salt_secret(None, None, 8), Ok((by_id, false)));
        let f = std::env::temp_dir().join(format!("rdb-gw-salt-{}", std::process::id()));
        std::fs::write(&f, "a secret of enough bytes\n").unwrap();
        let named = salt_secret(f.to_str(), None, 7).unwrap();
        assert!(named.1 && named.0 != by_id);
        assert_eq!(salt_secret(f.to_str(), None, 8), Ok(named), "the file's, whatever the cluster");
        std::fs::write(&f, "short").unwrap();
        assert!(salt_secret(f.to_str(), None, 7).is_err());
        std::fs::remove_file(&f).unwrap();
        assert!(salt_secret(f.to_str(), None, 7).is_err(), "a missing file is an error, not another salt");
    }

    #[test]
    fn without_a_file_the_apis_token_keys_the_salts() {
        let (by_id, _) = salt_secret(None, None, 7).unwrap();
        let f = std::env::temp_dir().join(format!("rdb-gw-salt-token-{}", std::process::id()));
        std::fs::write(&f, "0123456789abcdef0123456789abcdef\n").unwrap();
        let of_token = salt_secret(None, Some(f.as_path()), 7).unwrap();
        assert!(of_token.1 && of_token.0 != by_id);
        assert_eq!(salt_secret(None, Some(f.as_path()), 7), Ok(of_token), "on every gateway that has it");
        std::fs::write(&f, "a-token-of-16-ch\n").unwrap();
        assert_eq!(salt_secret(None, Some(f.as_path()), 7), Ok((by_id, false)), "too short to be shown in salts");
        std::fs::remove_file(&f).unwrap();
        assert!(salt_secret(None, Some(f.as_path()), 7).is_err());
    }
}
