//! The service: what a wrap or an unwrap decides, and every admin operation.
//! Both write their audit row before they answer: no row, no answer.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::{Mutex, RwLock};
use zeroize::Zeroizing;

use crate::ca::Ca;
use crate::config::Config;
use crate::crypto;
use crate::state::{self, Cert, Identity, Key, KeyState, Material, Ops, State, Token, now_micros, valid_name};
use crate::store::{self, AuditRow, Store};

/// Who is calling, once the credential checked out.
#[derive(Debug, Clone)]
pub struct Principal {
    pub identity: String,
    /// `cert sha256:<fp> <subject>`, `token <id>`, or both joined by ` + `.
    pub credential: String,
}

/// What the client gets: 200, or a refusal (401/403/404), or a fault.
#[derive(Debug)]
pub enum Outcome {
    Ok(Vec<u8>),
    /// 400: a request that is not one.
    Malformed(&'static str),
    /// 401: no credential, or one that is not known.
    Unauthenticated(&'static str),
    /// 403: known, and refused.
    Denied(&'static str),
    /// 404: no such key (or no longer).
    NotFound(&'static str),
    /// 503: the service cannot answer now (the audit could not be written).
    Unavailable(&'static str),
}

impl Outcome {
    pub fn status(&self) -> u16 {
        match self {
            Outcome::Ok(_) => 200,
            Outcome::Malformed(_) => 400,
            Outcome::Unauthenticated(_) => 401,
            Outcome::Denied(_) => 403,
            Outcome::NotFound(_) => 404,
            Outcome::Unavailable(_) => 503,
        }
    }

    pub fn word(&self) -> &'static str {
        match self {
            Outcome::Ok(_) => "ok",
            Outcome::Malformed(w) | Outcome::Unauthenticated(w) | Outcome::Denied(w) | Outcome::NotFound(w) | Outcome::Unavailable(w) => w,
        }
    }
}

struct Chain {
    seq: i64,
    hash: String,
    /// The last append's outcome is unknown: read the head again first.
    stale: bool,
}

struct Bucket {
    tokens: f64,
    at: Instant,
}

pub struct Service {
    pub config: Config,
    pub store: Store,
    pub state: RwLock<State>,
    pub ca: Ca,
    chain: tokio::sync::Mutex<Chain>,
    /// One admin operation at a time.
    admin: tokio::sync::Mutex<()>,
    buckets: Mutex<HashMap<String, Bucket>>,
}

/// An audit row before it is numbered and chained.
#[derive(Default)]
pub struct Event<'a> {
    pub request_id: &'a str,
    pub identity: &'a str,
    pub credential: &'a str,
    pub peer: &'a str,
    pub key_id: &'a str,
    pub key_version: u32,
    pub context: &'a str,
    pub operation: &'a str,
    pub outcome: &'a str,
    pub detail: &'a str,
}

impl Service {
    pub async fn start(config: Config, store: Store) -> Result<Arc<Service>, String> {
        store.ensure_schema(&config.root_key, config.destroy_min_days, config.audit_retention_days).await?;
        let (state, ca) = store.load().await?;
        let ca = match ca {
            Some((der, key)) => Ca::open(der, &key)?,
            None => {
                let (ca, pkcs8) = Ca::create()?;
                store.put_ca(&ca.cert_der, &pkcs8).await?;
                log::info!("made the service's CA");
                ca
            }
        };
        let (seq, hash) = store.audit_head().await?;
        // The rows alone must still verify from the start of the chain.
        let service = Arc::new(Service {
            config,
            store,
            state: RwLock::new(state),
            ca,
            chain: tokio::sync::Mutex::new(Chain { seq, hash, stale: false }),
            admin: tokio::sync::Mutex::new(()),
            buckets: Mutex::new(HashMap::new()),
        });
        if let Some(dir) = &service.config.state_dir {
            let path = dir.join("ca.pem");
            let tmp = dir.join("ca.pem.tmp");
            std::fs::write(&tmp, service.ca.pem()).and_then(|()| std::fs::rename(&tmp, &path)).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        Ok(service)
    }

    /// Numbers, chains and writes one audit row. An error means it was not
    /// recorded (or may not have been), and the caller answers nothing.
    pub async fn audit(&self, e: Event<'_>) -> Result<i64, String> {
        let mut chain = self.chain.lock().await;
        if chain.stale {
            let (seq, hash) = self.store.audit_head().await?;
            chain.seq = seq;
            chain.hash = hash;
            chain.stale = false;
        }
        let mut row = AuditRow {
            seq: chain.seq + 1,
            at_us: now_micros(),
            request_id: e.request_id.to_string(),
            identity: e.identity.to_string(),
            credential: e.credential.to_string(),
            peer: e.peer.to_string(),
            key_id: e.key_id.to_string(),
            key_version: e.key_version as i64,
            context: e.context.to_string(),
            operation: e.operation.to_string(),
            outcome: e.outcome.to_string(),
            detail: e.detail.to_string(),
            prev_hash: chain.hash.clone(),
            hash: String::new(),
        };
        row.hash = row.compute_hash();
        match self.store.append_audit(&row).await {
            Ok(()) => {
                chain.seq = row.seq;
                chain.hash = row.hash;
                Ok(row.seq)
            }
            Err(err) => {
                chain.stale = true;
                Err(err)
            }
        }
    }

    /// Whether `who` may make one more request now (a token bucket each).
    pub fn admit(&self, who: &str) -> bool {
        let now = Instant::now();
        let mut buckets = self.buckets.lock();
        if buckets.len() > 100_000 {
            buckets.retain(|_, b| now.duration_since(b.at).as_secs() < 60);
        }
        let b = buckets.entry(who.to_string()).or_insert(Bucket { tokens: self.config.rate_burst, at: now });
        let refill = now.duration_since(b.at).as_secs_f64() * self.config.rate_per_sec;
        b.tokens = (b.tokens + refill).min(self.config.rate_burst);
        b.at = now;
        if b.tokens >= 1.0 {
            b.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// The identity a request's credentials name: a client certificate (its
    /// fingerprint must be one this service issued and has not revoked), a
    /// bearer token (by its hash), or both, which must name the same one.
    pub fn authenticate(&self, cert_der: Option<&[u8]>, bearer: Option<&str>) -> Result<Principal, Outcome> {
        let state = self.state.read();
        let now = now_micros();
        let from_cert = match cert_der {
            None => None,
            Some(der) => {
                let fp = crypto::sha256_hex(der);
                let Some(c) = state.certs.get(&fp) else { return Err(Outcome::Denied("certificate not registered")) };
                if c.revoked_at != 0 {
                    return Err(Outcome::Denied("certificate revoked"));
                }
                if c.not_after != 0 && now > c.not_after {
                    return Err(Outcome::Denied("certificate expired"));
                }
                Some((c.identity.clone(), format!("cert sha256:{} {}", c.fingerprint, c.subject)))
            }
        };
        let from_token = match bearer {
            None => None,
            Some(t) => {
                let Some(tok) = state.tokens.get(&crypto::sha256_hex(t.as_bytes())) else {
                    return Err(Outcome::Unauthenticated("unknown token"));
                };
                if tok.revoked_at != 0 {
                    return Err(Outcome::Unauthenticated("token revoked"));
                }
                Some((tok.identity.clone(), format!("token {}", tok.id)))
            }
        };
        match (from_cert, from_token) {
            (None, None) => Err(Outcome::Unauthenticated("no credential")),
            (Some((i, c)), None) | (None, Some((i, c))) => Ok(Principal { identity: i, credential: c }),
            (Some((a, ca)), Some((b, cb))) => {
                if a != b {
                    return Err(Outcome::Denied("the certificate and the token name different identities"));
                }
                Ok(Principal { identity: a, credential: format!("{ca} + {cb}") })
            }
        }
    }

    /// A wrap: the key's latest version, bound to `context`.
    pub fn wrap(&self, who: &Principal, key_id: &str, context: &str, plaintext: &[u8]) -> (Outcome, u32) {
        let state = self.state.read();
        let key = match usable(&state, who, key_id, |o| o.wrap) {
            Ok(k) => k,
            Err(o) => return (o, 0),
        };
        let Some(material) = key.versions.get(&key.latest) else { return (Outcome::Unavailable("material missing"), key.latest) };
        match crypto::wrap(material.bytes(), key_id, key.latest, context, plaintext) {
            Ok(c) => (Outcome::Ok(c), key.latest),
            Err(_) => (Outcome::Unavailable("encryption failed"), key.latest),
        }
    }

    /// An unwrap: by the version the ciphertext names.
    pub fn unwrap(&self, who: &Principal, key_id: &str, context: &str, ciphertext: &[u8]) -> (Outcome, u32, Option<Zeroizing<Vec<u8>>>) {
        let state = self.state.read();
        let key = match usable(&state, who, key_id, |o| o.unwrap) {
            Ok(k) => k,
            Err(o) => return (o, 0, None),
        };
        let Some(version) = crypto::version_of(ciphertext) else { return (Outcome::Denied("not a ciphertext of this service"), 0, None) };
        let Some(material) = key.versions.get(&version) else { return (Outcome::Denied("no such key version"), version, None) };
        match crypto::unwrap(material.bytes(), key_id, context, ciphertext) {
            Some(plain) => (Outcome::Ok(Vec::new()), version, Some(plain)),
            None => (Outcome::Denied("the ciphertext does not authenticate under this key and context"), version, None),
        }
    }

    // ---- admin --------------------------------------------------------------

    /// Runs one admin operation for `admin` (`uid=<n>`), audited whatever its
    /// outcome.
    pub async fn admin(&self, admin: &str, op: &str, args: &serde_json::Value) -> Result<serde_json::Value, String> {
        let _one = self.admin.lock().await;
        let request_id = crypto::random_hex(16);
        let arg = |name: &str| args.get(name).and_then(|v| v.as_str()).unwrap_or("").to_string();
        let key_id = arg("key");
        let result = self.admin_op(op, args).await;
        let (outcome, detail) = match &result {
            Ok((_, d)) => ("ok", d.clone()),
            Err(e) => ("error", e.clone()),
        };
        let version = self.state.read().keys.get(&key_id).map_or(0, |k| k.latest);
        // A read of the audit log is recorded too: who looked.
        self.audit(Event {
            request_id: &request_id,
            identity: admin,
            credential: "admin socket",
            peer: "local",
            key_id: &key_id,
            key_version: version,
            context: "",
            operation: &format!("admin.{op}"),
            outcome,
            detail: &detail,
        })
        .await
        .map_err(|e| format!("the audit could not be written ({e}); the operation's result is withheld"))?;
        log::info!("request_id={request_id} identity={admin} op=admin.{op} key={key_id} outcome={outcome}");
        result.map(|(v, _)| v)
    }

    /// The operation, and a short line for its audit row (no secret ever).
    async fn admin_op(&self, op: &str, args: &serde_json::Value) -> Result<(serde_json::Value, String), String> {
        use serde_json::json;
        let arg = |name: &str| args.get(name).and_then(|v| v.as_str()).map(str::to_string);
        let need = |name: &str| arg(name).ok_or_else(|| format!("{op} needs {name}"));
        let now = now_micros();
        match op {
            "key.create" => {
                let id = need("key")?;
                if !valid_name(&id) {
                    return Err("a key id is 1 to 128 of A-Z a-z 0-9 . _ - (starting with a letter or digit)".to_string());
                }
                if self.state.read().keys.contains_key(&id) {
                    return Err(format!("key {id} exists"));
                }
                let material = new_material()?;
                self.store.put_material(&id, 1, &material).await?;
                let key = Key {
                    id: id.clone(),
                    state: KeyState::Enabled,
                    latest: 1,
                    created_at: now,
                    destroy_after: 0,
                    description: arg("description").unwrap_or_default(),
                    versions: [(1, Material::new(&material)?)].into_iter().collect(),
                };
                self.store.insert_key(&key).await?;
                self.state.write().keys.insert(id.clone(), key);
                Ok((json!({ "key": id, "version": 1 }), "created v1".to_string()))
            }
            "key.list" => {
                let state = self.state.read();
                let mut keys: Vec<_> = state
                    .keys
                    .values()
                    .map(|k| {
                        json!({
                            "key": k.id, "state": k.state.as_str(), "latest_version": k.latest, "created_at_us": k.created_at,
                            "destroy_after_us": k.destroy_after, "description": k.description,
                        })
                    })
                    .collect();
                keys.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
                Ok((json!(keys), format!("{} key(s)", keys.len())))
            }
            "key.rotate" => {
                let id = need("key")?;
                let latest = {
                    let s = self.state.read();
                    let k = s.keys.get(&id).ok_or_else(|| format!("no key {id}"))?;
                    if !matches!(k.state, KeyState::Enabled | KeyState::Disabled) {
                        return Err(format!("key {id} is {}", k.state.as_str()));
                    }
                    k.latest
                };
                let v = latest + 1;
                let material = new_material()?;
                self.store.put_material(&id, v, &material).await?;
                let (st, da) = {
                    let s = self.state.read();
                    let k = &s.keys[&id];
                    (k.state, k.destroy_after)
                };
                self.store.update_key(&id, st, v, da).await?;
                let m = Material::new(&material)?;
                let mut s = self.state.write();
                let k = s.keys.get_mut(&id).expect("checked");
                k.versions.insert(v, m);
                k.latest = v;
                Ok((json!({ "key": id, "version": v }), format!("rotated to v{v}")))
            }
            "key.disable" | "key.enable" => {
                let id = need("key")?;
                let (from, to) = if op == "key.disable" { (KeyState::Enabled, KeyState::Disabled) } else { (KeyState::Disabled, KeyState::Enabled) };
                let latest = {
                    let s = self.state.read();
                    let k = s.keys.get(&id).ok_or_else(|| format!("no key {id}"))?;
                    if k.state != from {
                        return Err(format!("key {id} is {}", k.state.as_str()));
                    }
                    k.latest
                };
                self.store.update_key(&id, to, latest, 0).await?;
                self.state.write().keys.get_mut(&id).expect("checked").state = to;
                Ok((json!({ "key": id, "state": to.as_str() }), to.as_str().to_string()))
            }
            "key.schedule-destroy" => {
                let id = need("key")?;
                let days = args.get("days").and_then(|v| v.as_u64()).unwrap_or(self.config.destroy_min_days as u64);
                if days < self.config.destroy_min_days as u64 {
                    return Err(format!("the waiting period is at least {} days", self.config.destroy_min_days));
                }
                let latest = {
                    let s = self.state.read();
                    let k = s.keys.get(&id).ok_or_else(|| format!("no key {id}"))?;
                    if !matches!(k.state, KeyState::Enabled | KeyState::Disabled) {
                        return Err(format!("key {id} is {}", k.state.as_str()));
                    }
                    k.latest
                };
                let after = now + (days as i64) * 86_400 * 1_000_000;
                // The state first: from here no call is answered, and a
                // crash before the vault step leaves a key that refuses
                // everything and is finished by the next sweep.
                self.store.update_key(&id, KeyState::PendingDestruction, latest, after).await?;
                {
                    let mut s = self.state.write();
                    let k = s.keys.get_mut(&id).expect("checked");
                    k.state = KeyState::PendingDestruction;
                    k.destroy_after = after;
                    k.versions.clear();
                }
                self.store.secrets_verb("DELETE", &id, latest).await?;
                Ok((json!({ "key": id, "state": "pending_destruction", "destroy_after_us": after }), format!("destruction after {days} days")))
            }
            "key.cancel-destroy" => {
                let id = need("key")?;
                let latest = {
                    let s = self.state.read();
                    let k = s.keys.get(&id).ok_or_else(|| format!("no key {id}"))?;
                    if k.state != KeyState::PendingDestruction {
                        return Err(format!("key {id} is {}", k.state.as_str()));
                    }
                    k.latest
                };
                self.store.secrets_verb("RECOVER", &id, latest).await?;
                let mut versions = std::collections::BTreeMap::new();
                for v in 1..=latest {
                    versions.insert(v, self.store.get_material(&id, v).await?);
                }
                // Back as disabled, for an admin to enable on purpose.
                self.store.update_key(&id, KeyState::Disabled, latest, 0).await?;
                let mut s = self.state.write();
                let k = s.keys.get_mut(&id).expect("checked");
                k.state = KeyState::Disabled;
                k.destroy_after = 0;
                k.versions = versions;
                Ok((json!({ "key": id, "state": "disabled" }), "destruction cancelled; disabled".to_string()))
            }
            "grant" | "revoke" => {
                let id = need("key")?;
                let who = need("identity")?;
                let ops = store::ops_named(&arg("ops").unwrap_or_else(|| "both".to_string()))?;
                {
                    let s = self.state.read();
                    if !s.keys.contains_key(&id) {
                        return Err(format!("no key {id}"));
                    }
                    if !s.identities.contains_key(&who) {
                        return Err(format!("no identity {who}"));
                    }
                }
                let have = self.state.read().grants.get(&(id.clone(), who.clone())).copied().unwrap_or_default();
                for (name, wanted, held) in [("wrap", ops.wrap, have.wrap), ("unwrap", ops.unwrap, have.unwrap)] {
                    if !wanted {
                        continue;
                    }
                    if op == "grant" && !held {
                        self.store.add_grant(&id, &who, name).await?;
                    } else if op == "revoke" && held {
                        self.store.remove_grant(&id, &who, name).await?;
                    }
                }
                let mut s = self.state.write();
                let e = s.grants.entry((id.clone(), who.clone())).or_default();
                if op == "grant" {
                    e.wrap |= ops.wrap;
                    e.unwrap |= ops.unwrap;
                } else {
                    e.wrap &= !ops.wrap;
                    e.unwrap &= !ops.unwrap;
                }
                let now_ops = *e;
                if now_ops == Ops::default() {
                    s.grants.remove(&(id.clone(), who.clone()));
                }
                Ok((
                    json!({ "key": id, "identity": who, "wrap": now_ops.wrap, "unwrap": now_ops.unwrap }),
                    format!("{who}: wrap={} unwrap={}", now_ops.wrap, now_ops.unwrap),
                ))
            }
            "grant.list" => {
                let s = self.state.read();
                let key = arg("key");
                let mut out: Vec<_> = s
                    .grants
                    .iter()
                    .filter(|((k, _), _)| key.as_ref().is_none_or(|w| w == k))
                    .map(|((k, i), o)| json!({ "key": k, "identity": i, "wrap": o.wrap, "unwrap": o.unwrap }))
                    .collect();
                out.sort_by_key(|v| v.to_string());
                Ok((json!(out), format!("{} grant(s)", out.len())))
            }
            "identity.create" => {
                let name = need("identity")?;
                if !valid_name(&name) {
                    return Err("an identity is 1 to 128 of A-Z a-z 0-9 . _ - (starting with a letter or digit)".to_string());
                }
                if self.state.read().identities.contains_key(&name) {
                    return Err(format!("identity {name} exists"));
                }
                let i = Identity { name: name.clone(), created_at: now, note: arg("note").unwrap_or_default() };
                self.store.insert_identity(&i).await?;
                self.state.write().identities.insert(name.clone(), i);
                Ok((json!({ "identity": name }), "created".to_string()))
            }
            "identity.list" => {
                let s = self.state.read();
                let out: Vec<_> = s
                    .identities
                    .values()
                    .map(|i| {
                        let certs: Vec<_> = s
                            .certs
                            .values()
                            .filter(|c| c.identity == i.name)
                            .map(|c| json!({ "fingerprint": c.fingerprint, "subject": c.subject, "serial": c.serial, "not_after_us": c.not_after, "revoked_at_us": c.revoked_at }))
                            .collect();
                        let tokens: Vec<_> = s
                            .tokens
                            .values()
                            .filter(|t| t.identity == i.name)
                            .map(|t| json!({ "token_id": t.id, "issued_at_us": t.issued_at, "revoked_at_us": t.revoked_at }))
                            .collect();
                        json!({ "identity": i.name, "created_at_us": i.created_at, "note": i.note, "certificates": certs, "tokens": tokens })
                    })
                    .collect();
                Ok((json!(out), format!("{} identit(ies)", out.len())))
            }
            "cert.issue" => {
                let who = need("identity")?;
                let csr = need("csr")?;
                if !self.state.read().identities.contains_key(&who) {
                    return Err(format!("no identity {who}"));
                }
                let days = args.get("days").and_then(|v| v.as_u64()).map_or(self.config.client_cert_days, |d| d.clamp(1, 3650) as u32);
                let issued = self.ca.issue_client(&csr, &who, days)?;
                let c = Cert {
                    fingerprint: issued.fingerprint.clone(),
                    identity: who.clone(),
                    subject: issued.subject.clone(),
                    serial: issued.serial.clone(),
                    not_after: issued.not_after,
                    issued_at: now,
                    revoked_at: 0,
                };
                self.store.insert_cert(&c).await?;
                self.state.write().certs.insert(c.fingerprint.clone(), c);
                Ok((
                    json!({ "identity": who, "fingerprint": issued.fingerprint, "serial": issued.serial, "certificate": issued.pem, "ca": self.ca.pem() }),
                    format!("certificate sha256:{} serial {}", issued.fingerprint, issued.serial),
                ))
            }
            "cert.revoke" => {
                let fp = need("fingerprint")?.trim_start_matches("sha256:").to_ascii_lowercase();
                {
                    let s = self.state.read();
                    let c = s.certs.get(&fp).ok_or_else(|| format!("no certificate sha256:{fp}"))?;
                    if c.revoked_at != 0 {
                        return Err("already revoked".to_string());
                    }
                }
                self.store.revoke_cert(&fp, now).await?;
                self.state.write().certs.get_mut(&fp).expect("checked").revoked_at = now;
                Ok((json!({ "fingerprint": fp, "revoked_at_us": now }), format!("revoked sha256:{fp}")))
            }
            "token.issue" => {
                let who = need("identity")?;
                if !self.state.read().identities.contains_key(&who) {
                    return Err(format!("no identity {who}"));
                }
                let mut raw = Zeroizing::new([0u8; 32]);
                rasterizeddb_enterprise::crypto::fill_random(&mut raw[..])?;
                let token = Zeroizing::new(format!("rdbkms_{}", crypto::hex(&raw[..])));
                let t = Token { id: crypto::random_hex(8), identity: who.clone(), hash: crypto::sha256_hex(token.as_bytes()), issued_at: now, revoked_at: 0 };
                self.store.insert_token(&t).await?;
                let id = t.id.clone();
                self.state.write().tokens.insert(t.hash.clone(), t);
                // Shown once, here; only its hash is kept.
                Ok((json!({ "identity": who, "token_id": id, "token": token.as_str() }), format!("token {id}")))
            }
            "token.revoke" => {
                let id = need("token_id")?;
                let hash = {
                    let s = self.state.read();
                    let t = s.tokens.values().find(|t| t.id == id).ok_or_else(|| format!("no token {id}"))?;
                    if t.revoked_at != 0 {
                        return Err("already revoked".to_string());
                    }
                    t.hash.clone()
                };
                self.store.revoke_token(&id, now).await?;
                self.state.write().tokens.get_mut(&hash).expect("checked").revoked_at = now;
                Ok((json!({ "token_id": id, "revoked_at_us": now }), format!("revoked token {id}")))
            }
            "audit.read" => {
                let after = args.get("after_seq").and_then(|v| v.as_i64()).unwrap_or(0);
                let limit = args.get("limit").and_then(|v| v.as_i64()).unwrap_or(1000).clamp(1, 100_000);
                let rows = self.store.read_audit(after, limit, arg("key").as_deref()).await?;
                Ok((json!(rows), format!("{} row(s) after {after}", rows.len())))
            }
            "audit.verify" => {
                let mut after = 0i64;
                let mut prev = store::GENESIS.to_string();
                let mut n = 0usize;
                loop {
                    let rows = self.store.read_audit(after, 10_000, None).await?;
                    if rows.is_empty() {
                        break;
                    }
                    store::verify_chain(&rows, after, prev)?;
                    n += rows.len();
                    let last = rows.last().expect("not empty");
                    after = last.seq;
                    prev = last.hash.clone();
                }
                let ledger = self.store.verify_ledger().await?;
                Ok((json!({ "rows": n, "head_seq": after, "head_hash": prev, "chain": "verified", "ledger": ledger }), format!("{n} rows verified")))
            }
            "root.rotate" => {
                let uri = need("uri")?;
                crate::config::check_root(&uri)?;
                let lines = self.store.rotate_root(&uri).await?;
                let scheme = uri.split(':').next().unwrap_or("").to_string();
                Ok((json!({ "result": lines }), format!("root key rotated to a {scheme} provider")))
            }
            "ca.show" => Ok((json!({ "certificate": self.ca.pem() }), "shown".to_string())),
            _ => Err(format!("unknown admin operation '{op}'")),
        }
    }

    /// Erases the material of every key whose waiting period is over.
    pub async fn sweep(&self) {
        let _one = self.admin.lock().await;
        let now = now_micros();
        let due: Vec<(String, u32)> = self
            .state
            .read()
            .keys
            .values()
            .filter(|k| k.state == KeyState::PendingDestruction && k.destroy_after <= now)
            .map(|k| (k.id.clone(), k.latest))
            .collect();
        for (id, latest) in due {
            let result = async {
                self.store.secrets_verb("DELETE", &id, latest).await?;
                self.store.secrets_verb("PURGE", &id, latest).await?;
                self.store.update_key(&id, KeyState::Destroyed, latest, 0).await
            }
            .await;
            let (outcome, detail) = match &result {
                Ok(()) => ("ok", format!("{latest} version(s) erased")),
                Err(e) => ("error", e.clone()),
            };
            if result.is_ok() {
                if let Some(k) = self.state.write().keys.get_mut(&id) {
                    k.state = KeyState::Destroyed;
                    k.versions.clear();
                }
            }
            let rid = crypto::random_hex(16);
            if let Err(e) = self
                .audit(Event {
                    request_id: &rid,
                    identity: "service",
                    credential: "sweep",
                    peer: "local",
                    key_id: &id,
                    key_version: latest,
                    operation: "destroy",
                    outcome,
                    detail: &detail,
                    ..Default::default()
                })
                .await
            {
                log::error!("the audit of key {id}'s destruction could not be written: {e}");
            }
            log::info!("request_id={rid} identity=service op=destroy key={id} outcome={outcome} detail={detail}");
        }
    }
}

fn new_material() -> Result<[u8; 32], String> {
    let mut m = [0u8; 32];
    rasterizeddb_enterprise::crypto::fill_random(&mut m)?;
    Ok(m)
}

/// The key `key_id` if `who` may use it as `allowed` says, or the refusal.
fn usable<'s>(state: &'s State, who: &Principal, key_id: &str, allowed: impl Fn(&Ops) -> bool) -> Result<&'s Key, Outcome> {
    if !state::valid_name(key_id) {
        return Err(Outcome::Malformed("not a key id"));
    }
    let Some(key) = state.keys.get(key_id) else { return Err(Outcome::NotFound("no such key")) };
    if !state.grants.get(&(key_id.to_string(), who.identity.clone())).is_some_and(allowed) {
        return Err(Outcome::Denied("not granted"));
    }
    match key.state {
        KeyState::Enabled => Ok(key),
        KeyState::Disabled => Err(Outcome::Denied("key disabled")),
        KeyState::PendingDestruction => Err(Outcome::Denied("key scheduled for destruction")),
        KeyState::Destroyed => Err(Outcome::NotFound("key destroyed")),
    }
}
