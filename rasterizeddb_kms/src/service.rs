//! The service: what a wrap or an unwrap decides, and every admin operation.
//! Both write their audit row before they answer: no row, no answer.
//!
//! Beyond the first release:
//!
//! - **The master key** ([`crate::master`]) seals what goes into the store
//!   and signs the metadata, the audit rows and the lease.
//! - **Metadata** is one signed document per change ([`crate::state`]):
//!   loaded only when its MAC holds and its epoch is not older than the
//!   audit chain (or this host's high-water mark) says it reached.
//! - **Dual control**: with `admin_quorum` above 1, the operations that hand
//!   out access or destroy (grants, certificates, tokens, enabling a key,
//!   scheduling or cancelling a destruction, moving the root or master key,
//!   a forced promotion) wait as pending requests until that many distinct
//!   administrators approved.
//! - **Durability**: with `key_durability backup`, a new key or version is
//!   used only after a snapshot of the store (`BACKUP DATABASE`) has put it off the host; a failed barrier
//!   undoes the change.
//! - **Escrow**: with `escrow_key`, the master key is also wrapped to an
//!   offline public key, and each software key version gets a recovery copy.
//! - **HSM keys**: `key create --backend hsm` makes keys inside the master
//!   key's PKCS#11 token; they never leave it.
//! - **One active node**: the lease row in the store, renewed every third of
//!   `lease_secs`; a node that loses it stops answering. A standby node
//!   (`role standby`) answers nothing until `admin promote`. A node answers
//!   only until the moment its last renewal runs out, by its own clock: it
//!   does not wait for the next renewal to notice.
//! - **Expiry is not revocation.** An expired certificate or token is
//!   answered 503, not 401/403: a client that sees a refusal closes its
//!   database, and a lapsed credential is an operator's oversight, not a
//!   decision to take the key away. Credentials near their end are reported
//!   (`admin expiring`, `admin status`, the log, the metrics, and a header
//!   on every answer that the client turns into a warning).
//! - **A new master key** (`admin master-rekey`): everything sealed again
//!   under a new generation, the earlier audit keys kept so old rows verify.
//! - **A new CA** (`admin ca prepare`, `activate`, `retire`): the next CA is
//!   published before it issues, and the earlier one stays trusted for the
//!   client certificates it signed until it is retired.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Instant;

use parking_lot::{Mutex, RwLock};
use rasterizeddb_enterprise::crypto::KeyProvider;
use serde_json::json;
use zeroize::Zeroizing;

use crate::ca::Ca;
use crate::config::{Config, Durability, MemoryLock, Role};
use crate::crypto;
use crate::harden::Posture;
use crate::master::Master;
use crate::metrics::Metrics;
use crate::state::{self, Backend, Cert, DAY_US, Grant, Identity, KeyMeta, KeyState, Material, Meta, Pending, State, Token, now_micros, valid_name};
use crate::store::{self, AuditRow, MasterRow, Store, secret_name};

/// Who is calling, once the credential checked out.
#[derive(Debug, Clone)]
pub struct Principal {
    pub identity: String,
    /// `cert sha256:<fp> <subject>`, `token <id>`, or both joined by ` + `.
    pub credential: String,
    /// When the first of the credentials used ends (microseconds; 0: never).
    pub expires_at: i64,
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
    /// 503: the credential is this service's, and past its end. Not a
    /// refusal: the client keeps its database open and says why.
    Expired(&'static str),
}

impl Outcome {
    pub fn status(&self) -> u16 {
        match self {
            Outcome::Ok(_) => 200,
            Outcome::Malformed(_) => 400,
            Outcome::Unauthenticated(_) => 401,
            Outcome::Denied(_) => 403,
            Outcome::NotFound(_) => 404,
            Outcome::Unavailable(_) | Outcome::Expired(_) => 503,
        }
    }

    /// The audit's and the metrics' word for it.
    pub fn kind(&self) -> &'static str {
        match self {
            Outcome::Ok(_) => "ok",
            Outcome::Malformed(_) => "malformed",
            Outcome::Unauthenticated(_) => "unauthenticated",
            Outcome::Denied(_) => "denied",
            Outcome::NotFound(_) => "not found",
            Outcome::Unavailable(_) => "unavailable",
            Outcome::Expired(_) => "expired",
        }
    }

    pub fn word(&self) -> &'static str {
        match self {
            Outcome::Ok(_) => "ok",
            Outcome::Malformed(w)
            | Outcome::Unauthenticated(w)
            | Outcome::Denied(w)
            | Outcome::NotFound(w)
            | Outcome::Unavailable(w)
            | Outcome::Expired(w) => w,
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

/// An admin operation's effect beyond the metadata it changed.
#[derive(Default)]
struct Change {
    /// Write the next metadata version.
    commit: bool,
    /// A new key version: wait for a snapshot of the store before it is used.
    durable: bool,
    add: Vec<((String, u32), Material)>,
    /// Material to forget (destruction scheduled).
    forget: Option<String>,
    /// After the commit: DELETE this key's secrets (vault, key, latest).
    delete_secrets: Option<(String, String, u32)>,
    /// A rekey: the metadata is signed under this master key, which takes
    /// over once it is written.
    master: Option<Arc<Master>>,
    /// A rekey: the vault left behind, emptied after the commit.
    retire_vault: Option<String>,
    /// A CA rollover's switch: the CA that issues from now on.
    ca: Option<Ca>,
    /// The set of CAs changed: `ca.pem` and the TLS configuration follow.
    publish_ca: bool,
    /// After the commit: single secrets to erase (vault, name).
    purge: Vec<(String, String)>,
}

/// The operations that hand out access, destroy, or move the roots of trust:
/// with `admin_quorum` above 1 they wait for that many administrators.
pub const SENSITIVE: &[&str] =
    &[
        "grant", "cert.issue", "token.issue", "key.enable", "key.schedule-destroy", "key.cancel-destroy", "root.rotate", "master.rotate",
        "master.rekey", "ca.prepare", "ca.activate", "ca.retire", "promote",
    ];

/// What a standby node answers on its admin socket.
const STANDBY_OPS: &[&str] = &["status", "promote"];

/// HSM versions are rotated before this many wraps (the token's IV is random).
const HSM_WRAP_LIMIT: u64 = 1 << 30;

/// Microseconds on a clock that never goes back (the lease's deadline).
fn mono_micros() -> i64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_micros() as i64
}

pub struct Service {
    pub config: Config,
    pub store: Store,
    pub state: RwLock<State>,
    /// The master key in use: another after a rekey, or after a reload that
    /// found one made by another node.
    master_key: RwLock<Arc<Master>>,
    pub metrics: Metrics,
    /// The listener's TLS, once it exists: a CA change rebuilds it.
    tls: std::sync::OnceLock<Arc<crate::tls::Tls>>,
    provider: Box<dyn KeyProvider>,
    escrow: Option<rasterizeddb_enterprise::crypto::pqc::MlKemPublic>,
    ca: RwLock<Arc<Ca>>,
    pub posture: Posture,
    chain: tokio::sync::Mutex<Chain>,
    /// One admin operation at a time.
    admin: tokio::sync::Mutex<()>,
    buckets: Mutex<HashMap<String, Bucket>>,
    /// Serving: holds the lease (an active node), or not (standby).
    active: AtomicBool,
    /// Meant to serve: an active node from its start, a standby once
    /// promoted. Such a node keeps trying for the lease after it lapsed.
    wants_lease: AtomicBool,
    /// Key material was made at this start (the master key, the CA) and is
    /// not in a backup yet.
    fresh: AtomicBool,
    /// On [`mono_micros`]'s clock: the last renewal's start plus
    /// `lease_secs`. Past it this node answers nothing, whatever `active`
    /// says: another node may hold the lease from that moment.
    lease_until: AtomicI64,
    sweeps: AtomicU64,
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

/// Everything the store holds, read and checked.
struct Loaded {
    state: State,
    ca: Ca,
    seq: i64,
    hash: String,
    master: Arc<Master>,
}

fn new_material() -> Result<Zeroizing<[u8; 32]>, String> {
    let mut m = Zeroizing::new([0u8; 32]);
    rasterizeddb_enterprise::crypto::fill_random(&mut m[..])?;
    Ok(m)
}

fn arg(args: &serde_json::Value, name: &str) -> Option<String> {
    args.get(name).and_then(|v| v.as_str()).map(str::to_string)
}

impl Service {
    /// Opens the master key, loads and checks everything, and (an active
    /// node) takes the lease.
    pub async fn start(config: Config, store: Store, posture: Posture, accept_rollback: bool) -> Result<Arc<Service>, String> {
        let active_role = config.role == Role::Active;
        if active_role {
            store.ensure_schema(&config.root_key, config.destroy_min_days, config.audit_retention_days).await?;
        } else if !store.table_exists("kms_master").await? {
            return Err("standby: the store has no kms_master yet (is replication from the active node's store running?)".to_string());
        }
        let provider = rasterizeddb_enterprise::crypto::provider(&config.master_key).map_err(|e| format!("master_key: {e}"))?;
        let escrow = config.escrow_key.as_deref().map(crate::master::escrow).transpose()?;
        let mut made = false;
        if store.masters().await?.is_empty() {
            if store.load_meta().await?.is_some() {
                return Err("the store has key metadata but no master key record: refusing to make a new one over it".to_string());
            }
            if !active_role {
                return Err("standby: the store has no master key yet".to_string());
            }
            let master = Master::generate(1)?;
            let wrapped = provider.wrap(master.key()).map_err(|e| format!("master_key: {e}"))?;
            // Proven before it is recorded: a provider that wraps and cannot
            // unwrap would leave a store that never starts again.
            let back = provider.unwrap(&wrapped).map_err(|e| format!("master_key: a key it wrapped does not unwrap, nothing was made: {e}"))?;
            if *back != *master.key() {
                return Err("master_key: the provider does not give a key it wrapped back, nothing was made".to_string());
            }
            drop(back);
            let (escrowed, escrow_fp) = match &escrow {
                Some(e) => (e.wrap(master.key())?, e.fingerprint()),
                None => (Vec::new(), String::new()),
            };
            store
                .insert_master(&MasterRow { id: 1, wrapped, provider: provider.describe(), escrowed, escrow_fp, check_value: master.check_value() })
                .await?;
            log::info!("made the master key under {}", provider.describe());
            made = true;
        }
        let service = Arc::new(Service {
            store,
            // Both replaced by what `load` reads, before anything uses them.
            master_key: RwLock::new(Arc::new(Master::generate(1)?)),
            ca: RwLock::new(Arc::new(Ca::create()?.0)),
            metrics: Metrics::default(),
            tls: std::sync::OnceLock::new(),
            provider,
            escrow,
            posture,
            chain: tokio::sync::Mutex::new(Chain { seq: 0, hash: store::GENESIS.to_string(), stale: true }),
            admin: tokio::sync::Mutex::new(()),
            buckets: Mutex::new(HashMap::new()),
            active: AtomicBool::new(false),
            wants_lease: AtomicBool::new(false),
            fresh: AtomicBool::new(made),
            lease_until: AtomicI64::new(0),
            sweeps: AtomicU64::new(0),
            state: RwLock::new(State::default()),
            config,
        });
        let loaded = service.load(accept_rollback).await?;
        service.install(loaded).await;
        service.publish_ca()?;
        if active_role {
            // The escrow: the master key wrapped to it, if it was not yet (or
            // to another).
            let master = service.master();
            if let Some(row) = service.store.master(master.generation).await? {
                match &service.escrow {
                    Some(e) if row.escrow_fp != e.fingerprint() => {
                        let escrowed = e.wrap(master.key())?;
                        service.store.update_master(&MasterRow { escrowed, escrow_fp: e.fingerprint(), ..row }).await?;
                        log::info!("the master key is now escrowed to {}", e.fingerprint());
                    }
                    None if !row.escrow_fp.is_empty() => {
                        log::warn!("the master key is escrowed to {} but escrow_key is not set: new key versions get no recovery copies", row.escrow_fp);
                    }
                    _ => {}
                }
            }
            service.take_lease(false).await?;
            service.wants_lease.store(true, Ordering::Release);
            if accept_rollback {
                // The accepted state becomes the newest: a version numbered
                // past every epoch the audit recorded, so the next start does
                // not refuse the same rollback again.
                let audited = service.store.audit_head(0).await?.2;
                let mut next = service.state.read().meta.clone();
                if (next.epoch as i64) <= audited {
                    next.epoch = audited as u64 + 1;
                    service.commit(next).await?;
                }
            }
            service.ensure_recovery_copies().await?;
            if accept_rollback {
                service.write_mark();
            }
        }
        Ok(service)
    }

    /// Reads everything from the store and checks it.
    async fn load(&self, accept_rollback: bool) -> Result<Loaded, String> {
        let active_role = self.config.role == Role::Active;
        // The master key: the generation the metadata names (the first, with
        // no metadata yet). The document is trusted only once its MAC holds
        // under that key, so naming another generation gains nothing.
        let raw = self.store.load_meta().await?;
        let generation = raw.as_ref().map_or(1, |(m, _, _)| m.generation());
        let rows = self.store.masters().await?;
        let row = rows.iter().find(|r| r.id == generation).ok_or_else(|| {
            format!("the key metadata is signed under master key generation {generation}, and the store has no record of it")
        })?;
        let mk = self.provider.unwrap(&row.wrapped).map_err(|e| format!("master_key: the master key does not unwrap ({e})"))?;
        let master = Master::new(&mk, generation)?;
        drop(mk);
        if !master.check_ok(&row.check_value) {
            return Err("master_key: the unwrapped key is not this store's master key".to_string());
        }
        let mut meta = match raw {
            Some((meta, canonical, mac)) => {
                if !master.meta_ok(&canonical, &mac) {
                    return Err(format!(
                        "the key metadata (epoch {}) is not signed by this service's master key: it was changed outside the service",
                        meta.epoch
                    ));
                }
                meta
            }
            None => Meta { epoch: 0, vault: store::VAULT.to_string(), ..Default::default() },
        };
        let master = Arc::new(master.with_retired(&meta.retired_audit_keys)?);
        // Other generations' records: a rekey that did not reach its commit
        // (a newer one) or one whose cleanup did not finish (an older one).
        if active_role {
            for r in rows.iter().filter(|r| r.id != generation) {
                log::warn!("master key record of generation {} is not the one in use ({generation}): removing it", r.id);
                if let Err(e) = self.store.delete_master(r.id).await {
                    log::warn!("it was not removed: {e}");
                }
            }
        }
        let mut secrets = self.store.secrets(&meta.vault).await?;
        // The CA, made once.
        let ca = if meta.ca_cert.is_empty() {
            if !active_role {
                return Err("standby: the store has no CA yet".to_string());
            }
            let (ca, pkcs8) = Ca::create()?;
            let sealed = master.seal("ca", "ca/key", &pkcs8)?;
            self.store.put_secret(&meta.vault, "ca/key", &sealed).await?;
            let mut next = meta.clone();
            next.epoch += 1;
            next.ca_cert = crypto::hex(&ca.cert_der);
            let mac = master.meta_mac(&next.canonical());
            self.store.save_meta(&next, &mac).await?;
            meta = next;
            log::info!("made the service's CA");
            self.fresh.store(true, Ordering::Release);
            ca
        } else {
            let der = crypto::unhex(&meta.ca_cert).ok_or("the CA certificate is not hex")?;
            let name = meta.ca_key().to_string();
            let sealed = secrets.remove(&name).ok_or("the CA's key is not in the vault")?;
            let pkcs8 = master.open("ca", &name, &sealed)?;
            Ca::open(der, &pkcs8)?
        };
        // Rollback: the metadata must be at least as new as the audit says.
        // The epoch a row records never goes back along the chain (checked
        // with the chain), so the head's is the newest.
        let (seq, hash, audited) = self.store.audit_head(self.head_hint().await).await?;
        if (meta.epoch as i64) < audited && !accept_rollback {
            return Err(format!(
                "the key metadata is at epoch {} but the audit records epoch {audited}: the store was rolled back or a \
                 version removed (after finding out why: as root, create the file accept-store-rollback in the state directory and start again; or serve --accept-store-rollback)",
                meta.epoch
            ));
        }
        let mut materials = HashMap::new();
        for k in meta.keys.values() {
            if k.backend != Backend::Software || !matches!(k.state, KeyState::Enabled | KeyState::Disabled) {
                continue;
            }
            for v in 1..=k.latest {
                let name = secret_name(&k.id, v);
                let sealed = secrets.remove(&name).ok_or_else(|| format!("key {} version {v}'s material is not in the vault", k.id))?;
                let plain = master.open("material", &name, &sealed)?;
                let arr: &[u8; 32] = plain.as_slice().try_into().map_err(|_| format!("key {} v{v}: not 32 bytes", k.id))?;
                let m = Material::new(arr)?;
                if self.config.memory_lock != MemoryLock::Off && !m.is_locked() {
                    return Err("key material could not be locked in memory (RLIMIT_MEMLOCK)".to_string());
                }
                materials.insert((k.id.clone(), v), m);
            }
        }
        // The chain's tail: links, hashes and signatures.
        if seq > 0 {
            let from = (seq - 1000).max(0);
            let rows = self.store.read_audit(from, 1000, None).await?;
            if let Some(first) = rows.first() {
                let ok = |h: &str, m: &str| master.audit_ok(h, m);
                store::verify_chain(&rows, first.seq - 1, first.prev_hash.clone(), 0, Some(&ok))
                    .map_err(|e| format!("the audit's last rows do not verify: {e}"))?;
            }
            if rows.last().map(|r| (r.seq, r.hash.as_str())) != Some((seq, hash.as_str())) {
                return Err("the audit's head changed while it was read: another node is writing to this store".to_string());
            }
        }
        if active_role && !accept_rollback {
            self.check_mark(&master, seq, meta.epoch).await?;
        }
        Ok(Loaded { state: State { meta, materials, hsm_wraps: HashMap::new() }, ca, seq, hash, master })
    }

    async fn install(&self, loaded: Loaded) {
        *self.master_key.write() = loaded.master;
        *self.state.write() = loaded.state;
        *self.ca.write() = Arc::new(loaded.ca);
        *self.chain.lock().await = Chain { seq: loaded.seq, hash: loaded.hash, stale: false };
        if self.tls.get().is_some() {
            if let Err(e) = self.publish_ca() {
                log::error!("{e}");
            }
        }
    }

    /// The master key in use.
    pub fn master(&self) -> Arc<Master> {
        self.master_key.read().clone()
    }

    /// Where to start looking for the audit's head: the head this process
    /// last saw, or the row this host's high-water mark names. Only a hint:
    /// what is found is verified.
    async fn head_hint(&self) -> i64 {
        let seen = self.chain.lock().await.seq;
        if seen > 0 {
            return seen;
        }
        self.mark_path()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|b| b.split(' ').next().and_then(|n| n.parse::<i64>().ok()))
            .unwrap_or(0)
    }

    /// Every CA certificate a client certificate may chain to (DER).
    pub fn trusted_cas(&self) -> Vec<Vec<u8>> {
        self.state.read().meta.ca_roots().iter().filter_map(|h| crypto::unhex(h)).collect()
    }

    /// The CA certificates callers must trust, as one PEM file: the issuing
    /// CA and, once prepared, the next.
    pub fn ca_bundle(&self) -> String {
        self.trusted_cas().iter().map(|der| crate::ca::pem_of("CERTIFICATE", der)).collect()
    }

    /// The listener's TLS, handed over once it is built.
    pub fn set_tls(&self, tls: Arc<crate::tls::Tls>) {
        let _ = self.tls.set(tls);
    }

    /// Writes `ca.pem` (in `state_dir`) and rebuilds the TLS configuration:
    /// at start, and whenever the set of CAs changes.
    fn publish_ca(&self) -> Result<(), String> {
        if let Some(dir) = &self.config.state_dir {
            let path = dir.join("ca.pem");
            let tmp = dir.join("ca.pem.tmp");
            std::fs::write(&tmp, self.ca_bundle()).and_then(|()| std::fs::rename(&tmp, &path)).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        if let Some(tls) = self.tls.get() {
            tls.refresh(&self.config, &self.ca(), &self.trusted_cas());
        }
        Ok(())
    }

    pub fn ca(&self) -> Arc<Ca> {
        self.ca.read().clone()
    }

    /// Serving: the lease is this node's, and its last renewal has not run
    /// out. Checked on every request, so a node cut off from its store stops
    /// at the moment another may take over, not at its next renewal.
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire) && mono_micros() < self.lease_until.load(Ordering::Acquire)
    }

    /// Seconds the lease still runs (0: not held).
    pub fn lease_remaining_secs(&self) -> i64 {
        if !self.active.load(Ordering::Acquire) {
            return 0;
        }
        ((self.lease_until.load(Ordering::Acquire) - mono_micros()) / 1_000_000).max(0)
    }

    // ---- the high-water mark ------------------------------------------------

    fn mark_path(&self) -> Option<std::path::PathBuf> {
        self.config.state_dir.as_ref().map(|d| d.join("high-water"))
    }

    /// Records, on this host, how far the audit and the metadata have come:
    /// a store put back to an earlier state is then refused at start.
    pub fn write_mark(&self) {
        let Some(path) = self.mark_path() else { return };
        let (seq, hash) = match self.chain.try_lock() {
            Ok(c) => (c.seq, c.hash.clone()),
            Err(_) => return,
        };
        let epoch = self.state.read().meta.epoch;
        let text = format!("{seq} {hash} {epoch}");
        let body = format!("{text}\n{}\n", self.master().mark_mac(&text));
        let tmp = path.with_extension("tmp");
        if let Err(e) = std::fs::write(&tmp, body).and_then(|()| std::fs::rename(&tmp, &path)) {
            log::warn!("{}: {e}", path.display());
        }
    }

    async fn check_mark(&self, master: &Master, seq: i64, epoch: u64) -> Result<(), String> {
        let Some(path) = self.mark_path() else { return Ok(()) };
        let Ok(body) = std::fs::read_to_string(&path) else { return Ok(()) };
        let mut lines = body.lines();
        let (text, mac) = (lines.next().unwrap_or(""), lines.next().unwrap_or(""));
        if !master.mark_ok(text, mac) {
            return Err(format!("{}: the high-water mark is not this service's (altered, or another store's)", path.display()));
        }
        let mut f = text.split(' ');
        let (Some(Ok(m_seq)), Some(m_hash), Some(Ok(m_epoch))) = (f.next().map(str::parse::<i64>), f.next(), f.next().map(str::parse::<u64>)) else {
            return Err(format!("{}: unreadable", path.display()));
        };
        let rolled = || {
            format!(
                "the store is behind this host's high-water mark (audit row {m_seq}, epoch {m_epoch}; the store has row {seq}, \
                 epoch {epoch}): it was rolled back (after finding out why: as root, create the file accept-store-rollback in the state directory and start again; or serve --accept-store-rollback)"
            )
        };
        if seq < m_seq || epoch < m_epoch {
            return Err(rolled());
        }
        if m_seq > 0 && self.store.audit_hash_at(m_seq).await?.as_deref() != Some(m_hash) {
            return Err(format!("audit row {m_seq} is not the row this host recorded: the audit was rewritten"));
        }
        Ok(())
    }

    // ---- the lease ----------------------------------------------------------

    /// Takes (or renews) the lease. `force` takes it from another node: only
    /// after that node is known to be down or fenced.
    pub async fn take_lease(&self, force: bool) -> Result<(), String> {
        let now = now_micros();
        let until = now + self.config.lease_secs as i64 * 1_000_000;
        let node = &self.config.node_name;
        let master = self.master();
        let mac = master.lease_mac(&store::Lease::text(node, until));
        // This node's own deadline counts from before the store is asked:
        // never later than the one the store recorded.
        let started = mono_micros();
        if self.store.take_lease(node, until, &mac, now, force).await? {
            self.lease_until.store(started + self.config.lease_secs as i64 * 1_000_000, Ordering::Release);
            if !self.active.swap(true, Ordering::AcqRel) {
                log::info!("node {node} holds the lease: serving");
            }
            return Ok(());
        }
        let lease = self.store.lease().await?;
        let signed = lease.holder.is_empty() || master.lease_ok(&store::Lease::text(&lease.holder, lease.expires_at), &lease.mac);
        Err(format!(
            "the lease is held by node '{}' for {} more second(s){}: another node is active (role standby here, or promote \
             --force once that node is fenced)",
            lease.holder,
            ((lease.expires_at - now) / 1_000_000).max(0),
            if signed { "" } else { " (and its record is not signed by this service: altered?)" }
        ))
    }

    /// Renews the lease; a node that has not renewed it for `lease_secs`
    /// stops answering, because another may have taken over. A node meant to
    /// serve keeps asking for it, and when it gets it back reads everything
    /// again first (another node may have changed it meanwhile).
    pub async fn renew_lease(&self) {
        if !self.wants_lease.load(Ordering::Acquire) {
            return;
        }
        // A broken audit answers 503 to everything, and so nothing would find
        // out that it works again: this does.
        if self.metrics.audit_broken.load(Ordering::Relaxed) && self.is_active() {
            self.service_event("", 0, "audit.recovered", "ok", "the audit is written again").await;
        }
        if !self.is_active() {
            if self.active.swap(false, Ordering::AcqRel) {
                self.metrics.lease_lapses.fetch_add(1, Ordering::Relaxed);
                log::error!("the lease has lapsed: this node stopped answering, until it holds it again");
            }
            // Held by another node that is renewing it: nothing to do.
            match self.store.lease().await {
                Ok(l) if !l.holder.is_empty() && l.holder != self.config.node_name && l.expires_at > now_micros() => return,
                Err(e) => {
                    log::error!("the lease cannot be read: {e}");
                    return;
                }
                _ => {}
            }
            let _one = self.admin.lock().await;
            match self.load(false).await {
                Ok(loaded) => {
                    self.install(loaded).await;
                    if self.take_lease(false).await.is_ok() {
                        log::warn!("the lease is held again: serving");
                        self.write_mark();
                    }
                }
                Err(e) => log::error!("the lease lapsed, and the store does not load: {e}"),
            }
            return;
        }
        if let Err(e) = self.take_lease(false).await {
            log::error!("the lease was not renewed ({} s of it left): {e}", self.lease_remaining_secs());
        }
    }

    pub async fn release_lease(&self) {
        self.wants_lease.store(false, Ordering::Release);
        if self.active.swap(false, Ordering::AcqRel) {
            self.lease_until.store(0, Ordering::Release);
            let _ = self.store.release_lease(&self.config.node_name).await;
        }
    }

    /// A standby's way back to serving, and an active node's retake.
    async fn promote(&self, force: bool) -> Result<serde_json::Value, String> {
        let loaded = self.load(false).await?;
        self.install(loaded).await;
        self.take_lease(force).await?;
        self.wants_lease.store(true, Ordering::Release);
        self.write_mark();
        Ok(json!({ "node": self.config.node_name, "active": true, "epoch": self.state.read().meta.epoch }))
    }

    // ---- audit --------------------------------------------------------------

    /// Numbers, chains, signs and writes one audit row. An error means it was
    /// not recorded (or may not have been), and the caller answers nothing.
    pub async fn audit(&self, e: Event<'_>) -> Result<i64, String> {
        let mut chain = self.chain.lock().await;
        if chain.stale {
            let (seq, hash, _) = match self.store.audit_head(chain.seq).await {
                Ok(head) => head,
                Err(e) => {
                    self.audit_failed();
                    return Err(e);
                }
            };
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
            epoch: self.state.read().meta.epoch as i64,
            prev_hash: chain.hash.clone(),
            hash: String::new(),
            mac: String::new(),
        };
        row.hash = row.compute_hash();
        row.mac = self.master().audit_mac(&row.hash);
        match self.store.append_audit(&row).await {
            Ok(()) => {
                chain.seq = row.seq;
                chain.hash = row.hash;
                self.metrics.audit_broken.store(false, Ordering::Relaxed);
                Ok(row.seq)
            }
            Err(err) => {
                chain.stale = true;
                self.audit_failed();
                Err(err)
            }
        }
    }

    fn audit_failed(&self) {
        self.metrics.audit_failures.fetch_add(1, Ordering::Relaxed);
        if !self.metrics.audit_broken.swap(true, Ordering::Relaxed) {
            log::error!("the audit cannot be written: every request is answered 503 until it can");
        }
    }

    /// Answering: the lease is held and the audit is written.
    pub fn healthy(&self) -> bool {
        self.is_active() && !self.metrics.audit_broken.load(Ordering::Relaxed)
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
    /// bearer token (by its hash, unexpired), or both, which must name the
    /// same one. With `require_client_cert` a token alone is refused (the TLS
    /// handshake already refuses a connection without a certificate).
    pub fn authenticate(&self, cert_der: Option<&[u8]>, bearer: Option<&str>) -> Result<Principal, Outcome> {
        Service::authenticate_in(&self.state.read().meta, self.config.require_client_cert, cert_der, bearer, now_micros())
    }

    /// [`Service::authenticate`] against `meta` at `now`. A credential that
    /// is the service's own and past its end is [`Outcome::Expired`] (503),
    /// not a refusal: see the module's note on expiry.
    fn authenticate_in(meta: &Meta, require_client_cert: bool, cert_der: Option<&[u8]>, bearer: Option<&str>, now: i64) -> Result<Principal, Outcome> {
        let from_cert = match cert_der {
            None => None,
            Some(der) => {
                let fp = crypto::sha256_hex(der);
                let Some(c) = meta.certs.get(&fp) else { return Err(Outcome::Denied("certificate not registered")) };
                if c.revoked_at != 0 {
                    return Err(Outcome::Denied("certificate revoked"));
                }
                if c.not_after != 0 && now > c.not_after {
                    return Err(Outcome::Expired("certificate expired"));
                }
                Some((c.identity.clone(), format!("cert sha256:{} {}", c.fingerprint, c.subject), c.not_after))
            }
        };
        let from_token = match bearer {
            None => None,
            Some(t) => {
                let Some(tok) = meta.tokens.get(&crypto::sha256_hex(t.as_bytes())) else {
                    return Err(Outcome::Unauthenticated("unknown token"));
                };
                if tok.revoked_at != 0 {
                    return Err(Outcome::Unauthenticated("token revoked"));
                }
                if tok.expires_at != 0 && now > tok.expires_at {
                    return Err(Outcome::Expired("token expired"));
                }
                Some((tok.identity.clone(), format!("token {}", tok.id), tok.expires_at))
            }
        };
        match (from_cert, from_token) {
            (None, None) => Err(Outcome::Unauthenticated("no credential")),
            (None, Some(_)) if require_client_cert => Err(Outcome::Unauthenticated("a client certificate is required")),
            (Some((i, c, end)), None) | (None, Some((i, c, end))) => Ok(Principal { identity: i, credential: c, expires_at: end }),
            (Some((a, ca, end_a)), Some((b, cb, end_b))) => {
                if a != b {
                    return Err(Outcome::Denied("the certificate and the token name different identities"));
                }
                let end = match (end_a, end_b) {
                    (0, e) | (e, 0) => e,
                    (x, y) => x.min(y),
                };
                Ok(Principal { identity: a, credential: format!("{ca} + {cb}"), expires_at: end })
            }
        }
    }

    /// A wrap: the key's latest version, bound to `context`.
    pub fn wrap(&self, who: &Principal, key_id: &str, context: &str, plaintext: &[u8]) -> (Outcome, u32) {
        let result = {
            let state = self.state.read();
            match usable(&state.meta, who, key_id, "wrap", context) {
                Err(o) => (o, 0),
                Ok(key) => {
                    let v = key.latest;
                    match key.backend {
                        Backend::Software => match state.materials.get(&(key_id.to_string(), v)) {
                            None => (Outcome::Unavailable("material missing"), v),
                            Some(m) => match crypto::wrap(m.bytes(), key_id, v, context, plaintext) {
                                Ok(c) => (Outcome::Ok(c), v),
                                Err(_) => (Outcome::Unavailable("encryption failed"), v),
                            },
                        },
                        Backend::Hsm => match self.provider.hsm() {
                            None => (Outcome::Unavailable("the master key's token is not available"), v),
                            Some(hsm) => {
                                let aad = crypto::aad(crypto::FORMAT_HSM, key_id, v, context);
                                match hsm.aes_encrypt(&crypto::hsm_label(key_id, v), plaintext, &aad) {
                                    Ok(body) => {
                                        let mut c = crypto::hsm_header(v);
                                        c.extend_from_slice(&body);
                                        (Outcome::Ok(c), v)
                                    }
                                    Err(e) => {
                                        log::error!("HSM wrap with {key_id} v{v}: {e}");
                                        (Outcome::Unavailable("the HSM did not encrypt"), v)
                                    }
                                }
                            }
                        },
                    }
                }
            }
        };
        if matches!(result.0, Outcome::Ok(_)) {
            let mut state = self.state.write();
            if state.meta.keys.get(key_id).is_some_and(|k| k.backend == Backend::Hsm) {
                *state.hsm_wraps.entry((key_id.to_string(), result.1)).or_default() += 1;
            }
        }
        crate::harden::scrub_stack();
        result
    }

    /// An unwrap: by the version the ciphertext names.
    pub fn unwrap(&self, who: &Principal, key_id: &str, context: &str, ciphertext: &[u8]) -> (Outcome, u32, Option<Zeroizing<Vec<u8>>>) {
        let state = self.state.read();
        let result = (|| {
            let key = match usable(&state.meta, who, key_id, "unwrap", context) {
                Ok(k) => k,
                Err(o) => return (o, 0, None),
            };
            let Some((format, version)) = crypto::header(ciphertext) else { return (Outcome::Denied("not a ciphertext of this service"), 0, None) };
            if version > key.latest {
                return (Outcome::Denied("no such key version"), version, None);
            }
            let plain = match (key.backend, format) {
                (Backend::Software, crypto::FORMAT_V1 | crypto::FORMAT_V2) => {
                    let Some(m) = state.materials.get(&(key_id.to_string(), version)) else {
                        return (Outcome::Denied("no such key version"), version, None);
                    };
                    crypto::unwrap(m.bytes(), key_id, context, ciphertext)
                }
                (Backend::Hsm, crypto::FORMAT_HSM) => match self.provider.hsm() {
                    None => return (Outcome::Unavailable("the master key's token is not available"), version, None),
                    Some(hsm) => {
                        let aad = crypto::aad(crypto::FORMAT_HSM, key_id, version, context);
                        hsm.aes_decrypt(&crypto::hsm_label(key_id, version), crypto::hsm_body(ciphertext), &aad).ok()
                    }
                },
                _ => None,
            };
            match plain {
                Some(p) => (Outcome::Ok(Vec::new()), version, Some(p)),
                None => (Outcome::Denied("the ciphertext does not authenticate under this key and context"), version, None),
            }
        })();
        drop(state);
        crate::harden::scrub_stack();
        result
    }

    // ---- admin --------------------------------------------------------------

    /// Runs one admin operation for `admin` (`uid=<n>`), audited whatever its
    /// outcome. With a quorum, a sensitive operation becomes a pending
    /// request (`approve <id>` by others runs it).
    pub async fn admin(&self, admin: &str, op: &str, args: &serde_json::Value) -> Result<serde_json::Value, String> {
        if !self.is_active() {
            if !STANDBY_OPS.contains(&op) {
                return Err(format!("this node is not serving (standby, or its lease lapsed): only {} here", STANDBY_OPS.join(", ")));
            }
            let _one = self.admin.lock().await;
            return match op {
                "status" => Ok(self.status()),
                _ => {
                    if self.config.admin_quorum > 1 && args.get("force").and_then(|v| v.as_bool()) == Some(true) {
                        return Err("a forced takeover is a quorum operation, and a standby keeps no pending requests: \
                                    wait for the lease to lapse and promote without --force"
                            .to_string());
                    }
                    let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                    let result = self.promote(force).await;
                    let rid = crypto::random_hex(16);
                    let detail = match &result {
                        Ok(_) => format!("promoted{}", if force { " (forced)" } else { "" }),
                        Err(e) => e.clone(),
                    };
                    if result.is_ok() {
                        self.audit(Event {
                            request_id: &rid,
                            identity: admin,
                            credential: "admin socket",
                            peer: "local",
                            operation: "admin.promote",
                            outcome: "ok",
                            detail: &detail,
                            ..Default::default()
                        })
                        .await?;
                    }
                    result
                }
            };
        }
        let _one = self.admin.lock().await;
        let request_id = crypto::random_hex(16);
        let key_id = arg(args, "key").unwrap_or_default();
        let result = match op {
            "approve" | "reject" => self.decide(admin, op, args).await,
            "pending.list" => Ok(self.pending_list()),
            "status" => Ok((self.status(), "status".to_string())),
            // A snapshot of the store now, off this host: after a restore
            // drill, before maintenance, or when one failed at a start.
            "backup" => match self.store.backup_barrier().await {
                Ok(()) => {
                    self.metrics.last_backup_barrier.store(now_micros(), Ordering::Relaxed);
                    Ok((json!({ "backup": "a snapshot of the store is in the bucket" }), "snapshot".to_string()))
                }
                Err(e) => {
                    self.metrics.backup_barrier_failures.fetch_add(1, Ordering::Relaxed);
                    Err(e)
                }
            },
            "expiring" => {
                let list = self.expiring(now_micros());
                let n = list.len();
                Ok((json!(list), format!("{n} expiring")))
            }
            _ if self.config.admin_quorum > 1 && SENSITIVE.contains(&op) => self.request(admin, op, args).await,
            _ => self.run_op(op, args, None).await,
        };
        let (outcome, detail) = match &result {
            Ok((_, d)) => ("ok", d.clone()),
            Err(e) => ("error", e.clone()),
        };
        let version = self.state.read().meta.keys.get(&key_id).map_or(0, |k| k.latest);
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
        self.metrics.request("admin", outcome);
        self.write_mark();
        log::info!("request_id={request_id} identity={admin} op=admin.{op} key={key_id} outcome={outcome}");
        crate::harden::scrub_stack();
        result.map(|(v, _)| v)
    }

    /// What this node is and runs on.
    pub fn status(&self) -> serde_json::Value {
        let state = self.state.read();
        json!({
            "node": self.config.node_name,
            "role": match self.config.role { Role::Active => "active", Role::Standby => "standby" },
            "serving": self.is_active(),
            "epoch": state.meta.epoch,
            "vault": state.meta.vault,
            "retired_vaults": state.meta.retired_vaults.iter().map(|r| r.vault.clone()).collect::<Vec<_>>(),
            "keys": state.meta.keys.len(),
            "pending": state.meta.pending.len(),
            "admin_quorum": self.config.admin_quorum,
            "master_key": self.provider.describe(),
            "hsm": self.provider.hsm().is_some(),
            "escrow": self.escrow.as_ref().map(|e| e.fingerprint()),
            "key_durability": match self.config.key_durability { Durability::Backup => "backup", Durability::Local => "local" },
            "require_client_cert": self.config.require_client_cert,
            "posture": self.posture,
            "master_generation": self.master().generation,
            "lease_remaining_secs": self.lease_remaining_secs(),
            "healthy": self.healthy(),
            "ca": {
                "issuing": crypto::sha256_hex(&crypto::unhex(&state.meta.ca_cert).unwrap_or_default()),
                "next": (!state.meta.ca_next.is_empty()).then(|| crypto::sha256_hex(&crypto::unhex(&state.meta.ca_next).unwrap_or_default())),
                "earlier": state.meta.ca_trusted.iter().map(|h| crypto::sha256_hex(&crypto::unhex(h).unwrap_or_default())).collect::<Vec<_>>(),
            },
            "expiring": expiring_in(&state.meta, now_micros(), self.config.expiry_warn_days),
            "metrics": self.metrics.json(),
        })
    }

    /// Certificates, tokens and CA certificates that end within
    /// `expiry_warn_days` (or ended less than that long ago), soonest first.
    pub fn expiring(&self, now: i64) -> Vec<serde_json::Value> {
        expiring_in(&self.state.read().meta, now, self.config.expiry_warn_days)
    }

    /// The metrics, as a monitor scrapes them.
    pub async fn metrics_text(&self) -> String {
        let audit_seq = self.chain.lock().await.seq;
        let now = now_micros();
        let gauges = {
            let state = self.state.read();
            let meta = &state.meta;
            let ends = meta
                .certs
                .values()
                .filter(|c| c.revoked_at == 0)
                .map(|c| c.not_after)
                .chain(meta.tokens.values().filter(|t| t.revoked_at == 0).map(|t| t.expires_at))
                .filter(|end| *end > now);
            crate::metrics::Gauges {
                serving: self.is_active(),
                standby: self.config.role == Role::Standby,
                epoch: meta.epoch,
                keys: meta.keys.len(),
                pending: meta.pending.len(),
                audit_seq,
                credential_expiry_secs: ends.min().map(|end| (end - now) / 1_000_000),
                ca_expiry_secs: crypto::unhex(&meta.ca_cert).and_then(|der| crate::ca::not_after_micros(&der)).map(|end| (end - now) / 1_000_000),
                expiring: expiring_in(meta, now, self.config.expiry_warn_days).len(),
                lease_remaining_secs: self.lease_remaining_secs(),
            }
        };
        crate::metrics::render(&self.metrics, &gauges)
    }

    fn pending_list(&self) -> (serde_json::Value, String) {
        let state = self.state.read();
        let list: Vec<_> = state.meta.pending.values().collect();
        (json!(list), format!("{} pending", list.len()))
    }

    /// A sensitive operation, held for approval.
    async fn request(&self, admin: &str, op: &str, args: &serde_json::Value) -> Result<(serde_json::Value, String), String> {
        let id = crypto::random_hex(8);
        let now = now_micros();
        let mut next = self.state.read().meta.clone();
        next.epoch += 1;
        next.pending.insert(
            id.clone(),
            Pending {
                id: id.clone(),
                op: op.to_string(),
                args: args.clone(),
                requested_by: admin.to_string(),
                created_at: now,
                expires_at: now + self.config.pending_hours as i64 * 3_600_000_000,
                approvals: vec![admin.to_string()],
            },
        );
        self.commit(next).await?;
        let needs = self.config.admin_quorum - 1;
        Ok((
            json!({ "pending": id, "op": op, "approvals_needed": needs, "hint": format!("another administrator runs: rasterizeddb_kms admin approve {id}") }),
            format!("pending {id}: {op} waits for {needs} more approval(s)"),
        ))
    }

    /// `approve <id>` or `reject <id>`.
    async fn decide(&self, admin: &str, op: &str, args: &serde_json::Value) -> Result<(serde_json::Value, String), String> {
        let id = arg(args, "id").ok_or("needs id")?;
        let now = now_micros();
        let mut next = self.state.read().meta.clone();
        next.epoch += 1;
        let mut p = next.pending.remove(&id).ok_or_else(|| format!("no pending request {id}"))?;
        if op == "reject" {
            self.commit(next).await?;
            return Ok((json!({ "pending": id, "rejected": true }), format!("rejected {id} ({})", p.op)));
        }
        if p.expires_at < now {
            self.commit(next).await?;
            return Err(format!("pending request {id} expired"));
        }
        if p.approvals.iter().any(|a| a == admin) {
            return Err(format!("{admin} already approved {id}: another administrator must"));
        }
        p.approvals.push(admin.to_string());
        if p.approvals.len() < self.config.admin_quorum {
            let left = self.config.admin_quorum - p.approvals.len();
            next.pending.insert(id.clone(), p);
            self.commit(next).await?;
            return Ok((json!({ "pending": id, "approvals_needed": left }), format!("approved {id}; {left} more needed")));
        }
        // The last approval: the operation runs, and the request leaves the
        // metadata in the same version.
        let by = p.approvals.join(",");
        let (value, detail) = self.run_op(&p.op, &p.args, Some(next)).await?;
        Ok((value, format!("{} (approved by {by}): {detail}", p.op)))
    }

    /// Writes `next` as the new metadata version (its epoch already moved).
    async fn commit(&self, next: Meta) -> Result<(), String> {
        let master = self.master();
        self.commit_under(next, &master).await
    }

    /// Writes `next` signed under `master` (the one in use, or the one a
    /// rekey is moving to).
    async fn commit_under(&self, next: Meta, master: &Master) -> Result<(), String> {
        if next.generation() != master.generation {
            return Err("the metadata names another master key generation than the key it is signed under".to_string());
        }
        let mac = master.meta_mac(&next.canonical());
        self.store.save_meta(&next, &mac).await?;
        self.state.write().meta = next;
        Ok(())
    }

    /// Runs `op` against `base` (the next metadata version a decision already
    /// started) or the current one, then commits, waits for durability, and
    /// takes the new material in.
    async fn run_op(&self, op: &str, args: &serde_json::Value, base: Option<Meta>) -> Result<(serde_json::Value, String), String> {
        let decided = base.is_some();
        let before = self.state.read().meta.clone();
        let mut next = base.unwrap_or_else(|| {
            let mut m = before.clone();
            m.epoch += 1;
            m
        });
        let (value, detail, mut change) = self.admin_op(op, args, &mut next).await?;
        if change.commit || decided {
            match &change.master {
                Some(to) => self.commit_under(next, to).await?,
                None => self.commit(next).await?,
            }
        }
        if let Some(to) = change.master.take() {
            // The rekey is in: the new key takes over, and what the old one
            // sealed is removed. From here nothing can fail the operation.
            let generation = to.generation;
            *self.master_key.write() = to;
            if let Err(e) = self.take_lease(false).await {
                log::warn!("the lease was not signed again after the rekey: {e}");
            }
            match self.store.masters().await {
                Ok(rows) => {
                    for r in rows.iter().filter(|r| r.id != generation) {
                        if let Err(e) = self.store.delete_master(r.id).await {
                            log::warn!("master key record of generation {} was not removed: {e}", r.id);
                        }
                    }
                }
                Err(e) => log::warn!("the earlier master key record was not removed: {e}"),
            }
            if let Some(vault) = change.retire_vault.take() {
                // Deleted now; purged at once where the vault keeps nothing,
                // and by the sweep after `destroy_min_days` where it does.
                let names = self.state.read().meta.retired_vaults.iter().find(|r| r.vault == vault).map(|r| r.secrets.clone()).unwrap_or_default();
                let mut left = 0usize;
                for name in &names {
                    left += self.store.erase_secret(&vault, name).await.is_err() as usize;
                }
                if left > 0 {
                    log::info!(
                        "{left} secret(s) of the earlier vault {vault} are deleted, and will be purged when its retention ({} day(s)) is over; \
                         they are sealed under the retired master key",
                        self.config.destroy_min_days
                    );
                }
            }
        }
        if let Some(ca) = change.ca.take() {
            *self.ca.write() = Arc::new(ca);
        }
        if change.publish_ca {
            if let Err(e) = self.publish_ca() {
                log::error!("{e}");
            }
        }
        for (vault, name) in &change.purge {
            if let Err(e) = self.store.erase_secret(vault, name).await {
                log::warn!("{name} was not erased from {vault}: {e}");
            }
        }
        if let Some(key) = &change.forget {
            self.state.write().materials.retain(|(k, _), _| k != key);
        }
        if let Some((vault, key, latest)) = &change.delete_secrets {
            self.store.secrets_verb(vault, "DELETE", key, *latest).await?;
        }
        if change.durable && self.config.key_durability == Durability::Backup {
            if let Err(e) = self.store.backup_barrier().await {
                self.metrics.backup_barrier_failures.fetch_add(1, Ordering::Relaxed);
                // Undo: the version before, under a new epoch.
                let mut undo = before;
                undo.epoch = self.state.read().meta.epoch + 1;
                if let Err(u) = self.commit(undo).await {
                    log::error!("{op}: the backup barrier failed ({e}) and the change could not be undone ({u})");
                }
                return Err(format!("not durable off this host, undone: {e}"));
            }
            self.metrics.last_backup_barrier.store(now_micros(), Ordering::Relaxed);
        }
        let mut state = self.state.write();
        for (at, m) in change.add {
            state.materials.insert(at, m);
        }
        Ok((value, detail))
    }

    /// A snapshot after a change that cannot be undone: said, counted and
    /// logged when it fails, and `admin backup` repeats it.
    async fn backup_after(&self, what: &str) -> String {
        if self.config.key_durability != Durability::Backup {
            return "key_durability local: no backup".to_string();
        }
        match self.store.backup_barrier().await {
            Ok(()) => {
                self.metrics.last_backup_barrier.store(now_micros(), Ordering::Relaxed);
                "a snapshot of the store is in the bucket".to_string()
            }
            Err(e) => {
                self.metrics.backup_barrier_failures.fetch_add(1, Ordering::Relaxed);
                log::error!("{what}: done, but the store's backup does not hold it yet ({e}): run `rasterizeddb_kms admin backup` once the bucket answers");
                format!("NOT in the backup yet ({e}): run `rasterizeddb_kms admin backup` once the bucket answers")
            }
        }
    }

    /// What this start made (the master key, the CA), into the backup.
    pub async fn backup_fresh(&self) {
        if self.fresh.swap(false, Ordering::AcqRel) && self.is_active() {
            let said = self.backup_after("start").await;
            log::info!("the new master key and CA: {said}");
        }
    }

    /// Makes a key version: in software (sealed into the vault, with a
    /// recovery copy under an escrow) or on the token.
    async fn make_version(&self, next: &mut Meta, key: &str, version: u32, backend: Backend) -> Result<Option<Material>, String> {
        match backend {
            Backend::Software => {
                let material = new_material()?;
                let name = secret_name(key, version);
                let master = self.master();
                let sealed = master.seal("material", &name, &material[..])?;
                self.store.put_secret(&next.vault, &name, &sealed).await?;
                if self.escrow.is_some() {
                    next.recovery.insert(name.clone(), crypto::hex(&master.seal_recovery(&name, &material[..])?));
                }
                let m = Material::new(&material)?;
                if self.config.memory_lock != MemoryLock::Off && !m.is_locked() {
                    return Err("key material could not be locked in memory (RLIMIT_MEMLOCK)".to_string());
                }
                Ok(Some(m))
            }
            Backend::Hsm => {
                let hsm = self.provider.hsm().ok_or("the master key is not on a PKCS#11 token: no HSM keys")?;
                hsm.generate_aes(&crypto::hsm_label(key, version))?;
                Ok(None)
            }
        }
    }

    /// Recovery copies for versions made before the escrow was configured.
    async fn ensure_recovery_copies(&self) -> Result<(), String> {
        if self.escrow.is_none() {
            return Ok(());
        }
        let _one = self.admin.lock().await;
        let mut next = self.state.read().meta.clone();
        let mut added = 0;
        let master = self.master();
        let ca_key = next.ca_key().to_string();
        if !next.recovery.contains_key(&ca_key) {
            next.recovery.insert(ca_key.clone(), crypto::hex(&master.seal_recovery(&ca_key, self.ca().pkcs8())?));
            added += 1;
        }
        // A next CA prepared before the escrow was configured.
        if !next.ca_next_key.is_empty() && !next.recovery.contains_key(&next.ca_next_key) {
            let name = next.ca_next_key.clone();
            let sealed = self.store.get_secret(&next.vault, &name).await?;
            let plain = master.open("ca", &name, &sealed)?;
            next.recovery.insert(name.clone(), crypto::hex(&master.seal_recovery(&name, &plain)?));
            added += 1;
        }
        {
            let state = self.state.read();
            for ((key, v), m) in &state.materials {
                let name = secret_name(key, *v);
                if !next.recovery.contains_key(&name) {
                    next.recovery.insert(name.clone(), crypto::hex(&master.seal_recovery(&name, m.bytes())?));
                    added += 1;
                }
            }
        }
        if added > 0 {
            next.epoch += 1;
            self.commit(next).await?;
            log::info!("{added} recovery cop(ies) made for the escrow");
        }
        Ok(())
    }

    /// The operation, against `next`, and a short line for its audit row (no
    /// secret ever).
    async fn admin_op(&self, op: &str, args: &serde_json::Value, next: &mut Meta) -> Result<(serde_json::Value, String, Change), String> {
        let need = |name: &str| arg(args, name).ok_or_else(|| format!("{op} needs {name}"));
        let now = now_micros();
        let commit = Change { commit: true, ..Default::default() };
        let key_in = |next: &Meta, id: &str| next.keys.get(id).cloned().ok_or_else(|| format!("no key {id}"));
        match op {
            "key.create" => {
                let id = need("key")?;
                if !valid_name(&id) {
                    return Err("a key id is 1 to 128 of A-Z a-z 0-9 . _ - (starting with a letter or digit)".to_string());
                }
                if next.keys.contains_key(&id) {
                    return Err(format!("key {id} exists"));
                }
                let backend = match arg(args, "backend").as_deref() {
                    None | Some("software") => Backend::Software,
                    Some("hsm") => Backend::Hsm,
                    Some(o) => return Err(format!("backend '{o}': software or hsm")),
                };
                let rotate_days = args.get("rotate_days").and_then(|v| v.as_u64()).map(|d| d.min(3650) as u32).unwrap_or(match backend {
                    Backend::Hsm => self.config.hsm_rotate_days,
                    Backend::Software => 0,
                });
                let m = self.make_version(next, &id, 1, backend).await?;
                next.keys.insert(
                    id.clone(),
                    KeyMeta {
                        id: id.clone(),
                        state: KeyState::Enabled,
                        latest: 1,
                        created_at: now,
                        destroy_after: 0,
                        description: arg(args, "description").unwrap_or_default(),
                        backend,
                        rotate_days,
                        rotated_at: now,
                    },
                );
                let add = m.map(|m| vec![((id.clone(), 1), m)]).unwrap_or_default();
                Ok((json!({ "key": id, "version": 1, "backend": backend.as_str() }), format!("created v1 ({})", backend.as_str()), Change { commit: true, durable: true, add, ..Default::default() }))
            }
            "key.list" => {
                let keys: Vec<_> = next
                    .keys
                    .values()
                    .map(|k| {
                        json!({
                            "key": k.id, "state": k.state.as_str(), "latest_version": k.latest, "created_at_us": k.created_at,
                            "destroy_after_us": k.destroy_after, "description": k.description, "backend": k.backend.as_str(),
                            "rotate_days": k.rotate_days, "rotated_at_us": k.rotated_at,
                        })
                    })
                    .collect();
                let n = keys.len();
                Ok((json!(keys), format!("{n} key(s)"), Change::default()))
            }
            "key.rotate" => {
                let id = need("key")?;
                let k = key_in(next, &id)?;
                if !matches!(k.state, KeyState::Enabled | KeyState::Disabled) {
                    return Err(format!("key {id} is {}", k.state.as_str()));
                }
                let v = k.latest + 1;
                let m = self.make_version(next, &id, v, k.backend).await?;
                let e = next.keys.get_mut(&id).expect("checked");
                e.latest = v;
                e.rotated_at = now;
                let add = m.map(|m| vec![((id.clone(), v), m)]).unwrap_or_default();
                Ok((json!({ "key": id, "version": v }), format!("rotated to v{v}"), Change { commit: true, durable: true, add, ..Default::default() }))
            }
            "key.set-rotation" => {
                let id = need("key")?;
                let days = args.get("days").and_then(|v| v.as_u64()).ok_or("key.set-rotation needs days (0: off)")?.min(3650) as u32;
                next.keys.get_mut(&id).ok_or_else(|| format!("no key {id}"))?.rotate_days = days;
                Ok((json!({ "key": id, "rotate_days": days }), format!("rotation every {days} day(s)"), commit))
            }
            "key.disable" | "key.enable" => {
                let id = need("key")?;
                let (from, to) = if op == "key.disable" { (KeyState::Enabled, KeyState::Disabled) } else { (KeyState::Disabled, KeyState::Enabled) };
                let k = next.keys.get_mut(&id).ok_or_else(|| format!("no key {id}"))?;
                if k.state != from {
                    return Err(format!("key {id} is {}", k.state.as_str()));
                }
                k.state = to;
                Ok((json!({ "key": id, "state": to.as_str() }), to.as_str().to_string(), commit))
            }
            "key.schedule-destroy" => {
                let id = need("key")?;
                let days = args.get("days").and_then(|v| v.as_u64()).unwrap_or(self.config.destroy_min_days as u64);
                if days < self.config.destroy_min_days as u64 {
                    return Err(format!("the waiting period is at least {} days", self.config.destroy_min_days));
                }
                let k = next.keys.get_mut(&id).ok_or_else(|| format!("no key {id}"))?;
                if !matches!(k.state, KeyState::Enabled | KeyState::Disabled) {
                    return Err(format!("key {id} is {}", k.state.as_str()));
                }
                let after = now + days as i64 * DAY_US;
                k.state = KeyState::PendingDestruction;
                k.destroy_after = after;
                let (latest, backend) = (k.latest, k.backend);
                // The state is committed first: from there no call is
                // answered, and a crash before the vault step leaves a key that
                // refuses everything and is finished by the next sweep.
                let delete_secrets = (backend == Backend::Software).then(|| (next.vault.clone(), id.clone(), latest));
                let change = Change { commit: true, forget: Some(id.clone()), delete_secrets, ..Default::default() };
                Ok((json!({ "key": id, "state": "pending_destruction", "destroy_after_us": after }), format!("destruction after {days} days"), change))
            }
            "key.cancel-destroy" => {
                let id = need("key")?;
                let k = key_in(next, &id)?;
                if k.state != KeyState::PendingDestruction {
                    return Err(format!("key {id} is {}", k.state.as_str()));
                }
                let mut add = Vec::new();
                if k.backend == Backend::Software {
                    self.store.secrets_verb(&next.vault, "RECOVER", &id, k.latest).await?;
                    for v in 1..=k.latest {
                        let name = secret_name(&id, v);
                        let sealed = self.store.get_secret(&next.vault, &name).await?;
                        let plain = self.master().open("material", &name, &sealed)?;
                        let arr: &[u8; 32] = plain.as_slice().try_into().map_err(|_| "the material is not 32 bytes".to_string())?;
                        add.push(((id.clone(), v), Material::new(arr)?));
                    }
                }
                // Back as disabled, for an admin to enable on purpose.
                let e = next.keys.get_mut(&id).expect("checked");
                e.state = KeyState::Disabled;
                e.destroy_after = 0;
                Ok((json!({ "key": id, "state": "disabled" }), "destruction cancelled; disabled".to_string(), Change { commit: true, add, ..Default::default() }))
            }
            "grant" | "revoke" => {
                let id = need("key")?;
                let who = need("identity")?;
                let context = arg(args, "context").unwrap_or_else(|| "*".to_string());
                if context.len() > 1024 || context.chars().any(|c| c.is_control()) {
                    return Err("a context pattern is up to 1 KiB of text".to_string());
                }
                let ops: &[&str] = match arg(args, "ops").as_deref().unwrap_or("both") {
                    "wrap" => &["wrap"],
                    "unwrap" => &["unwrap"],
                    "both" | "wrap,unwrap" | "unwrap,wrap" => &["wrap", "unwrap"],
                    other => return Err(format!("'{other}': wrap, unwrap or both")),
                };
                if !next.keys.contains_key(&id) {
                    return Err(format!("no key {id}"));
                }
                if !next.identities.contains_key(&who) {
                    return Err(format!("no identity {who}"));
                }
                for o in ops {
                    let g = Grant { key: id.clone(), identity: who.clone(), op: o.to_string(), context: context.clone() };
                    if op == "grant" {
                        if !next.grants.contains(&g) {
                            next.grants.push(g);
                        }
                    } else {
                        // `revoke` with no context takes back every context.
                        let all = arg(args, "context").is_none();
                        next.grants.retain(|x| !(x.key == g.key && x.identity == g.identity && x.op == g.op && (all || x.context == g.context)));
                    }
                }
                next.grants.sort();
                let held: Vec<_> = next.grants.iter().filter(|g| g.key == id && g.identity == who).map(|g| format!("{}:{}", g.op, g.context)).collect();
                Ok((json!({ "key": id, "identity": who, "grants": held }), format!("{who}: {}", if held.is_empty() { "none".to_string() } else { held.join(" ") }), commit))
            }
            "grant.list" => {
                let key = arg(args, "key");
                let out: Vec<_> = next.grants.iter().filter(|g| key.as_ref().is_none_or(|k| *k == g.key)).collect();
                let n = out.len();
                Ok((json!(out), format!("{n} grant(s)"), Change::default()))
            }
            "identity.create" => {
                let name = need("identity")?;
                if !valid_name(&name) {
                    return Err("an identity is 1 to 128 of A-Z a-z 0-9 . _ - (starting with a letter or digit)".to_string());
                }
                if next.identities.contains_key(&name) {
                    return Err(format!("identity {name} exists"));
                }
                next.identities.insert(name.clone(), Identity { name: name.clone(), created_at: now, note: arg(args, "note").unwrap_or_default() });
                Ok((json!({ "identity": name }), "created".to_string(), commit))
            }
            "identity.list" => {
                let out: Vec<_> = next
                    .identities
                    .values()
                    .map(|i| {
                        let certs: Vec<_> = next
                            .certs
                            .values()
                            .filter(|c| c.identity == i.name)
                            .map(|c| json!({ "fingerprint": c.fingerprint, "subject": c.subject, "serial": c.serial, "not_after_us": c.not_after, "revoked_at_us": c.revoked_at }))
                            .collect();
                        let tokens: Vec<_> = next
                            .tokens
                            .values()
                            .filter(|t| t.identity == i.name)
                            .map(|t| json!({ "token_id": t.id, "issued_at_us": t.issued_at, "expires_at_us": t.expires_at, "revoked_at_us": t.revoked_at }))
                            .collect();
                        json!({ "identity": i.name, "created_at_us": i.created_at, "note": i.note, "certificates": certs, "tokens": tokens })
                    })
                    .collect();
                let n = out.len();
                Ok((json!(out), format!("{n} identit(ies)"), Change::default()))
            }
            "cert.issue" => {
                let who = need("identity")?;
                let csr = need("csr")?;
                if !next.identities.contains_key(&who) {
                    return Err(format!("no identity {who}"));
                }
                let days = args.get("days").and_then(|v| v.as_u64()).map_or(self.config.client_cert_days, |d| d.clamp(1, 3650) as u32);
                let ca = self.ca();
                let issued = ca.issue_client(&csr, &who, days)?;
                next.certs.insert(
                    issued.fingerprint.clone(),
                    Cert {
                        fingerprint: issued.fingerprint.clone(),
                        identity: who.clone(),
                        subject: issued.subject.clone(),
                        serial: issued.serial.clone(),
                        not_after: issued.not_after,
                        issued_at: now,
                        revoked_at: 0,
                        ca: ca.fingerprint(),
                    },
                );
                Ok((
                    json!({ "identity": who, "fingerprint": issued.fingerprint, "serial": issued.serial, "certificate": issued.pem, "ca": ca.pem() }),
                    format!("certificate sha256:{} serial {}", issued.fingerprint, issued.serial),
                    commit,
                ))
            }
            "cert.revoke" => {
                let fp = need("fingerprint")?.trim_start_matches("sha256:").to_ascii_lowercase();
                let c = next.certs.get_mut(&fp).ok_or_else(|| format!("no certificate sha256:{fp}"))?;
                if c.revoked_at != 0 {
                    return Err("already revoked".to_string());
                }
                c.revoked_at = now;
                Ok((json!({ "fingerprint": fp, "revoked_at_us": now }), format!("revoked sha256:{fp}"), commit))
            }
            "token.issue" => {
                let who = need("identity")?;
                if !next.identities.contains_key(&who) {
                    return Err(format!("no identity {who}"));
                }
                let days = args.get("days").and_then(|v| v.as_u64()).map_or(self.config.token_days, |d| d.clamp(1, 3650) as u32);
                let mut raw = Zeroizing::new([0u8; 32]);
                rasterizeddb_enterprise::crypto::fill_random(&mut raw[..])?;
                let token = Zeroizing::new(format!("rdbkms_{}", crypto::hex(&raw[..])));
                let t = Token {
                    id: crypto::random_hex(8),
                    identity: who.clone(),
                    hash: crypto::sha256_hex(token.as_bytes()),
                    issued_at: now,
                    revoked_at: 0,
                    expires_at: now + days as i64 * DAY_US,
                };
                let (id, expires) = (t.id.clone(), t.expires_at);
                next.tokens.insert(t.hash.clone(), t);
                // Shown once, here; only its hash is kept.
                Ok((json!({ "identity": who, "token_id": id, "token": token.as_str(), "expires_at_us": expires }), format!("token {id}, {days} day(s)"), commit))
            }
            "token.revoke" => {
                let id = need("token_id")?;
                let t = next.tokens.values_mut().find(|t| t.id == id).ok_or_else(|| format!("no token {id}"))?;
                if t.revoked_at != 0 {
                    return Err("already revoked".to_string());
                }
                t.revoked_at = now;
                Ok((json!({ "token_id": id, "revoked_at_us": now }), format!("revoked token {id}"), commit))
            }
            "audit.read" => {
                let after = args.get("after_seq").and_then(|v| v.as_i64()).unwrap_or(0);
                let limit = args.get("limit").and_then(|v| v.as_i64()).unwrap_or(1000).clamp(1, store::AUDIT_PAGE);
                let key = arg(args, "key");
                // `--last N`: the newest rows, still oldest first.
                let last = args.get("last").and_then(|v| v.as_i64()).unwrap_or(0).clamp(0, store::AUDIT_PAGE);
                if last > 0 {
                    let rows = self.store.read_audit_newest(last, key.as_deref()).await?;
                    let n = rows.len();
                    return Ok((json!(rows), format!("the last {n} row(s)"), Change::default()));
                }
                let rows = self.store.read_audit(after, limit, key.as_deref()).await?;
                let n = rows.len();
                Ok((json!(rows), format!("{n} row(s) after {after}"), Change::default()))
            }
            "audit.verify" => {
                let mut after = 0i64;
                let mut prev = store::GENESIS.to_string();
                let mut epoch = 0i64;
                let mut n = 0usize;
                let master = self.master();
                let ok = |h: &str, m: &str| master.audit_ok(h, m);
                loop {
                    let rows = self.store.read_audit(after, store::AUDIT_PAGE, None).await?;
                    if rows.is_empty() {
                        break;
                    }
                    store::verify_chain(&rows, after, prev, epoch, Some(&ok))?;
                    n += rows.len();
                    let last = rows.last().expect("not empty");
                    after = last.seq;
                    prev = last.hash.clone();
                    epoch = last.epoch;
                }
                let ledger = self.store.verify_ledger().await?;
                let mut out = json!({ "rows": n, "head_seq": after, "head_hash": prev, "chain": "verified", "signatures": "verified", "ledger": ledger });
                // The store's own ledger chain is a file beside the table: a
                // store restored from its backup has the rows written after
                // the last snapshot and not their chain entries.
                if out["ledger"].as_array().is_some_and(|l| l.iter().any(|x| x.as_str().is_some_and(|x| x.contains("is not in the chain") || x.contains("anchored with other hashes")))) {
                    out["note"] = json!(
                        "every row carries this service's chain and signature (verified above). The store's ledger reports rows or anchors outside its own \
                         chain: that is what a restore of the store from its backup leaves (rows written after the last snapshot before the restore), \
                         and also what rows written behind the service's back would look like, except that those would not carry its signature. \
                         After a restore, record it on the store: ACKNOWLEDGE LEDGER ROLLBACK '<reason>'."
                    );
                }
                Ok((out, format!("{n} rows verified"), Change::default()))
            }
            "root.rotate" => {
                let uri = need("uri")?;
                crate::config::check_root(&uri)?;
                let lines = self.store.rotate_root(&next.vault, &uri).await?;
                let scheme = uri.split(':').next().unwrap_or("").to_string();
                // The backup still holds the vault's keys under the earlier
                // root: a snapshot now, so that a restore needs the new one.
                let backup = self.backup_after("root.rotate").await;
                Ok((json!({ "result": lines, "backup": backup }), format!("root key rotated to a {scheme} provider"), Change::default()))
            }
            "master.rotate" => {
                let uri = need("uri")?;
                crate::config::check_root(&uri).map_err(|e| e.replace("root_key", "master_key"))?;
                let to = rasterizeddb_enterprise::crypto::provider(&uri)?;
                let master = self.master();
                let row = self.store.master(master.generation).await?.ok_or("no master key record")?;
                let wrapped = to.wrap(master.key())?;
                // Proven before it is relied on.
                let back = to.unwrap(&wrapped)?;
                if *back != *master.key() {
                    return Err("the new provider does not give the master key back".to_string());
                }
                self.store.update_master(&MasterRow { wrapped, provider: to.describe(), ..row }).await?;
                Ok((
                    json!({ "master_key": to.describe(), "next": "write this URI into master_key in kms.conf before the next restart" }),
                    format!("master key rewrapped under {}", to.describe()),
                    Change::default(),
                ))
            }
            "master.rekey" => self.rekey(next).await,
            "ca.show" => Ok((json!({ "certificate": self.ca_bundle() }), "shown".to_string(), Change::default())),
            "ca.prepare" => {
                if !next.ca_next.is_empty() {
                    return Err("a next CA is prepared already: activate it (admin ca activate) before preparing another".to_string());
                }
                let (ca, pkcs8) = Ca::create()?;
                let fp = ca.fingerprint();
                let name = format!("ca/key-{}", &fp[..16]);
                let master = self.master();
                self.store.put_secret(&next.vault, &name, &master.seal("ca", &name, &pkcs8)?).await?;
                if self.escrow.is_some() {
                    next.recovery.insert(name.clone(), crypto::hex(&master.seal_recovery(&name, &pkcs8)?));
                }
                // Certificates from before CAs were recorded are the issuing CA's.
                let issuing = self.ca().fingerprint();
                for c in next.certs.values_mut().filter(|c| c.ca.is_empty()) {
                    c.ca = issuing.clone();
                }
                next.ca_next = crypto::hex(&ca.cert_der);
                next.ca_next_key = name;
                Ok((
                    json!({
                        "next_ca": fp,
                        "certificate": ca.pem(),
                        "next": "give every caller the new ca.pem (admin ca; it now holds both CAs), then: admin ca activate",
                    }),
                    format!("next CA sha256:{fp} prepared"),
                    Change { commit: true, publish_ca: true, durable: true, ..Default::default() },
                ))
            }
            "ca.activate" => {
                if next.ca_next.is_empty() {
                    return Err("no next CA is prepared (admin ca prepare)".to_string());
                }
                let der = crypto::unhex(&next.ca_next).ok_or("the next CA's certificate is not hex")?;
                let name = next.ca_next_key.clone();
                let sealed = self.store.get_secret(&next.vault, &name).await?;
                let pkcs8 = self.master().open("ca", &name, &sealed)?;
                let ca = Ca::open(der, &pkcs8)?;
                let fp = ca.fingerprint();
                let old_name = next.ca_key().to_string();
                let old_fp = self.ca().fingerprint();
                let old_cert = std::mem::take(&mut next.ca_cert);
                next.ca_trusted.insert(0, old_cert);
                next.ca_cert = std::mem::take(&mut next.ca_next);
                next.ca_key_name = std::mem::take(&mut next.ca_next_key);
                // The earlier CA signs nothing more: its key is erased.
                next.recovery.remove(&old_name);
                let purge = vec![(next.vault.clone(), old_name)];
                Ok((
                    json!({
                        "issuing_ca": fp,
                        "earlier_ca": old_fp,
                        "next": "issue new client certificates, then: admin ca retire (the earlier CA's certificates are accepted until then)",
                    }),
                    format!("CA sha256:{fp} issues now; sha256:{old_fp} is trusted until retired"),
                    Change { commit: true, publish_ca: true, ca: Some(ca), purge, ..Default::default() },
                ))
            }
            "ca.retire" => {
                if next.ca_trusted.is_empty() {
                    return Err("no earlier CA is trusted".to_string());
                }
                let only = arg(args, "fingerprint").map(|f| f.trim_start_matches("sha256:").to_ascii_lowercase());
                let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                let fp_of = |hex: &str| crypto::sha256_hex(&crypto::unhex(hex).unwrap_or_default());
                let retire: Vec<String> = next.ca_trusted.iter().map(|h| fp_of(h)).filter(|fp| only.as_ref().is_none_or(|o| o == fp)).collect();
                if retire.is_empty() {
                    return Err(format!("no earlier CA sha256:{}", only.unwrap_or_default()));
                }
                let live: Vec<String> = next
                    .certs
                    .values()
                    .filter(|c| c.revoked_at == 0 && c.not_after > now && retire.contains(&c.ca))
                    .map(|c| format!("{} ({})", c.identity, &c.fingerprint[..12.min(c.fingerprint.len())]))
                    .collect();
                if !live.is_empty() && !force {
                    return Err(format!(
                        "{} certificate(s) of that CA are still valid ({}{}): issue their identities new ones first, or --force to revoke them",
                        live.len(),
                        live.iter().take(5).cloned().collect::<Vec<_>>().join(", "),
                        if live.len() > 5 { ", …" } else { "" }
                    ));
                }
                for c in next.certs.values_mut().filter(|c| c.revoked_at == 0 && c.not_after > now && retire.contains(&c.ca)) {
                    c.revoked_at = now;
                }
                next.ca_trusted.retain(|h| !retire.contains(&fp_of(h)));
                Ok((
                    json!({ "retired": retire, "revoked_certificates": live.len() }),
                    format!("retired {} CA(s), {} certificate(s) revoked with them", retire.len(), live.len()),
                    Change { commit: true, publish_ca: true, ..Default::default() },
                ))
            }
            "promote" => {
                let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                self.take_lease(force).await?;
                Ok((json!({ "node": self.config.node_name, "active": true }), "lease taken".to_string(), Change::default()))
            }
            _ => Err(format!("unknown admin operation '{op}'")),
        }
    }

    /// `admin master-rekey`: a new master key, and everything sealed again
    /// under it, in a new vault.
    ///
    /// Nothing the service runs on changes until the metadata's next version
    /// is written (by the caller): that version names the new generation and
    /// the new vault and is signed under the new key, so it is the one
    /// commit. A stop before it leaves a master key record and a vault that
    /// nothing names, and the next start removes the record. After it, the
    /// earlier record and the earlier vault's secrets are removed.
    ///
    /// The audit's earlier rows keep their MACs: the earlier audit keys go
    /// into the metadata, sealed under the new master key.
    async fn rekey(&self, next: &mut Meta) -> Result<(serde_json::Value, String, Change), String> {
        let generation = self.master().generation + 1;
        let old_vault = next.vault.clone();
        let mut recovered = Vec::new();
        match self.rekey_into(next, generation, &mut recovered).await {
            Ok(done) => Ok(done),
            Err(e) => {
                // Nothing names what the attempt made: the next one starts
                // again. What it changed in the vault in use is put back.
                if let Err(d) = self.store.delete_master(generation).await {
                    log::warn!("the unfinished master key record of generation {generation} was not removed: {d}");
                }
                for (key, latest) in recovered {
                    if let Err(d) = self.store.secrets_verb(&old_vault, "DELETE", &key, latest).await {
                        log::error!("key {key} waits for its destruction, and its material in {old_vault} was not deleted again: {d}");
                    }
                }
                Err(e)
            }
        }
    }

    async fn rekey_into(
        &self,
        next: &mut Meta,
        generation: u64,
        recovered: &mut Vec<(String, u32)>,
    ) -> Result<(serde_json::Value, String, Change), String> {
        let cur = self.master();
        let new = Master::generate(generation)?;
        let wrapped = self.provider.wrap(new.key()).map_err(|e| format!("master_key: {e}"))?;
        // Proven before anything is sealed under it.
        let back = self.provider.unwrap(&wrapped).map_err(|e| format!("master_key: {e}"))?;
        if *back != *new.key() {
            return Err("the master_key provider does not give a new key back".to_string());
        }
        drop(back);
        let (escrowed, escrow_fp) = match &self.escrow {
            Some(e) => (e.wrap(new.key())?, e.fingerprint()),
            None => (Vec::new(), String::new()),
        };
        // An attempt that did not finish may have left this generation's record.
        self.store.delete_master(generation).await?;
        self.store
            .insert_master(&MasterRow { id: generation, wrapped, provider: self.provider.describe(), escrowed, escrow_fp, check_value: new.check_value() })
            .await?;
        let old_vault = next.vault.clone();
        // A name of its own: an attempt that stopped half way left a vault
        // nothing names, and this one must start empty.
        let vault = format!("kms_vault_g{generation}_{}", crypto::random_hex(4));
        self.store.ensure_vault(&vault, &self.config.root_key, self.config.destroy_min_days).await?;
        let escrowing = self.escrow.is_some();
        let mut recovery = std::collections::BTreeMap::new();
        let mut moved = 0usize;
        let mut postponed: Vec<String> = Vec::new();
        // Everything the earlier vault holds, for the sweep to purge.
        let mut old_names: Vec<String> = Vec::new();
        for name in next.ca_key_names() {
            old_names.push(name.clone());
            let plain = cur.open("ca", &name, &self.store.get_secret(&old_vault, &name).await?)?;
            self.store.put_secret(&vault, &name, &new.seal("ca", &name, &plain)?).await?;
            if escrowing {
                recovery.insert(name.clone(), crypto::hex(&new.seal_recovery(&name, &plain)?));
            }
            moved += 1;
        }
        for k in next.keys.values() {
            if k.backend != Backend::Software || k.state == KeyState::Destroyed {
                continue;
            }
            // A key waiting for its destruction: its secrets are deleted (and
            // recoverable) in the vault, and must be in the new one too.
            let waiting = k.state == KeyState::PendingDestruction;
            if waiting {
                recovered.push((k.id.clone(), k.latest));
                self.store.secrets_verb(&old_vault, "RECOVER", &k.id, k.latest).await?;
            }
            for v in 1..=k.latest {
                let name = secret_name(&k.id, v);
                old_names.push(name.clone());
                let plain = cur.open("material", &name, &self.store.get_secret(&old_vault, &name).await?)?;
                self.store.put_secret(&vault, &name, &new.seal("material", &name, &plain)?).await?;
                if escrowing {
                    recovery.insert(name.clone(), crypto::hex(&new.seal_recovery(&name, &plain)?));
                }
                moved += 1;
            }
            if waiting {
                self.store.secrets_verb(&vault, "DELETE", &k.id, k.latest).await?;
                self.store.secrets_verb(&old_vault, "DELETE", &k.id, k.latest).await?;
                recovered.pop();
                postponed.push(k.id.clone());
            }
        }
        // The new vault keeps a deleted secret for `destroy_min_days` from
        // now: a destruction due sooner waits until it can purge.
        let earliest = now_micros() + self.config.destroy_min_days as i64 * DAY_US;
        for id in &postponed {
            if let Some(k) = next.keys.get_mut(id) {
                k.destroy_after = k.destroy_after.max(earliest);
            }
        }
        next.retired_vaults.push(crate::state::RetiredVault { vault: old_vault.clone(), at_us: now_micros(), secrets: old_names });
        next.recovery = recovery;
        next.retired_audit_keys = cur.retire_into(&new)?;
        next.master_gen = generation;
        next.vault = vault.clone();
        let new = Arc::new(new.with_retired(&next.retired_audit_keys)?);
        // What the commit will name must be off the host first.
        if self.config.key_durability == Durability::Backup {
            if let Err(e) = self.store.backup_barrier().await {
                self.metrics.backup_barrier_failures.fetch_add(1, Ordering::Relaxed);
                return Err(format!("master.rekey: the new master key is not durable off this host, nothing changed: {e}"));
            }
            self.metrics.last_backup_barrier.store(now_micros(), Ordering::Relaxed);
        }
        Ok((
            json!({ "master_generation": generation, "vault": vault, "secrets_resealed": moved, "escrowed": escrowing }),
            format!("master key generation {generation}: {moved} secret(s) sealed again into {vault}"),
            Change { commit: true, master: Some(new), retire_vault: Some(old_vault), ..Default::default() },
        ))
    }

    /// Hourly: erases the material of every key whose waiting period is
    /// over, rotates keys whose rotation is due (and HSM versions near their
    /// wrap limit), and drops expired pending requests.
    pub async fn sweep(&self) {
        if !self.is_active() {
            return;
        }
        let now = now_micros();
        self.metrics.last_sweep.store(now, Ordering::Relaxed);
        // Once a day (and at the first sweep): what is about to expire.
        if self.sweeps.fetch_add(1, Ordering::Relaxed) % 24 == 0 {
            for e in self.expiring(now) {
                log::warn!(
                    "{} {} of {} {} in {} day(s): issue a new one before then",
                    e["kind"].as_str().unwrap_or(""),
                    e["id"].as_str().unwrap_or(""),
                    e["identity"].as_str().unwrap_or("the service"),
                    if e["expired"] == true { "EXPIRED, and was due" } else { "expires" },
                    e["days_left"]
                );
            }
        }
        let (due, rotate, expired, vault) = {
            let state = self.state.read();
            let meta = &state.meta;
            let due: Vec<(String, u32, Backend)> = meta
                .keys
                .values()
                .filter(|k| k.state == KeyState::PendingDestruction && k.destroy_after <= now)
                .map(|k| (k.id.clone(), k.latest, k.backend))
                .collect();
            let rotate: Vec<String> = meta
                .keys
                .values()
                .filter(|k| k.state == KeyState::Enabled)
                .filter(|k| {
                    (k.rotate_days > 0 && now - k.rotated_at >= k.rotate_days as i64 * DAY_US)
                        || state.hsm_wraps.get(&(k.id.clone(), k.latest)).is_some_and(|n| *n >= HSM_WRAP_LIMIT)
                })
                .map(|k| k.id.clone())
                .collect();
            let expired: Vec<String> = meta.pending.values().filter(|p| p.expires_at < now).map(|p| p.id.clone()).collect();
            (due, rotate, expired, meta.vault.clone())
        };
        for (id, latest, backend) in due {
            let _one = self.admin.lock().await;
            let result = async {
                match backend {
                    Backend::Software => {
                        self.store.secrets_verb(&vault, "DELETE", &id, latest).await?;
                        self.store.secrets_verb(&vault, "PURGE", &id, latest).await?;
                    }
                    Backend::Hsm => {
                        let hsm = self.provider.hsm().ok_or("the master key's token is not available")?;
                        for v in 1..=latest {
                            hsm.destroy(&crypto::hsm_label(&id, v))?;
                        }
                    }
                }
                let mut next = self.state.read().meta.clone();
                next.epoch += 1;
                if let Some(k) = next.keys.get_mut(&id) {
                    k.state = KeyState::Destroyed;
                }
                next.recovery.retain(|name, _| !name.starts_with(&format!("kms/{id}/")));
                self.commit(next).await
            }
            .await;
            let (outcome, detail) = match &result {
                Ok(()) => ("ok", format!("{latest} version(s) erased")),
                Err(e) => {
                    self.metrics.sweep_failures.fetch_add(1, Ordering::Relaxed);
                    ("error", e.clone())
                }
            };
            self.state.write().materials.retain(|(k, _), _| *k != id);
            self.service_event(&id, latest, "destroy", outcome, &detail).await;
        }
        for id in rotate {
            let _one = self.admin.lock().await;
            let result = self.run_op("key.rotate", &json!({ "key": id }), None).await;
            let (outcome, detail) = match &result {
                Ok((_, d)) => ("ok", d.clone()),
                Err(e) => {
                    self.metrics.sweep_failures.fetch_add(1, Ordering::Relaxed);
                    ("error", e.clone())
                }
            };
            let v = self.state.read().meta.keys.get(&id).map_or(0, |k| k.latest);
            self.service_event(&id, v, "rotate", outcome, &detail).await;
        }
        // What a rekey left in an earlier vault, once that vault lets go of it.
        let retired: Vec<crate::state::RetiredVault> = {
            let state = self.state.read();
            let wait = self.config.destroy_min_days as i64 * DAY_US;
            state.meta.retired_vaults.iter().filter(|r| r.at_us + wait <= now).cloned().collect()
        };
        for r in retired {
            let _one = self.admin.lock().await;
            let mut left = Vec::new();
            for name in &r.secrets {
                if let Err(e) = self.store.erase_secret(&r.vault, name).await {
                    left.push(format!("{name}: {e}"));
                }
            }
            if !left.is_empty() {
                self.metrics.sweep_failures.fetch_add(1, Ordering::Relaxed);
                self.service_event("", 0, "vault.purge", "error", &format!("{}: {} secret(s) not purged ({})", r.vault, left.len(), left[0])).await;
                continue;
            }
            let mut next = self.state.read().meta.clone();
            next.epoch += 1;
            next.retired_vaults.retain(|x| x.vault != r.vault);
            match self.commit(next).await {
                Ok(()) => self.service_event("", 0, "vault.purge", "ok", &format!("{}: {} secret(s) purged", r.vault, r.secrets.len())).await,
                Err(e) => log::warn!("the purged vault {} is still listed: {e}", r.vault),
            }
        }
        if !expired.is_empty() {
            let _one = self.admin.lock().await;
            let mut next = self.state.read().meta.clone();
            next.epoch += 1;
            for id in &expired {
                next.pending.remove(id);
            }
            if let Err(e) = self.commit(next).await {
                log::warn!("expired pending requests were not removed: {e}");
            } else {
                self.service_event("", 0, "pending.expire", "ok", &format!("{} expired", expired.len())).await;
            }
        }
        self.write_mark();
    }

    async fn service_event(&self, key: &str, version: u32, op: &str, outcome: &str, detail: &str) {
        let rid = crypto::random_hex(16);
        if let Err(e) = self
            .audit(Event { request_id: &rid, identity: "service", credential: "sweep", peer: "local", key_id: key, key_version: version, operation: op, outcome, detail, ..Default::default() })
            .await
        {
            log::error!("the audit of {op} {key} could not be written: {e}");
        }
        log::info!("request_id={rid} identity=service op={op} key={key} outcome={outcome} detail={detail}");
    }
}

/// What ends within `warn_days` (or ended less than that long ago and was
/// not revoked): certificates, tokens, and the CA certificates themselves.
fn expiring_in(meta: &Meta, now: i64, warn_days: u32) -> Vec<serde_json::Value> {
    let window = warn_days as i64 * DAY_US;
    let near = |end: i64| end != 0 && end - now <= window && now - end <= window;
    let entry = |kind: &str, id: String, identity: Option<&str>, end: i64| {
        json!({
            "kind": kind, "id": id, "identity": identity, "expires_at_us": end,
            "days_left": (end - now).div_euclid(DAY_US), "expired": end <= now,
        })
    };
    let mut out: Vec<(i64, serde_json::Value)> = Vec::new();
    for c in meta.certs.values().filter(|c| c.revoked_at == 0 && near(c.not_after)) {
        out.push((c.not_after, entry("certificate", format!("sha256:{}", c.fingerprint), Some(&c.identity), c.not_after)));
    }
    for t in meta.tokens.values().filter(|t| t.revoked_at == 0 && near(t.expires_at)) {
        out.push((t.expires_at, entry("token", t.id.clone(), Some(&t.identity), t.expires_at)));
    }
    for hex in meta.ca_roots() {
        let Some(der) = crypto::unhex(hex) else { continue };
        if let Some(end) = crate::ca::not_after_micros(&der).filter(|end| near(*end)) {
            out.push((end, entry("ca", format!("sha256:{}", crypto::sha256_hex(&der)), None, end)));
        }
    }
    out.sort_by_key(|(end, _)| *end);
    out.into_iter().map(|(_, v)| v).collect()
}

/// The key `key_id` if `who` may use it for `op` in `context`, or the refusal.
fn usable<'s>(meta: &'s Meta, who: &Principal, key_id: &str, op: &str, context: &str) -> Result<&'s KeyMeta, Outcome> {
    if !state::valid_name(key_id) {
        return Err(Outcome::Malformed("not a key id"));
    }
    let Some(key) = meta.keys.get(key_id) else { return Err(Outcome::NotFound("no such key")) };
    if !meta.allowed(key_id, &who.identity, op, context) {
        return Err(Outcome::Denied(if meta.has_grant(key_id, &who.identity) { "not granted for this operation or context" } else { "not granted" }));
    }
    match key.state {
        KeyState::Enabled => Ok(key),
        KeyState::Disabled => Err(Outcome::Denied("key disabled")),
        KeyState::PendingDestruction => Err(Outcome::Denied("key scheduled for destruction")),
        KeyState::Destroyed => Err(Outcome::NotFound("key destroyed")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta_with(cert_end: i64, token_end: i64) -> (Meta, Vec<u8>, &'static str) {
        let der = b"a certificate".to_vec();
        let fp = crypto::sha256_hex(&der);
        let mut meta = Meta::default();
        meta.certs.insert(
            fp.clone(),
            Cert { fingerprint: fp, identity: "app".into(), subject: "CN=app".into(), serial: "01".into(), not_after: cert_end, issued_at: 1, revoked_at: 0, ca: String::new() },
        );
        let token = "rdbkms_token";
        let hash = crypto::sha256_hex(token.as_bytes());
        meta.tokens.insert(hash.clone(), Token { id: "t1".into(), identity: "app".into(), hash, issued_at: 1, revoked_at: 0, expires_at: token_end });
        (meta, der, token)
    }

    /// An expired credential is 503 (the client stays open and says why); a
    /// revoked or unknown one is a refusal (the client closes).
    #[test]
    fn an_expired_credential_is_unavailable_and_a_revoked_one_is_refused() {
        let now = 1_000 * DAY_US;
        let (mut meta, der, token) = meta_with(now + 10 * DAY_US, now + 3 * DAY_US);
        let ok = Service::authenticate_in(&meta, true, Some(&der), Some(token), now).unwrap();
        assert_eq!(ok.identity, "app");
        assert_eq!(ok.expires_at, now + 3 * DAY_US, "the first of the two ends");
        assert_eq!(Service::authenticate_in(&meta, true, Some(&der), None, now).unwrap().expires_at, now + 10 * DAY_US);

        // The token's end passes: 503, whatever else is presented.
        let later = now + 4 * DAY_US;
        let e = Service::authenticate_in(&meta, false, None, Some(token), later).unwrap_err();
        assert!(matches!(e, Outcome::Expired("token expired")), "{e:?}");
        assert_eq!((e.status(), e.kind()), (503, "expired"));
        let e = Service::authenticate_in(&meta, true, Some(&der), Some(token), later).unwrap_err();
        assert_eq!(e.status(), 503);
        // The certificate's too (the TLS handshake refuses it first; this is
        // the second check).
        let e = Service::authenticate_in(&meta, true, Some(&der), None, now + 11 * DAY_US).unwrap_err();
        assert!(matches!(e, Outcome::Expired("certificate expired")), "{e:?}");

        // Revoked: a refusal, expired or not.
        meta.tokens.values_mut().for_each(|t| t.revoked_at = now);
        let e = Service::authenticate_in(&meta, false, None, Some(token), later).unwrap_err();
        assert_eq!((e.status(), e.kind()), (401, "unauthenticated"));
        meta.certs.values_mut().for_each(|c| c.revoked_at = now);
        assert_eq!(Service::authenticate_in(&meta, true, Some(&der), None, now).unwrap_err().status(), 403);
        // Unknown ones too.
        assert_eq!(Service::authenticate_in(&meta, false, None, Some("rdbkms_other"), now).unwrap_err().status(), 401);
        assert_eq!(Service::authenticate_in(&meta, true, Some(b"another"), None, now).unwrap_err().status(), 403);
        assert_eq!(Service::authenticate_in(&meta, true, None, None, now).unwrap_err().status(), 401);
    }

    #[test]
    fn what_is_about_to_expire_is_listed_soonest_first() {
        let now = 1_000 * DAY_US;
        let (mut meta, _, _) = meta_with(now + 20 * DAY_US, now + 5 * DAY_US);
        let list = expiring_in(&meta, now, 30);
        assert_eq!(list.len(), 2, "{list:?}");
        assert_eq!((list[0]["kind"].as_str(), list[0]["days_left"].as_i64(), list[0]["expired"].as_bool()), (Some("token"), Some(5), Some(false)));
        assert_eq!(list[1]["kind"], "certificate");
        // Outside the window: nothing. Just expired: still listed, as expired.
        assert!(expiring_in(&meta, now, 3).is_empty());
        let list = expiring_in(&meta, now + 6 * DAY_US, 30);
        assert_eq!((list[0]["kind"].as_str(), list[0]["expired"].as_bool(), list[0]["days_left"].as_i64()), (Some("token"), Some(true), Some(-1)));
        // Long expired, or revoked: no longer anyone's concern.
        assert_eq!(expiring_in(&meta, now + 40 * DAY_US, 30).len(), 1);
        meta.certs.values_mut().for_each(|c| c.revoked_at = now);
        meta.tokens.values_mut().for_each(|t| t.revoked_at = now);
        assert!(expiring_in(&meta, now, 30).is_empty());
    }
}
