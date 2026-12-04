//! Disaster recovery from the escrow.
//!
//! The case it is for: the store's backup survived, but what unwraps it did
//! not. A TPM-bound root or master key died with its machine, an HSM was
//! lost, an OVHcloud KMS key was deleted. The vault's secrets then cannot be
//! opened (its data keys are wrapped by the lost root), and the master key
//! cannot be unwrapped by its provider.
//!
//! What still opens: `kms_master.escrowed`, the master key wrapped to the
//! escrow's public key, whose private half was kept offline; and the
//! metadata's recovery copies (every software key version and the CA's key,
//! sealed under a key derived from the master key). From those:
//!
//! 1. the master key, from the escrow's private key, checked against its
//!    check value;
//! 2. the metadata, its MAC checked;
//! 3. a new vault (`kms_vault_r<epoch>`) under this configuration's
//!    `root_key`, and every recovery copy sealed into it again;
//! 4. the master key wrapped under this configuration's `master_key`;
//! 5. a new metadata version naming the new vault, and an audit row.
//!
//! HSM-backed keys are not in the escrow (they never leave their token):
//! they come back only with the token's own backup.
//!
//! The escrow's private key comes from its file, or from enough of the
//! shares it was split into (`--escrow-share`, see [`crate::shares`]): put
//! together in locked memory, never written.

use std::path::Path;
use std::time::Duration;

use rasterizeddb_enterprise::crypto::KeyProvider;
use serde_json::json;

use crate::config::Config;
use crate::crypto;
use crate::master::Master;
use crate::state::{Backend, KeyState, now_micros};
use crate::store::{self, AuditRow, MasterRow, Store};

pub async fn run(config_path: &Path, escrow: &rasterizeddb_enterprise::crypto::pqc::MlKemKey) -> Result<serde_json::Value, String> {
    let config = Config::load(config_path)?;
    if let Some(dir) = &config.state_dir {
        // The service must not be running against this store.
        let path = dir.join("kms.lock");
        if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&path) {
            use std::os::unix::io::AsRawFd;
            if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                return Err("the key service is running: stop it first".to_string());
            }
        }
    }
    let store = Store::connect(&config.store, config.store_role.as_deref(), Duration::from_secs(60)).await?;
    // The metadata names the master key generation it is signed under; it
    // is trusted only once its MAC holds under that key.
    let (meta, canonical, mac) = store.load_meta().await?.ok_or("the store has no key metadata")?;
    let row = store
        .master(meta.generation())
        .await?
        .ok_or_else(|| format!("the store has no master key record of generation {}", meta.generation()))?;
    if row.escrowed.is_empty() {
        return Err("the master key was never escrowed (no escrow_key was configured): nothing to recover from".to_string());
    }
    let mk = escrow.unwrap(&row.escrowed).map_err(|e| format!("the escrow's private key does not open the master key: {e}"))?;
    let master = Master::new(&mk, meta.generation())?;
    if !master.check_ok(&row.check_value) {
        return Err("the escrowed key is not this store's master key".to_string());
    }
    if !master.meta_ok(&canonical, &mac) {
        return Err("the key metadata is not signed by the master key: it was altered".to_string());
    }
    let master = master.with_retired(&meta.retired_audit_keys)?;
    let vault = format!("kms_vault_r{}_{}", meta.epoch + 1, crypto::random_hex(4));
    store.ensure_vault(&vault, &config.root_key, config.destroy_min_days).await?;

    let mut restored = 0usize;
    let mut missing = Vec::new();
    // The issuing CA's key, and a prepared next CA's.
    for name in meta.ca_key_names() {
        let sealed = meta.recovery.get(&name).ok_or_else(|| format!("the CA key {name} has no recovery copy"))?;
        let ca_key = master.open_recovery(&name, &crypto::unhex(sealed).ok_or("not hex")?)?;
        store.put_secret(&vault, &name, &master.seal("ca", &name, &ca_key)?).await?;
    }
    for k in meta.keys.values() {
        if k.backend != Backend::Software || k.state == KeyState::Destroyed {
            continue;
        }
        for v in 1..=k.latest {
            let name = store::secret_name(&k.id, v);
            let Some(sealed) = meta.recovery.get(&name) else {
                missing.push(name);
                continue;
            };
            let material = master.open_recovery(&name, &crypto::unhex(sealed).ok_or("not hex")?)?;
            store.put_secret(&vault, &name, &master.seal("material", &name, &material)?).await?;
            restored += 1;
        }
        if k.state == KeyState::PendingDestruction {
            store.secrets_verb(&vault, "DELETE", &k.id, k.latest).await?;
        }
    }
    if !missing.is_empty() {
        return Err(format!(
            "{} key version(s) have no recovery copy ({}…): the new vault {vault} is incomplete and is not used",
            missing.len(),
            missing.iter().take(3).cloned().collect::<Vec<_>>().join(", ")
        ));
    }

    // The master key under this configuration's provider.
    let provider = rasterizeddb_enterprise::crypto::provider(&config.master_key).map_err(|e| format!("master_key: {e}"))?;
    let wrapped = provider.wrap(master.key())?;
    store.update_master(&MasterRow { wrapped, provider: provider.describe(), ..row }).await?;

    let mut next = meta.clone();
    next.epoch += 1;
    next.vault = vault.clone();
    store.save_meta(&next, &master.meta_mac(&next.canonical())).await?;

    // The audit: one row, chained and signed like the service's.
    let (seq, hash, _) = store.audit_head(0).await?;
    let mut a = AuditRow {
        seq: seq + 1,
        at_us: now_micros(),
        request_id: crypto::random_hex(16),
        identity: format!("recover:uid={}", unsafe { libc::geteuid() }),
        credential: "escrow".to_string(),
        peer: "local".to_string(),
        operation: "recover".to_string(),
        outcome: "ok".to_string(),
        detail: format!("{restored} key version(s) into {vault}; master key under {}", provider.describe()),
        epoch: next.epoch as i64,
        prev_hash: hash,
        ..Default::default()
    };
    a.hash = a.compute_hash();
    a.mac = master.audit_mac(&a.hash);
    store.append_audit(&a).await?;
    if let Some(dir) = &config.state_dir {
        // The old mark names the store as it was; the recovered one starts it.
        let _ = std::fs::remove_file(dir.join("high-water"));
    }
    // The new vault's keys are files beside it: only a snapshot carries them.
    let backup = if config.key_durability == crate::config::Durability::Backup {
        match store.backup_barrier().await {
            Ok(()) => "a snapshot of the recovered store is in the bucket".to_string(),
            Err(e) => format!("NOT in the backup yet ({e}): run `rasterizeddb_kms admin backup` after the service starts"),
        }
    } else {
        "key_durability local: no backup".to_string()
    };
    Ok(json!({
        "vault": vault,
        "backup": backup,
        "key_versions": restored,
        "master_key": provider.describe(),
        "epoch": next.epoch,
        "next": "start the service; HSM-backed keys come back only from the token's own backup",
    }))
}
