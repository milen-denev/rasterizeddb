//! RasterizedDB enterprise features (licensed: see LICENSE).
//!
//! Implements the GPL hooks of `rasterizeddb_core::core::policy_hooks`:
//! - [`tenancy::StrictTenancy`], strict tenant mode for database-as-a-service
//!   (sharding-plan.md §4.10, T1–T10);
//! - [`placement::LabelPlacement`], placement policies over shard labels
//!   (enterprise segregation), and the per-user-shard placement list.
//!
//! [`install`] reads one configuration file and installs both, once, at
//! start-up, before the first session.

#[cfg(feature = "segregation_policies")]
pub mod admission;
pub mod placement;
#[cfg(feature = "tenant_isolation")]
pub mod tenancy;
#[cfg(feature = "tenant_isolation")]
pub mod tenants;
pub mod privacy;
pub mod gate;

#[cfg(feature = "ledger")]
pub mod ledger;
#[cfg(feature = "ledger")]
mod server_names;
#[cfg(feature = "encryption")]
pub mod crypto;
#[cfg(feature = "vault")]
pub mod vault;
#[cfg(feature = "vault")]
pub mod columns;

mod config;

pub use config::EnterpriseConfig;

/// Installs the hooks that hold whatever the configuration says: the ledger
/// guard. Called before the first catalogue opens, with or without an
/// enterprise configuration file, so a ledger table is never opened
/// unguarded by an enterprise build.
pub fn install_always() -> Result<(), String> {
    #[cfg(feature = "ledger")]
    ledger::install()?;
    // After the ledger guard: the cipher reads vault policies through it.
    #[cfg(feature = "vault")]
    columns::install()?;
    Ok(())
}

/// Puts `text` in place of the operator's file at `path`, whole: written
/// beside it, synced and renamed over it. The file beside it has a name
/// nobody can guess, and is only ever made, never opened: at a fixed one
/// (`tenants.tmp`) anything planted there stopped every change of a tenant.
pub(crate) fn replace_file(path: &std::path::Path, text: &[u8]) -> Result<(), String> {
    use std::hash::{BuildHasher, Hasher};
    use std::io::Write;
    // Keyed by the system's random bytes, anew for every thread.
    let name = std::collections::hash_map::RandomState::new().build_hasher().finish();
    let tmp = path.with_extension(format!("{name:016x}.tmp"));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    let written = f.write_all(text).and_then(|()| f.sync_all());
    drop(f);
    written.and_then(|()| std::fs::rename(&tmp, path)).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("{}: {e}", path.display())
    })
}

/// Installs the enterprise hooks described by the configuration file at
/// `path` (see [`EnterpriseConfig::parse`]).
pub fn install(path: &std::path::Path) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let cfg = EnterpriseConfig::parse(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    // Before the tenancy policy: its statement check and tenant statements
    // read it.
    let admission_file = cfg.admission_file.clone().or_else(|| cfg.tenants_file.as_ref().map(|t| t.with_extension("admission")));
    admission::install(cfg.admission.clone(), admission_file)?;
    #[cfg(feature = "tenant_isolation")]
    if cfg.tenant_mode_strict {
        rasterizeddb_core::core::policy_hooks::install_tenancy(Box::new(tenancy::StrictTenancy::new(&cfg)?))?;
        log::info!("strict tenant mode: process administration only in \"{}\"", cfg.operator_database);
    }
    #[cfg(feature = "ledger")]
    {
        if let Some(dir) = &cfg.ledger_dir {
            ledger::store::set_ledger_dir(dir.clone());
        }
        for sink in &cfg.ledger_anchors {
            ledger::anchor::add_global_sink(sink.clone());
        }
        for (_, uri) in &cfg.vault_keys {
            server_names::configure_provider(uri.clone());
        }
    }
    #[cfg(feature = "segregation_policies")]
    rasterizeddb_core::core::policy_hooks::install_placement(Box::new(placement::LabelPlacement::open(&cfg)?))?;
    Ok(())
}
