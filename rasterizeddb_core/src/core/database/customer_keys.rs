//! The catalogue's side of customer-controlled databases
//! (docs/customer-keys.md): their keys unlocked at open, an encrypted
//! directory at `CREATE DATABASE … ENCRYPTION KEY`, the key forgotten at
//! `DROP`, `ALTER DATABASE … ENCRYPTION`, and a revoked key closing its
//! database while the server runs.

use std::path::{Path, PathBuf};
use std::time::Duration;

use super::*;
use crate::core::tde::{self, switch::Target};

/// Unlocks the root's customer-controlled databases (`tde::prepare_root`):
/// the key services are network calls, made off the runtime.
pub(super) async fn prepare(root: &str) -> Result<(), String> {
    let root = PathBuf::from(root);
    tokio::task::spawn_blocking(move || tde::prepare_root(&root))
        .await
        .map_err(|e| format!("unlocking the customer-controlled databases panicked: {e}"))?
}

/// How often a running database's key is asked for again, so a revocation at
/// the customer's key service closes it within this long.
static KEY_CHECK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn key_check_interval() -> Duration {
    let set = KEY_CHECK.load(std::sync::atomic::Ordering::Relaxed);
    if set > 0 {
        return Duration::from_millis(set);
    }
    let secs = std::env::var("RDB_TDE_KEY_CHECK_SECS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(300);
    Duration::from_secs(secs.max(1))
}

/// Overrides the key check's interval (tests).
pub fn set_key_check_interval(interval: Duration) {
    KEY_CHECK.store(interval.as_millis().max(1) as u64, std::sync::atomic::Ordering::Relaxed);
}

impl DatabaseCatalog {
    fn tde_root(&self) -> Result<&Path, String> {
        self.root
            .as_deref()
            .map(Path::new)
            .ok_or_else(|| "an in-memory catalogue has no customer-controlled databases".to_string())
    }

    /// Refusals a create owes before anything is made.
    pub(super) fn check_create_encryption(&self, name: &str, encryption: Option<&str>) -> Result<(), String> {
        let Some(root) = self.root.as_deref().map(Path::new) else {
            return match encryption {
                Some(_) => Err("an in-memory database cannot be customer-controlled".to_string()),
                None => Ok(()),
            };
        };
        // A closed one keeps its name: a database made over it would be made
        // in its (encrypted, unreadable) directory.
        if !self.databases.contains_key(name) && tde::is_customer_controlled(root, name) {
            return Err(format!(
                "database \"{name}\" exists but is closed: {}",
                tde::locked_reason(root, name).unwrap_or_else(|| "its key is not held".to_string())
            ));
        }
        if tde::switch::in_progress(root, name) {
            return Err(format!("database \"{name}\" is being switched between modes"));
        }
        if encryption.is_some() {
            validate_name(name)?;
            if name == self.default_name {
                return Err("the default database is the catalogue root and cannot be customer-controlled".into());
            }
            if self.fixed {
                return Err(format!("this listener serves the one database \"{}\"", self.default_name));
            }
            if self.replicating() {
                return Err(
                    "a customer-controlled database cannot be made on a replicating node: replication would carry \
                     its rows to the peers outside its key"
                        .to_string(),
                );
            }
        }
        Ok(())
    }

    pub(super) async fn make_encrypted_dir(&self, name: &str, provider: &str) -> Result<(), String> {
        if self.databases.contains_key(name) {
            return Err(format!("database \"{}\" already exists", name));
        }
        let root = self.tde_root()?.to_path_buf();
        let (name, provider) = (name.to_string(), provider.to_string());
        tokio::task::spawn_blocking(move || tde::create_database_dir(&root, &name, &provider).map(|_| ()))
            .await
            .map_err(|e| format!("making the encrypted directory panicked: {e}"))?
    }

    /// Undoes [`Self::make_encrypted_dir`] for a create that failed after it.
    /// The directory is this create's own: `make_encrypted_dir` refuses one
    /// that exists, so no other create can have made it.
    pub(super) fn unmake_encrypted_dir(&self, name: &str) {
        let Ok(root) = self.tde_root() else { return };
        if self.databases.contains_key(name) {
            return;
        }
        let dir = root.join(name);
        let _ = crate::core::wal::remove_for(&dir.to_string_lossy());
        remove_eventually(&dir);
        tde::forget(root, name);
    }

    /// `DROP DATABASE` of a customer-controlled database that is closed:
    /// its files go (removing needs no key), then its record. `None` when
    /// `name` is not one.
    pub(super) fn drop_locked(&self, name: &str) -> Option<Result<(), String>> {
        let root = Path::new(self.root.as_deref()?);
        if !tde::is_customer_controlled(root, name) || self.databases.contains_key(name) {
            return None;
        }
        if name == self.default_name {
            return None;
        }
        // As in `drop_unrecorded`.
        #[cfg(feature = "sharding_raft")]
        if let Err(e) = crate::core::shard::raft_apply::note_dropped(root, name) {
            return Some(Err(format!("could not drop database \"{name}\": {e}")));
        }
        let dir = root.join(name);
        let _ = crate::core::wal::remove_for(&dir.to_string_lossy());
        crate::core::storage_providers::file_sync::forget_directory_failure(&dir.to_string_lossy());
        remove_eventually(&dir);
        tde::forget(root, name);
        info!("Dropped closed customer-controlled database \"{}\"", name);
        #[cfg(feature = "storage_pools")]
        log::warn!(
            "which files \"{name}\" had in additional storage locations cannot be read without its key: any there stay, \
             for the operator to delete"
        );
        Some(Ok(()))
    }

    /// Whether `name` is customer-controlled (open or closed).
    pub fn is_customer_controlled(&self, name: &str) -> bool {
        self.root.as_deref().is_some_and(|root| tde::is_customer_controlled(Path::new(root), name))
    }

    /// The customer-controlled databases that are open, by name: what a server
    /// taking this one's place must be able to open (`tde::try_keys`,
    /// `tde::replacement_refused`).
    pub fn open_customer_databases(&self) -> Vec<String> {
        let Some(root) = self.root.as_deref().map(Path::new) else { return Vec::new() };
        self.names().into_iter().filter(|name| tde::is_customer_controlled(root, name)).collect()
    }

    /// `SHOW DATABASE ENCRYPTION`.
    pub fn encryption_listing(&self) -> Vec<EncryptionListing> {
        let Some(root) = self.root.as_deref().map(Path::new) else {
            return self
                .names()
                .into_iter()
                .map(|database| EncryptionListing { database, mode: "managed", provider: String::new(), detail: String::new() })
                .collect();
        };
        let mut names = self.names();
        for name in tde::recorded(root) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names.sort();
        names
            .into_iter()
            .map(|database| {
                let record = tde::Record::read(root, &database).ok().flatten();
                match record {
                    None => EncryptionListing { database, mode: "managed", provider: String::new(), detail: String::new() },
                    Some(record) => {
                        let provider = tde::redact_uri(&record.provider);
                        match tde::unlocked(root, &database) {
                            Some(held) => EncryptionListing {
                                database,
                                mode: "customer",
                                provider,
                                detail: format!("fscrypt key {}", tde_hex(&held.identifier)),
                            },
                            None => {
                                let detail = tde::locked_reason(root, &database)
                                    .unwrap_or_else(|| "its key is not held".to_string());
                                EncryptionListing { database, mode: "closed", provider, detail }
                            }
                        }
                    }
                }
            })
            .collect()
    }

    /// `ALTER DATABASE name ENCRYPTION …`. Returns what was done, for the
    /// notice.
    pub async fn alter_encryption(&self, name: &str, current: &str, change: EncryptionChange) -> Result<String, String> {
        let root = self.tde_root()?.to_path_buf();
        if name == self.default_name {
            return Err("the default database is the catalogue root and cannot be customer-controlled".into());
        }
        let customer = tde::is_customer_controlled(&root, name);
        match change {
            EncryptionChange::Key(provider) if customer => {
                if !self.databases.contains_key(name) {
                    return Err(format!("database \"{name}\" is closed: its current key must unwrap to be rewrapped"));
                }
                let (r, n, p) = (root.clone(), name.to_string(), provider.clone());
                tokio::task::spawn_blocking(move || tde::rewrap(&r, &n, &p))
                    .await
                    .map_err(|e| format!("rewrapping panicked: {e}"))??;
                Ok(format!("the data key of \"{name}\" is now wrapped by {}", tde::redact_uri(&provider)))
            }
            EncryptionChange::Key(provider) => self.switch_mode(name, current, Target::Customer, Some(provider)).await,
            EncryptionChange::Rotate if customer => {
                let record = tde::Record::read(&root, name)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("database \"{name}\" has no key record"))?;
                self.switch_mode(name, current, Target::Customer, Some(record.provider)).await
            }
            EncryptionChange::Rotate => Err(format!("database \"{name}\" is not customer-controlled")),
            EncryptionChange::None if customer => self.switch_mode(name, current, Target::Managed, None).await,
            EncryptionChange::None => Ok(format!("database \"{name}\" is already managed")),
            EncryptionChange::Reopen => self.reopen_locked(name).await,
        }
    }

    /// A closed customer-controlled database whose key the customer granted
    /// again: unlocked and served, without a restart.
    async fn reopen_locked(&self, name: &str) -> Result<String, String> {
        let root = self.tde_root()?.to_path_buf();
        if self.databases.contains_key(name) {
            return Ok(format!("database \"{name}\" is open"));
        }
        if !tde::is_customer_controlled(&root, name) {
            return Err(format!("database \"{name}\" does not exist"));
        }
        let (r, n) = (root.clone(), name.to_string());
        tokio::task::spawn_blocking(move || tde::unlock(&r, &n).map(|_| ()))
            .await
            .map_err(|e| format!("unlocking panicked: {e}"))??;
        self.attach(name).await?;
        Ok(format!("database \"{name}\" is open again"))
    }

    /// The fresh copy a mode switch is (`tde::switch`): the database is
    /// closed (refused while anyone is connected), copied into a staging
    /// directory in the new mode, the copy opened once to prove it, and the
    /// two swapped around the commit point. Any failure before the commit
    /// puts the old database back as it was.
    async fn switch_mode(&self, name: &str, current: &str, target: Target, provider: Option<String>) -> Result<String, String> {
        #[cfg(not(feature = "db_branching"))]
        {
            let _ = (current, target, provider);
            return Err(format!("switching \"{name}\" between modes needs the db_branching feature's copy"));
        }
        #[cfg(feature = "db_branching")]
        {
            let root = self.tde_root()?.to_path_buf();
            if target == Target::Customer && self.replicating() {
                return Err(
                    "a database on a replicating node cannot become customer-controlled: replication would carry \
                     its rows to the peers outside its key"
                        .to_string(),
                );
            }
            {
                let entry = self.databases.get(name).ok_or_else(|| format!("database \"{name}\" does not exist"))?;
                let attached = entry.sessions.load(Ordering::Acquire);
                if name == current || attached > 0 {
                    return Err(format!(
                        "cannot switch the mode of \"{name}\" while sessions are connected to it (including this one)"
                    ));
                }
            }
            let (r, n, p) = (root.clone(), name.to_string(), provider.clone());
            let sw = tokio::task::spawn_blocking(move || tde::switch::begin(&r, &n, target, p.as_deref()))
                .await
                .map_err(|e| format!("the mode switch panicked: {e}"))??;
            let final_dir = root.join(name);
            let abandon = |why: String| {
                if let Err(e) = tde::switch::abandon(&root, name) {
                    warn!("the abandoned mode switch of \"{name}\" left files behind: {e}");
                }
                why
            };

            // Closed before the copy, so the copy is of everything committed
            // and nothing is written after it.
            if let Some(database) = self.get(name) {
                branch::record_counters(&database).await;
            }
            let old = self.detach(name, current, "switch the mode of").map_err(&abandon)?;
            drop(old);
            branch::released(&final_dir).await;

            let built = async {
                branch::copy_live(&final_dir, &sw.staging, &final_dir, 1)
                    .await
                    .map_err(|e| format!("could not copy \"{name}\": {e}"))?;
                // Opened once where it stands, to prove the copy before it
                // replaces anything.
                let staged = sw.staging.to_string_lossy().into_owned();
                let probe = Database::try_new_named(&staged, false, name)
                    .await
                    .map_err(|e| format!("the copy of \"{name}\" would not open: {e}"))?;
                drop(probe);
                branch::released(&sw.staging).await;
                branch::forget_directory(&sw.staging);
                Ok::<(), String>(())
            }
            .await;
            if let Err(e) = built {
                branch::forget_directory(&sw.staging);
                let e = abandon(e);
                let _ = self.attach(name).await;
                return Err(e);
            }

            branch::forget_directory(&final_dir);
            // The swap under the relocation gate, as a promotion's rename is
            // (`adopt_directory`): a snapshot copying the root meanwhile
            // would list the old directory's files and find them gone, or
            // name the new one's with no bytes. Released before any attach,
            // whose open must not queue behind a waiting snapshot holding it.
            let gate = crate::core::backup::relocation_permit().await;
            if let Err(e) = crate::core::sync_path::rename_when_released(&final_dir, &sw.retiring) {
                drop(gate);
                let e = abandon(format!("could not set \"{name}\" aside: {e}"));
                let _ = self.attach(name).await;
                return Err(e);
            }
            crate::core::sync_path::report_failed_sync("the directory entry", &final_dir, crate::core::wal::sync_parent_dir(&final_dir));
            let (r, sw) = (root.clone(), sw);
            let commit = {
                let r = r.clone();
                let swr = tde::switch::Switch {
                    name: sw.name.clone(),
                    target: sw.target,
                    staging: sw.staging.clone(),
                    retiring: sw.retiring.clone(),
                    identifier: sw.identifier,
                };
                tokio::task::spawn_blocking(move || tde::switch::commit(&r, &swr))
                    .await
                    .map_err(|e| format!("the mode switch panicked: {e}"))
                    .and_then(|r| r)
            };
            if let Err(e) = commit {
                let _ = std::fs::rename(&sw.retiring, &final_dir);
                drop(gate);
                let e = abandon(format!("the mode switch of \"{name}\" did not commit: {e}"));
                let _ = self.attach(name).await;
                return Err(e);
            }
            // Committed: from here a crash or a failure completes forward
            // (`tde::switch::recover` at the next start).
            crate::core::sync_path::rename_when_released(&sw.staging, &final_dir).map_err(|e| {
                format!(
                    "the mode switch of \"{name}\" committed but its copy could not be moved into place ({e}); \
                     it completes at the next start"
                )
            })?;
            crate::core::sync_path::report_failed_sync("the directory entry", &final_dir, crate::core::wal::sync_parent_dir(&final_dir));
            drop(gate);
            self.attach(name).await?;
            if let Err(e) = tde::switch::finish(&r, name) {
                warn!("the mode switch of \"{name}\" is done but its intent could not be removed: {e}");
            }
            branch::released(&sw.retiring).await;
            remove_eventually(&sw.retiring);
            Ok(match target {
                Target::Customer => format!(
                    "database \"{name}\" is customer-controlled: encrypted under a fresh data key wrapped by {}",
                    tde::redact_uri(provider.as_deref().unwrap_or(""))
                ),
                Target::Managed => format!("database \"{name}\" is managed: its files are no longer encrypted"),
            })
        }
    }

    /// The customer revoked `name`'s key while it ran: it stops being
    /// served at once, its key leaves the kernel, and its files read as
    /// `ENOKEY` once the sessions already in it end (their open files and
    /// maps keep the key's removal incomplete until then).
    pub fn close_revoked(&self, name: &str, why: &str) {
        let Ok(root) = self.tde_root() else { return };
        close_revoked_in(&self.databases, root, name, why);
    }

    /// Asks each open customer-controlled database's key service for its key
    /// again, every [`key_check_interval`]: a key refused closes its
    /// database ([`Self::close_revoked`]); a service that does not answer
    /// leaves it open, since that may be a moment's outage. Holds the
    /// catalogue's map weakly, so it ends with the catalogue.
    pub(super) fn watch_keys(&self) {
        let Some(root) = self.root.clone() else { return };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let weak = StdArc::downgrade(&self.databases);
        tokio::spawn(async move {
            let root = PathBuf::from(root);
            loop {
                tokio::time::sleep(key_check_interval()).await;
                let Some(databases) = weak.upgrade() else { return };
                for name in tde::recorded(&root) {
                    if tde::unlocked(&root, &name).is_none() || !databases.contains_key(&name) {
                        continue;
                    }
                    let (r, n) = (root.clone(), name.clone());
                    let verdict = tokio::task::spawn_blocking(move || tde::verify(&r, &n)).await;
                    match verdict {
                        Ok(Ok(())) => {}
                        Ok(Err(tde::kek::KekError::Denied(why))) => {
                            close_revoked_in(&databases, &root, &name, &format!("its key was revoked: {why}"));
                        }
                        Ok(Err(e)) => warn!("The key of database \"{name}\" could not be checked: {e}"),
                        Err(e) => warn!("Checking the key of database \"{name}\" panicked: {e}"),
                    }
                }
            }
        });
    }
}

fn close_revoked_in(databases: &DashMap<String, Entry, ahash::RandomState>, root: &Path, name: &str, why: &str) {
    if let Some((_, entry)) = databases.remove(name) {
        entry.database.stop_replication();
        crate::core::rql::sequence::forget_database(entry.database.id);
    }
    let dir = root.join(name);
    let _ = crate::core::wal::remove_for(&dir.to_string_lossy());
    log::error!("Database \"{name}\" is closed: {why}");
    let identifier = tde::unlocked(root, name).map(|u| u.identifier);
    if !tde::lock(root, name, why) {
        if let Some(id) = identifier {
            tde::finish_removal_later(root, id);
        }
    }
}

fn tde_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
