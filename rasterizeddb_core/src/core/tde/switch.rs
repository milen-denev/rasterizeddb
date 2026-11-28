//! A database's switch between "managed" and "customer-controlled", or to a
//! fresh data key: a fresh copy, never an in-place rewrite.
//!
//! fscrypt sets a directory's policy only while it is empty, so a database's
//! files are copied into a new directory encrypted (or not) as the new mode
//! says, and the two swap by renames. The catalogue does the copy and the
//! renames (`DatabaseCatalog::switch_mode`); this module keeps the state that
//! makes the swap crash-consistent:
//!
//! 1. [`begin`]: for a switch to a key, the new record is stored as
//!    `<name>.key.next` first; then the intent `<name>.switch` (target,
//!    staging, retiring); then the staging directory is made. A crash
//!    before the intent leaves a stray `.key.next`, swept here.
//! 2. The catalogue copies the live database into the staging directory,
//!    closes it, and renames its directory to the retiring name.
//! 3. [`commit`]: **the commit point**, one rename in `.rdb_tde`: the new
//!    record over the old (`.key.next` to `.key`), or for a switch to
//!    managed the old record aside (`.key` to `.key.retired-<id>`). A
//!    replaced record is kept as `.key.retired-<id>` too: backups taken
//!    under it are sealed with its key.
//! 4. The catalogue renames staging to the database's name and opens it.
//! 5. [`finish`]: the intent goes, and the retiring copy is removed.
//!
//! [`recover`] (at start, before any key is unlocked) reads the intent: if
//! the commit happened it completes steps 4-5, else it puts the old
//! directory back and discards the staging. Either way the database is
//! whole in exactly one mode.

use std::io;
use std::path::{Path, PathBuf};

use super::{context, kek, next_path, record_path, remove_durably, Record, SWITCH_SUFFIX, TDE_DIR};

const HEADER: &str = "rasterizeddb customer-keys switch 1";
pub const STAGING_PREFIX: &str = ".tde-staging-";
pub const RETIRING_PREFIX: &str = ".tde-retiring-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Customer,
    Managed,
}

pub struct Switch {
    pub name: String,
    pub target: Target,
    pub staging: PathBuf,
    pub retiring: PathBuf,
    /// The new directory's key, for a switch to a key.
    pub identifier: Option<[u8; 16]>,
}

fn intent_path(root: &Path, name: &str) -> PathBuf {
    root.join(TDE_DIR).join(format!("{name}{SWITCH_SUFFIX}"))
}

fn retired_path(root: &Path, name: &str, identifier: &[u8; 16]) -> PathBuf {
    root.join(TDE_DIR).join(format!("{name}.key.retired-{}", super::hex(identifier)))
}

fn write_intent(root: &Path, name: &str, target: Target) -> io::Result<()> {
    use std::io::Write;
    let path = intent_path(root, name);
    let temp = path.with_extension("tmp");
    let text = format!(
        "{HEADER}\nto {}\n",
        match target {
            Target::Customer => "customer",
            Target::Managed => "managed",
        }
    );
    {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(text.as_bytes())?;
        let _synced = crate::core::sync_audit::note("tde.switch", &temp);
        file.sync_all()?;
    }
    std::fs::rename(&temp, &path)?;
    crate::core::wal::sync_parent_dir(&path)
}

fn read_intent(root: &Path, name: &str) -> io::Result<Option<Target>> {
    let text = match std::fs::read_to_string(intent_path(root, name)) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut lines = text.lines();
    if lines.next() != Some(HEADER) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a mode switch intent"));
    }
    match lines.next() {
        Some("to customer") => Ok(Some(Target::Customer)),
        Some("to managed") => Ok(Some(Target::Managed)),
        _ => Err(io::Error::new(io::ErrorKind::InvalidData, "a malformed mode switch intent")),
    }
}

pub fn staging_dir(root: &Path, name: &str) -> PathBuf {
    root.join(format!("{STAGING_PREFIX}{name}"))
}

pub fn retiring_dir(root: &Path, name: &str) -> PathBuf {
    root.join(format!("{RETIRING_PREFIX}{name}"))
}

/// Whether a switch of `name` is in progress (or was interrupted).
pub fn in_progress(root: &Path, name: &str) -> bool {
    intent_path(root, name).exists()
}

/// Steps 1: records the switch and makes the empty staging directory, in the
/// target mode. `provider` is the new key's provider for [`Target::Customer`].
pub fn begin(root: &Path, name: &str, target: Target, provider: Option<&str>) -> Result<Switch, String> {
    if in_progress(root, name) {
        return Err(format!("a mode switch of \"{name}\" is already in progress"));
    }
    let staging = staging_dir(root, name);
    let retiring = retiring_dir(root, name);
    for dir in [&staging, &retiring] {
        if dir.exists() {
            return Err(format!("{} is in the way of the mode switch; move it aside first", dir.display()));
        }
    }
    let mut identifier = None;
    if target == Target::Customer {
        let provider = provider.ok_or("a switch to customer-held keys needs a key provider")?;
        super::check_supported(root)?;
        kek::check_uri(provider)?;
        crate::core::database::incompat::require(root, crate::core::database::incompat::CUSTOMER_KEYS_V1)
            .map_err(|e| format!("could not fence {}: {e}", root.display()))?;
        let data_key = super::new_data_key().map_err(|e| e.to_string())?;
        let wrapped = kek::provider(provider)?
            .wrap(&data_key, &context(name))
            .map_err(|e| super::kek_error(name, e))?;
        let unlocked = super::install_key(root, &data_key, provider).map_err(|e| format!("the kernel would not take the key: {e}"))?;
        drop(data_key);
        let record = Record { database: name.to_string(), provider: provider.to_string(), identifier: unlocked.identifier, wrapped };
        record
            .write_at(&next_path(root, name))
            .map_err(|e| format!("could not store the new key record: {e}"))?;
        identifier = Some(unlocked.identifier);
        // Held under a name of its own until the commit: the database keeps
        // being served under its current key meanwhile.
        super::register(root, &staging_key_name(name), unlocked);
    }
    write_intent(root, name, target).map_err(|e| format!("could not record the mode switch: {e}"))?;
    let made = match identifier {
        Some(id) => super::encrypt_dir_with(&staging, &id),
        None => std::fs::create_dir(&staging).and_then(|()| crate::core::wal::sync_parent_dir(&staging)),
    };
    if let Err(e) = made {
        let _ = abandon(root, name);
        return Err(format!("could not make {}: {e}", staging.display()));
    }
    Ok(Switch { name: name.to_string(), target, staging, retiring, identifier })
}

/// The registry name the new key is held under before the commit.
fn staging_key_name(name: &str) -> String {
    format!("{STAGING_PREFIX}{name}")
}

/// Step 3, the commit point. The database's directory must already be the
/// retiring one.
pub fn commit(root: &Path, switch: &Switch) -> Result<(), String> {
    let name = &switch.name;
    let current = Record::read(root, name).map_err(|e| e.to_string())?;
    match switch.target {
        Target::Customer => {
            if let Some(old) = &current {
                // Kept: backups taken under it are sealed with its key.
                std::fs::copy(record_path(root, name), retired_path(root, name, &old.identifier))
                    .map_err(|e| format!("could not keep the old key record: {e}"))?;
            }
            std::fs::rename(next_path(root, name), record_path(root, name))
                .map_err(|e| format!("could not commit the mode switch: {e}"))?;
        }
        Target::Managed => {
            let old = current.ok_or_else(|| format!("database \"{name}\" is not customer-controlled"))?;
            std::fs::rename(record_path(root, name), retired_path(root, name, &old.identifier))
                .map_err(|e| format!("could not commit the mode switch: {e}"))?;
        }
    }
    crate::core::wal::sync_parent_dir(&record_path(root, name)).map_err(|e| e.to_string())?;
    // The registry follows the record.
    let old = super::unlocked(root, name);
    match switch.target {
        Target::Customer => {
            if let Some(held) = super::unlocked(root, &staging_key_name(name)) {
                let moved = super::Unlocked {
                    identifier: held.identifier,
                    provider: held.provider.clone(),
                    backup_key: held.backup_key.clone(),
                };
                super::register(root, name, moved);
            }
            forget_name(root, &staging_key_name(name));
        }
        Target::Managed => forget_name(root, name),
    }
    if let Some(old) = old {
        if Some(old.identifier) != switch.identifier && !super::remove_kernel_key(root, &old.identifier) {
            super::finish_removal_later(root, old.identifier);
        }
    }
    Ok(())
}

fn forget_name(root: &Path, name: &str) {
    let key = super::key_of(root, name);
    super::OPEN.write().get_or_insert_with(Default::default).remove(&key);
    super::LOCKED.write().get_or_insert_with(Default::default).remove(&key);
}

/// Step 5: the switch is over.
pub fn finish(root: &Path, name: &str) -> io::Result<()> {
    remove_durably(&intent_path(root, name))
}

/// A switch that will not commit (the copy failed, the database would not
/// close): the staging and the new key go, the intent last.
pub fn abandon(root: &Path, name: &str) -> io::Result<()> {
    let staging = staging_dir(root, name);
    if staging.exists() {
        std::fs::remove_dir_all(&staging)?;
    }
    if let Ok(Some(next)) = Record::read_at(&next_path(root, name)) {
        let _ = super::fscrypt::remove_key(root, &next.identifier);
    }
    forget_name(root, &staging_key_name(name));
    remove_durably(&next_path(root, name))?;
    remove_durably(&intent_path(root, name))
}

fn committed(root: &Path, name: &str, target: Target) -> bool {
    match target {
        Target::Customer => !next_path(root, name).exists() && record_path(root, name).exists(),
        Target::Managed => !record_path(root, name).exists(),
    }
}

/// Settles every switch a crash interrupted under `root`. Run before any key
/// is unlocked: it only renames and removes, which need no key.
pub fn recover(root: &Path) -> Result<(), String> {
    let Ok(entries) = std::fs::read_dir(root.join(TDE_DIR)) else {
        return Ok(());
    };
    let mut names = Vec::new();
    let mut strays = Vec::new();
    for entry in entries.filter_map(|e| e.ok()) {
        let file = entry.file_name().to_string_lossy().into_owned();
        if let Some(name) = file.strip_suffix(SWITCH_SUFFIX) {
            names.push(name.to_string());
        } else if let Some(name) = file.strip_suffix(super::NEXT_SUFFIX) {
            strays.push(name.to_string());
        }
    }
    for name in &names {
        let target = read_intent(root, name).map_err(|e| format!("the mode switch of \"{name}\": {e}"))?;
        let Some(target) = target else { continue };
        let final_dir = root.join(name);
        let staging = staging_dir(root, name);
        let retiring = retiring_dir(root, name);
        if committed(root, name, target) {
            log::warn!("Completing the interrupted mode switch of \"{name}\"");
            if staging.exists() {
                if final_dir.exists() {
                    return Err(format!(
                        "the mode switch of \"{name}\" committed, but both {} and {} exist; resolve by hand",
                        final_dir.display(),
                        staging.display()
                    ));
                }
                std::fs::rename(&staging, &final_dir).map_err(|e| e.to_string())?;
                crate::core::wal::sync_parent_dir(&final_dir).map_err(|e| e.to_string())?;
            }
            if retiring.exists() {
                std::fs::remove_dir_all(&retiring).map_err(|e| e.to_string())?;
            }
        } else {
            log::warn!("Rolling back the interrupted mode switch of \"{name}\"");
            if !final_dir.exists() && retiring.exists() {
                std::fs::rename(&retiring, &final_dir).map_err(|e| e.to_string())?;
                crate::core::wal::sync_parent_dir(&final_dir).map_err(|e| e.to_string())?;
            }
            if staging.exists() {
                std::fs::remove_dir_all(&staging).map_err(|e| e.to_string())?;
            }
            remove_durably(&next_path(root, name)).map_err(|e| e.to_string())?;
        }
        finish(root, name).map_err(|e| e.to_string())?;
    }
    for name in strays.iter().filter(|n| !names.contains(n)) {
        // A `.key.next` without its intent: the crash fell before the switch
        // was recorded, so nothing was copied under it.
        remove_durably(&next_path(root, name)).map_err(|e| e.to_string())?;
    }
    Ok(())
}
