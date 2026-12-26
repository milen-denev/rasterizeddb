//! Tables that are not in a directory, in a snapshot.
//!
//! A snapshot is a copy of directories, so a table on a key/value store used
//! to be in none of it: every snapshot logged a warning, `SHOW BACKUPS` looked
//! healthy, and a restore came back without the table. Now each one is copied
//! out of its store as a crash-consistent cut ([`kv::export`]) into a scratch
//! directory, and its files go into the snapshot under the names they would
//! have in its database's directory. A restore therefore brings it back as an
//! ordinary table there — never onto the store, which a clone sharing with
//! the live server would corrupt — and as of the moment it was copied, since
//! it has no log to replay further.
//!
//! What still cannot be copied — an in-memory table, a store this server
//! cannot reach, the partitions of a partitioned table placed on a store
//! (docs/kv-partitions.md §1: not copied yet) — is recorded on the snapshot as
//! uncovered, so the catalogue says the backup is incomplete instead of a
//! restore finding out.
//!
//! [`kv::export`]: crate::core::storage_providers::kv::export

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use log::warn;

use super::manifest::{ColdTable, UncoveredTable};
use crate::core::storage::{POOL_FILE, TableBackend};

/// `storage::kv_registry::KV_FILE`, which a build without `kv_storage` does
/// not have: a directory carrying one has stores configured.
const KV_FILE: &str = "db_kv.cfg";

/// Where cold tables are copied to while a snapshot is taken: inside the
/// backed-up directory, left out of every snapshot by name, emptied before
/// each use and removed after.
pub const COLD_DIR: &str = "backup_cold.tmp";

/// Cold tables copied for one snapshot, and the tables it cannot contain.
/// Dropping it removes the copies.
pub struct ColdCopy {
    /// `(archive name, path)`, as `snapshot_file_list` lists files.
    pub files: Vec<(String, PathBuf)>,
    pub tables: Vec<ColdTable>,
    pub uncovered: Vec<UncoveredTable>,
    /// When the copy was cut, if anything was copied.
    pub copied_at: Option<u64>,
    dir: PathBuf,
}

impl Drop for ColdCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Every database under `location` with a placement: the root, and each
/// database `CREATE DATABASE` made beside it, as `(directory, relative name)`.
fn databases(location: &Path) -> Vec<(PathBuf, String)> {
    let mut out = Vec::new();
    // A store's configuration too: a partition moved onto a store needs no
    // placement, and its table must still be reported (docs/kv-partitions.md §1).
    if location.join(POOL_FILE).is_file() || location.join(KV_FILE).is_file() {
        out.push((location.to_path_buf(), String::new()));
    }
    if let Ok(entries) = std::fs::read_dir(location) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if path.is_dir() && name != COLD_DIR && (path.join(POOL_FILE).is_file() || path.join(KV_FILE).is_file()) {
                out.push((path, name));
            }
        }
    }
    out.sort_by(|a, b| a.1.cmp(&b.1));
    out
}

/// The `(table, spec)` placements in a database's pool file. Read here rather
/// than through `StorageManager`, whose open installs logs for locations.
pub(crate) fn placements(database: &Path) -> Vec<(String, String)> {
    let Ok(text) = std::fs::read_to_string(database.join(POOL_FILE)) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|line| match line.split('\t').collect::<Vec<_>>().as_slice() {
            ["table", spec, table] => Some((table.to_string(), spec.to_string())),
            _ => None,
        })
        .collect()
}

/// The partitioned tables of `database` whose map names a key/value store
/// (docs/kv-partitions.md §1), by uid, with the stores' names: read from
/// every map log generation in the directory. A map that does not read is
/// passed over here; the table it belongs to does not open either.
pub(crate) fn partitioned_on_stores(database: &Path) -> BTreeMap<u64, Vec<String>> {
    use crate::core::partition::files::{PartFile, parse_name};
    use crate::core::partition::store::{store_name, store_spec};
    let mut out: BTreeMap<u64, Vec<String>> = BTreeMap::new();
    let Ok(listing) = std::fs::read_dir(database) else {
        return out;
    };
    for entry in listing.flatten() {
        let Some(PartFile::Map { uid, .. }) = entry.file_name().to_str().and_then(parse_name) else {
            continue;
        };
        let Ok(buf) = std::fs::read(entry.path()) else { continue };
        let Ok(replay) = crate::core::partition::log::replay(&buf) else { continue };
        if replay.state.dropped() {
            continue;
        }
        for spec in replay.state.locations().iter().filter_map(|l| store_spec(l)) {
            let stores = out.entry(uid).or_default();
            let name = store_name(&spec).to_string();
            if !stores.contains(&name) {
                stores.push(name);
            }
        }
    }
    out
}

/// Copies every table under `location` that is not in a directory, or
/// records why it could not. `now` stamps the copy.
pub async fn copy_cold_tables(location: &Path, now: impl Fn() -> u64) -> ColdCopy {
    let dir = location.join(COLD_DIR);
    let _ = tokio::fs::remove_dir_all(&dir).await;
    let mut copy = ColdCopy {
        files: Vec::new(),
        tables: Vec::new(),
        uncovered: Vec::new(),
        copied_at: None,
        dir: dir.clone(),
    };

    for (database_dir, database) in databases(location) {
        // Partitions on a store are not copied (docs/kv-partitions.md §1):
        // said, per table, never left silently out.
        let partitioned = partitioned_on_stores(&database_dir);
        for (uid, stores) in &partitioned {
            let reason = format!(
                "its partitions on key/value store(s) {} are not copied by backups yet; a restore does not bring them \
                 back",
                stores.iter().map(|s| format!("'{s}'")).collect::<Vec<_>>().join(", ")
            );
            warn!("snapshot: partitioned table {uid:016x} of {} is not contained: {reason}", database_dir.display());
            copy.uncovered.push(UncoveredTable {
                database: database.clone(),
                table: format!("partitioned table {uid:016x}"),
                reason,
            });
        }
        // In a location no copy follows until the operator has confirmed it.
        for table in crate::core::storage::waiting_tables(&database_dir).unwrap_or_default() {
            warn!("snapshot: table {table} of {} is not contained: its storage location is unconfirmed", database_dir.display());
            copy.uncovered.push(UncoveredTable {
                database: database.clone(),
                table,
                reason: "it is in a storage location that waits to be confirmed (STORAGE ADD LOCATION)".to_string(),
            });
        }
        // Stores, each with its tables.
        let mut on_store: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (table, spec) in placements(&database_dir) {
            match TableBackend::parse(&spec) {
                TableBackend::Directory(_) => {}
                TableBackend::KeyValue(store) => on_store.entry(store).or_default().push(table),
                TableBackend::Memory => copy.uncovered.push(UncoveredTable {
                    database: database.clone(),
                    table,
                    reason: "an in-memory table: its rows do not outlive the server (its definition is copied, so a \
                             restore brings it back empty)"
                        .to_string(),
                }),
            }
        }
        for (store, tables) in on_store {
            let target = dir.join(&database);
            // Stamped as the copy starts: its cut is taken right after, so
            // the time a restore names is never later than what it holds.
            let started = now();
            match copy_store(&database_dir, &store, &tables, &target).await {
                Ok(files) => {
                    copy.copied_at = Some(copy.copied_at.map_or(started, |at| at.min(started)));
                    for table in &tables {
                        let mine: Vec<&(String, PathBuf, u64)> =
                            files.iter().filter(|(file, _, _)| owner(&tables, file) == Some(table)).collect();
                        if mine.is_empty() {
                            let partitions_there = partitioned.values().any(|stores| stores.contains(&store));
                            copy.uncovered.push(UncoveredTable {
                                database: database.clone(),
                                table: table.clone(),
                                reason: if partitions_there {
                                    format!(
                                        "store '{store}' holds no files under its name; if it is a partitioned \
                                         table, its partitions there are not copied by backups yet"
                                    )
                                } else {
                                    format!("store '{store}' holds no files for it")
                                },
                            });
                            continue;
                        }
                        copy.tables.push(ColdTable {
                            database: database.clone(),
                            table: table.clone(),
                            store: store.clone(),
                            bytes: mine.iter().map(|(_, _, bytes)| bytes).sum(),
                        });
                    }
                    for (file, path, _) in files {
                        let name = if database.is_empty() { file } else { format!("{database}/{file}") };
                        copy.files.push((name, path));
                    }
                }
                Err(e) => {
                    warn!("snapshot: could not copy the tables on store '{store}' of {}: {e}", database_dir.display());
                    for table in tables {
                        copy.uncovered.push(UncoveredTable {
                            database: database.clone(),
                            table,
                            reason: format!("store '{store}' could not be copied: {e}"),
                        });
                    }
                }
            }
        }
    }
    copy
}

/// The table of `tables` that owns `file`: the longest one that does, so `a`
/// never takes `a_b`'s files.
pub(crate) fn owner<'t>(tables: &'t [String], file: &str) -> Option<&'t String> {
    tables
        .iter()
        .filter(|table| crate::core::database::table_owns_file(table, file))
        .max_by_key(|table| table.len())
}

#[cfg(feature = "kv_storage")]
async fn copy_store(
    database_dir: &Path,
    store: &str,
    tables: &[String],
    target: &Path,
) -> std::io::Result<Vec<(String, PathBuf, u64)>> {
    let stores = crate::core::storage::kv_registry::KvRegistry::open(&database_dir.to_string_lossy());
    let (client, config) = stores.connect(store)?;
    let owned = |file: &str| owner(tables, file).is_some();
    let files = crate::core::storage_providers::kv::export::export(client, config, owned, target).await?;
    Ok(files.into_iter().map(|f| (f.name, f.path, f.bytes)).collect())
}

#[cfg(not(feature = "kv_storage"))]
async fn copy_store(
    _database_dir: &Path,
    store: &str,
    _tables: &[String],
    _target: &Path,
) -> std::io::Result<Vec<(String, PathBuf, u64)>> {
    Err(std::io::Error::other(format!(
        "this build has no key/value storage, so store '{store}' cannot be read"
    )))
}

#[cfg(test)]
mod tests {
    use super::owner;

    #[test]
    fn a_file_belongs_to_the_longest_table_that_owns_it() {
        let tables = vec!["a".to_string(), "a_b".to_string()];
        assert_eq!(owner(&tables, "a_b_pointers.db").map(String::as_str), Some("a_b"));
        assert_eq!(owner(&tables, "a_pointers.db").map(String::as_str), Some("a"));
        assert_eq!(owner(&tables, "a_schema_FK.db").map(String::as_str), Some("a"));
        // `a_schema_x` is a table name, not a sidecar of `a`'s.
        assert_eq!(owner(&["a".to_string()], "a_schema_x.db"), None);
        assert_eq!(owner(&["a".to_string()], "a_schema_x_pointers.db"), None);
        assert_eq!(owner(&tables, "ab.db"), None);
    }
}
