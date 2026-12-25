//! Named points in the archive (`CLUSTER BACKUP MARK 'name'`), which a
//! restore stops at exactly (`--restore-at-mark`), and which `rdb-shard
//! backup --mark` takes on every shard of a cluster at one point
//! (docs/sharding.md §12).
//!
//! A mark is two steps, so that a cluster holds its commit decisions only
//! for the first. **Taking** one reads every log's commit sequence and every
//! database's prepared transactions at one instant, makes the logs durable
//! through it, and keeps the mark in [`PENDING_FILE`]. **Archiving** it is
//! the next log flush whose bundles reach it: the mark then joins the
//! catalogue. A server that stops in between archives it after it starts.
//!
//! What a restore at a mark does beyond stopping each log at its own
//! sequence, for the state files that are in no log (`apply`): the prepared
//! transactions are those of the mark, not of whenever the snapshot copied
//! the file, so each one is there to be rolled back (`rdb-shard resolve`),
//! and one that ended just then is found ended by its outcome in the log;
//! the coordinator's decisions are dropped, since a mark is taken with every
//! decided commit finished on every shard; and a
//! shard serves the cluster map of the mark, whose ranges are the ones its
//! rows were written under, and refuses to start under one that gives it
//! others ([`check_first_map`]).

use std::io;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::manifest::{CutLsn, LogCut, Manifest, SnapshotEntry};
use super::{BackupService, LOCATION_KEY_PREFIX, timeutil};

/// Marks taken and not archived yet, beside the data.
pub const PENDING_FILE: &str = "rdb_backup_marks";
/// Left by a restore at a mark until the cluster's map is next changed
/// (`SHARD MAP INSTALL`): the map a start must agree with.
pub const RESTORED_MAP_FILE: &str = "rdb_shard_restored_map";
/// Left in each database by a restore at a mark of a shard that ran in a
/// Raft group: the applied index in it counts a log that is gone
/// (`shard::raft_apply` reads it, by the same name).
pub const RESET_APPLIED_FILE: &str = "rdb_raft_reset_applied";

/// Held over each read-and-replace of [`PENDING_FILE`].
static PENDING: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupMark {
    pub name: String,
    /// Unix seconds.
    pub taken_at: u64,
    /// Every log's commit sequence at the mark, as in [`LogCut::lsns`].
    pub lsns: Vec<CutLsn>,
    /// The catalogue's sequence when it was archived ([`LogCut`]'s); 0 until
    /// then.
    #[serde(default)]
    pub segment_sequence: u64,
    /// The transactions prepared and undecided at the mark; and those whose
    /// outcome the log has and which were still listed, which the restored
    /// database takes out when it opens (`database::prepared`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prepared: Vec<PreparedAt>,
    /// On a shard: which, and the map it served.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<ShardAt>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedAt {
    /// As in [`CutLsn::database`].
    pub database: String,
    pub gid: String,
    pub transaction: u64,
    /// The savepoints in it, whose rows carry their own ids. A restore by a
    /// server older than 1.2.10 leaves them out, and rolls the transaction
    /// back as every restore at a mark does (`rdb-shard resolve`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub savepoints: Vec<u64>,
    /// Its locks, and its changes for a Raft group, as the database's file
    /// has them, in base64.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub held: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardAt {
    pub shard: u32,
    pub map_epoch: u64,
    /// Hex, as the map prints it.
    pub map_digest: String,
    /// The map itself, in text form, and its signature (hex).
    pub map: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

impl BackupMark {
    pub fn cut(&self) -> LogCut {
        LogCut { segment_sequence: self.segment_sequence, archived_at: self.taken_at, lsns: self.lsns.clone() }
    }

    /// `db:lsn, …`, the root database as `default`.
    pub fn points(&self) -> String {
        self.lsns
            .iter()
            .filter_map(|l| Some(format!("{}:{}", if l.database.is_empty() { "default" } else { &l.database }, l.lsn?)))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl Manifest {
    pub fn mark(&self, name: &str) -> Option<&BackupMark> {
        self.marks.iter().find(|m| m.name == name)
    }

    /// The newest snapshot a restore at `mark` can start from.
    pub fn snapshot_for_mark(&self, mark: &BackupMark) -> Option<&SnapshotEntry> {
        let cut = mark.cut();
        self.snapshots_newest_first().into_iter().find(|s| cut.serves(s))
    }

    /// Whether every log is archived through `mark`.
    fn reaches(&self, mark: &BackupMark) -> bool {
        mark.lsns.iter().all(|l| {
            let Some(lsn) = l.lsn.filter(|n| *n > 0) else { return true };
            let bundles = self.segments.iter().filter(|s| s.database == l.database).map(|s| s.last_lsn);
            let copies = self.snapshots.iter().filter_map(|s| s.window_for(&l.database)).map(|w| w.end_lsn);
            bundles.chain(copies).max().unwrap_or(0) >= lsn
        })
    }
}

fn check_name(name: &str) -> io::Result<()> {
    if name.is_empty() || name.len() > 100 || name.chars().any(char::is_control) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "42602: a mark's name is 1 to 100 printable characters"));
    }
    Ok(())
}

fn read_pending(location: &Path) -> io::Result<Vec<BackupMark>> {
    let path = location.join(PENDING_FILE);
    match std::fs::read(&path) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| io::Error::other(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// Writes `bytes` to `name` in `dir`, synced and renamed into place.
fn write_synced(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let tmp = dir.join(format!("{name}.partial"));
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, dir.join(name))?;
    crate::core::sync_path::sync_dir(dir).map(|_| ())
}

fn change_pending(location: &Path, change: impl FnOnce(&mut Vec<BackupMark>)) -> io::Result<()> {
    let _file = PENDING.lock().unwrap_or_else(|e| e.into_inner());
    let mut all = read_pending(location)?;
    change(&mut all);
    write_synced(location, PENDING_FILE, &serde_json::to_vec_pretty(&all)?)
}

fn remove(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

impl BackupService {
    /// Takes mark `name` (module docs): kept here, not archived yet.
    pub async fn take_mark(self: &Arc<Self>, name: &str, shard: Option<ShardAt>) -> io::Result<BackupMark> {
        check_name(name)?;
        self.require_catalogue()?;
        // Logs the catalogue knows that are not open wrote nothing now:
        // everything they archived is before the mark.
        let mut known = {
            let manifest = self.manifest.lock().await;
            if manifest.mark(name).is_some() {
                return Err(io::Error::other(format!("42710: a backup mark \"{name}\" already exists")));
            }
            let mut known = manifest.databases_with_segments();
            known.extend(manifest.snapshots.iter().flat_map(|s| s.windows.iter().map(|w| w.database.clone())));
            known
        };
        let (streams, problems) = self.log_streams_checked();
        if !problems.is_empty() {
            return Err(io::Error::other(format!("no point can be taken: {}", problems.join("; "))));
        }
        let me = self.clone();
        let mark = tokio::task::spawn_blocking(move || -> io::Result<(Vec<CutLsn>, Vec<PreparedAt>)> {
            let (lsns, prepared) = with_prepares_held(|| -> io::Result<_> {
                let lsns = super::read_cut(&streams)?;
                let mut prepared = Vec::new();
                for (key, _) in streams.iter().filter(|(k, _)| !k.starts_with(LOCATION_KEY_PREFIX)) {
                    for (gid, transaction, savepoints, held) in prepared_in(&me.database_dir_of(key))? {
                        prepared.push(PreparedAt { database: key.clone(), gid, transaction, savepoints, held });
                    }
                }
                Ok((lsns, prepared))
            })?;
            // A commit answered under `synchronous_commit = off` may not be
            // durable yet, and a sequence lost in a crash is given out again.
            for (_, wal) in &streams {
                wal.sync_issued()?;
            }
            Ok((lsns.into_iter().map(|(database, lsn)| CutLsn { database, lsn: Some(lsn) }).collect(), prepared))
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))??;
        let (mut lsns, prepared) = mark;
        known.sort();
        known.dedup();
        for database in known {
            if !lsns.iter().any(|l| l.database == database) {
                lsns.push(CutLsn { database, lsn: None });
            }
        }
        lsns.sort_by(|a, b| a.database.cmp(&b.database));
        let mark = BackupMark { name: name.to_string(), taken_at: timeutil::now_unix(), lsns, segment_sequence: 0, prepared, shard };
        let mut taken = false;
        change_pending(Path::new(self.location()), |all| {
            if !all.iter().any(|m| m.name == mark.name) {
                all.push(mark.clone());
                taken = true;
            }
        })?;
        if !taken {
            return Err(io::Error::other(format!("42710: a backup mark \"{name}\" already exists")));
        }
        Ok(mark)
    }

    /// Moves every pending mark the catalogue now reaches into it; whether
    /// any was. Called by the flush, before it publishes the catalogue.
    pub(super) async fn record_marks(&self) -> bool {
        let pending = match read_pending(Path::new(self.location())) {
            Ok(p) => p,
            Err(e) => {
                log::warn!("Backup of {}: the marks waiting to be archived could not be read: {e}", self.location());
                return false;
            }
        };
        if pending.is_empty() {
            return false;
        }
        let mut manifest = self.manifest.lock().await;
        let mut added = false;
        for mut mark in pending {
            if manifest.mark(&mark.name).is_none() && manifest.reaches(&mark) {
                mark.segment_sequence = manifest.next_segment_sequence();
                manifest.marks.push(mark);
                added = true;
            }
        }
        added
    }

    /// The catalogue with the marks was published: they wait no more.
    pub(super) async fn forget_recorded_marks(&self) {
        let recorded: Vec<String> = self.manifest.lock().await.marks.iter().map(|m| m.name.clone()).collect();
        let location = Path::new(self.location());
        let waiting = read_pending(location).is_ok_and(|p| p.iter().any(|m| recorded.contains(&m.name)));
        if waiting && let Err(e) = change_pending(location, |all| all.retain(|m| !recorded.contains(&m.name))) {
            log::warn!("Backup of {}: the archived marks are still listed as waiting: {e}", self.location());
        }
    }

    /// `CLUSTER BACKUP DROP MARK 'name'`: whether there was one.
    pub async fn drop_mark(self: &Arc<Self>, name: &str) -> io::Result<bool> {
        self.require_catalogue()?;
        let mut found = false;
        change_pending(Path::new(self.location()), |all| {
            let n = all.len();
            all.retain(|m| m.name != name);
            found = all.len() < n;
        })?;
        let archived = {
            let mut manifest = self.manifest.lock().await;
            let n = manifest.marks.len();
            manifest.marks.retain(|m| m.name != name);
            manifest.marks.len() < n
        };
        if archived {
            self.publish_manifest().await?;
        }
        Ok(found || archived)
    }

    /// Every prepared transaction of every database that is backed up, by the
    /// database's name (`default` for the root one, as in
    /// [`BackupMark::points`]) and its global id. A database without one has a
    /// row all the same, with none: who asks sees which databases were read.
    pub fn prepared_everywhere(&self) -> io::Result<Vec<(String, Option<String>)>> {
        // What keeps a storage location from being named concerns its tables,
        // not the databases.
        let (streams, _) = self.log_streams_checked();
        let mut out = Vec::new();
        for (key, _) in streams.iter().filter(|(k, _)| !k.starts_with(LOCATION_KEY_PREFIX)) {
            let name = if key.is_empty() { "default" } else { key };
            let gids = prepared_gids(&self.database_dir_of(key))?;
            if gids.is_empty() {
                out.push((name.to_string(), None));
            }
            out.extend(gids.into_iter().map(|gid| (name.to_string(), Some(gid))));
        }
        Ok(out)
    }

    /// Every mark, oldest first: archived ones, and whether a snapshot in
    /// the catalogue can still be restored to each; then those waiting.
    pub async fn marks(&self) -> io::Result<Vec<(BackupMark, bool, bool)>> {
        let mut out: Vec<(BackupMark, bool, bool)> = {
            let manifest = self.manifest.lock().await;
            manifest.marks.iter().map(|m| (m.clone(), true, manifest.snapshot_for_mark(m).is_some())).collect()
        };
        for m in read_pending(Path::new(self.location()))? {
            if !out.iter().any(|(o, _, _)| o.name == m.name) {
                out.push((m, false, false));
            }
        }
        Ok(out)
    }
}

/// Runs `f` while no transaction gets its line among the prepared ones, or
/// loses it.
fn with_prepares_held<R>(f: impl FnOnce() -> R) -> R {
    #[cfg(feature = "sharding_2pc")]
    let _held = crate::core::database::prepared_gate().write();
    f()
}

/// A transaction prepared at the mark: its global id, its id, its savepoints
/// and [`PreparedAt::held`].
type Undecided = (String, u64, Vec<u64>, String);

/// What prepared transaction `tx` keeps beside its line
/// (`database::prepared_held`): a mark is restored by a server without
/// two-phase commit too.
fn held_file(tx: u64) -> String {
    format!("rdb_prepared.{tx}")
}

#[cfg(feature = "sharding_2pc")]
fn prepared_in(dir: &Path) -> io::Result<Vec<Undecided>> {
    use crate::core::database;
    use base64::Engine as _;
    let all = database::prepared_in(dir).map_err(io::Error::other)?;
    all.into_iter()
        .map(|(gid, t)| {
            let held = database::prepared_held_for_a_mark(dir, t.tx)?;
            let held = held.map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes)).unwrap_or_default();
            Ok((gid, t.tx, t.savepoints, held))
        })
        .collect()
}

#[cfg(feature = "sharding_2pc")]
fn prepared_gids(dir: &Path) -> io::Result<Vec<String>> {
    Ok(crate::core::database::prepared_in(dir).map_err(io::Error::other)?.into_keys().collect())
}

#[cfg(not(feature = "sharding_2pc"))]
fn prepared_gids(_dir: &Path) -> io::Result<Vec<String>> {
    Ok(Vec::new())
}

/// `p`'s line in the restored `rdb_prepared`.
#[cfg(feature = "sharding_2pc")]
fn prepared_line(p: &PreparedAt) -> String {
    crate::core::database::prepared_line(&p.gid, p.transaction, &p.savepoints)
}

/// The same line from a server without two-phase commit
/// (`database::prepared::prepared_line`): it finishes none of them, but may
/// restore for one that does, which needs the savepoints too.
#[cfg(not(feature = "sharding_2pc"))]
fn prepared_line(p: &PreparedAt) -> String {
    let savepoints: Vec<String> = p.savepoints.iter().map(u64::to_string).collect();
    let tab = if savepoints.is_empty() { "" } else { "\t" };
    format!("{} {}{tab}{}\n", p.gid, p.transaction, savepoints.join(","))
}

#[cfg(not(feature = "sharding_2pc"))]
fn prepared_in(_dir: &Path) -> io::Result<Vec<Undecided>> {
    Ok(Vec::new())
}

/// The files of a restored tree that no log describes, set to what they were
/// at `mark`. `databases`: every one restored, by stream key.
pub(super) fn apply(target_dir: &Path, mark: &BackupMark, databases: &[String]) -> io::Result<()> {
    let in_raft = target_dir.join("raft").exists();
    for database in databases.iter().filter(|d| !d.starts_with(LOCATION_KEY_PREFIX)) {
        let dir = if database.is_empty() { target_dir.to_path_buf() } else { target_dir.join(database) };
        if !dir.is_dir() {
            continue;
        }
        let mut lines = String::new();
        for p in mark.prepared.iter().filter(|p| p.database == *database) {
            lines.push_str(&prepared_line(p));
            if !p.held.is_empty() {
                use base64::Engine as _;
                let held = base64::engine::general_purpose::STANDARD
                    .decode(&p.held)
                    .map_err(|e| io::Error::other(format!("prepared transaction \"{}\" of the mark: {e}", p.gid)))?;
                write_synced(&dir, &held_file(p.transaction), &held)?;
            }
        }
        if lines.is_empty() {
            remove(&dir.join("rdb_prepared"))?;
        } else {
            write_synced(&dir, "rdb_prepared", lines.as_bytes())?;
        }
        if in_raft {
            write_synced(&dir, RESET_APPLIED_FILE, b"")?;
        }
    }
    remove(&target_dir.join("rdb_2pc_decisions"))?;
    remove(&target_dir.join(PENDING_FILE))?;
    if in_raft {
        // The group's log goes on past the mark: its members would apply
        // what the restore left out.
        std::fs::remove_dir_all(target_dir.join("raft"))?;
    }
    if let Some(at) = &mark.shard {
        #[cfg(feature = "sharding")]
        {
            use crate::core::shard::{ownership, signing, start};
            let bad = |e: String| io::Error::other(format!("the mark's cluster map: {e}"));
            let map = rasterizeddb_router::ShardMap::from_text(&at.map).map_err(bad)?;
            let signature = at.signature.as_deref().map(signing::parse_hex).transpose().map_err(bad)?;
            remove(&target_dir.join(ownership::STATE_FILE))?;
            start::keep_installed(target_dir, &map, signature.as_deref()).map_err(bad)?;
            start::record_epoch(target_dir, map.epoch(), map.digest()).map_err(bad)?;
            write_synced(target_dir, RESTORED_MAP_FILE, at.map.as_bytes())?;
        }
        #[cfg(not(feature = "sharding"))]
        return Err(io::Error::other(format!(
            "mark \"{}\" is of shard {}: restoring it needs a server built with the sharding feature",
            mark.name, at.shard
        )));
    }
    Ok(())
}

/// A start on a directory restored at a mark: `map` must give
/// `shard` the ranges the mark's map did (its addresses may differ), or rows
/// would be looked for where they are not. The check ends with
/// [`map_changed`].
#[cfg(feature = "sharding")]
pub fn check_first_map(dir: &Path, map: &rasterizeddb_router::ShardMap, shard: u32) -> Result<(), String> {
    let path = dir.join(RESTORED_MAP_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let restored = rasterizeddb_router::ShardMap::from_text(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    let ids = |m: &rasterizeddb_router::ShardMap| m.shards().iter().map(|s| s.id).collect::<Vec<_>>();
    if ids(&restored) != ids(map) || restored.shards().iter().any(|s| restored.ranges_of(s.id) != map.ranges_of(s.id)) {
        return Err(format!(
            "this directory was restored at a cluster backup mark taken at map epoch {}, and the cluster map given (epoch {}) \
             places ranges of shard {shard} or another differently; start every restored shard with the map of the mark \
             (`rdb-shard restore` writes it), its addresses edited if they changed",
            restored.epoch(),
            map.epoch()
        ));
    }
    Ok(())
}

#[cfg(feature = "sharding")]
/// A new map was installed at runtime: it places the rows as they are now.
pub fn map_changed(dir: &Path) -> Result<(), String> {
    remove(&dir.join(RESTORED_MAP_FILE)).map_err(|e| format!("{RESTORED_MAP_FILE}: {e}"))
}

#[cfg(test)]
#[path = "marks_tests.rs"]
mod marks_tests;
