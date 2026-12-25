//! Snapshot and point-in-time backup to any S3-compatible object store.
//!
//! Behind the off-by-default `s3_backup` feature.
//!
//! # The shape of a backup
//!
//! A *snapshot* is the whole database directory, packed into one archive,
//! compressed, and written as a single object. A *segment bundle* is the
//! write-ahead log records cut since the last one, compressed the same way.
//! Together they answer two different questions: the snapshot says what the
//! database looked like at some point, and the bundles say everything that
//! happened after it.
//!
//! # Why the snapshot may be taken while writes are in flight
//!
//! Stopping the database to copy it would make a backup a maintenance window,
//! and the window would grow with the data. Instead the copy is *fuzzy*: files
//! are read while writers keep appending, so the result is a mix of states that
//! is not, on its own, consistent.
//!
//! What makes it consistent is the log. Records are physical redo — "these
//! bytes belong at this offset in this file" — so replaying them is idempotent
//! and it does not matter whether the copy already caught a given write. The
//! snapshot therefore records the commit sequence at the moment the copy
//! started and again at the moment it finished, and a restore replays the
//! archived log across that whole window. Below `end_lsn` the copy is not yet
//! usable; at or above it, it is exactly the database.
//!
//! This is why the log is archived rather than discarded at a checkpoint, and
//! why a database with the log disabled can be snapshotted but not recovered to
//! a point in time.
//!
//! # Compaction
//!
//! One kind of write is *not* redo-logged: compaction moves rows and then
//! shortens the file, and a truncation has no record that replay could undo. A
//! compaction running underneath a fuzzy copy could therefore produce an
//! archive that no amount of replay repairs. [`compaction_permit`] closes that:
//! a snapshot holds the gate exclusively for its duration and compaction waits.
//!
//! # Staged appends
//!
//! There is a second unlogged path. `StorageIO::append_data` with `immediate`
//! false stages bytes in a `.tmp` sidecar, which a background task later folds
//! into the main file — and neither the staging nor the fold writes a log
//! record. A snapshot captures the sidecars along with everything else, so
//! staged bytes are restored and folded in when the restored database is
//! opened, exactly as a restart of the original would fold them.
//!
//! What that does not survive is a *fold landing in the middle of the copy*:
//! the main file would be captured before it gained the bytes and the sidecar
//! after it lost them, so they would be in neither. No write path in the engine
//! currently stages — every caller passes `immediate` — so this cannot happen
//! today, and rather than leave a trap for the day one does,
//! `check_staged_appends` compares the sidecars before and after the copy and
//! fails the snapshot instead of uploading a lossy one.
//!
//! # What it costs in requests
//!
//! The design target is that request count scales with *time*, not with write
//! volume or object count. A snapshot is one multipart upload — or a single
//! `PUT` when it compresses small enough — plus one manifest write. An archive
//! flush bundles every log segment cut since the last one into one object, so a
//! database writing ten times as fast makes the same number of requests. The
//! catalogue lives in a single `MANIFEST.json`, so planning a restore is one
//! `GET` rather than a paged listing plus a probe per segment. Retention prunes
//! through the batch-delete API, 1000 keys per request.
//!
//! At the defaults — a daily snapshot and a five-minute archive flush — that is
//! roughly 600 requests a day regardless of how busy the database is.

use std::collections::HashMap;
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use cacheguard::CacheGuard;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use log::{debug, error, info, warn};
use tokio::sync::{RwLock, Semaphore};

pub mod activity;
#[cfg(all(test, feature = "s3_backup"))]
mod activity_tests;
#[cfg(all(test, feature = "s3_backup"))]
mod staging_ceiling_tests;
#[cfg(all(test, feature = "s3_backup"))]
mod offline_start_tests;
pub mod archive;
pub mod cold;
pub mod copy;
pub mod crypt;
pub mod manifest;
pub mod marks;
mod pins;

#[cfg(test)]
mod pitr_tests;
#[cfg(test)]
mod upload_window_tests;
#[cfg(all(test, feature = "s3_backup"))]
mod copies_tests;
pub mod restore;
pub mod s3;
pub mod standby;
mod sidecars;
#[cfg(test)]
mod standby_tests;
/// An in-process S3 for tests; see its module docs.
#[doc(hidden)]
pub mod fake_s3;
pub mod timeutil;

use manifest::{Manifest, RecoveryTarget, SegmentEntry, SnapshotEntry};
use crypt::BackupClient;
use s3::{Credentials, Endpoint, S3Client};

/// Directory inside the database where cut log segments wait to be uploaded.
pub const STAGING_DIR: &str = "wal_archive";

/// File holding this database's backup identity.
const INSTANCE_FILE: &str = "backup_instance.id";

/// Stream key, and archive directory, of a storage location outside the
/// backed-up directory: this followed by a hash of the location's path.
///
/// Not a path relative to the directory, so it cannot collide with the stream
/// of a database created inside it — the restore puts such a location's files
/// somewhere under a different name ([`RESTORED_LOCATION_PREFIX`]).
pub const LOCATION_KEY_PREFIX: &str = "~loc-";

pub use crate::core::storage::RESTORED_LOCATION_PREFIX;

/// The stream key of the storage location at `path`.
fn location_key(path: &str) -> String {
    format!(
        "{LOCATION_KEY_PREFIX}{:016x}",
        crate::core::wal::file_id_for_name(&crate::core::wal::dir_key(path))
    )
}

/// `rasterized.wal.floors`: see [`crate::core::torn_tail::Floors`].
const FLOORS_FILE: &str = "rasterized.wal.floors";

/// Files never captured in a snapshot.
///
/// The live log is excluded because it is replayed *into* a restore rather than
/// restored, and a stale copy of it in the target directory would be replayed a
/// second time on first open. `temp.db` is compaction scratch, and the instance
/// id belongs to the database that made the backup, not the one restoring it.
/// A customer-controlled database's backup key (docs/customer-keys.md §4).
#[cfg(feature = "tde")]
type SealKey = std::sync::Arc<zeroize::Zeroizing<[u8; 32]>>;
#[cfg(not(feature = "tde"))]
type SealKey = std::convert::Infallible;

/// The database a snapshot entry's name belongs to: its first component, or
/// `""` for the location's own files.
fn database_of(name: &str) -> &str {
    name.split_once('/').map(|(d, _)| d).unwrap_or("")
}

/// The prefix of the directories a mode switch stages and retires
/// (`tde::switch`), never backed up: a copy in progress, of a database whose
/// own directory is.
const SWITCH_DIR_PREFIX: &str = ".tde-";

const EXCLUDED: &[&str] = &[
    crate::core::wal::DEFAULT_WAL_NAME,
    // The durable floors name the source's files by inode; a restore's are
    // new files, and its first open records their own.
    FLOORS_FILE,
    INSTANCE_FILE,
    // The serving process's lock: this node's, not the data's, and on
    // Windows unreadable while held.
    crate::core::database::catalog::LOCK_FILE,
    // How this directory's pool file was before an upgrade: not a copy's.
    crate::core::storage::POOL_FILE_AS_READ,
    "temp.db",
    // Holds copies of what is being uploaded, one subdirectory per log.
    // Backing it up would nest a snapshot inside a snapshot; the walk below
    // dropped its `.wseg` files by suffix but kept a `.partial` copy of a log
    // that happened to be mid-flight.
    STAGING_DIR,
    // A snapshot's copy of its cold tables, which it lists itself.
    cold::COLD_DIR,
    // Sweeps of dropped key/value files still to finish. A restored copy that
    // resumed one would delete from the store the live server still uses.
    "db_kv_erase.pending",
    "db_kv_erase.pending.tmp",
    // Key/value stores' objects cached on this disk (`kv::disk_cache`): copies.
    ".rdb_kv_cache",
    // Branches' merge bases: closed copies of databases the snapshot already
    // holds, needed only by a merge on this host.
    ".rdb_branch_bases",
    // A dropped database's log counters, kept for its name on this host.
    ".rdb_stream_marks",
    // Which files of a dropped database are still to be deleted in storage
    // locations of this host (`storage::dropped`).
    ".rdb_dropped_files",
    // Standby copies of another server's databases: that server's backup
    // holds them, and until a promotion makes one a database here it is not
    // this one's data. Every walk that skips this list skips them.
    standby::STANDBY_DIR,
    // Marks not archived yet: the live server's to archive.
    marks::PENDING_FILE,
    // The change stream's durable slots and spool (`core::cdc_spool`): this
    // server's consumers' places, not the data. A copy restored elsewhere
    // would open slots its consumers never made there.
    "rdb_cdc",
];

/// Whether a file is left out of every snapshot: [`EXCLUDED`], and the
/// index-store files (`.ixs`, `.ixm` and their `.tmp`s; persistent indexes
/// §10). An open trusts a snapshot its marker log proves (B14), and a fuzzy
/// walk could pair a copied `CLEAN` with rows changed after it; a restore
/// rebuilds instead. `rdb.ixe` is kept: it is WAL'd.
fn excluded_file(name: &str) -> bool {
    EXCLUDED.contains(&name)
        || staging_copy(name)
        || crate::core::index_store::file_gate::INDEX_STORE_SUFFIXES
            .iter()
            .any(|s| name.ends_with(s))
        // A vector index's saved graph: a cache an open confirms row by
        // row, and builds without.
        || name.ends_with(crate::core::index::paged::GRAPH_SUFFIX)
        || name.ends_with(crate::core::index::paged::GRAPH_TMP_SUFFIX)
        // What a `search_text` index ranks rows by: without the file the
        // index is built from the rows.
        || name.ends_with(crate::core::search::lexicon::RANK_SUFFIX)
        || name.ends_with(crate::core::search::lexicon::RANK_TMP_SUFFIX)
        // What one clean stop of this server hands to its next start
        // (`core::warm_file`): no copy is that start.
        || WARM_SUFFIXES.iter().any(|s| name.ends_with(s))
}

/// `core::warm_file::SUFFIXES`, in a build without that module too: another
/// build may have left one.
const WARM_SUFFIXES: [&str; 2] = [".warm", ".warm.tmp"];

/// A directory under a paged index's `<stem>.idxr/` that a snapshot leaves
/// out: every one but `sealed/`. Each is one process's working runs, merged
/// and deleted as it writes, and the index's next open deletes it unread
/// (`PagedStore::open`); `sealed/` is what a snapshot names. A merge that
/// removed a run while the copy reached it failed the snapshot ("…idxr/
/// p1e8aa…-858-idx_notification_user_id/0.run was listed for the snapshot
/// and is gone", a shard in low-memory mode, 2026-12-04).
fn paged_working_dir(prefix: &str, name: &str) -> bool {
    prefix.ends_with(".idxr/") && name != crate::core::index::paged::SEALED_DIR
}

/// A staging copy: every `.partial` file here is written, synced and renamed
/// over the file it stands for within one operation, and one an open finds
/// (a write cut before its rename) is deleted or ignored unread. DDL intents
/// (`__create_….partial`), the log's floors (`rasterized.wal.floors.partial`)
/// and marks (`….lsn.partial`, `….txn.partial`), the status log's rewrite.
/// None has anything a restore could use, and each is routinely gone by the
/// time a copy reaches it: a new database's first scheduled snapshot runs
/// while start-up creates its catalogue tables and failed on two of them.
///
/// The configuration files' rewrites (`db_storage.cfg.tmp`, `db_kv.cfg.tmp`,
/// `db_kv_secrets.cfg.tmp`) and the status log's sidecar
/// (`….settled.tmp`) are the same, under `.tmp`: a first snapshot racing
/// start-up's `db_storage.cfg` rewrite failed on it ("listed for the
/// snapshot and is gone"). Not every `.tmp`: a table's `t.db.tmp` holds
/// staged rows a restore needs.
fn staging_copy(name: &str) -> bool {
    name.ends_with(".partial") || name.ends_with(".cfg.tmp") || name.ends_with(".settled.tmp")
}

/// A DDL intent (`__create_….intent`, `__rewrite_….intent`, `__rename.intent`,
/// ...). It is removed once its statement's commit point is durable, so one
/// that disappears during a copy belongs to a statement that committed, which
/// the log carries.
fn intent_file(name: &str) -> bool {
    name.starts_with("__") && name.ends_with(".intent")
}

/// A paged index's sealed run (`<stem>.idxr/sealed/<name>.<n>.run`). A
/// seal keeps an index's newest two and removes older ones, so one listed
/// for a snapshot can be gone when the copy reaches it ("…/screen_invites.
/// idxr/sealed/screen_invites_expiry.36.run was listed for the snapshot and
/// is gone", 2026-12-04). Left out, nothing is lost: an index adopts a
/// sealed run only after checking its length and checksum, and rebuilds
/// from the rows when it is missing (`PagedStore::adopt`).
fn paged_sealed_run(path: &Path) -> bool {
    let named = |p: Option<&Path>| p.and_then(|p| p.file_name()).and_then(|n| n.to_str()).map(str::to_owned);
    path.extension().is_some_and(|e| e == "run")
        && named(path.parent()).as_deref() == Some(crate::core::index::paged::SEALED_DIR)
        && named(path.parent().and_then(Path::parent)).is_some_and(|n| n.ends_with(".idxr"))
}

/// A message-broker partition's segment file, `broker/t<n>/p<n>/<base, 20
/// digits>.seg` or `.idx` under a database directory (`core::broker::segment`).
/// The broker writes them outside the log and removes them on its own: a
/// partition's first open since a restart deletes its newest `.idx` to
/// rebuild it, and retention or a topic's removal deletes whole old
/// segments. One gone while the snapshot copies it is left out: an index is
/// a hint rebuilt at open, and a segment gone is what the restore would have
/// after retention. A restart's lazy broker open racing the snapshot taken
/// at start failed the snapshot ("…/broker/t12/p0/000….idx was listed for
/// the snapshot and is gone"). The broker's metadata logs (`flog`, `<stem>.
/// <generation>.log`) are not covered: a compaction that removed the old
/// generation after the listing could leave the snapshot with neither, and
/// failing it, to be retried, is the safe answer there.
fn broker_segment_file(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let Some(stem) = name.strip_suffix(".seg").or_else(|| name.strip_suffix(".idx")) else {
        return false;
    };
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let mut up = path.ancestors().skip(1).filter_map(|a| a.file_name().and_then(|n| n.to_str()));
    let numbered = |n: Option<&str>, prefix: char| {
        n.and_then(|n| n.strip_prefix(prefix)).is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
    };
    numbered(up.next(), 'p') && numbered(up.next(), 't') && up.next() == Some("broker")
}

/// How long after a `Replaced` fence the snapshot it calls for starts.
pub static FENCE_SNAPSHOT_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1000);

/// S3 minimum for any part but the last.
const MIN_PART_SIZE: usize = 5 * 1024 * 1024;

/// S3 caps a multipart upload at 10 000 parts.
const MAX_PARTS: u64 = 10_000;

/// First wait after the base snapshot fails, before the backoff doubles it.
const BASE_RETRY_START: Duration = Duration::from_secs(60);

/// Slowest the base snapshot is retried at, however long it keeps failing.
const BASE_RETRY_CEILING: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug)]
pub struct BackupConfig {
    pub bucket: String,
    /// Key prefix within the bucket. One database per prefix.
    pub prefix: String,
    pub region: String,
    pub endpoint: Endpoint,
    pub credentials: Credentials,
    pub path_style: bool,

    /// zstd level for snapshots. Higher trades CPU for a smaller object.
    pub snapshot_level: i32,
    /// zstd level for log bundles. Lower by default: they are written far more
    /// often, are already small, and their compression happens on the same
    /// machine that is serving queries.
    pub segment_level: i32,
    /// Compression threads, or 0 to size from the machine.
    pub compression_threads: u32,
    /// Enables long-distance matching, which finds repeats far beyond the
    /// normal window. Database files repeat their record framing across
    /// megabytes, so this is most of the ratio on a large snapshot.
    pub long_range: bool,

    pub part_size: usize,
    pub upload_concurrency: usize,
    pub max_attempts: u32,

    /// Seconds between automatic snapshots, or 0 for manual only.
    pub snapshot_interval_secs: u64,
    /// Seconds between archive flushes, or 0 for manual only.
    pub wal_flush_secs: u64,
    /// Staged bytes that trigger a flush without waiting for the interval.
    pub wal_bundle_bytes: u64,
    /// Snapshots kept. Older ones, and the segments only they needed, are
    /// deleted. 0 keeps everything.
    pub retain_snapshots: usize,
    /// Seconds between rollovers, or 0 to never roll over.
    ///
    /// A rollover takes a fresh full snapshot and, once it has landed, deletes
    /// everything the new one does not need — so the bucket returns to holding
    /// one self-contained generation. It is retention measured in time rather
    /// than in snapshot count, and it is what stops a long-lived database from
    /// accumulating an ever-longer chain of segments that a restore has to
    /// replay.
    ///
    /// The order matters and is not negotiable: the new snapshot must be
    /// complete before anything old is removed. A rollover that deleted first
    /// would leave a window with no restorable backup at all.
    pub rollover_interval_secs: u64,
    /// Seconds between scheduled `VERIFY BACKUP`s, or 0 for none (the
    /// default): the newest snapshot and its log restored into a scratch
    /// directory beside the data directory, every table read back and
    /// cross-checked, and the directory removed. Each run downloads a full
    /// snapshot (egress and requests) and needs its size free on disk, which
    /// is why it is off unless asked for. Results: the server log,
    /// `/metrics` (`rdb_backup_verify_*`).
    pub verify_interval_secs: u64,
    /// Staged log bytes after which archiving is suspended. 0 is unlimited.
    ///
    /// The failure this exists for: uploads start failing — expired
    /// credentials, a bucket policy change, the network — and every checkpoint
    /// keeps handing segments to a staging directory nobody is draining. Left
    /// alone that fills the disk, and a full disk stops the database. Losing
    /// point-in-time coverage is bad; taking the database down to preserve it
    /// is worse, so past this ceiling checkpoints go back to discarding the log
    /// and the operator is told loudly.
    pub staging_max_bytes: u64,
    /// Files at least this large are stored as objects of their own, and a
    /// later snapshot whose copy of one hashes the same reuses the object
    /// instead of uploading it again. 0 — the default — takes every snapshot
    /// as one self-contained archive, as before.
    ///
    /// What this trades: a snapshot of a mostly-idle database uploads only
    /// what changed, but its restore then depends on objects earlier
    /// snapshots wrote (retention keeps them while referenced), and files
    /// outside the archive lose long-distance matching against each other.
    pub incremental_min_bytes: u64,
    /// With `incremental_min_bytes` set, a file larger than this is stored as
    /// pieces of this size, each its own object, and a later snapshot
    /// uploads only the pieces whose bytes changed. 0 stores every such file
    /// as one object, re-uploaded whole when any byte of it changed.
    ///
    /// Tables grow at their end and are rewritten in place a row at a time,
    /// so a large table with a modest write rate changes few of its pieces
    /// between snapshots. The price is one object per piece: more requests,
    /// and a catalogue entry for each (manifest version 7).
    pub incremental_chunk_bytes: u64,
    /// What came with 1.2.10, every part of it off by default.
    pub options: BackupOptions,
}

/// Full snapshots between incremental ones, encryption, and the second copy.
#[derive(Clone, Debug, Default)]
pub struct BackupOptions {
    /// With incremental snapshots on, take a full one (every object uploaded
    /// again, nothing reused) after this many that could reuse. 0: never
    /// because of the count.
    pub full_every: u32,
    /// The same by age: a full one once the last is this many seconds old.
    /// 0: never because of the age.
    pub full_max_age_secs: u64,
    /// The key provider that wraps this backup's data keys. Setting it is
    /// what turns encryption on. See [`crypt`].
    pub encryption_key: Option<String>,
    /// Providers asked only to unwrap: what `encryption_key` was before.
    pub encryption_old_keys: Vec<String>,
    /// Where every backup is copied to. See [`copy`].
    pub copy: Option<copy::CopyTarget>,
    /// Snapshots taken for a change (a table moved, a database restored or
    /// branched) kept beside `retain_snapshots`, which they do not count in.
    /// `None`: half as many, at least one.
    pub retain_change_snapshots: Option<usize>,
}

impl BackupOptions {
    /// Refuses what cannot work before anything is uploaded.
    fn check(&self) -> io::Result<()> {
        let refuse = |e: String| Err(io::Error::new(io::ErrorKind::InvalidInput, e));
        if self.encryption_key.is_none() && !self.encryption_old_keys.is_empty() {
            return refuse("--s3-encryption-old-key needs --s3-encryption-key: the provider keys are wrapped by from now on".into());
        }
        for _uri in self.encryption_key.iter().chain(&self.encryption_old_keys) {
            #[cfg(feature = "tde")]
            if let Err(e) = crate::core::tde::kek::check_uri(_uri) {
                return refuse(format!("backup encryption key: {e}"));
            }
            #[cfg(not(feature = "tde"))]
            return refuse("--s3-encryption-key needs a server built with the tde feature".into());
        }
        Ok(())
    }
}

impl BackupConfig {
    /// Normalises the prefix to `something/`, or empty for the bucket root.
    pub fn normalized_prefix(&self) -> String {
        let trimmed = self.prefix.trim_matches('/');
        if trimmed.is_empty() {
            String::new()
        } else {
            format!("{trimmed}/")
        }
    }

    fn key(&self, suffix: &str) -> String {
        format!("{}{}", self.normalized_prefix(), suffix)
    }
}

impl BackupConfig {
    /// How many snapshots taken for a change are kept beside
    /// [`Self::retain_snapshots`].
    pub fn retain_change_snapshots(&self) -> usize {
        self.options.retain_change_snapshots.unwrap_or((self.retain_snapshots / 2).max(1))
    }
}

/// Held shared by a restore from its read of the catalogue until it has
/// pinned the snapshot it chose, and exclusively by a prune from its plan
/// until the catalogue without what it removes is published: a restore then
/// reads a catalogue from after the prune, or is seen by it.
static RETENTION_GATE: OnceLock<RwLock<()>> = OnceLock::new();

fn retention_gate() -> &'static RwLock<()> {
    RETENTION_GATE.get_or_init(|| RwLock::new(()))
}

/// The snapshots restores of this process are reading, one entry for each
/// restore.
static PINNED: std::sync::Mutex<Vec<Pinned>> = std::sync::Mutex::new(Vec::new());

/// Where a pinned snapshot is, and its id. The store with the bucket: a copy
/// at another provider may have the bucket's name and prefix, and a restore
/// from one would keep the other from removing anything.
#[derive(Clone, PartialEq)]
struct Pinned {
    host: String,
    port: u16,
    bucket: String,
    prefix: String,
    id: String,
}

impl Pinned {
    fn new(config: &BackupConfig, id: &str) -> Self {
        Pinned {
            host: config.endpoint.host.clone(),
            port: config.endpoint.port,
            bucket: config.bucket.clone(),
            prefix: config.normalized_prefix(),
            id: id.to_string(),
        }
    }
}

/// Keeps this process's retention from removing a snapshot while a restore
/// reads it. A restore takes as long as its download, and a snapshot removed
/// under it failed it on the first object that was gone. Part of a
/// [`pins::ReadPin`], which every process sees.
struct PinnedSnapshot(Pinned);

impl PinnedSnapshot {
    /// Taken under [`retention_gate`].
    fn new(config: &BackupConfig, id: &str) -> Self {
        let pin = Pinned::new(config, id);
        PINNED.lock().unwrap_or_else(|e| e.into_inner()).push(pin.clone());
        PinnedSnapshot(pin)
    }
}

impl Drop for PinnedSnapshot {
    fn drop(&mut self) {
        let mut pinned = PINNED.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(at) = pinned.iter().position(|pin| *pin == self.0) {
            pinned.swap_remove(at);
        }
    }
}

/// The ids of the snapshots being restored from the backup at `config`.
fn pinned_snapshots(config: &BackupConfig) -> std::collections::HashSet<String> {
    let pinned = PINNED.lock().unwrap_or_else(|e| e.into_inner());
    pinned.iter().filter(|pin| **pin == Pinned::new(config, &pin.id)).map(|pin| pin.id.clone()).collect()
}

/// One of the gates below, held shared.
///
/// Never waited for by a task that holds the same gate: the gates are fair, so
/// once a snapshot waits for one, a second request waits behind it, and the
/// snapshot for the first. `VACUUM FULL` of a column-only table did, and it, the
/// snapshot and every one after them stood until a restart. A test build ends a
/// task that asks twice.
pub struct SharedGate {
    _guard: tokio::sync::RwLockReadGuard<'static, ()>,
    #[cfg(test)]
    _held: asked_twice::Held,
}

impl SharedGate {
    async fn wait(gate: &'static RwLock<()>) -> Self {
        #[cfg(test)]
        asked_twice::refuse(gate);
        let guard = gate.read().await;
        Self::of(gate, guard)
    }

    fn try_now(gate: &'static RwLock<()>) -> Option<Self> {
        gate.try_read().ok().map(|guard| Self::of(gate, guard))
    }

    fn of(gate: &'static RwLock<()>, guard: tokio::sync::RwLockReadGuard<'static, ()>) -> Self {
        #[cfg(not(test))]
        let _ = gate;
        SharedGate {
            _guard: guard,
            #[cfg(test)]
            _held: asked_twice::Held::new(gate),
        }
    }
}

/// Which task holds which gate shared.
#[cfg(test)]
mod asked_twice {
    use tokio::sync::RwLock;

    /// The task, or the thread of a test's own body, which is no task.
    #[derive(Clone, Copy, PartialEq)]
    enum Who {
        Task(tokio::task::Id),
        Thread(std::thread::ThreadId),
    }

    type Entry = (usize, Who);

    static HELD: parking_lot::Mutex<Vec<Entry>> = parking_lot::Mutex::new(Vec::new());

    fn entry(gate: &'static RwLock<()>) -> Entry {
        let who = tokio::task::try_id().map_or_else(|| Who::Thread(std::thread::current().id()), Who::Task);
        (std::ptr::from_ref(gate) as usize, who)
    }

    pub(super) struct Held(Entry);

    impl Held {
        pub(super) fn new(gate: &'static RwLock<()>) -> Self {
            let entry = entry(gate);
            HELD.lock().push(entry);
            Held(entry)
        }
    }

    impl Drop for Held {
        fn drop(&mut self) {
            let mut held = HELD.lock();
            if let Some(at) = held.iter().position(|e| *e == self.0) {
                held.swap_remove(at);
            }
        }
    }

    pub(super) fn refuse(gate: &'static RwLock<()>) {
        let twice = HELD.lock().contains(&entry(gate));
        assert!(!twice, "a snapshot gate is waited for by a task that holds it");
    }

    /// Another task may ask; the one that holds it may not, but where it does
    /// not wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_task_that_asks_twice_for_a_gate_is_ended() {
        let twice = tokio::spawn(async {
            let _held = super::relocation_permit().await;
            let _again = super::relocation_permit().await;
        });
        assert!(twice.await.unwrap_err().is_panic());
        let one_after_another = tokio::spawn(async {
            drop(super::relocation_permit().await);
            let _held = super::relocation_permit().await;
            tokio::spawn(async { drop(super::relocation_permit().await) }).await.unwrap();
        });
        one_after_another.await.unwrap();
    }
}

/// Blocks compaction while a snapshot copies files.
static COMPACTION_GATE: OnceLock<RwLock<()>> = OnceLock::new();

fn compaction_gate() -> &'static RwLock<()> {
    COMPACTION_GATE.get_or_init(|| RwLock::new(()))
}

/// Taken by anything that rewrites a file in place with no redo record behind
/// it — compaction, principally.
///
/// Held shared, so any number of tables compact at once; a snapshot takes it
/// exclusively and they wait. Cheap when no backup is configured: an uncontended
/// read lock is one atomic.
///
/// Never waited for with a table's lock held: the table would be stopped for
/// the rest of the upload. See [`crate::core::vacuum::CompactionPermit`].
pub async fn compaction_permit() -> SharedGate {
    SharedGate::wait(compaction_gate()).await
}

/// [`compaction_permit`] without waiting: `None` while a snapshot or a branch
/// copy copies files, or is about to. For work that can be left for another
/// time.
pub fn try_compaction_permit() -> Option<SharedGate> {
    SharedGate::try_now(compaction_gate())
}

/// Keeps a log barrier and the deletion it announces on one side of the
/// point a snapshot's copy begins.
///
/// A point-in-time restore empties a restored file at its barrier only when
/// the barrier committed after that point (see
/// [`crate::core::wal::Wal::recover_restoring`]): the copy then may hold the
/// deleted file. That is right only if the deletion is on the same side as
/// the barrier. A barrier just before the point with its file deleted after
/// the copy read it left the deleted file's bytes in a copy the restore took
/// for the next file's.
///
/// Its own gate, not the compaction gate. A snapshot holds that one for its
/// whole upload, minutes over a slow link, and every `DROP`, rename, move
/// and `ALTER` rewrite waited that long, process-wide. A barrier and its
/// deletion both after the point are emptied correctly however long the
/// copy runs, so the snapshot holds this gate only while it cuts the logs
/// and reads where its copy begins.
static DELETION_GATE: OnceLock<RwLock<()>> = OnceLock::new();

fn deletion_gate() -> &'static RwLock<()> {
    DELETION_GATE.get_or_init(|| RwLock::new(()))
}

/// Held shared from a log barrier through the deletion of the files it
/// voided; see [`DELETION_GATE`].
pub async fn deletion_permit() -> SharedGate {
    SharedGate::wait(deletion_gate()).await
}

/// Keeps a rename and a move from running while a snapshot copies files.
///
/// Both copy a table's files to new ones with no log record behind the
/// copy, then delete the old ones. During a snapshot's upload the old files
/// are ones it listed, and the new ones are not in it: the copy failed on
/// the first missing file, and could not leave it out, because nothing but
/// that file holds its bytes, not the log a restore replays, so the table
/// would be missing from the snapshot and every point-in-time restore after
/// it. A `DROP` is different and does not wait (see [`DELETION_GATE`]).
///
/// A snapshot takes it exclusively first, before the compaction gate, and
/// holds it until it has listed its files again after the copy; a rename or
/// a move holds it shared from start to finish, and takes the deletion gate
/// inside it, so the order is the same on both sides.
static RELOCATION_GATE: OnceLock<RwLock<()>> = OnceLock::new();

fn relocation_gate() -> &'static RwLock<()> {
    RELOCATION_GATE.get_or_init(|| RwLock::new(()))
}

/// Held shared by a rename or a move for its whole run; see
/// [`RELOCATION_GATE`].
pub async fn relocation_permit() -> SharedGate {
    SharedGate::wait(relocation_gate()).await
}

/// The three gates as a snapshot's copy holds them, for any other copy of a
/// live database's files (`CREATE BRANCH`). Taken in the snapshot's order —
/// relocation, compaction, deletion — so the two can never deadlock.
///
/// The deletion gate is held only until the copy's starting point is fixed
/// ([`CopyGates::release_deletion`]), for the reason [`DELETION_GATE`] gives;
/// the other two for the whole copy.
pub(crate) struct CopyGates {
    _relocation: tokio::sync::RwLockWriteGuard<'static, ()>,
    _compaction: tokio::sync::RwLockWriteGuard<'static, ()>,
    deletion: Option<tokio::sync::RwLockWriteGuard<'static, ()>>,
}

impl CopyGates {
    pub(crate) async fn hold() -> CopyGates {
        #[cfg(test)]
        let _in_turn = gate_turn().lock().await;
        let relocation = relocation_gate().write().await;
        let compaction = compaction_gate().write().await;
        let deletion = deletion_gate().write().await;
        CopyGates {
            _relocation: relocation,
            _compaction: compaction,
            deletion: Some(deletion),
        }
    }

    pub(crate) fn release_deletion(&mut self) {
        self.deletion = None;
    }
}

/// What a sealed log bundle is bound to: its database and its place in the
/// stream, not its object key, whose prefix a standby reads under another.
pub fn bundle_context(database: &str, sequence: u64, first_lsn: u64) -> String {
    format!("{database}|bundle|{sequence:016x}|{first_lsn:016x}")
}

/// Whether a file is left out of a copy of a database's files: everything a
/// snapshot leaves out, and the staged log segments.
pub(crate) fn excluded_from_copy(name: &str) -> bool {
    excluded_file(name) || name.ends_with(crate::core::wal::SEGMENT_SUFFIX)
}

/// Held while a snapshot takes its three gates, in test builds.
///
/// The gates are shared by every test in the process. A test that holds the
/// deletion gate alone ([`hold_snapshot_gate`]) and then starts a rename
/// stalled when another test's snapshot sat on the relocation gate, waiting
/// for the deletion gate: the rename could not start, and the test let the
/// gate go only after it had. A server never holds the deletion gate alone.
#[cfg(test)]
fn gate_turn() -> &'static tokio::sync::Mutex<()> {
    static TURN: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    TURN.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// The deletion gate as [`hold_snapshot_gate`] holds it. No snapshot can
/// begin to take its gates until this is dropped.
#[cfg(test)]
pub(crate) struct HeldSnapshotGate {
    _deletion: tokio::sync::RwLockWriteGuard<'static, ()>,
    _in_turn: tokio::sync::MutexGuard<'static, ()>,
}

/// The deletion gate as a snapshot holds it while it fixes where its copy
/// begins, for tests.
#[cfg(test)]
pub(crate) async fn hold_snapshot_gate() -> HeldSnapshotGate {
    let in_turn = gate_turn().lock().await;
    // Waits out a snapshot that is copying, so that none holds the
    // relocation gate once this returns.
    let relocation = relocation_gate().write().await;
    let deletion = deletion_gate().write().await;
    drop(relocation);
    HeldSnapshotGate { _deletion: deletion, _in_turn: in_turn }
}

/// The compaction gate as a snapshot's copy holds it, for tests.
#[cfg(test)]
pub(crate) async fn hold_compaction_gate() -> tokio::sync::RwLockWriteGuard<'static, ()> {
    compaction_gate().write().await
}

static SERVICE: OnceLock<Arc<BackupService>> = OnceLock::new();

/// The configured backup service, if one was installed at start-up.
pub fn service() -> Option<Arc<BackupService>> {
    SERVICE.get().cloned()
}

/// What a completed snapshot did.
#[derive(Debug, Clone)]
pub struct SnapshotReport {
    pub id: String,
    pub key: String,
    pub file_count: u32,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub elapsed: Duration,
    /// Tables on a key/value store this snapshot copied.
    pub cold_tables: usize,
    /// Tables it does not contain; see [`manifest::SnapshotEntry::uncovered`].
    pub uncovered: Vec<String>,
}

impl SnapshotReport {
    pub fn ratio(&self) -> f64 {
        if self.compressed_bytes == 0 {
            return 0.0;
        }
        self.uncompressed_bytes as f64 / self.compressed_bytes as f64
    }
}

/// What an archive flush did.
#[derive(Debug, Clone, Default)]
pub struct ArchiveReport {
    pub bundles: u32,
    pub segments: u32,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub first_lsn: u64,
    pub last_lsn: u64,
}

/// Whether the service has read its catalogue from the bucket.
///
/// A server started with `--s3-start-offline` while the bucket did not answer
/// runs on a placeholder until it does. Until then every S3 write is refused:
/// the first publish would replace the real catalogue — every snapshot and
/// bundle it lists — with the empty placeholder. Checkpoints still stage the
/// log, under the staging ceiling, so nothing written meanwhile is lost to
/// the archive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogueState {
    Loaded,
    /// Not reached yet; retried in the background.
    Unreachable {
        since: u64,
        attempts: u32,
        last_error: String,
    },
    /// The bucket answered with a catalogue this server must not write over
    /// (another instance's, or one it cannot read). Not retried: it takes an
    /// operator, as it would have refused the start.
    Refused { at: u64, reason: String },
}

/// Why the catalogue could not be read.
enum CatalogueError {
    /// The bucket did not answer, or answered with an error: worth retrying.
    Unreachable(io::Error),
    /// It answered with something this server must not write over.
    Refused(io::Error),
}

/// First wait before retrying a catalogue the start could not reach, and the
/// slowest it backs off to.
const CATALOGUE_RETRY_START: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(10)
};
const CATALOGUE_RETRY_CEILING: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(300)
};

pub struct BackupService {
    config: BackupConfig,
    client: BackupClient,
    /// Database directory this service backs up.
    location: String,
    instance_id: String,
    /// The catalogue, and the lock that makes read-modify-write of it atomic
    /// within this process.
    manifest: tokio::sync::Mutex<Manifest>,
    /// One catalogue upload at a time, held from its encode to the end of
    /// its PUT ([`Self::publish_manifest`]): two uploads that encoded in one
    /// order could land in the other, the older catalogue last, and what the
    /// newer one added (a bundle, a snapshot) was gone from the bucket. The
    /// store answered the overlap with a 409 too.
    publish_lock: tokio::sync::Mutex<()>,
    /// One snapshot at a time. A second concurrent one would double the I/O to
    /// describe the same database.
    snapshot_lock: tokio::sync::Mutex<()>,
    /// One archive flush at a time, so two do not claim the same segments.
    archive_lock: tokio::sync::Mutex<()>,
    /// What each database's ledger and vault sidecars were shipped through
    /// (`sidecars`). Used under `archive_lock`.
    sidecars: sidecars::Tracker,
    /// Both flags are padded. They are polled on the archive path and set
    /// almost never, and unpadded they sat next to three `tokio::sync::Mutex`
    /// fields — each of which carries its own atomic state that the locking
    /// itself writes. The flags were being invalidated by lock traffic they
    /// have nothing to do with.
    shutting_down: CacheGuard<AtomicBool>,
    /// Set when the staging directory hit its ceiling and checkpoints were told
    /// to stop handing over segments. Cleared once it drains.
    archiving_suspended: CacheGuard<AtomicBool>,
    /// Every log this service pointed at its staging directory. Suspension
    /// detaches these as well as the logs it can name now: a location whose
    /// pool file stopped parsing cannot be named, and its log kept staging
    /// past the ceiling that exists to protect the disk.
    attached: std::sync::Mutex<Vec<std::sync::Weak<crate::core::wal::Wal>>>,
    /// The streams of databases the policy leaves out of backups
    /// ([`crate::core::policy_hooks::backs_up`]), which this service
    /// detached or never attached for that reason, and so re-attaches when
    /// the policy takes them in again. Any other detached log stays detached:
    /// `verify_log_is_archived` is what must notice it.
    held_out: std::sync::Mutex<std::collections::HashSet<String>>,
    /// A snapshot asked for (a database came into the backup, or a fence
    /// needs one past it), not yet taken: there is no restore point for it
    /// until one is.
    snapshot_wanted: AtomicBool,
    /// A snapshot was asked for while one asked for earlier was due or
    /// running ([`Self::snapshot_soon`]): that one may have begun its copy
    /// before the reason for this one, so another follows it.
    snapshot_again: AtomicBool,
    /// The databases (directories created with `CREATE DATABASE`) the
    /// policy took in at the last cut: one that joins asks for a snapshot,
    /// whether or not its log is open yet. `None` until the first cut.
    included: std::sync::Mutex<Option<std::collections::BTreeSet<String>>>,
    /// The last attempt of each operation and the next scheduled one, for
    /// `SHOW BACKUP STATUS`; see [`activity`].
    activity: activity::ActivityLog,
    /// See [`CatalogueState`].
    catalogue: std::sync::Mutex<CatalogueState>,
    /// The second copy's progress ([`copy`]); idle without a target.
    copy: copy::CopyState,
}

/// What a snapshot may take from earlier ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reuse {
    /// Every object an earlier snapshot stored with the same bytes, unless a
    /// full one is due.
    Allowed,
    /// Nothing, but large files still go to objects of their own, which the
    /// next snapshot can reuse.
    Nothing,
    /// Nothing, and every file in one archive: what a rollover takes before
    /// it deletes every older generation.
    OneArchive,
}

/// How long `BACKUP WAL` waits for a declining checkpoint to cut its log: a
/// checkpoint already running ends in well under this, and a transaction
/// still holding in-place writes past it fails the barrier rather than
/// leaving its own commits' records out of it unsaid.
const BARRIER_PATIENCE: Duration = Duration::from_secs(30);

/// Checkpoints `wal` until a checkpoint cuts it (see [`Wal::checkpoint`]'s
/// declines), for up to `patience`. Blocking: run on a blocking thread.
fn cut_until_done(wal: &crate::core::wal::Wal, patience: Duration) -> io::Result<()> {
    let deadline = std::time::Instant::now() + patience;
    loop {
        if wal.checkpoint()? {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "its checkpoint kept declining for {} s (another checkpoint running, a hold on \
                 the log, or a transaction with in-place writes still open), so the commits \
                 before this point were not cut and are not in the archive",
                patience.as_secs()
            )));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}


impl BackupService {
    /// Builds the service, reads or creates the catalogue, and points the log's
    /// checkpoints at the staging directory.
    ///
    /// Returns an error rather than degrading: an operator who asked for
    /// backups and silently got none is worse off than one who fails to start.
    pub async fn connect(config: BackupConfig, location: &str) -> io::Result<Arc<Self>> {
        Self::open(config, location, false).await
    }

    /// [`Self::connect`], except that a bucket which does not answer does not
    /// stop the start (`--s3-start-offline`). The service then stages the log
    /// locally, refuses every S3 write, and reads the catalogue in the
    /// background ([`Self::spawn_background`]) until the bucket answers.
    ///
    /// A bucket that answers with another instance's catalogue, or one this
    /// build cannot read, still fails: that is a misconfiguration, not an
    /// outage, and waiting would not end it.
    pub async fn connect_waiting(config: BackupConfig, location: &str) -> io::Result<Arc<Self>> {
        Self::open(config, location, true).await
    }

    async fn open(config: BackupConfig, location: &str, wait_for_bucket: bool) -> io::Result<Arc<Self>> {
        if location.is_empty() {
            return Err(io::Error::other(
                "backup needs a file-backed database; an in-memory one has nothing to snapshot",
            ));
        }

        let client = BackupClient::new(&config)?;
        if let Some(copy) = &config.options.copy {
            copy.check(&config)?;
        }

        let instance_id = read_or_create_instance_id(location)?;

        // One GET tells us whether this prefix is already in use and, if so, by
        // whom. Two servers sharing a prefix would overwrite each other's
        // catalogue and leave both unrestorable.
        let (manifest, state) = match read_catalogue(&client, &config, &instance_id).await {
            Ok(manifest) => (manifest, CatalogueState::Loaded),
            Err(CatalogueError::Unreachable(e)) if wait_for_bucket => {
                // `error!`: the server's default level, and backups not
                // running is what an operator has to see at it.
                error!(
                    "The backup catalogue at s3://{}/{} could not be read ({e}). Starting anyway \
                     (--s3-start-offline): the log is held in {} and nothing is uploaded until \
                     the bucket answers; retrying in the background.",
                    config.bucket,
                    config.key(manifest::MANIFEST_KEY),
                    Path::new(location).join(STAGING_DIR).display()
                );
                (
                    Manifest::new(instance_id.clone()),
                    CatalogueState::Unreachable {
                        since: timeutil::now_unix(),
                        attempts: 1,
                        last_error: e.to_string(),
                    },
                )
            }
            Err(CatalogueError::Unreachable(e) | CatalogueError::Refused(e)) => return Err(e),
        };
        let loaded = state == CatalogueState::Loaded;

        let service = Arc::new(Self {
            config,
            client,
            location: location.to_string(),
            instance_id,
            manifest: tokio::sync::Mutex::new(manifest),
            publish_lock: tokio::sync::Mutex::new(()),
            snapshot_lock: tokio::sync::Mutex::new(()),
            archive_lock: tokio::sync::Mutex::new(()),
            sidecars: Default::default(),
            shutting_down: AtomicBool::new(false).into(),
            archiving_suspended: AtomicBool::new(false).into(),
            attached: std::sync::Mutex::new(Vec::new()),
            held_out: Default::default(),
            snapshot_wanted: AtomicBool::new(false),
            snapshot_again: AtomicBool::new(false),
            included: Default::default(),
            activity: Default::default(),
            catalogue: std::sync::Mutex::new(state.clone()),
            copy: Default::default(),
        });
        if let CatalogueState::Unreachable { last_error, .. } = &state {
            service
                .activity
                .begin(activity::Operation::Catalogue)
                .finish(&Err::<(), _>(io::Error::other(last_error.clone())), |_| String::new());
        }

        // Sweep first, then hook, and the order is load-bearing rather than
        // stylistic. `DatabaseCatalog::open` installs the log of every existing
        // sub-database *before* the backup service is installed, so a hook on
        // its own would only ever catch databases created later — which is to
        // say it would leave the original bug in place for every database that
        // was already there, while passing a test that creates one afterwards.
        // The sweep covers what exists; the hook covers what follows.
        service.attach_to_logs()?;

        // Databases created from here on announce themselves through the
        // registry rather than through the catalogue, so every path that
        // installs a log is covered. Weak, because hooks live for the process
        // and this service must not be kept alive by one.
        let weak = Arc::downgrade(&service);
        crate::core::wal::on_log_installed(move |dir, wal| {
            if let Some(service) = weak.upgrade() {
                service.attach_new_log(dir, wal);
            }
        });
        // A fence no replay crosses leaves every point after it unrestorable
        // until a snapshot is taken past it, so one is taken now rather than
        // at the next scheduled time, which may be a day away.
        let weak = Arc::downgrade(&service);
        crate::core::wal::on_fence(move |dir, kind, generation| {
            if kind != crate::core::wal::FenceKind::Replaced {
                return;
            }
            let Some(service) = weak.upgrade() else { return };
            let root = crate::core::wal::dir_key(&service.location);
            if let Some(stream) = stream_key(&root, &dir.to_string_lossy()) {
                service.snapshot_after_fence(&stream, generation);
            }
        });
        if loaded {
            service.abandon_orphaned_uploads().await;
            service.sweep_abandoned_snapshots().await;
        }
        Ok(service)
    }

    /// Where the catalogue stands; see [`CatalogueState`].
    pub fn catalogue_state(&self) -> CatalogueState {
        self.catalogue.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// `Ok` once the catalogue is loaded; otherwise why nothing may be written
    /// to the bucket yet.
    fn require_catalogue(&self) -> io::Result<()> {
        match self.catalogue_state() {
            CatalogueState::Loaded => Ok(()),
            CatalogueState::Unreachable {
                since,
                attempts,
                last_error,
            } => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                format!(
                    "the backup catalogue at s3://{}/{} has not been read since this server started \
                     at {} ({} attempt(s); last: {}). The log is held in {} and uploads start once \
                     the bucket answers.",
                    self.config.bucket,
                    self.config.key(manifest::MANIFEST_KEY),
                    timeutil::format_rfc3339(since),
                    attempts,
                    last_error,
                    self.staging_dir().display()
                ),
            )),
            CatalogueState::Refused { reason, .. } => Err(io::Error::other(format!(
                "backups are stopped: {reason}"
            ))),
        }
    }

    /// One attempt at reading the catalogue the start could not reach.
    /// `true` when there is nothing left to retry: loaded, or refused for good.
    async fn retry_catalogue(self: &Arc<Self>) -> bool {
        let attempt = self.activity.begin(activity::Operation::Catalogue);
        let outcome = read_catalogue(&self.client, &self.config, &self.instance_id).await;
        let mut state = self.catalogue.lock().unwrap_or_else(|e| e.into_inner());
        match outcome {
            Ok(manifest) => {
                // Nothing wrote to the placeholder: every path that records a
                // snapshot or a bundle is behind `require_catalogue`.
                let (snapshots, segments) = (manifest.snapshots.len(), manifest.segments.len());
                // `try_lock`: nothing else takes it while the catalogue is
                // unloaded, and a std lock is held here.
                match self.manifest.try_lock() {
                    Ok(mut current) => *current = manifest,
                    Err(_) => {
                        drop(state);
                        attempt.finish(
                            &Err::<(), _>(io::Error::other("the catalogue was busy; retrying")),
                            |_| String::new(),
                        );
                        return false;
                    }
                }
                *state = CatalogueState::Loaded;
                drop(state);
                info!(
                    "Backup catalogue read at s3://{}/{} ({snapshots} snapshots, {segments} bundles); \
                     uploads start now",
                    self.config.bucket,
                    self.config.key(manifest::MANIFEST_KEY)
                );
                attempt.finish(&Ok::<(), io::Error>(()), |_| {
                    format!("{snapshots} snapshot(s), {segments} bundle(s)")
                });
                true
            }
            Err(CatalogueError::Unreachable(e)) => {
                if let CatalogueState::Unreachable {
                    attempts,
                    last_error,
                    ..
                } = &mut *state
                {
                    *attempts += 1;
                    *last_error = e.to_string();
                }
                drop(state);
                debug!("The backup catalogue is still unreachable: {e}");
                attempt.finish(&Err::<(), _>(e), |_| String::new());
                false
            }
            Err(CatalogueError::Refused(e)) => {
                *state = CatalogueState::Refused {
                    at: timeutil::now_unix(),
                    reason: e.to_string(),
                };
                drop(state);
                error!(
                    "The bucket answered, and backups are STOPPED: {e}. The log stays in staging \
                     until the ceiling suspends archiving. Fix the prefix and restart."
                );
                attempt.finish(&Err::<(), _>(e), |_| String::new());
                true
            }
        }
    }

    /// Reads the catalogue until it loads, watching the staging ceiling
    /// meanwhile, then starts the schedules.
    fn spawn_catalogue_retry(self: &Arc<Self>) {
        let service = self.clone();
        tokio::spawn(async move {
            let mut wait = CATALOGUE_RETRY_START;
            loop {
                service.activity.schedule(activity::Operation::Catalogue, next_after(wait));
                // In short steps, so the ceiling is checked while waiting:
                // checkpoints stage the log the whole time.
                let until = std::time::Instant::now() + wait;
                loop {
                    let left = until.saturating_duration_since(std::time::Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    tokio::time::sleep(left.min(Duration::from_secs(10))).await;
                    if service.shutting_down.load(Ordering::Acquire) {
                        return;
                    }
                    service.enforce_staging_ceiling();
                }
                service.activity.schedule(activity::Operation::Catalogue, activity::Next::Now);
                if service.retry_catalogue().await {
                    service.activity.schedule(activity::Operation::Catalogue, activity::Next::NotScheduled);
                    if service.catalogue_state() == CatalogueState::Loaded {
                        service.abandon_orphaned_uploads().await;
                        service.sweep_abandoned_snapshots().await;
                        service.spawn_schedules();
                    }
                    return;
                }
                wait = (wait * 2).min(CATALOGUE_RETRY_CEILING);
            }
        });
    }

    /// Aborts multipart uploads left behind by a previous run.
    ///
    /// A process killed mid-snapshot leaves its parts in the bucket, and S3
    /// bills for them until something reaps them. The usual answer is a bucket
    /// lifecycle rule, which is still worth having — but it is one more thing
    /// an operator has to know to set, and by the time this runs the prefix is
    /// already known to belong to *this* database and no upload of ours can be
    /// in flight, so anything listed is unambiguously an orphan.
    ///
    /// Best-effort: a provider that does not implement the call, or credentials
    /// without permission for it, must not stop the database from starting.
    async fn abandon_orphaned_uploads(&self) {
        let prefix = self.config.normalized_prefix();
        let orphans = match self.client.list_multipart_uploads(&prefix).await {
            Ok(orphans) => orphans,
            Err(e) => {
                debug!("Could not list multipart uploads under {prefix}: {e}");
                return;
            }
        };

        for (key, upload_id) in &orphans {
            match self.client.abort_multipart_upload(key, upload_id).await {
                Ok(()) => info!("Abandoned an orphaned multipart upload of {key}"),
                Err(e) => warn!("Could not abandon the orphaned upload of {key}: {e}"),
            }
        }
    }

    /// Every log under this location, keyed by its path relative to it.
    ///
    /// `""` is the database at the location itself. Every database created
    /// with `CREATE DATABASE` is a subdirectory with a log of its own — one
    /// commit sequence, one file-id space, one staging directory — and they are
    /// kept apart all the way to the restore, because a file id is a hash of a
    /// *table name*: two databases each holding `users` name it identically,
    /// and a merged replay would write one's records into the other's file.
    ///
    /// A storage location *outside* this directory that holds tables is a
    /// stream too, keyed by [`location_key`]: the snapshot copies its files, so
    /// its records have somewhere to replay into. Any other log outside it —
    /// another installation's, a backup location's — is not.
    fn log_streams(&self) -> Vec<(String, Arc<crate::core::wal::Wal>)> {
        let (streams, problems) = self.log_streams_checked();
        for problem in &problems {
            error!("Backup of {}: {problem}", self.location);
        }
        streams
    }

    /// [`Self::log_streams`], with what kept a log from being named.
    ///
    /// Degrades per database: a pool file that cannot be parsed costs that
    /// database's locations, never the root's log or anyone else's. Failing
    /// the whole list stopped every cut, every suspension at the staging
    /// ceiling and every resume, for every database, over one file. A snapshot
    /// is still refused while any problem stands — it would leave out tables.
    fn log_streams_checked(&self) -> (Vec<(String, Arc<crate::core::wal::Wal>)>, Vec<String>) {
        let root = crate::core::wal::dir_key(&self.location);
        let (locations, mut problems) = self.pool_locations();
        let mut streams: Vec<(String, Arc<crate::core::wal::Wal>)> = crate::core::wal::registered()
            .into_iter()
            .filter_map(|(dir, wal)| {
                stream_key(&root, &dir)
                    .or_else(|| {
                        locations
                            .iter()
                            .find(|(_, path)| crate::core::wal::dir_key(path) == dir)
                            .map(|(key, _)| key.clone())
                    })
                    .map(|key| (key, wal))
            })
            .collect();
        streams.sort_by(|a, b| a.0.cmp(&b.0));
        // Two logs under one key would share a staging directory and a bundle
        // stream, and a restore would replay one's records into the other's
        // files. Neither is archived.
        let mut clashing: Vec<String> = streams
            .windows(2)
            .filter(|pair| pair[0].0 == pair[1].0)
            .map(|pair| pair[0].0.clone())
            .collect();
        clashing.dedup();
        for key in &clashing {
            problems.push(format!(
                "two write-ahead logs map to the backup stream {key:?}; neither is archived"
            ));
        }
        streams.retain(|(key, _)| !clashing.contains(key));
        // A database left out of backups is in no snapshot, no cut and no
        // archive: as if it had no log here.
        streams.retain(|(key, _)| stream_backed_up(key));
        (streams, problems)
    }

    /// The storage locations outside this directory that hold tables, as
    /// `(stream key, path)` sorted by key, and what could not be read.
    ///
    /// Read from the pool file of every database here — the one at the
    /// location itself and each created with `CREATE DATABASE`, which has its
    /// own. Snapshots walked only this directory and these locations were left
    /// out of every one of them, silently; a restore came back without the
    /// tables on them. A location inside this directory is not listed: the
    /// walk already copies it and its log is already a stream.
    ///
    /// A location two databases share is listed once. Its whole directory is
    /// copied, flat, so whatever else is kept there comes along: files cannot
    /// be told apart by table without a list of suffixes, and a list is how
    /// sidecars get missed (`RENAMED_SUFFIXES` has been short twice).
    ///
    /// A pool file that cannot be read skips that database's locations only.
    fn pool_locations(&self) -> (Vec<(String, String)>, Vec<String>) {
        let root = Path::new(&self.location);
        let root_key = crate::core::wal::dir_key(&self.location);
        let mut problems: Vec<String> = Vec::new();
        let mut databases = vec![root.to_path_buf()];
        match std::fs::read_dir(root) {
            Ok(entries) => {
                for entry in entries.flatten() {
                    let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                        continue;
                    };
                    if EXCLUDED.contains(&name.as_str())
                        || !entry.file_type().map(|t| t.is_dir()).unwrap_or(false)
                    {
                        continue;
                    }
                    if entry.path().join(crate::core::storage::POOL_FILE).is_file()
                        && crate::core::policy_hooks::backs_up(&name)
                    {
                        databases.push(entry.path());
                    }
                }
            }
            Err(e) => problems.push(format!(
                "{} cannot be listed ({e}), so its created databases' storage locations are unknown",
                self.location
            )),
        }

        let mut out: Vec<(String, String)> = Vec::new();
        for database in databases {
            let paths = match crate::core::storage::data_locations(&database) {
                Ok(paths) => paths,
                Err(e) => {
                    problems.push(e.to_string());
                    continue;
                }
            };
            for path in paths {
                if stream_key(&root_key, &path).is_some() {
                    continue;
                }
                let key = location_key(&path);
                match out.iter().find(|(k, _)| *k == key) {
                    Some((_, seen))
                        if crate::core::wal::dir_key(seen) == crate::core::wal::dir_key(&path) => {}
                    Some((_, seen)) => problems.push(format!(
                        "storage locations {seen} and {path} hash to the same backup key {key}; \
                         this backup cannot tell their files apart"
                    )),
                    None => out.push((key, path)),
                }
            }
        }
        out.sort();
        (out, problems)
    }

    /// [`Self::pool_locations`] for a snapshot, which must not leave any out.
    fn pool_locations_for_snapshot(&self) -> io::Result<Vec<(String, String)>> {
        let (locations, problems) = self.pool_locations();
        if problems.is_empty() {
            Ok(locations)
        } else {
            Err(io::Error::other(format!(
                "a snapshot of {} would leave out tables kept on other disks: {}",
                self.location,
                problems.join("; ")
            )))
        }
    }

    /// Points `wal`'s checkpoints at `key`'s staging directory, and remembers
    /// it for suspension.
    fn archive_log(&self, key: &str, wal: &Arc<crate::core::wal::Wal>) -> io::Result<()> {
        // A customer-controlled database's cut segments are its rows: they
        // wait in a directory encrypted under its key, or not at all.
        #[cfg(feature = "tde")]
        if !key.is_empty() && !key.starts_with(LOCATION_KEY_PREFIX) {
            let dir = self.staging_dir_for(key);
            std::fs::create_dir_all(self.staging_dir())?;
            crate::core::tde::encrypt_dir(Path::new(&self.location), key, &dir).map_err(|e| {
                io::Error::new(e.kind(), format!("the log of customer-controlled database \"{key}\" is not archived: {e}"))
            })?;
        }
        wal.set_archive_dir(Some(self.staging_dir_for(key)))?;
        let mut attached = self.attached.lock().unwrap_or_else(|e| e.into_inner());
        attached.retain(|w| w.strong_count() > 0);
        if !attached
            .iter()
            .any(|w| std::ptr::eq(w.as_ptr(), Arc::as_ptr(wal)))
        {
            attached.push(Arc::downgrade(wal));
        }
        Ok(())
    }

    /// Points every log's checkpoints at its staging directory, so the records
    /// they discard are kept instead.
    ///
    /// Covers the logs that already exist — every sub-database the catalogue
    /// opened before this service was installed. The hook registered alongside
    /// this call covers the ones installed afterwards; neither half is
    /// sufficient on its own.
    fn attach_to_logs(&self) -> io::Result<()> {
        let streams = self.log_streams();
        if !streams.iter().any(|(key, _)| key.is_empty()) {
            warn!(
                "The write-ahead log is disabled for {}, so snapshots will be taken but \
                 point-in-time recovery is not available. Restores will land on a snapshot \
                 boundary and may be internally inconsistent if writes were in flight.",
                self.location
            );
        }
        for (key, wal) in streams {
            self.archive_log(&key, &wal)?;
            if !key.is_empty() {
                debug!(
                    "Archiving the log of database {} under {}",
                    key, self.location
                );
            }
        }
        Ok(())
    }

    /// Starts archiving a log installed after the service was.
    ///
    /// `CREATE DATABASE` installs one while the service is already running, and
    /// nothing re-runs [`Self::attach_to_logs`]. Left unattached, that database
    /// keeps a log nobody stages: its records reach neither the archive nor —
    /// the snapshot excludes live logs at every depth — the copy, and the
    /// backup reports success over what is left.
    fn attach_new_log(&self, dir: &str, wal: &Arc<crate::core::wal::Wal>) {
        let root = crate::core::wal::dir_key(&self.location);
        let key = match stream_key(&root, dir) {
            Some(key) => key,
            // `STORAGE ADD LOCATION` records the location before it opens the
            // log, so the pool files already name it by the time this runs.
            None => {
                let (locations, problems) = self.pool_locations();
                match locations
                    .into_iter()
                    .find(|(_, path)| crate::core::wal::dir_key(path) == dir)
                {
                    Some((key, _)) => key,
                    // Another installation's log, or a backup location's.
                    None if problems.is_empty() => return,
                    None => {
                        error!(
                            "Could not tell whether the log in {dir} belongs to a storage \
                             location of {}: {}. Snapshots will refuse to run until the pool \
                             file can be read.",
                            self.location,
                            problems.join("; ")
                        );
                        return;
                    }
                }
            }
        };
        if !stream_backed_up(&key) {
            // Left out of backups: archived once the policy takes it in.
            self.held_out.lock().unwrap_or_else(|e| e.into_inner()).insert(key);
            return;
        }
        if self.archiving_suspended.load(Ordering::Acquire) {
            // Staging is over its ceiling and nothing is being staged; the
            // resume path attaches every stream, this one included.
            return;
        }
        match self.archive_log(&key, wal) {
            Ok(()) => info!(
                "Archiving the log of {} under {}",
                if key.is_empty() {
                    "the default database"
                } else {
                    key.as_str()
                },
                self.location
            ),
            Err(e) => error!("Could not archive the log of database {}: {}", key, e),
        }
    }

    /// Starts archiving any storage location's log nothing attached yet, ahead
    /// of its cut.
    ///
    /// The install hook only sees a log the moment it is installed. Whether a
    /// location is a stream can change after that — a backup location turned
    /// primary — and without this its checkpoints would keep discarding records
    /// the archive needs. Attached before the cut, so the window opens on an
    /// archived log.
    ///
    /// Locations only. A log under this directory is a stream from the moment
    /// it exists, so the sweep and the hook already cover it, and one found
    /// detached was detached on purpose: re-attaching it here would hide that
    /// from `verify_log_is_archived`, which is what must notice.
    fn attach_unattached(&self, streams: &[(String, Arc<crate::core::wal::Wal>)]) {
        for (key, wal) in streams {
            if !key.starts_with(LOCATION_KEY_PREFIX)
                || wal.is_archiving()
                || self.archiving_suspended.load(Ordering::Acquire)
            {
                continue;
            }
            if let Err(e) = self.archive_log(key, wal) {
                error!("Could not archive the log of {key}: {e}");
                continue;
            }
            // Suspension may have landed in between; it detaches every
            // stream, and this one must not be the exception.
            if self.archiving_suspended.load(Ordering::Acquire) {
                let _ = wal.set_archive_dir(None);
            }
        }
    }

    pub fn staging_dir(&self) -> PathBuf {
        Path::new(&self.location).join(STAGING_DIR)
    }

    /// The backup key of `database` (a stream key: a top-level directory)
    /// when it is customer-controlled, `None` for every other. `Err` when it
    /// is one whose key this process does not hold: nothing of it may leave
    /// in the clear, so the caller leaves it out.
    fn customer_key(&self, database: &str) -> io::Result<Option<SealKey>> {
        #[cfg(feature = "tde")]
        {
            if database.is_empty() || database.starts_with(LOCATION_KEY_PREFIX) {
                return Ok(None);
            }
            let root = Path::new(&self.location);
            if !crate::core::tde::is_customer_controlled(root, database) {
                return Ok(None);
            }
            crate::core::tde::backup_key_for(root, database)
                .map(Some)
                .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e))
        }
        #[cfg(not(feature = "tde"))]
        {
            let _ = database;
            Ok(None)
        }
    }

    /// `names` as the catalogue records them: a customer-controlled
    /// database's become one sealed list ([`manifest::SEALED_NAMES_PREFIX`]).
    fn seal_names(&self, names: Vec<String>) -> io::Result<Vec<String>> {
        let mut out = Vec::with_capacity(names.len());
        let mut sealed: std::collections::BTreeMap<String, (SealKey, Vec<String>)> = Default::default();
        for name in names {
            let database = database_of(&name).to_string();
            match self.customer_key(&database)? {
                Some(key) => sealed.entry(database).or_insert_with(|| (key, Vec::new())).1.push(name),
                None => out.push(name),
            }
        }
        #[cfg(feature = "tde")]
        for (database, (key, names)) in sealed {
            out.push(manifest::seal_names(&database, &names, &key)?);
        }
        #[cfg(not(feature = "tde"))]
        let _ = sealed;
        Ok(out)
    }

    /// Where one log's cut segments wait.
    ///
    /// The root's segments stay directly in the staging directory, where a
    /// build that predates per-database streams left them, so an upgrade finds
    /// and uploads what it already staged.
    fn staging_dir_for(&self, key: &str) -> PathBuf {
        if key.is_empty() {
            self.staging_dir()
        } else {
            self.staging_dir().join(key)
        }
    }

    pub fn config(&self) -> &BackupConfig {
        &self.config
    }

    /// The database directory this service backs up.
    pub fn location(&self) -> &str {
        &self.location
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// A copy of the catalogue, for `SHOW BACKUPS`.
    pub async fn manifest_snapshot(&self) -> Manifest {
        self.manifest.lock().await.clone()
    }

    // ---- snapshot ----------------------------------------------------------

    /// Takes a snapshot and makes it restorable.
    ///
    /// Incremental when `incremental_min_bytes` is set: see
    /// [`BackupConfig::incremental_min_bytes`].
    pub async fn snapshot_now(self: &Arc<Self>) -> io::Result<SnapshotReport> {
        self.take_snapshot(Reuse::Allowed, false).await
    }

    /// [`Self::snapshot_now`], for a change the log does not describe: kept
    /// beside the retained ones, not in the place of one
    /// (`manifest::retained`).
    async fn snapshot_for_change(self: &Arc<Self>) -> io::Result<SnapshotReport> {
        self.take_snapshot(Reuse::Allowed, true).await
    }

    /// [`Self::snapshot_now`], reusing nothing an earlier snapshot stored:
    /// `BACKUP DATABASE FULL`. Later incremental ones build on it.
    pub async fn snapshot_full(self: &Arc<Self>) -> io::Result<SnapshotReport> {
        self.take_snapshot(Reuse::Nothing, false).await
    }

    async fn take_snapshot(self: &Arc<Self>, reuse: Reuse, for_change: bool) -> io::Result<SnapshotReport> {
        self.require_catalogue()?;
        let _one_at_a_time = self.snapshot_lock.lock().await;
        let attempt = self.activity.begin(activity::Operation::Snapshot);
        let mut id = None;
        let result = self.take_snapshot_locked(reuse, for_change, &mut id).await;
        if let (Err(_), Some(id)) = (&result, id) {
            self.discard_objects_of(&id).await;
        }
        attempt.finish(&result, |report| {
            format!(
                "{}: {} files, {} bytes compressed, in {:.1}s",
                report.id,
                report.file_count,
                report.compressed_bytes,
                report.elapsed.as_secs_f64()
            )
        });
        result
    }

    /// [`Self::take_snapshot`] once it holds `snapshot_lock`.
    async fn take_snapshot_locked(
        self: &Arc<Self>,
        reuse: Reuse,
        for_change: bool,
        started_id: &mut Option<String>,
    ) -> io::Result<SnapshotReport> {
        let started = std::time::Instant::now();
        let started_at = timeutil::now_unix();

        #[cfg(test)]
        let in_turn = gate_turn().lock().await;
        // Exclusive for the whole copy, and first: see `RELOCATION_GATE`.
        let no_relocation = relocation_gate().write().await;
        // Exclusive for the whole copy: compaction is the one writer whose
        // effects replay cannot reconstruct.
        let _no_compaction = compaction_gate().write().await;
        // Exclusive only until the copy's start is fixed below: see
        // `DELETION_GATE`.
        let no_deletion = deletion_gate().write().await;
        #[cfg(test)]
        drop(in_turn);

        // Before the first cut, so each location's log is a stream of this
        // snapshot and its window opens with the copy's.
        let locations = self.pool_locations_for_snapshot()?;
        let streams = self.log_streams();

        // Read before the log is cut, so every bundle this snapshot's window
        // produces lands at or above it. A bundle already archived under a
        // lower sequence holds only records an earlier checkpoint flushed into
        // the data files, which the copy below therefore contains — so the
        // floor may over-keep by a bundle but can never cut one the restore
        // needs. This is what retention and restore use to tell the two apart;
        // `start_lsn` cannot, because the commit sequence restarts with the
        // log. See `manifest::segment_needed_by`.
        let first_segment_sequence = self.next_segment_sequence().await;

        // Flush every data file and cut every log, so the copy starts from a
        // point where the files are as complete as they can be and the window
        // that needs replaying begins here rather than at some earlier
        // checkpoint. Every log, because every database created with `CREATE
        // DATABASE` has one of its own and the copy below excludes live logs at
        // any depth — records left in one would be in neither the copy nor the
        // archive.
        //
        // A failure here fails the snapshot, though every healthy log has been
        // cut by then. A snapshot is one restore point for the whole location,
        // and a database whose log cannot be cut is one whose data files may
        // not hold what its log says was committed: published, the snapshot
        // would restore that database wrong and report nothing amiss. The
        // error names the database, so the others are not left guessing.
        self.checkpoint_all_logs().await?;
        let opened_at: HashMap<String, u64> = streams
            .iter()
            .map(|(key, wal)| (key.clone(), wal.commit_lsn()))
            .collect();
        let start_lsn = opened_at.get("").copied().unwrap_or(0);
        // No snapshot from here on asks about a drop at or before its window.
        for (key, wal) in &streams {
            wal.forget_drops_through(opened_at.get(key).copied().unwrap_or(0));
        }
        let dropped = DroppedDuringCopy::new(&streams, &opened_at);
        // Each window's start is fixed: a barrier from here commits past it,
        // and its deletion follows it.
        drop(no_deletion);

        let mut files = self.snapshot_file_list(&locations)?;
        if files.is_empty() {
            return Err(io::Error::other(format!(
                "{} holds no database files to snapshot",
                self.location
            )));
        }
        // Tables on a key/value store, copied out as one cut while the copy
        // runs: inside the window, so every transaction the cut holds is
        // committed in the log a restore replays. Their names may match files
        // the walk found — what a move to the store left behind — and the copy
        // is the table.
        let cold = cold::copy_cold_tables(Path::new(&self.location), timeutil::now_unix).await;
        files.retain(|(name, _)| !cold.files.iter().any(|(copied, _)| copied == name));
        files.extend(cold.files.iter().cloned());
        if !cold.uncovered.is_empty() {
            warn!(
                "snapshot of {} does not contain {} table(s), which a restore will not bring back: {}",
                self.location,
                cold.uncovered.len(),
                cold.uncovered
                    .iter()
                    .map(|u| format!("{} ({})", u.qualified(), u.reason))
                    .collect::<Vec<_>>()
                    .join("; ")
            );
        }
        #[cfg(test)]
        upload_hooks::parked_here(&self.location).await;

        let id = format!(
            "snap-{}-{:08x}{}",
            timeutil::format_basic(started_at),
            fastrand::u32(..),
            if for_change { manifest::CHANGE_SNAPSHOT } else { "" }
        );
        *started_id = Some(id.clone());
        let key = self.object_key(&format!("snapshots/{id}.rdba.zst"));

        info!(
            "Snapshot {} starting: {} files from {} at LSN {}",
            id,
            files.len(),
            self.location,
            start_lsn
        );

        let staged_before = self.staged_lengths(&locations)?;
        // Large files first, as objects of their own (or references to ones an
        // earlier snapshot stored); the rest into this snapshot's archive.
        let (reuse, incremental_depth, full_at) = self.plan_reuse(reuse, started_at).await;
        let (archived, objects, objects_uncompressed, objects_compressed) =
            if reuse != Reuse::OneArchive && self.config.incremental_min_bytes > 0 {
                let reusable = match reuse {
                    Reuse::Allowed => {
                        let mut found = self.manifest.lock().await.reusable_objects();
                        found.retain(|_, key| self.client.reusable(key));
                        found
                    }
                    _ => HashMap::new(),
                };
                self.store_large_files(&id, &files, &dropped, reusable).await?
            } else {
                (files.clone(), Vec::new(), 0, 0)
            };
        let (uncompressed, compressed) = self.upload_snapshot(&key, &archived, &dropped).await?;
        let (uncompressed, compressed) =
            (uncompressed + objects_uncompressed, compressed + objects_compressed);
        // A dropped table's sidecar is gone, not folded: whatever it staged
        // went with the table (see `DroppedDuringCopy`).
        let staged_before: HashMap<String, u64> = staged_before
            .into_iter()
            .filter(|(name, _)| {
                !files
                    .iter()
                    .any(|(listed, path)| listed == name && !path.exists() && dropped.explains(path))
            })
            .collect();
        self.check_staged_appends(&staged_before, &locations)?;

        // A location that started holding tables while the copy ran is in
        // neither the copy nor this snapshot's list, and a restore would read
        // its tables as missing. Rare — it takes `STORAGE ADD LOCATION` or a
        // placement mid-copy — and refused rather than recorded.
        let appeared: Vec<String> = self
            .pool_locations_for_snapshot()?
            .into_iter()
            .filter(|location| !locations.contains(location))
            .map(|(_, path)| path)
            .collect();
        if !appeared.is_empty() {
            return Err(io::Error::other(format!(
                "storage location(s) {} started holding tables while snapshot {id} was being \
                 copied, so their files are not in it. Discarding it; retry the backup.",
                appeared.join(", ")
            )));
        }

        // Cut the logs again. Everything written while the copy ran is now in a
        // staged segment, and each window's `end_lsn` is the point a restore
        // must replay that database through for its copy to become consistent.
        //
        // The list is read again rather than reused: a database created while
        // the copy ran has a log of its own that nothing has cut yet, and
        // leaving it would strand those records. Its window opens at 0, which
        // is the truth — every record it has ever written is in the archive.
        //
        // The ends are read before that cut, together (see `read_cut`): with a
        // location, they are where a restore of this snapshot stops every log,
        // and read one log at a time they could pair a database's outcome with
        // a location log that does not yet hold its rows. The cut then stages
        // everything through them.
        let ending = self.log_streams();
        let ends = read_cut(&ending)?;
        self.checkpoint_all_logs().await?;
        let windows: Vec<manifest::LogWindow> = ends
            .into_iter()
            .map(|(key, end_lsn)| manifest::LogWindow {
                start_lsn: opened_at.get(&key).copied().unwrap_or(0),
                end_lsn,
                database: key,
            })
            .collect();
        let end_lsn = windows
            .iter()
            .find(|w| w.database.is_empty())
            .map(|w| w.end_lsn)
            .unwrap_or(0);

        // A file that appeared during the copy is not in the archive, but the
        // log records that filled it are. Naming it here lets a restore create
        // it empty so replay has somewhere to land.
        let mut names: Vec<String> = files.iter().map(|(name, _)| name.clone()).collect();
        for (name, _) in self.snapshot_file_list(&locations)? {
            if !names.contains(&name) {
                debug!(
                    "{} appeared during snapshot {}; it will be rebuilt from the log",
                    name, id
                );
                names.push(name);
            }
        }

        // Read under the relocation gate this copy still holds, which a
        // generation only changes under: the one each copied directory
        // carries in its own file.
        let generations: Vec<manifest::DbGeneration> = windows
            .iter()
            .filter(|w| !w.database.starts_with(LOCATION_KEY_PREFIX))
            .filter_map(|w| {
                let dir = if w.database.is_empty() {
                    PathBuf::from(&self.location)
                } else {
                    Path::new(&self.location).join(&w.database)
                };
                crate::core::database::generation::read(&dir).map(|generation| manifest::DbGeneration {
                    database: w.database.clone(),
                    generation,
                })
            })
            .collect();
        let file_count = names.len() as u32;
        let names = self.seal_names(names)?;
        let entry = SnapshotEntry {
            id: id.clone(),
            sequence: self.manifest.lock().await.next_snapshot_sequence(),
            key: key.clone(),
            started_at,
            finished_at: timeutil::now_unix(),
            start_lsn,
            end_lsn,
            first_segment_sequence: Some(first_segment_sequence),
            windows,
            compressed_bytes: compressed,
            uncompressed_bytes: uncompressed,
            file_count,
            compression_level: self.config.snapshot_level,
            files: names,
            objects,
            locations: locations
                .iter()
                .map(|(key, path)| manifest::PoolLocation {
                    key: key.clone(),
                    path: path.clone(),
                })
                .collect(),
            cold_tables: cold.tables.clone(),
            cold_copied_at: cold.copied_at,
            uncovered: cold.uncovered.clone(),
            generations,
            incremental_depth,
            full_at,
        };

        // Released before the archive flush: that is network work and holding
        // compaction off for it buys nothing. A rename or a move after this
        // point is past the window's end and in no file this snapshot names.
        drop(_no_compaction);
        drop(no_relocation);

        // Upload the window's log immediately. Until it is up there the
        // snapshot object exists but cannot be restored from.
        self.archive_wal_now().await?;
        self.verify_log_is_archived(&id, &entry.windows).await?;

        // Recorded only once the log behind it is known to be in S3, so a
        // catalogue entry always names a snapshot that can actually be
        // restored.
        {
            let mut manifest = self.manifest.lock().await;
            // A reused object must still be referenced by a snapshot in the
            // catalogue at the moment this one joins it. A prune running
            // concurrently plans under this same lock: either it saw this
            // entry and keeps the object, or it already dropped the last
            // snapshot naming it and is deleting it — and then this snapshot
            // would restore from an object that is gone. Refused, not
            // repaired: the next snapshot simply uploads the file again.
            let own_prefix = self.config.key(&format!("snapshots/{id}/"));
            let live: std::collections::HashSet<&str> = manifest
                .snapshots
                .iter()
                .flat_map(|s| s.objects.iter().flat_map(manifest::FileObject::keys))
                .collect();
            if let Some((gone, name)) = entry.objects.iter().find_map(|o| {
                o.keys()
                    .find(|key| !key.starts_with(&own_prefix) && !live.contains(key))
                    .map(|key| (key, &o.name))
            }) {
                return Err(io::Error::other(format!(
                    "snapshot {id} reused {gone} for {name}, but retention removed it while the \
                     snapshot ran; the snapshot is abandoned and the next one will upload it"
                )));
            }
            manifest.snapshots.push(entry.clone());
        }

        // A whole copy of every database's ledger and vault files, at or
        // above this snapshot's first sequence, so a restore from it has
        // them wherever they live: a snapshot copies only those inside the
        // database's directory (`sidecars`).
        {
            let _one_at_a_time = self.archive_lock.lock().await;
            let databases: Vec<String> = streams.iter().map(|(key, _)| key.clone()).collect();
            self.ship_sidecars_locked(&databases, true).await;
        }

        self.prune().await?;
        self.publish_manifest().await?;

        let report = SnapshotReport {
            id,
            key,
            file_count: entry.file_count,
            uncompressed_bytes: uncompressed,
            compressed_bytes: compressed,
            start_lsn,
            end_lsn,
            elapsed: started.elapsed(),
            cold_tables: entry.cold_tables.len(),
            uncovered: entry.uncovered.iter().map(|u| u.qualified()).collect(),
        };

        info!(
            "Snapshot {} complete: {} files, {} -> {} bytes ({:.1}x) in {:.1}s, LSN {}..{}",
            report.id,
            report.file_count,
            report.uncompressed_bytes,
            report.compressed_bytes,
            report.ratio(),
            report.elapsed.as_secs_f64(),
            report.start_lsn,
            report.end_lsn
        );
        Ok(report)
    }

    /// What this snapshot may reuse, how many in a row could, and when the
    /// full one they build on finished ([`BackupOptions::full_every`]).
    async fn plan_reuse(&self, asked: Reuse, now: u64) -> (Reuse, u32, u64) {
        if asked != Reuse::Allowed || self.config.incremental_min_bytes == 0 {
            return (asked, 0, 0);
        }
        let options = &self.config.options;
        let manifest = self.manifest.lock().await;
        let Some(newest) = manifest.snapshots_newest_first().first().copied() else {
            return (Reuse::Nothing, 0, 0);
        };
        let depth = newest.incremental_depth.saturating_add(1);
        // One taken before depths were recorded counts as a full one.
        let full_at = if newest.full_at == 0 { newest.finished_at } else { newest.full_at };
        let too_many = options.full_every > 0 && depth > options.full_every;
        let too_old = options.full_max_age_secs > 0 && now.saturating_sub(full_at) >= options.full_max_age_secs;
        if too_many || too_old {
            info!(
                "This snapshot is a full one: {}",
                if too_many {
                    format!("{} incremental ones since the last (--s3-full-every)", newest.incremental_depth)
                } else {
                    format!("the last finished at {} (--s3-full-max-age-hours)", timeutil::format_rfc3339(full_at))
                }
            );
            return (Reuse::Nothing, 0, 0);
        }
        (Reuse::Allowed, depth, full_at)
    }

    /// Removes what a snapshot that failed had uploaded. No restore could
    /// have picked it up, since only the catalogue names one; it is storage
    /// nobody would delete. Best-effort, and never for a snapshot that made
    /// it into the catalogue before the failure.
    async fn discard_objects_of(&self, id: &str) {
        let removed: io::Result<usize> = async {
            let listed = self.client.list_prefix(&self.config.key(&format!("snapshots/{id}"))).await?;
            let keys: Vec<String> = listed.into_iter().map(|(key, _)| key).collect();
            // Under the lock a snapshot joins the catalogue under.
            if self.manifest.lock().await.snapshots.iter().any(|s| s.id == id) || keys.is_empty() {
                return Ok(0);
            }
            self.client.delete_objects(&keys).await?;
            Ok(keys.len())
        }
        .await;
        match removed {
            Ok(0) => {}
            Ok(n) => info!("Snapshot {id} was abandoned; the {n} object(s) it had uploaded are removed"),
            Err(e) => debug!("What the abandoned snapshot {id} had uploaded could not be removed: {e}"),
        }
    }

    /// Removes the objects of snapshots a stop cut short, which no catalogue
    /// names. Only ones begun over a day ago: another process of this server
    /// handing over to this one may still be recording a younger one.
    async fn sweep_abandoned_snapshots(&self) {
        let limit = format!("snap-{}", timeutil::format_basic(timeutil::now_unix().saturating_sub(86_400)));
        let root = self.config.key("snapshots/");
        let listed = match self.client.list_prefix(&root).await {
            Ok(listed) => listed,
            Err(e) => {
                debug!("Could not list {root} for abandoned snapshots: {e}");
                return;
            }
        };
        let orphans: Vec<String> = {
            let manifest = self.manifest.lock().await;
            let named: std::collections::HashSet<&str> = manifest.snapshots.iter().flat_map(|s| s.keys()).collect();
            listed
                .into_iter()
                .map(|(key, _)| key)
                .filter(|key| {
                    let own = key.strip_prefix(&root).unwrap_or_default();
                    own.starts_with("snap-") && own < limit.as_str() && !named.contains(key.as_str())
                })
                .collect()
        };
        if orphans.is_empty() {
            return;
        }
        match self.client.delete_objects(&orphans).await {
            Ok(()) => info!("Removed {} object(s) of snapshots that never finished", orphans.len()),
            Err(e) => warn!("Could not remove {} object(s) of snapshots that never finished: {e}", orphans.len()),
        }
    }

    /// Total bytes waiting in the staging directory.
    pub fn staged_bytes(&self) -> u64 {
        self.staged_segments()
            .unwrap_or_default()
            .iter()
            .filter_map(|p| std::fs::metadata(p).ok().map(|m| m.len()))
            .sum()
    }

    /// The last attempt of each operation, the last error and the next
    /// scheduled runs.
    pub fn activity(&self) -> activity::Activity {
        self.activity.snapshot()
    }

    /// True while checkpoints have been told to stop staging.
    pub fn archiving_is_suspended(&self) -> bool {
        self.archiving_suspended.load(Ordering::Acquire)
    }

    /// Suspends or resumes archiving according to how full staging is.
    ///
    /// Resumption uses half the ceiling rather than the ceiling itself, so a
    /// directory hovering at the limit does not flap between the two states
    /// once per tick.
    pub fn enforce_staging_ceiling(&self) {
        let ceiling = self.config.staging_max_bytes;
        let staged = self.staged_bytes();
        let suspended = self.archiving_suspended.load(Ordering::Acquire);

        let Some(suspend) = staging_action(staged, ceiling, suspended) else {
            return;
        };

        let streams = self.log_streams();
        if suspend {
            // Every log that can be named, and every one this service ever
            // attached: one it can no longer name would otherwise go on
            // filling the disk this exists to protect. Detaching cannot fail.
            let attached: Vec<Arc<crate::core::wal::Wal>> = self
                .attached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter_map(std::sync::Weak::upgrade)
                .collect();
            for wal in streams.iter().map(|(_, wal)| wal).chain(attached.iter()) {
                let _ = wal.set_archive_dir(None);
            }
            self.archiving_suspended.store(true, Ordering::Release);
            error!(
                "Log archiving SUSPENDED: {} bytes are staged in {} and uploads are not keeping \
                 up, which would eventually fill the disk and stop the database. Point-in-time \
                 recovery is broken from this moment until archiving resumes and a new snapshot \
                 is taken. Fix the upload failures above; archiving resumes on its own once \
                 staging drains below {} bytes.",
                staged,
                self.staging_dir().display(),
                ceiling / 2
            );
        } else {
            for (key, wal) in &streams {
                if let Err(e) = self.archive_log(key, wal) {
                    error!("Could not resume log archiving: {e}");
                    return;
                }
            }
            self.archiving_suspended.store(false, Ordering::Release);
            warn!(
                "Log archiving resumed after draining to {} bytes. Point-in-time recovery has a \
                 gap covering the suspension; take a snapshot to establish a new baseline.",
                staged
            );
        }
    }

    /// Length of every staged-append sidecar in the database directory and in
    /// the storage locations a snapshot copies.
    fn staged_lengths(&self, locations: &[(String, String)]) -> io::Result<HashMap<String, u64>> {
        staged_lengths_in(Path::new(&self.location), locations)
    }

    /// Fails the snapshot if a staged-append fold landed while the copy ran.
    ///
    /// A sidecar that shrank was folded into its main file, and the copy may
    /// have taken the main file before the fold and the sidecar after it — in
    /// which case those bytes are in neither, and no log record exists to put
    /// them back. Refusing is the only honest answer: the next attempt will
    /// almost certainly succeed, whereas an uploaded snapshot with a hole in it
    /// is not discovered until someone needs it.
    fn check_staged_appends(
        &self,
        before: &std::collections::HashMap<String, u64>,
        locations: &[(String, String)],
    ) -> io::Result<()> {
        folded_while_copying(before, &self.staged_lengths(locations)?)
    }

    /// Confirms the log covering a snapshot has actually reached S3.
    ///
    /// `Wal::checkpoint` returns `Ok(())` when it *declines* to run — a
    /// transaction with pending in-place writes points into the log, so
    /// truncating underneath it would strand them. That is correct for the log,
    /// but it means a snapshot cannot conclude from a successful call that its
    /// window was cut and staged. Without this check the snapshot would record
    /// an `end_lsn` whose records were never archived, publish a catalogue
    /// entry that looks healthy, and produce a restore that silently stops
    /// short of consistency.
    ///
    /// So the condition is checked directly rather than inferred: the live log
    /// must be empty and the staging directory drained. A pending transaction
    /// is usually brief, so it is retried before giving up.
    async fn verify_log_is_archived(
        self: &Arc<Self>,
        snapshot_id: &str,
        windows: &[manifest::LogWindow],
    ) -> io::Result<()> {
        // Asked of every log under the location. A sub-database whose records
        // are still in its own live log leaves its files in the copy without
        // the log that reconciles them, which is the same failure as the root's
        // and just as silent.
        //
        // The question is whether every record *inside each window* is in the
        // archive — not whether the logs are empty. A checkpoint keeps what
        // was logged during its own sync pass, so under write load a log is
        // never empty, and requiring that discarded every snapshot and every
        // rollover taken while the database was busy.
        let streams = self.log_streams();
        if streams.is_empty() {
            // No log at all: nothing to archive, and the caller has already
            // been warned that this database has no point-in-time recovery.
            return Ok(());
        }
        let window_of = |key: &str| windows.iter().find(|w| w.database == key);

        const ATTEMPTS: u32 = 5;
        let mut short: Vec<String> = Vec::new();
        for attempt in 1..=ATTEMPTS {
            // Read before the upload below lists what is staged: whatever a
            // checkpoint had staged by now is in that listing.
            short = streams
                .iter()
                .filter_map(|(key, wal)| {
                    let w = window_of(key)?;
                    (!wal.staged_covers(w.start_lsn, w.end_lsn)).then(|| {
                        format!(
                            "{} through LSN {}",
                            if key.is_empty() { "<default>" } else { key.as_str() },
                            w.end_lsn
                        )
                    })
                })
                .collect();
            // Uploads everything staged so far; a failure here is the error.
            self.flush_staged_segments().await?;
            if short.is_empty() {
                return Ok(());
            }
            if attempt == ATTEMPTS {
                break;
            }
            debug!(
                "Snapshot {}: not yet staged: {}; retrying ({}/{})",
                snapshot_id,
                short.join(", "),
                attempt,
                ATTEMPTS
            );
            tokio::time::sleep(Duration::from_millis(200 * attempt as u64)).await;
            // A checkpoint can decline (another running, an in-place write
            // pending); cut again.
            self.checkpoint_all_logs().await?;
        }

        // Failing loses a snapshot; publishing would lose the ability to
        // restore one, and only at the moment someone needed it.
        Err(io::Error::other(format!(
            "snapshot {snapshot_id} was copied, but the log covering it could not be archived \
             (not staged: {}){}. Discarding it rather than recording a snapshot that cannot \
             be restored; retry the backup.",
            short.join(", "),
            if streams.iter().any(|(_, wal)| wal.is_poisoned()) {
                " — the log is poisoned by an earlier flush failure, so durability cannot be \
                 promised until the database is restarted"
            } else {
                ""
            }
        )))
    }

    /// The files a snapshot captures, with their lengths at scan time.
    ///
    /// Walks subdirectories. Every database created with `CREATE DATABASE`
    /// lives in one of them, and a listing that only took plain files left all
    /// of them out of every snapshot — silently, since the backup then
    /// succeeded over what remained. A restore came back with the default
    /// database and nothing else, which is the worst way to discover it.
    ///
    /// Names are relative paths with `/` separators, so a restore rebuilds the
    /// same shape. A storage location's files are named under its stream key,
    /// which a restore maps back to a directory (see [`restore`]).
    fn snapshot_file_list(
        &self,
        locations: &[(String, String)],
    ) -> io::Result<Vec<(String, PathBuf)>> {
        fn walk(dir: &Path, prefix: &str, files: &mut Vec<(String, PathBuf)>) -> io::Result<()> {
            for entry in std::fs::read_dir(dir)?.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };

                if file_type.is_dir() {
                    // The archive staging directory holds copies of what is
                    // being uploaded; backing it up would nest a snapshot
                    // inside a snapshot.
                    if EXCLUDED.contains(&name.as_str()) {
                        continue;
                    }
                    // A database left out of backups (sold per database):
                    // its directory is not copied.
                    if prefix.is_empty() && !crate::core::policy_hooks::backs_up(&name) {
                        continue;
                    }
                    // A mode switch's copy in progress.
                    if prefix.is_empty() && name.starts_with(SWITCH_DIR_PREFIX) {
                        continue;
                    }
                    if paged_working_dir(prefix, &name) {
                        continue;
                    }
                    // A customer-controlled database whose key is not held
                    // cannot be read, and is not sealed: left out, and said.
                    #[cfg(feature = "tde")]
                    if prefix.is_empty()
                        && crate::core::tde::is_customer_controlled(dir, &name)
                        && let Err(e) = crate::core::tde::backup_key_for(dir, &name)
                    {
                        warn!("Snapshot leaves out customer-controlled database \"{name}\": {e}");
                        continue;
                    }
                    let nested = format!("{}{}/", prefix, name);
                    walk(&entry.path(), &nested, files)?;
                    continue;
                }
                if !file_type.is_file() {
                    continue;
                }
                if excluded_file(&name)
                    || name.ends_with(crate::core::wal::SEGMENT_SUFFIX)
                {
                    continue;
                }
                files.push((format!("{}{}", prefix, name), entry.path()));
            }
            Ok(())
        }

        let mut files = Vec::new();
        walk(Path::new(&self.location), "", &mut files)?;
        // Flat: tables sit directly in a location, and a recursive walk would
        // take in whatever else is kept beneath it — another database's
        // location, say, which that database's own entry already covers.
        for (key, path) in locations {
            let entries = std::fs::read_dir(path).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("storage location {path} cannot be read for the snapshot: {e}"),
                )
            })?;
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                if !entry.file_type().map(|t| t.is_file()).unwrap_or(false)
                    || excluded_file(&name)
                    || name.ends_with(crate::core::wal::SEGMENT_SUFFIX)
                {
                    continue;
                }
                files.push((format!("{key}/{name}"), entry.path()));
            }
        }
        // Deterministic order, so two snapshots of an unchanged database
        // produce byte-identical archives and are trivially comparable.
        files.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(files)
    }

    /// Packs, compresses and uploads the archive, returning
    /// `(uncompressed, compressed)` bytes.
    ///
    /// Compression runs on a blocking thread and upload on the runtime, joined
    /// by a bounded channel: the compressor stalls when the network falls
    /// behind rather than buffering a database in memory.
    async fn upload_snapshot(
        self: &Arc<Self>,
        key: &str,
        files: &[(String, PathBuf)],
        dropped: &DroppedDuringCopy,
    ) -> io::Result<(u64, u64)> {
        let part_size = self.part_size_for(files);
        let (tx, rx) = kanal::bounded::<Vec<u8>>(2);

        let level = self.config.snapshot_level;
        let threads = self.compression_threads();
        let long_range = self.config.long_range;
        // Each file of a customer-controlled database is sealed under its
        // key, as `<db>/~sealed-<n>` (archive::add_sealed_file).
        let mut sealed_count: HashMap<String, usize> = HashMap::new();
        let mut owned: Vec<(String, PathBuf, Option<(String, SealKey)>)> = Vec::with_capacity(files.len());
        for (name, path) in files {
            let database = database_of(name);
            let seal = match self.customer_key(database)? {
                Some(key) => {
                    let n = sealed_count.entry(database.to_string()).or_insert(0);
                    let sealed_name = archive::sealed_entry_name(database, *n);
                    *n += 1;
                    Some((sealed_name, key))
                }
                None => None,
            };
            owned.push((name.clone(), path.clone(), seal));
        }
        let dropped = dropped.clone();
        let client = self.client.clone();
        let object = key.to_string();

        let producer = tokio::task::spawn_blocking(move || -> io::Result<u64> {
            let sink = client.sealing(&object, PartSink::new(tx, part_size))?;
            let mut encoder = new_encoder(sink, level, threads, long_range)?;

            let mut writer = archive::ArchiveWriter::new(&mut encoder, owned.len() as u32)?;
            let mut total = 0u64;
            for (name, path, seal) in &owned {
                #[cfg(feature = "tde")]
                if let Some((sealed_name, key)) = seal {
                    match std::fs::File::open(path) {
                        Ok(file) => total += writer.add_sealed_file(sealed_name, name, file, key)?,
                        Err(e) => {
                            dropped.leave_out(path, e)?;
                            writer.add_sealed_reader(sealed_name, name, 0, io::empty(), key)?;
                        }
                    }
                    continue;
                }
                #[cfg(not(feature = "tde"))]
                let _ = seal;
                match std::fs::File::open(path) {
                    Ok(file) => total += writer.add_open_file(name, file)?,
                    Err(e) => {
                        dropped.leave_out(path, e)?;
                        // The header already counts it. Empty is what a
                        // restore leaves of it at its barrier anyway.
                        writer.add_reader(name, 0, &mut io::empty())?;
                    }
                }
            }
            writer.finish()?;

            // `finish` flushes the zstd frame into the sink; the sink's own
            // `finish` then releases whatever is left as the final part.
            encoder.finish()?.finish()?.finish()?;
            Ok(total)
        });

        let uploaded = self.upload_parts(key.to_string(), rx.to_async()).await;

        let produced = producer
            .await
            .map_err(|e| io::Error::other(format!("snapshot compressor panicked: {e}")))?;

        // The compressor's error is reported first: an upload that failed
        // because the channel closed is a symptom of it, and the other way
        // round the compressor stops with the same channel error.
        let uncompressed = produced?;
        Ok((uncompressed, uploaded?))
    }

    /// Stores every file of at least `incremental_min_bytes` as an object of
    /// its own, or references the object an earlier snapshot stored for the
    /// same bytes. Returns the files left for the archive, the objects, and
    /// the uncompressed and newly uploaded compressed byte counts.
    ///
    /// Two passes over a file that is not reused: one to hash it for the
    /// lookup, one to compress and upload it, which hashes again. The second
    /// hash is the one recorded, so the catalogue always describes exactly the
    /// bytes in the object even if the file changed between passes. Either
    /// copy is a valid fuzzy copy: both were read after the checkpoint that
    /// opens this snapshot's replay window.
    async fn store_large_files(
        self: &Arc<Self>,
        id: &str,
        files: &[(String, PathBuf)],
        dropped: &DroppedDuringCopy,
        reusable: HashMap<(String, u64), String>,
    ) -> io::Result<(Vec<(String, PathBuf)>, Vec<manifest::FileObject>, u64, u64)> {
        let mut archived = Vec::new();
        let mut objects = Vec::new();
        let (mut uncompressed, mut compressed) = (0u64, 0u64);

        for (index, (name, path)) in files.iter().enumerate() {
            // A file left out here is in neither the archive nor an object,
            // so a restore creates it empty, as its barrier leaves it.
            let len = match std::fs::metadata(path) {
                Ok(meta) => meta.len(),
                Err(e) => {
                    dropped.leave_out(path, e)?;
                    continue;
                }
            };
            // A customer-controlled database's files go into the archive,
            // sealed: an object of its own would name it in the catalogue and
            // record a hash of its plaintext.
            if len < self.config.incremental_min_bytes || self.customer_key(database_of(name))?.is_some() {
                archived.push((name.clone(), path.clone()));
                continue;
            }
            let piece = self.config.incremental_chunk_bytes;
            if piece > 0 && len > piece {
                if let Some((object, stored)) =
                    self.store_pieces(id, index, name, path, len, piece, &reusable, dropped).await?
                {
                    uncompressed += len;
                    compressed += stored;
                    objects.push(object);
                }
                continue;
            }
            let hashed_path = path.clone();
            let hashed = tokio::task::spawn_blocking(move || hash_prefix(&hashed_path, len))
                .await
                .map_err(|e| io::Error::other(format!("snapshot hasher panicked: {e}")))?;
            let sha256 = match hashed {
                Ok(sha256) => sha256,
                Err(e) => {
                    dropped.leave_out(path, e)?;
                    continue;
                }
            };
            uncompressed += len;

            if let Some(key) = reusable.get(&(sha256.clone(), len)) {
                objects.push(manifest::FileObject {
                    name: name.clone(),
                    len,
                    sha256,
                    key: key.clone(),
                    pieces: Vec::new(),
                });
                continue;
            }

            let key = self.object_key(&format!("snapshots/{id}/{index:06}.zst"));
            let Some((sha256, stored)) = self.upload_file_object(&key, path, 0, len, dropped).await?
            else {
                uncompressed -= len;
                continue;
            };
            compressed += stored;
            objects.push(manifest::FileObject {
                name: name.clone(),
                len,
                sha256,
                key,
                pieces: Vec::new(),
            });
        }
        Ok((archived, objects, uncompressed, compressed))
    }

    /// Stores the first `len` bytes of `path` as pieces of `piece` bytes,
    /// reusing every piece an earlier snapshot stored with the same bytes.
    /// Returns the object and the compressed bytes newly uploaded, or `None`
    /// for a file a `DROP` took away first (see [`DroppedDuringCopy`]).
    ///
    /// Two passes over a piece that is not reused, as in
    /// [`Self::store_large_files`]: the recorded hash is the one taken while
    /// compressing, so each piece's entry describes its object exactly. The
    /// pieces of one file are read at different moments, which a fuzzy copy
    /// allows: each was read after the checkpoint that opens the replay
    /// window, the same as a single slow sequential read.
    #[allow(clippy::too_many_arguments)]
    async fn store_pieces(
        self: &Arc<Self>,
        id: &str,
        index: usize,
        name: &str,
        path: &Path,
        len: u64,
        piece: u64,
        reusable: &HashMap<(String, u64), String>,
        dropped: &DroppedDuringCopy,
    ) -> io::Result<Option<(manifest::FileObject, u64)>> {
        let mut pieces = Vec::new();
        let mut compressed = 0u64;
        let mut offset = 0u64;
        while offset < len {
            let want = piece.min(len - offset);
            let hashed_path = path.to_path_buf();
            let hashed = tokio::task::spawn_blocking(move || hash_range(&hashed_path, offset, want))
                .await
                .map_err(|e| io::Error::other(format!("snapshot hasher panicked: {e}")))?;
            let sha256 = match hashed {
                Ok(sha256) => sha256,
                Err(e) => {
                    dropped.leave_out(path, e)?;
                    return Ok(None);
                }
            };
            let number = pieces.len();
            if let Some(key) = reusable.get(&(sha256.clone(), want)) {
                pieces.push(manifest::Piece { len: want, sha256, key: key.clone() });
            } else {
                let key = self.object_key(&format!("snapshots/{id}/{index:06}.{number:06}.zst"));
                let Some((sha256, stored)) =
                    self.upload_file_object(&key, path, offset, want, dropped).await?
                else {
                    return Ok(None);
                };
                compressed += stored;
                pieces.push(manifest::Piece { len: want, sha256, key });
            }
            offset += want;
        }
        let object = manifest::FileObject {
            name: name.to_string(),
            len,
            sha256: String::new(),
            key: String::new(),
            pieces,
        };
        Ok(Some((object, compressed)))
    }

    /// Compresses the first `len` bytes of `path` into `key`, hashing exactly
    /// what it compresses. Returns the hash and the compressed size, or
    /// `None`, with nothing uploaded, for a file a `DROP` took away first
    /// (see [`DroppedDuringCopy`]).
    async fn upload_file_object(
        self: &Arc<Self>,
        key: &str,
        path: &Path,
        offset: u64,
        len: u64,
        dropped: &DroppedDuringCopy,
    ) -> io::Result<Option<(String, u64)>> {
        let part_size = self.config.part_size.max(5 * 1024 * 1024);
        let (tx, rx) = kanal::bounded::<Vec<u8>>(2);
        let level = self.config.snapshot_level;
        let threads = self.compression_threads();
        let long_range = self.config.long_range;
        let path = path.to_path_buf();
        let dropped = dropped.clone();
        let client = self.client.clone();
        let object = key.to_string();

        let producer = tokio::task::spawn_blocking(move || -> io::Result<Option<String>> {
            // Opened before anything reaches the sink: a file left out sends
            // no part, and the upload below then writes no object.
            let mut file = match std::fs::File::open(&path) {
                Ok(file) => file,
                Err(e) => {
                    dropped.leave_out(&path, e)?;
                    return Ok(None);
                }
            };
            if offset > 0 {
                file.seek(std::io::SeekFrom::Start(offset))?;
            }
            let sink = client.sealing(&object, PartSink::new(tx, part_size))?;
            let mut encoder = new_encoder(sink, level, threads, long_range)?;
            encoder.set_pledged_src_size(Some(len))?;
            let mut file = std::io::BufReader::with_capacity(256 * 1024, file);
            let mut digest = crate::core::fips::Sha256::new();
            let mut chunk = vec![0u8; 1024 * 1024];
            let mut remaining = len;
            while remaining > 0 {
                let want = chunk.len().min(remaining as usize);
                // Exactly `len`, as the archive does: a file that grows during
                // the copy is captured at the length it had, and the log
                // replay supplies the rest.
                file.read_exact(&mut chunk[..want])?;
                digest.update(&chunk[..want]);
                encoder.write_all(&chunk[..want])?;
                remaining -= want as u64;
            }
            encoder.finish()?.finish()?.finish()?;
            Ok(Some(to_hex(&digest.finalize())))
        });

        let uploaded = self.upload_parts(key.to_string(), rx.to_async()).await;
        let produced = producer
            .await
            .map_err(|e| io::Error::other(format!("snapshot compressor panicked: {e}")))?;
        let Some(sha256) = produced? else {
            uploaded?;
            return Ok(None);
        };
        Ok(Some((sha256, uploaded?)))
    }

    /// Part size that keeps a snapshot inside S3's 10 000-part ceiling.
    fn part_size_for(&self, files: &[(String, PathBuf)]) -> usize {
        part_size_from_files(self.config.part_size, files)
    }

    fn compression_threads(&self) -> u32 {
        if self.config.compression_threads > 0 {
            return self.config.compression_threads;
        }
        // Half the machine, capped: a backup should not evict the query
        // workload from every core it has.
        let available = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2);
        (available / 2).clamp(1, 8) as u32
    }

    /// [`upload_parts`] to this backup's bucket.
    async fn upload_parts(self: &Arc<Self>, key: String, rx: kanal::AsyncReceiver<Vec<u8>>) -> io::Result<u64> {
        upload_parts(self.client.raw(), self.config.upload_concurrency, key, rx).await
    }

    // ---- log archiving -----------------------------------------------------

    /// `BACKUP WAL`: [`Self::archive_wal_now`], insisting that every log is
    /// cut. The statement's promise is that once it returns, every commit
    /// made before it is recoverable from S3, and nothing checks that after
    /// it. A checkpoint declines (`Ok(false)`) while another runs, while a
    /// hold is taken, or while a transaction holds in-place writes, and a
    /// decline cuts and stages nothing: taken for a cut, the flush uploaded
    /// without the newest records and reported success, and a restore came
    /// back without them (CI, 2026-11-22: 10 rows of 20, the 10 committed
    /// just before `BACKUP WAL`). Here a declined checkpoint is tried again
    /// for up to [`BARRIER_PATIENCE`], and a log still uncut fails the flush
    /// with the reason.
    ///
    /// Not for the snapshot's own flush: it checks its window reached the
    /// archive afterwards and discards itself when not, which an error here
    /// would only delay and rename.
    pub async fn archive_wal_barrier(self: &Arc<Self>) -> io::Result<ArchiveReport> {
        self.archive_wal(Some(BARRIER_PATIENCE)).await
    }

    /// Cuts the live logs as far as their checkpoints will and uploads
    /// everything staged. A checkpoint that declines leaves its records in
    /// the live log for a later flush, so this alone is no barrier: a caller
    /// that needs every earlier commit covered uses
    /// [`Self::archive_wal_barrier`], or checks the archive afterwards as the
    /// snapshot does.
    pub async fn archive_wal_now(self: &Arc<Self>) -> io::Result<ArchiveReport> {
        self.archive_wal(None).await
    }

    async fn archive_wal(self: &Arc<Self>, insist: Option<Duration>) -> io::Result<ArchiveReport> {
        // Every log, not only the root's: a database created with `CREATE
        // DATABASE` keeps its own, and records left in it are recoverable from
        // nowhere. A checkpoint with nothing to do is cheap.
        //
        // The upload runs even when a cut failed. One database's log refusing
        // to be cut — a poisoned log refuses until restart — says nothing about
        // the segments every other database has already staged, and stopping
        // here stopped point-in-time recovery for all of them. The failure is
        // still the result, so the caller learns which database is not covered.
        let cut = self.cut_all_logs(insist).await;
        let uploaded = self.flush_staged_segments().await;
        let result = match (cut, uploaded) {
            (Ok(()), uploaded) => uploaded,
            (Err(cut), Ok(_)) => Err(cut),
            (Err(cut), Err(upload)) => Err(io::Error::other(format!(
                "{cut}; and uploading the segments that were staged failed too: {upload}"
            ))),
        };
        // The upload recorded its own outcome; a cut that failed is this
        // flush failing too, and the status has to say so, as the caller is
        // told.
        if let Err(e) = &result {
            self.activity.fail_last(activity::Operation::WalFlush, e.to_string());
        }
        result
    }

    /// Cuts every log under this location, so its records reach staging.
    ///
    /// Every log is attempted even after one fails, and the error names each
    /// that failed. Returning at the first one left every log sorted after it
    /// uncut, so a single poisoned sub-database stopped the archiving of every
    /// healthy database beside it until the process restarted.
    ///
    /// A log that cannot be named — its database's pool file does not parse —
    /// is reported the same way, after every other log has been cut.
    async fn checkpoint_all_logs(self: &Arc<Self>) -> io::Result<()> {
        self.cut_all_logs(None).await
    }

    /// [`Self::checkpoint_all_logs`], and with `insist` a checkpoint that
    /// declines is tried again until it cuts, for up to that long, and a log
    /// still uncut then is a failure.
    ///
    /// A checkpoint declines (`Ok(false)`) while another runs, while a hold
    /// is taken, or while a transaction holds in-place writes, and a decline
    /// cuts nothing: the records stay in the live log, unstaged. `BACKUP WAL`
    /// took any `Ok` for a cut and reported success with its barrier's last
    /// commits never uploaded. A restore from it came back without them (CI,
    /// 2026-11-22: 10 rows of 20, the 10 committed just before `BACKUP WAL`,
    /// while an automatic checkpoint that began before them was running).
    /// Follows the policy's choice of databases: detaches the log of one
    /// it now leaves out, and attaches again one it now takes in, asking for
    /// a snapshot so that database has a restore point (it was in none).
    /// Runs before every cut, so a change is in force within one log
    /// interval.
    fn apply_inclusion(self: &Arc<Self>) {
        let root = crate::core::wal::dir_key(&self.location);
        let suspended = self.archiving_suspended.load(Ordering::Acquire);
        let mut came_in = Vec::new();
        {
            let mut held = self.held_out.lock().unwrap_or_else(|e| e.into_inner());
            for (dir, wal) in crate::core::wal::registered() {
                let Some(key) = stream_key(&root, &dir) else { continue };
                if key.is_empty() {
                    continue;
                }
                if !stream_backed_up(&key) {
                    if wal.is_archiving() {
                        if let Err(e) = wal.set_archive_dir(None) {
                            error!("Could not stop archiving the log of database {key}: {e}");
                            continue;
                        }
                        info!("Database {key} is left out of backups from now on");
                    }
                    held.insert(key);
                } else if held.contains(&key) && !suspended {
                    match self.archive_log(&key, &wal) {
                        Ok(()) => {
                            held.remove(&key);
                            came_in.push(key);
                        }
                        Err(e) => error!("Could not archive the log of database {key}: {e}"),
                    }
                }
            }
        }
        // By directory, not by log: a database not opened since the start
        // has no log registered, and its files are still what the snapshot
        // copies. The first pass only records the set: the scheduler's
        // snapshot at start covers what was in then.
        let now_in: std::collections::BTreeSet<String> = std::fs::read_dir(&self.location)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|e| e.path().join(crate::core::storage::POOL_FILE).is_file())
                    .filter_map(|e| e.file_name().to_str().map(str::to_string))
                    .filter(|name| !EXCLUDED.contains(&name.as_str()) && crate::core::policy_hooks::backs_up(name))
                    .collect()
            })
            .unwrap_or_default();
        {
            let mut last = self.included.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(before) = last.as_ref() {
                for name in now_in.difference(before) {
                    if !came_in.contains(name) {
                        came_in.push(name.clone());
                    }
                }
            }
            *last = Some(now_in);
        }
        if !came_in.is_empty() {
            self.snapshot_soon(
                0,
                &format!("Database(s) {} taken into backups: a snapshot is due now", came_in.join(", ")),
            );
        }
    }

    /// A snapshot shortly, `delay_ms` from now, retried a few times if it
    /// fails. One at a time: asked for again while one is due, the one due
    /// covers it — unless it has already begun its copy, which then may not
    /// hold what this request is for (a database promoted, created or
    /// fenced after its first listing), so one more is taken after it. That
    /// follow-up used to be dropped: the request was folded into a snapshot
    /// whose copy predated it, and nothing past it was snapshotted until the
    /// schedule came round.
    fn snapshot_soon(self: &Arc<Self>, delay_ms: u64, why: &str) {
        if self.snapshot_wanted.swap(true, Ordering::AcqRel) {
            self.snapshot_again.store(true, Ordering::Release);
            return;
        }
        info!("{why}");
        let service = self.clone();
        tokio::spawn(async move {
            loop {
                // Cleared before the wait, so a request from here on — the
                // copy has not begun — is one this snapshot covers or one
                // that asks for the next.
                service.snapshot_again.store(false, Ordering::Release);
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let mut wait = Duration::from_secs(5);
                for attempt in 1..=5 {
                    match service.snapshot_for_change().await {
                        Ok(_) => break,
                        Err(e) => {
                            error!("A snapshot that was due failed (attempt {attempt}): {e}");
                            tokio::time::sleep(wait).await;
                            wait *= 2;
                        }
                    }
                }
                if service.snapshot_again.load(Ordering::Acquire) {
                    info!("Asked for again while it was being taken: another snapshot is due now");
                    continue;
                }
                service.snapshot_wanted.store(false, Ordering::Release);
                // A request between the load and the store found the flag
                // still set and only marked itself: taken here, unless it
                // was the one to start the next loop.
                if !service.snapshot_again.load(Ordering::Acquire)
                    || service.snapshot_wanted.swap(true, Ordering::AcqRel)
                {
                    break;
                }
            }
        });
    }

    /// Takes a snapshot shortly, after a `Replaced` fence in `stream`: until
    /// one is taken, a restore to any point past the fence is refused
    /// (`Manifest::blocking_fence`) and a standby waits for it. One at a time,
    /// and one more after a copy a fence came too late for
    /// ([`Self::snapshot_soon`]).
    fn snapshot_after_fence(self: &Arc<Self>, stream: &str, generation: &str) {
        if tokio::runtime::Handle::try_current().is_err() {
            warn!(
                "generation {generation} of {stream:?} needs a snapshot and none could be scheduled \
                 here; the next scheduled one covers it"
            );
            return;
        }
        // A moment for the statement that fenced to finish, so the snapshot
        // holds what it did, not the middle of it.
        self.snapshot_soon(
            FENCE_SNAPSHOT_DELAY_MS.load(Ordering::Relaxed),
            &format!(
                "A change the log does not describe started generation {generation} of {}: a snapshot \
                 is due now",
                if stream.is_empty() { "the default database" } else { stream }
            ),
        );
    }

    async fn cut_all_logs(self: &Arc<Self>, insist: Option<Duration>) -> io::Result<()> {
        self.apply_inclusion();
        let (streams, mut failed) = self.log_streams_checked();
        self.attach_unattached(&streams);
        for (key, wal) in streams {
            let w = wal.clone();
            let outcome = tokio::task::spawn_blocking(move || match insist {
                None => w.checkpoint().map(|_| ()),
                Some(patience) => cut_until_done(&w, patience),
            })
                .await
                .map_err(|e| io::Error::other(e.to_string()))
                .and_then(|r| r);
            if let Err(e) = outcome {
                failed.push(format!(
                    "the log of database {} could not be cut: {e}",
                    if key.is_empty() {
                        "<default>"
                    } else {
                        key.as_str()
                    }
                ));
            }
        }
        if failed.is_empty() {
            Ok(())
        } else {
            Err(io::Error::other(failed.join("; ")))
        }
    }

    /// The names of the files `body`'s records write to, from the live log of
    /// `stream` (see [`SegmentEntry::files`]). A file the log no longer knows
    /// (dropped since) is left out: its records are voided by the drop's
    /// barrier on replay.
    fn file_names_in(&self, stream: &str, body: &[u8]) -> Vec<String> {
        let ids = crate::core::wal::scan_file_ids(body);
        if ids.is_empty() {
            return Vec::new();
        }
        let Some(wal) = self
            .log_streams_checked()
            .0
            .into_iter()
            .find(|(key, _)| key == stream)
            .map(|(_, wal)| wal)
        else {
            return Vec::new();
        };
        let mut names: Vec<String> = wal
            .registered_files()
            .into_iter()
            .filter(|(id, _)| ids.contains(id))
            .filter_map(|(_, path)| path.file_name().and_then(|n| n.to_str()).map(str::to_string))
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// Uploads staged segments without cutting the live log first.
    ///
    /// Used by the background task, which does not want to force a checkpoint —
    /// and its fsync of every data file — on a schedule of its own.
    ///
    /// Except while a database keeps tables on a storage location: then every
    /// log is cut behind one [`read_cut`] first, and the cut is recorded once
    /// the bundles holding it are. Uploading what a database's log staged on
    /// its own put a transaction's outcome in the archive without the rows its
    /// location's log still held, and a restore came back with a later commit
    /// and without an earlier one.
    /// The directory holding `database`'s ledger and vault sidecars.
    fn sidecar_dir_of(&self, database: &str) -> PathBuf {
        crate::core::ledger_hooks::sidecar_dir(&self.database_dir_of(database).to_string_lossy())
    }

    /// `database`'s own directory.
    fn database_dir_of(&self, database: &str) -> PathBuf {
        if database.is_empty() {
            PathBuf::from(&self.location)
        } else {
            Path::new(&self.location).join(database)
        }
    }

    /// Ships what changed in the sidecar directories of `databases` (with
    /// `full`, each whole) and records each shipment in the catalogue, for
    /// the caller to publish. Under `archive_lock`. Returns how many were
    /// recorded; a database that fails is reported, and its changes go with
    /// its next shipment.
    async fn ship_sidecars_locked(self: &Arc<Self>, databases: &[String], full: bool) -> u32 {
        if full {
            self.sidecars.reset();
        }
        let mut shipped = 0;
        for database in databases {
            if database.starts_with(LOCATION_KEY_PREFIX) {
                continue;
            }
            let dir = self.sidecar_dir_of(database);
            if !dir.is_dir() {
                continue;
            }
            match self.ship_sidecars_of(database, &dir, full).await {
                Ok(true) => shipped += 1,
                Ok(false) => {}
                Err(e) => warn!(
                    "Backup of {}: the ledger and vault files of {} ({}) were not shipped this pass: {e}. \
                     A restore past the last snapshot lacks their changes until a later shipment.",
                    self.location,
                    if database.is_empty() { "the default database" } else { database.as_str() },
                    dir.display()
                ),
            }
        }
        shipped
    }

    async fn ship_sidecars_of(self: &Arc<Self>, database: &str, dir: &Path, full: bool) -> io::Result<bool> {
        let this = self.clone();
        let (name, at) = (database.to_string(), dir.to_path_buf());
        let home = self.database_dir_of(database);
        let capture = tokio::task::spawn_blocking(move || {
            // Of one generation, or not at all this pass: a database dropped
            // or replaced under the capture would ship the old one's files
            // as removed, or the new one's as the old one's.
            if !home.is_dir() {
                return Ok(None);
            }
            let generation = crate::core::database::generation::read(&home);
            let capture = this.sidecars.capture(&name, &at, full, generation.as_deref())?;
            Ok::<_, io::Error>(capture.filter(|_| crate::core::database::generation::read(&home) == generation))
        })
        .await
        .map_err(|e| io::Error::other(format!("sidecar capture panicked: {e}")))??;
        let Some(mut capture) = capture else {
            return Ok(false);
        };
        let seal = self.customer_key(database)?;
        let sequence = self.next_segment_sequence().await;
        let key = self.object_key(&sidecars::object_suffix(database, sequence));
        let body = std::mem::take(&mut capture.body);
        let (level, threads, long_range) = (self.config.segment_level, self.compression_threads(), self.config.long_range);
        let compressed = tokio::task::spawn_blocking(move || compress_bundle(&body, level, threads, long_range))
            .await
            .map_err(|e| io::Error::other(format!("sidecar compressor panicked: {e}")))??;
        #[cfg(feature = "tde")]
        let compressed = match &seal {
            Some(seal_key) => crate::core::tde::envelope::seal(
                seal_key,
                crate::core::tde::envelope::Kind::LogBundle,
                &sidecars::seal_context(database, sequence),
                &compressed,
            )?,
            None => compressed,
        };
        #[cfg(not(feature = "tde"))]
        let _ = &seal;
        let compressed_bytes = compressed.len() as u64;
        self.client.put_object(&key, &compressed).await?;
        self.manifest.lock().await.record_sidecars(manifest::SidecarShipment {
            database: database.to_string(),
            sequence,
            key,
            archived_at: timeutil::now_unix(),
            files: capture.files.clone(),
            compressed_bytes,
            full: capture.full,
            generation: capture.generation.clone(),
        });
        self.sidecars.commit(capture);
        Ok(true)
    }

    async fn flush_staged_segments(self: &Arc<Self>) -> io::Result<ArchiveReport> {
        if let Err(e) = self.require_catalogue() {
            // Staging goes on growing while nothing may be uploaded.
            self.enforce_staging_ceiling();
            return Err(e);
        }
        let _one_at_a_time = self.archive_lock.lock().await;
        let attempt = self.activity.begin(activity::Operation::WalFlush);
        let result = self.flush_staged_segments_locked().await;
        // After every flush, failed or not. A failed one is the case the
        // ceiling exists for: checked only on success, a bucket that kept
        // refusing filled the disk instead of suspending archiving.
        self.enforce_staging_ceiling();
        attempt.finish(&result, |report| {
            if report.bundles == 0 {
                "nothing staged".to_string()
            } else {
                format!(
                    "{} bundle(s), {} segment(s), {} bytes compressed, LSN {}..{}",
                    report.bundles,
                    report.segments,
                    report.compressed_bytes,
                    report.first_lsn,
                    report.last_lsn
                )
            }
        });
        result
    }

    /// [`Self::flush_staged_segments`] once it holds `archive_lock`.
    async fn flush_staged_segments_locked(self: &Arc<Self>) -> io::Result<ArchiveReport> {
        let cut = self.cut_together().await;
        let staged = self.staged_by_stream()?;
        if cut.is_none() && staged.iter().all(|(_, paths)| paths.is_empty()) {
            // A mark whose logs had nothing left to stage is reached already.
            if self.record_marks().await {
                self.publish_manifest().await?;
                self.forget_recorded_marks().await;
            }
            return Ok(ArchiveReport::default());
        }
        let staged_names: Vec<String> = staged.iter().map(|(name, _)| name.clone()).collect();

        let mut report = ArchiveReport::default();

        // Segments are concatenated into bundles up to the configured size. The
        // concatenation replays exactly as the pieces would individually:
        // records are self-framing and stay in log order, and a transaction
        // split across a cut is reunited rather than being dropped for want of
        // its commit marker.
        //
        // Never across logs, though: each database's records name files by an
        // id derived from a table name, so two databases' streams cannot be
        // told apart once concatenated. One bundle belongs to exactly one.
        // Each bundle's staged files are deleted once it is in S3, so a
        // failure part-way leaves the bundles before it reachable only
        // through the catalogue: publish it before reporting the failure, or
        // a crash before the next flush loses them from every restore.
        let uploaded: io::Result<()> = async {
            for (database, paths) in staged {
                // A customer-controlled database's bundles go up sealed, or
                // stay staged until its key is held again.
                let seal = match self.customer_key(&database) {
                    Ok(seal) => seal,
                    Err(e) => {
                        warn!("The staged log of \"{database}\" stays staged: {e}");
                        continue;
                    }
                };
                for group in group_by_size(&paths, self.config.wal_bundle_bytes)? {
                    // Opened first and sized from the handles, so the body is
                    // allocated once at its final size rather than regrown per
                    // segment. A staged segment is never appended to, so the sum
                    // is exact; `read_to_end` still copes if it were not.
                    let mut files = Vec::with_capacity(group.len());
                    let mut total = 0usize;
                    for path in &group {
                        let file = std::fs::File::open(path)?;
                        total += file.metadata()?.len() as usize;
                        files.push(file);
                    }
                    let mut body = Vec::with_capacity(total);
                    for mut file in files {
                        file.read_to_end(&mut body)?;
                    }

                    let (first_lsn, last_lsn, commits) = crate::core::wal::scan_commit_range(&body);
                    let last_commit_micros = crate::core::wal::scan_commit_times(&body);
                    let fences = crate::core::wal::scan_fences(&body);
                    let uncompressed = body.len() as u64;
                    let files = self.file_names_in(&database, &body);

                    let sequence = self.next_segment_sequence().await;
                    // The root's bundles keep the flat layout an older build wrote, so
                    // its catalogue entries and objects line up across the upgrade.
                    let key = self.object_key(&if database.is_empty() {
                        format!("wal/{sequence:016x}-{first_lsn:016x}.wseg.zst")
                    } else {
                        format!("wal/{database}/{sequence:016x}-{first_lsn:016x}.wseg.zst")
                    });

                    let level = self.config.segment_level;
                    let threads = self.compression_threads();
                    let long_range = self.config.long_range;
                    let compressed = tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
                        compress_bundle(&body, level, threads, long_range)
                    })
                    .await
                    .map_err(|e| io::Error::other(format!("segment compressor panicked: {e}")))??;

                    #[cfg(feature = "tde")]
                    let (compressed, files) = match &seal {
                        Some(seal_key) => (
                            crate::core::tde::envelope::seal(
                                seal_key,
                                crate::core::tde::envelope::Kind::LogBundle,
                                &bundle_context(&database, sequence, first_lsn),
                                &compressed,
                            )?,
                            vec![manifest::seal_names(&database, &files, seal_key)?],
                        ),
                        None => (compressed, files),
                    };
                    #[cfg(not(feature = "tde"))]
                    let _ = &seal;
                    let compressed_bytes = compressed.len() as u64;
                    self.client.put_object(&key, &compressed).await?;

                    {
                        let mut manifest = self.manifest.lock().await;
                        let archived_at = timeutil::now_unix();
                        // Recorded with the bundle, in the same catalogue
                        // write, so no restore is planned from one without
                        // the other.
                        for (kind, generation, lsn) in &fences {
                            manifest.fences.push(manifest::ArchivedFence {
                                database: database.clone(),
                                segment_sequence: sequence,
                                archived_at,
                                kind: kind.as_str().to_string(),
                                generation: generation.clone(),
                                lsn: *lsn,
                            });
                        }
                        manifest.record_segment(SegmentEntry {
                            sequence,
                            database: database.clone(),
                            key,
                            archived_at,
                            first_lsn,
                            last_lsn,
                            compressed_bytes,
                            uncompressed_bytes: uncompressed,
                            segment_count: group.len() as u32,
                            files,
                            last_commit_micros,
                        });
                    }

                    report.bundles += 1;
                    report.segments += group.len() as u32;
                    report.uncompressed_bytes += uncompressed;
                    report.compressed_bytes += compressed_bytes;
                    if first_lsn != 0 && (report.first_lsn == 0 || first_lsn < report.first_lsn) {
                        report.first_lsn = first_lsn;
                    }
                    report.last_lsn = report.last_lsn.max(last_lsn);

                    debug!(
                        "Archived {} segments of {} ({} commits, LSN {}..{}) as {} bytes",
                        group.len(),
                        if database.is_empty() {
                            "the default database"
                        } else {
                            database.as_str()
                        },
                        commits,
                        first_lsn,
                        last_lsn,
                        compressed_bytes
                    );

                    // Only once the bundle is durably in S3. Deleting first and failing
                    // the upload would lose the records outright.
                    for path in &group {
                        if let Err(e) = std::fs::remove_file(path) {
                            warn!("Could not remove staged segment {}: {}", path.display(), e);
                        }
                    }
                }
            }
            Ok(())
        }
        .await;
        if let Err(e) = uploaded {
            if report.bundles > 0
                && let Err(publish) = self.publish_manifest().await
            {
                warn!(
                    "{} log bundle(s) were archived before a failure, and the catalogue listing \
                     them could not be published: {publish}",
                    report.bundles
                );
            }
            return Err(e);
        }

        // The ledger and vault files of every database whose log went up:
        // what they need for the commits just archived (`sidecars`).
        let uploaded_databases: Vec<String> = staged_names
            .iter()
            .filter(|name| report.bundles > 0 && !name.starts_with(LOCATION_KEY_PREFIX))
            .cloned()
            .collect();
        let shipped = self.ship_sidecars_locked(&uploaded_databases, false).await;

        // Only now: every bundle holding records through the cut is recorded.
        let recorded = match cut {
            Some(lsns) => self.record_cut(lsns, &staged_names).await,
            None => false,
        };

        let marked = self.record_marks().await;

        if report.bundles > 0 || recorded || shipped > 0 || marked {
            self.publish_manifest().await?;
            if marked {
                self.forget_recorded_marks().await;
            }
            info!(
                "Archived {} log segments in {} bundle(s), {} -> {} bytes, through LSN {}",
                report.segments,
                report.bundles,
                report.uncompressed_bytes,
                report.compressed_bytes,
                report.last_lsn
            );
        }
        Ok(report)
    }

    /// Reads a [`read_cut`] across every log and cuts them all behind it, when
    /// some database keeps tables on a storage location. `None` when none does,
    /// or when this pass cannot produce a cut — the next pass tries again, and
    /// a restore stops at the newest cut recorded meanwhile.
    async fn cut_together(self: &Arc<Self>) -> Option<Vec<manifest::CutLsn>> {
        if self.archiving_suspended.load(Ordering::Acquire) {
            return None;
        }
        let (streams, problems) = self.log_streams_checked();
        if !streams.iter().any(|(key, _)| key.starts_with(LOCATION_KEY_PREFIX)) {
            return None;
        }
        if !problems.is_empty() {
            // A log nobody can name is in no cut, and its database's outcomes
            // would be cut without it.
            warn!(
                "Backup of {}: no restore point this pass: {}",
                self.location,
                problems.join("; ")
            );
            return None;
        }
        let lsns = match read_cut(&streams) {
            Ok(lsns) => lsns,
            Err(e) => {
                warn!("Backup of {}: no restore point this pass: {e}", self.location);
                return None;
            }
        };
        if let Err(e) = self.checkpoint_all_logs().await {
            warn!("Backup of {}: {e}", self.location);
        }
        // A cut is only a restore point once everything through it is staged:
        // a checkpoint declines while another runs or an in-place write is
        // pending. `staged_covers` also asks whether anything after its first
        // argument was dropped unstaged — a snapshot window's question, so it
        // is passed the largest value and answers only the first.
        if let Some(((key, _), _)) = streams
            .iter()
            .zip(&lsns)
            .find(|((_, wal), (_, lsn))| !wal.staged_covers(u64::MAX, *lsn))
        {
            debug!(
                "Backup of {}: the log of {key:?} is not staged through the cut; no restore \
                 point this pass",
                self.location
            );
            return None;
        }
        Some(
            lsns.into_iter()
                .map(|(database, lsn)| manifest::CutLsn {
                    database,
                    lsn: Some(lsn),
                })
                .collect(),
        )
    }

    /// Records a cut whose bundles are all in the catalogue. Returns whether
    /// the catalogue changed.
    ///
    /// A log the catalogue knows that was not open at the cut wrote nothing
    /// then, so all of it is before the cut. One that was not
    /// open then but is now opened during this pass: what it logged since is
    /// after the cut and what it archived before is not, which one number
    /// cannot say — so no cut this pass.
    async fn record_cut(&self, mut lsns: Vec<manifest::CutLsn>, staged: &[String]) -> bool {
        let open_now: Vec<String> = self.log_streams().into_iter().map(|(key, _)| key).collect();
        let mut manifest = self.manifest.lock().await;
        // Every log a snapshot window names too: a cut that leaves one out
        // cannot serve that snapshot, and its restores would stop at the copy.
        let mut history = manifest.databases_with_segments();
        history.extend(staged.iter().cloned());
        for snapshot in &manifest.snapshots {
            history.extend(snapshot.windows.iter().map(|w| w.database.clone()));
        }
        history.sort();
        history.dedup();
        for database in history {
            if lsns.iter().any(|l| l.database == database) {
                continue;
            }
            if open_now.contains(&database) {
                debug!(
                    "Backup of {}: {database:?} opened during the cut; no restore point this pass",
                    self.location
                );
                return false;
            }
            lsns.push(manifest::CutLsn {
                database,
                lsn: None,
            });
        }
        lsns.sort_by(|a, b| a.database.cmp(&b.database));
        let segment_sequence = manifest.next_segment_sequence();
        manifest.record_cut(manifest::LogCut {
            segment_sequence,
            archived_at: timeutil::now_unix(),
            lsns,
        })
    }

    /// Staged segments, one entry per log, each in log order.
    ///
    /// The root's sit directly in the staging directory; every other log has a
    /// subdirectory named for its database.
    fn staged_by_stream(&self) -> io::Result<Vec<(String, Vec<PathBuf>)>> {
        fn segments_in(dir: &Path) -> io::Result<Vec<PathBuf>> {
            let mut staged = Vec::new();
            let entries = match std::fs::read_dir(dir) {
                Ok(e) => e,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(staged),
                Err(e) => return Err(e),
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                // `.partial` files are still being copied; leaving them for the
                // next flush is what makes staging atomic.
                if name.ends_with(crate::core::wal::SEGMENT_SUFFIX) {
                    staged.push(entry.path());
                }
            }
            // Names are zero-padded hex of a monotonic counter, so sorting them
            // reproduces log order.
            staged.sort();
            Ok(staged)
        }

        let root = self.staging_dir();
        let mut streams = vec![(String::new(), segments_in(&root)?)];

        // Subdirectories are read from disk rather than from `log_streams`, so
        // a database dropped while its last segments were still staged still
        // has them uploaded instead of stranded.
        let entries = match std::fs::read_dir(&root) {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(streams),
            Err(e) => return Err(e),
        };
        for entry in entries.flatten() {
            if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str().map(str::to_string) else {
                continue;
            };
            streams.push((name, segments_in(&entry.path())?));
        }
        streams.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(streams)
    }

    /// Every staged segment under this location, whichever log cut it.
    fn staged_segments(&self) -> io::Result<Vec<PathBuf>> {
        Ok(self
            .staged_by_stream()?
            .into_iter()
            .flat_map(|(_, paths)| paths)
            .collect())
    }

    async fn next_segment_sequence(&self) -> u64 {
        self.manifest.lock().await.next_segment_sequence()
    }

    // ---- catalogue ---------------------------------------------------------

    /// Where a new object goes: under the prefix, and named as sealed when
    /// backups are encrypted ([`crypt`]).
    fn object_key(&self, suffix: &str) -> String {
        self.client.object_name(self.config.key(suffix))
    }

    async fn publish_manifest(&self) -> io::Result<()> {
        // The last line of defence: publishing the placeholder would replace
        // every snapshot and bundle the real catalogue lists.
        self.require_catalogue()?;
        // Encoded and sent under one lock, so the catalogues reach the bucket
        // in the order they were encoded and the last one there is the newest.
        // The catalogue's own lock is not held over the PUT: a writer that
        // changes it meanwhile publishes after this one.
        let _publishing = self.publish_lock.lock().await;
        let (key, body) = {
            let mut manifest = self.manifest.lock().await;
            manifest.updated_at = timeutil::now_unix();
            // Refreshed rather than written once: a database directory that
            // moves would otherwise leave a restore repointing a storage pool
            // at a path this installation no longer uses.
            manifest.source_location = self.location.clone();
            (self.config.key(manifest::MANIFEST_KEY), self.client.encode_catalogue(&manifest)?)
        };
        self.client.put_object(&key, &body).await?;
        // Whatever this catalogue added or removed is what the second copy
        // lacks now.
        self.copy.wake();
        Ok(())
    }

    /// Drops snapshots past the retention count, and the segments that only
    /// they needed.
    ///
    /// A segment is kept while any surviving snapshot might replay it, which
    /// means anything whose records could belong to or follow the oldest
    /// remaining snapshot's copy window.
    pub async fn prune(self: &Arc<Self>) -> io::Result<u32> {
        self.prune_keeping(self.config.retain_snapshots).await
    }

    /// Drops everything past the newest `keep` snapshots, and the snapshots
    /// taken for a change that [`BackupConfig::retain_change_snapshots`] has
    /// no room for beside them. One a restore is reading stays until a prune
    /// after it.
    ///
    /// Split out from [`Self::prune`] so a rollover can ask for one generation
    /// without the configured retention having to say so — the two are separate
    /// policies over the same mechanism.
    pub async fn prune_keeping(self: &Arc<Self>, keep: usize) -> io::Result<u32> {
        self.require_catalogue()?;
        if keep == 0 {
            return Ok(0);
        }

        let gate = retention_gate().write().await;
        let changes = self.config.retain_change_snapshots();
        let mut pinned = pinned_snapshots(&self.config);
        // What a restore from the second copy reads goes from there once this
        // catalogue no longer names it.
        let copy = self.config.options.copy.as_ref().map(|copy| copy.config(&self.config));
        if let Some(copy) = &copy {
            pinned.extend(pinned_snapshots(copy));
        }
        if self.manifest.lock().await.plan_retention_with(keep, changes, &pinned).doomed.is_empty() {
            return Ok(0);
        }
        // Those that restores of other processes read (`pins`).
        pinned.extend(pins::pinned_in(self.client.raw(), &self.config).await?);
        if let Some(copy) = &copy {
            let there = async { pins::pinned_in(BackupClient::new(copy)?.raw(), copy).await }.await;
            match there {
                Ok(there) => pinned.extend(there),
                // Nothing goes from the copy before its own look at the pins.
                Err(e) => warn!("Who reads the backup copy is not known ({e}); retention here goes on"),
            }
        }
        let mut put_back = false;
        let doomed = loop {
            let retired = self.manifest.lock().await.retire(keep, changes, &pinned);
            let Some(mut retired) = retired else {
                if put_back {
                    self.publish_manifest().await?;
                }
                return Ok(0);
            };
            // Catalogue first. An object that outlives its entry is orphaned
            // storage; an entry that outlives its object is a restore that
            // fails partway through, which is far worse.
            self.publish_manifest().await?;
            // A reader that pinned a snapshot since goes by the catalogue
            // from before this one: the snapshot comes back.
            let late = pins::pinned_in(self.client.raw(), &self.config).await;
            if let Ok(late) = &late
                && !retired.snapshots.iter().any(|s| late.contains(&s.id))
            {
                break std::mem::take(&mut retired.doomed);
            }
            self.manifest.lock().await.put_back(retired);
            put_back = true;
            match late {
                Ok(late) => pinned.extend(late),
                Err(e) => {
                    self.publish_manifest().await?;
                    return Err(e);
                }
            }
        };
        drop(gate);
        self.client.delete_objects(&doomed).await?;

        info!("Backup retention removed {} objects", doomed.len());
        Ok(doomed.len() as u32)
    }

    /// Takes a fresh full snapshot and then removes every older generation.
    ///
    /// Deliberately in that order. The delete only runs if the snapshot
    /// succeeded, so a failed rollover leaves the previous backup exactly as it
    /// was rather than leaving the bucket empty — the one outcome worse than a
    /// stale backup is no backup.
    pub async fn rollover_now(self: &Arc<Self>) -> io::Result<(SnapshotReport, u32)> {
        let attempt = self.activity.begin(activity::Operation::Rollover);
        let result = self.roll_over().await;
        attempt.finish(&result, |(report, removed)| {
            format!("{} kept, {} object(s) from earlier generations removed", report.id, removed)
        });
        result
    }

    async fn roll_over(self: &Arc<Self>) -> io::Result<(SnapshotReport, u32)> {
        // Full, never incremental: the prune below removes every older
        // generation, and a snapshot that reused their objects would lose them.
        let report = self.take_snapshot(Reuse::OneArchive, false).await?;
        let removed = self.prune_keeping(1).await?;

        // Stamped only once both halves are done, and published on its own
        // because `prune_keeping` writes nothing when it finds nothing to
        // delete. This is the only trace a rollover leaves — the snapshot it
        // took is indistinguishable from any other — and the next one's
        // schedule is measured from it across restarts.
        //
        // Best-effort: the rollover itself succeeded, and failing it here would
        // report a backup that exists as a backup that did not happen. The cost
        // of the stamp not landing is one rollover sooner than asked for.
        {
            self.manifest.lock().await.last_rollover_at = timeutil::now_unix();
        }
        if let Err(e) = self.publish_manifest().await {
            warn!("Rollover finished but its timestamp could not be recorded: {e}");
        }

        info!(
            "Backup rolled over: new snapshot {} kept, {} object(s) from earlier generations removed",
            report.key, removed
        );
        Ok((report, removed))
    }

    // ---- encryption --------------------------------------------------------

    /// The wrapped data keys, when backups are encrypted.
    pub fn encryption_header(&self) -> Option<crypt::EncryptionHeader> {
        self.client.encryption_header()
    }

    /// `BACKUP ROTATE KEY`: seals from now on under a new data key, and wraps
    /// every key again under the configured provider. Returns the new key's
    /// id. If the catalogue cannot be published the new key stays in use, and
    /// the next catalogue that goes up records it: an object sealed under it
    /// is not listed before then either.
    pub async fn rotate_encryption_key(self: &Arc<Self>) -> io::Result<String> {
        self.require_catalogue()?;
        let id = self.client.rotate().await?;
        self.publish_manifest().await?;
        info!("Backups are sealed under key {id} from here on");
        Ok(id)
    }

    // ---- background --------------------------------------------------------

    /// Unix seconds the newest snapshot finished, if the catalogue holds one.
    async fn last_snapshot_at(&self) -> Option<u64> {
        self.manifest
            .lock()
            .await
            .snapshots_newest_first()
            .first()
            .map(|s| s.finished_at)
    }

    /// The same for those the schedule counts. One taken for a change does
    /// not put the next scheduled one off: with a change a day, none was
    /// taken by a server that also restarts.
    async fn last_counted_snapshot_at(&self) -> Option<u64> {
        self.manifest
            .lock()
            .await
            .snapshots_newest_first()
            .into_iter()
            .find(|s| !s.is_for_change())
            .map(|s| s.finished_at)
    }

    /// Unix seconds the newest segment bundle was archived, if there is one.
    async fn last_archive_at(&self) -> Option<u64> {
        self.manifest
            .lock()
            .await
            .segments
            .iter()
            .map(|s| s.archived_at)
            .max()
    }

    /// What the rollover schedule measures from.
    ///
    /// The recorded rollover when there is one. A catalogue written before that
    /// field existed reports 0, and the newest snapshot stands in for it: that
    /// is the last time the prefix was refreshed, so an upgraded server waits
    /// out the remainder of an interval instead of rolling over — and deleting
    /// every earlier generation — the moment it starts.
    async fn last_rollover_at(&self) -> Option<u64> {
        let manifest = self.manifest.lock().await;
        match manifest.last_rollover_at {
            0 => manifest
                .snapshots_newest_first()
                .first()
                .map(|s| s.finished_at),
            recorded => Some(recorded),
        }
    }

    /// Starts the scheduled snapshot, rollover and archive tasks.
    ///
    /// Each one measures its first run from what the catalogue says was last
    /// done, not from the moment this process started — see [`first_delay`] for
    /// what that fixes.
    pub fn spawn_background(self: &Arc<Self>) {
        if self.catalogue_state() == CatalogueState::Loaded {
            self.spawn_schedules();
        } else {
            self.spawn_catalogue_retry();
        }
    }

    /// The schedules themselves, once the catalogue is loaded.
    fn spawn_schedules(self: &Arc<Self>) {
        self.spawn_copy();
        // A database whose generation no snapshot copied — one fenced before
        // this service was up to see it, such as every database's first open
        // after the upgrade that added generations — has no restore point
        // past its fence until a snapshot is taken.
        let uncovered = {
            let manifest = self.manifest.try_lock().ok().map(|m| m.snapshots_newest_first().first().map(|s| (*s).clone()));
            let newest = manifest.flatten();
            self.log_streams()
                .into_iter()
                .filter(|(key, _)| !key.starts_with(LOCATION_KEY_PREFIX))
                .find_map(|(key, _)| {
                    let dir = if key.is_empty() { PathBuf::from(&self.location) } else { Path::new(&self.location).join(&key) };
                    let current = crate::core::database::generation::read(&dir)?;
                    // With no snapshot at all, the base one is due at once anyway.
                    let newest = newest.as_ref()?;
                    let copied = newest.generation_of(&key).map(str::to_string);
                    (copied.as_deref() != Some(current.as_str())).then_some((key, current))
                })
        };
        if let Some((stream, generation)) = uncovered {
            self.snapshot_after_fence(&stream, &generation);
        }
        if self.config.wal_flush_secs > 0 {
            let service = self.clone();
            let interval = Duration::from_secs(service.config.wal_flush_secs);
            tokio::spawn(async move {
                // This interval is a recovery point objective, and a restart is
                // not a reason to widen it. A crash is a reason to narrow it:
                // segments the previous run staged and never uploaded are still
                // sitting there, and starting from the last archive rather than
                // from now sends them at once.
                let mut delay = match service.last_archive_at().await {
                    Some(last) => first_delay(interval, last),
                    None => Duration::ZERO,
                };
                loop {
                    service.activity.schedule(activity::Operation::WalFlush, next_after(delay));
                    tokio::time::sleep(delay).await;
                    delay = interval;
                    if service.shutting_down.load(Ordering::Acquire) {
                        service.activity.schedule(activity::Operation::WalFlush, activity::Next::NotScheduled);
                        return;
                    }
                    service.activity.schedule(activity::Operation::WalFlush, activity::Next::Now);
                    // Cut the log first, so the interval means "recoverable to
                    // within this long" rather than "whatever happened to have
                    // been checkpointed".
                    if let Err(e) = service.archive_wal_now().await {
                        error!("Scheduled log archive failed: {e}");
                    }
                }
            });
        }

        // The snapshot schedule — and the base snapshot every other object in
        // the prefix rests on, which is why this task is spawned even when
        // snapshots are set to manual.
        //
        // Archiving starts the moment the service attaches to the log, so a
        // prefix with no snapshot in it is one accumulating segments that
        // nothing can be replayed onto: a growing bill for a backup that cannot
        // restore. "Manual" is a choice about the schedule, not a request for
        // that.
        {
            let service = self.clone();
            let interval = Duration::from_secs(self.config.snapshot_interval_secs);
            // Slowest a failing base snapshot is retried at. Capped by the
            // interval too, so a short schedule is never overtaken by its own
            // retries.
            let retry_ceiling = if interval.is_zero() {
                BASE_RETRY_CEILING
            } else {
                interval.min(BASE_RETRY_CEILING)
            };
            tokio::spawn(async move {
                let mut retry = BASE_RETRY_START;
                let mut delay = match service.last_snapshot_at().await {
                    // Nothing to restore onto: due now, whatever the schedule
                    // says.
                    None => Some(Duration::ZERO),
                    // A base is already there and no schedule was asked for.
                    Some(_) if interval.is_zero() => None,
                    Some(_) => Some(match service.last_counted_snapshot_at().await {
                        Some(last) => first_delay(interval, last),
                        None => Duration::ZERO,
                    }),
                };
                let mut retrying = false;
                while let Some(wait) = delay {
                    service.activity.schedule_snapshot(
                        next_after(wait),
                        retrying.then(|| {
                            format!(
                                "retrying the base snapshot after a failure, backing off up to {}s; \
                                 there is nothing to restore from until one succeeds",
                                retry_ceiling.as_secs()
                            )
                        }),
                    );
                    tokio::time::sleep(wait).await;
                    if service.shutting_down.load(Ordering::Acquire) {
                        service.activity.schedule_snapshot(activity::Next::NotScheduled, None);
                        return;
                    }
                    service.activity.schedule_snapshot(activity::Next::Now, None);
                    let failed = match service.snapshot_now().await {
                        Ok(_) => false,
                        Err(e) => {
                            error!("Scheduled snapshot failed: {e}");
                            true
                        }
                    };
                    // A base snapshot that failed leaves the prefix
                    // unrestorable with the log piling up behind it, so it is
                    // retried rather than left until the next interval — a day
                    // away, by default. Backing off doubles the wait, so a
                    // bucket that is simply misconfigured is not re-uploading
                    // the whole database every minute.
                    retrying = failed && service.last_snapshot_at().await.is_none();
                    delay = if retrying {
                        let wait = retry;
                        retry = (retry * 2).min(retry_ceiling);
                        Some(wait)
                    } else if interval.is_zero() {
                        None
                    } else {
                        retry = BASE_RETRY_START;
                        Some(interval)
                    };
                }
                service.activity.schedule_snapshot(activity::Next::NotScheduled, None);
            });
        }

        if self.config.verify_interval_secs > 0 {
            let service = self.clone();
            let interval = Duration::from_secs(service.config.verify_interval_secs);
            remove_cut_off_checks(Path::new(service.location()));
            tokio::spawn(async move {
                // The last outcome survives a restart in `/metrics`, and the
                // first check is measured from the last one (`first_delay`).
                // Sleeping a whole interval from every start, a shard
                // restarted more often than the interval never ran a check,
                // and reported "never verified" as a failed one.
                {
                    let manifest = service.manifest.lock().await;
                    if manifest.last_verify_at > 0 {
                        VERIFY_LAST_AT.store(manifest.last_verify_at, Ordering::Relaxed);
                        VERIFY_LAST_OK.store(manifest.last_verify_ok, Ordering::Relaxed);
                    }
                }
                let mut delay = match service.last_verify_at().await {
                    Some(last) => first_delay(interval, last),
                    None => interval,
                };
                loop {
                    tokio::time::sleep(delay).await;
                    delay = interval;
                    if service.shutting_down.load(Ordering::Acquire) {
                        return;
                    }
                    match service.verify_now(None, manifest::RecoveryTarget::Latest).await {
                        Ok(v) => info!(
                            "Scheduled backup verification: snapshot {} restored ({} files, {} log records) \
                             and {} table(s) verified",
                            v.snapshot_id,
                            v.files_restored,
                            v.records_applied,
                            v.verdicts.len()
                        ),
                        Err(e) => error!("Scheduled backup verification FAILED: {e}"),
                    }
                }
            });
        }

        if self.config.rollover_interval_secs > 0 {
            let service = self.clone();
            let interval = Duration::from_secs(service.config.rollover_interval_secs);
            tokio::spawn(async move {
                // Nothing recorded means there is nothing to reclaim yet: the
                // snapshot task above is taking the base right now, and rolling
                // over on top of it would mean a second full copy taken only to
                // delete the first.
                let mut delay = match service.last_rollover_at().await {
                    Some(last) => first_delay(interval, last),
                    None => interval,
                };
                loop {
                    service.activity.schedule(activity::Operation::Rollover, next_after(delay));
                    tokio::time::sleep(delay).await;
                    delay = interval;
                    if service.shutting_down.load(Ordering::Acquire) {
                        service.activity.schedule(activity::Operation::Rollover, activity::Next::NotScheduled);
                        return;
                    }
                    service.activity.schedule(activity::Operation::Rollover, activity::Next::Now);
                    // A failure is logged and the old generation is kept: the
                    // next rollover tries again, and until one succeeds there is
                    // still something to restore from.
                    if let Err(e) = service.rollover_now().await {
                        error!("Scheduled backup rollover failed: {e}");
                    }
                }
            });
        }

        // Staged bytes can cross the bundle threshold well before the interval
        // does on a write-heavy database. Checking often and uploading rarely
        // keeps the staging directory bounded without adding requests.
        //
        // The same tick watches the ceiling, so it runs whenever there is one:
        // with no bundle trigger and no flush interval nothing else checks it,
        // and checkpoints go on staging regardless.
        if self.config.wal_bundle_bytes > 0 || self.config.staging_max_bytes > 0 {
            let service = self.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    if service.shutting_down.load(Ordering::Acquire) {
                        return;
                    }
                    let staged = service.staged_bytes();
                    let bundle = service.config.wal_bundle_bytes;
                    if bundle > 0 && staged >= bundle {
                        if let Err(e) = service.flush_staged_segments().await {
                            error!("Log archive flush failed: {e}");
                        }
                    } else {
                        // No flush this tick, so the ceiling is checked here:
                        // to suspend a staging directory growing with nothing
                        // uploading it, and to resume one that has drained,
                        // which would otherwise stay suspended until the next
                        // bundle-sized burst.
                        service.enforce_staging_ceiling();
                    }
                }
            });
        }
    }

    /// The flush at the termination signal, started while the listeners
    /// drain. The process does not wait for it: [`Self::finish_on_shutdown`]
    /// is what it waits for.
    pub async fn shutdown(self: &Arc<Self>) {
        self.shutting_down.store(true, Ordering::Release);
        if let Err(e) = self.archive_wal_now().await {
            warn!("Log archive at the termination signal failed: {e}; the final one follows");
        }
    }

    /// The final archive flush, awaited by the process once its listeners
    /// have drained and before it leaves, so a clean stop leaves nothing
    /// staged. It waits behind a flush already running (the one at the
    /// signal). Before, only that one ran, in a task nothing waited for: a
    /// process that finished draining first ended the runtime under it, and
    /// its compressor was cancelled ("segment compressor panicked: task …
    /// was cancelled"), leaving the last commits off the bucket until the
    /// next start. At most `limit`: a bucket that does not answer must not
    /// hold a stop; what is staged stays on disk and ships at the next start.
    pub async fn finish_on_shutdown(self: &Arc<Self>, limit: Duration) {
        self.shutting_down.store(true, Ordering::Release);
        match tokio::time::timeout(limit, self.archive_wal_now()).await {
            Ok(Ok(_)) => info!("Final log archive on shutdown done"),
            Ok(Err(e)) => error!("Final log archive on shutdown failed: {e}; what is staged ships at the next start"),
            Err(_) => error!(
                "Final log archive on shutdown did not finish in {} s; what is staged ships at the next start",
                limit.as_secs()
            ),
        }
    }
}

/// How often [`read_cut`] tries before giving up on a busy server.
const CUT_ATTEMPTS: u32 = 10_000;

/// Every log's commit sequence, all at one instant, as `(stream key, LSN)` in
/// the order of `streams`.
///
/// Without a storage location there is nothing to pair — each database has its
/// own status — and one read of each log is the cut. With one, the rows of a
/// transaction are in the location's log and its outcome in its database's,
/// and two independent reads can pair an outcome with a location log that
/// does not hold its rows yet. So the databases are read first and the
/// locations after: rows are logged before their outcome, so every outcome the
/// first read takes in has its rows in the second. The databases are then read
/// again, and the whole read repeated if any moved: nothing a location logged
/// between the reads can then rest on an outcome the cut leaves out, since
/// whatever acts on an outcome — vacuum freeing a deleted version, say — runs
/// only once that outcome is logged. What a location holds past its read is
/// rows of transactions still in flight at the cut, as after a crash there.
fn read_cut(streams: &[(String, Arc<crate::core::wal::Wal>)]) -> io::Result<Vec<(String, u64)>> {
    let is_location = |key: &str| key.starts_with(LOCATION_KEY_PREFIX);
    if !streams.iter().any(|(key, _)| is_location(key)) {
        return Ok(streams
            .iter()
            .map(|(key, wal)| (key.clone(), wal.commit_lsn()))
            .collect());
    }
    let read = |locations: bool| -> Vec<u64> {
        streams
            .iter()
            .filter(|(key, _)| is_location(key) == locations)
            .map(|(_, wal)| wal.commit_lsn())
            .collect()
    };
    for attempt in 0..CUT_ATTEMPTS {
        let databases = read(false);
        let locations = read(true);
        if read(false) == databases {
            let (mut databases, mut locations) = (databases.into_iter(), locations.into_iter());
            return Ok(streams
                .iter()
                .map(|(key, _)| {
                    let lsn = if is_location(key) {
                        locations.next()
                    } else {
                        databases.next()
                    };
                    (key.clone(), lsn.expect("one reading per log"))
                })
                .collect());
        }
        if attempt % 64 == 63 {
            std::thread::yield_now();
        } else {
            std::hint::spin_loop();
        }
    }
    Err(io::Error::other(format!(
        "could not read the logs at one instant: a database committed during each of \
         {CUT_ATTEMPTS} attempts"
    )))
}

/// See [`BackupService::staged_lengths`]: keyed by the name the snapshot gives
/// the sidecar, a location's under its stream key.
fn staged_lengths_in(
    root: &Path,
    locations: &[(String, String)],
) -> io::Result<HashMap<String, u64>> {
    fn walk(dir: &Path, prefix: &str, lengths: &mut HashMap<String, u64>) -> io::Result<()> {
        for entry in std::fs::read_dir(dir)?.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Ok(file_type) = entry.file_type() else {
                continue;
            };

            // Sub-databases have sidecars of their own, and a fold racing
            // the copy is exactly as undetectable there as at the root.
            if file_type.is_dir() {
                if EXCLUDED.contains(&name) {
                    continue;
                }
                walk(&entry.path(), &format!("{prefix}{name}/"), lengths)?;
                continue;
            }
            // A configuration rewrite (`db_storage.cfg.tmp`, …) is renamed
            // over its file, not folded into it, and the copy skips it
            // (`staging_copy`): its going is no torn append.
            if !name.ends_with(".tmp") || staging_copy(name) {
                continue;
            }
            lengths.insert(
                format!("{prefix}{name}"),
                crate::core::sync_path::entry_metadata(&entry).map(|m| m.len()).unwrap_or(0),
            );
        }
        Ok(())
    }

    let mut lengths = HashMap::new();
    walk(root, "", &mut lengths)?;
    // Flat, as the copy is; see `snapshot_file_list`.
    for (key, path) in locations {
        for entry in std::fs::read_dir(path)?.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.ends_with(".tmp")
                && !staging_copy(name)
                && entry.file_type().map(|t| t.is_file()).unwrap_or(false)
            {
                lengths.insert(
                    format!("{key}/{name}"),
                    crate::core::sync_path::entry_metadata(&entry).map(|m| m.len()).unwrap_or(0),
                );
            }
        }
    }
    Ok(lengths)
}

/// See [`BackupService::check_staged_appends`].
fn folded_while_copying(before: &HashMap<String, u64>, after: &HashMap<String, u64>) -> io::Result<()> {
    for (name, was) in before {
        if *was == 0 {
            continue;
        }
        let now = after.get(name).copied().unwrap_or(0);
        if now < *was {
            return Err(io::Error::other(format!(
                "{name} was folded into its main file while the snapshot was being copied, \
                     so up to {} bytes are in neither the copy nor the log. Discarding this \
                     snapshot; retry it.",
                was - now
            )));
        }
    }
    Ok(())
}

/// What a snapshot's copy may find gone: a file a `DROP` deleted after the
/// copy began.
///
/// The deletion gate is held only while a snapshot fixes where its copy
/// begins, so a `DROP` during the upload deletes files the snapshot already
/// listed. Such a file needs no copy: its barrier committed past the
/// window's start, and a restore empties the file there whatever the copy
/// held (see [`crate::core::wal::Wal::recover_restoring`]). Anything else
/// gone is not explained and fails the snapshot. A rename or a move is the
/// case that matters: their copies write no log record, so a file one of
/// them took away would vanish from the snapshot and from every restore
/// after it; they wait for the upload instead (see [`RELOCATION_GATE`]).
#[derive(Clone)]
struct DroppedDuringCopy {
    /// Each stream's directory, as [`crate::core::wal::dir_key`] spells it,
    /// with its log and the start of its window: the database directories
    /// here and the storage locations outside them alike.
    windows: Arc<HashMap<String, (Arc<crate::core::wal::Wal>, u64)>>,
}

impl DroppedDuringCopy {
    fn new(
        streams: &[(String, Arc<crate::core::wal::Wal>)],
        opened_at: &HashMap<String, u64>,
    ) -> Self {
        let windows = streams
            .iter()
            .filter_map(|(key, wal)| {
                let dir = wal.path().parent()?.to_str()?;
                let start = opened_at.get(key).copied().unwrap_or(0);
                Some((crate::core::wal::dir_key(dir), (wal.clone(), start)))
            })
            .collect();
        DroppedDuringCopy {
            windows: Arc::new(windows),
        }
    }

    /// Whether a `DROP` barrier for `path` committed past the start of the
    /// window of the directory it is in.
    fn explains(&self, path: &Path) -> bool {
        let (Some(dir), Some(name)) = (
            path.parent().and_then(Path::to_str),
            path.file_name().and_then(|n| n.to_str()),
        ) else {
            return false;
        };
        // A table file's `.tmp` staging sibling has no log record and no
        // barrier of its own; the drop deletes it with the file it stages
        // for, and is that file's barrier.
        let name = name.strip_suffix(".tmp").unwrap_or(name);
        let id = crate::core::wal::file_id_for_name(name);
        match self.windows.get(&crate::core::wal::dir_key(dir)) {
            Some((wal, start)) => wal.dropped_after(id, *start),
            // A database created during the copy: its window opens at 0, as
            // the catalogue records it.
            None => crate::core::wal::wal_for(dir).is_some_and(|wal| wal.dropped_after(id, 0)),
        }
    }

    /// `Ok` when the copy may leave `path` out after reaching it failed with
    /// `error`; the error otherwise, a missing file's naming the file.
    fn leave_out(&self, path: &Path, error: io::Error) -> io::Result<()> {
        if error.kind() != io::ErrorKind::NotFound {
            return Err(error);
        }
        if path.file_name().and_then(|n| n.to_str()).is_some_and(intent_file) {
            info!(
                "{} finished its statement while the snapshot copied it; left out, as the log \
                 carries the statement",
                path.display()
            );
            return Ok(());
        }
        if self.explains(path) {
            info!(
                "{} was dropped while the snapshot copied it; left out, as a restore empties \
                 it at the drop",
                path.display()
            );
            return Ok(());
        }
        if paged_sealed_run(path) {
            info!(
                "{} was replaced by its index's next seal while the snapshot copied it; left \
                 out, as an index rebuilds from its rows when its sealed run is missing",
                path.display()
            );
            return Ok(());
        }
        if broker_segment_file(path) {
            info!(
                "{} was removed by the broker while the snapshot copied it; left out, as an \
                 index is rebuilt at open and an old segment is what retention removes",
                path.display()
            );
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "{} was listed for the snapshot and is gone, and no DROP committed during the \
                 copy explains it: {error}",
                path.display()
            ),
        ))
    }
}

/// A snapshot parked between listing its files and copying them, for tests.
#[cfg(test)]
pub(crate) mod upload_hooks {
    use tokio::sync::oneshot;

    struct Park {
        reached: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    }

    static PARKS: parking_lot::Mutex<Vec<(String, Park)>> = parking_lot::Mutex::new(Vec::new());

    /// Parks the next snapshot of `location` once it has listed its files.
    /// The first receiver fires when it is parked; the sender releases it.
    pub(crate) fn park_next(location: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, parked) = oneshot::channel();
        let (release, released) = oneshot::channel();
        PARKS.lock().push((
            location.to_string(),
            Park {
                reached,
                release: released,
            },
        ));
        (parked, release)
    }

    pub(super) async fn parked_here(location: &str) {
        let park = {
            let mut parks = PARKS.lock();
            parks
                .iter()
                .position(|(at, _)| at == location)
                .map(|i| parks.swap_remove(i).1)
        };
        if let Some(park) = park {
            let _ = park.reached.send(());
            let _ = park.release.await;
        }
    }
}

/// Where `dir` sits relative to a backup location, as a stream key.
///
/// `Some("")` for the location itself, `Some("shop")` for a database created
/// inside it, and `None` for a directory that is not under it — including the
/// sibling trap, where `/var/lib/rasterizeddb2` starts with the same characters
/// as `/var/lib/rasterizeddb` but is a different installation.
/// Whether the stream `key` names belongs to a database the policy takes
/// into backups: the one at the location itself and storage locations
/// (each held by a database, filtered where it is read) always are; a
/// database created with `CREATE DATABASE` is when
/// [`crate::core::policy_hooks::backs_up`] says so of its name, the key's
/// first segment.
fn stream_backed_up(key: &str) -> bool {
    if key.is_empty() || key.starts_with(LOCATION_KEY_PREFIX) {
        return true;
    }
    let database = key.split('/').next().unwrap_or(key);
    crate::core::policy_hooks::backs_up(database)
}

fn stream_key(root: &str, dir: &str) -> Option<String> {
    let dir = crate::core::wal::dir_key(dir);
    if dir == root {
        return Some(String::new());
    }
    let rest = dir.strip_prefix(root)?;
    let rest = rest.strip_prefix(['/', '\\'])?;
    if rest.is_empty() {
        return None;
    }
    Some(rest.replace('\\', "/"))
}

/// Installs the service and starts its background tasks.
pub async fn install(config: BackupConfig, location: &str) -> io::Result<Arc<BackupService>> {
    let service = BackupService::connect(config, location).await?;
    service.spawn_background();
    let _ = SERVICE.set(service.clone());
    Ok(service)
}

/// [`install`] for `--s3-start-offline`: a bucket that does not answer does
/// not stop the start; see [`BackupService::connect_waiting`].
pub async fn install_waiting(config: BackupConfig, location: &str) -> io::Result<Arc<BackupService>> {
    let service = BackupService::connect_waiting(config, location).await?;
    service.spawn_background();
    let _ = SERVICE.set(service.clone());
    Ok(service)
}

/// Reads the catalogue at the prefix, or a new one when there is none.
async fn read_catalogue(
    client: &BackupClient,
    config: &BackupConfig,
    instance_id: &str,
) -> Result<Manifest, CatalogueError> {
    let manifest_key = config.key(manifest::MANIFEST_KEY);
    match client.get_object(&manifest_key).await {
        Ok(bytes) => {
            let existing = client.open_catalogue(&bytes).await.map_err(|e| {
                // A key service that does not answer is an outage like the
                // bucket's; a key refused is not.
                if e.kind() == io::ErrorKind::NotConnected { CatalogueError::Unreachable(e) } else { CatalogueError::Refused(e) }
            })?;
            if existing.instance_id != instance_id {
                return Err(CatalogueError::Refused(io::Error::other(format!(
                    "s3://{}/{} already holds backups for instance {}, but this database is {}. \
                     Point --s3-prefix somewhere else, or restore from that prefix instead.",
                    config.bucket, manifest_key, existing.instance_id, instance_id
                ))));
            }
            info!(
                "Backup catalogue found at s3://{}/{}: {} snapshots, {} segment bundles",
                config.bucket,
                manifest_key,
                existing.snapshots.len(),
                existing.segments.len()
            );
            start_encrypting(client, config).await?;
            Ok(existing)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            info!(
                "No backup catalogue at s3://{}/{}; starting a new one for instance {}",
                config.bucket, manifest_key, instance_id
            );
            start_encrypting(client, config).await?;
            Ok(Manifest::new(instance_id.to_string()))
        }
        Err(e) => Err(CatalogueError::Unreachable(e)),
    }
}

/// The first key of a prefix nothing sealed is in yet, when the server is
/// started with a key provider. The next catalogue written records it.
async fn start_encrypting(client: &BackupClient, config: &BackupConfig) -> Result<(), CatalogueError> {
    match client.start_encrypting().await {
        Ok(true) => {
            info!(
                "Backups to s3://{}/{} are encrypted from here on. Objects already there stay as they are \
                 until retention removes them; BACKUP ROLLOVER replaces them now.",
                config.bucket,
                config.normalized_prefix()
            );
            Ok(())
        }
        Ok(false) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotConnected => Err(CatalogueError::Unreachable(e)),
        Err(e) => Err(CatalogueError::Refused(e)),
    }
}

/// Scheduled and on-demand `VERIFY BACKUP`s that passed and failed, and when
/// the last one finished (Unix seconds, 0 for never): what `/metrics` reports.
pub static VERIFY_PASSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static VERIFY_FAILED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static VERIFY_LAST_AT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static VERIFY_LAST_OK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Which of the two backups a restore reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Origin {
    #[default]
    Backup,
    /// The second copy ([`copy`]).
    Copy,
}

/// What a `VERIFY BACKUP` found: the snapshot restored and each table's
/// verdict. An `Err` is a backup that did not restore, or a table that failed.
pub struct VerifiedBackup {
    pub snapshot_id: String,
    pub files_restored: u32,
    pub records_applied: u64,
    pub verdicts: Vec<crate::core::verify::TableVerdict>,
}

impl BackupService {
    /// Restores `target` into `scratch` (default: a fresh sibling of the
    /// data directory), verifies every table, removes the directory. Counted
    /// in [`VERIFY_PASSED`] / [`VERIFY_FAILED`].
    pub async fn verify_now(
        &self,
        scratch: Option<std::path::PathBuf>,
        target: manifest::RecoveryTarget,
    ) -> Result<VerifiedBackup, String> {
        self.verify_from(scratch, target, Origin::Backup).await
    }

    /// [`Self::verify_now`] of the backup or of its second copy.
    pub async fn verify_from(
        &self,
        scratch: Option<std::path::PathBuf>,
        target: manifest::RecoveryTarget,
        origin: Origin,
    ) -> Result<VerifiedBackup, String> {
        let config = self.config_of(origin).map_err(|e| e.to_string())?;
        let outcome = self.verify_inner(&config, scratch, target).await;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        VERIFY_LAST_AT.store(now, Ordering::Relaxed);
        VERIFY_LAST_OK.store(outcome.is_ok(), Ordering::Relaxed);
        match &outcome {
            Ok(_) => VERIFY_PASSED.fetch_add(1, Ordering::Relaxed),
            Err(_) => VERIFY_FAILED.fetch_add(1, Ordering::Relaxed),
        };
        // Recorded for the schedule and for `/metrics` after a restart (see
        // `Manifest::last_verify_at`). Best-effort, as a rollover's stamp is:
        // the check itself is done, and a stamp that did not land costs one
        // check sooner than asked for.
        {
            let mut manifest = self.manifest.lock().await;
            manifest.last_verify_at = now;
            manifest.last_verify_ok = outcome.is_ok();
        }
        if let Err(e) = self.publish_manifest().await {
            warn!("Backup verification finished but its outcome could not be recorded: {e}");
        }
        outcome
    }

    /// When the scheduled check last ran, as the manifest records it: the
    /// last `VERIFY BACKUP`, or for a catalogue that has none, the newest
    /// snapshot (a check before any would only fail), or `None`.
    async fn last_verify_at(&self) -> Option<u64> {
        let manifest = self.manifest.lock().await;
        match manifest.last_verify_at {
            0 => manifest.snapshots_newest_first().first().map(|s| s.finished_at),
            recorded => Some(recorded),
        }
    }

    /// What a restore from `origin` reads.
    pub fn config_of(&self, origin: Origin) -> io::Result<BackupConfig> {
        match origin {
            Origin::Backup => Ok(self.config.clone()),
            Origin::Copy => self.config.options.copy.as_ref().map(|c| c.config(&self.config)).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "no second copy is configured: start the server with --s3-copy-bucket",
                )
            }),
        }
    }

    /// Refuses a check whose copy would fill the disk it is made on, which by
    /// default is the one the live files are on ([`no_room`]). A disk whose space cannot be read refuses none.
    async fn room_for_a_check(&self, scratch: &Path) -> Result<(), String> {
        let needed = {
            let manifest = self.manifest.lock().await;
            manifest.snapshots_newest_first().first().map_or(0, |s| s.uncompressed_bytes)
        };
        let disk = scratch.ancestors().find(|p| p.is_dir()).unwrap_or(Path::new("."));
        let disk = disk.to_string_lossy();
        let (Some(free), Some(total)) =
            (crate::core::storage::available_bytes(&disk), crate::core::storage::total_bytes(&disk))
        else {
            return Ok(());
        };
        no_room(needed, free, total).map_or(Ok(()), |why| Err(format!("{why} at {disk}; nothing was restored")))
    }

    async fn verify_inner(
        &self,
        config: &BackupConfig,
        scratch: Option<std::path::PathBuf>,
        target: manifest::RecoveryTarget,
    ) -> Result<VerifiedBackup, String> {
        let live = Path::new(self.location());
        let scratch = match scratch {
            Some(dir) => dir,
            None => {
                let nanos = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                let base = live
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_else(|| "rdb".to_string());
                live.parent()
                    .unwrap_or(Path::new("."))
                    .join(format!(".{base}.verify-backup-{nanos:x}"))
            }
        };
        let resolved = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if resolved(&scratch).starts_with(resolved(live)) {
            return Err("the scratch directory must be outside the one this server runs from".to_string());
        }
        self.room_for_a_check(&scratch).await?;
        let report = match restore_from(config, &scratch, target).await {
            Ok(report) => report,
            Err(e) => {
                crate::core::database::catalog::remove_eventually(&scratch);
                return Err(format!("the restore failed: {e}"));
            }
        };
        if report.records_unresolved > 0 {
            crate::core::database::catalog::remove_eventually(&scratch);
            return Err(format!(
                "snapshot {} and the archived log disagree ({} log record(s) name a file the snapshot \
                 does not have)",
                report.snapshot_id, report.records_unresolved
            ));
        }
        let verdicts = crate::core::verify::verify_scratch_directory(&scratch).await?;
        let failed: Vec<String> = verdicts
            .iter()
            .filter(|v| !v.ok())
            .map(|v| format!("{}: {}", v.table, v.result()))
            .collect();
        if !failed.is_empty() {
            return Err(format!("snapshot {}: {}", report.snapshot_id, failed.join("; ")));
        }
        Ok(VerifiedBackup {
            snapshot_id: report.snapshot_id,
            files_restored: report.files_restored,
            records_applied: report.records_applied,
            verdicts,
        })
    }
}

/// Restores from a prefix without a running service, for the CLI's pre-open
/// path and for cloning into a fresh directory.
pub async fn restore_from(
    config: &BackupConfig,
    target_dir: &Path,
    target: RecoveryTarget,
) -> io::Result<restore::RestoreReport> {
    let client = BackupClient::new(config)?;
    restore::run(&client, config, target_dir, target).await
}

// ---- uploads ----

/// Consumes parts and writes them to `key`.
///
/// A body that fits in one part goes out as a plain `PUT` — three requests
/// saved on every small database, which is most of them.
pub(super) async fn upload_parts(
    client: &Arc<S3Client>,
    concurrency: usize,
    key: String,
    rx: kanal::AsyncReceiver<Vec<u8>>,
) -> io::Result<u64> {
    let first = rx.recv().await.ok();
    let Some(first) = first else {
        // Nothing produced at all: the compressor failed and its error is
        // the one worth reporting.
        return Ok(0);
    };

    let second = rx.recv().await.ok();
    let Some(second) = second else {
        let total = first.len() as u64;
        // The parts are sealed already, whatever the name says.
        client.put_object(&key, &first).await?;
        return Ok(total);
    };

    let upload_id = client.create_multipart_upload(&key).await?;
    match run_multipart(client, concurrency, &key, &upload_id, first, second, rx)
        .await
    {
        Ok(total) => Ok(total),
        Err(e) => {
            // An abandoned multipart upload is billed until a lifecycle
            // rule reaps it, so it is cleaned up here even though the
            // operation as a whole has already failed.
            if let Err(abort) = client.abort_multipart_upload(&key, &upload_id).await {
                warn!("Could not abort the multipart upload for {key}: {abort}");
            }
            Err(e)
        }
    }
}

async fn run_multipart(
    client: &Arc<S3Client>,
    concurrency: usize,
    key: &str,
    upload_id: &str,
    first: Vec<u8>,
    second: Vec<u8>,
    rx: kanal::AsyncReceiver<Vec<u8>>,
) -> io::Result<u64> {
    let permits = Arc::new(Semaphore::new(concurrency.max(1)));
    let mut tasks = Vec::new();
    let mut total = 0u64;
    let mut part_number = 1u32;

    let spawn_part = |body: Vec<u8>, number: u32, total: &mut u64| {
        *total += body.len() as u64;
        let client = client.clone();
        let permits = permits.clone();
        let key = key.to_string();
        let upload_id = upload_id.to_string();
        tokio::spawn(async move {
            let _permit = permits.acquire_owned().await;
            client
                .upload_part(&key, &upload_id, number, &body)
                .await
                .map(|etag| (number, etag))
        })
    };

    tasks.push(spawn_part(first, part_number, &mut total));
    part_number += 1;
    tasks.push(spawn_part(second, part_number, &mut total));

    while let Ok(body) = rx.recv().await {
        part_number += 1;
        if part_number as u64 > MAX_PARTS {
            return Err(io::Error::other(
                "snapshot exceeded S3's 10 000-part limit; raise --s3-part-size-mb",
            ));
        }
        tasks.push(spawn_part(body, part_number, &mut total));
    }

    let mut parts = Vec::with_capacity(tasks.len());
    let mut failure = None;
    for task in tasks {
        match task.await {
            Ok(Ok(part)) => parts.push(part),
            Ok(Err(e)) => {
                failure.get_or_insert(e);
            }
            Err(e) => {
                failure.get_or_insert(io::Error::other(format!("part upload panicked: {e}")));
            }
        }
    }
    if let Some(e) = failure {
        return Err(e);
    }

    parts.sort_by_key(|(number, _)| *number);
    client
        .complete_multipart_upload(key, upload_id, &parts)
        .await?;
    Ok(total)
}

// ---- shared plumbing -------------------------------------------------------

/// A zstd encoder configured for this backup.
/// Hex SHA-256 of the first `len` bytes of `path`.
pub(crate) fn hash_prefix(path: &Path, len: u64) -> io::Result<String> {
    hash_range(path, 0, len)
}

/// SHA-256 of the `len` bytes of `path` starting at `offset`.
pub(crate) fn hash_range(path: &Path, offset: u64, len: u64) -> io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    if offset > 0 {
        file.seek(std::io::SeekFrom::Start(offset))?;
    }
    let mut file = std::io::BufReader::with_capacity(256 * 1024, file);
    let mut digest = crate::core::fips::Sha256::new();
    let mut chunk = vec![0u8; 1024 * 1024];
    let mut remaining = len;
    while remaining > 0 {
        let want = chunk.len().min(remaining as usize);
        file.read_exact(&mut chunk[..want])?;
        digest.update(&chunk[..want]);
        remaining -= want as u64;
    }
    Ok(to_hex(&digest.finalize()))
}

pub(crate) fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Compresses one log bundle whose size is known up front.
///
/// The size is pledged to the encoder. Without it zstd has to assume an
/// unbounded stream and sets up the whole configured window — 128 MiB with
/// long-distance matching — for a bundle that is usually a few megabytes; with
/// it the window and match tables are sized to the input, and the frame
/// records the content size. A pledge that turned out wrong fails `finish`
/// rather than producing a bad frame, and the size here is `body.len()` itself.
fn compress_bundle(body: &[u8], level: i32, threads: u32, long_range: bool) -> io::Result<Vec<u8>> {
    // Log records compress well; a quarter is a cheap first guess that saves
    // the early regrowths without over-reserving much.
    let mut encoder = new_encoder(Vec::with_capacity(body.len() / 4), level, threads, long_range)?;
    encoder.set_pledged_src_size(Some(body.len() as u64))?;
    encoder.write_all(body)?;
    encoder.finish()
}

fn new_encoder<W: Write>(
    sink: W,
    level: i32,
    threads: u32,
    long_range: bool,
) -> io::Result<zstd::stream::write::Encoder<'static, W>> {
    let mut encoder = zstd::stream::write::Encoder::new(sink, level)?;

    if threads > 1 {
        // Worker threads compress independent blocks, so this is throughput at
        // no cost in ratio.
        encoder.multithread(threads)?;
    }

    if long_range {
        use zstd::zstd_safe::CParameter;
        encoder.set_parameter(CParameter::EnableLongDistanceMatching(true))?;
        // A 128 MiB window. Database files repeat their record framing and
        // schema headers across far more than zstd's default window, and this
        // is where most of the ratio on a large snapshot comes from. The memory
        // is transient and belongs to the compressor alone.
        encoder.set_parameter(CParameter::WindowLog(27))?;
    }

    // Frame checksum, on top of the per-entry CRC. Costs a hash of the
    // compressed stream and catches corruption in transit or at rest.
    encoder.include_checksum(true)?;
    Ok(encoder)
}

/// The time a task sleeping `delay` from now wakes, rounded up to a second.
fn next_after(delay: Duration) -> activity::Next {
    activity::Next::At(timeutil::now_unix() + delay.as_secs() + u64::from(delay.subsec_nanos() > 0))
}

/// How long a task that runs every `interval` should wait before its first run,
/// given the unix second its last run finished.
///
/// The background loops used to sleep a whole interval before doing anything,
/// which makes every schedule relative to the *process* rather than to the
/// catalogue: each restart pushes the next run a full interval away, so a
/// server restarted more often than its interval never reaches one at all. That
/// fails silently — nothing errors, the loop is running, and the bucket simply
/// never gains a snapshot. Measuring from the last recorded run makes a restart
/// resume the schedule instead of resetting it.
///
/// A run that is already overdue returns zero: due now. So does a clock stepped
/// backwards, or a catalogue stamped by a machine running ahead of this one —
/// `saturating_sub` reads a last run "in the future" as due rather than as a
/// wait of several hundred years.
fn first_delay(interval: Duration, last_finished_at: u64) -> Duration {
    let elapsed = Duration::from_secs(timeutil::now_unix().saturating_sub(last_finished_at));
    interval.saturating_sub(elapsed)
}

/// Whether the staging ceiling calls for a state change.
///
/// `Some(true)` means suspend, `Some(false)` means resume, `None` means leave
/// it alone. Resumption uses half the ceiling rather than the ceiling itself,
/// so a directory hovering at the limit does not flap between the two states
/// once per tick.
fn staging_action(staged: u64, ceiling: u64, suspended: bool) -> Option<bool> {
    if ceiling == 0 {
        // No ceiling configured. A service already suspended is still allowed
        // to resume, so turning the limit off does not strand it.
        return suspended.then_some(false);
    }
    if !suspended && staged >= ceiling {
        return Some(true);
    }
    if suspended && staged <= ceiling / 2 {
        return Some(false);
    }
    None
}

/// Part size for a set of files, from their total size on disk.
fn part_size_from_files(configured: usize, files: &[(String, PathBuf)]) -> usize {
    let raw: u64 = files
        .iter()
        .filter_map(|(_, p)| std::fs::metadata(p).ok().map(|m| m.len()))
        .sum();
    part_size_for(configured, raw)
}

/// Part size that keeps `raw` bytes inside S3's 10 000-part ceiling.
///
/// Compression only shrinks things, so sizing from the uncompressed total is
/// conservative in the right direction: the upload ends up with fewer parts
/// than this planned for, never more.
fn part_size_for(configured: usize, raw: u64) -> usize {
    let configured = configured.max(MIN_PART_SIZE);
    let needed = raw.div_ceil(MAX_PARTS) as usize;
    configured.max(needed)
}

/// Splits staged segment paths into groups no larger than `max_bytes`.
fn group_by_size(paths: &[PathBuf], max_bytes: u64) -> io::Result<Vec<Vec<PathBuf>>> {
    let cap = max_bytes.max(1);
    let mut groups: Vec<Vec<PathBuf>> = Vec::new();
    let mut current: Vec<PathBuf> = Vec::new();
    let mut current_bytes = 0u64;

    for path in paths {
        let len = std::fs::metadata(path)?.len();
        // A single segment larger than the cap still goes out on its own rather
        // than being split: a bundle has to stay a whole number of segments for
        // the concatenation to replay.
        if !current.is_empty() && current_bytes + len > cap {
            groups.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current.push(path.clone());
        current_bytes += len;
    }
    if !current.is_empty() {
        groups.push(current);
    }
    Ok(groups)
}

/// Reads this database's backup identity, creating one on first use.
///
/// It exists so a prefix cannot silently accumulate two databases' backups,
/// which would produce a catalogue whose snapshots and segments describe
/// different data and whose restores would interleave them.
fn read_or_create_instance_id(location: &str) -> io::Result<String> {
    let path = Path::new(location).join(INSTANCE_FILE);
    match std::fs::read_to_string(&path) {
        Ok(existing) => {
            let trimmed = existing.trim().to_string();
            if trimmed.is_empty() {
                return Err(io::Error::other(format!(
                    "{} is empty; delete it to have a new instance id generated",
                    path.display()
                )));
            }
            Ok(trimmed)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let id = format!(
                "rdb-{}-{:016x}",
                timeutil::format_basic(timeutil::now_unix()),
                fastrand::u64(..)
            );
            std::fs::write(&path, &id)?;
            crate::core::wal::sync_parent_dir(&path)?;
            Ok(id)
        }
        Err(e) => Err(e),
    }
}

/// A `Write` that cuts its input into upload parts.
///
/// The compressor writes into this from a blocking thread; the bounded channel
/// behind it is what stops a fast disk from queueing the whole database in
/// memory ahead of a slow uplink.
struct PartSink {
    tx: kanal::Sender<Vec<u8>>,
    buf: Vec<u8>,
    part_size: usize,
}

impl PartSink {
    fn new(tx: kanal::Sender<Vec<u8>>, part_size: usize) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(part_size),
            part_size,
        }
    }

    /// Releases the tail as the final part and signals end of stream.
    ///
    /// The sender is *dropped* rather than closed: `kanal::Sender::close`
    /// clears the queue, so calling it here would discard every part the
    /// uploader had not yet taken — the whole tail of the snapshot.
    fn finish(mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let part = std::mem::take(&mut self.buf);
            self.send(part)?;
        }
        drop(self);
        Ok(())
    }

    fn send(&self, part: Vec<u8>) -> io::Result<()> {
        self.tx
            .send(part)
            .map_err(|_| io::Error::other("the snapshot uploader stopped accepting parts"))
    }
}

impl Write for PartSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        while self.buf.len() >= self.part_size {
            let rest = self.buf.split_off(self.part_size);
            let part = std::mem::replace(&mut self.buf, rest);
            self.send(part)?;
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod bundle_tests {
    use super::*;

    /// Log-shaped bytes: a fixed frame around a few varying fields.
    fn log_like(len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len + 64);
        let mut i = 0u64;
        while out.len() < len {
            out.extend_from_slice(&0x4C52_5741u32.to_le_bytes());
            out.extend_from_slice(&[1, 0, 0, 0]);
            out.extend_from_slice(&i.to_le_bytes());
            out.extend_from_slice(&(i * 7919 % 1_000_003).to_le_bytes());
            out.extend_from_slice(format!("employee_{i}|dept_{}|", i % 32).as_bytes());
            i += 1;
        }
        out.truncate(len);
        out
    }

    #[test]
    fn a_pledged_bundle_round_trips() {
        for len in [0usize, 1, 4096, 3 << 20] {
            let body = log_like(len);
            for threads in [1, 4] {
                let compressed = compress_bundle(&body, 6, threads, true).unwrap();
                let back = zstd::stream::decode_all(&compressed[..]).unwrap();
                assert_eq!(back, body, "len {len} threads {threads}");
            }
        }
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// bundle_compress_bench --nocapture`. The configured encoder with and
    /// without the size pledged, on bundles of a few sizes.
    #[test]
    #[ignore]
    fn bundle_compress_bench() {
        for len in [256 << 10, 4 << 20, 32 << 20] {
            let body = log_like(len);
            let iters = (64 << 20) / len.max(1) + 1;
            for round in 0..3 {
                let t = std::time::Instant::now();
                let mut old_size = 0;
                for _ in 0..iters {
                    let mut e = new_encoder(Vec::new(), 6, 1, true).unwrap();
                    e.write_all(&body).unwrap();
                    old_size = e.finish().unwrap().len();
                }
                let old = t.elapsed() / iters as u32;
                let t = std::time::Instant::now();
                let mut new_size = 0;
                for _ in 0..iters {
                    new_size = compress_bundle(&body, 6, 1, true).unwrap().len();
                }
                let new = t.elapsed() / iters as u32;
                println!(
                    "{} KiB round {round}: unpledged {old:?} ({old_size} B)  pledged {new:?} ({new_size} B)",
                    len >> 10
                );
            }
        }
    }
}

/// Why a copy of `needed` bytes is not made on a disk with `free` of `total`
/// bytes free, if it is not. As much again stays free, a gigabyte at least,
/// but no more than a tenth of the disk.
fn no_room(needed: u64, free: u64, total: u64) -> Option<String> {
    let mib = |n: u64| n.div_ceil(1 << 20);
    let wanted = needed.saturating_add(needed.max(1 << 30).min(total / 10));
    (free < wanted).then(|| {
        format!(
            "not enough disk space to check the backup: its copy takes {} MiB, {} MiB stay free, and {} MiB are free",
            mib(needed),
            mib(wanted - needed),
            mib(free)
        )
    })
}

/// Removes the copies that checks of the backup of `live` left beside it when
/// the server ended during them. Called at a start, before the first check.
fn remove_cut_off_checks(live: &Path) {
    let (Some(parent), Some(base)) = (live.parent(), live.file_name().and_then(|n| n.to_str())) else { return };
    let parent = if parent.as_os_str().is_empty() { Path::new(".") } else { parent };
    let copy = format!(".{base}.verify-backup-");
    for entry in std::fs::read_dir(parent).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        // `restore::staging_beside` names the half-built one.
        let made = match name.strip_suffix(".restore-partial") {
            Some(staged) => staged.strip_prefix('.').and_then(|n| n.strip_prefix(&copy)),
            None => name.strip_prefix(&copy),
        };
        let ours = made.is_some_and(|hex| !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()));
        if ours && entry.file_type().is_ok_and(|t| t.is_dir()) {
            info!("Removing {}: a backup check was cut off there", entry.path().display());
            crate::core::database::catalog::remove_eventually(&entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_check_leaves_room_on_the_disk() {
        let mib = |n: u64| n << 20;
        let refused = |needed, free, total| super::no_room(mib(needed), mib(free), mib(total)).is_some();
        assert!(refused(3400, 3800, 10000));
        assert!(!refused(3400, 4400, 10000));
        // A small copy on a large disk that is nearly full.
        assert!(!refused(1, 34000, 458000));
        assert!(refused(1, 500, 458000));
    }

    #[test]
    fn copies_of_checks_that_were_cut_off_are_removed() {
        let root = std::env::temp_dir().join(format!("rdb_cut_off_checks_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let gone = [".data.verify-backup-18ee", "..data.verify-backup-18ef.restore-partial"];
        let kept = ["data", ".other.verify-backup-18ee", ".data.verify-backup-mine", "..data.restore-partial"];
        for dir in gone.iter().chain(&kept) {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        super::remove_cut_off_checks(&root.join("data"));
        assert!(gone.iter().all(|dir| !root.join(dir).exists()));
        assert!(kept.iter().all(|dir| root.join(dir).is_dir()));
        std::fs::remove_dir_all(&root).unwrap();
    }

    use super::*;

    /// A broker partition's `.idx` or `.seg` removed while the snapshot
    /// copied it is left out (a partition's first open after a restart
    /// deletes its newest `.idx`, which failed a production snapshot); the
    /// broker's metadata logs, table files and look-alikes outside a
    /// `broker/t<n>/p<n>` directory still fail it, as does any error other
    /// than a missing file.
    /// Mutation: `leave_out` without the broker branch (the first two fail).
    #[test]
    fn a_broker_segment_file_removed_during_the_copy_is_left_out() {
        let copy = DroppedDuringCopy::new(&[], &HashMap::new());
        let gone = || io::Error::from(io::ErrorKind::NotFound);
        let partition = Path::new("/data/db1/broker/t12/p0");
        assert!(copy.leave_out(&partition.join("00000000000000000000.idx"), gone()).is_ok());
        assert!(copy.leave_out(&partition.join("00000000000000004096.seg"), gone()).is_ok());
        for path in [
            "/data/db1/broker/meta.3.log",
            "/data/db1/broker/t12/p0/sub-x.1.log",
            "/data/db1/t12/p0/00000000000000000000.idx",
            "/data/db1/broker/t12/00000000000000000000.idx",
            "/data/db1/broker/t12/p0/0000000000000000000.idx",
            "/data/db1/users.db",
        ] {
            assert!(copy.leave_out(Path::new(path), gone()).is_err(), "{path} was excused");
        }
        let denied = io::Error::from(io::ErrorKind::PermissionDenied);
        assert!(copy.leave_out(&partition.join("00000000000000000000.idx"), denied).is_err());
    }

    /// Persistent indexes §10 (B14): no snapshot carries an index-store
    /// file, so a restore never pairs a copied `CLEAN` with rows changed
    /// after it; the WAL'd `rdb.ixe` and every table file are kept.
    #[test]
    fn only_a_paged_indexs_sealed_run_may_vanish_from_a_snapshot() {
        let p = |s: &str| super::paged_sealed_run(Path::new(s));
        assert!(p("/d/kopa_production/screen_invites.idxr/sealed/screen_invites_expiry.36.run"));
        assert!(p("db/__pt_1c_000003f4.idxr/sealed/idx_a.1.run"));
        assert!(!p("/d/db/t.idxr/sealed/ix.1.tmp"), "not a run");
        assert!(!p("/d/db/t.idxr/p1e8-858-ix/0.run"), "a working run is left out by the walk");
        assert!(!p("/d/db/sealed/ix.1.run"), "not under an index's .idxr");
        assert!(!p("/d/db/t.db"));
    }

    #[test]
    fn a_paged_indexs_working_runs_are_left_out_and_its_sealed_runs_kept() {
        assert!(paged_working_dir("vynflow_production/__pt_1c03_000003f4.idxr/", "p1e8aa18ee07f833ce32e1-858-idx_notification_user_id"));
        assert!(paged_working_dir("t.idxr/", "p1-1-pkey"));
        assert!(!paged_working_dir("t.idxr/", "sealed"), "a snapshot names the sealed runs");
        assert!(!paged_working_dir("db/", "p1-1-pkey"), "only under an .idxr directory");
        assert!(!paged_working_dir("", "vynflow_production"));
    }

    /// Mutation: `excluded_file` checks `EXCLUDED` only.
    #[test]
    fn index_store_files_are_left_out_of_snapshots() {
        for name in ["t.ixs", "t.ixm", "t.ixs.tmp", "t.ixm.tmp", "__pt_00000000000000aa_00000001.ixs"] {
            assert!(excluded_file(name), "{name} would be backed up");
        }
        for name in ["rdb.ixe", "t.db", "t_pointers.db", "t_schema.db", "t.db.tmp", "t_ixs.db"] {
            assert!(!excluded_file(name), "{name} would be left out");
        }
    }

    /// A backup or a branch holding one would show another start the cache.
    #[test]
    fn warm_files_are_left_out_of_snapshots() {
        for name in ["kv.warm", "kv.warm.tmp", "stats.warm", "stats.warm.tmp"] {
            assert!(excluded_file(name), "{name} would be backed up");
        }
        // A table called `a.warm`.
        for name in ["a.warm.db", "a.warm_pointers.db", "db_kv_cache.snap"] {
            assert!(!excluded_file(name), "{name} would be left out");
        }
        #[cfg(any(feature = "kv_cache", feature = "query_stats"))]
        assert_eq!(WARM_SUFFIXES, crate::core::warm_file::SUFFIXES);
    }

    /// A new database's first scheduled snapshot runs while start-up creates
    /// its catalogue tables. It listed `__create_….partial`, the staging copy
    /// of a create's intent, found it renamed away by the time it copied it,
    /// and failed the whole snapshot. Staging copies are left out; an intent
    /// that vanishes is a statement that committed and is left out too.
    /// Mutations: `staging_copy` false; the `intent_file` arm in `leave_out`
    /// removed.
    #[test]
    fn ddl_intents_coming_and_going_do_not_fail_a_snapshot() {
        for name in [
            "__create_21d12ae628b7226d.partial",
            "__rename.partial",
            "__txddl_9.partial",
            "rasterized.wal.floors.partial",
            "rasterized.wal.lsn.partial",
            "rasterized.wal.txn.partial",
            "db_storage.cfg.tmp",
            "db_kv.cfg.tmp",
            "db_kv_secrets.cfg.tmp",
            "tx.status.settled.tmp",
        ] {
            assert!(excluded_file(name), "{name} would be backed up");
        }
        for name in ["t.db", "__create_1.intent", "t.partial.db", "t.db.tmp", "rasterized.wal.lsn", "db_storage.cfg", "t_pointers.db.tmp"] {
            assert!(!excluded_file(name), "{name} would be left out");
        }

        let copy = DroppedDuringCopy { windows: Arc::new(HashMap::new()) };
        let gone = || io::Error::new(io::ErrorKind::NotFound, "gone");
        assert!(copy.leave_out(Path::new("/db/__create_21d12ae628b7226d.intent"), gone()).is_ok());
        assert!(copy.leave_out(Path::new("/db/__rename.intent"), gone()).is_ok());
        // Anything else that vanishes unexplained still fails the snapshot.
        let e = copy.leave_out(Path::new("/db/orders.db"), gone()).unwrap_err();
        assert!(e.to_string().contains("no DROP committed"), "{e}");
        // And an intent that cannot be read for another reason is an error.
        let denied = io::Error::new(io::ErrorKind::PermissionDenied, "denied");
        assert!(copy.leave_out(Path::new("/db/__create_1.intent"), denied).is_err());
    }

    #[test]
    fn a_schedule_resumes_from_the_last_run_rather_than_restarting() {
        let day = Duration::from_secs(86_400);
        let now = timeutil::now_unix();

        // The bug this exists for: a restart used to put the next run a whole
        // interval away, so a server restarted daily never snapshotted.
        assert_eq!(
            first_delay(day, now - 3600),
            day - Duration::from_secs(3600)
        );
        assert_eq!(first_delay(day, now - 86_000), Duration::from_secs(400));
    }

    #[test]
    fn an_overdue_run_is_due_now() {
        let day = Duration::from_secs(86_400);
        let now = timeutil::now_unix();
        assert_eq!(first_delay(day, now - 86_400), Duration::ZERO);
        assert_eq!(first_delay(day, now - 7 * 86_400), Duration::ZERO);
    }

    #[test]
    fn a_last_run_in_the_future_is_due_now_rather_than_centuries_away() {
        // A clock stepped back by NTP, or a catalogue stamped by a machine
        // running ahead of this one. Subtracting into a huge unsigned elapsed
        // would park the task past the heat death of the sun.
        let day = Duration::from_secs(86_400);
        let now = timeutil::now_unix();
        assert_eq!(first_delay(day, now + 500), day);
        assert_eq!(first_delay(day, u64::MAX), day);
    }

    #[test]
    fn a_rollover_stamp_survives_a_catalogue_that_predates_it() {
        // Old manifests have no `last_rollover_at`; serde fills 0, which the
        // schedule reads as "fall back to the newest snapshot" rather than as
        // 1970 — which would roll over, and delete every earlier generation,
        // the moment an upgraded server started.
        let json = br#"{"version":1,"instance_id":"rdb-x","updated_at":7}"#;
        let manifest = manifest::Manifest::decode(json).unwrap();
        assert_eq!(manifest.last_rollover_at, 0);
        assert!(manifest.snapshots.is_empty());
    }

    #[test]
    fn part_sink_cuts_at_the_configured_size() {
        let (tx, rx) = kanal::unbounded::<Vec<u8>>();
        let mut sink = PartSink::new(tx, 10);
        sink.write_all(&[1u8; 25]).unwrap();
        sink.finish().unwrap();

        let parts: Vec<Vec<u8>> = rx.into_iter().collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            vec![10, 10, 5]
        );
    }

    #[test]
    fn groups_segments_under_the_cap() {
        let dir = temp_testdir::TempDir::default();
        let mut paths = Vec::new();
        for (i, len) in [30usize, 30, 30, 90].iter().enumerate() {
            let path = dir.join(format!("{i}.wseg"));
            std::fs::write(&path, vec![0u8; *len]).unwrap();
            paths.push(path);
        }

        let groups = group_by_size(&paths, 100).unwrap();
        // 30+30+30 fits; the 90 starts a new bundle.
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].len(), 3);
        assert_eq!(groups[1].len(), 1);
    }

    #[test]
    fn an_oversized_segment_still_forms_its_own_bundle() {
        let dir = temp_testdir::TempDir::default();
        let path = dir.join("0.wseg");
        std::fs::write(&path, vec![0u8; 500]).unwrap();

        let groups = group_by_size(&[path], 100).unwrap();
        assert_eq!(groups.len(), 1);
    }

    #[test]
    fn instance_id_is_stable_across_reads() {
        let dir = temp_testdir::TempDir::default();
        let location = dir.to_str().unwrap();
        let first = read_or_create_instance_id(location).unwrap();
        let second = read_or_create_instance_id(location).unwrap();
        assert_eq!(first, second);
        assert!(first.starts_with("rdb-"));
    }

    #[test]
    fn the_staging_ceiling_suspends_and_resumes_with_hysteresis() {
        // Under the ceiling: nothing to do.
        assert_eq!(staging_action(500, 1000, false), None);
        // At it: suspend, so checkpoints stop filling the disk.
        assert_eq!(staging_action(1000, 1000, false), Some(true));
        // Still high while suspended: stay suspended rather than flapping back
        // the moment one bundle uploads.
        assert_eq!(staging_action(900, 1000, true), None);
        assert_eq!(staging_action(501, 1000, true), None);
        // Drained to half: resume.
        assert_eq!(staging_action(500, 1000, true), Some(false));
        assert_eq!(staging_action(0, 1000, true), Some(false));
    }

    #[test]
    fn no_ceiling_never_suspends_but_still_releases() {
        assert_eq!(staging_action(u64::MAX, 0, false), None);
        // Turning the ceiling off must not strand a service that was already
        // suspended under an earlier setting.
        assert_eq!(staging_action(u64::MAX, 0, true), Some(false));
    }

    #[test]
    fn part_size_grows_to_stay_inside_the_part_limit() {
        // S3 caps a multipart upload at 10 000 parts. At the default 32 MiB
        // that is ~320 GB, and a database past it must get larger parts rather
        // than a failed upload half a day in.
        let dir = temp_testdir::TempDir::default();
        let path = dir.join("rows.db");
        std::fs::write(&path, b"x").unwrap();
        let files = vec![("rows.db".to_string(), path)];

        let config = test_config();
        let part = 32 * 1024 * 1024usize;

        // Well inside the limit: the configured size is used as-is.
        assert_eq!(part_size_for(part, 100 * 1024 * 1024 * 1024), part);

        // Past it: the size grows so the count stays under the ceiling.
        let huge = 900u64 * 1024 * 1024 * 1024;
        let chosen = part_size_for(part, huge);
        assert!(chosen > part, "part size should have grown, got {chosen}");
        assert!(
            huge.div_ceil(chosen as u64) <= MAX_PARTS,
            "{huge} bytes at {chosen} per part is {} parts",
            huge.div_ceil(chosen as u64)
        );

        // Never below S3's 5 MiB floor, whatever was configured.
        assert!(part_size_for(1, 1024) >= MIN_PART_SIZE);

        // And the real entry point agrees with the arithmetic.
        let service_choice = part_size_from_files(config.part_size, &files);
        assert_eq!(service_choice, config.part_size.max(MIN_PART_SIZE));
    }

    #[test]
    fn an_empty_database_still_picks_a_legal_part_size() {
        assert!(part_size_for(32 * 1024 * 1024, 0) >= MIN_PART_SIZE);
    }

    #[test]
    fn prefix_is_normalised() {
        let mut config = test_config();
        config.prefix = "/db/main/".to_string();
        assert_eq!(config.normalized_prefix(), "db/main/");
        assert_eq!(config.key("MANIFEST.json"), "db/main/MANIFEST.json");

        config.prefix = String::new();
        assert_eq!(config.key("MANIFEST.json"), "MANIFEST.json");
    }

    fn test_config() -> BackupConfig {
        BackupConfig {
            bucket: "b".to_string(),
            prefix: String::new(),
            region: "us-east-1".to_string(),
            endpoint: Endpoint::parse("https://s3.us-east-1.amazonaws.com").unwrap(),
            credentials: Credentials {
                access_key: "AK".to_string(),
                secret_key: "SK".to_string(),
                session_token: None,
            },
            path_style: false,
            snapshot_level: 12,
            segment_level: 6,
            compression_threads: 0,
            long_range: true,
            part_size: 32 * 1024 * 1024,
            upload_concurrency: 3,
            max_attempts: 4,
            snapshot_interval_secs: 0,
            wal_flush_secs: 0,
            wal_bundle_bytes: 0,
            retain_snapshots: 7,
            rollover_interval_secs: 0,
            verify_interval_secs: 0,
            staging_max_bytes: 4 * 1024 * 1024 * 1024,
            incremental_min_bytes: 0,
            incremental_chunk_bytes: 0,
            options: Default::default(),
        }
    }

    #[test]
    fn a_log_in_the_location_itself_is_the_root_stream() {
        assert_eq!(
            stream_key("/var/lib/rdb", "/var/lib/rdb"),
            Some(String::new())
        );
        // The location may or may not carry a trailing separator; the registry
        // key does not, and neither should the answer.
        assert_eq!(
            stream_key("/var/lib/rdb", "/var/lib/rdb/"),
            Some(String::new())
        );
    }

    #[test]
    fn a_created_database_is_a_stream_named_after_its_directory() {
        assert_eq!(
            stream_key("/var/lib/rdb", "/var/lib/rdb/shop"),
            Some("shop".to_string())
        );
        assert_eq!(
            stream_key("/var/lib/rdb", "/var/lib/rdb/shop/"),
            Some("shop".to_string())
        );
    }

    #[test]
    fn a_sibling_directory_is_not_a_stream() {
        // The trap a plain `starts_with` falls into: the replica's directory
        // shares every character of the primary's and is a different
        // installation. Archiving its log here would upload records with
        // nothing in this prefix to replay them into.
        assert_eq!(stream_key("/var/lib/rdb", "/var/lib/rdb2"), None);
        assert_eq!(stream_key("/var/lib/rdb", "/var/lib/other"), None);
        assert_eq!(stream_key("/var/lib/rdb", "/var/lib"), None);
    }

    #[test]
    fn a_storage_location_on_another_disk_is_not_a_relative_stream() {
        // Placement can put a table's files outside the backed-up directory,
        // and those get a log of their own. It is a stream, but under its own
        // key from `pool_locations`, never as a path under the location: that
        // would name a directory inside the restore that the files are not in.
        assert_eq!(stream_key("/var/lib/rdb", "/mnt/fast/rdb"), None);
        let key = location_key("/mnt/fast/rdb");
        assert!(key.starts_with(LOCATION_KEY_PREFIX), "{key}");
        assert_eq!(
            key,
            location_key("/mnt/fast/rdb/"),
            "a trailing separator is the same place"
        );
        assert_ne!(key, location_key("/mnt/fast/rdb2"));
    }

    /// An S3 stand-in on loopback: answers every request with an empty `200`
    /// and records its request line, which is all the archive path reads.
    async fn fake_s3() -> (Endpoint, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            // Bounded: an archive makes a handful of requests, one per
            // connection because every reply closes it.
            for _ in 0..64 {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let log = log.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 8192];
                    let head_end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let body_len = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + body_len {
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    log.lock()
                        .unwrap()
                        .push(head.lines().next().unwrap_or("").to_string());
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        (
            Endpoint {
                host: "127.0.0.1".to_string(),
                port,
                tls: false,
            },
            seen,
        )
    }

    /// One database's poisoned log must not stop the others being archived.
    ///
    /// A poisoned log refuses every checkpoint until restart. The archive used
    /// to stop at the first log that failed to cut — logs are walked in name
    /// order — so every database sorted after it went uncut, and the segments
    /// already staged by every database went un-uploaded: point-in-time
    /// recovery ended for databases that were working normally.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_poisoned_log_does_not_stop_the_other_databases_being_archived() {
        let root = tempfile::tempdir().unwrap();
        let location = root.path().to_str().unwrap().to_string();
        let mut logs = Vec::new();
        for name in ["a", "b"] {
            let dir = root.path().join(name);
            std::fs::create_dir(&dir).unwrap();
            let wal = Arc::new(
                crate::core::wal::Wal::open(dir.join(crate::core::wal::DEFAULT_WAL_NAME)).unwrap(),
            );
            crate::core::wal::install_for(dir.to_str().unwrap(), wal.clone());
            logs.push((dir, wal));
        }
        let (poisoned, healthy) = (logs[0].1.clone(), logs[1].1.clone());

        let (endpoint, requests) = fake_s3().await;
        let mut config = test_config();
        config.endpoint = endpoint;
        config.path_style = true;
        config.max_attempts = 1;
        let client = BackupClient::new(&config).unwrap();
        let service = Arc::new(BackupService {
            config,
            client,
            location: location.clone(),
            instance_id: "rdb-test".to_string(),
            manifest: tokio::sync::Mutex::new(Manifest::new("rdb-test".to_string())),
            publish_lock: tokio::sync::Mutex::new(()),
            snapshot_lock: tokio::sync::Mutex::new(()),
            archive_lock: tokio::sync::Mutex::new(()),
            sidecars: Default::default(),
            shutting_down: CacheGuard::new(AtomicBool::new(false)),
            archiving_suspended: CacheGuard::new(AtomicBool::new(false)),
            attached: std::sync::Mutex::new(Vec::new()),
            held_out: Default::default(),
            snapshot_wanted: AtomicBool::new(false),
            snapshot_again: AtomicBool::new(false),
            included: Default::default(),
            activity: Default::default(),
            catalogue: std::sync::Mutex::new(CatalogueState::Loaded),
            copy: Default::default(),
        });
        service.attach_to_logs().unwrap();

        // "b" commits normally; "a" — sorted first — has one append that
        // failed and could not be cut back, which poisons it.
        let txn = healthy.begin();
        healthy.log(txn, 7, 0, b"healthy").unwrap();
        healthy.commit_txn(txn).unwrap();
        crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(3)));
        crate::core::wal::test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.set(true));
        let failed = poisoned.log(poisoned.begin(), 7, 0, b"lost");
        crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(None));
        crate::core::wal::test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.set(false));
        assert!(failed.is_err());
        assert!(poisoned.is_poisoned());

        let outcome = service.archive_wal_now().await;
        for (dir, _) in &logs {
            crate::core::wal::remove_for(dir.to_str().unwrap());
        }
        let err = outcome.expect_err("a log that cannot be cut must still be reported");
        assert!(err.to_string().contains("database a"), "{err}");

        assert_eq!(
            healthy.bytes_since_checkpoint(),
            0,
            "the healthy database's log was not cut because another database's was poisoned"
        );
        let staged_b = service.staging_dir_for("b");
        let left = std::fs::read_dir(&staged_b)
            .map(|d| d.flatten().count())
            .unwrap_or(0);
        assert_eq!(left, 0, "the healthy database's staged segments were not uploaded");
        let requests = requests.lock().unwrap().clone();
        assert!(
            requests
                .iter()
                .any(|line| line.starts_with("PUT") && line.contains("/wal/b/")),
            "no segment of the healthy database reached the bucket: {:?}",
            requests
        );
    }

    /// A service over `location` that never reaches its bucket.
    fn offline_service(location: &str, config: BackupConfig) -> Arc<BackupService> {
        let client = BackupClient::new(&config).unwrap();
        Arc::new(BackupService {
            config,
            client,
            location: location.to_string(),
            instance_id: "rdb-test".to_string(),
            manifest: tokio::sync::Mutex::new(Manifest::new("rdb-test".to_string())),
            publish_lock: tokio::sync::Mutex::new(()),
            snapshot_lock: tokio::sync::Mutex::new(()),
            archive_lock: tokio::sync::Mutex::new(()),
            sidecars: Default::default(),
            shutting_down: CacheGuard::new(AtomicBool::new(false)),
            archiving_suspended: CacheGuard::new(AtomicBool::new(false)),
            attached: std::sync::Mutex::new(Vec::new()),
            held_out: Default::default(),
            snapshot_wanted: AtomicBool::new(false),
            snapshot_again: AtomicBool::new(false),
            included: Default::default(),
            activity: Default::default(),
            catalogue: std::sync::Mutex::new(CatalogueState::Loaded),
            copy: Default::default(),
        })
    }

    /// Unregisters logs a test installed, however it ends.
    struct Installed(Vec<String>);
    impl Drop for Installed {
        fn drop(&mut self) {
            for dir in &self.0 {
                crate::core::wal::remove_for(dir);
            }
        }
    }

    fn install_log(dir: &Path, installed: &mut Installed) -> Arc<crate::core::wal::Wal> {
        let wal = Arc::new(
            crate::core::wal::Wal::open(dir.join(crate::core::wal::DEFAULT_WAL_NAME)).unwrap(),
        );
        crate::core::wal::install_for(dir.to_str().unwrap(), wal.clone());
        installed.0.push(dir.to_str().unwrap().to_string());
        wal
    }

    fn commit(wal: &crate::core::wal::Wal, bytes: &[u8]) {
        let txn = wal.begin();
        wal.log(txn, 7, 0, bytes).unwrap();
        wal.commit_txn(txn).unwrap();
    }

    /// A staged append moving into place inside a storage location while the
    /// copy runs is as torn as one in the database directory, and must refuse
    /// the snapshot the same way.
    #[test]
    fn a_fold_in_a_storage_location_is_seen() {
        let root = tempfile::tempdir().unwrap();
        let disk2 = tempfile::tempdir().unwrap();
        let path = disk2.path().to_str().unwrap().to_string();
        let key = location_key(&path);
        let locations = vec![(key.clone(), path)];
        std::fs::write(disk2.path().join("t.db.tmp"), vec![1u8; 64]).unwrap();
        std::fs::write(disk2.path().join("t.db"), b"main").unwrap();

        let before = staged_lengths_in(root.path(), &locations).unwrap();
        assert_eq!(before.get(&format!("{key}/t.db.tmp")), Some(&64), "{before:?}");
        assert!(!before.contains_key(&format!("{key}/t.db")), "{before:?}");

        // Untouched: nothing to refuse.
        let same = staged_lengths_in(root.path(), &locations).unwrap();
        folded_while_copying(&before, &same).unwrap();

        std::fs::write(disk2.path().join("t.db.tmp"), vec![1u8; 8]).unwrap();
        let shrunk = staged_lengths_in(root.path(), &locations).unwrap();
        let err = folded_while_copying(&before, &shrunk).unwrap_err();
        assert!(err.to_string().contains("t.db.tmp"), "{err}");

        std::fs::remove_file(disk2.path().join("t.db.tmp")).unwrap();
        let gone = staged_lengths_in(root.path(), &locations).unwrap();
        folded_while_copying(&before, &gone).unwrap_err();
    }

    /// A configuration file's rewrite renamed into place during the copy is
    /// no fold: the CI smoke test's first snapshot, taken while a new key/value
    /// store wrote `db_storage.cfg`, failed on its `.tmp` going away.
    #[test]
    fn a_config_rewrite_renamed_during_the_copy_is_no_fold() {
        let root = tempfile::tempdir().unwrap();
        let disk2 = tempfile::tempdir().unwrap();
        let path = disk2.path().to_str().unwrap().to_string();
        let locations = vec![(location_key(&path), path)];
        for dir in [root.path(), disk2.path()] {
            for name in ["db_storage.cfg.tmp", "db_kv.cfg.tmp", "status.settled.tmp"] {
                std::fs::write(dir.join(name), vec![1u8; 217]).unwrap();
            }
        }
        let before = staged_lengths_in(root.path(), &locations).unwrap();
        assert!(before.is_empty(), "{before:?}");
        for dir in [root.path(), disk2.path()] {
            for name in ["db_storage.cfg", "db_kv.cfg", "status.settled"] {
                std::fs::rename(dir.join(format!("{name}.tmp")), dir.join(name)).unwrap();
            }
        }
        let after = staged_lengths_in(root.path(), &locations).unwrap();
        folded_while_copying(&before, &after).unwrap();
    }

    /// One database's unparsable pool file costs that database's locations and
    /// nothing else: the root's log is still cut, a snapshot is refused rather
    /// than taken without those tables, and the staging ceiling still detaches
    /// every log — the one that can no longer be named included.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unparsable_pool_file_costs_only_its_own_locations() {
        let root = tempfile::tempdir().unwrap();
        let disk2 = tempfile::tempdir().unwrap();
        let location = root.path().to_str().unwrap().to_string();
        let shop = root.path().join("shop");
        std::fs::create_dir(&shop).unwrap();
        std::fs::write(
            shop.join(crate::core::storage::POOL_FILE),
            format!(
                "version\t1\nlocation\tprimary\t1\tenabled\t{}\n",
                disk2.path().display()
            ),
        )
        .unwrap();

        let mut installed = Installed(Vec::new());
        let root_log = install_log(root.path(), &mut installed);
        let location_log = install_log(disk2.path(), &mut installed);

        let mut config = test_config();
        config.staging_max_bytes = 1;
        let service = offline_service(&location, config);
        service.attach_to_logs().unwrap();
        assert!(location_log.is_archiving(), "the test proves nothing");

        std::fs::write(shop.join(crate::core::storage::POOL_FILE), "location\tprimary\n").unwrap();
        commit(&root_log, b"root");

        let err = service
            .checkpoint_all_logs()
            .await
            .expect_err("a database whose locations are unknown must be reported");
        assert!(err.to_string().contains("shop"), "{err}");
        assert_eq!(
            root_log.bytes_since_checkpoint(),
            0,
            "the root's log was not cut because another database's pool file is unreadable"
        );
        assert!(service.pool_locations_for_snapshot().is_err());

        // The root's staged segment is over the 1-byte ceiling.
        service.enforce_staging_ceiling();
        assert!(service.archiving_is_suspended());
        assert!(!root_log.is_archiving());
        assert!(
            !location_log.is_archiving(),
            "a log this service attached kept staging past the ceiling"
        );
    }

    /// A cut is each log's commit sequence; with a location it is read in
    /// the order that keeps it consistent, and the reading is per log.
    #[test]
    fn a_cut_names_every_log_at_its_commit_sequence() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let open = |dir: &Path| {
            Arc::new(
                crate::core::wal::Wal::open(dir.join(crate::core::wal::DEFAULT_WAL_NAME)).unwrap(),
            )
        };
        let (root, far) = (open(a.path()), open(b.path()));
        commit(&root, b"one");
        commit(&root, b"two");
        commit(&far, b"three");
        let streams = vec![
            (String::new(), root.clone()),
            ("~loc-00000000000000ff".to_string(), far.clone()),
        ];
        let cut = read_cut(&streams).unwrap();
        assert_eq!(
            cut,
            vec![
                (String::new(), root.commit_lsn()),
                ("~loc-00000000000000ff".to_string(), far.commit_lsn()),
            ]
        );
        assert_ne!(root.commit_lsn(), far.commit_lsn(), "the readings must not be mixed up");
    }
}
