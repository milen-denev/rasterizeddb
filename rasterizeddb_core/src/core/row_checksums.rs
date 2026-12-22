//! Row checksums: a CRC of every row's stored bytes, kept beside the table
//! in `<table>_crc.db`, so a byte that changed on disk is found
//! (docs/data-checksums.md).
//!
//! # The file
//!
//! One 16-byte entry per pointer slot, at `slot * 16`: the row's position
//! (u64), its length (u32) and the CRC-32 of its bytes (u32), little-endian.
//! An entry describes the row *it was written for*: a check compares it only
//! when the slot's pointer still names that position and length. So an entry
//! that some path did not keep up to date (a row moved by something this
//! module was not told about, a file left over from an older table) makes
//! that row "not checked", never "corrupt". All zeros is "no entry".
//!
//! Entries are written in the transaction that writes the row, through the
//! same write-ahead log (a logged in-place write, applied at commit), so a
//! crash keeps the row and its entry together or neither.
//!
//! # Which tables
//!
//! A table checksums when its `_crc.db` exists. One is created for a table
//! whose rows file is created empty while `--data-checksums` is on (the
//! default is off; `--profile mission-critical` turns it on). Only file-backed
//! tables: a memory or key/value table has no file to keep it in, and reports
//! as not checksummed.
//!
//! # What checks it
//!
//! `rdb_verify_table` / `rdb_verify_database` / `VERIFY BACKUP` read every
//! visible row whole and compare. Compaction verifies each row it moves and
//! carries the entry (and the old CRC, so a corrupt row stays detectably
//! corrupt rather than being blessed by the move).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc as StdArc, Weak};

use crate::core::storage_providers::traits::StorageIO;

/// Bytes per entry.
pub const ENTRY: u64 = 16;

/// The file suffix, after the table's stem.
pub const SUFFIX: &str = "_crc.db";

/// `--data-checksums`: whether a new table gets a checksum file.
static ENABLED: AtomicBool = AtomicBool::new(false);

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// `--data-checksums-verify`: whether a scan compares each row it hands
/// out with its checksum (`Verifier`). Off by default: it reads every row
/// whole once more and computes its CRC. The mission-critical profile sets it.
static VERIFY: AtomicBool = AtomicBool::new(false);

pub fn set_verify(on: bool) {
    VERIFY.store(on, Ordering::Relaxed);
}

pub fn verify_on() -> bool {
    VERIFY.load(Ordering::Relaxed)
}

/// Rows checked on read, and how many failed, since start.
static VERIFIED_ROWS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static VERIFY_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `(rows checked on read, rows refused as damaged)` since start.
pub fn verify_counts() -> (u64, u64) {
    (VERIFIED_ROWS.load(Ordering::Relaxed), VERIFY_FAILURES.load(Ordering::Relaxed))
}

/// Tests turn read verification on for their own directory only.
#[cfg(test)]
pub(crate) static TEST_VERIFY_DIRS: std::sync::LazyLock<parking_lot::Mutex<Vec<std::path::PathBuf>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(Vec::new()));

/// Tests turn checksums on for their own directory only: the flag is
/// process-wide, and tests run side by side.
#[cfg(test)]
pub(crate) static TEST_DIRS: std::sync::LazyLock<parking_lot::Mutex<Vec<std::path::PathBuf>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(Vec::new()));

fn enabled_for(dir: &std::path::Path) -> bool {
    #[cfg(test)]
    if TEST_DIRS.lock().iter().any(|d| dir.starts_with(d)) {
        return true;
    }
    let _ = dir;
    enabled()
}

/// The CRC of a row's stored bytes.
#[inline]
pub fn crc(bytes: &[u8]) -> u32 {
    crate::core::storage_providers::CRC.checksum(bytes)
}

/// One slot's entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Entry {
    pub position: u64,
    pub length: u32,
    pub crc: u32,
}

impl Entry {
    pub fn encode(&self) -> [u8; ENTRY as usize] {
        let mut out = [0u8; ENTRY as usize];
        out[0..8].copy_from_slice(&self.position.to_le_bytes());
        out[8..12].copy_from_slice(&self.length.to_le_bytes());
        out[12..16].copy_from_slice(&self.crc.to_le_bytes());
        out
    }

    pub fn decode(b: &[u8]) -> Option<Entry> {
        if b.len() < ENTRY as usize {
            return None;
        }
        let e = Entry {
            position: u64::from_le_bytes(b[0..8].try_into().ok()?),
            length: u32::from_le_bytes(b[8..12].try_into().ok()?),
            crc: u32::from_le_bytes(b[12..16].try_into().ok()?),
        };
        (e.length != 0).then_some(e)
    }

    /// Whether this entry describes the row at `position`, `length`.
    pub fn covers(&self, position: u64, length: u64) -> bool {
        self.position == position && self.length as u64 == length
    }
}

/// A table's checksum file: the provider its logged writes go through, and
/// its path on disk, which reads use directly (an entry written in a
/// transaction is applied by the log at that transaction's commit, whichever
/// file's handle committed it, and the handle's own length bookkeeping does
/// not see it).
pub struct Sidecar<S: StorageIO> {
    io: S,
    path: std::path::PathBuf,
}

impl<S: StorageIO> Sidecar<S> {
    /// The entry of `slot`, or `None` when it has none (or cannot be read).
    pub fn read(&self, slot: u64) -> Option<Entry> {
        use crate::core::pos_io::FileExt;
        let file = std::fs::File::open(&self.path).ok()?;
        let mut buf = [0u8; ENTRY as usize];
        file.read_exact_at(&mut buf, slot * ENTRY).ok()?;
        Entry::decode(&buf)
    }

    /// Writes `entry` for `slot` in `txn`.
    pub async fn write(&self, txn: u64, slot: u64, entry: Entry) {
        let _ = self.io.write_data_txn(txn, slot * ENTRY, &entry.encode()).await;
    }

    /// Writes `entry` for a `slot` no committed row holds yet (an insert's),
    /// in `txn`, without holding the transaction's commit to a sync of its
    /// own.
    ///
    /// [`Sidecar::write`] is an in-place write, held back until its log
    /// record is durable, so the transaction's commit synced on the spot:
    /// every row of a multi-row `INSERT` cost a sync (500 rows: 526 syncs
    /// where a table without checksums takes 2; 2.4 s on a disk that syncs
    /// in 5 ms). An entry for a slot no committed row holds can go to the
    /// file at once: nothing reads it for a row until that row's
    /// transaction commits, by which time its log record is what a restart
    /// finishes it from; a transaction that never commits leaves an entry
    /// for a slot with no row, which the next row to take the slot writes
    /// over, whole, in its own transaction. Off with `RDB_CHECKSUM_AHEAD=0`.
    pub async fn write_new(&self, txn: u64, slot: u64, entry: Entry) {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        if *ON.get_or_init(|| std::env::var("RDB_CHECKSUM_AHEAD").map_or(true, |v| v != "0")) {
            let _ = self.io.write_data_txn_ahead_extending(txn, slot * ENTRY, &entry.encode()).await;
        } else {
            self.write(txn, slot, entry).await;
        }
    }

    /// Clears `slot`'s entry in `txn`.
    pub async fn clear(&self, txn: u64, slot: u64) {
        let _ = self.io.write_data_txn(txn, slot * ENTRY, &[0u8; ENTRY as usize]).await;
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }
}

/// Live sidecars by their rows file, so the write paths, which are handed
/// only the rows file, find the table's sidecar. Weak: the table owns it
/// (`TableData::checksums`), and a dropped table's goes with it.
static REGISTRY: std::sync::LazyLock<dashmap::DashMap<String, Box<dyn std::any::Any + Send + Sync>>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);

fn key<S: StorageIO>(rows: &S) -> Option<String> {
    let location = rows.get_location()?;
    Some(format!("{}\u{0}{}", location, rows.get_name()))
}

/// The on-disk path of `rows`' file, when it is a file in a directory.
fn rows_path<S: StorageIO>(rows: &S) -> Option<std::path::PathBuf> {
    let location = rows.get_location()?;
    let name = rows.get_name();
    let name = if name.ends_with(".db") { name } else { format!("{name}.db") };
    let path = std::path::Path::new(&location).join(name);
    std::fs::metadata(&path).ok().filter(|m| m.is_file()).map(|_| path)
}

/// The table's sidecar, opened when its file exists, or created when the
/// rows file is empty and `--data-checksums` is on; `None` for a table that
/// does not checksum. Called once per instance as it is assembled.
pub async fn attach<S: StorageIO>(rows: &S) -> Option<StdArc<Sidecar<S>>> {
    let rows_file = rows_path(rows)?;
    let stem = rows_file.file_name()?.to_str()?.strip_suffix(".db")?.to_string();
    let path = rows_file.with_file_name(format!("{stem}{SUFFIX}"));
    let exists = path.is_file();
    if !exists {
        let empty = std::fs::metadata(&rows_file).map(|m| m.len() == 0).unwrap_or(false);
        if !(enabled_for(rows_file.parent().unwrap_or(std::path::Path::new("."))) && empty) {
            return None;
        }
    }
    let io = rows.create_new(format!("{stem}{SUFFIX}")).await;
    if !exists {
        // The directory entry, durably, before a row's entry could be logged
        // against it: replay writes only into files it finds.
        crate::core::sync_path::report_failed_sync(
            "the checksum file",
            &path,
            crate::core::wal::sync_parent_dir(&path),
        );
    }
    let sidecar = StdArc::new(Sidecar { io, path });
    if let Some(k) = key(rows) {
        REGISTRY.insert(k, Box::new(StdArc::downgrade(&sidecar)));
    }
    Some(sidecar)
}

/// The sidecar of the table whose rows file is `rows`, if it checksums.
pub fn for_rows<S: StorageIO>(rows: &S) -> Option<StdArc<Sidecar<S>>> {
    let k = key(rows)?;
    let entry = REGISTRY.get(&k)?;
    let weak = entry.downcast_ref::<Weak<Sidecar<S>>>()?;
    weak.upgrade()
}

/// Records the entry for a row just written at `position` in `slot`, in
/// `txn`. Nothing for a table that does not checksum.
pub async fn record<S: StorageIO>(rows: &S, txn: u64, slot: u64, position: u64, stored: &[u8]) {
    let Some(sidecar) = for_rows(rows) else { return };
    let Ok(length) = u32::try_from(stored.len()) else { return };
    sidecar.write(txn, slot, Entry { position, length, crc: crc(stored) }).await;
}

/// [`record`] for a row written into a slot no committed row holds: an
/// insert's, or an update's new version ([`Sidecar::write_new`]).
pub async fn record_new<S: StorageIO>(rows: &S, txn: u64, slot: u64, position: u64, stored: &[u8]) {
    let Some(sidecar) = for_rows(rows) else { return };
    let Ok(length) = u32::try_from(stored.len()) else { return };
    sidecar.write_new(txn, slot, Entry { position, length, crc: crc(stored) }).await;
}

/// [`record_new`] for rows written together into the slots from `first` on:
/// one write of all their entries.
pub async fn record_run<S: StorageIO>(rows: &S, txn: u64, first: u64, entries: &[Entry]) {
    if entries.is_empty() {
        return;
    }
    let Some(sidecar) = for_rows(rows) else { return };
    if std::env::var_os("RDB_CHECKSUM_AHEAD").is_some_and(|v| v == "0") {
        for (slot, entry) in (first..).zip(entries) {
            sidecar.write_new(txn, slot, *entry).await;
        }
        return;
    }
    let bytes: Vec<u8> = entries.iter().flat_map(Entry::encode).collect();
    let _ = sidecar.io.write_data_txn_ahead_extending(txn, first * ENTRY, &bytes).await;
}

/// Checks rows on read for one table: its rows file and its checksum
/// file. Owned by the table instance (`TableData::row_verifier`), found by a
/// scan through its pointers file (`verifier_for`).
pub struct Verifier<S: StorageIO> {
    rows: rclite::Arc<S>,
    sidecar: StdArc<Sidecar<S>>,
    table: String,
    /// The table's transaction manager, once versioning is on (the
    /// table's own cell, shared): what tells a reclaimed version from a
    /// damaged one ([`Verifier::reclaimed`]).
    versions: StdArc<arc_swap::ArcSwapOption<crate::core::mvcc::transaction::TransactionManager>>,
}

/// Verifiers by pointers file, weakly: a dropped table's goes with it.
static VERIFIERS: std::sync::LazyLock<dashmap::DashMap<String, Box<dyn std::any::Any + Send + Sync>>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);

/// The verifier of the table whose pointers file is `pointers`, built and
/// registered when it keeps checksums; held by the table.
pub fn register_verifier<S: StorageIO>(
    pointers: &S,
    rows: rclite::Arc<S>,
    sidecar: StdArc<Sidecar<S>>,
    table: &str,
    versions: StdArc<arc_swap::ArcSwapOption<crate::core::mvcc::transaction::TransactionManager>>,
) -> Option<StdArc<Verifier<S>>> {
    let k = key(pointers)?;
    let v = StdArc::new(Verifier { rows, sidecar, table: table.to_string(), versions });
    VERIFIERS.insert(k, Box::new(StdArc::downgrade(&v)));
    Some(v)
}

/// The verifier a scan over `pointers` uses: `None` unless
/// `--data-checksums-verify` is on and the table keeps checksums. One atomic
/// load when off.
pub fn verifier_for<S: StorageIO>(pointers: &S) -> Option<StdArc<Verifier<S>>> {
    #[cfg(test)]
    let on = verify_on() || !TEST_VERIFY_DIRS.lock().is_empty();
    #[cfg(not(test))]
    let on = verify_on();
    if !on {
        return None;
    }
    #[cfg(test)]
    if !verify_on() {
        let location = std::path::PathBuf::from(pointers.get_location()?);
        if !TEST_VERIFY_DIRS.lock().iter().any(|d| location.starts_with(d)) {
            return None;
        }
    }
    let k = key(pointers)?;
    let entry = VERIFIERS.get(&k)?;
    entry.downcast_ref::<Weak<Verifier<S>>>()?.upgrade()
}

/// What `check_batch` is handed per row: its slot, position and length.
#[derive(Clone, Copy, Debug)]
pub struct RowAt {
    pub slot: u64,
    pub position: u64,
    pub length: u64,
    /// The version's creator and deleter, for [`Verifier::reclaimed`].
    pub xmin: crate::core::mvcc::TxId,
    pub xmax: crate::core::mvcc::TxId,
}

impl<S: StorageIO> Verifier<S> {
    /// Whether the version `r` names is one reclamation may already have
    /// freed: its creator aborted (a failed INSERT's row), or a delete every
    /// snapshot has seen retired it. No reader is served such a version, and
    /// its extent may hold another row's bytes by now, under that row's own
    /// slot and entry, so a mismatch at it is not damage. It was: a failed
    /// `INSERT … SELECT` left its rows behind, the next INSERT was written
    /// into their space, and every scan of the table failed with XX001.
    fn reclaimed(&self, r: &RowAt) -> bool {
        match self.versions.load_full() {
            Some(manager) => crate::core::vacuum::VersionHorizon::sample(&manager).is_reclaimable(false, r.xmin, r.xmax),
            None => false,
        }
    }

    /// Checks every row of a scan's batch against its entry: the entries in
    /// one read, each row read whole. A row whose bytes differ from what was
    /// written fails the scan with `XX001` rather than being served; a row no
    /// entry describes (written before checksums, in flight) is passed.
    ///
    /// A mismatch is read again, entry and row, before it is reported: an
    /// in-place overwrite outside a transaction writes the row and its entry
    /// one after the other, and a scan between the two must not call that
    /// damage.
    pub async fn check_batch(&self, rows: &[RowAt]) -> std::io::Result<()> {
        use crate::core::pos_io::FileExt;
        let (Some(lo), Some(hi)) = (rows.iter().map(|r| r.slot).min(), rows.iter().map(|r| r.slot).max()) else {
            return Ok(());
        };
        let span = ((hi - lo + 1) * ENTRY) as usize;
        let mut entries = vec![0u8; span];
        if let Ok(file) = std::fs::File::open(&self.sidecar.path) {
            // A short file (entries not written yet past its end) leaves
            // zeros, which are "no entry".
            let len = file.metadata().map(|m| m.len()).unwrap_or(0);
            let have = len.saturating_sub(lo * ENTRY).min(span as u64) as usize;
            if have > 0 && file.read_exact_at(&mut entries[..have], lo * ENTRY).is_err() {
                entries[..have].fill(0);
            }
        }
        let mut buffer = Vec::new();
        for r in rows {
            let at = ((r.slot - lo) * ENTRY) as usize;
            let Some(entry) = Entry::decode(&entries[at..at + ENTRY as usize]) else { continue };
            if !entry.covers(r.position, r.length) {
                continue;
            }
            buffer.clear();
            buffer.resize(r.length as usize, 0);
            let mut pos = r.position;
            if self.rows.read_data_into_buffer(&mut pos, &mut buffer).await.is_err() {
                // The fetch that follows reports an unreadable row itself.
                continue;
            }
            VERIFIED_ROWS.fetch_add(1, Ordering::Relaxed);
            let found = crc(&buffer);
            if found == entry.crc {
                continue;
            }
            // Read both again before calling it damage.
            let mut stored = entry.crc;
            let mut damaged = true;
            for _ in 0..2 {
                tokio::task::yield_now().await;
                match self.sidecar.read(r.slot) {
                    Some(e) if e.covers(r.position, r.length) => stored = e.crc,
                    _ => {
                        damaged = false;
                        break;
                    }
                }
                let mut pos = r.position;
                if self.rows.read_data_into_buffer(&mut pos, &mut buffer).await.is_err() {
                    damaged = false;
                    break;
                }
                if crc(&buffer) == stored {
                    damaged = false;
                    break;
                }
            }
            if damaged && self.reclaimed(r) {
                damaged = false;
            }
            if damaged {
                VERIFY_FAILURES.fetch_add(1, Ordering::Relaxed);
                let message = format!(
                    "XX001: data_corrupted: table \"{}\", row in slot {} at position {} ({} bytes): checksum {:08x} written, {:08x} read; \
                     the row is not served. Restore the table from a backup or a replica (rdb_verify_table names every damaged row)",
                    self.table,
                    r.slot,
                    r.position,
                    r.length,
                    stored,
                    crc(&buffer),
                );
                log::error!("{message}");
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, message));
            }
        }
        Ok(())
    }
}

/// A slot's verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The bytes match their entry.
    Match,
    /// The bytes differ from what was written: corruption.
    Mismatch { stored: u32, found: u32 },
    /// No entry describes this row (written before checksums, or moved by a
    /// path that did not carry it).
    Unchecked,
}

/// Checks `bytes`, the row at `position` in `slot`.
pub fn check<S: StorageIO>(sidecar: &Sidecar<S>, slot: u64, position: u64, bytes: &[u8]) -> Verdict {
    match sidecar.read(slot) {
        Some(e) if e.covers(position, bytes.len() as u64) => {
            let found = crc(bytes);
            if found == e.crc { Verdict::Match } else { Verdict::Mismatch { stored: e.crc, found } }
        }
        _ => Verdict::Unchecked,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_round_trips_and_zero_is_no_entry() {
        let e = Entry { position: 1 << 40, length: 77, crc: 0xdead_beef };
        assert_eq!(Entry::decode(&e.encode()), Some(e));
        assert_eq!(Entry::decode(&[0u8; 16]), None);
        assert!(e.covers(1 << 40, 77));
        assert!(!e.covers(1 << 40, 78));
        assert!(!e.covers(0, 77));
    }
}
