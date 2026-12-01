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
