//! Whether a directory about to be opened is a backup copy that is not whole.
//!
//! A backup location ([`crate::core::storage`]) is opened as a database when
//! the original is gone. Two kinds of copy must not be, because opening one
//! loses what it holds:
//!
//! - One without `db_transactions.status`. Every row says which transaction
//!   wrote it, and that file which transactions committed: without it each row
//!   reads as never committed, the tables look empty, and the first vacuum
//!   deletes the rows as debris. Versions before 1.2.10 copied everything to a
//!   backup location but that file.
//! - One whose files are not of one moment: the original was still bringing it
//!   up to date, or a write to it had failed. [`INCOMPLETE_FILE`] says so.
//!
//! Both are refused before the directory's log is replayed or anything in it
//! is written, so what it holds can still be saved.

use std::collections::HashMap;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use log::{error, warn};
use parking_lot::Mutex;

use crate::core::mvcc::transaction::{FROZEN_TX, NO_TX};
use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;

/// In a backup location whose files do not belong together now, with why.
pub(crate) const INCOMPLETE_FILE: &str = "__mirror_incomplete";

pub(crate) const STATUS_FILE: &str = "db_transactions.status";
const RESERVATION_FILE: &str = "db_transactions.next";

/// What this process knows of a location it copies into.
#[derive(Default)]
struct Location {
    /// The database is opening, and is bringing the copy up to date.
    starting: bool,
    /// A write to it has failed since its database opened.
    failed: bool,
    /// How many of its files are being written again from their first byte.
    rewriting: usize,
    /// [`INCOMPLETE_FILE`] is there for those files alone, and goes with the
    /// last of them.
    for_rewrites: bool,
}

/// Locked over every change to a location's [`INCOMPLETE_FILE`].
static LOCATIONS: Mutex<Option<HashMap<PathBuf, Location>>> = Mutex::new(None);

fn with<R>(dir: &Path, f: impl FnOnce(&mut Location) -> R) -> R {
    f(LOCATIONS.lock().get_or_insert_default().entry(dir.to_path_buf()).or_default())
}

/// The database that copies into `dir` begins to open.
#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
pub(crate) fn begin(dir: &Path) {
    with(dir, |at| {
        at.starting = true;
        at.failed = false;
    });
}

/// Before a file in `dir` is replaced by a newer one: until every file there
/// is, they are of two moments. Nothing outside an open, where the rest of the
/// copy is up to date and the one file has its own mark.
pub(crate) fn catching_up(dir: &Path) -> io::Result<()> {
    with(dir, |at| {
        if !at.starting {
            return Ok(());
        }
        write_for_good(at, dir, "the original database was still bringing it up to date when it stopped")
    })
}

/// While it lives, a file of the copy in a location is written again from its
/// first byte: cut short, the copy would open with that table empty beside the
/// record that its transactions committed. The location is marked incomplete
/// meanwhile, whether or not its database is starting.
#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
pub(crate) struct Rewriting(PathBuf);

/// Before a file in `dir` is emptied to be written again. It must not be when
/// this fails.
#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
pub(crate) fn rewriting(dir: &Path) -> io::Result<Rewriting> {
    with(dir, |at| {
        if !dir.join(INCOMPLETE_FILE).exists() {
            write(dir, "the original database was writing one of its files again when it stopped")?;
            at.for_rewrites = true;
        }
        at.rewriting += 1;
        Ok(Rewriting(dir.to_path_buf()))
    })
}

/// After the file is whole and durable, or its failure recorded ([`failed`]).
impl Drop for Rewriting {
    fn drop(&mut self) {
        with(&self.0, |at| {
            at.rewriting -= 1;
            if at.rewriting == 0 && at.for_rewrites && !at.starting && !at.failed {
                at.for_rewrites = false;
                remove(&self.0);
            }
        });
    }
}

/// A write to the copy in `dir` failed: it stays incomplete until the
/// original's next start has repaired it.
pub(crate) fn failed(dir: &Path, why: &str) {
    with(dir, |at| {
        if std::mem::replace(&mut at.failed, true) {
            return;
        }
        if let Err(e) = write_for_good(at, dir, why) {
            error!("the backup copy in {} is incomplete ({why}), and that could not be recorded there: {e}", dir.display());
        }
    });
}

/// Every file in `dir` is up to date, unless a write has failed since
/// [`begin`].
#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
pub(crate) fn complete(dir: &Path) {
    with(dir, |at| {
        at.starting = false;
        if at.failed {
            warn!("the backup copy in {} is incomplete; the next start tries again", dir.display());
        } else if at.rewriting > 0 {
            at.for_rewrites = true;
        } else {
            at.for_rewrites = false;
            remove(dir);
        }
    });
}

#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
fn remove(dir: &Path) {
    let at = dir.join(INCOMPLETE_FILE);
    match std::fs::remove_file(&at) {
        Ok(()) => crate::core::sync_path::report_failed_sync("the directory entry", &at, crate::core::wal::sync_parent_dir(&at)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => error!("{} could not be removed: {e}; the backup copy there would not open", at.display()),
    }
}

/// Marks `dir` incomplete, durably. What an earlier reason says stands.
#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
pub(crate) fn write_reason(dir: &Path, why: &str) -> io::Result<()> {
    with(dir, |at| write_for_good(at, dir, why))
}

/// One there for a file being written again gives way to `why`, which
/// outlasts it.
fn write_for_good(at: &mut Location, dir: &Path, why: &str) -> io::Result<()> {
    if dir.join(INCOMPLETE_FILE).exists() && !at.for_rewrites {
        return Ok(());
    }
    at.for_rewrites = false;
    write(dir, why)
}

fn write(dir: &Path, why: &str) -> io::Result<()> {
    let at = dir.join(INCOMPLETE_FILE);
    std::fs::write(&at, format!("{why}\n"))?;
    let _synced = crate::core::sync_audit::note("file.data", &at);
    crate::core::sync_path::sync_file(&at)?;
    crate::core::wal::sync_parent_dir(&at)
}

/// Why the directory `dir` may not be opened as a database, if it may not.
/// Reads only.
pub(crate) fn refuse(dir: &Path) -> Result<(), String> {
    match std::fs::read_to_string(dir.join(INCOMPLETE_FILE)) {
        Ok(why) => {
            return Err(format!(
                "it is a backup copy of another database and is not complete: {}. Rows in it may be missing or \
                 unreadable, and a vacuum would then delete what cannot be read, so it is not opened and nothing in it \
                 was changed. Start the original database once, which completes the copy. If the original is gone, make \
                 a copy of this directory first, then remove {INCOMPLETE_FILE} from it to open it as it is",
                why.trim()
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("its {INCOMPLETE_FILE} file could not be read: {e}")),
    }
    refuse_without_outcomes(dir)
}

/// Refuses a directory with rows of transactions and no record of how they
/// ended. Asked again after the log is replayed, which may bring the rows.
pub(crate) fn refuse_without_outcomes(dir: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(dir.join(STATUS_FILE)) {
        Ok(_) => return Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        // Unreadable proves nothing about what the directory holds.
        Err(e) => return Err(format!("its {STATUS_FILE} file could not be read: {e}")),
    }
    let file = match stamped_file(dir) {
        Ok(None) => return Ok(()),
        Ok(Some(file)) => file,
        Err(e) => return Err(format!("it has no {STATUS_FILE} file, and whether it holds rows could not be read: {e}")),
    };
    Err(format!(
        "it holds rows ({file}) but no {STATUS_FILE}, the record of which transactions committed. A backup location \
         written by a version before 1.2.10 has none, nor has a copy made without it. Opened like this every row reads \
         as never committed, and a vacuum deletes it, so it is not opened and nothing in it was changed. Stop the \
         original database, copy {STATUS_FILE} and {RESERVATION_FILE} from its directory into this one, and start again"
    ))
}

/// A file of `dir` with a row some transaction wrote or deleted.
fn stamped_file(dir: &Path) -> io::Result<Option<String>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else { continue };
        // The catalogue's rows are read whatever their transactions did.
        if name.starts_with("db_data_") {
            continue;
        }
        // A columnar table's rows are named by its manifest.
        let stamped = if name.ends_with("_schema_COLMAN.db") {
            std::fs::metadata(entry.path())?.len() > 0
        } else {
            name.ends_with("_pointers.db") && has_stamp(&entry.path())?
        };
        if stamped {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// Whether a record of the pointers file `path` carries a transaction's id.
/// A row from before versioning, or frozen since, reads the same without the
/// record of outcomes.
fn has_stamp(path: &Path) -> io::Result<bool> {
    let mut file = io::BufReader::with_capacity(1 << 20, std::fs::File::open(path)?);
    let mut record = [0u8; ROW_POINTER_RECORD_LEN];
    loop {
        match file.read_exact(&mut record) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(e) => return Err(e),
        }
        // `xmin` and `xmax`: the record's last sixteen bytes.
        let stamps = &record[ROW_POINTER_RECORD_LEN - 16..];
        if stamps.chunks_exact(8).any(|s| {
            let tx = u64::from_le_bytes(s.try_into().expect("8 bytes"));
            tx != NO_TX && tx != FROZEN_TX
        }) {
            return Ok(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pointer(xmin: u64, xmax: u64) -> Vec<u8> {
        let mut record = vec![0u8; ROW_POINTER_RECORD_LEN];
        record[ROW_POINTER_RECORD_LEN - 16..ROW_POINTER_RECORD_LEN - 8].copy_from_slice(&xmin.to_le_bytes());
        record[ROW_POINTER_RECORD_LEN - 8..].copy_from_slice(&xmax.to_le_bytes());
        record
    }

    #[test]
    fn only_rows_with_a_transaction_need_the_record_of_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        assert!(refuse(dir.path()).is_ok(), "an empty directory is a new database");
        assert!(refuse(&dir.path().join("none")).is_ok());
        std::fs::write(dir.path().join("db_data_pointers.db"), pointer(9, 0)).unwrap();
        std::fs::write(dir.path().join("t_pointers.db"), [pointer(FROZEN_TX, 0), pointer(0, 0)].concat()).unwrap();
        assert!(refuse(dir.path()).is_ok(), "rows of no transaction were taken for hidden ones");

        std::fs::write(dir.path().join("u_pointers.db"), [pointer(FROZEN_TX, 0), pointer(FROZEN_TX, 7)].concat()).unwrap();
        let why = refuse(dir.path()).unwrap_err();
        assert!(why.contains("u_pointers.db") && why.contains(STATUS_FILE) && why.contains(RESERVATION_FILE), "{why}");
        std::fs::write(dir.path().join(STATUS_FILE), b"").unwrap();
        assert!(refuse(dir.path()).is_ok());
    }

    #[test]
    fn an_incomplete_copy_is_refused_until_it_is_complete() {
        let dir = tempfile::tempdir().unwrap();
        // Outside an open nothing is said: nobody would take it back.
        catching_up(dir.path()).unwrap();
        assert!(refuse(dir.path()).is_ok());

        begin(dir.path());
        catching_up(dir.path()).unwrap();
        assert!(refuse(dir.path()).unwrap_err().contains("bringing it up to date"));
        complete(dir.path());
        assert!(refuse(dir.path()).is_ok());

        // A file written again marks it for as long as that takes.
        let (one, two) = (rewriting(dir.path()).unwrap(), rewriting(dir.path()).unwrap());
        drop(one);
        assert!(refuse(dir.path()).unwrap_err().contains("writing one of its files again"));
        drop(two);
        assert!(refuse(dir.path()).is_ok());
        // What is said meanwhile for another reason stays.
        let one = rewriting(dir.path()).unwrap();
        write_reason(dir.path(), "it was added").unwrap();
        drop(one);
        assert!(refuse(dir.path()).unwrap_err().contains("it was added"));
        // One that outlasts the open is not cut short by the end of it.
        begin(dir.path());
        let one = rewriting(dir.path()).unwrap();
        complete(dir.path());
        assert!(refuse(dir.path()).is_err());
        drop(one);
        assert!(refuse(dir.path()).is_ok());

        failed(dir.path(), "a write failed");
        complete(dir.path());
        assert!(refuse(dir.path()).unwrap_err().contains("a write failed"), "a failure was forgotten");
        begin(dir.path());
        complete(dir.path());
        assert!(refuse(dir.path()).is_ok());
    }
}
