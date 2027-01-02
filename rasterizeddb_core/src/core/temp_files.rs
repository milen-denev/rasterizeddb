//! What the temporary files of all statements and cursors hold together.
//!
//! Each statement has a limit of its own (`RDB_COLUMNAR_TEMP_BYTES`, or half
//! of the disk that is free when it begins to write). That many statements at
//! once are bounded too is this module's part: together they leave a quarter
//! of the disk that would be free without them, for the log every commit
//! writes to, and on a shared server the files of one customer's database
//! take no more than a quarter of it, nor more than its storage limit. The
//! files have no names, so nothing that measures a directory sees them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

use parking_lot::Mutex;

/// Bytes the files of the whole process hold now.
static ALL: AtomicU64 = AtomicU64::new(0);
/// The same of each database, by the directory it is kept in.
static BY_DATABASE: LazyLock<Mutex<HashMap<PathBuf, Arc<AtomicU64>>>> = LazyLock::new(Default::default);
/// A file asks how much of the disk is free once for so many bytes.
const STEP: u64 = 16 << 20;

/// What one temporary file holds: counted while it is written, given back
/// when this is dropped, with the file.
pub struct OnFiles {
    /// Where the file lies.
    dir: PathBuf,
    of_database: Option<Arc<AtomicU64>>,
    /// On a shared server the storage limit of the database.
    shared: Option<u64>,
    bytes: AtomicU64,
}

impl OnFiles {
    /// A file in `dir`, of a statement in the database kept at `database`.
    pub fn new(dir: PathBuf, database: Option<&Path>, shared: Option<u64>) -> OnFiles {
        let of_database = database.map(|d| BY_DATABASE.lock().entry(d.to_path_buf()).or_default().clone());
        OnFiles { dir, of_database, shared, bytes: AtomicU64::new(0) }
    }

    /// `n` bytes more, about to be written; the error of a statement that is
    /// not to write them.
    pub fn grow(&self, n: u64) -> Result<(), String> {
        let before = self.bytes.fetch_add(n, Ordering::Relaxed);
        let all = ALL.fetch_add(n, Ordering::Relaxed) + n;
        let own = self.of_database.as_ref().map_or(0, |o| o.fetch_add(n, Ordering::Relaxed) + n);
        if (before > 0 && before / STEP == (before + n) / STEP) || unlimited() {
            return Ok(());
        }
        let Some(free) = crate::core::write_floor::available_bytes(&self.dir.to_string_lossy()) else { return Ok(()) };
        fits(all, own, self.shared, free.saturating_add(all - n))
    }
}

impl Drop for OnFiles {
    fn drop(&mut self) {
        let n = *self.bytes.get_mut();
        ALL.fetch_sub(n, Ordering::Relaxed);
        if let Some(o) = &self.of_database {
            o.fetch_sub(n, Ordering::Relaxed);
        }
    }
}

/// Whether the files may hold `all` bytes, `own` of them of one database
/// whose storage limit is `shared` on a shared server, on a disk with `room`
/// bytes free without them.
fn fits(all: u64, own: u64, shared: Option<u64>, room: u64) -> Result<(), String> {
    if let Some(limit) = shared {
        let most = limit.min(room / 4);
        if own > most {
            return Err(format!(
                "53400: the temporary files of this database would hold more than {} MB: read fewer rows, or run fewer such statements at once",
                most >> 20
            ));
        }
    }
    let most = room / 4 * 3;
    if all > most {
        return Err(format!(
            "53400: the temporary files of all statements together would hold more than {} MB, and leave too little of the disk: \
             run fewer such statements at once",
            most >> 20
        ));
    }
    Ok(())
}

/// `RDB_COLUMNAR_TEMP_BYTES=0`: no limit.
fn unlimited() -> bool {
    static NONE: OnceLock<bool> = OnceLock::new();
    *NONE.get_or_init(|| std::env::var("RDB_COLUMNAR_TEMP_BYTES").ok().and_then(|v| crate::core::write_floor::parse_size(&v)) == Some(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn together_they_leave_a_quarter_of_the_disk() {
        const GB: u64 = 1 << 30;
        assert_eq!(fits(75 * GB, 75 * GB, None, 100 * GB), Ok(()));
        assert!(fits(76 * GB, GB, None, 100 * GB).unwrap_err().starts_with("53400: the temporary files of all"));
        // One customer's: a quarter, or its storage limit.
        assert_eq!(fits(60 * GB, 25 * GB, Some(u64::MAX), 100 * GB), Ok(()));
        assert!(fits(26 * GB, 26 * GB, Some(u64::MAX), 100 * GB).unwrap_err().contains("this database"));
        assert!(fits(6 * GB, 6 * GB, Some(5 * GB), 100 * GB).unwrap_err().contains("5120 MB"));
    }

    #[test]
    fn a_file_gives_back_what_it_held() {
        let of = PathBuf::from("/temp_files_test/one");
        let held = || BY_DATABASE.lock()[&of].load(Ordering::Relaxed);
        let a = OnFiles::new(std::env::temp_dir(), Some(&of), None);
        let b = OnFiles::new(std::env::temp_dir(), Some(&of), Some(0));
        a.grow(100).unwrap();
        assert!(b.grow(10).is_err());
        assert_eq!(held(), 110);
        drop(b);
        assert_eq!(held(), 100);
        drop(a);
        assert_eq!(held(), 0);
    }
}
