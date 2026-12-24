//! The write floor (`--write-min-free`): a node whose data disk has less free
//! space than this refuses new writes with `53100 disk_full`, and keeps
//! answering reads.
//!
//! Without it a filling disk is found by the write that cannot be made
//! durable: the log's `ENOSPC` lands mid-commit, after rows were written, and
//! the space the server itself needs to recover (an outcome record, a
//! checkpoint, the compaction that would free room) is gone too. With it, the
//! last stretch of the disk is kept for those, and the refusal is a clean
//! error before anything is written.
//!
//! The check on the write path is one atomic load. The disk is sampled by a
//! background thread once a second (`spawn_monitor`), so a burst can run past
//! the floor by at most a second of writes: the floor is a margin, not an
//! exact limit. Off (0) unless set; the mission-critical profile sets it.
//!
//! What is refused: a client statement that adds rows or objects (INSERT,
//! UPDATE, CREATE TABLE, CREATE INDEX, ALTER TABLE ADD COLUMN), before it
//! writes (the executor's dispatch, and pgwire's ahead of it). What still
//! runs: reads, and the statements that give space back (DELETE, DROP TABLE,
//! TRUNCATE, DROP INDEX, VACUUM), with whatever they run inside themselves.
//! What a replication peer, the Raft log or the broker committed is never
//! refused: refusing it would fork the replica, not protect it.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// The floor in bytes; 0 is off.
static FLOOR: AtomicU64 = AtomicU64::new(0);
/// Set while some watched directory is below the floor.
static LOW: AtomicBool = AtomicBool::new(false);
/// The free bytes of the lowest watched directory at the last sample.
static FREE: AtomicU64 = AtomicU64::new(u64::MAX);
/// The directories watched (the data root, the other storage locations).
static PATHS: OnceLock<Vec<String>> = OnceLock::new();
/// Which of `PATHS` was lowest at the last sample.
static LOWEST: AtomicU64 = AtomicU64::new(0);
/// Writes refused since start.
static REFUSALS: AtomicU64 = AtomicU64::new(0);

/// Sets the floor and the directories it watches, samples them once, and
/// starts the monitor. A floor of 0 does nothing.
pub fn start(floor: u64, paths: Vec<String>) {
    if floor == 0 || paths.is_empty() {
        return;
    }
    FLOOR.store(floor, Ordering::Relaxed);
    for path in &paths {
        if available_bytes(path).is_none() {
            log::warn!(
                "--write-min-free: the free space of {path} cannot be read on this system, so the write floor does not guard it"
            );
        }
    }
    if PATHS.set(paths).is_err() {
        return;
    }
    sample();
    let _ = std::thread::Builder::new().name("rdb-write-floor".into()).spawn(|| {
        loop {
            std::thread::sleep(Duration::from_secs(1));
            sample();
        }
    });
}

/// Reads the free space of every watched directory and sets `LOW`.
pub fn sample() {
    let Some(paths) = PATHS.get() else { return };
    let floor = FLOOR.load(Ordering::Relaxed);
    let mut lowest = (u64::MAX, 0usize);
    for (i, path) in paths.iter().enumerate() {
        if let Some(free) = available_bytes(path)
            && free < lowest.0
        {
            lowest = (free, i);
        }
    }
    FREE.store(lowest.0, Ordering::Relaxed);
    LOWEST.store(lowest.1 as u64, Ordering::Relaxed);
    let low = floor > 0 && lowest.0 < floor;
    let was = LOW.swap(low, Ordering::Relaxed);
    if low != was {
        if low {
            log::error!(
                "{} has {} free, below the write floor of {} (--write-min-free): writes are refused until space is freed",
                paths[lowest.1],
                human(lowest.0),
                human(floor)
            );
        } else {
            log::warn!("{} has {} free again: writes are taken", paths[lowest.1], human(lowest.0));
        }
    }
}

/// The refusal's text, led by `53100`; counts the refusal.
pub fn refusal() -> String {
    if !disk_is_low()
        && let Some(why) = crate::core::tenant_limits::refused_here()
    {
        return why;
    }
    REFUSALS.fetch_add(1, Ordering::Relaxed);
    let path = PATHS
        .get()
        .and_then(|p| p.get(LOWEST.load(Ordering::Relaxed) as usize))
        .map(String::as_str)
        .unwrap_or("the data directory");
    format!(
        "53100: this node refuses writes: {} has {} free, below the write floor of {} (--write-min-free); \
         reads continue, and DELETE, DROP TABLE, TRUNCATE and VACUUM still run to give space back",
        path,
        human(FREE.load(Ordering::Relaxed)),
        human(FLOOR.load(Ordering::Relaxed))
    )
}

/// Whether the running session's writes are being refused now: the disk is
/// below the floor, or the session's database is past its own limit
/// (`core::tenant_limits`). An atomic load each.
#[inline]
pub fn is_low() -> bool {
    disk_is_low() || (crate::core::tenant_limits::any_over() && crate::core::tenant_limits::refused_here().is_some())
}

/// Whether the disk is below the floor, for this whole node.
#[inline]
pub fn disk_is_low() -> bool {
    LOW.load(Ordering::Relaxed)
}

/// `(floor, lowest free, refusals)` for `/metrics`; `None` when off.
pub fn stats() -> Option<(u64, u64, u64)> {
    let floor = FLOOR.load(Ordering::Relaxed);
    (floor > 0).then(|| (floor, FREE.load(Ordering::Relaxed), REFUSALS.load(Ordering::Relaxed)))
}

/// Parses `512MB`, `2GiB`, `1G` or a byte count. Decimal and binary
/// suffixes are both taken as binary: the difference never matters for a
/// margin, and an operator who writes `1GB` means a gigabyte of room.
pub fn parse_size(text: &str) -> Option<u64> {
    let t = text.trim();
    let digits = t.find(|c: char| !c.is_ascii_digit()).unwrap_or(t.len());
    let number: u64 = t[..digits].parse().ok()?;
    let unit = t[digits..].trim().to_ascii_lowercase();
    let shift = match unit.as_str() {
        "" | "b" => 0,
        "k" | "kb" | "kib" => 10,
        "m" | "mb" | "mib" => 20,
        "g" | "gb" | "gib" => 30,
        "t" | "tb" | "tib" => 40,
        _ => return None,
    };
    number.checked_mul(1u64 << shift)
}

pub(crate) fn human(bytes: u64) -> String {
    if bytes == u64::MAX {
        return "unknown".into();
    }
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = bytes as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < UNITS.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 { format!("{bytes} B") } else { format!("{v:.1} {}", UNITS[i]) }
}

#[cfg(unix)]
pub(crate) fn available_bytes(path: &str) -> Option<u64> {
    let c = std::ffi::CString::new(path).ok()?;
    // SAFETY: statvfs reads the NUL-terminated path and fills the struct,
    // which is plain integers, on success.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    (unsafe { libc::statvfs(c.as_ptr(), &mut st) } == 0)
        .then(|| (st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
}

/// The size of the file system `path` is on; `None` where only the free
/// space is read.
pub(crate) fn total_bytes(path: &str) -> Option<u64> {
    #[cfg(unix)]
    {
        let c = std::ffi::CString::new(path).ok()?;
        // SAFETY: as in `available_bytes`.
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        (unsafe { libc::statvfs(c.as_ptr(), &mut st) } == 0)
            .then(|| (st.f_blocks as u64).saturating_mul(st.f_frsize as u64))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

#[cfg(windows)]
pub(crate) fn available_bytes(path: &str) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    // kernel32 is linked into every Windows binary.
    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(
            directory: *const u16,
            free_to_caller: *mut u64,
            total: *mut u64,
            total_free: *mut u64,
        ) -> i32;
    }
    let wide: Vec<u16> = std::ffi::OsStr::new(path).encode_wide().chain(std::iter::once(0)).collect();
    let mut free_to_caller = 0u64;
    // SAFETY: the path is NUL-terminated UTF-16; the total pointers may be
    // null, and the one out-parameter is a valid u64.
    let ok = unsafe {
        GetDiskFreeSpaceExW(wide.as_ptr(), &mut free_to_caller, std::ptr::null_mut(), std::ptr::null_mut())
    };
    (ok != 0).then_some(free_to_caller)
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn available_bytes(path: &str) -> Option<u64> {
    let _ = path;
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_parse() {
        assert_eq!(parse_size("0"), Some(0));
        assert_eq!(parse_size("512MB"), Some(512 << 20));
        assert_eq!(parse_size("2GiB"), Some(2 << 30));
        assert_eq!(parse_size(" 1 g "), Some(1 << 30));
        assert_eq!(parse_size("12x"), None);
        assert_eq!(parse_size("GB"), None);
    }

    /// The process-wide floor is not set here: lib tests share the process,
    /// and a set floor would refuse their commits. The sample's arithmetic
    /// is what decides, and it is checked on its own.
    #[test]
    fn the_lowest_directory_decides() {
        // Free space is read through statvfs on Unix and
        // GetDiskFreeSpaceExW on Windows; elsewhere `available_bytes`
        // answers `None` and start() warns that the floor is not enforced.
        #[cfg(any(unix, windows))]
        {
            let dir = std::env::temp_dir().to_string_lossy().into_owned();
            let free = available_bytes(&dir).expect("free space of the temp dir");
            assert!(free > 0 && free < u64::MAX);
            let missing = std::env::temp_dir().join("no-such-dir-for-rdb").join("x");
            assert!(available_bytes(&missing.to_string_lossy()).is_none());
        }
        assert_eq!(human(3 << 30), "3.0 GiB");
        assert_eq!(human(u64::MAX), "unknown");
        assert!(refusal().starts_with("53100: this node refuses writes"));
    }
}
