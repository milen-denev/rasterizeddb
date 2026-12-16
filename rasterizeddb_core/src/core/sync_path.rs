//! Filesystem calls whose Unix habits do not carry over to Windows: flushing
//! a file or a directory by its path, a file's identity, a directory entry's
//! length.
//!
//! - **`DirEntry::metadata` for a length.** On Windows it comes from the
//!   directory listing, which NTFS updates lazily for a file someone has
//!   open, so a file being written reads short. [`entry_metadata`] asks the
//!   file there.
//!
//! - **`File::open(path)?.sync_all()`.** `fsync` takes any descriptor, but
//!   Windows' `FlushFileBuffers` needs a handle with write access, and on a
//!   read-only one fails with "Access is denied". [`sync_file`] opens the
//!   handle writable there.
//! - **Syncing a directory.** `File::open(dir)` fails on Windows: a directory
//!   opens only with `FILE_FLAG_BACKUP_SEMANTICS`. [`sync_dir`] opens it that
//!   way, writable, and flushes it, which on NTFS commits the directory's
//!   entries. Where the volume does not support that (the open or the flush
//!   is refused), it returns `Ok(false)` having flushed nothing, as
//!   PostgreSQL does there: NTFS journals metadata in order, so the entries
//!   become durable with the next flush that commits the journal.
//!
//! Callers that note a sync for the power-loss harness note it only when one
//! happened ([`open_dir`] first, note, then [`flush_dir`]), so the harness
//! never takes a flush that did not happen for a durable directory.

use std::fs::File;
use std::io;
use std::path::Path;

/// `entry`'s metadata, its length current: the file's own on Windows, where
/// the listing's lags a file that is open (see the module docs).
pub fn entry_metadata(entry: &std::fs::DirEntry) -> io::Result<std::fs::Metadata> {
    #[cfg(windows)]
    {
        std::fs::metadata(entry.path())
    }
    #[cfg(not(windows))]
    {
        entry.metadata()
    }
}

/// Flushes the file at `path`: its bytes and its metadata.
pub fn sync_file(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    let file = File::options().read(true).write(true).open(path)?;
    #[cfg(not(windows))]
    let file = File::open(path)?;
    file.sync_all()
}

/// Reports a failed flush that its caller has no error path for. A flush
/// that fails may already have lost bytes (the kernel drops the pages it
/// could not write), so it is logged as an error, never swallowed.
pub fn report_failed_sync<T>(what: &str, path: &Path, result: io::Result<T>) {
    if let Err(e) = result {
        log::error!(
            "flushing {what} for {} failed: {e}; it may not survive a power loss",
            path.display()
        );
    }
}

/// Makes `temp` the file at `target`, durably: flushes `temp`'s bytes,
/// renames it over `target`, and flushes the directory entry. Every step's
/// error is returned. Renaming a file whose bytes are still only in the page
/// cache can survive a power loss as an empty or partial `target`, so a
/// failed flush must stop the rename, never be ignored. The sync and the
/// rename are announced to the power-loss harness under `tag`.
pub fn replace_durably(tag: &'static str, temp: &Path, target: &Path) -> io::Result<()> {
    {
        let _synced = crate::core::sync_audit::note(tag, temp);
        sync_file(temp)?;
    }
    #[cfg(any(test, feature = "index_store_failpoints"))]
    crate::core::sync_audit::dir_op(crate::core::sync_audit::DirOp::Rename { from: temp, to: target });
    std::fs::rename(temp, target)?;
    crate::core::wal::sync_parent_dir(target)
}

/// A handle `dir` can be flushed through, or `None` where this platform or
/// volume cannot flush a directory.
pub fn open_dir(dir: &Path) -> io::Result<Option<File>> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        match File::options().read(true).write(true).custom_flags(FILE_FLAG_BACKUP_SEMANTICS).open(dir) {
            Ok(f) => Ok(Some(f)),
            Err(e) if unsupported(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }
    #[cfg(not(windows))]
    {
        File::open(dir).map(Some)
    }
}

/// Flushes a directory handle from [`open_dir`]. `Ok(false)` when the
/// volume refused the flush as unsupported.
pub fn flush_dir(handle: &File) -> io::Result<bool> {
    match handle.sync_all() {
        Ok(()) => Ok(true),
        Err(e) if cfg!(windows) && unsupported(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Flushes the entries of directory `dir`. `Ok(true)` when it did,
/// `Ok(false)` where the platform cannot (see the module docs).
pub fn sync_dir(dir: &Path) -> io::Result<bool> {
    match open_dir(dir)? {
        Some(handle) => flush_dir(&handle),
        None => Ok(false),
    }
}

/// Renames `from` to `to`. On Windows a directory with a file open inside
/// cannot be renamed (access denied, or a sharing violation), and a database
/// just detached still has tasks letting go of its files: the rename is
/// retried there for up to five seconds. Linux renames it at once.
pub fn rename_when_released(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        let mut tries = 0;
        loop {
            match std::fs::rename(from, to) {
                Err(e)
                    if tries < 50
                        && (e.kind() == io::ErrorKind::PermissionDenied || e.raw_os_error() == Some(32)) =>
                {
                    tries += 1;
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                done => return done,
            }
        }
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(from, to)
    }
}

/// The volume serial number and the file index of the file or directory at
/// `path`: who it is on Windows, kept through a rename, never shared by two
/// files on a volume at once. Read through a handle that asks for no access
/// (a directory opens only with `FILE_FLAG_BACKUP_SEMANTICS`).
#[cfg(windows)]
pub fn volume_and_index(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let file = File::options().access_mode(0).custom_flags(FILE_FLAG_BACKUP_SEMANTICS).open(path)?;
    volume_and_index_of(&file)
}

/// [`volume_and_index`] of a file already open: the file that handle reads,
/// whatever its name points at by now.
#[cfg(windows)]
pub fn volume_and_index_of(file: &File) -> io::Result<(u64, u64)> {
    use std::os::windows::io::AsRawHandle;
    #[repr(C)]
    #[allow(non_snake_case)]
    struct ByHandleFileInformation {
        dwFileAttributes: u32,
        ftCreationTime: [u32; 2],
        ftLastAccessTime: [u32; 2],
        ftLastWriteTime: [u32; 2],
        dwVolumeSerialNumber: u32,
        nFileSizeHigh: u32,
        nFileSizeLow: u32,
        nNumberOfLinks: u32,
        nFileIndexHigh: u32,
        nFileIndexLow: u32,
    }
    unsafe extern "system" {
        fn GetFileInformationByHandle(file: *mut std::ffi::c_void, info: *mut ByHandleFileInformation) -> i32;
    }
    // SAFETY: the handle is open for the call and `info` is a plain struct
    // the call fills.
    let mut info: ByHandleFileInformation = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(file.as_raw_handle().cast(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
    Ok((info.dwVolumeSerialNumber as u64, index))
}

/// The errors a volume answers a directory flush with when it does not
/// support one: access denied (the handle cannot be had writable, or the
/// flush is refused) and ERROR_INVALID_FUNCTION.
#[cfg_attr(not(windows), allow(dead_code))]
fn unsupported(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::PermissionDenied
        || e.kind() == io::ErrorKind::Unsupported
        || (cfg!(windows) && e.raw_os_error() == Some(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replace_durably_swaps_in_the_new_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("cfg");
        let temp = dir.path().join("cfg.tmp");
        std::fs::write(&target, b"old").unwrap();
        std::fs::write(&temp, b"new").unwrap();
        replace_durably("storage.pool_config", &temp, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"new");
        assert!(!temp.exists());
    }

    #[test]
    fn replace_durably_stops_before_the_rename_when_the_flush_fails() {
        // A temp file that is not there cannot be flushed: the error comes
        // back and the target keeps what it had, rather than being renamed
        // over by bytes nobody made durable.
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("cfg");
        std::fs::write(&target, b"old").unwrap();
        assert!(replace_durably("storage.pool_config", &dir.path().join("absent.tmp"), &target).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"old");
    }

    #[test]
    fn a_file_and_its_directory_flush_by_path() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f.db");
        std::fs::write(&file, b"bytes").unwrap();
        sync_file(&file).unwrap();
        let flushed = sync_dir(dir.path()).unwrap();
        // Unix always flushes a directory. On Windows the answer is the
        // volume's: printed, so CI shows which model the crash tests ran.
        if cfg!(unix) {
            assert!(flushed);
        }
        println!("directory flush supported here: {flushed}");
    }

    #[test]
    fn a_missing_path_is_an_error_not_a_flush() {
        let dir = tempfile::tempdir().unwrap();
        assert!(sync_file(&dir.path().join("absent")).is_err());
        assert!(sync_dir(&dir.path().join("absent")).is_err());
    }
}

/// New files whose directory sync is shared ([`sharing_entry_syncs`]): per
/// directory, the flag its next sync sets.
type Shared = std::sync::Mutex<Vec<(std::path::PathBuf, std::sync::Arc<std::sync::atomic::AtomicBool>)>>;

tokio::task_local! {
    static SHARED_ENTRIES: Shared;
}

/// Off with `RDB_SHARED_ENTRY_SYNCS=0`: every new file syncs its directory
/// as it is created, as before.
fn sharing_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_SHARED_ENTRY_SYNCS").map_or(true, |v| v != "0"))
}

/// Runs `work`, the files it creates sharing a directory sync.
///
/// A new table is fourteen files and each synced the directory as it was
/// created: fourteen flushes of one directory, where the last alone makes
/// every entry durable (a `CREATE TABLE ... PARTITION OF` made 25, most of
/// its time on a slow disk). Inside `work` a file created through the
/// storage provider does not sync its directory ([`share_entry_sync`]). Its
/// entry is durable at the first of: any sync of that directory this task
/// makes (`wal::sync_parent_dir`), [`sync_shared_entries`], and the end of
/// `work`, which syncs what is left and returns that sync's error when
/// `work` itself succeeded. A durable landing of such a file inside `work`
/// makes its bytes durable and leaves its entry to those
/// ([`left_to_shared_sync`]); one after `work`, or on another task, syncs
/// the directory itself unless the shared sync has.
///
/// Safe where nothing durable names the files before one of those: a
/// table's creation under its intent, a copy before its catalogue step. A
/// record logged for a file whose entry a power cut took is replayed into a
/// file the replay creates.
pub async fn sharing_entry_syncs<T>(work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    if !sharing_enabled() {
        return work.await;
    }
    if SHARED_ENTRIES.try_with(|_| ()).is_ok() {
        // Inside another: its list, and this call's promise all the same.
        let value = work.await?;
        sync_shared_entries()?;
        return Ok(value);
    }
    SHARED_ENTRIES
        .scope(Shared::default(), async {
            let done = work.await;
            let synced = sync_shared_entries();
            match done {
                Ok(value) => synced.map(|()| value),
                Err(e) => Err(e),
            }
        })
        .await
}

/// For a file just created in `dir`: the flag that says its entry is
/// durable, when the caller is inside [`sharing_entry_syncs`] and so skips
/// its own directory sync. `None` outside one.
pub fn share_entry_sync(dir: &Path) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
    SHARED_ENTRIES
        .try_with(|shared| {
            let mut shared = shared.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((_, flag)) = shared.iter().find(|(d, _)| d == dir) {
                return flag.clone();
            }
            let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            shared.push((dir.to_path_buf(), flag.clone()));
            flag
        })
        .ok()
}

/// Whether the entry behind `flag` is still waiting for this task's shared
/// sync: a landing of its file then leaves the directory to that sync,
/// which comes before anything durable names the file.
pub fn left_to_shared_sync(flag: &std::sync::Arc<std::sync::atomic::AtomicBool>) -> bool {
    SHARED_ENTRIES
        .try_with(|shared| {
            shared.lock().unwrap_or_else(|e| e.into_inner()).iter().any(|(_, f)| std::sync::Arc::ptr_eq(f, flag))
        })
        .unwrap_or(false)
}

/// Called around a sync of `dir` by this task: `sync` covers every entry
/// shared so far, whose flags are set once it has returned `Ok`. Files
/// created while it runs wait for the next.
pub fn covering_shared_entries(dir: &Path, sync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    let taken = SHARED_ENTRIES
        .try_with(|shared| {
            let mut shared = shared.lock().unwrap_or_else(|e| e.into_inner());
            shared.iter().position(|(d, _)| d == dir).map(|i| shared.swap_remove(i))
        })
        .ok()
        .flatten();
    match (sync(), taken) {
        (Ok(()), Some((_, flag))) => {
            flag.store(true, std::sync::atomic::Ordering::Release);
            Ok(())
        }
        (Ok(()), None) => Ok(()),
        (Err(e), Some(entry)) => {
            // Not durable: back for the next sync. Files created meanwhile
            // took a flag of their own, which that sync sets as well.
            let _ = SHARED_ENTRIES.try_with(|shared| shared.lock().unwrap_or_else(|e| e.into_inner()).push(entry));
            Err(e)
        }
        (Err(e), None) => Err(e),
    }
}

/// Syncs every directory holding an entry still shared: the point inside
/// [`sharing_entry_syncs`] past which something durable names the files.
/// Nothing outside one.
pub fn sync_shared_entries() -> io::Result<()> {
    loop {
        let next = SHARED_ENTRIES
            .try_with(|shared| shared.lock().unwrap_or_else(|e| e.into_inner()).first().map(|(dir, _)| dir.clone()))
            .ok()
            .flatten();
        let Some(dir) = next else { return Ok(()) };
        // `sync_parent_dir` takes the directory's flags and sets them.
        crate::core::wal::sync_parent_dir(&dir.join("entry"))?;
        // A volume that cannot flush a directory noted nothing and took
        // nothing: its entries are as durable as they get.
        let _ = SHARED_ENTRIES.try_with(|shared| {
            let mut shared = shared.lock().unwrap_or_else(|e| e.into_inner());
            shared.retain(|(d, flag)| {
                if d == &dir {
                    flag.store(true, std::sync::atomic::Ordering::Release);
                }
                d != &dir
            });
        });
    }
}
