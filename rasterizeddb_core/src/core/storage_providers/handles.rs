//! The open files behind table files, and the budget that closes idle ones.
//!
//! # What a table file holds open
//!
//! One handle for reads, in-place writes and the mapping, one for appends.
//! It used to be six: a handle each for appends, writes and reads, the one the
//! mapping was made from (a mapping keeps its file open after the handle is
//! closed), and two on the `.tmp` staging file, which most files never use.
//! A server with 441 small databases held half a million open files, the
//! whole machine's limit (`fs.file-max`), and every program on it failed.
//!
//! # The budget
//!
//! Every handle here is counted process-wide ([`open_files`]). Past
//! [`limit`], the files not used lately are closed, mapping included
//! ([`make_room`]), and opened again by their next use. No statement waits or
//! fails for the budget: files in use stay open, whatever their number.
//!
//! # Opening a file again
//!
//! A handle outlives its file's name: a statement still running over a table
//! that was dropped writes to a file nobody can reach. Opened again by name,
//! the same write would land in a table since created under it. So a [`Slot`]
//! remembers which file it was made for ([`FileId`]) and answers `NotFound`
//! for any other. Where the file system gives no such identity (and on
//! Windows, which has no limit to stay under), a file is never closed early.

use std::fs::{File, OpenOptions};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};
use rclite::Arc as RcArc;

/// Which file a path named: device, inode and creation time. The time tells
/// apart two files that had one inode in turn (ext4 reuses a freed inode at
/// once).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct FileId {
    dev: u64,
    ino: u64,
    created: std::time::SystemTime,
}

impl FileId {
    pub(super) fn of(meta: &std::fs::Metadata) -> Option<FileId> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Some(FileId { dev: meta.dev(), ino: meta.ino(), created: meta.created().ok()? })
        }
        #[cfg(not(unix))]
        {
            let _ = meta;
            None
        }
    }
}

/// Handles open now.
static OPEN: AtomicU64 = AtomicU64::new(0);
/// Files closed for the budget since the process started.
static CLOSED: AtomicU64 = AtomicU64::new(0);

/// An open file, counted while it is open.
pub(super) struct OpenFile(File);

impl OpenFile {
    fn new(file: File) -> RcArc<OpenFile> {
        OPEN.fetch_add(1, Ordering::Relaxed);
        RcArc::new(OpenFile(file))
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        OPEN.fetch_sub(1, Ordering::Relaxed);
    }
}

impl std::ops::Deref for OpenFile {
    type Target = File;
    #[inline]
    fn deref(&self) -> &File {
        &self.0
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Append,
    ReadWrite,
    #[cfg(not(unix))]
    Read,
}

fn open_as(path: &str, mode: Mode) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    match mode {
        Mode::Append => options.append(true),
        Mode::ReadWrite => options.write(true),
        #[cfg(not(unix))]
        Mode::Read => &mut options,
    };
    retrying(|| options.open(path))
}

/// Whether an open failed for want of handles: this process's limit or the
/// machine's.
pub fn out_of_handles(e: &io::Error) -> bool {
    use crate::core::partition::files::{EMFILE, ENFILE};
    matches!(e.raw_os_error(), Some(EMFILE | ENFILE))
}

/// Whether the text of an error says what [`out_of_handles`] asks of it.
pub(crate) fn says_none_left(text: &str) -> bool {
    use crate::core::partition::files::{EMFILE, ENFILE};
    text.contains("insufficient resources: ")
        || [EMFILE, ENFILE].iter().any(|code| text.contains(&format!("(os error {code})")))
}

/// Runs `open`, and once more after closing idle files if it found no handle
/// left.
pub(crate) fn retrying<T>(open: impl Fn() -> io::Result<T>) -> io::Result<T> {
    match open() {
        Err(e) if out_of_handles(&e) => {
            let held = open_files();
            if close_idle(held - held / 4, true) == 0 {
                return Err(e);
            }
            open()
        }
        done => done,
    }
}

/// Refuses, before anything is written, a statement that is about to open
/// about `n` files when the process or the machine has no handles left for
/// them: found part-way, it left the connection closed and half a table.
/// Asked by opening that many, as nothing else says what the machine has
/// left; a few microseconds beside the syncs of the files that follow.
pub(crate) fn require(n: usize) -> io::Result<()> {
    #[cfg(unix)]
    {
        make_room();
        let mut held = Vec::with_capacity(n);
        for _ in 0..n {
            match retrying(|| File::open("/dev/null")) {
                Ok(file) => held.push(file),
                Err(e) if out_of_handles(&e) => {
                    return Err(io::Error::other(format!("insufficient resources: no file handles left: {e}")));
                }
                // No such device here: nothing is known, nothing refused.
                Err(_) => break,
            }
        }
    }
    let _ = n;
    Ok(())
}

/// Handles a new table opens while it is made, and a new database.
pub(crate) const FOR_A_TABLE: usize = 32;
pub(crate) const FOR_A_DATABASE: usize = 128;

/// One handle on one file, opened when first asked for and after each close.
pub(super) struct Slot {
    path: String,
    mode: Mode,
    id: Option<FileId>,
    file: RwLock<Option<RcArc<OpenFile>>>,
}

impl Slot {
    /// The handle, opened if it is closed. `NotFound` when the file has gone,
    /// also when another has taken its name.
    #[inline]
    pub(super) fn get(&self) -> io::Result<RcArc<OpenFile>> {
        if let Some(file) = &*self.file.read() {
            return Ok(file.clone());
        }
        self.reopen()
    }

    #[cold]
    fn reopen(&self) -> io::Result<RcArc<OpenFile>> {
        // Before the lock: this may close other files, and come round to
        // this one.
        make_room();
        let file = open_as(&self.path, self.mode)?;
        if self.id.is_none() || FileId::of(&file.metadata()?) != self.id {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} is no longer the file that was open", self.path),
            ));
        }
        let mut slot = self.file.write();
        // Another thread's, if it opened one meanwhile.
        Ok(slot.get_or_insert_with(|| OpenFile::new(file)).clone())
    }

    /// Lets go of the handle; whoever is using it keeps it until done.
    pub(super) fn close(&self) {
        if self.id.is_some() {
            drop(self.file.write().take());
        }
    }

    #[cfg(test)]
    pub(super) fn is_open(&self) -> bool {
        self.file.read().is_some()
    }
}

/// The handles on one table file, shared by every clone of its provider.
pub(super) struct Files {
    pub(super) append: Slot,
    /// In-place writes and, where a positional read leaves the cursor alone,
    /// reads and the mapping.
    pub(super) main: Slot,
    /// Windows moves a handle's cursor on a positional read, which would send
    /// a concurrent `seek` + `write` elsewhere: reads have their own there.
    #[cfg(not(unix))]
    read: Slot,
    /// The `.tmp` staging file, open only while it holds bytes.
    pub(super) temp: Slot,
}

impl Files {
    /// Opens `path`, which must exist, as must its staging file `temp`. The
    /// file's length comes with it.
    pub(super) fn open(path: &str, temp: &str) -> io::Result<(Files, u64)> {
        make_room();
        let main = open_as(path, Mode::ReadWrite)?;
        let meta = main.metadata()?;
        let id = FileId::of(&meta);
        let append = open_as(path, Mode::Append)?;
        let temp_id = FileId::of(&std::fs::metadata(temp)?);
        let slot = |path: &str, mode, id, file: Option<File>| Slot {
            path: path.to_string(),
            mode,
            id,
            file: RwLock::new(file.map(OpenFile::new)),
        };
        let files = Files {
            append: slot(path, Mode::Append, id, Some(append)),
            main: slot(path, Mode::ReadWrite, id, Some(main)),
            #[cfg(not(unix))]
            read: slot(path, Mode::Read, None, Some(open_as(path, Mode::Read)?)),
            temp: slot(
                temp,
                Mode::ReadWrite,
                temp_id,
                // With no identity to check it by, it is opened here and kept.
                if temp_id.is_none() { Some(open_as(temp, Mode::ReadWrite)?) } else { None },
            ),
        };
        Ok((files, meta.len()))
    }

    /// The handle reads and the mapping go through.
    #[inline]
    pub(super) fn read(&self) -> io::Result<RcArc<OpenFile>> {
        #[cfg(unix)]
        return self.main.get();
        #[cfg(not(unix))]
        return self.read.get();
    }

    /// The staging file, or `None` when it has gone with its table: what is
    /// staged then stays in memory, as nothing could read it back.
    pub(super) fn staging(&self) -> io::Result<Option<RcArc<OpenFile>>> {
        match self.temp.get() {
            Ok(file) => Ok(Some(file)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub(super) fn close_main(&self) {
        self.append.close();
        self.main.close();
    }

    fn closable(&self) -> bool {
        self.main.id.is_some()
    }

    fn is_open(&self) -> bool {
        self.main.file.read().is_some() || self.append.file.read().is_some()
    }
}

/// A provider's part in the budget: what it holds open, and whether it was
/// used since the last look.
pub(super) trait Held: Send + Sync {
    fn files(&self) -> &Files;
    /// Set by each use, cleared by [`close_idle`] as it passes.
    fn used(&self) -> &AtomicBool;
    /// Closes the file and drops the mapping, which would keep it open.
    /// `false` if the mapping is being made at this moment.
    fn let_go(&self) -> bool;
}

static HELD: Mutex<Vec<Weak<dyn Held>>> = Mutex::new(Vec::new());
/// One thread closes at a time; the others open without waiting for it.
static CLOSING: Mutex<()> = Mutex::new(());

pub(super) fn register(held: &Arc<dyn Held>) {
    if !held.files().closable() {
        return;
    }
    let mut all = HELD.lock();
    // Those that are gone, before the list grows: amortised over the pushes.
    if all.len() == all.capacity() {
        all.retain(|weak| weak.strong_count() > 0);
    }
    all.push(Arc::downgrade(held));
}

/// `SET CONFIG storage.max_open_files`; 0: derived.
static CONFIGURED: AtomicU64 = AtomicU64::new(0);

/// Sets the budget; one below what is open closes idle files now. Waiting for
/// the next file to be opened, a server whose tables were all open already
/// never closed one.
pub fn set_max_open_files(n: u64) {
    CONFIGURED.store(n, Ordering::Relaxed);
    make_room();
}

/// Table-file handles open now, in this process.
pub fn open_files() -> u64 {
    OPEN.load(Ordering::Relaxed)
}

/// Idle files closed for the budget since the process started.
pub fn files_closed() -> u64 {
    CLOSED.load(Ordering::Relaxed)
}

/// Kept for everything that is not a table file: connections, logs, spills.
const RESERVE: u64 = 2048;
const LEAST: u64 = 256;

/// The handles table files may hold before idle ones are closed: what was
/// configured, else three quarters of this process's limit less a reserve,
/// and at most a quarter of what the whole machine allows, which this
/// process shares with every other.
pub fn limit() -> u64 {
    match CONFIGURED.load(Ordering::Relaxed) {
        0 => *DERIVED.get_or_init(|| derive(process_limit(), machine_limit())),
        n => n.max(LEAST),
    }
}

static DERIVED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

fn derive(process: Option<u64>, machine: Option<u64>) -> u64 {
    let own = process.map_or(u64::MAX, |n| (n / 4 * 3).saturating_sub(RESERVE));
    let share = machine.map_or(u64::MAX, |n| n / 4);
    own.min(share).max(LEAST)
}

/// The hard limit: a server raises its soft one toward it as it needs to.
fn process_limit() -> Option<u64> {
    crate::core::partition::budget::hard_descriptor_limit()
}

fn machine_limit() -> Option<u64> {
    std::fs::read_to_string("/proc/sys/fs/file-max").ok()?.trim().parse().ok()
}

/// Closes idle files when the budget is full, down to nine tenths of it, so
/// that a run of opens pays for one pass in many.
fn make_room() {
    let limit = limit();
    if open_files() >= limit {
        close_idle(limit - limit / 10, false);
    }
}

/// Closes files until at most `down_to` handles are open, those not used
/// since the last pass first; how many files it closed. While another thread
/// is at it, `wait`s for its turn or leaves it to that one.
fn close_idle(down_to: u64, wait: bool) -> usize {
    let _one = match CLOSING.try_lock() {
        Some(one) => one,
        None if wait => CLOSING.lock(),
        None => return 0,
    };
    let all: Vec<Weak<dyn Held>> = {
        let mut held = HELD.lock();
        held.retain(|weak| weak.strong_count() > 0);
        held.clone()
    };
    let mut closed = 0;
    // The second pass takes what the first found in use and nobody has
    // touched since; the third, any. A handle in the middle of a read or a
    // write is kept by whoever has it.
    for pass in 0..3 {
        for weak in &all {
            if open_files() <= down_to {
                CLOSED.fetch_add(closed as u64, Ordering::Relaxed);
                return closed;
            }
            let Some(held) = weak.upgrade() else { continue };
            if held.used().swap(false, Ordering::Relaxed) && pass < 2 {
                continue;
            }
            if held.files().is_open() && held.let_go() {
                closed += 1;
            }
        }
    }
    CLOSED.fetch_add(closed as u64, Ordering::Relaxed);
    closed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_budget_is_a_share_of_both_limits() {
        // The machine of the outage: both limits the same.
        assert_eq!(derive(Some(524_288), Some(524_288)), 131_072);
        // A machine with no limit worth the name.
        assert_eq!(derive(Some(524_288), Some(i64::MAX as u64)), 524_288 / 4 * 3 - RESERVE);
        assert_eq!(derive(Some(1024), Some(524_288)), LEAST);
        assert_eq!(derive(None, None), u64::MAX);
    }

    #[cfg(unix)]
    #[test]
    fn a_file_is_opened_again_only_if_it_is_the_same_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.db").to_string_lossy().to_string();
        let temp = format!("{path}.tmp");
        std::fs::write(&path, b"first").unwrap();
        std::fs::write(&temp, b"").unwrap();
        let (files, len) = Files::open(&path, &temp).unwrap();
        assert_eq!(len, 5);
        if !files.closable() {
            return; // no creation times on this file system
        }
        assert!(!files.temp.is_open(), "the staging file is opened when it is used");
        files.close_main();
        assert!(!files.main.is_open() && !files.append.is_open());
        assert_eq!(files.main.get().unwrap().metadata().unwrap().len(), 5);
        assert!(files.append.get().is_ok());

        files.close_main();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(files.main.get().err().unwrap().kind(), io::ErrorKind::NotFound);
        std::fs::write(&path, b"another table").unwrap();
        assert_eq!(files.append.get().err().unwrap().kind(), io::ErrorKind::NotFound);
        std::fs::remove_file(&temp).unwrap();
        assert!(files.staging().unwrap().is_none());
    }
}
