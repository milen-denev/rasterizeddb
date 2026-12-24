//! Readers of a file's bytes never see a write into those bytes half done.
//!
//! An in-place write rewrites bytes a reader may be copying at that moment:
//! a pointer record's `xmax` stamped by an UPDATE or DELETE, applied from
//! the log at commit (`wal::Wal::apply_held`) or without one
//! (`LocalStorageProvider::overwrite_with_undo`). The file is read through
//! a shared mapping and `pread`, and neither a `write` into the page cache
//! nor a `memcpy` out of it is atomic: a reader copying while the bytes
//! land can take some old and some new. Measured on the engine's own paths
//! (2026-11-11): a record whose `xmax` alternated between 0 and `0xabcde`
//! read back as `0xbcde` once in about 200 million reads, past the 8 MB the
//! mapping covers. A torn `xmax` names some older transaction, usually
//! committed, so the version reads as deleted: a reader missed the row for
//! that read, and a sweep could judge a live version reclaimable — free its
//! extent, clear its filter fingerprint and drop its index entries.
//!
//! So each file has a sequence count, a seqlock. A writer of bytes already
//! in the file makes it odd for the duration of the write and even after,
//! one writer at a time; a reader takes it before copying or decoding and
//! checks it after, and copies again if a write began or ended meanwhile.
//! Reading costs two loads and no store, so readers never contend with each
//! other; a retry costs only when a write lands during the copy.
//!
//! The count is per file, shared by every handle on it — the providers
//! ([`for_path`]), and the log, which applies through its own handle
//! ([`for_file`]). Keyed by the file's identity (device and inode), not its
//! name: the log knows a file by the path its directory scan found, which is
//! not always the string a provider was opened with (`dir//name`).
//! Appends are not in-place writes: their bytes are past every length a
//! reader has been given until they are published.
//!
//! # Where the file ends
//!
//! An append's bytes go to the file's end, while the offset it reports is the
//! provider's own count of the file's length. An in-place write that runs past
//! the end makes the file longer behind that count, and every later append
//! then named bytes that were not its own. So the file's end, as far as this
//! process knows it, is kept here too ([`InPlaceSeq::write`] takes how far a
//! write reaches): an append whose count is not that end asks the disk before
//! it writes, and one whose count is pays for no system call.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering, fence};
use std::sync::{Arc, Weak};

#[derive(Debug, Default)]
pub struct InPlaceSeq {
    seq: AtomicU64,
    /// One writer at a time: two at once would leave the count even while
    /// both are writing.
    writers: parking_lot::Mutex<()>,
    end: End,
}

/// An end nobody has compared with the disk.
const UNKNOWN: u64 = u64::MAX;

/// Where the file ends, or [`UNKNOWN`]. On a line of its own: every append
/// writes it, and every reader loads the count.
#[derive(Debug)]
#[repr(align(64))]
struct End(AtomicU64);

impl Default for End {
    fn default() -> Self {
        End(AtomicU64::new(UNKNOWN))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    Inode(u64, u64),
    /// Where the identity could not be read: shared only with handles that
    /// name the file the same way.
    Path(String),
}

#[cfg(unix)]
fn key_of(metadata: std::io::Result<std::fs::Metadata>, path: &str) -> Key {
    use std::os::unix::fs::MetadataExt;
    match metadata {
        Ok(m) => Key::Inode(m.dev(), m.ino()),
        Err(e) => {
            log::warn!("in-place reads of {path}: no file identity ({e}); keyed by name");
            Key::Path(path.to_string())
        }
    }
}

#[cfg(not(unix))]
fn key_of(_metadata: std::io::Result<std::fs::Metadata>, path: &str) -> Key {
    Key::Path(
        std::fs::canonicalize(path)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| path.to_string()),
    )
}

static REGISTRY: parking_lot::Mutex<Option<HashMap<Key, Weak<InPlaceSeq>>>> =
    parking_lot::Mutex::new(None);

/// The count of the file at `path`, which exists: for a provider, once it
/// has the file open.
pub fn for_path(path: &str) -> Arc<InPlaceSeq> {
    // A new file may have the identity of a deleted one.
    if !UNACCOUNTED.lock().is_empty() {
        _ = unaccounted(path);
    }
    shared(key_of(std::fs::metadata(path), path))
}

/// Stretches of files, as (start, length), that hold bytes nothing accounts
/// for (`StorageIO::unaccounted`). For the life of the process, not of a
/// handle: an idle partition's file is closed and opened again.
static UNACCOUNTED: parking_lot::Mutex<Vec<(Key, u64, u64)>> = parking_lot::Mutex::new(Vec::new());

/// Notes `len` bytes at `start` of the file at `path` that nothing accounts for.
#[cold]
pub fn note_unaccounted(path: &str, start: u64, len: u64) {
    let key = key_of(std::fs::metadata(path), path);
    UNACCOUNTED.lock().push((key, start, len));
}

/// What [`note_unaccounted`] was told of the file at `path`. What the file no
/// longer reaches is forgotten.
pub fn unaccounted(path: &str) -> Vec<(u64, u64)> {
    let mut noted = UNACCOUNTED.lock();
    if noted.is_empty() {
        return Vec::new();
    }
    let metadata = std::fs::metadata(path);
    let end = metadata.as_ref().map_or(u64::MAX, |m| m.len());
    let key = key_of(metadata, path);
    noted.retain_mut(|(of, start, len)| {
        if *of == key {
            *len = (*len).min(end.saturating_sub(*start));
        }
        *len > 0
    });
    noted.iter().filter(|(of, ..)| *of == key).map(|&(_, start, len)| (start, len)).collect()
}

/// The count of the open file `file` (at `path`, for the fallback).
pub fn for_file(file: &std::fs::File, path: &str) -> Arc<InPlaceSeq> {
    shared(key_of(file.metadata(), path))
}

fn shared(key: Key) -> Arc<InPlaceSeq> {
    let mut registry = REGISTRY.lock();
    let map = registry.get_or_insert_with(HashMap::new);
    if let Some(seq) = map.get(&key).and_then(Weak::upgrade) {
        return seq;
    }
    // Entries of files nobody has open any more, swept as the map doubles.
    if map.len() >= 64 && map.len().is_power_of_two() {
        map.retain(|_, seq| seq.strong_count() > 0);
    }
    let seq = Arc::new(InPlaceSeq::default());
    map.insert(key, Arc::downgrade(&seq));
    seq
}

impl InPlaceSeq {
    /// Runs `write`, an overwrite of bytes already in the file, as one step
    /// to every reader. `end` is how far it reaches (`u64::MAX` when that is
    /// not known): past the file's end, it makes the file longer.
    pub fn write<R>(&self, end: u64, write: impl FnOnce() -> R) -> R {
        let _one = self.writers.lock();
        // Before the bytes: an append that finds the file longer must find
        // this raised.
        if end > self.end.0.load(Ordering::Acquire) {
            self.end.0.fetch_max(end, Ordering::AcqRel);
        }
        self.seq.fetch_add(1, Ordering::Relaxed);
        // The odd count is seen before any byte of the write. The add alone
        // does not say so: its store may pass behind the stores that follow
        // it on ARM, and a reader would then take new bytes under the old
        // count. Pairs with the fence in `read_valid`.
        fence(Ordering::Release);
        let result = write();
        self.seq.fetch_add(1, Ordering::Release);
        result
    }

    /// Whether the file is known to end at `at`.
    #[inline]
    pub fn ends_at(&self, at: u64) -> bool {
        self.end.0.load(Ordering::Acquire) == at
    }

    /// The file's length by `disk`, with no in-place write under way, for an
    /// append that would report `at`; known from here on when it is `at`.
    #[cold]
    pub fn settle(&self, at: u64, disk: impl FnOnce() -> std::io::Result<u64>) -> std::io::Result<u64> {
        let _one = self.writers.lock();
        let len = disk()?;
        if len == at {
            self.end.0.store(at, Ordering::Release);
        }
        Ok(len)
    }

    /// Notes an append written while the file was known to end at `at`, which
    /// makes it `new` bytes long. `false`: an in-place write lengthened the
    /// file meanwhile and the bytes are not at `at`, by `disk`.
    #[inline]
    pub fn appended(&self, at: u64, new: u64, disk: impl FnOnce() -> std::io::Result<u64>) -> bool {
        self.end.0.compare_exchange(at, new, Ordering::AcqRel, Ordering::Acquire).is_ok()
            || self.appended_beside(new, disk)
    }

    #[cold]
    fn appended_beside(&self, new: u64, disk: impl FnOnce() -> std::io::Result<u64>) -> bool {
        let _one = self.writers.lock();
        let placed = disk().is_ok_and(|len| len == new);
        self.end.0.store(if placed { new } else { UNKNOWN }, Ordering::Release);
        placed
    }

    /// Shortens the file to `len` by `cut`, with no in-place write under way.
    pub fn shorten(&self, len: u64, cut: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
        let _one = self.writers.lock();
        let done = cut();
        self.end.0.store(if done.is_ok() { len } else { UNKNOWN }, Ordering::Release);
        done
    }

    /// [`InPlaceSeq::shorten`] back to `at` after an append there failed, or
    /// `Ok(false)` with nothing cut when an in-place write has lengthened the
    /// file since: what is past `at` may then be its bytes.
    pub fn cut_back(&self, at: u64, cut: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<bool> {
        let _one = self.writers.lock();
        let ours = self.ends_at(at);
        let done = if ours { cut() } else { Ok(()) };
        if !ours || done.is_err() {
            self.end.0.store(UNKNOWN, Ordering::Release);
        }
        done.map(|()| ours)
    }

    /// Before a read: the count, once no write is under way.
    #[inline]
    pub fn read_begin(&self) -> u64 {
        let mut spins = 0u32;
        loop {
            let seq = self.seq.load(Ordering::Acquire);
            if seq & 1 == 0 {
                return seq;
            }
            spins += 1;
            if spins < 128 {
                std::hint::spin_loop();
            } else {
                // A writer held up mid-write (a slow device, a preemption).
                std::thread::yield_now();
            }
        }
    }

    /// After a read begun at `begin`: whether no write began or ended since,
    /// so what was read is all from before or all from after each write.
    #[inline]
    pub fn read_valid(&self, begin: u64) -> bool {
        fence(Ordering::Acquire);
        self.seq.load(Ordering::Relaxed) == begin
    }

    /// `read`, repeated until no write overlapped it.
    #[inline]
    pub fn read<R>(&self, mut read: impl FnMut() -> R) -> R {
        loop {
            let begin = self.read_begin();
            let result = read();
            if self.read_valid(begin) {
                return result;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The log and a provider name one file differently (`dir//name`,
    /// `dir/name`) and open their own handles; they share one count.
    ///
    /// Mutation: keying by the path string fails the first assert.
    #[test]
    fn handles_on_one_file_share_its_count_however_it_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let plain = format!("{}/a", dir.path().display());
        let doubled = format!("{}//a", dir.path().display());
        std::fs::write(&plain, b"x").unwrap();
        std::fs::write(format!("{}/c", dir.path().display()), b"x").unwrap();
        let a = for_path(&doubled);
        let b = for_file(&std::fs::File::open(&plain).unwrap(), &plain);
        let c = for_path(&format!("{}/c", dir.path().display()));
        assert!(Arc::ptr_eq(&a, &b), "two names of one file got two counts");
        assert!(!Arc::ptr_eq(&a, &c));
    }

    /// Noted bytes stay noted while nobody has the file open, for as long as
    /// the file reaches them; another file has none.
    ///
    /// Mutation: `for_path` not looking leaves the last file with bytes it
    /// never had.
    #[test]
    fn unaccounted_bytes_are_noted_until_they_are_cut_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| format!("{}/{name}", dir.path().display());
        let resize = |name: &str, len: u64| {
            let file = std::fs::OpenOptions::new().write(true).create(true).truncate(false).open(path(name));
            file.unwrap().set_len(len).unwrap();
        };
        resize("a", 300);
        resize("b", 300);
        drop(for_path(&path("a")));
        note_unaccounted(&path("a"), 100, 50);
        note_unaccounted(&path("a"), 200, 50);
        drop(for_path(&path("a")));
        assert_eq!(unaccounted(&path("a")), [(100, 50), (200, 50)]);
        assert!(unaccounted(&path("b")).is_empty());
        resize("a", 120);
        assert_eq!(unaccounted(&path("a")), [(100, 20)]);
        // As a new file under the same identity: opened empty, then filled.
        resize("a", 0);
        drop(for_path(&path("a")));
        resize("a", 300);
        assert!(unaccounted(&path("a")).is_empty());
    }

    /// A read overlapping a write is done again; one before or after it
    /// is not.
    #[test]
    fn a_read_overlapping_a_write_is_repeated() {
        let seq = InPlaceSeq::default();
        let begin = seq.read_begin();
        assert!(seq.read_valid(begin));
        seq.write(0, || ());
        assert!(!seq.read_valid(begin), "a read across a whole write was taken as valid");
        let mut tries = 0;
        let value = seq.read(|| {
            tries += 1;
            if tries == 1 {
                // A write lands during the first attempt.
                seq.seq.fetch_add(2, Ordering::AcqRel);
            }
            tries
        });
        assert_eq!(value, 2, "the read overlapped by a write was not repeated");
    }

    /// The end is asked of the disk until it is known, then kept by the
    /// writes themselves; one that lengthens the file puts it in doubt for
    /// whoever counts on the old end.
    ///
    /// Mutation: `write` not raising the end fails the fourth assert.
    #[test]
    fn the_end_of_the_file_follows_its_writes() {
        let seq = InPlaceSeq::default();
        assert!(!seq.ends_at(0), "an end nobody asked for was taken as known");
        assert_eq!(seq.settle(100, || Ok(100)).unwrap(), 100);
        assert!(seq.appended(100, 150, || panic!("a known end was asked of the disk")));
        seq.write(120, || ());
        assert!(seq.ends_at(150), "a write inside the file moved its end");
        seq.write(200, || ());
        assert!(!seq.ends_at(150) && seq.ends_at(200));
        // The file is longer than the append counted on: still in doubt.
        assert_eq!(seq.settle(150, || Ok(200)).unwrap(), 200);
        assert!(!seq.ends_at(150));
        seq.shorten(50, || Ok(())).unwrap();
        assert!(seq.ends_at(50));
        assert!(seq.shorten(10, || Err(std::io::Error::other("no"))).is_err());
        assert!(!seq.ends_at(50) && !seq.ends_at(10), "a cut that failed left a known end");
    }

    /// A write that lengthens the file between an append's look at the end
    /// and its bytes is found after them, and a failed append's cut leaves
    /// that write's bytes alone.
    #[test]
    fn an_append_overtaken_by_a_longer_write_is_found() {
        let seq = InPlaceSeq::default();
        seq.settle(100, || Ok(100)).unwrap();
        seq.write(130, || ());
        assert!(!seq.appended(100, 110, || Ok(140)), "bytes at 130 were reported at 100");
        assert!(!seq.ends_at(140));

        seq.settle(140, || Ok(140)).unwrap();
        assert!(seq.cut_back(140, || Ok(())).unwrap());
        seq.write(160, || ());
        assert!(!seq.cut_back(140, || panic!("another write's bytes were cut off")).unwrap());
    }
}
