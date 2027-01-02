//! Write-ahead log.
//!
//! # Why
//!
//! Without a log, every durable write has to reach stable storage on its own: an
//! INSERT appends row bytes to one file and a pointer record to another, so it
//! pays two device flushes, and a crash between them leaves the row half-written
//! with no way to tell.
//!
//! The log turns that into one sequential append plus one flush of a single
//! file. Because a flush persists everything written before it, concurrent
//! writers share it. Data files then need no flush on the write path at all;
//! they are made durable in bulk at a checkpoint.
//!
//! # What it guarantees
//!
//! **Durability** — a write that has been committed is on stable storage.
//!
//! **Atomicity** — records carry a transaction id, and replay applies a record
//! only if some record for the same transaction carried the commit flag. A crash
//! partway through a multi-file write therefore leaves *none* of it applied
//! rather than half. This is what lets an INSERT (row bytes + pointer record) or
//! an in-place UPDATE be all-or-nothing.
//!
//! It does **not** provide isolation: readers can still observe a committed
//! write while a later transaction is in flight.
//!
//! # What is logged
//!
//! Physical redo records: "these bytes belong at this offset in this file".
//! Replaying one is idempotent, so recovery can be re-run and it does not matter
//! whether the data file already received the write before the crash. Ordering
//! between the data write and the log write is therefore irrelevant to
//! correctness; what matters is that the log record is durable before the write
//! is acknowledged.
//!
//! # Record layout
//!
//! ```text
//! magic u32 | version u8 | flags u8 | _pad u16 | txn u64
//!           | file_id u64 | offset u64 | len u32 | crc u32 | payload[len]
//! ```
//!
//! The CRC covers the header up to (not including) the CRC field, plus the
//! payload. A crash leaves a partially written record at the tail; recovery
//! stops at the first record that is short, mis-magicked, of an unknown version,
//! or fails its CRC, and treats everything before it as the durable prefix.
//!
//! `file_id` is derived from the file's *name within the database directory*,
//! never its absolute path, so a database directory can be moved or restored
//! under a different mount point and its log still replays.
//!
//! # Padding
//!
//! The file is longer than its records. A record that would grow the file is
//! preceded by a chunk of zeros past the end ([`crate::WAL_PREALLOC_BYTES`],
//! 1 MiB), and it and the records after it are written over those zeros. A
//! sync of a file that grew also commits the filesystem's journal for the new
//! length, and on ext4 that doubles it: 4.7-4.9 ms against 2.2-2.4 ms for one
//! small record, measured 2026-11-19, and 135-148 single-row `INSERT`s a
//! second against 289-353 through the whole engine.
//!
//! Nothing in the format changed for it. Replay already stopped at the first
//! thing that is not a record, and zeros are not one. What changed is every
//! place that took the end of the file for the end of the log:
//!
//! - the append point of a reopened log is the end of its records, found by
//!   reading them ([`log_extent`]), and a log recovery keeps is resumed at
//!   the end of the records recovery itself read;
//! - a tail of nothing but zeros is not a torn tail
//!   ([`RecoveryStats::truncated_tail`]). Any other byte past the records
//!   still is, and that log is discarded once replayed, as before. That
//!   matters more than it did: records now overwrite, so a power cut can
//!   keep a later page and lose an earlier one, leaving a whole record past
//!   a gap. Nothing may be appended into such a gap, or the stray record
//!   could follow the new one exactly and be replayed after it;
//! - a discarded log is cut to nothing, padding included, in the one change
//!   of length it always was; the next record pads again.
//!
//! A build from before the padding opens such a log safely. It appends at the
//! end of the file, which only matters if it keeps the log; its recovery sees
//! the zeros as a torn tail and discards the log once replayed.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use branches::{likely, unlikely};
use parking_lot::Mutex;

use super::storage_providers::CRC;

/// `"RDWL"`, so a stale or foreign file is rejected rather than replayed.
const RECORD_MAGIC: u32 = 0x5244_574C;

/// Bumped whenever the record layout changes. Recovery refuses versions it does
/// not understand instead of misreading them as data.
const FORMAT_VERSION: u8 = 1;

/// This record completes its transaction; everything logged under the same txn
/// id becomes eligible for replay.
const FLAG_COMMIT: u8 = 1 << 0;

/// Once its transaction commits, every record for this `file_id` logged before
/// it is void: the file it described was deleted. See [`Wal::forget_files`].
///
/// A flag rather than a version bump. A build that predates it reads the
/// record as a zero-length write and applies nothing, so its replay is the
/// one it always did rather than a refusal to open the log at all.
const FLAG_FORGET: u8 = 1 << 1;

/// Once its transaction commits, the file `file_id` is cut to `offset` bytes.
///
/// A truncation used to have no record (compaction's tail, a move's emptied
/// leftover), so a replay over a copy taken before it left the file at its
/// old length, and one taken after it, with records from before the cut,
/// grew it back. Carried by the log, replay shortens the file at the place
/// in log order the primary did. A build that predates it reads the record
/// as a zero-length write and applies nothing, as it always did.
const FLAG_TRUNCATE: u8 = 1 << 2;

/// A generation fence: the database's files changed here in a way the log
/// does not describe, or the database started afresh. The payload is the
/// new generation's id and `offset` its kind ([`FenceKind`]). See
/// [`plan_generations`]. A build that predates it reads a zero-length write
/// to file id 0, which names no file.
const FLAG_FENCE: u8 = 1 << 3;

/// A commit time: `txn` carries the Unix time in microseconds and `offset`
/// the commit sequence of the marker it is framed with, which follows it.
/// Written when a commit's millisecond differs from the last one stamped,
/// so every commit's time is known to the millisecond: that of the last
/// stamp at or before its sequence. What lets `RESTORE … AT TIME` stop at
/// the last commit at or before the instant (`Wal::recover_span_until`).
///
/// A build that predates it reads a zero-length write to file id 0, which
/// names no file, under a transaction that never commits, and applies
/// nothing, as with [`FLAG_FENCE`].
const FLAG_TIME: u8 = 1 << 4;

/// Whether commits are stamped with their time ([`FLAG_TIME`];
/// `--wal-commit-time`, default on). Off, `AT TIME` is resolved to the
/// archive's bundles, as before the stamps.
static COMMIT_TIMES: AtomicBool = AtomicBool::new(true);

/// `--wal-commit-time on|off`.
pub fn set_commit_times(on: bool) {
    COMMIT_TIMES.store(on, Ordering::Relaxed);
}

/// Whether commits are being stamped with their time.
pub fn commit_times() -> bool {
    #[cfg(test)]
    if !test_hooks::STAMP_COMMITS.with(|s| s.get()) {
        return false;
    }
    COMMIT_TIMES.load(Ordering::Relaxed)
}

/// Where `RESTORE … AT TIME` stops a replay: no commit stamped after
/// `micros` (Unix microseconds) is applied, except at or below `floor`, the
/// commit sequence the restored copy needs to be consistent at all (its
/// snapshot's window end), which is replayed whatever its time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeCut {
    pub micros: u64,
    pub floor: u64,
}

/// The Unix time in microseconds.
fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

/// What a [`FLAG_FENCE`] says about the records before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceKind {
    /// The database starts empty here (`CREATE DATABASE`, also over the name
    /// of one dropped before): everything it holds from here on is logged, so
    /// a replay crosses it by emptying the directory.
    Created,
    /// The directory's files changed without a log record (a branch swapped
    /// in, an import's unlogged load, a table moved off the log, a directory
    /// adopted): no replay of the records before it can reach what is there
    /// after it. Only a snapshot taken since can.
    Replaced,
}

impl FenceKind {
    fn code(self) -> u64 {
        match self {
            FenceKind::Created => 1,
            FenceKind::Replaced => 2,
        }
    }

    fn from_code(code: u64) -> Self {
        // Anything unknown is the kind that cannot be crossed.
        if code == 1 { FenceKind::Created } else { FenceKind::Replaced }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            FenceKind::Created => "created",
            FenceKind::Replaced => "replaced",
        }
    }
}

/// magic + version + flags + pad + txn + file_id + offset + len + crc
const HEADER_LEN: usize = 4 + 1 + 1 + 2 + 8 + 8 + 8 + 4 + 4;
/// Bytes of the header covered by the CRC (everything before the CRC field).
const HEADER_CRC_LEN: usize = HEADER_LEN - 4;

/// The mark that carries `wal_path`'s commit sequence across a truncation.
fn lsn_mark_path(wal_path: &Path) -> PathBuf {
    mark_path(wal_path, LSN_MARK_SUFFIX)
}

/// The mark that carries `wal_path`'s next transaction id across a
/// truncation.
fn txn_mark_path(wal_path: &Path) -> PathBuf {
    mark_path(wal_path, TXN_MARK_SUFFIX)
}

fn mark_path(wal_path: &Path, suffix: &str) -> PathBuf {
    let mut name = wal_path.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    wal_path.with_file_name(name)
}

/// The sequence the last truncation recorded, or 0 when there is no usable
/// mark.
///
/// Unreadable is treated as absent rather than fatal: the log itself still
/// carries every sequence it has not checkpointed away, and refusing to open a
/// database over a stray file would be the worse failure.
fn read_lsn_mark(wal_path: &Path) -> u64 {
    read_mark(&lsn_mark_path(wal_path), "commit sequence")
}

/// The first transaction id the last truncation left unissued, or 0 when
/// there is no usable mark (as [`read_lsn_mark`]).
fn read_txn_mark(wal_path: &Path) -> u64 {
    read_mark(&txn_mark_path(wal_path), "transaction id")
}

fn read_mark(path: &Path, what: &str) -> u64 {
    match std::fs::read_to_string(path) {
        Ok(text) => match text.trim().parse::<u64>() {
            Ok(lsn) => lsn,
            Err(_) => {
                log::warn!(
                    "{} does not hold a {}; the log's own records will have to supply it",
                    path.display(),
                    what
                );
                0
            }
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
        Err(e) => {
            log::warn!("Could not read {}: {}", path.display(), e);
            0
        }
    }
}

/// Records `lsn` as the floor a later open resumes from.
///
/// Written to a temporary name and renamed, because an in-place rewrite that
/// tore across a crash could leave a *lower* number than the one already
/// issued — which is the one outcome this file exists to prevent.
fn write_lsn_mark(wal_path: &Path, lsn: u64) -> io::Result<()> {
    write_mark(&lsn_mark_path(wal_path), "lsn.partial", "wal.lsn_mark", lsn)
}

/// Records `txn` as the floor of the ids a later open hands out, as
/// [`write_lsn_mark`] does the commit sequence.
fn write_txn_mark(wal_path: &Path, txn: u64) -> io::Result<()> {
    write_mark(&txn_mark_path(wal_path), "txn.partial", "wal.txn_mark", txn)
}

fn write_mark(path: &Path, partial: &str, audit: &'static str, value: u64) -> io::Result<()> {
    let temp = path.with_extension(partial);
    {
        let mut file = File::create(&temp)?;
        file.write_all(value.to_string().as_bytes())?;
        let _synced = crate::core::sync_audit::note(audit, path);
        file.sync_all()?;
    }
    std::fs::rename(&temp, path)?;
    sync_parent_dir(path)
}

/// Refuses absurd record lengths before allocating for them, so a corrupt header
/// cannot make recovery try to reserve gigabytes.
///
/// A write longer than this is logged as several records of its transaction
/// ([`record_payloads`]), so it bounds a record and not a row.
const MAX_RECORD_PAYLOAD: usize = 256 * 1024 * 1024;

/// The payloads a write of `bytes` at `offset` is logged as, each with its
/// place: itself, unless it is longer than one record may be. All are records
/// of one transaction, so a replay applies all of them or none.
#[inline]
fn record_payloads(offset: u64, bytes: &[u8]) -> impl Iterator<Item = (u64, &[u8])> {
    #[cfg(test)]
    let max = test_hooks::RECORD_PAYLOAD.with(|n| n.get()).unwrap_or(MAX_RECORD_PAYLOAD);
    #[cfg(not(test))]
    let max = MAX_RECORD_PAYLOAD;
    // An empty write is a record too, which `chunks` would leave out.
    let (first, rest) = bytes.split_at(bytes.len().min(max));
    let after = offset + first.len() as u64;
    std::iter::once((offset, first))
        .chain(rest.chunks(max).enumerate().map(move |(i, part)| (after + (i * max) as u64, part)))
}

/// One process-wide order for writers coming to be and for fences being taken:
/// see [`Incarnation`].
static INCARNATIONS: AtomicU64 = AtomicU64::new(1);

/// When a file's writer came to be, in the one order [`Wal::forget_files`]
/// fences are taken in. A writer born before a fence of its file id writes to
/// the deleted file, and the log refuses its records (see [`Wal::log_from`]):
/// a record logged after the barrier is not voided by it, and the next open
/// would write it into whatever file took the name since.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Incarnation(u64);

impl Incarnation {
    /// Exempt from every fence: for callers that are no file's writer.
    pub const UNFENCED: Incarnation = Incarnation(u64::MAX);

    pub fn new() -> Incarnation {
        Incarnation(INCARNATIONS.fetch_add(1, Ordering::AcqRel))
    }
}

impl Default for Incarnation {
    fn default() -> Self {
        Self::new()
    }
}

/// Name of the log inside a database directory.
pub const DEFAULT_WAL_NAME: &str = "rasterized.wal";

/// Extension of a cut log segment waiting in the staging directory.
pub const SEGMENT_SUFFIX: &str = ".wseg";

/// Suffix of the file that carries the commit sequence across a truncation.
///
/// A checkpoint discards the log once its records are in the data files, so a
/// cleanly stopped server leaves nothing to recover the sequence from and the
/// counter would restart at zero. That is not merely untidy: the sequence is
/// the point-in-time token a backup records on every snapshot and every
/// archived bundle, and one that repeats itself makes a bundle from an earlier
/// run compare as newer than a snapshot taken after it. This file is the
/// floor, and the records still in the log are anything above it.
pub const LSN_MARK_SUFFIX: &str = ".lsn";

/// Suffix of the file that carries the next transaction id across a
/// truncation, as [`LSN_MARK_SUFFIX`] carries the commit sequence.
///
/// Ids started again at 1 on every restart after a clean checkpoint, and an
/// archive joins the logs of several runs end to end. Replay matches a commit
/// marker to its records by id alone, so a marker of one run committed the
/// records, and the barriers, of another run's transaction of that id. A
/// separate file rather than a second number in the commit-sequence mark: a
/// build that predates it reads that mark as one number, and would lose the
/// sequence over the extra field.
pub const TXN_MARK_SUFFIX: &str = ".txn";

/// Extension a segment carries while it is still being copied. Renamed to
/// [`SEGMENT_SUFFIX`] once complete, so the archiver never uploads a half file.
pub const SEGMENT_PARTIAL_SUFFIX: &str = ".wseg.partial";

/// Identifies a data file within its database directory.
///
/// Derived from the file name alone, so the id survives the directory being
/// moved. Renaming a *table* would change it — the engine has no table rename,
/// and if one is added it must rewrite or checkpoint the log first.
///
/// Two names can still share an id. [`Wal::register_file`] refuses the second
/// one rather than let a replay write one file's records into the other.
pub fn file_id_for_name(name: &str) -> u64 {
    // A real 64-bit FNV-1a collision cannot be found by search, so the tests
    // that need one name it.
    #[cfg(test)]
    if let Some(id) = test_hooks::FORCED_FILE_IDS.with(|m| m.borrow().get(name).copied()) {
        return id;
    }
    // 64-bit FNV-1a: wider than the CRC32 used for provider hashes, so ids do
    // not start colliding once a database has many files.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    h
}

/// Forces a directory entry to stable storage.
///
/// Creating a file writes a directory entry, and that entry is only durable once
/// the *directory* is flushed. Without this a crash can lose the log file
/// itself — leaving nothing to replay, which defeats the whole mechanism.
/// Starts writeback of `len` bytes at `offset` of `file` without waiting
/// for it (`sync_file_range(SYNC_FILE_RANGE_WRITE)` on Linux, nothing
/// elsewhere): an index snapshot's capture calls it as it writes, so the
/// fdatasync after has little left (docs/persistent-indexes.md §3 step 5,
/// P12). Durability is the fdatasync's; this only spreads the I/O, so its
/// result is ignored.
pub fn start_writeback(file: &File, offset: u64, len: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: a plain syscall on a descriptor the caller owns; it
        // reads nothing from this process's memory.
        unsafe {
            libc::sync_file_range(
                file.as_raw_fd(),
                offset as libc::off64_t,
                len as libc::off64_t,
                libc::SYNC_FILE_RANGE_WRITE,
            );
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, offset, len);
}

pub fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    if parent.as_os_str().is_empty() {
        return Ok(());
    }
    // Noted only once there is a handle to flush through: where the volume
    // cannot flush a directory (see `sync_path`), nothing is flushed, and the
    // power-loss harness must not take the entries as durable.
    if let Some(dir) = crate::core::sync_path::open_dir(parent)? {
        let _synced = crate::core::sync_audit::note("dir", path);
        // Every new file this task left to a shared sync is covered by this
        // one (`sync_path::sharing_entry_syncs`).
        crate::core::sync_path::covering_shared_entries(parent, || crate::core::sync_path::flush_dir(&dir).map(|_| ()))?;
    }
    Ok(())
}

/// Outcome of replaying a log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoveryStats {
    /// Records replayed into data files.
    pub applied: u64,
    /// The latest commit time stamped in what was read, Unix microseconds
    /// ([`FLAG_TIME`]); 0 when the log carries no stamps.
    pub last_commit_micros: u64,
    /// A commit was left out because it was stamped after the instant asked
    /// for ([`Wal::recover_span_until`]).
    pub stopped_at_time: bool,
    /// Highest commit sequence seen in the log. A reopened log resumes from
    /// here, so the sequence stays monotonic across restarts.
    pub last_commit_lsn: u64,
    /// Records belonging to a transaction that never committed. Discarded —
    /// this is the atomicity guarantee doing its job.
    pub rolled_back: u64,
    /// Records skipped because their `file_id` is not registered.
    pub unresolved: u64,
    /// Records skipped because a later committed [`Wal::forget_files`]
    /// barrier voided them: their file was deleted after they were logged.
    pub forgotten: u64,
    /// Restored files emptied at a barrier that committed after their copy
    /// was taken: see [`Wal::recover_restoring`].
    pub emptied: u64,
    /// Bytes of trailing garbage ignored — a partial record from a crash.
    /// Zeros are not garbage: the log is extended with them ahead of its
    /// append point ([`crate::WAL_PREALLOC_BYTES`]), and a tail of nothing
    /// else is a log that ends where its records do.
    pub truncated_tail: u64,
    /// Length of the prefix of whole records, which is where a log kept
    /// after recovery takes its next record.
    pub valid_bytes: u64,
    /// Highest transaction id any record in the log carries. A log that is
    /// kept after recovery must not see these ids handed out again: its
    /// commit markers would mark the new transactions committed.
    pub last_txn: u64,
    /// Damage past the trusted records that this start dropped, with
    /// everything after it (`--wal-truncate-damaged`); without the flag such
    /// a log refuses to replay.
    pub dropped_after_damage: Option<LogDamage>,
}

/// Trailing bytes a scan did not validate, given the log's length and how far
/// the scan got.
///
/// Saturating, because the two arguments are measured at different instants:
/// the length before the scan and the progress after it. `valid` only counts
/// records whose header and payload both read whole and whose CRC matched, so
/// it can never claim bytes that were not there — but it can out-run a length
/// read earlier, if anything appended in between.
///
/// Re-measuring the length after the scan instead would make the subtraction
/// non-negative and be worse: it would count whatever the other writer appended
/// as trailing garbage, and [`open_and_recover`] answers a non-zero tail by
/// truncating the log. That turns a stale statistic into deleted records. Zero
/// is the honest answer — every byte the scan validated was kept, so nothing
/// was discarded.
///
/// Plain subtraction panicked in debug and wrapped to nearly 2^64 in release,
/// where that same truncate would then fire on a log being actively written.
fn discarded_tail(total: u64, valid: u64) -> u64 {
    total.saturating_sub(valid)
}

/// A writer whose bytes go to the log first and to their file only once the
/// log is durable. Every other file is written before its record, which is
/// what lets a checkpoint sync the files and drop the records; for this one
/// the checkpoint has the bytes written first
/// ([`Wal::land_before_checkpoints`]).
pub(crate) trait LateWrites: Send + Sync {
    /// Writes everything logged so far into the file, once `wal` holds it
    /// durably, and keeps more from being logged until the answer is dropped.
    fn land<'a>(&'a self, wal: &Wal) -> io::Result<Box<dyn Held + 'a>>;
}

/// A lock held, whichever it is.
pub(crate) trait Held {}
impl<T: ?Sized> Held for parking_lot::MutexGuard<'_, T> {}

/// A file written that way, with the bytes it waits for.
pub(crate) struct LateFile {
    file: File,
    /// Held from logging bytes to staging them, so a checkpoint that holds it
    /// knows of every record there is.
    staged: Mutex<std::collections::VecDeque<LateBytes>>,
}

struct LateBytes {
    seq: u64,
    at: u64,
    bytes: Vec<u8>,
}

impl LateFile {
    pub(crate) fn new(file: File) -> Arc<LateFile> {
        Arc::new(LateFile { file, staged: Mutex::default() })
    }

    /// Logs `bytes`, for byte `at` of the file, and stages them. No sync.
    pub(crate) fn log(&self, log: &Wal, file_id: u64, at: u64, bytes: Vec<u8>) -> io::Result<()> {
        let mut staged = self.staged.lock();
        let seq = log.log_and_commit_deferred(file_id, at, &bytes)?;
        staged.push_back(LateBytes { seq, at, bytes });
        Ok(())
    }

    /// Writes the bytes staged through sequence `durable`.
    pub(crate) fn land(&self, durable: u64) -> io::Result<()> {
        self.write_through(&mut self.staged.lock(), durable)
    }

    /// In order: two of them can share a byte.
    fn write_through(&self, staged: &mut std::collections::VecDeque<LateBytes>, durable: u64) -> io::Result<()> {
        use crate::core::pos_io::FileExt;
        while let Some(next) = staged.front().filter(|next| next.seq <= durable) {
            self.file.write_all_at(&next.bytes, next.at)?;
            staged.pop_front();
        }
        Ok(())
    }

    pub(crate) fn is_landed(&self) -> bool {
        self.staged.lock().is_empty()
    }

    /// Nothing staged is wanted in the file any more.
    pub(crate) fn forget(&self) {
        self.staged.lock().clear();
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl LateWrites for LateFile {
    fn land<'a>(&'a self, wal: &Wal) -> io::Result<Box<dyn Held + 'a>> {
        let mut staged = self.staged.lock();
        if let Some(last) = staged.back() {
            wal.commit_through(last.seq)?;
            self.write_through(&mut staged, u64::MAX)?;
        }
        Ok(Box::new(staged))
    }
}

/// Returned by [`Wal::hold_checkpoints`]; checkpoints resume when the last
/// one is dropped.
pub struct CheckpointHold {
    wal: Arc<Wal>,
}

impl Drop for CheckpointHold {
    fn drop(&mut self) {
        self.wal.checkpoint_holds.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The log.
///
/// The atomics here are deliberately **not** cache-line padded, and that is a
/// measured decision rather than an oversight. Wrapping all twelve in a
/// `CacheGuard` was tried and reverted: on `append_benchmarks` in WAL mode it
/// cost +13% on `insert_shape_100_rows` and **+31% on `concurrent_4x50`**
/// (p = 0.00), and removing the padding again returned every case to parity.
///
/// The reason is that padding here only ever had a downside to trade. False
/// sharing needs concurrent *independent* access, and these words do not have
/// it — `write_pos` is maintained under the writer lock, the flush is
/// serialised by `gate`, and a commit reads or updates `issued`, `next_txn`,
/// `commit_lsn`, `bytes_since_checkpoint`, `pending_count` and `pending_sync`
/// one after another in the same call. Packed, that is one or two lines the
/// committing core already owns. Padded, it is seven separate 128-byte lines
/// to fill per commit, for contention the surrounding mutexes had already
/// removed.
///
/// If this is revisited, measure `append_benchmarks` on tmpfs
/// (`RASTDB_BENCH_DIR=/dev/shm RASTDB_BENCH_WAL=1`) — on a real device the
/// fsync buries the entire effect in both directions.
pub struct Wal {
    path: PathBuf,
    /// Append handle. Held only while framing a record.
    writer: Mutex<File>,
    /// Records whose bytes have been written to the log file.
    issued: AtomicU64,
    /// Byte offset of the log's append point, maintained under the writer lock.
    write_pos: AtomicU64,
    /// Length of the log file, maintained under the writer lock: `write_pos`
    /// plus the zeros [`Wal::reserve_locked`] has put ahead of it. Nothing
    /// but zeros lies between the two.
    allocated: AtomicU64,
    /// How many zeros each extension writes; 0 for none. Read from
    /// [`crate::wal_prealloc_bytes`] when the log is opened.
    prealloc: AtomicU64,
    /// Set when extending the log with zeros failed, so it is not retried for
    /// every record: the log then grows by its appends, as it did before
    /// there was any padding. Cleared when the log is next discarded, since
    /// a full disk is the likely cause and a checkpoint is what frees it.
    prealloc_failed: AtomicBool,
    /// Highest `issued` value known to be on stable storage.
    durable: AtomicU64,
    /// Writers with bytes that only this log may have yet.
    late: Mutex<Vec<std::sync::Weak<dyn LateWrites>>>,
    /// Files with such bytes, kept past the end of whoever writes them.
    late_files: Mutex<Vec<Arc<LateFile>>>,
    /// Serializes the flush so waiters share one.
    gate: Mutex<()>,
    /// Flush handle. Separate from `writer` so a flush in progress does not
    /// block the next record being framed — without that overlap there is no
    /// group left to commit.
    ///
    /// Behind a lock rather than set once, because a checkpoint that keeps a
    /// tail replaces the log file (see [`Wal::checkpoint`]) and the next sync
    /// must reach the new one. Cloned out and synced with the lock released.
    sync_handle: Mutex<Option<Arc<File>>>,
    /// Next transaction id. Never reused within a log generation.
    next_txn: AtomicU64,
    /// Monotonic sequence stamped on each commit, in commit order.
    ///
    /// Carried in the commit marker's otherwise-unused `offset` field, so it
    /// costs no extra bytes. It is the point-in-time token that snapshot reads,
    /// replication and point-in-time recovery all need; nothing consumes it yet.
    commit_lsn: AtomicU64,
    /// The time of the last [`FLAG_TIME`] stamp, in microseconds, written
    /// under the writer lock. Stamps never go back: a clock stepped back
    /// stamps the last time again rather than an earlier one.
    last_stamp_micros: AtomicU64,
    /// Bytes appended since the last checkpoint, for triggering the next one.
    bytes_since_checkpoint: AtomicU64,
    /// Set while a checkpoint runs, so a burst of writers past the threshold
    /// produces one checkpoint rather than one each.
    checkpointing: AtomicBool,
    /// Outstanding [`CheckpointHold`]s. While any is held every checkpoint
    /// declines, so the log keeps every record since the last truncation —
    /// what a copy taken while writes run replays to become consistent
    /// (database branching).
    checkpoint_holds: AtomicU64,
    /// Set when a flush has failed. Durability can no longer be promised, so
    /// every later commit reports an error rather than lying about it.
    poisoned: AtomicBool,
    /// What poisoned the log, kept so an operator can see it without having
    /// caught the one log line that announced it. Set once, by the first
    /// failure; later ones are consequences of it.
    poison_reason: OnceLock<String>,
    /// Timed log fsyncs, their total and longest time, and how many passed
    /// `--slow-sync-warn-ms` (none counted while that is 0).
    syncs: AtomicU64,
    sync_nanos: AtomicU64,
    sync_max_nanos: AtomicU64,
    syncs_slow: AtomicU64,
    /// Seconds since `UNIX_EPOCH` of the last slow-sync warning, so a disk that
    /// stalls on every commit logs once in ten seconds, not per commit.
    slow_warned_at: AtomicU64,
    /// Checkpoints that returned without discarding the log because a
    /// transaction was open or another checkpoint was running. Expected in
    /// small numbers; one that only ever grows means the log never shrinks.
    checkpoints_declined: AtomicU64,
    /// Checkpoints that returned an error, and the most recent such error.
    checkpoint_failures: AtomicU64,
    last_checkpoint_error: Mutex<Option<String>>,
    /// In-place overwrites waiting for their transaction to commit.
    ///
    /// Only overwrites appear here; appends never take this lock, which keeps
    /// the common path free of it.
    pending: Mutex<HashMap<u64, Vec<PendingWrite>>>,
    /// Number of transactions with pending overwrites, so a commit can skip the
    /// lock entirely when there are none.
    pending_count: AtomicU64,

    /// Highest commit sequence whose `fdatasync` has been deferred.
    ///
    /// Raised by an append-only commit and cleared by [`Wal::sync_pending`].
    /// Zero means nothing is owed.
    pending_sync: AtomicU64,
    /// Total bytes held in `pending`, so a long statement can bound how much it
    /// accumulates before committing.
    pending_bytes: AtomicU64,
    /// `file_id` -> path, for this database only. Kept per-log rather than
    /// globally: ids are scoped to a directory, so a process holding two
    /// databases must not resolve one's ids against the other's files.
    files: Mutex<HashMap<u64, PathBuf>>,
    /// Ids that more than one path has claimed, with every claimant. A record
    /// carries only the id, so replay cannot tell whose it is: such an id takes
    /// no new records, and a log already holding some is not replayed. Only
    /// ever grows; changed under the `files` lock.
    contested: Mutex<HashMap<u64, Vec<PathBuf>>>,
    /// Set once `contested` is non-empty, so a record pays one load, not a
    /// lock, to learn its id is not one of them.
    any_contested: AtomicBool,
    /// Where a checkpoint hands the log's contents before discarding them.
    ///
    /// `None` — the default — is the historical behaviour: a checkpoint proves
    /// the records are in the data files and drops them. Point-in-time recovery
    /// needs those records *after* they have been applied, because a snapshot
    /// taken while writes were in flight is only made consistent by replaying
    /// them, so the archiver sets this to a staging directory and the checkpoint
    /// copies the log there on its way out.
    archive_dir: Mutex<Option<PathBuf>>,
    /// Names the staged segments in the order they were cut. Replay is only
    /// valid in log order, and a lexicographic listing of zero-padded numbers
    /// reproduces it without the archiver having to track state of its own.
    archive_seq: AtomicU64,
    /// Every commit sequence up to this one is in a staged segment: the
    /// checkpoints that dropped its records copied them to the archive first.
    staged_through_lsn: AtomicU64,
    /// Commit sequences up to this one may have been dropped by a checkpoint
    /// *without* being staged — archiving was off or the copy failed. A
    /// snapshot window that reaches below it cannot be made consistent.
    unstaged_through_lsn: AtomicU64,
    /// `bytes_since_checkpoint` when [`should_break_transaction`] last told a
    /// long writer to commit. See there.
    break_granted_at: AtomicU64,
    /// Data files that records in the live log describe: what the next
    /// checkpoint has to sync before it may drop those records. Filled under
    /// the writer lock as records are framed, taken by a checkpoint at the
    /// point it fixes what it covers.
    dirty: Mutex<DirtyFiles>,
    /// The file id last added to `dirty`, so consecutive records for one file
    /// do not take that lock. `u64::MAX` when unset. Written under the writer
    /// lock.
    last_dirty: AtomicU64,
    /// `file_id` -> the fences [`Wal::forget_files`] took for it (see
    /// [`Fence`]). Taken under the writer lock and checked under it by every
    /// record, so a record is either framed before the barrier (and voided
    /// by it) or refused. A read-write lock: every record and every held
    /// apply only read it, and the apply opens its file with it held, so
    /// readers must not queue behind each other's system calls. Never
    /// shrinks below one entry per name ever deleted.
    fences: parking_lot::RwLock<HashMap<u64, Fence>>,
    /// `file_id` -> the commit sequence of the latest barrier a `DROP` logged
    /// for it and committed (see [`Wal::forget_dropped_files`]). Kept only
    /// while checkpoints archive, for the one reader there is: a snapshot
    /// whose copy finds a listed file gone, which may leave the file out only
    /// when a `DROP` committed past its start deleted it (see
    /// [`Wal::dropped_after`]). Trimmed by [`Wal::forget_drops_through`] as
    /// each snapshot starts.
    dropped_at: Mutex<HashMap<u64, u64>>,
    /// The durable floor of each fixed-record file a checkpoint synced, as
    /// last stored beside the log (see [`crate::core::torn_tail`]). Written
    /// by checkpoints and by in-place shrinks; read at open, before replay.
    floors: Mutex<crate::core::torn_tail::Floors>,
    /// Times the sync handle had to be opened lazily, which only a test that
    /// clears it should ever cause: `Wal::open` opens it and a keep-tail
    /// checkpoint installs the new file's.
    #[cfg(test)]
    lazy_opens: AtomicU64,
    /// Callers of [`Wal::commit_through`] past its poison check and about to
    /// wait for the sync gate, so a test can tell one is queued there.
    #[cfg(test)]
    gate_arrivals: AtomicU64,
}

/// One file id's fences: [`Incarnation`]s taken by [`Wal::forget_files`]
/// barriers for it, in the order writers come to be.
///
/// Kept apart by whether the barrier is known to have committed. A barrier
/// that never commits voids nothing, so its fence must not outlive it, but
/// the fence of an earlier, committed barrier for the same id still stands:
/// a writer born before that one writes to a file deleted long ago.
#[derive(Clone, Copy, Default, Debug)]
struct Fence {
    /// The latest barrier whose commit marker is in the log: the file was
    /// deleted (or is about to be) after it. 0 for none.
    committed: u64,
    /// The latest barrier in the log whose commit marker is not, yet: the
    /// file is still there, and is deleted only once the barrier commits.
    /// 0 for none.
    pending: u64,
}

impl Fence {
    /// A record from a writer born at `born` may not be framed. A pending
    /// barrier refuses it too: framed after the barrier, it would not be
    /// voided if the barrier then commits, and would replay into the next
    /// file of the name.
    fn refuses_record(&self, born: Incarnation) -> bool {
        born.0 <= self.committed.max(self.pending)
    }

    /// A held write from a writer born at `born` must not be applied: its
    /// file was deleted at a committed barrier, and its path names whatever
    /// file took the name since. Under a pending barrier the file is still
    /// the writer's, and the write belongs in it whichever way the barrier
    /// goes: voided by replay with the file if it commits, and replayed, as
    /// the live apply did, if it does not.
    fn voids_apply(&self, born: Incarnation) -> bool {
        born.0 <= self.committed
    }
}

/// See [`Wal::dirty`].
#[derive(Default)]
struct DirtyFiles {
    ids: HashSet<u64>,
    /// Every registered file: set only when the log was opened holding
    /// records whose headers could not be read, so their files are unknown.
    all: bool,
}

/// What a log already on disk holds, read at open.
struct LogExtent {
    /// The files its records describe: what this process's first checkpoint
    /// owes a sync.
    ids: HashSet<u64>,
    /// Length of the prefix of whole records.
    valid: u64,
    /// Whether everything past `valid` is zeros: padding (or nothing), as
    /// against the torn tail of a crash.
    zero_tail: bool,
}

/// Reads the headers of the log at `path`, `len` bytes long.
///
/// A reopened log used to be answered with "every registered file", and the
/// registry of a reopened directory is every file in it — each table's
/// `.tmp` staging siblings, the status file, the LSN mark — none of which a
/// record names. On a database of 2,045 table files that was 4,080 syncs, so
/// the first checkpoint after any restart with a non-empty log, typically a
/// `VACUUM FULL`, cost two full passes' worth of device flushes.
///
/// Stops where replay stops, at the first record that does not read whole:
/// records past a torn one are never replayed, so their files are owed
/// nothing. `None` if the log cannot be read at all, for the caller to fall
/// back to syncing everything.
fn log_extent(path: &Path, len: u64) -> Option<LogExtent> {
    let mut scan = LogScanner::open(path).ok()?;
    let mut ids = HashSet::new();
    loop {
        match scan.next() {
            // A commit marker names no file, and a barrier describes no bytes.
            Ok(Some(h)) if h.flags & FLAG_COMMIT != 0 && h.file_id == 0 => {}
            Ok(Some(h)) if h.flags & (FLAG_FORGET | FLAG_FENCE | FLAG_TIME) != 0 => {}
            Ok(Some(h)) => {
                ids.insert(h.file_id);
            }
            Ok(None) => break,
            Err(_) => return None,
        }
    }
    let valid = scan.consumed;
    let zero_tail = only_zeros(path, valid, len).ok()?;
    Some(LogExtent { ids, valid, zero_tail })
}

/// Whether `path` holds nothing but zeros from `from` up to `to` (or its end,
/// if that comes first). True of an empty range.
fn only_zeros(path: &Path, from: u64, to: u64) -> io::Result<bool> {
    if from >= to {
        return Ok(true);
    }
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(from))?;
    let mut left = to - from;
    let mut buf = vec![0u8; 64 * 1024];
    while left > 0 {
        let want = left.min(buf.len() as u64) as usize;
        let got = match file.read(&mut buf[..want]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if buf[..got].iter().any(|b| *b != 0) {
            return Ok(false);
        }
        left -= got as u64;
    }
    Ok(true)
}

/// A record that fails its checks with whole records after it: damage to
/// the file, not the torn tail a crash leaves. See [`find_mid_log_damage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogDamage {
    /// Where the damage starts: the end of the records replay can trust.
    pub at: u64,
    /// Where the first whole record after it starts.
    pub resumes_at: u64,
    /// Whole records from `resumes_at` on, read up to the next record that
    /// fails (a second damaged span is not looked past).
    pub records_after: u64,
    /// Commit markers among them: the transactions replay would lose.
    pub committed_after: u64,
    /// The lowest and highest commit sequence those markers carry.
    pub lsn_after: Option<(u64, u64)>,
}

impl LogDamage {
    /// What the damage would cost, for the refusal and for the ERROR a
    /// truncating start logs.
    fn describe(&self, path: &Path) -> String {
        let lsn = match self.lsn_after {
            Some((lo, hi)) if lo == hi => format!(", commit sequence {lo}"),
            Some((lo, hi)) => format!(", commit sequences {lo} to {hi}"),
            None => String::new(),
        };
        format!(
            "WAL {} is damaged at byte {}: the bytes there are not a whole record, and {} whole record{} \
             follow from byte {} ({} committed transaction{}{})",
            path.display(),
            self.at,
            self.records_after,
            if self.records_after == 1 { "" } else { "s" },
            self.resumes_at,
            self.committed_after,
            if self.committed_after == 1 { "" } else { "s" },
            lsn
        )
    }
}

/// Whether a start may replay a damaged log up to its damage and drop the
/// rest (`--wal-truncate-damaged`). Off: such a log refuses to open. One
/// start's decision, never saved.
static TRUNCATE_DAMAGED: AtomicBool = AtomicBool::new(false);

/// `--slow-sync-warn-ms`: a log fsync longer than this is counted and warned
/// about (0: neither, and the sync is not timed). A failing disk stalls for
/// seconds long before it fails (Gunawi et al., "Fail-Slow at Scale",
/// FAST '18), and nothing else in the engine would say so: the commit just
/// returns late.
static SLOW_SYNC_WARN_MS: AtomicU64 = AtomicU64::new(1000);

/// Sets `--slow-sync-warn-ms`.
pub fn set_slow_sync_warn_ms(ms: u64) {
    SLOW_SYNC_WARN_MS.store(ms, Ordering::Relaxed);
}

/// What one log's fsyncs have cost since start, for `/metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub syncs: u64,
    pub nanos: u64,
    pub max_nanos: u64,
    pub slow: u64,
}

/// Sets [`TRUNCATE_DAMAGED`]: before any database opens.
pub fn set_truncate_damaged(on: bool) {
    TRUNCATE_DAMAGED.store(on, Ordering::Release);
}

/// The record at `at` if one starts there whole: magic, this build's version,
/// a plausible length, its payload inside the file and its CRC matching.
/// Its header and length (header included), else `None`.
fn record_at(file: &File, at: u64, total: u64) -> io::Result<Option<(RecordHeader, u64)>> {
    use crate::core::pos_io::FileExt;
    if at + HEADER_LEN as u64 > total {
        return Ok(None);
    }
    let mut header = [0u8; HEADER_LEN];
    file.read_exact_at(&mut header, at)?;
    if u32::from_le_bytes(header[0..4].try_into().unwrap()) != RECORD_MAGIC || header[4] != FORMAT_VERSION {
        return Ok(None);
    }
    let len = u32::from_le_bytes(header[32..36].try_into().unwrap()) as u64;
    if len as usize > MAX_RECORD_PAYLOAD || at + HEADER_LEN as u64 + len > total {
        return Ok(None);
    }
    let mut payload = vec![0u8; len as usize];
    file.read_exact_at(&mut payload, at + HEADER_LEN as u64)?;
    let mut digest = CRC.digest();
    digest.update(&header[0..HEADER_CRC_LEN]);
    digest.update(&payload);
    if digest.finalize() != u32::from_le_bytes(header[HEADER_CRC_LEN..HEADER_LEN].try_into().unwrap()) {
        return Ok(None);
    }
    Ok(Some((
        RecordHeader {
            flags: header[5],
            txn: u64::from_le_bytes(header[8..16].try_into().unwrap()),
            file_id: u64::from_le_bytes(header[16..24].try_into().unwrap()),
            offset: u64::from_le_bytes(header[24..32].try_into().unwrap()),
        },
        HEADER_LEN as u64 + len,
    )))
}

/// The first offset past `from` where a whole record starts, if any.
fn next_whole_record(file: &File, from: u64, total: u64) -> io::Result<Option<u64>> {
    use crate::core::pos_io::FileExt;
    const WINDOW: u64 = 1024 * 1024;
    let magic = RECORD_MAGIC.to_le_bytes();
    let mut pos = from + 1;
    let mut buf = vec![0u8; WINDOW as usize + 3];
    while pos + HEADER_LEN as u64 <= total {
        // Three bytes of overlap, so a magic across two windows is seen.
        let want = (total - pos).min(WINDOW + 3) as usize;
        file.read_exact_at(&mut buf[..want], pos)?;
        for i in 0..want.saturating_sub(3) {
            if buf[i..i + 4] == magic && record_at(file, pos + i as u64, total)?.is_some() {
                return Ok(Some(pos + i as u64));
            }
        }
        pos += WINDOW;
    }
    Ok(None)
}

/// Whether `[from, to)` reads as a crash left it rather than as damage.
///
/// A power cut can keep a later page of the log and drop an earlier one, so a
/// whole record past a gap is a crash too (see the module docs). But a dropped
/// page reads back as it was at the last sync, and past the records replay
/// trusts that is the log's zero padding, or nothing (a file read back
/// shorter, the length short of the record, is a short read, not this). So a
/// crash's gap starts with zeros, or holds a whole 512-byte block of them
/// (a sector: the smallest unit a drive writes). Damage (a flipped bit, a
/// foreign write) leaves bytes that are neither.
fn gap_is_a_crash(file: &File, from: u64, to: u64) -> io::Result<bool> {
    use crate::core::pos_io::FileExt;
    const SECTOR: u64 = 512;
    // The bytes from `from` to the end of its sector (or `to`).
    let head_end = ((from / SECTOR + 1) * SECTOR).min(to);
    let mut head = vec![0u8; (head_end - from) as usize];
    file.read_exact_at(&mut head, from)?;
    if head.iter().all(|b| *b == 0) {
        return Ok(true);
    }
    let mut block = [0u8; SECTOR as usize];
    let mut at = from.next_multiple_of(SECTOR);
    while at + SECTOR <= to {
        file.read_exact_at(&mut block, at)?;
        if block.iter().all(|b| *b == 0) {
            return Ok(true);
        }
        at += SECTOR;
    }
    Ok(false)
}

/// Damage in the log at `path` past its first `valid` bytes, of `total`: a
/// record that fails its checks with a whole record after it, in a gap no
/// crash could have left. `None` for a log that ends at `valid`, or in zeros,
/// or in the torn tail of a crash: nothing past it then was ever committed
/// to anyone, and replay drops it as it always has.
pub(crate) fn find_mid_log_damage(path: &Path, valid: u64, total: u64) -> io::Result<Option<LogDamage>> {
    if valid >= total || only_zeros(path, valid, total)? {
        return Ok(None);
    }
    let file = File::open(path)?;
    let Some(resumes_at) = next_whole_record(&file, valid, total)? else {
        return Ok(None);
    };
    if gap_is_a_crash(&file, valid, resumes_at)? {
        return Ok(None);
    }
    let mut damage = LogDamage {
        at: valid,
        resumes_at,
        records_after: 0,
        committed_after: 0,
        lsn_after: None,
    };
    let mut at = resumes_at;
    while let Some((header, len)) = record_at(&file, at, total)? {
        damage.records_after += 1;
        if header.flags & FLAG_COMMIT != 0 {
            damage.committed_after += 1;
            let lsn = header.offset;
            damage.lsn_after = Some(match damage.lsn_after {
                Some((lo, hi)) => (lo.min(lsn), hi.max(lsn)),
                None => (lsn, lsn),
            });
        }
        at += len;
    }
    Ok(Some(damage))
}

/// Refuses replay of a log with [`LogDamage`], unless this start was told to
/// drop it (`--wal-truncate-damaged`), and then says what it drops.
fn refuse_mid_log_damage(path: &Path, valid: u64, total: u64) -> io::Result<Option<LogDamage>> {
    let Some(damage) = find_mid_log_damage(path, valid, total)? else {
        return Ok(None);
    };
    let allowed = TRUNCATE_DAMAGED.load(Ordering::Acquire);
    #[cfg(test)]
    let allowed = allowed || test_hooks::TRUNCATE_DAMAGED.with(|f| f.get());
    if allowed {
        log::error!(
            "{}. --wal-truncate-damaged: replaying the records before byte {} and dropping everything from it on, \
             those transactions included. Writes among them that had reached the data files may survive in part, \
             so the database is not a clean point in time: check it before relying on it",
            damage.describe(path),
            damage.at
        );
        return Ok(Some(damage));
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{}. A crash cannot leave that: it leaves zeros where a write did not land, or a short file. \
             Replaying only what comes before it would lose those commits without a word, so no record was \
             replayed and the log was kept as it is. To recover, restore the database from a backup or a \
             point-in-time copy. Or copy {} somewhere safe and start once with --wal-truncate-damaged: the records \
             before the damage replay and the rest is dropped, though writes after it that had reached the data \
             files may survive in part, so check the data afterwards",
            damage.describe(path),
            path.display()
        ),
    ))
}

/// Where the records of the log at `path` end: its length without the zeros
/// written ahead of them. The whole length for a log with a torn tail, which
/// is appended to at its end.
///
/// For the crash harnesses, which build an image of a log by cutting it at a
/// length: they compare this with the extents its syncs were noted at
/// ([`crate::core::sync_audit::note_extent`]). The file's own length says
/// nothing about either.
#[cfg(test)]
pub(crate) fn records_len(path: &Path) -> u64 {
    let len = std::fs::metadata(path).map_or(0, |m| m.len());
    match log_extent(path, len) {
        Some(found) if found.zero_tail => found.valid,
        _ => len,
    }
}

/// The bytes of `path` as a crash harness should see them: a log
/// ([`DEFAULT_WAL_NAME`]) up to [`records_len`], any other file whole.
#[cfg(test)]
pub(crate) fn read_records(path: &Path) -> Vec<u8> {
    let mut bytes = std::fs::read(path).unwrap_or_default();
    if path.file_name().is_some_and(|n| n == DEFAULT_WAL_NAME) {
        bytes.truncate(records_len(path) as usize);
    }
    bytes
}

/// What [`Wal::reserve_locked`] writes from.
static ZEROS: [u8; 64 * 1024] = [0u8; 64 * 1024];

/// Writes `len` zeros at `at`. On Unix the file's cursor stays where it was;
/// Windows' positional write moves it, so `append_locked` seeks back to the
/// append point there.
fn write_zeros_at(file: &File, mut at: u64, mut len: u64) -> io::Result<()> {
    use crate::core::pos_io::FileExt;
    while len > 0 {
        let n = len.min(ZEROS.len() as u64) as usize;
        file.write_all_at(&ZEROS[..n], at)?;
        at += n as u64;
        len -= n as u64;
    }
    Ok(())
}

impl Wal {
    /// Opens (creating if absent) the log at `path`, positioned to append.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let existed = path.exists();
        let mut writer = File::options()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;

        // A newly created log is only durable once its directory entry is.
        if !existed {
            sync_parent_dir(&path)?;
        }

        let len = writer.seek(SeekFrom::End(0))?;

        // Where the records end, which is not where the file does: the log
        // is extended with zeros ahead of its append point, and a log left
        // by a crash or kept by recovery still carries them. Appending after
        // them would put every new record where replay, which stops at the
        // first thing that is not a record, never looks.
        //
        // Only a tail of nothing but zeros is appended into. Anything else
        // past the records is a torn tail, and a record written over its
        // start could be followed by a whole stale one further on, which
        // replay would then take for the next. That log is appended to at
        // its end, as it always was; `open_and_recover` discards it.
        let extent = if len == 0 { None } else { log_extent(&path, len) };
        let end = match &extent {
            Some(found) if found.zero_tail => found.valid,
            _ => len,
        };
        if end != len {
            writer.seek(SeekFrom::Start(end))?;
        }

        // Opened now rather than at the first sync, so no commit's sync can
        // fail at an `open` after its marker is already in the file (R7).
        let sync_handle = Arc::new(writer.try_clone()?);

        // Whatever the last truncation recorded. Recovery raises it further
        // from the records still in the log; this is only the floor beneath
        // them, and it is all a cleanly checkpointed log leaves behind.
        let resume_lsn = read_lsn_mark(&path);
        // The same for transaction ids: see `TXN_MARK_SUFFIX`.
        let resume_txn = read_txn_mark(&path).max(1);

        // Records this process did not write still have to reach their files
        // before a checkpoint may drop them; their headers say which files.
        let dirty = if len == 0 {
            DirtyFiles::default()
        } else {
            match extent {
                Some(found) => DirtyFiles {
                    ids: found.ids,
                    all: false,
                },
                None => DirtyFiles {
                    ids: HashSet::new(),
                    all: true,
                },
            }
        };

        let floors = crate::core::torn_tail::Floors::load(&crate::core::torn_tail::Floors::path_for(&path));

        Ok(Self {
            path,
            writer: Mutex::new(writer),
            issued: AtomicU64::new(0),
            write_pos: AtomicU64::new(end),
            allocated: AtomicU64::new(len),
            prealloc: AtomicU64::new(crate::wal_prealloc_bytes()),
            prealloc_failed: AtomicBool::new(false),
            durable: AtomicU64::new(0),
            late: Mutex::new(Vec::new()),
            late_files: Mutex::new(Vec::new()),
            gate: Mutex::new(()),
            sync_handle: Mutex::new(Some(sync_handle)),
            next_txn: AtomicU64::new(resume_txn),
            commit_lsn: AtomicU64::new(resume_lsn),
            last_stamp_micros: AtomicU64::new(0),
            bytes_since_checkpoint: AtomicU64::new(end),
            checkpointing: AtomicBool::new(false),
            checkpoint_holds: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            poison_reason: OnceLock::new(),
            syncs: AtomicU64::new(0),
            sync_nanos: AtomicU64::new(0),
            sync_max_nanos: AtomicU64::new(0),
            syncs_slow: AtomicU64::new(0),
            slow_warned_at: AtomicU64::new(0),
            checkpoints_declined: AtomicU64::new(0),
            checkpoint_failures: AtomicU64::new(0),
            last_checkpoint_error: Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
            pending_count: AtomicU64::new(0),
            pending_sync: AtomicU64::new(0),
            pending_bytes: AtomicU64::new(0),
            files: Mutex::new(HashMap::new()),
            contested: Mutex::new(HashMap::new()),
            any_contested: AtomicBool::new(false),
            archive_dir: Mutex::new(None),
            archive_seq: AtomicU64::new(0),
            staged_through_lsn: AtomicU64::new(0),
            unstaged_through_lsn: AtomicU64::new(0),
            break_granted_at: AtomicU64::new(0),
            dirty: Mutex::new(dirty),
            last_dirty: AtomicU64::new(u64::MAX),
            fences: parking_lot::RwLock::new(HashMap::new()),
            dropped_at: Mutex::new(HashMap::new()),
            floors: Mutex::new(floors),
            #[cfg(test)]
            lazy_opens: AtomicU64::new(0),
            #[cfg(test)]
            gate_arrivals: AtomicU64::new(0),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn bytes_since_checkpoint(&self) -> u64 {
        self.bytes_since_checkpoint.load(Ordering::Relaxed)
    }

    /// True once a flush has failed and durability can no longer be promised.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// The failure that poisoned the log, if one has.
    pub fn poison_reason(&self) -> Option<String> {
        self.poison_reason.get().cloned()
    }

    /// What this log's fsyncs have cost since start.
    pub fn sync_stats(&self) -> SyncStats {
        SyncStats {
            syncs: self.syncs.load(Ordering::Relaxed),
            nanos: self.sync_nanos.load(Ordering::Relaxed),
            max_nanos: self.sync_max_nanos.load(Ordering::Relaxed),
            slow: self.syncs_slow.load(Ordering::Relaxed),
        }
    }

    /// Counts one timed fsync, and warns (at most once in ten seconds) when it
    /// passed `--slow-sync-warn-ms`.
    fn note_sync(&self, took: std::time::Duration, warn_ms: u64) {
        let nanos = took.as_nanos().min(u64::MAX as u128) as u64;
        self.syncs.fetch_add(1, Ordering::Relaxed);
        self.sync_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.sync_max_nanos.fetch_max(nanos, Ordering::Relaxed);
        if took.as_millis() < warn_ms as u128 {
            return;
        }
        self.syncs_slow.fetch_add(1, Ordering::Relaxed);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let last = self.slow_warned_at.load(Ordering::Relaxed);
        if now >= last + 10
            && self
                .slow_warned_at
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            log::warn!(
                "WAL {}: an fsync took {} ms (over --slow-sync-warn-ms {}); {} such since start. \
                 A disk that stalls like this is often failing slowly: check its health \
                 (smartctl, the kernel log) before it fails outright",
                self.path.display(),
                took.as_millis(),
                warn_ms,
                self.syncs_slow.load(Ordering::Relaxed),
            );
        }
    }

    /// How many checkpoints declined to discard the log, and how many failed.
    pub fn checkpoint_counts(&self) -> (u64, u64) {
        (
            self.checkpoints_declined.load(Ordering::Relaxed),
            self.checkpoint_failures.load(Ordering::Relaxed),
        )
    }

    /// The most recent checkpoint error, if any checkpoint has failed.
    pub fn last_checkpoint_error(&self) -> Option<String> {
        self.last_checkpoint_error.lock().clone()
    }

    /// Stops the log promising durability for the rest of the process.
    ///
    /// For any failure after which the log or the data files may no longer
    /// hold what a commit was told they hold. The reason is recorded before
    /// the flag is raised, so anyone who sees the flag can also read why.
    fn poison(&self, why: String) {
        log::error!(
            "WAL {} is poisoned and refuses every further commit: {}",
            self.path.display(),
            why
        );
        let _ = self.poison_reason.set(why);
        self.poisoned.store(true, Ordering::Release);
    }

    fn poisoned_error(&self) -> io::Error {
        io::Error::other(format!(
            "WAL is poisoned by an earlier failure ({}); durability cannot be guaranteed",
            self.poison_reason
                .get()
                .map(String::as_str)
                .unwrap_or("reason not recorded")
        ))
    }

    /// Refuses to drop any record from a poisoned log.
    ///
    /// A poisoned log may be the only place some committed bytes still exist:
    /// a data-file flush or an in-place apply failed, so the data files cannot
    /// be trusted to hold what the log describes. Dropping records would throw
    /// away the copy a restart replays from. Called under the writer lock, as
    /// late as possible before the drop, rather than only by the callers: a
    /// commit can poison the log between a caller's check and the drop.
    fn refuse_if_poisoned(&self) -> io::Result<()> {
        if self.poisoned.load(Ordering::Acquire) {
            return Err(self.poisoned_error());
        }
        Ok(())
    }

    /// A failure injected at `step` by [`test_hooks::FAIL_WAL_STEP`], for the
    /// steps no real file fails on demand. Always `Ok` outside tests.
    #[inline]
    fn injected(step: &'static str) -> io::Result<()> {
        #[cfg(test)]
        if test_hooks::FAIL_WAL_STEP.with(|s| s.get() == Some(step)) {
            test_hooks::FAIL_WAL_STEP.with(|s| s.set(None));
            return Err(io::Error::other(format!("injected failure at {step}")));
        }
        let _ = step;
        Ok(())
    }

    /// Highest record sequence known to be on stable storage.
    ///
    /// For a caller holding bytes that may only be copied elsewhere once the
    /// log record describing them is durable — see
    /// [`crate::core::mvcc::status::StatusLog`], whose file copy would
    /// otherwise be able to reach the disk ahead of the log that justifies it.
    pub fn durable_through(&self) -> u64 {
        self.durable.load(Ordering::Acquire)
    }

    /// Every checkpoint from here on writes what `file` has staged before it
    /// drops the records of it, until nothing else holds `file`.
    pub(crate) fn land_file_before_checkpoints(&self, file: &Arc<LateFile>) {
        self.late_files.lock().push(file.clone());
    }

    /// How many callers have come to take a sync (`commit_through`'s slow
    /// path), for a test that counts the syncs a statement costs.
    #[cfg(test)]
    pub(crate) fn sync_arrivals_for_tests(&self) -> u64 {
        self.gate_arrivals.load(Ordering::Acquire)
    }

    /// Associates a data file's id with its path so replay can find it.
    ///
    /// Registering the path an id already has is a no-op. A *different* path
    /// is an error, and the id is contested from then on: every record logged
    /// under it is refused, and so is every later registration under it, the
    /// first claimant's included. The refusal cannot stop at the newcomer — a
    /// record names its file only by id, so the log cannot tell the two
    /// writers apart, and either one's records would replay into whichever
    /// file the id resolved to. Replacing the mapping, as this once did, sent
    /// the earlier file's records into the later one.
    pub fn register_file(&self, file_id: u64, path: impl Into<PathBuf>) -> io::Result<()> {
        use std::collections::hash_map::Entry;
        let path = path.into();
        let mut files = self.files.lock();
        if self.any_contested.load(Ordering::Acquire)
            && let Some(claimants) = self.contested.lock().get_mut(&file_id)
        {
            if !claimants.contains(&path) {
                claimants.push(path);
            }
            return Err(contested_error(file_id, claimants));
        }
        let held = match files.entry(file_id) {
            Entry::Vacant(slot) => {
                slot.insert(path);
                return Ok(());
            }
            // Compared by component, so `dir//t.db` is `dir/t.db`.
            Entry::Occupied(slot) if *slot.get() == path => return Ok(()),
            Entry::Occupied(slot) => slot.get().clone(),
        };
        let mut contested = self.contested.lock();
        let claimants = contested.entry(file_id).or_insert_with(|| vec![held]);
        claimants.push(path);
        self.any_contested.store(true, Ordering::Release);
        Err(contested_error(file_id, claimants))
    }

    /// Points `file_id` at `path` whatever it pointed at before: what a test
    /// standing a healthy file in for a failed one needs, and what
    /// [`Wal::register_file`] exists to refuse.
    #[cfg(test)]
    pub(crate) fn repoint_file_for_tests(&self, file_id: u64, path: impl Into<PathBuf>) {
        self.files.lock().insert(file_id, path.into());
    }

    /// Refuses a record for an id two paths have claimed. See
    /// [`Wal::register_file`].
    #[inline]
    fn refuse_if_contested(&self, file_id: u64) -> io::Result<()> {
        if likely(!self.any_contested.load(Ordering::Acquire)) {
            return Ok(());
        }
        match self.contested.lock().get(&file_id) {
            None => Ok(()),
            Some(claimants) => Err(contested_error(file_id, claimants)),
        }
    }

    /// Contested ids and their claimants, sorted. See [`Wal::register_file`].
    pub fn contested_files(&self) -> Vec<(u64, Vec<PathBuf>)> {
        let mut out: Vec<_> = self
            .contested
            .lock()
            .iter()
            .map(|(id, paths)| (*id, paths.clone()))
            .collect();
        out.sort();
        out
    }

    /// The path replay writes `file_id`'s records to. Never one of a contested
    /// id's claimants: a guess between them is the wrong file half the time.
    fn resolve_for_replay(&self, file_id: u64) -> Option<PathBuf> {
        let files = self.files.lock();
        if self.contested.lock().contains_key(&file_id) {
            return None;
        }
        files.get(&file_id).cloned()
    }

    pub fn registered_files(&self) -> Vec<(u64, PathBuf)> {
        self.files
            .lock()
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect()
    }

    /// Starts a transaction.
    ///
    /// Records logged under the returned id are replayed only if one of them
    /// carries the commit flag, so a crash mid-transaction applies none of it.
    pub fn begin(&self) -> u64 {
        self.next_txn.fetch_add(1, Ordering::AcqRel)
    }

    /// The first transaction id not yet handed out: what a log taking over
    /// this one's stream starts at, so ids never repeat within it.
    pub fn next_txn_id(&self) -> u64 {
        self.next_txn.load(Ordering::Acquire)
    }

    /// Appends a redo record and returns its sequence number.
    ///
    /// `commit` marks this as the last record of `txn`. The bytes are in the log
    /// file when this returns but not yet on stable storage; pass the sequence
    /// to [`Wal::commit_through`] for that.
    pub fn log(&self, txn: u64, file_id: u64, offset: u64, bytes: &[u8]) -> io::Result<u64> {
        self.log_from(txn, file_id, offset, bytes, Incarnation::UNFENCED)
    }

    /// [`Wal::log`] for a file's writer born at `born`: refused, and nothing
    /// logged, when the file was deleted since (see [`Wal::forget_files`]).
    ///
    /// A write longer than a record is several ([`record_payloads`]). An error
    /// may come after some of them: `txn` must not commit then, and without
    /// its marker they replay as nothing.
    pub fn log_from(
        &self,
        txn: u64,
        file_id: u64,
        offset: u64,
        bytes: &[u8],
        born: Incarnation,
    ) -> io::Result<u64> {
        let mut last = 0;
        for (at, part) in record_payloads(offset, bytes) {
            last = self.log_at(txn, file_id, at, part, None, born)?.0;
        }
        Ok(last)
    }

    /// As [`Wal::log`], but also reports the payload's offset within the log.
    ///
    /// `pending_path` registers the record as an in-place overwrite to be
    /// applied at commit. It is passed in rather than registered by the caller
    /// afterwards because the registration must happen under the *same* writer
    /// lock that framed the record — see the comment at the registration site.
    fn log_at(
        &self,
        txn: u64,
        file_id: u64,
        offset: u64,
        bytes: &[u8],
        pending_path: Option<PathBuf>,
        born: Incarnation,
    ) -> io::Result<(u64, u64)> {
        self.refuse_if_contested(file_id)?;
        if bytes.len() > MAX_RECORD_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("WAL record payload of {} bytes is too large", bytes.len()),
            ));
        }

        let header = record_header(txn, file_id, offset, bytes);

        // Header and payload go out under one lock, and as one `writev`: one
        // system call per record instead of two. Under the lock either way, so
        // no concurrent writer can interleave between them.
        let (seq, payload_at) = {
            let mut file = self.writer.lock();
            self.refuse_if_fenced_locked(file_id, born)?;
            let record_at = self.write_pos.load(Ordering::Relaxed);
            self.append_locked(&mut file, &mut [io::IoSlice::new(&header), io::IoSlice::new(bytes)])?;
            self.mark_dirty_locked(file_id);
            self.write_pos.store(
                record_at + (HEADER_LEN + bytes.len()) as u64,
                Ordering::Relaxed,
            );
            // Bumped while the lock is held, so the counter can never run ahead
            // of the bytes it stands for.
            let seq = self.issued.fetch_add(1, Ordering::AcqRel) + 1;
            let payload_at = record_at + HEADER_LEN as u64;

            // Registered under the writer lock, not after releasing it.
            //
            // A pending overwrite stores an offset *into the log* and reads its
            // payload back from there at commit. `checkpoint` truncates the log
            // and skips itself while `pending_count` is non-zero — but if the
            // counter were bumped after this lock were released, a checkpoint
            // could read the counter as zero, take this same lock, and truncate
            // between the two. The offset recorded below would then point past
            // EOF and the commit would fail with "failed to fill whole buffer".
            //
            // Doing it here makes appending the record and declaring the
            // dependency on it a single atomic step against the truncation.
            if let Some(path) = pending_path {
                let mut pending = self.pending.lock();
                let entry = pending.entry(txn).or_default();
                if entry.is_empty() {
                    self.pending_count.fetch_add(1, Ordering::AcqRel);
                }
                let path = match entry.last() {
                    Some(last) if *last.path == *path => last.path.clone(),
                    _ => path.into(),
                };
                entry.push(PendingWrite {
                    path,
                    file_id,
                    born,
                    offset,
                    log_offset: payload_at,
                    len: bytes.len(),
                    inline: (bytes.len() <= INLINE_PENDING_MAX).then(|| bytes.into()),
                });
                self.pending_bytes
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }

            (seq, payload_at)
        };

        self.bytes_since_checkpoint
            .fetch_add((HEADER_LEN + bytes.len()) as u64, Ordering::Relaxed);

        Ok((seq, payload_at))
    }

    /// Refuses a record of a file deleted since its writer opened it. Under the
    /// writer lock, as the fence is taken: either the record precedes the
    /// barrier and is voided by it, or it is refused.
    fn refuse_if_fenced_locked(&self, file_id: u64, born: Incarnation) -> io::Result<()> {
        if self.fences.read().get(&file_id).is_some_and(|fence| fence.refuses_record(born)) {
            return Err(io::Error::other(format!(
                "refusing a log record for file id {file_id}: its file was deleted after \
                 this writer opened it, and the record would replay into the next file \
                 of that name"
            )));
        }
        Ok(())
    }

    /// Logs several writes to one file, each an offset and a length, whose
    /// bytes follow one another in `bytes`: the records [`Wal::log_from`] would
    /// log of them in turn, by one system call. On an error none is logged.
    /// Each is far below a record's size.
    pub(crate) fn log_run_from(
        &self,
        txn: u64,
        file_id: u64,
        writes: &[(u64, u32)],
        bytes: &[u8],
        born: Incarnation,
    ) -> io::Result<()> {
        self.refuse_if_contested(file_id)?;
        let mut framed = Vec::with_capacity(HEADER_LEN * writes.len() + bytes.len());
        let mut rest = bytes;
        for (offset, len) in writes {
            let Some((part, after)) = rest.split_at_checked(*len as usize).filter(|(part, _)| part.len() <= MAX_RECORD_PAYLOAD) else {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "WAL records do not fit their bytes"));
            };
            framed.extend_from_slice(&record_header(txn, file_id, *offset, part));
            framed.extend_from_slice(part);
            rest = after;
        }
        {
            let mut file = self.writer.lock();
            self.refuse_if_fenced_locked(file_id, born)?;
            let record_at = self.write_pos.load(Ordering::Relaxed);
            self.append_locked(&mut file, &mut [io::IoSlice::new(&framed)])?;
            self.mark_dirty_locked(file_id);
            self.write_pos.store(record_at + framed.len() as u64, Ordering::Relaxed);
            self.issued.fetch_add(writes.len() as u64, Ordering::AcqRel);
        }
        self.bytes_since_checkpoint.fetch_add(framed.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Logs an in-place overwrite, holding the data-file write until commit.
    ///
    /// This is the "write-ahead" in write-ahead log, and it matters for
    /// overwrites. An append that is cut short leaves garbage past the old end
    /// of file, which replay overwrites when the append committed and nothing
    /// removes when it did not: harmless only in a file whose readers find
    /// records through something the log does account for (row bytes through
    /// pointers). The schema sidecars are read record by record, so they are
    /// appended through here, in place at their end
    /// ([`crate::core::torn_tail::SidecarWrites`]). An *overwrite* that is cut
    /// short has already destroyed the previous bytes, and a redo-only log has
    /// no undo record to put them back — so the data file must not be touched
    /// until the record describing the new bytes is durable.
    pub fn log_in_place(
        &self,
        txn: u64,
        file_id: u64,
        offset: u64,
        bytes: &[u8],
    ) -> io::Result<u64> {
        self.log_in_place_from(txn, file_id, offset, bytes, Incarnation::UNFENCED)
    }

    /// [`Wal::log_in_place`] for a file's writer born at `born`; see
    /// [`Wal::log_from`].
    pub fn log_in_place_from(
        &self,
        txn: u64,
        file_id: u64,
        offset: u64,
        bytes: &[u8],
        born: Incarnation,
    ) -> io::Result<u64> {
        // Resolved before the record is written: failing afterwards would
        // leave a logged overwrite that nothing is tracking.
        let path = self.files.lock().get(&file_id).cloned();
        let Some(path) = path else {
            return Err(io::Error::other(format!(
                "WAL has no path registered for file id {file_id}"
            )));
        };

        let mut path = Some(path);
        let mut last = 0;
        let mut parts = record_payloads(offset, bytes).peekable();
        while let Some((at, part)) = parts.next() {
            let path = if parts.peek().is_some() { path.clone() } else { path.take() };
            last = self.log_at(txn, file_id, at, part, path, born)?.0;
        }
        Ok(last)
    }

    /// Commits `txn`: makes its records durable, then applies the overwrites it
    /// was holding back.
    pub fn commit_txn(&self, txn: u64) -> io::Result<()> {
        // A marker record, rather than a flag on the transaction's last data
        // record. A statement touching many rows cannot know in advance which
        // write will turn out to be its last — a row may be skipped — and
        // guessing wrong would leave the whole statement uncommitted.
        self.finish_txn(txn, false).map(|_| ())
    }

    /// Commits `txn`, leaving its `fdatasync` to [`Wal::sync_pending`].
    ///
    /// For the row write path, where one statement commits many transactions
    /// and the caller takes a single sync before reporting success. Everything
    /// else — the transaction *outcome* records above all — uses `commit_txn`,
    /// whose contract is that it is durable when it returns.
    ///
    /// A transaction holding in-place payloads syncs regardless: those may only
    /// be applied over the old bytes once the record describing them is on
    /// disk, and that is not something a later sync can repair.
    pub fn commit_txn_deferred(&self, txn: u64) -> io::Result<()> {
        self.finish_txn(txn, true).map(|_| ())
    }

    /// Commits `txn` without syncing, and hands back its commit marker's
    /// sequence so the caller can take the sync itself.
    ///
    /// For a caller that must write its record under a lock but must *not* hold
    /// that lock across the `fdatasync` — [`crate::core::mvcc::status::StatusLog`]
    /// is the one that matters. Passing the returned sequence to
    /// [`Wal::commit_through`] after dropping the lock is what lets concurrent
    /// committers collapse into one sync instead of queueing one each.
    pub fn commit_txn_deferred_seq(&self, txn: u64) -> io::Result<u64> {
        self.finish_txn(txn, true)
    }

    /// [`Wal::commit_txn_deferred`], asking `ahead` for one more record to
    /// write between the commit marker and the sync, when this commit syncs:
    /// it returns that record's sequence, and the sync then covers both. The
    /// held overwrites are applied after it, as ever. For
    /// [`crate::core::mvcc::commit_ahead`].
    pub fn commit_txn_deferred_with(
        &self,
        txn: u64,
        ahead: &dyn Fn(&Wal) -> io::Result<Option<u64>>,
    ) -> io::Result<()> {
        self.finish_txn_with(txn, true, Some(ahead)).map(|_| ())
    }

    fn finish_txn(&self, txn: u64, defer: bool) -> io::Result<u64> {
        self.finish_txn_with(txn, defer, None)
    }

    fn finish_txn_with(
        &self,
        txn: u64,
        defer: bool,
        ahead: Option<&dyn Fn(&Wal) -> io::Result<Option<u64>>>,
    ) -> io::Result<u64> {
        // Checked up front so a poisoned log refuses promptly, rather than
        // accepting commits that would fail later at the sync.
        //
        // Poisoning is permanent and terminal: once set, the database is not
        // taking durable commits again for the life of the process. So this is
        // one of the safest `unlikely` calls in the tree, and it pairs with the
        // padding on `poisoned` — the load stays in L1, and the branch that
        // follows it stays out of the fall-through path.
        if unlikely(self.poisoned.load(Ordering::Acquire)) {
            return Err(self.poisoned_error());
        }

        let seq = match self.log_commit_marker(txn) {
            Ok(seq) => seq,
            Err(e) => {
                // No marker reached the log (cut back cleanly, or the log is
                // poisoned and replay stops at the torn bytes), so `txn` is
                // uncommitted and none of its held overwrites were applied.
                // The caller may not abort after a failed commit, so nobody
                // else will ever take its entry out of `pending`: left there,
                // `pending_count` stayed raised, every later checkpoint
                // declined and the log grew until restart, long after the
                // condition that failed the write had cleared.
                self.abort_txn(txn);
                return Err(e);
            }
        };

        // The common case, and worth not taking a lock for: nothing anywhere is
        // holding payloads, so this commit is certainly append-only. Hinted
        // `likely` to say so — appends never register pending payloads, so the
        // counter is zero for every workload that is not doing in-place
        // overwrites, and this early return is then the whole function.
        if likely(defer && self.pending_count.load(Ordering::Acquire) == 0) {
            self.pending_sync.fetch_max(seq, Ordering::AcqRel);
            return Ok(seq);
        }

        // Whether this transaction holds payloads that have to be applied over
        // existing bytes. Taken before the flush decision, because the two
        // answers differ: an in-place apply may only start once the record
        // describing it is durable.
        let held = {
            let mut pending = self.pending.lock();
            pending.remove(&txn)
        };

        if defer && held.is_none() {
            self.pending_sync.fetch_max(seq, Ordering::AcqRel);
            return Ok(seq);
        }

        // A record the caller wants durable with this commit, written after
        // the marker and before the sync, so the one sync covers both.
        let through = match ahead.map(|ahead| ahead(self)) {
            None | Some(Ok(None)) => Ok(seq),
            Some(Ok(Some(more))) => Ok(seq.max(more)),
            Some(Err(e)) => Err(e),
        };
        if let Err(e) = through.and_then(|through| self.commit_through(through)) {
            // The entry left `pending` above, so `abort_txn` can no longer
            // find it: give its claim back here, or `pending_count` stays
            // raised and every later checkpoint declines.
            if let Some(held) = held {
                let bytes: u64 = held.iter().map(|w| w.len as u64).sum();
                self.pending_bytes.fetch_sub(bytes, Ordering::Relaxed);
                self.pending_count.fetch_sub(1, Ordering::AcqRel);
            }
            return Err(e);
        }

        let Some(held) = held else {
            return Ok(seq);
        };

        // `pending_count` stays raised until the payloads below have been read
        // back out of the log, and is dropped by this guard however we leave.
        //
        // It is the only thing stopping `checkpoint` from truncating the log,
        // and these reads are *from* the log. Decrementing at the point the
        // entry left the map — before the loop rather than after it — released
        // the claim while the payloads were still needed, so a checkpoint could
        // truncate mid-apply and the read would come back short. That is the
        // wider of the two windows that produced "failed to fill whole buffer";
        // it stays open for as long as the apply takes, rather than for the few
        // instructions between framing a record and registering it.
        struct Claim<'a>(&'a AtomicU64);
        impl Drop for Claim<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let _claim = Claim(&self.pending_count);

        // Only now is it safe to disturb the old bytes: the record describing
        // them is durable, so if we die partway replay finishes the job.
        //
        // A failure here is past the point of no return. The commit marker is
        // durable, so the transaction *is* committed, and the log is now the
        // only copy of these bytes: the data file has some, none or a torn
        // part of them. Returning the error alone left the log free to be
        // checkpointed — and a checkpoint drops the only redo copy, after
        // which the data file keeps whatever the failed apply left behind.
        // Poisoning keeps the log, so a restart replays it, and refuses every
        // later commit rather than building on bytes that are not there.
        let voided = match self.apply_held(held) {
            Ok(voided) => voided,
            Err(e) => {
                self.poison(format!(
                    "applying a committed in-place write of transaction {} failed: {}",
                    txn, e
                ));
                return Err(e);
            }
        };
        // Writes to a file deleted since they were logged went nowhere: the
        // table they belonged to is gone, and replay voids their records too.
        // Not a poisoning failure, since the log and every file still agree,
        // but the caller wrote to a table that no longer exists and must not
        // be told it succeeded.
        if voided > 0 {
            return Err(io::Error::other(format!(
                "{voided} in-place write(s) of transaction {txn} were not applied: their file \
                 was deleted (its table dropped, renamed or moved) after they were logged"
            )));
        }

        Ok(seq)
    }

    /// Copies each held overwrite's payload from the log into its data file,
    /// and returns how many it skipped because their file was deleted since
    /// they were logged.
    ///
    /// The fence [`Wal::forget_files`] takes refuses records framed after the
    /// barrier. A write framed before it was already held here, and its
    /// commit could come after the drop that took the fence, after the files
    /// were deleted and a table of that name created again. Opened by path,
    /// the apply then wrote the dropped table's bytes into the new table's
    /// file, or created the file again, holding them, when nothing had taken
    /// the name. Replay voids such a record (it precedes the barrier), so the
    /// apply skips it too, once the barrier has committed (see
    /// [`Fence::voids_apply`]). Checked and opened under the fences read
    /// lock, and `forget_files` marks a barrier committed under the write
    /// lock before it returns, so before its caller deletes anything: either
    /// the committed fence is seen, or the file is opened before the
    /// deletion, and the write lands in the file it was logged for.
    fn apply_held(&self, held: Vec<PendingWrite>) -> io::Result<usize> {
        // Released up front for every entry, so an apply that fails partway
        // does not leave the remainder counted forever.
        let held_bytes: u64 = held.iter().map(|w| w.len as u64).sum();
        self.pending_bytes.fetch_sub(held_bytes, Ordering::Relaxed);

        let mut log_reader: Option<File> = None;
        let mut buf: Vec<u8> = Vec::new();
        let mut voided = 0usize;

        for w in held {
            // Persistent indexes §11: an in-place apply failing after its
            // commit marker is durable (the log is poisoned by the caller).
            #[cfg(any(test, feature = "index_store_failpoints"))]
            crate::core::power_loss::failpoint::hit("apply_held_fails_then_shutdown", &w.path)?;
            // A large payload is already on stable storage in the log, so it
            // is read back from there rather than kept as a second copy in
            // memory; a small one was kept (`PendingWrite::inline`).
            let payload: &[u8] = match &w.inline {
                Some(bytes) => bytes,
                None => {
                    let reader = match log_reader {
                        Some(ref mut f) => f,
                        None => {
                            log_reader = Some(File::open(&self.path)?);
                            log_reader.as_mut().expect("just opened")
                        }
                    };
                    buf.clear();
                    buf.resize(w.len, 0);
                    reader.seek(SeekFrom::Start(w.log_offset))?;
                    reader.read_exact(&mut buf)?;
                    &buf
                }
            };

            // `create(true)`, to match what recovery does with the very same
            // record at line ~830. Without it the first in-place write to a
            // file that does not exist yet failed with `NotFound` — and since
            // `write_data` has no way to report, the write was simply lost.
            //
            // That is not a hypothetical: a table's filter sidecar is created
            // by its first checkpoint, which is an in-place write at offset 0,
            // so filter checkpoints never reached disk at all while a WAL was
            // enabled. Replaying the log after a crash would have created the
            // file correctly, which is what made the two paths disagree.
            let (existed, f, seq) = {
                let fences = self.fences.read();
                if fences
                    .get(&w.file_id)
                    .is_some_and(|fence| fence.voids_apply(w.born))
                {
                    voided += 1;
                    continue;
                }
                self.apply_target(&w.path)?
            };
            // As one step to anyone reading the file meanwhile: these bytes
            // are rewritten in place under readers (`inplace_seq`).
            {
                use crate::core::pos_io::FileExt;
                seq.write(w.offset + payload.len() as u64, || f.write_all_at(payload, w.offset))?;
            }
            // A new file is only durable once its directory entry is.
            if !existed {
                sync_parent_dir(&w.path)?;
            }
        }

        Ok(voided)
    }

    /// The file at `path` open for an in-place write, with its reader
    /// sequence, and whether it existed. A file that does not exist is
    /// created, as recovery does with the same record.
    ///
    /// Opened for each apply and closed after it. Keeping these open between
    /// applies saved two system calls a stamp, and held a descriptor per
    /// table outside the open budget (`partition::lazy`), past a schema
    /// change that should have given the table's descriptors back; a
    /// versioned stamp no longer comes here at all
    /// (`StorageIO::write_data_txn_ahead`).
    fn apply_target(
        &self,
        path: &Path,
    ) -> io::Result<(bool, File, Arc<crate::core::storage_providers::inplace_seq::InPlaceSeq>)> {
        // `create(true)`, to match what recovery does with the very same
        // record. Without it the first in-place write to a file that does
        // not exist yet failed with `NotFound`, and since `write_data` has no
        // way to report, the write was simply lost: a table's filter sidecar
        // is created by its first checkpoint, an in-place write at offset 0.
        let existed = path.exists();
        let file = File::options().read(true).write(true).create(true).open(path)?;
        let seq = crate::core::storage_providers::inplace_seq::for_file(&file, &path.to_string_lossy());
        Ok((existed, file, seq))
    }

    /// Returns once every record up to `seq` is on stable storage.
    ///
    /// Concurrent callers collapse into a single flush: the flusher reads the
    /// issued counter *before* flushing and publishes it afterwards, claiming
    /// every record written so far rather than only its own.
    pub fn commit_through(&self, seq: u64) -> io::Result<()> {
        if unlikely(self.poisoned.load(Ordering::Acquire)) {
            return Err(self.poisoned_error());
        }

        if self.durable.load(Ordering::Acquire) >= seq {
            return Ok(()); // an earlier flush already covered us
        }

        // Everything from here can park the thread for an fsync — the leader
        // in `sync_data`, every follower on `gate`. Called from a statement on
        // a runtime worker, that parked the worker and every task queued on
        // it: with as many concurrent committers as workers, reads stalled for
        // whole syncs. See [`blocking_io`].
        let synced = blocking_io(|| self.commit_through_slow(seq));
        // Every error is a poisoned log (V4). An error that left the log
        // unpoisoned leaves a commit marker in the file that the next
        // committer's sync makes durable, so replay applies a write its caller
        // was told failed — and a snapshot barrier that trusts an `Ok` after
        // it would capture memory that never saw that write.
        debug_assert!(
            synced.is_ok() || self.is_poisoned(),
            "commit_through returned an error without poisoning the log: {:?}",
            synced
        );
        synced
    }

    /// The part of [`Wal::commit_through`] that may block: waiting for the
    /// gate, and the flush itself. Order and protocol are exactly the ones
    /// `commit_through` always had; only the thread it blocks changed.
    fn commit_through_slow(&self, seq: u64) -> io::Result<()> {
        #[cfg(test)]
        self.gate_arrivals.fetch_add(1, Ordering::AcqRel);
        let _gate = self.gate.lock();

        if self.durable.load(Ordering::Acquire) >= seq {
            return Ok(()); // covered while we waited for the gate
        }
        // Checked again under the gate: the leader this caller queued behind
        // may have failed its sync and poisoned the log after the check in
        // `commit_through`. A second sync could then return `Ok` over pages the
        // kernel dropped with that error, acknowledging a commit on a log in
        // an unknown state (V4).
        if unlikely(self.poisoned.load(Ordering::Acquire)) {
            return Err(self.poisoned_error());
        }

        let covered = self.issued.load(Ordering::Acquire);

        let handle = {
            let mut slot = self.sync_handle.lock();
            match &*slot {
                Some(h) => h.clone(),
                None => {
                    // A fallback only: `Wal::open` and every keep-tail
                    // checkpoint install the handle (R7), so only a test that
                    // clears it gets here.
                    //
                    // Fails as a sync does, by poisoning. Whoever waits here
                    // already has its commit marker in the file, and the next
                    // sync anyone takes makes it durable: returning the error
                    // alone told the committer its transaction failed (a
                    // drop, that its barrier could never commit, so it put
                    // the table back) while a crash then replayed it as
                    // committed.
                    #[cfg(test)]
                    self.lazy_opens.fetch_add(1, Ordering::Relaxed);
                    #[cfg(test)]
                    let opened = if test_hooks::FAIL_SYNC_OPEN.with(|f| f.replace(false)) {
                        Err(io::Error::other("injected failure to open the log's sync handle"))
                    } else {
                        File::options().read(true).write(true).open(&self.path)
                    };
                    #[cfg(not(test))]
                    let opened = File::options().read(true).write(true).open(&self.path);
                    let h = match opened {
                        Ok(file) => Arc::new(file),
                        Err(e) => {
                            self.poison(format!("opening the log to sync it failed: {}", e));
                            return Err(e);
                        }
                    };
                    *slot = Some(h.clone());
                    h
                }
            }
        };

        // `sync_data`: the log only needs its bytes and length durable to be
        // replayable. Timestamps would cost an extra journal transaction.
        //
        // A failed flush is not retried. On Linux the kernel may drop the dirty
        // pages after reporting the error, so a second call could return success
        // while the data is gone. Poisoning instead makes every later commit
        // fail loudly rather than silently downgrading durability.
        // The records written so far, not the file's length: the padding
        // past them is not what this sync is for, and a crash harness that
        // cut the log at the file's length would keep every record written
        // after it. Read before the sync is issued, so it never claims more
        // than the sync covers.
        let _synced = crate::core::sync_audit::note_extent("wal.log", &self.path, self.write_pos.load(Ordering::Relaxed));
        let warn_ms = SLOW_SYNC_WARN_MS.load(Ordering::Relaxed);
        let started = (warn_ms != 0).then(std::time::Instant::now);
        #[cfg(test)]
        let synced = match test_hooks::take_log_sync_failure(&self.path) {
            Some(errno) => Err(io::Error::from_raw_os_error(errno)),
            None => handle.sync_data(),
        };
        #[cfg(not(test))]
        let synced = handle.sync_data();
        if let Some(started) = started {
            self.note_sync(started.elapsed(), warn_ms);
        }
        if let Err(e) = synced {
            self.poison(format!("fdatasync of the log failed: {}", e));
            return Err(e);
        }

        self.durable.fetch_max(covered, Ordering::AcqRel);
        Ok(())
    }

    /// Forces out every commit whose sync was deferred.
    ///
    /// Group commit: a transaction that only *appends* — every `INSERT` — writes
    /// its commit marker and returns without an `fdatasync`, and the sync is
    /// taken once here, at the point the caller is about to report success. One
    /// `fdatasync` costs about four milliseconds on a consumer SSD, so paying
    /// it per row put a hard ceiling of roughly 260 rows a second on bulk
    /// loading: 17,468 rows took 67 seconds, and wrapping them in an explicit
    /// transaction changed nothing because the sync was per row rather than per
    /// commit.
    ///
    /// Durability is unchanged, because *this* is the point durability is
    /// promised. Nothing tells a client its statement succeeded before this has
    /// run; inside an explicit block nothing is promised until `COMMIT`, which
    /// is the other place it runs.
    pub fn sync_pending(&self) -> io::Result<()> {
        let owed = self.pending_sync.load(Ordering::Acquire);
        if owed == 0 || self.durable.load(Ordering::Acquire) >= owed {
            return Ok(());
        }
        self.commit_through(owed)
    }

    /// Makes every record issued so far durable, refusing a poisoned log
    /// first: an index snapshot's barrier (docs/persistent-indexes.md §3
    /// step 4, RV4, P26). Never [`Wal::sync_pending`], which returns `Ok` on
    /// a poisoned log that owes nothing, so a snapshot would be captured
    /// over memory a failed commit left without its key.
    pub fn sync_issued(&self) -> io::Result<()> {
        if unlikely(self.poisoned.load(Ordering::Acquire)) {
            return Err(self.poisoned_error());
        }
        self.commit_through(self.issued.load(Ordering::Acquire))
    }

    /// The sequence of the newest record written, synced or not: once
    /// [`Wal::durable_through`] reaches it, everything logged before the call
    /// is on stable storage. For a caller that may act on a commit only when
    /// the records before this point are durable, whoever syncs them.
    pub fn issued_through(&self) -> u64 {
        self.issued.load(Ordering::Acquire)
    }

    /// Highest commit sequence assigned so far.
    pub fn commit_lsn(&self) -> u64 {
        self.commit_lsn.load(Ordering::Acquire)
    }

    /// Keeps every checkpoint from discarding the log until the returned
    /// hold is dropped, after waiting out one already running.
    ///
    /// For a copy of the database taken while writes run (`CREATE BRANCH`):
    /// a record logged after the copy read its file is only in the log, and a
    /// checkpoint would discard it. With the hold, the log at the end of the
    /// copy holds every record since the last truncation, which is everything
    /// the copied files may lack. Commits carry on meanwhile; the log only
    /// grows. Blocking (it may wait for a checkpoint's flushes): call it off
    /// the async runtime.
    pub fn hold_checkpoints(self: &Arc<Self>) -> CheckpointHold {
        self.checkpoint_holds.fetch_add(1, Ordering::SeqCst);
        while self.checkpointing.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        CheckpointHold { wal: self.clone() }
    }

    /// Whether a copy of the files is being taken under a [`CheckpointHold`].
    pub fn checkpoints_held(&self) -> bool {
        self.checkpoint_holds.load(Ordering::SeqCst) != 0
    }

    /// Copies the log as it stands into `to`, whole records only, and returns
    /// the commit sequence it reaches.
    ///
    /// The extent is read under the writer lock, so every record before it
    /// is complete in the file; the copy itself runs with the lock released,
    /// and anything appended meanwhile is cut off. Only meaningful under a
    /// [`CheckpointHold`]: a checkpoint replacing the file mid-copy would
    /// hand back a different log.
    pub fn copy_log_to(&self, to: &Path) -> io::Result<u64> {
        let (end, lsn) = {
            let mut file = self.writer.lock();
            file.flush()?;
            (
                self.write_pos.load(Ordering::Acquire),
                self.commit_lsn.load(Ordering::Acquire),
            )
        };
        std::fs::copy(&self.path, to)?;
        let copied = File::options().write(true).open(to)?;
        if copied.metadata()?.len() > end {
            copied.set_len(end)?;
        }
        copied.sync_data()?;
        Ok(lsn)
    }

    /// Writes `bufs` at the append point, which the caller holds the writer
    /// lock for, and leaves the file exactly as it was if that fails.
    ///
    /// A failed write can still have put part of the record in the file — a
    /// short write on a full disk, EIO midway — and moved the cursor past
    /// `write_pos`. Left there, the next record lands *after* the partial
    /// one, so replay stops at the garbage and never reaches it, and every
    /// offset `write_pos` hands out (an in-place payload's `log_offset`)
    /// points at the wrong bytes. So the file is cut back to `write_pos` and
    /// the cursor moved there, and the caller's statement fails. If even that
    /// fails the log can no longer be trusted, and it is poisoned: the torn
    /// record would hide every later commit from recovery, including ones
    /// already acknowledged, and nothing here can repair that.
    ///
    /// A failure that *was* cut back does not poison. The log is then exactly
    /// as it was before the write, every record in it still replays, and only
    /// the statement that wrote it has lost anything.
    fn append_locked(&self, file: &mut File, bufs: &mut [io::IoSlice<'_>]) -> io::Result<()> {
        let at = self.write_pos.load(Ordering::Relaxed);
        let framed: u64 = bufs.iter().map(|b| b.len() as u64).sum();
        self.reserve_locked(file, at, framed);
        // The padding's positional write moved the cursor the record is
        // written through (Windows only; see `write_zeros_at`).
        #[cfg(not(unix))]
        file.seek(SeekFrom::Start(at))?;
        #[cfg(test)]
        let written = match test_hooks::SHORT_WAL_WRITE.with(|h| h.take()) {
            Some(keep) => {
                let all: Vec<u8> = bufs.iter().flat_map(|b| b.iter().copied()).collect();
                file.write_all(&all[..keep.min(all.len())])?;
                Err(io::Error::other("injected short WAL write"))
            }
            None => write_all_vectored(file, bufs),
        };
        #[cfg(not(test))]
        let written = write_all_vectored(file, bufs);
        if let Err(e) = written {
            #[cfg(test)]
            let rolled_back = if test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.replace(false)) {
                Err(io::Error::other("injected failure to cut the log back"))
            } else {
                file.set_len(at)
                    .and_then(|()| file.seek(SeekFrom::Start(at)).map(|_| ()))
            };
            #[cfg(not(test))]
            let rolled_back = file
                .set_len(at)
                .and_then(|()| file.seek(SeekFrom::Start(at)).map(|_| ()));
            match rolled_back {
                // The cut took the padding past the record with it.
                Ok(()) => self.allocated.store(at, Ordering::Relaxed),
                Err(cut) => self.poison(format!(
                    "appending to the log failed ({}) and the partial record could not be cut \
                     back: {}",
                    e, cut
                )),
            }
            return Err(e);
        }
        // A record past the padding (a large one, or padding that is off or
        // failed) grew the file itself.
        self.allocated.fetch_max(at + framed, Ordering::Relaxed);
        Ok(())
    }

    /// Puts a chunk of zeros ahead of the append point when a record of
    /// `need` bytes at `at` would otherwise grow the file, so that it and the
    /// records after it overwrite blocks the file already owns (see
    /// [`crate::WAL_PREALLOC_BYTES`] for what that buys). Call under the
    /// writer lock.
    ///
    /// The zeros need no sync of their own. They are written before the
    /// record, and the `fdatasync` that makes the record durable flushes
    /// them with it; until then a power cut may keep any of them or none,
    /// and all replay asks of the bytes past the last record is that they
    /// are not a record. Zeros are not (the magic is wrong), and whatever
    /// else a crash leaves there is a torn tail, as it was before.
    ///
    /// Best effort: no commit fails for want of padding. If the zeros cannot
    /// be written the log grows by its appends as it always did, and nothing
    /// tries again until the log is next discarded. A record of a chunk or
    /// more is not padded for: writing it twice would cost more than the
    /// journal commit it saves.
    fn reserve_locked(&self, file: &File, at: u64, need: u64) {
        {
            let chunk = self.prealloc.load(Ordering::Relaxed);
            let allocated = self.allocated.load(Ordering::Relaxed);
            if chunk == 0
                || need >= chunk
                || at + need <= allocated
                || self.prealloc_failed.load(Ordering::Relaxed)
            {
                return;
            }
            // From the end of the file, never from `at`: what lies between
            // the two is zeros already.
            #[cfg(test)]
            let filled = if test_hooks::FAIL_PREALLOC.with(|f| f.replace(false)) {
                Err(io::Error::other("injected failure to extend the log"))
            } else {
                write_zeros_at(file, allocated, chunk)
            };
            #[cfg(not(test))]
            let filled = write_zeros_at(file, allocated, chunk);
            match filled {
                Ok(()) => {
                    self.allocated.store(allocated + chunk, Ordering::Relaxed);
                    #[cfg(test)]
                    test_hooks::PREALLOCS.with(|n| n.set(n.get() + 1));
                }
                Err(e) => {
                    self.prealloc_failed.store(true, Ordering::Relaxed);
                    // However much of the chunk landed is zeros past the end.
                    if let Ok(meta) = file.metadata() {
                        self.allocated.fetch_max(meta.len(), Ordering::Relaxed);
                    }
                    log::warn!(
                        "Could not extend {} with {} bytes of zeros ({}); it grows by its \
                         appends until its next checkpoint",
                        self.path.display(),
                        chunk,
                        e
                    );
                }
            }
        }
    }

    /// Sets this log's padding chunk, whatever the process-wide setting
    /// ([`crate::WAL_PREALLOC_BYTES`]); 0 turns padding off for it. Padding
    /// already written stays until the log is next cut.
    ///
    /// For a caller that opens a log of its own, and for tests: one that
    /// flipped the process-wide setting would change every log its siblings
    /// have open.
    pub fn set_prealloc(&self, bytes: u64) {
        let _writer = self.writer.lock();
        self.prealloc.store(bytes, Ordering::Relaxed);
    }

    /// Moves the append point of a log recovery kept to `at`, the end of the
    /// records recovery itself read: one scan decides both what was replayed
    /// and where the next record goes.
    fn resume_at(&self, at: u64) -> io::Result<()> {
        let mut file = self.writer.lock();
        if self.write_pos.load(Ordering::Relaxed) != at {
            file.seek(SeekFrom::Start(at))?;
            self.write_pos.store(at, Ordering::Relaxed);
            self.bytes_since_checkpoint.store(at, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Notes that a record for `file_id` is in the live log. Call under the
    /// writer lock, after the record is written.
    #[inline]
    fn mark_dirty_locked(&self, file_id: u64) {
        if file_id == u64::MAX || self.last_dirty.load(Ordering::Relaxed) != file_id {
            self.dirty.lock().ids.insert(file_id);
            self.last_dirty.store(file_id, Ordering::Relaxed);
        }
    }

    /// The [`FLAG_TIME`] record to frame before commit `lsn`'s marker, when
    /// commits are stamped and this one's millisecond is not the last
    /// stamp's. Under the writer lock; [`Wal::stamped_locked`] records it
    /// once written.
    fn stamp_due_locked(&self, lsn: u64) -> Option<[u8; HEADER_LEN]> {
        if !commit_times() {
            return None;
        }
        let last = self.last_stamp_micros.load(Ordering::Relaxed);
        let now = now_micros().max(last);
        (now / 1000 != last / 1000).then(|| time_header(now, lsn))
    }

    /// Records a [`Wal::stamp_due_locked`] stamp as written.
    fn stamped_locked(&self, stamp: &Option<[u8; HEADER_LEN]>) {
        if let Some(t) = stamp {
            self.last_stamp_micros.store(u64::from_le_bytes(t[8..16].try_into().unwrap()), Ordering::Relaxed);
        }
    }

    /// Writes the zero-payload record that marks `txn` as committed.
    fn log_commit_marker(&self, txn: u64) -> io::Result<u64> {
        self.log_commit_marker_at(txn).map(|(seq, _)| seq)
    }

    /// [`Wal::log_commit_marker`], with the commit sequence the marker carries
    /// as well: `(sync sequence, commit LSN)`.
    fn log_commit_marker_at(&self, txn: u64) -> io::Result<(u64, u64)> {
        let (seq, lsn) = {
            let mut file = self.writer.lock();
            // Assigned under the writer lock, so commit sequences reach the
            // file in order and `commit_lsn` read under that lock names every
            // marker already written — what a checkpoint records as staged.
            let lsn = self.commit_lsn.fetch_add(1, Ordering::AcqRel) + 1;
            let header = marker_header(txn, lsn);
            let stamp = self.stamp_due_locked(lsn);
            let mut bufs: [io::IoSlice<'_>; 2] = match &stamp {
                Some(t) => [io::IoSlice::new(t), io::IoSlice::new(&header)],
                None => [io::IoSlice::new(&header), io::IoSlice::new(&[])],
            };
            let records = 1 + u64::from(stamp.is_some());
            #[cfg(test)]
            let written = if test_hooks::FAIL_COMMIT_MARKER.with(|f| f.replace(false)) {
                Err(io::Error::other("injected commit-marker failure"))
            } else {
                self.append_locked(&mut file, &mut bufs)
            };
            #[cfg(not(test))]
            let written = self.append_locked(&mut file, &mut bufs);
            if let Err(e) = written {
                // Handed out under this lock, so nothing has taken a later
                // one: give it back rather than leave a hole in the sequence.
                self.commit_lsn.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
            self.stamped_locked(&stamp);
            self.write_pos
                .fetch_add(records * HEADER_LEN as u64, Ordering::Relaxed);
            (self.issued.fetch_add(records, Ordering::AcqRel) + records, lsn)
        };

        self.bytes_since_checkpoint
            .fetch_add(HEADER_LEN as u64, Ordering::Relaxed);

        Ok((seq, lsn))
    }

    /// Logs a single self-contained write and makes it durable.
    pub fn log_and_commit(&self, file_id: u64, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let seq = self.log_with_marker(file_id, offset, bytes)?;
        self.commit_through(seq)
    }

    /// A one-record transaction: the record and its commit marker framed
    /// together and written in one `writev` under one acquisition of the
    /// writer lock, where `log` + `commit_txn` took the lock twice and made
    /// three system calls. Returns the marker's sequence; nothing is synced.
    ///
    /// Equivalent to `begin` + `log` + `commit_txn_deferred_seq` for a
    /// transaction with no in-place payloads — which a fresh transaction
    /// holding one appended record never has — down to the counters: `issued`
    /// rises by two, the marker carrying the second.
    ///
    /// Torn writes: replay reads records in file order and stops at the first
    /// one that is short or fails its CRC (`LogScanner::next`), and only a
    /// marker inside that valid prefix commits anything. A crash mid-write can
    /// therefore leave (a) a partial record — replay stops before it, the
    /// transaction has no marker and is not applied; (b) the whole record and
    /// a partial marker — replay stops at the marker, the record is rolled
    /// back; or (c) both whole. Those are exactly the states two separate
    /// writes could leave, and pages persisted out of order collapse to (a) or
    /// (b) because a gap fails the CRC of the record it falls in.
    fn log_with_marker(&self, file_id: u64, offset: u64, bytes: &[u8]) -> io::Result<u64> {
        self.log_with_marker_flags(0, file_id, offset, bytes)
    }

    /// Cuts `file_id` to `len` bytes in the log, committed and durable: the
    /// caller then shortens the file. Logged first, so a crash between the two
    /// replays the cut rather than records past it (see [`FLAG_TRUNCATE`]).
    pub fn log_truncate(&self, file_id: u64, len: u64) -> io::Result<()> {
        let seq = self.log_with_marker_flags(FLAG_TRUNCATE, file_id, len, &[])?;
        self.commit_through(seq)
    }

    /// Records a generation fence, committed and durable. Returns its commit
    /// sequence.
    pub fn log_fence(&self, kind: FenceKind, generation: &str) -> io::Result<u64> {
        let seq = self.log_with_marker_flags(FLAG_FENCE, 0, kind.code(), generation.as_bytes())?;
        self.commit_through(seq)?;
        let lsn = self.commit_lsn();
        notify_fence(&self.path, kind, generation);
        Ok(lsn)
    }

    fn log_with_marker_flags(&self, flags: u8, file_id: u64, offset: u64, bytes: &[u8]) -> io::Result<u64> {
        // `finish_txn` refuses a poisoned log before writing its marker; this
        // refuses before writing either half, which leaves less behind.
        if unlikely(self.poisoned.load(Ordering::Acquire)) {
            return Err(self.poisoned_error());
        }
        self.refuse_if_contested(file_id)?;
        if bytes.len() > MAX_RECORD_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("WAL record payload of {} bytes is too large", bytes.len()),
            ));
        }
        let txn = self.begin();
        let header = record_header_flagged(flags, txn, file_id, offset, bytes);
        let mut framed = (2 * HEADER_LEN + bytes.len()) as u64;

        let seq = {
            let mut file = self.writer.lock();
            // Under the lock, as in `log_commit_marker`.
            let lsn = self.commit_lsn.fetch_add(1, Ordering::AcqRel) + 1;
            let marker = marker_header(txn, lsn);
            let stamp = self.stamp_due_locked(lsn);
            let extra = u64::from(stamp.is_some());
            framed += extra * HEADER_LEN as u64;
            if let Err(e) = self.append_locked(
                &mut file,
                &mut [
                    io::IoSlice::new(&header),
                    io::IoSlice::new(bytes),
                    io::IoSlice::new(stamp.as_ref().map_or(&[][..], |t| &t[..])),
                    io::IoSlice::new(&marker),
                ],
            ) {
                // As in `log_commit_marker`: no hole in the sequence.
                self.commit_lsn.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
            if flags & FLAG_FENCE == 0 {
                self.mark_dirty_locked(file_id);
            }
            self.write_pos.fetch_add(framed, Ordering::Relaxed);
            self.stamped_locked(&stamp);
            // Two records (three with a stamp), bumped under the lock like
            // their bytes: the marker's sequence is the last.
            self.issued.fetch_add(2 + extra, Ordering::AcqRel) + 2 + extra
        };

        self.bytes_since_checkpoint
            .fetch_add(framed, Ordering::Relaxed);
        Ok(seq)
    }

    /// Logs a single self-contained write and marks it committed, leaving the
    /// `fdatasync` to the caller.
    ///
    /// Returns the commit marker's sequence, for [`Wal::commit_through`]. The
    /// sync is owed to [`Wal::sync_pending`] as well, so a caller that is about
    /// to take one sync for a whole statement can let that cover this too —
    /// which is how an append-only write and the transaction outcome record
    /// that validates it come to cost one `fdatasync` between them rather than
    /// one each.
    pub fn log_and_commit_deferred(
        &self,
        file_id: u64,
        offset: u64,
        bytes: &[u8],
    ) -> io::Result<u64> {
        let seq = self.log_with_marker(file_id, offset, bytes)?;
        // Owed to `sync_pending`, as `finish_txn` records a deferred commit.
        self.pending_sync.fetch_max(seq, Ordering::AcqRel);
        Ok(seq)
    }

    /// Voids every record this log holds for `file_ids`, for a caller about to
    /// delete those files. Durable when it returns.
    ///
    /// A record names its file only by an id hashed from the file's name, so a
    /// file deleted and later created again under that name (a dropped table
    /// recreated, which an `ALTER … ADD COLUMN` rewrite does, or a table
    /// created under a renamed table's old name) has the id and path the old
    /// one had. A replay before the next checkpoint (and every open replays)
    /// wrote the old file's records into the new one, and wherever the new
    /// file was shorter the old bytes came back, rows included.
    ///
    /// Not a checkpoint, though one would void them too: a checkpoint declines
    /// while any transaction holds an in-place write, the dropping one's
    /// included, so it cannot be relied on, and it flushes every file written
    /// since the last one. This is one header per file and one log sync.
    ///
    /// Positional: replay skips the records for these ids that precede the
    /// barrier, whenever their transactions commit, and applies the ones after
    /// it, which belong to whatever file takes the name next. A barrier whose
    /// commit marker is lost voids nothing, which is the state before the call.
    /// A failure that poisoned the log came after the append, so the barrier
    /// may be durable; a failure that did not left nothing that can commit.
    ///
    /// The one sync also makes everything logged before it durable, so a
    /// caller that needs an earlier record of this log durable first (a
    /// catalogue tombstone) owes no sync of its own.
    pub fn forget_files(&self, file_ids: &[u64]) -> io::Result<()> {
        self.forget(file_ids, false)
    }

    /// [`Wal::forget_files`] for a `DROP`, whose barrier is also remembered
    /// for [`Wal::dropped_after`] once it commits.
    ///
    /// Only a drop: a snapshot whose copy finds a file gone may leave it out
    /// when a drop deleted it after the copy began, because a restore empties
    /// that file at the barrier anyway. A rename or a move copies its files
    /// without a log record, so a file one of them took away is in no log to
    /// rebuild it from; it must fail the snapshot rather than vanish from it.
    pub fn forget_dropped_files(&self, file_ids: &[u64]) -> io::Result<()> {
        self.forget(file_ids, true)
    }

    /// Whether a `DROP` barrier for `file_id` committed past commit sequence
    /// `lsn` (see [`Wal::forget_dropped_files`]). Answered only while
    /// checkpoints archive; `false` otherwise.
    pub fn dropped_after(&self, file_id: u64, lsn: u64) -> bool {
        self.dropped_at
            .lock()
            .get(&file_id)
            .is_some_and(|&at| at > lsn)
    }

    /// Forgets the drops committed at or before `lsn`: a snapshot starting
    /// there, and every later one, never asks about them.
    pub fn forget_drops_through(&self, lsn: u64) {
        self.dropped_at.lock().retain(|_, at| *at > lsn);
    }

    fn forget(&self, file_ids: &[u64], dropped: bool) -> io::Result<()> {
        if file_ids.is_empty() {
            return Ok(());
        }
        if unlikely(self.poisoned.load(Ordering::Acquire)) {
            return Err(self.poisoned_error());
        }
        #[cfg(test)]
        if test_hooks::FAIL_FORGET.with(|f| f.get())
            && test_hooks::FORGETS_BEFORE_FAILING.with(|n| {
                let left = n.get();
                n.set(left.saturating_sub(1));
                left == 0
            })
        {
            test_hooks::FAIL_FORGET.with(|f| f.set(false));
            return Err(io::Error::other("injected failure to log a barrier"));
        }
        #[cfg(test)]
        if test_hooks::FAIL_FORGET_IN.with(|p| {
            let mut p = p.borrow_mut();
            let hit = p.as_deref() == Some(self.path.as_path());
            if hit {
                *p = None;
            }
            hit
        }) {
            return Err(io::Error::other("injected failure to log a barrier in this log"));
        }
        let txn = self.begin();
        let headers: Vec<[u8; HEADER_LEN]> =
            file_ids.iter().map(|id| forget_header(txn, *id)).collect();
        let framed = (headers.len() * HEADER_LEN) as u64;
        let fence = {
            let mut file = self.writer.lock();
            let mut bufs: Vec<io::IoSlice<'_>> =
                headers.iter().map(|h| io::IoSlice::new(h)).collect();
            self.append_locked(&mut file, &mut bufs)?;
            // Fenced from here, under the same lock: a writer that opened
            // these files before now cannot log after the barrier, where it
            // would not be voided. Only once the barrier is in the file: a
            // failed append leaves the caller free to keep the table.
            //
            // Pending until the marker is written (see `Fence`). Taken in
            // INCARNATIONS order, so it is the highest pending fence too.
            let fence = INCARNATIONS.fetch_add(1, Ordering::AcqRel);
            let mut fences = self.fences.write();
            for id in file_ids {
                fences.entry(*id).or_default().pending = fence;
            }
            drop(fences);
            // Not marked dirty: a barrier gives a checkpoint nothing to flush.
            self.write_pos.fetch_add(framed, Ordering::Relaxed);
            self.issued
                .fetch_add(headers.len() as u64, Ordering::AcqRel);
            fence
        };
        self.bytes_since_checkpoint
            .fetch_add(framed, Ordering::Relaxed);
        #[cfg(test)]
        if let Some(hook) = test_hooks::AFTER_BARRIER_FENCE.with(|h| h.borrow_mut().take()) {
            hook();
        }
        #[cfg(test)]
        if test_hooks::FAIL_BARRIER_MARKER.with(|f| f.replace(false)) {
            test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(true));
        }
        // Decided by whether the marker was written, never by the outcome
        // of the commit as a whole: a marker in the file commits the barrier
        // at the next sync anyone takes, whatever this call's own sync says.
        //
        // A marker that was not written (cut back cleanly) leaves a barrier
        // that can never commit and voids nothing, so its fences go: the
        // caller puts the table back, and the table's own writers, born
        // before them, would otherwise have every record refused until a
        // restart. Fences of earlier, committed barriers for the same ids
        // stay.
        let (seq, lsn) = match self.log_commit_marker_at(txn) {
            Ok(at) => at,
            Err(e) => {
                self.settle_fences(file_ids, fence, false);
                return Err(e);
            }
        };
        // Committed from here as far as the fences go, before the sync and
        // before the caller deletes anything: see `apply_held`. A sync that
        // fails then poisons the log (see `commit_through_slow`), which is
        // what tells the caller the barrier may be durable.
        self.settle_fences(file_ids, fence, true);
        // Before the caller deletes anything, as the fences are: a snapshot
        // asks only once it has found the file gone.
        if dropped && self.is_archiving() {
            let mut at = self.dropped_at.lock();
            for id in file_ids {
                at.insert(*id, lsn);
            }
        }
        #[cfg(test)]
        if test_hooks::FAIL_BARRIER_SYNC.with(|f| f.replace(false)) {
            self.poison("injected fdatasync failure".to_string());
            return Err(io::Error::other("injected fdatasync failure"));
        }
        self.commit_through(seq)
    }

    /// Settles the pending fence `fence` that [`Wal::forget_files`] took for
    /// `file_ids`: committed, it becomes their committed fence; otherwise it
    /// is dropped. A later barrier's pending fence for an id is left alone.
    fn settle_fences(&self, file_ids: &[u64], fence: u64, committed: bool) {
        let mut fences = self.fences.write();
        for id in file_ids {
            let Some(entry) = fences.get_mut(id) else {
                continue;
            };
            if entry.pending == fence {
                entry.pending = 0;
            }
            if committed {
                entry.committed = entry.committed.max(fence);
            }
            if entry.committed == 0 && entry.pending == 0 {
                fences.remove(id);
            }
        }
    }

    /// Bytes of in-place overwrites currently held back, across all open
    /// transactions. Callers batching a long statement use this to bound how
    /// much a single transaction is allowed to accumulate.
    pub fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Relaxed)
    }

    /// Every checkpoint from here on has `writer` write what it has logged
    /// before the records of it are dropped, for as long as it lives.
    pub(crate) fn land_before_checkpoints(&self, writer: std::sync::Weak<dyn LateWrites>) {
        self.late.lock().push(writer);
    }

    /// Discards the log after its contents are known to be in the data files.
    ///
    /// Only safe once every file the log refers to has been flushed; see
    /// [`Wal::checkpoint`].
    pub fn truncate(&self) -> io::Result<()> {
        let mut file = self.writer.lock();
        // Before the mark below, which would otherwise record as dropped
        // records a refused truncation kept.
        self.refuse_if_poisoned()?;
        // Not staged: whatever this drops is not in any archive.
        self.unstaged_through_lsn
            .fetch_max(self.commit_lsn.load(Ordering::Acquire), Ordering::AcqRel);
        self.truncate_locked(&mut file)?;
        // The log is empty, so it describes no file. Recovery truncates after
        // syncing what it applied, and left the files named by the replayed
        // records owed a second sync at the next checkpoint.
        *self.dirty.lock() = DirtyFiles::default();
        self.last_dirty.store(u64::MAX, Ordering::Relaxed);
        Ok(())
    }

    /// Whether a checkpoint would find nothing to do: no record in the log
    /// since it was last cut, and no file owed a sync. A poisoned log is
    /// never one, so that its checkpoint still reports it.
    fn nothing_to_checkpoint(&self) -> bool {
        // Both change under the writer lock.
        let _writer = self.writer.lock();
        let dirty = self.dirty.lock();
        !self.is_poisoned()
            && self.write_pos.load(Ordering::Relaxed) == 0
            && !dirty.all
            && dirty.ids.is_empty()
    }

    /// The body of [`Wal::truncate`], for callers that already hold the writer.
    ///
    /// Staging has to happen under the same lock that truncates, or a record
    /// appended between the copy and the `set_len` would be discarded without
    /// ever having been archived.
    fn truncate_locked(&self, file: &mut File) -> io::Result<()> {
        self.refuse_if_poisoned()?;

        // Before the log is dropped, never after. A crash in between then
        // leaves a mark that is merely ahead of the log, which the next open
        // reconciles by taking the higher of the two. The other order would
        // leave an empty log behind a stale mark, and the sequence would hand
        // out numbers it had already used.
        //
        // Best-effort: failing the checkpoint over it would let the log grow
        // without bound, and the cost of the mark not landing is a sequence
        // that restarts — bad for backups, harmless for durability.
        self.write_lsn_mark_best_effort();

        file.set_len(0)?;
        // The append point moves back with the file, at once (Q19). The writer
        // is not in append mode — records are placed at `write_pos` explicitly
        // — so leaving it at its pre-truncation value made every later record
        // report a `log_offset` far past the real end of the log. Appends never
        // notice, because nothing reads them back; an in-place overwrite reads
        // its payload from that offset at commit and got "failed to fill whole
        // buffer" every time. Deterministic after any checkpoint, not a race.
        // And not after the sync below: a failure there left it stale, and a
        // later cut-back to it would leave a zero gap that replay stops at.
        self.write_pos.store(0, Ordering::Relaxed);
        self.bytes_since_checkpoint.store(0, Ordering::Relaxed);
        // The padding went with the records. It is put back by the next
        // record, not here: a log nothing writes to stays empty, and this
        // stays one atomic change of length.
        self.allocated.store(0, Ordering::Relaxed);
        self.prealloc_failed.store(false, Ordering::Relaxed);
        // From here whether the truncation reached the disk is unknown if
        // anything fails (fsyncgate): records written from offset zero over a
        // log the disk may still hold could replay ahead of older ones. So a
        // failure poisons.
        let synced = (|| -> io::Result<()> {
            Self::injected("truncate_seek")?;
            file.seek(SeekFrom::Start(0))?;
            let _synced = crate::core::sync_audit::note("wal.truncate", &self.path);
            Self::injected("truncate_sync")?;
            file.sync_all()
        })();
        if let Err(e) = synced {
            self.poison(format!("truncating the log failed after it was cut: {}", e));
            return Err(e);
        }
        // Everything issued so far is now vacuously durable.
        let issued = self.issued.load(Ordering::Acquire);
        self.durable.fetch_max(issued, Ordering::AcqRel);
        Ok(())
    }

    fn write_lsn_mark_best_effort(&self) {
        let lsn = self.commit_lsn.load(Ordering::Acquire);
        if lsn > 0 {
            if let Err(e) = write_lsn_mark(&self.path, lsn) {
                log::error!(
                    "Could not record the commit sequence for {}: {}. Point-in-time recovery \
                     across the next restart may be affected; durability is not.",
                    self.path.display(),
                    e
                );
            }
        }
        // Every id this log has handed out is below it, so every id the
        // dropped records carry is: the next run starts past them all.
        let txn = self.next_txn.load(Ordering::Acquire);
        if txn > 1 {
            if let Err(e) = write_txn_mark(&self.path, txn) {
                log::error!(
                    "Could not record the next transaction id for {}: {}. A point-in-time \
                     restore across the next restart may match one run's commit to another \
                     run's transaction; durability is not affected.",
                    self.path.display(),
                    e
                );
            }
        }
    }

    /// Sends every future checkpoint's log contents to `dir` before discarding
    /// them, or stops doing so when given `None`.
    ///
    /// The sequence resumes past whatever the directory already holds, so a
    /// restart with segments still waiting to be uploaded does not reuse their
    /// names and overwrite them.
    pub fn set_archive_dir(&self, dir: Option<PathBuf>) -> io::Result<()> {
        if let Some(ref d) = dir {
            std::fs::create_dir_all(d)?;
            let mut highest = 0u64;
            for entry in std::fs::read_dir(d)?.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let Some(stem) = name.strip_suffix(SEGMENT_SUFFIX) else {
                    continue;
                };
                if let Ok(n) = u64::from_str_radix(stem, 16) {
                    highest = highest.max(n + 1);
                }
            }
            self.archive_seq.fetch_max(highest, Ordering::AcqRel);
        }
        *self.archive_dir.lock() = dir;
        Ok(())
    }

    /// Whether a snapshot window ending at `end_lsn` is fully archived: every
    /// commit through `end_lsn` has left the live log by way of a staged
    /// segment, and nothing after `start_lsn` was dropped without one.
    ///
    /// Not "the live log is empty": a checkpoint keeps the records logged
    /// during its own sync pass, so under load the log is never empty, and
    /// asking for that discarded every snapshot taken while writes ran. Not
    /// only the window either: a record committed before `start_lsn` can
    /// still be in the live log, unstaged, if every checkpoint declined — an
    /// in-place write it carries may not have reached the files the copy
    /// read, so it too must be in the archive. Records dropped unstaged
    /// before the window opened are the exception: a checkpoint only drops
    /// what is already in the data files.
    pub fn staged_covers(&self, start_lsn: u64, end_lsn: u64) -> bool {
        self.staged_through_lsn.load(Ordering::Acquire) >= end_lsn
            && self.unstaged_through_lsn.load(Ordering::Acquire) <= start_lsn
    }

    /// Whether checkpoints are currently archiving.
    pub fn is_archiving(&self) -> bool {
        self.archive_dir.lock().is_some()
    }

    /// Copies the live log into the staging directory, under the writer lock.
    ///
    /// `copy` rather than `rename`: the log is held open by an append handle
    /// and a flush handle, both of which follow the inode, so moving the file
    /// out from under them would leave the next record appended to the segment
    /// that was just cut. On Linux the copy is served by `copy_file_range`, so
    /// the bytes do not travel through user space and a reflinking filesystem
    /// makes it near-free.
    ///
    /// Only the first `upto` bytes: a checkpoint that keeps a tail stages the
    /// tail with the segment after this one, not twice.
    ///
    /// `Ok(true)` when everything up to `upto` is now in staging (or there was
    /// nothing to stage), `Ok(false)` when archiving is off.
    fn stage_locked(&self, file: &mut File, upto: u64) -> io::Result<bool> {
        let dir = match self.archive_dir.lock().clone() {
            Some(d) => d,
            None => return Ok(false),
        };

        // An empty log describes nothing; staging it would cost an upload and
        // a manifest rewrite to say so.
        file.flush()?;
        if upto == 0 || file.metadata()?.len() == 0 {
            return Ok(true);
        }

        let seq = self.archive_seq.fetch_add(1, Ordering::AcqRel);
        // Written under a temporary name and renamed into place, so the
        // archiver never picks up a segment that is still being copied.
        let partial = dir.join(format!("{:016x}{}", seq, SEGMENT_PARTIAL_SUFFIX));
        let final_path = dir.join(format!("{:016x}{}", seq, SEGMENT_SUFFIX));

        std::fs::copy(&self.path, &partial)?;
        let staged = File::options().write(true).open(&partial)?;
        if staged.metadata()?.len() > upto {
            staged.set_len(upto)?;
        }
        let _synced = crate::core::sync_audit::note("wal.stage_segment", &final_path);
        staged.sync_data()?;
        drop(staged);
        std::fs::rename(&partial, &final_path)?;
        sync_parent_dir(&final_path)?;
        Ok(true)
    }

    /// Gives up `txn` without committing it: its pending in-place overwrites
    /// are dropped unapplied, and with them its claim on the log.
    ///
    /// A transaction that is never committed leaves no commit marker, so
    /// replay already discards its records; what it also left behind was its
    /// entry here, which kept `pending_count` raised and every later
    /// `checkpoint` declined — the log then grew for the life of the process.
    /// Only for a transaction whose commit was never attempted; `finish_txn`
    /// calls it itself when the commit marker could not be written.
    pub fn abort_txn(&self, txn: u64) {
        let held = self.pending.lock().remove(&txn);
        if let Some(held) = held {
            let bytes: u64 = held.iter().map(|w| w.len as u64).sum();
            self.pending_bytes.fetch_sub(bytes, Ordering::Relaxed);
            self.pending_count.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Transactions holding pending in-place overwrites. Diagnostic: a
    /// non-zero value with nothing in flight is a transaction nobody ended.
    pub fn pending_transactions(&self) -> u64 {
        self.pending_count.load(Ordering::Acquire)
    }

    /// Flushes the data files the live log names (those dirtied since the last
    /// checkpoint), then discards the log.
    ///
    /// Ordering matters: the log may only be dropped once everything it
    /// describes is on stable storage, otherwise a crash right after would lose
    /// those writes with no record left to replay.
    ///
    /// Returns whether the log was actually discarded. A checkpoint declines —
    /// `Ok(false)` — while a transaction is open or another checkpoint is
    /// running; the caller must not treat that as "the log is empty now".
    /// Compaction does, and truncated a data file with live records still
    /// describing offsets past the cut, so a crash re-materialised bytes beyond
    /// the new end. `Ok(true)` means the log is gone and the files are flushed.
    ///
    /// A poisoned log is never checkpointed; that is an error, not a decline,
    /// because it will not change until the process restarts.
    pub fn checkpoint(&self) -> io::Result<bool> {
        let outcome = self.checkpoint_inner();
        match &outcome {
            Ok(true) => {}
            Ok(false) => {
                self.checkpoints_declined.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                self.checkpoint_failures.fetch_add(1, Ordering::Relaxed);
                *self.last_checkpoint_error.lock() = Some(e.to_string());
            }
        }
        outcome
    }

    fn checkpoint_inner(&self) -> io::Result<bool> {
        // Refused before any data file is touched: nothing a checkpoint does
        // can be finished on a poisoned log, and the drop refuses too.
        self.refuse_if_poisoned()?;

        // Never while a transaction is still open. Checkpointing discards the
        // log, and a pending overwrite points *into* the log for its payload —
        // truncating underneath it would leave the transaction unable to apply.
        // Skipping is safe: the next commit past the threshold tries again.
        if self.pending_count.load(Ordering::Acquire) != 0 {
            return Ok(false);
        }

        // One checkpoint at a time; the rest carry on writing.
        //
        // `SeqCst`, paired with `hold_checkpoints`: either this sees the
        // hold and declines, or the hold sees this checkpoint running and
        // waits for it to end. Never both missing each other.
        if self.checkpointing.swap(true, Ordering::SeqCst) {
            return Ok(false);
        }
        struct Reset<'a>(&'a AtomicBool);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _reset = Reset(&self.checkpointing);
        if self.checkpoint_holds.load(Ordering::SeqCst) != 0 {
            return Ok(false);
        }

        #[cfg(test)]
        test_hooks::BEFORE_CHECKPOINT_CAPTURE.with(|hook| {
            if let Some(f) = hook.borrow_mut().as_mut() {
                f();
            }
        });

        // Bytes that only the log has yet go to their files first, or the sync
        // pass would cover the files without them and their records be
        // dropped. No more of them are logged until what this checkpoint
        // covers is fixed: the locks are held to there. The sync before them
        // leaves little for one under them.
        let late: Vec<Arc<dyn LateWrites>> = {
            let mut late = self.late.lock();
            late.retain(|writer| writer.strong_count() > 0);
            let files = self.late_files.lock();
            late.iter()
                .filter_map(std::sync::Weak::upgrade)
                .chain(files.iter().map(|file| file.clone() as Arc<dyn LateWrites>))
                .collect()
        };
        if !late.is_empty() {
            self.sync_pending()?;
        }
        let landed = late.iter().map(|writer| writer.land(self)).collect::<io::Result<Vec<_>>>()?;

        // What the sync pass below will cover: every record issued by now had
        // its data written before it was logged. Read together, under the lock
        // that moves both.
        //
        // The files to sync are taken at the same point: exactly those that
        // records before `synced_end` describe. Syncing every registered file
        // instead cost one device flush per table — ~2.3 ms each on the
        // deployed disk, 4.7 s a pass at 2,042 files — however few had been
        // written. A file no record names has nothing this checkpoint drops.
        let (synced_end, synced_issued, synced_lsn, taken) = {
            let _writer = self.writer.lock();
            // No in-place write may be held open across the capture. One
            // registered after the check at the top but before this lock has
            // its record before `synced_end`, so this checkpoint would drop
            // it; its commit can apply the bytes to the data file *after*
            // that file's sync below, and release its claim before the
            // re-check at the end. The checkpoint then dropped the only redo
            // copy of bytes no sync covered, and a power cut lost (or tore) an
            // acknowledged write. Claims are registered under this lock, so
            // the answer here is exact: zero means every in-place record
            // before `synced_end` was applied before this point, and the sync
            // pass covers it; any later one is past `synced_end` and kept.
            if self.pending_count.load(Ordering::Acquire) != 0 {
                return Ok(false);
            }
            let taken = std::mem::take(&mut *self.dirty.lock());
            self.last_dirty.store(u64::MAX, Ordering::Relaxed);
            (
                self.write_pos.load(Ordering::Relaxed),
                self.issued.load(Ordering::Acquire),
                // Every marker through this sequence is before `synced_end`:
                // sequences are assigned under this lock.
                self.commit_lsn.load(Ordering::Acquire),
                taken,
            )
        };
        drop(landed);
        drop(late);
        // Their writers are gone, and nothing of theirs is left to write.
        self.late_files.lock().retain(|file| Arc::strong_count(file) > 1 || !file.is_landed());
        // Put back if this checkpoint does not drop the records they cover —
        // it declined, or a sync failed — so the next one still syncs them.
        struct Restore<'a> {
            wal: &'a Wal,
            taken: Option<DirtyFiles>,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                if let Some(taken) = self.taken.take() {
                    let mut dirty = self.wal.dirty.lock();
                    dirty.all |= taken.all;
                    dirty.ids.extend(taken.ids);
                }
            }
        }
        let mut restore = Restore {
            wal: self,
            taken: Some(taken),
        };

        let paths: Vec<PathBuf> = {
            let taken = restore.taken.as_ref().expect("just set");
            if taken.all {
                self.registered_files().into_iter().map(|(_, p)| p).collect()
            } else {
                let files = self.files.lock();
                taken.ids.iter().filter_map(|id| files.get(id).cloned()).collect()
            }
        };
        // Each fixed-record file's whole-record length as its sync is issued:
        // durable once the sync returns, and recorded as its floor only once
        // every sync of the pass has.
        let mut floors: Vec<(crate::core::torn_tail::FileIdentity, String, u64)> = Vec::new();
        self.floors.lock().forget_samples();
        for path in paths {
            match File::options().read(true).write(true).open(&path) {
                Ok(f) => {
                    if let Some(kind) = crate::core::torn_tail::classify_path(&path) {
                        // Read under the floors' lock, which a cut takes after
                        // it shortened the file: either the length is the cut
                        // one, or the cut is remembered against this sample.
                        let mut kept = self.floors.lock();
                        if let Ok(meta) = f.metadata() {
                            let id = crate::core::torn_tail::FileIdentity::of(&path, &meta);
                            kept.sampled(id);
                            let name = path.file_name().unwrap_or_default().to_string_lossy();
                            floors.push((id, name.into_owned(), kind.whole(meta.len())));
                        }
                    }
                    #[cfg(test)]
                    test_hooks::CHECKPOINT_SYNCS.with(|n| n.set(n.get() + 1));
                    let _synced = crate::core::sync_audit::note("wal.checkpoint.data_file", &path);
                    // A failed flush is not something the next checkpoint can
                    // retry. On Linux the kernel reports the writeback error
                    // once and may drop the dirty pages with it, so a second
                    // `fdatasync` can succeed over data that never reached the
                    // disk — and that success would drop the log, the only
                    // remaining copy. Poisoning keeps the log for replay and
                    // stops commits pretending to be durable.
                    if let Err(e) = f.sync_data() {
                        self.poison(format!(
                            "checkpoint could not flush {}: {}",
                            path.display(),
                            e
                        ));
                        return Err(e);
                    }
                }
                // A file that no longer exists cannot need flushing.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                // Failing to *open* loses nothing — no flush was attempted, so
                // no error was consumed — and the next checkpoint may retry.
                Err(e) => return Err(e),
            }
        }

        #[cfg(test)]
        test_hooks::BEFORE_FLOORS_RECORDED.with(|hook| {
            if let Some(f) = hook.borrow_mut().as_mut() {
                f();
            }
        });
        self.record_floors(floors);

        #[cfg(test)]
        test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| {
            if let Some(f) = hook.borrow_mut().as_mut() {
                f();
            }
        });

        let mut file = self.writer.lock();

        // Re-checked under the writer lock, because the check at the top of
        // this function is only a cheap early-out. A transaction can register a
        // pending overwrite between that check and this lock; truncating then
        // would strand its payload offset past EOF. Records are appended under
        // this same lock, so once it is held the answer cannot change.
        if self.pending_count.load(Ordering::Acquire) != 0 {
            return Ok(false);
        }
        // Again before staging, since a commit can poison the log while the
        // sync pass runs: a checkpoint that will not drop the records has no
        // business staging them and advancing what the archive claims.
        self.refuse_if_poisoned()?;

        // Staged before the truncation and under the same lock: the records are
        // in the data files by now, which is what makes them safe to *drop*,
        // but a snapshot taken while they were being written still needs them
        // to reach a consistent state.
        // Records logged while the files were being synced are past
        // `synced_end`, and their data may have reached a file after its sync.
        // Discarding them — and declaring them durable, as a truncation does —
        // would lose them on a crash. So they are kept: the log is cut back to
        // exactly that tail, and only what the sync pass covered is dropped.
        let end = self.write_pos.load(Ordering::Relaxed);
        match self.stage_locked(&mut file, synced_end) {
            Ok(true) => {
                self.staged_through_lsn.fetch_max(synced_lsn, Ordering::AcqRel);
            }
            // Not archiving: these records are dropped with no copy.
            Ok(false) => {
                self.unstaged_through_lsn.fetch_max(synced_lsn, Ordering::AcqRel);
            }
            Err(e) => {
                // Losing the segment costs point-in-time coverage, not
                // durability — the data is already flushed. Failing the
                // checkpoint instead would let the log grow without bound
                // because a full disk is the most likely cause. Recorded, so
                // no snapshot window over these records is reported complete.
                self.unstaged_through_lsn.fetch_max(synced_lsn, Ordering::AcqRel);
                log::error!("WAL segment could not be staged for archiving: {}", e);
            }
        }
        let dropped = if end == synced_end {
            self.truncate_locked(&mut file)
        } else {
            self.keep_tail_locked(&mut file, synced_end, end, synced_issued)
        };
        if dropped.is_ok() {
            // The records those files backed are gone; nothing to put back.
            restore.taken = None;
        }
        dropped.map(|()| true)
    }

    /// Records the floors a checkpoint's sync pass made durable, and stores
    /// them before the pass's records are dropped.
    ///
    /// Best-effort, as the commit-sequence mark is: a floor only ever
    /// refuses, so one that does not land costs a check at the next open,
    /// while failing the checkpoint would let the log grow without bound. The
    /// floors already stored are no higher than the truth, since every
    /// in-place shrink lowers them durably first. One made since a file was
    /// sampled bounds what is stored for it.
    fn record_floors(&self, synced: Vec<(crate::core::torn_tail::FileIdentity, String, u64)>) {
        if synced.is_empty() {
            return;
        }
        let mut floors = self.floors.lock();
        let mut changed = false;
        for (id, name, floor) in synced {
            changed |= floors.set_sampled(id, &name, floor);
        }
        floors.forget_samples();
        if changed {
            let at = crate::core::torn_tail::Floors::path_for(&self.path);
            if let Err(e) = floors.store(&at) {
                log::error!(
                    "Could not record the durable floors in {}: {}. The next open checks \
                     torn files against older floors; durability is not affected.",
                    at.display(),
                    e
                );
            }
        }
    }

    /// Lowers the floor of `path` to `len`, durably, for a shrink in place.
    /// Called before the file is shortened, so no floor on disk is ever above
    /// a file's synced length, and again after, to undo a checkpoint that
    /// sampled the old length in between, or bound one that has yet to store it.
    pub fn lower_floor(&self, path: &Path, len: u64) -> io::Result<()> {
        let mut floors = self.floors.lock();
        crate::core::torn_tail::lower_floor_in(&mut floors, &self.path, path, len)
    }

    /// The floors as stored, for a test.
    #[cfg(test)]
    pub(crate) fn floors(&self) -> crate::core::torn_tail::Floors {
        self.floors.lock().clone()
    }

    /// Replaces the log with its records from `from` to `end`, the ones a
    /// checkpoint's sync pass did not cover, and marks durable only what it
    /// did cover (`covered_issued`).
    ///
    /// Written to a new file and renamed over the log, never shifted in place:
    /// a crash before the rename leaves the whole old log (replay is redo, so
    /// its already-flushed head applies again harmlessly), and after it the
    /// tail alone. Shifting in place would, for a moment, put a torn record at
    /// offset 0, and replay stops at the first one — taking the tail with it.
    /// The new file becomes both the writer and the sync handle before this
    /// returns; a failure after the rename poisons the log.
    fn keep_tail_locked(
        &self,
        file: &mut File,
        from: u64,
        end: u64,
        covered_issued: u64,
    ) -> io::Result<()> {
        // Drops the head of the log just as a truncation drops all of it.
        self.refuse_if_poisoned()?;

        self.write_lsn_mark_best_effort();
        file.flush()?;
        let tail_len = end - from;
        let temp = self.path.with_extension("ckpt");
        {
            let mut source = File::open(&self.path)?;
            source.seek(SeekFrom::Start(from))?;
            // Announced for crash images, which may undo directory operations
            // no completed directory sync covers (design §11).
            #[cfg(test)]
            crate::core::sync_audit::dir_op(crate::core::sync_audit::DirOp::Create(&temp));
            let mut target = File::create(&temp)?;
            let copied = io::copy(&mut (&mut source).take(tail_len), &mut target)?;
            if copied != tail_len {
                let _ = std::fs::remove_file(&temp);
                return Err(io::Error::other(format!(
                    "checkpoint copied {copied} of the {tail_len}-byte tail of {}",
                    self.path.display()
                )));
            }
            let _synced = crate::core::sync_audit::note("wal.keep_tail", &self.path);
            target.sync_data()?;
        }
        #[cfg(test)]
        crate::core::sync_audit::dir_op(crate::core::sync_audit::DirOp::Rename {
            from: &temp,
            to: &self.path,
        });
        std::fs::rename(&temp, &self.path)?;

        // From here the log's path names the new file while the writer and
        // the sync handle are still on the old, now unlinked, inode. Any
        // failure before both are replaced poisons (Q13): left alone, the next
        // commit would be written and fsynced into a file nothing replays, and
        // acknowledged. Both are replaced under the writer lock the caller
        // holds, so no record or sync falls between them.
        let installed = (|| -> io::Result<()> {
            #[cfg(any(test, feature = "index_store_failpoints"))]
            crate::core::power_loss::failpoint::hit("keep_tail_after_rename_fails", &self.path)?;
            Self::injected("rename_dir_sync")?;
            sync_parent_dir(&self.path)?;
            Self::injected("rename_open")?;
            let mut reopened = File::options().read(true).write(true).open(&self.path)?;
            Self::injected("rename_seek")?;
            reopened.seek(SeekFrom::Start(tail_len))?;
            Self::injected("rename_clone")?;
            let handle = Arc::new(reopened.try_clone()?);
            *file = reopened;
            *self.sync_handle.lock() = Some(handle);
            Ok(())
        })();
        if let Err(e) = installed {
            self.poison(format!(
                "a checkpoint replaced the log but could not move onto the new file: {}",
                e
            ));
            return Err(e);
        }

        self.write_pos.store(tail_len, Ordering::Relaxed);
        self.bytes_since_checkpoint.store(tail_len, Ordering::Relaxed);
        // The new file is the tail and nothing else: no padding yet.
        self.allocated.store(tail_len, Ordering::Relaxed);
        self.prealloc_failed.store(false, Ordering::Relaxed);
        // Only what the sync pass covered. The tail is durable too — it was
        // just synced into the new file — but its own committers will say so.
        self.durable.fetch_max(covered_issued, Ordering::AcqRel);
        Ok(())
    }

    /// Replays `path`, resolving `file_id` through `resolve`.
    ///
    /// Two passes: the first collects the transactions that committed, the
    /// second applies only their records. Anything belonging to a transaction
    /// with no commit record is discarded, which is what makes a multi-file
    /// write all-or-nothing across a crash.
    ///
    /// Both passes stream the log a record at a time, so peak memory is the
    /// largest single record rather than the whole file.
    pub fn recover(
        path: impl AsRef<Path>,
        resolve: impl Fn(u64) -> Option<PathBuf>,
    ) -> io::Result<RecoveryStats> {
        Self::recover_upto(path, resolve, None)
    }

    /// Replays `path`, stopping at commit sequence `upto`.
    ///
    /// This is [`Wal::recover`] with a ceiling, and it is what makes recovery to
    /// a point in time exact rather than approximate. The cut is taken on the
    /// *commit* sequence, so a transaction is either wholly applied or wholly
    /// skipped: a record whose transaction commits past the ceiling is left out
    /// even though the record itself was written before it.
    ///
    /// `upto` of `None` replays everything, which is ordinary crash recovery.
    pub fn recover_upto(
        path: impl AsRef<Path>,
        resolve: impl Fn(u64) -> Option<PathBuf>,
        upto: Option<u64>,
    ) -> io::Result<RecoveryStats> {
        Self::replay_log(path.as_ref(), resolve, upto, None, None, None, &mut Vec::new())
    }

    /// [`Wal::recover_upto`] over files restored from a copy taken when the
    /// commit sequence stood at `copied_at`, rather than over the files the
    /// log was written against.
    ///
    /// A committed barrier says its file was deleted there. Live, the file
    /// really was, so replay only has to skip the records before it, and the
    /// records after it rebuild the next file of the name from empty. A
    /// restored file is the copy's, and when the barrier committed after the
    /// copy began, the copy holds the deleted file: the records after the
    /// barrier were written over it, and wherever the new file was shorter
    /// the deleted file's bytes stayed, rows included. So each such file is
    /// emptied first, as the deletion left it.
    ///
    /// A barrier that committed before the copy began is left alone: the
    /// copy then holds the new file, which may hold bytes no record describes
    /// (a rename's or a move's staged copy writes none). The caller must keep
    /// a barrier and its deletion from straddling the copy's start, which
    /// the deleting paths do by holding the snapshot gate across both.
    pub fn recover_restoring(
        path: impl AsRef<Path>,
        resolve: impl Fn(u64) -> Option<PathBuf>,
        upto: Option<u64>,
        copied_at: u64,
    ) -> io::Result<RecoveryStats> {
        Self::replay_log(path.as_ref(), resolve, upto, Some(copied_at), None, None, &mut Vec::new())
    }

    /// [`Wal::recover_restoring`] over only the records `span` selects
    /// ([`plan_generations`]): those of the one generation the target is
    /// brought to. A marker or a barrier outside the span commits nothing.
    pub fn recover_span(
        path: impl AsRef<Path>,
        resolve: impl Fn(u64) -> Option<PathBuf>,
        upto: Option<u64>,
        copied_at: u64,
        span: &ReplaySpan,
    ) -> io::Result<RecoveryStats> {
        Self::replay_log(path.as_ref(), resolve, upto, Some(copied_at), Some(span), None, &mut Vec::new())
    }

    /// [`Wal::recover_span`] that also leaves out every commit stamped after
    /// the instant `until` names ([`FLAG_TIME`], [`TimeCut`]): `RESTORE … AT
    /// TIME`, cut at the last commit at or before it. A log without stamps
    /// (written before them, or with `--wal-commit-time off`) is cut by
    /// `upto` alone; [`RecoveryStats::last_commit_micros`] is then 0.
    pub fn recover_span_until(
        path: impl AsRef<Path>,
        resolve: impl Fn(u64) -> Option<PathBuf>,
        upto: Option<u64>,
        copied_at: u64,
        span: &ReplaySpan,
        until: Option<TimeCut>,
    ) -> io::Result<RecoveryStats> {
        Self::replay_log(path.as_ref(), resolve, upto, Some(copied_at), Some(span), until, &mut Vec::new())
    }

    /// [`Wal::recover_upto`] with [`Wal::recover_span_until`]'s time cut.
    pub fn recover_until(
        path: impl AsRef<Path>,
        resolve: impl Fn(u64) -> Option<PathBuf>,
        upto: Option<u64>,
        until: Option<TimeCut>,
    ) -> io::Result<RecoveryStats> {
        Self::replay_log(path.as_ref(), resolve, upto, None, None, until, &mut Vec::new())
    }

    /// [`Wal::recover_upto`], and with `copied_at`, [`Wal::recover_restoring`].
    /// `synced` takes the ids of the files it wrote, all durable when it
    /// returns `Ok`.
    #[allow(clippy::too_many_arguments)]
    fn replay_log(
        path: &Path,
        resolve: impl Fn(u64) -> Option<PathBuf>,
        upto: Option<u64>,
        copied_at: Option<u64>,
        span: Option<&ReplaySpan>,
        until: Option<TimeCut>,
        synced: &mut Vec<u64>,
    ) -> io::Result<RecoveryStats> {
        let inside = |ordinal: u64| span.is_none_or(|s| s.contains(ordinal));
        let mut stats = RecoveryStats::default();

        let total = match std::fs::metadata(path) {
            Ok(m) => m.len(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(stats),
            Err(e) => return Err(e),
        };
        if total == 0 {
            return Ok(stats);
        }

        // Pass 1: which transactions reached a commit record?
        let mut committed: HashSet<u64> = HashSet::new();
        // `(txn, file_id, position)` of every barrier, committed or not.
        //
        // With the commit sequence of the marker that committed it, if one
        // did: the first marker for its transaction *after* it. Never one
        // before it, nor a later one once that is found: an archive joins the
        // logs of several runs, and a run whose ids started again (before
        // the transaction-id mark, or when it could not be written) reissued
        // the barrier's id. A later run's commit of it then took the barrier
        // for committed after the copy and the restore emptied the file, and
        // an earlier run's marker committed a barrier whose own failed.
        let mut barriers: Vec<(u64, u64, u64, Option<u64>)> = Vec::new();
        // Barriers whose marker has not been seen yet, by transaction id.
        let mut awaiting: HashMap<u64, Vec<usize>> = HashMap::new();
        let valid_bytes;
        {
            let mut scan = LogScanner::open(path)?;
            let mut ordinal = 0u64;
            // The time of the commits from here on: the last stamp read.
            let mut stamped: u64 = 0;
            while let Some(h) = scan.next()? {
                let at = ordinal;
                ordinal += 1;
                // Before the transaction ids are counted: its `txn` is a
                // time, not an id.
                if h.flags & FLAG_TIME != 0 {
                    if inside(at) {
                        stamped = h.txn;
                        stats.last_commit_micros = stats.last_commit_micros.max(h.txn);
                    }
                    continue;
                }
                stats.last_txn = stats.last_txn.max(h.txn);
                if !inside(at) {
                    continue;
                }
                if h.flags & FLAG_COMMIT != 0 {
                    // Resolved by this marker either way: one past the
                    // ceiling did not commit them by it.
                    let resolved = awaiting.remove(&h.txn);
                    // A marker carries its commit sequence in `offset`.
                    if upto.is_some_and(|ceiling| h.offset > ceiling) {
                        continue;
                    }
                    // Committed after the instant asked for: stamps never go
                    // back, so neither does any commit after it.
                    if until.is_some_and(|cut| stamped > cut.micros && h.offset > cut.floor) {
                        stats.stopped_at_time = true;
                        continue;
                    }
                    committed.insert(h.txn);
                    stats.last_commit_lsn = stats.last_commit_lsn.max(h.offset);
                    for index in resolved.into_iter().flatten() {
                        barriers[index].3 = Some(h.offset);
                    }
                } else if h.flags & FLAG_FORGET != 0 {
                    awaiting.entry(h.txn).or_default().push(barriers.len());
                    barriers.push((h.txn, h.file_id, at, None));
                }
            }
            valid_bytes = scan.consumed;
        }
        // Before anything is applied: a refusal leaves the files as they were.
        stats.dropped_after_damage = refuse_mid_log_damage(path, valid_bytes, total)?;

        // Per file, the position of its last committed barrier: its records
        // before that describe a file that was deleted, and the file under
        // that name now, if any, is another one. Known only once pass 1 has
        // seen every marker, since a barrier's commit comes after it.
        let mut void_before: HashMap<u64, u64> = HashMap::new();
        // Files a restore empties: see `recover_restoring`.
        let mut emptied: HashSet<u64> = HashSet::new();
        for (_, file_id, at, commit_lsn) in barriers {
            let Some(lsn) = commit_lsn else {
                continue;
            };
            let before = void_before.entry(file_id).or_insert(0);
            *before = (*before).max(at);
            if copied_at.is_some_and(|copied| lsn > copied) {
                emptied.insert(file_id);
            }
        }
        // Before any record is applied, which is the barrier's place in log
        // order for these ids: none of their records before it is applied.
        let mut open_files: HashMap<u64, Option<File>> = HashMap::new();
        for file_id in emptied {
            let Some(target) = resolve(file_id) else {
                continue;
            };
            match File::options().read(true).write(true).open(&target) {
                Ok(file) => {
                    file.set_len(0)?;
                    stats.emptied += 1;
                    open_files.insert(file_id, Some(file));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }

        // Pass 2: apply the records those transactions own.
        {
            let mut scan = LogScanner::open(path)?;
            let mut ordinal = 0u64;
            while let Some(h) = scan.next()? {
                let at = ordinal;
                ordinal += 1;
                // Commit markers, barriers and fences are control records:
                // they describe no bytes and must not be replayed as if they
                // did.
                if h.flags & (FLAG_COMMIT | FLAG_FORGET | FLAG_FENCE | FLAG_TIME) != 0 {
                    continue;
                }
                if !inside(at) {
                    stats.rolled_back += 1;
                    continue;
                }

                if !committed.contains(&h.txn) {
                    stats.rolled_back += 1;
                    continue;
                }

                if void_before.get(&h.file_id).is_some_and(|&before| at < before) {
                    stats.forgotten += 1;
                    continue;
                }

                let entry = open_files.entry(h.file_id).or_insert_with(|| {
                    resolve(h.file_id).and_then(|p| {
                        File::options()
                            .read(true)
                            .write(true)
                            .create(true)
                            .open(&p)
                            .ok()
                    })
                });

                match entry {
                    // The cut itself, where the primary made it in log order.
                    Some(target) if h.flags & FLAG_TRUNCATE != 0 => {
                        target.set_len(h.offset)?;
                        stats.applied += 1;
                    }
                    Some(target) => {
                        target.seek(SeekFrom::Start(h.offset))?;
                        target.write_all(&scan.payload)?;
                        stats.applied += 1;
                    }
                    // A file the target does not have is as short as any cut.
                    None if h.flags & FLAG_TRUNCATE != 0 => {}
                    None => stats.unresolved += 1,
                }
            }
        }

        // `total` was measured before the scan and `valid_bytes` after it, so
        // the two do not describe the same instant. `valid_bytes` only counts
        // records whose header and payload both read whole and whose CRC
        // matched, so it can never claim bytes that were not there — but it can
        // out-run a length that was read earlier, if anything appended in
        // between.
        //
        // Saturating rather than re-measuring, and the difference matters.
        // Reading the length again after the scan would make the subtraction
        // non-negative, and would also count whatever the other writer appended
        // as trailing garbage — which `open_and_recover` reads as "there was a
        // torn tail" and answers by truncating the log. That turns a stale
        // statistic into deleted records. Zero is the honest answer here: every
        // byte this scan validated was kept, so nothing was discarded.
        //
        // Unsaturated this panicked in debug and wrapped to nearly 2^64 in
        // release, where the same truncate would then fire on a log being
        // actively written. `recovery_racing_a_writer_does_not_underflow_the_tail_count`
        // is that race.
        //
        // None of which makes recovery racing a writer *correct* — it has the
        // log to itself by design, and `open_and_recover` truncating at the end
        // says so. This is the arithmetic refusing to make a violated
        // assumption worse than it already is.
        stats.valid_bytes = valid_bytes;
        stats.truncated_tail = discarded_tail(total, valid_bytes);
        // Zeros past the records are the log's padding, or a record that
        // never reached the disk at all: nothing was discarded, and nothing
        // past them can be mistaken for a record. Read up to `total` and no
        // further, for the reason above.
        if stats.truncated_tail > 0 && only_zeros(path, valid_bytes, total)? {
            stats.truncated_tail = 0;
        }

        // Recovery is only complete once what it wrote is itself durable.
        for (file_id, target) in &open_files {
            let Some(target) = target else { continue };
            let _synced = crate::core::sync_audit::note_file("wal.recover.data_file", target);
            target.sync_data()?;
            synced.push(*file_id);
        }

        Ok(stats)
    }
}

/// Header fields of one record.
struct RecordHeader {
    flags: u8,
    txn: u64,
    file_id: u64,
    offset: u64,
}

/// Streams a log one record at a time.
///
/// Stops at the first record that is short, mis-magicked, of an unknown version
/// or fails its CRC — the torn tail a crash leaves behind. `consumed` then holds
/// the length of the durable prefix.
struct LogScanner {
    reader: io::BufReader<File>,
    /// Bytes belonging to records that parsed cleanly.
    consumed: u64,
    /// Payload of the record returned by the last `next` call.
    payload: Vec<u8>,
}

impl LogScanner {
    fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            reader: io::BufReader::with_capacity(64 * 1024, File::open(path)?),
            consumed: 0,
            payload: Vec::new(),
        })
    }

    fn next(&mut self) -> io::Result<Option<RecordHeader>> {
        let mut header = [0u8; HEADER_LEN];
        match self.reader.read_exact(&mut header) {
            Ok(()) => {}
            // A short read here is the end of the log, clean or torn.
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }

        if u32::from_le_bytes(header[0..4].try_into().unwrap()) != RECORD_MAGIC {
            return Ok(None);
        }
        if header[4] != FORMAT_VERSION {
            return Ok(None); // a log this build does not understand
        }

        let flags = header[5];
        let txn = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let file_id = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let offset = u64::from_le_bytes(header[24..32].try_into().unwrap());
        let len = u32::from_le_bytes(header[32..36].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(header[HEADER_CRC_LEN..HEADER_LEN].try_into().unwrap());

        if len > MAX_RECORD_PAYLOAD {
            return Ok(None);
        }

        self.payload.clear();
        self.payload.resize(len, 0);
        match self.reader.read_exact(&mut self.payload) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }

        let mut digest = CRC.digest();
        digest.update(&header[0..HEADER_CRC_LEN]);
        digest.update(&self.payload);
        if digest.finalize() != crc {
            return Ok(None); // torn or corrupt
        }

        self.consumed += (HEADER_LEN + len) as u64;

        Ok(Some(RecordHeader {
            flags,
            txn,
            file_id,
            offset,
        }))
    }
}

/// An in-place overwrite held back until its transaction commits.
/// An in-place overwrite held back until its transaction commits.
///
/// It stores *where* the bytes are in the log, not the bytes themselves: they
/// are already durable there, so a second copy in memory only limits how large a
/// statement is allowed to be. This keeps the footprint of a pending write at a
/// few dozen bytes regardless of row size.
struct PendingWrite {
    /// Shared by a transaction's writes to one file: a statement may hold a
    /// million of these.
    path: Arc<Path>,
    /// The file it was logged for, and when that file's writer came to be:
    /// a fence [`Wal::forget_files`] took for the id since means the file was
    /// deleted after this was logged, and the apply must not open the path,
    /// which names whatever file took it since (see [`Wal::apply_held`]).
    file_id: u64,
    born: Incarnation,
    offset: u64,
    /// Offset of this record's payload within the log file.
    log_offset: u64,
    len: usize,
    /// A small payload's bytes, kept so the apply need not open the log and
    /// read them back: a row pointer's stamp is a few dozen bytes, and a
    /// keyed UPDATE paid four system calls to fetch them. A large payload
    /// is still read from the log (see the type's note on memory).
    inline: Option<Box<[u8]>>,
}


/// The largest in-place payload [`PendingWrite`] keeps a copy of.
const INLINE_PENDING_MAX: usize = 512;

/// The header of a data record: magic, version, ids, length and a CRC over the
/// header's first `HEADER_CRC_LEN` bytes and the payload.
#[inline]
fn record_header(txn: u64, file_id: u64, offset: u64, bytes: &[u8]) -> [u8; HEADER_LEN] {
    record_header_flagged(0, txn, file_id, offset, bytes)
}

/// [`record_header`] with `flags` set: a truncation or a fence.
#[inline]
fn record_header_flagged(flags: u8, txn: u64, file_id: u64, offset: u64, bytes: &[u8]) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&RECORD_MAGIC.to_le_bytes());
    header[4] = FORMAT_VERSION;
    header[5] = flags;
    // header[6..8] reserved, left zero
    header[8..16].copy_from_slice(&txn.to_le_bytes());
    header[16..24].copy_from_slice(&file_id.to_le_bytes());
    header[24..32].copy_from_slice(&offset.to_le_bytes());
    header[32..36].copy_from_slice(&(bytes.len() as u32).to_le_bytes());

    let mut digest = CRC.digest();
    digest.update(&header[0..HEADER_CRC_LEN]);
    digest.update(bytes);
    header[HEADER_CRC_LEN..HEADER_LEN].copy_from_slice(&digest.finalize().to_le_bytes());
    header
}

/// The zero-payload record voiding `file_id`'s earlier records once `txn`
/// commits. See [`Wal::forget_files`].
#[inline]
fn forget_header(txn: u64, file_id: u64) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&RECORD_MAGIC.to_le_bytes());
    header[4] = FORMAT_VERSION;
    header[5] = FLAG_FORGET;
    header[8..16].copy_from_slice(&txn.to_le_bytes());
    header[16..24].copy_from_slice(&file_id.to_le_bytes());

    let mut digest = CRC.digest();
    digest.update(&header[0..HEADER_CRC_LEN]);
    header[HEADER_CRC_LEN..HEADER_LEN].copy_from_slice(&digest.finalize().to_le_bytes());
    header
}

/// How many barrier records the log at `path` holds, committed or not: for
/// tests that pin when a caller writes one.
#[cfg(test)]
pub(crate) fn barriers_in(path: &Path) -> usize {
    let Ok(mut scan) = LogScanner::open(path) else {
        return 0;
    };
    let mut n = 0;
    while let Ok(Some(h)) = scan.next() {
        if h.flags & FLAG_FORGET != 0 {
            n += 1;
        }
    }
    n
}

/// The zero-payload record that marks `txn` committed, carrying `lsn`.
#[inline]
/// A [`FLAG_TIME`] record: commit `lsn` happened at `micros`.
fn time_header(micros: u64, lsn: u64) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&RECORD_MAGIC.to_le_bytes());
    header[4] = FORMAT_VERSION;
    header[5] = FLAG_TIME;
    header[8..16].copy_from_slice(&micros.to_le_bytes());
    header[24..32].copy_from_slice(&lsn.to_le_bytes());
    let mut digest = CRC.digest();
    digest.update(&header[0..HEADER_CRC_LEN]);
    header[HEADER_CRC_LEN..HEADER_LEN].copy_from_slice(&digest.finalize().to_le_bytes());
    header
}

fn marker_header(txn: u64, lsn: u64) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&RECORD_MAGIC.to_le_bytes());
    header[4] = FORMAT_VERSION;
    header[5] = FLAG_COMMIT;
    header[8..16].copy_from_slice(&txn.to_le_bytes());
    // A marker describes no bytes, so `file_id` and `len` stay zero and the
    // `offset` field carries the commit sequence instead.
    header[24..32].copy_from_slice(&lsn.to_le_bytes());

    let mut digest = CRC.digest();
    digest.update(&header[0..HEADER_CRC_LEN]);
    header[HEADER_CRC_LEN..HEADER_LEN].copy_from_slice(&digest.finalize().to_le_bytes());
    header
}

/// `write_all` for several buffers in one `writev` where the kernel takes them
/// whole, which for a regular file it does; a short write continues from where
/// it stopped, as `write_all` would.
fn write_all_vectored(file: &mut File, mut bufs: &mut [io::IoSlice<'_>]) -> io::Result<()> {
    io::IoSlice::advance_slices(&mut bufs, 0);
    while !bufs.is_empty() {
        match file.write_vectored(bufs) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write whole WAL record",
                ));
            }
            Ok(n) => io::IoSlice::advance_slices(&mut bufs, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_hooks {
    thread_local! {
        /// Under test, commits are stamped ([`super::FLAG_TIME`]) only on a
        /// thread that asks: the log-layout tests pin every record's bytes.
        pub(crate) static STAMP_COMMITS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        /// `--wal-truncate-damaged` for recoveries on this thread alone, so
        /// a test of it does not reach the tests running beside it.
        pub static TRUNCATE_DAMAGED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// Makes the next commit marker written on this thread fail before
        /// touching the file, as a full disk would.
        pub static FAIL_COMMIT_MARKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// Makes the next `Wal::forget_files` on this thread fail before
        /// touching the file, as a full disk would.
        pub static FAIL_FORGET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// How many `Wal::forget_files` calls on this thread `FAIL_FORGET`
        /// lets through before failing one: the second log of a drop.
        pub static FORGETS_BEFORE_FAILING: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };

        /// Makes the next `Wal::forget_files` on this thread fail at its
        /// sync, after the barrier and its commit marker are in the file, and
        /// poison the log, as a failed `fdatasync` does. What a crash keeps
        /// of those bytes is then undecided, which is the case to test.
        pub static FAIL_BARRIER_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// Makes the next `Wal::forget_files` on this thread write its
        /// barrier and then fail at its commit marker, cut back cleanly as a
        /// full disk would leave it: the barrier is in the log, uncommitted,
        /// and the log is not poisoned.
        pub static FAIL_BARRIER_MARKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// Makes the next `Wal::forget_files` on this thread *of the log at
        /// this path* fail before touching the file, as a full disk there
        /// would. Taken when it fires.
        pub static FAIL_FORGET_IN: std::cell::RefCell<Option<std::path::PathBuf>> =
            const { std::cell::RefCell::new(None) };

        /// Chunks of zeros this thread has extended logs with.
        pub static PREALLOCS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };

        /// Fails the next extension of the log with zeros, on this thread.
        pub static FAIL_PREALLOC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// The longest payload one record takes on this thread, for a write
        /// logged as several without 256 MiB of it.
        pub static RECORD_PAYLOAD: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };

        /// Makes the next WAL write on this thread put only this many bytes
        /// in the file and then fail, as a full disk or EIO would.
        pub static SHORT_WAL_WRITE: std::cell::Cell<Option<usize>> =
            const { std::cell::Cell::new(None) };

        /// Makes the next failed WAL write on this thread also fail to be cut
        /// back, leaving its partial record in the log: the failure that
        /// poisons. No real file fails `ftruncate` on demand.
        pub static FAIL_WAL_ROLLBACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

        /// `file_id_for_name` answers these names with these ids on this
        /// thread: the only way to get two names that share one.
        pub static FORCED_FILE_IDS: std::cell::RefCell<std::collections::HashMap<String, u64>> =
            std::cell::RefCell::new(std::collections::HashMap::new());

        /// Makes the next `fdatasync` on this thread of the log in this
        /// directory fail with this OS error, as a writeback error (`EIO`) or
        /// a delayed allocation that finds the disk full (`ENOSPC`) does. Of
        /// that log alone: a vacuum's barrier syncs every log of the process
        /// (`vacuum::outcome_barrier`), and would have poisoned another
        /// test's, for good.
        pub static FAIL_LOG_SYNC: std::cell::RefCell<Option<(std::path::PathBuf, i32)>> =
            const { std::cell::RefCell::new(None) };

        /// Makes the named step of the next keep-tail checkpoint or
        /// truncation on this thread fail: `rename_dir_sync`, `rename_open`,
        /// `rename_seek` and `rename_clone` come after the keep-tail rename
        /// returned `Ok`; `truncate_seek` and `truncate_sync` after
        /// `set_len(0)` did. See `Wal::injected`.
        pub static FAIL_WAL_STEP: std::cell::Cell<Option<&'static str>> =
            const { std::cell::Cell::new(None) };

        /// Data files a checkpoint on this thread has synced.
        pub static CHECKPOINT_SYNCS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };

        /// Runs inside `Wal::checkpoint` after its first pending check and
        /// before it captures what its sync pass covers.
        pub static BEFORE_CHECKPOINT_CAPTURE: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };

        /// Runs inside `Wal::checkpoint` after its data-file sync pass and
        /// before the lengths it sampled are recorded as floors.
        pub static BEFORE_FLOORS_RECORDED: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };

        /// Runs after a replay settled the floors and before its log is
        /// emptied.
        pub static BEFORE_REPLAYED_LOG_DROPPED: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };

        /// Runs inside `Wal::checkpoint` after its data-file sync pass and
        /// before it takes the writer lock: the window a concurrent writer's
        /// records fall into.
        pub static AFTER_CHECKPOINT_SYNC: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };

        /// Runs inside `Wal::forget_files` once its barrier is in the log and
        /// its fences are taken, before its commit marker: the window in
        /// which the barrier's fate is not yet decided. Taken when it runs.
        pub static AFTER_BARRIER_FENCE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };

        /// Makes the next opening of a log's sync handle on this thread fail,
        /// as `EMFILE` would. `Wal::open` and every keep-tail checkpoint
        /// install the handle, so a sync opens one only after a test clears
        /// `sync_handle`; this fails that lazy open.
        pub static FAIL_SYNC_OPEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// See [`FAIL_LOG_SYNC`].
    pub fn fail_log_sync(dir: &std::path::Path, errno: i32) {
        FAIL_LOG_SYNC.with(|f| *f.borrow_mut() = Some((dir.to_path_buf(), errno)));
    }

    /// Takes a failure that has not fired back; whether there was one.
    pub fn disarm_log_sync() -> bool {
        FAIL_LOG_SYNC.with(|f| f.borrow_mut().take().is_some())
    }

    /// The error the sync of the log at `path` is to fail with.
    pub(super) fn take_log_sync_failure(path: &std::path::Path) -> Option<i32> {
        FAIL_LOG_SYNC.with(|f| f.borrow_mut().take_if(|(dir, _)| path.parent() == Some(dir.as_path())).map(|(_, errno)| errno))
    }

    /// Directories whose log `open_and_recover` refuses, as it refuses one it
    /// cannot read, whatever the uid (a mode-000 log refuses nothing to root).
    /// Keyed by path, not by thread: the opens under test run on their own.
    pub static REFUSE_RECOVERY: parking_lot::Mutex<Vec<std::path::PathBuf>> =
        parking_lot::Mutex::new(Vec::new());
}

/// Runs `f`, which may block on disk I/O, without parking a runtime worker.
///
/// On a multi-threaded Tokio runtime this is `block_in_place`: the worker's
/// queue is handed to another thread for the duration, so the tasks behind it
/// — other clients' reads above all — keep running while this thread sits in
/// `fdatasync`. The closure still runs on this thread, synchronously and in
/// the same order, so nothing about what is durable when changes.
///
/// `block_in_place` panics on a current-thread runtime (every plain
/// `#[tokio::test]`), so there — and outside any runtime, or on a
/// `spawn_blocking` thread, where blocking is already fine — `f` simply runs.
///
/// The hand-off is not free: the worker's core goes to another thread, which
/// is woken for it, and the task finishes its poll off the runtime and is
/// woken on a worker again (three context switches for one `fdatasync`, a
/// tenth of a keyed UPDATE's CPU at one client). It is only needed when
/// enough workers would be parked at once to starve the rest. So the first
/// few threads to block ([`inline_blocking_max`], a quarter of the workers)
/// simply block where they are, the other workers stealing what is queued
/// behind them, and only the ones past that hand their queue off.
#[inline]
pub(crate) fn blocking_io<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            let max = inline_blocking_max(&handle);
            if max == 0 {
                return tokio::task::block_in_place(f);
            }
            struct Left;
            impl Drop for Left {
                fn drop(&mut self) {
                    BLOCKED_INLINE.fetch_sub(1, Ordering::AcqRel);
                }
            }
            if BLOCKED_INLINE.fetch_add(1, Ordering::AcqRel) < max {
                let _left = Left;
                INLINE_SYNCS.fetch_add(1, Ordering::Relaxed);
                return f();
            }
            BLOCKED_INLINE.fetch_sub(1, Ordering::AcqRel);
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

/// Runtime workers blocked in [`blocking_io`] without a hand-off, now.
static BLOCKED_INLINE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// How many times [`blocking_io`] blocked a worker where it was.
pub(crate) static INLINE_SYNCS: AtomicU64 = AtomicU64::new(0);

/// How many runtime workers may block at once without handing their queue
/// off: a quarter of the workers, at least one when there are two or more,
/// none on a one-worker runtime (nothing could steal what is queued).
/// `RDB_SYNC_INLINE` sets it; `0` hands off every time, as before.
fn inline_blocking_max(handle: &tokio::runtime::Handle) -> usize {
    static SET: OnceLock<Option<usize>> = OnceLock::new();
    if let Some(set) = SET.get_or_init(|| std::env::var("RDB_SYNC_INLINE").ok().and_then(|v| v.trim().parse().ok())) {
        return *set;
    }
    let workers = handle.metrics().num_workers();
    if workers < 2 { 0 } else { (workers / 4).max(1) }
}

// ---------------------------------------------------------------------------
// Per-database registry
// ---------------------------------------------------------------------------

/// Logs, keyed by database directory.
///
/// Deliberately not one process-global log. A process can open more than one
/// database — every test binary does — and a global would make the second
/// database log into the first one's directory, so its own recovery would find
/// nothing to replay and the writes it deferred would be lost.
///
/// Read on every storage write (several lookups per row), changed only when a
/// database is opened, created or dropped. So it is an immutable snapshot
/// behind an `ArcSwap`: a lookup is a lock-free load and a borrowed-`&str`
/// probe, with no `String` built and no global mutex taken. A change copies
/// the map under `WALS_WRITE` and publishes the copy; every lookup that starts
/// after the store sees it, which is exactly what the mutex gave — a lookup
/// that raced a `remove_for` could already get the old log back then too.
static WALS: OnceLock<arc_swap::ArcSwap<Registry>> = OnceLock::new();

/// Serialises the copy-and-publish of [`WALS`], so two concurrent changes
/// cannot each copy the same snapshot and lose the other's edit.
static WALS_WRITE: Mutex<()> = Mutex::new(());

type Registry = HashMap<String, Arc<Wal>, ahash::RandomState>;

fn wals() -> &'static arc_swap::ArcSwap<Registry> {
    WALS.get_or_init(|| arc_swap::ArcSwap::from_pointee(Registry::default()))
}

/// Applies `edit` to a copy of the registry and publishes the copy.
fn edit_wals<R>(edit: impl FnOnce(&mut Registry) -> R) -> R {
    let _writer = WALS_WRITE.lock();
    let mut next: Registry = (**wals().load()).clone();
    let out = edit(&mut next);
    wals().store(Arc::new(next));
    out
}

/// [`dir_key`] without the allocation, for lookups.
#[inline]
fn dir_key_str(dir: &str) -> &str {
    let trimmed = dir.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() { dir } else { trimmed }
}

/// Canonical key for a database directory, so the path a provider was built
/// with and the one the database was opened with agree.
pub fn dir_key(dir: &str) -> String {
    dir_key_str(dir).to_string()
}

/// The log for `dir`, or `None` when that database has none.
#[inline]
pub fn wal_for(dir: &str) -> Option<Arc<Wal>> {
    wals().load().get(dir_key_str(dir)).cloned()
}

/// Runs `f` with the log for `dir` borrowed rather than cloned out.
///
/// For the storage write path, which looks the log up several times per row:
/// cloning the `Arc` there is an atomic increment and decrement on one cache
/// line shared by every writer thread, and under concurrency that bouncing
/// line — not the lookup — was the cost. Resolved fresh on every call, so a
/// dropped and recreated directory can never be answered with a stale log.
#[inline]
pub fn with_wal_for<R>(dir: &str, f: impl FnOnce(Option<&Wal>) -> R) -> R {
    let snapshot = wals().load();
    f(snapshot.get(dir_key_str(dir)).map(|w| &**w))
}

/// Every installed log, with the directory it belongs to.
///
/// For [`crate::core::log_writer`], which flushes on a timer for commits that
/// did not wait for a sync of their own and so has no one database to ask.
pub fn registered() -> Vec<(String, Arc<Wal>)> {
    wals()
        .load()
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Installs the log for `dir`, replacing any previous one.
pub fn install_for(dir: &str, w: Arc<Wal>) {
    let key = dir_key(dir);
    edit_wals(|m| m.insert(key.clone(), w.clone()));

    // Cloned out and the lock released before any hook runs: a hook that looked
    // the log back up — the obvious thing for one to do — would deadlock on a
    // registry still held here.
    let hooks: Vec<InstallHook> = install_hooks().lock().iter().cloned().collect();
    for hook in hooks {
        hook(&key, &w);
    }
}

/// Told about every log installed from now on.
type InstallHook = Arc<dyn Fn(&str, &Arc<Wal>) + Send + Sync>;

static INSTALL_HOOKS: OnceLock<Mutex<Vec<InstallHook>>> = OnceLock::new();

fn install_hooks() -> &'static Mutex<Vec<InstallHook>> {
    INSTALL_HOOKS.get_or_init(|| Mutex::new(Vec::new()))
}

/// Runs `hook` whenever a log is installed.
///
/// For the backup service, which has to start archiving the log of a database
/// created while it is running. Asking `CREATE DATABASE` to notify it instead
/// would cover that one path and miss every other way a log appears, and would
/// put a backup dependency in the catalogue; this way the registry that knows
/// about the log is the thing that says so.
///
/// Hooks are never removed — they are held for the life of the process — so a
/// hook that outlives what it was registered for must hold a weak reference and
/// do nothing once it cannot be upgraded.
pub fn on_log_installed(hook: impl Fn(&str, &Arc<Wal>) + Send + Sync + 'static) {
    install_hooks().lock().push(Arc::new(hook));
}

/// Forgets the log for `dir`, returning it if one was registered.
///
/// The registry holds an `Arc<Wal>` and an open handle for every directory ever
/// installed, and nothing else removes them — so a directory that goes away
/// leaves both behind for the life of the process.
///
/// **A log must not outlive its directory.** It holds physical redo records
/// naming files *inside* that directory; once the directory is gone the records
/// describe nothing and the log is meaningless. Keeping it registered is not
/// merely wasteful: `DROP DATABASE` unlinks the directory, so the retained
/// handle refers to an unlinked file that no later reader can ever see.
///
/// The `Arc` is returned rather than dropped here, so a caller holding one is
/// unaffected — the handle closes when the last reference goes, not when the
/// registry forgets it.
pub fn remove_for(dir: &str) -> Option<Arc<Wal>> {
    edit_wals(|m| m.remove(dir_key_str(dir)))
}

/// `a, b and c`, for an error naming the files that share an id.
fn describe_paths(paths: &[PathBuf]) -> String {
    let names: Vec<String> = paths.iter().map(|p| p.display().to_string()).collect();
    match names.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} and {}", rest.join(", "), last),
        _ => names.join(""),
    }
}

/// See [`Wal::register_file`].
fn contested_error(file_id: u64, claimants: &[PathBuf]) -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!(
            "WAL file id {file_id:#018x} is claimed by {}; the log takes no \
             records under it, since replay could not tell whose they were",
            describe_paths(claimants)
        ),
    )
}

/// Registers every regular file in `dir` with `wal`, so a log left by a previous
/// run can be resolved before any table has been opened.
///
/// Two names sharing an id leave it contested (see [`Wal::register_file`]),
/// and only the first is counted. That is not an error here: which of them a
/// listing returns first is arbitrary, so neither may be resolved, but a log
/// naming neither can still be replayed. [`open_and_recover`] refuses one
/// that does.
pub fn register_directory(dir: &str, wal: &Wal) -> io::Result<usize> {
    let mut n = 0;
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };

    for entry in entries.flatten() {
        if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        // The log is not a participant in its own replay.
        if name == DEFAULT_WAL_NAME {
            continue;
        }
        match wal.register_file(file_id_for_name(&name), entry.path()) {
            Ok(()) => n += 1,
            Err(e) => log::error!("WAL in {}: {}", dir, e),
        }
    }

    Ok(n)
}

/// Refuses replay of a log holding records for a contested id.
///
/// The choice that loses nothing. Replaying them into either claimant writes
/// one file's bytes into the other; skipping them drops committed writes, and
/// [`open_and_recover`] then truncates the log, the only other copy. Refusing
/// leaves the log and both files untouched. Settling it is a manual step:
/// moving one file away uncontests the id, and replay then writes every record
/// under it to the file that stayed, whichever file they came from. A
/// contested id the log does not name blocks nothing here; it only refuses
/// new records.
fn refuse_ambiguous_replay(dir: &str, wal: &Wal) -> io::Result<()> {
    let contested = wal.contested_files();
    if contested.is_empty() {
        return Ok(());
    }
    // `Wal::open` read these from the log's headers, up to where replay stops.
    let named: Vec<(u64, Vec<PathBuf>)> = {
        let dirty = wal.dirty.lock();
        contested
            .into_iter()
            .filter(|(id, _)| dirty.all || dirty.ids.contains(id))
            .collect()
    };
    if named.is_empty() {
        return Ok(());
    }
    let which: Vec<String> = named
        .iter()
        .map(|(id, paths)| format!("{id:#018x} ({})", describe_paths(paths)))
        .collect();
    Err(io::Error::other(format!(
        "WAL in {dir} holds records for file ids that more than one file claims: {}; \
         replay could not tell which file they belong to, so nothing was replayed \
         and the log was left as it was. Normal use cannot produce this: ids are \
         a 64-bit hash of the file name, unique within one directory. To recover, \
         move the file no table of this database owns out of {dir} (for a table, \
         its catalogue entry names it) and open again; the records then replay \
         into the file that remains. Keep the moved file until the data checks out",
        which.join("; ")
    )))
}

/// Opens the log for `dir`, replaying anything left behind, and installs it.
///
/// Replay happens whether or not logging is currently enabled: a log on disk
/// means writes that may not have reached their data files, and skipping it
/// because the feature was switched off would lose exactly those writes.
pub fn open_and_recover(dir: &str) -> io::Result<(Arc<Wal>, RecoveryStats)> {
    #[cfg(test)]
    if test_hooks::REFUSE_RECOVERY
        .lock()
        .iter()
        .any(|refused| refused.as_path() == Path::new(dir))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Permission denied (os error 13), injected: the log cannot be read",
        ));
    }
    let wal_path = Path::new(dir).join(DEFAULT_WAL_NAME);
    let wal = Arc::new(Wal::open(&wal_path)?);
    register_directory(dir, &wal)?;
    refuse_ambiguous_replay(dir, &wal)?;

    // Before replay, never after: replay then rewrites every committed byte
    // past each cut, and a fragment a replayed record lands beyond cannot
    // survive inside the record slot it tore. See `crate::core::torn_tail`.
    cut_torn_tails_before_replay(dir, &wal)?;

    let files = wal.clone();
    let mut synced = Vec::new();
    let stats = Wal::replay_log(&wal_path, move |id| files.resolve_for_replay(id), None, None, None, None, &mut synced)?;

    // Resume the commit sequence where the previous run left off, so it stays
    // monotonic across restarts and can serve as a durable point-in-time token.
    wal.commit_lsn
        .fetch_max(stats.last_commit_lsn, Ordering::AcqRel);
    // And transaction ids past every one in the log, which a log kept below
    // still holds: pass 1 of the next recovery reads committed-ness by id
    // alone, so an old marker would commit a new transaction's partial writes.
    wal.next_txn
        .fetch_max(stats.last_txn.saturating_add(1), Ordering::AcqRel);

    // A voided record never needs replaying again, so a log holding only those
    // is done with as much as one whose records were applied.
    if stats.applied > 0
        || stats.rolled_back > 0
        || stats.truncated_tail > 0
        || stats.forgotten > 0
    {
        log::info!(
            "WAL recovery in {}: applied {}, rolled back {}, voided {}, unresolved {}, discarded {} trailing bytes",
            dir,
            stats.applied,
            stats.rolled_back,
            stats.forgotten,
            stats.unresolved,
            stats.truncated_tail
        );
        // The replay may have cut files below their floors, and once the log is
        // gone nothing says so.
        settle_floors_after_replay(dir, &wal, &synced)?;
        #[cfg(test)]
        test_hooks::BEFORE_REPLAYED_LOG_DROPPED.with(|hook| {
            if let Some(f) = hook.borrow_mut().as_mut() {
                f();
            }
        });
        // The log has served its purpose; a fresh one starts empty.
        wal.truncate()?;
    } else {
        // Kept: its next record goes where the records this replay read end,
        // which with padding is short of where the file does.
        wal.resume_at(stats.valid_bytes)?;
    }

    Ok((wal, stats))
}

/// Cuts each fixed-record file in `dir` back to whole records, refusing below
/// a durable floor, then clamps the floors to what is there.
fn cut_torn_tails_before_replay(dir: &str, wal: &Wal) -> io::Result<()> {
    let mut floors = wal.floors.lock();
    if let Err(refused) = crate::core::torn_tail::cut_torn_tails(Path::new(dir), &floors) {
        // A replay that was itself cut short may have cut a file below its
        // floor and written only some of what follows. The log still holds
        // that cut and everything after it.
        if !lower_floors_to_logged_cuts(wal, &mut floors) {
            return Err(refused);
        }
        crate::core::torn_tail::cut_torn_tails(Path::new(dir), &floors)?;
    }
    if floors.reconcile(Path::new(dir)) {
        let at = crate::core::torn_tail::Floors::path_for(&wal.path);
        if let Err(e) = floors.store(&at) {
            log::error!("Could not update the durable floors in {}: {}", at.display(), e);
        }
    }
    Ok(())
}

/// Lowers the floor of each file the log's committed records cut to its lowest
/// such cut: every byte past that is in the log. In memory only, for the check
/// before the replay that makes those cuts again. Whether any floor changed.
fn lower_floors_to_logged_cuts(wal: &Wal, floors: &mut crate::core::torn_tail::Floors) -> bool {
    let cuts = match committed_cuts(&wal.path) {
        Ok(cuts) => cuts,
        Err(e) => {
            log::error!("Could not read the cuts in {}: {}", wal.path.display(), e);
            return false;
        }
    };
    let mut changed = false;
    for (file_id, len) in cuts {
        if let Some(path) = wal.resolve_for_replay(file_id)
            && let Ok(meta) = std::fs::metadata(&path)
        {
            let to = crate::core::torn_tail::classify_path(&path).map_or(len, |kind| kind.whole(len));
            changed |= floors.lower(crate::core::torn_tail::FileIdentity::of(&path, &meta), to);
        }
    }
    changed
}

/// The lowest length each file is cut to by the records a replay of the log at
/// `path` would apply.
fn committed_cuts(path: &Path) -> io::Result<HashMap<u64, u64>> {
    let mut committed: HashSet<u64> = HashSet::new();
    let mut cuts: Vec<(u64, u64, u64, u64)> = Vec::new();
    let mut barriers: Vec<(u64, u64, u64)> = Vec::new();
    let mut scan = LogScanner::open(path)?;
    let mut at = 0u64;
    while let Some(h) = scan.next()? {
        at += 1;
        // A stamp's `txn` is a time.
        if h.flags & FLAG_TIME != 0 {
            continue;
        }
        if h.flags & FLAG_COMMIT != 0 {
            committed.insert(h.txn);
        } else if h.flags & FLAG_FORGET != 0 {
            barriers.push((h.txn, h.file_id, at));
        } else if h.flags & FLAG_TRUNCATE != 0 {
            cuts.push((h.txn, h.file_id, h.offset, at));
        }
    }
    let mut lowest: HashMap<u64, u64> = HashMap::new();
    for (txn, file_id, len, at) in cuts {
        let voided = barriers.iter().any(|&(by, id, after)| id == file_id && after > at && committed.contains(&by));
        if committed.contains(&txn) && !voided {
            let kept = lowest.entry(file_id).or_insert(len);
            *kept = (*kept).min(len);
        }
    }
    Ok(lowest)
}

/// Takes the lengths a replay left as the floors, and stores them before its
/// log is emptied. A crash before the store replays the same log again.
///
/// Raised as well as lowered for the files it wrote, `synced`: they are
/// durable to their ends, and with the log goes the only other copy. Left at a
/// cut the file has since grown past, the floor would let a later loss of
/// those records pass for a torn append.
///
/// Where they cannot be stored, the file on disk goes instead: without it the
/// next open checks nothing, while one naming a floor above a file it was
/// rightly cut below would refuse the database after its next torn append.
fn settle_floors_after_replay(dir: &str, wal: &Wal, synced: &[u64]) -> io::Result<()> {
    use crate::core::torn_tail::{FileIdentity, Floors, classify_path};
    let mut floors = wal.floors.lock();
    let at = Floors::path_for(&wal.path);
    for &file_id in synced {
        if let Some(path) = wal.resolve_for_replay(file_id)
            && let Some(kind) = classify_path(&path)
            && let Ok(meta) = std::fs::metadata(&path)
        {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            floors.set(FileIdentity::of(&path, &meta), &name, kind.whole(meta.len()));
        }
    }
    floors.reconcile(Path::new(dir));
    // Compared with the disk's: the store before the replay may have failed.
    if Floors::load(&at) == *floors {
        return Ok(());
    }
    if let Err(e) = floors.store(&at) {
        log::error!("Could not update the durable floors in {}: {}; removing them", at.display(), e);
        match std::fs::remove_file(&at) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => sync_parent_dir(&at)?,
        }
    }
    Ok(())
}

/// [`Wal::lower_floor`] on the log of `dir`; with none installed (logging
/// switched off), on the floors a past run stored there, which nothing else
/// would lower before the next open reads them.
pub fn lower_floor_for(dir: &str, path: &Path, len: u64) -> io::Result<()> {
    with_wal_for(dir, |w| match w {
        Some(w) => w.lower_floor(path, len),
        None => crate::core::torn_tail::lower_floor_on_disk(
            &Path::new(dir).join(DEFAULT_WAL_NAME),
            path,
            len,
        ),
    })
}

/// What a stretch of log bytes covers, without replaying it.
///
/// Returns `(first_lsn, last_lsn, commit_count)`, where the sequences are zero
/// when the stretch holds no commit marker at all. Only headers are examined,
/// so this is a linear walk that skips over every payload rather than reading
/// it — which is what lets the archiver label a 64 MiB segment for the manifest
/// without a second pass over the data.
///
/// Stops at the first malformed record, exactly as replay does, so a torn tail
/// cannot make the range claim more than it covers.
pub fn scan_commit_range(bytes: &[u8]) -> (u64, u64, u64) {
    let mut first = 0u64;
    let mut last = 0u64;
    let mut commits = 0u64;
    let mut offset = 0usize;

    while offset + HEADER_LEN <= bytes.len() {
        let header = &bytes[offset..offset + HEADER_LEN];

        let magic = u32::from_le_bytes(header[0..4].try_into().expect("4 bytes"));
        if magic != RECORD_MAGIC || header[4] != FORMAT_VERSION {
            break;
        }

        let len = u32::from_le_bytes(header[32..36].try_into().expect("4 bytes")) as usize;
        if len > MAX_RECORD_PAYLOAD || offset + HEADER_LEN + len > bytes.len() {
            break;
        }

        let stored_crc = u32::from_le_bytes(
            header[HEADER_CRC_LEN..HEADER_LEN]
                .try_into()
                .expect("4 bytes"),
        );
        let mut digest = CRC.digest();
        digest.update(&header[0..HEADER_CRC_LEN]);
        digest.update(&bytes[offset + HEADER_LEN..offset + HEADER_LEN + len]);
        if digest.finalize() != stored_crc {
            break;
        }

        if header[5] & FLAG_COMMIT != 0 {
            // A marker carries its commit sequence in the otherwise unused
            // `offset` field.
            let lsn = u64::from_le_bytes(header[24..32].try_into().expect("8 bytes"));
            if first == 0 || lsn < first {
                first = lsn;
            }
            last = last.max(lsn);
            commits += 1;
        }

        offset += HEADER_LEN + len;
    }

    (first, last, commits)
}

/// The latest commit time stamped in a run of log records ([`FLAG_TIME`]),
/// Unix microseconds; `None` when it carries no stamps.
pub fn scan_commit_times(bytes: &[u8]) -> Option<u64> {
    let mut last: Option<u64> = None;
    let mut offset = 0usize;
    while offset + HEADER_LEN <= bytes.len() {
        let header = &bytes[offset..offset + HEADER_LEN];
        let magic = u32::from_le_bytes(header[0..4].try_into().expect("4 bytes"));
        if magic != RECORD_MAGIC || header[4] != FORMAT_VERSION {
            break;
        }
        let len = u32::from_le_bytes(header[32..36].try_into().expect("4 bytes")) as usize;
        if len > MAX_RECORD_PAYLOAD || offset + HEADER_LEN + len > bytes.len() {
            break;
        }
        if header[5] & FLAG_TIME != 0 {
            let micros = u64::from_le_bytes(header[8..16].try_into().expect("8 bytes"));
            last = Some(last.map_or(micros, |l| l.max(micros)));
        }
        offset += HEADER_LEN + len;
    }
    last
}

/// The ids of every file a run of log records writes to, read from the
/// framing alone, as [`scan_commit_range`] reads it. A backup records the
/// names behind them with each archived bundle, so a restore can create a
/// file the snapshot did not hold (one made after it was taken).
pub fn scan_file_ids(bytes: &[u8]) -> std::collections::BTreeSet<u64> {
    let mut ids = std::collections::BTreeSet::new();
    let mut offset = 0usize;
    while offset + HEADER_LEN <= bytes.len() {
        let header = &bytes[offset..offset + HEADER_LEN];
        let magic = u32::from_le_bytes(header[0..4].try_into().expect("4 bytes"));
        if magic != RECORD_MAGIC || header[4] != FORMAT_VERSION {
            break;
        }
        let len = u32::from_le_bytes(header[32..36].try_into().expect("4 bytes")) as usize;
        if len > MAX_RECORD_PAYLOAD || offset + HEADER_LEN + len > bytes.len() {
            break;
        }
        if header[5] & (FLAG_COMMIT | FLAG_FENCE | FLAG_TIME) == 0 {
            ids.insert(u64::from_le_bytes(header[16..24].try_into().expect("8 bytes")));
        }
        offset += HEADER_LEN + len;
    }
    ids
}

/// What a run of log records leaves undecided, read as replay's first pass
/// reads it: see [`open_transactions`].
#[derive(Debug, Clone, Default)]
pub struct OpenTransactions {
    /// Bytes of whole records from the start, where replay stops too.
    pub valid_bytes: u64,
    /// Every transaction with a record and no commit marker anywhere in the
    /// run: `(txn, byte offset, ordinal)` of its first record, lowest first.
    pub open: Vec<(u64, u64, u64)>,
    /// Every transaction a marker in the run commits.
    pub committed: HashSet<u64>,
}

/// The transactions a log at `path` leaves open, and where each one's records
/// begin.
///
/// Replay applies a record only when its transaction's marker is somewhere in
/// what it replays, so a log replayed in pieces discards a transaction whose
/// marker is in a later piece. A standby replays the archive in pieces as it
/// arrives (`backup::standby`) and keeps the bytes from the first record of
/// the oldest transaction still open, to replay again with the next piece.
pub fn open_transactions(path: &Path) -> io::Result<OpenTransactions> {
    let mut first_at: HashMap<u64, (u64, u64)> = HashMap::new();
    let mut committed: HashSet<u64> = HashSet::new();
    let mut scan = LogScanner::open(path)?;
    let mut ordinal = 0u64;
    loop {
        let at = scan.consumed;
        let Some(h) = scan.next()? else { break };
        if h.flags & FLAG_TIME != 0 {
            // A stamp is no transaction's: one held open would keep the
            // standby's bytes from it for good.
        } else if h.flags & FLAG_COMMIT != 0 {
            committed.insert(h.txn);
        } else {
            first_at.entry(h.txn).or_insert((at, ordinal));
        }
        ordinal += 1;
    }
    let mut open: Vec<(u64, u64, u64)> = first_at
        .into_iter()
        .filter(|(txn, _)| !committed.contains(txn))
        .map(|(txn, (at, ordinal))| (txn, at, ordinal))
        .collect();
    open.sort_by_key(|&(txn, at, _)| (at, txn));
    Ok(OpenTransactions {
        valid_bytes: scan.consumed,
        open,
        committed,
    })
}

/// A committed generation fence in a run of log records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogFence {
    /// Its place among the records, counting from 0.
    pub ordinal: u64,
    pub kind: FenceKind,
    pub generation: String,
    /// The commit sequence of the marker that committed it.
    pub lsn: u64,
}

/// Which records of a run a replay applies, for a target holding one
/// generation: see [`plan_generations`].
#[derive(Clone, Debug, Default)]
pub struct ReplaySpan {
    /// Records at or before this ordinal belong to an earlier generation.
    pub after: Option<u64>,
    /// Records at or past this ordinal belong to a generation no replay of
    /// this run reaches: the fence there.
    pub stopped_at: Option<LogFence>,
    /// A `Created` fence was crossed: the target must be emptied before the
    /// records after it are applied.
    pub wipe: bool,
    /// The generation the target holds once replayed (`None` when it held
    /// none and nothing named one).
    pub generation: Option<String>,
}

impl ReplaySpan {
    pub fn contains(&self, ordinal: u64) -> bool {
        self.after.is_none_or(|a| ordinal > a) && self.stopped_at.as_ref().is_none_or(|f| ordinal < f.ordinal)
    }
}

/// The committed fences of the log at `path`, in log order, with markers
/// past `upto` committing nothing.
pub fn fences_in(path: &Path, upto: Option<u64>) -> io::Result<Vec<LogFence>> {
    let mut open: Vec<(u64, u64, FenceKind, String)> = Vec::new();
    let mut fences: Vec<LogFence> = Vec::new();
    let mut scan = LogScanner::open(path)?;
    let mut ordinal = 0u64;
    while let Some(h) = scan.next()? {
        let at = ordinal;
        ordinal += 1;
        if h.flags & FLAG_FENCE != 0 {
            open.push((at, h.txn, FenceKind::from_code(h.offset), String::from_utf8_lossy(&scan.payload).into_owned()));
        } else if h.flags & FLAG_COMMIT != 0 && upto.is_none_or(|ceiling| h.offset <= ceiling) {
            // The first marker of its transaction after it, as a barrier's.
            if let Some(i) = open.iter().position(|(_, txn, _, _)| *txn == h.txn) {
                let (ordinal, _, kind, generation) = open.remove(i);
                fences.push(LogFence { ordinal, kind, generation, lsn: h.offset });
            }
        }
    }
    fences.sort_by_key(|f| f.ordinal);
    Ok(fences)
}

/// Which records of the log at `path` a replay applies to a target holding
/// generation `holding`.
///
/// Records before the target's own fence are an earlier generation's. Past
/// it, a `Created` fence is crossed by emptying the target (the database
/// started afresh, and everything after is logged); a `Replaced` fence is
/// where the replay stops, since what the directory held after it is in no
/// log. A target whose generation is unknown — a copy that predates
/// generations — has no fence of its own in the run, so everything up to the
/// first fence it cannot cross is its own.
pub fn plan_generations(path: &Path, upto: Option<u64>, holding: Option<&str>) -> io::Result<ReplaySpan> {
    let fences = fences_in(path, upto)?;
    let mut span = ReplaySpan {
        generation: holding.map(str::to_string),
        ..ReplaySpan::default()
    };
    let own = holding.and_then(|g| fences.iter().position(|f| f.generation == g));
    let from = match own {
        Some(i) => {
            span.after = Some(fences[i].ordinal);
            i + 1
        }
        None => 0,
    };
    for fence in &fences[from..] {
        match fence.kind {
            FenceKind::Created => {
                span.after = Some(fence.ordinal);
                span.wipe = true;
                span.generation = Some(fence.generation.clone());
            }
            FenceKind::Replaced => {
                span.stopped_at = Some(fence.clone());
                break;
            }
        }
    }
    Ok(span)
}

/// The fences a run of log records commits, from the framing alone, as
/// [`scan_commit_range`] reads it: `(kind, generation, commit sequence)`.
/// What a backup records with each archived bundle, so a restore can be
/// planned around them from the catalogue.
pub fn scan_fences(bytes: &[u8]) -> Vec<(FenceKind, String, u64)> {
    let mut open: Vec<(u64, FenceKind, String)> = Vec::new();
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset + HEADER_LEN <= bytes.len() {
        let header = &bytes[offset..offset + HEADER_LEN];
        let magic = u32::from_le_bytes(header[0..4].try_into().expect("4 bytes"));
        if magic != RECORD_MAGIC || header[4] != FORMAT_VERSION {
            break;
        }
        let len = u32::from_le_bytes(header[32..36].try_into().expect("4 bytes")) as usize;
        if len > MAX_RECORD_PAYLOAD || offset + HEADER_LEN + len > bytes.len() {
            break;
        }
        let txn = u64::from_le_bytes(header[8..16].try_into().expect("8 bytes"));
        let field = u64::from_le_bytes(header[24..32].try_into().expect("8 bytes"));
        if header[5] & FLAG_FENCE != 0 {
            let payload = &bytes[offset + HEADER_LEN..offset + HEADER_LEN + len];
            open.push((txn, FenceKind::from_code(field), String::from_utf8_lossy(payload).into_owned()));
        } else if header[5] & FLAG_COMMIT != 0 {
            if let Some(i) = open.iter().position(|(t, _, _)| *t == txn) {
                let (_, kind, generation) = open.remove(i);
                out.push((kind, generation, field));
            }
        }
        offset += HEADER_LEN + len;
    }
    out
}

type FenceHook = Box<dyn Fn(&Path, FenceKind, &str) + Send + Sync>;

static FENCE_HOOKS: std::sync::RwLock<Vec<FenceHook>> = std::sync::RwLock::new(Vec::new());

/// Calls `hook` with the directory of every log a fence is written to, for
/// the backup service, which takes a snapshot after a fence no replay can
/// cross. Hooks live for the process.
pub fn on_fence(hook: impl Fn(&Path, FenceKind, &str) + Send + Sync + 'static) {
    FENCE_HOOKS.write().unwrap_or_else(|e| e.into_inner()).push(Box::new(hook));
}

fn notify_fence(log: &Path, kind: FenceKind, generation: &str) {
    let dir = log.parent().unwrap_or(Path::new(""));
    for hook in FENCE_HOOKS.read().unwrap_or_else(|e| e.into_inner()).iter() {
        hook(dir, kind, generation);
    }
}

/// For each file a log at `path` writes to, the lowest offset any of its
/// records writes at. A restore creates a file the snapshot did not hold only
/// when this is 0: a log that covers the file from its first byte. One whose
/// earlier bytes were written around the log (a file built by copying and
/// renaming, as a replication log's compaction does) would come back as a
/// hole followed by the logged tail, which reads as nothing at all.
pub fn file_starts(path: &Path) -> io::Result<std::collections::HashMap<u64, u64>> {
    let mut starts: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
    let mut scan = LogScanner::open(path)?;
    while let Some(h) = scan.next()? {
        // A cut writes nothing, so it says nothing about where the log's
        // coverage of the file begins.
        if h.flags & (FLAG_COMMIT | FLAG_FORGET | FLAG_FENCE | FLAG_TRUNCATE | FLAG_TIME) != 0 {
            continue;
        }
        let start = starts.entry(h.file_id).or_insert(h.offset);
        *start = (*start).min(h.offset);
    }
    Ok(starts)
}

/// Whether a long-running statement should commit and open a fresh transaction.
///
/// An open transaction blocks checkpointing — the log cannot be reclaimed while
/// a pending overwrite still points into it — so a statement that runs for
/// millions of rows would otherwise grow the log without bound. Breaking it into
/// batches lets the log be reclaimed, at the cost of the statement being atomic
/// per batch rather than as a whole.
///
/// Returns `false` when there is no log, where no such limit applies.
pub fn should_break_transaction<S: crate::core::storage_providers::traits::StorageIO>(
    io: &S,
) -> bool {
    match io.get_location().and_then(|loc| wal_for(&loc)) {
        Some(w) => w.grant_break(crate::wal_checkpoint_bytes()),
        None => false,
    }
}

/// Whether a statement's storage transaction on `io` may be committed in
/// parts at all ([`should_break_transaction`] says when the log asks for it):
/// for a statement that is to let go of what waits for the commit.
pub(crate) fn may_break_transaction<S: crate::core::storage_providers::traits::StorageIO>(io: &S) -> bool {
    io.get_location().is_some_and(|loc| wal_for(&loc).is_some())
}

impl Wal {
    /// Whether a long transaction should commit now so the log can be
    /// checkpointed: past the threshold, at most once per eighth of it.
    ///
    /// It used to answer yes for *every* call once the log passed the
    /// threshold, and the log stays past it for as long as checkpoints
    /// decline — so a compaction under write load committed after every row,
    /// one transaction per row for the rest of the run. Spacing the answers by
    /// what has been logged since the last yes keeps the batches large while
    /// still letting the log be cut.
    fn grant_break(&self, threshold: u64) -> bool {
        let logged = self.bytes_since_checkpoint.load(Ordering::Relaxed);
        if logged < threshold {
            return false;
        }
        let last = self.break_granted_at.load(Ordering::Relaxed);
        // A checkpoint since the last grant reset the counter below it.
        let due = logged < last || logged - last >= (threshold / 8).max(1);
        due && self
            .break_granted_at
            .compare_exchange(last, logged, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }
}

/// The most logs [`checkpoint_all`] works on at once.
const CHECKPOINTS_AT_ONCE: usize = 8;

/// Checkpoints every installed log that holds anything, for process
/// shutdown: up to [`CHECKPOINTS_AT_ONCE`] at a time, a thread each, since a
/// checkpoint is mostly the disk's syncs and the logs share no file. A log
/// that fails is logged and stops no other; the error returned is that of the
/// first by path.
pub fn checkpoint_all() -> io::Result<()> {
    checkpoint_all_until(None).map(|_| ())
}

/// [`checkpoint_all`], none begun after `until`; how many were left. A log
/// left as it is holds nothing back: the next start replays it.
pub(crate) fn checkpoint_all_until(until: Option<std::time::Instant>) -> io::Result<usize> {
    checkpoint_each(&every_log(), CHECKPOINTS_AT_ONCE, until)
}

/// [`checkpoint_all`], `at_once` logs at a time: fewer beside sessions that
/// wait for the same disk.
pub(crate) fn checkpoint_all_by(at_once: usize) -> io::Result<()> {
    checkpoint_each(&every_log(), at_once, None).map(|_| ())
}

fn every_log() -> Vec<Arc<Wal>> {
    let mut logs: Vec<Arc<Wal>> = wals().load().values().cloned().collect();
    logs.sort_by(|a, b| a.path().cmp(b.path()));
    logs
}

fn checkpoint_each(logs: &[Arc<Wal>], at_once: usize, until: Option<std::time::Instant>) -> io::Result<usize> {
    let due: Vec<&Arc<Wal>> = logs.iter().filter(|w| !w.nothing_to_checkpoint()).collect();
    let next = AtomicUsize::new(0);
    let left = AtomicUsize::new(0);
    let failed: Mutex<Vec<(usize, io::Error)>> = Mutex::new(Vec::new());
    let work = || {
        while let Some(w) = due.get(next.fetch_add(1, Ordering::Relaxed)) {
            if until.is_some_and(|until| std::time::Instant::now() >= until) {
                left.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if let Err(e) = w.checkpoint() {
                log::error!("WAL checkpoint failed for {:?}: {}", w.path(), e);
                let at = due.iter().position(|d| Arc::ptr_eq(d, w)).unwrap_or(usize::MAX);
                failed.lock().push((at, e));
            }
        }
    };
    std::thread::scope(|scope| {
        // This thread is one of them, so all of it runs even where no other
        // can be started.
        for _ in 1..at_once.min(due.len()) {
            if std::thread::Builder::new().name("wal-checkpoint".into()).spawn_scoped(scope, &work).is_err() {
                break;
            }
        }
        work();
    });
    match failed.into_inner().into_iter().min_by_key(|(at, _)| *at) {
        Some((_, e)) => Err(e),
        None => Ok(left.into_inner()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("rastdb_wal_")
            .tempdir()
            .unwrap()
    }

    fn read_file(p: &Path) -> Vec<u8> {
        std::fs::read(p).unwrap_or_default()
    }

    /// The records of the log at `p`: the file without the zeros ahead of
    /// its append point, which is what the file was before it had any.
    fn records(p: &Path) -> Vec<u8> {
        let mut raw = read_file(p);
        raw.truncate(records_len(p) as usize);
        raw
    }

    fn resolver(p: PathBuf) -> impl Fn(u64) -> Option<PathBuf> {
        move |_| Some(p.clone())
    }

    /// `RESTORE … AT TIME`: each commit's time is in the log, so a replay
    /// stops at the last commit at or before an instant; a stamp is no
    /// transaction (its `txn` is a time), so it neither raises the id a
    /// reopened log resumes from nor is left open for a standby to keep.
    #[test]
    fn a_replay_stops_at_the_last_commit_at_or_before_an_instant() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        let id = file_id_for_name("t.db");
        test_hooks::STAMP_COMMITS.with(|s| s.set(true));
        let wal = Wal::open(&wal_path).unwrap();
        wal.log_and_commit(id, 0, b"aaaa").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(3));
        let instant = now_micros();
        std::thread::sleep(std::time::Duration::from_millis(3));
        wal.log_and_commit(id, 4, b"bbbb").unwrap();
        let txn = wal.begin();
        wal.log(txn, id, 8, b"cccc").unwrap();
        wal.commit_txn(txn).unwrap();

        let bytes = std::fs::read(&wal_path).unwrap();
        assert!(scan_commit_times(&bytes).is_some_and(|t| t > instant), "the commits are stamped");
        assert!(open_transactions(&wal_path).unwrap().open.is_empty(), "a stamp is no open transaction");

        let cut = TimeCut { micros: instant, floor: 0 };
        let stats = Wal::recover_until(&wal_path, resolver(data.clone()), None, Some(cut)).unwrap();
        assert_eq!(std::fs::read(&data).unwrap(), b"aaaa", "only the commit before the instant");
        assert!(stats.stopped_at_time);
        assert!(stats.last_txn < 1_000, "a stamp's time is not a transaction id: {}", stats.last_txn);
        assert!(stats.last_commit_micros > instant);

        // Below the floor (the copy's consistency point) a commit is replayed
        // whatever its time.
        std::fs::remove_file(&data).unwrap();
        let cut = TimeCut { micros: instant, floor: 2 };
        Wal::recover_until(&wal_path, resolver(data.clone()), None, Some(cut)).unwrap();
        assert_eq!(std::fs::read(&data).unwrap(), b"aaaabbbb");

        // Without a cut, everything.
        std::fs::remove_file(&data).unwrap();
        Wal::recover_until(&wal_path, resolver(data.clone()), None, None).unwrap();
        assert_eq!(std::fs::read(&data).unwrap(), b"aaaabbbbcccc");
    }

    #[test]
    fn logs_and_replays_committed_records() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        let wal = Wal::open(&wal_path).unwrap();
        wal.log_and_commit(1, 0, b"hello ").unwrap();
        wal.log_and_commit(1, 6, b"world").unwrap();

        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 2);
        assert_eq!(stats.rolled_back, 0);
        assert_eq!(read_file(&data), b"hello world");
    }

    /// Writes logged together (`log_run_from`) are the records each alone
    /// would be: replayed the same, in their order, and counted the same; and
    /// one that does not fit its bytes logs none of them.
    #[test]
    fn a_run_of_writes_replays_as_its_records_one_by_one() {
        let writes: [(u64, u32); 4] = [(8, 4), (0, 8), (12, 2), (9, 1)];
        let bytes = b"AAAAbbbbbbbbCCd";
        let mut replayed = Vec::new();
        for together in [false, true] {
            let dir = temp_dir();
            let wal_path = dir.path().join(DEFAULT_WAL_NAME);
            let data = dir.path().join("table.db");
            let wal = Wal::open(&wal_path).unwrap();
            let txn = wal.begin();
            if together {
                wal.log_run_from(txn, 1, &writes, bytes, Incarnation::UNFENCED).unwrap();
            } else {
                let mut rest = &bytes[..];
                for (offset, len) in writes {
                    let (part, after) = rest.split_at(len as usize);
                    wal.log(txn, 1, offset, part).unwrap();
                    rest = after;
                }
            }
            let logged = (
                wal.write_pos.load(Ordering::Relaxed),
                wal.issued.load(Ordering::Relaxed),
                wal.bytes_since_checkpoint.load(Ordering::Relaxed),
            );
            assert!(wal.log_run_from(txn, 1, &[(0, 1), (1, 9)], b"xx", Incarnation::UNFENCED).is_err());
            assert_eq!(wal.write_pos.load(Ordering::Relaxed), logged.0, "a refused run was logged");
            wal.commit_txn(txn).unwrap();
            drop(wal);
            let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
            replayed.push((logged, stats.applied, read_file(&data)));
        }
        assert_eq!(replayed[0].2, b"bbbbbbbbAdAACC");
        assert_eq!(replayed[0], replayed[1]);
    }

    /// The atomicity guarantee: a transaction that never reached its commit
    /// record contributes nothing, even though its bytes are in the log.
    #[test]
    fn uncommitted_transaction_is_rolled_back() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        let wal = Wal::open(&wal_path).unwrap();

        // A committed transaction.
        let t1 = wal.begin();
        wal.log(t1, 1, 0, b"AAAA").unwrap();
        wal.commit_txn(t1).unwrap();

        // A transaction that died before committing — as if the process was
        // killed between writing the row bytes and the pointer record.
        // Logged and flushed, but the transaction never ends: no marker.
        let t2 = wal.begin();
        let s = wal.log(t2, 1, 4, b"BBBB").unwrap();
        wal.commit_through(s).unwrap();

        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 1);
        assert_eq!(stats.rolled_back, 1);
        assert_eq!(
            read_file(&data),
            b"AAAA",
            "the half-finished write must not appear"
        );
    }

    /// A multi-file write is all-or-nothing: both records carry the same txn and
    /// only the last one commits.
    #[test]
    fn multi_file_transaction_applies_together() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let rows = dir.path().join("rows.db");
        let ptrs = dir.path().join("ptrs.db");

        let rows_id = file_id_for_name("rows.db");
        let ptrs_id = file_id_for_name("ptrs.db");

        let wal = Wal::open(&wal_path).unwrap();
        let txn = wal.begin();
        wal.log(txn, rows_id, 0, b"ROWDATA").unwrap();
        wal.log(txn, ptrs_id, 0, b"PTR").unwrap();
        wal.commit_txn(txn).unwrap();

        let rows_c = rows.clone();
        let ptrs_c = ptrs.clone();
        let stats = Wal::recover(&wal_path, move |id| {
            if id == rows_id {
                Some(rows_c.clone())
            } else if id == ptrs_id {
                Some(ptrs_c.clone())
            } else {
                None
            }
        })
        .unwrap();

        assert_eq!(stats.applied, 2);
        assert_eq!(read_file(&rows), b"ROWDATA");
        assert_eq!(read_file(&ptrs), b"PTR");
    }

    /// A committed barrier voids its file's earlier records and only those:
    /// what comes after it, and every other file's records, still replay. A
    /// file deleted and created again under one name has one id, so without
    /// this the deleted file's bytes landed in the new one.
    #[test]
    fn a_barrier_voids_only_its_files_earlier_records() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let reborn = dir.path().join("reborn.db");
        let other = dir.path().join("other.db");
        let reborn_id = file_id_for_name("reborn.db");
        let other_id = file_id_for_name("other.db");

        let wal = Wal::open(&wal_path).unwrap();
        // The first incarnation, longer than the second will be. An uncommitted
        // transaction spans the barrier and commits after it: voided too, as
        // the bytes describe the deleted file whenever they commit.
        let late = wal.begin();
        wal.log(late, reborn_id, 12, b"LATE").unwrap();
        wal.log_and_commit(reborn_id, 0, b"OLD-OLD-OLD-").unwrap();
        wal.log_and_commit(other_id, 0, b"keep").unwrap();
        wal.forget_files(&[reborn_id]).unwrap();
        wal.commit_txn(late).unwrap();
        // The second incarnation, deleted in turn: the last barrier is the one
        // that counts, or a second rewrite before a checkpoint would bring
        // this one's bytes into the third.
        wal.log_and_commit(reborn_id, 0, b"MID-MID").unwrap();
        wal.forget_files(&[reborn_id]).unwrap();
        // The third.
        wal.log_and_commit(reborn_id, 0, b"new").unwrap();
        wal.log_and_commit(other_id, 4, b"!").unwrap();

        let (r, o) = (reborn.clone(), other.clone());
        let stats = Wal::recover(&wal_path, move |id| {
            (id == reborn_id)
                .then(|| r.clone())
                .or_else(|| (id == other_id).then(|| o.clone()))
        })
        .unwrap();
        assert_eq!(read_file(&reborn), b"new", "a voided record reached the file");
        assert_eq!(read_file(&other), b"keep!", "another file's records were voided");
        assert_eq!(stats.forgotten, 3);
        assert_eq!(stats.applied, 3);
    }

    /// A log whose records were all voided is done with, like one whose
    /// records were applied, and is truncated: kept, its old commit markers
    /// would outlive the process that wrote them.
    #[test]
    fn a_log_of_only_voided_records_is_truncated_by_recovery() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().into_owned();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let id = file_id_for_name("gone.db");
        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(id, 0, b"gone").unwrap();
            wal.forget_files(&[id]).unwrap();
        }
        let (_wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!((stats.applied, stats.forgotten), (0, 1));
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(),
            0,
            "a log recovery finished with was kept"
        );
        remove_for(&dir_str);
    }

    /// A log recovery keeps (here, one naming a file that is not there) still
    /// holds its commit markers, which name transactions by id. The next
    /// process must not hand those ids out again: one of its transactions,
    /// cut off by a crash before committing, read as committed by the old
    /// marker and its partial writes were replayed.
    #[test]
    fn a_kept_log_does_not_commit_a_later_processs_transaction() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().into_owned();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"").unwrap();
        let missing = file_id_for_name("missing.db");
        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(missing, 0, b"elsewhere").unwrap();
        }
        let (wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!(stats.unresolved, 1);
        assert!(
            std::fs::metadata(&wal_path).unwrap().len() > 0,
            "the log was truncated, so it no longer tests a kept one"
        );
        // A transaction cut off before its commit.
        let txn = wal.begin();
        wal.log(txn, file_id_for_name("t.db"), 0, b"torn").unwrap();
        drop(wal);
        remove_for(&dir_str);

        let (_wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!(read_file(&data), b"", "an uncommitted transaction was replayed");
        assert_eq!(stats.applied, 0);
        remove_for(&dir_str);
    }

    /// A barrier whose commit marker never reached the log voids nothing, and
    /// recovery to a point before the barrier committed keeps what it voids:
    /// the file still existed then.
    #[test]
    fn an_uncommitted_or_later_barrier_voids_nothing() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        let id = file_id_for_name("t.db");

        let wal = Wal::open(&wal_path).unwrap();
        wal.log_and_commit(id, 0, b"kept").unwrap(); // commit sequence 1
        let before_barrier = records(&wal_path).len() as u64;
        wal.forget_files(&[id]).unwrap(); // commit sequence 2
        let with_barrier = records(&wal_path);

        // Cut just before the barrier's marker: a torn tail.
        let torn = dir.path().join("torn.log");
        std::fs::write(&torn, &with_barrier[..with_barrier.len() - HEADER_LEN]).unwrap();
        assert!(with_barrier.len() as u64 > before_barrier + HEADER_LEN as u64);
        let stats = Wal::recover(&torn, resolver(data.clone())).unwrap();
        assert_eq!(read_file(&data), b"kept", "an uncommitted barrier voided a record");
        assert_eq!(stats.forgotten, 0);

        std::fs::remove_file(&data).unwrap();
        let stats = Wal::recover_upto(&wal_path, resolver(data.clone()), Some(1)).unwrap();
        assert_eq!(read_file(&data), b"kept", "a barrier past the ceiling voided a record");
        assert_eq!(stats.forgotten, 0);

        std::fs::remove_file(&data).unwrap();
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert!(!data.exists(), "replay recreated a file whose records were all voided");
        assert_eq!(stats.forgotten, 1);
    }

    /// A barrier names a file but describes no bytes, so a checkpoint owes the
    /// file nothing for it.
    #[test]
    fn a_barrier_gives_a_checkpoint_nothing_to_flush() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("t.db");

        let wal = Wal::open(&wal_path).unwrap();
        wal.register_file(id, &data).unwrap();
        wal.forget_files(&[id]).unwrap();
        test_hooks::CHECKPOINT_SYNCS.with(|n| n.set(0));
        assert!(wal.checkpoint().unwrap());
        assert_eq!(test_hooks::CHECKPOINT_SYNCS.with(|n| n.get()), 0);
        drop(wal);

        // Nor does a log reopened with a barrier still in it.
        let wal = Wal::open(&wal_path).unwrap();
        wal.forget_files(&[id]).unwrap();
        drop(wal);
        assert!(log_extent(&wal_path, std::fs::metadata(&wal_path).unwrap().len()).unwrap().ids.is_empty());
    }

    /// An in-place write logged before its file was deleted waits for its
    /// transaction to commit, and the fence only refuses records framed after
    /// the barrier. Applied at the commit, it opened the path afresh and wrote
    /// the deleted file's bytes into whatever file had taken the name since,
    /// or created the file again when none had. Replay voids that record (it
    /// precedes the barrier), so the live apply skips it too, applies the
    /// transaction's other writes, and the commit says what it skipped.
    #[test]
    fn a_held_overwrite_does_not_reach_a_file_deleted_since_it_was_logged() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let reborn = dir.path().join("reborn.db");
        let gone = dir.path().join("gone.db");
        let other = dir.path().join("other.db");
        std::fs::write(&reborn, b"old-old-old").unwrap();
        std::fs::write(&gone, b"old").unwrap();
        std::fs::write(&other, b"....").unwrap();
        let (reborn_id, gone_id, other_id) = (
            file_id_for_name("reborn.db"),
            file_id_for_name("gone.db"),
            file_id_for_name("other.db"),
        );
        let wal = Wal::open(&wal_path).unwrap();
        for (id, path) in [(reborn_id, &reborn), (gone_id, &gone), (other_id, &other)] {
            wal.register_file(id, path).unwrap();
        }

        let born = Incarnation::new();
        let txn = wal.begin();
        wal.log_in_place_from(txn, reborn_id, 0, b"GHOST", born).unwrap();
        wal.log_in_place_from(txn, gone_id, 0, b"GHOST", born).unwrap();
        wal.log_in_place_from(txn, other_id, 0, b"kept", born).unwrap();
        // The drop: barrier, files deleted, one name taken again.
        wal.forget_files(&[reborn_id, gone_id]).unwrap();
        std::fs::remove_file(&reborn).unwrap();
        std::fs::remove_file(&gone).unwrap();
        std::fs::write(&reborn, b"new").unwrap();

        let committed = wal.commit_txn(txn);
        assert_eq!(read_file(&reborn), b"new", "a held write reached the successor's file");
        assert!(!gone.exists(), "a held write created a deleted file again");
        assert_eq!(read_file(&other), b"kept", "the transaction's other write was dropped");
        assert!(committed.is_err(), "a commit that skipped writes reported success");
        assert!(!wal.is_poisoned(), "skipping a voided write poisoned the log");
        // Kept for the replay below: the checkpoint discards the log.
        let replay_path = dir.path().join("replay.log");
        std::fs::copy(&wal_path, &replay_path).unwrap();
        assert!(wal.checkpoint().unwrap(), "the skipped writes left a claim on the log");

        // Replay agrees with the live apply.
        drop(wal);
        let paths = [(reborn_id, reborn.clone()), (gone_id, gone.clone()), (other_id, other.clone())];
        let stats = Wal::recover(&replay_path, move |id| {
            paths.iter().find(|(p, _)| *p == id).map(|(_, path)| path.clone())
        })
        .unwrap();
        assert_eq!((stats.forgotten, stats.applied), (2, 1));
        assert_eq!(read_file(&reborn), b"new");
        assert!(!gone.exists());
        assert_eq!(read_file(&other), b"kept");
    }

    /// A barrier whose commit marker could not be written (cut back cleanly,
    /// the log not poisoned) voids nothing, so it must fence nothing: the
    /// caller puts the table back, and its writers, born before the fence,
    /// were refused every record until a restart.
    #[test]
    fn a_barrier_whose_commit_failed_fences_no_writer() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"....").unwrap();
        let id = file_id_for_name("t.db");
        let wal = Wal::open(&wal_path).unwrap();
        wal.register_file(id, &data).unwrap();
        let born = Incarnation::new();

        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(true));
        assert!(wal.forget_files(&[id]).is_err(), "the injected marker failure never fired");
        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(false));
        assert!(!wal.is_poisoned(), "a cleanly cut-back marker poisoned the log");

        let txn = wal.begin();
        wal.log_in_place_from(txn, id, 0, b"live", born)
            .expect("a writer was refused by a barrier that never committed");
        wal.commit_txn(txn).unwrap();
        assert_eq!(read_file(&data), b"live");
        let txn = wal.begin();
        wal.log_from(txn, id, 4, b"!", born)
            .expect("an append was refused by a barrier that never committed");
        wal.commit_txn(txn).unwrap();

        // A barrier that commits still fences the same writer.
        wal.forget_files(&[id]).unwrap();
        assert!(wal.log_from(wal.begin(), id, 0, b"x", born).is_err());
        drop(wal);
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.forgotten, 2, "the committed barrier voided the wrong records");
    }

    /// A second barrier for an id that fails at its marker undoes only its
    /// own fence. Putting the id back to no fence at all let a straggler of
    /// the incarnation the first, committed barrier deleted log again, and
    /// apply a held write by path into whatever file holds the name now.
    #[test]
    fn a_failed_barrier_keeps_the_fence_an_earlier_one_took() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"....").unwrap();
        let id = file_id_for_name("t.db");
        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        wal.register_file(id, &data).unwrap();

        let old = Incarnation::new();
        let straggler = wal.begin();
        wal.log_in_place_from(straggler, id, 0, b"OLD!", old).unwrap();
        wal.forget_files(&[id]).unwrap();
        // The file deleted and created again: the next incarnation's writer.
        std::fs::write(&data, b"new.").unwrap();
        let mid = Incarnation::new();

        // The second barrier fails at its marker. Inside its window the
        // straggler commits: its file was deleted at the first barrier.
        let held = std::rc::Rc::new(std::cell::Cell::new(None));
        test_hooks::AFTER_BARRIER_FENCE.with(|h| {
            let (wal, held) = (wal.clone(), held.clone());
            *h.borrow_mut() = Some(Box::new(move || held.set(Some(wal.commit_txn(straggler).is_ok()))));
        });
        test_hooks::FAIL_BARRIER_MARKER.with(|f| f.set(true));
        assert!(wal.forget_files(&[id]).is_err(), "the injected marker failure never fired");
        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(false));
        assert!(!wal.is_poisoned(), "a cleanly cut-back marker poisoned the log");
        assert_eq!(held.get(), Some(false), "a write to a file deleted at a committed barrier was applied");
        assert_eq!(read_file(&data), b"new.", "a straggler wrote into the next incarnation's file");

        assert!(
            wal.log_from(wal.begin(), id, 0, b"x", old).is_err(),
            "a writer of the file the first barrier deleted logged again"
        );
        let txn = wal.begin();
        wal.log_in_place_from(txn, id, 0, b"mid!", mid)
            .expect("the live incarnation's writer was refused by a barrier that never committed");
        wal.commit_txn(txn).unwrap();
        assert_eq!(read_file(&data), b"mid!");
    }

    /// An in-place write committed while a barrier for its file is in the log
    /// but undecided. The file cannot have been deleted yet (that waits for
    /// the barrier to commit), so the write belongs in it. Skipped, the live
    /// file lacked a committed write that replay applies whenever the barrier
    /// then fails: a statement reported failed came back after a crash, and a
    /// checkpoint first left a committed transaction half applied.
    #[test]
    fn a_write_committed_while_its_barrier_is_undecided_matches_its_replay() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        let before = dir.path().join("before.db");
        std::fs::write(&data, b"....").unwrap();
        std::fs::write(&before, b"....").unwrap();
        let id = file_id_for_name("t.db");
        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        wal.register_file(id, &data).unwrap();
        let born = Incarnation::new();

        let txn = wal.begin();
        wal.log_in_place_from(txn, id, 0, b"held", born).unwrap();
        let committed = std::rc::Rc::new(std::cell::RefCell::new(None));
        test_hooks::AFTER_BARRIER_FENCE.with(|h| {
            let (wal, committed) = (wal.clone(), committed.clone());
            *h.borrow_mut() = Some(Box::new(move || {
                *committed.borrow_mut() = Some(wal.commit_txn(txn).map_err(|e| e.to_string()));
            }));
        });
        test_hooks::FAIL_BARRIER_MARKER.with(|f| f.set(true));
        assert!(wal.forget_files(&[id]).is_err(), "the injected marker failure never fired");
        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(false));
        assert!(!wal.is_poisoned());
        assert_eq!(
            committed.borrow_mut().take(),
            Some(Ok(())),
            "a commit inside an undecided barrier's window was refused"
        );
        assert_eq!(read_file(&data), b"held", "the live file lacks a committed write");

        let replay = dir.path().join("replay.log");
        std::fs::copy(&wal_path, &replay).unwrap();
        Wal::recover(&replay, resolver(before.clone())).unwrap();
        assert_eq!(read_file(&before), read_file(&data), "the live file and its replay disagree");
    }

    /// A barrier whose marker is in the log but whose sync failed without
    /// the sync itself running (opening the sync handle failed, as `EMFILE`
    /// would) commits at the next sync anyone takes, and replay voids the
    /// file's earlier records. It must not be taken for one that never
    /// committed: un-fenced and the table put back, the table wrote on and a
    /// crash then voided every committed record before the barrier.
    #[test]
    fn a_barrier_whose_marker_was_written_is_not_undone_when_its_sync_fails() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"....").unwrap();
        let id = file_id_for_name("t.db");
        let wal = Wal::open(&wal_path).unwrap();
        wal.register_file(id, &data).unwrap();
        let born = Incarnation::new();
        let txn = wal.begin();
        wal.log_from(txn, id, 4, b"live", born).unwrap();
        wal.commit_txn_deferred(txn).unwrap();

        // `Wal::open` installed the sync handle (R7); cleared, the barrier's
        // sync opens it lazily, and that open is what fails.
        *wal.sync_handle.lock() = None;
        test_hooks::FAIL_SYNC_OPEN.with(|f| f.set(true));
        let forgot = wal.forget_files(&[id]);
        let fired = !test_hooks::FAIL_SYNC_OPEN.with(|f| f.replace(false));
        assert!(fired, "the barrier's sync never opened the handle, so this tests nothing");
        assert!(forgot.is_err());
        assert!(
            wal.is_poisoned(),
            "a written marker whose sync failed left the log unpoisoned, so the caller \
             takes the barrier for one that can never commit"
        );
        assert!(
            wal.log_from(wal.begin(), id, 0, b"x", born).is_err(),
            "a writer of the file was un-fenced though its barrier is in the log, committed"
        );
        drop(wal);
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.forgotten, 1, "the barrier did not commit in the log after all");
    }

    /// Transaction ids started again at 1 on every restart, and an archive
    /// joins the logs of several runs end to end: a marker of one run then
    /// committed another run's transaction of the same id, its records and
    /// its barriers included. The next run's ids start past every id the
    /// last one handed out.
    #[test]
    fn transaction_ids_are_not_reused_across_a_restart() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("t.db");
        let last = {
            let wal = Wal::open(&wal_path).unwrap();
            wal.register_file(id, &data).unwrap();
            let mut last = 0;
            for n in 0..5u8 {
                last = wal.begin();
                wal.log(last, id, n as u64, &[n]).unwrap();
                wal.commit_txn(last).unwrap();
            }
            // A clean shutdown's checkpoint leaves no record to recover ids from.
            assert!(wal.checkpoint().unwrap());
            last
        };
        let wal = Wal::open(&wal_path).unwrap();
        let next = wal.begin();
        assert!(next > last, "a restart handed out transaction id {next} again (last was {last})");
    }

    /// The write-ahead ordering: an overwrite must not reach the data file until
    /// its record is durable, or a crash mid-write would destroy the old bytes
    /// with no undo record to restore them.
    #[test]
    fn in_place_overwrite_waits_for_commit() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"OLDOLDOLD").unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();

        let txn = wal.begin();
        wal.log_in_place(txn, id, 0, b"NEW").unwrap();

        assert_eq!(
            read_file(&data),
            b"OLDOLDOLD",
            "the data file must be untouched before the commit"
        );

        wal.commit_txn(txn).unwrap();

        assert_eq!(
            read_file(&data),
            b"NEWOLDOLD",
            "commit applies the overwrite"
        );
    }

    /// An overwrite whose transaction never commits leaves the old value intact
    /// *and* is rolled back on replay.
    #[test]
    fn uncommitted_overwrite_never_reaches_the_file() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"ORIGINAL").unwrap();

        {
            let wal = Wal::open(&wal_path).unwrap();
            let id = file_id_for_name("table.db");
            wal.register_file(id, &data).unwrap();

            let txn = wal.begin();
            // Logged, flushed, but never committed - the process "dies" here.
            let seq = wal.log_in_place(txn, id, 0, b"CLOBBER!").unwrap();
            wal.commit_through(seq).unwrap();
        }

        assert_eq!(read_file(&data), b"ORIGINAL");

        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 0);
        assert_eq!(stats.rolled_back, 1);
        assert_eq!(
            read_file(&data),
            b"ORIGINAL",
            "an uncommitted overwrite must not survive recovery either"
        );
    }

    /// A statement that touches many rows is one transaction, so a crash
    /// partway through it must leave none of those rows changed — not a
    /// prefix of them.
    #[test]
    fn an_unfinished_statement_rolls_back_every_row() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let rows = dir.path().join("rows.db");
        let ptrs = dir.path().join("ptrs.db");
        std::fs::write(&rows, vec![b'.'; 64]).unwrap();
        std::fs::write(&ptrs, vec![b'.'; 64]).unwrap();

        let rows_id = file_id_for_name("rows.db");
        let ptrs_id = file_id_for_name("ptrs.db");

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.register_file(rows_id, &rows).unwrap();
            wal.register_file(ptrs_id, &ptrs).unwrap();

            // One statement, eight rows, two files per row - and no commit.
            let txn = wal.begin();
            for i in 0..8u64 {
                wal.log_in_place(txn, rows_id, i * 4, b"NEWR").unwrap();
                wal.log_in_place(txn, ptrs_id, i * 4, b"NEWP").unwrap();
            }
            wal.commit_through(wal.issued.load(Ordering::Acquire))
                .unwrap();
        }

        // Nothing reached the files: overwrites wait for the commit.
        assert_eq!(read_file(&rows), vec![b'.'; 64]);
        assert_eq!(read_file(&ptrs), vec![b'.'; 64]);

        let rows_c = rows.clone();
        let ptrs_c = ptrs.clone();
        let stats = Wal::recover(&wal_path, move |id| {
            if id == rows_id {
                Some(rows_c.clone())
            } else if id == ptrs_id {
                Some(ptrs_c.clone())
            } else {
                None
            }
        })
        .unwrap();

        assert_eq!(stats.applied, 0);
        assert_eq!(
            stats.rolled_back, 16,
            "all sixteen writes belong to the statement"
        );
        assert_eq!(
            read_file(&rows),
            vec![b'.'; 64],
            "no row may be half-updated"
        );
        assert_eq!(read_file(&ptrs), vec![b'.'; 64]);
    }

    #[test]
    fn replay_is_idempotent() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        let wal = Wal::open(&wal_path).unwrap();
        wal.log_and_commit(7, 0, b"abcdef").unwrap();
        wal.log_and_commit(7, 2, b"ZZ").unwrap();

        let first = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        let after_first = read_file(&data);
        let second = Wal::recover(&wal_path, resolver(data.clone())).unwrap();

        assert_eq!(first.applied, second.applied);
        assert_eq!(after_first, read_file(&data));
        assert_eq!(after_first, b"abZZef");
    }

    /// A WAL-backed table of `(id U64, label STRING)` holding `n` rows.
    async fn logged_table(
        dir: &Path,
        n: u64,
    ) -> (
        crate::core::row::table::Table<crate::core::storage_providers::file_sync::LocalStorageProvider>,
        Arc<Wal>,
    ) {
        use crate::core::db_type::DbType;
        use crate::core::row::row::{ColumnWritePayload, RowWrite};
        use crate::core::rql::lexer_ct::CreateColumnData;
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(512);
        let dir_str = dir.to_string_lossy().to_string();
        let wal = Arc::new(Wal::open(dir.join(DEFAULT_WAL_NAME)).unwrap());
        install_for(&dir_str, wal.clone());
        let io = rclite::Arc::new(
            crate::core::storage_providers::file_sync::LocalStorageProvider::new(&dir_str, Some("lt"))
                .await,
        );
        let t = crate::core::row::table::Table::new(
            "lt",
            io,
            vec![
                CreateColumnData { name: "id".into(), data_type: DbType::U64 },
                CreateColumnData { name: "label".into(), data_type: DbType::STRING },
            ],
        )
        .await;
        let payload = |bytes: &[u8], write_order: u32, column_type: DbType| {
            let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(bytes);
            let size = column_type.get_size();
            ColumnWritePayload { data: mb, write_order, column_type, size }
        };
        for i in 0..n {
            let mut rw = RowWrite { columns_writing_data: smallvec::SmallVec::new() };
            rw.columns_writing_data.push(payload(&i.to_le_bytes(), 0, DbType::U64));
            rw.columns_writing_data
                .push(payload(format!("label-{i:04}").as_bytes(), 1, DbType::STRING));
            t.insert_row(rw).await.unwrap();
        }
        (t, wal)
    }

    /// A row that goes into reclaimed room is written as an appended one is:
    /// its statement's one sync covers it. Its commit synced the log each
    /// time, once a row of an INSERT or a COPY.
    #[cfg(feature = "columnar")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rows_in_reclaimed_room_wait_for_no_sync() {
        use crate::core::db_type::DbType;
        use crate::core::row::row::{ColumnWritePayload, RowWrite};
        use crate::core::row::row_pointer::RowPointerIterator;
        use crate::core::storage_providers::traits::StorageIO;
        let dir = temp_dir();
        let (t, wal) = logged_table(dir.path(), 200).await;
        t.wait_filters_ready().await.unwrap();
        t.delete_rows(
            "id < 200",
            {
                let calc = crate::core::row::schema::SchemaCalculator;
                let mut cols = smallvec::SmallVec::new();
                for f in t.schema.fields.iter() {
                    let (column_offset, schema_id) = calc.calculate_schema_offset(&f.name, &t.schema.fields);
                    cols.push(crate::core::row::row::ColumnFetchingData {
                        column_offset,
                        column_type: f.db_type.clone(),
                        size: f.size,
                        schema_id,
                    });
                }
                crate::core::row::row::RowFetch { columns_fetching_data: cols }
            },
            None,
        )
        .await
        .unwrap();
        assert!(t.vacuum_now().await.unwrap().reclaimed_bytes > 0);

        let row = |i: u64| {
            let payload = |bytes: &[u8], write_order: u32, column_type: DbType| {
                let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
                mb.into_slice_mut().copy_from_slice(bytes);
                let size = column_type.get_size();
                ColumnWritePayload { data: mb, write_order, column_type, size }
            };
            let mut rw = RowWrite { columns_writing_data: smallvec::SmallVec::new() };
            rw.columns_writing_data.push(payload(&i.to_le_bytes(), 0, DbType::U64));
            rw.columns_writing_data.push(payload(format!("label-{i:04}").as_bytes(), 1, DbType::STRING));
            rw
        };
        let data = t.data().unwrap();
        let (length, reused) = (data.io_rows.get_len().await, data.free_space.reused_rows());
        // In rounds: another test's `VACUUM FULL` or checkpoint syncs every log
        // of the process, this one too, but not in each of them.
        let durable = || wal.durable.load(Ordering::Acquire);
        let mut quiet = 0;
        for round in 0..5 {
            let before = durable();
            for i in 0..10 {
                t.insert_row(row(1000 + round * 10 + i)).await.unwrap();
            }
            quiet += usize::from(durable() == before);
        }
        assert!(quiet > 0, "a row in reclaimed room took a sync of its own");
        // And many at once: the first of them into the room, the rest after.
        let mut quiet = 0;
        for round in 0..4 {
            let batch = t.pack((2000 + round * 100..2100 + round * 100).map(row).collect()).unwrap();
            let before = durable();
            let written = t.append_packed(&batch, crate::core::mvcc::transaction::FROZEN_TX).await.unwrap();
            assert!(matches!(written, crate::core::row::table::load::Appended::Written));
            quiet += usize::from(durable() == before);
        }
        assert!(quiet > 0, "rows written together took a sync of their own");
        assert_eq!(wal.pending_transactions(), 0);
        assert!(data.free_space.reused_rows() >= reused + 150, "{} rows went into the room", data.free_space.reused_rows() - reused);
        assert!(data.io_rows.get_len().await > length, "the rows past the room are appended");

        // Each row reads back whole, one written alone, one in a batch.
        let mut it = RowPointerIterator::new(data.io_pointers.clone()).await.unwrap();
        let mut found = 0;
        while let Some((_, pointer)) = it.next_row_pointer_with_offset().await.unwrap() {
            if pointer.deleted {
                continue;
            }
            let mut stored = vec![0u8; pointer.length as usize];
            let mut at = pointer.position;
            data.io_rows.read_data_into_buffer(&mut at, &mut stored).await.unwrap();
            let id = u64::from_le_bytes(stored[..8].try_into().unwrap());
            let label = format!("label-{id:04}");
            assert!(stored.ends_with(label.as_bytes()), "row {id} at {} is not whole", pointer.position);
            found += 1;
        }
        assert_eq!(found, 450);
        let _ = remove_for(&dir.path().to_string_lossy());
    }

    /// A storage transaction opened inside a helper must be ended on every
    /// path. One left open after a failed commit kept the log's pending count
    /// raised, and no checkpoint could run again — how a deployed node's log
    /// grew without bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_delete_commit_leaves_no_transaction_open() {
        use crate::core::row::row_pointer::RowPointerIterator;
        let dir = temp_dir();
        let (t, wal) = logged_table(dir.path(), 4).await;
        let mut it = RowPointerIterator::new(t.io_pointers().unwrap().clone()).await.unwrap();
        let (pos, mut pointer) = it.next_row_pointer_with_offset().await.unwrap().unwrap();

        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(true));
        let outcome = pointer
            .delete(t.io_pointers().unwrap().clone(), pos, None, crate::core::mvcc::transaction::FROZEN_TX)
            .await;
        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(false));
        assert!(outcome.is_err(), "the injected commit failure was swallowed");
        assert_eq!(wal.pending_transactions(), 0, "the failed delete left its transaction open");
        assert!(wal.checkpoint().unwrap(), "the log can no longer be checkpointed");
        let _ = remove_for(&dir.path().to_string_lossy());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_in_place_update_commit_leaves_no_transaction_open() {
        use crate::core::db_type::DbType;
        use crate::core::row::row::{ColumnWritePayload, RowWrite};
        use crate::core::row::row_pointer::RowPointerIterator;
        let dir = temp_dir();
        let (t, wal) = logged_table(dir.path(), 4).await;
        let mut it = RowPointerIterator::new(t.io_pointers().unwrap().clone()).await.unwrap();
        let (pos, mut pointer) = it.next_row_pointer_with_offset().await.unwrap().unwrap();
        // Same length, outside any transaction: the in-place path.
        let mut rw = RowWrite { columns_writing_data: smallvec::SmallVec::new() };
        for (bytes, order, ty) in [
            (0u64.to_le_bytes().to_vec(), 0u32, DbType::U64),
            (b"label-XXXX".to_vec(), 1, DbType::STRING),
        ] {
            let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            let size = ty.get_size();
            rw.columns_writing_data.push(ColumnWritePayload { data: mb, write_order: order, column_type: ty, size });
        }

        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(true));
        let outcome = pointer
            .update_with_pointer_record_pos(
                t.io_pointers().unwrap().clone(),
                t.io_rows().unwrap().clone(),
                pos,
                &t.data().unwrap().ids.last_row_id,
                &t.data().unwrap().len,
                &rw,
                None,
                None,
                crate::core::mvcc::transaction::FROZEN_TX,
            )
            .await;
        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(false));
        assert!(outcome.is_err(), "the injected commit failure was swallowed");
        assert_eq!(wal.pending_transactions(), 0, "the failed update left its transaction open");
        assert!(wal.checkpoint().unwrap(), "the log can no longer be checkpointed");
        let _ = remove_for(&dir.path().to_string_lossy());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_compaction_commit_leaves_no_transaction_open() {
        let dir = temp_dir();
        let (t, wal) = logged_table(dir.path(), 40).await;
        t.wait_filters_ready().await.unwrap();
        t.delete_rows(
            "id < 20",
            {
                let calc = crate::core::row::schema::SchemaCalculator;
                let mut cols = smallvec::SmallVec::new();
                for f in t.schema.fields.iter() {
                    let (column_offset, schema_id) = calc.calculate_schema_offset(&f.name, &t.schema.fields);
                    cols.push(crate::core::row::row::ColumnFetchingData {
                        column_offset,
                        column_type: f.db_type.clone(),
                        size: f.size,
                        schema_id,
                    });
                }
                crate::core::row::row::RowFetch { columns_fetching_data: cols }
            },
            None,
        )
        .await
        .unwrap();

        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(true));
        let outcome = t.compact().await;
        test_hooks::FAIL_COMMIT_MARKER.with(|f| f.set(false));
        assert!(outcome.is_err(), "the injected commit failure was swallowed");
        assert_eq!(wal.pending_transactions(), 0, "the failed compaction left its transaction open");
        assert!(wal.checkpoint().unwrap(), "the log can no longer be checkpointed");
        let _ = remove_for(&dir.path().to_string_lossy());
    }

    #[test]
    fn a_failed_write_leaves_the_log_as_it_was() {
        // Each write site: a data record, a commit marker, a record+marker.
        for site in 0..3 {
            let dir = temp_dir();
            let wal_path = dir.path().join(DEFAULT_WAL_NAME);
            let data = dir.path().join("data.db");
            std::fs::write(&data, vec![0u8; 64]).unwrap();
            let wal = Wal::open(&wal_path).unwrap();
            let id = file_id_for_name("data.db");
            wal.register_file(id, &data).unwrap();
            wal.log_and_commit(id, 8, b"PRIOR").unwrap();
            let before = records(&wal_path).len();

            let t = wal.begin();
            if site == 1 {
                wal.log(t, id, 0, &[2u8; 300]).unwrap();
            }
            test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(HEADER_LEN + 20)));
            let failed = match site {
                0 => wal.log(t, id, 0, &[2u8; 4096]).map(|_| ()),
                1 => wal.commit_txn(t),
                _ => wal.log_and_commit(id, 0, &[2u8; 4096]),
            };
            test_hooks::SHORT_WAL_WRITE.with(|h| h.set(None));
            assert!(failed.is_err(), "site {site}: the injected failure was swallowed");
            let expect = if site == 1 { before + HEADER_LEN + 300 } else { before };
            assert_eq!(
                records(&wal_path).len(),
                expect,
                "site {site}: a partial record was left in the log"
            );

            // The next in-place write reads its payload back from the offset
            // `write_pos` gave it; after a desync that was foreign bytes.
            let t3 = wal.begin();
            wal.log_in_place(t3, id, 0, b"GOOD").unwrap();
            wal.commit_txn(t3).unwrap();
            assert_eq!(&read_file(&data)[..4], b"GOOD", "site {site}");

            // And replay reads every later record: nothing sits behind garbage.
            std::fs::write(&data, vec![0u8; 64]).unwrap();
            let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
            assert_eq!(stats.truncated_tail, 0, "site {site}");
            let bytes = read_file(&data);
            assert_eq!(&bytes[..4], b"GOOD", "site {site}");
            assert_eq!(&bytes[8..13], b"PRIOR", "site {site}");
        }
    }

    /// A failed write that cannot be cut back leaves a torn record, which
    /// hides every later commit from recovery: the log must be poisoned, with
    /// a reason, at each write site.
    #[test]
    fn a_failed_write_that_cannot_be_cut_back_poisons_the_log() {
        for site in 0..3 {
            let dir = temp_dir();
            let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
            let t = wal.begin();
            if site == 1 {
                wal.log(t, 1, 0, &[2u8; 30]).unwrap();
            }
            test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(HEADER_LEN + 2)));
            test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.set(true));
            let failed = match site {
                0 => wal.log(t, 1, 0, &[2u8; 300]).map(|_| ()),
                1 => wal.commit_txn(t),
                _ => wal.log_and_commit(1, 0, &[2u8; 300]),
            };
            test_hooks::SHORT_WAL_WRITE.with(|h| h.set(None));
            test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.set(false));
            assert!(failed.is_err(), "site {site}: the injected failure was swallowed");
            assert!(wal.is_poisoned(), "site {site}: a torn record was left in a live log");
            assert!(
                wal.poison_reason().is_some_and(|r| r.contains("cut back")),
                "site {site}: {:?}",
                wal.poison_reason()
            );
            assert!(wal.log_and_commit(1, 0, b"later").is_err(), "site {site}");
        }
    }

    /// A failed append to a real file that cannot be cut back must poison
    /// the log. `/dev/full` refuses every write with `ENOSPC`, and `ftruncate`
    /// on it fails too.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_log_append_poisons_the_log() {
        let wal = Wal::open("/dev/full").unwrap();
        let txn = wal.begin();
        assert!(wal.log(txn, 1, 0, b"bytes").is_err());
        assert!(wal.is_poisoned(), "a failed log append must poison the log");
        assert!(wal.commit_txn(wal.begin()).is_err());
    }

    /// fsyncgate: a data file that fails its flush at checkpoint must poison
    /// the log, and no later checkpoint may drop it.
    ///
    /// `/dev/null` stands in for the failing file — `fdatasync` on it fails
    /// with `EINVAL` every time, the way a writeback error fails it once.
    /// Re-pointing the id at a healthy file afterwards models what Linux does
    /// next: the retry succeeds, because the dirty pages that failed are gone.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_data_file_flush_at_checkpoint_keeps_the_log() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"").unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();
        wal.log_and_commit(id, 0, b"committed").unwrap();

        // A checkpoint syncs only the files records name, so the flaky file
        // gets one. Never committed, so replay leaves it out.
        let flaky = file_id_for_name("flaky.db");
        wal.register_file(flaky, "/dev/null").unwrap();
        wal.log(wal.begin(), flaky, 0, b"flaky").unwrap();
        let logged = std::fs::metadata(&wal_path).unwrap().len();
        assert!(logged > 0);

        assert!(wal.checkpoint().is_err(), "the failed flush must be reported");
        assert!(wal.is_poisoned(), "a failed data-file flush must poison the log");
        assert!(wal.poison_reason().unwrap().contains("/dev/null"));

        wal.repoint_file_for_tests(flaky, &data);
        assert!(
            wal.checkpoint().is_err(),
            "a retried checkpoint must not succeed over the failed flush"
        );
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(),
            logged,
            "the log is the only copy of what the failed flush lost; it must not be dropped"
        );
        assert_eq!(wal.checkpoint_counts().1, 2);
        assert!(wal.last_checkpoint_error().is_some());
        assert!(wal.truncate().is_err(), "a poisoned log was truncated directly");
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), logged);

        let txn = wal.begin();
        wal.log(txn, id, 9, b"later").unwrap();
        assert!(wal.commit_txn(txn).is_err(), "later commits must fail loudly");

        // And the record the data file may have lost is still there to replay.
        drop(wal);
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 1);
        assert_eq!(read_file(&data), b"committed");
    }

    /// A committed in-place write whose apply fails must poison the log.
    ///
    /// The commit marker is durable by then, so the log holds the only correct
    /// copy of the bytes; a checkpoint dropping it would leave the data file
    /// with whatever the failed apply did not write. A directory where the
    /// data file should be makes the apply's `open` fail.
    #[test]
    fn a_failed_in_place_apply_poisons_the_log_and_keeps_it() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let target = dir.path().join("not_a_file");
        std::fs::create_dir(&target).unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        let id = file_id_for_name("not_a_file");
        wal.register_file(id, &target).unwrap();

        let txn = wal.begin();
        wal.log_in_place(txn, id, 0, b"OVERWRITE").unwrap();
        assert!(wal.commit_txn(txn).is_err(), "the failed apply must be reported");
        assert!(wal.is_poisoned(), "a failed apply after the commit marker must poison the log");
        assert_eq!(wal.pending_bytes(), 0);
        assert_eq!(wal.pending_transactions(), 0);

        let logged = std::fs::metadata(&wal_path).unwrap().len();
        // The directory is replaced by a file a checkpoint could flush, so
        // only the poisoning stands between it and dropping the log.
        std::fs::remove_dir(&target).unwrap();
        std::fs::write(&target, b"").unwrap();
        assert!(wal.checkpoint().is_err());
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), logged);

        drop(wal);
        let stats = Wal::recover(&wal_path, resolver(target.clone())).unwrap();
        assert_eq!(stats.applied, 1);
        assert_eq!(read_file(&target), b"OVERWRITE");
    }

    /// Declines and failures are counted apart: a decline is expected and
    /// transient, a failure is not.
    #[test]
    fn checkpoint_declines_are_counted() {
        let dir = temp_dir();
        let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("t.db");
        wal.register_file(id, &data).unwrap();
        let txn = wal.begin();
        wal.log_in_place(txn, id, 0, b"held").unwrap();
        assert!(!wal.checkpoint().unwrap(), "a pending overwrite must hold the log");
        assert_eq!(wal.checkpoint_counts(), (1, 0));
        wal.abort_txn(txn);
        assert!(wal.checkpoint().unwrap());
        assert_eq!(wal.checkpoint_counts(), (1, 0));
        assert_eq!(wal.last_checkpoint_error(), None);
    }

    /// An in-place write logged after a checkpoint's first check but before
    /// it fixes `synced_end`, and committed (applied to the data file) during
    /// its sync pass: its bytes reached the file after the file's sync, so
    /// the checkpoint must not drop its record. It dropped it: the claim was
    /// released by the time of the final re-check, and the record lay before
    /// `synced_end`.
    #[test]
    fn a_checkpoint_never_drops_an_in_place_write_applied_during_its_sync() {
        let dir = temp_dir();
        let (wal, wal_path, data, id) = log_with_data(&dir);
        let txn = Arc::new(AtomicU64::new(0));
        {
            let (wal, txn) = (wal.clone(), txn.clone());
            test_hooks::BEFORE_CHECKPOINT_CAPTURE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    let t = wal.begin();
                    wal.log_in_place(t, id, 16, b"INPLACE").unwrap();
                    txn.store(t, Ordering::SeqCst);
                }));
            });
        }
        {
            let (wal, txn) = (wal.clone(), txn.clone());
            test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    let t = txn.load(Ordering::SeqCst);
                    if t != 0 {
                        wal.commit_txn(t).unwrap();
                    }
                }));
            });
        }
        let _ = wal.checkpoint().unwrap();
        test_hooks::BEFORE_CHECKPOINT_CAPTURE.with(|hook| *hook.borrow_mut() = None);
        test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| *hook.borrow_mut() = None);
        let t = txn.load(Ordering::SeqCst);
        if t != 0 {
            // Declined with the write still open: commit it now.
            let _ = wal.commit_txn(t);
        }
        assert_eq!(&read_file(&data)[16..23], b"INPLACE", "the write was not applied");
        // The redo copy survives until a checkpoint that synced after the apply.
        let log = read_file(&wal_path);
        assert!(
            log.windows(7).any(|w| w == b"INPLACE"),
            "the checkpoint dropped the record of an in-place write applied after its file's sync"
        );
        // And a later checkpoint, run with nothing open, may then drop it.
        assert!(wal.checkpoint().unwrap(), "a quiet checkpoint declined");
    }

    /// A record logged while a checkpoint is syncing the data files may
    /// describe bytes that reached a file after that file's sync. The
    /// checkpoint must keep it in the log and must not report it durable.
    #[test]
    fn a_checkpoint_keeps_records_logged_during_its_sync() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("data.db");
        std::fs::write(&data, vec![0u8; 64]).unwrap();
        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        let id = file_id_for_name("data.db");
        wal.register_file(id, &data).unwrap();
        wal.log_and_commit(id, 0, b"EARLY").unwrap();

        let late_marker = Arc::new(AtomicU64::new(0));
        {
            let wal = wal.clone();
            let late_marker = late_marker.clone();
            test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    // Logged, its data never written to the file: what a crash
                    // right after the checkpoint would leave.
                    let t = wal.begin();
                    wal.log(t, id, 32, b"LATE").unwrap();
                    late_marker.store(wal.commit_txn_deferred_seq(t).unwrap(), Ordering::SeqCst);
                }));
            });
        }
        assert!(wal.checkpoint().unwrap(), "checkpoint declined");
        test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| *hook.borrow_mut() = None);

        let marker = late_marker.load(Ordering::SeqCst);
        assert!(marker > 0);
        assert!(
            wal.durable_through() < marker,
            "the checkpoint reported a record durable that it never synced"
        );
        // The log still holds it, and only it: replay restores the bytes.
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 1, "the record logged during the sync pass was discarded");
        assert_eq!(&read_file(&data)[32..36], b"LATE");

        // And the log keeps working on the new file: a sync reaches it.
        wal.commit_through(marker).unwrap();
        wal.log_and_commit(id, 40, b"AFTER").unwrap();
        std::fs::write(&data, vec![0u8; 64]).unwrap();
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 2);
        assert_eq!(&read_file(&data)[40..45], b"AFTER");
    }

    /// Which call sites sync what during a VACUUM FULL of one table among
    /// many, after a restart, with a log well under the checkpoint threshold.
    /// The deployed node's "two full passes" were one checkpoint over every
    /// registered file — and `register_directory` registers each table's
    /// `.tmp` sibling too, doubling the count after any restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn vacuum_full_syncs_only_what_it_wrote() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        for i in 0..40 {
            exec_sql(&db, &format!("CREATE TABLE s{i} (id UBIGINT, v VARCHAR);")).await;
            exec_sql(&db, &format!("INSERT INTO s{i} (id, v) VALUES (1, 'a');")).await;
        }
        let values: Vec<String> = (1..=100).map(|i| format!("({i}, 'xxxxxxxx')")).collect();
        exec_sql(&db, &format!("INSERT INTO s0 (id, v) VALUES {};", values.join(", "))).await;
        exec_sql(&db, "DELETE FROM s0 WHERE id > 10;").await;
        drop(db);
        let _ = remove_for(&dir_str);
        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        let wal = wal_for(&dir_str).expect("a log");
        // Opening tables can briefly hold an in-place write; wait for a cut.
        let mut cut = false;
        for _ in 0..200 {
            if wal.checkpoint().unwrap() {
                cut = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(cut, "the log could not be checkpointed after reopening");
        let registered = wal.registered_files().len();
        // Four files a table holds open since persistent indexes B14 retired
        // `_flt.db`: rows, pointers, schema, sequence.
        assert!(registered >= 40 * 4, "only {registered} files registered");

        let watch = crate::core::sync_audit::watch(dir.path());
        let out = exec_sql(&db, "VACUUM FULL s0;").await;
        assert_eq!(out[0], 0, "{}", String::from_utf8_lossy(&out[1..]));
        let seen = watch.take();
        // The transaction status and id-reservation files belong to the
        // database, not to any table: a reservation crossing a block during
        // this window syncs them legitimately (7ae0f93), and counting them as
        // another table's made the bound below fail under load.
        let data_syncs: Vec<_> = seen
            .iter()
            .filter(|(tag, _)| *tag == "wal.checkpoint.data_file")
            .filter(|(_, p)| {
                !p.file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with("db_transactions"))
            })
            .collect();
        eprintln!("{} registered; syncs by site: {:?}", registered, {
            let mut c = std::collections::BTreeMap::new();
            for (t, _) in &seen {
                *c.entry(*t).or_insert(0) += 1;
            }
            c
        });
        // Only s0's own files: rows, pointers — never the other tables, and
        // never a `.tmp` sibling.
        assert!(
            data_syncs.len() <= 6,
            "a checkpoint synced {} data files for a one-table VACUUM FULL: {:?}",
            data_syncs.len(),
            data_syncs
        );
        // Background maintenance (each table's vacuum/forget sweep runs on its
        // own timer after a reopen) can legitimately dirty another table in
        // this window, so a stray sync or two is not the regression. The
        // regression is the old full pass over every registered file (800+
        // here), which the bound above already excludes. s0's own files must
        // be among them.
        // `rdb.ixe` holds s0's slot epoch, which VACUUM FULL bumps through
        // the log (persistent indexes §6): s0's, not another table's.
        let ours = |p: &std::path::Path| p.to_string_lossy().contains("s0") || p.ends_with("rdb.ixe");
        let foreign: Vec<_> = data_syncs.iter().filter(|(_, p)| !ours(p)).collect();
        assert!(
            foreign.len() <= 2,
            "VACUUM FULL s0 synced other tables' files: {:?}",
            foreign
        );
        assert!(
            data_syncs.iter().any(|(_, p)| ours(p)),
            "VACUUM FULL s0 did not sync s0's own files: {:?}",
            data_syncs
        );
        drop(watch);
        let _ = remove_for(&dir_str);
    }

    /// The VACUUM FULL scenario from the deployed node, small: many tables, a
    /// log well under the checkpoint threshold, VACUUM FULL on one table.
    /// `RASTDB_SYNC_SCENARIO_DIR` places it on a real disk (for strace).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore]
    async fn vacuum_full_sync_scenario() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let base = std::env::var("RASTDB_SYNC_SCENARIO_DIR").unwrap_or_else(|_| "/tmp".into());
        let dir = tempfile::tempdir_in(base).unwrap();
        let dir_str = dir.path().to_string_lossy().to_string();
        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        for i in 0..200 {
            exec_sql(&db, &format!("CREATE TABLE t{i} (id UBIGINT, v VARCHAR);")).await;
            exec_sql(&db, &format!("INSERT INTO t{i} (id, v) VALUES (1, 'a');")).await;
        }
        let values: Vec<String> = (1..=200).map(|i| format!("({i}, '{}')", "x".repeat(50))).collect();
        exec_sql(&db, &format!("INSERT INTO t0 (id, v) VALUES {};", values.join(", "))).await;
        exec_sql(&db, "DELETE FROM t0 WHERE id > 20;").await;
        // A server is restarted far more often than it is created: reopen, as
        // the deployed node had been, so `register_directory` runs.
        let db = if std::env::var("RASTDB_SYNC_SCENARIO_REOPEN").is_ok() {
            drop(db);
            let _ = remove_for(&dir_str);
            rclite::Arc::new(crate::core::database::Database::new(&dir_str).await)
        } else {
            db
        };
        let wal = wal_for(&dir_str).expect("a log");
        // Start from a cut log, as on the node.
        assert!(wal.checkpoint().unwrap());
        assert!(wal.bytes_since_checkpoint() < crate::wal_checkpoint_bytes());
        eprintln!(
            "SCENARIO: {} files registered with the log",
            wal.registered_files().len()
        );
        eprintln!("SCENARIO: VACUUM FULL begins");
        let out = exec_sql(&db, "VACUUM FULL t0;").await;
        eprintln!("SCENARIO: VACUUM FULL ends");
        assert_eq!(out[0], 0, "{}", String::from_utf8_lossy(&out[1..]));
        let _ = remove_for(&dir_str);
    }

    /// `VACUUM FULL` while the log cannot be checkpointed used to move every
    /// row, keep both tails, log a warning nobody sees at the production log
    /// level, and report success. It must say so, and count it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn vacuum_full_says_when_it_could_not_return_space() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        exec_sql(&db, "CREATE TABLE t (id UBIGINT, v VARCHAR);").await;
        let values: Vec<String> = (1..=200).map(|i| format!("({i}, '{}')", "x".repeat(50))).collect();
        exec_sql(&db, &format!("INSERT INTO t (id, v) VALUES {};", values.join(", "))).await;
        exec_sql(&db, "DELETE FROM t WHERE id > 20;").await;

        // A copy of the files being taken: no checkpoint runs, and no file is
        // cut under it.
        let wal = wal_for(&dir_str).expect("a log");
        let hold = wal.hold_checkpoints();

        // It succeeds, as PostgreSQL's does, and says why with a WARNING the
        // wire layer sends ahead of the completion.
        let (out, notices) = crate::core::notice::collect(async {
            let out = exec_sql(&db, "VACUUM FULL t;").await;
            (out, crate::core::notice::drain())
        })
        .await;
        assert_eq!(out[0], 0, "VACUUM FULL failed: {}", String::from_utf8_lossy(&out[1..]));
        assert_eq!(notices.len(), 1, "no warning that the space was not returned");
        assert_eq!((notices[0].severity, &*notices[0].sqlstate), ("WARNING", "01000"));
        assert!(notices[0].message.contains("could not return the space"), "{:?}", notices[0]);
        let table = db.table_for_tests("t").unwrap();
        assert_eq!(table.vacuum_stats().unwrap().full_untruncated.load(Ordering::Relaxed), 1);
        // The data is intact.
        let rows = exec_sql(&db, "SELECT id FROM t WHERE id > 0").await;
        assert_eq!(crate::core::row::row::vec_into_rows(&rows[1..]).unwrap().len(), 20);

        // Without it, the same statement returns the space.
        drop(hold);
        let notices = crate::core::notice::collect(async {
            let out = exec_sql(&db, "VACUUM FULL t;").await;
            assert_eq!(out[0], 0, "{}", String::from_utf8_lossy(&out[1..]));
            crate::core::notice::drain()
        })
        .await;
        assert!(notices.is_empty(), "{notices:?}");
        assert_eq!(table.vacuum_stats().unwrap().full_untruncated.load(Ordering::Relaxed), 1);
    }

    /// Where a transaction always holds an in-place write, every checkpoint
    /// declines. Compaction kept both tails then, and new pointer records go
    /// at the end of their file: it grew with every one, for as long as that
    /// went on. The files are cut all the same, and a crash replays the cut.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_bounds_the_files_while_checkpoints_decline() {
        use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
        use crate::core::storage_providers::traits::StorageIO;
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let dir = temp_dir();
        let live = dir.path().join("live");
        std::fs::create_dir_all(&live).unwrap();
        let live_str = live.to_string_lossy().to_string();
        let db = rclite::Arc::new(crate::core::database::Database::new(&live_str).await);
        exec_sql(&db, "CREATE TABLE t (id UBIGINT, v VARCHAR);").await;
        exec_sql(&db, "INSERT INTO t (id, v) VALUES (1, 'first'), (2, 'second');").await;

        let wal = wal_for(&live_str).expect("a log");
        let scratch = live.join("scratch.db");
        std::fs::write(&scratch, vec![0u8; 16]).unwrap();
        let scratch_id = file_id_for_name("scratch.db");
        wal.register_file(scratch_id, &scratch).unwrap();
        let pending = wal.begin();
        wal.log_in_place(pending, scratch_id, 0, b"held").unwrap();
        assert!(!wal.checkpoint().unwrap());

        let table = db.table_for_tests("t").unwrap().clone();
        let slots = async || table.data().unwrap().io_pointers.get_len().await / ROW_POINTER_RECORD_LEN as u64;
        for round in 0..3 {
            let values: Vec<String> = (100..300).map(|i| format!("({i}, '{}')", "x".repeat(50))).collect();
            exec_sql(&db, &format!("INSERT INTO t (id, v) VALUES {};", values.join(", "))).await;
            exec_sql(&db, "DELETE FROM t WHERE id >= 100;").await;
            assert!(slots().await >= 202);
            let report = crate::core::auto_compact::CHECKPOINT_BUDGET
                .scope(std::time::Duration::from_millis(1), table.compact())
                .await
                .expect("compaction");
            assert!(report.truncation_skipped.is_none() && report.pointer_bytes_freed > 0, "{report:?}");
            assert_eq!(slots().await, 2, "round {round}");
        }
        exec_sql(&db, "INSERT INTO t (id, v) VALUES (3, 'third');").await;
        assert!(!wal.checkpoint().unwrap(), "the log still holds all of it");

        // What a crash leaves here: every record since the start is replayed
        // over files that are already cut.
        let crashed = dir.path().join("crashed");
        std::fs::create_dir_all(&crashed).unwrap();
        for entry in std::fs::read_dir(&live).unwrap().flatten() {
            if entry.file_type().unwrap().is_file() {
                std::fs::copy(entry.path(), crashed.join(entry.file_name())).unwrap();
            }
        }
        let crashed_str = crashed.to_string_lossy().to_string();
        // The pool file names absolute paths: the first directory's.
        #[cfg(feature = "storage_pools")]
        {
            let pool = crashed.join(crate::core::storage::POOL_FILE);
            if let Ok(text) = std::fs::read_to_string(&pool) {
                std::fs::write(&pool, text.replace(&live_str, &crashed_str)).unwrap();
            }
        }
        let again = rclite::Arc::new(crate::core::database::Database::new(&crashed_str).await);
        let rows = exec_sql(&again, "SELECT v FROM t WHERE id > 0").await;
        assert_eq!(crate::core::row::row::vec_into_rows(&rows[1..]).unwrap().len(), 3);
        let reopened = again.table_for_tests("t").unwrap().clone();
        let len = reopened.data().unwrap().io_pointers.get_len().await;
        assert_eq!(len, 3 * ROW_POINTER_RECORD_LEN as u64, "the replay grew the file back");

        wal.commit_txn(pending).unwrap();
        drop((table, reopened, db, again));
        let _ = remove_for(&live_str);
        let _ = remove_for(&crashed_str);
    }

    /// A checkpoint syncs the files the log's records describe, not every
    /// registered file: at 2,042 tables that was ~4,700 device flushes a pass.
    #[test]
    fn a_checkpoint_syncs_only_the_files_written() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let wal = Wal::open(&wal_path).unwrap();
        let mut ids = Vec::new();
        for i in 0..50 {
            let name = format!("t{i}.db");
            let path = dir.path().join(&name);
            std::fs::write(&path, vec![0u8; 16]).unwrap();
            let id = file_id_for_name(&name);
            wal.register_file(id, &path).unwrap();
            ids.push((id, path));
        }
        let syncs = || test_hooks::CHECKPOINT_SYNCS.with(|n| n.replace(0));
        syncs();

        wal.log_and_commit(ids[7].0, 0, b"one").unwrap();
        wal.log_and_commit(ids[7].0, 3, b"two").unwrap();
        assert!(wal.checkpoint().unwrap());
        assert_eq!(syncs(), 1, "one file written, so one file synced");

        assert!(wal.checkpoint().unwrap());
        assert_eq!(syncs(), 0, "nothing written since the last checkpoint");

        // A declined checkpoint keeps the files owed for the next one.
        wal.log_and_commit(ids[3].0, 0, b"x").unwrap();
        let held = wal.begin();
        wal.log_in_place(held, ids[9].0, 0, b"held").unwrap();
        assert!(!wal.checkpoint().unwrap());
        wal.commit_txn(held).unwrap();
        syncs();
        assert!(wal.checkpoint().unwrap());
        assert_eq!(syncs(), 2, "the declined checkpoint's files were forgotten");

        // A log opened with records this process did not write syncs the files
        // those records name — read from the log — and not every registered
        // file: a reopened directory registers each table's `.tmp` sibling
        // too, which made this one checkpoint cost two passes.
        wal.log_and_commit(ids[1].0, 0, b"left").unwrap();
        let held = wal.begin();
        wal.log(held, ids[2].0, 0, b"uncommitted").unwrap();
        drop(wal);
        let reopened = Wal::open(&wal_path).unwrap();
        for (i, (id, path)) in ids.iter().enumerate() {
            reopened.register_file(*id, path).unwrap();
            // What `register_directory` finds beside every table file.
            let tmp = dir.path().join(format!("t{i}.db.tmp"));
            std::fs::write(&tmp, b"staging").unwrap();
            reopened.register_file(file_id_for_name(&format!("t{i}.db.tmp")), tmp).unwrap();
        }
        syncs();
        assert!(reopened.checkpoint().unwrap());
        assert_eq!(
            syncs(),
            2,
            "the files the reopened log's records name, committed or not, and no other"
        );

        // The read stops where replay does, at a torn tail.
        reopened.log_and_commit(ids[4].0, 0, b"left").unwrap();
        drop(reopened);
        let mut garbage = std::fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
        garbage.write_all(b"torn tail").unwrap();
        drop(garbage);
        let torn = Wal::open(&wal_path).unwrap();
        for (id, path) in &ids {
            torn.register_file(*id, path).unwrap();
        }
        syncs();
        assert!(torn.checkpoint().unwrap());
        assert_eq!(syncs(), 1, "a torn tail names nothing replay would apply");

        // Truncation, as recovery does, leaves nothing owed.
        torn.log_and_commit(ids[5].0, 0, b"left").unwrap();
        drop(torn);
        let recovered = Wal::open(&wal_path).unwrap();
        for (id, path) in &ids {
            recovered.register_file(*id, path).unwrap();
        }
        recovered.truncate().unwrap();
        syncs();
        assert!(recovered.checkpoint().unwrap());
        assert_eq!(syncs(), 0, "an empty log owes no file a sync");
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// checkpoint_file_count_bench --nocapture`, with RASTDB_BENCH_DIR on a
    /// real disk. A checkpoint of 2,000 registered files with one written.
    #[test]
    #[ignore]
    fn checkpoint_file_count_bench() {
        let base = std::env::var("RASTDB_BENCH_DIR").unwrap_or_else(|_| "/var/tmp".to_string());
        let dir = tempfile::tempdir_in(base).unwrap();
        let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let mut first = 0;
        for i in 0..2_000 {
            let name = format!("t{i}.db");
            let path = dir.path().join(&name);
            std::fs::write(&path, vec![1u8; 4096]).unwrap();
            let id = file_id_for_name(&name);
            if i == 0 {
                first = id;
            }
            wal.register_file(id, &path).unwrap();
        }
        // Everything clean on disk before timing.
        for i in 0..2_000 {
            crate::core::sync_path::sync_file(&dir.path().join(format!("t{i}.db"))).unwrap();
        }
        for round in 0..3 {
            // What every checkpoint used to do first: sync each registered file.
            let t = std::time::Instant::now();
            for (_, path) in wal.registered_files() {
                File::options().read(true).write(true).open(&path).unwrap().sync_data().unwrap();
            }
            let old_pass = t.elapsed();
            wal.log_and_commit(first, 0, b"dirty").unwrap();
            let t = std::time::Instant::now();
            assert!(wal.checkpoint().unwrap());
            println!(
                "round {round}: 2000 files, 1 dirty: old sync pass alone {old_pass:?}, \
                 whole checkpoint now {:?}",
                t.elapsed()
            );
        }
    }

    #[test]
    fn a_long_transaction_is_broken_in_batches_not_per_row() {
        let dir = temp_dir();
        let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let threshold = 64 * 1024;
        let record = vec![0u8; 100];
        let per_record = (HEADER_LEN + record.len()) as u64;
        // Past the threshold and staying there, as with declined checkpoints.
        while wal.bytes_since_checkpoint() < threshold {
            let t = wal.begin();
            wal.log(t, 1, 0, &record).unwrap();
        }
        let mut grants = 0;
        let rows = 2_000u64;
        for _ in 0..rows {
            let t = wal.begin();
            wal.log(t, 1, 0, &record).unwrap();
            grants += u64::from(wal.grant_break(threshold));
        }
        // One per eighth of the threshold logged, give or take the first.
        let expected = rows * per_record / (threshold / 8);
        assert!(
            grants <= expected + 2,
            "{grants} breaks for {rows} rows: committing per row, not in batches"
        );
        assert!(grants >= 1, "never told to commit");
        // A checkpoint resets the counter, and the next pass is granted again.
        assert!(wal.checkpoint().unwrap());
        while wal.bytes_since_checkpoint() < threshold {
            let t = wal.begin();
            wal.log(t, 1, 0, &record).unwrap();
        }
        assert!(wal.grant_break(threshold));
    }

    #[test]
    fn a_combined_record_and_marker_tears_cleanly_at_every_byte() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(1, 0, b"AAAA").unwrap();
            let seq = wal.log_and_commit_deferred(1, 4, b"BBBB").unwrap();
            // Two records went out: the data record and its marker.
            assert_eq!(seq, 4);
            wal.sync_pending().unwrap();
            assert_eq!(wal.durable_through(), 4);
        }
        let full = records(&wal_path);
        let frame = 2 * HEADER_LEN + 4;
        let start = full.len() - frame;
        // The frame is one record and one marker, in that order.
        assert_eq!(full[start + 5], 0);
        assert_eq!(full[start + HEADER_LEN + 4 + 5], FLAG_COMMIT);

        // Every length a crash could leave of the second write: it commits
        // only once the whole frame is there, and never applies a torn record.
        for cut in start..=full.len() {
            std::fs::write(&wal_path, &full[..cut]).unwrap();
            let _ = std::fs::remove_file(&data);
            let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
            if cut == full.len() {
                assert_eq!(stats.applied, 2, "cut {cut}");
                assert_eq!(read_file(&data), b"AAAABBBB");
            } else {
                assert_eq!(stats.applied, 1, "cut {cut}: a torn frame was applied");
                assert_eq!(read_file(&data), b"AAAA", "cut {cut}");
            }
        }
    }

    #[test]
    fn stops_at_a_torn_tail_and_keeps_the_prefix() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(1, 0, b"AAAA").unwrap();
            wal.log_and_commit(1, 4, b"BBBB").unwrap();
        }

        // A third record cut off mid-header, as a crash would leave it.
        let mut raw = records(&wal_path);
        let intact = raw.len();
        raw.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
        raw.push(FORMAT_VERSION);
        raw.push(FLAG_COMMIT);
        std::fs::write(&wal_path, &raw).unwrap();

        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 2, "the intact prefix must still apply");
        assert_eq!(stats.truncated_tail, (raw.len() - intact) as u64);
        assert_eq!(read_file(&data), b"AAAABBBB");
    }

    /// Damage with a whole record after it (here the damaged record's own
    /// commit marker) refuses; `--wal-truncate-damaged` replays the prefix.
    #[test]
    fn a_corrupt_record_with_a_whole_one_after_it_refuses() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(1, 0, b"GOOD").unwrap();
            wal.log_and_commit(1, 4, b"BAD!").unwrap();
        }

        // Layout now: [data "GOOD"][marker][data "BAD!"][marker]. Damage the
        // payload of the second data record.
        let mut raw = read_file(&wal_path);
        let second_payload = (HEADER_LEN + 4) + HEADER_LEN + HEADER_LEN;
        raw[second_payload] ^= 0xFF;
        std::fs::write(&wal_path, &raw).unwrap();

        let e = Wal::recover(&wal_path, resolver(data.clone())).expect_err("the damaged log replayed");
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        assert!(e.to_string().contains("1 committed transaction"), "{e}");
        assert!(read_file(&data).is_empty(), "replayed before refusing");

        test_hooks::TRUNCATE_DAMAGED.with(|t| t.set(true));
        let stats = Wal::recover(&wal_path, resolver(data.clone()));
        test_hooks::TRUNCATE_DAMAGED.with(|t| t.set(false));
        let stats = stats.unwrap();
        assert_eq!(stats.applied, 1);
        assert!(stats.dropped_after_damage.is_some());
        assert_eq!(read_file(&data), b"GOOD");
    }

    /// A log written by a build with a different record layout must be refused,
    /// not misread as data.
    #[test]
    fn refuses_an_unknown_format_version() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(1, 0, b"XXXX").unwrap();
        }

        let mut raw = read_file(&wal_path);
        raw[4] = FORMAT_VERSION.wrapping_add(1);
        std::fs::write(&wal_path, &raw).unwrap();

        // Its commit marker follows whole, so the start refuses rather than
        // silently applying nothing.
        let e = Wal::recover(&wal_path, resolver(data.clone())).expect_err("the log replayed");
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        assert!(read_file(&data).is_empty());
    }

    #[test]
    fn unresolved_files_are_counted_not_fatal() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);

        let wal = Wal::open(&wal_path).unwrap();
        wal.log_and_commit(42, 0, b"orphan").unwrap();

        let stats = Wal::recover(&wal_path, |_| None).unwrap();
        assert_eq!(stats.applied, 0);
        assert_eq!(stats.unresolved, 1);
    }

    #[test]
    fn reopening_appends_after_existing_records() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(1, 0, b"first").unwrap();
        }
        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(1, 5, b"second").unwrap();
        }

        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 2);
        assert_eq!(read_file(&data), b"firstsecond");
    }

    /// A stop's checkpoints: every log that holds records ends empty, one
    /// that holds none is not synced again, and a poisoned one is reported
    /// and stops no other.
    ///
    /// Mutations: the first error ending the loop (the logs after it keep
    /// their records); `nothing_to_checkpoint` answering for a poisoned log
    /// (no error); the deadline not looked at (the logs are cut after it).
    #[test]
    fn a_stop_checkpoints_every_log_that_holds_anything() {
        let dir = temp_dir();
        let log = |name: &str| {
            let at = dir.path().join(name);
            std::fs::create_dir(&at).unwrap();
            std::fs::write(at.join("table.db"), b"").unwrap();
            let wal = Arc::new(Wal::open(at.join(DEFAULT_WAL_NAME)).unwrap());
            wal.register_file(file_id_for_name("table.db"), at.join("table.db")).unwrap();
            wal
        };
        let logs: Vec<Arc<Wal>> = (0..12).map(|i| log(&format!("d{i:02}"))).collect();
        for w in &logs[..10] {
            w.log_and_commit(file_id_for_name("table.db"), 0, b"payload").unwrap();
        }
        logs[0].poison("a test's failure".to_string());
        assert!(!logs[0].nothing_to_checkpoint() && !logs[1].nothing_to_checkpoint());
        assert!(logs[10].nothing_to_checkpoint() && logs[11].nothing_to_checkpoint());
        // Past its deadline a stop leaves them all to the next start.
        assert_eq!(checkpoint_each(&logs, CHECKPOINTS_AT_ONCE, Some(std::time::Instant::now())).unwrap(), 10);
        assert!(logs[1].bytes_since_checkpoint() > 0, "a log was cut after the deadline");
        checkpoint_each(&logs, CHECKPOINTS_AT_ONCE, None).expect_err("the poisoned log was not reported");
        assert!(logs[0].bytes_since_checkpoint() > 0, "a poisoned log was cut");
        for w in &logs[1..] {
            assert_eq!(w.bytes_since_checkpoint(), 0, "{:?}", w.path());
            assert!(w.nothing_to_checkpoint(), "{:?}", w.path());
        }
        assert_eq!(checkpoint_each(&logs[1..], 1, None).unwrap(), 0);
        assert_eq!(checkpoint_each(&[], 8, None).unwrap(), 0);
    }

    #[test]
    fn checkpoint_flushes_files_then_clears_the_log() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"").unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        wal.register_file(file_id_for_name("table.db"), &data).unwrap();
        wal.log_and_commit(file_id_for_name("table.db"), 0, b"payload")
            .unwrap();
        assert!(wal.bytes_since_checkpoint() > 0);

        wal.checkpoint().unwrap();
        assert_eq!(wal.bytes_since_checkpoint(), 0);

        let stats = Wal::recover(&wal_path, |_| None).unwrap();
        assert_eq!(stats.applied, 0);
    }

    /// A pending overwrite points into the log for its payload, so a checkpoint
    /// must not truncate the log while a transaction is still open.
    #[test]
    fn checkpoint_defers_while_a_transaction_is_open() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"OLDOLDOLD").unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();

        let txn = wal.begin();
        wal.log_in_place(txn, id, 0, b"NEW").unwrap();

        // Would otherwise pull the payload out from under the open transaction.
        wal.checkpoint().unwrap();
        assert!(
            wal.bytes_since_checkpoint() > 0,
            "the log must not be discarded while a transaction is open"
        );

        // The transaction can still find its bytes and finish.
        wal.commit_txn(txn).unwrap();
        assert_eq!(read_file(&data), b"NEWOLDOLD");

        // With nothing outstanding, a checkpoint now proceeds.
        wal.checkpoint().unwrap();
        assert_eq!(wal.bytes_since_checkpoint(), 0);
    }

    /// A hold keeps every checkpoint from discarding the log, and the log a
    /// held `copy_log_to` hands back replays a copy taken before a write into
    /// the state after it: what `CREATE BRANCH` rests on.
    #[test]
    fn a_checkpoint_hold_keeps_the_log_a_copy_needs() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"AAAA").unwrap();

        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();

        let hold = wal.hold_checkpoints();
        // The copy reads the file before the write lands.
        let copy_dir = temp_dir();
        let copied = copy_dir.path().join("table.db");
        std::fs::copy(&data, &copied).unwrap();

        wal.log_and_commit(id, 0, b"BB").unwrap();
        std::fs::write(&data, b"BBAA").unwrap();
        assert!(!wal.checkpoint().unwrap(), "a held log was checkpointed");
        assert!(wal.bytes_since_checkpoint() > 0);

        let log_copy = copy_dir.path().join("replay.wal");
        let lsn = wal.copy_log_to(&log_copy).unwrap();
        assert_eq!(lsn, wal.commit_lsn());
        drop(hold);

        let target = copied.clone();
        let stats = Wal::recover(&log_copy, move |f| (f == id).then(|| target.clone())).unwrap();
        assert_eq!(stats.applied, 1);
        assert_eq!(read_file(&copied), b"BBAA");

        // Released, the next checkpoint proceeds.
        assert!(wal.checkpoint().unwrap());
        assert_eq!(wal.bytes_since_checkpoint(), 0);
    }

    /// An in-place write must create its target if it does not exist yet.
    ///
    /// With a WAL enabled, `write_data_txn` deliberately leaves the data file
    /// untouched — the bytes are applied by `commit_txn` once the record is
    /// durable. That apply opened the target without `create`, so the *first*
    /// write to a file that did not exist yet failed with `NotFound`, and
    /// `write_data` has no channel to report it on. The write vanished.
    ///
    /// A table's filter sidecar is created by its first checkpoint, which is an
    /// in-place write at offset 0 — so no filter checkpoint ever reached disk
    /// while a WAL was on. Recovery replaying the identical record *did* create
    /// the file, so a crash produced a more correct result than a clean run.
    #[test]
    fn an_in_place_write_creates_a_file_that_does_not_exist_yet() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("sidecar.db");
        assert!(
            !data.exists(),
            "the point of this test is that it is missing"
        );

        let wal = Wal::open(&wal_path).unwrap();
        let id = file_id_for_name("sidecar.db");
        wal.register_file(id, &data).unwrap();

        let txn = wal.begin();
        wal.log_in_place(txn, id, 0, b"HELLO").unwrap();
        wal.commit_txn(txn)
            .expect("commit must create the target rather than fail on NotFound");

        assert_eq!(read_file(&data), b"HELLO");

        // And a second write to the now-existing file still lands.
        let txn = wal.begin();
        wal.log_in_place(txn, id, 5, b"THERE").unwrap();
        wal.commit_txn(txn).unwrap();
        assert_eq!(read_file(&data), b"HELLOTHERE");
    }

    /// An in-place overwrite must still find its payload after a checkpoint.
    ///
    /// Single-threaded and deterministic: this is not a race. `truncate_locked`
    /// reset the log file but left `write_pos` at its pre-truncation value, so
    /// the next record was framed at offset 0 while reporting a `log_offset`
    /// of wherever the log happened to have reached before. Commit then seeked
    /// past EOF and failed with "failed to fill whole buffer".
    ///
    /// The existing checkpoint tests all finish their transactions *before*
    /// checkpointing, so none of them wrote a pending overwrite on the far side
    /// of a truncation — which is exactly the order a long-running server hits
    /// constantly and a test suite never did.
    #[test]
    fn in_place_writes_survive_a_preceding_checkpoint() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"OLDOLDOLD").unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();

        // Push the log out to a non-trivial length, so a stale `write_pos`
        // lands well past the end of the truncated file rather than close
        // enough to it to read something by luck.
        for _ in 0..64 {
            let txn = wal.begin();
            wal.log(txn, id, 0, &[b'x'; 128]).unwrap();
            wal.commit_txn(txn).unwrap();
        }
        assert!(wal.bytes_since_checkpoint() > 0);

        // Nothing outstanding, so this really does truncate.
        wal.checkpoint().unwrap();
        assert_eq!(wal.bytes_since_checkpoint(), 0);

        // The first in-place write after the truncation.
        let txn = wal.begin();
        wal.log_in_place(txn, id, 0, b"NEW").unwrap();
        wal.commit_txn(txn)
            .expect("commit must find its payload in the truncated log");

        assert_eq!(read_file(&data), b"NEWOLDOLD");

        // And again, to confirm the append point kept advancing correctly
        // rather than happening to work once.
        let txn = wal.begin();
        wal.log_in_place(txn, id, 3, b"TWO").unwrap();
        wal.commit_txn(txn).unwrap();
        assert_eq!(read_file(&data), b"NEWTWOOLD");
    }

    /// The concurrent form of the test above, which the sequential one cannot
    /// catch.
    ///
    /// `checkpoint` truncates the log, and a pending overwrite holds an offset
    /// *into* the log that it reads its payload back from at commit. The guard
    /// against truncating underneath it is `pending_count`, so registering a
    /// pending write and appending the record it points at have to be one
    /// atomic step against a concurrent checkpoint.
    ///
    /// When they were not, this was the failure a live server hit under
    /// `--concurrent-threads 16`: a checkpoint read `pending_count` as zero,
    /// took the writer lock and truncated between a record being framed and the
    /// transaction registering its dependency on it, leaving the offset past
    /// EOF and the commit reporting `failed to fill whole buffer`.
    ///
    /// The window is a few instructions wide, so this hammers it rather than
    /// trying to hit it once.
    #[test]
    fn checkpoints_do_not_truncate_under_concurrent_in_place_writes() {
        use std::sync::Arc as StdArc;
        use std::sync::atomic::AtomicUsize;

        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);

        const WRITERS: usize = 8;
        const ROUNDS: usize = 200;

        // One file per writer: overlapping offsets would make the final
        // contents depend on thread interleaving rather than on correctness.
        let wal = StdArc::new(Wal::open(&wal_path).unwrap());
        let mut ids = Vec::new();
        for w in 0..WRITERS {
            let name = format!("table{w}.db");
            let path = dir.path().join(&name);
            std::fs::write(&path, vec![b'.'; 8]).unwrap();
            let id = file_id_for_name(&name);
            wal.register_file(id, &path).unwrap();
            ids.push((id, path));
        }

        let stop = StdArc::new(AtomicBool::new(false));
        let failures = StdArc::new(AtomicUsize::new(0));

        let checkpointer = {
            let wal = StdArc::clone(&wal);
            let stop = StdArc::clone(&stop);
            let failures = StdArc::clone(&failures);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if wal.checkpoint().is_err() {
                        failures.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        };

        let writers: Vec<_> = ids
            .iter()
            .cloned()
            .map(|(id, _)| {
                let wal = StdArc::clone(&wal);
                let failures = StdArc::clone(&failures);
                std::thread::spawn(move || {
                    for r in 0..ROUNDS {
                        let txn = wal.begin();
                        let byte = b'a' + (r % 26) as u8;
                        if wal.log_in_place(txn, id, 0, &[byte; 4]).is_err() {
                            failures.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        // The commit is where a truncated-out payload surfaces,
                        // as a short read rather than as corruption.
                        if wal.commit_txn(txn).is_err() {
                            failures.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                })
            })
            .collect();

        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        checkpointer.join().unwrap();

        assert_eq!(
            failures.load(Ordering::Relaxed),
            0,
            "a checkpoint truncated the log out from under an open transaction"
        );

        // Every committed overwrite must actually be in its data file: a commit
        // that silently applied nothing would pass the check above.
        let last = b'a' + ((ROUNDS - 1) % 26) as u8;
        for (_, path) in &ids {
            assert_eq!(
                &read_file(path)[0..4],
                &[last; 4],
                "committed overwrite never reached {}",
                path.display()
            );
        }
    }

    /// A finer power-loss model than "everything since the snapshot is gone".
    ///
    /// Real hardware loses writes at page granularity and in no particular
    /// order, so this restores a pseudo-random subset of 4 KiB pages from the
    /// snapshot and leaves the rest as the process wrote them. Recovery has to
    /// produce the same answer whichever pages happened to survive.
    #[tokio::test(flavor = "multi_thread")]
    async fn committed_work_survives_partial_page_loss() {
        use crate::core::row::row::vec_into_rows;

        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);

        // Several seeds, so one lucky page layout cannot make this pass.
        for seed in [1u64, 7, 13, 29] {
            let dir = temp_dir();
            let dir_str = dir.path().to_string_lossy().to_string();
            let snap = temp_dir();

            {
                let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
                let _ = exec_sql(&db, "CREATE TABLE torn (id UBIGINT, payload VARCHAR);").await;
                for id in 1..=4u64 {
                    let sql = format!(
                        "INSERT INTO torn (id, payload) VALUES ({}, '{}');",
                        id,
                        payload_for(id)
                    );
                    let _ = exec_sql(&db, &sql).await;
                }
                if let Some(w) = wal_for(&dir_str) {
                    w.checkpoint().unwrap();
                }
            }

            snapshot_data_files(dir.path(), snap.path());

            {
                let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
                for id in 5..=24u64 {
                    let sql = format!(
                        "INSERT INTO torn (id, payload) VALUES ({}, '{}');",
                        id,
                        payload_for(id)
                    );
                    let _ = exec_sql(&db, &sql).await;
                }
            }

            restore_random_pages(snap.path(), dir.path(), seed);

            let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
            let res = exec_sql(&db, "SELECT id, payload FROM torn WHERE id > 0").await;
            assert_eq!(res.first(), Some(&2u8), "seed {}: expected rows", seed);
            let rows = vec_into_rows(&res[1..]).expect("decode rows");

            let table = db.table_for_tests("torn").expect("table").clone();
            let schema = &table.schema.fields;

            let mut seen: Vec<u64> = Vec::new();
            for row in rows {
                let id = u64::from_le_bytes(
                    row.get_column("id", schema)
                        .expect("id")
                        .into_slice()
                        .try_into()
                        .expect("u64"),
                );
                let payload = String::from_utf8_lossy(
                    row.get_column("payload", schema)
                        .expect("payload")
                        .into_slice(),
                )
                .to_string();
                assert_eq!(
                    payload,
                    payload_for(id),
                    "seed {}: row {} came back corrupted",
                    seed,
                    id
                );
                seen.push(id);
            }
            seen.sort_unstable();

            assert_eq!(
                seen,
                (1..=24u64).collect::<Vec<_>>(),
                "seed {}: every committed row must survive an arbitrary subset \
                 of pages being lost",
                seed
            );
        }
    }

    /// The commit sequence must be monotonic and survive a restart, or it is
    /// useless as a point-in-time token.
    #[test]
    fn commit_lsn_is_monotonic_and_resumes_after_restart() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"").unwrap();

        let before;
        {
            let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
            let id = file_id_for_name("table.db");
            wal.register_file(id, &data).unwrap();

            assert_eq!(wal.commit_lsn(), 0);
            wal.log_and_commit(id, 0, b"AAAA").unwrap();
            let first = wal.commit_lsn();
            wal.log_and_commit(id, 4, b"BBBB").unwrap();
            let second = wal.commit_lsn();

            assert!(second > first, "each commit must advance the sequence");
            before = second;
        }

        // Reopening replays the log and picks the sequence back up.
        let (wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!(stats.last_commit_lsn, before);
        assert!(
            wal.commit_lsn() >= before,
            "the sequence must not restart from zero after recovery"
        );

        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();
        wal.log_and_commit(id, 8, b"CCCC").unwrap();
        assert!(wal.commit_lsn() > before);
    }

    /// The case the test above does not reach: a *clean* stop, where the log
    /// was checkpointed away and there is nothing left to recover a sequence
    /// from. This is the ordinary state of a server that shuts down tidily, and
    /// a counter that restarted here reported `start_lsn: 0` on every snapshot
    /// a backup took afterwards — which made a rollover keep every archived
    /// bundle it was meant to remove, and would have had a restore replay
    /// bundles from an earlier run over the copy.
    #[test]
    fn commit_lsn_resumes_after_a_checkpoint_emptied_the_log() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("table.db");

        let before;
        {
            let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
            wal.register_file(id, &data).unwrap();
            wal.log_and_commit(id, 0, b"AAAA").unwrap();
            wal.log_and_commit(id, 4, b"BBBB").unwrap();
            before = wal.commit_lsn();
            assert!(before > 0);

            assert!(
                wal.checkpoint().unwrap(),
                "the log should have been discarded"
            );
            assert_eq!(
                std::fs::metadata(dir.path().join(DEFAULT_WAL_NAME))
                    .unwrap()
                    .len(),
                0,
                "nothing is left in the log to recover the sequence from"
            );
        }

        let (wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!(
            stats.last_commit_lsn, 0,
            "an empty log recovers no sequence"
        );
        assert_eq!(
            wal.commit_lsn(),
            before,
            "the sequence must resume past everything already issued"
        );

        wal.register_file(id, &data).unwrap();
        wal.log_and_commit(id, 8, b"CCCC").unwrap();
        assert!(wal.commit_lsn() > before, "and keep going up from there");
    }

    #[test]
    fn an_unreadable_lsn_mark_does_not_stop_the_log_opening() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        std::fs::write(lsn_mark_path(&wal_path), b"not a number").unwrap();

        let wal = Wal::open(&wal_path).unwrap();
        assert_eq!(wal.commit_lsn(), 0);
    }

    #[test]
    fn concurrent_writers_all_end_up_durable() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        const WRITERS: usize = 8;
        const PER_WRITER: usize = 64;

        let mut handles = Vec::new();
        for w in 0..WRITERS {
            let wal = wal.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..PER_WRITER {
                    let slot = (w * PER_WRITER + i) as u64;
                    wal.log_and_commit(1, slot, &[b'a' + w as u8]).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied as usize, WRITERS * PER_WRITER);
        assert_eq!(read_file(&data).len(), WRITERS * PER_WRITER);
        assert!(wal.durable.load(Ordering::Acquire) >= (WRITERS * PER_WRITER) as u64);
    }

    /// Ids must not depend on where the database directory lives, or a restored
    /// backup would replay into nothing.
    #[test]
    fn file_ids_are_independent_of_the_directory() {
        assert_eq!(file_id_for_name("rows.db"), file_id_for_name("rows.db"));
        assert_ne!(file_id_for_name("rows.db"), file_id_for_name("ptrs.db"));
    }

    /// A directory path with a trailing separator used to make the provider
    /// compute an empty location, so it tried to create files at the filesystem
    /// root and panicked.
    #[tokio::test]
    async fn trailing_separator_in_the_location_is_handled() {
        use crate::core::storage_providers::file_sync::LocalStorageProvider;

        let dir = temp_dir();
        let with_slash = format!("{}/", dir.path().to_string_lossy());

        let _p = LocalStorageProvider::new(&with_slash, Some("t.db")).await;

        assert!(
            dir.path().join("t.db").exists(),
            "the file belongs in the requested directory"
        );
    }

    #[test]
    fn dir_key_ignores_a_trailing_separator() {
        assert_eq!(dir_key("/data/db/"), dir_key("/data/db"));
        assert_eq!(dir_key("/data/db//"), "/data/db");
    }

    /// A failed flush must not be papered over: once durability cannot be
    /// promised, later commits report it instead of returning success.
    #[test]
    fn poisoned_log_refuses_further_commits() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);

        let wal = Wal::open(&wal_path).unwrap();
        wal.log_and_commit(1, 0, b"ok").unwrap();

        wal.poisoned.store(true, Ordering::Release);
        let txn = wal.begin();
        wal.log(txn, 1, 2, b"more").unwrap();
        assert!(wal.commit_txn(txn).is_err());
        assert!(wal.is_poisoned());
    }

    /// A log with one committed record and a registered data file, for the
    /// failure tests below.
    fn log_with_data(dir: &tempfile::TempDir) -> (Arc<Wal>, PathBuf, PathBuf, u64) {
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("data.db");
        std::fs::write(&data, vec![0u8; 64]).unwrap();
        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        let id = file_id_for_name("data.db");
        wal.register_file(id, &data).unwrap();
        wal.log_and_commit(id, 0, b"EARLY").unwrap();
        (wal, wal_path, data, id)
    }

    /// What a poisoned log must refuse after the failure that poisoned it: a
    /// later commit, whose sync would otherwise make the failed commit's
    /// marker durable behind its caller's back, and a checkpoint, which would
    /// drop records the data files may not hold. And the refused commit
    /// leaves the file at the log's path exactly as it was.
    fn assert_refuses_everything_after(wal: &Wal, wal_path: &Path, id: u64, what: &str) {
        assert!(wal.is_poisoned(), "{what}: the error left the log unpoisoned");
        let before = read_file(wal_path);
        assert!(wal.log_and_commit(id, 40, b"AFTER").is_err(), "{what}: a later commit succeeded");
        let t = wal.begin();
        assert!(wal.commit_txn(t).is_err(), "{what}: a later commit succeeded");
        assert!(wal.checkpoint().is_err(), "{what}: a checkpoint ran on a poisoned log");
        assert_eq!(read_file(wal_path), before, "{what}: a refused commit reached the log");
    }

    /// Fail-slow: every log fsync is counted with its time, and one past the
    /// threshold is counted as slow; under it, or with the threshold off, it
    /// is not.
    #[test]
    fn log_syncs_are_timed_and_slow_ones_counted() {
        let dir = temp_dir();
        let (wal, _wal_path, _data, id) = log_with_data(&dir);
        let before = wal.sync_stats();
        wal.log_and_commit(id, 8, b"TIMED").expect("commit");
        let after = wal.sync_stats();
        assert!(after.syncs > before.syncs, "a commit's fsync was not counted: {before:?} -> {after:?}");
        assert!(after.nanos > before.nanos && after.max_nanos > 0, "{after:?}");

        let ms = std::time::Duration::from_millis;
        let base = wal.sync_stats();
        wal.note_sync(ms(5), 1000);
        assert_eq!(wal.sync_stats().slow, base.slow, "a fast sync was counted slow");
        wal.note_sync(ms(1500), 1000);
        wal.note_sync(ms(2500), 1000);
        let now = wal.sync_stats();
        assert_eq!(now.slow, base.slow + 2);
        assert_eq!(now.syncs, base.syncs + 3);
        assert!(now.max_nanos >= 2_500_000_000);
    }

    /// V4: a failed log `fdatasync` poisons, whatever the error. Linux may
    /// drop the dirty pages after reporting `EIO`, and a delayed allocation
    /// reports `ENOSPC` at the sync, so a retry could succeed over bytes that
    /// are gone.
    #[test]
    fn every_log_sync_failure_poisons_the_log() {
        for errno in [libc::EIO, libc::ENOSPC] {
            let dir = temp_dir();
            let (wal, wal_path, _data, id) = log_with_data(&dir);
            test_hooks::fail_log_sync(dir.path(), errno);
            let failed = wal.log_and_commit(id, 8, b"LOST");
            assert!(!test_hooks::disarm_log_sync(), "errno {errno}: the injected failure never fired");
            assert!(failed.is_err(), "errno {errno}: the injected failure was swallowed");
            assert!(
                wal.poison_reason().is_some_and(|r| r.contains("fdatasync")),
                "errno {errno}: {:?}",
                wal.poison_reason()
            );
            assert_refuses_everything_after(&wal, &wal_path, id, &format!("errno {errno}"));
        }
    }

    /// V4 (R7): the lazy open of the sync handle is a `commit_through` error
    /// like any other, after the commit marker is in the file. Unpoisoned, the
    /// next committer's sync made that marker durable, so replay applied a
    /// write its caller was told had failed, and memory never saw it.
    #[test]
    fn a_failed_lazy_open_of_the_sync_handle_poisons_the_log() {
        for site in ["in-place commit", "record and marker"] {
            let dir = temp_dir();
            let (wal, wal_path, _data, id) = log_with_data(&dir);
            let lazy_before = wal.lazy_opens.load(Ordering::Relaxed);
            // `Wal::open` installed the handle; only a cleared one is opened
            // lazily, and `FAIL_SYNC_OPEN` fails that open.
            let fail_next_open = || {
                *wal.sync_handle.lock() = None;
                test_hooks::FAIL_SYNC_OPEN.with(|f| f.set(true));
            };
            let failed = if site == "in-place commit" {
                let t = wal.begin();
                wal.log_in_place(t, id, 0, b"NEWKEY").unwrap();
                fail_next_open();
                wal.commit_txn(t)
            } else {
                fail_next_open();
                wal.log_and_commit(id, 8, b"NEWKEY")
            };
            let fired = !test_hooks::FAIL_SYNC_OPEN.with(|f| f.replace(false));
            assert!(fired, "{site}: the injected open failure never fired");
            assert!(failed.is_err(), "{site}: the injected failure was swallowed");
            assert_eq!(
                wal.lazy_opens.load(Ordering::Relaxed),
                lazy_before + 1,
                "{site}: the hook did not reach the lazy open"
            );
            assert_refuses_everything_after(&wal, &wal_path, id, site);
        }
    }

    /// V4: a committer queued on the sync gate behind a leader whose sync
    /// failed is refused, not synced. It passed the poison check before the
    /// leader failed; syncing anyway could return `Ok` over pages the kernel
    /// dropped with the leader's `EIO`, so a commit on a log in an unknown
    /// state would be acknowledged.
    #[test]
    fn a_committer_queued_behind_a_failed_sync_is_refused() {
        let dir = temp_dir();
        let (wal, wal_path, _data, id) = log_with_data(&dir);
        let t = wal.begin();
        wal.log(t, id, 8, b"QUEUED").unwrap();
        let seq = wal.commit_txn_deferred_seq(t).unwrap();
        let durable_before = wal.durable.load(Ordering::Acquire);
        assert!(durable_before < seq, "nothing is owed, so nothing would queue");

        // The leader's sync is in progress: it holds the gate.
        let leader = wal.gate.lock();
        let arrived = wal.gate_arrivals.load(Ordering::Acquire);
        let follower = {
            let wal = wal.clone();
            std::thread::spawn(move || wal.commit_through(seq))
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while wal.gate_arrivals.load(Ordering::Acquire) == arrived {
            assert!(std::time::Instant::now() < deadline, "the follower never reached the gate");
            std::thread::yield_now();
        }
        // The leader's fdatasync fails, as `commit_through_slow` handles it.
        wal.poison("fdatasync of the log failed: injected EIO in the leader".into());
        drop(leader);

        let outcome = follower.join().unwrap();
        assert!(outcome.is_err(), "a commit queued behind a failed sync was acknowledged");
        assert_eq!(
            wal.durable.load(Ordering::Acquire),
            durable_before,
            "a sync after the failure claimed records durable"
        );
        assert_refuses_everything_after(&wal, &wal_path, id, "queued behind a failed sync");
    }

    /// V4: a partial `writev` whose cut-back fails leaves a torn record in a
    /// live log, so the log is poisoned, and nothing after it proceeds: no
    /// commit, no checkpoint. (One that was cut back leaves the log exactly as
    /// it was and fails only its statement; see
    /// `a_failed_write_leaves_the_log_as_it_was`.)
    #[test]
    fn a_torn_write_refuses_every_later_commit_and_checkpoint() {
        for site in ["record", "commit marker", "record and marker"] {
            let dir = temp_dir();
            let (wal, wal_path, _data, id) = log_with_data(&dir);
            let t = wal.begin();
            if site == "commit marker" {
                wal.log(t, id, 0, &[2u8; 30]).unwrap();
            }
            test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(HEADER_LEN + 2)));
            test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.set(true));
            let failed = match site {
                "record" => wal.log(t, id, 0, &[2u8; 300]).map(|_| ()),
                "commit marker" => wal.commit_txn(t),
                _ => wal.log_and_commit(id, 0, &[2u8; 300]),
            };
            test_hooks::SHORT_WAL_WRITE.with(|h| h.set(None));
            test_hooks::FAIL_WAL_ROLLBACK.with(|f| f.set(false));
            assert!(failed.is_err(), "{site}: the injected failure was swallowed");
            assert_refuses_everything_after(&wal, &wal_path, id, site);
        }
    }

    /// A keep-tail checkpoint on `wal`: a record is logged during its sync
    /// pass, so it keeps that record and renames a new log over the old.
    /// Returns the late record's commit sequence and the checkpoint's result.
    fn keep_tail_checkpoint(wal: &Arc<Wal>, id: u64) -> (u64, io::Result<bool>) {
        let late_marker = Arc::new(AtomicU64::new(0));
        {
            let wal = wal.clone();
            let late_marker = late_marker.clone();
            test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    let t = wal.begin();
                    wal.log(t, id, 32, b"LATE").unwrap();
                    late_marker.store(wal.commit_txn_deferred_seq(t).unwrap(), Ordering::SeqCst);
                }));
            });
        }
        let outcome = wal.checkpoint();
        test_hooks::AFTER_CHECKPOINT_SYNC.with(|hook| *hook.borrow_mut() = None);
        (late_marker.load(Ordering::SeqCst), outcome)
    }

    /// V4 (Q13): once the keep-tail rename has returned `Ok`, the log's path
    /// names the new file, and any failure before the writer and the sync
    /// handle both reach it poisons. Otherwise the writer, the handle or both
    /// stay on the unlinked old inode, and a later commit is fsynced, and
    /// acknowledged, in a file nothing will ever replay.
    #[test]
    fn a_failure_after_the_keep_tail_rename_poisons_the_log() {
        for site in ["rename_dir_sync", "rename_open", "rename_seek", "rename_clone"] {
            let dir = temp_dir();
            let (wal, wal_path, data, id) = log_with_data(&dir);
            test_hooks::FAIL_WAL_STEP.with(|s| s.set(Some(site)));
            let (late, outcome) = keep_tail_checkpoint(&wal, id);
            let fired = test_hooks::FAIL_WAL_STEP.with(|s| s.replace(None)).is_none();
            assert!(late > 0, "{site}: no record was logged during the sync pass");
            assert!(fired, "{site}: the checkpoint never reached the step");
            assert!(outcome.is_err(), "{site}: the checkpoint reported success");
            assert_refuses_everything_after(&wal, &wal_path, id, site);

            // The renamed log holds the tail, and replay restores it.
            drop(wal);
            let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
            assert_eq!(stats.applied, 1, "{site}");
            assert_eq!(&read_file(&data)[32..36], b"LATE", "{site}");
        }
    }

    /// V4 (Q19): once `set_len(0)` has succeeded the log is empty, so the
    /// append point is reset at once, and a failed seek or `sync_all` after
    /// it poisons: whether the truncation reached the disk is unknown
    /// (fsyncgate), and new records written over a log the disk may still
    /// hold would replay after older ones.
    #[test]
    fn a_failure_after_truncation_poisons_the_log_and_resets_the_append_point() {
        for site in ["truncate_seek", "truncate_sync"] {
            let dir = temp_dir();
            let (wal, wal_path, _data, id) = log_with_data(&dir);
            test_hooks::FAIL_WAL_STEP.with(|s| s.set(Some(site)));
            let outcome = wal.checkpoint();
            let fired = test_hooks::FAIL_WAL_STEP.with(|s| s.replace(None)).is_none();
            assert!(fired, "{site}: the checkpoint never reached the step");
            assert!(outcome.is_err(), "{site}: the checkpoint reported success");
            assert_eq!(wal.write_pos.load(Ordering::Relaxed), 0, "{site}: stale append point");
            assert_eq!(wal.bytes_since_checkpoint(), 0, "{site}");
            assert_refuses_everything_after(&wal, &wal_path, id, site);
        }
    }

    /// The sync handle is opened with the log, and a keep-tail checkpoint
    /// installs the new file as both writer and sync handle before it lets go
    /// of the writer lock. A handle left to a lazy open made the first sync
    /// after every such checkpoint a fresh `open` that could fail (`EMFILE`)
    /// after a commit marker was already written.
    #[cfg(unix)]
    #[test]
    fn a_keep_tail_checkpoint_installs_the_new_log_as_writer_and_sync_handle() {
        use std::os::unix::fs::MetadataExt;
        let dir = temp_dir();
        let (wal, wal_path, _data, id) = log_with_data(&dir);
        let (late, outcome) = keep_tail_checkpoint(&wal, id);
        assert!(outcome.unwrap(), "checkpoint declined");
        let on_disk = std::fs::metadata(&wal_path).unwrap().ino();
        let writer = wal.writer.lock().metadata().unwrap().ino();
        let handle = wal
            .sync_handle
            .lock()
            .as_ref()
            .map(|h| h.metadata().unwrap().ino());
        assert_eq!(writer, on_disk, "the writer is not on the renamed log");
        assert_eq!(handle, Some(on_disk), "the sync handle is not on the renamed log");
        wal.commit_through(late).unwrap();
        wal.log_and_commit(id, 40, b"AFTER").unwrap();
        assert_eq!(wal.lazy_opens.load(Ordering::Relaxed), 0, "a sync opened its handle lazily");
    }

    /// `block_in_place` panics on a current-thread runtime; the commit path
    /// runs under every flavour (plain `#[tokio::test]` is current-thread), so
    /// `blocking_io` must be callable from each without panicking.
    #[test]
    fn blocking_io_runs_under_every_runtime_flavour() {
        assert_eq!(blocking_io(|| 1), 1);
        let current = tokio::runtime::Builder::new_current_thread().build().unwrap();
        assert_eq!(current.block_on(async { blocking_io(|| 2) }), 2);
        let multi = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        assert_eq!(multi.block_on(async { blocking_io(|| 3) }), 3);
        let on_worker = multi.block_on(async { tokio::spawn(async { blocking_io(|| 4) }).await });
        assert_eq!(on_worker.unwrap(), 4);
        let on_blocking =
            multi.block_on(async { tokio::task::spawn_blocking(|| blocking_io(|| 5)).await });
        assert_eq!(on_blocking.unwrap(), 5);
        // And a commit really syncs through it on a worker.
        let dir = temp_dir();
        let wal = Arc::new(Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap());
        let w = wal.clone();
        multi
            .block_on(async move { tokio::spawn(async move { w.log_and_commit(1, 0, b"x") }).await })
            .unwrap()
            .unwrap();
        assert_eq!(wal.durable_through(), 2);
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// wal_for_bench --nocapture`. The registry lookup every storage write
    /// makes several of, against the mutex + `String` key it replaced, from
    /// 1 and 8 threads.
    #[test]
    #[ignore]
    fn wal_for_bench() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let wal = Arc::new(Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap());
        install_for(&dir_str, wal.clone());
        // The old registry, kept here as the reference.
        let old: Arc<Mutex<HashMap<String, Arc<Wal>>>> = Arc::new(Mutex::new(HashMap::new()));
        old.lock().insert(dir_key(&dir_str), wal);
        const N: usize = 2_000_000;
        for threads in [1usize, 8] {
            for round in 0..3 {
                let t = std::time::Instant::now();
                std::thread::scope(|s| {
                    for _ in 0..threads {
                        s.spawn(|| {
                            for _ in 0..N {
                                std::hint::black_box(
                                    old.lock().get(&dir_key(std::hint::black_box(&dir_str))).cloned(),
                                );
                            }
                        });
                    }
                });
                let o = t.elapsed();
                let t = std::time::Instant::now();
                std::thread::scope(|s| {
                    for _ in 0..threads {
                        s.spawn(|| {
                            for _ in 0..N {
                                std::hint::black_box(wal_for(std::hint::black_box(&dir_str)));
                            }
                        });
                    }
                });
                let n = t.elapsed();
                let t = std::time::Instant::now();
                std::thread::scope(|s| {
                    for _ in 0..threads {
                        s.spawn(|| {
                            for _ in 0..N {
                                with_wal_for(std::hint::black_box(&dir_str), |w| {
                                    std::hint::black_box(w.map(|w| w.is_poisoned()))
                                });
                            }
                        });
                    }
                });
                let b = t.elapsed();
                println!(
                    "threads {threads} round {round}: old {:.1}  wal_for {:.1}  with_wal_for {:.1} ns/lookup",
                    o.as_nanos() as f64 / N as f64,
                    n.as_nanos() as f64 / N as f64,
                    b.as_nanos() as f64 / N as f64
                );
            }
        }
        let _ = remove_for(&dir_str);
    }

    /// `DROP DATABASE` then `CREATE DATABASE` of the same name: the second
    /// database must log to its own, visible log. Resolving to the dropped
    /// one's (an unlinked file) would report every write durable while a crash
    /// replayed nothing — durability silently gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recreated_database_logs_to_its_new_log() {
        use crate::core::database::catalog::DatabaseCatalog;
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);

        let root = temp_dir();
        let root_str = root.path().to_string_lossy().to_string();
        let path = root.path().join("d");
        let path_str = path.to_string_lossy().to_string();
        let catalog = DatabaseCatalog::open(Some(&root_str), "main").await.unwrap();

        let first = catalog.create("d").await.unwrap();
        let old = wal_for(&path_str).expect("a created database has a log");
        exec_sql(&first, "CREATE TABLE t (id UBIGINT, v VARCHAR);").await;
        exec_sql(&first, "INSERT INTO t (id, v) VALUES (1, 'old'), (2, 'old');").await;
        drop(first);
        catalog.drop_database("d", "main").await.unwrap();
        assert!(wal_for(&path_str).is_none(), "a dropped database still resolves to a log");
        let old_bytes = old.bytes_since_checkpoint();

        let second = catalog.create("d").await.unwrap();
        let new = wal_for(&path_str).expect("the recreated database has a log");
        assert!(!Arc::ptr_eq(&old, &new), "the recreated database resolved to the dropped log");
        // Trailing separators resolve to the same, new, log.
        assert!(Arc::ptr_eq(&new, &wal_for(&format!("{path_str}/")).unwrap()));

        let log_file = path.join(DEFAULT_WAL_NAME);
        let before = records(&log_file).len();
        exec_sql(&second, "CREATE TABLE t (id UBIGINT, v VARCHAR);").await;
        let out = exec_sql(&second, "INSERT INTO t (id, v) VALUES (7, 'new');").await;
        assert_eq!(out.first(), Some(&0u8), "{:?}", String::from_utf8_lossy(&out));
        let after = records(&log_file).len();
        assert!(after > before, "the write never reached the visible log ({before} -> {after})");
        assert_eq!(old.bytes_since_checkpoint(), old_bytes, "a write went to the dropped log");
        drop(second);
        drop(catalog);

        // And what a restart replays is the new database's rows only.
        let reopened = rclite::Arc::new(crate::core::database::Database::new(&path_str).await);
        let res = exec_sql(&reopened, "SELECT id FROM t WHERE id > 0").await;
        assert_eq!(res.first(), Some(&2u8));
        let rows = crate::core::row::row::vec_into_rows(&res[1..]).unwrap();
        assert_eq!(rows.len(), 1, "expected only the recreated database's row");
        let _ = remove_for(&path_str);
    }

    /// A log must not outlive the directory it describes.
    ///
    /// `DROP DATABASE` unlinks the directory, and the registry used to keep the
    /// `Arc<Wal>` — and its open handle to the now-unlinked log — for the life
    /// of the process. Nothing removed entries at all.
    #[test]
    fn a_removed_directory_stops_resolving_to_its_log() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let wal = Arc::new(Wal::open(&dir.path().join(DEFAULT_WAL_NAME)).unwrap());
        install_for(&dir_str, wal);
        assert!(wal_for(&dir_str).is_some());

        // Returned rather than dropped: a caller mid-commit keeps working.
        let taken = remove_for(&dir_str);
        assert!(taken.is_some(), "removal must hand back the log it forgot");
        assert!(
            wal_for(&dir_str).is_none(),
            "a forgotten directory must not resolve to a stale log"
        );

        // Idempotent, so a second drop is not an error.
        assert!(remove_for(&dir_str).is_none());
    }

    #[test]
    fn open_and_recover_restores_lost_writes() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let data = dir.path().join("table.db");

        // A data file that lost its tail, as if the process died before the
        // pages reached the device.
        std::fs::write(&data, b"AAAA").unwrap();

        {
            let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
            let id = file_id_for_name("table.db");
            wal.log_and_commit(id, 4, b"BBBB").unwrap();
            wal.log_and_commit(id, 8, b"CCCC").unwrap();
        }

        let (_wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!(stats.applied, 2);
        assert_eq!(read_file(&data), b"AAAABBBBCCCC");

        // The log is cleared once spent, so a second open replays nothing.
        let (_wal, again) = open_and_recover(&dir_str).unwrap();
        assert_eq!(again.applied, 0);
        assert_eq!(read_file(&data), b"AAAABBBBCCCC");
    }

    // -----------------------------------------------------------------------
    // Crash testing
    // -----------------------------------------------------------------------
    //
    // Truncating a file by hand proves the parser rejects a torn record; it does
    // not prove the engine survives being killed mid-write. These tests do that
    // by SIGKILLing a real child process that is inserting through the full
    // stack, then reopening the database and checking what came back.

    /// Env var carrying the database directory to the child process.
    const CRASH_DIR_ENV: &str = "RASTDB_CRASH_DIR";
    /// Written by the writer child once its first inserts are acknowledged.
    const CRASH_READY_FILE: &str = "child-ready.marker";

    fn payload_for(id: u64) -> String {
        // Length varies with id, so a row that picked up a neighbour's bytes is
        // detectable rather than accidentally plausible.
        let len = 1 + (id as usize % 29);
        std::iter::repeat(char::from(b'a' + (id % 26) as u8))
            .take(len)
            .collect()
    }

    async fn exec_sql(db: &rclite::Arc<crate::core::database::Database>, sql: &str) -> Vec<u8> {
        use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
        let purpose = recognize_query_purpose(sql).expect("parse");
        executor::execute(purpose, db.clone()).await
    }

    /// The child half: inserts until it is killed. Inert unless the parent asks
    /// for it, so a normal test run just skips it.
    #[tokio::test(flavor = "multi_thread")]
    async fn crash_child_writer() {
        let Ok(dir) = std::env::var(CRASH_DIR_ENV) else {
            return;
        };

        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);

        let db = rclite::Arc::new(crate::core::database::Database::new(&dir).await);
        let _ = exec_sql(&db, "CREATE TABLE crashy (id UBIGINT, payload VARCHAR);").await;

        for id in 1u64.. {
            let sql = format!(
                "INSERT INTO crashy (id, payload) VALUES ({}, '{}');",
                id,
                payload_for(id)
            );
            let _ = exec_sql(&db, &sql).await;
            // Tells the parent that inserts have been acknowledged, so its
            // kill lands mid-stream however slowly the box starts the child.
            if id == 200 {
                let _ = std::fs::write(std::path::Path::new(&dir).join(CRASH_READY_FILE), b"");
            }
        }
    }

    /// Reopens `dir` and returns every (id, payload) it can read.
    async fn read_back(dir: &str) -> Vec<(u64, String)> {
        use crate::core::row::row::vec_into_rows;

        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);

        let db = rclite::Arc::new(crate::core::database::Database::new(dir).await);
        let res = exec_sql(&db, "SELECT id, payload FROM crashy WHERE id > 0").await;
        if res.first() != Some(&2u8) {
            return Vec::new();
        }
        let rows = vec_into_rows(&res[1..]).expect("decode rows");

        let table = db.table_for_tests("crashy").expect("table").clone();
        let schema = &table.schema.fields;

        rows.into_iter()
            .map(|row| {
                let id = u64::from_le_bytes(
                    row.get_column("id", schema)
                        .expect("id")
                        .into_slice()
                        .try_into()
                        .expect("u64"),
                );
                let payload = String::from_utf8_lossy(
                    row.get_column("payload", schema)
                        .expect("payload")
                        .into_slice(),
                )
                .to_string();
                (id, payload)
            })
            .collect()
    }

    /// Copies every data file (not the log) into `dest`.
    fn snapshot_data_files(dir: &Path, dest: &Path) {
        std::fs::create_dir_all(dest).unwrap();
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
                continue;
            }
            let name = entry.file_name();
            if name == DEFAULT_WAL_NAME {
                continue;
            }
            std::fs::copy(entry.path(), dest.join(name)).unwrap();
        }
    }

    /// Restores a pseudo-random subset of 4 KiB pages from the snapshot,
    /// modelling a power cut in which some pages reached the device and others
    /// did not, with no ordering guarantee between them.
    fn restore_random_pages(snapshot: &Path, dir: &Path, seed: u64) {
        const PAGE: usize = 4096;
        // Deterministic, so a failure can be reproduced from the seed alone.
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for entry in std::fs::read_dir(snapshot).unwrap().flatten() {
            let name = entry.file_name();
            let live_path = dir.join(&name);
            let old = std::fs::read(entry.path()).unwrap();
            let Ok(mut live) = std::fs::read(&live_path) else {
                continue;
            };

            // Any page that existed before the crash may have reverted.
            let pages = old.len().div_ceil(PAGE);
            for p in 0..pages {
                if next() % 2 == 0 {
                    continue; // this page made it to the device
                }
                let start = p * PAGE;
                let end = (start + PAGE).min(old.len()).min(live.len());
                if start < end {
                    live[start..end].copy_from_slice(&old[start..end]);
                }
            }

            // Bytes appended after the snapshot may simply not be there.
            if next() % 3 == 0 {
                live.truncate(old.len());
            }

            std::fs::write(&live_path, &live).unwrap();
        }
    }

    /// Puts the snapshot back, modelling a power cut in which none of the
    /// data-file writes since the snapshot reached the device.
    fn restore_data_files(snapshot: &Path, dir: &Path) {
        for entry in std::fs::read_dir(snapshot).unwrap().flatten() {
            let name = entry.file_name();
            std::fs::copy(entry.path(), dir.join(name)).unwrap();
        }
    }

    /// Power-loss simulation.
    ///
    /// A SIGKILL cannot demonstrate this: the kernel completes the write and the
    /// page cache outlives the process, so everything the process wrote is still
    /// there. Losing un-flushed data needs the machine to go away, which is
    /// modelled here by restoring the data files to an earlier snapshot while
    /// keeping the log.
    ///
    /// Data files are never flushed on the write path — that is the point of the
    /// log — so this is the worst case the design has to survive: every
    /// data-file write since the last checkpoint is gone, and recovery must
    /// rebuild all of it from the log alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn committed_work_survives_losing_every_data_file_write() {
        use crate::core::row::row::vec_into_rows;

        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);

        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let snap = temp_dir();

        // Baseline: some rows, then a checkpoint so they live in the data files.
        {
            let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
            let _ = exec_sql(&db, "CREATE TABLE durable (id UBIGINT, payload VARCHAR);").await;
            for id in 1..=4u64 {
                let sql = format!(
                    "INSERT INTO durable (id, payload) VALUES ({}, '{}');",
                    id,
                    payload_for(id)
                );
                let _ = exec_sql(&db, &sql).await;
            }
            // With logging off there is nothing to checkpoint; the baseline rows
            // were flushed individually instead, so they are in the snapshot
            // either way and the assertion below still measures the right thing.
            if let Some(w) = wal_for(&dir_str) {
                w.checkpoint().unwrap();
            }
        }

        snapshot_data_files(dir.path(), snap.path());

        // Work that exists only in the log until the next checkpoint.
        {
            let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
            for id in 5..=12u64 {
                let sql = format!(
                    "INSERT INTO durable (id, payload) VALUES ({}, '{}');",
                    id,
                    payload_for(id)
                );
                let _ = exec_sql(&db, &sql).await;
            }
        }

        // The power goes out: nothing written to the data files since the
        // snapshot survived. The log did, because it is the one thing flushed.
        restore_data_files(snap.path(), dir.path());

        // Reopening replays it.
        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        let res = exec_sql(&db, "SELECT id, payload FROM durable WHERE id > 0").await;
        assert_eq!(res.first(), Some(&2u8), "query should have returned rows");
        let rows = vec_into_rows(&res[1..]).expect("decode rows");

        let table = db.table_for_tests("durable").expect("table").clone();
        let schema = &table.schema.fields;

        let mut seen: Vec<u64> = Vec::new();
        for row in rows {
            let id = u64::from_le_bytes(
                row.get_column("id", schema)
                    .expect("id")
                    .into_slice()
                    .try_into()
                    .expect("u64"),
            );
            let payload = String::from_utf8_lossy(
                row.get_column("payload", schema)
                    .expect("payload")
                    .into_slice(),
            )
            .to_string();
            assert_eq!(payload, payload_for(id), "row {} came back corrupted", id);
            seen.push(id);
        }
        seen.sort_unstable();

        assert_eq!(
            seen,
            (1..=12u64).collect::<Vec<_>>(),
            "every committed row must be rebuilt from the log after the data \
             files lost their un-flushed writes"
        );
    }

    /// Env var carrying the database directory to the update-crash child.
    const CRASH_UPDATE_ENV: &str = "RASTDB_CRASH_UPDATE_DIR";

    /// Payload large enough to span several pages, so a write cut short by a
    /// kill actually lands partially. A single small write is usually atomic in
    /// practice, which would make this test unable to fail.
    const BLOB_LEN: usize = 16 * 1024;

    fn blob_of(c: u8) -> String {
        std::iter::repeat(c as char).take(BLOB_LEN).collect()
    }

    /// The child half: rewrites every row in place, over and over, until killed.
    ///
    /// Each update sets the payload to a single repeated character, and the
    /// length never changes — so this takes the in-place path rather than the
    /// tombstone-and-append one, which is the path that can be torn.
    #[tokio::test(flavor = "multi_thread")]
    async fn crash_update_child() {
        let Ok(dir) = std::env::var(CRASH_UPDATE_ENV) else {
            return;
        };

        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);

        let db = rclite::Arc::new(crate::core::database::Database::new(&dir).await);
        let _ = exec_sql(&db, "CREATE TABLE churn (id UBIGINT, blob VARCHAR);").await;

        const ROWS: u64 = 8;
        for id in 1..=ROWS {
            let sql = format!(
                "INSERT INTO churn (id, blob) VALUES ({}, '{}');",
                id,
                blob_of(b'a')
            );
            let _ = exec_sql(&db, &sql).await;
        }

        // Cycle through characters so a torn row shows two different ones.
        for round in 0u64.. {
            let c = b'a' + (round % 26) as u8;
            let sql = format!("UPDATE churn SET blob = '{}' WHERE id > 0", blob_of(c));
            let _ = exec_sql(&db, &sql).await;
        }
    }

    /// Every payload must be one repeated character. A row carrying two
    /// different characters is a half-applied overwrite: proof that a write was
    /// torn across the crash.
    async fn read_back_blobs(dir: &str) -> Vec<(u64, usize, char)> {
        use crate::core::row::row::vec_into_rows;

        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);
        let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);

        let db = rclite::Arc::new(crate::core::database::Database::new(dir).await);
        let res = exec_sql(&db, "SELECT id, blob FROM churn WHERE id > 0").await;
        if res.first() != Some(&2u8) {
            return Vec::new();
        }
        let Ok(rows) = vec_into_rows(&res[1..]) else {
            return Vec::new();
        };

        let Some(table) = db.table_for_tests("churn") else {
            return Vec::new();
        };
        let schema = &table.schema.fields;

        rows.into_iter()
            .filter_map(|row| {
                let id =
                    u64::from_le_bytes(row.get_column("id", schema)?.into_slice().try_into().ok()?);
                let blob = row.get_column("blob", schema)?;
                let bytes = blob.into_slice();
                let distinct: std::collections::BTreeSet<u8> = bytes.iter().copied().collect();
                Some((id, distinct.len(), *bytes.first().unwrap_or(&b'?') as char))
            })
            .collect()
    }

    /// Same, but with enough traffic to force the log to checkpoint and
    /// truncate underneath. Truncation discards records already applied to their
    /// files, so an outcome record that was never applied is lost with them.
    #[tokio::test(flavor = "multi_thread")]
    async fn outcomes_survive_the_log_being_checkpointed() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);

        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        {
            let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
            let _ = exec_sql(&db, "CREATE TABLE t (id UBIGINT, blob VARCHAR);").await;
            let _ = exec_sql(&db, "INSERT INTO t (id, blob) VALUES (1, 'x');").await;
            // Churn until the log has certainly checkpointed at least once.
            for round in 0..400u64 {
                let sql = format!(
                    "UPDATE t SET blob = '{}' WHERE id > 0",
                    blob_of(b'a' + (round % 26) as u8)
                );
                let _ = exec_sql(&db, &sql).await;
            }
            if let Some(w) = crate::core::wal::wal_for(&dir_str) {
                w.checkpoint().unwrap();
            }
        }

        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        let res = exec_sql(&db, "SELECT id FROM t WHERE id > 0").await;
        assert!(
            res.len() > 1,
            "the insert's outcome record must survive the log being truncated"
        );
    }

    /// A committed row must still be visible after a clean reopen.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_committed_row_is_visible_after_reopen() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(1024);

        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        {
            let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
            let _ = exec_sql(&db, "CREATE TABLE t (id UBIGINT, blob VARCHAR);").await;
            let _ = exec_sql(&db, "INSERT INTO t (id, blob) VALUES (1, 'x');").await;
            let res = exec_sql(&db, "SELECT id FROM t WHERE id > 0").await;
            assert!(
                res.len() > 1,
                "the row must be visible in the session that wrote it"
            );
        }

        let db = rclite::Arc::new(crate::core::database::Database::new(&dir_str).await);
        let res = exec_sql(&db, "SELECT id FROM t WHERE id > 0").await;
        assert!(
            res.len() > 1,
            "a committed row must survive a reopen; the outcome record did not"
        );
    }

    /// An in-place UPDATE must be all-or-nothing across a crash.
    ///
    /// Without a log the row bytes are overwritten directly, so a kill partway
    /// through leaves a row that is half old and half new — durably. With one,
    /// the overwrite is withheld until its record is durable, and replay
    /// finishes it.
    #[test]
    #[cfg(unix)]
    fn survives_sigkill_during_in_place_updates() {
        use std::process::{Command, Stdio};

        if std::env::var(CRASH_UPDATE_ENV).is_ok() {
            return;
        }

        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let exe = std::env::current_exe().expect("test binary");

        let mut child = Command::new(&exe)
            .args([
                "--exact",
                "core::wal::tests::crash_update_child",
                "--nocapture",
            ])
            .env(CRASH_UPDATE_ENV, &dir_str)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn update child");

        std::thread::sleep(std::time::Duration::from_millis(2500));
        let _ = child.kill();
        let _ = child.wait();

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        let rows = rt.block_on(read_back_blobs(&dir_str));
        assert!(
            !rows.is_empty(),
            "child produced no readable rows; the test proved nothing"
        );

        for (id, distinct, first) in &rows {
            assert_eq!(
                *distinct, 1,
                "row {} holds {} different characters (starts with {:?}): an overwrite was torn \
                 across the crash and left half-applied",
                id, distinct, first
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn survives_sigkill_during_inserts() {
        use std::process::{Command, Stdio};

        // Guard against the child recursing into the parent half.
        if std::env::var(CRASH_DIR_ENV).is_ok() {
            return;
        }

        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let exe = std::env::current_exe().expect("test binary");

        let mut child = Command::new(&exe)
            .args([
                "--exact",
                "core::wal::tests::crash_child_writer",
                "--nocapture",
            ])
            .env(CRASH_DIR_ENV, &dir_str)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn writer child");

        // Let it get well past the first checkpoint-free burst of inserts. A
        // fixed sleep was not enough under a loaded full lib run: the child
        // could be killed before it had committed one row. Wait for its
        // marker (bounded), then let it run on so the kill lands mid-stream.
        let ready = dir.path().join(CRASH_READY_FILE);
        let started = std::time::Instant::now();
        while !ready.exists() && started.elapsed() < std::time::Duration::from_secs(120) {
            if let Ok(Some(status)) = child.try_wait() {
                panic!("writer child exited early: {status}");
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert!(ready.exists(), "writer child acknowledged no insert within 120 s");
        std::thread::sleep(std::time::Duration::from_millis(500));

        // SIGKILL: no unwinding, no destructors, no checkpoint. Whatever is on
        // disk is exactly what a power loss would have left.
        let _ = child.kill();
        let _ = child.wait();

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        let first = rt.block_on(read_back(&dir_str));

        // The child ran for over a second; if it wrote nothing the test is not
        // exercising anything and should say so rather than pass vacuously.
        assert!(
            !first.is_empty(),
            "child wrote no readable rows; the crash test proved nothing"
        );

        // 1. Every surviving row is internally consistent. A torn write — row
        //    bytes from one insert paired with another's pointer — shows up here.
        for (id, payload) in &first {
            assert_eq!(
                payload,
                &payload_for(*id),
                "row {} came back with another row's bytes",
                id
            );
        }

        // 2. No duplicates: a replayed record must not resurrect a row twice.
        let mut ids: Vec<u64> = first.iter().map(|(id, _)| *id).collect();
        ids.sort_unstable();
        let before = ids.len();
        ids.dedup();
        assert_eq!(before, ids.len(), "duplicate ids after recovery");

        // 3. Recovery is idempotent: opening again must not change the answer.
        let second = rt.block_on(read_back(&dir_str));
        assert_eq!(
            first.len(),
            second.len(),
            "a second open changed the row count; recovery is not idempotent"
        );
    }

    #[test]
    fn register_directory_skips_the_log_itself() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        std::fs::write(dir.path().join("a.db"), b"x").unwrap();
        std::fs::write(dir.path().join(DEFAULT_WAL_NAME), b"").unwrap();

        let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let n = register_directory(&dir_str, &wal).unwrap();
        assert_eq!(n, 1, "the log must not be a replay target");
    }

    /// Makes `file_id_for_name` answer `names` with `id` on this thread until
    /// dropped.
    struct ForcedIds;
    impl ForcedIds {
        fn new(names: &[&str], id: u64) -> Self {
            test_hooks::FORCED_FILE_IDS.with(|m| {
                let mut m = m.borrow_mut();
                for name in names {
                    m.insert(name.to_string(), id);
                }
            });
            ForcedIds
        }
    }
    impl Drop for ForcedIds {
        fn drop(&mut self) {
            test_hooks::FORCED_FILE_IDS.with(|m| m.borrow_mut().clear());
        }
    }

    /// Two paths under one id: the second is refused, and the log takes no
    /// record under that id from either, since replay would send both to one.
    #[test]
    fn a_second_path_under_an_id_is_refused() {
        let dir = temp_dir();
        let a = dir.path().join("a.db");
        let b = dir.path().join("b.db");
        std::fs::write(&a, b"aaaa").unwrap();
        std::fs::write(&b, b"bbbb").unwrap();
        let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let id = 0x5eed;
        let other = 0xf00d;
        wal.register_file(id, &a).unwrap();
        wal.register_file(other, dir.path().join("c.db")).unwrap();

        let err = wal.register_file(id, &b).expect_err("a second path took a held id");
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        let msg = err.to_string();
        assert!(msg.contains("a.db") && msg.contains("b.db"), "{msg}");
        assert_eq!(wal.registered_files().len(), 2, "the newcomer was registered");
        assert!(wal.registered_files().contains(&(id, a.clone())));

        // Neither file's records: the log cannot tell them apart.
        assert!(wal.log(wal.begin(), id, 0, b"x").is_err());
        assert!(wal.log_and_commit(id, 0, b"x").is_err());
        assert!(wal.log_in_place(wal.begin(), id, 0, b"x").is_err());
        assert!(wal.register_file(id, &a).is_err(), "the first claimant was re-admitted");
        assert_eq!(wal.contested_files(), vec![(id, vec![a.clone(), b.clone()])]);
        // Nothing reached the log, and other ids are unaffected.
        assert_eq!(std::fs::metadata(wal.path()).unwrap().len(), 0);
        wal.log_and_commit(other, 0, b"c").unwrap();
        assert_eq!(read_file(&a), b"aaaa");
        assert_eq!(read_file(&b), b"bbbb");
    }

    #[test]
    fn registering_the_same_path_again_is_idempotent() {
        let dir = temp_dir();
        let data = dir.path().join("table.db");
        std::fs::write(&data, b"").unwrap();
        let wal = Wal::open(dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let id = file_id_for_name("table.db");
        wal.register_file(id, &data).unwrap();
        wal.register_file(id, &data).unwrap();
        // The form `LocalStorageProvider` builds, against the listing's.
        let doubled = format!("{}//table.db", dir.path().display());
        wal.register_file(id, &doubled).unwrap();
        assert!(wal.contested_files().is_empty());
        assert_eq!(wal.registered_files(), vec![(id, data.clone())]);
        wal.log_and_commit(id, 0, b"row").unwrap();
    }

    /// Startup over two names sharing an id, with the log naming that id:
    /// refused before anything is replayed, the log left whole.
    #[test]
    fn startup_refuses_a_log_naming_two_colliding_files() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let (a, b, c) = (
            dir.path().join("a.db"),
            dir.path().join("b.db"),
            dir.path().join("c.db"),
        );
        std::fs::write(&a, b"aaaa").unwrap();
        std::fs::write(&b, b"bbbb").unwrap();
        std::fs::write(&c, b"cccc").unwrap();
        let _forced = ForcedIds::new(&["a.db", "b.db"], 0x5eed);

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(0x5eed, 0, b"XX").unwrap();
            wal.log_and_commit(file_id_for_name("c.db"), 0, b"ZZ").unwrap();
        }
        let logged = read_file(&wal_path);
        assert!(!logged.is_empty());

        let err = open_and_recover(&dir_str)
            .err()
            .expect("replayed a log whose records two files claim");
        let msg = err.to_string();
        assert!(msg.contains("a.db") && msg.contains("b.db"), "{msg}");
        assert_eq!(read_file(&wal_path), logged, "the log is the only copy");
        assert_eq!(read_file(&a), b"aaaa");
        assert_eq!(read_file(&b), b"bbbb");
        assert_eq!(read_file(&c), b"cccc", "replay ran in part");
    }

    /// Colliding names the log does not mention cost nothing at startup, but
    /// the id takes no records from then on.
    #[test]
    fn startup_with_colliding_files_the_log_does_not_name_replays_the_rest() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let (a, b, c) = (
            dir.path().join("a.db"),
            dir.path().join("b.db"),
            dir.path().join("c.db"),
        );
        std::fs::write(&a, b"aaaa").unwrap();
        std::fs::write(&b, b"bbbb").unwrap();
        std::fs::write(&c, b"cccc").unwrap();
        let _forced = ForcedIds::new(&["a.db", "b.db"], 0x5eed);

        {
            let wal = Wal::open(&wal_path).unwrap();
            wal.log_and_commit(file_id_for_name("c.db"), 0, b"ZZ").unwrap();
        }

        let (wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!(stats.applied, 1);
        assert_eq!(read_file(&c), b"ZZcc");
        assert_eq!(wal.contested_files().len(), 1);
        assert_eq!(wal.contested_files()[0].1.len(), 2);
        assert!(wal.log_and_commit(0x5eed, 0, b"XX").is_err());
        assert!(wal.register_file(0x5eed, &a).is_err());
        assert!(wal.register_file(0x5eed, &b).is_err());
        assert_eq!(read_file(&a), b"aaaa");
        assert_eq!(read_file(&b), b"bbbb");
    }

    /// A deferred commit is replayable only once the sync is taken.
    ///
    /// This is the whole bargain: the sync moves from per row to per statement,
    /// and the caller promises to take it before telling anyone the write
    /// worked.
    #[test]
    fn a_deferred_commit_becomes_durable_at_the_sync() {
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("table.db");

        let wal = Wal::open(&wal_path).unwrap();
        let before = wal.durable.load(Ordering::Acquire);

        for slot in 0..64u64 {
            let txn = wal.begin();
            wal.log(txn, 1, slot, b"x").unwrap();
            wal.commit_txn_deferred(txn).unwrap();
        }

        // Nothing has been forced out yet: that is what makes it one sync
        // instead of sixty-four.
        assert_eq!(
            wal.durable.load(Ordering::Acquire),
            before,
            "a deferred commit synced anyway"
        );

        wal.sync_pending().unwrap();
        assert!(
            wal.durable.load(Ordering::Acquire) > before,
            "the sync did not cover the deferred commits"
        );

        // And every one of them replays.
        let stats = Wal::recover(&wal_path, resolver(data.clone())).unwrap();
        assert_eq!(stats.applied, 64);
    }

    #[test]
    fn an_ordinary_commit_is_still_durable_when_it_returns() {
        // `log_and_commit` writes the transaction *outcome* records, which the
        // executor relies on being durable the moment the call returns.
        let dir = temp_dir();
        let wal_path = dir.path().join(DEFAULT_WAL_NAME);
        let wal = Wal::open(&wal_path).unwrap();

        wal.log_and_commit(1, 0, b"outcome").unwrap();
        assert!(
            wal.durable.load(Ordering::Acquire) > 0,
            "an ordinary commit deferred its sync"
        );
    }

    #[test]
    fn syncing_with_nothing_owed_is_free() {
        let dir = temp_dir();
        let wal = Wal::open(&dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        wal.sync_pending().unwrap();
        wal.sync_pending().unwrap();
    }

    #[test]
    fn a_poisoned_log_refuses_a_deferred_commit_too() {
        let dir = temp_dir();
        let wal = Wal::open(&dir.path().join(DEFAULT_WAL_NAME)).unwrap();
        let txn = wal.begin();
        wal.log(txn, 1, 0, b"x").unwrap();
        wal.poisoned.store(true, Ordering::Release);
        assert!(wal.commit_txn_deferred(txn).is_err());
    }
}

#[cfg(test)]
mod recovery_race_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    /// Records the writer may add before it stops on its own.
    ///
    /// A budget, not a stop flag, and that distinction is the point. The first
    /// version of this test let the writer append until the reader finished,
    /// and once the underflow was fixed the reader stopped dying on the first
    /// pass — so the writer ran for the whole loop and put 16 GB into a shared
    /// tmpfs, taking every process on the machine down with it. A test that can
    /// only be stopped by something else finishing is not bounded.
    ///
    /// It also invalidated its own result: past `ENOSPC` every write fails for
    /// a reason that has nothing to do with the race being tested.
    const WRITER_BUDGET: usize = 2_000;

    /// Seed records. Deliberately many and tiny: what the scan has to be slow
    /// enough for is the *window* between the length measurement and the walk,
    /// and that is bought with the number of `next()` calls rather than with
    /// bytes. Twenty thousand of these is roughly 900 KB.
    const SEED_RECORDS: usize = 20_000;

    /// The arithmetic on its own, with no thread and no timing.
    ///
    /// The race below demonstrated the bug once and is worth keeping as a smoke
    /// test, but it can only ever catch a regression when the scheduler
    /// cooperates. This cannot miss: it is the exact condition the race
    /// produces — a scan that validated more bytes than the length measured
    /// before it.
    #[test]
    fn a_scan_that_outran_a_stale_length_reports_no_tail() {
        // The ordinary case: a torn tail is the bytes past what validated.
        assert_eq!(discarded_tail(1_000, 900), 100);
        // Nothing torn.
        assert_eq!(discarded_tail(1_000, 1_000), 0);
        // The race: the log grew between the two measurements. Zero, not a
        // panic and not 2^64 minus one.
        assert_eq!(discarded_tail(900, 1_000), 0);
        assert_eq!(discarded_tail(0, u64::MAX), 0);
    }

    /// Recovery measures the file's length *before* the scan and the bytes it
    /// validated *after* it. Those are two different instants, and anything
    /// appending in between makes the second larger than the first.
    ///
    /// Unsaturated the subtraction panicked in a debug build, and in a release
    /// build wrapped to nearly 2^64 — which [`open_and_recover`] reads as "there
    /// was trailing garbage" and answers by truncating the log, on a log
    /// something is actively writing to. That is a stale statistic turning into
    /// deleted records.
    ///
    /// None of which makes recovery racing a writer correct; it has the log to
    /// itself by design. This pins the arithmetic surviving the moment.
    #[test]
    fn recovery_racing_a_writer_does_not_underflow_the_tail_count() {
        let dir = tempfile::Builder::new()
            .prefix("rastdb_race_")
            .tempdir()
            .unwrap();
        let path = dir.path().join("race.wal");
        let wal = std::sync::Arc::new(Wal::open(&path).unwrap());

        for _ in 0..SEED_RECORDS {
            let txn = wal.begin();
            wal.log(txn, 1, 0, &[7u8; 8]).unwrap();
            wal.commit_txn_deferred(txn).unwrap();
        }

        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let writer = {
            let wal = wal.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut written = 0usize;
                while written < WRITER_BUDGET && !stop.load(Ordering::Relaxed) {
                    let txn = wal.begin();
                    if wal.log(txn, 1, 0, &[9u8; 8]).is_err() {
                        break;
                    }
                    let _ = wal.commit_txn_deferred(txn);
                    written += 1;
                }
                written
            })
        };

        // Nothing resolves, so no data file is touched and each pass is the
        // scan and the arithmetic under test.
        for _ in 0..20 {
            let stats = Wal::recover_upto(&path, |_| None, None)
                .expect("recovery should not fail while the log is being written");
            let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            assert!(
                stats.truncated_tail <= size,
                "truncated_tail of {} exceeds the whole log of {} bytes, so the \
                 subtraction wrapped",
                stats.truncated_tail,
                size
            );
        }

        stop.store(true, Ordering::Relaxed);
        let written = writer.join().unwrap();
        assert!(written <= WRITER_BUDGET, "the writer ran past its budget");

        // The budget has to hold whatever the timing does, or this test can
        // fill a shared filesystem again.
        let size = std::fs::metadata(&path).unwrap().len();
        // A data record *and* the commit marker that follows it, which is a
        // bare header. Counting only the data records put this ceiling at half
        // the true size and failed a test that was behaving correctly.
        let per_record = (HEADER_LEN + 8) + HEADER_LEN;
        // And the zeros ahead of the last of them: less than two chunks.
        let ceiling =
            ((SEED_RECORDS + WRITER_BUDGET) * per_record) as u64 + 2 * crate::wal_prealloc_bytes();
        assert!(
            size <= ceiling,
            "the log grew to {} bytes, past its {} ceiling",
            size,
            ceiling
        );
    }
}

/// The zeros the log puts ahead of its append point
/// ([`crate::WAL_PREALLOC_BYTES`]): that records land in them, that replay
/// and the next open find where the records end, and that anything else past
/// the records is still the torn tail it always was.
#[cfg(test)]
mod prealloc_tests {
    use super::*;

    const CHUNK: u64 = 64 * 1024;
    /// One `log_and_commit` of four bytes: a record and its marker.
    const FRAME: u64 = (2 * HEADER_LEN + 4) as u64;

    fn temp_dir() -> tempfile::TempDir {
        tempfile::Builder::new().prefix("rastdb_walpad_").tempdir().unwrap()
    }

    fn open(path: &Path, chunk: u64) -> Wal {
        let wal = Wal::open(path).unwrap();
        wal.set_prealloc(chunk);
        wal
    }

    fn len(path: &Path) -> u64 {
        std::fs::metadata(path).unwrap().len()
    }

    fn at(wal: &Wal) -> u64 {
        wal.write_pos.load(Ordering::Relaxed)
    }

    /// Record `i` of a run: four bytes naming it, at its own offset, so the
    /// data file says exactly which records were replayed.
    fn put(wal: &Wal, id: u64, i: u32) {
        wal.log_and_commit(id, 4 * i as u64, &(i + 1).to_le_bytes()).unwrap();
    }

    /// Which records of a [`put`] run the data file holds.
    fn replayed(data: &Path) -> Vec<u32> {
        let bytes = std::fs::read(data).unwrap_or_default();
        bytes
            .chunks(4)
            .enumerate()
            .filter(|(_, c)| c.iter().any(|b| *b != 0))
            .map(|(i, c)| {
                let mut word = [0u8; 4];
                word[..c.len()].copy_from_slice(c);
                assert_eq!(u32::from_le_bytes(word), i as u32 + 1, "record {i} holds another's bytes");
                i as u32
            })
            .collect()
    }

    #[test]
    fn records_land_in_the_padding_and_the_file_grows_a_chunk_at_a_time() {
        let dir = temp_dir();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        let wal = open(&path, CHUNK);
        assert_eq!(len(&path), 0, "a log nothing has written to was padded");

        put(&wal, 1, 0);
        assert_eq!(len(&path), CHUNK);
        let mut n = 1u32;
        while at(&wal) + FRAME <= CHUNK {
            put(&wal, 1, n);
            n += 1;
            assert_eq!(len(&path), CHUNK, "record {n} grew the file");
        }
        assert_eq!(at(&wal), n as u64 * FRAME);
        // The record that does not fit takes the next chunk, from the end of
        // the file and not from the append point.
        put(&wal, 1, n);
        n += 1;
        assert_eq!(len(&path), 2 * CHUNK);

        let stats = Wal::recover(&path, |_| Some(data.clone())).unwrap();
        assert_eq!(stats.applied, n as u64);
        assert_eq!(stats.valid_bytes, n as u64 * FRAME);
        assert_eq!(stats.truncated_tail, 0, "padding was counted as a torn tail");
        assert_eq!(replayed(&data), (0..n).collect::<Vec<_>>());
    }

    /// Off, the file is its records and nothing else, as it was before.
    #[test]
    fn a_log_with_padding_off_ends_where_its_records_do() {
        let dir = temp_dir();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let wal = open(&path, 0);
        for i in 0..50 {
            put(&wal, 1, i);
            assert_eq!(len(&path), (i as u64 + 1) * FRAME);
        }
    }

    /// The next open of a padded log, whatever its own setting: a record
    /// appended at the end of the file would sit past the zeros, where
    /// replay never looks, and its commit would be lost with no error.
    #[test]
    fn a_reopened_log_takes_its_next_record_where_its_records_end() {
        for reopened_with in [CHUNK, 0] {
            let dir = temp_dir();
            let path = dir.path().join(DEFAULT_WAL_NAME);
            let data = dir.path().join("t.db");
            {
                let wal = open(&path, CHUNK);
                put(&wal, 1, 0);
                put(&wal, 1, 1);
            }
            assert_eq!(len(&path), CHUNK);
            let wal = open(&path, reopened_with);
            assert_eq!(at(&wal), 2 * FRAME);
            put(&wal, 1, 2);
            drop(wal);

            let stats = Wal::recover(&path, |_| Some(data.clone())).unwrap();
            assert_eq!(replayed(&data), vec![0, 1, 2], "reopened with {reopened_with}");
            assert_eq!(stats.truncated_tail, 0);
        }
    }

    /// A log recovery keeps (its records name a file that is not there yet)
    /// used to be kept only when it had no tail at all. Padding is not a
    /// tail: the log is still kept, and still appended to after its records.
    #[test]
    fn a_log_recovery_keeps_is_resumed_after_its_records() {
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("later.db");
        let id = file_id_for_name("later.db");
        {
            let wal = open(&path, CHUNK);
            put(&wal, id, 0);
        }
        let (wal, stats) = open_and_recover(&dir_str).unwrap();
        assert_eq!((stats.applied, stats.unresolved, stats.truncated_tail), (0, 1, 0));
        assert_eq!(len(&path), CHUNK, "a log whose records were never applied was discarded");
        assert_eq!(at(&wal), FRAME);
        put(&wal, id, 1);
        remove_for(&dir_str);
        drop(wal);

        Wal::recover(&path, |_| Some(data.clone())).unwrap();
        assert_eq!(replayed(&data), vec![0, 1]);
    }

    /// The bytes of one committed record a later run of the same log could
    /// have written: valid in every way but where it lies.
    fn stray_frame(dir: &Path, id: u64, i: u32) -> Vec<u8> {
        let path = dir.join("stray.wal");
        let wal = open(&path, 0);
        put(&wal, id, i);
        drop(wal);
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        bytes
    }

    /// What a power cut leaves when it keeps a later page of the log and
    /// drops an earlier one: the records, a gap of zeros, and a whole
    /// committed record past it. That is a torn tail. Were the gap taken for
    /// padding, the next record would be written into it and the stray one
    /// could follow it exactly, replaying a write nobody was ever told had
    /// committed, after one that was.
    #[test]
    fn a_record_past_a_gap_of_zeros_is_a_torn_tail_and_the_log_is_discarded() {
        use crate::core::pos_io::FileExt;
        let dir = temp_dir();
        let dir_str = dir.path().to_string_lossy().to_string();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("t.db");
        {
            let wal = open(&path, CHUNK);
            put(&wal, id, 0);
        }
        let stray = stray_frame(dir.path(), id, 5);
        // Exactly one frame further on: where the next record would end.
        let file = File::options().write(true).open(&path).unwrap();
        file.write_all_at(&stray, 2 * FRAME).unwrap();
        drop(file);

        let stats = Wal::recover(&path, |_| Some(data.clone())).unwrap();
        assert_eq!(stats.applied, 1);
        assert_eq!(stats.truncated_tail, CHUNK - FRAME);
        // Opened without recovery it is appended to at its end, as a torn
        // log always was, never into the gap.
        assert_eq!(at(&Wal::open(&path).unwrap()), CHUNK);

        let (wal, _) = open_and_recover(&dir_str).unwrap();
        assert_eq!(len(&path), 0, "a log with a torn tail was kept");
        put(&wal, id, 1);
        remove_for(&dir_str);
        drop(wal);
        Wal::recover(&path, |_| Some(data.clone())).unwrap();
        assert_eq!(replayed(&data), vec![0, 1], "the stray record was replayed");
    }

    /// Any bytes at all in the padding, not only a whole record.
    #[test]
    fn one_stray_byte_in_the_padding_is_a_torn_tail() {
        use crate::core::pos_io::FileExt;
        let dir = temp_dir();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        {
            let wal = open(&path, CHUNK);
            put(&wal, 1, 0);
        }
        for offset in [FRAME, FRAME + 1, 4096, CHUNK - 1] {
            let file = File::options().write(true).open(&path).unwrap();
            file.write_all_at(&[1], offset).unwrap();
            let stats = Wal::recover(&path, |_| None).unwrap();
            assert_eq!(stats.truncated_tail, CHUNK - FRAME, "a stray byte at {offset}");
            assert_eq!(at(&Wal::open(&path).unwrap()), CHUNK, "a stray byte at {offset}");
            file.write_all_at(&[0], offset).unwrap();
        }
        assert_eq!(Wal::recover(&path, |_| None).unwrap().truncated_tail, 0);
    }

    /// A write that fails is cut back to the append point, and the padding
    /// past it goes with the cut. The next record puts a chunk back.
    #[test]
    fn a_failed_write_takes_the_padding_with_it_and_the_next_puts_it_back() {
        let dir = temp_dir();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        let wal = open(&path, CHUNK);
        put(&wal, 1, 0);

        test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(HEADER_LEN + 2)));
        let failed = wal.log_and_commit(1, 4, &2u32.to_le_bytes());
        test_hooks::SHORT_WAL_WRITE.with(|h| h.set(None));
        assert!(failed.is_err());
        assert!(!wal.is_poisoned());
        assert_eq!((at(&wal), len(&path)), (FRAME, FRAME));

        put(&wal, 1, 1);
        assert_eq!((at(&wal), len(&path)), (2 * FRAME, FRAME + CHUNK));
        drop(wal);
        Wal::recover(&path, |_| Some(data.clone())).unwrap();
        assert_eq!(replayed(&data), vec![0, 1]);
    }

    /// No commit fails for want of padding, and nothing retries it record by
    /// record; discarding the log clears that, since a full disk is the
    /// likely cause and a checkpoint is what frees it.
    #[test]
    fn padding_that_cannot_be_written_is_gone_without_until_the_log_is_discarded() {
        let dir = temp_dir();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        let wal = open(&path, CHUNK);

        test_hooks::FAIL_PREALLOC.with(|f| f.set(true));
        put(&wal, 1, 0);
        assert!(!test_hooks::FAIL_PREALLOC.with(|f| f.get()), "the extension was never tried");
        put(&wal, 1, 1);
        assert_eq!(len(&path), 2 * FRAME, "it was tried again for the next record");
        assert!(!wal.is_poisoned());
        Wal::recover(&path, |_| Some(data.clone())).unwrap();
        assert_eq!(replayed(&data), vec![0, 1]);

        wal.truncate().unwrap();
        assert_eq!(len(&path), 0);
        put(&wal, 1, 2);
        assert_eq!(len(&path), CHUNK);
    }

    /// Writing a large record twice would cost more than the journal commit
    /// the padding saves, so it grows the file itself and the next small one
    /// pads from there.
    #[test]
    fn a_record_of_a_chunk_or_more_is_not_padded_for() {
        let dir = temp_dir();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let wal = open(&path, CHUNK);
        let extended = || test_hooks::PREALLOCS.with(|n| n.get());
        let before = extended();
        wal.log_and_commit(1, 0, &vec![7u8; CHUNK as usize]).unwrap();
        let big = CHUNK + 2 * HEADER_LEN as u64;
        assert_eq!((at(&wal), len(&path)), (big, big));
        // The length alone would not show it: zeros the record then covers
        // leave the file exactly as long.
        assert_eq!(extended(), before, "zeros were written under a record that replaced them all");
        wal.log_and_commit(1, 0, b"tiny").unwrap();
        assert_eq!((at(&wal), len(&path)), (big + FRAME, big + CHUNK));
        assert_eq!(extended(), before + 1);
    }

    /// Every way a power cut can leave a padded log, page by page: each
    /// unsynced 4 KiB page kept or dropped, as the crash-image model does
    /// it. Whatever is left, replay applies every record that was synced and
    /// then a run of the unsynced ones in order with none skipped; and the
    /// log that goes on from there never replays a record past that run.
    #[test]
    fn every_page_mix_of_a_padded_log_replays_a_prefix_and_goes_on_from_it() {
        use crate::core::power_loss::image::{Rng, mix_pages};
        const SYNCED: u32 = 150;
        const TOTAL: u32 = 400;
        let source = temp_dir();
        let source_log = source.path().join(DEFAULT_WAL_NAME);
        let id = file_id_for_name("t.db");
        let wal = open(&source_log, CHUNK);
        for i in 0..SYNCED {
            put(&wal, id, i);
        }
        let base = std::fs::read(&source_log).unwrap();
        for i in SYNCED..TOTAL {
            put(&wal, id, i);
        }
        drop(wal);
        let current = std::fs::read(&source_log).unwrap();
        assert_eq!(base.len(), current.len(), "the unsynced records grew the file: pad more");

        let (mut kept_logs, mut discarded_logs, mut partial) = (0, 0, 0);
        for seed in 0..300u64 {
            let p = match seed % 3 {
                0 => 0.5,
                1 => 0.9,
                _ => 0.1,
            };
            let image = mix_pages(&base, &current, p, false, &mut Rng::new(seed));
            let dir = temp_dir();
            let dir_str = dir.path().to_string_lossy().to_string();
            let path = dir.path().join(DEFAULT_WAL_NAME);
            let data = dir.path().join("t.db");
            std::fs::write(&path, &image).unwrap();
            // Odd seeds find the data file there and replay into it. Even
            // ones do not, so recovery applies nothing and keeps the log if
            // it has no torn tail: the one way a log is appended to after
            // its own old records.
            let resolved = seed % 2 == 1;
            if resolved {
                std::fs::write(&data, b"").unwrap();
            }

            let (wal, stats) = open_and_recover(&dir_str).unwrap();
            let seen = (stats.applied + stats.unresolved) as u32;
            assert!(
                (SYNCED..=TOTAL).contains(&seen),
                "seed {seed}: {seen} records read, {SYNCED} were synced"
            );
            if seen > SYNCED && seen < TOTAL {
                partial += 1;
            }
            let kept = len(&path) != 0;
            assert!(!(kept && stats.truncated_tail != 0), "seed {seed}: a log with a torn tail was kept");
            if kept {
                kept_logs += 1;
            } else {
                discarded_logs += 1;
            }
            if resolved {
                assert!(!kept, "seed {seed}: a replayed log was kept");
                assert_eq!(
                    replayed(&data),
                    (0..seen).collect::<Vec<_>>(),
                    "seed {seed}: replay skipped a record or took one out of order"
                );
            }

            // The run goes on with one more record.
            put(&wal, id, TOTAL);
            remove_for(&dir_str);
            drop(wal);
            Wal::recover(&path, |_| Some(data.clone())).unwrap();
            // A kept log still holds what it held; a discarded one, with
            // nothing applied, lost its records as a torn log always did.
            let mut expect: Vec<u32> = if resolved || kept { (0..seen).collect() } else { Vec::new() };
            expect.push(TOTAL);
            assert_eq!(
                replayed(&data),
                expect,
                "seed {seed}: a record past the ones recovery read came back"
            );
        }
        assert!(kept_logs > 0 && discarded_logs > 0, "kept {kept_logs}, discarded {discarded_logs}");
        assert!(partial > 0, "no image kept some unsynced records and lost others");
    }
}

/// A record that fails its checks with whole records after it is damage, and
/// recovery refuses it; at the end of the log it is a torn tail and is
/// dropped, as always. `--wal-truncate-damaged` replays up to the damage.
#[cfg(test)]
mod mid_log_damage_tests {
    use super::*;

    const CHUNK: u64 = 64 * 1024;
    /// One `log_and_commit` of four bytes: a record and its marker.
    const FRAME: u64 = (2 * HEADER_LEN + 4) as u64;

    /// A log of `n` committed frames in `dir`, padded, and its data file.
    fn log_of(dir: &Path, n: u32) -> (PathBuf, PathBuf, u64) {
        let path = dir.join(DEFAULT_WAL_NAME);
        let data = dir.join("t.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("t.db");
        let wal = Wal::open(&path).unwrap();
        wal.set_prealloc(CHUNK);
        for i in 0..n {
            wal.log_and_commit(id, 4 * i as u64, &(i + 1).to_le_bytes()).unwrap();
        }
        drop(wal);
        (path, data, id)
    }

    /// Frame `i`'s four payload bytes overwritten with 0xFF: damage, as a
    /// flipped sector or a foreign write leaves it, never zeros.
    fn damage_frame(path: &Path, i: u32) {
        use crate::core::pos_io::FileExt;
        let file = File::options().write(true).open(path).unwrap();
        file.write_all_at(&[0xFF; 4], i as u64 * FRAME + HEADER_LEN as u64).unwrap();
    }

    fn replayed(data: &Path) -> Vec<u32> {
        std::fs::read(data)
            .unwrap()
            .chunks(4)
            .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
            .collect()
    }

    fn truncating<T>(f: impl FnOnce() -> T) -> T {
        test_hooks::TRUNCATE_DAMAGED.with(|t| t.set(true));
        let out = f();
        test_hooks::TRUNCATE_DAMAGED.with(|t| t.set(false));
        out
    }

    #[test]
    fn damage_followed_by_whole_records_refuses_and_says_what_follows() {
        let dir = tempfile::tempdir().unwrap();
        let (path, data, _) = log_of(dir.path(), 5);
        damage_frame(&path, 1);
        let before = std::fs::read(&path).unwrap();

        let e = Wal::recover(&path, |_| Some(data.clone())).expect_err("a damaged log replayed");
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        let msg = e.to_string();
        for want in [
            path.display().to_string(),
            format!("damaged at byte {FRAME}"),
            // The damaged frame's own marker and the three frames after it.
            "7 whole records".to_string(),
            "4 committed transactions".to_string(),
            "--wal-truncate-damaged".to_string(),
            "backup".to_string(),
        ] {
            assert!(msg.contains(&want), "{want:?} missing from: {msg}");
        }
        assert!(replayed(&data).is_empty(), "records were replayed before the refusal");
        assert_eq!(std::fs::read(&path).unwrap(), before, "the refused log was changed");

        // And a start refuses with it: the log is kept for a restore.
        let e = open_and_recover(&dir.path().to_string_lossy()).err().expect("the start went on");
        assert!(e.to_string().contains("damaged at byte"), "{e}");
        remove_for(&dir.path().to_string_lossy());
        assert_eq!(std::fs::read(&path).unwrap(), before, "a refused start changed the log");
    }

    #[test]
    fn the_flag_replays_up_to_the_damage_and_drops_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_string_lossy().to_string();
        let (path, data, id) = log_of(dir.path(), 5);
        damage_frame(&path, 2);

        let (wal, stats) = truncating(|| open_and_recover(&dir_str)).expect("the flag did not start it");
        assert_eq!(replayed(&data), vec![1, 2], "not exactly the records before the damage");
        let dropped = stats.dropped_after_damage.expect("what was dropped is not reported");
        assert_eq!((dropped.at, dropped.resumes_at), (2 * FRAME, 2 * FRAME + HEADER_LEN as u64 + 4));
        assert_eq!((dropped.records_after, dropped.committed_after), (5, 3));
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0, "the damaged log was kept");

        // It goes on from there, and the next start is an ordinary one.
        wal.log_and_commit(id, 0, &9u32.to_le_bytes()).unwrap();
        remove_for(&dir_str);
        drop(wal);
        let (_, stats) = open_and_recover(&dir_str).expect("the next start refused");
        assert_eq!(stats.dropped_after_damage, None);
        assert_eq!(replayed(&data)[0], 9);
        remove_for(&dir_str);
    }

    #[test]
    fn a_damaged_last_record_is_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (path, data, _) = log_of(dir.path(), 3);
        // The last frame's record; its marker after it then commits nothing
        // that replay could trust, and nothing whole follows but the marker.
        // Damaged in the marker itself: nothing whole follows at all.
        use crate::core::pos_io::FileExt;
        let file = File::options().write(true).open(&path).unwrap();
        file.write_all_at(&[0xFF; 4], 3 * FRAME - 8).unwrap();
        drop(file);

        let stats = Wal::recover(&path, |_| Some(data.clone())).expect("a torn tail refused");
        assert_eq!(stats.dropped_after_damage, None);
        assert_eq!(stats.valid_bytes, 3 * FRAME - HEADER_LEN as u64);
        assert_eq!(replayed(&data), vec![1, 2], "the frames before the tail");
        assert!(stats.truncated_tail > 0);
    }

    #[test]
    fn a_torn_tail_of_garbage_recovers_silently() {
        let dir = tempfile::tempdir().unwrap();
        let (path, data, _) = log_of(dir.path(), 3);
        // Half a record's header and some bytes: a write the crash cut.
        use crate::core::pos_io::FileExt;
        let file = File::options().write(true).open(&path).unwrap();
        let mut torn = RECORD_MAGIC.to_le_bytes().to_vec();
        torn.extend_from_slice(&[FORMAT_VERSION, 0, 0, 0, 7, 7, 7]);
        file.write_all_at(&torn, 3 * FRAME).unwrap();
        drop(file);

        let stats = Wal::recover(&path, |_| Some(data.clone())).expect("a torn tail refused");
        assert_eq!(stats.dropped_after_damage, None);
        assert_eq!(replayed(&data), vec![1, 2, 3]);
        assert!(stats.truncated_tail > 0);
    }

    /// A power cut that dropped the page under a record and kept one after
    /// it: the gap reads as the zeros it was at the last sync. That is a
    /// crash, however much is whole past it.
    #[test]
    fn a_dropped_page_with_records_past_it_is_still_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DEFAULT_WAL_NAME);
        let data = dir.path().join("t.db");
        std::fs::write(&data, b"").unwrap();
        let id = file_id_for_name("t.db");
        let wal = Wal::open(&path).unwrap();
        wal.set_prealloc(CHUNK);
        // Records over 4 KiB, so frames span pages.
        for i in 0..6u32 {
            wal.log_and_commit(id, 8192 * i as u64, &vec![i as u8 + 1; 6000]).unwrap();
        }
        drop(wal);
        // The second 4 KiB page back to zeros: frame 0's tail, and so its
        // record fails, with frames 1.. whole after it.
        use crate::core::pos_io::FileExt;
        let file = File::options().write(true).open(&path).unwrap();
        file.write_all_at(&[0u8; 4096], 4096).unwrap();
        drop(file);

        let stats = Wal::recover(&path, |_| Some(data.clone())).expect("a crash image refused");
        assert_eq!(stats.dropped_after_damage, None);
        assert_eq!(stats.valid_bytes, 0);
    }
}
