//! The transaction outcomes of a database in each of its backup locations.
//!
//! A backup location has every byte of the tables. Which of its rows count is
//! said by `db_transactions.status`, so a copy without that file opens with
//! its rows hidden, and one whose file runs ahead of its rows shows rows that
//! are not there. The outcomes are copied so that neither can be:
//!
//! - **Never ahead of the bytes.** A transaction's writes reach the location's
//!   log before its commit returns, and only then is it recorded committed in
//!   memory, which is what is copied here ([`super::status::StatusLog`]). The
//!   outcome goes to the *same log*, after them. A crash keeps a prefix of a
//!   log, so an outcome that survives has its rows.
//! - **Never behind what relies on them.** A vacuum gives up an old version
//!   once the transaction that replaced it is seen as over. The outcome is in
//!   the location's log before the transaction leaves the running set, so
//!   before any such write.
//! - **Not in the file before the log is durable**, as in the primary: the
//!   kernel may write a page of the file at any time. The bytes wait in a
//!   [`LateFile`] until the log has synced, and a checkpoint of the log, which
//!   drops the records, writes them first.
//!
//! No sync is added to a commit: the location's log is synced with the next
//! statement's or the log writer's round, so the copy can miss the last
//! transactions, whole, after a power cut.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::core::database::copy_check;
use crate::core::pos_io::FileExt;
use crate::core::wal::{LateFile, Wal};

const CHUNK: usize = 1 << 20;

/// The status file in one backup location.
pub(super) struct OutcomeCopy {
    dir: PathBuf,
    path: PathBuf,
    file_id: u64,
    /// With the bytes logged and not yet in it.
    file: Arc<LateFile>,
    /// The log `file` is written through.
    log: Option<Arc<Wal>>,
    /// A write failed: nothing more is copied, since what follows would be
    /// read without it. The next start copies the file whole.
    failed: bool,
}

/// The outcomes two bytes of the file disagree on that decide what is read:
/// committed or prepared in one and not in the other. In progress and aborted
/// read alike once the process that wrote them is gone.
fn decides_otherwise(a: u8, b: u8) -> bool {
    let codes = |x: u8| (x & !(x >> 1) & 0x55, x & (x >> 1) & 0x55);
    codes(a) != codes(b)
}

/// Fills `buffer` from byte `at` of `file`, which ends at `end`: past that
/// nothing is recorded, which reads as zeros.
fn read_recorded(file: &File, end: u64, at: u64, buffer: &mut [u8]) -> io::Result<()> {
    let there = end.saturating_sub(at).min(buffer.len() as u64) as usize;
    file.read_exact_at(&mut buffer[..there], at)?;
    buffer[there..].fill(0);
    Ok(())
}

/// Whether the copy in `dir` of the status file `source` says the same of
/// every transaction that decides what is read. Asked before either is
/// written. Not so when the original was written to without the copy (by a
/// version that does not keep one, or with the location taken out of the pool
/// by hand), or when a power cut took the last commits of one of them: writes
/// in place can then be in one and not in the other, at equal lengths.
#[cfg_attr(not(feature = "storage_pools"), allow(dead_code))]
pub(crate) fn decides_alike(source: &Path, dir: &Path) -> io::Result<bool> {
    let Some(name) = source.file_name() else { return Ok(false) };
    let (from, copy) = match (File::open(source), File::open(dir.join(name))) {
        (Ok(from), Ok(copy)) => (from, copy),
        (Err(e), _) | (_, Err(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        (Err(e), _) | (_, Err(e)) => return Err(e),
    };
    let (len, own) = (from.metadata()?.len(), copy.metadata()?.len());
    let (mut theirs, mut ours) = (vec![0u8; CHUNK], vec![0u8; CHUNK]);
    let mut at = 0u64;
    while at < len.max(own) {
        read_recorded(&from, len, at, &mut theirs)?;
        read_recorded(&copy, own, at, &mut ours)?;
        if theirs != ours && theirs.iter().zip(&ours).any(|(a, b)| decides_otherwise(*a, *b)) {
            return Ok(false);
        }
        at += CHUNK as u64;
    }
    Ok(true)
}

impl OutcomeCopy {
    /// The copy in `dir` of the status file `source`, which nothing writes
    /// now, made the same as it. Whatever transactions the copy lacks, their
    /// rows may be missing there too until the tables have been opened, so it
    /// is marked incomplete first.
    pub(super) fn open(dir: &Path, source: &Path) -> io::Result<OutcomeCopy> {
        let name = source.file_name().ok_or_else(|| io::Error::other("the status file has no name"))?;
        let path = dir.join(name);
        let file_id = crate::core::wal::file_id_for_name(&name.to_string_lossy());
        let log = crate::core::wal::wal_for(&dir.to_string_lossy());

        // A summary of another state of the file: rebuilt from it when needed.
        let mut summary = path.clone().into_os_string();
        summary.push(".settled");
        match std::fs::remove_file(&summary) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }

        if !path.exists() {
            copy_check::catching_up(dir)?;
            // Whole or not at all: half of it would hide the other half's rows.
            let mut temp = path.clone().into_os_string();
            temp.push(".partial");
            let temp = PathBuf::from(temp);
            std::fs::copy(source, &temp)?;
            if let Some(log) = &log {
                log.forget_files(&[file_id])?;
            }
            crate::core::sync_path::replace_durably("mvcc.status", &temp, &path)?;
        }
        if let Some(log) = &log {
            log.register_file(file_id, &path)?;
        }
        let file = LateFile::new(File::options().read(true).write(true).open(&path)?);
        if let Some(log) = &log {
            log.land_file_before_checkpoints(&file);
        }
        let mut copy = OutcomeCopy { dir: dir.to_path_buf(), path, file_id, file, log, failed: false };
        copy.follow(source)?;
        Ok(copy)
    }

    /// Writes what `source` has otherwise, a megabyte at a time.
    fn follow(&mut self, source: &Path) -> io::Result<()> {
        let from = File::open(source)?;
        let (len, own) = (from.metadata()?.len(), self.file.file().metadata()?.len());
        let (mut theirs, mut ours) = (vec![0u8; CHUNK], vec![0u8; CHUNK]);
        let mut at = 0u64;
        while at < len.max(own) {
            let take = (len.max(own) - at).min(CHUNK as u64) as usize;
            read_recorded(&from, len, at, &mut theirs[..take])?;
            read_recorded(self.file.file(), own, at, &mut ours[..take])?;
            if theirs[..take] != ours[..take] {
                if theirs[..take].iter().zip(&ours[..take]).any(|(a, b)| decides_otherwise(*a, *b)) {
                    copy_check::catching_up(&self.dir)?;
                }
                self.write(at, theirs[..take].to_vec())?;
            }
            at += take as u64;
        }
        self.sync()
    }

    /// Records `bytes`, the outcomes from byte `at` of the file.
    pub(super) fn record(&mut self, at: u64, bytes: &[u8]) {
        if self.failed {
            return;
        }
        if let Err(e) = self.write(at, bytes.to_vec()) {
            self.fail(e);
        }
    }

    fn write(&mut self, at: u64, bytes: Vec<u8>) -> io::Result<()> {
        // Asked each time, as the tables' files do: a location taken out of
        // the pool loses its log.
        let log = crate::core::wal::wal_for(&self.dir.to_string_lossy());
        let same = match (&log, &self.log) {
            (Some(now), Some(before)) => Arc::ptr_eq(now, before),
            (None, None) => true,
            _ => false,
        };
        if !same {
            self.file.land(u64::MAX)?;
            self.file.file().sync_data()?;
            if let Some(log) = &log {
                log.register_file(self.file_id, &self.path)?;
                // The other log keeps the one it knows: sequences are a log's own.
                self.file = LateFile::new(self.file.file().try_clone()?);
                log.land_file_before_checkpoints(&self.file);
            }
            self.log = log;
        }
        match &self.log {
            Some(log) => self.file.log(log, self.file_id, at, bytes)?,
            // The rows were synced as they were written, so this may follow.
            None => {
                self.file.file().write_all_at(&bytes, at)?;
                let _synced = crate::core::sync_audit::note("mvcc.status", &self.path);
                self.file.file().sync_data()?;
            }
        }
        Ok(())
    }

    /// Copies what the log has made durable into the file.
    pub(super) fn apply(&mut self) {
        if self.failed {
            return;
        }
        if let Err(e) = self.apply_durable() {
            self.fail(e);
        }
    }

    fn apply_durable(&self) -> io::Result<()> {
        match &self.log {
            Some(log) => self.file.land(log.durable_through()),
            None => Ok(()),
        }
    }

    /// Everything recorded so far, durable and in the file.
    fn sync(&mut self) -> io::Result<()> {
        if let Some(log) = &self.log {
            log.sync_pending()?;
        }
        self.apply_durable()
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// The log to sync for what is staged.
    pub(super) fn log(&self) -> Option<Arc<Wal>> {
        (!self.failed && !self.file.is_landed()).then(|| self.log.clone()).flatten()
    }

    fn fail(&mut self, e: io::Error) {
        self.failed = true;
        self.file.forget();
        log::error!(
            "the outcomes of transactions could not be copied to {}: {e}. The backup copy there is incomplete until \
             the next start",
            self.path.display()
        );
        copy_check::failed(&self.dir, "the outcomes of transactions could not be written to it");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_commit_or_a_prepared_one_decides() {
        // Slots, low to high: in progress 00, committed 01, aborted 10, prepared 11.
        assert!(!decides_otherwise(0b00_00_00_00, 0b10_00_10_00));
        assert!(!decides_otherwise(0b01_10_01_00, 0b01_00_01_10));
        for (a, b) in [(0b01, 0b00), (0b01, 0b10), (0b11, 0b00), (0b11, 0b01), (0b0100_0000, 0b1000_0000)] {
            assert!(decides_otherwise(a, b) && decides_otherwise(b, a), "{a:b} {b:b}");
        }
    }

    fn bytes(path: &Path) -> Vec<u8> {
        std::fs::read(path).unwrap()
    }

    /// Without a log every record is written and synced at once.
    #[test]
    fn a_copy_follows_the_file_it_is_made_from() {
        let (root, backup) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let source = root.path().join("db_transactions.status");
        let at = backup.path().join("db_transactions.status");
        std::fs::write(&source, vec![0x55u8; CHUNK + 10]).unwrap();
        std::fs::write(backup.path().join("db_transactions.status.settled"), b"of another state").unwrap();

        let mut copy = OutcomeCopy::open(backup.path(), &source).unwrap();
        assert_eq!(bytes(&at), bytes(&source));
        assert!(!backup.path().join("db_transactions.status.settled").exists());
        copy.record(3, &[0xAA, 0xAA]);
        copy.apply();
        assert_eq!(&bytes(&at)[..6], &[0x55, 0x55, 0x55, 0xAA, 0xAA, 0x55]);
        assert!(!decides_alike(&source, backup.path()).unwrap(), "a commit only one has was not seen");
        drop(copy);

        // Longer than its source, and different: the source's again.
        std::fs::write(&at, vec![0xAAu8; 2 * CHUNK]).unwrap();
        drop(OutcomeCopy::open(backup.path(), &source).unwrap());
        let now = bytes(&at);
        assert_eq!(now[..CHUNK + 10], bytes(&source)[..]);
        assert!(now[CHUNK + 10..].iter().all(|b| *b == 0));
        assert!(decides_alike(&source, backup.path()).unwrap());
        std::fs::remove_file(&at).unwrap();
        assert!(!decides_alike(&source, backup.path()).unwrap());
    }

    /// The bytes wait for the log, and are replayed from it.
    #[test]
    fn an_outcome_is_in_the_file_only_once_the_log_has_it() {
        let (root, backup) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let source = root.path().join("db_transactions.status");
        let at = backup.path().join("db_transactions.status");
        std::fs::write(&source, vec![0u8; 64]).unwrap();
        let dir = backup.path().to_string_lossy().into_owned();
        let (wal, _) = crate::core::wal::open_and_recover(&dir).unwrap();
        crate::core::wal::install_for(&dir, wal.clone());

        let mut copy = OutcomeCopy::open(backup.path(), &source).unwrap();
        copy.record(5, &[0x55]);
        copy.apply();
        assert_eq!(bytes(&at)[5], 0, "an outcome reached the file ahead of the log");
        wal.sync_pending().unwrap();
        copy.apply();
        assert_eq!(bytes(&at)[5], 0x55);

        // Never applied, as when the process dies here.
        copy.record(6, &[0x55]);
        drop(copy);
        crate::core::wal::remove_for(&dir);
        drop(wal);
        crate::core::wal::open_and_recover(&dir).unwrap();
        assert_eq!(bytes(&at)[5..7], [0x55, 0x55]);
    }

    /// A checkpoint of the location's log drops the records of outcomes, so
    /// it puts them in the file itself: it lost the last commits of a server
    /// stopped before the log writer's next round, whose rows a vacuum of the
    /// copy then deleted.
    #[test]
    fn a_checkpoint_keeps_the_outcomes_it_drops_the_records_of() {
        let (root, backup) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let source = root.path().join("db_transactions.status");
        let at = backup.path().join("db_transactions.status");
        std::fs::write(&source, vec![0u8; 64]).unwrap();
        let dir = backup.path().to_string_lossy().into_owned();
        let (wal, _) = crate::core::wal::open_and_recover(&dir).unwrap();
        crate::core::wal::install_for(&dir, wal.clone());

        let mut copy = OutcomeCopy::open(backup.path(), &source).unwrap();
        copy.record(5, &[0x55]);
        assert_eq!(bytes(&at)[5], 0);
        assert!(wal.checkpoint().unwrap());
        assert_eq!(wal.bytes_since_checkpoint(), 0, "the log was not cut, so this proves nothing");
        assert_eq!(bytes(&at)[5], 0x55, "a checkpoint dropped an outcome");

        // A database closed since has nobody else to write them.
        copy.record(6, &[0x55]);
        drop(copy);
        assert!(wal.checkpoint().unwrap());
        assert_eq!(bytes(&at)[5..7], [0x55, 0x55]);
        crate::core::wal::remove_for(&dir);
        drop(wal);
        crate::core::wal::open_and_recover(&dir).unwrap();
        assert_eq!(bytes(&at)[5..7], [0x55, 0x55]);
    }

    /// The same with commits and checkpoints at once: every outcome recorded
    /// is in the file or in the log, whichever way they fall.
    #[test]
    fn checkpoints_at_once_with_commits_lose_no_outcome() {
        let (root, backup) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let source = root.path().join("db_transactions.status");
        std::fs::write(&source, vec![0u8; 4096]).unwrap();
        let dir = backup.path().to_string_lossy().into_owned();
        let (wal, _) = crate::core::wal::open_and_recover(&dir).unwrap();
        crate::core::wal::install_for(&dir, wal.clone());

        let mut copy = OutcomeCopy::open(backup.path(), &source).unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        let cut = std::thread::scope(|scope| {
            let checkpoints = scope.spawn(|| {
                let mut cut = 0;
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    cut += u32::from(wal.checkpoint().unwrap());
                }
                cut
            });
            for i in 0..2000u64 {
                copy.record(i, &[0x55]);
                if i % 7 == 0 {
                    copy.apply();
                }
            }
            done.store(true, std::sync::atomic::Ordering::Release);
            checkpoints.join().unwrap()
        });
        assert!(cut > 0);
        // The process dies here: what is staged is gone.
        copy.file.forget();
        drop(copy);
        crate::core::wal::remove_for(&dir);
        drop(wal);
        crate::core::wal::open_and_recover(&dir).unwrap();
        let now = bytes(&backup.path().join("db_transactions.status"));
        assert_eq!(now[..2000].iter().position(|b| *b != 0x55), None, "an outcome is in neither the file nor the log");
    }

    /// Through the status log: what a copy opens with is what the original
    /// would, outcomes from before the copy began, a commit taken back and the
    /// mark of the ids included.
    #[test]
    fn a_copy_opens_with_the_originals_outcomes() {
        use crate::core::mvcc::status::{IdReservation, StatusLog, read_reservation};
        use crate::core::mvcc::transaction::TxOutcome;

        let (root, backup) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let dirs: Vec<String> = [&root, &backup].map(|d| d.path().to_string_lossy().into_owned()).into();
        let source = root.path().join("db_transactions.status");
        {
            let status = StatusLog::open(&source).unwrap();
            status.record(10, TxOutcome::Committed);
            status.flush().unwrap();
        }
        for dir in &dirs {
            let (wal, _) = crate::core::wal::open_and_recover(dir).unwrap();
            crate::core::wal::install_for(dir, wal);
        }
        let status = StatusLog::open(&source).unwrap();
        status.attach_wal(crate::core::wal::wal_for(&dirs[0]).unwrap()).unwrap();
        status.copy_to(&dirs[1..]);
        let mut ids = IdReservation::open_for(&status);
        ids.cover(5000, None).unwrap();

        status.record(11, TxOutcome::Committed);
        status.record(5000, TxOutcome::Committed);
        status.record(12, TxOutcome::Aborted);
        status.copy_outcomes();
        // The commit that could not be made durable is taken back.
        status.record(11, TxOutcome::Aborted);
        status.flush_deferred().unwrap();
        for dir in &dirs {
            crate::core::wal::wal_for(dir).unwrap().sync_pending().unwrap();
        }
        // The process dies with nothing applied: the logs have it all.
        drop(status);
        for dir in &dirs {
            crate::core::wal::remove_for(dir);
            crate::core::wal::open_and_recover(dir).unwrap();
        }
        let copied = backup.path().join("db_transactions.status");
        for path in [&source, &copied] {
            let status = StatusLog::open(path).unwrap();
            let of = [10, 11, 12, 13, 5000].map(|tx| status.outcome(tx));
            use TxOutcome::*;
            // 13 has no outcome recorded (nor is it prepared, which has a
            // mark of its own): cut off by the crash, it is over once its
            // ids are settled.
            assert!(status.settled_below() > 13, "{}", path.display());
            assert_eq!(of[..4], [Committed, Aborted, Aborted, Aborted], "{}", path.display());
            assert_eq!(of[4], Committed, "{}", path.display());
            assert!(read_reservation(path).is_some_and(|mark| mark > 5000), "{}", path.display());
        }
    }
}
