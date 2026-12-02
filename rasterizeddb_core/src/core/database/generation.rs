//! A database directory's generation: which run of its log its files belong
//! to.
//!
//! # Why
//!
//! Replay is only right over files the log describes. A few operations
//! change a database's files without a record a replay could apply:
//! a branch swapped into the name (`RESET`/`PROMOTE BRANCH`), a directory
//! adopted as a database (`CREATE BRANCH`, a standby's promotion), an
//! import's unlogged load, a table moved off this log (`STORAGE MOVE`), and a
//! database dropped and created again under its name. A point-in-time
//! restore or a standby replaying across one of them came back wrong, or
//! without a table, and said nothing.
//!
//! Each such change starts a new generation: a fresh id in the directory's
//! [`GENERATION_FILE`] and a fence record in its log
//! ([`crate::core::wal::Wal::log_fence`]) saying where it starts and of which
//! kind. A replay then knows which records belong to the files it is
//! replaying onto ([`crate::core::wal::plan_generations`]): a `Created`
//! generation started empty and is crossed by emptying the directory; a
//! `Replaced` one is crossed only by a snapshot taken after it, which the
//! backup service takes promptly when it sees one.
//!
//! # Order
//!
//! The fence is logged before the file is written. A crash between them
//! leaves the old id on disk with a fence past it: a restore of a snapshot
//! carrying the old id then stops at that fence and refuses, rather than
//! replay records of the old files over new ones. The other order could
//! leave a copy claiming the new generation with no fence of it in the log,
//! which a replay would take as everything being its own.

use std::io::{self, Write};
use std::path::Path;

use crate::core::wal::{FenceKind, Wal};

/// In every database directory: the current generation's id.
pub const GENERATION_FILE: &str = "db_generation";

/// The file every database directory holds once it has been opened.
const DATABASE_MARKER_FILE: &str = "db_data_schema.db";

/// The generation `dir` holds, or `None` for a directory from before
/// generations (or none at all).
pub fn read(dir: &Path) -> Option<String> {
    let text = std::fs::read_to_string(dir.join(GENERATION_FILE)).ok()?;
    let id = text.trim();
    (!id.is_empty() && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_alphanumeric())).then(|| id.to_string())
}

/// Removes `dir`'s generation, so its next open starts a `Replaced` one: for a
/// directory about to be served under a name whose log did not write it.
pub fn forget(dir: &Path) {
    match std::fs::remove_file(dir.join(GENERATION_FILE)) {
        Ok(()) => {
            crate::core::sync_path::report_failed_sync("the directory entry", dir, crate::core::wal::sync_parent_dir(&dir.join(GENERATION_FILE)));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => log::warn!("could not remove the generation of {}: {e}", dir.display()),
    }
}

/// Whether `dir` is being made a database now rather than reopened: read
/// before its open creates anything.
pub fn is_fresh(dir: &Path) -> bool {
    !dir.join(DATABASE_MARKER_FILE).exists()
}

/// At open, once `wal` is installed and before anything is written through
/// it: a directory with no generation gets one. `Created` for a database
/// being made, whose every byte the log will carry; `Replaced` for files that
/// are already there and that no record in this log wrote.
pub fn ensure(dir: &Path, wal: &Wal, fresh: bool) -> io::Result<()> {
    if read(dir).is_some() {
        return Ok(());
    }
    let id = fresh_id();
    let kind = if fresh { FenceKind::Created } else { FenceKind::Replaced };
    wal.log_fence(kind, &id)?;
    write(dir, &id)?;
    log::info!("{}: generation {id} ({})", dir.display(), kind.as_str());
    Ok(())
}

/// A change to `dir`'s files that its log does not describe has just been
/// made: starts a `Replaced` generation. The caller holds what keeps a
/// snapshot's copy from running meanwhile (the relocation gate), so a
/// snapshot holds the files of one generation or the other, never both.
///
/// Without a log there is nothing to fence, and no archive to mislead.
pub fn bump(dir: &Path, why: &str) -> io::Result<()> {
    let Some(wal) = crate::core::wal::wal_for(&dir.to_string_lossy()) else {
        return Ok(());
    };
    let id = fresh_id();
    wal.log_fence(FenceKind::Replaced, &id)?;
    write(dir, &id)?;
    log::info!(
        "{}: generation {id} after {why}; the log before it does not describe the files, so a \
         restore or a standby past this point starts from a snapshot taken after it",
        dir.display()
    );
    Ok(())
}

/// [`bump`] with the relocation gate taken here, for a caller that does not
/// already hold it.
pub async fn bump_gated(dir: &Path, why: &str) -> io::Result<()> {
    #[cfg(feature = "s3_backup")]
    let _gate = crate::core::backup::relocation_permit().await;
    bump(dir, why)
}

fn write(dir: &Path, id: &str) -> io::Result<()> {
    let path = dir.join(GENERATION_FILE);
    let temp = dir.join(format!("{GENERATION_FILE}.partial"));
    {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(id.as_bytes())?;
        file.sync_all()?;
    }
    std::fs::rename(&temp, &path)?;
    crate::core::wal::sync_parent_dir(&path)
}

fn fresh_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("{:016x}{:016x}", nanos, fastrand::u64(..))
}
