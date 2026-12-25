//! A file that exists in more than one directory at once.
//!
//! Wraps one primary [`LocalStorageProvider`] and any number of backup ones.
//! Reads are served by the primary alone; every write is applied to all of
//! them. That is the whole of "primary + backup": the pool decides which
//! directories are backups, and this makes a table's files land in each of
//! them without anything above the storage layer knowing.
//!
//! # What this is and is not
//!
//! It is a **warm copy**, not a synchronous replica. The primary's write is the
//! one whose durability a commit waits on; a backup's is issued at the same
//! time and flushed by its own directory's log. A crash can therefore leave a
//! backup a few records behind — the window is one group commit — and the copy
//! is repaired at the next open, not continuously.
//!
//! It is also not a replacement for [`crate::replication`], which ships
//! transactions to another *process* and survives this machine. A backup
//! location survives the primary disk, and that is a different failure.
//!
//! # Why offsets stay in step
//!
//! Every provider here receives the same operations in the same order and each
//! file starts empty, so a given record lands at the same offset in all of
//! them. Row pointers, which record absolute offsets, are therefore valid
//! against any copy — which is what makes a backup directory directly usable
//! as a database rather than only as an archive.
//!
//! The order is kept by one lock per file ([`copy_lock`]), held over a write to
//! the primary and the same write to every backup. Through 1.2.9 there was
//! none: each append is ordered within its own file only, so two at once could
//! land A, B in the primary and B, A in a backup, whose pointers then named
//! another row's bytes, at equal lengths.
//!
//! What else can break it is a crash or a failed write, and that is checked
//! rather than assumed: when a file is opened, a backup with another length or
//! a [`BehindMark`] is rebuilt, and so is one that was never compared with its
//! primary byte for byte ([`compared`]) and turns out to differ.

use std::collections::HashMap;
use std::io::{self, SeekFrom, Write};
use std::path::{Path, PathBuf};

use log::{debug, error, info};
use rclite::Arc;

use super::super::database::copy_check;
use super::super::storage_providers::file_sync::{InPlace, Landed, LocalStorageProvider};
use super::super::storage_providers::traits::{BorrowedBytes, IOResult, StorageIO};

/// How much is copied at a time when a backup is rebuilt. A table is not
/// bounded by memory and neither should its resync be.
const RESYNC_CHUNK: usize = 1 << 20;

#[derive(Clone)]
pub struct MirrorStorageProvider {
    /// Held by value, not behind an `Arc`: `swap_temp` needs `&mut` on the
    /// temporary's primary, and it is the same shape the plain file provider
    /// already has.
    primary: std::sync::Arc<LocalStorageProvider>,
    /// Never empty: a mirror with no backups is just its primary, and the pool
    /// builds a plain `File` provider in that case. Shared rather than cloned,
    /// because cloning a provider re-maps its file and a mirror would otherwise
    /// pay that once per backup on every clone.
    backups: Arc<Vec<LocalStorageProvider>>,
    /// The backups' files as open, for whoever would replace one.
    _open: std::sync::Arc<OpenCopies>,
}

impl std::fmt::Debug for MirrorStorageProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MirrorStorageProvider")
            .field("primary", &self.primary.get_name())
            .field("backups", &self.backups.len())
            .finish()
    }
}

impl MirrorStorageProvider {
    /// Opens `name` in `primary_location` and in every one of `backup_locations`,
    /// bringing any backup that has fallen behind back into step.
    pub async fn attach(primary_location: &str, backup_locations: &[String], name: &str) -> Self {
        let primary = LocalStorageProvider::new(primary_location, Some(name)).await;
        Self::over(primary, backup_locations, name).await
    }

    async fn over(primary: LocalStorageProvider, locations: &[String], name: &str) -> Self {
        let mut backups = Vec::with_capacity(locations.len());
        let mut open = OpenCopies(Vec::with_capacity(locations.len()));
        {
            // No write to the file through another instance meanwhile: the two
            // are read for a comparison, or one is copied from the other.
            let _copying = copy_lock(&primary).await;
            for location in locations {
                backups.push(open_backup(&primary, location, name).await);
                open.add(Path::new(location).join(name));
            }
        }
        Self {
            primary: std::sync::Arc::new(primary),
            backups: Arc::new(backups),
            _open: std::sync::Arc::new(open),
        }
    }

    fn backup_locations(&self) -> Vec<String> {
        self.backups.iter().filter_map(|b| b.get_location()).collect()
    }

    /// The provider every read goes to.
    pub fn primary(&self) -> &LocalStorageProvider {
        &self.primary
    }

    pub fn backup_count(&self) -> usize {
        self.backups.len()
    }

    /// Rewrites every backup from the primary.
    ///
    /// Called after an operation that replaces the primary's contents wholesale
    /// rather than appending to them — compaction, which swaps a rebuilt file
    /// in underneath. Copying the difference is not an option there: nothing
    /// about the new file's bytes relates to the old one's.
    ///
    /// Under the copy lock and `marks`, both from before the primary changed.
    async fn rebuild_backups(&self, marks: Vec<BehindMark>) {
        let mut rebuilt = true;
        for backup in self.backups.iter() {
            rebuilt &= rebuild_in_place(&self.primary, backup).await;
        }
        for mark in marks {
            mark.release(rebuilt);
        }
    }

    /// The file's [`copy_lock`], for a write to it and to its backups. A
    /// scratch file has none and takes none.
    async fn copying(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        if self.backups.is_empty() {
            return None;
        }
        Some(copy_lock(&self.primary).await)
    }

    /// Appends to every backup what the primary's append of `buffer` left at
    /// `offset`, under the lock that append was made under: the bytes, zeros
    /// for a record its log refused, or nothing. A copy left as long as it was
    /// where the primary grew would take every later append in another place.
    ///
    /// Into the backup's own data file and under its own log, whatever the
    /// caller asked of the primary. The deferred path stages into a per-file
    /// temp buffer that its own background task lands later — so a backup would
    /// hold bytes in a `.tmp` that the primary already has in its data file, and
    /// the two directories would only agree once that task happened to run. A
    /// backup directory has to be openable as a database at any moment, which
    /// means its *files* have to be current, not its staging area. The cost is
    /// bounded: the `fsync` is deferred too, and `sync_durable` walks every pool
    /// directory before a statement reports success.
    async fn append_to_backups(&self, landed: Landed, buffer: &[u8], offset: u64) {
        let zeros;
        let buffer = match landed {
            Landed::Written => buffer,
            Landed::Zeros => {
                zeros = vec![0u8; buffer.len()];
                &zeros[..]
            }
            // A copy that took it could end up as long as the primary, with
            // other bytes.
            Landed::Nothing => return,
            Landed::InDoubt => {
                for backup in self.backups.iter() {
                    fell_behind(backup, &self.primary.get_name(), "an append to the primary failed part-way");
                }
                return;
            }
        };
        for backup in self.backups.iter() {
            let (at, token) = backup.append_data_txn(backup.begin_txn(), buffer).await;
            let why = match backup.commit_durable(token).await {
                Ok(()) if at == offset => continue,
                Ok(()) => format!("it took bytes at {at} that the primary took at {offset}"),
                Err(e) => format!("an append to it failed: {e}"),
            };
            fell_behind(backup, &self.primary.get_name(), &why);
        }
    }

    /// Does to every backup what a write in place the primary made at once
    /// did to it, under the copy lock that write was made under: the bytes
    /// written, nothing when the primary is as it was, and a mark when it
    /// cannot be told what the primary holds, or `position` where.
    ///
    /// Through 1.2.9 the backups took the bytes whatever the primary did: one
    /// that refused them, or put its old ones back, had copies of the same
    /// length with other bytes, and no mark.
    async fn write_to_backups(&self, landed: InPlace, position: Option<u64>, buffer: &[u8]) {
        let name = self.primary.get_name();
        for backup in self.backups.iter() {
            match (landed, position) {
                (InPlace::Written, Some(position)) => write_backup_or_mark(backup, &name, position, buffer).await,
                (InPlace::Written, None) => fell_behind(backup, &name, "a write to the primary could not be followed"),
                (InPlace::InDoubt, _) => fell_behind(backup, &name, "a write to the primary failed part-way"),
                // Held bytes are copied by the commit.
                (InPlace::Refused | InPlace::Held, _) => {}
            }
        }
    }
}

/// Opens the copy of `primary` (called `name`) in `location`, the same as it.
/// Under the file's copy lock.
///
/// Rebuilt when a crash or a failed write left it behind (a [`BehindMark`], or
/// another length), and when it was never compared and turns out to differ.
/// Otherwise its length is all that is looked at: a comparison reads both files
/// end to end, which at every open would cost more than the copy it is trying
/// to avoid.
///
/// Not when it is wrong and was opened here since the database began to open,
/// and still is: whoever has it open tried, and could only be followed by
/// emptying it. It has its mark, and the next start replaces it. What has it
/// open from before that ([`OpenCopies::begin`]) has not tried: a task of a
/// closed table may keep its files a moment longer than the table.
async fn open_backup(primary: &LocalStorageProvider, location: &str, name: &str) -> LocalStorageProvider {
    let dir = Path::new(location);
    let path = dir.join(name);
    let mark = BehindMark::at(dir, name);
    let in_use = OpenCopies::holds(&path);
    let stuck = BehindMark::is_stuck(&mark);
    if stuck && OpenCopies::opened_since_begin(&path) {
        return LocalStorageProvider::new(location, Some(name)).await;
    }
    let len = primary.get_len().await;
    let own_len = std::fs::metadata(&path).map_or(0, |m| m.len());
    // Bytes in its staging file would land behind what is there now.
    let staged = std::fs::metadata(staging_of(&path)).map_or(0, |m| m.len());

    // Or its mark could not be written.
    let marked = stuck || mark.exists();
    let known = compared::holds(dir, name, primary);
    let why = if marked {
        Some("was left behind its primary".to_string())
    } else if staged > 0 {
        Some(format!("has {staged} bytes it never landed"))
    } else if own_len != len {
        Some(format!("is {own_len} bytes against the primary's {len}"))
    } else if len == 0 || known {
        None
    } else {
        // Once per copy: versions before 1.2.10 let the two differ at equal
        // lengths and left nothing that says so.
        match same_bytes(primary, &path, len).await {
            Ok(true) => None,
            Ok(false) => Some("differs from the primary at the same length".to_string()),
            Err(e) => Some(format!("could not be compared with its primary ({e})")),
        }
    };

    let Some(why) = why else {
        let backup = LocalStorageProvider::new(location, Some(name)).await;
        if !known {
            compared::note(dir, name, primary);
        }
        return backup;
    };

    info!("backup copy of {name} in {location} {why}; rebuilding it");
    // Before a byte of it changes: until this file is whole, and in an open
    // until all of them are, the copy is not of one moment.
    let held = BehindMark::make_at(dir, name);
    let began = copy_check::catching_up(dir);
    let backup;
    let rebuilt = if let Err(e) = began {
        error!("the backup copy in {location} could not be marked as incomplete, so {name} there is left as it is: {e}");
        backup = LocalStorageProvider::new(location, Some(name)).await;
        false
    } else if in_use {
        // Others hold the file open and would go on writing to the old one.
        backup = LocalStorageProvider::new(location, Some(name)).await;
        rebuild_in_place(primary, &backup).await
    } else {
        let replaced = replace_backup(primary, dir, name, len).await;
        if let Err(e) = &replaced {
            error!(
                "could not rebuild the backup copy of {name} in {location}: {e}. It is left as it was, which is not as \
                 the primary is; the next start tries again"
            );
        }
        backup = LocalStorageProvider::new(location, Some(name)).await;
        replaced.is_ok()
    };
    if rebuilt {
        compared::note(dir, name, primary);
        held.finish();
        debug!("rebuilt the backup copy of {name} in {location} ({len} bytes)");
    } else {
        held.release(false);
    }
    backup
}

/// Whether the file at `path` holds the primary's first `len` bytes, its own
/// durable when it does.
async fn same_bytes(primary: &LocalStorageProvider, path: &Path, len: u64) -> io::Result<bool> {
    use crate::core::pos_io::FileExt;
    let file = std::fs::File::options().read(true).write(true).open(path)?;
    let mut theirs = vec![0u8; RESYNC_CHUNK.min(len as usize)];
    let mut ours = theirs.clone();
    let mut position = 0u64;
    while position < len {
        let take = ((len - position) as usize).min(theirs.len());
        primary.read_data_into_buffer(&mut position.clone(), &mut theirs[..take]).await?;
        file.read_exact_at(&mut ours[..take], position)?;
        if theirs[..take] != ours[..take] {
            return Ok(false);
        }
        position += take as u64;
    }
    let _synced = crate::core::sync_audit::note("file.data", path);
    file.sync_data()?;
    Ok(true)
}

/// Makes a new copy of the primary's `len` bytes and puts it in place of
/// `name` in `dir`: a crash at any point leaves the old file or the new one,
/// whole. Nothing here has the old one open.
async fn replace_backup(primary: &LocalStorageProvider, dir: &Path, name: &str, len: u64) -> io::Result<()> {
    let path = dir.join(name);
    let fresh = dir.join(format!("{NEW_PREFIX}{name}"));
    let written = async {
        let mut file = std::fs::File::create(&fresh)?;
        let mut buffer = vec![0u8; RESYNC_CHUNK.min(len.max(1) as usize)];
        let mut position = 0u64;
        while position < len {
            let take = ((len - position) as usize).min(buffer.len());
            primary.read_data_into_buffer(&mut position.clone(), &mut buffer[..take]).await?;
            file.write_all(&buffer[..take])?;
            position += take as u64;
        }
        Ok::<(), io::Error>(())
    }
    .await;
    if let Err(e) = written {
        // The space may be what the disk is out of.
        let _ = std::fs::remove_file(&fresh);
        return Err(e);
    }
    if path.exists() {
        // The log may have the only durable copy of some of its bytes.
        let _synced = crate::core::sync_audit::note("file.data", &path);
        crate::core::sync_path::sync_file(&path)?;
    }
    if let Some(log) = crate::core::wal::wal_for(&dir.to_string_lossy()) {
        // A replay would write the old file's records into the new one.
        log.forget_files(&[crate::core::wal::file_id_for_name(name)])?;
    }
    match std::fs::remove_file(staging_of(&path)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    crate::core::sync_path::replace_durably("file.data", &fresh, &path)
}

/// Replaces the contents of `backup`, a file others have open too, with the
/// primary's; whether it did, durably. A crash in between leaves neither the
/// old bytes nor the new ones, so the location is marked incomplete for it.
async fn rebuild_in_place(primary: &LocalStorageProvider, backup: &LocalStorageProvider) -> bool {
    let len = primary.get_len().await;
    let dir = PathBuf::from(backup.get_location().unwrap_or_default());
    let rewriting = match copy_check::rewriting(&dir) {
        Ok(rewriting) => rewriting,
        Err(e) => {
            error!(
                "the backup copy in {} could not be marked as incomplete, so {} there is left as it is: {e}",
                dir.display(),
                backup.get_name()
            );
            return false;
        }
    };
    let rebuilt = async {
        // Emptied first, then rewritten: appending the tail is only right when
        // what is there already is the same. All of it through the log, so a
        // replay comes to the same bytes.
        backup.truncate_logged(0).await?;
        let mut buffer = vec![0u8; RESYNC_CHUNK.min(len.max(1) as usize)];
        let mut position = 0u64;
        while position < len {
            let take = ((len - position) as usize).min(buffer.len());
            primary.read_data_into_buffer(&mut position.clone(), &mut buffer[..take]).await?;
            let (at, token) = backup.append_data_txn(backup.begin_txn(), &buffer[..take]).await;
            backup.commit_durable(token).await?;
            if at != position {
                return Err(io::Error::other(format!("bytes for {position} landed at {at}")));
            }
            position += take as u64;
        }
        #[cfg(test)]
        test_hooks::look_at_rebuilt(&dir);
        // Before the marks go. A commit above syncs nothing.
        match crate::core::wal::wal_for(&dir.to_string_lossy()) {
            // A bulk load goes past the log.
            Some(log) if !crate::core::bulk_load::is_active(&dir.to_string_lossy()) => log.sync_pending(),
            _ => {
                let path = dir.join(backup.get_name());
                let _synced = crate::core::sync_audit::note("file.data", &path);
                crate::core::sync_path::sync_file(&path)
            }
        }
    }
    .await;
    if let Err(e) = &rebuilt {
        let name = backup.get_name();
        error!("could not rebuild the backup copy {name} in {}: {e}. It is incomplete until the next start", dir.display());
        copy_check::failed(&dir, &format!("a write to {name} did not reach it"));
    }
    drop(rewriting);
    rebuilt.is_ok()
}

/// A new copy being written, before it takes its file's name.
const NEW_PREFIX: &str = "__mirror_new.";

/// The staging file of the provider of `path`.
fn staging_of(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".tmp");
    PathBuf::from(name)
}

/// The backup files mirrors in this process have open.
static OPEN: std::sync::LazyLock<parking_lot::Mutex<HashMap<PathBuf, Opened>>> = std::sync::LazyLock::new(Default::default);

#[derive(Default)]
struct Opened {
    mirrors: usize,
    /// One of them was opened since the database last began to open.
    since_begin: bool,
}

struct OpenCopies(Vec<PathBuf>);

impl OpenCopies {
    fn holds(path: &Path) -> bool {
        OPEN.lock().contains_key(path)
    }

    /// The database that copies into `dir` begins to open: what has a file
    /// there open now is left from before.
    fn begin(dir: &Path) {
        for (_, opened) in OPEN.lock().iter_mut().filter(|(path, _)| path.parent() == Some(dir)) {
            opened.since_begin = false;
        }
    }

    fn opened_since_begin(path: &Path) -> bool {
        OPEN.lock().get(path).is_some_and(|opened| opened.since_begin)
    }

    fn add(&mut self, path: PathBuf) {
        let mut open = OPEN.lock();
        let opened = open.entry(path.clone()).or_default();
        opened.mirrors += 1;
        opened.since_begin = true;
        drop(open);
        self.0.push(path);
    }
}

impl Drop for OpenCopies {
    fn drop(&mut self) {
        let mut open = OPEN.lock();
        for path in &self.0 {
            if let Some(opened) = open.get_mut(path) {
                opened.mirrors -= 1;
                if opened.mirrors == 0 {
                    open.remove(path);
                }
            }
        }
    }
}

/// Which copies in a backup location were once found, or made, the same as
/// their primaries byte for byte: from then on every write keeps them so or
/// leaves a mark. Versions before 1.2.10 did not, so a copy not named here is
/// compared once.
///
/// A line per copy, appended: who the primary's file is, who the copy is, the
/// name. Another file on either side (a restore, a directory put back by hand)
/// is compared again. Not synced: a line lost costs a comparison.
mod compared {
    use std::collections::HashMap;
    use std::io::Write;
    use std::path::{Path, PathBuf};

    use super::LocalStorageProvider;
    use crate::core::storage_providers::traits::StorageIO;
    use crate::core::torn_tail::FileIdentity;

    pub(super) const FILE: &str = "__mirror_compared";

    type Names = HashMap<String, (String, String)>;
    static KNOWN: std::sync::LazyLock<parking_lot::Mutex<HashMap<PathBuf, Names>>> = std::sync::LazyLock::new(Default::default);

    /// Who the file at `path` is; `None` when that cannot be told.
    fn identity(path: &Path) -> Option<String> {
        let meta = std::fs::metadata(path).ok()?;
        Some(FileIdentity::of(path, &meta).on_its_device())
    }

    fn pair(dir: &Path, name: &str, primary: &LocalStorageProvider) -> Option<(String, String)> {
        let of = Path::new(&primary.get_location()?).join(primary.get_name());
        Some((identity(&of)?, identity(&dir.join(name))?))
    }

    fn read(dir: &Path) -> Names {
        let mut names = Names::new();
        let text = std::fs::read_to_string(dir.join(FILE)).unwrap_or_default();
        let mut lines = 0usize;
        // One without its line break was cut off.
        for line in text.split_inclusive('\n').filter_map(|l| l.strip_suffix('\n')) {
            lines += 1;
            if let [primary, copy, name] = line.splitn(3, '\t').collect::<Vec<_>>().as_slice() {
                names.insert(name.to_string(), (primary.to_string(), copy.to_string()));
            }
        }
        // Tables come and go: written again without what is gone.
        if lines > 2 * names.len() + 1024 {
            names.retain(|name, _| dir.join(name).exists());
            let out: String = names.iter().map(|(name, (primary, copy))| format!("{primary}\t{copy}\t{name}\n")).collect();
            let temp = dir.join(format!("{FILE}.partial"));
            let written = std::fs::write(&temp, out)
                .and_then(|()| crate::core::sync_path::replace_durably("file.data", &temp, &dir.join(FILE)));
            if let Err(e) = written {
                log::warn!("{} could not be written again: {e}", dir.join(FILE).display());
            }
        }
        names
    }

    pub(super) fn holds(dir: &Path, name: &str, primary: &LocalStorageProvider) -> bool {
        let mut known = KNOWN.lock();
        if !dir.join(FILE).exists() {
            known.remove(dir);
            return false;
        }
        let names = known.entry(dir.to_path_buf()).or_insert_with(|| read(dir));
        names.get(name).is_some_and(|was| pair(dir, name, primary).as_ref() == Some(was))
    }

    /// `name` in `dir` is the same as its primary, and durable.
    pub(super) fn note(dir: &Path, name: &str, primary: &LocalStorageProvider) {
        let Some((of, copy)) = pair(dir, name, primary) else { return };
        if name.contains('\n') {
            return;
        }
        let mut known = KNOWN.lock();
        let written = std::fs::File::options()
            .append(true)
            .create(true)
            .open(dir.join(FILE))
            .and_then(|mut file| file.write_all(format!("{of}\t{copy}\t{name}\n").as_bytes()));
        match written {
            Ok(()) => {
                known.entry(dir.to_path_buf()).or_insert_with(|| read(dir)).insert(name.to_string(), (of, copy));
            }
            Err(e) => log::warn!("{} could not be written, so {name} is compared again at the next start: {e}", dir.join(FILE).display()),
        }
    }

    /// Nothing is known of the copies in `dir` any more: each is compared when
    /// it is next opened.
    pub(super) fn forget(dir: &Path) -> std::io::Result<()> {
        let mut known = KNOWN.lock();
        known.remove(dir);
        match std::fs::remove_file(dir.join(FILE)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => crate::core::wal::sync_parent_dir(&dir.join(FILE)),
        }
    }
}

/// `dir` becomes a backup location, or one again: its files were not written
/// to meanwhile, whatever their lengths say, and not all of them are there
/// before the database's next start.
pub(super) fn start_over(dir: &str) -> io::Result<()> {
    let dir = Path::new(dir);
    copy_check::write_reason(
        dir,
        "it was made a backup location of a database that has not been started since, and only then is everything copied",
    )?;
    compared::forget(dir)
}

/// The database in `root` begins to open, with these backup locations: from
/// here to [`finish`] their files are brought up to date one after the other.
pub(crate) fn begin(root: &str, backups: &[String]) -> Result<(), String> {
    let outcomes = Path::new(root).join(copy_check::STATUS_FILE);
    for dir in backups {
        let dir = Path::new(dir);
        copy_check::begin(dir);
        OpenCopies::begin(dir);
        // Written to without its copy: what was found the same once is not
        // known to be now, and is compared again.
        if !crate::core::mvcc::decides_alike(&outcomes, dir).unwrap_or(false)
            && let Err(e) = compared::forget(dir)
        {
            return Err(format!("{} cannot be used as a backup location: {e}", dir.display()));
        }
    }
    crate::core::database::incompat::copy_to(Path::new(root), backups)
}

/// Every table of the database is open, and so every copy in step, but for
/// those of `unopened`, whose files nobody has looked at.
pub(crate) fn finish(backups: &[String], transactions: &crate::core::mvcc::TransactionManager, unopened: &[String]) {
    if backups.is_empty() {
        return;
    }
    transactions.status().land_copies();
    for dir in backups {
        let dir = Path::new(dir);
        // Of a table that did not open.
        let left = BehindMark::left_in(dir);
        if !left.is_empty() {
            error!("backup copies in {} are still behind their primaries: {}", dir.display(), left.join(", "));
            copy_check::failed(dir, &format!("it is behind the original in {}", left.join(", ")));
        }
        if !unopened.is_empty() {
            let names = unopened.join(", ");
            error!("the backup copy in {} was not checked for {names}, not opened by the original", dir.display());
            copy_check::failed(dir, &format!("the original did not open {names}, so the copy of it was not checked"));
        }
        copy_check::complete(dir);
    }
}

impl StorageIO for MirrorStorageProvider {
    async fn verify_data(&self, position: u64, buffer: &[u8]) -> bool {
        self.primary.verify_data(position, buffer).await
    }

    async fn write_data(&self, position: u64, buffer: &[u8]) {
        // Under the file's copy lock: a copy that read these bytes' range
        // before this write would otherwise land its older bytes after the
        // ones written here, and so would another write to the same bytes.
        let _copying = self.copying().await;
        let landed = self.primary.write_at_once(position, buffer).await;
        self.write_to_backups(landed, Some(position), buffer).await;
    }

    async fn write_data_seek(&self, seek: SeekFrom, buffer: &[u8]) {
        // Where the write lands, read before it: the backups are written at
        // that position, through `write_backup_or_mark` as every other
        // immediate write is, so one that fails leaves a mark. They were
        // written with their own `write_data_seek`, whose failure nothing
        // saw.
        let _copying = self.copying().await;
        let position = match seek {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::End(offset) => self.primary.get_len().await.checked_add_signed(offset),
            // Relative to a handle's cursor, which a backup's handle does not
            // share.
            SeekFrom::Current(_) => None,
        };
        let landed = self.primary.write_seek(seek, buffer).await;
        self.write_to_backups(landed, position, buffer).await;
    }

    async fn read_data_into_buffer(&self, position: &mut u64, buffer: &mut [u8]) -> io::Result<()> {
        self.primary.read_data_into_buffer(position, buffer).await
    }

    async fn read_vectored(&self, reads: &mut [(u64, &mut [u8])]) -> io::Result<()> {
        self.primary.read_vectored(reads).await
    }

    #[inline(always)]
    fn try_read_vectored_sync(&self, reads: &mut [(u64, &mut [u8])]) -> bool {
        self.primary.try_read_vectored_sync(reads)
    }

    async fn append_data(&self, buffer: &[u8], immediate: bool) {
        let _ = self.append_data_returning_offset(buffer, immediate).await;
    }

    async fn append_data_returning_offset(&self, buffer: &[u8], immediate: bool) -> u64 {
        let _copying = self.copying().await;
        let (offset, landed) = if immediate {
            self.primary.append_at_once(buffer).await
        } else {
            (self.primary.append_data_returning_offset(buffer, false).await, Landed::Written)
        };
        self.append_to_backups(landed, buffer, offset).await;
        offset
    }

    fn begin_txn(&self) -> u64 {
        // The primary's log owns the transaction. A backup's write is not part
        // of it: the two directories have separate logs, so one token cannot
        // name a transaction in both, and a commit that waited for the backup's
        // log would put a second `fsync` on the latency of every statement.
        self.primary.begin_txn()
    }

    fn refused_in_txn(&self, txn: u64) -> Option<io::Error> {
        self.primary.refused_in_txn(txn)
    }

    async fn append_data_txn(&self, txn: u64, buffer: &[u8]) -> (u64, u64) {
        let _copying = self.copying().await;
        let (offset, token, landed) = self.primary.append_in_txn(txn, buffer).await;
        self.append_to_backups(landed, buffer, offset).await;
        (offset, token)
    }

    fn defers_in_place_writes(&self) -> bool {
        // Never: whatever the primary does, `write_data_txn` writes every
        // backup at once, outside the transaction. An UPDATE that overwrote a
        // row in place and then failed left the backup holding the new bytes
        // and the primary the old.
        false
    }

    async fn write_data_txn(&self, txn: u64, position: u64, buffer: &[u8]) -> u64 {
        // Without a log the primary writes at once, and so do the backups:
        // both under the copy lock (see `write_data`).
        let mut copying = if txn == 0 { self.copying().await } else { None };
        let (token, landed) = self.primary.write_held(txn, position, buffer).await;
        if landed == InPlace::Held {
            pending::note(&self.primary, &self.backups, token, position, buffer.len() as u64);
        } else {
            // The log went between `begin_txn` and here.
            if copying.is_none() {
                copying = self.copying().await;
            }
            self.write_to_backups(landed, Some(position), buffer).await;
        }
        drop(copying);
        token
    }

    /// The primary's transaction, which the primary's log holds. Without
    /// this the trait's no-op ran: an aborted UPDATE's transaction stayed
    /// pending in the log for the life of the process, and every checkpoint
    /// after it declined, so the log grew without bound. A backup holds no
    /// transaction of its own (its writes go straight to its files).
    async fn abort_txn(&self, token: u64) {
        pending::take(&self.primary, token);
        self.primary.abort_txn(token).await
    }

    async fn commit_durable(&self, token: u64) -> IOResult<()> {
        // The primary's result is the statement's. A backup that fails to
        // commit has fallen behind, which the next open repairs; reporting the
        // statement as failed for it would turn a redundant copy into a second
        // way to lose a write.
        // Every file of this directory's transaction, not only this one: the
        // rows file's in-place writes (a compaction, an insert into a
        // reclaimed extent, a whole-row rewrite) are committed through the
        // pointers file, and a copy kept per file was never made for them.
        let copies = pending::take(&self.primary, token);
        // Before the primary commits: a crash between its commit and the
        // copy leaves each backup the same length and different bytes, which
        // no length check sees. The mark makes the next open rebuild it.
        let marks: Vec<BehindMark> = copies.iter().flat_map(|c| c.mark_behind()).collect();
        let outcome = self.primary.commit_durable(token).await;
        if outcome.is_ok() {
            let mut copied = true;
            #[cfg(test)]
            let cut_off = !copies.is_empty() && test_hooks::cut_off(&self.primary);
            #[cfg(not(test))]
            let cut_off = false;
            if cut_off {
                copied = false;
            } else {
                copied &= pending::copy_all(&copies).await;
            }
            for mark in marks {
                mark.release(copied);
            }
        } else if !copies.is_empty() {
            // Whatever of the commit reached the primary's file did not reach
            // the copies: the marks stay.
            for mark in marks {
                mark.release(false);
            }
            error!(
                "the primary {} did not commit transaction {token}; its in-place writes were not copied, and \
                 the backups are rebuilt at the next open",
                self.primary.get_name()
            );
        }
        for backup in self.backups.iter() {
            if let Err(e) = backup.commit_durable(backup.begin_txn()).await {
                fell_behind(backup, &self.primary.get_name(), &format!("it is not durable: {e}"));
            }
        }
        outcome
    }

    #[inline(always)]
    fn try_borrow_range(&self, position: u64, len: usize) -> Option<BorrowedBytes> {
        self.primary.try_borrow_range(position, len)
    }

    async fn truncate_logged(&self, len: u64) -> IOResult<()> {
        let _copying = self.copying().await;
        let outcome = self.primary.truncate_logged(len).await;
        if outcome.is_ok() {
            for backup in self.backups.iter() {
                // In the backup's log too: a replay there would otherwise put
                // back what this cuts off, rows moved from it a second time.
                if let Err(e) = backup.truncate_logged(len).await {
                    fell_behind(backup, &self.primary.get_name(), &format!("it could not be cut to {len} bytes: {e}"));
                }
            }
        }
        outcome
    }

    async fn truncate(&self, len: u64) -> IOResult<()> {
        let _copying = self.copying().await;
        let outcome = self.primary.truncate(len).await;
        if outcome.is_ok() {
            for backup in self.backups.iter() {
                if let Err(e) = backup.truncate(len).await {
                    fell_behind(backup, &self.primary.get_name(), &format!("it could not be cut to {len} bytes: {e}"));
                }
            }
        }
        outcome
    }

    async fn get_len(&self) -> u64 {
        self.primary.get_len().await
    }

    fn unaccounted(&self) -> Vec<(u64, u64)> {
        self.primary.unaccounted()
    }

    fn exists(location: &str, table_name: &str) -> bool {
        LocalStorageProvider::exists(location, table_name)
    }

    async fn create_temp(&self) -> Self {
        // The scratch file has one copy. It is consumed by `swap_temp`, which
        // rebuilds the backups from the result — mirroring the scratch as well
        // would double the write cost of a compaction for a file that does not
        // outlive it.
        Self {
            primary: std::sync::Arc::new(self.primary.create_temp().await),
            backups: Arc::new(Vec::new()),
            _open: std::sync::Arc::new(OpenCopies(Vec::new())),
        }
    }

    async fn swap_temp(&self, temp_io_sync: &mut Self) {
        let temp = std::sync::Arc::get_mut(&mut temp_io_sync.primary)
            .expect("a temporary's primary is held by the temporary alone");
        let _copying = self.copying().await;
        let name = self.primary.get_name();
        let marks = self.backups.iter().filter_map(|b| BehindMark::make(b, &name)).collect();
        self.primary.swap_temp(temp).await;
        // The primary's contents were replaced wholesale, so nothing about the
        // backups' bytes still corresponds. Copied rather than diffed.
        self.rebuild_backups(marks).await;
    }

    fn get_location(&self) -> Option<String> {
        self.primary.get_location()
    }

    #[allow(refining_impl_trait)]
    async fn create_new(&self, name: String) -> Self {
        let primary = self.primary.create_new(name.clone()).await;
        Self::over(primary, &self.backup_locations(), &name).await
    }

    /// [`Self::create_new`], with a file that cannot be opened as an error.
    async fn try_create_new(&self, name: String) -> std::io::Result<Self> {
        let primary = self.primary.try_create_new(name.clone()).await?;
        // `over` opens each copy as it needs it, and does not return an error.
        for backup in self.backups.iter() {
            drop(backup.try_create_new(name.clone()).await?);
        }
        Ok(Self::over(primary, &self.backup_locations(), &name).await)
    }

    #[allow(refining_impl_trait)]
    async fn create_new_at(&self, location: &str, name: String) -> Self {
        // The primary moves; the backup set does not. A backup location is a
        // property of the database, not of the file being opened.
        let primary = LocalStorageProvider::new(location, Some(&name)).await;
        Self::over(primary, &self.backup_locations(), &name).await
    }

    fn drop_io(&self) {
        self.primary.drop_io();
        for backup in self.backups.iter() {
            backup.drop_io();
        }
    }

    fn get_hash(&self) -> u32 {
        self.primary.get_hash()
    }

    async fn start_service(&self) {
        // The backups stage writes through the same temp-file machinery the
        // primary does, so each needs its own flush loop or those bytes sit in
        // a `.tmp` until the next open.
        let primary = self.primary.start_service();
        let backups =
            futures::future::join_all(self.backups.iter().map(|backup| backup.start_service()));
        futures::join!(primary, backups);
    }

    fn get_name(&self) -> String {
        self.primary.get_name()
    }
}

/// Writes `buffer` at `position` in `backup` and commits it; whether it
/// landed. `write_data` only logs a failure, and a copy that went on to
/// release its `BehindMark` left a same-length divergence nothing sees.
async fn write_backup(backup: &LocalStorageProvider, position: u64, buffer: &[u8]) -> bool {
    let txn = backup.begin_txn();
    let token = backup.write_data_txn(txn, position, buffer).await;
    match backup.commit_durable(token).await {
        Ok(()) => true,
        Err(e) => {
            error!(
                "could not write {} bytes at {} to the backup copy {} in {}: {}; it is rebuilt at the next open",
                buffer.len(),
                position,
                backup.get_name(),
                backup.get_location().unwrap_or_default(),
                e
            );
            false
        }
    }
}

/// Commits a copy's transaction on `backup`; whether it landed, with every
/// write under it.
async fn commit_backup(backup: &LocalStorageProvider, token: u64, ranges: usize) -> bool {
    match backup.commit_durable(token).await {
        Ok(()) => true,
        Err(e) => {
            error!(
                "could not copy {} committed ranges to the backup copy {} in {}: {}; it is rebuilt at the next open",
                ranges,
                backup.get_name(),
                backup.get_location().unwrap_or_default(),
                e
            );
            false
        }
    }
}

/// [`write_backup`] for a write no mark covers yet: a failure leaves one,
/// stuck, so the next open rebuilds the copy.
async fn write_backup_or_mark(backup: &LocalStorageProvider, name: &str, position: u64, buffer: &[u8]) {
    if !write_backup(backup, position, buffer).await
        && let Some(mark) = BehindMark::make(backup, name)
    {
        mark.release(false);
    }
}

/// One lock per mirrored file, held from writing or reading the primary to
/// writing the backups, by every append, every copy and every direct backup
/// write. An append takes its place in the primary under it, and the same one
/// in each backup. Each copy reads the primary after its own commit, so with
/// copies one at a time the last to write a range read it last, and holds
/// every commit before it. Without it a big copy's chunk read before a later commit landed after that
/// commit's own copy: the backup lost the later write (a deleted row back
/// on failover). Keyed by the file, not the provider: the rows file's
/// copies are made through more than one instance.
static COPY_LOCKS: std::sync::LazyLock<
    parking_lot::Mutex<HashMap<PathBuf, std::sync::Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::LazyLock::new(Default::default);

fn file_of(primary: &LocalStorageProvider) -> PathBuf {
    Path::new(&primary.get_location().unwrap_or_default()).join(primary.get_name())
}

async fn copy_lock(primary: &LocalStorageProvider) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = COPY_LOCKS.lock().entry(file_of(primary)).or_default().clone();
    #[cfg(test)]
    let lock = match lock.clone().try_lock_owned() {
        Ok(held) => return held,
        Err(_) => {
            test_hooks::note_waiting(primary);
            lock
        }
    };
    lock.lock_owned().await
}

/// A durable "this backup copy is behind its primary" mark: a file beside the
/// copy, made (and its directory synced) before the primary commits writes
/// the copy has not had, removed once no commit is between its primary's
/// commit and its copy. [`open_backup`] rebuilds a copy with one at the next
/// open, whatever its length.
///
/// A crash with one there for a commit costs the copy that commit and nothing
/// else: its bytes go into the backup's log as one transaction, and its outcome
/// only after them. A write that *failed* leaves the files of the copy apart,
/// and a file emptied to be rebuilt is short until it is whole: both are
/// recorded for the directory too ([`copy_check::failed`],
/// [`copy_check::rewriting`]).
///
/// Counted: two commits to one file overlap, and the first to finish its
/// copy must not remove the mark the other is still relying on. A copy that
/// failed leaves the mark for the rest of the process (`stuck`), so a later
/// commit's successful copy does not remove it either.
pub(crate) struct BehindMark {
    path: PathBuf,
    state: std::sync::Arc<parking_lot::Mutex<MarkState>>,
}

#[derive(Default)]
struct MarkState {
    in_flight: usize,
    stuck: bool,
}

static MARKS: std::sync::LazyLock<
    parking_lot::Mutex<HashMap<PathBuf, std::sync::Arc<parking_lot::Mutex<MarkState>>>>,
> = std::sync::LazyLock::new(Default::default);

impl BehindMark {
    const PREFIX: &'static str = "__mirror_behind.";

    fn at(dir: &Path, name: &str) -> PathBuf {
        dir.join(format!("{}{}", Self::PREFIX, name))
    }

    fn make(backup: &LocalStorageProvider, name: &str) -> Option<Self> {
        Some(Self::make_at(Path::new(&backup.get_location()?), name))
    }

    fn make_at(dir: &Path, name: &str) -> Self {
        let path = Self::at(dir, name);
        let state = MARKS.lock().entry(path.clone()).or_default().clone();
        let mut held = state.lock();
        // Made while the count is held, so a commit that finds the count
        // already raised also finds the mark already durable. A stuck one that
        // could not be written before is tried again: the copy may be about to
        // be emptied.
        if held.in_flight == 0
            && (!held.stuck || !path.exists())
            && let Err(e) = std::fs::write(&path, b"")
                .and_then(|()| crate::core::wal::sync_parent_dir(&path))
        {
            error!("could not mark the backup copy {} as behind its primary: {}", path.display(), e);
            // The next start then has to compare it: at an equal length
            // nothing else would say that it differs.
            if let Err(e) = compared::forget(dir) {
                error!("nor could {} be removed: {e}", dir.join(compared::FILE).display());
            }
        }
        held.in_flight += 1;
        drop(held);
        Self { path, state }
    }

    /// Whether a write that failed left the mark at `path` in this process.
    fn is_stuck(path: &Path) -> bool {
        let state = MARKS.lock().get(path).cloned();
        state.is_some_and(|state| state.lock().stuck)
    }

    /// The commit this mark covered is done; `copied` says whether its
    /// writes reached the copy.
    fn release(self, copied: bool) {
        let mut held = self.state.lock();
        held.in_flight = held.in_flight.saturating_sub(1);
        held.stuck |= !copied;
        if held.in_flight == 0 && !held.stuck {
            let _ = std::fs::remove_file(&self.path);
        }
        drop(held);
        if !copied && let Some(dir) = self.path.parent() {
            let name = self.path.file_name().unwrap_or_default().to_string_lossy().into_owned();
            copy_check::failed(dir, &format!("a write to {} did not reach it", copied_name(&name)));
        }
    }

    /// The copy was rebuilt under this mark: whatever left it behind before
    /// is made good.
    fn finish(self) {
        self.state.lock().stuck = false;
        self.release(true);
    }

    /// The copies in `dir` an earlier run left behind that nothing has
    /// rebuilt since. A mark whose file is gone (a dropped table's) goes.
    fn left_in(dir: &Path) -> Vec<String> {
        let mut left = Vec::new();
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let Ok(file) = entry.file_name().into_string() else { continue };
            let Some(name) = file.strip_prefix(Self::PREFIX) else { continue };
            let state = MARKS.lock().get(&entry.path()).cloned();
            if state.is_some_and(|state| state.lock().in_flight > 0) {
                continue;
            }
            if dir.join(name).exists() {
                left.push(name.to_string());
            } else {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        left.sort();
        left
    }
}

/// Leaves a mark on the copy of `name` that `backup` is, which is no longer
/// the same as its primary. Said once: what follows the first write that went
/// wrong is wrong too, until the next start rebuilds the copy.
fn fell_behind(backup: &LocalStorageProvider, name: &str, why: &str) {
    let Some(mark) = BehindMark::make(backup, name) else { return };
    if !mark.state.lock().stuck {
        error!(
            "the backup copy of {name} in {} is no longer the same as its primary: {why}. It is rebuilt at the next start",
            backup.get_location().unwrap_or_default()
        );
    }
    mark.release(false);
}

/// The file of the primary that `file`, one in a mirror, is a copy of or a
/// mark for.
pub(super) fn copied_name(file: &str) -> &str {
    file.strip_prefix(BehindMark::PREFIX).or_else(|| file.strip_prefix(NEW_PREFIX)).unwrap_or(file)
}

/// Whether `file` is one a mirror has about itself, and no database's.
pub(super) fn is_about_the_mirror(file: &str) -> bool {
    file == copy_check::INCOMPLETE_FILE || file.strip_suffix(".partial").unwrap_or(file) == compared::FILE
}

/// In-place writes under a transaction that the backups have not had yet,
/// per (primary directory, transaction), across every file of it: a
/// transaction's writes to one file can be committed or aborted through
/// another's provider. Ranges, not bytes: they are read back from the
/// primary once it commits, so a compaction's whole-file rewrite costs a
/// list of ranges here, not a second copy of the file.
mod pending {
    use super::{BehindMark, LocalStorageProvider};
    use crate::core::storage_providers::traits::StorageIO;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    pub(super) struct Copy {
        primary: Arc<LocalStorageProvider>,
        backups: rclite::Arc<Vec<LocalStorageProvider>>,
        ranges: Vec<(u64, u64)>,
    }

    const MAX_RANGES: usize = 4096;

    type Key = (String, u64);
    static PENDING: std::sync::LazyLock<parking_lot::Mutex<HashMap<Key, Vec<Copy>>>> =
        std::sync::LazyLock::new(Default::default);

    fn key(primary: &LocalStorageProvider, token: u64) -> Key {
        (primary.get_location().unwrap_or_default(), token)
    }

    pub(super) fn note(
        primary: &Arc<LocalStorageProvider>,
        backups: &rclite::Arc<Vec<LocalStorageProvider>>,
        token: u64,
        position: u64,
        len: u64,
    ) {
        let mut map = PENDING.lock();
        let copies = map.entry(key(primary, token)).or_default();
        let copy = match copies.iter_mut().find(|c| Arc::ptr_eq(&c.primary, primary)) {
            Some(copy) => copy,
            None => {
                copies.push(Copy { primary: primary.clone(), backups: backups.clone(), ranges: Vec::new() });
                copies.last_mut().expect("just pushed")
            }
        };
        // Merged with the last range when they touch: a rewrite's writes
        // arrive in order.
        match copy.ranges.last_mut() {
            Some((start, end)) if position <= *end && position + len >= *start => {
                *start = (*start).min(position);
                *end = (*end).max(position + len);
            }
            _ => copy.ranges.push((position, position + len)),
        }
        // Bounded: past this many scattered writes the list becomes the one
        // span that covers them all, which copies more but holds 16 bytes.
        if copy.ranges.len() > MAX_RANGES {
            let start = copy.ranges.iter().map(|r| r.0).min().unwrap_or(0);
            let end = copy.ranges.iter().map(|r| r.1).max().unwrap_or(0);
            copy.ranges.clear();
            copy.ranges.push((start, end));
        }
    }

    /// Everything noted for this directory's transaction, which is then
    /// forgotten (committed or aborted).
    pub(super) fn take(primary: &LocalStorageProvider, token: u64) -> Vec<Copy> {
        PENDING.lock().remove(&key(primary, token)).unwrap_or_default()
    }

    /// How many of `location`'s transactions have copies waiting, for tests.
    #[cfg(test)]
    pub(crate) fn waiting_in(location: &str) -> usize {
        PENDING.lock().keys().filter(|(l, _)| l == location).count()
    }

    impl Copy {
        pub(super) fn mark_behind(&self) -> Vec<BehindMark> {
            let name = self.primary.get_name();
            self.backups.iter().filter_map(|b| BehindMark::make(b, &name)).collect()
        }

        /// Writes the ranges, read from the primary, into each backup under
        /// that directory's transaction in `txns`; whether they could be read.
        async fn write(&self, txns: &HashMap<String, u64>) -> bool {
            let mut buffer = Vec::new();
            for &(start, end) in &self.ranges {
                let mut at = start;
                while at < end {
                    let take = ((end - at) as usize).min(super::RESYNC_CHUNK);
                    buffer.resize(take, 0);
                    let mut cursor = at;
                    if let Err(e) = self.primary.read_data_into_buffer(&mut cursor, &mut buffer).await {
                        log::error!(
                            "could not read {} to copy a committed write to its backups: {}; they are rebuilt at \
                             the next open",
                            self.primary.get_name(),
                            e
                        );
                        return false;
                    }
                    #[cfg(test)]
                    super::test_hooks::park_after_read(&self.primary).await;
                    for backup in self.backups.iter() {
                        backup.write_data_txn(txns[&dir_of(backup)], at, &buffer).await;
                    }
                    at += take as u64;
                }
            }
            true
        }
    }

    fn dir_of(backup: &LocalStorageProvider) -> String {
        backup.get_location().unwrap_or_default()
    }

    /// Copies what one transaction, now committed, wrote in place to every
    /// backup; whether all of it landed.
    ///
    /// One transaction per backup directory for every file of it. A
    /// compaction moves rows and the pointers to them: copied file by file, a
    /// crash in between left a copy whose pointers name other bytes. And one
    /// commit: a commit per range cost a backup log commit and sync each, up
    /// to `MAX_RANGES` of them for one scattered DELETE.
    pub(super) async fn copy_all(copies: &[Copy]) -> bool {
        // Every file's lock, in one order whichever files a transaction wrote.
        let mut files: Vec<&Copy> = copies.iter().collect();
        files.sort_by_key(|copy| super::file_of(&copy.primary));
        files.dedup_by_key(|copy| super::file_of(&copy.primary));
        let mut held = Vec::with_capacity(files.len());
        for copy in files {
            held.push(super::copy_lock(&copy.primary).await);
        }
        for copy in copies {
            // The commit went through one file's provider: the others do not
            // know yet that their files grew, and would refuse the read.
            copy.primary.publish_in_place();
        }

        // A provider without a log writes at once under transaction 0, and
        // its own commit then takes any failure recorded under it.
        let mut txns: HashMap<String, u64> = HashMap::new();
        for backup in copies.iter().flat_map(|copy| copy.backups.iter()) {
            txns.entry(dir_of(backup)).or_insert_with(|| backup.begin_txn());
        }
        for copy in copies {
            if !copy.write(&txns).await {
                for backup in copies.iter().flat_map(|copy| copy.backups.iter()) {
                    backup.abort_txn(txns[&dir_of(backup)]).await;
                }
                return false;
            }
        }
        let ranges = copies.iter().map(|copy| copy.ranges.len()).sum();
        let mut copied = true;
        let mut committed: HashSet<String> = HashSet::new();
        for backup in copies.iter().flat_map(|copy| copy.backups.iter()) {
            let dir = dir_of(backup);
            let txn = txns[&dir];
            if txn == 0 || committed.insert(dir) {
                copied &= super::commit_backup(backup, txn, ranges).await;
            }
        }
        if copied {
            for backup in copies.iter().flat_map(|copy| copy.backups.iter()) {
                backup.publish_in_place();
            }
        }
        drop(held);
        copied
    }
}

/// Failures no file can be made to produce on demand.
#[cfg(test)]
pub(crate) mod test_hooks {
    use crate::core::storage_providers::traits::StorageIO;

    /// Directories whose next commit with in-place writes to copy leaves them
    /// uncopied (and the mark in place), as a crash between the primary's
    /// commit and the copy would. Taken by that commit.
    pub(crate) static CUT_OFF_COPY: parking_lot::Mutex<Vec<String>> = parking_lot::Mutex::new(Vec::new());

    /// A copy in this directory parks after reading its first chunk, before
    /// writing it: it says so on the first `Notify` and waits for the second.
    #[allow(clippy::type_complexity)]
    pub(crate) static PARK_AFTER_READ: parking_lot::Mutex<
        Option<(String, std::sync::Arc<tokio::sync::Notify>, std::sync::Arc<tokio::sync::Notify>)>,
    > = parking_lot::Mutex::new(None);

    pub(super) async fn park_after_read(primary: &super::LocalStorageProvider) {
        let location = primary.get_location().unwrap_or_default();
        let armed = {
            let mut slot = PARK_AFTER_READ.lock();
            match slot.as_ref() {
                Some((l, _, _)) if *l == location => slot.take(),
                _ => None,
            }
        };
        if let Some((_, parked, resume)) = armed {
            parked.notify_one();
            resume.notified().await;
        }
    }

    /// Told of a file rebuilt in place in this directory, before its marks go.
    #[allow(clippy::type_complexity)]
    pub(crate) static AT_REBUILT: parking_lot::Mutex<Vec<(std::path::PathBuf, Box<dyn Fn() + Send>)>> =
        parking_lot::Mutex::new(Vec::new());

    pub(super) fn look_at_rebuilt(dir: &std::path::Path) {
        for (_, look) in AT_REBUILT.lock().iter().filter(|(at, _)| at == dir) {
            look();
        }
    }

    /// How many writes in a directory found its file's copy lock held.
    pub(crate) static WAITING: parking_lot::Mutex<Vec<String>> = parking_lot::Mutex::new(Vec::new());

    pub(super) fn note_waiting(primary: &super::LocalStorageProvider) {
        WAITING.lock().push(primary.get_location().unwrap_or_default());
    }

    pub(crate) fn waiting_in(location: &str) -> usize {
        WAITING.lock().iter().filter(|l| *l == location).count()
    }

    pub(super) fn cut_off(primary: &super::LocalStorageProvider) -> bool {
        let location = primary.get_location().unwrap_or_default();
        let mut armed = CUT_OFF_COPY.lock();
        match armed.iter().position(|l| *l == location) {
            Some(i) => {
                armed.swap_remove(i);
                true
            }
            None => false,
        }
    }
}

#[cfg(test)]
pub(crate) use pending::waiting_in as pending_copies_in;

#[cfg(test)]
#[path = "mirror_tests.rs"]
mod tests;
