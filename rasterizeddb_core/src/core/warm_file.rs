//! `<kind>.warm`: state a clean stop hands to the next start, for state no
//! table's rows can give back: the Redis-protocol cache
//! (`--kv-warm-restart`) and the statement statistics
//! (`--stats-warm-restart`).
//!
//! ```text
//! "RDBWARM1"  format u32  kind u16  header_len u16
//! mark u64  database identity 16 bytes (zero: it has none)  payload_len u64
//! written_by: length u16 + text        for the log only, never compared
//! header crc32c u32
//! payload
//! xxh64 of everything before it u64
//! ```
//!
//! Little-endian. One file per database and kind, in the database's own
//! directory and nowhere else: a database under a customer's key is an
//! encrypted directory, and the root is not one.
//!
//! **Never used twice, never used late.** Nothing in the directory shows that
//! such a file is stale, so it carries a mark every open moves: the
//! transaction id reservation (`db_transactions.next`, `mvcc::status`). An
//! open raises it by a block and a clean stop leaves it, whatever the build:
//! one that knows nothing of these files raises it too. The file holds the
//! mark as the stop left it, and is used only by an open that resumes at
//! exactly that mark. It is also unlinked, durably, before its content is.
//! Anything else about it that is not as expected (its format, its database,
//! its length, a checksum) deletes it, says so in one line, and the state
//! starts empty, as it does without the file.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::core::database::identity;
use crate::core::hash::Xxh64;
use crate::core::hash::crc32c::crc32c;

const MAGIC: &[u8; 8] = b"RDBWARM1";
const FORMAT: u32 = 1;
/// The header without its text: up to `written_by`'s length, and the crc32c.
const FIXED: usize = 8 + 4 + 2 + 2 + 8 + 16 + 8 + 2 + 4;
/// Longest `written_by` a header is read with.
const MAX_WRITTEN_BY: usize = 256;
const FOOTER: u64 = 8;
const WRITTEN_BY: &str = concat!("rasterizeddb ", env!("CARGO_PKG_VERSION"));

/// How long a stop spends on these files, all databases together. They only
/// save time after the start; the log's checkpoint, which follows them, has
/// to fit the service manager's stop timeout as well.
const STOP_BUDGET: Duration = Duration::from_secs(20);
/// Databases written at once.
const PARALLEL: usize = 16;
/// Free space a file of any size worth asking about leaves on the disk,
/// where no write floor (`--write-min-free`) says more.
const LEAVE_FREE: u64 = 1 << 30;
const ASK_FROM: u64 = 16 << 20;

/// The ends of the names, for the lists of what no copy of a database takes.
pub const SUFFIXES: [&str; 2] = [".warm", ".warm.tmp"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum Kind {
    /// The cache, as its snapshot's stream (`kv_cache::snapshot`).
    KvCache = 1,
    /// `query_stats`' totals per statement shape.
    Statements = 2,
}

impl Kind {
    pub fn file_name(self) -> &'static str {
        match self {
            Kind::KvCache => "kv.warm",
            Kind::Statements => "stats.warm",
        }
    }

    fn temp_name(self) -> &'static str {
        match self {
            Kind::KvCache => "kv.warm.tmp",
            Kind::Statements => "stats.warm.tmp",
        }
    }
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

fn header(kind: Kind, mark: u64, identity: &[u8; 16], payload_len: u64) -> Vec<u8> {
    let len = FIXED + WRITTEN_BY.len();
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&FORMAT.to_le_bytes());
    out.extend_from_slice(&(kind as u16).to_le_bytes());
    out.extend_from_slice(&(len as u16).to_le_bytes());
    out.extend_from_slice(&mark.to_le_bytes());
    out.extend_from_slice(identity);
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&(WRITTEN_BY.len() as u16).to_le_bytes());
    out.extend_from_slice(WRITTEN_BY.as_bytes());
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    debug_assert_eq!(out.len(), len);
    out
}

fn in_time(until: Instant) -> io::Result<()> {
    if Instant::now() >= until {
        return Err(io::Error::new(io::ErrorKind::TimedOut, "writing it takes longer than a stop may"));
    }
    Ok(())
}

/// Counts what passes, and stops at `until`: under a `BufWriter`, so the
/// clock is read once per buffer.
struct Timed<'f> {
    file: &'f File,
    bytes: u64,
    until: Instant,
}

impl Write for Timed<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        in_time(self.until)?;
        let mut file = self.file;
        let n = file.write(buf)?;
        self.bytes += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Writes `dir`'s file of `kind` with what `payload` writes, durably, or
/// leaves none. `estimate` is about how many bytes that is.
pub fn write<T>(
    dir: &Path,
    kind: Kind,
    mark: u64,
    estimate: u64,
    until: Instant,
    payload: impl FnOnce(&mut dyn Write) -> io::Result<T>,
) -> io::Result<T> {
    let (target, temp) = (dir.join(kind.file_name()), dir.join(kind.temp_name()));
    if estimate >= ASK_FROM
        && let Some(free) = crate::core::write_floor::available_bytes(&dir.to_string_lossy())
    {
        let floor = crate::core::write_floor::stats().map_or(LEAVE_FREE, |(floor, _, _)| floor);
        if free.saturating_sub(estimate) < floor {
            return Err(io::Error::new(io::ErrorKind::StorageFull, "the disk has too little free space for it"));
        }
    }
    let written = write_to(dir, &temp, &target, kind, mark, until, payload);
    if written.is_err() {
        // The target too: its rename may have happened and its sync failed.
        let _ = fs::remove_file(&temp);
        let _ = fs::remove_file(&target);
    }
    written
}

fn write_to<T>(
    dir: &Path,
    temp: &Path,
    target: &Path,
    kind: Kind,
    mark: u64,
    until: Instant,
    payload: impl FnOnce(&mut dyn Write) -> io::Result<T>,
) -> io::Result<T> {
    let identity = identity::read(dir)?.unwrap_or([0; 16]);
    match fs::remove_file(temp) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(temp)?;

    // The payload's length is known once it is written, so the header is
    // written twice, the same length each time.
    file.write_all(&header(kind, mark, &identity, 0))?;
    let (made, payload_len) = {
        let mut out = BufWriter::with_capacity(1 << 20, Timed { file: &file, bytes: 0, until });
        let made = payload(&mut out)?;
        out.flush()?;
        (made, out.get_ref().bytes)
    };
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header(kind, mark, &identity, payload_len))?;

    // The checksum covers the header, so it is read back, from the page
    // cache.
    file.seek(SeekFrom::Start(0))?;
    let mut hash = Xxh64::new(0);
    let mut buf = vec![0u8; 1 << 20];
    let mut read = 0u64;
    loop {
        in_time(until)?;
        let n = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        hash.update(&buf[..n]);
        read += n as u64;
    }
    if read != (FIXED + WRITTEN_BY.len()) as u64 + payload_len {
        return Err(io::Error::other("it reads back with another length than was written"));
    }
    file.write_all(&hash.digest().to_le_bytes())?;
    drop(file);
    crate::core::sync_path::replace_durably("warm_file", temp, target)?;
    Ok(made)
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// A file whose header fits this open. Its content is not checked yet, nor
/// has it been used: [`Found::take`] does both.
pub struct Found {
    path: PathBuf,
    file: File,
    header_len: u64,
    payload_len: u64,
    written_by: String,
}

/// `dir`'s file of `kind`, if it is this open's: `opened_at` is where the
/// database's transaction ids resume (`TransactionManager::opened_at`). One
/// that is not is deleted, as is what a stop cut short left.
pub fn find(dir: &Path, kind: Kind, opened_at: u64) -> Option<Found> {
    let _ = fs::remove_file(dir.join(kind.temp_name()));
    let path = dir.join(kind.file_name());
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return None,
        Err(e) => {
            refuse(&path, &e.to_string());
            return None;
        }
    };
    match read_header(dir, &mut file, kind, opened_at) {
        Ok((header_len, payload_len, written_by)) => Some(Found { path, file, header_len, payload_len, written_by }),
        Err(why) => {
            drop(file);
            refuse(&path, &why);
            None
        }
    }
}

/// Deletes `dir`'s file of `kind`: its switch is off, so what an earlier run
/// left must not wait for the one that turns it on again.
pub fn discard(dir: &Path, kind: Kind) {
    let _ = fs::remove_file(dir.join(kind.temp_name()));
    let _ = fs::remove_file(dir.join(kind.file_name()));
}

fn refuse(path: &Path, why: &str) {
    log::info!("{} is not used, and its state starts empty: {why}", path.display());
    if let Err(e) = fs::remove_file(path)
        && e.kind() != io::ErrorKind::NotFound
    {
        log::warn!("{} could not be deleted: {e}", path.display());
    }
}

fn read_header(dir: &Path, file: &mut File, kind: Kind, opened_at: u64) -> Result<(u64, u64, String), String> {
    let cut = |_: io::Error| "it is cut short".to_string();
    let mut bytes = vec![0u8; 16];
    file.read_exact(&mut bytes).map_err(cut)?;
    if &bytes[..8] != MAGIC || bytes[8..12] != FORMAT.to_le_bytes() {
        return Err("another build wrote it, in a format this one does not read".into());
    }
    if bytes[12..14] != (kind as u16).to_le_bytes() {
        return Err("it holds another kind of state than its name says".into());
    }
    let len = u16::from_le_bytes([bytes[14], bytes[15]]) as usize;
    if !(FIXED..=FIXED + MAX_WRITTEN_BY).contains(&len) {
        return Err("its header is damaged".into());
    }
    bytes.resize(len, 0);
    file.read_exact(&mut bytes[16..]).map_err(cut)?;
    let (covered, crc) = bytes.split_at(len - 4);
    if crc != crc32c(covered).to_le_bytes() {
        return Err("its header is damaged".into());
    }
    let u64_at = |at: usize| u64::from_le_bytes(covered[at..at + 8].try_into().expect("eight bytes"));
    let (mark, payload_len) = (u64_at(16), u64_at(40));
    let said = u16::from_le_bytes([covered[48], covered[49]]) as usize;
    if said != covered.len() - 50 {
        return Err("its header is damaged".into());
    }
    let written_by = String::from_utf8_lossy(&covered[50..]).into_owned();
    if mark != opened_at {
        return Err(format!(
            "the database was opened since it was written (at transaction id {mark}; this start is at {opened_at})"
        ));
    }
    let identity = identity::read(dir).map_err(|e| e.to_string())?.unwrap_or([0; 16]);
    if covered[24..40] != identity {
        return Err("it is another database's".into());
    }
    let on_disk = file.metadata().map_err(|e| e.to_string())?.len();
    if Some(on_disk) != payload_len.checked_add(len as u64 + FOOTER) {
        return Err("it is not as long as it says".into());
    }
    Ok((len as u64, payload_len, written_by))
}

impl Found {
    pub fn payload_len(&self) -> u64 {
        self.payload_len
    }

    pub fn written_by(&self) -> &str {
        &self.written_by
    }

    /// Checks the whole file, deletes it durably, and only then gives its
    /// payload to read. `None` when either did not succeed.
    pub fn take(mut self) -> Option<io::Take<File>> {
        match self.checked() {
            Ok(()) => {}
            Err(why) => {
                refuse(&self.path, &why);
                return None;
            }
        }
        let gone = fs::remove_file(&self.path).and_then(|()| crate::core::wal::sync_parent_dir(&self.path));
        if let Err(e) = gone {
            log::warn!("{} is not used, and its state starts empty: it could not be deleted first: {e}", self.path.display());
            return None;
        }
        self.file.seek(SeekFrom::Start(self.header_len)).ok()?;
        Some(self.file.take(self.payload_len))
    }

    fn checked(&mut self) -> Result<(), String> {
        let read = |e: io::Error| format!("it could not be read: {e}");
        self.file.seek(SeekFrom::Start(0)).map_err(read)?;
        let mut left = self.header_len + self.payload_len;
        let mut hash = Xxh64::new(0);
        let mut buf = vec![0u8; 1 << 20];
        while left > 0 {
            let n = left.min(buf.len() as u64) as usize;
            self.file.read_exact(&mut buf[..n]).map_err(read)?;
            hash.update(&buf[..n]);
            left -= n as u64;
        }
        let mut footer = [0u8; FOOTER as usize];
        self.file.read_exact(&mut footer).map_err(read)?;
        if hash.digest() != u64::from_le_bytes(footer) {
            return Err("its checksum does not match its content".into());
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The stop
// ---------------------------------------------------------------------------

/// A database this process has open on disk. Held by the database, so a
/// dropped one is not written for.
pub struct Opened {
    dir: PathBuf,
    #[cfg_attr(not(feature = "query_stats"), allow(dead_code))]
    name: String,
    #[cfg(feature = "kv_cache")]
    kv: crate::core::kv_cache::KvCacheHandle,
}

static OPEN: Mutex<Vec<Weak<Opened>>> = Mutex::new(Vec::new());

/// Registers the database `name` in `dir` for the stop. The last one opened
/// in a directory is the one written for: a connection can keep a dropped
/// database's stores alive while another is made under its name, whose
/// directory must not be given the old one's keys.
pub fn register(dir: &str, name: &str, #[cfg(feature = "kv_cache")] kv: crate::core::kv_cache::KvCacheHandle) -> Arc<Opened> {
    let opened = Arc::new(Opened {
        dir: PathBuf::from(dir),
        name: name.to_string(),
        #[cfg(feature = "kv_cache")]
        kv,
    });
    let mut open = OPEN.lock();
    open.retain(|w| w.upgrade().is_some_and(|o| o.dir != opened.dir));
    open.push(Arc::downgrade(&opened));
    opened
}

/// Writes every open database's files, for the process's clean stop: after
/// the sessions and the background writers have ended, before the log's last
/// checkpoint. Bounded by [`STOP_BUDGET`]; what does not succeed is logged,
/// and starts empty.
pub fn write_all_at_stop() {
    let open: Vec<Arc<Opened>> = OPEN.lock().iter().filter_map(Weak::upgrade).collect();
    write_for(open);
}

fn write_for(open: Vec<Arc<Opened>>) {
    if open.is_empty() {
        return;
    }
    let until = Instant::now() + STOP_BUDGET;
    // Every store is closed before the first is read (`KvCacheHandle::close`).
    // With `--kv-persist` they have their snapshot.
    #[cfg(feature = "kv_cache")]
    let kv: Vec<bool> = {
        let wanted = crate::core::kv_cache::warm_restart() && !crate::core::kv_cache::persist();
        let by = Instant::now() + crate::core::kv_cache::CLOSE_WAIT;
        open.iter().map(|o| wanted && o.kv.close(by)).collect()
    };
    #[cfg(feature = "query_stats")]
    let stats = {
        let mut by_name: std::collections::HashMap<String, Vec<crate::core::query_stats::Aggregate>> = Default::default();
        if crate::core::query_stats::warm_restart() {
            for a in crate::core::query_stats::aggregated() {
                by_name.entry(a.database.clone()).or_default().push(a);
            }
        }
        by_name
    };

    let next = std::sync::atomic::AtomicUsize::new(0);
    let work = || {
        while let Some((_i, o)) = {
            let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            open.get(i).map(|o| (i, o))
        } {
            #[cfg(feature = "kv_cache")]
            let keys = kv[_i] && !o.kv.nothing_to_hand_over();
            #[cfg(not(feature = "kv_cache"))]
            let keys = false;
            #[cfg(feature = "query_stats")]
            let shapes = stats.get(&o.name);
            #[cfg(not(feature = "query_stats"))]
            let shapes: Option<&()> = None;
            if !keys && shapes.is_none() {
                continue;
            }
            let status = o.dir.join("db_transactions.status");
            let Some(mark) = crate::core::mvcc::status::read_reservation(&status) else {
                continue;
            };
            #[cfg(feature = "kv_cache")]
            if keys {
                o.kv.write_warm(&o.dir, mark, until);
            }
            #[cfg(feature = "query_stats")]
            if let Some(shapes) = shapes {
                crate::core::query_stats::write_warm(&o.dir, mark, until, shapes);
            }
        }
    };
    std::thread::scope(|scope| {
        for _ in 1..open.len().min(PARALLEL) {
            // One that cannot be started is one fewer; this thread works too.
            let _ = std::thread::Builder::new().name("rdb-warm".into()).spawn_scoped(scope, &work);
        }
        work();
    });
}

/// [`write_all_at_stop`] for the databases of one test: the registry is the
/// process's, and another test's stores must not be closed.
#[cfg(test)]
pub(crate) fn write_at_stop(opened: &Arc<Opened>) {
    write_for(vec![opened.clone()]);
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARK: u64 = 65_538;

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    fn written(dir: &Path, payload: &[u8]) {
        write(dir, Kind::KvCache, MARK, payload.len() as u64, soon(), |w| w.write_all(payload)).unwrap();
    }

    fn read(dir: &Path, mark: u64) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        find(dir, Kind::KvCache, mark)?.take()?.read_to_end(&mut out).unwrap();
        Some(out)
    }

    #[test]
    fn a_file_is_read_once_and_gone_before_it_is() {
        let dir = tempfile::tempdir().unwrap();
        // Past the write buffer, and not a multiple of it.
        let payload: Vec<u8> = (0..(5usize << 19) + 13).map(|i| (i * 7) as u8).collect();
        written(dir.path(), &payload);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.path().join("kv.warm")).unwrap().permissions().mode();
            // Some volumes keep no modes and show every file as 755.
            assert!(mode & 0o777 == 0o600 || mode & 0o777 == 0o755 || mode & 0o777 == 0o777, "{mode:o}");
        }
        assert!(!dir.path().join("kv.warm.tmp").exists());
        let found = find(dir.path(), Kind::KvCache, MARK).expect("this start's file");
        assert_eq!(found.payload_len(), payload.len() as u64);
        assert_eq!(found.written_by(), WRITTEN_BY);
        let mut taken = found.take().expect("a whole file");
        assert!(!dir.path().join("kv.warm").exists(), "it is unlinked before its content is used");
        let mut out = Vec::new();
        taken.read_to_end(&mut out).unwrap();
        assert!(out == payload);
        assert!(read(dir.path(), MARK).is_none(), "used twice");
    }

    #[test]
    fn an_empty_payload_is_a_file_too() {
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), b"");
        assert_eq!(read(dir.path(), MARK).as_deref(), Some(&b""[..]));
    }

    #[test]
    fn another_mark_kind_or_database_is_refused_and_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kv.warm");
        for mark in [MARK - 1, MARK + 1, MARK + 65_536, 0] {
            written(dir.path(), b"state");
            assert!(read(dir.path(), mark).is_none());
            assert!(!path.exists(), "a refused file is deleted");
        }
        written(dir.path(), b"state");
        fs::rename(&path, dir.path().join("stats.warm")).unwrap();
        assert!(find(dir.path(), Kind::Statements, MARK).is_none());
        // The directory now holds another database than it was written for.
        written(dir.path(), b"state");
        identity::ensure(dir.path()).unwrap();
        assert!(read(dir.path(), MARK).is_none());
        written(dir.path(), b"state");
        assert_eq!(read(dir.path(), MARK).as_deref(), Some(&b"state"[..]), "its own identity");
    }

    /// Every byte of the file is covered: by the header's checks or by the
    /// checksum over all of it. Mutation: skip `checked` in `take`.
    #[test]
    fn a_file_with_any_byte_changed_or_missing_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kv.warm");
        written(dir.path(), b"the payload");
        let whole = fs::read(&path).unwrap();
        for at in 0..whole.len() {
            let mut bytes = whole.clone();
            bytes[at] ^= 0x20;
            fs::write(&path, &bytes).unwrap();
            assert!(read(dir.path(), MARK).is_none(), "byte {at} changed");
            assert!(!path.exists(), "byte {at}: not deleted");
        }
        for len in 0..whole.len() {
            fs::write(&path, &whole[..len]).unwrap();
            assert!(read(dir.path(), MARK).is_none(), "cut to {len}");
        }
        let mut longer = whole.clone();
        longer.push(0);
        fs::write(&path, &longer).unwrap();
        assert!(read(dir.path(), MARK).is_none(), "a byte more");
        fs::write(&path, &whole).unwrap();
        assert_eq!(read(dir.path(), MARK).as_deref(), Some(&b"the payload"[..]));
    }

    #[test]
    fn a_write_that_fails_or_runs_late_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let failed = write(dir.path(), Kind::KvCache, MARK, 0, soon(), |w| {
            w.write_all(b"half")?;
            Err::<(), _>(io::Error::other("the other half"))
        });
        assert!(failed.is_err());
        let late = write(dir.path(), Kind::KvCache, MARK, 0, Instant::now(), |w| w.write_all(b"state"));
        assert_eq!(late.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        // What a kill in between leaves goes at the next open.
        fs::write(dir.path().join("kv.warm.tmp"), b"half").unwrap();
        assert!(find(dir.path(), Kind::KvCache, MARK).is_none());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// The bytes other builds read. A change here needs a new `FORMAT`.
    #[test]
    fn the_header_is_as_documented() {
        let h = header(Kind::Statements, 7, &[9; 16], 11);
        assert_eq!(&h[..8], b"RDBWARM1");
        assert_eq!(h[8..14], [1, 0, 0, 0, 2, 0]);
        assert_eq!(u16::from_le_bytes([h[14], h[15]]) as usize, h.len());
        assert_eq!(h[16..24], 7u64.to_le_bytes());
        assert_eq!(h[24..40], [9; 16]);
        assert_eq!(h[40..48], 11u64.to_le_bytes());
        assert_eq!(u16::from_le_bytes([h[48], h[49]]) as usize, WRITTEN_BY.len());
        assert_eq!(h[h.len() - 4..], crc32c(&h[..h.len() - 4]).to_le_bytes());
    }
}
