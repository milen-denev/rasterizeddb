use std::{
    cmp::min,
    io::{self, ErrorKind, SeekFrom},
    path::{Path, PathBuf},
    sync::Arc as StdArc,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

use crossbeam_utils::sync::{ShardedLock, ShardedLockReadGuard, ShardedLockWriteGuard};

/// A buffer's lock: sharded by reading thread, so the scan workers reading
/// one statement's relation row by row (`RowWriter::try_write` takes the
/// lock per row) do not all bounce one reader count between their cores. A
/// writer takes every shard. TPC-H Q21's probe over its keyed relations
/// spent a third of its time in that one lock's slow path.
type Shared = ShardedLock<Vec<u8>>;

#[inline(always)]
fn shared_read(lock: &Shared) -> ShardedLockReadGuard<'_, Vec<u8>> {
    lock.read().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[inline(always)]
fn shared_write(lock: &Shared) -> ShardedLockWriteGuard<'_, Vec<u8>> {
    lock.write().unwrap_or_else(std::sync::PoisonError::into_inner)
}
use rand::Rng;
use rclite::Arc;

use super::traits::StorageIO;

/// The named buffers one in-memory database is made of.
///
/// `create_new` is how every caller opens a sibling file, and for the file
/// backend two handles to the same name see the same bytes. The in-memory
/// backend has to match that, or a write through one handle is invisible to
/// another — which is what silently discarded every schema change, since
/// `TableSchema::add_field` writes through a handle it opens itself.
///
/// The registry is per family rather than global: a provider created by
/// `new` starts a fresh one and every handle derived from it shares it, so two
/// in-memory databases in one process stay isolated even when their tables have
/// the same names.
type BufferRegistry = Arc<dashmap::DashMap<String, Arc<Shared>>>;

/// One buffer per file, behind a reader-writer lock.
///
/// It was an exclusive mutex taken for every read. Several scan workers
/// reading one table then took turns on it, and the hand-off between them
/// parks the waiting OS threads — tokio workers, all of them at once: a point
/// read on an unrelated table waited 4–6 s for a worker to come free
/// (`latency_bench` in its in-memory mode). Reads now share the lock; writes,
/// appends, truncation and the drop-clear take it exclusively, and each of
/// those is one copy long. Every operation is still atomic with respect to
/// every other, so nothing a caller can observe changed except that
/// concurrent reads no longer wait for each other.
pub struct MemoryStorageProvider {
    buf: Arc<Shared>,
    dropped: Arc<AtomicBool>,
    random_u32: u32,
    name: String,
    registry: BufferRegistry,
    /// Where this family's table keeps its definition on disk, for a table
    /// placed on `memory:` in a database that has a directory. `None` for
    /// everything else in memory (an in-memory database, a statement's own
    /// relation), which keeps nothing.
    definition: Option<StdArc<DefinitionSink>>,
    /// Whether this handle's buffer is one of the definition's files: the
    /// one check a write pays.
    defines: bool,
}

/// Extension of the file a `memory:` table's definition is kept in, beside
/// the catalogue: `<table>.memdef`.
pub const DEFINITION_EXTENSION: &str = "memdef";

/// The file `table`'s definition is kept in, in the database directory `dir`.
pub fn definition_path(dir: &Path, table: &str) -> PathBuf {
    dir.join(format!("{table}.{DEFINITION_EXTENSION}"))
}

const DEFINITION_MAGIC: &[u8; 8] = b"RDBMDEF1";

/// The suffix of `file` when it is one of `table`'s definition files: its
/// schema file or a schema sidecar (`_schema_` and an upper-case tag, as
/// `database::table_owns_file` reads one). The rows, the pointers, the id
/// sequence and the filter are not: they describe rows, and the rows go
/// with the process.
fn definition_suffix<'a>(table: &str, file: &'a str) -> Option<&'a str> {
    let rest = file.strip_prefix(table)?;
    if rest == "_schema.db" {
        return Some(rest);
    }
    let tag = rest.strip_prefix("_schema_")?.strip_suffix(".db")?;
    (!tag.is_empty() && tag.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())).then_some(rest)
}

/// The durable copy of one `memory:` table's definition.
///
/// A table placed on `memory:` used to lose its schema with its rows: the
/// catalogue row and the placement survived a restart, the schema buffers did
/// not, and the table came back as a name nothing could open, create over
/// cleanly, or drop. The rows are meant to go; the table is not.
///
/// So the buffers that define the table (its schema file and every schema
/// sidecar: columns, keys, defaults, checks, index declarations) are mirrored
/// into one file in the database's directory, rewritten whole after each
/// change to any of them: a temporary file, synced, renamed over the old one,
/// and the directory synced. A cut leaves the old file or the new one. A
/// family built with `load` reads it back, so the seed of a `memory:` table
/// holds its definition from the moment it exists, as a directory's holds
/// its files, and everything that copies, discards or opens a table's files
/// through a seed (a rename, an ALTER's backup and its recovery, a move, a
/// drop) carries the definition without knowing about it.
///
/// Layout, little-endian: the magic `RDBMDEF1`; a `u32` count; per file a
/// `u16` suffix length, the suffix (the file's name less the table's, so the
/// bytes do not name the table), a `u64` length and the bytes; then a CRC-32
/// of everything before it.
pub struct DefinitionSink {
    path: PathBuf,
    table: String,
    /// Holds in force ([`DefinitionHold`]): changes under one are written
    /// once, when the last ends.
    held: AtomicUsize,
    /// A change not yet on disk.
    dirty: AtomicBool,
    /// One writer of the file at a time.
    writing: parking_lot::Mutex<()>,
    /// The last write's failure, until one succeeds.
    failed: parking_lot::Mutex<Option<String>>,
    /// The file was there when the family was built and could not be read
    /// at all (not: read and found damaged). The definition may be whole on
    /// disk, so nothing is concluded from the buffers being empty.
    unread: bool,
}

impl DefinitionSink {
    fn encode(files: &[(String, Vec<u8>)]) -> Vec<u8> {
        let mut out = Vec::with_capacity(16 + files.iter().map(|(s, b)| s.len() + b.len() + 10).sum::<usize>());
        out.extend_from_slice(DEFINITION_MAGIC);
        out.extend_from_slice(&(files.len() as u32).to_le_bytes());
        for (suffix, bytes) in files {
            out.extend_from_slice(&(suffix.len() as u16).to_le_bytes());
            out.extend_from_slice(suffix.as_bytes());
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        let sum = crc32fast::hash(&out);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    /// The files a definition file holds, each as its suffix and bytes;
    /// `None` for anything not exactly one definition.
    fn decode(bytes: &[u8]) -> Option<Vec<(String, Vec<u8>)>> {
        let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
        if crc32fast::hash(body).to_le_bytes() != sum {
            return None;
        }
        let mut rest = body.strip_prefix(DEFINITION_MAGIC.as_slice())?;
        let mut take = |n: usize| -> Option<&[u8]> {
            let (head, tail) = rest.split_at_checked(n)?;
            rest = tail;
            Some(head)
        };
        let count = u32::from_le_bytes(take(4)?.try_into().ok()?);
        let mut files = Vec::new();
        for _ in 0..count {
            let suffix_len = u16::from_le_bytes(take(2)?.try_into().ok()?) as usize;
            let suffix = String::from_utf8(take(suffix_len)?.to_vec()).ok()?;
            let len = usize::try_from(u64::from_le_bytes(take(8)?.try_into().ok()?)).ok()?;
            files.push((suffix, take(len)?.to_vec()));
        }
        rest.is_empty().then_some(files)
    }

    /// Reads the definition file: `Ok(None)` when there is none.
    fn read(path: &Path) -> io::Result<Option<Vec<(String, Vec<u8>)>>> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        Self::decode(&bytes).map(Some).ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidData,
                format!("{} is not a whole table definition", path.display()),
            )
        })
    }

    fn remove(path: &Path) -> io::Result<()> {
        match std::fs::remove_file(path) {
            Ok(()) => crate::core::wal::sync_parent_dir(path),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Writes what `registry` holds of the definition now, or removes the
    /// file when it holds nothing of it (the table was dropped, or moved
    /// away).
    fn write(&self, registry: &BufferRegistry) -> io::Result<()> {
        use std::io::Write;
        let _one = self.writing.lock();
        // Cleared before the buffers are read: a change after this point is
        // either read below or written by its own call, which waits on the
        // lock above.
        self.dirty.store(false, Ordering::Release);
        let mut files: Vec<(String, Vec<u8>)> = Vec::new();
        for entry in registry.iter() {
            let Some(suffix) = definition_suffix(&self.table, entry.key()) else {
                continue;
            };
            let bytes = shared_read(entry.value());
            // A sidecar opened and never written: not a file yet.
            if !bytes.is_empty() {
                files.push((suffix.to_string(), bytes.clone()));
            }
        }
        files.sort();
        let done = if files.is_empty() {
            Self::remove(&self.path)
        } else {
            let temp = self.path.with_extension(format!("{DEFINITION_EXTENSION}.tmp"));
            (|| {
                let mut file = std::fs::File::create(&temp)?;
                file.write_all(&Self::encode(&files))?;
                file.sync_all()?;
                drop(file);
                std::fs::rename(&temp, &self.path)?;
                crate::core::wal::sync_parent_dir(&self.path)
            })()
        };
        match &done {
            Ok(()) => *self.failed.lock() = None,
            Err(e) => {
                log::error!(
                    "The definition of in-memory table '{}' could not be written to {}: {}; \
                     a restart would bring the table back as it was before this change",
                    self.table,
                    self.path.display(),
                    e
                );
                *self.failed.lock() = Some(e.to_string());
            }
        }
        done
    }

    /// A definition buffer changed: written now, or when the hold ends.
    fn changed(&self, registry: &BufferRegistry) {
        if self.held.load(Ordering::Acquire) > 0 {
            self.dirty.store(true, Ordering::Release);
            // A hold that ended between the two: nobody is left to write it.
            if self.held.load(Ordering::Acquire) > 0 {
                return;
            }
        }
        let _ = self.write(registry);
    }

    /// Whether everything changed so far is on disk, writing what is not
    /// (a change whose write failed is tried again). Under a hold: yes, as
    /// far as can be said; the hold's end writes.
    fn settle(&self, registry: &BufferRegistry) -> io::Result<()> {
        if self.held.load(Ordering::Acquire) > 0 {
            return Ok(());
        }
        if self.dirty.load(Ordering::Acquire) || self.failed.lock().is_some() {
            return self.write(registry);
        }
        Ok(())
    }
}

/// While one of these lives, changes to its table's definition are not
/// written one by one: the definition is written once, when the last hold
/// ends, with every change made under it. What makes a statement's several
/// sidecar writes one change on disk (`SidecarWrites::commit`), and a copy or
/// a sweep of a table's files one write rather than one per file.
pub struct DefinitionHold {
    sink: StdArc<DefinitionSink>,
    registry: BufferRegistry,
}

impl Drop for DefinitionHold {
    fn drop(&mut self) {
        if self.sink.held.fetch_sub(1, Ordering::AcqRel) == 1 && self.sink.dirty.load(Ordering::Acquire) {
            // Its failure is kept (`failed`), for the next `commit_durable`
            // through a definition file to report.
            let _ = self.sink.write(&self.registry);
        }
    }
}

impl Clone for MemoryStorageProvider {
    fn clone(&self) -> Self {
        Self {
            buf: self.buf.clone(),
            dropped: self.dropped.clone(),
            random_u32: self.random_u32,
            name: self.name.clone(),
            registry: self.registry.clone(),
            definition: self.definition.clone(),
            defines: self.defines,
        }
    }
}

impl MemoryStorageProvider {
    pub fn new(name: &str) -> MemoryStorageProvider {
        let buf = Arc::new(Shared::new(Vec::new()));
        let registry: BufferRegistry = Arc::new(dashmap::DashMap::new());
        registry.insert(name.to_string(), buf.clone());

        MemoryStorageProvider {
            buf,
            dropped: Arc::new(AtomicBool::new(false)),
            random_u32: rand::rng().next_u32(),
            name: name.to_string(),
            registry,
            definition: None,
            defines: false,
        }
    }

    /// One buffer that holds `bytes`: rows made in memory for a scan of them.
    #[cfg(feature = "columnar")]
    pub(crate) fn holding(name: &str, bytes: Vec<u8>) -> MemoryStorageProvider {
        let buf = Arc::new(Shared::new(bytes));
        MemoryStorageProvider {
            buf,
            dropped: Arc::new(AtomicBool::new(false)),
            random_u32: rand::rng().next_u32(),
            name: name.to_string(),
            registry: Arc::new(dashmap::DashMap::new()),
            definition: None,
            defines: false,
        }
    }

    /// A family for `table`, placed on `memory:` in the database at `dir`:
    /// its rows live and die with the process, its definition is kept in
    /// [`definition_path`] (see [`DefinitionSink`]).
    ///
    /// With `load`, the family starts with the definition that file holds:
    /// what opening a table that already exists needs. Without, the file is
    /// removed: the family is for a table arriving on `memory:` now (a
    /// move's destination), and a file under its name is nobody's.
    pub fn new_defined(name: &str, table: &str, dir: &Path, load: bool) -> MemoryStorageProvider {
        let mut provider = Self::new(name);
        let path = definition_path(dir, table);
        let mut unread = false;
        if load {
            match DefinitionSink::read(&path) {
                Ok(Some(files)) => {
                    for (suffix, bytes) in files {
                        provider
                            .registry
                            .insert(format!("{table}{suffix}"), Arc::new(Shared::new(bytes)));
                    }
                }
                Ok(None) => {}
                // Written whole by a rename over it, so never torn by a cut:
                // one that does not parse is damaged or not ours, and holds
                // no definition.
                Err(e) if e.kind() == ErrorKind::InvalidData => {
                    log::warn!("in-memory table '{table}': {e}; it is not used")
                }
                Err(e) => {
                    log::error!(
                        "in-memory table '{table}': its definition {} could not be read: {e}",
                        path.display()
                    );
                    unread = true;
                }
            }
        } else if let Err(e) = DefinitionSink::remove(&path) {
            log::warn!("in-memory table '{table}': a stale definition could not be removed: {e}");
        }
        provider.defines = definition_suffix(table, name).is_some();
        provider.definition = Some(StdArc::new(DefinitionSink {
            path,
            table: table.to_string(),
            held: AtomicUsize::new(0),
            dirty: AtomicBool::new(false),
            writing: parking_lot::Mutex::new(()),
            failed: parking_lot::Mutex::new(None),
            unread,
        }));
        provider
    }

    /// Whether this family keeps a table's definition on disk and was built
    /// from whatever that file held (nothing, when there was none or it was
    /// damaged). False as well when the file could not be read at all: then
    /// the buffers say nothing about what is on disk.
    pub(crate) fn definition_was_read(&self) -> bool {
        self.definition.as_ref().is_some_and(|sink| !sink.unread)
    }

    /// After a change to this handle's buffer: the definition's copy on disk
    /// follows, when the buffer is part of one.
    #[inline(always)]
    fn changed(&self) {
        if self.defines
            && let Some(sink) = &self.definition
        {
            sink.changed(&self.registry);
        }
    }

    #[inline(always)]
    fn maybe_clear_dropped(&self, buf: &mut Vec<u8>) {
        if self.dropped.swap(false, Ordering::AcqRel) {
            buf.clear();
        }
    }

    /// Exclusive access, with a pending drop applied first.
    #[inline(always)]
    fn write_guard(&self) -> ShardedLockWriteGuard<'_, Vec<u8>> {
        let mut guard = shared_write(&self.buf);
        self.maybe_clear_dropped(&mut guard);
        guard
    }

    /// Shared access. A pending drop is applied under the write lock first —
    /// a reader must not see bytes this handle has already dropped — and only
    /// then is the read lock taken. The flag is almost never set, so the
    /// common path is a single shared acquisition.
    #[inline(always)]
    fn read_guard(&self) -> ShardedLockReadGuard<'_, Vec<u8>> {
        if self.dropped.load(Ordering::Acquire) {
            drop(self.write_guard());
        }
        shared_read(&self.buf)
    }

    /// The length of `name` in this provider's registry, without creating it.
    ///
    /// `create_new` registers an empty buffer for a name it has not seen, so
    /// asking that way leaves an entry behind for every file a table never had.
    pub(crate) fn stored_len(&self, name: &str) -> Option<u64> {
        self.registry.get(name).map(|buf| shared_read(&buf).len() as u64)
    }
}

impl StorageIO for MemoryStorageProvider {
    async fn write_data(&self, position: u64, buffer: &[u8]) {
        if buffer.is_empty() {
            return;
        }

        let end = position
            .checked_add(buffer.len() as u64)
            .expect("write would overflow u64");

        let mut buf_guard = self.write_guard();
        let end_usize = end as usize;
        if buf_guard.len() < end_usize {
            buf_guard.resize(end_usize, 0);
        }

        let start = position as usize;
        buf_guard[start..end_usize].copy_from_slice(buffer);
        drop(buf_guard);
        self.changed();
    }

    async fn write_data_seek(&self, seek: std::io::SeekFrom, buffer: &[u8]) {
        match seek {
            SeekFrom::Current(_index) => {
                panic!("Not supported")
            }
            SeekFrom::End(_index) => panic!("Not supported"),
            SeekFrom::Start(index) => {
                self.write_data(index, buffer).await;
            }
        }
    }

    async fn read_data_into_buffer(
        &self,
        position: &mut u64,
        buffer: &mut [u8],
    ) -> Result<(), std::io::Error> {
        if buffer.is_empty() {
            return Ok(());
        }

        let buf_guard = self.read_guard();
        let len = buf_guard.len() as u64;

        if *position >= len {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "Position is past end of buffer",
            ));
        }

        let available = (len - *position) as usize;
        let to_copy = min(buffer.len(), available);

        let start = *position as usize;
        buffer[..to_copy].copy_from_slice(&buf_guard[start..start + to_copy]);
        *position += to_copy as u64;

        if to_copy == buffer.len() {
            Ok(())
        } else {
            Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "Not enough bytes to fill buffer",
            ))
        }
    }

    /// Every read under one shared guard. Without these three the scan of a
    /// statement's relation (`cte::TEMP_TABLE_PREFIX`, memory-backed) took
    /// the async `read_vectored`, one guard per column read, and the scan's
    /// workers fought over the lock word: TPC-H Q20 spent 46% of its time
    /// there. The guard excludes writers, so nothing is torn. `false` when a
    /// read is out of range: the async path reports it, as before.
    #[inline]
    fn try_read_vectored_sync(&self, reads: &mut [(u64, &mut [u8])]) -> bool {
        let bytes = self.read_guard();
        let len = bytes.len() as u64;
        for (pos, buf) in reads.iter() {
            if !buf.is_empty() && pos.checked_add(buf.len() as u64).is_none_or(|end| end > len) {
                return false;
            }
        }
        for (pos, buf) in reads.iter_mut() {
            if !buf.is_empty() {
                let start = *pos as usize;
                buf.copy_from_slice(&bytes[start..start + buf.len()]);
            }
        }
        true
    }

    #[inline]
    fn try_with_resident(&self, read: &mut dyn FnMut(&[u8]) -> bool) -> bool {
        let bytes = self.read_guard();
        read(&bytes[..])
    }

    // Memory is always all of itself.
    #[inline]
    fn try_with_whole_resident(&self, read: &mut dyn FnMut(&[u8]) -> bool) -> bool {
        self.try_with_resident(read)
    }

    fn try_read_cells_sync(&self, rows: &[(u64, u64)], cells: &[(u32, u32)], out: &mut [&mut Vec<u8>]) -> bool {
        if cells.len() != out.len() {
            return false;
        }
        let bytes = self.read_guard();
        let limit = bytes.len() as u64;
        for &(row, _) in rows {
            for &(offset, width) in cells {
                if row.checked_add(offset as u64).and_then(|at| at.checked_add(width as u64)).is_none_or(|end| end > limit) {
                    return false;
                }
            }
        }
        for (buf, &(offset, width)) in out.iter_mut().zip(cells) {
            let (offset, width) = (offset as usize, width as usize);
            buf.reserve(rows.len() * width);
            for &(row, _) in rows {
                let at = row as usize + offset;
                buf.extend_from_slice(&bytes[at..at + width]);
            }
        }
        true
    }

    async fn read_vectored(&self, reads: &mut [(u64, &mut [u8])]) -> Result<(), std::io::Error> {
        // Match `file_sync`: the u64 offsets in `reads` are treated as absolute positions
        // and MUST NOT be mutated as a side-effect of this call.
        for (pos, buf) in reads.iter_mut() {
            let mut p = *pos;
            self.read_data_into_buffer(&mut p, buf).await?;
        }
        Ok(())
    }

    async fn append_data(&self, buffer: &[u8], immediate: bool) {
        let _ = self.append_data_returning_offset(buffer, immediate).await;
    }

    async fn append_data_returning_offset(&self, buffer: &[u8], _immediate: bool) -> u64 {
        let mut buf_guard = self.write_guard();

        // Offset is read under the same lock that performs the append, so
        // concurrent appenders get distinct, accurate offsets.
        let offset = buf_guard.len() as u64;

        if buffer.is_empty() {
            return offset;
        }

        buf_guard.extend_from_slice(buffer);
        drop(buf_guard);
        self.changed();
        offset
    }

    async fn truncate(&self, len: u64) -> Result<(), std::io::Error> {
        let mut buf_guard = self.write_guard();
        let current = buf_guard.len() as u64;
        if len > current {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("truncate to {} would grow a {}-byte buffer", len, current),
            ));
        }
        buf_guard.truncate(len as usize);
        // Hand the pages back rather than keeping a buffer sized to the table's
        // high-water mark for the life of the process.
        buf_guard.shrink_to_fit();
        drop(buf_guard);
        self.changed();
        Ok(())
    }

    /// Nothing to flush for the bytes, which are in memory; for a file of a
    /// table's definition, whether the definition's copy on disk has every
    /// change so far (a write of it that failed is tried again here), so a
    /// DDL that commits through one does not report a change a restart
    /// would undo.
    async fn commit_durable(&self, _token: u64) -> Result<(), std::io::Error> {
        match &self.definition {
            Some(sink) if self.defines => sink.settle(&self.registry),
            _ => Ok(()),
        }
    }

    async fn get_len(&self) -> u64 {
        self.read_guard().len() as u64
    }

    fn exists(location: &str, table_name: &str) -> bool {
        let _location = location;
        let _table_name = table_name;
        true
    }

    async fn verify_data(&self, position: u64, buffer: &[u8]) -> bool {
        let buf_guard = self.read_guard();
        let start = position as usize;
        let end = match start.checked_add(buffer.len()) {
            Some(v) => v,
            None => return false,
        };

        if end > buf_guard.len() {
            return false;
        }

        &buf_guard[start..end] == buffer
    }

    async fn create_temp(&self) -> Self {
        // Deliberately unregistered: a scratch buffer is not a named file, and
        // registering it would let a later `create_new("temp")` find it.
        Self {
            buf: Arc::new(Shared::new(Vec::new())),
            dropped: Arc::new(AtomicBool::new(false)),
            random_u32: rand::rng().next_u32(),
            name: "temp".to_string(),
            registry: self.registry.clone(),
            definition: self.definition.clone(),
            defines: false,
        }
    }

    async fn swap_temp(&self, _temp_io_sync: &mut Self) {
        // Swap the in-memory contents. This intentionally affects all clones
        // (like swapping backing files would for the file-based provider).
        let a_ptr = Arc::as_ptr(&self.buf) as usize;
        let b_ptr = Arc::as_ptr(&_temp_io_sync.buf) as usize;

        if a_ptr == b_ptr {
            return;
        }

        // Locked in address order, as before, so two opposite swaps cannot
        // deadlock.
        if a_ptr < b_ptr {
            let mut a = self.write_guard();
            let mut b = _temp_io_sync.write_guard();
            std::mem::swap(&mut *a, &mut *b);
        } else {
            let mut b = _temp_io_sync.write_guard();
            let mut a = self.write_guard();
            std::mem::swap(&mut *a, &mut *b);
        }
        self.changed();
    }

    fn get_location(&self) -> Option<String> {
        None
    }

    #[allow(refining_impl_trait)]
    async fn create_new(&self, name: String) -> Self {
        // Reopening the same name returns a handle onto the same bytes, the way
        // reopening a file does.
        let buf = self
            .registry
            .entry(name.clone())
            .or_insert_with(|| Arc::new(Shared::new(Vec::new())))
            .clone();

        let defines = self
            .definition
            .as_ref()
            .is_some_and(|sink| definition_suffix(&sink.table, &name).is_some());
        MemoryStorageProvider {
            buf,
            dropped: Arc::new(AtomicBool::new(false)),
            random_u32: rand::rng().next_u32(),
            name,
            registry: self.registry.clone(),
            definition: self.definition.clone(),
            defines,
        }
    }

    fn drop_io(&self) {
        // Sync method in the trait: avoid blocking on the lock.
        // Mark as dropped and lazily clear on the next operation that acquires the lock.
        self.dropped.store(true, Ordering::Release);
        // Forget the name too, so reopening it later starts empty rather than
        // finding the dropped buffer — which is what deleting a file does.
        self.registry.remove(&self.name);
        self.changed();
    }

    fn get_hash(&self) -> u32 {
        self.random_u32
    }

    fn hold_definition(&self) -> Option<DefinitionHold> {
        let sink = self.definition.as_ref()?;
        sink.held.fetch_add(1, Ordering::AcqRel);
        Some(DefinitionHold {
            sink: sink.clone(),
            registry: self.registry.clone(),
        })
    }

    async fn start_service(&self) {}

    fn get_name(&self) -> String {
        self.name.clone()
    }
}

#[cfg(test)]
mod concurrency_tests {
    //! The buffer is behind a reader-writer lock. These pin what that must
    //! not change: appenders get distinct offsets that match where their bytes
    //! landed, readers running alongside them only ever see whole records, and
    //! a dropped handle reads back empty.
    use super::*;

    const RECORD: usize = 64;

    fn record(writer: u8, seq: u32) -> [u8; RECORD] {
        let mut r = [writer; RECORD];
        r[..4].copy_from_slice(&seq.to_le_bytes());
        r
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_appends_and_reads_stay_consistent() {
        let io = MemoryStorageProvider::new("concurrency");
        let per_writer = 2_000u32;
        let mut tasks = Vec::new();
        for w in 0..4u8 {
            let io = io.clone();
            tasks.push(tokio::spawn(async move {
                let mut offsets = Vec::with_capacity(per_writer as usize);
                for seq in 0..per_writer {
                    let rec = record(w + 1, seq);
                    offsets.push((io.append_data_returning_offset(&rec, false).await, rec));
                }
                offsets
            }));
        }
        // Readers alongside: whatever length they see, every whole record in
        // it is one writer's record, never a mix.
        let mut readers = Vec::new();
        for _ in 0..4 {
            let io = io.clone();
            readers.push(tokio::spawn(async move {
                for _ in 0..200 {
                    let len = io.get_len().await as usize;
                    let whole = len / RECORD * RECORD;
                    let mut buf = vec![0u8; whole];
                    let mut at = 0u64;
                    if whole > 0 {
                        io.read_data_into_buffer(&mut at, &mut buf).await.unwrap();
                    }
                    for r in buf.chunks(RECORD) {
                        assert!(r[4..].iter().all(|b| *b == r[RECORD - 1]), "torn record");
                    }
                    tokio::task::yield_now().await;
                }
            }));
        }
        let mut all = Vec::new();
        for t in tasks {
            all.extend(t.await.unwrap());
        }
        for r in readers {
            r.await.unwrap();
        }
        assert_eq!(io.get_len().await as usize, 4 * per_writer as usize * RECORD);
        let mut seen = std::collections::HashSet::new();
        for (offset, rec) in &all {
            assert!(seen.insert(*offset), "offset {offset} handed out twice");
            let mut back = [0u8; RECORD];
            let mut at = *offset;
            io.read_data_into_buffer(&mut at, &mut back).await.unwrap();
            assert_eq!(&back, rec, "bytes at {offset} are not the appender's");
        }
    }

    #[tokio::test]
    async fn a_dropped_handle_reads_back_empty() {
        let io = MemoryStorageProvider::new("dropped");
        io.append_data(b"abcdef", false).await;
        let reader = io.clone();
        io.drop_io();
        assert_eq!(reader.get_len().await, 0);
        let mut buf = [0u8; 3];
        let mut at = 0;
        assert!(reader.read_data_into_buffer(&mut at, &mut buf).await.is_err());
        assert!(!reader.verify_data(0, b"abc").await);
        // Writes after the drop start from empty.
        io.write_data(2, b"xy").await;
        assert_eq!(io.get_len().await, 4);
    }
}

#[cfg(test)]
mod definition_tests {
    //! The file a `memory:` table's definition is kept in: which buffers it
    //! holds, that only a whole file reads back, and that it follows every
    //! change to them.
    use super::*;

    #[test]
    fn only_the_schema_file_and_its_sidecars_are_the_definition() {
        for (file, is) in [
            ("t_schema.db", true),
            ("t_schema_FIELDS.db", true),
            ("t_schema_IDX.db", true),
            ("t_schema_ZD2.db", true),
            ("t.db", false),
            ("t_pointers.db", false),
            ("t_seq.db", false),
            ("t_flt.db", false),
            // Another table's files: `t_schema` is a name a table may have.
            ("t_schema_x.db", false),
            ("t_schema_pointers.db", false),
            ("u_schema.db", false),
        ] {
            assert_eq!(definition_suffix("t", file).is_some(), is, "{file}");
        }
        // `t_schema`'s rows are not `t`'s schema to `t_schema`.
        assert!(definition_suffix("t_schema", "t_schema.db").is_none());
        assert!(definition_suffix("t_schema", "t_schema_schema.db").is_some());
    }

    #[test]
    fn a_definition_round_trips_and_a_cut_one_does_not_read() {
        let files = vec![
            ("_schema.db".to_string(), vec![1u8; 300]),
            ("_schema_FIELDS.db".to_string(), (0..=255u8).collect()),
            ("_schema_IDX.db".to_string(), vec![9u8]),
        ];
        let bytes = DefinitionSink::encode(&files);
        assert_eq!(DefinitionSink::decode(&bytes), Some(files));
        for cut in 0..bytes.len() {
            assert_eq!(DefinitionSink::decode(&bytes[..cut]), None, "a cut at {cut} read as a definition");
        }
        let mut flipped = bytes.clone();
        flipped[20] ^= 1;
        assert_eq!(DefinitionSink::decode(&flipped), None, "a changed byte read as a definition");
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(DefinitionSink::decode(&longer), None);
    }

    #[tokio::test]
    async fn the_file_follows_the_buffers_and_a_new_family_reads_it_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = definition_path(dir.path(), "t");
        let seed = MemoryStorageProvider::new_defined("t_pointers.db", "t", dir.path(), true);
        // Rows and pointers are not the definition: nothing is written.
        seed.append_data(b"pointers", false).await;
        seed.create_new("t.db".to_string()).await.append_data(b"rows", false).await;
        assert!(!path.exists(), "a row write made a definition file");

        let schema = seed.create_new("t_schema.db".to_string()).await;
        schema.append_data(b"schema-v1", false).await;
        let fields = schema.create_new("t_schema_FIELDS.db".to_string()).await;
        fields.append_data(b"fields", false).await;
        schema.write_data(7, b"v2").await;

        let again = MemoryStorageProvider::new_defined("t_pointers.db", "t", dir.path(), true);
        assert_eq!(again.stored_len("t_schema.db"), Some(9));
        assert_eq!(again.stored_len("t_schema_FIELDS.db"), Some(6));
        assert_eq!(again.stored_len("t.db"), None, "rows came back");
        assert_eq!(again.get_len().await, 0, "pointers came back");
        let mut back = [0u8; 9];
        let mut at = 0;
        again
            .create_new("t_schema.db".to_string())
            .await
            .read_data_into_buffer(&mut at, &mut back)
            .await
            .unwrap();
        assert_eq!(&back, b"schema-v2");

        // Under a hold nothing is written until it ends, then all of it.
        let before = std::fs::read(&path).unwrap();
        let hold = seed.hold_definition();
        fields.append_data(b"-more", false).await;
        schema.truncate(6).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), before, "a held change was written");
        drop(hold);
        let third = MemoryStorageProvider::new_defined("t_pointers.db", "t", dir.path(), true);
        assert_eq!(third.stored_len("t_schema.db"), Some(6));
        assert_eq!(third.stored_len("t_schema_FIELDS.db"), Some(11));

        // The last of them dropped: the file goes.
        fields.drop_io();
        assert!(path.exists());
        schema.drop_io();
        assert!(!path.exists(), "a table with no definition left kept its file");

        // A family for a table arriving on memory starts from nothing.
        std::fs::write(&path, &before).unwrap();
        let arriving = MemoryStorageProvider::new_defined("t_pointers.db", "t", dir.path(), false);
        assert_eq!(arriving.stored_len("t_schema.db"), None);
        assert!(!path.exists(), "a stale definition was kept for a table arriving on memory");
    }

    #[tokio::test]
    async fn a_definition_that_cannot_be_written_fails_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let gone = dir.path().join("gone");
        std::fs::create_dir(&gone).unwrap();
        let seed = MemoryStorageProvider::new_defined("t_pointers.db", "t", &gone, true);
        let schema = seed.create_new("t_schema.db".to_string()).await;
        std::fs::remove_dir(&gone).unwrap();
        schema.append_data(b"schema", false).await;
        assert!(schema.commit_durable(0).await.is_err(), "a lost definition write reported durable");
        // Rows have nothing to report.
        assert!(seed.commit_durable(0).await.is_ok());
        // Once it can be written, the commit writes it.
        std::fs::create_dir(&gone).unwrap();
        schema.commit_durable(0).await.unwrap();
        assert!(definition_path(&gone, "t").exists());
    }
}
