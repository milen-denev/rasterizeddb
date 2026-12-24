//! The change stream's spool (docs/logical-replication.md, "Durable slots"):
//! a database's committed transactions, as its durable slots receive them,
//! kept on disk until every durable slot has confirmed them.
//!
//! One directory per database, `<database>/rdb_cdc/`:
//!
//! - `stream-<first position, 16 hex digits>.log`: records appended in
//!   position order, each `length u32 ‖ crc32 u32 ‖ body`. A new segment is
//!   begun past [`SEGMENT_BYTES`] and at every open (a torn tail of the last
//!   run is never appended to); a segment goes once every durable slot has
//!   confirmed past its last record.
//! - `slots`: the durable slots, one per line (`v1 name plugin created_at
//!   confirmed`), replaced whole.
//!
//! A record is written and made durable before its transaction's commit is
//! visible (the commit path fails, and the transaction aborts, if it cannot
//! be): a commit the log keeps always has its record. A record whose
//! transaction did not commit (it failed after the record, or the server
//! stopped between the two) is skipped by the transaction log's verdict on
//! its root, read when the spool is.
//!
//! A transaction too large to be held in memory has a segment of its own,
//! written aside while no reader knows of it (`cdc_large`).
//!
//! Commits share fsyncs: a committer syncs only if no other sync since its
//! own write has covered it.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use parking_lot::Mutex;

use crate::core::cdc::{Change, Column, RelationDesc, Transaction, Tuple};
use crate::core::cdc_large::{self, Span, Stored, Whole, take_array, take_bytes};

/// A segment is closed past this many bytes.
pub const SEGMENT_BYTES: u64 = 64 << 20;
/// A record larger than this is damage, not a record.
pub(crate) const RECORD_LIMIT: u32 = 1 << 30;
/// A record past this is not held to be read: its changes are read as they
/// are sent.
const READ_WHOLE: u64 = 4 << 20;
/// About what one read of the spool hands over at most.
const READ_AT_ONCE: usize = 16 << 20;
/// What a transaction's changes may take in memory before its commit.
const SPILL_AT: usize = 16 << 20;
const VERSION: u8 = 1;
/// What a record's body has before its changes: version, position, root.
const BODY_HEAD: usize = 17;

pub struct Spool {
    pub dir: PathBuf,
    append: Mutex<Appender>,
    /// Every segment, oldest first. A leaf lock: nothing is taken under it.
    segments: Mutex<Vec<Segment>>,
    /// Bytes appended (over every segment of this run) and bytes synced.
    written: AtomicU64,
    synced: AtomicU64,
    sync_lock: Mutex<()>,
    /// The last durable slot went: appends are skipped.
    retired: AtomicBool,
    /// What a transaction's changes may take in memory ([`SPILL_AT`]), and
    /// the largest one written as one record ([`RECORD_LIMIT`]): less in
    /// tests.
    spill_at: AtomicUsize,
    record_limit: AtomicU64,
}

struct Appender {
    file: Option<Arc<File>>,
    bytes: u64,
    /// Part of a record that failed is at the end of `file`: a reader stops
    /// there, so nothing goes after it.
    torn: bool,
}

#[derive(Clone, Debug)]
pub struct Segment {
    pub first_lsn: u64,
    /// The highest position in it (`first_lsn` until a record is read).
    pub max_lsn: u64,
    pub path: PathBuf,
    /// How far it is whole: a record cut short by the end of an earlier run
    /// is past this.
    whole: u64,
    /// The root of the one transaction this segment is, where it was written
    /// as one (`adopt`) or has no other record.
    large: Option<u64>,
}

/// Where a spilled slot's last read stopped: in the segment beginning at
/// `first_lsn`, at byte `offset`, every record before which is below
/// `next_lsn`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cursor {
    pub first_lsn: u64,
    pub offset: u64,
    pub next_lsn: u64,
}

/// A decoded record: its transaction and the transaction-log id of its root.
pub struct Record {
    pub root: u64,
    pub transaction: Transaction,
}

fn segment_name(first_lsn: u64) -> String {
    format!("stream-{first_lsn:016x}.log")
}

fn segment_lsn(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("stream-")?.strip_suffix(".log")?;
    (hex.len() == 16).then(|| u64::from_str_radix(hex, 16).ok()).flatten()
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

impl Spool {
    /// Opens (making it if needed) the spool in `dir`, reading what each
    /// segment holds. A torn record ends its segment's reading.
    pub fn open(dir: &Path) -> io::Result<Spool> {
        let made = !dir.exists();
        std::fs::create_dir_all(dir)?;
        if made && let Some(parent) = dir.parent() {
            sync_dir(parent)?;
        }
        let mut segments = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(first_lsn) = name.to_str().and_then(segment_lsn) else { continue };
            let path = entry.path();
            let mut max_lsn = first_lsn;
            let mut records = Records::open(&path, 0, u64::MAX, true)?;
            // The one record, and whether it says that it has the file alone.
            let mut only = None;
            let mut n = 0u64;
            while let Some(found) = records.next()? {
                if let Some((lsn, root)) = found.place() {
                    max_lsn = max_lsn.max(lsn);
                    only = Some((root, matches!(found, Found::Long { .. })));
                }
                n += 1;
            }
            // What is behind a short one may be a damaged record of others.
            let alone = |long: bool| n == 1 && (long || records.at == records.end);
            let large = only.filter(|(_, long)| alone(*long)).map(|(root, _)| root);
            segments.push(Segment { first_lsn, max_lsn, path, whole: records.at, large });
        }
        segments.sort_by_key(|s| s.first_lsn);
        Ok(Spool {
            dir: dir.to_path_buf(),
            append: Mutex::new(Appender { file: None, bytes: 0, torn: false }),
            segments: Mutex::new(segments),
            written: AtomicU64::new(0),
            synced: AtomicU64::new(0),
            sync_lock: Mutex::new(()),
            retired: AtomicBool::new(false),
            spill_at: AtomicUsize::new(SPILL_AT),
            record_limit: AtomicU64::new(u64::from(RECORD_LIMIT)),
        })
    }

    pub(crate) fn spill_at(&self) -> usize {
        self.spill_at.load(Ordering::Relaxed)
    }

    pub(crate) fn record_limit(&self) -> u64 {
        self.record_limit.load(Ordering::Relaxed)
    }

    /// Whether `bytes` of [`encode_changes`] can be one record: a reader takes
    /// a larger one for damage.
    pub(crate) fn fits(&self, bytes: usize) -> bool {
        (bytes + BODY_HEAD) as u64 <= self.record_limit()
    }

    /// Lower limits, for a test without gigabytes.
    #[cfg(test)]
    pub(crate) fn set_limits(&self, spill_at: usize, record: u64) {
        self.spill_at.store(spill_at, Ordering::Relaxed);
        self.record_limit.store(record, Ordering::Relaxed);
    }

    /// Makes the finished record of a large transaction a segment, at the
    /// position `place` takes under the append lock. Durable on return, and
    /// after every record before it.
    pub(crate) fn adopt<T>(&self, mut whole: Whole, place: impl FnOnce() -> (T, u64)) -> io::Result<(T, Stored)> {
        let mut a = self.append.lock();
        let (placed, lsn) = place();
        let stored = whole.seal(lsn)?;
        if self.retired.load(Ordering::Acquire) {
            // Read by its handle alone.
            return Ok((placed, stored));
        }
        if let Some(old) = &a.file {
            // Closed durable, as in `append`; what follows begins a segment.
            old.sync_data()?;
            a.file = None;
            a.bytes = 0;
        }
        let path = self.dir.join(segment_name(lsn));
        std::fs::rename(&whole.path, &path)?;
        whole.adopted = true;
        self.segments.lock().push(Segment { first_lsn: lsn, max_lsn: lsn, path, whole: u64::MAX, large: Some(whole.root()) });
        if let Err(e) = sync_dir(&self.dir) {
            self.drop_large(|root| root == whole.root());
            return Err(e);
        }
        Ok((placed, stored))
    }

    /// Deletes the segments of large transactions that `gone` says did not
    /// commit: nothing will read them, and they need not wait for a slot to
    /// confirm past them.
    pub(crate) fn drop_large(&self, gone: impl Fn(u64) -> bool) {
        let roots: Vec<u64> = self.segments.lock().iter().filter_map(|s| s.large).collect();
        let roots: Vec<u64> = roots.into_iter().filter(|root| gone(*root)).collect();
        if roots.is_empty() {
            return;
        }
        let mut doomed = Vec::new();
        self.segments.lock().retain(|s| {
            let goes = s.large.is_some_and(|root| roots.contains(&root));
            if goes {
                doomed.push(s.path.clone());
            }
            !goes
        });
        delete(doomed);
    }

    /// The highest position spooled, if any.
    pub fn max_lsn(&self) -> Option<u64> {
        self.segments.lock().iter().map(|s| s.max_lsn).max()
    }

    pub fn segments(&self) -> Vec<Segment> {
        self.segments.lock().clone()
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    /// Appends one record, its position taken by `place` under the append
    /// lock (records are in position order in their files). Returns what
    /// `place` returned and the byte mark [`Spool::sync`] is given.
    pub fn append<T>(&self, place: impl FnOnce() -> (T, u64, u64, Vec<u8>)) -> io::Result<(T, u64)> {
        let mut a = self.append.lock();
        let (placed, lsn, root, changes) = place();
        if self.retired.load(Ordering::Acquire) {
            return Ok((placed, 0));
        }
        let mut body = Vec::with_capacity(changes.len() + BODY_HEAD);
        body.push(VERSION);
        body.extend_from_slice(&lsn.to_le_bytes());
        body.extend_from_slice(&root.to_le_bytes());
        body.extend_from_slice(&changes);
        let mut frame = Vec::with_capacity(body.len() + 8);
        frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
        frame.extend_from_slice(&body);

        if a.file.is_none() || a.torn || a.bytes >= SEGMENT_BYTES {
            if let Some(old) = &a.file {
                // Closed durable: a later sync covers only the new file.
                old.sync_data()?;
                a.file = None;
            }
            let path = self.dir.join(segment_name(lsn));
            let file = OpenOptions::new().create(true).append(true).open(&path)?;
            sync_dir(&self.dir)?;
            self.segments.lock().push(Segment { first_lsn: lsn, max_lsn: lsn, path, whole: u64::MAX, large: None });
            a.file = Some(Arc::new(file));
            a.bytes = 0;
            a.torn = false;
        }
        let file = a.file.clone().expect("a segment is open");
        if let Err(e) = (&*file).write_all(&frame) {
            // What was written of it goes, or the records after it would not
            // be found.
            a.torn = file.set_len(a.bytes).is_err();
            return Err(e);
        }
        a.bytes += frame.len() as u64;
        if let Some(last) = self.segments.lock().last_mut() {
            last.max_lsn = last.max_lsn.max(lsn);
        }
        let mark = self.written.fetch_add(frame.len() as u64, Ordering::AcqRel) + frame.len() as u64;
        Ok((placed, mark))
    }

    /// Makes every byte up to `mark` durable, sharing the fsync with every
    /// other committer waiting for one.
    pub fn sync(&self, mark: u64) -> io::Result<()> {
        if mark == 0 || self.synced.load(Ordering::Acquire) >= mark {
            return Ok(());
        }
        let _one = self.sync_lock.lock();
        if self.synced.load(Ordering::Acquire) >= mark {
            return Ok(());
        }
        let (file, target) = {
            let a = self.append.lock();
            (a.file.clone(), self.written.load(Ordering::Acquire))
        };
        if let Some(file) = file {
            file.sync_data()?;
        }
        self.synced.fetch_max(target, Ordering::AcqRel);
        Ok(())
    }

    /// Up to `limit` transactions, and about [`READ_AT_ONCE`] bytes, with positions in `from..=upto` whose
    /// roots `keep` accepts, oldest first, read on from `cursor` where it
    /// still applies. `true` with them: nothing at or below `upto` is left
    /// past the last one returned.
    pub fn read(
        &self,
        from: u64,
        upto: u64,
        limit: usize,
        cursor: &mut Option<Cursor>,
        keep: impl Fn(u64) -> io::Result<bool>,
    ) -> io::Result<(Vec<Transaction>, bool)> {
        let segments = self.segments();
        let mut out = Vec::new();
        let mut bytes = 0;
        let usable = cursor.filter(|c| c.next_lsn <= from);
        for seg in &segments {
            // Wholly below `from` (the segment being written keeps its
            // highest position current).
            if seg.max_lsn < from {
                continue;
            }
            if seg.first_lsn > upto {
                break;
            }
            let start = match usable {
                Some(c) if c.first_lsn == seg.first_lsn => c.offset,
                Some(c) if c.first_lsn > seg.first_lsn => continue,
                _ => 0,
            };
            let mut records = match Records::open(&seg.path, start, seg.whole, false) {
                Ok(r) => r,
                // Pruned under the reader: everything in it was confirmed.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            while let Some(found) = records.next()? {
                let Some((lsn, root)) = found.place() else { continue };
                if lsn > upto {
                    return Ok((out, true));
                }
                if lsn < from {
                    continue;
                }
                let unread = |e: io::Error| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("a change stream record at {} could not be read: {e}", seg.path.display()))
                };
                let transaction = match found {
                    Found::Whole(body) => {
                        let Some(record) = decode_body(&body) else {
                            return Err(unread(cdc_large::damaged("it is not one this version writes")));
                        };
                        if !keep(root)? {
                            continue;
                        }
                        record.transaction
                    }
                    Found::Long { head, stored } => {
                        if !keep(root)? {
                            continue;
                        }
                        Transaction::stored(lsn, head.xid, head.commit_micros, stored.map_err(unread)?)
                    }
                };
                bytes += transaction.bytes();
                out.push(transaction);
                if out.len() >= limit || bytes >= READ_AT_ONCE {
                    *cursor = Some(Cursor { first_lsn: seg.first_lsn, offset: records.at, next_lsn: lsn + 1 });
                    return Ok((out, false));
                }
            }
        }
        Ok((out, true))
    }

    /// Deletes every segment wholly below `confirmed` but the one being
    /// written (a large transaction's is written once).
    pub fn prune_below(&self, confirmed: u64) {
        let doomed: Vec<PathBuf> = {
            let mut segs = self.segments.lock();
            let last = segs.len().saturating_sub(1);
            let mut doomed = Vec::new();
            let mut i = 0;
            segs.retain(|s| {
                let gone = (i < last || s.large.is_some()) && s.max_lsn < confirmed;
                i += 1;
                if gone {
                    doomed.push(s.path.clone());
                }
                !gone
            });
            doomed
        };
        delete(doomed);
    }
}

pub(crate) fn delete(doomed: Vec<PathBuf>) {
    for path in doomed {
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != io::ErrorKind::NotFound
        {
            log::warn!("change stream: could not delete {}: {e}", path.display());
        }
    }
}

/// A record as it is found in a segment.
enum Found {
    Whole(Vec<u8>),
    /// One too large to hold: what is said of it, and where its changes are.
    Long { head: Head, stored: io::Result<Stored> },
}

impl Found {
    /// Its position and its root.
    fn place(&self) -> Option<(u64, u64)> {
        match self {
            Found::Whole(body) => body_lsn(body).map(|lsn| (lsn, u64::from_le_bytes(body[9..17].try_into().expect("eight bytes")))),
            Found::Long { head, .. } => Some((head.lsn, head.root)),
        }
    }
}

/// The records of one segment from an offset on.
struct Records {
    file: Arc<File>,
    reader: io::BufReader<Span>,
    /// Where the next one begins.
    at: u64,
    end: u64,
    /// Whether a large one's checksum is asked here: not when it is read to
    /// be sent, which asks it then.
    verify: bool,
}

impl Records {
    fn open(path: &Path, at: u64, whole: u64, verify: bool) -> io::Result<Records> {
        let file = Arc::new(File::open(path)?);
        let end = file.metadata()?.len().min(whole);
        let reader = io::BufReader::new(Span::new(file.clone(), at, end));
        Ok(Records { file, reader, at, end, verify })
    }

    /// The next whole record; `None` at the end or at a torn or damaged one.
    fn next(&mut self) -> io::Result<Option<Found>> {
        if self.at + 8 > self.end {
            return Ok(None);
        }
        let len = u64::from(u32::from_le_bytes(take_array(&mut self.reader)?));
        let crc = u32::from_le_bytes(take_array(&mut self.reader)?);
        let body_at = self.at + 8;
        let after = body_at + len;
        if len == 0 || len > u64::from(RECORD_LIMIT) || after > self.end {
            return Ok(None);
        }
        if len > READ_WHOLE {
            if self.verify && checksum(&self.file, body_at, after)? != crc {
                return Ok(None);
            }
            let mut from = io::BufReader::new(Span::new(self.file.clone(), body_at, after));
            let Ok(head) = Head::read(&mut from) else { return Ok(None) };
            let start = body_at + head.encode().len() as u64;
            if head.count == cdc_large::FOLLOWS {
                return Ok(Some(self.following(head, start)));
            }
            let stored = Stored::in_record(self.file.clone(), &head, body_at, start, after, crc);
            self.at = after;
            self.reader = io::BufReader::new(Span::new(self.file.clone(), after, self.end));
            return Ok(Some(Found::Long { head, stored }));
        }
        let body = take_bytes(&mut self.reader, len)?;
        if crc32fast::hash(&body) != crc {
            return Ok(None);
        }
        if body.ends_with(&cdc_large::FOLLOWS.to_le_bytes()) {
            let mut rest = body.as_slice();
            if let Ok(head) = Head::read(&mut rest)
                && rest.is_empty()
                && head.count == cdc_large::FOLLOWS
            {
                return Ok(Some(self.following(head, after)));
            }
        }
        self.at = after;
        Ok(Some(Found::Whole(body)))
    }

    /// The one transaction whose changes are the rest of the file.
    fn following(&mut self, head: Head, start: u64) -> Found {
        let stored = Stored::following(self.file.clone(), &head, start);
        // Nothing is looked for after it.
        self.at = self.end;
        Found::Long { head, stored }
    }
}

pub(crate) fn checksum(file: &Arc<File>, from: u64, to: u64) -> io::Result<u32> {
    let mut span = Span::new(file.clone(), from, to);
    let mut block = vec![0u8; 256 << 10];
    let mut sum = crc32fast::Hasher::new();
    loop {
        match span.read(&mut block)? {
            0 => return Ok(sum.finalize()),
            n => sum.update(&block[..n]),
        }
    }
}

fn body_lsn(body: &[u8]) -> Option<u64> {
    (body.first() == Some(&VERSION) && body.len() >= 17).then(|| u64::from_le_bytes(body[1..9].try_into().expect("eight bytes")))
}

// --------------------------------------------------------------- encoding

fn put_u16(b: &mut Vec<u8>, v: u16) {
    b.extend_from_slice(&v.to_le_bytes());
}
fn put_u32(b: &mut Vec<u8>, v: u32) {
    b.extend_from_slice(&v.to_le_bytes());
}
fn put_str(b: &mut Vec<u8>, s: &str) {
    put_u32(b, s.len() as u32);
    b.extend_from_slice(s.as_bytes());
}
fn put_tuple(b: &mut Vec<u8>, t: &Tuple) {
    put_u16(b, t.len() as u16);
    for cell in t {
        match cell {
            None => b.push(0),
            Some(s) => {
                b.push(1);
                put_str(b, s);
            }
        }
    }
}

/// What a record says before its changes.
#[derive(Clone)]
pub(crate) struct Head {
    pub(crate) lsn: u64,
    pub(crate) root: u64,
    pub(crate) xid: u32,
    pub(crate) commit_micros: i64,
    pub(crate) rels: Arc<Vec<Arc<RelationDesc>>>,
    pub(crate) count: u32,
}

impl Head {
    /// As a body begins with it.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        b.push(VERSION);
        b.extend_from_slice(&self.lsn.to_le_bytes());
        b.extend_from_slice(&self.root.to_le_bytes());
        put_told(&mut b, self.xid, self.commit_micros, &self.rels, self.count);
        b
    }

    /// `Err` for one this build cannot read.
    pub(crate) fn read(r: &mut impl Read) -> io::Result<Head> {
        if take_array::<1>(r)? != [VERSION] {
            return Err(cdc_large::damaged("a record of another version"));
        }
        let lsn = take_u64(r)?;
        let root = take_u64(r)?;
        let xid = take_u32(r)?;
        let commit_micros = take_u64(r)? as i64;
        let nrels = take_u16(r)?;
        let mut rels = Vec::with_capacity(nrels.min(1 << 10) as usize);
        for _ in 0..nrels {
            let id = take_u32(r)?;
            let name = take_str(r)?;
            let keyed = take_array::<1>(r)? != [0];
            let ncols = take_u16(r)?;
            let mut columns = Vec::with_capacity(ncols.min(1 << 10) as usize);
            for _ in 0..ncols {
                let name = take_str(r)?;
                let type_oid = take_u32(r)?;
                let typmod = take_u32(r)? as i32;
                let key = take_array::<1>(r)? != [0];
                columns.push(Column { name, type_oid, typmod, key });
            }
            rels.push(Arc::new(RelationDesc { id, name, columns, keyed }));
        }
        let count = take_u32(r)?;
        Ok(Head { lsn, root, xid, commit_micros, rels: Arc::new(rels), count })
    }
}

/// A record's head after its position and its root.
fn put_told(b: &mut Vec<u8>, xid: u32, commit_micros: i64, rels: &[Arc<RelationDesc>], count: u32) {
    put_u32(b, xid);
    b.extend_from_slice(&commit_micros.to_le_bytes());
    put_u16(b, rels.len() as u16);
    for r in rels {
        put_u32(b, r.id);
        put_str(b, &r.name);
        b.push(u8::from(r.keyed));
        put_u16(b, r.columns.len() as u16);
        for col in &r.columns {
            put_str(b, &col.name);
            put_u32(b, col.type_oid);
            b.extend_from_slice(&col.typmod.to_le_bytes());
            b.push(u8::from(col.key));
        }
    }
    put_u32(b, count);
}

/// A change of the `rel`th relation its record names.
pub(crate) fn put_change(b: &mut Vec<u8>, rel: u16, c: &Change) {
    match c {
        Change::Insert { new, .. } => {
            b.push(b'I');
            put_u16(b, rel);
            put_tuple(b, new);
        }
        Change::Update { old, new, .. } => {
            b.push(b'U');
            put_u16(b, rel);
            put_tuple(b, old);
            put_tuple(b, new);
        }
        Change::Delete { old, .. } => {
            b.push(b'D');
            put_u16(b, rel);
            put_tuple(b, old);
        }
    }
}

/// A transaction's part of a record (after the position and the root).
pub fn encode_changes(xid: u32, commit_micros: i64, changes: &[Change]) -> Vec<u8> {
    let mut b = Vec::new();
    let mut rels: Vec<Arc<RelationDesc>> = Vec::new();
    for c in changes {
        if !rels.iter().any(|r| Arc::ptr_eq(r, c.rel()) || **r == **c.rel()) {
            rels.push(c.rel().clone());
        }
    }
    put_told(&mut b, xid, commit_micros, &rels, changes.len() as u32);
    for c in changes {
        let rel = rels.iter().position(|r| Arc::ptr_eq(r, c.rel()) || **r == **c.rel()).expect("listed above") as u16;
        put_change(&mut b, rel, c);
    }
    b
}

fn take_u16(r: &mut impl Read) -> io::Result<u16> {
    Ok(u16::from_le_bytes(take_array(r)?))
}
fn take_u32(r: &mut impl Read) -> io::Result<u32> {
    Ok(u32::from_le_bytes(take_array(r)?))
}
fn take_u64(r: &mut impl Read) -> io::Result<u64> {
    Ok(u64::from_le_bytes(take_array(r)?))
}
fn take_str(r: &mut impl Read) -> io::Result<String> {
    let n = take_u32(r)?;
    String::from_utf8(take_bytes(r, u64::from(n))?).map_err(|_| cdc_large::damaged("a text"))
}
fn take_tuple(r: &mut impl Read) -> io::Result<Tuple> {
    let n = take_u16(r)?;
    let mut tuple = Vec::with_capacity(usize::from(n));
    for _ in 0..n {
        tuple.push(match take_array::<1>(r)? {
            [0] => None,
            [1] => Some(take_str(r)?),
            _ => return Err(cdc_large::damaged("a value")),
        });
    }
    Ok(tuple)
}

/// The next change, of one of `rels`.
pub(crate) fn take_change(r: &mut impl Read, rels: &[Arc<RelationDesc>]) -> io::Result<Change> {
    let [kind] = take_array::<1>(r)?;
    let Some(rel) = rels.get(usize::from(take_u16(r)?)).cloned() else {
        return Err(cdc_large::damaged("a change of no table"));
    };
    Ok(match kind {
        b'I' => Change::Insert { rel, new: take_tuple(r)? },
        b'U' => {
            let old = take_tuple(r)?;
            Change::Update { rel, old, new: take_tuple(r)? }
        }
        b'D' => Change::Delete { rel, old: take_tuple(r)? },
        _ => return Err(cdc_large::damaged("a change of no known kind")),
    })
}

/// A record's body back as its transaction; `None` for one this build
/// cannot read.
pub fn decode_body(body: &[u8]) -> Option<Record> {
    let mut r = body;
    let head = Head::read(&mut r).ok()?;
    let mut changes = Vec::with_capacity(head.count.min(1 << 16) as usize);
    for _ in 0..head.count {
        changes.push(take_change(&mut r, &head.rels).ok()?);
    }
    Some(Record { root: head.root, transaction: Transaction::rebuilt(head.lsn, head.xid, head.commit_micros, changes) })
}

// ------------------------------------------------------------------ slots

/// The `slots` file: the database directory it was written for (a copy of
/// it elsewhere, a branch or a restore, has none of its slots) and its
/// durable slots.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoredSlots {
    pub owner: Option<PathBuf>,
    pub slots: Vec<StoredSlot>,
}

/// A durable slot as the `slots` file keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredSlot {
    pub name: String,
    pub plugin: String,
    pub created_at: u64,
    pub confirmed: u64,
}

pub fn read_slots(dir: &Path) -> io::Result<Option<StoredSlots>> {
    let text = match std::fs::read_to_string(dir.join("slots")) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    let mut owner = None;
    for line in text.lines() {
        if let Some(path) = line.strip_prefix("owner ") {
            owner = Some(PathBuf::from(path));
            continue;
        }
        let w: Vec<&str> = line.split_whitespace().collect();
        match w.as_slice() {
            ["v1", name, plugin, created, confirmed] => out.push(StoredSlot {
                name: name.to_string(),
                plugin: plugin.to_string(),
                created_at: created.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("slots: {line}")))?,
                confirmed: confirmed.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("slots: {line}")))?,
            }),
            [] => {}
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{}: a line this build cannot read: {line}", dir.join("slots").display()))),
        }
    }
    Ok(Some(StoredSlots { owner, slots: out }))
}

/// Replaces the `slots` file. `durable_name`: its directory is synced too
/// (a slot made or dropped must survive a crash; a confirmation lost to one
/// only sends its transactions again).
pub fn write_slots(dir: &Path, owner: &Path, slots: &[StoredSlot], durable_name: bool) -> io::Result<()> {
    let mut text = format!("owner {}\n", owner.display());
    for s in slots {
        text.push_str(&format!("v1 {} {} {} {}\n", s.name, s.plugin, s.created_at, s.confirmed));
    }
    let tmp = dir.join("slots.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dir.join("slots"))?;
    if durable_name {
        sync_dir(dir)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rel() -> Arc<RelationDesc> {
        Arc::new(RelationDesc {
            id: 9,
            name: "t".into(),
            columns: vec![
                Column { name: "id".into(), type_oid: 23, typmod: -1, key: true },
                Column { name: "note".into(), type_oid: 25, typmod: -1, key: false },
            ],
            keyed: true,
        })
    }

    fn changes(n: &str) -> Vec<Change> {
        let r = rel();
        vec![
            Change::Insert { rel: r.clone(), new: vec![Some(n.into()), None] },
            Change::Update { rel: r.clone(), old: vec![Some(n.into()), None], new: vec![Some(n.into()), Some("é'x".into())] },
            Change::Delete { rel: r, old: vec![Some(n.into()), Some("y".into())] },
        ]
    }

    fn put(spool: &Spool, lsn: u64, root: u64) -> u64 {
        let body = encode_changes(root as u32, 1_700_000_000_000_000, &changes(&lsn.to_string()));
        spool.append(|| ((), lsn, root, body)).unwrap().1
    }

    #[test]
    fn records_round_trip_and_reads_resume() {
        let dir = tempfile::tempdir().unwrap();
        let spool = Spool::open(&dir.path().join("rdb_cdc")).unwrap();
        for lsn in 100..110u64 {
            let mark = put(&spool, lsn, lsn * 10);
            spool.sync(mark).unwrap();
        }
        let mut cursor = None;
        // Odd roots did not commit.
        let keep = |root: u64| Ok((root / 10) % 2 == 0);
        let (got, end) = spool.read(101, 109, 2, &mut cursor, keep).unwrap();
        assert!(!end);
        assert_eq!(got.iter().map(|t| t.lsn).collect::<Vec<_>>(), [102, 104]);
        assert_eq!(got[0].changes.len(), 3);
        match &got[0].changes[1] {
            Change::Update { new, .. } => assert_eq!(new[1].as_deref(), Some("é'x")),
            other => panic!("{other:?}"),
        }
        let (got, end) = spool.read(105, 107, 10, &mut cursor, keep).unwrap();
        assert!(end, "stopped at the horizon");
        assert_eq!(got.iter().map(|t| t.lsn).collect::<Vec<_>>(), [106]);
        // Reopened: what was written is there, and a new segment begins.
        drop(spool);
        let spool = Spool::open(&dir.path().join("rdb_cdc")).unwrap();
        assert_eq!(spool.max_lsn(), Some(109));
        put(&spool, 200, 2000);
        assert_eq!(spool.segments().len(), 2);
        let (got, _) = spool.read(0, u64::MAX, 100, &mut None, |_| Ok(true)).unwrap();
        assert_eq!(got.len(), 11);
        // Pruning keeps the segment being written.
        spool.prune_below(u64::MAX);
        assert_eq!(spool.segments().len(), 1);
        let (got, _) = spool.read(0, u64::MAX, 100, &mut None, |_| Ok(true)).unwrap();
        assert_eq!(got.iter().map(|t| t.lsn).collect::<Vec<_>>(), [200]);
    }

    #[test]
    fn a_torn_tail_ends_the_segment() {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("rdb_cdc");
        let spool = Spool::open(&at).unwrap();
        put(&spool, 5, 50);
        put(&spool, 6, 60);
        drop(spool);
        let seg = at.join(segment_name(5));
        let len = std::fs::metadata(&seg).unwrap().len();
        let f = OpenOptions::new().write(true).open(&seg).unwrap();
        f.set_len(len - 3).unwrap();
        let spool = Spool::open(&at).unwrap();
        assert_eq!(spool.max_lsn(), Some(5));
        let (got, end) = spool.read(0, u64::MAX, 10, &mut None, |_| Ok(true)).unwrap();
        assert!(end);
        assert_eq!(got.len(), 1);
    }

    #[test]
    fn the_slots_file_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read_slots(dir.path()).unwrap(), None);
        let slots = vec![
            StoredSlot { name: "a".into(), plugin: "pgoutput".into(), created_at: 1, confirmed: 7 },
            StoredSlot { name: "b_2".into(), plugin: "test_decoding".into(), created_at: 3, confirmed: 3 },
        ];
        write_slots(dir.path(), Path::new("/data/db one"), &slots, true).unwrap();
        assert_eq!(read_slots(dir.path()).unwrap(), Some(StoredSlots { owner: Some(PathBuf::from("/data/db one")), slots }));
        std::fs::write(dir.path().join("slots"), "v9 x\n").unwrap();
        assert!(read_slots(dir.path()).is_err());
    }
}
