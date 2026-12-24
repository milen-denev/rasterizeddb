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
//! Commits share fsyncs: a committer syncs only if no other sync since its
//! own write has covered it.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::core::cdc::{Change, Column, RelationDesc, Transaction, Tuple};

/// A segment is closed past this many bytes.
pub const SEGMENT_BYTES: u64 = 64 << 20;
/// A record larger than this is damage, not a record.
const RECORD_LIMIT: u32 = 1 << 30;
const VERSION: u8 = 1;
/// What a record's body has before its changes: version, position, root.
const BODY_HEAD: usize = 17;

/// Refuses changes of `bytes` encoded that would make a larger record: a
/// reader takes it for a torn one, and would hand over neither it nor what
/// was committed after it.
pub fn fits(bytes: usize) -> io::Result<()> {
    if bytes + BODY_HEAD <= RECORD_LIMIT as usize {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "54000: the transaction's changes are {} MB as a replication slot sends them, and at most {} MB of one transaction can be: \
         commit them in parts, or drop the slot",
        bytes >> 20,
        RECORD_LIMIT >> 20
    )))
}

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
}

struct Appender {
    file: Option<Arc<File>>,
    bytes: u64,
}

#[derive(Clone, Debug)]
pub struct Segment {
    pub first_lsn: u64,
    /// The highest position in it (`first_lsn` until a record is read).
    pub max_lsn: u64,
    pub path: PathBuf,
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
            let mut reader = io::BufReader::new(File::open(&path)?);
            while let Some((body, _)) = next_record(&mut reader)? {
                if let Some(lsn) = body_lsn(&body) {
                    max_lsn = max_lsn.max(lsn);
                }
            }
            segments.push(Segment { first_lsn, max_lsn, path });
        }
        segments.sort_by_key(|s| s.first_lsn);
        Ok(Spool {
            dir: dir.to_path_buf(),
            append: Mutex::new(Appender { file: None, bytes: 0 }),
            segments: Mutex::new(segments),
            written: AtomicU64::new(0),
            synced: AtomicU64::new(0),
            sync_lock: Mutex::new(()),
            retired: AtomicBool::new(false),
        })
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

        if a.file.is_none() || a.bytes >= SEGMENT_BYTES {
            if let Some(old) = a.file.take() {
                // Closed durable: a later sync covers only the new file.
                old.sync_data()?;
            }
            let path = self.dir.join(segment_name(lsn));
            let file = OpenOptions::new().create(true).append(true).open(&path)?;
            sync_dir(&self.dir)?;
            self.segments.lock().push(Segment { first_lsn: lsn, max_lsn: lsn, path });
            a.file = Some(Arc::new(file));
            a.bytes = 0;
        }
        let file = a.file.as_ref().expect("a segment is open");
        (&**file).write_all(&frame)?;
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

    /// Up to `limit` transactions with positions in `from..=upto` whose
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
            let mut file = match File::open(&seg.path) {
                Ok(f) => f,
                // Pruned under the reader: everything in it was confirmed.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            file.seek(SeekFrom::Start(start))?;
            let mut reader = io::BufReader::new(file);
            let mut offset = start;
            while let Some((body, size)) = next_record(&mut reader)? {
                offset += size;
                let Some(lsn) = body_lsn(&body) else { continue };
                if lsn > upto {
                    return Ok((out, true));
                }
                if lsn < from {
                    continue;
                }
                let Some(record) = decode_body(&body) else {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, format!("a change stream record at {} could not be read", seg.path.display())));
                };
                if !keep(record.root)? {
                    continue;
                }
                out.push(record.transaction);
                if out.len() >= limit {
                    *cursor = Some(Cursor { first_lsn: seg.first_lsn, offset, next_lsn: lsn + 1 });
                    return Ok((out, false));
                }
            }
        }
        Ok((out, true))
    }

    /// Deletes every segment wholly below `confirmed` but the one being
    /// written.
    pub fn prune_below(&self, confirmed: u64) {
        let doomed: Vec<PathBuf> = {
            let mut segs = self.segments.lock();
            let last = segs.len().saturating_sub(1);
            let mut doomed = Vec::new();
            let mut i = 0;
            segs.retain(|s| {
                let gone = i < last && s.max_lsn < confirmed;
                i += 1;
                if gone {
                    doomed.push(s.path.clone());
                }
                !gone
            });
            doomed
        };
        for path in doomed {
            if let Err(e) = std::fs::remove_file(&path)
                && e.kind() != io::ErrorKind::NotFound
            {
                log::warn!("change stream: could not delete {}: {e}", path.display());
            }
        }
    }
}

/// The next whole record's body and its size on disk; `None` at the end or
/// at a torn or damaged record.
fn next_record(r: &mut impl Read) -> io::Result<Option<(Vec<u8>, u64)>> {
    let mut head = [0u8; 8];
    let mut got = 0;
    while got < 8 {
        match r.read(&mut head[got..]) {
            Ok(0) => return Ok(None),
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    let len = u32::from_le_bytes(head[0..4].try_into().expect("four bytes"));
    let crc = u32::from_le_bytes(head[4..8].try_into().expect("four bytes"));
    if len == 0 || len > RECORD_LIMIT {
        return Ok(None);
    }
    let mut body = vec![0u8; len as usize];
    if let Err(e) = r.read_exact(&mut body) {
        return if e.kind() == io::ErrorKind::UnexpectedEof { Ok(None) } else { Err(e) };
    }
    if crc32fast::hash(&body) != crc {
        return Ok(None);
    }
    Ok(Some((body, 8 + u64::from(len))))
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

/// A transaction's part of a record (after the position and the root).
pub fn encode_changes(xid: u32, commit_micros: i64, changes: &[Change]) -> Vec<u8> {
    let mut b = Vec::new();
    put_u32(&mut b, xid);
    b.extend_from_slice(&commit_micros.to_le_bytes());
    let mut rels: Vec<&Arc<RelationDesc>> = Vec::new();
    for c in changes {
        if !rels.iter().any(|r| Arc::ptr_eq(r, c.rel()) || ***r == **c.rel()) {
            rels.push(c.rel());
        }
    }
    put_u16(&mut b, rels.len() as u16);
    for r in &rels {
        put_u32(&mut b, r.id);
        put_str(&mut b, &r.name);
        b.push(u8::from(r.keyed));
        put_u16(&mut b, r.columns.len() as u16);
        for col in &r.columns {
            put_str(&mut b, &col.name);
            put_u32(&mut b, col.type_oid);
            b.extend_from_slice(&col.typmod.to_le_bytes());
            b.push(u8::from(col.key));
        }
    }
    put_u32(&mut b, changes.len() as u32);
    for c in changes {
        let rel = rels.iter().position(|r| ***r == **c.rel()).expect("listed above") as u16;
        match c {
            Change::Insert { new, .. } => {
                b.push(b'I');
                put_u16(&mut b, rel);
                put_tuple(&mut b, new);
            }
            Change::Update { old, new, .. } => {
                b.push(b'U');
                put_u16(&mut b, rel);
                put_tuple(&mut b, old);
                put_tuple(&mut b, new);
            }
            Change::Delete { old, .. } => {
                b.push(b'D');
                put_u16(&mut b, rel);
                put_tuple(&mut b, old);
            }
        }
    }
    b
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.b.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
    fn str(&mut self) -> Option<String> {
        let n = self.u32()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
    fn tuple(&mut self) -> Option<Tuple> {
        let n = self.u16()?;
        (0..n)
            .map(|_| match self.u8()? {
                0 => Some(None),
                1 => Some(Some(self.str()?)),
                _ => None,
            })
            .collect()
    }
}

/// A record's body back as its transaction; `None` for one this build
/// cannot read.
pub fn decode_body(body: &[u8]) -> Option<Record> {
    let mut r = Reader { b: body, at: 0 };
    if r.u8()? != VERSION {
        return None;
    }
    let lsn = r.u64()?;
    let root = r.u64()?;
    let xid = r.u32()?;
    let commit_micros = r.u64()? as i64;
    let nrels = r.u16()?;
    let mut rels = Vec::with_capacity(nrels as usize);
    for _ in 0..nrels {
        let id = r.u32()?;
        let name = r.str()?;
        let keyed = r.u8()? != 0;
        let ncols = r.u16()?;
        let mut columns = Vec::with_capacity(ncols as usize);
        for _ in 0..ncols {
            let name = r.str()?;
            let type_oid = r.u32()?;
            let typmod = r.u32()? as i32;
            let key = r.u8()? != 0;
            columns.push(Column { name, type_oid, typmod, key });
        }
        rels.push(Arc::new(RelationDesc { id, name, columns, keyed }));
    }
    let n = r.u32()?;
    let mut changes = Vec::with_capacity(n.min(1 << 16) as usize);
    for _ in 0..n {
        let kind = r.u8()?;
        let rel = rels.get(r.u16()? as usize)?.clone();
        changes.push(match kind {
            b'I' => Change::Insert { rel, new: r.tuple()? },
            b'U' => {
                let old = r.tuple()?;
                Change::Update { rel, old, new: r.tuple()? }
            }
            b'D' => Change::Delete { rel, old: r.tuple()? },
            _ => return None,
        });
    }
    Some(Record { root, transaction: Transaction::rebuilt(lsn, xid, commit_micros, changes) })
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

    #[test]
    fn a_record_no_reader_would_take_is_refused() {
        assert!(fits(0).is_ok());
        assert!(fits(RECORD_LIMIT as usize - BODY_HEAD).is_ok());
        for bytes in [RECORD_LIMIT as usize - BODY_HEAD + 1, 5usize << 30] {
            assert!(fits(bytes).unwrap_err().to_string().starts_with("54000: "));
        }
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
