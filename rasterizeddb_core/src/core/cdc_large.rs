//! Large transactions of the change stream, never held whole in memory.
//!
//! While a transaction runs, what it changed waits in memory up to the
//! spool's [`spill_at`](crate::core::cdc_spool::Spool::spill_at) bytes, and
//! past that in a file of its own beside the spool, `open-<id>-<n>.part`.
//! Its commit reads that back in order, writes the record the slots receive
//! to `whole-<root>-<n>.part`, makes it durable, and only then takes a
//! position and gives the file a segment's name (`Spool::adopt`). So
//!
//! - a transaction still open is in no segment: it holds back no slot's
//!   position, and its room is freed when it ends without a commit, or by
//!   [`clear`] at the next start;
//! - a segment is whole or not there, and the order of the segments is that
//!   of the commits;
//! - the record is the one every version reads. Only one past
//!   [`RECORD_LIMIT`](crate::core::cdc_spool::RECORD_LIMIT) is written
//!   otherwise: its count of changes says [`FOLLOWS`], and they come after
//!   it, with a [`FOOTER`] that tells how many and their checksum. 1.2.9
//!   takes that for a record it cannot read and says so; it does not skip it.
//!
//! PREPARE TRANSACTION writes the same record, without a position, to
//! `prepared-<root>.changes`, where it is until the outcome is durable. The
//! commit copies it to a segment; [`clear`] leaves it.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::core::cdc::{Change, Image, Layout, Raw, RelationDesc};
use crate::core::cdc_spool::{self, Head};
use crate::core::pos_io::FileExt;

/// A record's count of changes when they follow it, too many for one record.
pub(crate) const FOLLOWS: u32 = u32::MAX;
/// What ends such a file: the changes' count, bytes and checksum, and a mark.
pub(crate) const FOOTER: u64 = 28;
const MARK: &[u8; 8] = b"RDBCDCL1";
/// What a reader hands over at a time, and a writer gathers.
const BLOCK: usize = 1 << 20;
/// A transaction's file is spoken of in the log at this size and each time
/// it has doubled.
const SPOKEN_OF: u64 = 1 << 30;

static NEXT: AtomicU64 = AtomicU64::new(0);

// -------------------------------------------------------- while it is open

/// A file that is deleted with its last user.
struct Part {
    path: PathBuf,
    /// The file, once there is something in it, and where it ends.
    file: Mutex<Option<(Arc<File>, u64)>>,
}

impl Drop for Part {
    fn drop(&mut self) {
        if self.file.get_mut().take().is_some()
            && let Err(e) = std::fs::remove_file(&self.path)
            && e.kind() != io::ErrorKind::NotFound
        {
            log::warn!("change stream: could not delete {}: {e}", self.path.display());
        }
    }
}

impl Part {
    fn new(dir: &Path, tx: u64) -> Part {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        Part { path: dir.join(format!("open-{tx}-{n}.part")), file: Mutex::new(None) }
    }

    /// Writes `ops`, in order, and returns where they are.
    fn write(&self, ops: &[Op]) -> io::Result<(u64, u64)> {
        let mut held = self.file.lock();
        if held.is_none() {
            let file = OpenOptions::new().read(true).write(true).create_new(true).open(&self.path)?;
            *held = Some((Arc::new(file), 0));
        }
        let (file, end) = held.as_mut().expect("made above");
        let from = *end;
        let mut at = from;
        let mut block = Vec::with_capacity(BLOCK + (BLOCK >> 2));
        for op in ops {
            put_op(&mut block, op);
            if block.len() >= BLOCK {
                file.write_all_at(&block, at)?;
                at += block.len() as u64;
                block.clear();
            }
        }
        file.write_all_at(&block, at)?;
        at += block.len() as u64;
        *end = at;
        Ok((from, at))
    }

    fn file(&self) -> Option<Arc<File>> {
        self.file.lock().as_ref().map(|(f, _)| f.clone())
    }
}

/// One change: its place among all, which of its transaction's layouts it
/// was made in, and the row.
struct Op {
    seq: u64,
    layout: u32,
    raw: Raw,
}

/// What one transaction id has changed so far.
#[derive(Default)]
pub(crate) struct Changes {
    ops: Vec<Op>,
    /// Of `ops`, about.
    bytes: usize,
    part: Option<Arc<Part>>,
    /// Where in `part` each spilled run is, in order within itself.
    runs: Vec<(u64, u64)>,
    /// The tables it changed, each as it was then: one more where a table's
    /// schema changed in between.
    layouts: Vec<Arc<Layout>>,
    /// Where in `layouts` each is, by its address, and the last one asked.
    places: HashMap<usize, u32>,
    last: u32,
    /// Why some of it is not here: the transaction cannot commit.
    failed: Option<String>,
}

impl Changes {
    /// Adds one, and says how much waits in memory.
    pub(crate) fn push(&mut self, seq: u64, layout: &Arc<Layout>, raw: Raw) -> usize {
        // Nothing more is kept for a transaction that cannot commit.
        if self.failed.is_some() {
            return 0;
        }
        self.bytes += raw_bytes(&raw);
        if !self.layouts.get(self.last as usize).is_some_and(|l| Arc::ptr_eq(l, layout)) {
            self.last = *self.places.entry(Arc::as_ptr(layout) as usize).or_insert_with(|| {
                self.layouts.push(layout.clone());
                (self.layouts.len() - 1) as u32
            });
        }
        self.ops.push(Op { seq, layout: self.last, raw });
        self.bytes
    }

    pub(crate) fn layouts(&self) -> &[Arc<Layout>] {
        &self.layouts
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ops.is_empty() && self.runs.is_empty()
    }

    pub(crate) fn failed(&self) -> Option<&str> {
        self.failed.as_deref()
    }

    pub(crate) fn spilled(&self) -> bool {
        !self.runs.is_empty()
    }

    /// Takes what waits in memory, and the file it goes to.
    fn take(&mut self, dir: &Path, tx: u64) -> (Vec<Op>, Arc<Part>) {
        self.bytes = 0;
        let part = self.part.get_or_insert_with(|| Arc::new(Part::new(dir, tx))).clone();
        (std::mem::take(&mut self.ops), part)
    }
}

/// Moves what `tx` has waiting in memory into its file. `with` runs its
/// argument on the transaction's changes, if it still has any: they are not
/// kept from others while the disk is written.
pub(crate) fn spill(dir: &Path, tx: u64, with: impl Fn(&mut dyn FnMut(&mut Changes))) {
    let mut taken = None;
    with(&mut |changes| taken = Some(changes.take(dir, tx)));
    let Some((mut ops, part)) = taken else { return };
    if ops.is_empty() {
        return;
    }
    ops.sort_by_key(|op| op.seq);
    match part.write(&ops) {
        Ok((from, to)) => {
            with(&mut |changes| changes.runs.push((from, to)));
            if to >= SPOKEN_OF && (from.max(1).ilog2() < to.ilog2()) {
                log::warn!(
                    "transaction {tx} is still open and has {} MB of changes waiting in {} for the replication slots",
                    to >> 20,
                    dir.display()
                );
            }
        }
        Err(e) => {
            log::error!("change stream: the changes of transaction {tx} could not be written to {}: {e}", part.path.display());
            with(&mut |changes| {
                changes.failed = Some(e.to_string());
                changes.ops = Vec::new();
                changes.bytes = 0;
            });
        }
    }
}

/// Deletes what transactions of an earlier run left behind: none of them is
/// open any more, and none of these files belongs to a commit.
pub(crate) fn clear(dir: &Path) -> io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(|n| n.ends_with(".part")) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// The file a prepared transaction's changes wait in.
pub(crate) fn kept_name(root: u64) -> String {
    format!("prepared-{root}.changes")
}

/// Those there are, each with its transaction.
pub(crate) fn kept_in(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut kept = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let root = name.to_str().and_then(|n| n.strip_prefix("prepared-")?.strip_suffix(".changes")?.parse().ok());
        if let Some(root) = root {
            kept.push((root, entry.path()));
        }
    }
    Ok(kept)
}

fn image_bytes(image: &Image) -> usize {
    24 + image.iter().map(|(_, _, b)| 48 + b.len()).sum::<usize>()
}

fn raw_bytes(raw: &Raw) -> usize {
    64 + match raw {
        Raw::Insert { new: one } | Raw::Delete { old: one } => image_bytes(one),
        Raw::Update { old, new } => image_bytes(old) + image_bytes(new),
    }
}

fn put_image(b: &mut Vec<u8>, image: &Image) {
    b.extend_from_slice(&(image.len() as u32).to_le_bytes());
    for (write_order, kind, bytes) in image {
        b.extend_from_slice(&write_order.to_le_bytes());
        b.push(*kind);
        b.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        b.extend_from_slice(bytes);
    }
}

fn put_op(b: &mut Vec<u8>, op: &Op) {
    b.extend_from_slice(&op.seq.to_le_bytes());
    b.extend_from_slice(&op.layout.to_le_bytes());
    match &op.raw {
        Raw::Insert { new } => {
            b.push(b'I');
            put_image(b, new);
        }
        Raw::Delete { old } => {
            b.push(b'D');
            put_image(b, old);
        }
        Raw::Update { old, new } => {
            b.push(b'U');
            put_image(b, old);
            put_image(b, new);
        }
    }
}

pub(crate) fn damaged(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("damaged: {what}"))
}

/// The next `n` bytes. Read as they come: a length that is damaged does not
/// ask for memory the file cannot fill.
pub(crate) fn take_bytes(r: &mut impl Read, n: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(n.min(BLOCK as u64) as usize);
    r.take(n).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != n {
        return Err(damaged("it ends within a value"));
    }
    Ok(bytes)
}

pub(crate) fn take_array<const N: usize>(r: &mut impl Read) -> io::Result<[u8; N]> {
    let mut bytes = [0u8; N];
    r.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn take_image(r: &mut impl Read) -> io::Result<Image> {
    let n = u32::from_le_bytes(take_array(r)?);
    let mut image = Vec::with_capacity(n.min(1 << 12) as usize);
    for _ in 0..n {
        let write_order = u32::from_le_bytes(take_array(r)?);
        let [kind] = take_array::<1>(r)?;
        let len = u64::from_le_bytes(take_array(r)?);
        image.push((write_order, kind, take_bytes(r, len)?));
    }
    Ok(image)
}

fn take_op(r: &mut impl Read) -> io::Result<Op> {
    let seq = u64::from_le_bytes(take_array(r)?);
    let layout = u32::from_le_bytes(take_array(r)?);
    let raw = match take_array::<1>(r)? {
        [b'I'] => Raw::Insert { new: take_image(r)? },
        [b'D'] => Raw::Delete { old: take_image(r)? },
        [b'U'] => {
            let old = take_image(r)?;
            Raw::Update { old, new: take_image(r)? }
        }
        _ => return Err(damaged("a change of no known kind")),
    };
    Ok(Op { seq, layout, raw })
}

/// The bytes `at..end` of a file, read by position: the handle is shared.
pub(crate) struct Span {
    file: Arc<File>,
    at: u64,
    end: u64,
    /// The checksum of what was read, where it is wanted.
    sum: Option<crc32fast::Hasher>,
}

impl Span {
    pub(crate) fn new(file: Arc<File>, at: u64, end: u64) -> Span {
        Span { file, at, end, sum: None }
    }
}

impl Read for Span {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = (self.end.saturating_sub(self.at)).min(buf.len() as u64) as usize;
        if n == 0 {
            return Ok(0);
        }
        self.file.read_exact_at(&mut buf[..n], self.at)?;
        self.at += n as u64;
        if let Some(sum) = &mut self.sum {
            sum.update(&buf[..n]);
        }
        Ok(n)
    }
}

/// The changes of a transaction's ids in the order they were made.
///
/// It borrows them: they are all still there when the reading fails.
pub(crate) struct Merged<'a> {
    runs: Vec<Run<'a>>,
    /// Each run's next change by its place, the first one on top.
    heads: BinaryHeap<Reverse<(u64, usize)>>,
}

/// A change as it is read: of which of the ids, in which of its layouts.
pub(crate) struct Next<'a> {
    pub(crate) of: usize,
    pub(crate) layout: u32,
    pub(crate) raw: Cow<'a, Raw>,
}

struct Run<'a> {
    of: usize,
    next: Option<Next<'a>>,
    rest: Rest<'a>,
}

enum Rest<'a> {
    File(BufReader<Span>),
    Memory(std::slice::Iter<'a, Op>),
}

impl<'a> Run<'a> {
    /// Moves to the next change and returns its place.
    fn advance(&mut self) -> io::Result<Option<u64>> {
        let next = match &mut self.rest {
            Rest::Memory(ops) => ops.next().map(|op| (op.seq, op.layout, Cow::Borrowed(&op.raw))),
            Rest::File(r) => {
                if r.buffer().is_empty() && r.get_ref().at >= r.get_ref().end {
                    None
                } else {
                    let op = take_op(r)?;
                    Some((op.seq, op.layout, Cow::Owned(op.raw)))
                }
            }
        };
        let place = next.as_ref().map(|(seq, _, _)| *seq);
        self.next = next.map(|(_, layout, raw)| Next { of: self.of, layout, raw });
        Ok(place)
    }
}

impl<'a> Merged<'a> {
    pub(crate) fn of(all: &'a mut [Changes]) -> io::Result<Merged<'a>> {
        for changes in all.iter_mut() {
            changes.ops.sort_by_key(|op| op.seq);
        }
        let all: &'a [Changes] = all;
        let count: usize = all.iter().map(|c| c.runs.len()).sum();
        // Together about a spilled run's size, however many there are.
        let buffer = ((16 << 20) / count.max(1)).clamp(8 << 10, 64 << 10);
        let mut merged = Merged { runs: Vec::with_capacity(count + all.len()), heads: BinaryHeap::new() };
        for (of, changes) in all.iter().enumerate() {
            if let Some(file) = changes.part.as_ref().and_then(|part| part.file()) {
                for (from, to) in &changes.runs {
                    let span = Span::new(file.clone(), *from, *to);
                    merged.runs.push(Run { of, next: None, rest: Rest::File(BufReader::with_capacity(buffer, span)) });
                }
            }
            merged.runs.push(Run { of, next: None, rest: Rest::Memory(changes.ops.iter()) });
        }
        for i in 0..merged.runs.len() {
            if let Some(seq) = merged.runs[i].advance()? {
                merged.heads.push(Reverse((seq, i)));
            }
        }
        Ok(merged)
    }

    pub(crate) fn next(&mut self) -> io::Result<Option<Next<'a>>> {
        let Some(Reverse((_, i))) = self.heads.pop() else { return Ok(None) };
        let next = self.runs[i].next.take();
        if let Some(seq) = self.runs[i].advance()? {
            self.heads.push(Reverse((seq, i)));
        }
        Ok(next)
    }
}

// ----------------------------------------------------------- at its commit

/// A large transaction's record as it is written, in a file no reader knows
/// until the spool takes it.
pub(crate) struct Whole {
    pub(crate) path: PathBuf,
    /// It has become a segment: not this one's to delete.
    pub(crate) adopted: bool,
    file: Arc<File>,
    head: Head,
    /// Where the changes begin: past the frame and the head.
    start: u64,
    at: u64,
    block: Vec<u8>,
    sum: crc32fast::Hasher,
    count: u64,
    /// The largest record written as one.
    limit: u64,
}

impl Drop for Whole {
    fn drop(&mut self) {
        if !self.adopted
            && let Err(e) = std::fs::remove_file(&self.path)
            && e.kind() != io::ErrorKind::NotFound
        {
            log::warn!("change stream: could not delete {}: {e}", self.path.display());
        }
    }
}

impl Whole {
    pub(crate) fn new(dir: &Path, limit: u64, root: u64, xid: u32, commit_micros: i64, rels: Vec<Arc<RelationDesc>>) -> io::Result<Whole> {
        if rels.len() > usize::from(u16::MAX) - 1 {
            return Err(io::Error::other("54000: a transaction changed more tables than a replication slot can be told of at once"));
        }
        let path = dir.join(format!("whole-{root}-{}.part", NEXT.fetch_add(1, Ordering::Relaxed)));
        let file = Arc::new(OpenOptions::new().read(true).write(true).create_new(true).open(&path)?);
        let head = Head { lsn: 0, root, xid, commit_micros, rels: Arc::new(rels), count: 0 };
        let start = 8 + head.encode().len() as u64;
        let sum = crc32fast::Hasher::new();
        Ok(Whole { path, adopted: false, file, head, start, at: start, block: Vec::with_capacity(BLOCK + (BLOCK >> 2)), sum, count: 0, limit })
    }

    /// Adds `change`, of the `rel`th of the relations given.
    pub(crate) fn put(&mut self, rel: u16, change: &Change) -> io::Result<()> {
        cdc_spool::put_change(&mut self.block, rel, change);
        self.count += 1;
        if self.block.len() >= BLOCK { self.write_block() } else { Ok(()) }
    }

    fn write_block(&mut self) -> io::Result<()> {
        self.sum.update(&self.block);
        self.file.write_all_at(&self.block, self.at)?;
        self.at += self.block.len() as u64;
        self.block.clear();
        Ok(())
    }

    pub(crate) fn root(&self) -> u64 {
        self.head.root
    }

    /// Writes what is left and makes the changes durable.
    pub(crate) fn finish(&mut self) -> io::Result<()> {
        self.write_block()?;
        self.block = Vec::new();
        self.head.count = match u32::try_from(self.count) {
            Ok(n) if n != FOLLOWS && self.at - 8 <= self.limit => n,
            _ => FOLLOWS,
        };
        if self.head.count == FOLLOWS {
            let mut footer = Vec::with_capacity(FOOTER as usize);
            footer.extend_from_slice(&self.count.to_le_bytes());
            footer.extend_from_slice(&(self.at - self.start).to_le_bytes());
            footer.extend_from_slice(&self.sum.clone().finalize().to_le_bytes());
            footer.extend_from_slice(MARK);
            self.file.write_all_at(&footer, self.at)?;
        }
        self.file.sync_data()
    }

    /// Finishes it without a position, under the name `path`, durably: the
    /// changes of a prepared transaction.
    pub(crate) fn keep(mut self, path: &Path) -> io::Result<Stored> {
        self.finish()?;
        let stored = self.seal(0)?;
        std::fs::rename(&self.path, path)?;
        self.adopted = true;
        if let Err(e) = path.parent().map_or(Ok(()), cdc_spool::sync_dir) {
            cdc_spool::delete(vec![path.to_path_buf()]);
            return Err(e);
        }
        Ok(stored)
    }

    /// Gives it its position, durably, and says what a slot is handed.
    pub(crate) fn seal(&mut self, lsn: u64) -> io::Result<Stored> {
        self.head.lsn = lsn;
        let head = self.head.encode();
        let mut sum = crc32fast::Hasher::new();
        sum.update(&head);
        let seed = sum.clone().finalize();
        let mut len = head.len() as u64;
        if self.head.count != FOLLOWS {
            sum.combine(&self.sum);
            len = self.at - 8;
        }
        let whole = sum.finalize();
        let mut frame = Vec::with_capacity(head.len() + 8);
        frame.extend_from_slice(&(len as u32).to_le_bytes());
        frame.extend_from_slice(&whole.to_le_bytes());
        frame.extend_from_slice(&head);
        self.file.write_all_at(&frame, 0)?;
        self.file.sync_data()?;
        let (before, crc) = if self.head.count == FOLLOWS {
            ((0, 0), self.sum.clone().finalize())
        } else {
            ((seed, head.len() as u64), whole)
        };
        Ok(Stored { file: self.file.clone(), start: self.start, end: self.at, count: self.count, rels: self.head.rels.clone(), before, crc })
    }
}

// ------------------------------------------------------------- as it is read

/// The changes of a large transaction, where they are on disk. The file
/// stays readable while this lives, its name gone or not.
#[derive(Clone, Debug)]
pub struct Stored {
    file: Arc<File>,
    start: u64,
    end: u64,
    count: u64,
    rels: Arc<Vec<Arc<RelationDesc>>>,
    /// The checksum of what precedes the changes and counts with them, and
    /// how long that is.
    before: (u32, u64),
    crc: u32,
}

impl Stored {
    /// The changes of a record that is one: `head` read from `body_at`, the
    /// changes from `start` to `end`, `crc` that of the whole body.
    pub(crate) fn in_record(file: Arc<File>, head: &Head, body_at: u64, start: u64, end: u64, crc: u32) -> io::Result<Stored> {
        let mut before = vec![0u8; (start - body_at) as usize];
        file.read_exact_at(&mut before, body_at)?;
        let before = (crc32fast::hash(&before), before.len() as u64);
        Ok(Stored { file, start, end, count: u64::from(head.count), rels: head.rels.clone(), before, crc })
    }

    /// The changes that follow a record from `start` to the file's footer.
    pub(crate) fn following(file: Arc<File>, head: &Head, start: u64) -> io::Result<Stored> {
        let len = file.metadata()?.len();
        let Some(end) = len.checked_sub(FOOTER).filter(|end| *end >= start) else {
            return Err(damaged("a transaction's changes are missing"));
        };
        let mut footer = [0u8; FOOTER as usize];
        file.read_exact_at(&mut footer, end)?;
        let count = u64::from_le_bytes(footer[0..8].try_into().expect("eight bytes"));
        let bytes = u64::from_le_bytes(footer[8..16].try_into().expect("eight bytes"));
        let crc = u32::from_le_bytes(footer[16..20].try_into().expect("four bytes"));
        if &footer[20..28] != MARK || bytes != end - start {
            return Err(damaged("a transaction's changes are not whole"));
        }
        Ok(Stored { file, start, end, count, rels: head.rels.clone(), before: (0, 0), crc })
    }

    /// Those [`Whole::keep`] left at `path` for transaction `root`. What is
    /// damaged among them is found as they are read.
    pub(crate) fn kept(path: &Path, root: u64) -> io::Result<Stored> {
        let file = Arc::new(File::open(path)?);
        let len = file.metadata()?.len();
        let mut from = BufReader::new(Span::new(file.clone(), 0, len));
        let end = 8 + u64::from(u32::from_le_bytes(take_array(&mut from)?));
        let crc = u32::from_le_bytes(take_array(&mut from)?);
        let head = Head::read(&mut from)?;
        let start = 8 + head.encode().len() as u64;
        if end > len || start > end || head.root != root {
            return Err(damaged("it is not the transaction's"));
        }
        if head.count != FOLLOWS {
            return Stored::in_record(file, &head, 8, start, end, crc);
        }
        if cdc_spool::checksum(&file, 8, end)? != crc {
            return Err(damaged("what is said of the changes"));
        }
        Stored::following(file, &head, start)
    }

    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn rels(&self) -> &[Arc<RelationDesc>] {
        &self.rels
    }

    /// Reads them from the first one on.
    pub fn read(&self) -> StoredReader {
        let mut span = Span::new(self.file.clone(), self.start, self.end);
        span.sum = Some(crc32fast::Hasher::new_with_initial_len(self.before.0, self.before.1));
        StoredReader { from: BufReader::with_capacity(64 << 10, span), left: self.count, rels: self.rels.clone(), crc: self.crc, over: false }
    }
}

pub struct StoredReader {
    from: BufReader<Span>,
    left: u64,
    rels: Arc<Vec<Arc<RelationDesc>>>,
    crc: u32,
    over: bool,
}

impl StoredReader {
    /// The next changes, about [`BLOCK`] bytes of them; `None` after the
    /// last. Those that hold the last one come only once the whole is found
    /// to be what was written.
    pub fn next_block(&mut self) -> io::Result<Option<Vec<Change>>> {
        if self.over {
            return Ok(None);
        }
        let mut block = Vec::new();
        let mut bytes = 0;
        while self.left > 0 && bytes < BLOCK {
            let change = cdc_spool::take_change(&mut self.from, &self.rels)?;
            bytes += crate::core::cdc::change_bytes(&change);
            block.push(change);
            self.left -= 1;
        }
        if self.left == 0 {
            self.over = true;
            let span = self.from.get_ref();
            let read = self.from.buffer().is_empty() && span.at == span.end;
            if !read || span.sum.clone().is_none_or(|s| s.finalize() != self.crc) {
                return Err(damaged("a transaction's changes are not what was written"));
            }
        }
        Ok(Some(block))
    }
}
