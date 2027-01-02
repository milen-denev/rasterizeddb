//! Rows written to a file in parts, for a GROUP BY or a join that would hold
//! more than there is room for ([`super::room`]).
//!
//! Every row goes to the part its key's hash says, so one part after another
//! can be grouped, or joined to its like, with only that part in memory. The
//! file has no name (it is gone when the statement is, whichever way that
//! ends) and is never read by anyone else: its form may change freely.
//! Numbers are stored as their distance from the block's smallest in as few
//! bytes as that takes, text as it is or by its dictionary.

use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use super::value::{Batch, Col, Data, StrVec, Ty};
use crate::core::db_type::DbType;
use crate::core::rql::pg_numeric::PgNum;
use crate::core::temp_files::OnFiles;

/// Bytes a part gathers before they are written.
const BLOCK: usize = 256 << 10;

/// One written batch: its place, length and rows.
#[derive(Clone, Copy)]
pub struct Block {
    at: u64,
    len: usize,
    pub rows: usize,
}

#[derive(Default)]
struct Part {
    waiting: Vec<Batch>,
    bytes: usize,
    blocks: Vec<Block>,
}

pub struct Parts {
    file: File,
    end: AtomicU64,
    shape: OnceLock<Vec<(Ty, DbType)>>,
    /// The columns of a file no row came to.
    empty: Vec<(Ty, DbType)>,
    parts: Vec<Mutex<Part>>,
    spilled: Option<Arc<super::room::Spilled>>,
    held: OnFiles,
}

/// The part among `n` of a row whose key's hash is `h`. Not by the bits a
/// hash table in memory takes its slots from, nor the shared groups' parts.
#[inline(always)]
pub fn part_of(h: u64, n: usize) -> u32 {
    ((h.wrapping_mul(0xD6E8_FEB8_6659_FD93) >> 32) * n as u64 >> 32) as u32
}

impl Parts {
    /// `n` parts for rows of the columns `empty`.
    pub fn new(n: usize, empty: Vec<(Ty, DbType)>) -> Result<Parts, String> {
        let room = super::room::current();
        let file = nameless(room.as_ref().and_then(|r| r.dir.as_deref())).map_err(failed)?;
        let spilled = room.as_ref().and_then(|r| r.spilled.clone());
        if let Some(s) = &spilled {
            s.files.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Parts {
            file,
            spilled,
            held: super::room::on_files(),
            end: AtomicU64::new(0),
            shape: OnceLock::new(),
            empty,
            parts: (0..n).map(|_| Mutex::default()).collect(),
        })
    }

    pub fn len(&self) -> usize {
        self.parts.len()
    }

    /// Row `i` of `b` to part `to[i]`.
    pub fn put(&self, b: &Batch, to: &[u32]) -> Result<(), String> {
        if b.rows == 0 {
            return Ok(());
        }
        super::room::check()?;
        self.shape.get_or_init(|| b.cols.iter().map(|c| (c.ty, c.db.clone())).collect());
        let (order, ends) = super::run::by_part(to, self.parts.len());
        for (i, part) in self.parts.iter().enumerate().filter(|(i, _)| ends[*i] < ends[*i + 1]) {
            let rows = own(b.gather(&order[ends[i]..ends[i + 1]]));
            let full = {
                let mut p = part.lock().unwrap_or_else(PoisonError::into_inner);
                p.bytes += rows.bytes();
                p.waiting.push(rows);
                if p.bytes < BLOCK {
                    continue;
                }
                p.bytes = 0;
                std::mem::take(&mut p.waiting)
            };
            self.write(part, full)?;
        }
        Ok(())
    }

    /// `b`'s rows after those already in part `part`, in a block of about
    /// [`BLOCK`] bytes for each such stretch of them.
    pub fn push(&self, part: usize, b: Batch) -> Result<(), String> {
        if b.rows == 0 {
            return Ok(());
        }
        super::room::check()?;
        self.shape.get_or_init(|| b.cols.iter().map(|c| (c.ty, c.db.clone())).collect());
        let per = (b.rows * BLOCK / b.bytes().max(1)).clamp(256, b.rows.max(256));
        let mut at = 0;
        while at < b.rows {
            let n = per.min(b.rows - at);
            let rows = own(if n == b.rows { b.clone() } else { b.slice(at, n) });
            at += n;
            let full = {
                let mut p = self.parts[part].lock().unwrap_or_else(PoisonError::into_inner);
                p.bytes += rows.bytes();
                p.waiting.push(rows);
                if p.bytes < BLOCK {
                    continue;
                }
                p.bytes = 0;
                std::mem::take(&mut p.waiting)
            };
            self.write(&self.parts[part], full)?;
        }
        Ok(())
    }

    fn write(&self, part: &Mutex<Part>, waiting: Vec<Batch>) -> Result<(), String> {
        let all = Batch::concat(waiting, &[]);
        if all.rows == 0 {
            return Ok(());
        }
        let mut out = Vec::with_capacity(all.bytes() / 2 + 64);
        all.cols.iter().for_each(|c| put_col(&mut out, c));
        let at = self.end.fetch_add(out.len() as u64, Ordering::Relaxed);
        super::room::to_file(out.len() as u64)?;
        self.held.grow(out.len() as u64)?;
        write_at(&self.file, &out, at).map_err(failed)?;
        super::room::SPILLED.fetch_add(out.len() as u64, Ordering::Relaxed);
        if let Some(s) = &self.spilled {
            s.bytes.fetch_add(out.len() as u64, Ordering::Relaxed);
        }
        part.lock().unwrap_or_else(PoisonError::into_inner).blocks.push(Block { at, len: out.len(), rows: all.rows });
        Ok(())
    }

    /// Writes what still waits. Called once, when every row was put.
    pub fn finish(&self) -> Result<(), String> {
        super::run::try_par(self.parts.iter().collect(), |part| {
            let waiting = std::mem::take(&mut part.lock().unwrap_or_else(PoisonError::into_inner).waiting);
            self.write(part, waiting)
        })?;
        Ok(())
    }

    pub fn shape(&self) -> &[(Ty, DbType)] {
        self.shape.get().unwrap_or(&self.empty)
    }

    pub fn blocks(&self, part: usize) -> Vec<Block> {
        self.parts[part].lock().unwrap_or_else(PoisonError::into_inner).blocks.clone()
    }

    /// The rows and the written bytes of a part.
    pub fn size(&self, part: usize) -> (usize, usize) {
        self.blocks(part).iter().fold((0, 0), |(r, b), x| (r + x.rows, b + x.len))
    }

    pub fn written(&self) -> u64 {
        self.end.load(Ordering::Relaxed)
    }

    pub fn read(&self, b: Block) -> Result<Batch, String> {
        super::room::check()?;
        let mut bytes = vec![0u8; b.len];
        read_at(&self.file, &mut bytes, b.at).map_err(failed)?;
        let mut from = In { bytes: &bytes };
        let cols = self.shape().iter().map(|(ty, db)| get_col(&mut from, b.rows, *ty, db)).collect::<Option<Vec<Col>>>();
        Ok(Batch::new(cols.ok_or("a spill file's block does not read back")?, b.rows))
    }

    /// Every row of a part as one batch.
    pub fn whole(&self, part: usize) -> Result<Batch, String> {
        let all: Vec<Batch> = self.blocks(part).into_iter().map(|b| self.read(b)).collect::<Result<_, _>>()?;
        Ok(Batch::concat(all, self.shape()))
    }
}

/// A file of bytes put one after another, by any worker: an answer's.
pub struct Loose {
    file: File,
    end: AtomicU64,
    spilled: Option<Arc<super::room::Spilled>>,
    held: OnFiles,
}

impl Loose {
    pub fn new() -> Result<Loose, String> {
        let room = super::room::current();
        let file = nameless(room.as_ref().and_then(|r| r.dir.as_deref())).map_err(failed)?;
        let spilled = room.as_ref().and_then(|r| r.spilled.clone());
        if let Some(s) = &spilled {
            s.files.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Loose { file, end: AtomicU64::new(0), spilled, held: super::room::on_files() })
    }

    /// Writes `bytes`; where they lie.
    pub fn put(&self, bytes: &[u8]) -> Result<u64, String> {
        let n = bytes.len() as u64;
        super::room::to_file(n)?;
        self.held.grow(n)?;
        let at = self.end.fetch_add(n, Ordering::Relaxed);
        write_at(&self.file, bytes, at).map_err(failed)?;
        super::room::SPILLED.fetch_add(n, Ordering::Relaxed);
        if let Some(s) = &self.spilled {
            s.bytes.fetch_add(n, Ordering::Relaxed);
        }
        Ok(at)
    }

    pub fn read(&self, at: u64, len: usize) -> Result<Vec<u8>, String> {
        let mut bytes = vec![0u8; len];
        read_at(&self.file, &mut bytes, at).map_err(|e| format!("could not read a temporary file: {e}"))?;
        Ok(bytes)
    }
}

/// Where the files lie of a statement whose database is kept at `dir`.
pub fn dir_of(dir: Option<&Path>) -> std::path::PathBuf {
    match (given_dir(), dir) {
        (Some(given), _) => given.to_path_buf(),
        (None, Some(dir)) => dir.to_path_buf(),
        (None, None) => std::env::temp_dir(),
    }
}

/// `RDB_SPILL_DIR`: the directory of every such file.
fn given_dir() -> Option<&'static Path> {
    static DIR: OnceLock<Option<std::path::PathBuf>> = OnceLock::new();
    DIR.get_or_init(|| std::env::var_os("RDB_SPILL_DIR").map(Into::into)).as_deref()
}

fn failed(e: std::io::Error) -> String {
    // As PostgreSQL says it (53100 for a full disk, by this text).
    format!("could not write to a temporary file: {e}")
}

/// A file with no name in `dir`, or where the system keeps temporary files.
fn nameless(dir: Option<&Path>) -> std::io::Result<File> {
    let made = |dir: &Path| -> std::io::Result<File> {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            let open = std::fs::OpenOptions::new().read(true).write(true).mode(0o600).custom_flags(libc::O_TMPFILE).open(dir);
            if let Ok(f) = open {
                return Ok(f);
            }
        }
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!("rdb-spill-{}-{}.tmp", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let path = dir.join(name);
        let mut how = std::fs::OpenOptions::new();
        how.read(true).write(true).create_new(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_FLAG_DELETE_ON_CLOSE
            how.custom_flags(0x0400_0000);
        }
        let f = how.open(&path)?;
        #[cfg(unix)]
        std::fs::remove_file(&path)?;
        Ok(f)
    };
    made(&dir_of(dir))
}

#[cfg(unix)]
fn write_at(f: &File, b: &[u8], at: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(f, b, at)
}

#[cfg(unix)]
fn read_at(f: &File, b: &mut [u8], at: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, b, at)
}

#[cfg(windows)]
fn write_at(f: &File, mut b: &[u8], mut at: u64) -> std::io::Result<()> {
    while !b.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_write(f, b, at)?;
        b = &b[n..];
        at += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn read_at(f: &File, mut b: &mut [u8], mut at: u64) -> std::io::Result<()> {
    while !b.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_read(f, b, at)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        b = &mut b[n..];
        at += n as u64;
    }
    Ok(())
}

/// `b` with text of its own: what it was gathered from need not be kept
/// until it is written.
pub(super) fn own(mut b: Batch) -> Batch {
    for c in &mut b.cols {
        if let Data::Str(v) = &mut c.data
            && v.dict().is_none()
        {
            let mut mine = StrVec::with_capacity(v.len());
            (0..v.len()).for_each(|i| mine.push(v.get(i)));
            *v = mine;
        }
    }
    b
}

// ---------------------------------------------------------------- blocks

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// Integers as their distance from the smallest, in 0, 1, 2, 4 or 8 bytes.
fn put_ints(out: &mut Vec<u8>, v: &[i64]) {
    let (lo, hi) = v.iter().fold((i64::MAX, i64::MIN), |(l, h), x| (l.min(*x), h.max(*x)));
    let (lo, span) = if v.is_empty() { (0, 0) } else { (lo, hi.wrapping_sub(lo) as u64) };
    let width = match span {
        0 => 0u8,
        x if x <= u8::MAX as u64 => 1,
        x if x <= u16::MAX as u64 => 2,
        x if x <= u32::MAX as u64 => 4,
        _ => 8,
    };
    out.push(width);
    out.extend_from_slice(&lo.to_le_bytes());
    macro_rules! narrow {
        ($t:ty) => {{
            let at = out.len();
            out.resize(at + v.len() * size_of::<$t>(), 0);
            for (o, x) in out[at..].chunks_exact_mut(size_of::<$t>()).zip(v) {
                o.copy_from_slice(&(x.wrapping_sub(lo) as $t).to_le_bytes());
            }
        }};
    }
    match width {
        0 => {}
        1 => narrow!(u8),
        2 => narrow!(u16),
        4 => narrow!(u32),
        _ => narrow!(u64),
    }
}

fn put_col(out: &mut Vec<u8>, c: &Col) {
    match &c.nulls {
        None => out.push(0),
        Some(n) => {
            out.push(1);
            out.extend(n.chunks(8).map(|c| c.iter().enumerate().fold(0u8, |b, (i, x)| b | (*x as u8) << i)));
        }
    }
    match &c.data {
        Data::Bool(v) => {
            out.push(0);
            out.extend(v.iter().map(|b| *b as u8));
        }
        Data::I64(v) => {
            out.push(1);
            put_ints(out, v);
        }
        Data::I128(v) => match v.iter().map(|x| i64::try_from(*x)).collect::<Result<Vec<i64>, _>>() {
            Ok(v) => {
                out.push(2);
                put_ints(out, &v);
            }
            Err(_) => {
                out.push(3);
                v.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
            }
        },
        Data::D64(v, scale) => {
            out.push(4);
            put_u32(out, *scale);
            put_ints(out, v);
        }
        Data::Num(v) => {
            out.push(5);
            for x in v {
                out.extend_from_slice(&x.m.to_le_bytes());
                put_u32(out, x.s);
            }
        }
        Data::F64(v) => {
            out.push(6);
            v.iter().for_each(|x| out.extend_from_slice(&x.to_bits().to_le_bytes()));
        }
        Data::Str(v) => match v.dict() {
            Some((d, codes)) if d.len() * 2 <= codes.len() => {
                out.push(8);
                put_u32(out, d.len() as u32);
                put_text(out, d);
                put_ints(out, &codes.iter().map(|c| *c as i64).collect::<Vec<_>>());
            }
            _ => {
                out.push(7);
                put_text(out, v);
            }
        },
    }
}

fn put_text(out: &mut Vec<u8>, v: &StrVec) {
    let lens: Vec<i64> = (0..v.len()).map(|i| v.get(i).len() as i64).collect();
    put_ints(out, &lens);
    (0..v.len()).for_each(|i| out.extend_from_slice(v.get(i)));
}

struct In<'a> {
    bytes: &'a [u8],
}

impl<'a> In<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (a, b) = self.bytes.split_at_checked(n)?;
        self.bytes = b;
        Some(a)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn ints(&mut self, n: usize) -> Option<Vec<i64>> {
        let width = self.u8()?;
        let lo = i64::from_le_bytes(self.take(8)?.try_into().ok()?);
        macro_rules! wide {
            ($t:ty) => {
                self.take(n.checked_mul(size_of::<$t>())?)?
                    .chunks_exact(size_of::<$t>())
                    .map(|b| lo.wrapping_add(<$t>::from_le_bytes(b.try_into().expect("a whole number")) as i64))
                    .collect()
            };
        }
        Some(match width {
            0 => vec![lo; n],
            1 => wide!(u8),
            2 => wide!(u16),
            4 => wide!(u32),
            _ => wide!(u64),
        })
    }

    fn text(&mut self, n: usize) -> Option<StrVec> {
        let lens = self.ints(n)?;
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let mut at = 0u32;
        for l in lens {
            at = at.checked_add(u32::try_from(l).ok()?)?;
            offsets.push(at);
        }
        Some(StrVec::plain(offsets, self.take(at as usize)?.to_vec()))
    }
}

fn get_col(from: &mut In<'_>, n: usize, ty: Ty, db: &DbType) -> Option<Col> {
    let nulls = match from.u8()? {
        0 => None,
        _ => {
            let bits = from.take(n.div_ceil(8))?;
            Some((0..n).map(|i| bits[i / 8] >> (i % 8) & 1 != 0).collect())
        }
    };
    let data = match from.u8()? {
        0 => Data::Bool(from.take(n)?.iter().map(|b| *b != 0).collect()),
        1 => Data::I64(from.ints(n)?),
        2 => Data::I128(from.ints(n)?.into_iter().map(i128::from).collect()),
        3 => Data::I128(from.take(n * 16)?.chunks_exact(16).map(|b| i128::from_le_bytes(b.try_into().expect("16 bytes"))).collect()),
        4 => {
            let scale = from.u32()?;
            Data::D64(from.ints(n)?, scale)
        }
        5 => Data::Num(
            from.take(n * 20)?
                .chunks_exact(20)
                .map(|b| PgNum {
                    m: i128::from_le_bytes(b[..16].try_into().expect("16 bytes")),
                    s: u32::from_le_bytes(b[16..].try_into().expect("4 bytes")),
                })
                .collect(),
        ),
        6 => Data::F64(from.take(n * 8)?.chunks_exact(8).map(|b| f64::from_bits(u64::from_le_bytes(b.try_into().expect("8 bytes")))).collect()),
        8 => {
            let words = from.u32()? as usize;
            let dict = Arc::new(from.text(words)?);
            let codes = from.ints(n)?.into_iter().map(|c| c as u32).collect();
            Data::Str(StrVec::coded(dict, codes))
        }
        _ => Data::Str(from.text(n)?),
    };
    Some(Col { ty, db: db.clone(), data, nulls })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(ty: Ty, data: Data, nulls: Option<Vec<bool>>) -> Col {
        Col { ty, db: ty.db(), data, nulls }
    }

    #[test]
    fn rows_come_back_from_their_parts() {
        let n = 10_000usize;
        let mut text = StrVec::with_capacity(n);
        (0..n).for_each(|i| text.push("é".repeat(i % 7).as_bytes()));
        let mut words = StrVec::with_capacity(3);
        ["", "a", "another"].iter().for_each(|w| words.push(w.as_bytes()));
        let b = Batch::new(
            vec![
                col(Ty::Int, Data::I64((0..n as i64).map(|i| if i % 11 == 0 { i64::MIN + i } else { i64::MAX - i }).collect()), None),
                col(Ty::Int, Data::I64((0..n as i64).map(|i| i % 200).collect()), Some((0..n).map(|i| i % 3 == 0).collect())),
                col(Ty::Dec(2), Data::I128((0..n as i128).map(|i| i << 70).collect()), None),
                col(Ty::Dec(2), Data::D64((0..n as i64).map(|i| -i).collect(), 2), None),
                col(Ty::Num, Data::Num((0..n).map(|i| PgNum { m: -(i as i128), s: i as u32 % 5 }).collect()), None),
                col(Ty::F64, Data::F64((0..n).map(|i| if i == 5 { f64::NAN } else { -(i as f64) / 3.0 }).collect()), None),
                col(Ty::Bool, Data::Bool((0..n).map(|i| i % 2 == 0).collect()), None),
                col(Ty::Str, Data::Str(text), Some((0..n).map(|i| i % 5 == 0).collect())),
                col(Ty::Str, Data::Str(StrVec::coded(Arc::new(words), (0..n as u32).map(|i| i % 3).collect())), None),
            ],
            n,
        );
        let parts = Parts::new(7, Vec::new()).unwrap();
        let to: Vec<u32> = (0..n as u32).map(|i| part_of(i as u64, 7)).collect();
        for at in (0..n).step_by(1000) {
            parts.put(&b.slice(at, 1000), &to[at..at + 1000]).unwrap();
        }
        parts.finish().unwrap();
        for p in 0..7 {
            let rows: Vec<u32> = (0..n as u32).filter(|i| to[*i as usize] == p).collect();
            let (want, got) = (b.gather(&rows), parts.whole(p as usize).unwrap());
            assert_eq!(got.rows, rows.len());
            for (w, g) in want.cols.iter().zip(&got.cols) {
                for i in 0..rows.len() {
                    assert_eq!(format!("{:?}", w.scalar(i)), format!("{:?}", g.scalar(i)));
                }
            }
        }
    }
}
