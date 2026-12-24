//! The `.crdb` file: row groups of a columnar table on their own, to carry
//! rows from one database to another (`EXPORT CRDB`, `IMPORT CRDB`).
//!
//! A file holds the column chunks a table's row groups hold, as they are
//! stored ([`super::chunk`]): nothing is decoded to write one, and a table
//! of the same column types takes them as they are. Each group's chunks are
//! compressed once more together (zstd), which is what makes a file smaller
//! than the table it came from.
//!
//! ```text
//! magic            8   "CRDB\x01\r\n\0"
//! header length    4
//! header           …   version, flags, file id, made at, rows, groups,
//!                      the caller's block, table name, columns
//! header crc32     4
//! group            …   'G', rows, columns, stored length, length, body
//!   body (zstd)        per column: its place in the header's list, its
//!                      encoding and statistics, its chunk
//! end              1   'E'
//! sha-256         32   of every byte before it
//! ```
//!
//! The caller's block is the caller's: kept byte for byte, never read here.
//! The file id names the file to an import that is asked to take each file
//! once. Every length is checked on reading, every chunk by its own
//! checksum, and the whole by its hash, before a row of it is stored.

use super::chunk::{self, Encoding, Stats};
use super::group::{ChunkMeta, GROUP_BYTES, GROUP_ROWS};
use super::types::Class;

pub const MAGIC: &[u8; 8] = b"CRDB\x01\r\n\0";
const VERSION: u16 = 1;
/// The groups' bodies are zstd frames.
const FLAG_ZSTD: u16 = 1;
/// The most a group's body may say it holds, and a header: a file that
/// claims more is refused before anything is allocated for it.
const BODY_MOST: usize = 1 << 30;
const HEADER_MOST: usize = 16 << 20;
/// The most a group's constants and dictionaries may be decoded to, beside
/// the bytes they are stored in. Few bytes can say very many: a group is cut
/// at [`GROUP_BYTES`] of values, its last row among them.
const REPEATED_MOST: u64 = 4 * GROUP_BYTES as u64;
/// The most bytes of the caller's block.
pub const META_MOST: usize = 1 << 20;
const LEVEL: i32 = 9;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileColumn {
    pub name: String,
    /// The column's type as SQL writes it (`numeric(15,2)`, `timestamptz`).
    pub sql_type: String,
    pub class: Class,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub file_id: [u8; 16],
    /// Microseconds since 1970-01-01 UTC.
    pub made_at: i64,
    pub rows: u64,
    pub groups: u32,
    /// The caller's block.
    pub meta: Vec<u8>,
    pub table: String,
    pub columns: Vec<FileColumn>,
}

/// One column of a group: its place in [`Header::columns`] and its chunk.
#[derive(Clone, Debug, PartialEq)]
pub struct FileChunk {
    pub column: u16,
    pub encoding: Encoding,
    pub stats: Stats,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FileGroup {
    pub rows: u32,
    pub chunks: Vec<FileChunk>,
}

impl FileGroup {
    /// The group as a table's segment holds it: the chunks one after the
    /// other, and where each is.
    pub fn stored(&self) -> (Vec<u8>, Vec<ChunkMeta>) {
        let mut bytes = Vec::with_capacity(self.chunks.iter().map(|c| c.bytes.len()).sum());
        let mut metas = Vec::with_capacity(self.chunks.len());
        for c in &self.chunks {
            metas.push(ChunkMeta { offset: bytes.len() as u32, len: c.bytes.len() as u32, encoding: c.encoding, stats: c.stats.clone() });
            bytes.extend_from_slice(&c.bytes);
        }
        (bytes, metas)
    }

    /// About what its rows take written out one by one, a repeated value
    /// every time it comes.
    pub fn written_out(&self) -> Result<u64, String> {
        let mut bytes = self.rows as u64 * self.chunks.len() as u64 * CELL;
        for c in &self.chunks {
            bytes += (c.bytes.len() as u64).max(chunk::repeated_bytes(&c.bytes)?).max(chunk::symbol_bytes(&c.bytes)?);
        }
        Ok(bytes)
    }

    /// The group as groups of `rows` rows each, the last of what is left. One
    /// column is taken apart at a time, and of one that says each value once
    /// the rows of one part.
    pub fn cut(&self, rows: u32) -> Result<Vec<FileGroup>, String> {
        let rows = rows.max(1);
        let mut parts: Vec<FileGroup> = (0..self.rows)
            .step_by(rows as usize)
            .map(|from| FileGroup { rows: rows.min(self.rows - from), chunks: Vec::with_capacity(self.chunks.len()) })
            .collect();
        for c in &self.chunks {
            let class = chunk::header(&c.bytes)?.class;
            let coded = chunk::DictReader::open(&c.bytes, true)?;
            let whole = if coded.is_none() { Some(chunk::decode(&c.bytes)?) } else { None };
            let mut from = 0;
            for part in &mut parts {
                let n = part.rows as usize;
                let column = match (&coded, &whole) {
                    (Some((values, codes)), _) => {
                        let mut column = chunk::ColumnBuilder::new(class, n);
                        for (i, code) in codes.range(from, n)?.into_iter().enumerate() {
                            let valid = codes.validity().is_none_or(|v| v.is_valid(from + i));
                            column.push(valid.then(|| values.bytes(code as usize)))?;
                        }
                        column.finish()
                    }
                    (None, Some(whole)) => rows_of(whole, from, n),
                    (None, None) => return Err("a column was not read".into()),
                };
                let made = chunk::encode(class, &column)?;
                part.chunks.push(FileChunk { column: c.column, encoding: made.encoding, stats: made.stats, bytes: made.bytes });
                from += n;
            }
        }
        Ok(parts)
    }
}

/// What a cell takes in a row beside its value, about.
const CELL: u64 = 16;

/// The rows `from..from + n` of `column`.
fn rows_of(column: &chunk::Column, from: usize, n: usize) -> chunk::Column {
    use chunk::Data;
    let validity = column.validity.as_ref().map(|v| super::bits::Validity::from_bools((from..from + n).map(|i| v.is_valid(i))));
    let data = match &column.data {
        Data::Int(v) => Data::Int(v[from..from + n].to_vec()),
        Data::Fixed { width, bytes } => {
            let w = *width as usize;
            Data::Fixed { width: *width, bytes: bytes[from * w..(from + n) * w].to_vec() }
        }
        Data::Var { offsets, bytes } => {
            let (first, last) = (offsets[from], offsets[from + n]);
            Data::Var { offsets: offsets[from..=from + n].iter().map(|o| o - first).collect(), bytes: bytes[first as usize..last as usize].to_vec() }
        }
    };
    chunk::Column { rows: n, validity: validity.filter(|v| v.null_count() > 0), data }
}

fn put_str(b: &mut Vec<u8>, s: &str) -> Result<(), String> {
    let len = u16::try_from(s.len()).map_err(|_| format!("a name of {} bytes", s.len()))?;
    b.extend_from_slice(&len.to_le_bytes());
    b.extend_from_slice(s.as_bytes());
    Ok(())
}

fn put_stats(b: &mut Vec<u8>, stats: &Stats) {
    b.extend_from_slice(&stats.nulls.to_le_bytes());
    b.extend_from_slice(&stats.distinct.unwrap_or(u32::MAX).to_le_bytes());
    match (&stats.int_range, &stats.byte_range) {
        (Some((lo, hi)), _) => {
            b.push(1);
            b.extend_from_slice(&lo.to_le_bytes());
            b.extend_from_slice(&hi.to_le_bytes());
        }
        (None, Some((lo, hi))) => {
            b.push(2);
            b.push(lo.len() as u8);
            b.extend_from_slice(lo);
            b.push(hi.len() as u8);
            b.extend_from_slice(hi);
        }
        (None, None) => b.push(0),
    }
}

/// Writes a file, group by group: what is written so far is handed over by
/// [`Writer::take`], so a file larger than memory is never held whole.
pub struct Writer {
    out: Vec<u8>,
    hash: crate::core::fips::Sha256,
    rows: u64,
    groups: u32,
    /// What the header says the file holds.
    said: (u64, u32),
    columns: usize,
}

impl Writer {
    /// `header.rows` and `header.groups` are what the file will hold:
    /// [`Writer::finish`] refuses any other count.
    pub fn new(header: &Header) -> Result<Writer, String> {
        if header.meta.len() > META_MOST {
            return Err(format!("the caller's block is {} bytes, more than the {META_MOST} a file takes", header.meta.len()));
        }
        let mut out = MAGIC.to_vec();
        let mut h = Vec::new();
        h.extend_from_slice(&VERSION.to_le_bytes());
        h.extend_from_slice(&FLAG_ZSTD.to_le_bytes());
        h.extend_from_slice(&header.file_id);
        h.extend_from_slice(&header.made_at.to_le_bytes());
        h.extend_from_slice(&header.rows.to_le_bytes());
        h.extend_from_slice(&header.groups.to_le_bytes());
        h.extend_from_slice(&(header.meta.len() as u32).to_le_bytes());
        h.extend_from_slice(&header.meta);
        put_str(&mut h, &header.table)?;
        let n = u16::try_from(header.columns.len()).map_err(|_| "too many columns".to_string())?;
        h.extend_from_slice(&n.to_le_bytes());
        for c in &header.columns {
            put_str(&mut h, &c.name)?;
            put_str(&mut h, &c.sql_type)?;
            h.extend_from_slice(&c.class.tag());
        }
        if h.len() > HEADER_MOST {
            return Err(format!("a header of {} bytes", h.len()));
        }
        out.extend_from_slice(&(h.len() as u32).to_le_bytes());
        out.extend_from_slice(&h);
        out.extend_from_slice(&crc32fast::hash(&h).to_le_bytes());
        Ok(Writer {
            out,
            hash: crate::core::fips::Sha256::new(),
            rows: 0,
            groups: 0,
            said: (header.rows, header.groups),
            columns: header.columns.len(),
        })
    }

    pub fn group(&mut self, group: &FileGroup) -> Result<(), String> {
        let mut body = Vec::with_capacity(group.chunks.iter().map(|c| c.bytes.len() + 64).sum());
        for c in &group.chunks {
            if c.column as usize >= self.columns {
                return Err(format!("a chunk of column {} in a file of {}", c.column, self.columns));
            }
            body.extend_from_slice(&c.column.to_le_bytes());
            body.push(c.encoding as u8);
            put_stats(&mut body, &c.stats);
            body.extend_from_slice(&(c.bytes.len() as u32).to_le_bytes());
            body.extend_from_slice(&c.bytes);
        }
        if body.len() > BODY_MOST {
            return Err(format!("a row group of {} bytes", body.len()));
        }
        let stored = zstd::bulk::compress(&body, LEVEL).map_err(|e| format!("a row group could not be compressed: {e}"))?;
        self.out.push(b'G');
        self.out.extend_from_slice(&group.rows.to_le_bytes());
        self.out.extend_from_slice(&(group.chunks.len() as u16).to_le_bytes());
        self.out.extend_from_slice(&(stored.len() as u32).to_le_bytes());
        self.out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        self.out.extend_from_slice(&stored);
        self.rows += group.rows as u64;
        self.groups += 1;
        Ok(())
    }

    /// The bytes written since the last call: the file's next ones.
    pub fn take(&mut self) -> Vec<u8> {
        self.hash.update(&self.out);
        std::mem::take(&mut self.out)
    }

    /// The file's last bytes, after those [`Writer::take`] gave.
    pub fn finish(mut self) -> Result<Vec<u8>, String> {
        if (self.rows, self.groups) != self.said {
            return Err(format!(
                "{} rows in {} row groups were written to a file whose header counts {} in {}",
                self.rows, self.groups, self.said.0, self.said.1
            ));
        }
        self.out.push(b'E');
        self.hash.update(&self.out);
        let hash = self.hash.finalize();
        self.out.extend_from_slice(&hash);
        Ok(self.out)
    }
}

struct Cursor<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.buf.len()).ok_or("the file ends early")?;
        let out = &self.buf[self.at..end];
        self.at = end;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, String> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i128(&mut self) -> Result<i128, String> {
        Ok(i128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn str(&mut self) -> Result<String, String> {
        let n = self.u16()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| "a name that is not UTF-8".to_string())
    }
    fn stats(&mut self) -> Result<Stats, String> {
        let nulls = self.u32()?;
        let distinct = Some(self.u32()?).filter(|d| *d != u32::MAX);
        let mut stats = Stats { nulls, distinct, ..Default::default() };
        match self.u8()? {
            0 => {}
            1 => stats.int_range = Some((self.i128()?, self.i128()?)),
            2 => {
                let n = self.u8()? as usize;
                let lo = self.take(n)?.to_vec();
                let n = self.u8()? as usize;
                stats.byte_range = Some((lo, self.take(n)?.to_vec()));
            }
            k => return Err(format!("unknown statistics kind {k}")),
        }
        Ok(stats)
    }
}

/// The file's SHA-256, as its last 32 bytes say it; `None` for bytes too
/// few to be a file.
pub fn content_hash(file: &[u8]) -> Option<[u8; 32]> {
    file.len().checked_sub(32).map(|at| file[at..].try_into().unwrap())
}

/// The header alone, checked by its own checksum: what a file is, before
/// the whole of it is read.
pub fn read_header(file: &[u8]) -> Result<(Header, usize), String> {
    let mut c = Cursor { buf: file, at: 0 };
    if c.take(8).ok() != Some(MAGIC.as_slice()) {
        return Err("not a .crdb file".into());
    }
    let len = c.u32()? as usize;
    if len > HEADER_MOST {
        return Err(format!("a header of {len} bytes"));
    }
    let h = c.take(len)?;
    if crc32fast::hash(h) != c.u32()? {
        return Err("the header's checksum does not match".into());
    }
    let past = c.at;
    let mut c = Cursor { buf: h, at: 0 };
    let version = c.u16()?;
    if version != VERSION {
        return Err(format!(".crdb version {version} (this build reads {VERSION})"));
    }
    let flags = c.u16()?;
    if flags != FLAG_ZSTD {
        return Err(format!("unknown .crdb flags {flags:#x}"));
    }
    let file_id: [u8; 16] = c.take(16)?.try_into().unwrap();
    let made_at = c.u64()? as i64;
    let rows = c.u64()?;
    let groups = c.u32()?;
    let n = c.u32()? as usize;
    let meta = c.take(n)?.to_vec();
    let table = c.str()?;
    let n = c.u16()? as usize;
    let mut columns = Vec::with_capacity(n);
    for _ in 0..n {
        let name = c.str()?;
        let sql_type = c.str()?;
        let class = Class::from_tag(c.take(3)?.try_into().unwrap())?;
        columns.push(FileColumn { name, sql_type, class });
    }
    if c.at != h.len() {
        return Err("the header holds more than it says".into());
    }
    Ok((Header { file_id, made_at, rows, groups, meta, table, columns }, past))
}

/// Reads a whole file: its hash, its header, and every group with every
/// chunk checked (its checksum, its class, its rows).
pub fn read(file: &[u8]) -> Result<(Header, Vec<FileGroup>), String> {
    let mut reader = Reader::default();
    let groups = reader.push(file)?;
    Ok((reader.finish()?.0, groups))
}

/// Reads a file as its bytes come, group by group: a file larger than
/// memory is never held whole. The groups [`Reader::push`] gives are checked
/// each by its chunks' checksums; the file's hash is known only at
/// [`Reader::finish`], so what is done with them must be undone when that
/// refuses.
#[derive(Default)]
pub struct Reader {
    buf: Vec<u8>,
    hash: Option<crate::core::fips::Sha256>,
    header: Option<Header>,
    rows: u64,
    groups: u32,
    /// Room for the groups of one [`Reader::push`], as they are unpacked: a
    /// file of a few bytes may say it holds a gigabyte.
    room: crate::core::large_memory::Growth,
    /// The end mark was read: what is left is the hash.
    ended: bool,
}

/// A group's own header: its mark, rows, columns, stored length, length.
const GROUP_HEAD: usize = 15;

impl Reader {
    /// The header, once enough of the file was pushed.
    pub fn header(&self) -> Option<&Header> {
        self.header.as_ref()
    }

    fn hashed(&mut self, n: usize) {
        self.hash.get_or_insert_with(crate::core::fips::Sha256::new).update(&self.buf[..n]);
        self.buf.drain(..n);
    }

    /// The file's next bytes; the groups they complete.
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<FileGroup>, String> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        if self.header.is_none() {
            if self.buf.len() < 12 {
                return Ok(out);
            }
            if &self.buf[..8] != MAGIC.as_slice() {
                return Err("not a .crdb file".into());
            }
            let len = u32::from_le_bytes(self.buf[8..12].try_into().unwrap()) as usize;
            if len > HEADER_MOST {
                return Err(format!("a header of {len} bytes"));
            }
            if self.buf.len() < 16 + len {
                return Ok(out);
            }
            let (header, past) = read_header(&self.buf)?;
            self.header = Some(header);
            self.hashed(past);
        }
        let mut unpacked = 0u64;
        while !self.ended {
            match self.buf.first() {
                None => break,
                Some(b'E') => {
                    self.hashed(1);
                    self.ended = true;
                }
                Some(b'G') => {
                    if self.buf.len() < GROUP_HEAD {
                        break;
                    }
                    let mut c = Cursor { buf: &self.buf, at: 1 };
                    let group_rows = c.u32()?;
                    let n = c.u16()? as usize;
                    let stored = c.u32()? as usize;
                    let len = c.u32()? as usize;
                    // What reads a chunk makes room for its rows: more than
                    // any server puts in a group are no group's.
                    if group_rows as usize > GROUP_ROWS {
                        return Err(format!("a row group of {group_rows} rows, more than the {GROUP_ROWS} one holds"));
                    }
                    if len > BODY_MOST || stored > BODY_MOST {
                        return Err(format!("a row group of {len} bytes"));
                    }
                    // The format's own most, not this server's setting.
                    if group_rows as usize > super::group::GROUP_ROWS {
                        return Err(format!("a row group of {group_rows} rows; one holds {} at most", super::group::GROUP_ROWS));
                    }
                    if self.buf.len() < GROUP_HEAD + stored {
                        break;
                    }
                    // The body, its chunks' copy, and their values.
                    unpacked += 2 * len as u64 + n as u64 * group_rows as u64 * 8;
                    self.room.reach(unpacked)?;
                    let body = zstd::bulk::decompress(c.take(stored)?, len).map_err(|e| format!("a row group could not be read: {e}"))?;
                    let header = self.header.as_ref().expect("read above");
                    out.push(group_of(header, group_rows, n, &body, len)?);
                    self.rows += group_rows as u64;
                    self.groups += 1;
                    self.hashed(GROUP_HEAD + stored);
                }
                Some(_) => return Err("a row group was expected".into()),
            }
        }
        if self.ended && self.buf.len() > 32 {
            return Err("more was written after the file's end".into());
        }
        Ok(out)
    }

    /// The file is whole and is what its hash says: its header, and the
    /// hash.
    pub fn finish(self) -> Result<(Header, [u8; 32]), String> {
        let Some(header) = self.header else {
            return Err(if self.buf.len() >= 8 && &self.buf[..8] != MAGIC.as_slice() { "not a .crdb file".into() } else { "the file ends early".into() });
        };
        if !self.ended || self.buf.len() != 32 {
            return Err("the file has no end mark: it was cut, or more was written after it".into());
        }
        let hash = self.hash.map(|h| h.finalize()).unwrap_or_default();
        if hash.as_slice() != self.buf.as_slice() {
            return Err("the file's SHA-256 does not match its content".into());
        }
        if self.rows != header.rows || self.groups != header.groups {
            return Err("the file's row groups are not the ones its header counts".into());
        }
        Ok((header, hash))
    }
}

/// Refuses a chunk that does not read, or whose statistics are not true of
/// its values: a checksum says that it is as it was written, not that what
/// was written is a chunk. A column-only table takes it as it is, and its
/// queries pass over a group by those statistics. One chunk's values are
/// held at a time.
fn sound(bytes: &[u8], h: &chunk::Header, stats: &Stats) -> Result<(), String> {
    let col = chunk::decode_checked(bytes)?;
    let nulls = col.null_count();
    if h.nulls != nulls || stats.nulls as usize != nulls {
        return Err("a chunk's NULLs are not as many as it says".into());
    }
    let mut valid = (0..col.rows).filter(|i| col.is_valid(*i));
    let within = match (&col.data, h.class) {
        (chunk::Data::Int(v), Class::Int { width, signed, .. }) => {
            // (What a cell of the width holds, and what the group says.)
            let bits = width as u32 * 8;
            let (mut least, mut most) = match signed {
                _ if bits >= 128 => (i128::MIN, i128::MAX),
                true => (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1),
                false => (0, (1i128 << bits) - 1),
            };
            if let Some((lo, hi)) = stats.int_range {
                (least, most) = (least.max(lo), most.min(hi));
            }
            valid.all(|i| least <= v[i] && v[i] <= most)
        }
        _ => match &stats.byte_range {
            Some((lo, hi)) => valid.all(|i| {
                let cell = col.bytes(i);
                lo.as_slice() <= cell && cell <= hi.as_slice()
            }),
            None => true,
        },
    };
    if within { Ok(()) } else { Err("a chunk holds a value outside the range it says".into()) }
}

fn group_of(header: &Header, group_rows: u32, n: usize, body: &[u8], len: usize) -> Result<FileGroup, String> {
    if body.len() != len {
        return Err("a row group is not as long as it says".into());
    }
    let mut b = Cursor { buf: body, at: 0 };
    let mut chunks = Vec::with_capacity(n.min(header.columns.len()));
    let mut repeated = 0u64;
    for _ in 0..n {
        let column = b.u16()?;
        let encoding = Encoding::from_u8(b.u8()?)?;
        let stats = b.stats()?;
        let n = b.u32()? as usize;
        let bytes = b.take(n)?;
        let of = header.columns.get(column as usize).ok_or_else(|| format!("a chunk of column {column}, which the file does not list"))?;
        chunk::verify(bytes)?;
        let h = chunk::header(bytes)?;
        if !chunk::class_holds(of.class, h.class) || h.rows != group_rows as usize || h.encoding != encoding {
            return Err(format!("a chunk of column \"{}\" is not what the file says it is", of.name));
        }
        // (Fixed widths by the column, as a column of NULLs has its width.)
        let decoded = chunk::repeated_bytes(bytes)?;
        repeated += if h.class == Class::Var { decoded } else { 0 };
        if decoded.max(repeated) > REPEATED_MOST + len as u64 {
            return Err(format!("column \"{}\" holds more in a row group than one can", of.name));
        }
        // (No group's values are more: it is cut at `GROUP_BYTES`, after a
        // row that a body held.)
        if chunk::symbol_bytes(bytes)? > (GROUP_BYTES + BODY_MOST) as u64 {
            return Err(format!("column \"{}\" holds more in a row group than one can", of.name));
        }
        if chunks.iter().any(|c: &FileChunk| c.column == column) {
            return Err(format!("column \"{}\" twice in a row group", of.name));
        }
        sound(bytes, &h, &stats).map_err(|e| format!("column \"{}\": {e}", of.name))?;
        chunks.push(FileChunk { column, encoding, stats, bytes: bytes.to_vec() });
    }
    if b.at != body.len() {
        return Err("a row group holds more than it says".into());
    }
    Ok(FileGroup { rows: group_rows, chunks })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::columnar::chunk::ColumnBuilder;

    fn chunk_of(class: Class, cells: &[Option<Vec<u8>>]) -> (Encoding, Stats, Vec<u8>) {
        let mut b = ColumnBuilder::new(class, cells.len());
        for c in cells {
            b.push(c.as_deref()).unwrap();
        }
        let e = chunk::encode(class, &b.finish()).unwrap();
        (e.encoding, e.stats, e.bytes)
    }

    fn sample() -> (Header, Vec<FileGroup>) {
        let int = Class::Int { width: 8, signed: true, big_endian: false };
        let header = Header {
            file_id: *b"0123456789abcdef",
            made_at: 1_800_000_000_000_000,
            rows: 0,
            groups: 0,
            meta: vec![7, 0, 255, 1],
            table: "events".into(),
            columns: vec![
                FileColumn { name: "id".into(), sql_type: "bigint".into(), class: int },
                FileColumn { name: "note".into(), sql_type: "text".into(), class: Class::Var },
                FileColumn { name: "never".into(), sql_type: "uuid".into(), class: Class::Fixed(16) },
            ],
        };
        let mut groups = Vec::new();
        for g in 0..3u32 {
            let rows = 1000 + g as usize * 17;
            let ids: Vec<Option<Vec<u8>>> = (0..rows).map(|i| Some(((g as i64) << 32 | i as i64).to_le_bytes().to_vec())).collect();
            let notes: Vec<Option<Vec<u8>>> =
                (0..rows).map(|i| (i % 7 != 0).then(|| format!("note number {i} of group {g}").into_bytes())).collect();
            let nulls: Vec<Option<Vec<u8>>> = vec![None; rows];
            let mut chunks = Vec::new();
            // The last group has no chunk of the last column: read as NULL.
            for (column, (class, cells)) in [(int, &ids), (Class::Var, &notes), (Class::Fixed(16), &nulls)].into_iter().enumerate() {
                if g == 2 && column == 2 {
                    continue;
                }
                let (encoding, stats, bytes) = chunk_of(class, cells);
                chunks.push(FileChunk { column: column as u16, encoding, stats, bytes });
            }
            groups.push(FileGroup { rows: rows as u32, chunks });
        }
        (header, groups)
    }

    fn written(header: &Header, groups: &[FileGroup]) -> Vec<u8> {
        let header = Header { rows: groups.iter().map(|g| g.rows as u64).sum(), groups: groups.len() as u32, ..header.clone() };
        let mut w = Writer::new(&header).unwrap();
        let mut file = Vec::new();
        for g in groups {
            w.group(g).unwrap();
            // In pieces, as an export hands it over.
            file.extend(w.take());
        }
        file.extend(w.finish().unwrap());
        file
    }

    #[test]
    fn a_file_is_read_as_it_was_written() {
        let (header, groups) = sample();
        let file = written(&header, &groups);
        let (h, g) = read(&file).unwrap();
        assert_eq!(h.rows, groups.iter().map(|g| g.rows as u64).sum::<u64>());
        assert_eq!(h.groups, 3);
        assert_eq!((h.file_id, h.made_at, &h.meta, &h.table, &h.columns), (header.file_id, header.made_at, &header.meta, &header.table, &header.columns));
        assert_eq!(g, groups);
        assert_eq!(read_header(&file).unwrap().0, h);
        // And in pieces of any size, as an import is handed it.
        for piece in [1, 7, 4096] {
            let mut reader = Reader::default();
            let mut got = Vec::new();
            for bytes in file.chunks(piece) {
                got.extend(reader.push(bytes).unwrap());
            }
            assert_eq!((reader.finish().unwrap(), &got), ((h.clone(), content_hash(&file).unwrap()), &groups));
        }
        assert_eq!(content_hash(&file).unwrap().as_slice(), &file[file.len() - 32..]);
        // A group as a segment holds it: each chunk where its meta says.
        let (bytes, metas) = g[0].stored();
        for (m, c) in metas.iter().zip(&g[0].chunks) {
            assert_eq!(&bytes[m.offset as usize..(m.offset + m.len) as usize], c.bytes.as_slice());
        }
        // The same rows twice give the same bytes: a file's hash names it.
        assert_eq!(file, written(&header, &groups));
    }

    /// A group cut into parts has its rows, in their order; what a repeated
    /// value takes is counted for every row.
    #[test]
    fn a_group_is_cut_into_parts() {
        let int = Class::Int { width: 4, signed: true, big_endian: false };
        let columns: Vec<(Class, Vec<Option<Vec<u8>>>)> = vec![
            (int, (0..1000).map(|i: i32| (i % 13 != 0).then(|| (i * i).to_le_bytes().to_vec())).collect()),
            (int, vec![Some(vec![7, 0, 0, 0]); 1000]),
            (Class::Var, (0..1000).map(|i| (i % 5 != 0).then(|| format!("one of a few {}", i % 3).into_bytes())).collect()),
            (Class::Var, (0..1000).map(|i| Some(format!("{i} of its own {}", i * 7919).into_bytes())).collect()),
            (Class::Var, vec![Some(vec![b'x'; 5000]); 1000]),
            (Class::Fixed(16), (0..1000).map(|i| (i < 500).then(|| vec![(i % 4) as u8; 16])).collect()),
            (Class::Fixed(16), vec![None; 1000]),
        ];
        let chunks = columns
            .iter()
            .enumerate()
            .map(|(column, (class, cells))| {
                let (encoding, stats, bytes) = chunk_of(*class, cells);
                FileChunk { column: column as u16, encoding, stats, bytes }
            })
            .collect();
        let group = FileGroup { rows: 1000, chunks };
        let size = group.written_out().unwrap();
        assert!((5_000_000..6_000_000).contains(&size), "{size}");
        for rows in [1000, 999, 333, 64, 1] {
            let parts = group.cut(rows).unwrap();
            assert_eq!(parts.len(), 1000usize.div_ceil(rows as usize));
            assert_eq!(parts.iter().map(|p| p.rows).sum::<u32>(), 1000);
            for (at, (class, cells)) in columns.iter().enumerate() {
                let mut read = Vec::new();
                for part in &parts {
                    let c = &part.chunks[at];
                    assert_eq!(c.column as usize, at);
                    let column = chunk::decode(&c.bytes).unwrap();
                    assert_eq!((column.rows as u32, c.stats.nulls as usize), (part.rows, column.null_count()));
                    for i in 0..column.rows {
                        let mut cell = Vec::new();
                        read.push(chunk::cell_bytes(*class, &column, i, &mut cell).then_some(cell));
                    }
                }
                assert_eq!(&read, cells, "column {at}, {rows} rows a part");
            }
        }
    }

    #[test]
    fn a_damaged_or_cut_file_is_refused() {
        let (header, groups) = sample();
        let file = written(&header, &groups);
        for at in (0..file.len()).step_by(file.len() / 97 + 1) {
            let mut bad = file.clone();
            bad[at] ^= 0x20;
            assert!(read(&bad).is_err(), "a flip at {at} of {} was read", file.len());
        }
        for cut in [0, 7, 8, 40, file.len() / 2, file.len() - 33, file.len() - 1] {
            assert!(read(&file[..cut]).is_err(), "a file cut at {cut} was read");
        }
        let mut longer = file.clone();
        longer.extend_from_slice(b"more");
        assert!(read(&longer).is_err());
        assert!(read(b"not a file at all, but long enough to look at").is_err());
    }

    /// A file of a few bytes that says it holds very much: refused before
    /// room is made for it.
    #[test]
    fn a_small_file_that_claims_much_is_refused() {
        let (header, _) = sample();
        // Rows past a group's, as the chunk and the group both say.
        let (encoding, stats, bytes) = chunk_of(Class::Int { width: 8, signed: true, big_endian: false }, &vec![Some(vec![0; 8]); 1000]);
        assert_eq!(encoding, Encoding::Const);
        for rows in [GROUP_ROWS as u32 + 1, 4_000_000_000] {
            let mut bytes = bytes.clone();
            bytes[8..12].copy_from_slice(&rows.to_le_bytes());
            let mut crc = crc32fast::Hasher::new();
            crc.update(&bytes[..20]);
            crc.update(&bytes[chunk::HEADER_LEN..]);
            bytes[20..24].copy_from_slice(&crc.finalize().to_le_bytes());
            let group = FileGroup { rows, chunks: vec![FileChunk { column: 0, encoding, stats: stats.clone(), bytes }] };
            let e = read(&written(&header, &[group])).unwrap_err();
            assert!(e.contains("more than the 122880 one holds"), "{e}");
        }
        // Rows a group may have, of a text that is long and said once.
        let (encoding, stats, bytes) = chunk_of(Class::Var, &vec![Some(vec![b'x'; 40_000]); 1000]);
        let mut much = bytes.clone();
        much[8..12].copy_from_slice(&(GROUP_ROWS as u32).to_le_bytes());
        let mut crc = crc32fast::Hasher::new();
        crc.update(&much[..20]);
        crc.update(&much[chunk::HEADER_LEN..]);
        much[20..24].copy_from_slice(&crc.finalize().to_le_bytes());
        let of = |rows, bytes| FileGroup { rows, chunks: vec![FileChunk { column: 1, encoding, stats: stats.clone(), bytes }] };
        assert!(read(&written(&header, &[of(1000, bytes)])).is_ok());
        let e = read(&written(&header, &[of(GROUP_ROWS as u32, much)])).unwrap_err();
        assert!(e.contains("holds more in a row group than one can"), "{e}");
    }

    /// `chunk` changed by `change`, under a checksum that is right.
    fn forged(chunk: &[u8], change: impl Fn(&mut Vec<u8>)) -> Vec<u8> {
        let mut bytes = chunk.to_vec();
        change(&mut bytes);
        let mut crc = crc32fast::Hasher::new();
        crc.update(&bytes[..20]);
        crc.update(&bytes[chunk::HEADER_LEN..]);
        bytes[20..24].copy_from_slice(&crc.finalize().to_le_bytes());
        bytes
    }

    /// A chunk that is not what it says, under checksums that are right: a
    /// column-only table took it, and could not be read then.
    #[test]
    fn a_forged_chunk_is_refused() {
        let (header, groups) = sample();
        let with = |change: &dyn Fn(&mut FileGroup)| {
            let mut group = groups[0].clone();
            change(&mut group);
            read(&written(&header, &[group]))
        };
        assert!(with(&|g| g.chunks[1].bytes = forged(&g.chunks[1].bytes, |_| {})).is_ok());
        // The NULLs counted, one row's flag, and those the file tells of.
        let e = with(&|g| g.chunks[1].bytes = forged(&g.chunks[1].bytes, |b| b[12] ^= 1)).unwrap_err();
        assert!(e.contains("column \"note\": column chunk null count disagrees"), "{e}");
        let e = with(&|g| g.chunks[1].bytes = forged(&g.chunks[1].bytes, |b| b[chunk::HEADER_LEN] ^= 2)).unwrap_err();
        assert!(e.contains("null count disagrees"), "{e}");
        let e = with(&|g| g.chunks[1].stats.nulls = 0).unwrap_err();
        assert!(e.contains("NULLs are not as many"), "{e}");
        // A range that would have queries pass over the group.
        let ranges: [fn(&mut FileGroup); 3] = [
            |g| g.chunks[0].stats.int_range = Some((0, 998)),
            |g| g.chunks[0].stats.int_range = Some((1, 999)),
            |g| g.chunks[1].stats.byte_range = Some((b"a".to_vec(), b"b".to_vec())),
        ];
        for change in ranges {
            let e = with(&change).unwrap_err();
            assert!(e.contains("outside the range"), "{e}");
        }
        // None said is no range, and leaves nothing out.
        assert!(with(&|g| g.chunks[0].stats.int_range = None).is_ok());
    }

    /// Whole numbers, decimals and texts of every kind are sound as they are
    /// written, their NULLs among them.
    #[test]
    fn what_is_written_is_sound() {
        let ints = |width: u8, signed: bool| (Class::Int { width, signed, big_endian: false }, width as usize);
        for (class, w) in [ints(1, false), ints(2, true), ints(4, true), ints(8, true), ints(16, true), (Class::Fixed(8), 8), (Class::Fixed(16), 16), (Class::Var, 9)] {
            for (every, of) in [(1, 1u64), (1, 300), (5, 40), (3, u64::MAX), (usize::MAX, 9)] {
                let cells: Vec<Option<Vec<u8>>> = (0..2000usize)
                    .map(|i| {
                        let x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) % of;
                        (every == 1 || i % every == 1).then(|| x.to_le_bytes().iter().copied().cycle().take(w).collect())
                    })
                    .collect();
                let (_, stats, bytes) = chunk_of(class, &cells);
                sound(&bytes, &chunk::header(&bytes).unwrap(), &stats).unwrap_or_else(|e| panic!("{class:?} {every} {of}: {e}"));
            }
        }
        let texts: Vec<Option<Vec<u8>>> = (0..20_000).map(|i| Some(format!("https://example.com/items/{}/of/{}", i * 7919, i % 97).into_bytes())).collect();
        let (encoding, stats, bytes) = chunk_of(Class::Var, &texts);
        if encoding == Encoding::Symbols {
            assert_eq!(chunk::symbol_bytes(&bytes).unwrap(), texts.iter().flatten().map(|t| t.len() as u64).sum::<u64>());
        }
        sound(&bytes, &chunk::header(&bytes).unwrap(), &stats).unwrap();
    }

    #[test]
    fn a_group_of_more_rows_than_the_format_holds_is_refused() {
        let int = Class::Int { width: 8, signed: true, big_endian: false };
        let (mut header, _) = sample();
        header.columns.truncate(1);
        let (encoding, stats, bytes) = chunk_of(int, &vec![Some(7i64.to_le_bytes().to_vec()); 1000]);
        let most = crate::core::columnar::group::GROUP_ROWS as u32;
        for (rows, message) in [(most, "is not what the file says"), (most + 1, "a row group of 122881 rows"), (4_000_000_000, "a row group of 4000000000 rows")] {
            let chunks = vec![FileChunk { column: 0, encoding, stats: stats.clone(), bytes: bytes.clone() }];
            let e = read(&written(&header, &[FileGroup { rows, chunks }])).unwrap_err();
            assert!(e.contains(message), "{rows}: {e}");
        }
        // A chunk that says so by itself is refused before it is decoded.
        let mut chunk = bytes.clone();
        chunk[8..12].copy_from_slice(&4_000_000_000u32.to_le_bytes());
        assert!(chunk::decode_checked(&chunk).unwrap_err().contains("4000000000 rows"));
    }

    #[test]
    fn an_empty_file_is_a_file() {
        let (header, _) = sample();
        let file = written(&header, &[]);
        let (h, g) = read(&file).unwrap();
        assert_eq!((h.rows, h.groups, g.len()), (0, 0, 0));
    }
}
