//! Column chunks: one column of one row group, encoded (plan §3.2).
//!
//! Each chunk is encoded every way that applies, and the smallest result is kept:
//!
//! | Encoding | Classes | Layout after the header |
//! |---|---|---|
//! | `CONST` | all | the one value |
//! | `PLAIN` | all | Int: cells at their width; Fixed: cells; Var: lengths (bit-packed) + bytes |
//! | `FOR` | Int | base, width, values − base bit-packed |
//! | `DELTA` | Int | first, minimum step, width, steps − minimum bit-packed |
//! | `RLE` | Int | run count, run values (FOR), run lengths (bit-packed) |
//! | `DICT` | all | distinct values (as a nested chunk), codes bit-packed |
//!
//! A NULL row's slot holds a filler (the previous value, or the first
//! value), so it costs no extra width. The validity bitmap says which rows
//! are NULL.
//!
//! Header (24 bytes): `'C' version encoding class[3] has_nulls pad
//! rows:u32 nulls:u32 payload_len:u32 crc32:u32`. The CRC covers the
//! header's first 20 bytes, the validity bitmap and the payload. A chunk with a bad CRC, bad length or
//! value past its declared bounds is refused, never read as data.

use super::bits::{self, Validity};
use super::types::{self, Class};
use crate::simds::cpu::kernels;
use rasterizeddb_asm::select::Cmp;
use rasterizeddb_asm::{pack, runs, vec64};
use std::collections::HashMap;

pub const MAGIC: u8 = b'C';
pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 24;

/// Dictionary candidates stop counting past this many distinct values.
pub const DICT_MAX: usize = 1 << 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Encoding {
    Const = 1,
    Plain = 2,
    For = 3,
    Delta = 4,
    Rle = 5,
    Dict = 6,
}

impl Encoding {
    pub fn from_u8(b: u8) -> Result<Self, String> {
        Ok(match b {
            1 => Encoding::Const,
            2 => Encoding::Plain,
            3 => Encoding::For,
            4 => Encoding::Delta,
            5 => Encoding::Rle,
            6 => Encoding::Dict,
            _ => return Err(format!("unknown chunk encoding {b}")),
        })
    }
    pub fn name(self) -> &'static str {
        match self {
            Encoding::Const => "constant",
            Encoding::Plain => "plain",
            Encoding::For => "frame-of-reference",
            Encoding::Delta => "delta",
            Encoding::Rle => "run-length",
            Encoding::Dict => "dictionary",
        }
    }
}

/// A column's values for a run of rows, decoded. Rows whose validity bit is
/// clear hold an unspecified value.
#[derive(Clone, Debug, PartialEq)]
pub enum Data {
    Int(Vec<i128>),
    /// `width` bytes per row.
    Fixed { width: u16, bytes: Vec<u8> },
    /// Row `i` is `bytes[offsets[i]..offsets[i + 1]]`; `offsets.len() == rows + 1`.
    Var { offsets: Vec<u32>, bytes: Vec<u8> },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub rows: usize,
    /// `None`: no NULL in the run.
    pub validity: Option<Validity>,
    pub data: Data,
}

impl Column {
    pub fn is_valid(&self, i: usize) -> bool {
        self.validity.as_ref().is_none_or(|v| v.is_valid(i))
    }

    /// Row `i`'s bytes for the Fixed and Var classes.
    pub fn bytes(&self, i: usize) -> &[u8] {
        match &self.data {
            Data::Fixed { width, bytes } => &bytes[i * *width as usize..(i + 1) * *width as usize],
            Data::Var { offsets, bytes } => &bytes[offsets[i] as usize..offsets[i + 1] as usize],
            Data::Int(_) => &[],
        }
    }

    pub fn null_count(&self) -> usize {
        self.validity.as_ref().map_or(0, |v| v.null_count())
    }
}

/// Builds a [`Column`] cell by cell.
pub struct ColumnBuilder {
    class: Class,
    valid: Vec<bool>,
    any_null: bool,
    data: Data,
}

impl ColumnBuilder {
    pub fn new(class: Class, capacity: usize) -> Self {
        let data = match class {
            Class::Int { .. } => Data::Int(Vec::with_capacity(capacity)),
            Class::Fixed(width) => Data::Fixed { width, bytes: Vec::with_capacity(capacity * width as usize) },
            Class::Var => Data::Var { offsets: vec![0], bytes: Vec::new() },
        };
        ColumnBuilder { class, valid: Vec::with_capacity(capacity), any_null: false, data }
    }

    pub fn len(&self) -> usize {
        self.valid.len()
    }

    pub fn is_empty(&self) -> bool {
        self.valid.is_empty()
    }

    /// Appends a cell: `None` for NULL, else the cell's bytes as the row
    /// format holds them (a Var cell's value bytes).
    pub fn push(&mut self, cell: Option<&[u8]>) -> Result<(), String> {
        self.valid.push(cell.is_some());
        self.any_null |= cell.is_none();
        match (&mut self.data, self.class) {
            (Data::Int(v), Class::Int { width, signed, big_endian }) => {
                let x = match cell {
                    Some(b) if b.len() == width as usize => types::to_int(b, width, signed, big_endian),
                    Some(b) => return Err(format!("{} bytes for a {width}-byte column", b.len())),
                    None => v.last().copied().unwrap_or(0),
                };
                v.push(x);
            }
            (Data::Fixed { width, bytes }, _) => match cell {
                Some(b) if b.len() == *width as usize => bytes.extend_from_slice(b),
                Some(b) => return Err(format!("{} bytes for a {width}-byte column", b.len())),
                None => bytes.resize(bytes.len() + *width as usize, 0),
            },
            (Data::Var { offsets, bytes }, _) => {
                if let Some(b) = cell {
                    bytes.extend_from_slice(b);
                }
                if bytes.len() > u32::MAX as usize {
                    return Err("a column chunk's values passed 4 GiB".into());
                }
                offsets.push(bytes.len() as u32);
            }
            _ => unreachable!("data follows class"),
        }
        Ok(())
    }

    /// Appends the last cell again (a NULL first of all).
    pub fn repeat(&mut self) {
        let Some(valid) = self.valid.last().copied() else {
            let _ = self.push(None);
            return;
        };
        self.valid.push(valid);
        match &mut self.data {
            Data::Int(v) => v.push(v.last().copied().unwrap_or(0)),
            Data::Fixed { width, bytes } => {
                let w = *width as usize;
                bytes.extend_from_within(bytes.len() - w..);
            }
            // Not the text again: its place, empty.
            Data::Var { offsets, bytes } => offsets.push(bytes.len() as u32),
        }
    }

    pub fn finish(self) -> Column {
        let rows = self.valid.len();
        let validity = if self.any_null { Some(Validity::from_bools(self.valid.into_iter())) } else { None };
        Column { rows, validity, data: self.data }
    }
}

/// What the manifest keeps of a chunk for pruning and planning.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stats {
    pub nulls: u32,
    /// Int class: smallest and largest non-NULL value.
    pub int_range: Option<(i128, i128)>,
    /// Fixed and Var: smallest and largest non-NULL value, bytewise, when at most 64 bytes.
    pub byte_range: Option<(Vec<u8>, Vec<u8>)>,
    /// Exact distinct non-NULL values when counted (up to [`DICT_MAX`]).
    pub distinct: Option<u32>,
}

pub struct Encoded {
    pub bytes: Vec<u8>,
    pub encoding: Encoding,
    pub stats: Stats,
}

// ---------------------------------------------------------------- encoding

fn put_i128(out: &mut Vec<u8>, v: i128) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// FOR payload of `vals`, or `None` when the range needs more than 64 bits.
fn for_payload(vals: &[i128], out: &mut Vec<u8>) -> Option<()> {
    let min = *vals.iter().min()?;
    let max = *vals.iter().max()?;
    let range = u64::try_from(max.checked_sub(min)?).ok()?;
    let width = bits::width_for(range);
    put_i128(out, min);
    out.push(width);
    let deltas: Vec<u64> = vals.iter().map(|v| (v - min) as u64).collect();
    bits::pack(&deltas, width, out);
    Some(())
}

fn delta_payload(vals: &[i128], out: &mut Vec<u8>) -> Option<()> {
    let first = *vals.first()?;
    let steps: Vec<i128> = vals.windows(2).map(|w| w[1].checked_sub(w[0])).collect::<Option<_>>()?;
    let min = steps.iter().min().copied().unwrap_or(0);
    let max = steps.iter().max().copied().unwrap_or(0);
    let range = u64::try_from(max.checked_sub(min)?).ok()?;
    let width = bits::width_for(range);
    put_i128(out, first);
    put_i128(out, min);
    out.push(width);
    let packed: Vec<u64> = steps.iter().map(|s| (s - min) as u64).collect();
    bits::pack(&packed, width, out);
    Some(())
}

fn rle_payload(vals: &[i128], out: &mut Vec<u8>) -> Option<()> {
    let mut run_vals = Vec::new();
    let mut run_lens = Vec::new();
    for &v in vals {
        if run_vals.last() == Some(&v) {
            *run_lens.last_mut().unwrap() += 1;
        } else {
            run_vals.push(v);
            run_lens.push(1u64);
        }
    }
    // Runs only pay when they are long on average.
    if run_vals.len() * 4 > vals.len() {
        return None;
    }
    put_u32(out, run_vals.len() as u32);
    for_payload(&run_vals, out)?;
    let width = bits::width_for(*run_lens.iter().max()?);
    out.push(width);
    bits::pack(&run_lens, width, out);
    Some(())
}

fn plain_int_payload(vals: &[i128], width: u8, out: &mut Vec<u8>) {
    for &v in vals {
        out.extend_from_slice(&v.to_le_bytes()[..width as usize]);
    }
}

fn plain_var_payload(offsets: &[u32], bytes: &[u8], out: &mut Vec<u8>) {
    let lens: Vec<u64> = offsets.windows(2).map(|w| (w[1] - w[0]) as u64).collect();
    let width = bits::width_for(lens.iter().copied().max().unwrap_or(0));
    out.push(width);
    bits::pack(&lens, width, out);
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

/// Distinct values (in first-seen order) and each row's code, or `None` past [`DICT_MAX`].
fn dictionary<K: std::hash::Hash + Eq + Clone>(keys: impl Iterator<Item = K>) -> Option<(Vec<K>, Vec<u64>)> {
    let mut map: HashMap<K, u64> = HashMap::new();
    let mut order = Vec::new();
    let mut codes = Vec::new();
    for k in keys {
        let next = order.len() as u64;
        let code = *map.entry(k.clone()).or_insert_with(|| {
            order.push(k);
            next
        });
        if order.len() > DICT_MAX {
            return None;
        }
        codes.push(code);
    }
    Some((order, codes))
}

fn finish_chunk(class: Class, column: &Column, encoding: Encoding, payload: Vec<u8>) -> Vec<u8> {
    let mut body = Vec::with_capacity(payload.len() + 64);
    if let Some(v) = &column.validity {
        v.to_bytes(&mut body);
    }
    body.extend_from_slice(&payload);
    let mut out = Vec::with_capacity(HEADER_LEN + body.len());
    out.push(MAGIC);
    out.push(VERSION);
    out.push(encoding as u8);
    out.extend_from_slice(&class.tag());
    out.push(column.validity.is_some() as u8);
    out.push(0);
    put_u32(&mut out, column.rows as u32);
    put_u32(&mut out, column.null_count() as u32);
    put_u32(&mut out, payload.len() as u32);
    let mut h = crc32fast::Hasher::new();
    h.update(&out[..20]);
    h.update(&body);
    put_u32(&mut out, h.finalize());
    out.extend_from_slice(&body);
    out
}

/// Encodes `column` (of `class`) as the smallest of the encodings that apply.
pub fn encode(class: Class, column: &Column) -> Result<Encoded, String> {
    let rows = column.rows;
    let valid_rows = || (0..rows).filter(|&i| column.is_valid(i));
    let mut stats = Stats { nulls: column.null_count() as u32, ..Default::default() };
    let mut candidates: Vec<(Encoding, Vec<u8>)> = Vec::new();
    match (&column.data, class) {
        (Data::Int(vals), Class::Int { width, .. }) => {
            if vals.len() != rows {
                return Err("int column length".into());
            }
            let present: Vec<i128> = valid_rows().map(|i| vals[i]).collect();
            if let (Some(min), Some(max)) = (present.iter().min(), present.iter().max()) {
                stats.int_range = Some((*min, *max));
            }
            if present.is_empty() || stats.int_range.is_some_and(|(a, b)| a == b) {
                let mut p = Vec::new();
                put_i128(&mut p, present.first().copied().unwrap_or(0));
                stats.distinct = Some(!present.is_empty() as u32);
                return Ok(Encoded { bytes: finish_chunk(class, column, Encoding::Const, p), encoding: Encoding::Const, stats });
            }
            // NULL slots take the previous value, so they cost no width.
            let mut filled = vals.clone();
            let mut last = present[0];
            for (i, v) in filled.iter_mut().enumerate() {
                if column.is_valid(i) {
                    last = *v;
                } else {
                    *v = last;
                }
            }
            let mut p = Vec::new();
            plain_int_payload(&filled, width, &mut p);
            candidates.push((Encoding::Plain, p));
            let mut p = Vec::new();
            if for_payload(&filled, &mut p).is_some() {
                candidates.push((Encoding::For, p));
            }
            let mut p = Vec::new();
            if delta_payload(&filled, &mut p).is_some() {
                candidates.push((Encoding::Delta, p));
            }
            let mut p = Vec::new();
            if rle_payload(&filled, &mut p).is_some() {
                candidates.push((Encoding::Rle, p));
            }
            if let Some((dict, codes)) = dictionary(filled.iter().copied()) {
                stats.distinct = dictionary(present.iter().copied()).map(|(d, _)| d.len() as u32);
                let mut p = Vec::new();
                put_u32(&mut p, dict.len() as u32);
                if for_payload(&dict, &mut p).is_some() {
                    let w = bits::width_for(dict.len().saturating_sub(1) as u64);
                    p.push(w);
                    bits::pack(&codes, w, &mut p);
                    candidates.push((Encoding::Dict, p));
                }
            }
        }
        (Data::Fixed { width, bytes }, Class::Fixed(_)) => {
            let w = *width as usize;
            let cell = |i: usize| &bytes[i * w..(i + 1) * w];
            byte_stats(valid_rows().map(cell), &mut stats);
            let mut p = Vec::new();
            p.extend_from_slice(bytes);
            candidates.push((Encoding::Plain, p));
            if let Some((dict, codes)) = dictionary((0..rows).map(cell)) {
                stats.distinct = dictionary(valid_rows().map(cell)).map(|(d, _)| d.len() as u32);
                if dict.len() == 1 {
                    let p = dict[0].to_vec();
                    return Ok(Encoded { bytes: finish_chunk(class, column, Encoding::Const, p), encoding: Encoding::Const, stats });
                }
                let mut p = Vec::new();
                put_u32(&mut p, dict.len() as u32);
                for d in &dict {
                    p.extend_from_slice(d);
                }
                let cw = bits::width_for(dict.len().saturating_sub(1) as u64);
                p.push(cw);
                bits::pack(&codes, cw, &mut p);
                candidates.push((Encoding::Dict, p));
            }
        }
        (Data::Var { offsets, bytes }, Class::Var) => {
            if offsets.len() != rows + 1 {
                return Err("var column offsets".into());
            }
            let cell = |i: usize| &bytes[offsets[i] as usize..offsets[i + 1] as usize];
            byte_stats(valid_rows().map(cell), &mut stats);
            let mut p = Vec::new();
            plain_var_payload(offsets, bytes, &mut p);
            candidates.push((Encoding::Plain, p));
            if let Some((dict, codes)) = dictionary((0..rows).map(cell)) {
                stats.distinct = dictionary(valid_rows().map(cell)).map(|(d, _)| d.len() as u32);
                if dict.len() == 1 && stats.nulls == 0 {
                    let mut p = Vec::new();
                    put_u32(&mut p, dict[0].len() as u32);
                    p.extend_from_slice(dict[0]);
                    return Ok(Encoded { bytes: finish_chunk(class, column, Encoding::Const, p), encoding: Encoding::Const, stats });
                }
                let mut doff = vec![0u32];
                let mut dbytes = Vec::new();
                for d in &dict {
                    dbytes.extend_from_slice(d);
                    doff.push(dbytes.len() as u32);
                }
                let mut p = Vec::new();
                put_u32(&mut p, dict.len() as u32);
                plain_var_payload(&doff, &dbytes, &mut p);
                let cw = bits::width_for(dict.len().saturating_sub(1) as u64);
                p.push(cw);
                bits::pack(&codes, cw, &mut p);
                candidates.push((Encoding::Dict, p));
            }
        }
        _ => return Err("column data does not match its class".into()),
    }
    let (encoding, payload) = candidates.into_iter().min_by_key(|(_, p)| p.len()).expect("plain always applies");
    Ok(Encoded { bytes: finish_chunk(class, column, encoding, payload), encoding, stats })
}

fn byte_stats<'a>(cells: impl Iterator<Item = &'a [u8]>, stats: &mut Stats) {
    let mut min: Option<&[u8]> = None;
    let mut max: Option<&[u8]> = None;
    for c in cells {
        if min.is_none_or(|m| c < m) {
            min = Some(c);
        }
        if max.is_none_or(|m| c > m) {
            max = Some(c);
        }
    }
    if let (Some(a), Some(b)) = (min, max)
        && a.len() <= 64
        && b.len() <= 64
    {
        stats.byte_range = Some((a.to_vec(), b.to_vec()));
    }
}

// ---------------------------------------------------------------- decoding

struct Reader<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).filter(|&e| e <= self.buf.len()).ok_or("chunk payload ends early")?;
        let s = &self.buf[self.at..end];
        self.at = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn i128(&mut self) -> Result<i128, String> {
        Ok(i128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn packed(&mut self, n: usize, width: u8) -> Result<Vec<u64>, String> {
        if width > 64 {
            return Err(format!("bit width {width}"));
        }
        let src = self.take(bits::packed_len(n, width))?;
        let mut out = Vec::new();
        bits::unpack(src, width, n, &mut out)?;
        Ok(out)
    }
    /// `n` values of `width` bits (at most 63), `base` added to each.
    fn packed_i64(&mut self, n: usize, width: u8, base: i64) -> Result<Vec<i64>, String> {
        if width > 64 {
            return Err(format!("bit width {width}"));
        }
        let src = self.take(bits::packed_len(n, width))?;
        // SAFETY: the kernel writes every value.
        Ok(unsafe { vec64::written(n, |out| pack::unpack_i64(kernels(), src, width as u32, 0, base, out)) })
    }
    /// `n` dictionary codes, each checked to be below `size`.
    fn codes(&mut self, n: usize, width: u8, size: usize) -> Result<Vec<u32>, String> {
        if width > 32 {
            return Err("dictionary code width".into());
        }
        let src = self.take(bits::packed_len(n, width))?;
        // SAFETY: the kernel writes every value.
        let out = unsafe { vec64::written(n, |out| pack::unpack_u32(kernels(), src, width as u32, 0, out)) };
        check_codes(&out, size)?;
        Ok(out)
    }
    fn for_values(&mut self, n: usize) -> Result<Vec<i128>, String> {
        let base = self.i128()?;
        let w = self.u8()?;
        self.packed_map(n, w, |d| base.wrapping_add(d as i128))
    }
    fn packed_map<T>(&mut self, n: usize, width: u8, f: impl Fn(u64) -> T) -> Result<Vec<T>, String> {
        if width > 64 {
            return Err(format!("bit width {width}"));
        }
        let src = self.take(bits::packed_len(n, width))?;
        let mut out = Vec::new();
        bits::unpack_map(src, width, n, &mut out, f)?;
        Ok(out)
    }
    /// Past `n` strings [`Self::var_values`] would give.
    fn skip_var(&mut self, n: usize) -> Result<(), String> {
        let w = self.u8()?;
        self.take(bits::packed_len(n, w))?;
        let total = self.u32()? as usize;
        self.take(total)?;
        Ok(())
    }
    /// `n` strings' offsets, and where their bytes lie in the payload.
    fn var_layout(&mut self, n: usize) -> Result<(Vec<u32>, std::ops::Range<usize>), String> {
        let w = self.u8()?;
        if w > 32 {
            return Err("string length width".into());
        }
        let src = self.take(bits::packed_len(n, w))?;
        let total = self.u32()? as usize;
        let at = self.at;
        self.take(total)?;
        // SAFETY: the first value is written here and the others by the
        // kernel.
        let mut offsets: Vec<u32> = unsafe {
            vec64::written(n + 1, |out: &mut [u32]| {
                out[0] = 0;
                pack::unpack_u32(kernels(), src, w as u32, 0, &mut out[1..]);
            })
        };
        let mut sum = 0u64;
        for o in &mut offsets {
            sum += *o as u64;
            *o = sum as u32;
        }
        if sum > total as u64 {
            return Err("value lengths pass the chunk's bytes".into());
        }
        Ok((offsets, at..at + total))
    }
    fn var_values(&mut self, n: usize) -> Result<(Vec<u32>, Vec<u8>), String> {
        let w = self.u8()?;
        let lens = self.packed(n, w)?;
        let total = self.u32()? as usize;
        let bytes = self.take(total)?.to_vec();
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let mut at = 0u64;
        for l in lens {
            at += l;
            if at > total as u64 {
                return Err("value lengths pass the chunk's bytes".into());
            }
            offsets.push(at as u32);
        }
        Ok((offsets, bytes))
    }
}

fn check_codes(codes: &[u32], size: usize) -> Result<(), String> {
    match vec64::largest(kernels(), codes) {
        Some(c) if c as usize >= size => Err("dictionary code out of range".into()),
        _ => Ok(()),
    }
}

/// The header fields of an encoded chunk.
pub struct Header {
    pub encoding: Encoding,
    pub class: Class,
    pub rows: usize,
    pub nulls: usize,
}

pub fn header(chunk: &[u8]) -> Result<Header, String> {
    if chunk.len() < HEADER_LEN || chunk[0] != MAGIC {
        return Err("not a column chunk".into());
    }
    if chunk[1] != VERSION {
        return Err(format!("column chunk version {} (this build reads {VERSION})", chunk[1]));
    }
    Ok(Header {
        encoding: Encoding::from_u8(chunk[2])?,
        class: Class::from_tag([chunk[3], chunk[4], chunk[5]])?,
        rows: u32::from_le_bytes(chunk[8..12].try_into().unwrap()) as usize,
        nulls: u32::from_le_bytes(chunk[12..16].try_into().unwrap()) as usize,
    })
}

/// Whether a chunk is as [`encode`] wrote it, by its checksum.
pub fn verify(chunk: &[u8]) -> Result<(), String> {
    header(chunk)?;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&chunk[..20]);
    hasher.update(&chunk[HEADER_LEN..]);
    if hasher.finalize() != u32::from_le_bytes(chunk[20..24].try_into().unwrap()) {
        return Err("column chunk checksum mismatch".into());
    }
    Ok(())
}

/// Decodes a chunk [`encode`] wrote. Checks its CRC and every length.
pub fn decode(chunk: &[u8]) -> Result<Column, String> {
    verify(chunk)?;
    decode_checked(chunk)
}

/// [`decode`] of a chunk whose checksum was [`verify`]ed. Every length is
/// still checked.
pub fn decode_checked(chunk: &[u8]) -> Result<Column, String> {
    let h = header(chunk)?;
    let has_nulls = chunk[6] == 1;
    let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
    let body = &chunk[HEADER_LEN..];
    let rows = h.rows;
    let vlen = if has_nulls { rows.div_ceil(64) * 8 } else { 0 };
    if body.len() != vlen + payload_len {
        return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
    }
    let validity = if has_nulls { Some(Validity::from_bytes(&body[..vlen], rows)?) } else { None };
    if let Some(v) = &validity
        && v.null_count() != h.nulls
    {
        return Err("column chunk null count disagrees with its bitmap".into());
    }
    let mut r = Reader { buf: &body[vlen..], at: 0 };
    let data = match h.class {
        Class::Int { width, .. } => {
            let vals = match h.encoding {
                Encoding::Const => vec![r.i128()?; rows],
                Encoding::Plain => {
                    let src = r.take(rows * width as usize)?;
                    (0..rows).map(|i| types::to_int(&src[i * width as usize..], width, true, false)).collect()
                }
                Encoding::For => r.for_values(rows)?,
                Encoding::Delta => {
                    let first = r.i128()?;
                    let min = r.i128()?;
                    let w = r.u8()?;
                    let steps = if rows > 0 { r.packed(rows - 1, w)? } else { vec![] };
                    let mut out = Vec::with_capacity(rows);
                    if rows > 0 {
                        out.push(first);
                    }
                    let mut cur = first;
                    for s in steps {
                        cur = cur.wrapping_add(min.wrapping_add(s as i128));
                        out.push(cur);
                    }
                    out
                }
                Encoding::Rle => {
                    let runs = r.u32()? as usize;
                    let vals = r.for_values(runs)?;
                    let w = r.u8()?;
                    let lens = r.packed(runs, w)?;
                    let mut out = Vec::with_capacity(rows);
                    for (v, l) in vals.into_iter().zip(lens) {
                        if out.len() as u64 + l > rows as u64 {
                            return Err("runs pass the chunk's rows".into());
                        }
                        out.extend(std::iter::repeat_n(v, l as usize));
                    }
                    out
                }
                Encoding::Dict => {
                    let n = r.u32()? as usize;
                    if n > DICT_MAX + 1 {
                        return Err("dictionary too large".into());
                    }
                    let dict = r.for_values(n)?;
                    let w = r.u8()?;
                    let codes = r.packed(rows, w)?;
                    codes.into_iter().map(|c| dict.get(c as usize).copied().ok_or("dictionary code out of range")).collect::<Result<_, _>>()?
                }
            };
            if vals.len() != rows {
                return Err("column chunk decoded to the wrong row count".into());
            }
            // Re-narrow plain values (stored at their width) to the class's sign.
            Data::Int(vals)
        }
        Class::Fixed(width) => {
            let w = width as usize;
            let bytes = match h.encoding {
                Encoding::Const => r.take(w)?.repeat(rows),
                Encoding::Plain => r.take(rows * w)?.to_vec(),
                Encoding::Dict => {
                    let n = r.u32()? as usize;
                    let dict = r.take(n.checked_mul(w).ok_or("dictionary size")?)?;
                    let cw = r.u8()?;
                    let codes = r.packed(rows, cw)?;
                    let mut out = Vec::with_capacity(rows * w);
                    for c in codes {
                        let c = c as usize;
                        if c >= n {
                            return Err("dictionary code out of range".into());
                        }
                        out.extend_from_slice(&dict[c * w..(c + 1) * w]);
                    }
                    out
                }
                e => return Err(format!("{} does not apply to fixed-width columns", e.name())),
            };
            Data::Fixed { width, bytes }
        }
        Class::Var => match h.encoding {
            Encoding::Const => {
                let n = r.u32()? as usize;
                let v = r.take(n)?;
                let bytes = v.repeat(rows);
                let offsets = (0..=rows).map(|i| (i * n) as u32).collect();
                Data::Var { offsets, bytes }
            }
            Encoding::Plain => {
                let (offsets, bytes) = r.var_values(rows)?;
                Data::Var { offsets, bytes }
            }
            Encoding::Dict => {
                let n = r.u32()? as usize;
                if n > DICT_MAX + 1 {
                    return Err("dictionary too large".into());
                }
                let (doff, dbytes) = r.var_values(n)?;
                let cw = r.u8()?;
                let codes = r.packed(rows, cw)?;
                let mut offsets = Vec::with_capacity(rows + 1);
                offsets.push(0u32);
                let mut bytes = Vec::new();
                for c in codes {
                    let c = c as usize;
                    if c >= n {
                        return Err("dictionary code out of range".into());
                    }
                    bytes.extend_from_slice(&dbytes[doff[c] as usize..doff[c + 1] as usize]);
                    offsets.push(bytes.len() as u32);
                }
                Data::Var { offsets, bytes }
            }
            e => return Err(format!("{} does not apply to variable-width columns", e.name())),
        },
    };
    let mut col = Column { rows, validity, data };
    // Plain Int cells were read sign-extended; unsigned classes need zero extension.
    if let (Class::Int { width, signed: false, .. }, Encoding::Plain, Data::Int(v)) = (h.class, h.encoding, &mut col.data) {
        let w = width as u32 * 8;
        if w < 128 {
            let mask = (1i128 << w) - 1;
            for x in v.iter_mut() {
                *x &= mask;
            }
        }
    }
    Ok(col)
}

/// The cell bytes of row `i` as the row format holds them (`None` for NULL).
pub fn cell_bytes(class: Class, col: &Column, i: usize, out: &mut Vec<u8>) -> bool {
    if !col.is_valid(i) {
        return false;
    }
    match (&col.data, class) {
        (Data::Int(v), Class::Int { width, big_endian, .. }) => types::from_int(v[i], width, big_endian, out),
        _ => out.extend_from_slice(col.bytes(i)),
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    fn round_trip(class: Class, cells: &[Option<Vec<u8>>]) -> Encoding {
        let mut b = ColumnBuilder::new(class, cells.len());
        for c in cells {
            b.push(c.as_deref()).unwrap();
        }
        let col = b.finish();
        let enc = encode(class, &col).unwrap();
        let back = decode(&enc.bytes).unwrap();
        assert_eq!(back.rows, cells.len());
        for (i, c) in cells.iter().enumerate() {
            let mut out = Vec::new();
            let some = cell_bytes(class, &back, i, &mut out);
            assert_eq!(some.then_some(out), *c, "row {i} under {:?}", enc.encoding);
        }
        // A flipped bit anywhere is refused.
        for pos in (0..enc.bytes.len()).step_by(7) {
            let mut bad = enc.bytes.clone();
            bad[pos] ^= 0x10;
            assert!(decode(&bad).is_err(), "flip at {pos} under {:?} was read", enc.encoding);
        }
        enc.encoding
    }

    #[test]
    fn int_encodings_round_trip() {
        let c = Class::Int { width: 8, signed: true, big_endian: false };
        let cell = |v: i64| Some(v.to_le_bytes().to_vec());
        assert_eq!(round_trip(c, &(0..1000).map(|_| cell(7)).collect::<Vec<_>>()), Encoding::Const);
        assert_eq!(round_trip(c, &(0..1000).map(|i| cell(1_000_000 + i * 3)).collect::<Vec<_>>()), Encoding::Delta);
        assert_eq!(round_trip(c, &(0..1000).map(|i| cell(i / 100)).collect::<Vec<_>>()), Encoding::Rle);
        let mut s = 1u64;
        round_trip(c, &(0..1000).map(|_| cell((rng(&mut s) % 1000) as i64 - 500)).collect::<Vec<_>>());
        round_trip(c, &(0..1000).map(|_| cell(rng(&mut s) as i64)).collect::<Vec<_>>());
        round_trip(c, &(0..1000).map(|i| if i % 5 == 0 { None } else { cell(i) }).collect::<Vec<_>>());
        round_trip(c, &(0..10).map(|_| None).collect::<Vec<_>>());
        round_trip(c, &[]);
        let dec = Class::Int { width: 16, signed: true, big_endian: false };
        round_trip(dec, &[Some(i128::MIN.to_le_bytes().to_vec()), Some(i128::MAX.to_le_bytes().to_vec()), Some(0i128.to_le_bytes().to_vec())]);
        let u = Class::Int { width: 1, signed: false, big_endian: false };
        round_trip(u, &(0..300).map(|i| Some(vec![(i * 37 % 256) as u8])).collect::<Vec<_>>());
        let date = Class::Int { width: 4, signed: true, big_endian: true };
        round_trip(date, &(0..300).map(|i| Some((9000 + i % 7 - 3i32).to_be_bytes().to_vec())).collect::<Vec<_>>());
    }

    #[test]
    fn byte_encodings_round_trip() {
        let v = Class::Var;
        let words = ["AIR", "MAIL", "SHIP", "TRUCK", "", "RAIL"];
        assert_eq!(round_trip(v, &(0..1000).map(|i| Some(words[i % 6].as_bytes().to_vec())).collect::<Vec<_>>()), Encoding::Dict);
        let mut s = 3u64;
        round_trip(v, &(0..500).map(|i| if i % 9 == 0 { None } else { Some(format!("comment {}", rng(&mut s)).into_bytes()) }).collect::<Vec<_>>());
        assert_eq!(round_trip(v, &(0..50).map(|_| Some(b"same".to_vec())).collect::<Vec<_>>()), Encoding::Const);
        let f = Class::Fixed(16);
        round_trip(f, &(0..200).map(|i| if i % 4 == 0 { None } else { Some(vec![(i % 3) as u8; 16]) }).collect::<Vec<_>>());
        round_trip(f, &(0..200).map(|_| Some((0..16).map(|_| rng(&mut s) as u8).collect())).collect::<Vec<_>>());
    }
}

/// An integer chunk's values as `i64`, without the `i128` column [`decode`]
/// builds: for the scan's filters and the engine's integer columns. `None`
/// for a chunk of another class, or one whose values do not fit an `i64`.
/// The caller has [`verify`]ed the chunk; every length is checked.
pub fn decode_ints(chunk: &[u8]) -> Result<Option<(Vec<i64>, Option<Validity>)>, String> {
    let h = header(chunk)?;
    let Class::Int { width, signed, .. } = h.class else { return Ok(None) };
    let has_nulls = chunk[6] == 1;
    let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
    let body = &chunk[HEADER_LEN..];
    let rows = h.rows;
    let vlen = if has_nulls { rows.div_ceil(64) * 8 } else { 0 };
    if body.len() != vlen + payload_len {
        return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
    }
    let validity = if has_nulls { Some(Validity::from_bytes(&body[..vlen], rows)?) } else { None };
    let mut r = Reader { buf: &body[vlen..], at: 0 };
    let fits = |v: i128| i64::try_from(v).ok();
    // Base plus packed offsets, when every value fits.
    let offsets = |r: &mut Reader, n: usize| -> Result<Option<Vec<i64>>, String> {
        let base = r.i128()?;
        let w = r.u8()?;
        let Some(b) = fits(base) else { return Ok(None) };
        if w >= 64 || fits(base + ((1i128 << w) - 1)).is_none() {
            return Ok(None);
        }
        Ok(Some(r.packed_i64(n, w, b)?))
    };
    let vals: Vec<i64> = match h.encoding {
        Encoding::Const => match fits(r.i128()?) {
            Some(v) => vec![v; rows],
            None => return Ok(None),
        },
        Encoding::Plain => {
            if width > 8 || (width == 8 && !signed) {
                return Ok(None);
            }
            let w = width as usize;
            let src = r.take(rows * w)?;
            match (w, signed) {
                (8, _) => src.chunks_exact(8).map(|b| i64::from_le_bytes(b.try_into().unwrap())).collect(),
                (4, true) => src.chunks_exact(4).map(|b| i32::from_le_bytes(b.try_into().unwrap()) as i64).collect(),
                (4, false) => src.chunks_exact(4).map(|b| u32::from_le_bytes(b.try_into().unwrap()) as i64).collect(),
                _ => (0..rows).map(|i| types::to_int(&src[i * w..], width, signed, false) as i64).collect(),
            }
        }
        Encoding::For => match offsets(&mut r, rows)? {
            Some(v) => v,
            None => return Ok(None),
        },
        Encoding::Delta => {
            let (Some(first), Some(min)) = (fits(r.i128()?), fits(r.i128()?)) else { return Ok(None) };
            let w = r.u8()?;
            if w >= 64 {
                return Ok(None);
            }
            // No running total can leave 64 bits: the plain sum.
            let step = (min as i128).abs().max((min as i128 + ((1i128 << w) - 1)).abs());
            if rows > 0 && (first as i128).abs() + step * rows as i128 <= i64::MAX as i128 {
                let src = r.take(bits::packed_len(rows - 1, w))?;
                // SAFETY: the first value is written here, the others by
                // the kernel.
                let mut out: Vec<i64> = unsafe {
                    vec64::written(rows, |out: &mut [i64]| {
                        out[0] = 0;
                        pack::unpack_i64(kernels(), src, w as u32, 0, min, &mut out[1..]);
                    })
                };
                pack::running_sum_i64(kernels(), first, &mut out);
                return Ok(Some((out, validity)));
            }
            let steps = if rows > 0 { r.packed(rows - 1, w)? } else { vec![] };
            let mut out = Vec::with_capacity(rows);
            if rows > 0 {
                out.push(first);
            }
            let mut cur = first as i128;
            for s in steps {
                cur += min as i128 + s as i128;
                let Some(v) = fits(cur) else { return Ok(None) };
                out.push(v);
            }
            out
        }
        Encoding::Rle => {
            let runs = r.u32()? as usize;
            let Some(vals) = offsets(&mut r, runs)? else { return Ok(None) };
            let w = r.u8()?;
            let lens = r.packed(runs, w)?;
            let mut out = Vec::with_capacity(rows);
            for (v, l) in vals.into_iter().zip(lens) {
                if out.len() as u64 + l > rows as u64 {
                    return Err("runs pass the chunk's rows".into());
                }
                out.extend(std::iter::repeat_n(v, l as usize));
            }
            out
        }
        Encoding::Dict => {
            let n = r.u32()? as usize;
            if n > DICT_MAX + 1 {
                return Err("dictionary too large".into());
            }
            let Some(dict) = offsets(&mut r, n)? else { return Ok(None) };
            let w = r.u8()?;
            let codes = r.codes(rows, w, dict.len())?;
            let mut v = vec![0i64; rows];
            vec64::take_i64(kernels(), &dict, &codes, &mut v);
            v
        }
    };
    if vals.len() != rows {
        return Err("column chunk decoded to the wrong row count".into());
    }
    Ok(Some((vals, validity)))
}

/// A text chunk's strings where they lie in it: their offsets, the bytes
/// the offsets count in, and which rows hold a value. `None` for a chunk
/// that is not plain text.
#[allow(clippy::type_complexity)]
pub fn text_layout(chunk: &[u8]) -> Result<Option<(Vec<u32>, std::ops::Range<usize>, Option<Validity>)>, String> {
    let h = header(chunk)?;
    if h.encoding != Encoding::Plain || h.class != Class::Var {
        return Ok(None);
    }
    let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
    let vlen = if chunk[6] == 1 { h.rows.div_ceil(64) * 8 } else { 0 };
    let body = &chunk[HEADER_LEN..];
    if body.len() != vlen + payload_len {
        return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
    }
    let validity = if chunk[6] == 1 { Some(Validity::from_bytes(&body[..vlen], h.rows)?) } else { None };
    let (offsets, at) = Reader { buf: &body[vlen..], at: 0 }.var_layout(h.rows)?;
    let first = HEADER_LEN + vlen;
    Ok(Some((offsets, first + at.start..first + at.end, validity)))
}

/// A byte column's dictionary chunk: its distinct values ([`DictReader::open`]
/// gives them apart) and each row's code into them, read a range or a row
/// at a time. A constant chunk is a dictionary of one.
pub struct DictReader<'a> {
    rows: usize,
    /// How many distinct values there are.
    size: usize,
    validity: Option<Validity>,
    /// The packed codes and their width; `None` when every code is 0.
    packed: Option<(&'a [u8], u8)>,
}

impl<'a> DictReader<'a> {
    /// The distinct values as a column, and the reader; `None` for a chunk
    /// that is not a dictionary of bytes. Without `values` the column is
    /// empty, for a caller who has them.
    pub fn open(chunk: &'a [u8], values: bool) -> Result<Option<(Column, DictReader<'a>)>, String> {
        let h = header(chunk)?;
        if !matches!(h.encoding, Encoding::Dict | Encoding::Const) || matches!(h.class, Class::Int { .. }) {
            return Ok(None);
        }
        let has_nulls = chunk[6] == 1;
        let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
        let body = &chunk[HEADER_LEN..];
        let rows = h.rows;
        let vlen = if has_nulls { rows.div_ceil(64) * 8 } else { 0 };
        if body.len() != vlen + payload_len {
            return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
        }
        let validity = if has_nulls { Some(Validity::from_bytes(&body[..vlen], rows)?) } else { None };
        let mut r = Reader { buf: &body[vlen..], at: 0 };
        let (data, size) = match (h.class, h.encoding) {
            (Class::Fixed(width), Encoding::Const) => (Data::Fixed { width, bytes: r.take(width as usize)?.to_vec() }, 1),
            (Class::Var, Encoding::Const) => {
                let n = r.u32()? as usize;
                let v = r.take(n)?.to_vec();
                (Data::Var { offsets: vec![0, n as u32], bytes: v }, 1)
            }
            (Class::Fixed(width), _) => {
                let n = r.u32()? as usize;
                let dict = r.take(n.checked_mul(width as usize).ok_or("dictionary size")?)?.to_vec();
                (Data::Fixed { width, bytes: dict }, n)
            }
            (Class::Var, _) => {
                let n = r.u32()? as usize;
                if n > DICT_MAX + 1 {
                    return Err("dictionary too large".into());
                }
                if values {
                    let (offsets, bytes) = r.var_values(n)?;
                    (Data::Var { offsets, bytes }, n)
                } else {
                    r.skip_var(n)?;
                    (Data::Var { offsets: vec![0], bytes: Vec::new() }, n)
                }
            }
            _ => return Ok(None),
        };
        let packed = if h.encoding == Encoding::Const {
            None
        } else {
            let w = r.u8()?;
            if w > 32 {
                return Err("dictionary code width".into());
            }
            Some((r.take(bits::packed_len(rows, w))?, w))
        };
        Ok(Some((Column { rows: size, validity: None, data }, DictReader { rows, size, validity, packed })))
    }

    /// The number of distinct values.
    pub fn size(&self) -> usize {
        self.size
    }

    /// The rows `from..from + rows` of these (`from` a multiple of 64) as
    /// a reader of their own.
    pub fn window(self, from: usize, rows: usize) -> DictReader<'a> {
        if from == 0 && rows == self.rows {
            return self;
        }
        assert!(from % 64 == 0 && from + rows <= self.rows);
        DictReader {
            rows,
            size: self.size,
            validity: self.validity.map(|v| v.window(from, rows)),
            packed: self.packed.map(|(src, w)| (&src[from / 8 * w as usize..], w)),
        }
    }

    pub fn validity(&self) -> Option<&Validity> {
        self.validity.as_ref()
    }

    /// The codes of rows `start..start + len`, each checked to name a value.
    pub fn range(&self, start: usize, len: usize) -> Result<Vec<u32>, String> {
        if start + len > self.rows {
            return Err("rows past the chunk's".into());
        }
        let out = match self.packed {
            // SAFETY: the kernel writes every value.
            Some((src, w)) => unsafe { vec64::written(len, |out| pack::unpack_u32(kernels(), src, w as u32, start, out)) },
            None => vec![0; len],
        };
        check_codes(&out, self.size)?;
        Ok(out)
    }

    /// The codes of `rows`, in order.
    pub fn gather(&self, rows: &[u32]) -> Result<Vec<u32>, String> {
        if vec64::largest(kernels(), rows).is_some_and(|r| r as usize >= self.rows) {
            return Err("row past the chunk's".into());
        }
        let out: Vec<u32> = match self.packed {
            Some((src, w)) => rows.iter().map(|r| pack::one(src, w as u32, *r as usize) as u32).collect(),
            None => vec![0; rows.len()],
        };
        check_codes(&out, self.size)?;
        Ok(out)
    }
}

/// An integer chunk read a range or a row at a time, not decoded whole:
/// constant, plain, frame-of-reference, dictionary, run-length and delta
/// chunks whose values fit an `i64`. A delta chunk's values each need those
/// before: it is read from the nearest of the values noted every
/// [`NOTED`] rows, which are found the first time one is asked for.
pub struct IntReader<'a> {
    rows: usize,
    validity: Option<Validity>,
    kind: IntKind<'a>,
}

enum IntKind<'a> {
    Const(i64),
    Plain { src: &'a [u8], width: u8, signed: bool },
    For { base: i64, packed: &'a [u8], w: u8 },
    Dict { dict: Vec<i64>, packed: &'a [u8], w: u8 },
    /// Values, where each one's rows end, and the chunk's row this reader's
    /// first one is.
    Runs { vals: Vec<i64>, ends: Vec<u32>, from: u32 },
    Delta(Steps<'a>),
}

/// Rows between two noted values of a delta chunk: a block that fits the
/// nearest cache, decoded for any row in it.
const NOTED: usize = 1024;

/// A delta chunk's packed steps.
struct Steps<'a> {
    packed: &'a [u8],
    w: u8,
    min: i64,
    first: i64,
    /// The chunk's rows, and which of them this reader's first one is.
    rows: usize,
    from: usize,
    /// The values of rows 0, `NOTED`, 2 x `NOTED`, ...
    noted: std::cell::OnceCell<Vec<i64>>,
}

impl Steps<'_> {
    fn noted(&self) -> &[i64] {
        self.noted.get_or_init(|| {
            let mut out = Vec::with_capacity(self.rows.div_ceil(NOTED));
            let mut buf = [0i64; NOTED];
            let mut at = self.first;
            out.push(at);
            for start in (NOTED..self.rows).step_by(NOTED) {
                pack::unpack_i64(kernels(), self.packed, self.w as u32, start - NOTED, self.min, &mut buf);
                at = at.wrapping_add(vec64::sum(kernels(), &buf));
                out.push(at);
            }
            out
        })
    }

    /// The chunk's rows from `block * NOTED` on, as many as `out` holds.
    fn blocks(&self, block: usize, out: &mut [i64]) {
        if out.is_empty() {
            return;
        }
        out[0] = 0;
        pack::unpack_i64(kernels(), self.packed, self.w as u32, block * NOTED, self.min, &mut out[1..]);
        pack::running_sum_i64(kernels(), self.noted()[block], out);
    }

    /// `ask` of every block of rows `0..rows`: the first one's number, and
    /// the values.
    fn each(&self, rows: usize, mut ask: impl FnMut(usize, &[i64])) {
        let mut buf = [0i64; NOTED];
        let mut at = 0;
        while at < rows {
            let row = self.from + at;
            let skip = row % NOTED;
            let n = (NOTED - skip).min(rows - at);
            self.blocks(row / NOTED, &mut buf[..skip + n]);
            ask(at, &buf[skip..skip + n]);
            at += n;
        }
    }
}

impl<'a> IntReader<'a> {
    pub fn open(chunk: &'a [u8]) -> Result<Option<IntReader<'a>>, String> {
        let h = header(chunk)?;
        let Class::Int { width, signed, .. } = h.class else { return Ok(None) };
        let has_nulls = chunk[6] == 1;
        let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
        let body = &chunk[HEADER_LEN..];
        let rows = h.rows;
        let vlen = if has_nulls { rows.div_ceil(64) * 8 } else { 0 };
        if body.len() != vlen + payload_len {
            return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
        }
        let validity = if has_nulls { Some(Validity::from_bytes(&body[..vlen], rows)?) } else { None };
        let mut r = Reader { buf: &body[vlen..], at: 0 };
        let fits = |v: i128| i64::try_from(v).ok();
        let kind = match h.encoding {
            Encoding::Const => match fits(r.i128()?) {
                Some(v) => IntKind::Const(v),
                None => return Ok(None),
            },
            Encoding::Plain => {
                if width > 8 || (width == 8 && !signed) {
                    return Ok(None);
                }
                IntKind::Plain { src: r.take(rows * width as usize)?, width, signed }
            }
            Encoding::For => {
                let base = r.i128()?;
                let w = r.u8()?;
                let Some(b) = fits(base) else { return Ok(None) };
                if w >= 64 || fits(base + ((1i128 << w) - 1)).is_none() {
                    return Ok(None);
                }
                IntKind::For { base: b, packed: r.take(bits::packed_len(rows, w))?, w }
            }
            Encoding::Dict => {
                let n = r.u32()? as usize;
                if n > DICT_MAX + 1 {
                    return Err("dictionary too large".into());
                }
                let base = r.i128()?;
                let dw = r.u8()?;
                let Some(b) = fits(base) else { return Ok(None) };
                if dw >= 64 || fits(base + ((1i128 << dw) - 1)).is_none() {
                    return Ok(None);
                }
                let dict = r.packed_i64(n, dw, b)?;
                let w = r.u8()?;
                if w > 32 {
                    return Err("dictionary code width".into());
                }
                IntKind::Dict { dict, packed: r.take(bits::packed_len(rows, w))?, w }
            }
            Encoding::Rle => {
                let n = r.u32()? as usize;
                let base = r.i128()?;
                let vw = r.u8()?;
                let Some(b) = fits(base) else { return Ok(None) };
                if vw >= 64 || fits(base + ((1i128 << vw) - 1)).is_none() {
                    return Ok(None);
                }
                let vals = r.packed_i64(n, vw, b)?;
                let w = r.u8()?;
                if w > 32 {
                    return Err("run length width".into());
                }
                let src = r.take(bits::packed_len(n, w))?;
                // SAFETY: the kernel writes every value.
                let mut ends = unsafe { vec64::written(n, |out| pack::unpack_u32(kernels(), src, w as u32, 0, out)) };
                let mut sum = 0u64;
                for e in &mut ends {
                    sum += *e as u64;
                    *e = sum as u32;
                }
                if sum != rows as u64 {
                    return Err("runs do not add up to the chunk's rows".into());
                }
                IntKind::Runs { vals, ends, from: 0 }
            }
            Encoding::Delta => {
                let (Some(first), Some(min)) = (fits(r.i128()?), fits(r.i128()?)) else { return Ok(None) };
                let w = r.u8()?;
                if w >= 64 || rows == 0 {
                    return Ok(None);
                }
                // Only where no running total can leave 64 bits.
                let step = (min as i128).abs().max((min as i128 + ((1i128 << w) - 1)).abs());
                if (first as i128).abs() + step * rows as i128 > i64::MAX as i128 {
                    return Ok(None);
                }
                let packed = r.take(bits::packed_len(rows - 1, w))?;
                IntKind::Delta(Steps { packed, w, min, first, rows, from: 0, noted: Default::default() })
            }
        };
        Ok(Some(IntReader { rows, validity, kind }))
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// The rows `from..from + rows` of these (`from` a multiple of 64) as
    /// a reader of their own.
    pub fn window(self, from: usize, rows: usize) -> IntReader<'a> {
        if from == 0 && rows == self.rows {
            return self;
        }
        assert!(from % 64 == 0 && from + rows <= self.rows);
        let kind = match self.kind {
            IntKind::Const(v) => IntKind::Const(v),
            IntKind::Plain { src, width, signed } => IntKind::Plain { src: &src[from * width as usize..], width, signed },
            IntKind::For { base, packed, w } => IntKind::For { base, packed: &packed[from / 8 * w as usize..], w },
            IntKind::Dict { dict, packed, w } => IntKind::Dict { dict, packed: &packed[from / 8 * w as usize..], w },
            IntKind::Runs { vals, ends, from: at } => IntKind::Runs { vals, ends, from: at + from as u32 },
            IntKind::Delta(d) => IntKind::Delta(Steps { from: d.from + from, ..d }),
        };
        IntReader { rows, validity: self.validity.map(|v| v.window(from, rows)), kind }
    }

    pub fn validity(&self) -> Option<&Validity> {
        self.validity.as_ref()
    }

    /// Rows `start..start + len` into `out` (cleared first).
    pub fn range(&self, start: usize, len: usize, out: &mut Vec<i64>) -> Result<(), String> {
        out.clear();
        if start + len > self.rows {
            return Err("rows past the chunk's".into());
        }
        match &self.kind {
            IntKind::Const(v) => out.resize(len, *v),
            IntKind::Plain { src, width, signed } => {
                let w = *width as usize;
                let src = &src[start * w..(start + len) * w];
                match (w, *signed) {
                    (8, _) => out.extend(src.chunks_exact(8).map(|b| i64::from_le_bytes(b.try_into().unwrap()))),
                    (4, true) => out.extend(src.chunks_exact(4).map(|b| i32::from_le_bytes(b.try_into().unwrap()) as i64)),
                    (4, false) => out.extend(src.chunks_exact(4).map(|b| u32::from_le_bytes(b.try_into().unwrap()) as i64)),
                    _ => out.extend((0..len).map(|i| types::to_int(&src[i * w..], *width, *signed, false) as i64)),
                }
            }
            // SAFETY: the kernels write every value.
            IntKind::For { base, packed, w } => unsafe {
                vec64::write_over(out, len, |out| pack::unpack_i64(kernels(), packed, *w as u32, start, *base, out));
            },
            IntKind::Dict { dict, packed, w } => {
                // SAFETY: as above.
                let codes = unsafe { vec64::written(len, |out| pack::unpack_u32(kernels(), packed, *w as u32, start, out)) };
                check_codes(&codes, dict.len())?;
                // SAFETY: as above.
                unsafe { vec64::write_over(out, len, |out| vec64::take_i64(kernels(), dict, &codes, out)) };
            }
            IntKind::Runs { vals, ends, from } => {
                let start = from + start as u32;
                let first = runs::at(ends, start);
                // SAFETY: the kernel writes every value, or panics.
                unsafe { vec64::write_over(out, len, |out| runs::expand(kernels(), &vals[first..], &ends[first..], start, out)) };
            }
            IntKind::Delta(d) => {
                let (block, skip) = ((d.from + start) / NOTED, (d.from + start) % NOTED);
                if len == 0 {
                    return Ok(());
                }
                // SAFETY: `blocks` writes every value.
                unsafe { vec64::write_over(out, skip + len, |out| d.blocks(block, out)) };
                if skip > 0 {
                    out.drain(..skip);
                }
            }
        }
        Ok(())
    }

    /// Whether the column is stored as runs: [`Self::by_run`] then.
    pub fn has_runs(&self) -> bool {
        matches!(self.kind, IntKind::Runs { .. })
    }

    /// `ask` of the values of rows `start..start + len`, one for each run,
    /// answered by a bit each; bit `i` of `out` is then row `start + i`'s.
    ///
    /// # Panics
    /// When the column [`Self::has_runs`] not.
    pub fn by_run(&self, start: usize, len: usize, out: &mut [u64], ask: impl FnOnce(&[i64], &mut [u64])) {
        let IntKind::Runs { vals, ends, from } = &self.kind else { panic!("a column of runs") };
        out[..len.div_ceil(64)].fill(0);
        if len == 0 {
            return;
        }
        let start = from + start as u32;
        let first = runs::at(ends, start);
        let last = runs::at(ends, start + len as u32 - 1);
        let mut held = vec![0u64; (last + 1 - first).div_ceil(64)];
        ask(&vals[first..=last], &mut held);
        runs::spread(&held, &ends[first..=last], start, len, out);
    }

    /// Bit `i` of `out` set when row `i`'s stored value compares so with
    /// `k`, whatever a NULL row stores; asked of the packed values where
    /// they are.
    pub fn compare(&self, op: Cmp, k: i64, out: &mut [u64]) -> Result<(), String> {
        let words = self.rows.div_ceil(64);
        let all = |out: &mut [u64], holds: bool| {
            if holds { pack::fill_ones(&mut out[..words], self.rows) } else { out[..words].fill(0) }
        };
        match &self.kind {
            IntKind::Const(v) => all(out, op.holds(v.cmp(&k))),
            // Every value is `base` or more.
            IntKind::For { base, .. } if k < *base => all(out, op.holds(std::cmp::Ordering::Greater)),
            IntKind::For { base, packed, w } => {
                let k = (k as i128 - *base as i128) as u64;
                pack::compare(kernels(), packed, *w as u32, self.rows, op, k, out)
            }
            IntKind::Dict { dict, packed, w } => {
                let pass: Vec<bool> = dict.iter().map(|v| op.holds(v.cmp(&k))).collect();
                let mut codes = vec![0u32; self.rows];
                pack::unpack_u32(kernels(), packed, *w as u32, 0, &mut codes);
                check_codes(&codes, dict.len())?;
                for (o, c) in out.iter_mut().zip(codes.chunks(64)) {
                    *o = c.iter().enumerate().fold(0, |m, (i, c)| m | (pass[*c as usize] as u64) << i);
                }
            }
            IntKind::Runs { .. } => self.by_run(0, self.rows, out, |vals, held| vec64::compare(kernels(), vals, op, k, held)),
            // A multiple of 64 rows at a time: `from` is one, and so is
            // `NOTED`.
            IntKind::Delta(d) => d.each(self.rows, |at, v| vec64::compare(kernels(), v, op, k, &mut out[at / 64..])),
            IntKind::Plain { .. } => {
                let mut v = Vec::new();
                self.range(0, self.rows, &mut v)?;
                vec64::compare(kernels(), &v, op, k, out);
            }
        }
        Ok(())
    }

    /// The values of `rows` (in order) appended to `out`.
    pub fn gather(&self, rows: &[u32], out: &mut Vec<i64>) -> Result<(), String> {
        if let IntKind::For { base, packed, w } = &self.kind {
            if vec64::largest(kernels(), rows).is_some_and(|r| r as usize >= self.rows) {
                return Err("row past the chunk's".into());
            }
            let at = out.len();
            out.resize(at + rows.len(), 0);
            pack::gather_i64(kernels(), packed, *w as u32, self.rows, *base, rows, &mut out[at..]);
            return Ok(());
        }
        out.reserve(rows.len());
        if let IntKind::Runs { vals, ends, from } = &self.kind {
            // Rows mostly come in order: the next one's run is this one's
            // or soon after it.
            let mut r = 0;
            for &i in rows {
                if i as usize >= self.rows {
                    return Err("row past the chunk's".into());
                }
                let i = i + from;
                if (r > 0 && i < ends[r - 1]) || ends.get(r + 16).is_some_and(|e| *e <= i) {
                    r = runs::at(ends, i);
                }
                while ends[r] <= i {
                    r += 1;
                }
                out.push(vals[r]);
            }
            return Ok(());
        }
        if let IntKind::Delta(d) = &self.kind {
            if vec64::largest(kernels(), rows).is_some_and(|r| r as usize >= self.rows) {
                return Err("row past the chunk's".into());
            }
            let mut buf = [0i64; NOTED];
            let mut held = usize::MAX;
            for &i in rows {
                let at = d.from + i as usize;
                if at / NOTED != held {
                    held = at / NOTED;
                    let n = NOTED.min(d.rows - held * NOTED);
                    d.blocks(held, &mut buf[..n]);
                }
                out.push(buf[at % NOTED]);
            }
            return Ok(());
        }
        for &i in rows {
            let i = i as usize;
            if i >= self.rows {
                return Err("row past the chunk's".into());
            }
            out.push(match &self.kind {
                IntKind::Const(v) => *v,
                IntKind::Plain { src, width, signed } => {
                    let w = *width as usize;
                    types::to_int(&src[i * w..], *width, *signed, false) as i64
                }
                IntKind::For { base, packed, w } => base.wrapping_add(bits::unpack_one(packed, *w, i) as i64),
                IntKind::Dict { dict, packed, w } => {
                    *dict.get(bits::unpack_one(packed, *w, i) as usize).ok_or("dictionary code out of range")?
                }
                IntKind::Runs { .. } | IntKind::Delta(_) => unreachable!("answered above"),
            });
        }
        Ok(())
    }
}
