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
//! | `DECIMAL` | Fixed(8), Fixed(4) | places, rows that are no such number and their cells, the numbers times 10^places as a nested Int chunk |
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
use rasterizeddb_asm::{floats, pack, runs, vec64};
use std::collections::HashMap;

pub const MAGIC: u8 = b'C';
pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 24;

/// Dictionary candidates stop counting past this many distinct values.
pub const DICT_MAX: usize = 1 << 16;
/// Bytes of text from which a chunk may be written by symbols.
const SYMBOLS_FROM: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Encoding {
    Const = 1,
    Plain = 2,
    For = 3,
    Delta = 4,
    Rle = 5,
    Dict = 6,
    /// Doubles with few digits, as integers.
    Decimal = 7,
    /// Text by a table of symbols ([`super::symbols`]).
    Symbols = 8,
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
            7 => Encoding::Decimal,
            8 => Encoding::Symbols,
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
            Encoding::Decimal => "decimal",
            Encoding::Symbols => "symbols",
        }
    }
}

/// Whether a chunk of `chunk`'s class is one of a column of `declared`'s: the
/// same class, or cells of any length in a NUMERIC column of seventeen-byte
/// cells, whose run held a value past 38 digits ([`ColumnBuilder::push`]).
pub fn class_holds(declared: Class, chunk: Class) -> bool {
    declared == chunk
        || (declared == Class::Fixed(crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE as u16) && chunk == Class::Var)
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
        let mut promoted = None;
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
                // A NUMERIC past 38 digits in a column of seventeen-byte
                // cells: the column's cells become of any length, each
                // as it was (`encode` keeps such a column as Var).
                Some(b)
                    if *width as u32 == crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE
                        && crate::core::rql::wide_numeric::is_wide_cell(b) =>
                {
                    let w = *width as usize;
                    let mut offsets: Vec<u32> = (0..=bytes.len() / w).map(|i| (i * w) as u32).collect();
                    let mut all = std::mem::take(bytes);
                    all.extend_from_slice(b);
                    offsets.push(all.len() as u32);
                    promoted = Some(Data::Var { offsets, bytes: all });
                }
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
        if let Some(data) = promoted {
            self.class = Class::Var;
            self.data = data;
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

/// Cells of doubles (`width` 8) or floats (4) as integers of so many decimal
/// places: what a measurement written `21.35` is. Those that are not such a
/// number, to the bit, are kept beside; `None` when they are many. (Any cell
/// of the width may be given: what it is of does not matter, the bits come
/// back.)
fn decimal_payload(width: usize, cells: &[u8]) -> Option<Vec<u8>> {
    let rows = cells.len() / width;
    let cell = |i: usize| match width {
        8 => f64::from_le_bytes(cells[i * 8..i * 8 + 8].try_into().unwrap()),
        _ => f32::from_le_bytes(cells[i * 4..i * 4 + 4].try_into().unwrap()) as f64,
    };
    let of = |x: f64, by: f64| -> Option<i64> {
        let n = (x * by).round_ties_even();
        if !(n.abs() <= floats::SCALED_MOST as f64) {
            return None;
        }
        // As it is read back: from the integer, which has no negative zero.
        let kept = n as i64;
        let back = kept as f64 / by;
        let same = if width == 8 { back.to_bits() == x.to_bits() } else { (back as f32).to_bits() == (x as f32).to_bits() };
        same.then_some(kept)
    };
    let step = rows.div_ceil(512).max(1);
    let hits = |places: i32| (0..rows).step_by(step).filter(|i| of(cell(*i), 10f64.powi(places)).is_some()).count();
    let most = if width == 8 { 16 } else { 9 };
    let (places, held) = (0..most).map(|p| (p, hits(p))).max_by_key(|(p, h)| (*h, -p))?;
    if held * 8 < rows.div_ceil(step) * 7 {
        return None;
    }
    let by = 10f64.powi(places);
    let mut whole = Vec::with_capacity(rows);
    let mut odd: Vec<u32> = Vec::new();
    for i in 0..rows {
        whole.push(of(cell(i), by).unwrap_or_else(|| {
            odd.push(i as u32);
            whole.last().copied().unwrap_or(0) as i64
        }) as i128);
    }
    if odd.len() * 4 > rows {
        return None;
    }
    let class = Class::Int { width: 8, signed: true, big_endian: false };
    let nested = encode(class, &Column { rows, validity: None, data: Data::Int(whole) }).ok()?.bytes;
    let mut out = Vec::with_capacity(nested.len() + odd.len() * (4 + width) + 9);
    out.push(places as u8);
    put_u32(&mut out, odd.len() as u32);
    odd.iter().for_each(|i| put_u32(&mut out, *i));
    odd.iter().for_each(|i| out.extend_from_slice(&cells[*i as usize * width..][..width]));
    put_u32(&mut out, nested.len() as u32);
    out.extend_from_slice(&nested);
    Some(out)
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

/// The bytes of a chunk's validity bitmap: none when no row is NULL, and
/// none when every row is ([`ALL_NULL`]).
fn bitmap_len(chunk: &[u8], rows: usize) -> usize {
    if chunk[6] == 1 { rows.div_ceil(64) * 8 } else { 0 }
}

/// A chunk's validity, from its bitmap or from its "every row is NULL" mark.
fn validity_in(chunk: &[u8], body: &[u8], rows: usize) -> Result<Option<Validity>, String> {
    match chunk[6] {
        1 => Ok(Some(Validity::from_bytes(&body[..rows.div_ceil(64) * 8], rows)?)),
        ALL_NULL => Ok(Some(Validity { words: vec![0; rows.div_ceil(64)], rows })),
        _ => Ok(None),
    }
}

/// The header's NULL byte for a chunk whose every row is NULL: it stores no
/// bitmap, so a column nobody fills costs its header and a constant.
const ALL_NULL: u8 = 2;

fn finish_chunk(class: Class, column: &Column, encoding: Encoding, payload: Vec<u8>) -> Vec<u8> {
    let mut body = Vec::with_capacity(payload.len() + 64);
    let all_null = column.rows > 0 && column.null_count() == column.rows;
    if let Some(v) = &column.validity
        && !all_null
    {
        v.to_bytes(&mut body);
    }
    body.extend_from_slice(&payload);
    let mut out = Vec::with_capacity(HEADER_LEN + body.len());
    out.push(MAGIC);
    out.push(VERSION);
    out.push(encoding as u8);
    out.extend_from_slice(&class.tag());
    out.push(if all_null { ALL_NULL } else { column.validity.is_some() as u8 });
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
    // A column of fixed cells whose cells were made of any length (a NUMERIC
    // past 38 digits, `ColumnBuilder::push`): kept as what it now is.
    let class = match (class, &column.data) {
        (Class::Fixed(_), Data::Var { .. }) => Class::Var,
        _ => class,
    };
    let rows = column.rows;
    let valid_rows = || (0..rows).filter(|&i| column.is_valid(i));
    let mut stats = Stats { nulls: column.null_count() as u32, ..Default::default() };
    let mut candidates: Vec<(Encoding, Vec<u8>)> = Vec::new();
    if rows > 0 && stats.nulls as usize == rows {
        // Nothing to keep but the count: one constant of the class.
        let mut p = Vec::new();
        match class {
            Class::Int { .. } => put_i128(&mut p, 0),
            Class::Fixed(w) => p.resize(w as usize, 0),
            Class::Var => put_u32(&mut p, 0),
        }
        stats.distinct = Some(0);
        return Ok(Encoded { bytes: finish_chunk(class, column, Encoding::Const, p), encoding: Encoding::Const, stats });
    }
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
            if matches!(*width, 4 | 8)
                && let Some(p) = decimal_payload(*width as usize, bytes)
            {
                candidates.push((Encoding::Decimal, p));
            }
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
            let plain = p.len();
            candidates.push((Encoding::Plain, p));
            let mut least = plain;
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
                least = least.min(p.len());
                candidates.push((Encoding::Dict, p));
            }
            // By symbols when that is a good deal smaller: its strings are
            // put back together to be read.
            if bytes.len() >= SYMBOLS_FROM && least > plain / 2 && super::symbols::enabled() {
                let table = super::symbols::Table::train(offsets, bytes);
                let (at, written) = table.write(offsets, bytes);
                let mut p = Vec::with_capacity(written.len() + rows + 2100);
                table.put(&mut p);
                put_u32(&mut p, bytes.len() as u32);
                plain_var_payload(&at, &written, &mut p);
                if p.len() < least - least / 8 {
                    candidates.push((Encoding::Symbols, p));
                }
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
    /// How many runs `rows` rows are in: none is empty. (Values of no bits
    /// take no bytes, so the payload's length does not bound the count.)
    fn runs(&mut self, rows: usize) -> Result<usize, String> {
        let n = self.u32()? as usize;
        if n > rows {
            return Err("more runs than the chunk has rows".into());
        }
        Ok(n)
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

/// A `DECIMAL` payload taken apart.
struct Scaled<'a> {
    by: f64,
    /// The rows that are none of `ints`, in order, and their cells.
    odd: Vec<u32>,
    cells: &'a [u8],
    ints: IntReader<'a>,
}

impl<'a> Reader<'a> {
    fn decimal(&mut self, width: usize, rows: usize) -> Result<Scaled<'a>, String> {
        let places = self.u8()?;
        if places > 22 || !matches!(width, 4 | 8) {
            return Err("a decimal chunk of no such places or cells".into());
        }
        let n = self.u32()? as usize;
        let odd: Vec<u32> = self.take(n.checked_mul(4).ok_or("odd rows")?)?.chunks_exact(4).map(|b| u32::from_le_bytes(b.try_into().unwrap())).collect();
        if odd.last().is_some_and(|i| *i as usize >= rows) || odd.windows(2).any(|w| w[0] >= w[1]) {
            return Err("odd rows out of order".into());
        }
        let cells = self.take(n * width)?;
        let len = self.u32()? as usize;
        let ints = IntReader::open(self.take(len)?)?.filter(|i| i.rows() == rows).ok_or("a decimal chunk's numbers")?;
        Ok(Scaled { by: 10f64.powi(places as i32), odd, cells, ints })
    }
}

/// A column of doubles or floats read a range or some rows at a time.
pub struct FloatReader<'a> {
    rows: usize,
    validity: Option<Validity>,
    narrow: bool,
    kind: FloatKind<'a>,
}

enum FloatKind<'a> {
    Plain(&'a [u8]),
    Dict { dict: Vec<f64>, packed: &'a [u8], w: u8 },
    /// `odd`: the rows (of the chunk, whose row `from` is this reader's
    /// first) that are another value.
    Scaled { ints: IntReader<'a>, by: f64, odd: Vec<(u32, f64)>, from: u32 },
}

impl<'a> FloatReader<'a> {
    /// `None` for a chunk of something else, or encoded otherwise.
    pub fn open(chunk: &'a [u8]) -> Result<Option<FloatReader<'a>>, String> {
        let h = header(chunk)?;
        let Class::Fixed(width @ (4 | 8)) = h.class else { return Ok(None) };
        let w = width as usize;
        let rows = h.rows;
        let vlen = bitmap_len(chunk, rows);
        let body = &chunk[HEADER_LEN..];
        if body.len() != vlen + u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize {
            return Err(format!("column chunk is {} bytes, not what its header says", body.len()));
        }
        let validity = validity_in(chunk, body, rows)?;
        let mut r = Reader { buf: &body[vlen..], at: 0 };
        let kind = match h.encoding {
            Encoding::Plain => FloatKind::Plain(r.take(rows * w)?),
            Encoding::Dict => {
                let n = r.u32()? as usize;
                let dict = r.take(n.checked_mul(w).ok_or("dictionary size")?)?.chunks_exact(w).map(float).collect();
                let cw = r.u8()?;
                if cw > 32 {
                    return Err("dictionary code width".into());
                }
                FloatKind::Dict { dict, packed: r.take(bits::packed_len(rows, cw))?, w: cw }
            }
            Encoding::Decimal => {
                let d = r.decimal(w, rows)?;
                let odd = d.odd.into_iter().zip(d.cells.chunks_exact(w).map(float)).collect();
                FloatKind::Scaled { ints: d.ints, by: d.by, odd, from: 0 }
            }
            _ => return Ok(None),
        };
        Ok(Some(FloatReader { rows, validity, narrow: w == 4, kind }))
    }

    /// The rows `from..from + rows` of these, `from` a multiple of 64.
    pub fn window(self, from: usize, rows: usize) -> FloatReader<'a> {
        if from == 0 && rows == self.rows {
            return self;
        }
        assert!(from % 64 == 0 && from + rows <= self.rows);
        let kind = match self.kind {
            FloatKind::Plain(src) => FloatKind::Plain(&src[from * if self.narrow { 4 } else { 8 }..]),
            FloatKind::Dict { dict, packed, w } => FloatKind::Dict { dict, packed: &packed[from / 8 * w as usize..], w },
            FloatKind::Scaled { ints, by, odd, from: at } => {
                FloatKind::Scaled { ints: ints.window(from, rows), by, odd, from: at + from as u32 }
            }
        };
        FloatReader { rows, validity: self.validity.map(|v| v.window(from, rows)), narrow: self.narrow, kind }
    }

    pub fn validity(&self) -> Option<&Validity> {
        self.validity.as_ref()
    }

    /// Rows `start..start + len` into `out` (cleared first).
    pub fn range(&self, start: usize, len: usize, out: &mut Vec<f64>) -> Result<(), String> {
        if start + len > self.rows {
            return Err("rows past the chunk's".into());
        }
        match &self.kind {
            FloatKind::Plain(src) => {
                let w = if self.narrow { 4 } else { 8 };
                out.clear();
                let src = &src[start * w..(start + len) * w];
                if self.narrow {
                    out.extend(src.chunks_exact(4).map(|b| f32::from_le_bytes(b.try_into().unwrap()) as f64));
                } else {
                    out.extend(src.chunks_exact(8).map(|b| f64::from_le_bytes(b.try_into().unwrap())));
                }
            }
            FloatKind::Dict { dict, packed, w } => {
                // SAFETY: the kernel writes every value.
                let codes = unsafe { vec64::written(len, |out| pack::unpack_u32(kernels(), packed, *w as u32, start, out)) };
                check_codes(&codes, dict.len())?;
                out.clear();
                out.extend(codes.iter().map(|c| dict[*c as usize]));
            }
            FloatKind::Scaled { ints, by, odd, from } => {
                let mut whole = Vec::new();
                ints.range(start, len, &mut whole)?;
                self.scaled(&whole, *by, out);
                let first = from + start as u32;
                let at = odd.partition_point(|(i, _)| *i < first);
                for (i, x) in odd[at..].iter().take_while(|(i, _)| *i < first + len as u32) {
                    out[(*i - first) as usize] = *x;
                }
            }
        }
        Ok(())
    }

    fn scaled(&self, whole: &[i64], by: f64, out: &mut Vec<f64>) {
        // SAFETY: the kernel writes every value.
        unsafe { vec64::write_over(out, whole.len(), |out| floats::from_scaled(kernels(), whole, by, out)) };
        if self.narrow {
            floats::narrowed(kernels(), out);
        }
    }

    /// The values of `rows` (in order) into `out` (cleared first).
    pub fn gather(&self, rows: &[u32], out: &mut Vec<f64>) -> Result<(), String> {
        if vec64::largest(kernels(), rows).is_some_and(|r| r as usize >= self.rows) {
            return Err("row past the chunk's".into());
        }
        out.clear();
        match &self.kind {
            FloatKind::Plain(src) if self.narrow => out.extend(rows.iter().map(|i| float(&src[*i as usize * 4..][..4]))),
            FloatKind::Plain(src) => out.extend(rows.iter().map(|i| float(&src[*i as usize * 8..][..8]))),
            FloatKind::Dict { dict, packed, w } => {
                for i in rows {
                    let c = bits::unpack_one(packed, *w, *i as usize) as usize;
                    out.push(*dict.get(c).ok_or("dictionary code out of range")?);
                }
            }
            FloatKind::Scaled { ints, by, odd, from } => {
                let mut whole = Vec::new();
                ints.gather(rows, &mut whole)?;
                self.scaled(&whole, *by, out);
                if !odd.is_empty() {
                    for (o, i) in out.iter_mut().zip(rows) {
                        if let Ok(at) = odd.binary_search_by_key(&(i + from), |(i, _)| *i) {
                            *o = odd[at].1;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// A cell of a double, or of a float.
fn float(b: &[u8]) -> f64 {
    match b.try_into() {
        Ok(b) => f64::from_le_bytes(b),
        Err(_) => f32::from_le_bytes(b.try_into().unwrap()) as f64,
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
    // Every decoder sizes what it makes by this.
    let rows = u32::from_le_bytes(chunk[8..12].try_into().unwrap()) as usize;
    if rows > super::group::GROUP_ROWS {
        return Err(format!("a column chunk of {rows} rows; one holds {} at most", super::group::GROUP_ROWS));
    }
    Ok(Header {
        encoding: Encoding::from_u8(chunk[2])?,
        class: Class::from_tag([chunk[3], chunk[4], chunk[5]])?,
        rows,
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

/// The chunk of one row `one`, for `rows` rows that all have its value: as
/// long as it is, whatever they are.
pub fn spread(one: &[u8], rows: u32) -> Result<Encoded, String> {
    let class = header(one)?.class;
    let column = decode(one)?;
    if column.rows != 1 || !column.is_valid(0) {
        return Err("not a chunk of one value".into());
    }
    let mut made = encode(class, &column)?;
    if made.encoding != Encoding::Const {
        return Err("one value is not kept as a constant".into());
    }
    if rows as usize > super::group::GROUP_ROWS {
        return Err(format!("a column chunk of {rows} rows"));
    }
    made.bytes[8..12].copy_from_slice(&rows.to_le_bytes());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&made.bytes[..20]);
    hasher.update(&made.bytes[HEADER_LEN..]);
    made.bytes[20..24].copy_from_slice(&hasher.finalize().to_le_bytes());
    Ok(made)
}

/// What a chunk's offsets, of 32 bits, cannot count.
const TOO_LONG: &str = "values longer together than a column chunk holds";

/// The bytes the chunk's values are decoded to when that is not bounded by
/// the chunk's own length: a constant's and a dictionary's, which say each
/// value once. 0 for the others. Nothing of that size is allocated here.
pub fn repeated_bytes(chunk: &[u8]) -> Result<u64, String> {
    let h = header(chunk)?;
    let rows = h.rows as u64;
    let Some((values, codes)) = DictReader::open(chunk, true)? else { return Ok(0) };
    match (&values.data, h.encoding) {
        (Data::Fixed { width, .. }, _) => Ok(rows * *width as u64),
        (Data::Var { bytes, .. }, Encoding::Const) => Ok(rows * bytes.len() as u64),
        (Data::Var { offsets, .. }, _) => {
            Ok(codes.range(0, h.rows)?.iter().map(|c| (offsets[*c as usize + 1] - offsets[*c as usize]) as u64).sum())
        }
        _ => Ok(0),
    }
}

/// The bytes a text chunk kept by symbols says its strings have, 0 for any
/// other chunk: up to eight times what it is stored in.
pub fn symbol_bytes(chunk: &[u8]) -> Result<u64, String> {
    let h = header(chunk)?;
    if h.encoding != Encoding::Symbols {
        return Ok(0);
    }
    let payload = chunk.get(HEADER_LEN + bitmap_len(chunk, h.rows)..).ok_or("chunk payload ends early")?;
    let mut r = Reader { buf: payload, at: 0 };
    let (_, used) = super::symbols::Table::read(payload)?;
    r.take(used)?;
    Ok(r.u32()? as u64)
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
        let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
    let body = &chunk[HEADER_LEN..];
    let rows = h.rows;
    let vlen = bitmap_len(chunk, rows);
    if body.len() != vlen + payload_len {
        return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
    }
    let validity = validity_in(chunk, body, rows)?;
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
                    let runs = r.runs(rows)?;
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
                Encoding::Decimal | Encoding::Symbols => return Err("an integer column as decimals or symbols".into()),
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
                Encoding::Decimal => {
                    let d = r.decimal(w, rows)?;
                    let mut whole = Vec::new();
                    d.ints.range(0, rows, &mut whole)?;
                    let mut out = Vec::with_capacity(rows * w);
                    for x in whole {
                        let x = x as f64 / d.by;
                        if w == 8 { out.extend(x.to_le_bytes()) } else { out.extend((x as f32).to_le_bytes()) }
                    }
                    for (k, i) in d.odd.iter().enumerate() {
                        out[*i as usize * w..][..w].copy_from_slice(&d.cells[k * w..][..w]);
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
                if n as u64 * rows as u64 > u32::MAX as u64 {
                    return Err(TOO_LONG.into());
                }
                let bytes = v.repeat(rows);
                let offsets = (0..=rows).map(|i| (i * n) as u32).collect();
                Data::Var { offsets, bytes }
            }
            Encoding::Plain => {
                let (offsets, bytes) = r.var_values(rows)?;
                Data::Var { offsets, bytes }
            }
            Encoding::Symbols => {
                let (table, used) = super::symbols::Table::read(&r.buf[r.at..])?;
                r.take(used)?;
                let raw = r.u32()? as usize;
                let (at, written) = r.var_layout(rows)?;
                let (offsets, bytes) = table.strings(&at, &r.buf[written], raw)?;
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
                    if bytes.len() > u32::MAX as usize {
                        return Err(TOO_LONG.into());
                    }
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

    /// The chunk of one value is that of as many rows as are asked for, as
    /// if each had been pushed.
    #[test]
    fn one_value_is_spread_over_many_rows() {
        let int = Class::Int { width: 4, signed: true, big_endian: false };
        for (class, cell) in [
            (int, (-7i32).to_le_bytes().to_vec()),
            (Class::Fixed(17), vec![3; 17]),
            (Class::Var, b"text".to_vec()),
            (Class::Var, Vec::new()),
        ] {
            let of = |n: usize| {
                let mut b = ColumnBuilder::new(class, n);
                (0..n).for_each(|_| b.push(Some(&cell)).unwrap());
                encode(class, &b.finish()).unwrap()
            };
            let one = of(1);
            for rows in [1, 63, 64, 65, 122_880] {
                let (made, want) = (spread(&one.bytes, rows as u32).unwrap(), of(rows));
                assert_eq!(made.stats, want.stats, "{class:?} {rows}");
                assert_eq!(decode(&made.bytes).unwrap(), decode(&want.bytes).unwrap(), "{class:?} {rows}");
            }
            assert!(spread(&of(2).bytes, 5).is_err());
        }
        let mut null = ColumnBuilder::new(int, 1);
        null.push(None).unwrap();
        assert!(spread(&encode(int, &null.finish()).unwrap().bytes, 5).is_err());
    }

    #[test]
    fn a_column_of_nulls_is_its_header_and_a_constant() {
        let rows = 122_880;
        for (class, most) in [
            (Class::Int { width: 8, signed: true, big_endian: false }, 16),
            (Class::Fixed(8), 8),
            (Class::Fixed(16), 16),
            (Class::Var, 4),
        ] {
            let cells: Vec<Option<Vec<u8>>> = vec![None; rows];
            assert_eq!(round_trip(class, &cells), Encoding::Const);
            let mut b = ColumnBuilder::new(class, rows);
            for _ in 0..rows {
                b.push(None).unwrap();
            }
            let enc = encode(class, &b.finish()).unwrap();
            assert_eq!(enc.bytes.len(), HEADER_LEN + most, "{class:?}");
            assert_eq!(enc.stats.nulls as usize, rows);
            assert_eq!(header(&enc.bytes).unwrap().nulls, rows);
        }
        // One value among the NULLs keeps its bitmap.
        let c = Class::Var;
        let mut cells: Vec<Option<Vec<u8>>> = vec![None; 1000];
        cells[777] = Some(b"here".to_vec());
        round_trip(c, &cells);
    }

    /// Sets a chunk's checksum right again after its bytes were changed.
    fn sealed(mut chunk: Vec<u8>) -> Vec<u8> {
        let mut h = crc32fast::Hasher::new();
        h.update(&chunk[..20]);
        h.update(&chunk[HEADER_LEN..]);
        chunk[20..24].copy_from_slice(&h.finalize().to_le_bytes());
        chunk
    }

    /// Chunks whose checksum is right and whose content is not: each reader
    /// answers or refuses, and takes no more memory than the rows are worth.
    #[test]
    fn a_made_up_chunk_ends_no_reader() {
        let int = Class::Int { width: 8, signed: true, big_endian: false };
        let mut s = 41u64;
        let int_cell = |v: i64| Some(v.to_le_bytes().to_vec());
        let mut samples: Vec<(Class, Vec<Option<Vec<u8>>>)> = vec![
            (int, (0..500).map(|_| int_cell(7)).collect()),
            (int, (0..500).map(|i| int_cell(1000 + i * 3)).collect()),
            (int, (0..500).map(|i| int_cell(i / 100)).collect()),
            (int, (0..500).map(|i| (i % 5 != 0).then(|| (i % 90i64).to_le_bytes().to_vec())).collect()),
            (Class::Fixed(8), (0..500).map(|i| Some((i as f64 / 100.0).to_le_bytes().to_vec())).collect()),
            (Class::Fixed(8), (0..500).map(|i| Some([1.0f64, 2.5, f64::MAX][i % 3].sqrt().to_le_bytes().to_vec())).collect()),
            (Class::Var, (0..500).map(|i| Some(["AIR", "MAIL", "", "TRUCK"][i % 4].as_bytes().to_vec())).collect()),
            (Class::Var, vec![Some(b"same".to_vec()); 500]),
        ];
        samples.push((Class::Var, (0..500).map(|_| Some(format!("a comment of {} words", rng(&mut s)).into_bytes())).collect()));
        for (class, cells) in samples {
            let mut b = ColumnBuilder::new(class, cells.len());
            cells.iter().for_each(|c| b.push(c.as_deref()).unwrap());
            let good = encode(class, &b.finish()).unwrap().bytes;
            for _ in 0..3000 {
                let mut bad = good.clone();
                for _ in 0..1 + rng(&mut s) % 3 {
                    // (Rows past a group's are refused where a file is read.)
                    let at = match rng(&mut s) as usize % (bad.len() - 6) {
                        at if at < 2 => 2 + at,
                        at if at < 8 => at,
                        at => at + 6,
                    };
                    let at = if (10..12).contains(&at) { 8 } else { at.min(bad.len() - 1) };
                    bad[at] = match rng(&mut s) % 3 {
                        0 => 0xff,
                        1 => 0,
                        _ => rng(&mut s) as u8,
                    };
                }
                let bad = sealed(bad);
                if header(&bad).is_ok_and(|h| h.rows > 122_880) {
                    continue;
                }
                let big = repeated_bytes(&bad);
                _ = text_layout(&bad);
                _ = decode_ints(&bad);
                _ = IntReader::open(&bad);
                _ = FloatReader::open(&bad);
                _ = DictReader::open(&bad, false);
                if big.is_ok_and(|n| n < 1 << 28) {
                    _ = decode(&bad);
                }
            }
        }
    }

    /// Runs of no bits take no bytes, so their count is held to the rows.
    #[test]
    fn a_count_of_runs_is_held_to_the_rows() {
        let int = Class::Int { width: 8, signed: true, big_endian: false };
        let mut b = ColumnBuilder::new(int, 1000);
        (0..1000i64).for_each(|i| b.push(Some(&(i / 100).to_le_bytes())).unwrap());
        let e = encode(int, &b.finish()).unwrap();
        assert_eq!(e.encoding, Encoding::Rle);
        let mut payload = u32::MAX.to_le_bytes().to_vec();
        payload.extend([0u8; 17]);
        payload.push(0);
        let mut bad = e.bytes[..HEADER_LEN].to_vec();
        bad[16..20].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        bad.extend(payload);
        let bad = sealed(bad);
        for e in [decode(&bad).err(), decode_ints(&bad).err(), IntReader::open(&bad).err()] {
            assert!(e.unwrap().contains("more runs"));
        }
    }

    #[test]
    fn what_a_short_chunk_repeats_is_known_before_it_is_read() {
        let of = |cells: &[Option<Vec<u8>>]| {
            let mut b = ColumnBuilder::new(Class::Var, cells.len());
            cells.iter().for_each(|c| b.push(c.as_deref()).unwrap());
            encode(Class::Var, &b.finish()).unwrap()
        };
        let same = of(&vec![Some(vec![b'x'; 100]); 1000]);
        assert_eq!((same.encoding, repeated_bytes(&same.bytes)), (Encoding::Const, Ok(100_000)));
        let few = of(&(0..1000).map(|i| Some(vec![b'a' + (i % 2) as u8; 10 + i % 2])).collect::<Vec<_>>());
        assert_eq!((few.encoding, repeated_bytes(&few.bytes)), (Encoding::Dict, Ok(10_500)));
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
    fn doubles_read_as_they_were_written() {
        let mut seed = 99;
        for width in [8usize, 4] {
            for (kind, want) in [(0, Encoding::Decimal), (1, Encoding::Decimal), (2, Encoding::Plain), (3, Encoding::Dict)] {
                let n = 5000usize;
                let cells: Vec<Option<Vec<u8>>> = (0..n)
                    .map(|i| {
                        let r = rng(&mut seed);
                        let x = match kind {
                            0 => ((r % 400_000) as f64 - 100_000.0) / 100.0,
                            // Some that are no short decimal among them.
                            1 if r % 50 == 0 => [f64::NAN, f64::INFINITY, -0.0, 0.1 + 0.2, 1e300][r as usize / 50 % 5],
                            1 => (r % 90_000) as f64 / 1000.0,
                            2 => f64::from_bits(r >> 2 | 1 << 60).sqrt(),
                            _ => [1.0f64, 2.5, f64::MAX].map(f64::sqrt)[r as usize % 3],
                        };
                        (kind == 2 || i % 11 != 0).then(|| if width == 8 { x.to_le_bytes().to_vec() } else { (x as f32).to_le_bytes().to_vec() })
                    })
                    .collect();
                let class = Class::Fixed(width as u16);
                let got = round_trip(class, &cells);
                // (As floats, the roots are few different values.)
                if (kind, width) != (2, 4) {
                    assert_eq!(got, want, "kind {kind} of {width} bytes");
                }
                let mut b = ColumnBuilder::new(class, n);
                cells.iter().for_each(|c| b.push(c.as_deref()).unwrap());
                let chunk = encode(class, &b.finish()).unwrap().bytes;
                let value = |i: usize| cells[i].as_deref().map(|c| float(c).to_bits());
                let check = |r: &FloatReader<'_>, from: usize, rows: &[u32], got: &[f64]| {
                    for (i, x) in rows.iter().zip(got) {
                        if r.validity().is_none_or(|v| v.is_valid(*i as usize)) {
                            assert_eq!(Some(x.to_bits()), value(from + *i as usize), "kind {kind} row {i} after {from}");
                        }
                    }
                };
                for (from, rows) in [(0, n), (64, n - 64), (2048, 700)] {
                    let r = FloatReader::open(&chunk).unwrap().unwrap().window(from, rows);
                    let mut out = Vec::new();
                    for (start, len) in [(0, rows), (3, 100), (rows - 1, 1), (rows, 0)] {
                        r.range(start, len, &mut out).unwrap();
                        check(&r, from, &(start as u32..(start + len) as u32).collect::<Vec<_>>(), &out);
                        assert_eq!(out.len(), len);
                    }
                    let some: Vec<u32> = (0..rows as u32).filter(|i| i % 7 == 2).collect();
                    r.gather(&some, &mut out).unwrap();
                    check(&r, from, &some, &out);
                    assert!(r.range(rows, 1, &mut out).is_err() && r.gather(&[rows as u32], &mut out).is_err());
                }
            }
        }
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
        let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
    let body = &chunk[HEADER_LEN..];
    let rows = h.rows;
    let vlen = bitmap_len(chunk, rows);
    if body.len() != vlen + payload_len {
        return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
    }
    let validity = validity_in(chunk, body, rows)?;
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
        // Doubles, read by [`FloatReader`].
        Encoding::Decimal | Encoding::Symbols => return Ok(None),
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
            let runs = r.runs(rows)?;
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
    let vlen = bitmap_len(chunk, h.rows);
    let body = &chunk[HEADER_LEN..];
    if body.len() != vlen + payload_len {
        return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
    }
    let validity = validity_in(chunk, body, h.rows)?;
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
                let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
        let body = &chunk[HEADER_LEN..];
        let rows = h.rows;
        let vlen = bitmap_len(chunk, rows);
        if body.len() != vlen + payload_len {
            return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
        }
        let validity = validity_in(chunk, body, rows)?;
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
                let payload_len = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
        let body = &chunk[HEADER_LEN..];
        let rows = h.rows;
        let vlen = bitmap_len(chunk, rows);
        if body.len() != vlen + payload_len {
            return Err(format!("column chunk is {} bytes, header says {}", body.len(), vlen + payload_len));
        }
        let validity = validity_in(chunk, body, rows)?;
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
                let n = r.runs(rows)?;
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
            Encoding::Decimal | Encoding::Symbols => return Ok(None),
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
