//! Text stored by a table of symbols: up to 255 byte sequences of one to
//! eight bytes that the chunk's strings are made of most. A string is
//! written as one byte per symbol, and a byte no symbol begins as
//! [`ESCAPE`] and itself. Every string is written apart from the others, so
//! one can be read without those before it.
//!
//! The table is found from a sample of the chunk ([`Table::train`]): the
//! sample is written with the table so far, what was written and what
//! followed what are counted, and the symbols and pairs that saved most
//! become the next table.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};

/// The byte before one that stands for itself.
pub const ESCAPE: u8 = 255;
/// The most symbols a table holds.
pub const MOST: usize = 255;
/// Bytes of a chunk that the table is found from.
const SAMPLE: usize = 24 << 10;
const ROUNDS: usize = 5;

/// 0: not read yet; 1: on; 2: off.
static ON: AtomicU8 = AtomicU8::new(0);

/// Whether new text chunks may be written by symbols
/// (`analytics.compress_text`, `RDB_COLUMNAR_COMPRESS_TEXT=0` at start).
/// Chunks written so are read either way.
pub fn enabled() -> bool {
    match ON.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = !std::env::var("RDB_COLUMNAR_COMPRESS_TEXT").is_ok_and(|v| matches!(v.trim(), "0" | "off" | "false"));
            ON.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
    }
}

pub fn set_enabled(on: bool) {
    ON.store(if on { 1 } else { 2 }, Ordering::Relaxed);
}

const MASKS: [u64; 9] = [
    0,
    0xff,
    0xffff,
    0xff_ffff,
    0xffff_ffff,
    0xff_ffff_ffff,
    0xffff_ffff_ffff,
    0xff_ffff_ffff_ffff,
    u64::MAX,
];

/// The first eight bytes of `s` as a little-endian word, zeros past its end.
#[inline(always)]
fn word(s: &[u8]) -> u64 {
    if s.len() >= 8 {
        u64::from_le_bytes(s[..8].try_into().unwrap())
    } else {
        let mut b = [0u8; 8];
        b[..s.len()].copy_from_slice(s);
        u64::from_le_bytes(b)
    }
}

/// A symbol: its bytes in a little-endian word, and how many.
type Symbol = (u64, u8);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Table {
    symbols: Vec<Symbol>,
}

/// A table as strings are written with it: the symbols that begin with each
/// byte, the longest first.
struct Writer {
    /// `order[first[b]..first[b + 1]]`: the codes of the symbols that begin
    /// with `b`.
    first: [u16; 257],
    order: Vec<(u64, u64, u8, u8)>,
}

impl Writer {
    fn of(table: &Table) -> Writer {
        let mut by: Vec<(u8, u8, u64, u8)> =
            table.symbols.iter().enumerate().map(|(code, &(v, l))| (v as u8, 8 - l, v, code as u8)).collect();
        by.sort_unstable();
        let mut first = [0u16; 257];
        for &(b, ..) in &by {
            first[b as usize + 1] += 1;
        }
        for b in 0..256 {
            first[b + 1] += first[b];
        }
        let order = by.into_iter().map(|(_, short, v, code)| (v, MASKS[(8 - short) as usize], 8 - short, code)).collect();
        Writer { first, order }
    }

    /// The symbol `s` begins with: its code and length.
    #[inline(always)]
    fn longest(&self, s: &[u8]) -> Option<(u8, usize)> {
        let w = word(s);
        let b = s[0] as usize;
        for &(v, mask, len, code) in &self.order[self.first[b] as usize..self.first[b + 1] as usize] {
            if w & mask == v && len as usize <= s.len() {
                return Some((code, len as usize));
            }
        }
        None
    }

    fn write(&self, mut s: &[u8], out: &mut Vec<u8>) {
        while !s.is_empty() {
            match self.longest(s) {
                Some((code, len)) => {
                    out.push(code);
                    s = &s[len..];
                }
                None => {
                    out.push(ESCAPE);
                    out.push(s[0]);
                    s = &s[1..];
                }
            }
        }
    }
}

impl Table {
    /// The table for the strings `offsets` cuts `bytes` into.
    pub fn train(offsets: &[u32], bytes: &[u8]) -> Table {
        let rows = offsets.len().saturating_sub(1);
        // Strings from all over the chunk, up to the sample's size.
        let mean = (bytes.len() / rows.max(1)).max(1);
        let step = (rows / (SAMPLE / mean).max(1)).max(1);
        let sample: Vec<&[u8]> = (0..rows)
            .step_by(step)
            .map(|i| &bytes[offsets[i] as usize..offsets[i + 1] as usize])
            .filter(|s| !s.is_empty())
            .collect();
        let mut table = Table::default();
        // What was written: a symbol's code, or 256 and a byte.
        let mut seen: Vec<u16> = Vec::new();
        for _ in 0..ROUNDS {
            let writer = Writer::of(&table);
            let mut ones = [0u32; 512];
            let mut pairs: HashMap<(u16, u16), u32> = HashMap::new();
            for mut s in sample.iter().copied() {
                seen.clear();
                while !s.is_empty() {
                    match writer.longest(s) {
                        Some((code, len)) => {
                            seen.push(code as u16);
                            s = &s[len..];
                        }
                        None => {
                            seen.push(256 + s[0] as u16);
                            s = &s[1..];
                        }
                    }
                }
                for &a in &seen {
                    ones[a as usize] += 1;
                }
                for w in seen.windows(2) {
                    *pairs.entry((w[0], w[1])).or_default() += 1;
                }
            }
            let symbol = |a: u16| -> Symbol { if a < 256 { table.symbols[a as usize] } else { ((a - 256) as u64, 1) } };
            let mut gains: HashMap<Symbol, u64> = HashMap::new();
            for (a, &n) in ones.iter().enumerate() {
                if n > 0 {
                    let s = symbol(a as u16);
                    *gains.entry(s).or_default() += n as u64 * s.1 as u64;
                }
            }
            for (&(a, b), &n) in &pairs {
                let ((av, al), (bv, bl)) = (symbol(a), symbol(b));
                if al == 8 {
                    continue;
                }
                let len = (al + bl).min(8);
                let v = (av | bv << (8 * al)) & MASKS[len as usize];
                *gains.entry((v, len)).or_default() += n as u64 * len as u64;
            }
            let mut best: Vec<(u64, Symbol)> = gains.into_iter().map(|(s, g)| (g, s)).collect();
            best.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(b.1.1.cmp(&a.1.1)).then(a.1.0.cmp(&b.1.0)));
            best.truncate(MOST);
            table.symbols = best.into_iter().map(|(_, s)| s).collect();
        }
        table
    }

    /// The table as a chunk holds it: how many symbols, their lengths,
    /// their bytes.
    pub fn put(&self, out: &mut Vec<u8>) {
        out.push(self.symbols.len() as u8);
        out.extend(self.symbols.iter().map(|s| s.1));
        for &(v, l) in &self.symbols {
            out.extend_from_slice(&v.to_le_bytes()[..l as usize]);
        }
    }

    /// The table at the start of `buf`, and the bytes it took.
    pub fn read(buf: &[u8]) -> Result<(Table, usize), String> {
        let early = || "symbol table ends early".to_string();
        let n = *buf.first().ok_or_else(early)? as usize;
        if n > MOST {
            return Err("symbol table too large".into());
        }
        let lens = buf.get(1..1 + n).ok_or_else(early)?;
        let mut at = 1 + n;
        let mut symbols = Vec::with_capacity(n);
        for &l in lens {
            if !(1..=8).contains(&l) {
                return Err(format!("symbol of {l} bytes"));
            }
            symbols.push((word(buf.get(at..at + l as usize).ok_or_else(early)?), l));
            at += l as usize;
        }
        Ok((Table { symbols }, at))
    }

    /// The strings `offsets` cuts `bytes` into, written with the table:
    /// where each begins in the bytes written, and those.
    pub fn write(&self, offsets: &[u32], bytes: &[u8]) -> (Vec<u32>, Vec<u8>) {
        let writer = Writer::of(self);
        let mut out = Vec::with_capacity(bytes.len() / 2 + 16);
        let mut at = Vec::with_capacity(offsets.len());
        at.push(0u32);
        for w in offsets.windows(2) {
            writer.write(&bytes[w[0] as usize..w[1] as usize], &mut out);
            at.push(out.len() as u32);
        }
        (at, out)
    }

    /// The strings that `offsets` cuts `written` into, as they were:
    /// `raw` bytes in all. Their offsets and bytes.
    pub fn strings(&self, offsets: &[u32], written: &[u8], raw: usize) -> Result<(Vec<u32>, Vec<u8>), String> {
        if raw > written.len().saturating_mul(8) || raw > u32::MAX as usize {
            return Err("symbol text longer than its symbols can be".into());
        }
        let mut vals = [0u64; 256];
        let mut lens = [0u8; 256];
        for (i, &(v, l)) in self.symbols.iter().enumerate() {
            vals[i] = v;
            lens[i] = l;
        }
        let cap = raw + 8;
        let mut out: Vec<u8> = Vec::with_capacity(cap);
        let base = out.as_mut_ptr();
        let mut pos = 0usize;
        let mut at = Vec::with_capacity(offsets.len());
        at.push(0u32);
        // A code no symbol has: its length is 0.
        let mut unknown = false;
        for w in offsets.windows(2) {
            let src = written.get(w[0] as usize..w[1] as usize).ok_or("symbol text offsets")?;
            let mut i = 0;
            if pos + src.len() * 8 + 8 <= cap {
                // SAFETY: each of the string's bytes writes at most eight
                // bytes and moves on at most eight, and that many fit
                // after `pos` with eight to spare.
                unsafe {
                    while i < src.len() {
                        let c = *src.get_unchecked(i);
                        if c != ESCAPE {
                            let l = *lens.get_unchecked(c as usize);
                            base.add(pos).cast::<u64>().write_unaligned(vals.get_unchecked(c as usize).to_le());
                            unknown |= l == 0;
                            pos += l as usize;
                            i += 1;
                        } else {
                            if i + 1 >= src.len() {
                                return Err("symbol text ends in its escape".into());
                            }
                            *base.add(pos) = *src.get_unchecked(i + 1);
                            pos += 1;
                            i += 2;
                        }
                    }
                }
            } else {
                // Near the end: each write is checked.
                while i < src.len() {
                    let c = src[i];
                    let (bytes, l, step) = if c != ESCAPE {
                        (vals[c as usize].to_le_bytes(), lens[c as usize] as usize, 1)
                    } else {
                        let b = *src.get(i + 1).ok_or("symbol text ends in its escape")?;
                        ([b, 0, 0, 0, 0, 0, 0, 0], 1, 2)
                    };
                    unknown |= l == 0;
                    if pos + l > raw {
                        return Err("symbol text longer than the chunk says".into());
                    }
                    // SAFETY: `pos + l <= raw`, within the capacity.
                    unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), base.add(pos), l) };
                    pos += l;
                    i += step;
                }
            }
            at.push(pos as u32);
        }
        if unknown {
            return Err("symbol text has a code its table does not".into());
        }
        if pos != raw {
            return Err("symbol text is not as long as the chunk says".into());
        }
        // SAFETY: `pos` bytes were written, within the capacity.
        unsafe { out.set_len(pos) };
        Ok((at, out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(strings: &[&[u8]]) -> (Vec<u32>, Vec<u8>) {
        let mut offsets = vec![0u32];
        let mut bytes = Vec::new();
        for s in strings {
            bytes.extend_from_slice(s);
            offsets.push(bytes.len() as u32);
        }
        (offsets, bytes)
    }

    fn back(strings: &[&[u8]]) -> usize {
        let (offsets, bytes) = cut(strings);
        let table = Table::train(&offsets, &bytes);
        let mut head = Vec::new();
        table.put(&mut head);
        let (read, used) = Table::read(&head).unwrap();
        assert_eq!(used, head.len());
        assert_eq!(read, table);
        let (at, written) = table.write(&offsets, &bytes);
        let (o, b) = read.strings(&at, &written, bytes.len()).unwrap();
        assert_eq!(o, offsets);
        assert_eq!(b, bytes);
        // A wrong length is refused, either way.
        assert!(read.strings(&at, &written, bytes.len() + 1).is_err());
        if !bytes.is_empty() {
            assert!(read.strings(&at, &written, bytes.len() - 1).is_err());
        }
        head.len() + written.len()
    }

    #[test]
    fn strings_come_back() {
        assert_eq!(back(&[]), 1);
        back(&[b""]);
        back(&[b"", b"a", b"", b"\xff\xff\xff", b"\0\0\0\0\0\0\0\0\0", b"\0"]);
        let all: Vec<u8> = (0..=255u8).collect();
        back(&[&all, &all[100..], b"", &all[..9]]);
        let words = ["carefully ", "final ", "deposits ", "sleep ", "quickly ", "above the ", "furiously ", "ironic "];
        let made: Vec<Vec<u8>> = (0..5000usize)
            .map(|i| {
                let mut s = Vec::new();
                let mut x = i.wrapping_mul(2654435761);
                for _ in 0..(i % 7) {
                    s.extend_from_slice(words[x % 8].as_bytes());
                    x = x / 8 + i;
                }
                s
            })
            .collect();
        let refs: Vec<&[u8]> = made.iter().map(|s| s.as_slice()).collect();
        let raw: usize = made.iter().map(|s| s.len()).sum();
        let size = back(&refs);
        assert!(size * 3 < raw, "{size} of {raw}");
    }

    #[test]
    fn damage_is_refused() {
        let (offsets, bytes) = cut(&[b"hello hello hello", b"hello world"]);
        let table = Table::train(&offsets, &bytes);
        let (at, mut written) = table.write(&offsets, &bytes);
        let n = written.len();
        written[n - 1] = ESCAPE;
        assert!(table.strings(&at, &written, bytes.len()).is_err());
        written[n - 1] = 254;
        assert!(table.strings(&at, &written, bytes.len()).is_err());
        assert!(Table::read(&[2, 1, 9, b'a']).is_err());
        assert!(Table::read(&[2, 1, 2, b'a']).is_err());
    }
}
