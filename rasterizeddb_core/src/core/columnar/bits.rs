//! Bit-packing and validity bitmaps, our own (plan §3.2: no encoding crates).
//!
//! Values are packed least-significant bit first into little-endian `u64`
//! words, `width` bits each, so value `i` starts at bit `i * width`. A packed
//! buffer is always a whole number of words, so the unpacker may read the
//! word after a value's last one without a bounds case.

/// Bits needed to hold `max` (0 for 0).
#[inline]
pub fn width_for(max: u64) -> u8 {
    (64 - max.leading_zeros()) as u8
}

/// Bytes [`pack`] writes for `n` values of `width` bits.
#[inline]
pub fn packed_len(n: usize, width: u8) -> usize {
    (n * width as usize).div_ceil(64) * 8
}

/// Appends `values`, each `width` bits (higher bits must be zero), to `out`.
pub fn pack(values: &[u64], width: u8, out: &mut Vec<u8>) {
    if width == 0 || values.is_empty() {
        return;
    }
    let words = packed_len(values.len(), width) / 8;
    let start = out.len();
    out.resize(start + words * 8, 0);
    let dst = &mut out[start..];
    if width == 64 {
        for (i, v) in values.iter().enumerate() {
            dst[i * 8..i * 8 + 8].copy_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let w = width as usize;
    let mut acc: u64 = 0;
    let mut filled = 0usize; // bits in acc
    let mut word = 0usize;
    for &v in values {
        debug_assert!(v >> w == 0, "value wider than {w} bits");
        acc |= v << filled;
        filled += w;
        if filled >= 64 {
            dst[word * 8..word * 8 + 8].copy_from_slice(&acc.to_le_bytes());
            word += 1;
            filled -= 64;
            acc = if filled == 0 { 0 } else { v >> (w - filled) };
        }
    }
    if filled > 0 {
        dst[word * 8..word * 8 + 8].copy_from_slice(&acc.to_le_bytes());
    }
}

#[inline]
fn word_at(src: &[u8], i: usize) -> u64 {
    match src.get(i * 8..i * 8 + 8) {
        Some(b) => u64::from_le_bytes(b.try_into().unwrap()),
        None => 0,
    }
}

/// Reads `n` values of `width` bits from `src` into `out` (appended).
/// Errs when `src` is shorter than `n` values need.
pub fn unpack(src: &[u8], width: u8, n: usize, out: &mut Vec<u64>) -> Result<(), String> {
    unpack_map(src, width, n, out, |v| v)
}

/// [`unpack`], each value passed through `f` as it is read (a base added,
/// a dictionary looked up) into `out`.
pub fn unpack_map<T>(src: &[u8], width: u8, n: usize, out: &mut Vec<T>, f: impl Fn(u64) -> T) -> Result<(), String> {
    unpack_range(src, width, 0, n, out, f)
}

/// [`unpack_map`] of the values `start..start + n` only (appended).
pub fn unpack_range<T>(src: &[u8], width: u8, start: usize, n: usize, out: &mut Vec<T>, f: impl Fn(u64) -> T) -> Result<(), String> {
    if width > 64 {
        return Err(format!("bit width {width} over 64"));
    }
    let end = start + n;
    if src.len() < packed_len(end, width) {
        return Err(format!("{} packed bytes, {end} values of {width} bits need {}", src.len(), packed_len(end, width)));
    }
    out.reserve(n);
    if width == 0 {
        out.extend((0..n).map(|_| f(0)));
        return Ok(());
    }
    if width == 64 {
        out.extend((start..end).map(|i| f(word_at(src, i))));
        return Ok(());
    }
    let w = width as usize;
    let mask = (1u64 << w) - 1;
    let mut i = start;
    // Up to 56 bits: one unaligned eight-byte load at the value's first
    // byte holds all of it, while eight bytes remain.
    if w <= 56 && src.len() >= 8 {
        let safe = (((src.len() - 8) * 8) / w + 1).min(end);
        while i < safe {
            let bit = i * w;
            let at = bit / 8;
            let v = u64::from_le_bytes(src[at..at + 8].try_into().unwrap()) >> (bit % 8);
            out.push(f(v & mask));
            i += 1;
        }
    }
    for i in i..end {
        out.push(f(unpack_one(src, width, i)));
    }
    Ok(())
}

/// Value `i` of `width` bits; the caller has checked `src` holds it.
#[inline]
pub fn unpack_one(src: &[u8], width: u8, i: usize) -> u64 {
    if width == 0 {
        return 0;
    }
    if width == 64 {
        return word_at(src, i);
    }
    let w = width as usize;
    let bit = i * w;
    let (word, off) = (bit / 64, bit % 64);
    let mut v = word_at(src, word) >> off;
    if off + w > 64 {
        v |= word_at(src, word + 1) << (64 - off);
    }
    v & ((1u64 << w) - 1)
}

/// A validity bitmap: bit `i` set when row `i` holds a value (not NULL).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Validity {
    pub words: Vec<u64>,
    pub rows: usize,
}

impl Validity {
    pub fn all_valid(rows: usize) -> Self {
        let mut words = vec![u64::MAX; rows.div_ceil(64)];
        if rows % 64 != 0
            && let Some(last) = words.last_mut()
        {
            *last = (1u64 << (rows % 64)) - 1;
        }
        Validity { words, rows }
    }

    pub fn from_bools(valid: impl Iterator<Item = bool>) -> Self {
        let mut words = Vec::new();
        let mut rows = 0usize;
        for v in valid {
            if rows % 64 == 0 {
                words.push(0);
            }
            if v {
                *words.last_mut().unwrap() |= 1u64 << (rows % 64);
            }
            rows += 1;
        }
        Validity { words, rows }
    }

    #[inline]
    pub fn is_valid(&self, i: usize) -> bool {
        self.words[i / 64] >> (i % 64) & 1 == 1
    }

    /// Rows `from..from + rows` (`from` a multiple of 64).
    pub fn window(&self, from: usize, rows: usize) -> Validity {
        debug_assert!(from % 64 == 0 && from + rows <= self.rows);
        let mut words = self.words[from / 64..(from + rows).div_ceil(64)].to_vec();
        if rows % 64 != 0
            && let Some(last) = words.last_mut()
        {
            *last &= (1u64 << (rows % 64)) - 1;
        }
        Validity { words, rows }
    }

    pub fn null_count(&self) -> usize {
        self.rows - self.words.iter().map(|w| w.count_ones() as usize).sum::<usize>()
    }

    pub fn to_bytes(&self, out: &mut Vec<u8>) {
        for w in &self.words {
            out.extend_from_slice(&w.to_le_bytes());
        }
    }

    pub fn from_bytes(src: &[u8], rows: usize) -> Result<Self, String> {
        let n = rows.div_ceil(64);
        if src.len() < n * 8 {
            return Err(format!("validity: {} bytes for {rows} rows", src.len()));
        }
        Ok(Validity { words: (0..n).map(|i| word_at(src, i)).collect(), rows })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_every_width() {
        let mut seed = 0x9e3779b97f4a7c15u64;
        for width in 0..=64u8 {
            for n in [0usize, 1, 2, 63, 64, 65, 130, 1000] {
                let mask = if width == 64 { u64::MAX } else { (1u64 << width) - 1 };
                let vals: Vec<u64> = (0..n)
                    .map(|_| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        seed & mask
                    })
                    .collect();
                let mut buf = Vec::new();
                pack(&vals, width, &mut buf);
                assert_eq!(buf.len(), packed_len(n, width));
                let mut back = Vec::new();
                unpack(&buf, width, n, &mut back).unwrap();
                assert_eq!(back, vals, "width {width} n {n}");
            }
        }
    }

    #[test]
    fn validity() {
        let v = Validity::from_bools((0..130).map(|i| i % 3 != 0));
        assert_eq!(v.null_count(), 44);
        let mut b = Vec::new();
        v.to_bytes(&mut b);
        assert_eq!(Validity::from_bytes(&b, 130).unwrap(), v);
        assert_eq!(Validity::all_valid(130).null_count(), 0);
    }
}
