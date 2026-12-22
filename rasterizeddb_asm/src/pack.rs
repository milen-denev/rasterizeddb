//! Bit-packed integers: read, compared and gathered without a value at a
//! time.
//!
//! Values of `width` bits lie end to end, least significant bit first, so
//! value `i` starts at bit `i * width` and every eighth one at a whole byte:
//! eight values are `width` bytes, and where each starts in those bytes is
//! the same for every eight. One load, one shuffle that brings each value
//! to a lane of its own, one shift per lane and one mask read them all.
//!
//! [`compare`] answers a filter on the packed values themselves, writing a
//! bit a row: nothing is unpacked to memory first.

use crate::select::Cmp;
use crate::{Level, Simd};

/// Bytes that `n` values of `width` bits take, rounded up to whole bytes.
#[inline]
pub const fn bytes_for(n: usize, width: u32) -> usize {
    (n * width as usize).div_ceil(8)
}

#[inline(always)]
const fn low_bits(width: u32) -> u64 {
    if width >= 64 { u64::MAX } else { (1u64 << width) - 1 }
}

/// Value `i`; bits past the end of `src` read as zero.
#[inline]
pub fn one(src: &[u8], width: u32, i: usize) -> u64 {
    if width == 0 {
        return 0;
    }
    let bit = i * width as usize;
    let (at, shift) = (bit / 8, (bit % 8) as u32);
    let word = |at: usize| match src.get(at..at + 8) {
        Some(b) => u64::from_le_bytes(b.try_into().expect("eight bytes")),
        None => {
            let mut b = [0u8; 8];
            if let Some(rest) = src.get(at..) {
                b[..rest.len()].copy_from_slice(rest);
            }
            u64::from_le_bytes(b)
        }
    };
    let mut v = word(at) >> shift;
    if shift + width > 64 {
        v |= word(at + 8) << (64 - shift);
    }
    v & low_bits(width)
}

fn check(src: &[u8], width: u32, rows: usize) {
    assert!(width <= 64, "at most 64 bits a value");
    assert!(src.len() >= bytes_for(rows, width), "every value inside the packed bytes");
}

/// Values `start..start + out.len()`, `base` added to each (wrapping).
///
/// # Panics
/// When they are not all inside `src`, or `width` is over 64.
pub fn unpack_i64(simd: Simd, src: &[u8], width: u32, start: usize, base: i64, out: &mut [i64]) {
    check(src, width, start + out.len());
    if width == 0 {
        return out.fill(base);
    }
    let plain = |from: usize, out: &mut [i64]| {
        for (k, o) in out.iter_mut().enumerate() {
            *o = base.wrapping_add(one(src, width, from + k) as i64);
        }
    };
    let head = start.next_multiple_of(8).min(start + out.len()) - start;
    plain(start, &mut out[..head]);
    let mut done = head;
    #[cfg(target_arch = "x86_64")]
    {
        let blocks = whole_blocks(src.len(), width, (start + head) / 8, (out.len() - head) / 8);
        let from = (start + head) / 8 * width as usize;
        // SAFETY: a `Simd` of a level says the processor has it; every block
        // has 64 readable bytes from its first one and room for its eight.
        unsafe {
            let (p, o) = (src.as_ptr().add(from), out.as_mut_ptr().add(head));
            match simd.level() {
                Level::Avx512 if width <= 49 => x86::unpack_i64_avx512(p, width, base, blocks, o),
                Level::Avx512 | Level::Avx2 if width <= 56 => x86::unpack_i64_avx2(p, width, base, blocks, o),
                _ => return plain(start + head, &mut out[head..]),
            }
        }
        done += blocks * 8;
    }
    let _ = simd;
    plain(start + done, &mut out[done..]);
}

/// Values `start..start + out.len()` of at most 32 bits (dictionary codes).
///
/// # Panics
/// When they are not all inside `src`, or `width` is over 32.
pub fn unpack_u32(simd: Simd, src: &[u8], width: u32, start: usize, out: &mut [u32]) {
    assert!(width <= 32, "at most 32 bits a value");
    check(src, width, start + out.len());
    if width == 0 {
        return out.fill(0);
    }
    let plain = |from: usize, out: &mut [u32]| {
        for (k, o) in out.iter_mut().enumerate() {
            *o = one(src, width, from + k) as u32;
        }
    };
    let head = start.next_multiple_of(8).min(start + out.len()) - start;
    plain(start, &mut out[..head]);
    let mut done = head;
    #[cfg(target_arch = "x86_64")]
    {
        let blocks = whole_blocks(src.len(), width, (start + head) / 8, (out.len() - head) / 8);
        let from = (start + head) / 8 * width as usize;
        // SAFETY: as in `unpack_i64`; the AVX-512 form takes two blocks at a
        // time and the odd one is left to the loop below.
        unsafe {
            let (p, o) = (src.as_ptr().add(from), out.as_mut_ptr().add(head));
            match simd.level() {
                Level::Avx512 if width <= 17 => {
                    x86::unpack_u32_avx512(p, width, blocks / 2, o);
                    done += blocks / 2 * 16;
                }
                Level::Avx512 | Level::Avx2 if width <= 25 => {
                    x86::unpack_u32_avx2(p, width, blocks, o);
                    done += blocks * 8;
                }
                _ => {}
            }
        }
    }
    let _ = simd;
    plain(start + done, &mut out[done..]);
}

/// Of `most` blocks of eight values from block `first`, those with 64
/// readable bytes from their first byte.
#[cfg(target_arch = "x86_64")]
fn whole_blocks(len: usize, width: u32, first: usize, most: usize) -> usize {
    let w = width as usize;
    if len < 64 {
        return 0;
    }
    ((len - 64) / w + 1).saturating_sub(first).min(most)
}

/// Bit `i` of `out` set when value `i` of `rows` compares so with `k`; the
/// bits past the last row are zero. Values and `k` are unsigned: a filter
/// on `base + value` brings its constant here by taking `base` off.
///
/// # Panics
/// When the values are not all inside `src`, `width` is over 64, or `out`
/// has no word for every 64 rows.
pub fn compare(simd: Simd, src: &[u8], width: u32, rows: usize, op: Cmp, k: u64, out: &mut [u64]) {
    check(src, width, rows);
    let words = rows.div_ceil(64);
    assert!(out.len() >= words, "a word for every 64 rows");
    out[..words].fill(0);
    if k > low_bits(width) || width == 0 {
        // Every value is below `k` (or is zero).
        if op.holds(0u64.cmp(&k)) {
            fill_ones(&mut out[..words], rows);
        }
        return;
    }
    let mut done = 0usize;
    #[cfg(target_arch = "x86_64")]
    {
        // Whole words, the last 64-byte load of each inside `src`.
        let blocks = whole_blocks(src.len(), width, 0, rows / 8) / 8;
        // SAFETY: a `Simd` of a level says the processor has it; `blocks`
        // words of values are loaded inside `src` and written to `out`.
        unsafe {
            let (p, o) = (src.as_ptr(), out.as_mut_ptr());
            let ran = match simd.level() {
                Level::Avx512 if width <= 17 => {
                    x86::compare_u32_avx512(p, width, blocks, op, k as u32, o);
                    true
                }
                // Eight lanes a load either way up to 25 bits, and the
                // narrower compare is the cheaper one.
                Level::Avx512 if (26..=49).contains(&width) => {
                    x86::compare_u64_avx512(p, width, blocks, op, k, o);
                    true
                }
                Level::Avx512 | Level::Avx2 if width <= 25 => {
                    x86::compare_u32_avx2(p, width, blocks, op, k as u32, o);
                    true
                }
                Level::Avx512 | Level::Avx2 if width <= 56 => {
                    x86::compare_u64_avx2(p, width, blocks, op, k, o);
                    true
                }
                _ => false,
            };
            if ran {
                done = blocks * 64;
            }
        }
    }
    let _ = simd;
    for i in done..rows {
        out[i >> 6] |= (op.holds(one(src, width, i).cmp(&k)) as u64) << (i & 63);
    }
}

/// The first `rows` bits of `out` set, the rest of its last word clear.
pub fn fill_ones(out: &mut [u64], rows: usize) {
    out.fill(u64::MAX);
    if rows % 64 != 0
        && let Some(last) = out.last_mut()
    {
        *last = (1u64 << (rows % 64)) - 1;
    }
}

/// `base` plus value `rows[i]`, for each of them, into `out`.
///
/// # Panics
/// When a row is at or past `count`, the values are not all inside `src`,
/// or the lengths differ.
pub fn gather_i64(simd: Simd, src: &[u8], width: u32, count: usize, base: i64, rows: &[u32], out: &mut [i64]) {
    check(src, width, count);
    assert_eq!(rows.len(), out.len(), "a place for every row");
    assert!(rows.iter().fold(0, |m, r| m.max(*r)) < count as u32 || rows.is_empty(), "every row inside the column");
    let mut done = 0usize;
    #[cfg(target_arch = "x86_64")]
    if (1..=56).contains(&width) && src.len() >= 8 {
        // Rows whose eight bytes are all inside `src`.
        let safe = (src.len() - 8) * 8 / width as usize;
        if count <= safe + 1 || rows.iter().all(|r| *r as usize <= safe) {
            // SAFETY: a `Simd` of a level says the processor has it; every
            // row's eight bytes are inside `src`, and each step has its
            // lanes' rows and places.
            unsafe {
                match simd.level() {
                    Level::Avx512 => {
                        done = rows.len() / 8 * 8;
                        x86::gather_i64_avx512(src.as_ptr(), width, base, &rows[..done], out.as_mut_ptr());
                    }
                    Level::Avx2 => {
                        done = rows.len() / 4 * 4;
                        x86::gather_i64_avx2(src.as_ptr(), width, base, &rows[..done], out.as_mut_ptr());
                    }
                    Level::Scalar => {}
                }
            }
        }
    }
    let _ = simd;
    for (o, r) in out[done..].iter_mut().zip(&rows[done..]) {
        *o = base.wrapping_add(one(src, width, *r as usize) as i64);
    }
}

/// Each value replaced by the running total up to it, from `first`
/// (wrapping): a delta-coded column's steps made its values.
pub fn running_sum_i64(simd: Simd, first: i64, values: &mut [i64]) {
    #[cfg(target_arch = "x86_64")]
    if simd.level() == Level::Avx512 {
        // SAFETY: a `Simd` of this level says the processor has AVX-512.
        return unsafe { x86::running_sum_avx512(first, values) };
    }
    let _ = simd;
    running_sum_scalar(first, values);
}

fn running_sum_scalar(first: i64, values: &mut [i64]) {
    let mut at = first;
    for v in values {
        at = at.wrapping_add(*v);
        *v = at;
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::low_bits;
    use crate::select::Cmp;
    use std::arch::x86_64::*;

    /// For eight values of up to 49 bits in `width` bytes: the four 16-bit
    /// words each lane takes, and the shift that brings its value down.
    #[target_feature(enable = "avx512f,avx512bw")]
    fn lanes_u64(width: u32) -> (__m512i, __m512i) {
        let (mut words, mut shift) = ([0u16; 32], [0u64; 8]);
        for j in 0..8 {
            let bit = j * width as usize;
            for k in 0..4 {
                words[j * 4 + k] = (bit / 16 + k) as u16;
            }
            shift[j] = (bit % 16) as u64;
        }
        // SAFETY: both arrays are 64 bytes; the loads are unaligned.
        unsafe { (_mm512_loadu_si512(words.as_ptr() as *const _), _mm512_loadu_si512(shift.as_ptr() as *const _)) }
    }

    /// [`lanes_u64`] for sixteen values of up to 17 bits in `2 * width`
    /// bytes, two words a lane.
    #[target_feature(enable = "avx512f,avx512bw")]
    fn lanes_u32(width: u32) -> (__m512i, __m512i) {
        let (mut words, mut shift) = ([0u16; 32], [0u32; 16]);
        for j in 0..16 {
            let bit = j * width as usize;
            for k in 0..2 {
                words[j * 2 + k] = (bit / 16 + k) as u16;
            }
            shift[j] = (bit % 16) as u32;
        }
        // SAFETY: both arrays are 64 bytes; the loads are unaligned.
        unsafe { (_mm512_loadu_si512(words.as_ptr() as *const _), _mm512_loadu_si512(shift.as_ptr() as *const _)) }
    }

    /// # Safety
    /// 64 readable bytes at `p + i * width` for `i < blocks`, and
    /// `blocks * 8` writable values at `out`; `width` 1 to 49.
    #[target_feature(enable = "avx512f,avx512bw")]
    pub unsafe fn unpack_i64_avx512(p: *const u8, width: u32, base: i64, blocks: usize, out: *mut i64) {
        let (words, shift) = lanes_u64(width);
        let mask = _mm512_set1_epi64(low_bits(width) as i64);
        let base = _mm512_set1_epi64(base);
        for i in 0..blocks {
            // SAFETY: the caller's bytes and places, one block at a time.
            unsafe {
                let v = _mm512_permutexvar_epi16(words, _mm512_loadu_si512(p.add(i * width as usize) as *const _));
                let v = _mm512_and_si512(_mm512_srlv_epi64(v, shift), mask);
                _mm512_storeu_si512(out.add(i * 8) as *mut _, _mm512_add_epi64(v, base));
            }
        }
    }

    /// # Safety
    /// 64 readable bytes at `p + i * 2 * width` for `i < pairs`, and
    /// `pairs * 16` writable values at `out`; `width` 1 to 17.
    #[target_feature(enable = "avx512f,avx512bw")]
    pub unsafe fn unpack_u32_avx512(p: *const u8, width: u32, pairs: usize, out: *mut u32) {
        let (words, shift) = lanes_u32(width);
        let mask = _mm512_set1_epi32(low_bits(width) as i32);
        for i in 0..pairs {
            // SAFETY: the caller's bytes and places, two blocks at a time.
            unsafe {
                let v = _mm512_permutexvar_epi16(words, _mm512_loadu_si512(p.add(i * 2 * width as usize) as *const _));
                _mm512_storeu_si512(out.add(i * 16) as *mut _, _mm512_and_si512(_mm512_srlv_epi32(v, shift), mask));
            }
        }
    }

    /// How AVX2 reads eight values of up to 56 bits: two to a 16-byte load.
    struct Halves {
        /// Byte each pair's load starts at.
        at: [usize; 4],
        shuffle: [__m256i; 2],
        shift: [__m256i; 2],
        mask: __m256i,
    }

    #[target_feature(enable = "avx2")]
    fn halves_u64(width: u32) -> Halves {
        let w = width as usize;
        let (mut at, mut shuffle, mut shift) = ([0usize; 4], [[0u8; 32]; 2], [[0u64; 4]; 2]);
        for j in 0..8 {
            let pair = j / 2;
            let byte = j * w / 8;
            if j % 2 == 0 {
                at[pair] = byte;
            }
            for k in 0..8 {
                shuffle[j / 4][(j % 4) * 8 + k] = (byte - at[pair] + k) as u8;
            }
            shift[j / 4][j % 4] = (j * w % 8) as u64;
        }
        // SAFETY: every array is 32 bytes; the loads are unaligned.
        let load = |p: *const u8| unsafe { _mm256_loadu_si256(p as *const __m256i) };
        Halves {
            at,
            shuffle: [load(shuffle[0].as_ptr()), load(shuffle[1].as_ptr())],
            shift: [load(shift[0].as_ptr() as *const u8), load(shift[1].as_ptr() as *const u8)],
            mask: _mm256_set1_epi64x(low_bits(width) as i64),
        }
    }

    /// Values `4 * half..` of the eight at `p`, a 64-bit lane each.
    ///
    /// # Safety
    /// 64 readable bytes at `p`.
    #[inline]
    #[target_feature(enable = "avx2")]
    unsafe fn four_u64(p: *const u8, h: &Halves, half: usize) -> __m256i {
        // SAFETY: a pair starts at most 42 bytes in and is loaded as 16.
        let v = unsafe {
            _mm256_loadu2_m128i(p.add(h.at[half * 2 + 1]) as *const __m128i, p.add(h.at[half * 2]) as *const __m128i)
        };
        _mm256_and_si256(_mm256_srlv_epi64(_mm256_shuffle_epi8(v, h.shuffle[half]), h.shift[half]), h.mask)
    }

    /// # Safety
    /// As [`unpack_i64_avx512`], with `width` 1 to 56.
    #[target_feature(enable = "avx2")]
    pub unsafe fn unpack_i64_avx2(p: *const u8, width: u32, base: i64, blocks: usize, out: *mut i64) {
        let h = halves_u64(width);
        let base = _mm256_set1_epi64x(base);
        for i in 0..blocks {
            for half in 0..2 {
                // SAFETY: the caller's bytes and places, one block at a time.
                unsafe {
                    let v = four_u64(p.add(i * width as usize), &h, half);
                    _mm256_storeu_si256(out.add(i * 8 + half * 4) as *mut __m256i, _mm256_add_epi64(v, base));
                }
            }
        }
    }

    /// Where the second four of eight values start, the shuffle and the
    /// shifts that bring eight values of up to 25 bits to 32-bit lanes.
    #[target_feature(enable = "avx2")]
    fn eighths_u32(width: u32) -> (usize, __m256i, __m256i, __m256i) {
        let w = width as usize;
        let second = 4 * w / 8;
        let (mut shuffle, mut shift) = ([0u8; 32], [0u32; 8]);
        for j in 0..8 {
            let byte = j * w / 8 - if j >= 4 { second } else { 0 };
            for k in 0..4 {
                shuffle[j * 4 + k] = (byte + k) as u8;
            }
            shift[j] = (j * w % 8) as u32;
        }
        // SAFETY: both arrays are 32 bytes; the loads are unaligned.
        unsafe {
            (
                second,
                _mm256_loadu_si256(shuffle.as_ptr() as *const __m256i),
                _mm256_loadu_si256(shift.as_ptr() as *const __m256i),
                _mm256_set1_epi32(low_bits(width) as i32),
            )
        }
    }

    /// # Safety
    /// 64 readable bytes at `p`.
    #[inline]
    #[target_feature(enable = "avx2")]
    unsafe fn eight_u32(p: *const u8, (second, shuffle, shift, mask): (usize, __m256i, __m256i, __m256i)) -> __m256i {
        // SAFETY: the second load starts at most 12 bytes in.
        let v = unsafe { _mm256_loadu2_m128i(p.add(second) as *const __m128i, p as *const __m128i) };
        _mm256_and_si256(_mm256_srlv_epi32(_mm256_shuffle_epi8(v, shuffle), shift), mask)
    }

    /// # Safety
    /// 64 readable bytes at `p + i * width` for `i < blocks`, and
    /// `blocks * 8` writable values at `out`; `width` 1 to 25.
    #[target_feature(enable = "avx2")]
    pub unsafe fn unpack_u32_avx2(p: *const u8, width: u32, blocks: usize, out: *mut u32) {
        let e = eighths_u32(width);
        for i in 0..blocks {
            // SAFETY: the caller's bytes and places, one block at a time.
            unsafe { _mm256_storeu_si256(out.add(i * 8) as *mut __m256i, eight_u32(p.add(i * width as usize), e)) };
        }
    }

    macro_rules! by_op {
        ($op:expr, $f:ident($($arg:expr),*)) => {
            match $op {
                Cmp::Eq => $f::<_MM_CMPINT_EQ>($($arg),*),
                Cmp::Ne => $f::<_MM_CMPINT_NE>($($arg),*),
                Cmp::Lt => $f::<_MM_CMPINT_LT>($($arg),*),
                Cmp::Le => $f::<_MM_CMPINT_LE>($($arg),*),
                Cmp::Gt => $f::<_MM_CMPINT_NLE>($($arg),*),
                Cmp::Ge => $f::<_MM_CMPINT_NLT>($($arg),*),
            }
        };
    }

    /// # Safety
    /// 64 readable bytes at the first byte of every sixteen of the
    /// `words * 64` values, and `words` writable words; `width` 1 to 17.
    #[target_feature(enable = "avx512f,avx512bw")]
    pub unsafe fn compare_u32_avx512(p: *const u8, width: u32, words: usize, op: Cmp, k: u32, out: *mut u64) {
        #[target_feature(enable = "avx512f,avx512bw")]
        unsafe fn run<const OP: i32>(p: *const u8, width: u32, words: usize, k: u32, out: *mut u64) {
            let (pick, shift) = lanes_u32(width);
            let mask = _mm512_set1_epi32(low_bits(width) as i32);
            let k = _mm512_set1_epi32(k as i32);
            let step = 2 * width as usize;
            for w in 0..words {
                let mut bits = 0u64;
                for q in 0..4 {
                    // SAFETY: the caller's bytes, sixteen values at a time.
                    let v = unsafe { _mm512_loadu_si512(p.add((w * 4 + q) * step) as *const _) };
                    let v = _mm512_and_si512(_mm512_srlv_epi32(_mm512_permutexvar_epi16(pick, v), shift), mask);
                    bits |= (_mm512_cmp_epu32_mask::<OP>(v, k) as u64) << (q * 16);
                }
                // SAFETY: one of the caller's `words`.
                unsafe { *out.add(w) = bits };
            }
        }
        // SAFETY: the caller's promise, passed on.
        unsafe { by_op!(op, run(p, width, words, k, out)) }
    }

    /// # Safety
    /// As [`compare_u32_avx512`], eight values at a time; `width` 1 to 49.
    #[target_feature(enable = "avx512f,avx512bw")]
    pub unsafe fn compare_u64_avx512(p: *const u8, width: u32, words: usize, op: Cmp, k: u64, out: *mut u64) {
        #[target_feature(enable = "avx512f,avx512bw")]
        unsafe fn run<const OP: i32>(p: *const u8, width: u32, words: usize, k: u64, out: *mut u64) {
            let (pick, shift) = lanes_u64(width);
            let mask = _mm512_set1_epi64(low_bits(width) as i64);
            let k = _mm512_set1_epi64(k as i64);
            for w in 0..words {
                let mut bits = 0u64;
                for q in 0..8 {
                    // SAFETY: the caller's bytes, eight values at a time.
                    let v = unsafe { _mm512_loadu_si512(p.add((w * 8 + q) * width as usize) as *const _) };
                    let v = _mm512_and_si512(_mm512_srlv_epi64(_mm512_permutexvar_epi16(pick, v), shift), mask);
                    bits |= (_mm512_cmp_epu64_mask::<OP>(v, k) as u64) << (q * 8);
                }
                // SAFETY: one of the caller's `words`.
                unsafe { *out.add(w) = bits };
            }
        }
        // SAFETY: the caller's promise, passed on.
        unsafe { by_op!(op, run(p, width, words, k, out)) }
    }

    /// Which of `=`, `<` and `>` an operator is, and whether negated.
    fn plain_op(op: Cmp) -> (Cmp, u64) {
        match op {
            Cmp::Eq | Cmp::Lt | Cmp::Gt => (op, 0),
            Cmp::Ne => (Cmp::Eq, u64::MAX),
            Cmp::Ge => (Cmp::Lt, u64::MAX),
            Cmp::Le => (Cmp::Gt, u64::MAX),
        }
    }

    /// # Safety
    /// As [`compare_u32_avx512`], eight values at a time; `width` 1 to 25
    /// (so that signed lanes hold them).
    #[target_feature(enable = "avx2")]
    pub unsafe fn compare_u32_avx2(p: *const u8, width: u32, words: usize, op: Cmp, k: u32, out: *mut u64) {
        let e = eighths_u32(width);
        let k = _mm256_set1_epi32(k as i32);
        let (op, flip) = plain_op(op);
        for w in 0..words {
            let mut bits = 0u64;
            for q in 0..8 {
                // SAFETY: the caller's bytes, eight values at a time.
                let v = unsafe { eight_u32(p.add((w * 8 + q) * width as usize), e) };
                let m = match op {
                    Cmp::Eq => _mm256_cmpeq_epi32(v, k),
                    Cmp::Lt => _mm256_cmpgt_epi32(k, v),
                    _ => _mm256_cmpgt_epi32(v, k),
                };
                bits |= (_mm256_movemask_ps(_mm256_castsi256_ps(m)) as u32 as u64) << (q * 8);
            }
            // SAFETY: one of the caller's `words`.
            unsafe { *out.add(w) = bits ^ flip };
        }
    }

    /// # Safety
    /// As [`compare_u32_avx2`]; `width` 1 to 56.
    #[target_feature(enable = "avx2")]
    pub unsafe fn compare_u64_avx2(p: *const u8, width: u32, words: usize, op: Cmp, k: u64, out: *mut u64) {
        let h = halves_u64(width);
        let k = _mm256_set1_epi64x(k as i64);
        let (op, flip) = plain_op(op);
        for w in 0..words {
            let mut bits = 0u64;
            for q in 0..16 {
                // SAFETY: the caller's bytes, four values at a time.
                let v = unsafe { four_u64(p.add((w * 8 + q / 2) * width as usize), &h, q % 2) };
                let m = match op {
                    Cmp::Eq => _mm256_cmpeq_epi64(v, k),
                    Cmp::Lt => _mm256_cmpgt_epi64(k, v),
                    _ => _mm256_cmpgt_epi64(v, k),
                };
                bits |= (_mm256_movemask_pd(_mm256_castsi256_pd(m)) as u32 as u64) << (q * 4);
            }
            // SAFETY: one of the caller's `words`.
            unsafe { *out.add(w) = bits ^ flip };
        }
    }

    /// # Safety
    /// `rows.len()` a multiple of 8, each row's eight bytes readable from
    /// `p`, and a place at `out` for each; `width` 1 to 56.
    #[target_feature(enable = "avx512f,avx512dq")]
    pub unsafe fn gather_i64_avx512(p: *const u8, width: u32, base: i64, rows: &[u32], out: *mut i64) {
        let w = _mm512_set1_epi64(width as i64);
        let (seven, mask) = (_mm512_set1_epi64(7), _mm512_set1_epi64(low_bits(width) as i64));
        let base = _mm512_set1_epi64(base);
        for (i, r) in rows.chunks_exact(8).enumerate() {
            // SAFETY: eight rows, whose bytes and places the caller vouches for.
            unsafe {
                let bit = _mm512_mul_epu32(_mm512_cvtepu32_epi64(_mm256_loadu_si256(r.as_ptr() as *const __m256i)), w);
                let v = _mm512_i64gather_epi64::<1>(_mm512_srli_epi64::<3>(bit), p as *const _);
                let v = _mm512_and_si512(_mm512_srlv_epi64(v, _mm512_and_si512(bit, seven)), mask);
                _mm512_storeu_si512(out.add(i * 8) as *mut _, _mm512_add_epi64(v, base));
            }
        }
    }

    /// # Safety
    /// As [`gather_i64_avx512`], `rows.len()` a multiple of 4.
    #[target_feature(enable = "avx2")]
    pub unsafe fn gather_i64_avx2(p: *const u8, width: u32, base: i64, rows: &[u32], out: *mut i64) {
        let w = _mm256_set1_epi64x(width as i64);
        let (seven, mask) = (_mm256_set1_epi64x(7), _mm256_set1_epi64x(low_bits(width) as i64));
        let base = _mm256_set1_epi64x(base);
        for (i, r) in rows.chunks_exact(4).enumerate() {
            // SAFETY: four rows, whose bytes and places the caller vouches for.
            unsafe {
                let bit = _mm256_mul_epu32(_mm256_cvtepu32_epi64(_mm_loadu_si128(r.as_ptr() as *const __m128i)), w);
                let v = _mm256_i64gather_epi64::<1>(p as *const i64, _mm256_srli_epi64::<3>(bit));
                let v = _mm256_and_si256(_mm256_srlv_epi64(v, _mm256_and_si256(bit, seven)), mask);
                _mm256_storeu_si256(out.add(i * 4) as *mut __m256i, _mm256_add_epi64(v, base));
            }
        }
    }

    #[target_feature(enable = "avx512f")]
    pub unsafe fn running_sum_avx512(first: i64, values: &mut [i64]) {
        let zero = _mm512_setzero_si512();
        let last = _mm512_set1_epi64(7);
        let mut at = _mm512_set1_epi64(first);
        let mut chunks = values.chunks_exact_mut(8);
        for c in &mut chunks {
            // SAFETY: eight values; the load and the store are unaligned.
            unsafe {
                let v = _mm512_loadu_si512(c.as_ptr() as *const _);
                let v = _mm512_add_epi64(v, _mm512_alignr_epi64::<7>(v, zero));
                let v = _mm512_add_epi64(v, _mm512_alignr_epi64::<6>(v, zero));
                let v = _mm512_add_epi64(v, _mm512_alignr_epi64::<4>(v, zero));
                at = _mm512_add_epi64(v, at);
                _mm512_storeu_si512(c.as_mut_ptr() as *mut _, at);
                at = _mm512_permutexvar_epi64(last, at);
            }
        }
        super::running_sum_scalar(_mm_cvtsi128_si64(_mm512_castsi512_si128(at)), chunks.into_remainder());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPS: [Cmp; 6] = [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge];

    fn packed(rng: &mut fastrand::Rng, width: u32, n: usize) -> (Vec<u64>, Vec<u8>) {
        let top = low_bits(width);
        let values: Vec<u64> =
            (0..n).map(|_| if rng.u8(..8) == 0 { *rng.choice(&[0, top]).unwrap() } else { rng.u64(..) & top }).collect();
        // Exactly the bytes the values take: a read past them is caught.
        let mut out = vec![0u8; bytes_for(n, width)];
        for (i, v) in values.iter().enumerate() {
            for b in 0..width as usize {
                let bit = i * width as usize + b;
                out[bit / 8] |= ((v >> b & 1) as u8) << (bit % 8);
            }
        }
        (values, out)
    }

    #[test]
    fn every_width_unpacks_from_every_start() {
        let mut rng = fastrand::Rng::with_seed(21);
        for width in 0..=64u32 {
            for n in [0usize, 1, 7, 8, 9, 64, 65, 200, 777] {
                let (values, src) = packed(&mut rng, width, n);
                for simd in Simd::runnable() {
                    for start in [0, 1.min(n), 8.min(n), rng.usize(..=n)] {
                        let len = rng.usize(..=n - start);
                        let base = rng.i64(..);
                        let mut got = vec![0i64; len];
                        unpack_i64(simd, &src, width, start, base, &mut got);
                        let want: Vec<i64> = values[start..start + len].iter().map(|v| base.wrapping_add(*v as i64)).collect();
                        assert_eq!(got, want, "{simd:?} width {width}, {len} from {start} of {n}");
                        if width <= 32 {
                            let mut got = vec![0u32; len];
                            unpack_u32(simd, &src, width, start, &mut got);
                            let want: Vec<u32> = values[start..start + len].iter().map(|v| *v as u32).collect();
                            assert_eq!(got, want, "{simd:?} width {width}, {len} from {start} of {n}, u32");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn packed_values_compare_as_unpacked_ones() {
        let mut rng = fastrand::Rng::with_seed(22);
        for width in 0..=64u32 {
            for n in [0usize, 1, 63, 64, 65, 640, 1001] {
                let (values, src) = packed(&mut rng, width, n);
                let mut ks = vec![0, low_bits(width), low_bits(width).wrapping_add(1), u64::MAX, rng.u64(..)];
                ks.extend(values.get(n / 2));
                for k in ks {
                    for op in OPS {
                        let mut want = vec![0u64; n.div_ceil(64)];
                        for (i, v) in values.iter().enumerate() {
                            want[i / 64] |= (op.holds(v.cmp(&k)) as u64) << (i % 64);
                        }
                        for simd in Simd::runnable() {
                            let mut got = vec![u64::MAX; n.div_ceil(64)];
                            compare(simd, &src, width, n, op, k, &mut got);
                            assert_eq!(got, want, "{simd:?} width {width} {op:?} {k}, {n} rows");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn packed_rows_are_gathered() {
        let mut rng = fastrand::Rng::with_seed(23);
        for width in 0..=64u32 {
            for n in [1usize, 9, 300] {
                let (values, src) = packed(&mut rng, width, n);
                for simd in Simd::runnable() {
                    let mut rows: Vec<u32> = (0..rng.u32(..50)).map(|_| rng.u32(..n as u32)).collect();
                    rows.push(n as u32 - 1);
                    let base = rng.i64(..);
                    let mut got = vec![0i64; rows.len()];
                    gather_i64(simd, &src, width, n, base, &rows, &mut got);
                    let want: Vec<i64> = rows.iter().map(|r| base.wrapping_add(values[*r as usize] as i64)).collect();
                    assert_eq!(got, want, "{simd:?} width {width}");
                }
            }
        }
    }

    #[test]
    fn steps_become_running_totals() {
        let mut rng = fastrand::Rng::with_seed(24);
        for n in 0..100 {
            let steps: Vec<i64> = (0..n).map(|_| rng.i64(..)).collect();
            let first = rng.i64(..);
            let mut want = steps.clone();
            running_sum_scalar(first, &mut want);
            for simd in Simd::runnable() {
                let mut got = steps.clone();
                running_sum_i64(simd, first, &mut got);
                assert_eq!(got, want, "{simd:?} {n}");
            }
        }
    }
}
