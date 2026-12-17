//! Text and other byte strings.
//!
//! The engine compares text by its bytes, so everything here is over byte
//! slices: equality, order, a prefix, a suffix, a substring, ASCII case
//! folding. Then the same over a *column* of strings, answering a bit a
//! row as [`crate::cmp`] does: cells of one fixed width end to end
//! ([`fixed_eq`]), or cells of their own lengths laid end to end with the
//! offset each one ends at ([`Strings`]).
//!
//! Short strings are what a database mostly compares, so the short forms
//! matter most: up to 16 bytes is two overlapping 8-byte loads and no loop,
//! up to 32 two overlapping 16-byte loads. From 32 bytes on AVX2 compares
//! 32 at a time, with one overlapping load for the end and never a
//! byte-at-a-time tail.

use std::cmp::Ordering;

use crate::cmp::{self, Cmp, words_for};
use crate::{Level, Simd};

#[inline(always)]
fn word(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

#[inline(always)]
fn half(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

/// Whether the two strings are the same bytes.
#[inline]
pub fn eq(simd: Simd, a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && eq_same_len(simd, a, b)
}

/// [`eq`] for two strings already known to be as long as each other.
#[inline(always)]
fn eq_same_len(simd: Simd, a: &[u8], b: &[u8]) -> bool {
    let n = a.len();
    debug_assert_eq!(n, b.len());
    if n >= 16 {
        #[cfg(target_arch = "x86_64")]
        {
            if n >= 32 && simd.level() >= Level::Avx2 {
                // SAFETY: the level says AVX2; both are `n >= 32` bytes.
                return unsafe { x86::eq_avx2(a.as_ptr(), b.as_ptr(), n) };
            }
            // SAFETY: SSE2 is every x86-64's; both are `n >= 16` bytes.
            return unsafe { x86::eq_sse2(a.as_ptr(), b.as_ptr(), n) };
        }
        #[cfg(not(target_arch = "x86_64"))]
        return a == b;
    }
    let _ = simd;
    if n >= 8 {
        return (word(a, 0) ^ word(b, 0)) | (word(a, n - 8) ^ word(b, n - 8)) == 0;
    }
    if n >= 4 {
        return (half(a, 0) ^ half(b, 0)) | (half(a, n - 4) ^ half(b, n - 4)) == 0;
    }
    // Up to three bytes: the first, the middle and the last cover them.
    n == 0 || (a[0] ^ b[0]) | (a[n / 2] ^ b[n / 2]) | (a[n - 1] ^ b[n - 1]) == 0
}

/// The plain form of [`eq`].
pub fn eq_scalar(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x == y)
}

/// The order of the two strings by their bytes; a prefix is less than what
/// it is a prefix of.
#[inline]
pub fn compare(simd: Simd, a: &[u8], b: &[u8]) -> Ordering {
    let common = a.len().min(b.len());
    let mut at = 0usize;
    #[cfg(target_arch = "x86_64")]
    if common >= 32 && simd.level() >= Level::Avx2 {
        // SAFETY: the level says AVX2; both hold `common` bytes.
        at = unsafe { x86::first_difference_avx2(a.as_ptr(), b.as_ptr(), common) };
    }
    let _ = simd;
    // Eight bytes at a time: the first differing byte is the lowest
    // differing byte of the little-endian words.
    while at + 8 <= common {
        let (x, y) = (word(a, at), word(b, at));
        if x != y {
            let byte = ((x ^ y).trailing_zeros() / 8) as usize;
            return a[at + byte].cmp(&b[at + byte]);
        }
        at += 8;
    }
    while at < common {
        if a[at] != b[at] {
            return a[at].cmp(&b[at]);
        }
        at += 1;
    }
    a.len().cmp(&b.len())
}

/// Whether `text` begins with `prefix`.
#[inline]
pub fn starts_with(simd: Simd, text: &[u8], prefix: &[u8]) -> bool {
    text.len() >= prefix.len() && eq_same_len(simd, &text[..prefix.len()], prefix)
}

/// Whether `text` ends with `suffix`.
#[inline]
pub fn ends_with(simd: Simd, text: &[u8], suffix: &[u8]) -> bool {
    text.len() >= suffix.len() && eq_same_len(simd, &text[text.len() - suffix.len()..], suffix)
}

/// Where `byte` first is in `text`.
#[inline]
pub fn find_byte(simd: Simd, text: &[u8], byte: u8) -> Option<usize> {
    #[cfg(target_arch = "x86_64")]
    if text.len() >= 32 && simd.level() >= Level::Avx2 {
        // SAFETY: the level says AVX2.
        return unsafe { x86::find_byte_avx2(text, byte) };
    }
    let _ = simd;
    text.iter().position(|b| *b == byte)
}

/// Where `needle` first is in `text`; an empty needle is at 0.
///
/// With AVX2, 32 positions at a time are tested for the needle's first
/// and last byte together, and only the positions where both are right
/// are compared in full.
pub fn find(simd: Simd, text: &[u8], needle: &[u8]) -> Option<usize> {
    match needle.len() {
        0 => return Some(0),
        1 => return find_byte(simd, text, needle[0]),
        k if k > text.len() => return None,
        _ => {}
    }
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 {
        // SAFETY: the level says AVX2; the needle is 2 bytes or more and no
        // longer than the text.
        return unsafe { x86::find_avx2(text, needle) };
    }
    find_scalar(text, needle)
}

/// The plain form of [`find`].
pub fn find_scalar(text: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    text.windows(needle.len()).position(|w| w == needle)
}

/// Whether the two strings are the same but for the case of ASCII letters.
pub fn eq_ignore_ascii_case(simd: Simd, a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[allow(unused_mut)]
    let mut at = 0usize;
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 {
        while at + 32 <= a.len() {
            // SAFETY: the level says AVX2; 32 bytes of each from `at`.
            if !unsafe { x86::eq_folded_avx2(a.as_ptr().add(at), b.as_ptr().add(at)) } {
                return false;
            }
            at += 32;
        }
    }
    let _ = simd;
    a[at..].eq_ignore_ascii_case(&b[at..])
}

/// `text` with its ASCII capitals as small letters, into `out`.
///
/// # Panics
/// When `out` is not as long as `text`.
pub fn lower_ascii(simd: Simd, text: &[u8], out: &mut [u8]) {
    assert_eq!(text.len(), out.len(), "as many bytes out as in");
    #[allow(unused_mut)]
    let mut at = 0usize;
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 {
        while at + 32 <= text.len() {
            // SAFETY: the level says AVX2; 32 bytes of each from `at`.
            unsafe { x86::lower_avx2(text.as_ptr().add(at), out.as_mut_ptr().add(at)) };
            at += 32;
        }
    }
    let _ = simd;
    for (o, b) in out[at..].iter_mut().zip(&text[at..]) {
        *o = b.to_ascii_lowercase();
    }
}

/// Bit `i` set when cell `i` of `cells`, each `width` bytes, is `value`.
/// A cell of 1, 2, 4, 8 or 16 bytes is compared as the integer its bytes
/// spell ([`crate::cmp`]).
///
/// # Panics
/// When `value` is not `width` bytes, `cells` not a whole number of them, or
/// `out` shorter than [`words_for`] the cells.
pub fn fixed_eq(simd: Simd, cells: &[u8], width: usize, value: &[u8], out: &mut [u64]) {
    assert!(width != 0 && value.len() == width && cells.len() % width == 0, "whole cells of the value's width");
    let rows = cells.len() / width;
    assert!(out.len() >= words_for(rows), "a word for every 64 rows");
    match width {
        1 => cmp::value_u8(simd, cells, value[0], Cmp::Eq, out),
        2 => cmp::value_u16(simd, cells, u16::from_le_bytes(value.try_into().expect("width")), Cmp::Eq, out),
        4 => cmp::value_u32(simd, cells, u32::from_le_bytes(value.try_into().expect("width")), Cmp::Eq, out),
        8 => cmp::value_u64(simd, cells, u64::from_le_bytes(value.try_into().expect("width")), Cmp::Eq, out),
        16 => cmp::value_u128(simd, cells, u128::from_le_bytes(value.try_into().expect("width")), Cmp::Eq, out),
        _ => {
            out[..words_for(rows)].fill(0);
            for (i, cell) in cells.chunks_exact(width).enumerate() {
                out[i >> 6] |= (eq_same_len(simd, cell, value) as u64) << (i & 63);
            }
        }
    }
}

/// Whether every one of `parts` is in `text`, each after the one before it.
pub fn in_order(simd: Simd, text: &[u8], parts: &[&[u8]]) -> bool {
    let mut text = text;
    for part in parts {
        match find(simd, text, part) {
            Some(at) => text = &text[at + part.len()..],
            None => return false,
        }
    }
    true
}

/// A column of strings of their own lengths: the bytes of every cell end
/// to end, and where each cell ends. Cell `i` is
/// `bytes[ends[i - 1]..ends[i]]`, the first starting at 0.
#[derive(Clone, Copy, Debug)]
pub struct Strings<'a> {
    bytes: &'a [u8],
    ends: &'a [u32],
}

impl<'a> Strings<'a> {
    /// `None` when the ends are not in order or lie past the bytes.
    pub fn new(bytes: &'a [u8], ends: &'a [u32]) -> Option<Strings<'a>> {
        let mut last = 0u32;
        for end in ends {
            if *end < last {
                return None;
            }
            last = *end;
        }
        (last as usize <= bytes.len()).then_some(Strings { bytes, ends })
    }

    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    #[inline(always)]
    pub fn get(&self, i: usize) -> &'a [u8] {
        let from = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        // In order and inside the bytes, as `new` checked.
        &self.bytes[from..self.ends[i] as usize]
    }

    /// Bit `i` set when `test` holds for cell `i`: the sweep every test
    /// below is, for a caller with a test of its own.
    #[inline(always)]
    pub fn sweep(&self, out: &mut [u64], test: impl Fn(&[u8]) -> bool) {
        let rows = self.len();
        assert!(out.len() >= words_for(rows), "a word for every 64 rows");
        out[..words_for(rows)].fill(0);
        let mut from = 0usize;
        for (i, end) in self.ends.iter().enumerate() {
            let end = *end as usize;
            out[i >> 6] |= (test(&self.bytes[from..end]) as u64) << (i & 63);
            from = end;
        }
    }

    /// Bit `i` set when cell `i` is `value`. A cell of another length is
    /// told apart by its length alone, without reading it.
    pub fn eq(&self, simd: Simd, value: &[u8], out: &mut [u64]) {
        self.sweep(out, |cell| cell.len() == value.len() && eq_same_len(simd, cell, value));
    }

    /// Bit `i` set when cell `i` is one of `values`.
    pub fn eq_any(&self, simd: Simd, values: &[&[u8]], out: &mut [u64]) {
        self.sweep(out, |cell| values.iter().any(|v| cell.len() == v.len() && eq_same_len(simd, cell, v)));
    }

    /// Bit `i` set when cell `i` compares so with `value`, by bytes.
    pub fn compare(&self, simd: Simd, op: Cmp, value: &[u8], out: &mut [u64]) {
        match op {
            Cmp::Eq => self.eq(simd, value, out),
            Cmp::Ne => self.sweep(out, |cell| !(cell.len() == value.len() && eq_same_len(simd, cell, value))),
            _ => self.sweep(out, |cell| op.holds(compare(simd, cell, value))),
        }
    }

    /// Bit `i` set when cell `i` begins with `prefix`.
    pub fn starts_with(&self, simd: Simd, prefix: &[u8], out: &mut [u64]) {
        self.sweep(out, |cell| starts_with(simd, cell, prefix));
    }

    /// Bit `i` set when cell `i` ends with `suffix`.
    pub fn ends_with(&self, simd: Simd, suffix: &[u8], out: &mut [u64]) {
        self.sweep(out, |cell| ends_with(simd, cell, suffix));
    }

    /// Bit `i` set when every one of `parts` is in cell `i`, each after the
    /// end of the one before it (`LIKE '%a%b%'`). The first part is looked
    /// for in all the cells' bytes at once, so cells without it are passed
    /// over without being looked at one by one.
    pub fn contains_in_order(&self, simd: Simd, parts: &[&[u8]], out: &mut [u64]) {
        let Some((first, rest)) = parts.split_first().filter(|(f, _)| !f.is_empty()) else {
            return self.sweep(out, |cell| in_order(simd, cell, parts));
        };
        let rows = self.len();
        assert!(out.len() >= words_for(rows), "a word for every 64 rows");
        out[..words_for(rows)].fill(0);
        let bytes = &self.bytes[..self.ends.last().map_or(0, |e| *e as usize)];
        let (mut at, mut row) = (0usize, 0usize);
        while let Some(hit) = find(simd, &bytes[at..], first) {
            let hit = at + hit;
            while self.ends[row] as usize <= hit {
                row += 1;
            }
            let end = self.ends[row] as usize;
            let after = hit + first.len();
            if after > end {
                // Across the end of the cell: it is in neither.
                at = hit + 1;
                continue;
            }
            out[row >> 6] |= (in_order(simd, &bytes[after..end], rest) as u64) << (row & 63);
            // The first place it is found leaves the most for the rest.
            at = end;
        }
    }

    /// Bit `i` set when `needle` is somewhere in cell `i`.
    pub fn contains(&self, simd: Simd, needle: &[u8], out: &mut [u64]) {
        self.sweep(out, |cell| find(simd, cell, needle).is_some());
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    /// # Safety
    /// Both are `n` readable bytes, `n >= 16`.
    #[inline(always)]
    pub unsafe fn eq_sse2(a: *const u8, b: *const u8, n: usize) -> bool {
        // SAFETY: every load is 16 bytes ending at or before `n`.
        unsafe {
            let same = |at: usize| _mm_cmpeq_epi8(_mm_loadu_si128(a.add(at) as *const __m128i), _mm_loadu_si128(b.add(at) as *const __m128i));
            let mut all = same(n - 16);
            let mut at = 0usize;
            while at + 16 < n {
                all = _mm_and_si128(all, same(at));
                at += 16;
            }
            _mm_movemask_epi8(all) == 0xFFFF
        }
    }

    /// # Safety
    /// AVX2; both are `n` readable bytes, `n >= 32`.
    #[target_feature(enable = "avx2")]
    pub unsafe fn eq_avx2(a: *const u8, b: *const u8, n: usize) -> bool {
        // SAFETY: every load is 32 bytes ending at or before `n`.
        unsafe {
            let differ = |at: usize| _mm256_xor_si256(_mm256_loadu_si256(a.add(at) as *const __m256i), _mm256_loadu_si256(b.add(at) as *const __m256i));
            let mut at = 0usize;
            while at + 32 < n {
                let d = differ(at);
                if _mm256_testz_si256(d, d) == 0 {
                    return false;
                }
                at += 32;
            }
            let d = differ(n - 32);
            _mm256_testz_si256(d, d) == 1
        }
    }

    /// The first position below `n` rounded down to 32 where the two
    /// differ, or that rounded `n` when none does.
    ///
    /// # Safety
    /// AVX2; both are `n` readable bytes.
    #[target_feature(enable = "avx2,bmi1")]
    pub unsafe fn first_difference_avx2(a: *const u8, b: *const u8, n: usize) -> usize {
        let mut at = 0usize;
        while at + 32 <= n {
            // SAFETY: 32 bytes ending at or before `n`.
            let same = unsafe {
                _mm256_movemask_epi8(_mm256_cmpeq_epi8(
                    _mm256_loadu_si256(a.add(at) as *const __m256i),
                    _mm256_loadu_si256(b.add(at) as *const __m256i),
                )) as u32
            };
            if same != u32::MAX {
                return at + (!same).trailing_zeros() as usize;
            }
            at += 32;
        }
        at
    }

    /// # Safety
    /// AVX2.
    #[target_feature(enable = "avx2,bmi1")]
    pub unsafe fn find_byte_avx2(text: &[u8], byte: u8) -> Option<usize> {
        let wanted = _mm256_set1_epi8(byte as i8);
        let mut at = 0usize;
        while at + 32 <= text.len() {
            // SAFETY: 32 bytes inside the text.
            let hit = unsafe { _mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(text.as_ptr().add(at) as *const __m256i), wanted)) as u32 };
            if hit != 0 {
                return Some(at + hit.trailing_zeros() as usize);
            }
            at += 32;
        }
        text[at..].iter().position(|b| *b == byte).map(|p| at + p)
    }

    /// # Safety
    /// AVX2; `2 <= needle.len() <= text.len()`.
    #[target_feature(enable = "avx2,bmi1")]
    pub unsafe fn find_avx2(text: &[u8], needle: &[u8]) -> Option<usize> {
        let (n, k) = (text.len(), needle.len());
        let first = _mm256_set1_epi8(needle[0] as i8);
        let last = _mm256_set1_epi8(needle[k - 1] as i8);
        let middle = &needle[1..k - 1];
        let mut at = 0usize;
        // A block is 32 candidate starts: their first bytes and, `k - 1`
        // further on, their last.
        while at + k - 1 + 32 <= n {
            // SAFETY: both loads end at or before `n`.
            let mut hits = unsafe {
                let firsts = _mm256_loadu_si256(text.as_ptr().add(at) as *const __m256i);
                let lasts = _mm256_loadu_si256(text.as_ptr().add(at + k - 1) as *const __m256i);
                _mm256_movemask_epi8(_mm256_and_si256(_mm256_cmpeq_epi8(firsts, first), _mm256_cmpeq_epi8(lasts, last))) as u32
            };
            while hits != 0 {
                let start = at + hits.trailing_zeros() as usize;
                if &text[start + 1..start + k - 1] == middle {
                    return Some(start);
                }
                hits &= hits - 1;
            }
            at += 32;
        }
        super::find_scalar(&text[at..], needle).map(|p| at + p)
    }

    /// The bytes with ASCII capitals made small: a byte less `A` is below
    /// 26, unsigned, exactly for a capital.
    #[inline]
    #[target_feature(enable = "avx2")]
    fn folded(v: __m256i) -> __m256i {
        let from_a = _mm256_sub_epi8(v, _mm256_set1_epi8(b'A' as i8));
        let capital = _mm256_cmpeq_epi8(_mm256_min_epu8(from_a, _mm256_set1_epi8(25)), from_a);
        _mm256_or_si256(v, _mm256_and_si256(capital, _mm256_set1_epi8(0x20)))
    }

    /// # Safety
    /// AVX2; 32 readable bytes at each.
    #[target_feature(enable = "avx2")]
    pub unsafe fn eq_folded_avx2(a: *const u8, b: *const u8) -> bool {
        // SAFETY: 32 bytes of each, unaligned.
        let (x, y) = unsafe { (_mm256_loadu_si256(a as *const __m256i), _mm256_loadu_si256(b as *const __m256i)) };
        let d = _mm256_xor_si256(folded(x), folded(y));
        _mm256_testz_si256(d, d) == 1
    }

    /// # Safety
    /// AVX2; 32 readable bytes at `text`, 32 writable at `out`.
    #[target_feature(enable = "avx2")]
    pub unsafe fn lower_avx2(text: *const u8, out: *mut u8) {
        // SAFETY: 32 bytes of each, unaligned.
        unsafe { _mm256_storeu_si256(out as *mut __m256i, folded(_mm256_loadu_si256(text as *const __m256i))) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Text over few letters, so strings share long runs and differ late.
    fn text(rng: &mut fastrand::Rng, len: usize) -> Vec<u8> {
        (0..len).map(|_| b"abAB\xC3\xA9 z@[`{"[rng.usize(..12)]).collect()
    }

    #[test]
    fn two_strings_compare_as_their_bytes_do() {
        let mut rng = fastrand::Rng::with_seed(41);
        let (mut equal, mut less) = (0usize, 0usize);
        for round in 0..60_000 {
            let len = if round % 3 == 0 { rng.usize(..9) } else { rng.usize(..140) };
            let a = text(&mut rng, len);
            let mut b = a.clone();
            match rng.u8(..5) {
                0 => {}
                1 if len > 0 => b[rng.usize(..len)] ^= 1 << rng.u8(..8),
                2 if len > 0 => b[len - 1] = b[len - 1].wrapping_add(1),
                3 => b.truncate(rng.usize(..=len)),
                _ => b.extend({ let len = rng.usize(..40); text(&mut rng, len) }),
            }
            equal += (a == b) as usize;
            less += (a < b) as usize;
            for simd in Simd::runnable() {
                assert_eq!(eq(simd, &a, &b), a == b, "{simd:?} {a:?} {b:?}");
                assert_eq!(eq_scalar(&a, &b), a == b);
                assert_eq!(compare(simd, &a, &b), a.cmp(&b), "{simd:?} {a:?} {b:?}");
                assert_eq!(compare(simd, &b, &a), b.cmp(&a), "{simd:?} {a:?} {b:?}");
                assert_eq!(starts_with(simd, &b, &a), b.starts_with(&a), "{simd:?}");
                assert_eq!(starts_with(simd, &a, &b), a.starts_with(&b), "{simd:?}");
                assert_eq!(ends_with(simd, &a, &b), a.ends_with(&b), "{simd:?}");
                assert_eq!(eq_ignore_ascii_case(simd, &a, &b), a.eq_ignore_ascii_case(&b), "{simd:?} {a:?} {b:?}");
                let mut lowered = vec![0u8; a.len()];
                lower_ascii(simd, &a, &mut lowered);
                assert_eq!(lowered, a.to_ascii_lowercase(), "{simd:?}");
            }
        }
        assert!(equal > 5000 && less > 5000, "{equal} equal, {less} less");
    }

    /// Every byte value folds as `to_ascii_lowercase` folds it.
    #[test]
    fn only_ascii_capitals_change_case() {
        let all: Vec<u8> = (0..=255u8).chain(0..=255).collect();
        let swapped: Vec<u8> = all.iter().map(|b| if b.is_ascii_alphabetic() { b ^ 0x20 } else { *b }).collect();
        for simd in Simd::runnable() {
            let mut out = vec![0u8; all.len()];
            lower_ascii(simd, &all, &mut out);
            assert_eq!(out, all.to_ascii_lowercase(), "{simd:?}");
            assert!(eq_ignore_ascii_case(simd, &all, &swapped), "{simd:?}");
            for i in 0..all.len() {
                let mut other = swapped.clone();
                other[i] = other[i].wrapping_add(0x80);
                assert!(!eq_ignore_ascii_case(simd, &all, &other), "{simd:?} byte {i}");
            }
        }
    }

    #[test]
    fn a_needle_is_found_where_the_windows_find_it() {
        let mut rng = fastrand::Rng::with_seed(43);
        let (mut found, mut missing) = (0usize, 0usize);
        for _ in 0..40_000 {
            let hay = { let len = rng.usize(..200); text(&mut rng, len) };
            let needle = match rng.u8(..3) {
                0 if !hay.is_empty() => {
                    let from = rng.usize(..hay.len());
                    hay[from..rng.usize(from..=hay.len().min(from + 40))].to_vec()
                }
                _ => { let len = rng.usize(..6); text(&mut rng, len) },
            };
            let want = find_scalar(&hay, &needle);
            if want.is_some() { found += 1 } else { missing += 1 }
            for simd in Simd::runnable() {
                assert_eq!(find(simd, &hay, &needle), want, "{simd:?} {needle:?} in {hay:?}");
                if let Some(byte) = needle.first() {
                    assert_eq!(find_byte(simd, &hay, *byte), hay.iter().position(|b| b == byte), "{simd:?}");
                }
            }
        }
        assert!(found > 10_000 && missing > 5000, "{found} found, {missing} missing");
    }

    #[test]
    fn a_column_of_strings_answers_as_each_string_does() {
        let mut rng = fastrand::Rng::with_seed(47);
        let mut set = 0usize;
        for _ in 0..1500 {
            let rows = rng.usize(..200);
            let pool: Vec<Vec<u8>> = (0..rng.usize(1..6)).map(|_| { let len = rng.usize(..40); text(&mut rng, len) }).collect();
            let cells: Vec<Vec<u8>> = (0..rows)
                .map(|_| if rng.bool() { pool[rng.usize(..pool.len())].clone() } else { { let len = rng.usize(..40); text(&mut rng, len) } })
                .collect();
            let bytes: Vec<u8> = cells.concat();
            let mut ends = Vec::new();
            let mut end = 0u32;
            for cell in &cells {
                end += cell.len() as u32;
                ends.push(end);
            }
            let column = Strings::new(&bytes, &ends).expect("ends in order");
            let value = &pool[0];
            let part = &value[..value.len().min(rng.usize(..4))];
            let any: Vec<&[u8]> = pool.iter().take(3).map(Vec::as_slice).collect();
            let want = |test: &dyn Fn(&[u8]) -> bool| {
                let mut words = vec![0u64; words_for(rows)];
                for (i, cell) in cells.iter().enumerate() {
                    words[i >> 6] |= (test(cell) as u64) << (i & 63);
                }
                words
            };
            for simd in Simd::runnable() {
                let mut out = vec![u64::MAX; words_for(rows)];
                column.eq(simd, value, &mut out);
                assert_eq!(out, want(&|c| c == value.as_slice()), "{simd:?}");
                set += out.iter().map(|w| w.count_ones() as usize).sum::<usize>();
                column.eq_any(simd, &any, &mut out);
                assert_eq!(out, want(&|c| any.contains(&c)), "{simd:?}");
                for op in [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge] {
                    column.compare(simd, op, value, &mut out);
                    assert_eq!(out, want(&|c| op.holds(c.cmp(value.as_slice()))), "{simd:?} {op:?}");
                }
                column.starts_with(simd, part, &mut out);
                assert_eq!(out, want(&|c| c.starts_with(part)), "{simd:?}");
                column.ends_with(simd, part, &mut out);
                assert_eq!(out, want(&|c| c.ends_with(part)), "{simd:?}");
                column.contains(simd, part, &mut out);
                assert_eq!(out, want(&|c| find_scalar(c, part).is_some()), "{simd:?}");
            }
        }
        assert!(set > 20_000, "only {set} cells were the value");
        assert!(Strings::new(b"abc", &[2, 1]).is_none());
        assert!(Strings::new(b"abc", &[2, 4]).is_none());
    }

    #[test]
    fn cells_of_one_width_are_matched_whole() {
        let mut rng = fastrand::Rng::with_seed(53);
        let mut set = 0usize;
        for round in 0..2000 {
            let width = [1usize, 2, 3, 4, 5, 8, 11, 16, 20, 32, 40][round % 11];
            let rows = rng.usize(..200);
            let value = text(&mut rng, width);
            let mut cells = Vec::with_capacity(rows * width);
            for _ in 0..rows {
                let mut cell = value.clone();
                if rng.bool() {
                    cell[rng.usize(..width)] ^= 1 << rng.u8(..8);
                }
                cells.extend(cell);
            }
            let mut want = vec![0u64; words_for(rows)];
            for (i, cell) in cells.chunks_exact(width).enumerate() {
                want[i >> 6] |= ((cell == value.as_slice()) as u64) << (i & 63);
            }
            set += want.iter().map(|w| w.count_ones() as usize).sum::<usize>();
            for simd in Simd::runnable() {
                let mut out = vec![u64::MAX; words_for(rows)];
                fixed_eq(simd, &cells, width, &value, &mut out);
                assert_eq!(out, want, "{simd:?} width {width}");
            }
        }
        assert!(set > 50_000, "only {set} cells matched");
    }

    #[test]
    fn parts_are_found_in_order_inside_one_cell() {
        let mut rng = fastrand::Rng::with_seed(61);
        for _ in 0..400 {
            let cells: Vec<Vec<u8>> =
                (0..rng.usize(..150)).map(|_| (0..rng.usize(..12)).map(|_| *rng.choice(b"ab c").unwrap()).collect()).collect();
            let bytes: Vec<u8> = cells.concat();
            let ends: Vec<u32> = cells.iter().scan(0, |at, c| { *at += c.len() as u32; Some(*at) }).collect();
            let strings = Strings::new(&bytes, &ends).unwrap();
            let parts: Vec<Vec<u8>> =
                (0..rng.usize(..4)).map(|_| (0..rng.usize(..4)).map(|_| *rng.choice(b"ab c").unwrap()).collect()).collect();
            let parts: Vec<&[u8]> = parts.iter().map(|p| &p[..]).collect();
            let want: Vec<bool> = cells
                .iter()
                .map(|c| {
                    let mut c = &c[..];
                    parts.iter().all(|p| match find_scalar(c, p) {
                        Some(at) => { c = &c[at + p.len()..]; true }
                        None => false,
                    })
                })
                .collect();
            for simd in Simd::runnable() {
                let mut got = vec![u64::MAX; words_for(cells.len())];
                strings.contains_in_order(simd, &parts, &mut got);
                let got: Vec<bool> = (0..cells.len()).map(|i| got[i / 64] >> (i % 64) & 1 == 1).collect();
                assert_eq!(got, want, "{simd:?} {parts:?} in {cells:?}");
            }
        }
    }
}
