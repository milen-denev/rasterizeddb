//! Join keys looked up in an array.
//!
//! Keys that lie close together (ids, dates) index an array directly: slot
//! `key - lo` holds the first build row with that key, or [`NONE`]. Eight
//! keys are then one subtraction, one compare that tells which lie inside
//! the array, and one gather of those, with no branch on the outcome.

use crate::{Level, Simd};

/// What an empty slot holds, and what a key with no slot finds.
pub const NONE: u32 = u32::MAX;

#[inline(always)]
fn slot(heads: &[u32], lo: i64, key: i64) -> u32 {
    heads.get(key.wrapping_sub(lo) as u64 as usize).copied().unwrap_or(NONE)
}

/// Each key's slot in `heads`, whose first is key `lo`'s; [`NONE`] for a
/// key outside it.
///
/// # Panics
/// When the lengths differ.
pub fn lookup(simd: Simd, keys: &[i64], lo: i64, heads: &[u32], out: &mut [u32]) {
    assert!(keys.len() == out.len(), "a place for every key");
    #[cfg(not(target_arch = "x86_64"))]
    let done = 0usize;
    #[cfg(target_arch = "x86_64")]
    let mut done = keys.len() / 8;
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: a `Simd` of a level says the processor has it; `done`
        // whole eights of keys and places.
        unsafe {
            match simd.level() {
                Level::Avx512 => x86::lookup_avx512(keys.as_ptr(), done, lo, heads, out.as_mut_ptr()),
                Level::Avx2 => x86::lookup_avx2(keys.as_ptr(), done, lo, heads, out.as_mut_ptr()),
                Level::Scalar => done = 0,
            }
        }
    }
    let _ = simd;
    for (o, k) in out[done * 8..].iter_mut().zip(&keys[done * 8..]) {
        *o = slot(heads, lo, *k);
    }
}

/// Bit `i` of `out` set when key `i` has a slot that is not [`NONE`]; the
/// bits past the last key are zero.
///
/// # Panics
/// When `out` has no word for every 64 keys.
pub fn contains(simd: Simd, keys: &[i64], lo: i64, heads: &[u32], out: &mut [u64]) {
    let words = keys.len().div_ceil(64);
    assert!(out.len() >= words, "a word for every 64 keys");
    let mut found = [NONE; 64];
    for (o, k) in out[..words].iter_mut().zip(keys.chunks(64)) {
        lookup(simd, k, lo, heads, &mut found[..k.len()]);
        *o = some_mask(simd, &found[..k.len()]);
    }
}

/// Bit `i` of `out` set when `set` holds key `i`: bit `key - lo` of the
/// set, thirty-two to a word. The bits past the last key are zero. A key
/// takes one bit here and four bytes in [`contains`], so a set over
/// millions of keys still lies in the cache.
///
/// # Panics
/// When `out` has no word for every 64 keys.
pub fn member(simd: Simd, keys: &[i64], lo: i64, set: &[u32], out: &mut [u64]) {
    let words = keys.len().div_ceil(64);
    assert!(out.len() >= words, "a word for every 64 keys");
    for (o, k) in out[..words].iter_mut().zip(keys.chunks(64)) {
        #[cfg(target_arch = "x86_64")]
        if k.len() == 64 {
            // SAFETY: a `Simd` of a level says the processor has it; 64
            // keys.
            match simd.level() {
                Level::Avx512 => {
                    *o = unsafe { x86::member_avx512(k.as_ptr(), lo, set) };
                    continue;
                }
                Level::Avx2 => {
                    *o = unsafe { x86::member_avx2(k.as_ptr(), lo, set) };
                    continue;
                }
                Level::Scalar => {}
            }
        }
        *o = k.iter().enumerate().fold(0, |m, (i, k)| {
            let at = k.wrapping_sub(lo) as u64;
            let word = set.get((at >> 5) as usize).copied().unwrap_or(0);
            m | ((word >> (at & 31) & 1) as u64) << i
        });
    }
    let _ = simd;
}

/// Bit `i` set when `heads[i]` is not [`NONE`], of at most 64.
fn some_mask(simd: Simd, heads: &[u32]) -> u64 {
    #[cfg(target_arch = "x86_64")]
    if heads.len() == 64 {
        // SAFETY: a `Simd` of a level says the processor has it; 64 heads.
        match simd.level() {
            Level::Avx512 => return unsafe { x86::some_mask_avx512(heads.as_ptr()) },
            Level::Avx2 => return unsafe { x86::some_mask_avx2(heads.as_ptr()) },
            Level::Scalar => {}
        }
    }
    let _ = simd;
    heads.iter().enumerate().fold(0, |m, (i, h)| m | ((*h != NONE) as u64) << i)
}

/// The rows that found something: for every head that is not [`NONE`], its
/// position appended to `rows` and the head itself to `found`, in order.
pub fn hits(simd: Simd, heads: &[u32], rows: &mut Vec<u32>, found: &mut Vec<u32>) {
    let mut done = 0usize;
    #[cfg(target_arch = "x86_64")]
    if simd.level() == Level::Avx512 {
        done = heads.len() / 16;
        // Each step stores sixteen lanes and advances by those kept.
        rows.reserve(heads.len() + 16);
        found.reserve(heads.len() + 16);
        // SAFETY: a `Simd` of this level says the processor has AVX-512;
        // both have room for every head and a whole store past the last.
        unsafe {
            let (r, f) = (rows.len(), found.len());
            let n = x86::hits_avx512(heads.as_ptr(), done, rows.as_mut_ptr().add(r), found.as_mut_ptr().add(f));
            rows.set_len(r + n);
            found.set_len(f + n);
        }
    }
    #[cfg(target_arch = "x86_64")]
    if simd.level() == Level::Avx2 {
        done = heads.len() / 16;
        rows.reserve(heads.len() + 8);
        found.reserve(heads.len() + 8);
        // SAFETY: as above, with eight lanes a store.
        unsafe {
            let (r, f) = (rows.len(), found.len());
            let n = x86::hits_avx2(heads.as_ptr(), done * 2, rows.as_mut_ptr().add(r), found.as_mut_ptr().add(f));
            rows.set_len(r + n);
            found.set_len(f + n);
        }
    }
    let _ = simd;
    for (i, h) in heads.iter().enumerate().skip(done * 16) {
        if *h != NONE {
            rows.push(i as u32);
            found.push(*h);
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::NONE;
    use std::arch::x86_64::*;

    /// # Safety
    /// `eights * 8` readable keys and writable places.
    #[target_feature(enable = "avx512f,avx512vl")]
    pub unsafe fn lookup_avx512(keys: *const i64, eights: usize, lo: i64, heads: &[u32], out: *mut u32) {
        let lo = _mm512_set1_epi64(lo);
        let len = _mm512_set1_epi64(heads.len() as i64);
        let none = _mm256_set1_epi32(NONE as i32);
        for k in 0..eights {
            // SAFETY: the caller's keys and places; only slots below the
            // array's length are read.
            unsafe {
                let at = _mm512_sub_epi64(_mm512_loadu_si512(keys.add(k * 8) as *const _), lo);
                let inside = _mm512_cmplt_epu64_mask(at, len);
                let h = _mm512_mask_i64gather_epi32::<4>(none, inside, at, heads.as_ptr() as *const _);
                _mm256_storeu_si256(out.add(k * 8) as *mut __m256i, h);
            }
        }
    }

    /// # Safety
    /// As [`lookup_avx512`].
    #[target_feature(enable = "avx2")]
    pub unsafe fn lookup_avx2(keys: *const i64, eights: usize, lo: i64, heads: &[u32], out: *mut u32) {
        let lo = _mm256_set1_epi64x(lo);
        let len = _mm256_set1_epi64x(heads.len() as i64);
        let below_zero = _mm256_setzero_si256();
        let none = _mm_set1_epi32(NONE as i32);
        let pick = _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6);
        for k in 0..eights * 2 {
            // SAFETY: the caller's keys and places; only slots at or above
            // zero and below the array's length are read.
            unsafe {
                let at = _mm256_sub_epi64(_mm256_loadu_si256(keys.add(k * 4) as *const __m256i), lo);
                let inside = _mm256_andnot_si256(_mm256_cmpgt_epi64(below_zero, at), _mm256_cmpgt_epi64(len, at));
                let m = _mm256_castsi256_si128(_mm256_permutevar8x32_epi32(inside, pick));
                let h = _mm256_mask_i64gather_epi32::<4>(none, heads.as_ptr() as *const i32, at, m);
                _mm_storeu_si128(out.add(k * 4) as *mut __m128i, h);
            }
        }
    }

    /// # Safety
    /// 64 readable keys.
    #[target_feature(enable = "avx512f,avx512vl")]
    pub unsafe fn member_avx512(keys: *const i64, lo: i64, set: &[u32]) -> u64 {
        let lo = _mm512_set1_epi64(lo);
        let len = _mm512_set1_epi64(set.len() as i64);
        let one = _mm256_set1_epi32(1);
        (0..8).fold(0, |m, k| {
            // SAFETY: the caller's keys; only words below the set's length
            // are read.
            unsafe {
                let at = _mm512_sub_epi64(_mm512_loadu_si512(keys.add(k * 8) as *const _), lo);
                let word = _mm512_srli_epi64::<5>(at);
                let inside = _mm512_cmplt_epu64_mask(word, len);
                let w = _mm512_mask_i64gather_epi32::<4>(_mm256_setzero_si256(), inside, word, set.as_ptr() as *const _);
                // (A shift by the low five bits alone.)
                let bit = _mm256_sllv_epi32(one, _mm256_and_si256(_mm512_cvtepi64_epi32(at), _mm256_set1_epi32(31)));
                m | (_mm256_test_epi32_mask(w, bit) as u64) << (k * 8)
            }
        })
    }

    /// # Safety
    /// As [`member_avx512`].
    #[target_feature(enable = "avx2")]
    pub unsafe fn member_avx2(keys: *const i64, lo: i64, set: &[u32]) -> u64 {
        let lo = _mm256_set1_epi64x(lo);
        let len = _mm256_set1_epi64x(set.len() as i64);
        let pick = _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6);
        let low = |v| _mm256_castsi256_si128(_mm256_permutevar8x32_epi32(v, pick));
        (0..16).fold(0, |m, k| {
            // SAFETY: the caller's keys; only words below the set's length
            // are read (a word number is never negative: zeros shift in).
            unsafe {
                let at = _mm256_sub_epi64(_mm256_loadu_si256(keys.add(k * 4) as *const __m256i), lo);
                let word = _mm256_srli_epi64::<5>(at);
                let inside = low(_mm256_cmpgt_epi64(len, word));
                let w = _mm256_mask_i64gather_epi32::<4>(_mm_setzero_si128(), set.as_ptr() as *const i32, word, inside);
                // The key's bit moved to the top, where the mask is read.
                let up = _mm_andnot_si128(low(at), _mm_set1_epi32(31));
                m | (_mm_movemask_ps(_mm_castsi128_ps(_mm_sllv_epi32(w, up))) as u64) << (k * 4)
            }
        })
    }

    /// # Safety
    /// 64 readable heads.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn some_mask_avx512(heads: *const u32) -> u64 {
        let none = _mm512_set1_epi32(NONE as i32);
        (0..4).fold(0, |m, q| {
            // SAFETY: sixteen of the 64 heads.
            let v = unsafe { _mm512_loadu_si512(heads.add(q * 16) as *const _) };
            m | (_mm512_cmpneq_epi32_mask(v, none) as u64) << (q * 16)
        })
    }

    /// # Safety
    /// 64 readable heads.
    #[target_feature(enable = "avx2")]
    pub unsafe fn some_mask_avx2(heads: *const u32) -> u64 {
        let none = _mm256_set1_epi32(NONE as i32);
        !(0..8).fold(0, |m, q| {
            // SAFETY: eight of the 64 heads.
            let v = unsafe { _mm256_loadu_si256(heads.add(q * 8) as *const __m256i) };
            m | (_mm256_movemask_ps(_mm256_castsi256_ps(_mm256_cmpeq_epi32(v, none))) as u32 as u64) << (q * 8)
        })
    }

    /// # Safety
    /// `eights * 8` readable heads, and room at `rows` and `found` for
    /// every one that is not `NONE` and seven more. Returns how many.
    #[target_feature(enable = "avx2,popcnt")]
    pub unsafe fn hits_avx2(heads: *const u32, eights: usize, rows: *mut u32, found: *mut u32) -> usize {
        let none = _mm256_set1_epi32(NONE as i32);
        let mut n = 0usize;
        for k in 0..eights {
            // SAFETY: the caller's heads, and its room past the last hit.
            unsafe {
                let v = _mm256_loadu_si256(heads.add(k * 8) as *const __m256i);
                let m = !_mm256_movemask_ps(_mm256_castsi256_ps(_mm256_cmpeq_epi32(v, none))) as u8;
                let lanes = _mm256_cvtepu8_epi32(_mm_loadl_epi64(crate::vec64::KEPT[m as usize].as_ptr() as *const __m128i));
                _mm256_storeu_si256(rows.add(n) as *mut __m256i, _mm256_add_epi32(lanes, _mm256_set1_epi32((k * 8) as i32)));
                _mm256_storeu_si256(found.add(n) as *mut __m256i, _mm256_permutevar8x32_epi32(v, lanes));
                n += m.count_ones() as usize;
            }
        }
        n
    }

    /// # Safety
    /// `sixteens * 16` readable heads, and room at `rows` and `found` for
    /// every one that is not `NONE` and fifteen more. Returns how many.
    #[target_feature(enable = "avx512f,popcnt")]
    pub unsafe fn hits_avx512(heads: *const u32, sixteens: usize, rows: *mut u32, found: *mut u32) -> usize {
        let none = _mm512_set1_epi32(NONE as i32);
        let mut row = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        let next = _mm512_set1_epi32(16);
        let mut n = 0usize;
        for k in 0..sixteens {
            // SAFETY: the caller's heads, and its room past the last hit.
            unsafe {
                let v = _mm512_loadu_si512(heads.add(k * 16) as *const _);
                let m = _mm512_cmpneq_epi32_mask(v, none);
                _mm512_storeu_si512(rows.add(n) as *mut _, _mm512_maskz_compress_epi32(m, row));
                _mm512_storeu_si512(found.add(n) as *mut _, _mm512_maskz_compress_epi32(m, v));
                n += m.count_ones() as usize;
            }
            row = _mm512_add_epi32(row, next);
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_find_their_slot_or_nothing() {
        let mut rng = fastrand::Rng::with_seed(51);
        for (lo, len) in [(0i64, 0usize), (-5, 1), (100, 50), (i64::MIN, 200), (i64::MAX - 10, 11), (-1000, 3000)] {
            let heads: Vec<u32> = (0..len).map(|i| if rng.u8(..3) == 0 { NONE } else { i as u32 * 2 }).collect();
            for n in [0usize, 1, 8, 63, 64, 65, 500] {
                let keys: Vec<i64> = (0..n)
                    .map(|_| match rng.u8(..5) {
                        0 => rng.i64(..),
                        1 => *rng.choice(&[i64::MIN, i64::MAX, lo, lo.wrapping_sub(1), lo.wrapping_add(len as i64)]).unwrap(),
                        _ => lo.wrapping_add(rng.i64(-3..len as i64 + 3)),
                    })
                    .collect();
                let want: Vec<u32> = keys
                    .iter()
                    .map(|k| usize::try_from(*k as i128 - lo as i128).ok().and_then(|i| heads.get(i)).copied().unwrap_or(NONE))
                    .collect();
                for simd in Simd::runnable() {
                    let mut got = vec![7; n];
                    lookup(simd, &keys, lo, &heads, &mut got);
                    assert_eq!(got, want, "{simd:?} {n} keys from {lo}, {len} slots");
                    let mut bits = vec![u64::MAX; n.div_ceil(64)];
                    contains(simd, &keys, lo, &heads, &mut bits);
                    let mut set = vec![0u32; len.div_ceil(32)];
                    heads.iter().enumerate().filter(|(_, h)| **h != NONE).for_each(|(i, _)| set[i / 32] |= 1 << (i % 32));
                    let mut held = vec![u64::MAX; n.div_ceil(64)];
                    member(simd, &keys, lo, &set, &mut held);
                    assert_eq!(held, bits, "{simd:?} {n} keys from {lo}, {len} slots");
                    let (mut rows, mut found) = (vec![1], vec![2]);
                    hits(simd, &want, &mut rows, &mut found);
                    let kept: Vec<usize> = (0..n).filter(|i| want[*i] != NONE).collect();
                    assert!((0..bits.len() * 64).all(|i| (bits[i / 64] >> (i % 64) & 1 == 1) == want.get(i).is_some_and(|h| *h != NONE)));
                    assert_eq!(rows[1..], kept.iter().map(|i| *i as u32).collect::<Vec<_>>()[..], "{simd:?}");
                    assert_eq!(found[1..], kept.iter().map(|i| want[*i]).collect::<Vec<_>>()[..], "{simd:?}");
                }
            }
        }
    }
}
