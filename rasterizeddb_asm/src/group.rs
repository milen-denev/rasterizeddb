//! Sums and counts by group, when the groups are few.
//!
//! A row at a time, each row adds to its group's total and waits for the
//! row before it that did: with four groups that is nearly every row. Here
//! the groups come first. [`masks`] gives each group a bit mask of its
//! rows, once for a batch, and [`sum_where`] adds a column's lanes under
//! each mask, so eight rows are one masked addition per group and the
//! masks serve every aggregate of the query. A count is the mask's bits.

use crate::vec64::each_level;
use crate::{Level, Simd};

/// The most groups [`masks`] is worth running for.
pub const MOST: usize = 16;

/// Bit `i` of `out[g * words..]` set when `gid[i] == g`, for each of
/// `groups`, where `words` is `gid.len().div_ceil(64)`.
///
/// # Panics
/// When `out` is not `groups * words` long.
pub fn masks(simd: Simd, gid: &[u32], groups: usize, out: &mut [u64]) {
    let words = gid.len().div_ceil(64);
    assert!(out.len() == groups * words, "a word for every 64 rows of each group");
    #[cfg(not(target_arch = "x86_64"))]
    let done = 0usize;
    #[cfg(target_arch = "x86_64")]
    let mut done = gid.len() / 64;
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: a `Simd` of a level says the processor has it; `done`
        // whole words of rows, and as many words of each group's mask.
        unsafe {
            match simd.level() {
                Level::Avx512 => x86::masks_avx512(gid.as_ptr(), done, groups, words, out.as_mut_ptr()),
                Level::Avx2 => x86::masks_avx2(gid.as_ptr(), done, groups, words, out.as_mut_ptr()),
                Level::Scalar => done = 0,
            }
        }
    }
    let _ = simd;
    for g in 0..groups {
        out[g * words + done..(g + 1) * words].fill(0);
    }
    for (i, g) in gid.iter().enumerate().skip(done * 64) {
        if (*g as usize) < groups {
            out[*g as usize * words + i / 64] |= 1 << (i % 64);
        }
    }
}

/// The sum, wrapping, of the values whose bit in `mask` is set.
///
/// # Panics
/// When `mask` has no bit for some value.
pub fn sum_where(simd: Simd, x: &[i64], mask: &[u64]) -> i64 {
    assert!(mask.len() * 64 >= x.len(), "a bit for every value");
    #[cfg(not(target_arch = "x86_64"))]
    let (mut t, done) = (0i64, 0usize);
    #[cfg(target_arch = "x86_64")]
    let (mut t, done) = {
        let done = x.len() / 64;
        // SAFETY: a `Simd` of a level says the processor has it; `done`
        // whole words of values and of mask.
        unsafe {
            match simd.level() {
                Level::Avx512 => (x86::sum_where_avx512(x.as_ptr(), &mask[..done]), done),
                Level::Avx2 => (x86::sum_where_avx2(x.as_ptr(), &mask[..done]), done),
                Level::Scalar => (0, 0),
            }
        }
    };
    let _ = simd;
    for (i, v) in x.iter().enumerate().skip(done * 64) {
        t = t.wrapping_add(v & -((mask[i / 64] >> (i % 64) & 1) as i64));
    }
    t
}

each_level! {
    /// `at[i] = at[i] * size + codes[i]`, wrapping: rows' positions among
    /// the combinations of several columns' codes, a column at a time.
    pub fn combine(at: &mut [u32], size: u32, codes: &[u32]) {
        assert!(at.len() == codes.len(), "columns of one length");
        for (a, c) in at.iter_mut().zip(codes) {
            *a = a.wrapping_mul(size).wrapping_add(*c);
        }
    }

    /// How many bits of `mask` are set.
    pub fn count(mask: &[u64]) -> u64 {
        mask.iter().map(|w| w.count_ones() as u64).sum()
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    /// # Safety
    /// `done * 64` readable ids, and `done` words from `out + g * words`
    /// for each group.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn masks_avx512(gid: *const u32, done: usize, groups: usize, words: usize, out: *mut u64) {
        for w in 0..done {
            // SAFETY: the caller's ids and words, one word at a time.
            unsafe {
                let load = |q: usize| _mm512_loadu_si512(gid.add(w * 64 + q * 16) as *const _);
                let v = [load(0), load(1), load(2), load(3)];
                for g in 0..groups {
                    let k = _mm512_set1_epi32(g as i32);
                    let m = |q: usize| (_mm512_cmpeq_epi32_mask(v[q], k) as u64) << (q * 16);
                    *out.add(g * words + w) = m(0) | m(1) | m(2) | m(3);
                }
            }
        }
    }

    /// # Safety
    /// As [`masks_avx512`].
    #[target_feature(enable = "avx2")]
    pub unsafe fn masks_avx2(gid: *const u32, done: usize, groups: usize, words: usize, out: *mut u64) {
        for w in 0..done {
            // SAFETY: the caller's ids and words, one word at a time.
            unsafe {
                let load = |q: usize| _mm256_loadu_si256(gid.add(w * 64 + q * 8) as *const __m256i);
                let v: [__m256i; 8] = [load(0), load(1), load(2), load(3), load(4), load(5), load(6), load(7)];
                for g in 0..groups {
                    let k = _mm256_set1_epi32(g as i32);
                    let mut bits = 0u64;
                    for (q, v) in v.iter().enumerate() {
                        let m = _mm256_movemask_ps(_mm256_castsi256_ps(_mm256_cmpeq_epi32(*v, k)));
                        bits |= (m as u32 as u64) << (q * 8);
                    }
                    *out.add(g * words + w) = bits;
                }
            }
        }
    }

    /// # Safety
    /// `mask.len() * 64` readable values.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn sum_where_avx512(x: *const i64, mask: &[u64]) -> i64 {
        // Four totals, so that no addition waits for the one before it.
        let mut t = [_mm512_setzero_si512(); 4];
        for (w, m) in mask.iter().enumerate() {
            for q in 0..8 {
                // SAFETY: eight of the caller's values.
                let v = unsafe { _mm512_loadu_si512(x.add(w * 64 + q * 8) as *const _) };
                t[q % 4] = _mm512_mask_add_epi64(t[q % 4], (m >> (q * 8)) as u8, t[q % 4], v);
            }
        }
        _mm512_reduce_add_epi64(_mm512_add_epi64(_mm512_add_epi64(t[0], t[1]), _mm512_add_epi64(t[2], t[3])))
    }

    /// # Safety
    /// As [`sum_where_avx512`].
    #[target_feature(enable = "avx2")]
    pub unsafe fn sum_where_avx2(x: *const i64, mask: &[u64]) -> i64 {
        let bit = _mm256_setr_epi64x(1, 2, 4, 8);
        let mut t = [_mm256_setzero_si256(); 4];
        for (w, m) in mask.iter().enumerate() {
            if *m == 0 {
                continue;
            }
            for q in 0..16 {
                // SAFETY: four of the caller's values.
                let v = unsafe { _mm256_loadu_si256(x.add(w * 64 + q * 4) as *const __m256i) };
                let m = _mm256_set1_epi64x((m >> (q * 4)) as i64);
                let keep = _mm256_cmpeq_epi64(_mm256_and_si256(m, bit), bit);
                t[q % 4] = _mm256_add_epi64(t[q % 4], _mm256_and_si256(v, keep));
            }
        }
        let t = _mm256_add_epi64(_mm256_add_epi64(t[0], t[1]), _mm256_add_epi64(t[2], t[3]));
        let t = _mm_add_epi64(_mm256_castsi256_si128(t), _mm256_extracti128_si256::<1>(t));
        _mm_cvtsi128_si64(t).wrapping_add(_mm_extract_epi64::<1>(t))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_group_gets_its_rows_sum_and_count() {
        let mut rng = fastrand::Rng::with_seed(41);
        for n in [0usize, 1, 63, 64, 65, 700, 4096] {
            for groups in [1usize, 2, 4, 7, MOST] {
                let gid: Vec<u32> = (0..n).map(|_| rng.u32(..groups as u32)).collect();
                let x: Vec<i64> = (0..n).map(|_| rng.i64(..)).collect();
                let words = n.div_ceil(64);
                for simd in Simd::runnable() {
                    let mut m = vec![u64::MAX; groups * words];
                    masks(simd, &gid, groups, &mut m);
                    for g in 0..groups {
                        let mask = &m[g * words..(g + 1) * words];
                        let rows = || gid.iter().zip(&x).filter(|(k, _)| **k as usize == g);
                        assert_eq!(count(simd, mask), rows().count() as u64, "{simd:?} group {g} of {groups}, {n} rows");
                        let want = rows().fold(0i64, |t, (_, v)| t.wrapping_add(*v));
                        assert_eq!(sum_where(simd, &x, mask), want, "{simd:?} group {g} of {groups}, {n} rows");
                    }
                }
            }
        }
    }

    #[test]
    fn codes_combine_into_positions() {
        for simd in Simd::runnable() {
            let mut at: Vec<u32> = (0..100).map(|i| i % 3).collect();
            let codes: Vec<u32> = (0..100).map(|i| i % 7).collect();
            combine(simd, &mut at, 7, &codes);
            assert!(at.iter().enumerate().all(|(i, a)| *a as usize == (i % 3) * 7 + i % 7));
        }
    }
}
