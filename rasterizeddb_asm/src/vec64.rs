//! Columns of 64-bit integers held as such: arithmetic, values taken at
//! chosen rows, and a keep mask turned into the rows it keeps.
//!
//! The arithmetic does not look for overflow. A caller first bounds it
//! from the columns' largest magnitudes ([`max_abs`]) and goes another way
//! when the bound does not fit, so the loops have no branch in them.

use crate::{Level, Simd};

/// Functions whose body is one plain loop, compiled once for each level:
/// the compiler writes the vectors, with the level's own registers and
/// instructions (the 64-bit multiply of AVX-512DQ among them).
macro_rules! each_level {
    ($( $(#[$doc:meta])* pub fn $name:ident($($arg:ident: $ty:ty),* $(,)?) $(-> $ret:ty)? $body:block )*) => {$(
        $(#[$doc])*
        pub fn $name(simd: Simd, $($arg: $ty),*) $(-> $ret)? {
            #[inline(always)]
            fn plain($($arg: $ty),*) $(-> $ret)? $body
            #[cfg(target_arch = "x86_64")]
            {
                #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq,avx2,bmi1,bmi2,popcnt")]
                fn avx512($($arg: $ty),*) $(-> $ret)? {
                    plain($($arg),*)
                }
                #[target_feature(enable = "avx2,bmi1,bmi2,popcnt")]
                fn avx2($($arg: $ty),*) $(-> $ret)? {
                    plain($($arg),*)
                }
                // SAFETY: a `Simd` of a level says the processor has it.
                match simd.level() {
                    Level::Avx512 => return unsafe { avx512($($arg),*) },
                    Level::Avx2 => return unsafe { avx2($($arg),*) },
                    Level::Scalar => {}
                }
            }
            let _ = simd;
            plain($($arg),*)
        }
    )*};
}
pub(crate) use each_level;

each_level! {
    /// The largest magnitude in `x`; 0 of no values.
    pub fn max_abs(x: &[i64]) -> u64 {
        let (mut lo, mut hi) = (0i64, 0i64);
        for v in x {
            lo = lo.min(*v);
            hi = hi.max(*v);
        }
        lo.unsigned_abs().max(hi.unsigned_abs())
    }

    /// The least and the greatest value; `(i64::MAX, i64::MIN)` of none.
    pub fn min_max(x: &[i64]) -> (i64, i64) {
        x.iter().fold((i64::MAX, i64::MIN), |(lo, hi), v| (lo.min(*v), hi.max(*v)))
    }

    /// `x[i] * y[i]`, wrapping.
    pub fn mul(x: &[i64], y: &[i64], out: &mut [i64]) {
        assert!(x.len() == y.len() && x.len() == out.len(), "columns of one length");
        for ((o, x), y) in out.iter_mut().zip(x).zip(y) {
            *o = x.wrapping_mul(*y);
        }
    }

    /// `x[i] * a + y[i] * b`, wrapping: two columns brought to one scale
    /// and added, or subtracted with `b` negative.
    pub fn add_scaled(x: &[i64], a: i64, y: &[i64], b: i64, out: &mut [i64]) {
        assert!(x.len() == y.len() && x.len() == out.len(), "columns of one length");
        if a == 1 && b == 1 {
            for ((o, x), y) in out.iter_mut().zip(x).zip(y) {
                *o = x.wrapping_add(*y);
            }
        } else if a == 1 && b == -1 {
            for ((o, x), y) in out.iter_mut().zip(x).zip(y) {
                *o = x.wrapping_sub(*y);
            }
        } else {
            for ((o, x), y) in out.iter_mut().zip(x).zip(y) {
                *o = x.wrapping_mul(a).wrapping_add(y.wrapping_mul(b));
            }
        }
    }

    /// `x[i] * a + b`, wrapping: a column with a constant.
    pub fn scale_add(x: &[i64], a: i64, b: i64, out: &mut [i64]) {
        assert!(x.len() == out.len(), "columns of one length");
        if a == 1 {
            out.iter_mut().zip(x).for_each(|(o, x)| *o = x.wrapping_add(b));
        } else if a == -1 {
            out.iter_mut().zip(x).for_each(|(o, x)| *o = b.wrapping_sub(*x));
        } else if b == 0 {
            out.iter_mut().zip(x).for_each(|(o, x)| *o = x.wrapping_mul(a));
        } else {
            out.iter_mut().zip(x).for_each(|(o, x)| *o = x.wrapping_mul(a).wrapping_add(b));
        }
    }

    /// One more key column put into each row's number: `at[i]` becomes
    /// `at[i] * span + (x[i] - lo)`, the number of a combination of values
    /// that each lie within `span` of their column's least; -1, for good,
    /// when `x[i]` does not.
    pub fn place(at: &mut [i64], x: &[i64], lo: i64, span: u64) {
        assert!(at.len() == x.len(), "columns of one length");
        for (a, x) in at.iter_mut().zip(x) {
            let d = x.wrapping_sub(lo) as u64;
            let n = a.wrapping_mul(span as i64).wrapping_add(d as i64);
            *a = if (d < span) & (*a >= 0) { n } else { -1 };
        }
    }

    /// `x[i] - lo` in 32 bits, of values known to lie that close to `lo`.
    pub fn narrow(x: &[i64], lo: i64, out: &mut [u32]) {
        assert!(x.len() == out.len(), "columns of one length");
        for (o, x) in out.iter_mut().zip(x) {
            *o = x.wrapping_sub(lo) as u32;
        }
    }

    /// `x` with `with` where `hide` says, so that a loop over the values
    /// needs no look at which of them are NULL.
    pub fn fill_where(x: &[i64], hide: &[bool], with: i64, out: &mut [i64]) {
        assert!(x.len() == hide.len() && x.len() == out.len(), "columns of one length");
        for ((o, x), h) in out.iter_mut().zip(x).zip(hide) {
            *o = if *h { with } else { *x };
        }
    }

    /// [`fill_where`] of floating-point values.
    pub fn fill_where_f64(x: &[f64], hide: &[bool], with: f64, out: &mut [f64]) {
        assert!(x.len() == hide.len() && x.len() == out.len(), "columns of one length");
        for ((o, x), h) in out.iter_mut().zip(x).zip(hide) {
            *o = if *h { with } else { *x };
        }
    }

    /// How many of `x` are true.
    pub fn count_true(x: &[bool]) -> usize {
        // (Bytes added in bytes, which 255 of them cannot overflow.)
        x.chunks(255).map(|c| c.iter().fold(0u8, |n, b| n + *b as u8) as usize).sum()
    }

    /// Whether each bit of `words` is clear, from the first on.
    pub fn clear_bits(words: &[u64], out: &mut [bool]) {
        assert!(words.len() * 64 >= out.len(), "a bit a row");
        for (o, w) in out.chunks_mut(64).zip(words) {
            for (b, o) in o.chunks_mut(8).zip(w.to_le_bytes()) {
                // Eight copies of the byte, each lane with a bit of its own.
                for (i, b) in b.iter_mut().enumerate() {
                    *b = o & 1 << i == 0;
                }
            }
        }
    }

    /// The sum, wrapping.
    pub fn sum(x: &[i64]) -> i64 {
        x.iter().fold(0i64, |t, v| t.wrapping_add(*v))
    }

    /// `x[i] * y[i]` summed, wrapping.
    pub fn dot(x: &[i64], y: &[i64]) -> i64 {
        assert!(x.len() == y.len(), "columns of one length");
        x.iter().zip(y).fold(0i64, |t, (x, y)| t.wrapping_add(x.wrapping_mul(*y)))
    }
}

/// Bit `i` of `out` set when `x[i]` compares so with `k`; the bits past the
/// last value are zero.
///
/// # Panics
/// When `out` has no word for every 64 values.
pub fn compare(simd: Simd, x: &[i64], op: crate::select::Cmp, k: i64, out: &mut [u64]) {
    // SAFETY: the same memory as the bytes of its integers, which any bit
    // pattern is.
    #[cfg(target_endian = "little")]
    let cells = unsafe { std::slice::from_raw_parts(x.as_ptr() as *const u8, std::mem::size_of_val(x)) };
    #[cfg(target_endian = "little")]
    crate::cmp::value_i64(simd, cells, k, op, out);
    #[cfg(target_endian = "big")]
    {
        let _ = simd;
        out[..x.len().div_ceil(64)].fill(0);
        x.iter().enumerate().for_each(|(i, v)| out[i / 64] |= (op.holds(v.cmp(&k)) as u64) << (i % 64));
    }
}

/// [`compare`] of two columns, row by row.
///
/// # Panics
/// When the lengths differ, or `out` has no word for every 64 values.
pub fn compare_cols(simd: Simd, x: &[i64], op: crate::select::Cmp, y: &[i64], out: &mut [u64]) {
    assert!(x.len() == y.len(), "columns of one length");
    #[cfg(target_endian = "little")]
    {
        // SAFETY: the same memory as the bytes of its integers.
        let cells = |x: &[i64]| unsafe { std::slice::from_raw_parts(x.as_ptr() as *const u8, std::mem::size_of_val(x)) };
        crate::cmp::cols_i64(simd, cells(x), cells(y), op, out);
    }
    #[cfg(target_endian = "big")]
    {
        let _ = simd;
        out[..x.len().div_ceil(64)].fill(0);
        x.iter().zip(y).enumerate().for_each(|(i, (a, b))| out[i / 64] |= (op.holds(a.cmp(b)) as u64) << (i % 64));
    }
}

macro_rules! takes {
    ($( $(#[$doc:meta])* $name:ident, $ty:ty, $avx512:ident, $avx2:ident, $lanes512:literal, $lanes2:literal );* $(;)?) => {$(
        $(#[$doc])*
        ///
        /// # Panics
        /// When an index is outside `values`, or the lengths differ.
        pub fn $name(simd: Simd, values: &[$ty], idx: &[u32], out: &mut [$ty]) {
            assert!(idx.len() == out.len(), "a place for every index");
            let mut done = 0usize;
            #[cfg(target_arch = "x86_64")]
            if simd.level() >= Level::Avx2 && values.len() <= i32::MAX as usize {
                assert!(largest(simd, idx).is_none_or(|m| (m as usize) < values.len()), "an index outside the column");
                // SAFETY: a `Simd` of a level says the processor has it;
                // every index is inside `values` and below 2^31, and each
                // step has its lanes' indexes and places.
                unsafe {
                    if simd.level() == Level::Avx512 {
                        done = idx.len() / $lanes512 * $lanes512;
                        x86::$avx512(values.as_ptr(), &idx[..done], out.as_mut_ptr());
                    } else {
                        done = idx.len() / $lanes2 * $lanes2;
                        x86::$avx2(values.as_ptr(), &idx[..done], out.as_mut_ptr());
                    }
                }
            }
            let _ = simd;
            for (o, i) in out[done..].iter_mut().zip(&idx[done..]) {
                *o = values[*i as usize];
            }
        }
    )*};
}

takes! {
    /// `values[idx[i]]` for every `i`: rows taken from a column, or codes
    /// looked up in a dictionary.
    take_i64, i64, take_i64_avx512, take_i64_avx2, 8, 4;
    /// [`take_i64`] of 32-bit values: codes taken at rows, or combinations
    /// of codes looked up in a table of groups.
    take_u32, u32, take_u32_avx512, take_u32_avx2, 16, 8;
}

/// Whether every value is larger than the one before it.
pub fn ascending(simd: Simd, x: &[i64]) -> bool {
    let Some(n) = x.len().checked_sub(1) else { return true };
    let mut bits = [0u64; 64];
    x[..n].chunks(4096).zip(x[1..].chunks(4096)).all(|(a, b)| {
        let words = a.len().div_ceil(64);
        compare_cols(simd, a, crate::select::Cmp::Lt, b, &mut bits[..words]);
        bits[..words].iter().map(|w| w.count_ones() as usize).sum::<usize>() == a.len()
    })
}

/// A vector of `n` values that `fill` writes, its memory not cleared first.
///
/// # Safety
/// `fill` writes every value of the slice it is given, and reads none
/// before it wrote it.
#[inline(always)]
pub unsafe fn written<T: Copy>(n: usize, fill: impl FnOnce(&mut [T])) -> Vec<T> {
    let mut out = Vec::new();
    // SAFETY: the caller's promise.
    unsafe { write_over(&mut out, n, fill) };
    out
}

/// [`written`] into a vector whose values are no longer wanted.
///
/// # Safety
/// As [`written`].
#[inline(always)]
pub unsafe fn write_over<T: Copy>(out: &mut Vec<T>, n: usize, fill: impl FnOnce(&mut [T])) {
    out.clear();
    out.reserve(n);
    // SAFETY: room for `n` values was just made and `fill` writes them all;
    // the length is set after it did, so a panic in it leaves none.
    unsafe {
        fill(std::slice::from_raw_parts_mut(out.as_mut_ptr(), n));
        out.set_len(n);
    }
}

/// The largest of `idx`; `None` of none.
pub fn largest(simd: Simd, idx: &[u32]) -> Option<u32> {
    each_level! {
        pub fn most(x: &[u32]) -> u32 {
            x.iter().fold(0, |m, v| m.max(*v))
        }
    }
    (!idx.is_empty()).then(|| most(simd, idx))
}

/// [`crate::bits::mask_positions`] written eight or sixteen rows at a time:
/// the positions of the set bits below `limit`, lowest first, appended.
pub fn positions(simd: Simd, words: &[u64], limit: usize, out: &mut Vec<u32>) {
    #[cfg(target_arch = "x86_64")]
    if simd.level() == Level::Avx512 {
        let whole = (limit / 64).min(words.len());
        let kept: usize = words[..whole].iter().map(|w| w.count_ones() as usize).sum();
        // Each step stores sixteen lanes and advances by those kept.
        out.reserve(kept + 16);
        // SAFETY: a `Simd` of this level says the processor has AVX-512;
        // the positions of `whole` words, and the sixteen lanes the last
        // store writes from its place, fit what was reserved.
        unsafe {
            let at = out.len();
            x86::positions_avx512(&words[..whole], out.as_mut_ptr().add(at));
            out.set_len(at + kept);
        }
        if whole < words.len() && limit % 64 != 0 {
            let mut w = words[whole] & ((1u64 << (limit % 64)) - 1);
            while w != 0 {
                out.push((whole * 64) as u32 + w.trailing_zeros());
                w &= w - 1;
            }
        }
        return;
    }
    #[cfg(target_arch = "x86_64")]
    if simd.level() == Level::Avx2 {
        let whole = (limit / 64).min(words.len());
        let kept: usize = words[..whole].iter().map(|w| w.count_ones() as usize).sum();
        out.reserve(kept + 8);
        // SAFETY: as above, with eight lanes a store.
        unsafe {
            let at = out.len();
            x86::positions_avx2(&words[..whole], out.as_mut_ptr().add(at));
            out.set_len(at + kept);
        }
        if whole < words.len() && limit % 64 != 0 {
            let mut w = words[whole] & ((1u64 << (limit % 64)) - 1);
            while w != 0 {
                out.push((whole * 64) as u32 + w.trailing_zeros());
                w &= w - 1;
            }
        }
        return;
    }
    let _ = simd;
    crate::bits::mask_positions(words, limit, out);
}

/// For each mask of eight lanes, the lanes set, lowest first: AVX2 has no
/// compress, and a shuffle by this is one.
#[cfg(target_arch = "x86_64")]
pub(crate) static KEPT: [[u8; 8]; 256] = {
    let mut t = [[0u8; 8]; 256];
    let mut m = 0;
    while m < 256 {
        let (mut lane, mut n) = (0, 0);
        while lane < 8 {
            if m >> lane & 1 == 1 {
                t[m][n] = lane;
                n += 1;
            }
            lane += 1;
        }
        m += 1;
    }
    t
};

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::KEPT;
    use std::arch::x86_64::*;

    /// # Safety
    /// Room at `out` for every set bit of `words` and seven more.
    #[target_feature(enable = "avx2,popcnt")]
    pub unsafe fn positions_avx2(words: &[u64], out: *mut u32) {
        let mut at = 0usize;
        for (w, word) in words.iter().enumerate() {
            if *word == 0 {
                continue;
            }
            for q in 0..8 {
                let m = (word >> (q * 8)) as u8;
                // SAFETY: at most seven lanes past the kept ones.
                unsafe {
                    let lanes = _mm256_cvtepu8_epi32(_mm_loadl_epi64(KEPT[m as usize].as_ptr() as *const __m128i));
                    let rows = _mm256_add_epi32(lanes, _mm256_set1_epi32((w * 64 + q * 8) as i32));
                    _mm256_storeu_si256(out.add(at) as *mut __m256i, rows);
                }
                at += m.count_ones() as usize;
            }
        }
    }

    /// # Safety
    /// `idx.len()` a multiple of 8, every index inside the `values` it
    /// points at and below 2^31, and a place at `out` for each.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn take_i64_avx512(values: *const i64, idx: &[u32], out: *mut i64) {
        for (k, i) in idx.chunks_exact(8).enumerate() {
            // SAFETY: eight indexes the caller vouches for.
            unsafe {
                let i = _mm256_loadu_si256(i.as_ptr() as *const __m256i);
                _mm512_storeu_si512(out.add(k * 8) as *mut _, _mm512_i32gather_epi64::<8>(i, values as *const _));
            }
        }
    }

    /// # Safety
    /// As [`take_i64_avx512`], `idx.len()` a multiple of 4.
    #[target_feature(enable = "avx2")]
    pub unsafe fn take_i64_avx2(values: *const i64, idx: &[u32], out: *mut i64) {
        for (k, i) in idx.chunks_exact(4).enumerate() {
            // SAFETY: four indexes the caller vouches for.
            unsafe {
                let i = _mm_loadu_si128(i.as_ptr() as *const __m128i);
                _mm256_storeu_si256(out.add(k * 4) as *mut __m256i, _mm256_i32gather_epi64::<8>(values, i));
            }
        }
    }

    /// # Safety
    /// As [`take_i64_avx512`], `idx.len()` a multiple of 16.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn take_u32_avx512(values: *const u32, idx: &[u32], out: *mut u32) {
        for (k, i) in idx.chunks_exact(16).enumerate() {
            // SAFETY: sixteen indexes the caller vouches for.
            unsafe {
                let i = _mm512_loadu_si512(i.as_ptr() as *const _);
                _mm512_storeu_si512(out.add(k * 16) as *mut _, _mm512_i32gather_epi32::<4>(i, values as *const _));
            }
        }
    }

    /// # Safety
    /// As [`take_i64_avx512`], `idx.len()` a multiple of 8.
    #[target_feature(enable = "avx2")]
    pub unsafe fn take_u32_avx2(values: *const u32, idx: &[u32], out: *mut u32) {
        for (k, i) in idx.chunks_exact(8).enumerate() {
            // SAFETY: eight indexes the caller vouches for.
            unsafe {
                let i = _mm256_loadu_si256(i.as_ptr() as *const __m256i);
                _mm256_storeu_si256(out.add(k * 8) as *mut __m256i, _mm256_i32gather_epi32::<4>(values as *const i32, i));
            }
        }
    }

    /// # Safety
    /// Room at `out` for every set bit of `words` and fifteen more.
    #[target_feature(enable = "avx512f,popcnt")]
    pub unsafe fn positions_avx512(words: &[u64], out: *mut u32) {
        let mut row = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        let next = _mm512_set1_epi32(16);
        let mut at = 0usize;
        for w in words {
            for q in 0..4 {
                let m = (w >> (q * 16)) as u16;
                // Compressed in the register and stored whole: the store of
                // only the kept lanes is slow on some processors.
                // SAFETY: at most fifteen lanes past the kept ones.
                unsafe { _mm512_storeu_si512(out.add(at) as *mut _, _mm512_maskz_compress_epi32(m, row)) };
                at += m.count_ones() as usize;
                row = _mm512_add_epi32(row, next);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(rng: &mut fastrand::Rng, n: usize) -> Vec<i64> {
        (0..n).map(|_| if rng.bool() { rng.i64(-100_000..100_000) } else { rng.i64(..) }).collect()
    }

    #[test]
    fn arithmetic_is_the_plain_loops() {
        let mut rng = fastrand::Rng::with_seed(31);
        for n in (0..40).chain([1000]) {
            let (x, y) = (column(&mut rng, n), column(&mut rng, n));
            for (a, b) in [(1, 1), (1, -1), (10, 1), (-1, 100), (7, 0), (rng.i64(..), rng.i64(..))] {
                for simd in Simd::runnable() {
                    let zip = |f: &dyn Fn(i64, i64) -> i64| x.iter().zip(&y).map(|(x, y)| f(*x, *y)).collect::<Vec<_>>();
                    let mut got = vec![0; n];
                    mul(simd, &x, &y, &mut got);
                    assert_eq!(got, zip(&|x, y| x.wrapping_mul(y)), "{simd:?}");
                    add_scaled(simd, &x, a, &y, b, &mut got);
                    assert_eq!(got, zip(&|x, y| x.wrapping_mul(a).wrapping_add(y.wrapping_mul(b))), "{simd:?} {a} {b}");
                    scale_add(simd, &x, a, b, &mut got);
                    assert_eq!(got, zip(&|x, _| x.wrapping_mul(a).wrapping_add(b)), "{simd:?} {a} {b}");
                    assert_eq!(sum(simd, &x), x.iter().fold(0, |t: i64, v| t.wrapping_add(*v)));
                    assert_eq!(dot(simd, &x, &y), zip(&|x, y| x.wrapping_mul(y)).iter().fold(0, |t: i64, v| t.wrapping_add(*v)));
                    let want = (x.iter().min().copied().unwrap_or(i64::MAX), x.iter().max().copied().unwrap_or(i64::MIN));
                    assert_eq!(min_max(simd, &x), want);
                    assert_eq!(max_abs(simd, &x), x.iter().map(|v| v.unsigned_abs()).max().unwrap_or(0));
                }
            }
        }
        assert_eq!(max_abs(Simd::detect(), &[i64::MIN, 5]), 1 << 63);
    }

    #[test]
    fn hidden_values_are_filled_and_bits_spread() {
        let mut rng = fastrand::Rng::with_seed(47);
        for n in (0..70).chain([255, 256, 700, 2048]) {
            let x = column(&mut rng, n);
            let hide: Vec<bool> = (0..n).map(|_| rng.u8(..4) == 0).collect();
            let mut words = vec![0u64; n.div_ceil(64)];
            hide.iter().enumerate().for_each(|(i, h)| words[i / 64] |= (!*h as u64) << (i % 64));
            for simd in Simd::runnable() {
                let mut got = vec![1; n];
                fill_where(simd, &x, &hide, -7, &mut got);
                assert_eq!(got, x.iter().zip(&hide).map(|(x, h)| if *h { -7 } else { *x }).collect::<Vec<_>>());
                let f: Vec<f64> = x.iter().map(|x| *x as f64).collect();
                let mut floats = vec![1.0; n];
                fill_where_f64(simd, &f, &hide, 0.5, &mut floats);
                assert_eq!(floats, f.iter().zip(&hide).map(|(x, h)| if *h { 0.5 } else { *x }).collect::<Vec<_>>());
                assert_eq!(count_true(simd, &hide), hide.iter().filter(|h| **h).count());
                assert_eq!(count_true(simd, &vec![true; n]), n);
                let mut spread = vec![false; n];
                clear_bits(simd, &words, &mut spread);
                assert_eq!(spread, hide, "{simd:?} {n}");
            }
        }
    }

    #[test]
    fn comparisons_are_the_integers_own() {
        use crate::select::Cmp;
        let mut rng = fastrand::Rng::with_seed(34);
        for n in [0usize, 1, 64, 65, 333] {
            let (x, y): (Vec<i64>, Vec<i64>) = (0..n).map(|_| (rng.i64(-5..5), rng.i64(-5..5))).unzip();
            for op in [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge] {
                for simd in Simd::runnable() {
                    let (mut a, mut b) = (vec![u64::MAX; n.div_ceil(64)], vec![u64::MAX; n.div_ceil(64)]);
                    compare(simd, &x, op, 2, &mut a);
                    compare_cols(simd, &x, op, &y, &mut b);
                    for i in 0..n.div_ceil(64) * 64 {
                        let bit = |w: &[u64]| w[i / 64] >> (i % 64) & 1 == 1;
                        assert_eq!(bit(&a), i < n && op.holds(x[i].cmp(&2)), "{simd:?} {op:?}");
                        assert_eq!(bit(&b), i < n && op.holds(x[i].cmp(&y[i])), "{simd:?} {op:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn rows_are_taken_in_the_order_asked() {
        let mut rng = fastrand::Rng::with_seed(32);
        for n in [1usize, 5, 1000] {
            let x = column(&mut rng, n);
            let y: Vec<u32> = x.iter().map(|v| *v as u32).collect();
            for len in 0..70 {
                let idx: Vec<u32> = (0..len).map(|_| rng.u32(..n as u32)).collect();
                for simd in Simd::runnable() {
                    let (mut a, mut b) = (vec![0i64; len], vec![0u32; len]);
                    take_i64(simd, &x, &idx, &mut a);
                    take_u32(simd, &y, &idx, &mut b);
                    assert!(a.iter().zip(&idx).all(|(v, i)| *v == x[*i as usize]), "{simd:?}");
                    assert!(b.iter().zip(&idx).all(|(v, i)| *v == y[*i as usize]), "{simd:?}");
                }
            }
        }
    }

    #[test]
    fn an_index_outside_the_column_is_refused() {
        for simd in Simd::runnable() {
            for at in [0usize, 20] {
                let mut idx = vec![0u32; 21];
                idx[at] = 3;
                let run = || take_i64(simd, &[1, 2, 3], &idx, &mut [0; 21]);
                assert!(std::panic::catch_unwind(run).is_err(), "{simd:?}");
            }
        }
    }

    #[test]
    fn positions_are_those_of_the_plain_loop() {
        let mut rng = fastrand::Rng::with_seed(33);
        for _ in 0..500 {
            let words: Vec<u64> = (0..rng.usize(..6))
                .map(|_| match rng.u8(..4) {
                    0 => u64::MAX,
                    1 => 0,
                    _ => rng.u64(..) & rng.u64(..),
                })
                .collect();
            let limit = rng.usize(..=words.len() * 64 + 3);
            let mut want = vec![9];
            crate::bits::mask_positions(&words, limit, &mut want);
            for simd in Simd::runnable() {
                let mut got = vec![9];
                positions(simd, &words, limit, &mut got);
                assert_eq!(got, want, "{simd:?} limit {limit}");
            }
        }
    }

    #[test]
    fn narrowed_values_are_distances() {
        for lo in [i64::MIN, -5, 0, 1 << 40, i64::MAX - u32::MAX as i64] {
            for n in [0usize, 1, 7, 8, 9, 16, 31, 1000] {
                let want: Vec<u32> = (0..n as u32).map(|i| i.wrapping_mul(0x9E37_79B9)).chain([0, u32::MAX]).collect();
                let x: Vec<i64> = want.iter().map(|d| lo + *d as i64).collect();
                for simd in Simd::runnable() {
                    let mut got = vec![7u32; x.len()];
                    narrow(simd, &x, lo, &mut got);
                    assert_eq!(got, want, "{simd:?} from {lo}");
                }
            }
        }
    }

    #[test]
    fn ascending_is_strict() {
        for n in [0usize, 1, 2, 64, 65, 4096, 4097, 4098, 9000] {
            let mut x: Vec<i64> = (0..n as i64).map(|i| i * 3 - 50).collect();
            for simd in Simd::runnable() {
                assert!(ascending(simd, &x));
            }
            if n > 1 {
                for at in [1, n / 2 + 1, n - 1].into_iter().filter(|a| *a < n) {
                    let was = std::mem::replace(&mut x[at], (at as i64 - 1) * 3 - 50);
                    for simd in Simd::runnable() {
                        assert!(!ascending(simd, &x), "{n} values, one again at {at}");
                    }
                    x[at] = was;
                }
            }
        }
    }

    #[test]
    fn combinations_have_their_own_numbers() {
        let mut rng = fastrand::Rng::with_seed(17);
        let n = 1000;
        let (a, b): (Vec<i64>, Vec<i64>) = (0..n).map(|_| (rng.i64(-12..15), rng.i64(95..330))).unzip();
        for simd in Simd::runnable() {
            let mut at = vec![0i64; n];
            place(simd, &mut at, &a, -10, 20);
            place(simd, &mut at, &b, 100, 200);
            for i in 0..n {
                let inside = (-10..10).contains(&a[i]) && (100..300).contains(&b[i]);
                assert_eq!(at[i], if inside { (a[i] + 10) * 200 + b[i] - 100 } else { -1 });
            }
        }
    }
}
