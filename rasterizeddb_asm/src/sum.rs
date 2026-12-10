//! A column's sum, and its least and greatest value.
//!
//! The cells are one integer type's, as stored, end to end. A sum is exact:
//! it is returned as an `i128`, which no column of 64-bit values a slice
//! can hold comes near.
//!
//! The 32- and 64-bit kernels are written for AVX2; AVX-512 runs the same
//! ones (a column is read at memory speed either way). The 8- and 16-bit
//! types take the plain loop, which the compiler widens and vectorises.

use crate::{Level, Simd};

macro_rules! scalar_kernels {
    ($( $ty:ty, $sum:ident, $min_max:ident );* $(;)?) => {$(
        /// The sum of the cells: the plain loop.
        pub fn $sum(cells: &[u8]) -> i128 {
            const W: usize = std::mem::size_of::<$ty>();
            // In `i64` (`u64`) steps the compiler can vectorise, a block at
            // a time so no step's total can pass its type.
            let mut total = 0i128;
            for block in cells.chunks(W << 12) {
                let mut part = 0i128;
                for cell in block.chunks_exact(W) {
                    part += <$ty>::from_le_bytes(cell.try_into().expect("one cell")) as i128;
                }
                total += part;
            }
            total
        }

        /// The least and the greatest cell, or `None` of no cells: the
        /// plain loop.
        pub fn $min_max(cells: &[u8]) -> Option<($ty, $ty)> {
            const W: usize = std::mem::size_of::<$ty>();
            let mut values = cells.chunks_exact(W).map(|c| <$ty>::from_le_bytes(c.try_into().expect("one cell")));
            let first = values.next()?;
            Some(values.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v))))
        }
    )*};
}

scalar_kernels! {
    i8, sum_i8_scalar, min_max_i8_scalar;
    u8, sum_u8_scalar, min_max_u8_scalar;
    i16, sum_i16_scalar, min_max_i16_scalar;
    u16, sum_u16_scalar, min_max_u16_scalar;
    i32, sum_i32_scalar, min_max_i32_scalar;
    u32, sum_u32_scalar, min_max_u32_scalar;
    i64, sum_i64_scalar, min_max_i64_scalar;
    u64, sum_u64_scalar, min_max_u64_scalar;
}

macro_rules! dispatched {
    ($( $ty:ty, $sum:ident, $sum_scalar:ident, $sum_avx2:ident, $min_max:ident, $min_max_scalar:ident, $min_max_avx2:ident );* $(;)?) => {$(
        /// The sum of the cells. Any bytes past the last whole cell are
        /// not read.
        pub fn $sum(simd: Simd, cells: &[u8]) -> i128 {
            #[cfg(target_arch = "x86_64")]
            if simd.level() >= Level::Avx2 {
                // SAFETY: a `Simd` of this level says the processor has AVX2.
                return unsafe { x86::$sum_avx2(cells) };
            }
            let _ = simd;
            $sum_scalar(cells)
        }

        /// The least and the greatest cell, or `None` of no cells.
        pub fn $min_max(simd: Simd, cells: &[u8]) -> Option<($ty, $ty)> {
            #[cfg(target_arch = "x86_64")]
            if simd.level() >= Level::Avx2 {
                // SAFETY: a `Simd` of this level says the processor has AVX2.
                return unsafe { x86::$min_max_avx2(cells) };
            }
            let _ = simd;
            $min_max_scalar(cells)
        }
    )*};
}

dispatched! {
    i32, sum_i32, sum_i32_scalar, sum_i32_avx2, min_max_i32, min_max_i32_scalar, min_max_i32_avx2;
    u32, sum_u32, sum_u32_scalar, sum_u32_avx2, min_max_u32, min_max_u32_scalar, min_max_u32_avx2;
    i64, sum_i64, sum_i64_scalar, sum_i64_avx2, min_max_i64, min_max_i64_scalar, min_max_i64_avx2;
    u64, sum_u64, sum_u64_scalar, sum_u64_avx2, min_max_u64, min_max_u64_scalar, min_max_u64_avx2;
}

macro_rules! plain {
    ($( $ty:ty, $sum:ident, $sum_scalar:ident, $min_max:ident, $min_max_scalar:ident );* $(;)?) => {$(
        /// The sum of the cells.
        pub fn $sum(_simd: Simd, cells: &[u8]) -> i128 {
            $sum_scalar(cells)
        }

        /// The least and the greatest cell, or `None` of no cells.
        pub fn $min_max(_simd: Simd, cells: &[u8]) -> Option<($ty, $ty)> {
            $min_max_scalar(cells)
        }
    )*};
}

plain! {
    i8, sum_i8, sum_i8_scalar, min_max_i8, min_max_i8_scalar;
    u8, sum_u8, sum_u8_scalar, min_max_u8, min_max_u8_scalar;
    i16, sum_i16, sum_i16_scalar, min_max_i16, min_max_i16_scalar;
    u16, sum_u16, sum_u16_scalar, min_max_u16, min_max_u16_scalar;
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    /// The four 64-bit lanes of `v`, as unsigned.
    #[inline(always)]
    fn lanes(v: __m256i) -> [u64; 4] {
        let mut out = [0u64; 4];
        // SAFETY: thirty-two writable bytes; the store is unaligned.
        unsafe { _mm256_storeu_si256(out.as_mut_ptr() as *mut __m256i, v) };
        out
    }

    /// Cells to a block: few enough that a 64-bit lane adding 32-bit values
    /// cannot wrap.
    const BLOCK_CELLS: usize = 1 << 20;

    macro_rules! sum_w4 {
        ($name:ident, $widen:ident, $lane:ty, $tail:path) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8]) -> i128 {
                let mut total = 0i128;
                let whole = cells.len() / 32 * 32;
                for block in cells[..whole].chunks(BLOCK_CELLS * 4) {
                    let (mut a, mut b) = (_mm256_setzero_si256(), _mm256_setzero_si256());
                    for eight in block.chunks_exact(32) {
                        let p = eight.as_ptr() as *const __m128i;
                        // SAFETY: thirty-two readable bytes; unaligned loads.
                        let (low, high) = unsafe { (_mm_loadu_si128(p), _mm_loadu_si128(p.add(1))) };
                        a = _mm256_add_epi64(a, $widen(low));
                        b = _mm256_add_epi64(b, $widen(high));
                    }
                    for lane in lanes(_mm256_add_epi64(a, b)) {
                        total += lane as $lane as i128;
                    }
                }
                total + $tail(&cells[whole..])
            }
        };
    }
    sum_w4!(sum_i32_avx2, _mm256_cvtepi32_epi64, i64, super::sum_i32_scalar);
    sum_w4!(sum_u32_avx2, _mm256_cvtepu32_epi64, u64, super::sum_u32_scalar);

    /// A 64-bit sum cannot be kept in 64-bit lanes, so each value is added
    /// as its low and high halves, and (signed) the negatives are counted:
    /// the value is `low + high * 2^32 - negative * 2^64`.
    macro_rules! sum_w8 {
        ($name:ident, $signed:expr, $tail:path) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8]) -> i128 {
                let low_half = _mm256_set1_epi64x(0xffff_ffff);
                let zero = _mm256_setzero_si256();
                let mut total = 0i128;
                let whole = cells.len() / 32 * 32;
                for block in cells[..whole].chunks(BLOCK_CELLS * 8) {
                    let (mut low, mut high, mut negative) = (zero, zero, zero);
                    for four in block.chunks_exact(32) {
                        // SAFETY: thirty-two readable bytes; unaligned load.
                        let v = unsafe { _mm256_loadu_si256(four.as_ptr() as *const __m256i) };
                        low = _mm256_add_epi64(low, _mm256_and_si256(v, low_half));
                        high = _mm256_add_epi64(high, _mm256_srli_epi64::<32>(v));
                        if $signed {
                            // All ones for a negative: subtracting adds one.
                            negative = _mm256_sub_epi64(negative, _mm256_cmpgt_epi64(zero, v));
                        }
                    }
                    for lane in 0..4 {
                        total += lanes(low)[lane] as i128;
                        total += (lanes(high)[lane] as i128) << 32;
                        total -= (lanes(negative)[lane] as i128) << 64;
                    }
                }
                total + $tail(&cells[whole..])
            }
        };
    }
    sum_w8!(sum_i64_avx2, true, super::sum_i64_scalar);
    sum_w8!(sum_u64_avx2, false, super::sum_u64_scalar);

    macro_rules! min_max_w4 {
        ($name:ident, $ty:ty, $min:ident, $max:ident, $tail:path) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8]) -> Option<($ty, $ty)> {
                let whole = cells.len() / 32 * 32;
                let tail = $tail(&cells[whole..]);
                if whole == 0 {
                    return tail;
                }
                // SAFETY (all loads): thirty-two readable bytes, unaligned.
                let first = unsafe { _mm256_loadu_si256(cells.as_ptr() as *const __m256i) };
                let (mut lo, mut hi) = (first, first);
                for eight in cells[32..whole].chunks_exact(32) {
                    let v = unsafe { _mm256_loadu_si256(eight.as_ptr() as *const __m256i) };
                    lo = $min(lo, v);
                    hi = $max(hi, v);
                }
                let mut out = [[0u8; 32]; 2];
                unsafe {
                    _mm256_storeu_si256(out[0].as_mut_ptr() as *mut __m256i, lo);
                    _mm256_storeu_si256(out[1].as_mut_ptr() as *mut __m256i, hi);
                }
                let (lo, _) = $tail(&out[0]).expect("eight cells");
                let (_, hi) = $tail(&out[1]).expect("eight cells");
                Some(match tail {
                    Some((tail_lo, tail_hi)) => (lo.min(tail_lo), hi.max(tail_hi)),
                    None => (lo, hi),
                })
            }
        };
    }
    min_max_w4!(min_max_i32_avx2, i32, _mm256_min_epi32, _mm256_max_epi32, super::min_max_i32_scalar);
    min_max_w4!(min_max_u32_avx2, u32, _mm256_min_epu32, _mm256_max_epu32, super::min_max_u32_scalar);

    /// AVX2 has no 64-bit minimum: a compare picks each lane. An unsigned
    /// value is compared with its top bit flipped, which keeps the order.
    macro_rules! min_max_w8 {
        ($name:ident, $ty:ty, $bias:expr, $tail:path) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8]) -> Option<($ty, $ty)> {
                let whole = cells.len() / 32 * 32;
                let tail = $tail(&cells[whole..]);
                if whole == 0 {
                    return tail;
                }
                let bias = _mm256_set1_epi64x($bias);
                // SAFETY (all loads): thirty-two readable bytes, unaligned.
                let first = _mm256_xor_si256(unsafe { _mm256_loadu_si256(cells.as_ptr() as *const __m256i) }, bias);
                let (mut lo, mut hi) = (first, first);
                for four in cells[32..whole].chunks_exact(32) {
                    let v = _mm256_xor_si256(unsafe { _mm256_loadu_si256(four.as_ptr() as *const __m256i) }, bias);
                    lo = _mm256_blendv_epi8(lo, v, _mm256_cmpgt_epi64(lo, v));
                    hi = _mm256_blendv_epi8(hi, v, _mm256_cmpgt_epi64(v, hi));
                }
                let mut out = [[0u8; 32]; 2];
                unsafe {
                    _mm256_storeu_si256(out[0].as_mut_ptr() as *mut __m256i, _mm256_xor_si256(lo, bias));
                    _mm256_storeu_si256(out[1].as_mut_ptr() as *mut __m256i, _mm256_xor_si256(hi, bias));
                }
                let (lo, _) = $tail(&out[0]).expect("four cells");
                let (_, hi) = $tail(&out[1]).expect("four cells");
                Some(match tail {
                    Some((tail_lo, tail_hi)) => (lo.min(tail_lo), hi.max(tail_hi)),
                    None => (lo, hi),
                })
            }
        };
    }
    min_max_w8!(min_max_i64_avx2, i64, 0, super::min_max_i64_scalar);
    min_max_w8!(min_max_u64_avx2, u64, i64::MIN, super::min_max_u64_scalar);
}

#[cfg(test)]
mod tests {
    use super::*;

    macro_rules! held_to_plain_arithmetic {
        ($test:ident, $ty:ty, $sum:ident, $min_max:ident) => {
            #[test]
            fn $test() {
                let mut rng = fastrand::Rng::with_seed(21);
                const W: usize = std::mem::size_of::<$ty>();
                for round in 0..300 {
                    let n = match round % 6 {
                        0 => rng.usize(..9),
                        1 => rng.usize(..70),
                        _ => rng.usize(..3000),
                    };
                    // Extremes in runs, so sums near the type's limits and
                    // every lane's carry are met; small values otherwise.
                    let style = rng.u8(..4);
                    let values: Vec<$ty> = (0..n)
                        .map(|_| match style {
                            0 => <$ty>::MAX,
                            1 => <$ty>::MIN,
                            2 => rng.u64(..) as $ty,
                            _ => (rng.u64(..) % 200) as $ty,
                        })
                        .collect();
                    let mut cells: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
                    // A stray byte past the last cell is not a cell.
                    if rng.bool() && W > 1 {
                        cells.push(0xff);
                    }
                    let sum: i128 = values.iter().map(|v| *v as i128).sum();
                    let min_max = values.iter().min().copied().zip(values.iter().max().copied());
                    for simd in Simd::runnable() {
                        assert_eq!($sum(simd, &cells), sum, "{simd:?}, {n} cells, style {style}");
                        assert_eq!($min_max(simd, &cells), min_max, "{simd:?}, {n} cells, style {style}");
                    }
                }
            }
        };
    }

    held_to_plain_arithmetic!(i8_columns, i8, sum_i8, min_max_i8);
    held_to_plain_arithmetic!(u8_columns, u8, sum_u8, min_max_u8);
    held_to_plain_arithmetic!(i16_columns, i16, sum_i16, min_max_i16);
    held_to_plain_arithmetic!(u16_columns, u16, sum_u16, min_max_u16);
    held_to_plain_arithmetic!(i32_columns, i32, sum_i32, min_max_i32);
    held_to_plain_arithmetic!(u32_columns, u32, sum_u32, min_max_u32);
    held_to_plain_arithmetic!(i64_columns, i64, sum_i64, min_max_i64);
    held_to_plain_arithmetic!(u64_columns, u64, sum_u64, min_max_u64);
}
