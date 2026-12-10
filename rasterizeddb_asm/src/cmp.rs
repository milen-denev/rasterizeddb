//! A column compared with a column, or with one value: a bit a row.
//!
//! Both columns are cells of one type as stored (little-endian, end to
//! end, unaligned). Bit `i` of the answer (bit `i % 64` of word `i / 64`)
//! is set when the comparison holds for row `i`; the bits past the last
//! row are zero. One value in place of the second column is the same
//! kernel with the value repeated.
//!
//! Integers compare as their type orders them. Floats compare in
//! PostgreSQL's order, which is total: every NaN is equal to every NaN and
//! greater than anything else, and the two zeros are equal. Sixteen-byte
//! cells (`i128`, a `NUMERIC` at one scale) are compared by the plain loop
//! at every level: two compares and a borrow, which no vector form beats.
//!
//! With AVX2 a 32-byte load is 4 to 32 cells and the compare's lanes are
//! packed to a bit each (`movemask`, with `pext` for 16-bit lanes); with
//! AVX-512 a 64-byte load is 8 to 64 cells and the compare writes the mask
//! itself, signed or unsigned, any of the six comparisons one instruction.

use std::cmp::Ordering;

pub use crate::select::Cmp;
use crate::{Level, Simd};

/// PostgreSQL's order of two floats.
pub trait PgOrder: Copy {
    fn pg_cmp(self, other: Self) -> Ordering;
}

macro_rules! pg_order {
    ($($ty:ty),*) => {$(
        impl PgOrder for $ty {
            #[inline(always)]
            fn pg_cmp(self, other: Self) -> Ordering {
                match (self.is_nan(), other.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    // Neither is NaN, so they are ordered.
                    (false, false) => self.partial_cmp(&other).unwrap_or(Ordering::Equal),
                }
            }
        }
    )*};
}
pg_order!(f32, f64);

/// How many `u64` words hold a bit for each of `rows` rows.
#[inline]
pub const fn words_for(rows: usize) -> usize {
    rows.div_ceil(64)
}

/// The plain loop over rows `from..rows`, the words they fall in zeroed
/// first: the reference, and what finishes a column the vectors left a
/// part word of.
#[inline(always)]
fn finish<T: Copy>(
    from: usize,
    rows: usize,
    left: impl Fn(usize) -> T,
    right: impl Fn(usize) -> T,
    order: impl Fn(T, T) -> Ordering,
    op: Cmp,
    out: &mut [u64],
) {
    debug_assert!(from % 64 == 0);
    out[from / 64..words_for(rows)].fill(0);
    for i in from..rows {
        out[i >> 6] |= (op.holds(order(left(i), right(i))) as u64) << (i & 63);
    }
}

macro_rules! kernels {
    // The words the vector forms decided: all of them, or none at a level
    // with no form.
    (@x86 $simd:expr, $a:expr, $b:expr, $step:expr, $words:expr, $op:expr, $out:expr, ) => {{
        let _ = ($a, $b, $step, $op, $out, $words);
        0usize
    }};
    (@x86 $simd:expr, $a:expr, $b:expr, $step:expr, $words:expr, $op:expr, $out:expr, int $avx2:ident $avx512:ident $unsigned:literal) => {{
        match $simd.level() {
            Level::Avx512 => { x86::$avx512($a, $b, $step, $words, $op, $unsigned, $out); $words }
            Level::Avx2 => { x86::$avx2($a, $b, $step, $words, $op, $unsigned, $out); $words }
            Level::Scalar => 0usize,
        }
    }};
    (@x86 $simd:expr, $a:expr, $b:expr, $step:expr, $words:expr, $op:expr, $out:expr, float $avx2:ident) => {{
        match $simd.level() {
            Level::Avx512 | Level::Avx2 => { x86::$avx2($a, $b, $step, $words, $op, $out); $words }
            Level::Scalar => 0usize,
        }
    }};
    ($( $ty:ty, $cols:ident, $value:ident, $order:expr, [$($x86:tt)*] );* $(;)?) => {$(
        /// Bit `i` set when cell `i` of `a` compares so with cell `i` of `b`.
        ///
        /// # Panics
        /// When the columns are not the same whole number of cells, or `out`
        /// has fewer than [`words_for`] that many words.
        pub fn $cols(simd: Simd, a: &[u8], b: &[u8], op: Cmp, out: &mut [u64]) {
            const W: usize = std::mem::size_of::<$ty>();
            assert!(a.len() == b.len() && a.len() % W == 0, "two columns of the same whole cells");
            let rows = a.len() / W;
            assert!(out.len() >= words_for(rows), "a word for every 64 rows");
            let cell = |col: &[u8], i: usize| <$ty>::from_le_bytes(col[i * W..(i + 1) * W].try_into().expect("one cell"));
            #[cfg(not(target_arch = "x86_64"))]
            let done = 0usize;
            #[cfg(target_arch = "x86_64")]
            let done = {
                // SAFETY: a `Simd` of a level says the processor has it; both
                // columns hold `rows / 64` whole words of cells and `out` as
                // many words.
                #[allow(unused_unsafe)]
                unsafe { kernels!(@x86 simd, a.as_ptr(), b.as_ptr(), 1usize, rows / 64, op, out.as_mut_ptr(), $($x86)*) }
            };
            let _ = simd;
            finish(done * 64, rows, |i| cell(a, i), |i| cell(b, i), $order, op, out);
        }

        /// Bit `i` set when cell `i` of `a` compares so with `value`.
        ///
        /// # Panics
        /// When the column is not a whole number of cells, or `out` has
        /// fewer than [`words_for`] that many words.
        pub fn $value(simd: Simd, a: &[u8], value: $ty, op: Cmp, out: &mut [u64]) {
            const W: usize = std::mem::size_of::<$ty>();
            assert!(a.len() % W == 0, "a column of whole cells");
            let rows = a.len() / W;
            assert!(out.len() >= words_for(rows), "a word for every 64 rows");
            let cell = |col: &[u8], i: usize| <$ty>::from_le_bytes(col[i * W..(i + 1) * W].try_into().expect("one cell"));
            #[cfg(not(target_arch = "x86_64"))]
            let done = 0usize;
            #[cfg(target_arch = "x86_64")]
            let done = {
                // The value as a register of it, read again for every load of
                // the column: a second column that does not advance.
                let mut repeated = [0u8; 64];
                for chunk in repeated.chunks_exact_mut(W) {
                    chunk.copy_from_slice(&value.to_le_bytes());
                }
                // SAFETY: as in the two-column form; the second operand is 64
                // readable bytes that are never stepped past.
                #[allow(unused_unsafe)]
                unsafe { kernels!(@x86 simd, a.as_ptr(), repeated.as_ptr(), 0usize, rows / 64, op, out.as_mut_ptr(), $($x86)*) }
            };
            let _ = simd;
            finish(done * 64, rows, |i| cell(a, i), |_| value, $order, op, out);
        }
    )*};
}

kernels! {
    i8, cols_i8, value_i8, |x: i8, y: i8| x.cmp(&y), [int w1_avx2 w1_avx512 false];
    u8, cols_u8, value_u8, |x: u8, y: u8| x.cmp(&y), [int w1_avx2 w1_avx512 true];
    i16, cols_i16, value_i16, |x: i16, y: i16| x.cmp(&y), [int w2_avx2 w2_avx512 false];
    u16, cols_u16, value_u16, |x: u16, y: u16| x.cmp(&y), [int w2_avx2 w2_avx512 true];
    i32, cols_i32, value_i32, |x: i32, y: i32| x.cmp(&y), [int w4_avx2 w4_avx512 false];
    u32, cols_u32, value_u32, |x: u32, y: u32| x.cmp(&y), [int w4_avx2 w4_avx512 true];
    i64, cols_i64, value_i64, |x: i64, y: i64| x.cmp(&y), [int w8_avx2 w8_avx512 false];
    u64, cols_u64, value_u64, |x: u64, y: u64| x.cmp(&y), [int w8_avx2 w8_avx512 true];
    i128, cols_i128, value_i128, |x: i128, y: i128| x.cmp(&y), [];
    u128, cols_u128, value_u128, |x: u128, y: u128| x.cmp(&y), [];
    f32, cols_f32, value_f32, |x: f32, y: f32| x.pg_cmp(y), [float f32_avx2];
    f64, cols_f64, value_f64, |x: f64, y: f64| x.pg_cmp(y), [float f64_avx2];
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::Cmp;
    use std::arch::x86_64::*;

    // AVX2 has an equality and a signed greater-than for each lane width.
    // Unsigned cells are biased by the sign bit into the signed order, and
    // the other four comparisons are one of the two with the operands
    // swapped or the word inverted.
    macro_rules! avx2_int {
        ($name:ident, $w:literal, $eq:ident, $gt:ident, $bias:expr, |$m:ident| $bits:expr) => {
            /// # Safety
            /// AVX2 and BMI2; `a` holds `words * 64` cells, `b` as many when
            /// `b_step` is 1 and 64 bytes when it is 0; `out` holds `words`.
            #[target_feature(enable = "avx2,bmi2")]
            pub unsafe fn $name(a: *const u8, b: *const u8, b_step: usize, words: usize, op: Cmp, unsigned: bool, out: *mut u64) {
                const LANES: usize = 32 / $w;
                const VECS: usize = 64 / LANES;
                let bias = if unsigned { $bias } else { _mm256_setzero_si256() };
                macro_rules! sweep {
                    (|$x:ident, $y:ident| $cmp:expr, $flip:expr) => {{
                        for w in 0..words {
                            let mut word = 0u64;
                            for v in 0..VECS {
                                let at = (w * VECS + v) * 32;
                                // SAFETY: inside both operands, as the caller
                                // promised; the loads are unaligned.
                                let ($x, $y) = unsafe {
                                    (
                                        _mm256_xor_si256(_mm256_loadu_si256(a.add(at) as *const __m256i), bias),
                                        _mm256_xor_si256(_mm256_loadu_si256(b.add(at * b_step) as *const __m256i), bias),
                                    )
                                };
                                let $m = $cmp;
                                word |= ($bits) << (v * LANES);
                            }
                            // SAFETY: `out` holds `words` words.
                            unsafe { *out.add(w) = word ^ $flip };
                        }
                    }};
                }
                match op {
                    Cmp::Eq => sweep!(|x, y| $eq(x, y), 0),
                    Cmp::Ne => sweep!(|x, y| $eq(x, y), u64::MAX),
                    Cmp::Gt => sweep!(|x, y| $gt(x, y), 0),
                    Cmp::Le => sweep!(|x, y| $gt(x, y), u64::MAX),
                    Cmp::Lt => sweep!(|x, y| $gt(y, x), 0),
                    Cmp::Ge => sweep!(|x, y| $gt(y, x), u64::MAX),
                }
            }
        };
    }
    avx2_int!(w1_avx2, 1, _mm256_cmpeq_epi8, _mm256_cmpgt_epi8, _mm256_set1_epi8(i8::MIN), |m| _mm256_movemask_epi8(m) as u32 as u64);
    avx2_int!(w2_avx2, 2, _mm256_cmpeq_epi16, _mm256_cmpgt_epi16, _mm256_set1_epi16(i16::MIN), |m| _pext_u32(
        _mm256_movemask_epi8(m) as u32,
        0x5555_5555
    ) as u64);
    avx2_int!(w4_avx2, 4, _mm256_cmpeq_epi32, _mm256_cmpgt_epi32, _mm256_set1_epi32(i32::MIN), |m| _mm256_movemask_ps(
        _mm256_castsi256_ps(m)
    ) as u32 as u64);
    avx2_int!(w8_avx2, 8, _mm256_cmpeq_epi64, _mm256_cmpgt_epi64, _mm256_set1_epi64x(i64::MIN), |m| _mm256_movemask_pd(
        _mm256_castsi256_pd(m)
    ) as u32 as u64);

    // PostgreSQL's float order from the ordered compares: equal, or both
    // NaN; greater, or a NaN against a number.
    macro_rules! avx2_float {
        ($name:ident, $w:literal, $vec:ty, $load:ident, $cmp:ident, $or:ident, $and:ident, $andnot:ident, $movemask:ident) => {
            /// # Safety
            /// AVX2; `a` holds `words * 64` cells, `b` as many when `b_step`
            /// is 1 and 64 bytes when it is 0; `out` holds `words`.
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(a: *const u8, b: *const u8, b_step: usize, words: usize, op: Cmp, out: *mut u64) {
                const LANES: usize = 32 / $w;
                const VECS: usize = 64 / LANES;
                let eq = |x: $vec, y: $vec| {
                    let (nx, ny) = ($cmp::<_CMP_UNORD_Q>(x, x), $cmp::<_CMP_UNORD_Q>(y, y));
                    $or($cmp::<_CMP_EQ_OQ>(x, y), $and(nx, ny))
                };
                let gt = |x: $vec, y: $vec| {
                    let (nx, ny) = ($cmp::<_CMP_UNORD_Q>(x, x), $cmp::<_CMP_UNORD_Q>(y, y));
                    // x is NaN and y is not.
                    $or($cmp::<_CMP_GT_OQ>(x, y), $andnot(ny, nx))
                };
                macro_rules! sweep {
                    (|$x:ident, $y:ident| $m:expr, $flip:expr) => {{
                        for w in 0..words {
                            let mut word = 0u64;
                            for v in 0..VECS {
                                let at = (w * VECS + v) * 32;
                                // SAFETY: inside both operands, as the caller
                                // promised; the loads are unaligned.
                                let ($x, $y) = unsafe { ($load(a.add(at) as *const _), $load(b.add(at * b_step) as *const _)) };
                                word |= ($movemask($m) as u32 as u64) << (v * LANES);
                            }
                            // SAFETY: `out` holds `words` words.
                            unsafe { *out.add(w) = word ^ $flip };
                        }
                    }};
                }
                match op {
                    Cmp::Eq => sweep!(|x, y| eq(x, y), 0),
                    Cmp::Ne => sweep!(|x, y| eq(x, y), u64::MAX),
                    Cmp::Gt => sweep!(|x, y| gt(x, y), 0),
                    Cmp::Le => sweep!(|x, y| gt(x, y), u64::MAX),
                    Cmp::Lt => sweep!(|x, y| gt(y, x), 0),
                    Cmp::Ge => sweep!(|x, y| gt(y, x), u64::MAX),
                }
            }
        };
    }
    avx2_float!(f32_avx2, 4, __m256, _mm256_loadu_ps, _mm256_cmp_ps, _mm256_or_ps, _mm256_and_ps, _mm256_andnot_ps, _mm256_movemask_ps);
    avx2_float!(f64_avx2, 8, __m256d, _mm256_loadu_pd, _mm256_cmp_pd, _mm256_or_pd, _mm256_and_pd, _mm256_andnot_pd, _mm256_movemask_pd);

    // AVX-512 compares into a mask register: the comparison is an
    // immediate and signed and unsigned are two instructions.
    macro_rules! avx512_int {
        ($name:ident, $w:literal, $signed:ident, $unsigned:ident) => {
            /// # Safety
            /// AVX-512 F, BW, VL and DQ; `a` holds `words * 64` cells, `b`
            /// as many when `b_step` is 1 and 64 bytes when it is 0; `out`
            /// holds `words`.
            #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
            pub unsafe fn $name(a: *const u8, b: *const u8, b_step: usize, words: usize, op: Cmp, unsigned: bool, out: *mut u64) {
                const LANES: usize = 64 / $w;
                const VECS: usize = 64 / LANES;
                macro_rules! sweep {
                    ($cmp:ident, $imm:ident) => {{
                        for w in 0..words {
                            let mut word = 0u64;
                            for v in 0..VECS {
                                let at = (w * VECS + v) * 64;
                                // SAFETY: inside both operands, as the caller
                                // promised; the loads are unaligned.
                                let (x, y) = unsafe {
                                    (_mm512_loadu_si512(a.add(at) as *const _), _mm512_loadu_si512(b.add(at * b_step) as *const _))
                                };
                                word |= ($cmp::<$imm>(x, y) as u64) << (v * LANES);
                            }
                            // SAFETY: `out` holds `words` words.
                            unsafe { *out.add(w) = word };
                        }
                    }};
                }
                macro_rules! both {
                    ($imm:ident) => {
                        if unsigned { sweep!($unsigned, $imm) } else { sweep!($signed, $imm) }
                    };
                }
                match op {
                    Cmp::Eq => both!(_MM_CMPINT_EQ),
                    Cmp::Ne => both!(_MM_CMPINT_NE),
                    Cmp::Lt => both!(_MM_CMPINT_LT),
                    Cmp::Le => both!(_MM_CMPINT_LE),
                    Cmp::Gt => both!(_MM_CMPINT_NLE),
                    Cmp::Ge => both!(_MM_CMPINT_NLT),
                }
            }
        };
    }
    avx512_int!(w1_avx512, 1, _mm512_cmp_epi8_mask, _mm512_cmp_epu8_mask);
    avx512_int!(w2_avx512, 2, _mm512_cmp_epi16_mask, _mm512_cmp_epu16_mask);
    avx512_int!(w4_avx512, 4, _mm512_cmp_epi32_mask, _mm512_cmp_epu32_mask);
    avx512_int!(w8_avx512, 8, _mm512_cmp_epi64_mask, _mm512_cmp_epu64_mask);
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPS: [Cmp; 6] = [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge];

    macro_rules! held_to_the_order {
        ($test:ident, $ty:ty, $cols:ident, $value:ident, $order:expr, $pool:expr) => {
            #[test]
            fn $test() {
                const W: usize = std::mem::size_of::<$ty>();
                let mut rng = fastrand::Rng::with_seed(23);
                let special: Vec<$ty> = $pool;
                let mut held = 0usize;
                for round in 0..400 {
                    // Lengths on both sides of a word and of a register.
                    let rows = match round % 4 {
                        0 => rng.usize(..70),
                        1 => 64 * rng.usize(1..4),
                        _ => rng.usize(..700),
                    };
                    let draw = |rng: &mut fastrand::Rng| -> $ty {
                        match rng.u8(..3) {
                            0 => special[rng.usize(..special.len())],
                            1 => special[rng.usize(..special.len().min(3))],
                            _ => <$ty>::from_le_bytes(std::array::from_fn(|_| rng.u8(..))),
                        }
                    };
                    let left: Vec<$ty> = (0..rows).map(|_| draw(&mut rng)).collect();
                    let right: Vec<$ty> = (0..rows).map(|_| draw(&mut rng)).collect();
                    let value = draw(&mut rng);
                    let bytes = |col: &[$ty]| col.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>();
                    let (a, b) = (bytes(&left), bytes(&right));
                    assert_eq!(a.len(), rows * W);
                    for op in OPS {
                        let order = $order;
                        let mut want_cols = vec![0u64; words_for(rows)];
                        let mut want_value = vec![0u64; words_for(rows)];
                        for i in 0..rows {
                            want_cols[i >> 6] |= (op.holds(order(left[i], right[i])) as u64) << (i & 63);
                            want_value[i >> 6] |= (op.holds(order(left[i], value)) as u64) << (i & 63);
                        }
                        held += want_cols.iter().chain(&want_value).map(|w| w.count_ones() as usize).sum::<usize>();
                        for simd in Simd::runnable() {
                            // Stale words: the kernel writes every bit.
                            let mut got = vec![u64::MAX; words_for(rows) + 1];
                            $cols(simd, &a, &b, op, &mut got);
                            assert_eq!(&got[..words_for(rows)], &want_cols[..], "{simd:?} {op:?} {rows} rows");
                            assert_eq!(got[words_for(rows)], u64::MAX, "a word past the rows was written");
                            let mut got = vec![u64::MAX; words_for(rows)];
                            $value(simd, &a, value, op, &mut got);
                            assert_eq!(got, want_value, "{simd:?} {op:?} {rows} rows against {value:?}");
                        }
                    }
                }
                assert!(held > 100_000, "only {held} comparisons held");
            }
        };
    }

    macro_rules! ints {
        ($($test:ident, $ty:ty, $cols:ident, $value:ident);* $(;)?) => {$(
            held_to_the_order!($test, $ty, $cols, $value, |x: $ty, y: $ty| x.cmp(&y), vec![0, 1, <$ty>::MAX, <$ty>::MIN, <$ty>::MAX / 2, 7]);
        )*};
    }
    ints! {
        i8_columns, i8, cols_i8, value_i8;
        u8_columns, u8, cols_u8, value_u8;
        i16_columns, i16, cols_i16, value_i16;
        u16_columns, u16, cols_u16, value_u16;
        i32_columns, i32, cols_i32, value_i32;
        u32_columns, u32, cols_u32, value_u32;
        i64_columns, i64, cols_i64, value_i64;
        u64_columns, u64, cols_u64, value_u64;
        i128_columns, i128, cols_i128, value_i128;
        u128_columns, u128, cols_u128, value_u128;
    }
    held_to_the_order!(f32_columns, f32, cols_f32, value_f32, |x: f32, y: f32| x.pg_cmp(y), vec![
        0.0,
        -0.0,
        f32::NAN,
        -f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
        1.5,
        f32::MIN_POSITIVE
    ]);
    held_to_the_order!(f64_columns, f64, cols_f64, value_f64, |x: f64, y: f64| x.pg_cmp(y), vec![
        0.0,
        -0.0,
        f64::NAN,
        -f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        1.5,
        f64::MIN_POSITIVE
    ]);

    /// The float order is the one PostgreSQL sorts by.
    #[test]
    fn nan_is_above_everything_and_equal_to_itself() {
        assert_eq!(f64::NAN.pg_cmp(f64::INFINITY), Ordering::Greater);
        assert_eq!(f64::NAN.pg_cmp(-f64::NAN), Ordering::Equal);
        assert_eq!(0.0f64.pg_cmp(-0.0), Ordering::Equal);
        assert_eq!(f32::NEG_INFINITY.pg_cmp(f32::NAN), Ordering::Less);
    }
}
