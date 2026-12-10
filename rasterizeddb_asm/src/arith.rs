//! Arithmetic over whole columns, checked.
//!
//! `out[i] = a[i] op b[i]` for every row, where the operands are columns of
//! one type's cells as stored (little-endian, end to end, unaligned) or a
//! column and one value. Every kernel answers whether **every** row came
//! out exactly: `false` when some row overflowed its type, divided by zero,
//! or (floats) left the finite range or underflowed to zero. It does not
//! say which row: the caller that needs the row's own error runs its
//! row-at-a-time path over the same rows, and `out` is then not to be read.
//! That keeps the loop free of branches, which is what lets it be vectors.
//!
//! What each is made of:
//!
//! * `i32`/`i64` add and subtract: AVX2 adds with the overflow read off the
//!   operands' and result's sign bits, gathered once at the end;
//! * `i32` multiply: AVX2 widening multiplies of the even and odd lanes,
//!   overflow where a product does not fit its low half;
//! * `i32` divide: AVX2 through `f64`, whose 53 bits divide two 32-bit
//!   integers exactly, with no integer divide instruction at all;
//! * `i128` add and subtract (a `NUMERIC` at one scale): `add`/`adc` and
//!   `sub`/`sbb` with the overflow flag kept, in assembly;
//! * `i128` multiply: one 64-bit widening multiply when both operands fit
//!   64 bits, which a `NUMERIC`'s nearly always do, and the full checked
//!   multiply otherwise;
//! * the rest (`i64` multiply and divide, the floats) are loops the compiler
//!   turns into the same instructions a hand would write.

use crate::{Level, Simd};

/// The second operand: a column, or one value for every row.
#[derive(Clone, Copy)]
enum Rhs<'a, const W: usize> {
    Col(&'a [u8]),
    Value([u8; W]),
}

/// The plain loop over rows `from..`, `false` when some row faulted.
#[inline(always)]
fn finish<const W: usize>(
    a: &[u8],
    b: Rhs<'_, W>,
    out: &mut [u8],
    from: usize,
    f: impl Fn([u8; W], [u8; W]) -> ([u8; W], bool),
) -> bool {
    let rows = a.len() / W;
    let mut fault = false;
    for i in from..rows {
        let x: [u8; W] = a[i * W..(i + 1) * W].try_into().expect("one cell");
        let y: [u8; W] = match b {
            Rhs::Col(col) => col[i * W..(i + 1) * W].try_into().expect("one cell"),
            Rhs::Value(v) => v,
        };
        let (r, bad) = f(x, y);
        fault |= bad;
        out[i * W..(i + 1) * W].copy_from_slice(&r);
    }
    !fault
}

/// A vector form: the rows it did, counted from the first, and whether all
/// of them came out exactly. `step` is 1 for a second column and 0 for 32
/// bytes of one value repeated.
type Vector = unsafe fn(Simd, *const u8, *const u8, usize, usize, *mut u8) -> (usize, bool);

unsafe fn no_vector(_: Simd, _: *const u8, _: *const u8, _: usize, _: usize, _: *mut u8) -> (usize, bool) {
    (0, true)
}

macro_rules! kernels {
    ($( $(#[$doc:meta])* $ty:ty, $cols:ident, $value:ident, $vector:expr, |$x:ident, $y:ident| $body:expr );* $(;)?) => {$(
        $(#[$doc])*
        ///
        /// `false` when some row did not come out exactly; `out` is then
        /// not to be read.
        ///
        /// # Panics
        /// When the three columns are not the same whole number of cells.
        pub fn $cols(simd: Simd, a: &[u8], b: &[u8], out: &mut [u8]) -> bool {
            const W: usize = std::mem::size_of::<$ty>();
            assert!(a.len() == b.len() && a.len() == out.len() && a.len() % W == 0, "three columns of the same whole cells");
            let vector: Vector = $vector;
            // SAFETY: the three columns hold `a.len() / W` cells each.
            let (done, exact) = unsafe { vector(simd, a.as_ptr(), b.as_ptr(), 1, a.len() / W, out.as_mut_ptr()) };
            let rest = finish::<W>(a, Rhs::Col(b), out, done, |x, y| {
                let ($x, $y) = (<$ty>::from_le_bytes(x), <$ty>::from_le_bytes(y));
                let (r, bad): ($ty, bool) = $body;
                (r.to_le_bytes(), bad)
            });
            exact & rest
        }

        $(#[$doc])*
        /// The second operand is `value` for every row.
        ///
        /// `false` when some row did not come out exactly; `out` is then
        /// not to be read.
        ///
        /// # Panics
        /// When the two columns are not the same whole number of cells.
        pub fn $value(simd: Simd, a: &[u8], value: $ty, out: &mut [u8]) -> bool {
            const W: usize = std::mem::size_of::<$ty>();
            assert!(a.len() == out.len() && a.len() % W == 0, "two columns of the same whole cells");
            let mut repeated = [0u8; 32];
            for chunk in repeated.chunks_exact_mut(W) {
                chunk.copy_from_slice(&value.to_le_bytes());
            }
            let vector: Vector = $vector;
            // SAFETY: both columns hold `a.len() / W` cells; the second
            // operand is 32 readable bytes that are never stepped past.
            let (done, exact) = unsafe { vector(simd, a.as_ptr(), repeated.as_ptr(), 0, a.len() / W, out.as_mut_ptr()) };
            let rest = finish::<W>(a, Rhs::Value(value.to_le_bytes()), out, done, |x, y| {
                let ($x, $y) = (<$ty>::from_le_bytes(x), <$ty>::from_le_bytes(y));
                let (r, bad): ($ty, bool) = $body;
                (r.to_le_bytes(), bad)
            });
            exact & rest
        }
    )*};
}

/// `x * y` of two sixteen-byte integers: one widening multiply when both
/// fit 64 bits, the checked multiply when one does not.
#[inline(always)]
fn mul_wide(x: i128, y: i128) -> (i128, bool) {
    if x == x as i64 as i128 && y == y as i64 as i128 {
        // 64 bits by 64 bits is at most 127 bits and a sign: it fits.
        ((x as i64 as i128) * (y as i64 as i128), false)
    } else {
        x.overflowing_mul(y)
    }
}

/// A quotient or remainder, faulting on a zero divisor and on the one
/// quotient that does not fit (`MIN / -1`).
macro_rules! divide {
    ($x:ident, $y:ident, $op:ident) => {
        match $x.$op($y) {
            Some(r) => (r, false),
            None => (0, true),
        }
    };
}

/// A float result with PostgreSQL's range errors as the fault: a result
/// that is not finite from operands that were, or zero from operands that
/// could not give zero.
macro_rules! float {
    ($x:ident, $y:ident, $r:expr, $zero_is_a_fault:expr) => {{
        let r = $r;
        let finite_in = $x.is_finite() & $y.is_finite();
        (r, finite_in & (!r.is_finite() | (r == 0.0) & $zero_is_a_fault))
    }};
}

kernels! {
    /// `a + b`, 32-bit.
    i32, add_i32, add_i32_value, x86::add_i32, |x, y| x.overflowing_add(y);
    /// `a - b`, 32-bit.
    i32, sub_i32, sub_i32_value, x86::sub_i32, |x, y| x.overflowing_sub(y);
    /// `a * b`, 32-bit.
    i32, mul_i32, mul_i32_value, x86::mul_i32, |x, y| x.overflowing_mul(y);
    /// `a / b`, 32-bit, toward zero. A zero divisor is a fault.
    i32, div_i32, div_i32_value, x86::div_i32, |x, y| divide!(x, y, checked_div);
    /// `a % b`, 32-bit, with the dividend's sign. A zero divisor is a fault.
    i32, rem_i32, rem_i32_value, no_vector, |x, y| divide!(x, y, checked_rem);
    /// `a + b`, 64-bit.
    i64, add_i64, add_i64_value, x86::add_i64, |x, y| x.overflowing_add(y);
    /// `a - b`, 64-bit.
    i64, sub_i64, sub_i64_value, x86::sub_i64, |x, y| x.overflowing_sub(y);
    /// `a * b`, 64-bit.
    i64, mul_i64, mul_i64_value, no_vector, |x, y| x.overflowing_mul(y);
    /// `a / b`, 64-bit, toward zero. A zero divisor is a fault.
    i64, div_i64, div_i64_value, no_vector, |x, y| divide!(x, y, checked_div);
    /// `a % b`, 64-bit, with the dividend's sign. A zero divisor is a fault.
    i64, rem_i64, rem_i64_value, no_vector, |x, y| divide!(x, y, checked_rem);
    /// `a + b`, sixteen-byte integers.
    i128, add_i128, add_i128_value, x86::add_i128, |x, y| x.overflowing_add(y);
    /// `a - b`, sixteen-byte integers.
    i128, sub_i128, sub_i128_value, x86::sub_i128, |x, y| x.overflowing_sub(y);
    /// `a * b`, sixteen-byte integers.
    i128, mul_i128, mul_i128_value, no_vector, |x, y| mul_wide(x, y);
    /// `a / b`, sixteen-byte integers, toward zero. A zero divisor is a fault.
    i128, div_i128, div_i128_value, no_vector, |x, y| divide!(x, y, checked_div);
    /// `a + b`, single floats.
    f32, add_f32, add_f32_value, no_vector, |x, y| float!(x, y, x + y, false);
    /// `a - b`, single floats.
    f32, sub_f32, sub_f32_value, no_vector, |x, y| float!(x, y, x - y, false);
    /// `a * b`, single floats.
    f32, mul_f32, mul_f32_value, no_vector, |x, y| float!(x, y, x * y, (x != 0.0) & (y != 0.0));
    /// `a / b`, single floats. A zero divisor is a fault.
    f32, div_f32, div_f32_value, no_vector, |x, y| {
        let (r, bad) = float!(x, y, x / y, x != 0.0);
        (r, bad | (y == 0.0))
    };
    /// `a + b`, double floats.
    f64, add_f64, add_f64_value, no_vector, |x, y| float!(x, y, x + y, false);
    /// `a - b`, double floats.
    f64, sub_f64, sub_f64_value, no_vector, |x, y| float!(x, y, x - y, false);
    /// `a * b`, double floats.
    f64, mul_f64, mul_f64_value, no_vector, |x, y| float!(x, y, x * y, (x != 0.0) & (y != 0.0));
    /// `a / b`, double floats. A zero divisor is a fault.
    f64, div_f64, div_f64_value, no_vector, |x, y| {
        let (r, bad) = float!(x, y, x / y, x != 0.0);
        (r, bad | (y == 0.0))
    };
}

/// The sum of `a[i] * b[i]` over two columns of sixteen-byte integers, or
/// nothing when a product or the sum does not fit sixteen bytes: what
/// `SUM(price * quantity)` is, with no column of products in between.
pub fn sum_product_i128(a: &[u8], b: &[u8]) -> Option<i128> {
    assert!(a.len() == b.len() && a.len() % 16 == 0, "two columns of the same whole cells");
    let mut sum = 0i128;
    let mut fault = false;
    for (x, y) in a.chunks_exact(16).zip(b.chunks_exact(16)) {
        let x = i128::from_le_bytes(x.try_into().expect("one cell"));
        let y = i128::from_le_bytes(y.try_into().expect("one cell"));
        let (product, bad) = mul_wide(x, y);
        let (next, carried) = sum.overflowing_add(product);
        fault |= bad | carried;
        sum = next;
    }
    (!fault).then_some(sum)
}

#[cfg(not(target_arch = "x86_64"))]
mod x86 {
    pub(super) use super::no_vector as add_i32;
    pub(super) use super::no_vector as add_i64;
    pub(super) use super::no_vector as add_i128;
    pub(super) use super::no_vector as div_i32;
    pub(super) use super::no_vector as mul_i32;
    pub(super) use super::no_vector as sub_i32;
    pub(super) use super::no_vector as sub_i64;
    pub(super) use super::no_vector as sub_i128;
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::{Level, Simd};
    use std::arch::x86_64::*;

    // Signed overflow of a sum is both operands' sign differing from the
    // result's; of a difference, the operands' signs differing and the
    // result's differing from the first's. The sign bits are gathered over
    // the whole column and read once.
    macro_rules! add_sub {
        ($name:ident, $inner:ident, $w:literal, $op:ident, |$x:ident, $y:ident, $r:ident| $overflow:expr, $any:expr) => {
            pub unsafe fn $name(simd: Simd, a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
                if simd.level() < Level::Avx2 {
                    return (0, true);
                }
                // SAFETY: the level says AVX2; the rest is the caller's.
                unsafe { $inner(a, b, step, rows, out) }
            }

            #[target_feature(enable = "avx2")]
            unsafe fn $inner(a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
                const LANES: usize = 32 / $w;
                let vectors = rows / LANES;
                let mut overflow = _mm256_setzero_si256();
                for v in 0..vectors {
                    let at = v * 32;
                    // SAFETY: inside the three columns; unaligned.
                    unsafe {
                        let $x = _mm256_loadu_si256(a.add(at) as *const __m256i);
                        let $y = _mm256_loadu_si256(b.add(at * step) as *const __m256i);
                        let $r = $op($x, $y);
                        overflow = _mm256_or_si256(overflow, $overflow);
                        _mm256_storeu_si256(out.add(at) as *mut __m256i, $r);
                    }
                }
                let any: fn(__m256i) -> i32 = $any;
                (vectors * LANES, any(overflow) == 0)
            }
        };
    }
    add_sub!(
        add_i32,
        add_i32_avx2,
        4,
        _mm256_add_epi32,
        |x, y, r| _mm256_and_si256(_mm256_xor_si256(x, r), _mm256_xor_si256(y, r)),
        |v| _mm256_movemask_ps(_mm256_castsi256_ps(v))
    );
    add_sub!(
        sub_i32,
        sub_i32_avx2,
        4,
        _mm256_sub_epi32,
        |x, y, r| _mm256_and_si256(_mm256_xor_si256(x, y), _mm256_xor_si256(x, r)),
        |v| _mm256_movemask_ps(_mm256_castsi256_ps(v))
    );
    add_sub!(
        add_i64,
        add_i64_avx2,
        8,
        _mm256_add_epi64,
        |x, y, r| _mm256_and_si256(_mm256_xor_si256(x, r), _mm256_xor_si256(y, r)),
        |v| _mm256_movemask_pd(_mm256_castsi256_pd(v))
    );
    add_sub!(
        sub_i64,
        sub_i64_avx2,
        8,
        _mm256_sub_epi64,
        |x, y, r| _mm256_and_si256(_mm256_xor_si256(x, y), _mm256_xor_si256(x, r)),
        |v| _mm256_movemask_pd(_mm256_castsi256_pd(v))
    );

    pub unsafe fn mul_i32(simd: Simd, a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
        if simd.level() < Level::Avx2 {
            return (0, true);
        }
        // SAFETY: the level says AVX2; the rest is the caller's.
        unsafe { mul_i32_avx2(a, b, step, rows, out) }
    }

    /// The even and the odd lanes are multiplied to 64 bits each; a
    /// product fits 32 bits when adding 2^31 leaves nothing above bit 31.
    #[target_feature(enable = "avx2")]
    unsafe fn mul_i32_avx2(a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
        let vectors = rows / 8;
        let half = _mm256_set1_epi64x(1 << 31);
        let mut overflow = _mm256_setzero_si256();
        for v in 0..vectors {
            let at = v * 32;
            // SAFETY: inside the three columns; unaligned.
            unsafe {
                let x = _mm256_loadu_si256(a.add(at) as *const __m256i);
                let y = _mm256_loadu_si256(b.add(at * step) as *const __m256i);
                let even = _mm256_mul_epi32(x, y);
                let odd = _mm256_mul_epi32(_mm256_srli_epi64::<32>(x), _mm256_srli_epi64::<32>(y));
                let above = |p: __m256i| _mm256_srli_epi64::<32>(_mm256_add_epi64(p, half));
                overflow = _mm256_or_si256(overflow, _mm256_or_si256(above(even), above(odd)));
                _mm256_storeu_si256(out.add(at) as *mut __m256i, _mm256_mullo_epi32(x, y));
            }
        }
        (vectors * 8, _mm256_testz_si256(overflow, overflow) == 1)
    }

    pub unsafe fn div_i32(simd: Simd, a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
        if simd.level() < Level::Avx2 {
            return (0, true);
        }
        // SAFETY: the level says AVX2; the rest is the caller's.
        unsafe { div_i32_avx2(a, b, step, rows, out) }
    }

    /// Through `f64`: both operands are exact there, and the quotient of
    /// two 32-bit integers is further from the next integer than a double's
    /// rounding moves it, so truncating it is the integer quotient. The
    /// faults are a zero divisor and `MIN / -1`.
    #[target_feature(enable = "avx2")]
    unsafe fn div_i32_avx2(a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
        let vectors = rows / 4;
        let (zero, least, minus_one) = (_mm_setzero_si128(), _mm_set1_epi32(i32::MIN), _mm_set1_epi32(-1));
        let mut fault = _mm_setzero_si128();
        for v in 0..vectors {
            let at = v * 16;
            // SAFETY: inside the three columns; unaligned.
            unsafe {
                let x = _mm_loadu_si128(a.add(at) as *const __m128i);
                let y = _mm_loadu_si128(b.add(at * step) as *const __m128i);
                fault = _mm_or_si128(fault, _mm_cmpeq_epi32(y, zero));
                fault = _mm_or_si128(fault, _mm_and_si128(_mm_cmpeq_epi32(x, least), _mm_cmpeq_epi32(y, minus_one)));
                let quotient = _mm256_cvttpd_epi32(_mm256_div_pd(_mm256_cvtepi32_pd(x), _mm256_cvtepi32_pd(y)));
                _mm_storeu_si128(out.add(at) as *mut __m128i, quotient);
            }
        }
        (vectors * 4, _mm_testz_si128(fault, fault) == 1)
    }

    // Sixteen bytes at a time through the carry flag: the low halves, then
    // the high halves with the carry, then the overflow flag gathered into
    // one byte. The compiler writes the same for `overflowing_add`; this is
    // here so the loop is exactly these eleven instructions whatever is
    // inlined around it.
    macro_rules! wide {
        ($name:ident, $low:literal, $high:literal) => {
            pub unsafe fn $name(_: Simd, a: *const u8, b: *const u8, step: usize, rows: usize, out: *mut u8) -> (usize, bool) {
                if rows == 0 {
                    return (0, true);
                }
                let overflow: u64;
                // SAFETY: reads `rows` sixteen-byte cells of `a`, as many of
                // `b` (or the one at `b` again when `step` is 0), writes as
                // many to `out`; touches no stack.
                unsafe {
                    std::arch::asm!(
                        "2:",
                        "mov {lo}, qword ptr [{a}]",
                        "mov {hi}, qword ptr [{a} + 8]",
                        $low,
                        $high,
                        "seto {t:l}",
                        "or {seen:l}, {t:l}",
                        "mov qword ptr [{out}], {lo}",
                        "mov qword ptr [{out} + 8], {hi}",
                        "add {a}, 16",
                        "add {b}, {step}",
                        "add {out}, 16",
                        "dec {rows}",
                        "jnz 2b",
                        a = inout(reg) a => _,
                        b = inout(reg) b => _,
                        out = inout(reg) out => _,
                        rows = inout(reg) rows => _,
                        step = in(reg) step * 16,
                        lo = out(reg) _,
                        hi = out(reg) _,
                        t = out(reg) _,
                        seen = inout(reg) 0u64 => overflow,
                        options(nostack),
                    );
                }
                (rows, overflow & 0xff == 0)
            }
        };
    }
    wide!(add_i128, "add {lo}, qword ptr [{b}]", "adc {hi}, qword ptr [{b} + 8]");
    wide!(sub_i128, "sub {lo}, qword ptr [{b}]", "sbb {hi}, qword ptr [{b} + 8]");
}

#[cfg(test)]
mod tests {
    use super::*;

    macro_rules! held_to_the_checked_operation {
        ($test:ident, $ty:ty, $cols:ident, $value:ident, $special:expr, |$x:ident, $y:ident| $reference:expr) => {
            #[test]
            fn $test() {
                let mut rng = fastrand::Rng::with_seed(31);
                let special: Vec<$ty> = $special;
                let (mut exact, mut faulted) = (0usize, 0usize);
                for round in 0..600 {
                    let rows = if round % 3 == 0 { rng.usize(..12) } else { rng.usize(..200) };
                    // Some rounds draw from the type's edges, where the
                    // faults are; the rest stay small enough to be exact.
                    let edgy = round % 2 == 0;
                    let draw = |rng: &mut fastrand::Rng| -> $ty {
                        if edgy && rng.u8(..6) == 0 {
                            special[rng.usize(..special.len())]
                        } else {
                            special[2] * (rng.u32(..2000) as u16 as $ty) + special[1] * (rng.u8(..5) as $ty)
                        }
                    };
                    let left: Vec<$ty> = (0..rows).map(|_| draw(&mut rng)).collect();
                    let right: Vec<$ty> = (0..rows).map(|_| draw(&mut rng)).collect();
                    let value = draw(&mut rng);
                    let bytes = |col: &[$ty]| col.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>();
                    let (a, b) = (bytes(&left), bytes(&right));
                    let reference = |$x: $ty, $y: $ty| -> Option<$ty> { $reference };
                    for with_value in [false, true] {
                        let want: Vec<Option<$ty>> =
                            (0..rows).map(|i| reference(left[i], if with_value { value } else { right[i] })).collect();
                        let all = want.iter().all(Option::is_some);
                        if all { exact += rows } else { faulted += 1 }
                        for simd in Simd::runnable() {
                            let mut out = vec![0xA5u8; a.len()];
                            let ok = if with_value { $value(simd, &a, value, &mut out) } else { $cols(simd, &a, &b, &mut out) };
                            assert_eq!(ok, all, "{simd:?} {rows} rows, value {with_value}: {left:?} {right:?} {value:?}");
                            if ok {
                                let got: Vec<Option<$ty>> = out
                                    .chunks_exact(std::mem::size_of::<$ty>())
                                    .map(|c| Some(<$ty>::from_le_bytes(c.try_into().unwrap())))
                                    .collect();
                                // Bit for bit: a float's zero keeps its sign.
                                let bits = |v: &[Option<$ty>]| v.iter().map(|x| x.unwrap().to_le_bytes()).collect::<Vec<_>>();
                                assert_eq!(bits(&got), bits(&want), "{simd:?} {rows} rows, value {with_value}");
                            }
                        }
                    }
                }
                assert!(exact > 20_000 && faulted > 15, "{exact} exact rows, {faulted} faulted columns");
            }
        };
    }

    macro_rules! ints {
        ($ty:ty, $($test:ident, $cols:ident, $value:ident, $op:ident);* $(;)?) => {$(
            held_to_the_checked_operation!($test, $ty, $cols, $value, vec![<$ty>::MAX, 1, -3, <$ty>::MIN, -1, 0, <$ty>::MAX / 2 + 1], |x, y| x
                .$op(y));
        )*};
    }
    ints! { i32,
        i32_add, add_i32, add_i32_value, checked_add;
        i32_sub, sub_i32, sub_i32_value, checked_sub;
        i32_mul, mul_i32, mul_i32_value, checked_mul;
        i32_div, div_i32, div_i32_value, checked_div;
        i32_rem, rem_i32, rem_i32_value, checked_rem;
    }
    ints! { i64,
        i64_add, add_i64, add_i64_value, checked_add;
        i64_sub, sub_i64, sub_i64_value, checked_sub;
        i64_mul, mul_i64, mul_i64_value, checked_mul;
        i64_div, div_i64, div_i64_value, checked_div;
        i64_rem, rem_i64, rem_i64_value, checked_rem;
    }
    ints! { i128,
        i128_add, add_i128, add_i128_value, checked_add;
        i128_sub, sub_i128, sub_i128_value, checked_sub;
        i128_mul, mul_i128, mul_i128_value, checked_mul;
        i128_div, div_i128, div_i128_value, checked_div;
    }

    macro_rules! floats {
        ($ty:ty, $($test:ident, $cols:ident, $value:ident, |$x:ident, $y:ident| $r:expr, $zero_fault:expr, $zero_divisor:expr);* $(;)?) => {$(
            held_to_the_checked_operation!($test, $ty, $cols, $value, vec![<$ty>::MAX, 0.5, -3.0, <$ty>::MIN, <$ty>::MIN_POSITIVE, 0.0, <$ty>::INFINITY, <$ty>::NAN], |$x, $y| {
                let r: $ty = $r;
                let fault = ($x.is_finite() && $y.is_finite() && (!r.is_finite() || (r == 0.0 && $zero_fault))) || $zero_divisor;
                (!fault).then_some(r)
            });
        )*};
    }
    floats! { f64,
        f64_add, add_f64, add_f64_value, |x, y| x + y, false, false;
        f64_sub, sub_f64, sub_f64_value, |x, y| x - y, false, false;
        f64_mul, mul_f64, mul_f64_value, |x, y| x * y, x != 0.0 && y != 0.0, false;
        f64_div, div_f64, div_f64_value, |x, y| x / y, x != 0.0, y == 0.0;
    }
    floats! { f32,
        f32_add, add_f32, add_f32_value, |x, y| x + y, false, false;
        f32_sub, sub_f32, sub_f32_value, |x, y| x - y, false, false;
        f32_mul, mul_f32, mul_f32_value, |x, y| x * y, x != 0.0 && y != 0.0, false;
        f32_div, div_f32, div_f32_value, |x, y| x / y, x != 0.0, y == 0.0;
    }

    /// Every 32-bit quotient through `f64` is the integer quotient: the
    /// pairs where a rounded double would be nearest to wrong.
    #[test]
    fn a_quotient_through_doubles_is_the_integer_quotient() {
        let mut rng = fastrand::Rng::with_seed(3);
        let near = [i32::MAX, i32::MAX - 1, i32::MIN + 1, i32::MIN, 1, -1, 2, 3, 7, 46341, 65537, 715827883];
        let mut pairs: Vec<(i32, i32)> = Vec::new();
        for &x in &near {
            for &y in &near {
                pairs.push((x, y));
            }
        }
        for _ in 0..200_000 {
            pairs.push((rng.i32(..), rng.i32(..) >> rng.u32(..31)));
        }
        pairs.retain(|(x, y)| x.checked_div(*y).is_some());
        while pairs.len() % 4 != 0 {
            pairs.push((1, 1));
        }
        let a: Vec<u8> = pairs.iter().flat_map(|p| p.0.to_le_bytes()).collect();
        let b: Vec<u8> = pairs.iter().flat_map(|p| p.1.to_le_bytes()).collect();
        for simd in Simd::runnable() {
            let mut out = vec![0u8; a.len()];
            assert!(div_i32(simd, &a, &b, &mut out));
            for (i, (x, y)) in pairs.iter().enumerate() {
                let got = i32::from_le_bytes(out[i * 4..i * 4 + 4].try_into().unwrap());
                assert_eq!(got, x / y, "{simd:?}: {x} / {y}");
            }
        }
    }

    #[test]
    fn a_sum_of_products_is_the_products_summed() {
        let mut rng = fastrand::Rng::with_seed(9);
        let mut summed = 0usize;
        for round in 0..2000 {
            let rows = rng.usize(..60);
            let wide = round % 5 == 0;
            let draw = |rng: &mut fastrand::Rng| -> i128 {
                if wide && rng.u8(..8) == 0 { i128::MAX / (rng.i128(1..1000)) } else { rng.i64(..) as i128 >> rng.u32(..40) }
            };
            let left: Vec<i128> = (0..rows).map(|_| draw(&mut rng)).collect();
            let right: Vec<i128> = (0..rows).map(|_| draw(&mut rng)).collect();
            let want = left.iter().zip(&right).try_fold(0i128, |sum, (x, y)| sum.checked_add(x.checked_mul(*y)?));
            let bytes = |col: &[i128]| col.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>();
            let got = sum_product_i128(&bytes(&left), &bytes(&right));
            // A sum that wraps on the way and comes back is still a fault
            // here; the reference stops at the first row that does not fit.
            match want {
                Some(sum) => {
                    assert_eq!(got, Some(sum));
                    summed += 1;
                }
                None => assert_eq!(got, None),
            }
        }
        assert!(summed > 1500, "only {summed} sums fitted");
    }
}
