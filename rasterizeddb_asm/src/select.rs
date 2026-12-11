//! Which of sixteen cells match a value.
//!
//! Sixteen cells of one integer type, as stored (little-endian, end to
//! end), are compared with one value, and the answer is the positions of
//! the cells for which the comparison holds, lowest first: a selection of
//! at most sixteen one-byte indexes. Sixteen is what one AVX-512 register
//! holds of 32-bit cells and what one byte shuffle can order, so the whole
//! kernel is a compare, a mask, and one table lookup or compress.

use crate::{Level, Simd};

/// A comparison of a cell (left) with the value (right).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Cmp {
    #[inline(always)]
    pub fn holds(self, ord: std::cmp::Ordering) -> bool {
        use std::cmp::Ordering::*;
        match self {
            Cmp::Eq => ord == Equal,
            Cmp::Ne => ord != Equal,
            Cmp::Lt => ord == Less,
            Cmp::Le => ord != Greater,
            Cmp::Gt => ord == Greater,
            Cmp::Ge => ord != Less,
        }
    }
}

/// The positions, lowest first, of the cells that matched: `idx[..len]`.
/// The rest of `idx` is not meaningful.
#[derive(Clone, Copy, Debug)]
pub struct Sel16 {
    pub idx: [u8; 16],
    pub len: u8,
}

impl Sel16 {
    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        &self.idx[..self.len as usize]
    }
}

impl PartialEq for Sel16 {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

/// For each byte value, the positions of its set bits, lowest first, in the
/// low bytes of the entry.
static POSITIONS: [[u8; 8]; 256] = {
    let mut table = [[0u8; 8]; 256];
    let mut m = 0usize;
    while m < 256 {
        let (mut bit, mut at) = (0u8, 0usize);
        while bit < 8 {
            if m >> bit & 1 == 1 {
                table[m][at] = bit;
                at += 1;
            }
            bit += 1;
        }
        m += 1;
    }
    table
};

/// The positions of the set bits of `mask`, lowest first.
#[inline]
pub fn indexes16(simd: Simd, mask: u16) -> Sel16 {
    #[cfg(target_arch = "x86_64")]
    if simd.has_vbmi2() {
        // SAFETY: a `Simd` with VBMI2 says the processor has it, with VL.
        return unsafe { x86::indexes16_vbmi2(mask) };
    }
    let _ = simd;
    indexes16_table(mask)
}

/// [`indexes16`] by two table lookups: the low eight positions, then the
/// high eight written where the low ones end.
#[inline]
pub fn indexes16_table(mask: u16) -> Sel16 {
    let (low, high) = ((mask & 0xff) as usize, (mask >> 8) as usize);
    let low_len = (low as u8).count_ones() as usize;
    let mut wide = [0u8; 24];
    wide[..8].copy_from_slice(&POSITIONS[low]);
    let upper = u64::from_le_bytes(POSITIONS[high]) + 0x0808_0808_0808_0808;
    wide[low_len..low_len + 8].copy_from_slice(&upper.to_le_bytes());
    let mut idx = [0u8; 16];
    idx.copy_from_slice(&wide[..16]);
    Sel16 { idx, len: mask.count_ones() as u8 }
}

macro_rules! kernels {
    ($( $ty:ty, $bytes:literal, $mask:ident, $matching:ident, $scalar:ident, $avx2:ident, $avx512:ident );* $(;)?) => {$(
        /// Bit `i` set when cell `i` compares so with `value`: the plain loop.
        #[inline]
        pub fn $scalar(cells: &[u8; $bytes], op: Cmp, value: $ty) -> u16 {
            const W: usize = std::mem::size_of::<$ty>();
            let mut mask = 0u16;
            for i in 0..16 {
                let cell = <$ty>::from_le_bytes(cells[i * W..(i + 1) * W].try_into().expect("one cell"));
                mask |= (op.holds(cell.cmp(&value)) as u16) << i;
            }
            mask
        }

        /// Bit `i` set when cell `i` compares so with `value`.
        #[inline]
        pub fn $mask(simd: Simd, cells: &[u8; $bytes], op: Cmp, value: $ty) -> u16 {
            #[cfg(target_arch = "x86_64")]
            match simd.level() {
                // SAFETY: a `Simd` of a level says the processor has it.
                Level::Avx512 => return unsafe { x86::$avx512(cells, op, value) },
                Level::Avx2 => return unsafe { x86::$avx2(cells, op, value) },
                Level::Scalar => {}
            }
            let _ = simd;
            $scalar(cells, op, value)
        }

        /// The positions of the cells that compare so with `value`.
        #[inline]
        pub fn $matching(simd: Simd, cells: &[u8; $bytes], op: Cmp, value: $ty) -> Sel16 {
            indexes16(simd, $mask(simd, cells, op, value))
        }
    )*};
}

kernels! {
    i8, 16, mask16_i8, match16_i8, mask16_i8_scalar, mask16_i8_avx2, mask16_i8_avx512;
    u8, 16, mask16_u8, match16_u8, mask16_u8_scalar, mask16_u8_avx2, mask16_u8_avx512;
    i16, 32, mask16_i16, match16_i16, mask16_i16_scalar, mask16_i16_avx2, mask16_i16_avx512;
    u16, 32, mask16_u16, match16_u16, mask16_u16_scalar, mask16_u16_avx2, mask16_u16_avx512;
    i32, 64, mask16_i32, match16_i32, mask16_i32_scalar, mask16_i32_avx2, mask16_i32_avx512;
    u32, 64, mask16_u32, match16_u32, mask16_u32_scalar, mask16_u32_avx2, mask16_u32_avx512;
    i64, 128, mask16_i64, match16_i64, mask16_i64_scalar, mask16_i64_avx2, mask16_i64_avx512;
    u64, 128, mask16_u64, match16_u64, mask16_u64_scalar, mask16_u64_avx2, mask16_u64_avx512;
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::{Cmp, Sel16};
    use std::arch::x86_64::*;

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512vbmi2")]
    pub unsafe fn indexes16_vbmi2(mask: u16) -> Sel16 {
        let iota = _mm_set_epi8(15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0);
        let packed = _mm_maskz_compress_epi8(mask, iota);
        let mut idx = [0u8; 16];
        // SAFETY: sixteen writable bytes; the store is unaligned.
        unsafe { _mm_storeu_si128(idx.as_mut_ptr() as *mut __m128i, packed) };
        Sel16 { idx, len: mask.count_ones() as u8 }
    }

    /// From the masks "equal" and "cell greater", each computed only when
    /// asked for, the mask of `op`. `lt` is "value greater than cell".
    #[inline(always)]
    fn of(op: Cmp, eq: impl FnOnce() -> u16, gt: impl FnOnce() -> u16, lt: impl FnOnce() -> u16) -> u16 {
        match op {
            Cmp::Eq => eq(),
            Cmp::Ne => !eq(),
            Cmp::Gt => gt(),
            Cmp::Le => !gt(),
            Cmp::Lt => lt(),
            Cmp::Ge => !lt(),
        }
    }

    // AVX2 compares signed integers only; an unsigned one is compared with
    // its top bit flipped on both sides, which keeps the order.

    macro_rules! avx2_w1 {
        ($name:ident, $ty:ty, $bias:expr) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8; 16], op: Cmp, value: $ty) -> u16 {
                let bias = _mm_set1_epi8($bias);
                // SAFETY: sixteen readable bytes; the load is unaligned.
                let v = _mm_xor_si128(unsafe { _mm_loadu_si128(cells.as_ptr() as *const __m128i) }, bias);
                let k = _mm_xor_si128(_mm_set1_epi8(value as i8), bias);
                of(
                    op,
                    || _mm_movemask_epi8(_mm_cmpeq_epi8(v, k)) as u16,
                    || _mm_movemask_epi8(_mm_cmpgt_epi8(v, k)) as u16,
                    || _mm_movemask_epi8(_mm_cmpgt_epi8(k, v)) as u16,
                )
            }
        };
    }
    avx2_w1!(mask16_i8_avx2, i8, 0);
    avx2_w1!(mask16_u8_avx2, u8, i8::MIN);

    macro_rules! avx2_w2 {
        ($name:ident, $ty:ty, $bias:expr) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8; 32], op: Cmp, value: $ty) -> u16 {
                let bias = _mm256_set1_epi16($bias);
                // SAFETY: thirty-two readable bytes; the load is unaligned.
                let v = _mm256_xor_si256(unsafe { _mm256_loadu_si256(cells.as_ptr() as *const __m256i) }, bias);
                let k = _mm256_xor_si256(_mm256_set1_epi16(value as i16), bias);
                // Sixteen 16-bit lanes of all ones or none to a bit each:
                // packed to bytes within each half, then one bit a byte.
                let bits = |m: __m256i| {
                    let packed = _mm256_movemask_epi8(_mm256_packs_epi16(m, _mm256_setzero_si256())) as u32;
                    ((packed & 0xff) | (packed >> 16 & 0xff) << 8) as u16
                };
                of(
                    op,
                    || bits(_mm256_cmpeq_epi16(v, k)),
                    || bits(_mm256_cmpgt_epi16(v, k)),
                    || bits(_mm256_cmpgt_epi16(k, v)),
                )
            }
        };
    }
    avx2_w2!(mask16_i16_avx2, i16, 0);
    avx2_w2!(mask16_u16_avx2, u16, i16::MIN);

    macro_rules! avx2_w4 {
        ($name:ident, $ty:ty, $bias:expr) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8; 64], op: Cmp, value: $ty) -> u16 {
                let bias = _mm256_set1_epi32($bias);
                let p = cells.as_ptr() as *const __m256i;
                // SAFETY: sixty-four readable bytes; the loads are unaligned.
                let (a, b) = unsafe { (_mm256_loadu_si256(p), _mm256_loadu_si256(p.add(1))) };
                let (a, b) = (_mm256_xor_si256(a, bias), _mm256_xor_si256(b, bias));
                let k = _mm256_xor_si256(_mm256_set1_epi32(value as i32), bias);
                let bits = |x: __m256i, y: __m256i| {
                    (_mm256_movemask_ps(_mm256_castsi256_ps(x)) as u16) | (_mm256_movemask_ps(_mm256_castsi256_ps(y)) as u16) << 8
                };
                of(
                    op,
                    || bits(_mm256_cmpeq_epi32(a, k), _mm256_cmpeq_epi32(b, k)),
                    || bits(_mm256_cmpgt_epi32(a, k), _mm256_cmpgt_epi32(b, k)),
                    || bits(_mm256_cmpgt_epi32(k, a), _mm256_cmpgt_epi32(k, b)),
                )
            }
        };
    }
    avx2_w4!(mask16_i32_avx2, i32, 0);
    avx2_w4!(mask16_u32_avx2, u32, i32::MIN);

    macro_rules! avx2_w8 {
        ($name:ident, $ty:ty, $bias:expr) => {
            #[target_feature(enable = "avx2")]
            pub unsafe fn $name(cells: &[u8; 128], op: Cmp, value: $ty) -> u16 {
                let bias = _mm256_set1_epi64x($bias);
                let p = cells.as_ptr() as *const __m256i;
                // SAFETY: 128 readable bytes; the loads are unaligned.
                let v: [__m256i; 4] = unsafe {
                    [
                        _mm256_xor_si256(_mm256_loadu_si256(p), bias),
                        _mm256_xor_si256(_mm256_loadu_si256(p.add(1)), bias),
                        _mm256_xor_si256(_mm256_loadu_si256(p.add(2)), bias),
                        _mm256_xor_si256(_mm256_loadu_si256(p.add(3)), bias),
                    ]
                };
                let k = _mm256_xor_si256(_mm256_set1_epi64x(value as i64), bias);
                let bits = |m: [__m256i; 4]| {
                    let four = |x: __m256i| _mm256_movemask_pd(_mm256_castsi256_pd(x)) as u16;
                    four(m[0]) | four(m[1]) << 4 | four(m[2]) << 8 | four(m[3]) << 12
                };
                of(
                    op,
                    || bits(v.map(|x| _mm256_cmpeq_epi64(x, k))),
                    || bits(v.map(|x| _mm256_cmpgt_epi64(x, k))),
                    || bits(v.map(|x| _mm256_cmpgt_epi64(k, x))),
                )
            }
        };
    }
    avx2_w8!(mask16_i64_avx2, i64, 0);
    avx2_w8!(mask16_u64_avx2, u64, i64::MIN);

    // AVX-512 compares into a mask register, signed or unsigned, with the
    // comparison an immediate: one instruction a register.

    macro_rules! avx512 {
        ($name:ident, $ty:ty, $bytes:literal, |$p:ident, $k:ident, $imm:ident| $body:expr, $set:expr) => {
            #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
            pub unsafe fn $name(cells: &[u8; $bytes], op: Cmp, value: $ty) -> u16 {
                let $p = cells.as_ptr();
                let $k = $set(value);
                macro_rules! go {
                    ($i:expr) => {{
                        const $imm: i32 = $i;
                        // SAFETY: the loads read the array's bytes, unaligned.
                        unsafe { $body }
                    }};
                }
                match op {
                    Cmp::Eq => go!(_MM_CMPINT_EQ),
                    Cmp::Ne => go!(_MM_CMPINT_NE),
                    Cmp::Lt => go!(_MM_CMPINT_LT),
                    Cmp::Le => go!(_MM_CMPINT_LE),
                    Cmp::Gt => go!(_MM_CMPINT_NLE),
                    Cmp::Ge => go!(_MM_CMPINT_NLT),
                }
            }
        };
    }

    avx512!(mask16_i8_avx512, i8, 16,
        |p, k, IMM| _mm_cmp_epi8_mask::<IMM>(_mm_loadu_si128(p as *const __m128i), k),
        |v: i8| _mm_set1_epi8(v));
    avx512!(mask16_u8_avx512, u8, 16,
        |p, k, IMM| _mm_cmp_epu8_mask::<IMM>(_mm_loadu_si128(p as *const __m128i), k),
        |v: u8| _mm_set1_epi8(v as i8));
    avx512!(mask16_i16_avx512, i16, 32,
        |p, k, IMM| _mm256_cmp_epi16_mask::<IMM>(_mm256_loadu_si256(p as *const __m256i), k),
        |v: i16| _mm256_set1_epi16(v));
    avx512!(mask16_u16_avx512, u16, 32,
        |p, k, IMM| _mm256_cmp_epu16_mask::<IMM>(_mm256_loadu_si256(p as *const __m256i), k),
        |v: u16| _mm256_set1_epi16(v as i16));
    avx512!(mask16_i32_avx512, i32, 64,
        |p, k, IMM| _mm512_cmp_epi32_mask::<IMM>(_mm512_loadu_si512(p as *const __m512i), k),
        |v: i32| _mm512_set1_epi32(v));
    avx512!(mask16_u32_avx512, u32, 64,
        |p, k, IMM| _mm512_cmp_epu32_mask::<IMM>(_mm512_loadu_si512(p as *const __m512i), k),
        |v: u32| _mm512_set1_epi32(v as i32));
    avx512!(mask16_i64_avx512, i64, 128,
        |p, k, IMM| (_mm512_cmp_epi64_mask::<IMM>(_mm512_loadu_si512(p as *const __m512i), k) as u16)
            | (_mm512_cmp_epi64_mask::<IMM>(_mm512_loadu_si512(p.add(64) as *const __m512i), k) as u16) << 8,
        |v: i64| _mm512_set1_epi64(v));
    avx512!(mask16_u64_avx512, u64, 128,
        |p, k, IMM| (_mm512_cmp_epu64_mask::<IMM>(_mm512_loadu_si512(p as *const __m512i), k) as u16)
            | (_mm512_cmp_epu64_mask::<IMM>(_mm512_loadu_si512(p.add(64) as *const __m512i), k) as u16) << 8,
        |v: u64| _mm512_set1_epi64(v as i64));
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPS: [Cmp; 6] = [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge];

    #[test]
    fn every_mask_has_its_positions() {
        for mask in 0..=u16::MAX {
            let expected: Vec<u8> = (0..16u8).filter(|i| mask >> i & 1 == 1).collect();
            assert_eq!(indexes16_table(mask).as_slice(), expected.as_slice(), "{mask:#x}");
            for simd in Simd::runnable() {
                assert_eq!(indexes16(simd, mask).as_slice(), expected.as_slice(), "{simd:?} {mask:#x}");
            }
        }
    }

    macro_rules! held_to_the_loop {
        ($test:ident, $ty:ty, $bytes:literal, $mask:ident, $matching:ident, $scalar:ident) => {
            #[test]
            fn $test() {
                let mut rng = fastrand::Rng::with_seed(11);
                let extremes = [<$ty>::MIN, <$ty>::MAX, 0, 1, <$ty>::MAX / 2, <$ty>::MIN / 2];
                let mut matched = 0usize;
                for _ in 0..4000 {
                    // Few distinct values, the type's extremes among them,
                    // so cells meet the value and sit on both sides of it.
                    let pool: Vec<$ty> = (0..rng.usize(1..5))
                        .map(|_| if rng.bool() { extremes[rng.usize(..extremes.len())] } else { rng.u64(..) as $ty })
                        .collect();
                    let mut cells = [0u8; $bytes];
                    const W: usize = std::mem::size_of::<$ty>();
                    for i in 0..16 {
                        cells[i * W..(i + 1) * W].copy_from_slice(&pool[rng.usize(..pool.len())].to_le_bytes());
                    }
                    let value = if rng.u8(..4) == 0 { rng.u64(..) as $ty } else { pool[rng.usize(..pool.len())] };
                    for op in OPS {
                        let expected = $scalar(&cells, op, value);
                        let positions: Vec<u8> = (0..16u8).filter(|i| expected >> i & 1 == 1).collect();
                        matched += positions.len();
                        for simd in Simd::runnable() {
                            assert_eq!($mask(simd, &cells, op, value), expected, "{simd:?} {op:?} {value} {cells:?}");
                            assert_eq!($matching(simd, &cells, op, value).as_slice(), positions.as_slice(), "{simd:?} {op:?}");
                        }
                    }
                }
                assert!(matched > 16 * 4000, "only {matched} cells matched");
            }
        };
    }

    held_to_the_loop!(i8_cells, i8, 16, mask16_i8, match16_i8, mask16_i8_scalar);
    held_to_the_loop!(u8_cells, u8, 16, mask16_u8, match16_u8, mask16_u8_scalar);
    held_to_the_loop!(i16_cells, i16, 32, mask16_i16, match16_i16, mask16_i16_scalar);
    held_to_the_loop!(u16_cells, u16, 32, mask16_u16, match16_u16, mask16_u16_scalar);
    held_to_the_loop!(i32_cells, i32, 64, mask16_i32, match16_i32, mask16_i32_scalar);
    held_to_the_loop!(u32_cells, u32, 64, mask16_u32, match16_u32, mask16_u32_scalar);
    held_to_the_loop!(i64_cells, i64, 128, mask16_i64, match16_i64, mask16_i64_scalar);
    held_to_the_loop!(u64_cells, u64, 128, mask16_u64, match16_u64, mask16_u64_scalar);
}
