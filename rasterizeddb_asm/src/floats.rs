//! Columns of doubles: made from scaled integers, and compared.

use crate::select::Cmp;
use crate::vec64::each_level;
use crate::{Level, Simd};

/// Magnitudes up to this are [`from_scaled`]'s: what can be told from the
/// low bits of a double by adding 1.5 * 2^52 to it.
pub const SCALED_MOST: i64 = (1 << 51) - 1;

each_level! {
    /// `x[i] / by`, each value's magnitude at most [`SCALED_MOST`] (the
    /// result of another means nothing). Divided, not multiplied by the
    /// inverse: the quotient of a decimal's digits by its power of ten is
    /// the very double its text is read as.
    pub fn from_scaled(x: &[i64], by: f64, out: &mut [f64]) {
        const MAGIC: f64 = 6_755_399_441_055_744.0;
        assert!(x.len() == out.len(), "a place for every value");
        for (o, x) in out.iter_mut().zip(x) {
            *o = (f64::from_bits(MAGIC.to_bits().wrapping_add(*x as u64)) - MAGIC) / by;
        }
    }

    /// Each value as the nearest of 32 bits.
    pub fn narrowed(x: &mut [f64]) {
        for x in x {
            *x = *x as f32 as f64;
        }
    }
}

/// Bit `i` of `out` set when `x[i]` compares so with `k`, which is a number;
/// NaN is greater than any, as PostgreSQL has it. The bits past the last
/// value are zero.
///
/// # Panics
/// When `out` has no word for every 64 values.
pub fn compare(simd: Simd, x: &[f64], op: Cmp, k: f64, out: &mut [u64]) {
    let out = &mut out[..x.len().div_ceil(64)];
    out.fill(0);
    let mut done = 0;
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 {
        done = x.len() / 8 * 8;
        // SAFETY: a `Simd` of a level says the processor has it.
        unsafe {
            if simd.level() == Level::Avx512 {
                x86::compare_avx512(&x[..done], op, k, out);
            } else {
                x86::compare_avx2(&x[..done], op, k, out);
            }
        }
    }
    let _ = simd;
    for (i, v) in x.iter().enumerate().skip(done) {
        out[i / 64] |= (holds(*v, op, k) as u64) << (i % 64);
    }
}

#[allow(clippy::neg_cmp_op_on_partial_ord)]
fn holds(v: f64, op: Cmp, k: f64) -> bool {
    match op {
        Cmp::Eq => v == k,
        Cmp::Ne => v != k,
        Cmp::Lt => v < k,
        Cmp::Le => v <= k,
        Cmp::Gt => !(v <= k),
        Cmp::Ge => !(v < k),
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::Cmp;
    use std::arch::x86_64::*;

    macro_rules! by_op {
        ($op:expr, $run:ident) => {
            match $op {
                Cmp::Eq => $run!(_CMP_EQ_OQ),
                Cmp::Ne => $run!(_CMP_NEQ_UQ),
                Cmp::Lt => $run!(_CMP_LT_OQ),
                Cmp::Le => $run!(_CMP_LE_OQ),
                Cmp::Gt => $run!(_CMP_NLE_UQ),
                Cmp::Ge => $run!(_CMP_NLT_UQ),
            }
        };
    }

    /// # Safety
    /// `x.len()` a multiple of 8, and a word at `out` for every 64.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn compare_avx512(x: &[f64], op: Cmp, k: f64, out: &mut [u64]) {
        let k = _mm512_set1_pd(k);
        macro_rules! run {
            ($p:ident) => {
                for (o, x) in out.iter_mut().zip(x.chunks(64)) {
                    for (j, x) in x.chunks_exact(8).enumerate() {
                        // SAFETY: eight values.
                        let m = unsafe { _mm512_cmp_pd_mask::<$p>(_mm512_loadu_pd(x.as_ptr()), k) };
                        *o |= (m as u64) << (j * 8);
                    }
                }
            };
        }
        by_op!(op, run)
    }

    /// # Safety
    /// As [`compare_avx512`].
    #[target_feature(enable = "avx2")]
    pub unsafe fn compare_avx2(x: &[f64], op: Cmp, k: f64, out: &mut [u64]) {
        let k = _mm256_set1_pd(k);
        macro_rules! run {
            ($p:ident) => {
                for (o, x) in out.iter_mut().zip(x.chunks(64)) {
                    for (j, x) in x.chunks_exact(4).enumerate() {
                        // SAFETY: four values.
                        let m = unsafe { _mm256_movemask_pd(_mm256_cmp_pd::<$p>(_mm256_loadu_pd(x.as_ptr()), k)) };
                        *o |= (m as u32 as u64) << (j * 4);
                    }
                }
            };
        }
        by_op!(op, run)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scaled_integers_are_the_doubles_of_their_text() {
        let mut rng = fastrand::Rng::with_seed(5);
        for places in 0..16 {
            let by = 10f64.powi(places);
            let x: Vec<i64> = [0, 1, -1, SCALED_MOST, -SCALED_MOST]
                .into_iter()
                .chain((0..200).map(|_| rng.i64(-SCALED_MOST..=SCALED_MOST) >> rng.u32(0..50)))
                .collect();
            for simd in Simd::runnable() {
                let mut got = vec![0.5; x.len()];
                from_scaled(simd, &x, by, &mut got);
                for (x, got) in x.iter().zip(got) {
                    let text = format!("{x}e-{places}").parse::<f64>().unwrap();
                    assert_eq!(text.to_bits(), got.to_bits(), "{x}e-{places} {simd:?}");
                }
            }
        }
    }

    #[test]
    fn comparisons_have_nan_the_greatest() {
        let mut rng = fastrand::Rng::with_seed(6);
        let some = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -0.0, 1.5, -1.5, 1e300];
        for n in [0usize, 1, 7, 8, 63, 64, 65, 200] {
            let x: Vec<f64> = (0..n).map(|_| some[rng.usize(..some.len())]).collect();
            for op in [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge] {
                for k in [0.0, 1.5, f64::INFINITY] {
                    for simd in Simd::runnable() {
                        let mut out = vec![u64::MAX; n.div_ceil(64) + 1];
                        compare(simd, &x, op, k, &mut out);
                        for (i, v) in x.iter().enumerate() {
                            let ord = v.partial_cmp(&k).unwrap_or(std::cmp::Ordering::Greater);
                            assert_eq!(out[i / 64] >> (i % 64) & 1 == 1, op.holds(ord), "{v} {op:?} {k} {simd:?}");
                        }
                        assert!(n % 64 == 0 || out[n / 64] >> (n % 64) == 0);
                    }
                }
            }
        }
    }
}
