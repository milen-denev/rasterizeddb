//! RasterizedDB's lowest-level kernels.
//!
//! Each function here does one narrow thing over column cells as the engine
//! stores them (little-endian, end to end, unaligned) and does it with the
//! widest instructions the machine has: which of sixteen cells match a
//! value, a column's sum, its least and greatest, how many of its NULL flags
//! are set. Nothing here knows about rows, types' names or SQL; the engine
//! decides when a kernel's answer is the one it needs and calls it.
//!
//! Every kernel has three forms: a plain loop, which is the reference; one
//! for AVX2, the level the engine is built for; and, where it differs, one
//! for AVX-512. The caller picks with a [`Simd`], which can only be made for
//! instructions the processor has ([`Simd::detect`]) or by a caller that
//! has checked for itself ([`Simd::assume`]). Each form is held to the
//! reference over generated input by the tests.

#![cfg_attr(not(target_arch = "x86_64"), allow(unused))]

pub mod arith;
pub mod bits;
pub mod bytes;
pub mod cmp;
pub mod floats;
pub mod gather;
pub mod group;
pub mod hash;
pub mod pack;
pub mod probe;
pub mod rank;
pub mod runs;
pub mod select;
pub mod sum;
pub mod table;
pub mod vec64;

/// The instructions a kernel may use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// Plain loops. The compiler may still vectorise them.
    Scalar,
    /// AVX2, with BMI1/BMI2/POPCNT/LZCNT (x86-64-v3).
    Avx2,
    /// AVX-512 F, BW, VL and DQ, on top of AVX2.
    Avx512,
}

/// Proof that the processor runs a [`Level`]'s instructions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Simd {
    level: Level,
    /// AVX-512 VBMI2, which has the byte compress: not every AVX-512
    /// processor has it (Skylake-SP does not).
    vbmi2: bool,
}

impl Simd {
    /// Plain loops only.
    pub const fn scalar() -> Simd {
        Simd { level: Level::Scalar, vbmi2: false }
    }

    /// The best level this processor runs.
    pub fn detect() -> Simd {
        #[cfg(target_arch = "x86_64")]
        {
            let avx2 = std::arch::is_x86_feature_detected!("avx2")
                && std::arch::is_x86_feature_detected!("bmi1")
                && std::arch::is_x86_feature_detected!("bmi2")
                && std::arch::is_x86_feature_detected!("popcnt");
            let avx512 = avx2
                && std::arch::is_x86_feature_detected!("avx512f")
                && std::arch::is_x86_feature_detected!("avx512bw")
                && std::arch::is_x86_feature_detected!("avx512vl")
                && std::arch::is_x86_feature_detected!("avx512dq");
            let vbmi2 = avx512 && std::arch::is_x86_feature_detected!("avx512vbmi2");
            if avx512 {
                return Simd { level: Level::Avx512, vbmi2 };
            }
            if avx2 {
                return Simd { level: Level::Avx2, vbmi2: false };
            }
        }
        Simd::scalar()
    }

    /// The best level this processor runs that is no higher than `most`.
    pub fn at_most(most: Level) -> Simd {
        let best = Simd::detect();
        if best.level <= most {
            return best;
        }
        Simd { level: most, vbmi2: false }
    }

    /// A level the caller has checked the processor for.
    ///
    /// # Safety
    /// The processor must run every instruction of `level` (and AVX-512
    /// VBMI2 when `vbmi2`), and the operating system must save their state.
    pub const unsafe fn assume(level: Level, vbmi2: bool) -> Simd {
        Simd { level, vbmi2 }
    }

    pub const fn level(self) -> Level {
        self.level
    }

    pub const fn has_vbmi2(self) -> bool {
        self.vbmi2
    }

    /// Every level this processor runs, lowest first: what a test holds a
    /// kernel to.
    pub fn runnable() -> Vec<Simd> {
        let best = Simd::detect();
        let mut all = vec![Simd::scalar()];
        if best.level >= Level::Avx2 {
            all.push(Simd { level: Level::Avx2, vbmi2: false });
        }
        if best.level >= Level::Avx512 {
            all.push(Simd { level: Level::Avx512, vbmi2: false });
            if best.vbmi2 {
                all.push(best);
            }
        }
        all
    }
}
