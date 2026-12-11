//! Bytes and bit masks.

use crate::{Level, Simd};

/// How many bytes of `bytes` are not zero. A column of one-byte NULL flags
/// answers how many rows are NULL.
pub fn count_nonzero(simd: Simd, bytes: &[u8]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 {
        // SAFETY: a `Simd` of this level says the processor has AVX2.
        return unsafe { x86::count_nonzero_avx2(bytes) };
    }
    let _ = simd;
    count_nonzero_scalar(bytes)
}

pub fn count_nonzero_scalar(bytes: &[u8]) -> usize {
    bytes.iter().filter(|b| **b != 0).count()
}

/// The positions of the set bits of `words`, lowest first, appended to
/// `out`: a keep mask as the rows it keeps. Bit `i` of word `w` is position
/// `64 * w + i`; positions at or past `limit` are left out.
pub fn mask_positions(words: &[u64], limit: usize, out: &mut Vec<u32>) {
    for (w, word) in words.iter().enumerate() {
        let mut word = *word;
        let base = w * 64;
        if base >= limit {
            break;
        }
        if limit - base < 64 {
            word &= (1u64 << (limit - base)) - 1;
        }
        out.reserve(word.count_ones() as usize);
        while word != 0 {
            out.push((base + word.trailing_zeros() as usize) as u32);
            word &= word - 1;
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    #[target_feature(enable = "avx2,popcnt")]
    pub unsafe fn count_nonzero_avx2(bytes: &[u8]) -> usize {
        let zero = _mm256_setzero_si256();
        let mut chunks = bytes.chunks_exact(32);
        let mut zeros = 0usize;
        for chunk in &mut chunks {
            // SAFETY: the chunk is 32 readable bytes; the load is unaligned.
            let v = unsafe { _mm256_loadu_si256(chunk.as_ptr() as *const __m256i) };
            zeros += (_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, zero)) as u32).count_ones() as usize;
        }
        let tail = chunks.remainder();
        (bytes.len() - tail.len() - zeros) + super::count_nonzero_scalar(tail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nonzero_bytes_are_counted_at_every_level() {
        let mut rng = fastrand::Rng::with_seed(3);
        for len in (0..200).chain([1000, 4096, 4097]) {
            let bytes: Vec<u8> = (0..len).map(|_| if rng.u8(..3) == 0 { rng.u8(..) } else { 0 }).collect();
            let expected = count_nonzero_scalar(&bytes);
            for simd in Simd::runnable() {
                assert_eq!(count_nonzero(simd, &bytes), expected, "{simd:?}, {len} bytes");
            }
        }
    }

    #[test]
    fn a_mask_gives_its_positions_below_the_limit() {
        let mut rng = fastrand::Rng::with_seed(4);
        for _ in 0..500 {
            let words: Vec<u64> = (0..rng.usize(..5)).map(|_| rng.u64(..) & rng.u64(..)).collect();
            let limit = rng.usize(..=words.len() * 64 + 3);
            let mut got = vec![7];
            mask_positions(&words, limit, &mut got);
            let mut expected = vec![7u32];
            for i in 0..(words.len() * 64).min(limit) {
                if words[i / 64] >> (i % 64) & 1 == 1 {
                    expected.push(i as u32);
                }
            }
            assert_eq!(got, expected);
        }
    }
}
