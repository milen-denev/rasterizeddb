//! Keys numbered in their order.
//!
//! A set of integer keys kept as a bit for every key there could be between
//! the smallest and the largest, and beside every 32 of those bits how many
//! are set before them. One eight-byte word then says both whether a key is
//! there and which one it is, counted from the smallest: a key costs two
//! bits for each place in the range, where an array of rows ([`probe`])
//! takes four bytes and a hash table sixteen a slot or more. Keys stored in
//! order (an id, the key of a table loaded by it) are their own row
//! numbers, so nothing else is kept for them.
//!
//! [`probe`]: crate::probe

use crate::{Level, Simd};

/// What a key that is not in the set finds.
pub const NONE: u32 = u32::MAX;

pub struct Ranks {
    lo: i64,
    /// Bits of 32 places in the lower half, the keys before them in the
    /// upper.
    words: Vec<u64>,
    len: usize,
}

impl Ranks {
    /// An empty set with places for `lo..=hi`: [`Self::add`] its keys, then
    /// [`Self::seal`] it.
    ///
    /// # Panics
    /// When `hi` is below `lo`, or the range too long for memory.
    pub fn over(lo: i64, hi: i64) -> Ranks {
        assert!(lo <= hi, "a range");
        let span = hi.wrapping_sub(lo) as u64;
        Ranks { lo, words: vec![0; (span / 32 + 1) as usize], len: 0 }
    }

    /// # Panics
    /// When `key` is outside the range.
    #[inline(always)]
    pub fn add(&mut self, key: i64) {
        let at = key.wrapping_sub(self.lo) as u64;
        self.words[(at / 32) as usize] |= 1 << (at % 32);
    }

    /// The set as a bit a place, thirty-two to a word: what
    /// [`crate::probe::member`] asks. Before or after [`Self::seal`].
    pub fn bits(&self) -> Vec<u32> {
        self.words.iter().map(|w| *w as u32).collect()
    }

    /// Counts the keys. To be called once, after the last one.
    ///
    /// # Panics
    /// With `u32::MAX` keys or more.
    pub fn seal(&mut self) {
        let mut n = 0u64;
        for w in &mut self.words {
            let bits = *w as u32;
            *w = bits as u64 | n << 32;
            n += bits.count_ones() as u64;
            assert!(n < NONE as u64, "fewer keys than a row number counts");
        }
        self.len = n as usize;
    }

    /// How many keys there are.
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// How many keys are smaller than `key`, or [`NONE`] when it is not
    /// there itself.
    #[inline(always)]
    pub fn rank(&self, key: i64) -> u32 {
        let at = key.wrapping_sub(self.lo) as u64;
        let w = self.words.get((at / 32) as usize).copied().unwrap_or(0);
        let bit = 1u64 << (at % 32);
        if w & bit == 0 { NONE } else { (w >> 32) as u32 + (w & (bit - 1)).count_ones() }
    }

    /// [`Self::rank`] of every key.
    ///
    /// # Panics
    /// When the lengths differ.
    pub fn lookup(&self, simd: Simd, keys: &[i64], out: &mut [u32]) {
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
                    Level::Avx512 => x86::lookup_avx512(keys.as_ptr(), done, self.lo, &self.words, out.as_mut_ptr()),
                    Level::Avx2 => x86::lookup_avx2(keys.as_ptr(), done, self.lo, &self.words, out.as_mut_ptr()),
                    Level::Scalar => done = 0,
                }
            }
        }
        let _ = simd;
        for (o, k) in out[done * 8..].iter_mut().zip(&keys[done * 8..]) {
            *o = self.rank(*k);
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::NONE;
    use std::arch::x86_64::*;

    /// The bits set in each 64-bit lane, by the number in each half byte.
    ///
    /// # Safety
    /// A processor with AVX-512 F and BW.
    #[inline]
    #[target_feature(enable = "avx512f,avx512bw")]
    unsafe fn ones_avx512(v: __m512i) -> __m512i {
        let of = _mm512_broadcast_i32x4(_mm_setr_epi8(0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4));
        let low = _mm512_set1_epi8(15);
        let a = _mm512_shuffle_epi8(of, _mm512_and_si512(v, low));
        let b = _mm512_shuffle_epi8(of, _mm512_and_si512(_mm512_srli_epi16::<4>(v), low));
        _mm512_sad_epu8(_mm512_add_epi8(a, b), _mm512_setzero_si512())
    }

    /// # Safety
    /// `eights * 8` readable keys and writable places.
    #[target_feature(enable = "avx512f,avx512bw,avx512vl")]
    pub unsafe fn lookup_avx512(keys: *const i64, eights: usize, lo: i64, words: &[u64], out: *mut u32) {
        let lo = _mm512_set1_epi64(lo);
        let len = _mm512_set1_epi64(words.len() as i64);
        let (one, low) = (_mm512_set1_epi64(1), _mm512_set1_epi64(31));
        let none = _mm256_set1_epi32(NONE as i32);
        for k in 0..eights {
            // SAFETY: the caller's keys and places; only words below the
            // set's length are read.
            unsafe {
                let at = _mm512_sub_epi64(_mm512_loadu_si512(keys.add(k * 8) as *const _), lo);
                let word = _mm512_srli_epi64::<5>(at);
                let inside = _mm512_cmplt_epu64_mask(word, len);
                let w = _mm512_mask_i64gather_epi64::<8>(_mm512_setzero_si512(), inside, word, words.as_ptr() as *const _);
                let bit = _mm512_sllv_epi64(one, _mm512_and_si512(at, low));
                let held = _mm512_test_epi64_mask(w, bit);
                let before = ones_avx512(_mm512_and_si512(w, _mm512_sub_epi64(bit, one)));
                let rank = _mm512_cvtepi64_epi32(_mm512_add_epi64(_mm512_srli_epi64::<32>(w), before));
                _mm256_storeu_si256(out.add(k * 8) as *mut __m256i, _mm256_mask_mov_epi32(none, held, rank));
            }
        }
    }

    /// # Safety
    /// As [`lookup_avx512`].
    #[target_feature(enable = "avx2")]
    pub unsafe fn lookup_avx2(keys: *const i64, eights: usize, lo: i64, words: &[u64], out: *mut u32) {
        let lo = _mm256_set1_epi64x(lo);
        let len = _mm256_set1_epi64x(words.len() as i64);
        let (one, low) = (_mm256_set1_epi64x(1), _mm256_set1_epi64x(31));
        let zero = _mm256_setzero_si256();
        let of = _mm256_broadcastsi128_si256(_mm_setr_epi8(0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4));
        let half = _mm256_set1_epi8(15);
        let pick = _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6);
        for k in 0..eights * 2 {
            // SAFETY: the caller's keys and places; only words below the
            // set's length are read (a word number is never negative: zeros
            // shift in).
            unsafe {
                let at = _mm256_sub_epi64(_mm256_loadu_si256(keys.add(k * 4) as *const __m256i), lo);
                let word = _mm256_srli_epi64::<5>(at);
                let inside = _mm256_cmpgt_epi64(len, word);
                let w = _mm256_mask_i64gather_epi64::<8>(zero, words.as_ptr() as *const i64, word, inside);
                let bit = _mm256_sllv_epi64(one, _mm256_and_si256(at, low));
                let missing = _mm256_cmpeq_epi64(_mm256_and_si256(w, bit), zero);
                let v = _mm256_and_si256(w, _mm256_sub_epi64(bit, one));
                let a = _mm256_shuffle_epi8(of, _mm256_and_si256(v, half));
                let b = _mm256_shuffle_epi8(of, _mm256_and_si256(_mm256_srli_epi16::<4>(v), half));
                let before = _mm256_sad_epu8(_mm256_add_epi8(a, b), zero);
                let rank = _mm256_add_epi64(_mm256_srli_epi64::<32>(w), before);
                // ([`NONE`] is every bit set.)
                let rank = _mm256_permutevar8x32_epi32(_mm256_or_si256(rank, missing), pick);
                _mm_storeu_si128(out.add(k * 4) as *mut __m128i, _mm256_castsi256_si128(rank));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_numbered_in_order() {
        let mut rng = fastrand::Rng::with_seed(83);
        for (lo, span) in [(0i64, 1u64), (-7, 31), (5, 32), (i64::MIN, 100), (i64::MAX - 3000, 3001), (-1000, 100_000)] {
            for share in [1u64, 2, 40] {
                let hi = lo.wrapping_add(span as i64 - 1);
                let mut keys: Vec<i64> = (0..span).filter(|_| rng.u64(..share) == 0).map(|i| lo.wrapping_add(i as i64)).collect();
                let mut set = Ranks::over(lo, hi);
                let mut shuffled = keys.clone();
                rng.shuffle(&mut shuffled);
                // One added twice counts once.
                shuffled.extend(shuffled.first().copied());
                shuffled.iter().for_each(|k| set.add(*k));
                set.seal();
                let held = (0..span).map(|i| set.bits()[(i / 32) as usize] >> (i % 32) & 1).take(200).sum::<u32>();
                assert_eq!(held as usize, keys.iter().filter(|k| (k.wrapping_sub(lo) as u64) < 200).count());
                keys.sort_unstable();
                assert_eq!(set.len(), keys.len());
                assert_eq!(set.is_empty(), keys.is_empty());
                let mut asked: Vec<i64> = keys.iter().copied().take(5000).collect();
                for _ in 0..500 {
                    asked.push(match rng.u8(..4) {
                        0 => rng.i64(..),
                        1 => lo.wrapping_sub(rng.i64(..70)),
                        2 => hi.wrapping_add(rng.i64(..70)),
                        _ => lo.wrapping_add(rng.u64(..span) as i64),
                    });
                }
                let want: Vec<u32> = asked.iter().map(|k| keys.binary_search(k).map_or(NONE, |i| i as u32)).collect();
                for simd in Simd::runnable() {
                    for n in [0, 1, 7, 8, 9, asked.len()] {
                        let n = n.min(asked.len());
                        let mut out = vec![7u32; n];
                        set.lookup(simd, &asked[..n], &mut out);
                        assert_eq!(out, want[..n], "{span} from {lo} at {:?}", simd.level());
                    }
                }
            }
        }
    }
}
