//! Rows hashed a column at a time.
//!
//! A row's hash starts at zero and takes in one word per key column, so a
//! key of any number of columns is hashed by as many passes of one short
//! loop, each over values that lie next to each other. A single column's
//! words never share a hash; two rows of several columns may, and whoever
//! uses the hashes compares the rows themselves before calling them equal.

use crate::vec64::each_level;
use crate::{Level, Simd};

each_level! {
    /// Takes `words[i]` into `hashes[i]`. `by` is odd (a hash by an even
    /// one loses bits) and kept from whoever chooses the keys.
    pub fn mix(hashes: &mut [u64], words: &[i64], by: u64) {
        assert!(hashes.len() == words.len(), "a word for every row");
        for (h, w) in hashes.iter_mut().zip(words) {
            let x = (*h ^ *w as u64).wrapping_mul(by);
            *h = x ^ (x >> 32);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_level_hashes_alike() {
        let mut rng = fastrand::Rng::with_seed(5);
        for n in [0usize, 1, 3, 4, 7, 8, 9, 63, 64, 65, 1000] {
            let cols: Vec<Vec<i64>> = (0..3).map(|_| (0..n).map(|_| rng.i64(..)).collect()).collect();
            let by = rng.u64(..) | 1;
            let of = |simd: Simd| {
                let mut h = vec![0u64; n];
                cols.iter().for_each(|c| mix(simd, &mut h, c, by));
                h
            };
            let want = of(Simd::scalar());
            for simd in Simd::runnable() {
                assert_eq!(of(simd), want, "{n} rows at {:?}", simd.level());
            }
        }
    }

    #[test]
    fn one_column_never_collides() {
        let words: Vec<i64> = (0..200_000).chain((0..200_000).map(|i| i << 40)).chain([i64::MIN, i64::MAX, -1]).collect();
        let mut h = vec![0u64; words.len()];
        mix(Simd::detect(), &mut h, &words, 0x9E37_79B9_7F4A_7C15);
        let of: std::collections::HashMap<u64, i64> = h.iter().copied().zip(words.iter().copied()).collect();
        let distinct: std::collections::HashSet<i64> = words.iter().copied().collect();
        assert_eq!(of.len(), distinct.len());
    }
}
