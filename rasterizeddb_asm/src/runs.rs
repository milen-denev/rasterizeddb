//! Columns stored as runs: a value, and the row after its last.
//!
//! `ends[r]` is where run `r` ends, counted from the column's first row, so
//! the runs of any stretch of rows are found by a search and each question
//! about a value is asked once a run.

use crate::{Level, Simd};
use crate::vec64::each_level;

/// The first run with a row at `row` or past it.
pub fn at(ends: &[u32], row: u32) -> usize {
    ends.partition_point(|e| *e <= row)
}

each_level! {
    /// Rows `start..start + out.len()`, each its run's value. `values` and
    /// `ends` begin with the run that holds row `start`.
    ///
    /// # Panics
    /// When the runs end before the rows do.
    pub fn expand(values: &[i64], ends: &[u32], start: u32, out: &mut [i64]) {
        let rows = out.len();
        let mut from = 0usize;
        for (v, e) in values.iter().zip(ends) {
            if from >= rows {
                break;
            }
            let to = ((*e - start) as usize).min(rows);
            // Most runs are short: eight values stored, the next run's over
            // those it does not have.
            if to <= from + 8 && from + 8 <= rows {
                out[from..from + 8].copy_from_slice(&[*v; 8]);
            } else {
                out[from..to].fill(*v);
            }
            from = to;
        }
        assert!(from >= rows, "runs for every row");
    }
}

/// Sets bit `i` of `out` for every row `start + i` whose run `held` has a
/// bit for. `ends` begins with the run that holds row `start`, as `held`
/// does; bits for runs past the last row are passed over.
pub fn spread(held: &[u64], ends: &[u32], start: u32, rows: usize, out: &mut [u64]) {
    for (w, word) in held.iter().enumerate() {
        let mut word = *word;
        while word != 0 {
            let r = w * 64 + word.trailing_zeros() as usize;
            word &= word - 1;
            let from = if r == 0 { 0 } else { (ends[r - 1] - start) as usize };
            if from >= rows {
                return;
            }
            set(out, from, ((ends[r] - start) as usize).min(rows));
        }
    }
}

/// Sets the bits `from..to`.
#[inline(always)]
fn set(out: &mut [u64], from: usize, to: usize) {
    let (a, b) = (from / 64, (to - 1) / 64);
    let first = u64::MAX << (from % 64);
    let last = u64::MAX >> (63 - (to - 1) % 64);
    if a == b {
        out[a] |= first & last;
        return;
    }
    out[a] |= first;
    out[a + 1..b].fill(u64::MAX);
    out[b] |= last;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_stretch_of_rows() {
        let mut rng = fastrand::Rng::with_seed(29);
        for longest in [1u32, 4, 9, 300] {
            let (mut values, mut ends, mut rows) = (Vec::new(), Vec::new(), Vec::new());
            for r in 0..700i64 {
                let len = rng.u32(1..=longest);
                values.push(r * 7 - 1000);
                rows.extend(std::iter::repeat_n(r, len as usize));
                ends.push(rows.len() as u32);
            }
            for _ in 0..300 {
                let start = rng.usize(..rows.len());
                let len = rng.usize(..=rows.len() - start);
                let first = at(&ends, start as u32);
                assert_eq!(first as i64, rows[start]);
                let want: Vec<i64> = rows[start..start + len].iter().map(|r| values[*r as usize]).collect();
                for simd in Simd::runnable() {
                    let mut out = vec![5i64; len];
                    expand(simd, &values[first..], &ends[first..], start as u32, &mut out);
                    assert_eq!(out, want, "{len} rows from {start} at {:?}", simd.level());
                }
                let held: Vec<u64> = (0..(values.len() - first).div_ceil(64)).map(|_| rng.u64(..)).collect();
                // (No bit past the last run.)
                let mut held = held;
                if (values.len() - first) % 64 != 0 {
                    *held.last_mut().unwrap() &= (1 << ((values.len() - first) % 64)) - 1;
                }
                let mut out = vec![0u64; len.div_ceil(64)];
                spread(&held, &ends[first..], start as u32, len, &mut out);
                for i in 0..len {
                    let r = rows[start + i] as usize - first;
                    assert_eq!(out[i / 64] >> (i % 64) & 1, held[r / 64] >> (r % 64) & 1, "row {i} of {len} from {start}");
                }
                assert_eq!(out.iter().map(|w| w.count_ones() as usize).sum::<usize>(), (0..len).filter(|i| out[i / 64] >> (i % 64) & 1 == 1).count());
            }
        }
    }
}
