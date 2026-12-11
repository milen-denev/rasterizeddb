//! Rows to columns: one cell out of each of many rows, end to end.
//!
//! A row store keeps a row's cells together, and every column kernel wants
//! one column's cells together. These copy a cell of a fixed width out of
//! each row into a contiguous column: rows a fixed distance apart
//! ([`strided`]), or rows wherever their offsets say ([`at_offsets`]).
//! Several columns of the same rows are one call each: the rows are in
//! cache after the first.
//!
//! The copies are whole loads and stores of the cell's width, never a
//! byte loop and never a call. With AVX2, 4- and 8-byte cells at offsets
//! are read by the gather instructions, eight or four rows each.

use crate::{Level, Simd};

/// Cell `i` is the `width` bytes at `first + i * stride` of `rows`; all of
/// them, in order, into `out`.
///
/// # Panics
/// When `out` is not a whole number of cells or the last cell lies past
/// `rows`.
pub fn strided(rows: &[u8], first: usize, stride: usize, width: usize, out: &mut [u8]) {
    assert!(width != 0 && out.len() % width == 0, "whole cells out");
    let count = out.len() / width;
    if count == 0 {
        return;
    }
    assert!(first + (count - 1) * stride + width <= rows.len(), "every cell inside the rows");
    macro_rules! copy {
        ($w:literal) => {{
            for (i, cell) in out.chunks_exact_mut($w).enumerate() {
                let at = first + i * stride;
                let fixed: [u8; $w] = rows[at..at + $w].try_into().expect("one cell");
                cell.copy_from_slice(&fixed);
            }
        }};
    }
    match width {
        1 => copy!(1),
        2 => copy!(2),
        4 => copy!(4),
        8 => copy!(8),
        12 => copy!(12),
        16 => copy!(16),
        _ => {
            for (i, cell) in out.chunks_exact_mut(width).enumerate() {
                let at = first + i * stride;
                cell.copy_from_slice(&rows[at..at + width]);
            }
        }
    }
}

/// Cell `i` is the `width` bytes at `offsets[i] + add` of `rows`; all of
/// them, in order, into `out`. `false`, with `out` not to be read, when a
/// cell lies past `rows`.
///
/// # Panics
/// When `out` is not `offsets.len()` cells.
pub fn at_offsets(simd: Simd, rows: &[u8], offsets: &[u32], add: u32, width: usize, out: &mut [u8]) -> bool {
    assert!(width != 0 && out.len() == offsets.len() * width, "a cell out for every offset");
    // One pass for the furthest offset, so no load needs its own check.
    let furthest = offsets.iter().copied().max().unwrap_or(0) as u64;
    if offsets.is_empty() {
        return true;
    }
    if furthest + add as u64 + width as u64 > rows.len() as u64 || furthest + add as u64 > i32::MAX as u64 {
        return false;
    }
    #[allow(unused_mut)]
    let mut done = 0usize;
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 && (width == 4 || width == 8) {
        // SAFETY: the level says AVX2; every offset plus `add` plus the
        // width is inside `rows` and below 2^31, as just checked.
        done = unsafe {
            if width == 4 {
                x86::gather4_avx2(rows.as_ptr(), offsets, add, out.as_mut_ptr())
            } else {
                x86::gather8_avx2(rows.as_ptr(), offsets, add, out.as_mut_ptr())
            }
        };
    }
    let _ = simd;
    macro_rules! copy {
        ($w:literal) => {{
            for (cell, offset) in out.chunks_exact_mut($w).zip(offsets).skip(done) {
                let at = (*offset + add) as usize;
                let fixed: [u8; $w] = rows[at..at + $w].try_into().expect("one cell");
                cell.copy_from_slice(&fixed);
            }
        }};
    }
    match width {
        1 => copy!(1),
        2 => copy!(2),
        4 => copy!(4),
        8 => copy!(8),
        12 => copy!(12),
        16 => copy!(16),
        _ => {
            for (cell, offset) in out.chunks_exact_mut(width).zip(offsets) {
                let at = (*offset + add) as usize;
                cell.copy_from_slice(&rows[at..at + width]);
            }
        }
    }
    true
}

/// Cell `i` is the `width` bytes at `positions[i] + add` of `rows`; all of
/// them, in order, into `out`: [`at_offsets`] for rows anywhere in a file
/// of any size. `false`, with `out` not to be read, when a cell lies past
/// `rows`.
///
/// # Panics
/// When `out` is not `positions.len()` cells.
pub fn at_positions(simd: Simd, rows: &[u8], positions: &[u64], add: u64, width: usize, out: &mut [u8]) -> bool {
    assert!(width != 0 && out.len() == positions.len() * width, "a cell out for every position");
    if positions.is_empty() {
        return true;
    }
    // One pass for the furthest position, so no load needs its own check.
    let furthest = positions.iter().copied().max().unwrap_or(0);
    let Some(end) = furthest.checked_add(add).and_then(|at| at.checked_add(width as u64)) else {
        return false;
    };
    if end > rows.len() as u64 || end > i64::MAX as u64 {
        return false;
    }
    #[allow(unused_mut)]
    let mut done = 0usize;
    #[cfg(target_arch = "x86_64")]
    if simd.level() >= Level::Avx2 && (width == 4 || width == 8) {
        // SAFETY: the level says AVX2; every position plus `add` plus the
        // width is inside `rows` and below 2^63, as just checked.
        done = unsafe {
            if width == 4 {
                x86::gather4_wide_avx2(rows.as_ptr(), positions, add, out.as_mut_ptr())
            } else {
                x86::gather8_wide_avx2(rows.as_ptr(), positions, add, out.as_mut_ptr())
            }
        };
    }
    let _ = simd;
    macro_rules! copy {
        ($w:literal) => {{
            for (cell, position) in out.chunks_exact_mut($w).zip(positions).skip(done) {
                let at = (*position + add) as usize;
                let fixed: [u8; $w] = rows[at..at + $w].try_into().expect("one cell");
                cell.copy_from_slice(&fixed);
            }
        }};
    }
    match width {
        1 => copy!(1),
        2 => copy!(2),
        4 => copy!(4),
        8 => copy!(8),
        12 => copy!(12),
        16 => copy!(16),
        _ => {
            for (cell, position) in out.chunks_exact_mut(width).zip(positions) {
                let at = (*position + add) as usize;
                cell.copy_from_slice(&rows[at..at + width]);
            }
        }
    }
    true
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    /// The cells gathered, counted from the first: a multiple of four.
    ///
    /// # Safety
    /// AVX2; four readable bytes at `rows + positions[i] + add` for every
    /// `i`, each sum below 2^63; `out` holds four bytes a position.
    #[target_feature(enable = "avx2")]
    pub unsafe fn gather4_wide_avx2(rows: *const u8, positions: &[u64], add: u64, out: *mut u8) -> usize {
        let add = _mm256_set1_epi64x(add as i64);
        let whole = positions.len() / 4 * 4;
        for at in (0..whole).step_by(4) {
            // SAFETY: four positions inside the slice; the gathered cells
            // are the caller's; four cells of `out` from `at`.
            unsafe {
                let index = _mm256_add_epi64(_mm256_loadu_si256(positions.as_ptr().add(at) as *const __m256i), add);
                let cells = _mm256_i64gather_epi32::<1>(rows as *const i32, index);
                _mm_storeu_si128(out.add(at * 4) as *mut __m128i, cells);
            }
        }
        whole
    }

    /// The cells gathered, counted from the first: a multiple of four.
    ///
    /// # Safety
    /// AVX2; eight readable bytes at `rows + positions[i] + add` for every
    /// `i`, each sum below 2^63; `out` holds eight bytes a position.
    #[target_feature(enable = "avx2")]
    pub unsafe fn gather8_wide_avx2(rows: *const u8, positions: &[u64], add: u64, out: *mut u8) -> usize {
        let add = _mm256_set1_epi64x(add as i64);
        let whole = positions.len() / 4 * 4;
        for at in (0..whole).step_by(4) {
            // SAFETY: four positions inside the slice; the gathered cells
            // are the caller's; four cells of `out` from `at`.
            unsafe {
                let index = _mm256_add_epi64(_mm256_loadu_si256(positions.as_ptr().add(at) as *const __m256i), add);
                let cells = _mm256_i64gather_epi64::<1>(rows as *const i64, index);
                _mm256_storeu_si256(out.add(at * 8) as *mut __m256i, cells);
            }
        }
        whole
    }

    /// The cells gathered, counted from the first: a multiple of eight.
    ///
    /// # Safety
    /// AVX2; four readable bytes at `rows + offsets[i] + add` for every
    /// `i`, each sum below 2^31; `out` holds four bytes an offset.
    #[target_feature(enable = "avx2")]
    pub unsafe fn gather4_avx2(rows: *const u8, offsets: &[u32], add: u32, out: *mut u8) -> usize {
        let add = _mm256_set1_epi32(add as i32);
        let whole = offsets.len() / 8 * 8;
        for at in (0..whole).step_by(8) {
            // SAFETY: eight offsets inside the slice; the gathered cells
            // are the caller's; eight cells of `out` from `at`.
            unsafe {
                let index = _mm256_add_epi32(_mm256_loadu_si256(offsets.as_ptr().add(at) as *const __m256i), add);
                let cells = _mm256_i32gather_epi32::<1>(rows as *const i32, index);
                _mm256_storeu_si256(out.add(at * 4) as *mut __m256i, cells);
            }
        }
        whole
    }

    /// The cells gathered, counted from the first: a multiple of four.
    ///
    /// # Safety
    /// AVX2; eight readable bytes at `rows + offsets[i] + add` for every
    /// `i`, each sum below 2^31; `out` holds eight bytes an offset.
    #[target_feature(enable = "avx2")]
    pub unsafe fn gather8_avx2(rows: *const u8, offsets: &[u32], add: u32, out: *mut u8) -> usize {
        let add = _mm_set1_epi32(add as i32);
        let whole = offsets.len() / 4 * 4;
        for at in (0..whole).step_by(4) {
            // SAFETY: four offsets inside the slice; the gathered cells
            // are the caller's; four cells of `out` from `at`.
            unsafe {
                let index = _mm_add_epi32(_mm_loadu_si128(offsets.as_ptr().add(at) as *const __m128i), add);
                let cells = _mm256_i32gather_epi64::<1>(rows as *const i64, index);
                _mm256_storeu_si256(out.add(at * 8) as *mut __m256i, cells);
            }
        }
        whole
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_each_rows_cell_in_order() {
        let mut rng = fastrand::Rng::with_seed(61);
        let mut copied = 0usize;
        for round in 0..3000 {
            let width = [1usize, 2, 4, 8, 12, 16, 3, 20][round % 8];
            let stride = width + rng.usize(..40);
            let count = rng.usize(..120);
            let first = rng.usize(..30);
            let rows: Vec<u8> = (0..first + count * stride + rng.usize(..8)).map(|_| rng.u8(..)).collect();
            let want: Vec<u8> = (0..count).flat_map(|i| rows[first + i * stride..first + i * stride + width].to_vec()).collect();
            let mut out = vec![0u8; count * width];
            strided(&rows, first, stride, width, &mut out);
            assert_eq!(out, want, "width {width} stride {stride}");

            // The same rows by their offsets, out of order and repeated.
            let add = rng.u32(..=first as u32);
            let mut offsets: Vec<u32> = (0..count).map(|i| (first + i * stride) as u32 - add).collect();
            rng.shuffle(&mut offsets);
            if count > 3 {
                offsets[1] = offsets[0];
            }
            let want: Vec<u8> = offsets.iter().flat_map(|o| rows[(o + add) as usize..(o + add) as usize + width].to_vec()).collect();
            for simd in Simd::runnable() {
                let mut out = vec![0u8; count * width];
                assert!(at_offsets(simd, &rows, &offsets, add, width, &mut out), "{simd:?}");
                assert_eq!(out, want, "{simd:?} width {width}");
                let positions: Vec<u64> = offsets.iter().map(|o| *o as u64).collect();
                let mut out = vec![0u8; count * width];
                assert!(at_positions(simd, &rows, &positions, add as u64, width, &mut out), "{simd:?}");
                assert_eq!(out, want, "{simd:?} width {width} by position");
                if count > 0 {
                    let mut past = positions.clone();
                    past[count / 2] = u64::MAX - 3;
                    assert!(!at_positions(simd, &rows, &past, 0, width, &mut out), "{simd:?} a position past everything");
                    past[count / 2] = (rows.len() - width + 1) as u64;
                    assert!(!at_positions(simd, &rows, &past, 0, width, &mut out), "{simd:?} a cell past the rows");
                }
                if count > 0 {
                    let mut past = offsets.clone();
                    past[count / 2] = (rows.len() - width + 1) as u32;
                    assert!(!at_offsets(simd, &rows, &past, 0, width, &mut out), "{simd:?} a cell past the rows");
                }
            }
            copied += count;
        }
        assert!(copied > 100_000);
    }
}
