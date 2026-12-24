//! ORDER BY: rows put in order by one 128-bit word each.
//!
//! The keys of a row are written one after another into a word whose order
//! as a number is the rows' order: an integer as its distance from the
//! column's least, in as many bits as the range needs; text of a small
//! dictionary as its rank there; other text as its first eight bytes; NULL
//! as a bit before the value. Comparing two rows is then comparing two
//! numbers. Where the word leaves something out (a long string, keys past
//! 128 bits), rows of equal words are compared in full.

use std::cmp::Ordering;

use super::expr::{BE, trim_pad};
use super::keys::eval_cols;
use super::plan::SortKey;
use super::room;
use super::run::{threads, try_par};
use super::value::*;
use crate::core::cancel::must_turn;
use rasterizeddb_asm::vec64;

/// Bytes a row takes while rows are put in order: its word and its place, and
/// both again where they are merged.
pub const WORDS: usize = 32;

pub fn sort(b: &Batch, keys: &[SortKey]) -> Result<Batch, String> {
    let _copy = room::hold(b.bytes())?;
    Ok(b.gather(&order(b, keys, None)?))
}

/// [`sort`] of rows on their way to a file: they are few, and once written
/// less is held, so it is not ended for want of room.
pub fn sort_some(b: &Batch, keys: &[SortKey]) -> Result<Batch, String> {
    let _held = room::holding(b.rows * WORDS);
    Ok(b.gather(&ordered(b, keys, None)?))
}

/// The rows' order under `keys`, ties in input order; with `top`, the first
/// `top` of it.
pub fn order(b: &Batch, keys: &[SortKey], top: Option<usize>) -> Result<Vec<u32>, String> {
    let _held = room::hold(b.rows * WORDS)?;
    ordered(b, keys, top)
}

fn ordered(b: &Batch, keys: &[SortKey], top: Option<usize>) -> Result<Vec<u32>, String> {
    let es: Vec<BE> = keys.iter().map(|k| k.e.clone()).collect();
    let cols = eval_cols(b, &es)?;
    let cols: Vec<&Col> = cols.iter().map(|c| &**c).collect();
    let (words, used, whole) = words(&cols, keys, b.rows);
    room::check()?;
    // Where the word says all there is to say, the row goes in below it and
    // one number is sorted, the smaller the better.
    let low = 32 - (b.rows as u32).leading_zeros();
    if whole && used + low <= 64 {
        let rows = words.into_iter().zip(0u64..).map(|(w, i)| if used == 0 { i } else { ((w >> (128 - used)) as u64) << low | i });
        let mask = (1u64 << low) - 1;
        return Ok(first(rows.collect(), top, u64::cmp)?.into_iter().map(|w| (w & mask) as u32).collect());
    }
    if whole && used + low <= 128 {
        let rows = words.into_iter().zip(0u128..).map(|(w, i)| (w >> (128 - used)) << low | i);
        let mask = (1u128 << low) - 1;
        return Ok(first(rows.collect(), top, u128::cmp)?.into_iter().map(|w| (w & mask) as u32).collect());
    }
    let rows: Vec<(u128, u32)> = words.into_iter().zip(0..).collect();
    let cmp = |a: &(u128, u32), b: &(u128, u32)| {
        a.0.cmp(&b.0)
            .then_with(|| if whole { Ordering::Equal } else { in_full(&cols, keys, a.1 as usize, b.1 as usize) })
            .then(a.1.cmp(&b.1))
    };
    Ok(first(rows, top, cmp)?.into_iter().map(|(_, i)| i).collect())
}

/// `rows` in the order of `cmp`, or the first `top` of them.
fn first<T: Copy + Send + Sync>(mut rows: Vec<T>, top: Option<usize>, cmp: impl Fn(&T, &T) -> Ordering + Sync + Copy) -> Result<Vec<T>, String> {
    if let Some(n) = top.filter(|n| *n < rows.len()) {
        if n == 0 {
            return Ok(Vec::new());
        }
        rows.select_nth_unstable_by(n - 1, compared(cmp));
        rows.truncate(n);
    }
    if rows.len() >= 2 * RUN && threads() > 1 {
        return in_parts(rows, &cmp);
    }
    rows.sort_unstable_by(compared(cmp));
    Ok(rows)
}

/// Rows worth a worker's sort.
const RUN: usize = 4096;

/// `cmp`, asking every 256 comparisons whether the statement may go on: one of
/// two numbers is less work than the asking.
pub(super) fn compared<T>(cmp: impl Fn(&T, &T) -> Ordering) -> impl Fn(&T, &T) -> Ordering {
    let made = std::cell::Cell::new(0u8);
    move |a: &T, b: &T| {
        made.set(made.get().wrapping_add(1));
        if made.get() == 0 {
            must_turn(256 * 16);
        }
        cmp(a, b)
    }
}

/// Sorted in parts, then merged two and two, each step over all workers. No
/// part is begun once the statement is to stop.
fn in_parts<T: Copy + Send + Sync>(rows: Vec<T>, cmp: &(impl Fn(&T, &T) -> Ordering + Sync)) -> Result<Vec<T>, String> {
    let per = rows.len().div_ceil(threads().min(rows.len() / RUN).next_power_of_two());
    let mut runs: Vec<Vec<T>> = try_par(rows.chunks(per).collect(), |c: &[T]| {
        let mut v = c.to_vec();
        v.sort_unstable_by(compared(cmp));
        Ok(v)
    })?;
    while runs.len() > 1 {
        let mut pairs = Vec::with_capacity(runs.len().div_ceil(2));
        let mut it = runs.into_iter();
        while let Some(a) = it.next() {
            pairs.push((a, it.next()));
        }
        // Each pair cut where both halves merge apart, so that the last
        // merges are shared out too.
        let cut = threads().div_ceil(pairs.len());
        let mut work: Vec<(usize, &[T], &[T])> = Vec::new();
        for (n, (a, b)) in pairs.iter().enumerate() {
            let (mut a, mut b): (&[T], &[T]) = (a, b.as_deref().unwrap_or(&[]));
            for left in (1..=cut).rev() {
                let i = a.len() / left;
                let j = if left == 1 || i == a.len() { b.len() } else { b.partition_point(|x| cmp(x, &a[i]) == Ordering::Less) };
                let i = if left == 1 { a.len() } else { i };
                work.push((n, &a[..i], &b[..j]));
                (a, b) = (&a[i..], &b[j..]);
            }
        }
        let merged = try_par(work, |(n, a, b)| {
            let mut out = Vec::with_capacity(a.len() + b.len());
            let (mut i, mut j) = (0, 0);
            while i < a.len() && j < b.len() {
                if (i + j) % 1024 == 1023 {
                    must_turn(1024 * 16);
                }
                if cmp(&b[j], &a[i]) == Ordering::Less {
                    out.push(b[j]);
                    j += 1;
                } else {
                    out.push(a[i]);
                    i += 1;
                }
            }
            out.extend_from_slice(&a[i..]);
            out.extend_from_slice(&b[j..]);
            Ok((n, out))
        })?;
        let mut next: Vec<Vec<T>> = Vec::with_capacity(pairs.len());
        for (n, part) in merged {
            match next.get_mut(n) {
                Some(v) => v.extend_from_slice(&part),
                None => next.push(part),
            }
        }
        runs = next;
    }
    Ok(runs.pop().unwrap_or_default())
}

/// Rows `x` and `y` by every key.
fn in_full(cols: &[&Col], keys: &[SortKey], x: usize, y: usize) -> Ordering {
    across(cols, x, cols, y, keys)
}

/// Row `x` of the key columns `a` and row `y` of `b` (of the same keys, from
/// two batches of one shape) by every key.
pub fn across<A: AsRef<Col>, B: AsRef<Col>>(a: &[A], x: usize, b: &[B], y: usize, keys: &[SortKey]) -> Ordering {
    for (k, (c, d)) in keys.iter().zip(a.iter().zip(b)) {
        let o = by_key(k, c.as_ref(), x, d.as_ref(), y);
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

/// Row `x` of `a` and row `y` of `b` (two batches of one shape) by the keys
/// that are their columns `at`.
pub fn across_at(a: &Batch, x: usize, b: &Batch, y: usize, at: &[usize], keys: &[SortKey]) -> Ordering {
    for (k, i) in keys.iter().zip(at) {
        let o = by_key(k, &a.cols[*i], x, &b.cols[*i], y);
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

/// Row `x` of `c` and row `y` of `d` by one key.
fn by_key(k: &SortKey, c: &Col, x: usize, d: &Col, y: usize) -> Ordering {
    let nulls = |first: bool| if first == k.nulls_first { Ordering::Less } else { Ordering::Greater };
    match (c.is_null(x), d.is_null(y)) {
        (true, true) => Ordering::Equal,
        (true, false) => nulls(true),
        (false, true) => nulls(false),
        (false, false) => {
            let o = match (&c.data, &d.data) {
                (Data::I64(v), Data::I64(w)) => v[x].cmp(&w[y]),
                (Data::I128(v), Data::I128(w)) => v[x].cmp(&w[y]),
                (Data::D64(v, s), Data::D64(w, t)) if s == t => v[x].cmp(&w[y]),
                (Data::D64(v, s), Data::I128(w)) => (v[x] as i128 * dec_mul(*s)).cmp(&w[y]),
                (Data::I128(v), Data::D64(w, t)) => v[x].cmp(&(w[y] as i128 * dec_mul(*t))),
                (Data::D64(v, s), Data::D64(w, t)) => (v[x] as i128 * dec_mul(*s)).cmp(&(w[y] as i128 * dec_mul(*t))),
                (Data::Num(v), Data::Num(w)) => v[x].cmp_value(w[y]),
                (Data::F64(v), Data::F64(w)) => super::expr::float_order(v[x], w[y]),
                (Data::Bool(v), Data::Bool(w)) => v[x].cmp(&w[y]),
                (Data::Str(v), Data::Str(w)) if padded(&c.db) => trim_pad(v.get(x)).cmp(trim_pad(w.get(y))),
                (Data::Str(v), Data::Str(w)) => v.get(x).cmp(w.get(y)),
                _ => super::expr::scalar_cmp(&c.scalar(x), &d.scalar(y), padded(&c.db)).unwrap_or(Ordering::Equal),
            };
            if k.desc { o.reverse() } else { o }
        }
    }
}

/// One key column as numbers below `1 << bits` in the key's order, and
/// whether equal numbers are equal values.
struct Ranks {
    of: Vec<u64>,
    bits: u32,
    whole: bool,
}

/// Bits that hold every number up to `most`.
fn width(most: u64) -> u32 {
    64 - most.leading_zeros()
}

/// Each value's place among the distinct values.
fn places(v: &[PgNum]) -> Ranks {
    let mut order: Vec<u32> = (0..v.len() as u32).collect();
    order.sort_unstable_by(compared(|a: &u32, b: &u32| v[*a as usize].cmp_value(v[*b as usize])));
    let mut of = vec![0u64; v.len()];
    for w in 1..order.len() {
        let (a, b) = (order[w - 1] as usize, order[w] as usize);
        of[b] = of[a] + v[a].cmp_value(v[b]).is_ne() as u64;
    }
    let most = order.last().map_or(0, |i| of[*i as usize]);
    Ranks { of, bits: width(most), whole: true }
}

fn wide_ranks(v: &[i128]) -> Ranks {
    let (Some(lo), Some(hi)) = (v.iter().min().copied(), v.iter().max().copied()) else {
        return Ranks { of: Vec::new(), bits: 0, whole: true };
    };
    let span = hi.wrapping_sub(lo) as u128;
    let shift = (128 - span.leading_zeros()).saturating_sub(64);
    let of = v.iter().map(|x| ((x.wrapping_sub(lo) as u128) >> shift) as u64).collect();
    Ranks { of, bits: width((span >> shift) as u64), whole: shift == 0 }
}

fn ranks(c: &Col) -> Ranks {
    let from_ints = |v: &[i64]| {
        let (lo, hi) = vec64::min_max(crate::simds::cpu::kernels(), v);
        if v.is_empty() {
            return Ranks { of: Vec::new(), bits: 0, whole: true };
        }
        let of = v.iter().map(|x| x.wrapping_sub(lo) as u64).collect();
        Ranks { of, bits: width(hi.wrapping_sub(lo) as u64), whole: true }
    };
    match &c.data {
        Data::I64(v) | Data::D64(v, _) => from_ints(v),
        Data::I128(v) => wide_ranks(v),
        Data::Num(v) => {
            let most = v.iter().map(|x| x.s).max().unwrap_or(0);
            let at: Option<Vec<i128>> = v.iter().map(|x| x.units_at(most)).collect();
            at.map_or_else(|| places(v), |v| wide_ranks(&v))
        }
        Data::F64(v) => {
            // Negative numbers count down from the middle. (-0 is 0, and
            // every NaN one value, the greatest.)
            let of = v.iter().map(|x| {
                let one = if x.is_nan() { f64::NAN.abs() } else { *x + 0.0 };
                let b = one.to_bits();
                if b >> 63 == 1 { !b } else { b | 1 << 63 }
            });
            Ranks { of: of.collect(), bits: 64, whole: true }
        }
        Data::Bool(v) => Ranks { of: v.iter().map(|b| *b as u64).collect(), bits: 1, whole: true },
        Data::Str(v) => {
            let pad = padded(&c.db);
            let at = |s| if pad { trim_pad(s) } else { s };
            if let Some((d, codes)) = v.dict()
                && d.len() <= codes.len()
            {
                let mut sorted: Vec<u32> = (0..d.len() as u32).collect();
                sorted.sort_unstable_by(compared(|a: &u32, b: &u32| at(d.get(*a as usize)).cmp(at(d.get(*b as usize)))));
                let mut rank = vec![0u64; d.len()];
                for w in 1..sorted.len() {
                    let (a, b) = (sorted[w - 1] as usize, sorted[w] as usize);
                    rank[b] = rank[a] + (at(d.get(a)) != at(d.get(b))) as u64;
                }
                let most = sorted.last().map_or(0, |i| rank[*i as usize]);
                return Ranks { of: codes.iter().map(|c| rank[*c as usize]).collect(), bits: width(most), whole: true };
            }
            let head = |i| {
                let s: &[u8] = at(v.get(i));
                let mut w = [0u8; 8];
                let n = s.len().min(8);
                w[..n].copy_from_slice(&s[..n]);
                u64::from_be_bytes(w)
            };
            Ranks { of: (0..v.len()).map(head).collect(), bits: 64, whole: false }
        }
    }
}

/// Every row's word, how many of its upper bits are in use, and whether
/// rows of equal words are equal in every key.
fn words(cols: &[&Col], keys: &[SortKey], rows: usize) -> (Vec<u128>, u32, bool) {
    let mut out = vec![0u128; rows];
    let mut left = 128u32;
    for (c, k) in cols.iter().zip(keys) {
        let nulls = c.nulls.as_ref().filter(|n| n.iter().any(|x| *x));
        if let Some(n) = nulls {
            if left == 0 {
                return (out, 128, false);
            }
            left -= 1;
            // A NULL's bit is the lower one when NULLs come first.
            out.iter_mut().zip(n).for_each(|(w, n)| *w |= ((*n != k.nulls_first) as u128) << left);
        }
        let r = ranks(c);
        let cut = r.bits.saturating_sub(left);
        let bits = r.bits - cut;
        let most = if r.bits == 64 { u64::MAX } else { (1 << r.bits) - 1 };
        left -= bits;
        // (A key of no bits, one value in every row, says nothing.)
        for (i, (w, x)) in out.iter_mut().zip(&r.of).enumerate().take(if bits == 0 { 0 } else { rows }) {
            let x = if nulls.is_some_and(|n| n[i]) {
                0
            } else if k.desc {
                most - x
            } else {
                *x
            };
            *w |= ((x >> cut.min(63) >> (cut == 64) as u32) as u128) << left;
        }
        // Past a key that is not whole nothing may be decided.
        if cut > 0 || !r.whole {
            return (out, 128 - left, false);
        }
    }
    (out, 128 - left, true)
}

#[cfg(test)]
mod turn_tests {
    use super::*;

    /// The comparisons of a sort hear the statement.
    #[test]
    fn a_sort_ends_with_its_statement() {
        use crate::core::cancel::{StatementCancel, on_thread};
        let ended = std::panic::catch_unwind(|| {
            let past = std::sync::Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
            on_thread(Some(past), || {
                let mut rows: Vec<u64> = (0..50_000u64).map(|n| n.wrapping_mul(6364136223846793005) >> 20).collect();
                rows.sort_unstable_by(compared(|a: &u64, b: &u64| a.cmp(b)));
            })
        });
        assert!(ended.is_err_and(|e| crate::core::stack_limit::said(&*e).is_some()));
    }
}
