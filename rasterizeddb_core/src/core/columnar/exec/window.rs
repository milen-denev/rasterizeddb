//! Window functions: the rows put in the order of PARTITION BY and ORDER BY,
//! and each function run down every partition, partitions shared out over
//! the workers.

use std::ops::Range;

use super::expr::{BE, eval_col, scalar_cmp};
use super::keys::eval_cols;
use super::plan::{SortKey, WinAgg, WinF, WinSpec};
use super::run::{par_map, quotient};
use super::sort;
use super::value::*;
use crate::core::columnar::sql::ast::Bound;

/// `all` in the windows' order, each function's values after its columns.
pub fn window(all: &Batch, parts: &[BE], order: &[SortKey], funcs: &[WinSpec]) -> Result<Batch, String> {
    let n = all.rows;
    let mut keys: Vec<SortKey> = parts.iter().map(|e| SortKey { e: e.clone(), desc: false, nulls_first: false }).collect();
    keys.extend(order.iter().cloned());
    let mut sorted = if keys.is_empty() { all.clone() } else { all.gather(&sort::order(all, &keys, None)?) };
    let by: Vec<BE> = order.iter().map(|k| k.e.clone()).collect();
    let starts = changes(&eval_cols(&sorted, parts)?, n, None);
    let peers = changes(&eval_cols(&sorted, &by)?, n, Some(&starts));
    let partitions = ranges(&starts);
    // Whole partitions to a worker, so many rows or more.
    let mut work: Vec<Range<usize>> = Vec::new();
    for (i, p) in partitions.iter().enumerate() {
        match work.last_mut() {
            Some(w) if partitions[w.start].start + 8192 > p.start => w.end = i + 1,
            _ => work.push(i..i + 1),
        }
    }
    for f in funcs {
        let arg = f.arg.as_ref().map(|a| eval_col(a, &sorted)).transpose()?;
        let made = par_map(work.clone(), |w| {
            let mut out = ColBuilder::new(f.ty, f.db.clone(), 0);
            for p in &partitions[w] {
                run(f, arg.as_deref(), p.clone(), &peers, &mut out)?;
            }
            Ok::<Col, String>(out.finish())
        });
        let mut col: Option<Col> = None;
        for c in made {
            let c = c?;
            match &mut col {
                Some(all) => all.append(&c),
                None => col = Some(c),
            }
        }
        let col = col.unwrap_or_else(|| ColBuilder::new(f.ty, f.db.clone(), 0).finish());
        sorted.cols.push(col);
    }
    Ok(sorted)
}

/// Whether each row differs from the one before it in any of `cols`, or is
/// where `more` already says so; the first row does.
fn changes<C: AsRef<Col>>(cols: &[C], n: usize, more: Option<&[bool]>) -> Vec<bool> {
    let mut out = more.map_or_else(|| vec![false; n], <[bool]>::to_vec);
    if n == 0 {
        return out;
    }
    out[0] = true;
    let this: Vec<u32> = (1..n as u32).collect();
    let before: Vec<u32> = (0..n as u32 - 1).collect();
    let mut alike = vec![true; n - 1];
    for c in cols {
        super::keys::same(c.as_ref(), &this, c.as_ref(), Some(&before), &mut alike);
    }
    out[1..].iter_mut().zip(&alike).for_each(|(o, a)| *o |= !a);
    out
}

/// The runs of rows that begin where `starts` says.
fn ranges(starts: &[bool]) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = Vec::new();
    for (i, s) in starts.iter().enumerate() {
        if *s {
            if let Some(last) = out.last_mut() {
                last.end = i;
            }
            out.push(i..starts.len());
        }
    }
    out
}

/// One function over the rows `p` of one partition; `peers` says where the
/// rows equal in the window's order begin.
fn run(f: &WinSpec, arg: Option<&Col>, p: Range<usize>, peers: &[bool], out: &mut ColBuilder) -> Result<(), String> {
    let n = p.len();
    // The group of equal rows around a row, found as the rows are walked.
    let mut peer = p.start..p.start;
    let mut step = |i: usize| -> (Range<usize>, bool) {
        let new = i >= peer.end;
        if new {
            let end = (i + 1..p.end).find(|j| peers[*j]).unwrap_or(p.end);
            peer = i..end;
        }
        (peer.clone(), new)
    };
    let mut dense = 0i64;
    match f.f {
        WinF::RowNumber => (1..=n as i64).for_each(|k| out.push(&Scalar::Int(k))),
        WinF::Rank | WinF::DenseRank | WinF::PercentRank | WinF::CumeDist => {
            for i in p.clone() {
                crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
                let (peer, new) = step(i);
                dense += new as i64;
                let before = (peer.start - p.start) as i64;
                out.push(&match f.f {
                    WinF::Rank => Scalar::Int(before + 1),
                    WinF::DenseRank => Scalar::Int(dense),
                    WinF::PercentRank => Scalar::F64(if n == 1 { 0.0 } else { before as f64 / (n - 1) as f64 }),
                    _ => Scalar::F64((peer.end - p.start) as f64 / n as f64),
                });
            }
        }
        WinF::Ntile(k) => {
            // The first buckets have a row more where they do not divide.
            let (each, more) = (n as i64 / k, n as i64 % k);
            for i in 0..n as i64 {
                let long = more * (each + 1);
                out.push(&Scalar::Int(if i < long { i / (each + 1) + 1 } else { (i - long) / each.max(1) + more + 1 }));
            }
        }
        WinF::Offset(by) => {
            let arg = arg.ok_or("LAG()")?;
            for i in p.clone() {
                match (i as i64).checked_add(by).filter(|j| *j >= p.start as i64 && *j < p.end as i64) {
                    Some(j) => out.push_from(arg, j as usize),
                    None => out.push(&f.otherwise),
                }
            }
        }
        WinF::First | WinF::Last | WinF::Agg(_) => {
            let clamp = |i: usize, by: i64| (i as i64).saturating_add(by).clamp(p.start as i64, p.end as i64) as usize;
            let mut fold = Fold::new(f);
            // What the fold holds: rows `held`, and the value they gave.
            let mut held = p.start..p.start;
            let mut value: Option<Scalar> = None;
            for i in p.clone() {
                crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
                let (peer, _) = step(i);
                let start = match f.frame.start {
                    Bound::All => p.start,
                    Bound::Rows(by) if f.frame.rows => clamp(i, by),
                    Bound::Rows(_) => peer.start,
                };
                let end = match f.frame.end {
                    Bound::All => p.end,
                    Bound::Rows(by) if f.frame.rows => clamp(i + 1, by),
                    Bound::Rows(_) => peer.end,
                };
                let frame = start..end.max(start);
                if matches!(f.f, WinF::First | WinF::Last) {
                    let at = if f.f == WinF::First { frame.start } else { frame.end.wrapping_sub(1) };
                    match arg.filter(|_| !frame.is_empty()) {
                        Some(arg) => out.push_from(arg, at),
                        None => out.push(&Scalar::Null),
                    }
                    continue;
                }
                if frame.start != held.start || frame.end < held.end {
                    fold = Fold::new(f);
                    held = frame.start..frame.start;
                    value = None;
                }
                if frame.end > held.end {
                    for j in held.end..frame.end {
                        if j % 256 == 255 {
                            crate::core::cancel::turn(256 * 16)?;
                        }
                        fold.add(arg, j)?;
                    }
                    held.end = frame.end;
                    value = None;
                }
                if value.is_none() {
                    value = Some(fold.value(f)?);
                }
                out.push(value.as_ref().expect("just made"));
            }
        }
    }
    Ok(())
}

/// An aggregate over a frame's rows.
struct Fold {
    f: WinAgg,
    n: i64,
    whole: i128,
    own: PgNum,
    float: f64,
    best: Scalar,
}

impl Fold {
    fn new(f: &WinSpec) -> Fold {
        let WinF::Agg(f) = f.f else { return Fold::new_of(WinAgg::Count) };
        Fold::new_of(f)
    }

    fn new_of(f: WinAgg) -> Fold {
        Fold { f, n: 0, whole: 0, own: PgNum::int(0), float: 0.0, best: Scalar::Null }
    }

    fn add(&mut self, arg: Option<&Col>, i: usize) -> Result<(), String> {
        let Some(arg) = arg else {
            self.n += 1;
            return Ok(());
        };
        if arg.is_null(i) {
            return Ok(());
        }
        self.n += 1;
        match self.f {
            WinAgg::CountStar | WinAgg::Count => {}
            WinAgg::Sum | WinAgg::Avg => match &arg.data {
                Data::I64(v) => self.whole += v[i] as i128,
                Data::D64(v, s) => self.whole += v[i] as i128 * dec_mul(*s),
                Data::I128(v) => self.whole += v[i],
                Data::Num(v) => self.own = self.own.add(v[i]).ok_or(crate::core::rql::expr::PAST_38_DIGITS)?,
                Data::F64(v) => self.float += v[i],
                _ => return Err("a sum of what is no number".into()),
            },
            WinAgg::Min | WinAgg::Max => {
                let x = arg.scalar(i);
                let better = if self.f == WinAgg::Max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                if self.best.is_null() || scalar_cmp(&x, &self.best, padded(&arg.db)) == Some(better) {
                    self.best = x;
                }
            }
        }
        Ok(())
    }

    fn value(&self, f: &WinSpec) -> Result<Scalar, String> {
        if matches!(self.f, WinAgg::CountStar | WinAgg::Count) {
            return Ok(Scalar::Int(self.n));
        }
        if self.n == 0 {
            return Ok(Scalar::Null);
        }
        let of = f.arg.as_ref().map(|a| a.ty);
        Ok(match (self.f, of) {
            (WinAgg::Min | WinAgg::Max, _) => self.best.clone(),
            (WinAgg::Sum, Some(Ty::F64)) => Scalar::F64(self.float),
            (WinAgg::Avg, Some(Ty::F64)) => Scalar::F64(self.float / self.n as f64),
            (WinAgg::Sum, Some(Ty::Num)) => Scalar::Num(self.own),
            (WinAgg::Sum, Some(Ty::Int)) if f.ty == Ty::Int => {
                Scalar::Int(i64::try_from(self.whole).map_err(|_| "22003: bigint out of range")?)
            }
            (WinAgg::Sum, Some(Ty::Int)) => Scalar::Dec(self.whole * DEC_ONE),
            (WinAgg::Sum, _) => Scalar::Dec(self.whole),
            (_, Some(Ty::Num)) => Scalar::Num(quotient(self.own, self.n)?),
            (_, Some(Ty::Int)) => Scalar::Num(quotient(PgNum::int(self.whole), self.n)?),
            (_, Some(Ty::Dec(s))) => Scalar::Num(quotient(num_of(self.whole, s), self.n)?),
            _ => return Err("an average of what is no number".into()),
        })
    }
}
