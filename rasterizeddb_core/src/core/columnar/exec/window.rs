//! Window functions: the rows put in the order of PARTITION BY and ORDER BY,
//! and each function run down every partition, partitions shared out over
//! the workers.

use std::ops::Range;

use super::expr::{BE, ends_cmp, eval_col};
use super::keys::eval_cols;
use super::plan::{SortKey, WinAgg, WinF, WinSpec};
use super::room;
use super::run::{quotient, try_par};
use super::sort;
use super::value::*;
use crate::core::cancel;
use crate::core::columnar::sql::ast::Bound;

/// `all` in the windows' order, each function's values after its columns.
pub fn window(all: &Batch, parts: &[BE], order: &[SortKey], funcs: &[WinSpec]) -> Result<Batch, String> {
    let n = all.rows;
    let mut keys: Vec<SortKey> = parts.iter().map(|e| SortKey { e: e.clone(), desc: false, nulls_first: false }).collect();
    keys.extend(order.iter().cloned());
    // The rows once more, in order, and then a column to each function: held
    // until all are made, and none of it can go to a file.
    let mut held = vec![room::hold(all.bytes())?];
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
        let made = try_par(work.clone(), |w| {
            let mut out = ColBuilder::new(f.ty, f.db.clone(), 0);
            for p in &partitions[w] {
                run(f, arg.as_deref(), p.clone(), &peers, &mut out)?;
            }
            Ok(out.finish())
        })?;
        let mut col: Option<Col> = None;
        for c in made {
            held.push(room::hold(c.data.bytes())?);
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

/// Whether every one of `funcs`, over rows in an order and all in one
/// partition, is known when a row has been met and those equal to it: what
/// they need of the rows before it is little ([`Running`]).
pub fn looks_back(parts: &[BE], order: &[SortKey], funcs: &[WinSpec]) -> bool {
    let to_here = |f: &WinSpec| {
        matches!(f.frame.start, Bound::All)
            && match f.frame.end {
                Bound::All => false,
                Bound::Rows(by) => !f.frame.rows || by == 0,
            }
    };
    parts.is_empty()
        && !order.is_empty()
        && funcs.iter().all(|f| match f.f {
            WinF::RowNumber | WinF::Rank | WinF::DenseRank => true,
            WinF::Offset(by) => (-1024..=0).contains(&by) && f.arg.is_some(),
            WinF::First => to_here(f) && f.arg.is_some(),
            WinF::Agg(_) => to_here(f),
            _ => false,
        })
}

/// What a function that [`looks_back`] keeps of the rows gone by.
enum Kept {
    Nothing,
    /// The last values of its argument, as many as it looks back.
    Values(Option<Col>),
    /// The first row's.
    First(Option<Scalar>),
    /// The least or the greatest value yet.
    Best(Scalar),
    Fold(Fold),
}

/// Functions that [`looks_back`] over rows that come in order, a batch at a
/// time: they hold one group of equal rows at most, however many rows there
/// are.
pub struct Running<'a> {
    funcs: &'a [WinSpec],
    by: Vec<BE>,
    kept: Vec<Kept>,
    /// Whether a function's value is that of a whole group of equal rows.
    groups: bool,
    /// The rows gone by, and the rank of the last.
    rows: i64,
    rank: i64,
    dense: i64,
    /// The last row met.
    last: Option<Batch>,
    /// Rows of a group that may go on, with where groups begin.
    waiting: Vec<Batch>,
    starts: Vec<bool>,
    held: i64,
}

impl<'a> Running<'a> {
    pub fn new(order: &[SortKey], funcs: &'a [WinSpec]) -> Running<'a> {
        let kept = |f: &WinSpec| match f.f {
            WinF::Offset(_) => Kept::Values(None),
            WinF::First => Kept::First(None),
            WinF::Agg(WinAgg::Min | WinAgg::Max) => Kept::Best(Scalar::Null),
            WinF::Agg(_) => Kept::Fold(Fold::new(f)),
            _ => Kept::Nothing,
        };
        Running {
            funcs,
            by: order.iter().map(|k| k.e.clone()).collect(),
            kept: funcs.iter().map(kept).collect(),
            groups: funcs.iter().any(|f| matches!(f.f, WinF::Agg(_)) && !f.frame.rows),
            rows: 0,
            rank: 0,
            dense: 0,
            last: None,
            waiting: Vec::new(),
            starts: Vec::new(),
            held: 0,
        }
    }

    /// The next rows, to `sink` with the functions' values when these are
    /// known.
    pub fn take(&mut self, b: Batch, sink: &mut dyn FnMut(Batch) -> Result<(), String>) -> Result<(), String> {
        if b.rows == 0 {
            return Ok(());
        }
        let mut starts = changes(&eval_cols(&b, &self.by)?, b.rows, None);
        if let Some(last) = &self.last {
            let mut alike = [true];
            for (was, now) in eval_cols(last, &self.by)?.iter().zip(&eval_cols(&b, &self.by)?) {
                super::keys::same(was, &[0], now, Some(&[0]), &mut alike);
            }
            starts[0] = !alike[0];
        }
        self.last = Some(super::spill::own(b.gather(&[b.rows as u32 - 1])));
        if !self.groups {
            return self.made(b, &starts, sink);
        }
        let end = starts.iter().rposition(|s| *s).unwrap_or(0);
        if starts[end] && (end > 0 || !self.waiting.is_empty()) {
            if end > 0 {
                self.wait(b.slice(0, end), &starts[..end])?;
            }
            self.hand_on(sink)?;
        }
        if end == 0 { self.wait(b, &starts) } else { self.wait(b.slice(end, b.rows - end), &starts[end..]) }
    }

    /// Every row was taken.
    pub fn finish(mut self, sink: &mut dyn FnMut(Batch) -> Result<(), String>) -> Result<(), String> {
        self.hand_on(sink)
    }

    fn wait(&mut self, b: Batch, starts: &[bool]) -> Result<(), String> {
        let bytes = b.bytes();
        self.held += bytes as i64;
        self.waiting.push(b);
        self.starts.extend_from_slice(starts);
        room::grown(bytes)
    }

    fn hand_on(&mut self, sink: &mut dyn FnMut(Batch) -> Result<(), String>) -> Result<(), String> {
        if self.waiting.is_empty() {
            return Ok(());
        }
        let all = Batch::concat(std::mem::take(&mut self.waiting), &[]);
        let starts = std::mem::take(&mut self.starts);
        let held = std::mem::take(&mut self.held);
        self.made(all, &starts, sink)?;
        room::take(-held);
        Ok(())
    }

    /// The values of the rows `b`, which begin where the last ended; whole
    /// groups of equal rows, where that matters.
    fn made(&mut self, mut b: Batch, starts: &[bool], sink: &mut dyn FnMut(Batch) -> Result<(), String>) -> Result<(), String> {
        room::check()?;
        let n = b.rows;
        let mut cols = Vec::with_capacity(self.funcs.len());
        for (f, kept) in self.funcs.iter().zip(&mut self.kept) {
            let arg = f.arg.as_ref().map(|a| eval_col(a, &b)).transpose()?;
            let arg = arg.as_deref();
            let mut out = ColBuilder::new(f.ty, f.db.clone(), n);
            cancel::turn(n * cancel::A_ROW)?;
            match kept {
                Kept::Nothing => {
                    let (mut rank, mut dense) = (self.rank, self.dense);
                    for (i, start) in starts.iter().enumerate() {
                        let row = self.rows + i as i64 + 1;
                        if *start {
                            (rank, dense) = (row, dense + 1);
                        }
                        out.push(&Scalar::Int(match f.f {
                            WinF::Rank => rank,
                            WinF::DenseRank => dense,
                            _ => row,
                        }));
                    }
                }
                Kept::Values(before) => {
                    let (WinF::Offset(by), Some(arg)) = (f.f, arg) else { return Err("LAG()".into()) };
                    let back = by.unsigned_abs() as usize;
                    let had = before.as_ref().map_or(0, Col::len);
                    for i in 0..n {
                        match (i.checked_sub(back), (had + i).checked_sub(back), &*before) {
                            (Some(j), ..) => out.push_from(arg, j),
                            (None, Some(j), Some(before)) => out.push_from(before, j),
                            _ => out.push(&f.otherwise),
                        }
                    }
                    let mut next = ColBuilder::new(arg.ty, arg.db.clone(), back);
                    if let Some(before) = &*before {
                        ((had + n).saturating_sub(back).min(had)..had).for_each(|j| next.push_from(before, j));
                    }
                    (n.saturating_sub(back)..n).for_each(|j| next.push_from(arg, j));
                    *before = Some(next.finish());
                }
                Kept::First(first) => {
                    let arg = arg.ok_or("FIRST_VALUE()")?;
                    let first = first.get_or_insert_with(|| arg.scalar(0));
                    (0..n).for_each(|_| out.push(first));
                }
                Kept::Best(best) => {
                    let arg = arg.ok_or("a minimum of nothing")?;
                    let better =
                        if f.f == WinF::Agg(WinAgg::Max) { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                    let pad = padded(&arg.db);
                    for rows in frames(starts, f.frame.rows) {
                        for i in rows.clone() {
                            let x = arg.scalar(i);
                            if !x.is_null() && (best.is_null() || ends_cmp(&x, best, pad) == Some(better)) {
                                *best = x;
                            }
                        }
                        rows.for_each(|_| out.push(best));
                    }
                }
                Kept::Fold(fold) => {
                    for rows in frames(starts, f.frame.rows) {
                        rows.clone().try_for_each(|i| fold.add(arg, i))?;
                        let value = fold.value(f, arg)?;
                        rows.for_each(|_| out.push(&value));
                    }
                }
            }
            cols.push(out.finish());
        }
        for (i, _) in starts.iter().enumerate().filter(|(_, s)| **s) {
            (self.rank, self.dense) = (self.rows + i as i64 + 1, self.dense + 1);
        }
        self.rows += n as i64;
        b.cols.extend(cols);
        sink(b)
    }
}

/// The rows whose values are one: each row alone (`alone`), or a group of
/// equal ones.
fn frames(starts: &[bool], alone: bool) -> Vec<Range<usize>> {
    if alone { (0..starts.len()).map(|i| i..i + 1).collect() } else { ranges(starts) }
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
    // (One partition may be the whole table.)
    let stopping = || cancel::turn(cancel::A_ROW);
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
                stopping()?;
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
                stopping()?;
                let long = more * (each + 1);
                out.push(&Scalar::Int(if i < long { i / (each + 1) + 1 } else { (i - long) / each.max(1) + more + 1 }));
            }
        }
        WinF::Offset(by) => {
            let arg = arg.ok_or("LAG()")?;
            for i in p.clone() {
                stopping()?;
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
            let mut steps = 0usize;
            for i in p.clone() {
                stopping()?;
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
                // The rows that left the frame are taken out again; or, where
                // that is not possible or fewer rows stay than left, the
                // frame is added up anew.
                if frame.start != held.start || frame.end < held.end {
                    let left = held.start..frame.start.min(held.end);
                    let stay = frame.start >= held.start && frame.end >= held.end && frame.start < held.end;
                    value = None;
                    if stay && fold.shrinks(arg) {
                        for j in left {
                            fold.remove(arg, j)?;
                        }
                        held.start = frame.start;
                    } else {
                        fold = Fold::new(f);
                        held = frame.start..frame.start;
                    }
                }
                if frame.end > held.end {
                    for j in held.end..frame.end {
                        // (A frame added up anew for every row is slow work.)
                        steps += 1;
                        if steps % 256 == 0 {
                            cancel::turn(256 * 16)?;
                        }
                        fold.add(arg, j)?;
                    }
                    held.end = frame.end;
                    value = None;
                }
                if value.is_none() {
                    value = Some(fold.value(f, arg)?);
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
    /// How many of `own`'s values have each number of places: the sum shows
    /// the most of those still in it.
    places: Vec<u32>,
    float: f64,
    /// Whether a value of `float`'s was no finite number.
    endless: bool,
    /// Of a minimum or a maximum, the rows that are it now or will be once
    /// those before them have left the frame.
    best: std::collections::VecDeque<usize>,
}

impl Fold {
    fn new(f: &WinSpec) -> Fold {
        let WinF::Agg(f) = f.f else { return Fold::new_of(WinAgg::Count) };
        Fold::new_of(f)
    }

    fn new_of(f: WinAgg) -> Fold {
        Fold { f, n: 0, whole: 0, own: PgNum::int(0), places: Vec::new(), float: 0.0, endless: false, best: Default::default() }
    }

    /// Whether [`Fold::remove`] can take a row out. A sum of doubles depends
    /// on the order they are added in: it is made anew, as PostgreSQL does.
    fn shrinks(&self, arg: Option<&Col>) -> bool {
        !(matches!(self.f, WinAgg::Sum | WinAgg::Avg) && matches!(arg.map(|a| &a.data), Some(Data::F64(_))))
    }

    /// Takes out row `i`, the first of those added.
    fn remove(&mut self, arg: Option<&Col>, i: usize) -> Result<(), String> {
        let Some(arg) = arg else {
            self.n -= 1;
            return Ok(());
        };
        if arg.is_null(i) {
            return Ok(());
        }
        self.n -= 1;
        match self.f {
            WinAgg::CountStar | WinAgg::Count => {}
            WinAgg::Sum | WinAgg::Avg => match &arg.data {
                Data::I64(v) => self.whole -= v[i] as i128,
                Data::D64(v, s) => self.whole -= v[i] as i128 * dec_mul(*s),
                Data::I128(v) => self.whole -= v[i],
                Data::Num(v) => {
                    let less = PgNum { m: v[i].m.checked_neg().ok_or(crate::core::rql::expr::PAST_38_DIGITS)?, s: v[i].s };
                    self.own = self.own.add(less).ok_or(crate::core::rql::expr::PAST_38_DIGITS)?;
                    self.places[v[i].s as usize] -= 1;
                    // No value left has more places: the digits past are zeros.
                    let most = self.places.iter().rposition(|n| *n > 0).unwrap_or(0) as u32;
                    if most < self.own.s {
                        self.own = self.own.round_to(most).ok_or(crate::core::rql::expr::PAST_38_DIGITS)?;
                    }
                }
                _ => return Err("a sum of what is no number".into()),
            },
            WinAgg::Min | WinAgg::Max => {
                if self.best.front() == Some(&i) {
                    self.best.pop_front();
                }
            }
        }
        Ok(())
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
                Data::Num(v) => {
                    self.own = self.own.add(v[i]).ok_or(crate::core::rql::expr::PAST_38_DIGITS)?;
                    let s = v[i].s as usize;
                    if self.places.len() <= s {
                        self.places.resize(s + 1, 0);
                    }
                    self.places[s] += 1;
                }
                Data::F64(v) => {
                    self.endless |= !v[i].is_finite();
                    self.float += v[i];
                }
                _ => return Err("a sum of what is no number".into()),
            },
            WinAgg::Min | WinAgg::Max => {
                let x = arg.scalar(i);
                let better = if self.f == WinAgg::Max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                while let Some(last) = self.best.back()
                    && ends_cmp(&x, &arg.scalar(*last), padded(&arg.db)) == Some(better)
                {
                    self.best.pop_back();
                }
                self.best.push_back(i);
            }
        }
        Ok(())
    }

    fn value(&self, f: &WinSpec, arg: Option<&Col>) -> Result<Scalar, String> {
        if matches!(self.f, WinAgg::CountStar | WinAgg::Count) {
            return Ok(Scalar::Int(self.n));
        }
        if self.n == 0 {
            return Ok(Scalar::Null);
        }
        let of = f.arg.as_ref().map(|a| a.ty);
        if self.float.is_infinite() && !self.endless {
            return Err(super::run::OVERFLOW.into());
        }
        Ok(match (self.f, of) {
            (WinAgg::Min | WinAgg::Max, _) => match (self.best.front(), arg) {
                (Some(i), Some(arg)) => arg.scalar(*i),
                _ => Scalar::Null,
            },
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
