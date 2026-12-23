//! The aggregates that are more than a running number: those of a group's
//! values in order (`MEDIAN`, `PERCENTILE_CONT`, `PERCENTILE_DISC`, `MODE`),
//! the value beside the least or greatest of another (`FIRST`, `LAST`,
//! `ARG_MIN`, `ARG_MAX`), and how many distinct values there are, nearly
//! (`APPROX_COUNT_DISTINCT`).

use std::cmp::Ordering;
use std::sync::OnceLock;

use super::keys::hash_rows;
use super::expr::{ends_cmp, scalar_cmp};
use super::plan::{AggF, AggSpec, BitOp, PairF};
use super::room;
use super::sort::compared;
use super::value::*;
use crate::core::cancel::{A_ROW, must_turn};

const NONE: u32 = u32::MAX;

pub enum More {
    Values(Values),
    Pick(Pick),
    Sketch(Vec<Sketch>),
    /// Each group's pairs: n, Σx, Σy, Sxx, Syy, Sxy (Youngs and Cramer's).
    Pairs(Vec<[f64; 6]>),
    /// Each group's text so far, the delimiter, and the bytes of all of them.
    Texts(Vec<Option<Vec<u8>>>, Vec<u8>, usize),
    /// Each group's bits so far (`None` before its first value), and how
    /// they combine.
    Bits(Vec<Option<i64>>, BitOp),
}

fn bits(op: BitOp, a: i64, b: i64) -> i64 {
    match op {
        BitOp::And => a & b,
        BitOp::Or => a | b,
        BitOp::Xor => a ^ b,
    }
}

/// Adds the pair (`y`, `x`) to `s`, as PostgreSQL's `float8_regr_accum`.
fn pair_add(s: &mut [f64; 6], y: f64, x: f64) {
    let [n, sx, sy, sxx, syy, sxy] = s;
    *n += 1.0;
    *sx += x;
    *sy += y;
    if *n > 1.0 {
        let (tx, ty, scale) = (x * *n - *sx, y * *n - *sy, 1.0 / (*n * (*n - 1.0)));
        *sxx += tx * tx * scale;
        *syy += ty * ty * scale;
        *sxy += tx * ty * scale;
    } else if !x.is_finite() || !y.is_finite() {
        *sxx = if x.is_finite() { 0.0 } else { f64::NAN };
        *syy = if y.is_finite() { 0.0 } else { f64::NAN };
        *sxy = f64::NAN;
    }
}

/// `b` folded into `a`, as PostgreSQL's `float8_regr_combine`.
fn pair_merge(a: &mut [f64; 6], b: &[f64; 6]) {
    if b[0] == 0.0 {
        return;
    }
    if a[0] == 0.0 {
        *a = *b;
        return;
    }
    let (n1, n2) = (a[0], b[0]);
    let n = n1 + n2;
    let tx = a[1] / n1 - b[1] / n2;
    let ty = a[2] / n1 - b[2] / n2;
    a[3] += b[3] + n1 * n2 * tx * tx / n;
    a[4] += b[4] + n1 * n2 * ty * ty / n;
    a[5] += b[5] + n1 * n2 * tx * ty / n;
    a[0] = n;
    a[1] += b[1];
    a[2] += b[2];
}

/// What `f` tells of pairs `s`; `None` for NULL.
fn pair_answer(f: PairF, s: &[f64; 6]) -> Option<f64> {
    let [n, sx, sy, sxx, syy, sxy] = *s;
    if n < 1.0 {
        return None;
    }
    match f {
        PairF::Corr => (sxx != 0.0 && syy != 0.0).then(|| {
            let both = sxx * syy;
            let root = if both.is_normal() { both.sqrt() } else { sxx.sqrt() * syy.sqrt() };
            (sxy / root).clamp(-1.0, 1.0)
        }),
        PairF::CovarPop => Some(sxy / n),
        PairF::CovarSamp => (n >= 2.0).then(|| sxy / (n - 1.0)),
        PairF::AvgX => Some(sx / n),
        PairF::AvgY => Some(sy / n),
        PairF::Sxx => Some(sxx),
        PairF::Syy => Some(syy),
        PairF::Sxy => Some(sxy),
        PairF::Slope => (sxx != 0.0).then(|| sxy / sxx),
        PairF::Intercept => (sxx != 0.0).then(|| (sy - sx * sxy / sxx) / n),
        PairF::R2 => (sxx != 0.0).then(|| if syy == 0.0 { 1.0 } else { (sxy * sxy) / (sxx * syy) }),
        PairF::Count => Some(n),
    }
}

impl More {
    /// The accumulator of `s`; `None` for an aggregate kept elsewhere.
    pub fn new(s: &AggSpec) -> Option<More> {
        Some(match s.f {
            AggF::Cont(_) | AggF::Disc(_) | AggF::Mode => More::Values(Values::default()),
            AggF::Pick { max } => More::Pick(Pick { max, ..Default::default() }),
            AggF::Approx => More::Sketch(Vec::new()),
            AggF::Pair(_) => More::Pairs(Vec::new()),
            AggF::StringAgg(ref d) => More::Texts(Vec::new(), d.clone(), 0),
            AggF::Bits(op) => More::Bits(Vec::new(), op),
            _ => return None,
        })
    }

    /// About what it holds.
    pub fn bytes(&self) -> usize {
        match self {
            More::Values(v) => {
                let held = match &v.v {
                    Held::I(v) => v.capacity() * 8,
                    Held::D(v) => v.capacity() * 16,
                    Held::S(v) => Scalar::bytes_of(v),
                };
                held + v.gid.capacity() * 4
            }
            More::Pick(p) => Scalar::bytes_of(&p.v) + Scalar::bytes_of(&p.any) + p.v.len() * 20,
            // (A sketch's registers are 4 KB; most groups never need them.)
            More::Sketch(v) => {
                let first = &v[..v.len().min(64)];
                let each = first.iter().map(|s| match s {
                    Sketch::Few(v) => v.capacity() * 8 + 32,
                    Sketch::Many(_) => REGISTERS + 32,
                });
                each.sum::<usize>() * v.len() / first.len().max(1)
            }
            More::Pairs(v) => v.capacity() * 48,
            More::Bits(v, _) => v.capacity() * 16,
            More::Texts(v, _, n) => v.capacity() * 24 + n,
        }
    }

    pub fn grow(&mut self, n: usize) {
        match self {
            More::Values(v) => v.groups = n,
            More::Pick(p) => {
                p.by.resize(n, 0);
                p.any.resize(n, Scalar::Null);
                p.v.resize(n, Scalar::Null);
                p.row.resize(n, NONE);
            }
            More::Sketch(v) => v.resize_with(n, Sketch::default),
            More::Pairs(v) => v.resize(n, [0.0; 6]),
            More::Texts(v, ..) => v.resize(n, None),
            More::Bits(v, _) => v.resize(n, None),
        }
    }

    pub fn update(&mut self, gid: &[u32], arg: Option<&Col>, by: Option<&Col>) {
        let Some(arg) = arg else { return };
        match self {
            More::Values(v) => v.add(gid, arg),
            More::Pick(p) => {
                if let Some(by) = by {
                    p.add(gid, arg, by)
                }
            }
            More::Pairs(v) => {
                let (Some(x), Data::F64(ys)) = (by, &arg.data) else { return };
                let Data::F64(xs) = &x.data else { return };
                for (i, g) in gid.iter().enumerate() {
                    if !arg.is_null(i) && !x.is_null(i) {
                        pair_add(&mut v[*g as usize], ys[i], xs[i]);
                    }
                }
            }
            More::Texts(v, d, n) => {
                for (i, g) in gid.iter().enumerate() {
                    if let Scalar::Str(t) = arg.scalar(i) {
                        *n += t.len();
                        match &mut v[*g as usize] {
                            // (One too long goes no further: `finish` says so.)
                            Some(held) if held.len() > room::TEXT_MOST => {}
                            Some(held) => {
                                *n += d.len();
                                held.extend_from_slice(d);
                                held.extend_from_slice(&t);
                            }
                            none => *none = Some(t),
                        }
                    }
                }
            }
            More::Bits(v, op) => {
                let arg = arg.wide();
                let Data::I64(xs) = &arg.data else { return };
                for (i, g) in gid.iter().enumerate() {
                    if !arg.is_null(i) {
                        let held = &mut v[*g as usize];
                        *held = Some(held.map_or(xs[i], |h| bits(*op, h, xs[i])));
                    }
                }
            }
            More::Sketch(v) => {
                for (i, h) in hash_rows(&[arg], gid.len(), None).into_iter().enumerate() {
                    if !arg.is_null(i) {
                        v[gid[i] as usize].add(mixed(h));
                    }
                }
            }
        }
    }

    /// Merges `other`'s group `from[i]` into this one's group `to[i]`, for
    /// every `i`.
    pub fn merge(&mut self, to: &[u32], other: &More, from: &[u32], pad: bool) {
        match (self, other) {
            (More::Values(a), More::Values(b)) => a.merge(to, b, from),
            (More::Pick(a), More::Pick(b)) => a.merge(to, b, from, pad),
            (More::Sketch(a), More::Sketch(b)) => {
                to.iter().zip(from).for_each(|(t, f)| a[*t as usize].merge(&b[*f as usize]))
            }
            (More::Pairs(a), More::Pairs(b)) => to.iter().zip(from).for_each(|(t, f)| pair_merge(&mut a[*t as usize], &b[*f as usize])),
            (More::Bits(a, op), More::Bits(b, _)) => {
                for (t, f) in to.iter().zip(from) {
                    if let Some(x) = b[*f as usize] {
                        let held = &mut a[*t as usize];
                        *held = Some(held.map_or(x, |h| bits(*op, h, x)));
                    }
                }
            }
            (More::Texts(a, d, n), More::Texts(b, ..)) => {
                for (t, f) in to.iter().zip(from) {
                    let Some(more) = &b[*f as usize] else { continue };
                    *n += more.len();
                    match &mut a[*t as usize] {
                        Some(held) if held.len() > room::TEXT_MOST => {}
                        Some(held) => {
                            *n += d.len();
                            held.extend_from_slice(d);
                            held.extend_from_slice(more);
                        }
                        none => *none = Some(more.clone()),
                    }
                }
            }
            _ => {}
        }
    }

    pub fn finish(self, spec: &AggSpec) -> Result<Col, String> {
        match self {
            More::Values(v) => v.finish(spec),
            More::Pick(p) => {
                let mut b = ColBuilder::new(spec.ty, spec.db.clone(), p.v.len());
                p.v.iter().for_each(|s| b.push(s));
                Ok(b.finish())
            }
            More::Sketch(v) => {
                let n = v.iter().map(Sketch::count).collect();
                Ok(Col { ty: spec.ty, db: spec.db.clone(), data: Data::I64(n), nulls: None })
            }
            More::Pairs(v) => {
                let AggF::Pair(f) = spec.f else { return Err("a pair aggregate's state for another".into()) };
                let mut b = ColBuilder::new(spec.ty, spec.db.clone(), v.len());
                for s in &v {
                    b.push(&match (f, pair_answer(f, s)) {
                        (PairF::Count, Some(n)) => Scalar::Int(n as i64),
                        (PairF::Count, None) => Scalar::Int(0),
                        (_, Some(x)) => Scalar::F64(x),
                        (_, None) => Scalar::Null,
                    });
                }
                Ok(b.finish())
            }
            More::Texts(v, ..) => {
                if v.iter().flatten().any(|t| t.len() > room::TEXT_MOST) {
                    return Err(room::TEXT_TOO_LONG.into());
                }
                let mut b = ColBuilder::new(spec.ty, spec.db.clone(), v.len());
                v.into_iter().for_each(|t| b.push(&t.map_or(Scalar::Null, Scalar::Str)));
                Ok(b.finish())
            }
            More::Bits(v, _) => {
                let mut b = ColBuilder::new(spec.ty, spec.db.clone(), v.len());
                v.into_iter().for_each(|x| b.push(&x.map_or(Scalar::Null, Scalar::Int)));
                Ok(b.finish())
            }
        }
    }
}

/// A double as an integer of the same order, NaN the greatest, as in
/// PostgreSQL; its own inverse's input.
fn of_float(x: f64) -> i64 {
    let x = if x.is_nan() { f64::NAN.abs() } else { x + 0.0 };
    let b = x.to_bits() as i64;
    if b < 0 { b ^ i64::MAX } else { b }
}

fn to_float(b: i64) -> f64 {
    f64::from_bits(if b < 0 { b ^ i64::MAX } else { b } as u64)
}

/// Each value's place in its type's order as a number, where it has one.
fn places(c: &Col) -> Option<Vec<i128>> {
    Some(match &c.data {
        Data::I64(x) => x.iter().map(|x| *x as i128).collect(),
        Data::I128(x) => x.clone(),
        Data::D64(x, s) => {
            let m = dec_mul(*s);
            x.iter().map(|x| *x as i128 * m).collect()
        }
        Data::F64(x) => x.iter().map(|x| of_float(*x) as i128).collect(),
        Data::Bool(x) => x.iter().map(|x| *x as i128).collect(),
        Data::Num(_) | Data::Str(_) => return None,
    })
}

// --------------------------------------------------------------- values

/// Every value of every group, in no order. Numbers are held as integers in
/// their own order: a decimal in its type's places, a double by its bits.
#[derive(Default)]
pub struct Values {
    groups: usize,
    gid: Vec<u32>,
    v: Held,
    /// The values by group: their places and where each group's end. Made
    /// when the groups are merged elsewhere, in parts.
    by_group: OnceLock<(Vec<u32>, Vec<usize>)>,
}

enum Held {
    I(Vec<i64>),
    /// Numbers past 64 bits.
    D(Vec<i128>),
    S(Vec<Scalar>),
}

impl Default for Held {
    fn default() -> Held {
        Held::I(Vec::new())
    }
}

impl Held {
    fn len(&self) -> usize {
        match self {
            Held::I(v) => v.len(),
            Held::D(v) => v.len(),
            Held::S(v) => v.len(),
        }
    }

    /// The wider form of the two, for both to be added to.
    fn widen(&mut self, to: &Held) {
        match (&mut *self, to) {
            (Held::I(v), Held::D(_)) => *self = Held::D(v.iter().map(|x| *x as i128).collect()),
            (Held::I(v), Held::S(_)) if v.is_empty() => *self = Held::S(Vec::new()),
            _ => {}
        }
    }

    /// `c`'s values at `rows`.
    fn of(c: &Col, rows: impl Iterator<Item = usize> + Clone) -> Held {
        let unit = if let Ty::Dec(s) = c.ty { dec_mul(s as u32) } else { 1 };
        let wide = |v: Vec<i128>| match v.iter().map(|x| i64::try_from(*x)).collect::<Result<Vec<i64>, _>>() {
            Ok(v) => Held::I(v),
            Err(_) => Held::D(v),
        };
        match &c.data {
            Data::I64(x) => Held::I(rows.map(|i| x[i]).collect()),
            Data::D64(x, s) if dec_mul(*s) == unit => Held::I(rows.map(|i| x[i]).collect()),
            Data::D64(x, s) => wide(rows.map(|i| x[i] as i128 * dec_mul(*s) / unit).collect()),
            Data::I128(x) => wide(rows.map(|i| x[i] / unit).collect()),
            Data::F64(x) => Held::I(rows.map(|i| of_float(x[i])).collect()),
            _ => Held::S(rows.map(|i| c.scalar(i)).collect()),
        }
    }

    fn extend(&mut self, o: Held) {
        self.widen(&o);
        match (self, o) {
            (Held::I(a), Held::I(b)) if a.is_empty() => *a = b,
            (Held::I(a), Held::I(b)) => a.extend(b),
            (Held::D(a), Held::D(b)) => a.extend(b),
            (Held::D(a), Held::I(b)) => a.extend(b.into_iter().map(|x| x as i128)),
            (Held::S(a), Held::S(b)) => a.extend(b),
            _ => {}
        }
    }

    fn picked(&self, rows: &[u32]) -> Held {
        match self {
            Held::I(v) => Held::I(rows.iter().map(|i| v[*i as usize]).collect()),
            Held::D(v) => Held::D(rows.iter().map(|i| v[*i as usize]).collect()),
            Held::S(v) => Held::S(rows.iter().map(|i| v[*i as usize].clone()).collect()),
        }
    }
}

/// The places of `gid` by group, and where each of `groups` ends.
fn by_group(gid: &[u32], groups: usize) -> (Vec<u32>, Vec<usize>) {
    let mut ends = vec![0usize; groups + 1];
    gid.iter().for_each(|g| ends[*g as usize + 1] += 1);
    (0..groups).for_each(|i| ends[i + 1] += ends[i]);
    let mut at = ends.clone();
    let mut order = vec![0u32; gid.len()];
    for (i, g) in gid.iter().enumerate() {
        order[at[*g as usize]] = i as u32;
        at[*g as usize] += 1;
    }
    (order, ends)
}

impl Values {
    fn add(&mut self, gid: &[u32], c: &Col) {
        self.by_group.take();
        match &c.nulls {
            None => {
                self.gid.extend_from_slice(gid);
                self.v.extend(Held::of(c, 0..gid.len()));
            }
            Some(nulls) => {
                let held = (0..gid.len()).filter(|i| !nulls[*i]);
                self.gid.extend(held.clone().map(|i| gid[i]));
                self.v.extend(Held::of(c, held));
            }
        }
    }

    fn merge(&mut self, to: &[u32], b: &Values, from: &[u32]) {
        self.by_group.take();
        // All of it, one group: no need of an order.
        if b.groups == 1 && from == [0] {
            self.gid.resize(self.gid.len() + b.gid.len(), to[0]);
            let all = match &b.v {
                Held::I(v) => Held::I(v.clone()),
                Held::D(v) => Held::D(v.clone()),
                Held::S(v) => Held::S(v.clone()),
            };
            return self.v.extend(all);
        }
        let (order, ends) = b.by_group.get_or_init(|| by_group(&b.gid, b.groups));
        let mut rows: Vec<u32> = Vec::new();
        for (t, f) in to.iter().zip(from) {
            let of = &order[ends[*f as usize]..ends[*f as usize + 1]];
            rows.extend_from_slice(of);
            self.gid.resize(self.gid.len() + of.len(), *t);
        }
        self.v.extend(b.v.picked(&rows));
    }

    fn finish(self, spec: &AggSpec) -> Result<Col, String> {
        let of = spec.arg.as_ref().map_or(Ty::Int, |a| a.ty);
        let unit = if let Ty::Dec(s) = of { dec_mul(s as u32) } else { 1 };
        // One number held as an integer, as the argument's own type has it.
        let own = |x: i128| match of {
            Ty::F64 => Scalar::F64(to_float(x as i64)),
            Ty::Dec(_) => Scalar::Dec(x * unit),
            _ => Scalar::Int(x as i64),
        };
        let places = if let Ty::Dec(s) = of { 10f64.powi(s as i32) } else { 1.0 };
        let float = |x: i128| if of == Ty::F64 { to_float(x as i64) } else { x as f64 / places };
        let pad = spec.arg.as_ref().is_some_and(|a| padded(&a.db));
        let (order, ends) =
            if self.groups > 1 { by_group(&self.gid, self.groups) } else { (Vec::new(), vec![0, self.v.len()]) };
        let mut out = ColBuilder::new(spec.ty, spec.db.clone(), self.groups);
        // The groups' values one after another.
        let v = if self.groups > 1 {
            let v = self.v.picked(&order);
            // (Not both at once for as long as the sorts below take.)
            drop(self.v);
            v
        } else {
            self.v
        };
        match v {
            Held::I(mut v) => {
                for w in ends.windows(2).take(self.groups) {
                    out.push(&one(&mut v[w[0]..w[1]], &spec.f, &|x| own(x as i128), &|x| float(x as i128)));
                }
            }
            Held::D(mut v) => {
                for w in ends.windows(2).take(self.groups) {
                    out.push(&one(&mut v[w[0]..w[1]], &spec.f, &own, &float));
                }
            }
            Held::S(mut v) => {
                let cmp = |a: &Scalar, b: &Scalar| scalar_cmp(a, b, pad).unwrap_or(Ordering::Equal);
                for w in ends.windows(2).take(self.groups) {
                    let g = &mut v[w[0]..w[1]];
                    must_turn(A_ROW + g.len());
                    g.sort_by(compared(cmp));
                    let s = match &spec.f {
                        _ if g.is_empty() => Scalar::Null,
                        AggF::Mode => g[longest(g, |a, b| cmp(a, b) == Ordering::Equal)].clone(),
                        AggF::Disc(f) => g[reached(*f, g.len())].clone(),
                        AggF::Cont(f) => {
                            let (lo, hi, part) = around(*f, g.len());
                            let num = |s: &Scalar| if let Scalar::Num(x) = s { num_f64(*x) } else { f64::NAN };
                            Scalar::F64(between(num(&g[lo]), num(&g[hi]), part))
                        }
                        _ => return Err("values of another aggregate".into()),
                    };
                    out.push(&s);
                }
            }
        }
        Ok(out.finish())
    }
}

/// The place of the first of `n` ordered values at or past fraction `f`.
fn reached(f: f64, n: usize) -> usize {
    ((f * n as f64).ceil() as usize).clamp(1, n) - 1
}

/// The places around fraction `f` of `n` ordered values, and how far from
/// the first to the second it is.
fn around(f: f64, n: usize) -> (usize, usize, f64) {
    let at = f * (n - 1) as f64;
    (at.floor() as usize, at.ceil() as usize, at - at.floor())
}

fn between(lo: f64, hi: f64, part: f64) -> f64 {
    if part == 0.0 { lo } else { lo + part * (hi - lo) }
}

/// Where the longest run of equal values starts, the first of the longest.
fn longest<T>(v: &[T], same: impl Fn(&T, &T) -> bool) -> usize {
    let (mut best, mut len, mut start) = (0, 0, 0);
    for i in 1..=v.len() {
        if i == v.len() || !same(&v[start], &v[i]) {
            if i - start > len {
                (best, len) = (start, i - start);
            }
            start = i;
        }
    }
    best
}

fn one<T: Ord + Copy>(v: &mut [T], f: &AggF, own: &dyn Fn(T) -> Scalar, float: &dyn Fn(T) -> f64) -> Scalar {
    if v.is_empty() {
        return Scalar::Null;
    }
    // (Finding a place among them reads each a few times.)
    must_turn(A_ROW + v.len() * 16);
    match f {
        AggF::Cont(f) => {
            let (lo, hi, part) = around(*f, v.len());
            let (_, x, after) = v.select_nth_unstable(lo);
            let x = float(*x);
            let y = if hi > lo { after.iter().min().map_or(x, |y| float(*y)) } else { x };
            Scalar::F64(between(x, y, part))
        }
        AggF::Disc(f) => {
            let at = reached(*f, v.len());
            own(*v.select_nth_unstable(at).1)
        }
        _ => {
            v.sort_unstable_by(compared(|a: &T, b: &T| a.cmp(b)));
            own(v[longest(v, |a, b| a == b)])
        }
    }
}

// ----------------------------------------------------------------- pick

/// For each group the value beside the least (`max`: greatest) of another;
/// among equal ones the least value, so that the answer is one whatever
/// order the rows come in. Rows with a NULL on either side are passed over.
#[derive(Default)]
pub struct Pick {
    max: bool,
    /// The other's value as its place in its order ([`places`]), or itself.
    by: Vec<i128>,
    any: Vec<Scalar>,
    /// NULL: none yet.
    v: Vec<Scalar>,
    /// The row of the batch at hand that a group's value is in.
    row: Vec<u32>,
}

impl Pick {
    fn add(&mut self, gid: &[u32], arg: &Col, by: &Col) {
        let pad = padded(&arg.db);
        let want = if self.max { Ordering::Greater } else { Ordering::Less };
        let mut touched: Vec<u32> = Vec::new();
        let at = places(by);
        let by_pad = padded(&by.db);
        for (i, g) in gid.iter().enumerate() {
            if arg.is_null(i) || by.is_null(i) {
                continue;
            }
            let g = *g as usize;
            let fresh = self.row[g] == NONE;
            let first = fresh && self.v[g].is_null();
            let other = at.is_none().then(|| by.scalar(i));
            let o = match (&at, &other) {
                _ if first => want,
                (Some(at), _) => at[i].cmp(&self.by[g]),
                (_, Some(o)) => scalar_cmp(o, &self.any[g], by_pad).unwrap_or(Ordering::Equal),
                _ => Ordering::Equal,
            };
            let take = o == want
                || (o == Ordering::Equal && {
                    let x = arg.scalar(i);
                    let held = if fresh { self.v[g].clone() } else { arg.scalar(self.row[g] as usize) };
                    ends_cmp(&x, &held, pad) == Some(Ordering::Less)
                });
            if take {
                if fresh {
                    touched.push(g as u32);
                }
                self.row[g] = i as u32;
                match (&at, other) {
                    (Some(at), _) => self.by[g] = at[i],
                    (None, Some(o)) => self.any[g] = o,
                    _ => {}
                }
            }
        }
        for g in touched {
            let g = g as usize;
            self.v[g] = arg.scalar(self.row[g] as usize);
            self.row[g] = NONE;
        }
    }

    fn merge(&mut self, to: &[u32], b: &Pick, from: &[u32], pad: bool) {
        let want = if self.max { Ordering::Greater } else { Ordering::Less };
        for (t, f) in to.iter().zip(from) {
            let (t, f) = (*t as usize, *f as usize);
            if b.v[f].is_null() {
                continue;
            }
            let o = match (&b.any[f], &self.any[t]) {
                _ if self.v[t].is_null() => want,
                (Scalar::Null, _) => b.by[f].cmp(&self.by[t]),
                (x, y) => scalar_cmp(x, y, false).unwrap_or(Ordering::Equal),
            };
            if o == want || (o == Ordering::Equal && ends_cmp(&b.v[f], &self.v[t], pad) == Some(Ordering::Less)) {
                self.by[t] = b.by[f];
                self.any[t] = b.any[f].clone();
                self.v[t] = b.v[f].clone();
            }
        }
    }
}

// --------------------------------------------------------------- sketch

/// How many distinct hashes a group has met: the hashes themselves while
/// they are few (the count is then exact), and a HyperLogLog of
/// [`REGISTERS`] after, whose standard error is 1.6 %.
pub enum Sketch {
    /// In order, each once.
    Few(Vec<u64>),
    Many(Box<[u8; REGISTERS]>),
}

const BITS: u32 = 12;
const REGISTERS: usize = 1 << BITS;
const FEW: usize = 256;

impl Default for Sketch {
    fn default() -> Sketch {
        Sketch::Few(Vec::new())
    }
}

/// Every bit of `h` in every bit of the result.
fn mixed(mut h: u64) -> u64 {
    h = (h ^ (h >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    h = (h ^ (h >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

impl Sketch {
    #[inline(always)]
    fn add(&mut self, h: u64) {
        match self {
            Sketch::Many(r) => {
                let slot = &mut r[(h >> (64 - BITS)) as usize];
                *slot = (*slot).max(((h << BITS).leading_zeros().min(64 - BITS) + 1) as u8);
            }
            Sketch::Few(v) => {
                let Err(at) = v.binary_search(&h) else { return };
                if v.len() < FEW {
                    return v.insert(at, h);
                }
                let held = std::mem::take(v);
                *self = Sketch::Many(Box::new([0; REGISTERS]));
                held.into_iter().for_each(|h| self.add(h));
                self.add(h);
            }
        }
    }

    fn merge(&mut self, o: &Sketch) {
        match (&mut *self, o) {
            (_, Sketch::Few(v)) => v.iter().for_each(|h| self.add(*h)),
            (Sketch::Many(a), Sketch::Many(b)) => a.iter_mut().zip(b.iter()).for_each(|(a, b)| *a = (*a).max(*b)),
            (Sketch::Few(v), Sketch::Many(b)) => {
                let held = std::mem::take(v);
                *self = Sketch::Many(b.clone());
                held.into_iter().for_each(|h| self.add(h));
            }
        }
    }

    /// Ertl's estimate ("New cardinality estimation algorithms for
    /// HyperLogLog sketches", 2017), which needs no corrections by range.
    fn count(&self) -> i64 {
        let r = match self {
            Sketch::Few(v) => return v.len() as i64,
            Sketch::Many(r) => r,
        };
        const Q: usize = 64 - BITS as usize;
        let mut c = [0u32; Q + 2];
        r.iter().for_each(|x| c[*x as usize] += 1);
        let m = REGISTERS as f64;
        let tau = |mut x: f64| {
            if x == 0.0 || x == 1.0 {
                return 0.0;
            }
            let (mut y, mut z) = (1.0, 1.0 - x);
            loop {
                x = x.sqrt();
                let before = z;
                y *= 0.5;
                z -= (1.0 - x).powi(2) * y;
                if z == before {
                    return z / 3.0;
                }
            }
        };
        let sigma = |mut x: f64| {
            if x == 1.0 {
                return f64::INFINITY;
            }
            let (mut y, mut z) = (1.0, x);
            loop {
                x *= x;
                let before = z;
                z += x * y;
                y += y;
                if z == before {
                    return z;
                }
            }
        };
        let mut z = m * tau(1.0 - c[Q + 1] as f64 / m);
        for k in (1..=Q).rev() {
            z = 0.5 * (z + c[k] as f64);
        }
        z += m * sigma(c[0] as f64 / m);
        (m * m / (2.0 * std::f64::consts::LN_2) / z).round() as i64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sketch_is_close_however_it_is_made() {
        for n in [0u64, 1, 255, 256, 257, 1_000, 50_000, 1_000_000] {
            let mut parts = [Sketch::default(), Sketch::default(), Sketch::default()];
            let mut whole = Sketch::default();
            for i in 0..n {
                parts[(i % 3) as usize].add(mixed(i + 1));
                parts[(i % 2) as usize].add(mixed(i + 1));
                whole.add(mixed(i + 1));
            }
            let [mut a, b, c] = parts;
            a.merge(&b);
            a.merge(&c);
            assert_eq!(a.count(), whole.count(), "{n}");
            let off = (whole.count() - n as i64).unsigned_abs();
            assert!(if n <= 256 { off == 0 } else { off as f64 / (n as f64) < 0.06 }, "{n}: {}", whole.count());
        }
    }

    #[test]
    fn doubles_keep_their_order_as_integers() {
        let v = [f64::NEG_INFINITY, -2.5, -0.0, 1e-300, 3.0, f64::INFINITY, f64::NAN];
        assert!(v.windows(2).all(|w| of_float(w[0]) < of_float(w[1])));
        assert_eq!(of_float(0.0), of_float(-0.0));
        assert!(v[..6].iter().all(|x| to_float(of_float(*x)) == *x) && to_float(of_float(v[6])).is_nan());
    }

    #[test]
    fn fractions_fall_where_postgresql_has_them() {
        assert_eq!([0.0, 0.25, 0.5, 0.51, 1.0].map(|f| reached(f, 4)), [0, 0, 1, 2, 3]);
        assert_eq!(around(0.5, 4), (1, 2, 0.5));
        assert_eq!(longest(&[1, 2, 2, 3, 3], |a, b| a == b), 1);
    }
}
