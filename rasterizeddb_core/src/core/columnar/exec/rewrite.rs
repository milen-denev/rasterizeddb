//! Rewrites over a whole bound plan, before it runs.
//!
//! The planner makes each query block on its own: a WITH query and a derived
//! table do not know what their readers keep of them. Here the plan is seen
//! whole, its WITH queries ([`Plan::Shared`]) included:
//!
//! - a condition moves down as far as its columns go: through projections,
//!   onto the keys of a GROUP BY, a DISTINCT or a window's partitions, into
//!   every arm of a union, and over a join's equalities onto the other side.
//!   A WITH query read in several places is filtered by what any of them
//!   keeps; one read once is put where it is read;
//! - a left join whose unmatched rows a condition drops is an inner join, and
//!   one of which only those are kept (`WHERE right_key IS NULL`) an anti
//!   join;
//! - where only which values there are matters (the right side of `IN`,
//!   `EXISTS` and their negations, the input of a DISTINCT), a join that only
//!   tests is a semi join, and an inner DISTINCT is left out;
//! - a WITH query gives only the columns something reads;
//! - the same GROUP BY written twice is computed once.
//!
//! A condition that can fail (a division, a cast) stays where it was written.

use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::sync::Arc;

use super::expr::{Func, BE, K};
use super::plan::{AggF, AggSpec, JoinKind, Plan};
use super::prune;
use super::value::*;

type Key = Arc<str>;

/// `plan` rewritten. `have` tells the shared results that are there already,
/// which are read as they are. With `keep`, the plan is one of several that
/// read the same WITH queries (a scalar subquery run ahead of its
/// statement), whose results so stay whole.
pub fn rewrite(plan: Plan, have: &dyn Fn(&str) -> bool, keep: bool) -> Plan {
    let mut order = Vec::new();
    let mut refs = HashMap::new();
    count(&plan, have, &mut refs, &mut order);
    // Every reader before what it reads.
    order.reverse();
    let mut r = Rewriter { have, keep, refs, asked: HashMap::new() };
    let mut root = r.push(plan, Vec::new(), Vec::new());
    let mut bodies: Vec<(Key, Plan)> = Vec::new();
    for (key, body) in order {
        if !r.stays(&key) {
            continue;
        }
        // What any of its readers keeps.
        let asked = r.asked.remove(&key).unwrap_or_default();
        let any = asked.into_iter().collect::<Option<Vec<BE>>>().filter(|v| !v.is_empty() && !keep);
        let hint = any.map(|v| simple(&BE::new(K::Or(v), Ty::Bool)));
        bodies.push((key, r.push((*body).clone(), Vec::new(), hint.into_iter().collect())));
    }
    root = thin(fused(prune::prune_all(root)), Set::No);
    for i in 0..bodies.len() {
        let width = bodies[i].1.shape().len();
        let mut uses = Uses { need: Vec::new(), set: true, seen: false };
        uses.of(&root, &bodies[i].0, Set::No, width);
        bodies[..i].iter().for_each(|(_, b)| uses.of(b, &bodies[i].0, Set::No, width));
        let (key, body) = (bodies[i].0.clone(), std::mem::replace(&mut bodies[i].1, Plan::One));
        let set = if uses.set && !keep && uses.seen { Set::Rows } else { Set::No };
        let need: Vec<usize> = if keep || !uses.seen { (0..width).collect() } else { uses.need };
        let body = thin(fused(prune::prune(body, &need)), set);
        let now = Arc::new(body.clone());
        root = replaced(root, &key, &now, &need);
        for (_, b) in &mut bodies[..i] {
            *b = replaced(std::mem::replace(b, Plan::One), &key, &now, &need);
        }
        bodies[i].1 = body;
    }
    // The same groups made twice.
    let mut made: HashMap<String, usize> = HashMap::new();
    groups(&root, &mut made);
    bodies.iter().for_each(|(_, b)| groups(b, &mut made));
    made.retain(|k, n| *n > 1 || have(&named(k)));
    // Each with what it reads in its final form, what is read first.
    let mut done: HashMap<Key, Arc<Plan>> = HashMap::new();
    while let Some((key, body)) = bodies.pop() {
        let body = placed(once(body, &made), &done);
        done.insert(key, Arc::new(body));
    }
    placed(once(root, &made), &done)
}

/// How often each WITH query is read, one read by it counted once, and the
/// queries, each after those it reads.
fn count(p: &Plan, have: &dyn Fn(&str) -> bool, refs: &mut HashMap<Key, usize>, order: &mut Vec<(Key, Arc<Plan>)>) {
    if let Plan::Shared { key, plan } = p {
        if have(key) {
            return;
        }
        let n = refs.entry(key.clone()).or_insert(0);
        *n += 1;
        if *n == 1 {
            count(plan, have, refs, order);
            order.push((key.clone(), plan.clone()));
        }
        return;
    }
    p.inputs().into_iter().for_each(|p| count(p, have, refs, order));
}

struct Rewriter<'a> {
    have: &'a dyn Fn(&str) -> bool,
    keep: bool,
    refs: HashMap<Key, usize>,
    /// For each WITH query, the condition each reader puts on it (`None`:
    /// it reads all).
    asked: HashMap<Key, Vec<Option<BE>>>,
}

impl Rewriter<'_> {
    /// Whether the WITH query stays a result of its own.
    fn stays(&self, key: &Key) -> bool {
        self.keep || self.refs.get(key).is_some_and(|n| *n > 1)
    }

    /// `plan`'s rows that meet `must`. `hint` holds of every row anybody
    /// keeps: tested where that spares work, else left out.
    fn push(&mut self, plan: Plan, must: Vec<BE>, hint: Vec<BE>) -> Plan {
        let (must, mut hint) = (conditions(must), conditions(hint));
        if must.iter().chain(&hint).any(never) {
            return Plan::Empty(plan.shape());
        }
        hint.retain(safe);
        match plan {
            Plan::Scan { .. } => {
                let mut held = HashSet::new();
                if let Plan::Scan { filter: Some(f), .. } = &plan {
                    let mut v = Vec::new();
                    conj(f.clone(), &mut v);
                    held.extend(v.iter().map(|e| format!("{e:?}")));
                }
                // (A join finds nothing for a NULL: no test of its own.)
                let hint = hint.into_iter().filter(|e| !matches!(e.k, K::IsNull(_, true)));
                let new = must.into_iter().chain(hint).filter(|e| held.insert(format!("{e:?}")));
                over(plan, new.collect())
            }
            Plan::Filter { input, pred } => {
                let mut all = Vec::new();
                conj(pred, &mut all);
                all.extend(must);
                let (down, stay): (Vec<BE>, Vec<BE>) = conditions(all).into_iter().partition(safe);
                if stay.iter().any(never) {
                    return Plan::Empty(input.shape());
                }
                over(self.push(*input, down, hint), stay)
            }
            Plan::Project { input, exprs } => {
                let below = |e: &BE| simple(&e.with(&|i| exprs[i].clone()));
                let (mut down, mut stay) = (Vec::new(), Vec::new());
                for e in must {
                    match below(&e) {
                        d if safe(&d) => down.push(d),
                        _ => stay.push(e),
                    }
                }
                let hint = hint.iter().map(below).filter(safe).collect();
                let input = self.push(*input, down, hint);
                if let Plan::Empty(_) = input {
                    return Plan::Empty(exprs.into_iter().map(|e| (e.ty, e.db)).collect());
                }
                over(Plan::Project { input: Box::new(input), exprs }, stay)
            }
            Plan::Agg { input, keys, aggs } => {
                let n = keys.len();
                let onto = |e: &BE| simple(&e.with(&|i| keys[i].clone()));
                let (mut down, mut stay) = (Vec::new(), Vec::new());
                let mut hints: Vec<BE> = Vec::new();
                for e in must {
                    match within(&e, &|i| i < n).then(|| onto(&e)) {
                        Some(d) if n > 0 && safe(&d) => down.push(d),
                        _ => {
                            hints.push(e.clone());
                            stay.push(e);
                        }
                    }
                }
                let below = hints.iter().chain(&hint).filter_map(|e| implied(e, &|i| i < n));
                let hint = if n == 0 { Vec::new() } else { below.map(|e| onto(&e)).filter(safe).collect() };
                let input = self.push(*input, down, hint);
                if let (Plan::Empty(_), true) = (&input, n > 0) {
                    return Plan::Empty(Plan::Agg { input: Box::new(input), keys, aggs }.shape());
                }
                over(Plan::Agg { input: Box::new(input), keys, aggs }, stay)
            }
            Plan::Distinct { input } => {
                let (down, stay) = must.into_iter().partition(safe);
                match self.push(*input, down, hint) {
                    p @ Plan::Empty(_) => p,
                    p => over(Plan::Distinct { input: Box::new(p) }, stay),
                }
            }
            Plan::Sort { input, keys } => {
                let (down, stay) = must.into_iter().partition(safe);
                match self.push(*input, down, hint) {
                    p @ Plan::Empty(_) => p,
                    p => over(Plan::Sort { input: Box::new(p), keys }, stay),
                }
            }
            Plan::Limit { input, limit, offset } => {
                let input = Box::new(self.push(*input, Vec::new(), Vec::new()));
                over(Plan::Limit { input, limit, offset }, must)
            }
            Plan::Window { input, parts, order, funcs } => {
                let part = |i: usize| parts.iter().any(|p| matches!(p.k, K::Col(c) if c == i));
                let (down, stay): (Vec<BE>, Vec<BE>) = must.into_iter().partition(|e| safe(e) && within(e, &part));
                let below = stay.iter().chain(&hint).filter_map(|e| implied(e, &part)).filter(safe).collect();
                let input = Box::new(self.push(*input, down, below));
                over(Plan::Window { input, parts, order, funcs }, stay)
            }
            Plan::Union { inputs, all } => {
                let shape = inputs[0].shape();
                let (down, stay): (Vec<BE>, Vec<BE>) = must.into_iter().partition(safe);
                let mut kept: Vec<Plan> = Vec::with_capacity(inputs.len());
                for p in inputs {
                    let p = self.push(p, down.clone(), hint.clone());
                    if !matches!(p, Plan::Empty(_)) {
                        kept.push(p);
                    }
                }
                if kept.is_empty() {
                    return Plan::Empty(shape);
                }
                // (The first one gives the columns their types.)
                if kept[0].shape() != shape {
                    let first = std::mem::replace(&mut kept[0], Plan::One);
                    let exprs = shape.into_iter().enumerate().map(|(i, (ty, db))| BE::col(i, ty, db)).collect();
                    kept[0] = Plan::Project { input: Box::new(first), exprs };
                }
                let one = kept.len() == 1;
                over(if one { kept.remove(0) } else { Plan::Union { inputs: kept, all } }, stay)
            }
            Plan::Exists { left, right, lkeys, rkeys, tests } => {
                let (down, stay): (Vec<BE>, Vec<BE>) = must.into_iter().partition(safe);
                let mut other = Vec::new();
                for e in down.iter().chain(&hint) {
                    other.extend(across(e, &lkeys, &rkeys, 0, 0));
                }
                let left = Box::new(self.push(*left, down, hint));
                let right = Box::new(self.push(*right, Vec::new(), other));
                over(Plan::Exists { left, right, lkeys, rkeys, tests }, stay)
            }
            Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
                self.push_join(*left, *right, kind, lkeys, rkeys, residual, must, hint)
            }
            Plan::Shared { key, plan } => {
                if (self.have)(&key) {
                    return over(Plan::Shared { key, plan }, must);
                }
                if !self.stays(&key) {
                    return self.push((*plan).clone(), must, hint);
                }
                let all = must.iter().chain(hint.iter().filter(|e| !matches!(e.k, K::IsNull(_, true)))).cloned().collect();
                self.asked.entry(key.clone()).or_default().push(and(all));
                over(Plan::Shared { key, plan }, must)
            }
            p @ (Plan::One | Plan::Empty(_)) => over(p, must),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_join(
        &mut self,
        left: Plan,
        right: Plan,
        mut kind: JoinKind,
        lkeys: Vec<BE>,
        rkeys: Vec<BE>,
        residual: Option<BE>,
        must: Vec<BE>,
        hint: Vec<BE>,
    ) -> Plan {
        let (lshape, rshape) = (left.shape(), right.shape());
        let w = lshape.len();
        let was = kind;
        if kind == JoinKind::Full {
            // Which side's rows a condition keeps without a match.
            let drops = |of_left: bool| {
                must.iter().chain(&hint).any(|e| {
                    never(&simple(&e.with(&|i| match i.checked_sub(w) {
                        Some(r) if of_left => BE::null(rshape[r].0, rshape[r].1.clone()),
                        None if !of_left => BE::null(lshape[i].0, lshape[i].1.clone()),
                        Some(r) => BE::col(i, rshape[r].0, rshape[r].1.clone()),
                        None => BE::col(i, lshape[i].0, lshape[i].1.clone()),
                    })))
                })
            };
            match (drops(true), drops(false)) {
                (_, true) => kind = JoinKind::Left,
                (true, false) => {
                    let (left, right, lkeys, rkeys) = (Box::new(right), Box::new(left), rkeys, lkeys);
                    let wr = rshape.len();
                    let residual = residual.map(|r| r.remap(&|i| if i < w { i + wr } else { i - w }));
                    let join = Plan::Join { left, right, kind: JoinKind::Left, lkeys, rkeys, residual };
                    let all = lshape.iter().chain(&rshape).enumerate();
                    let at = |i: usize| if i < w { i + wr } else { i - w };
                    let exprs = all.map(|(i, (ty, db))| BE::col(at(i), *ty, db.clone())).collect();
                    return self.push(Plan::Project { input: Box::new(join), exprs }, must, hint);
                }
                _ => {}
            }
        }
        if kind == JoinKind::Left {
            // A row without a match, as each condition sees it.
            let alone = |e: &BE| {
                let none = e.with(&|i| match i.checked_sub(w) {
                    Some(r) => BE::null(rshape[r].0, rshape[r].1.clone()),
                    None => BE::col(i, lshape[i].0, lshape[i].1.clone()),
                });
                simple(&none)
            };
            if must.iter().chain(&hint).any(|e| never(&alone(e))) {
                kind = JoinKind::Inner;
            } else if must.iter().any(|e| {
                // A key of the right side, never NULL where it has a match.
                let K::IsNull(c, false) = &e.k else { return false };
                let K::Col(i) = c.k else { return false };
                i >= w && rkeys.iter().any(|k| matches!(k.k, K::Col(r) if r == i - w))
            }) {
                let keep = lshape.iter().enumerate().map(|(i, (ty, db))| BE::col(i, *ty, db.clone()));
                let none = rshape.iter().map(|(ty, db)| BE::null(*ty, db.clone()));
                let anti = Plan::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    kind: JoinKind::Anti,
                    lkeys,
                    rkeys,
                    residual,
                };
                return self.push(Plan::Project { input: Box::new(anti), exprs: keep.chain(none).collect() }, must, hint);
            }
        }
        let both = matches!(kind, JoinKind::Inner | JoinKind::Cross);
        let (mut to_left, mut to_right, mut stay) = (Vec::new(), Vec::new(), Vec::new());
        let (mut left_hint, mut right_hint) = (Vec::new(), Vec::new());
        // What one side's key is known to be, the other's is too; and
        // neither is NULL.
        if matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti) {
            for (k, o) in lkeys.iter().zip(&rkeys) {
                if let K::Col(i) = k.k {
                    right_hint.extend(facts(&left, i).iter().filter_map(|e| across(e, &lkeys, &rkeys, 0, 0)));
                }
                if let (K::Col(i), JoinKind::Inner | JoinKind::Semi) = (&o.k, kind) {
                    left_hint.extend(facts(&right, *i).iter().filter_map(|e| across(e, &rkeys, &lkeys, 0, 0)));
                }
                let there = |k: &BE| BE::new(K::IsNull(Box::new(k.clone()), true), Ty::Bool);
                if k.is_const() && o.is_const() {
                    continue;
                }
                if matches!(kind, JoinKind::Inner | JoinKind::Semi) {
                    left_hint.push(there(k));
                }
                right_hint.push(there(o));
            }
        }
        for (e, is_hint) in must.into_iter().map(|e| (e, false)).chain(hint.into_iter().map(|e| (e, true))) {
            let on_left = within(&e, &|i| i < w);
            let on_right = !on_left && within(&e, &|i| i >= w);
            let can = safe(&e) && kind != JoinKind::Full;
            if can && on_left {
                if kind != JoinKind::AntiNullAware {
                    right_hint.extend(across(&e, &lkeys, &rkeys, 0, 0));
                }
                if is_hint { left_hint.push(e) } else { to_left.push(e) }
            } else if can && on_right && both {
                left_hint.extend(across(&e, &rkeys, &lkeys, w, 0));
                let e = e.remap(&|i| i - w);
                if is_hint { right_hint.push(e) } else { to_right.push(e) }
            } else if !is_hint {
                stay.push(e);
            }
        }
        let left = self.push(left, to_left, left_hint);
        let right = self.push(right, to_right, right_hint);
        let shape = || lshape.iter().chain(&rshape).cloned().collect::<Vec<_>>();
        match (matches!(left, Plan::Empty(_)), matches!(right, Plan::Empty(_)), kind) {
            (_, _, JoinKind::Full) => {}
            (true, _, JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware) | (_, true, JoinKind::Semi) => {
                return Plan::Empty(lshape);
            }
            (true, ..) | (_, true, JoinKind::Inner | JoinKind::Cross) => return Plan::Empty(shape()),
            (_, true, JoinKind::Anti | JoinKind::AntiNullAware) => return over(left, stay),
            (_, true, JoinKind::Left) => {
                let keep = lshape.iter().enumerate().map(|(i, (ty, db))| BE::col(i, *ty, db.clone()));
                let none = rshape.iter().map(|(ty, db)| BE::null(*ty, db.clone()));
                let exprs = keep.chain(none).collect();
                return over(Plan::Project { input: Box::new(left), exprs }, stay);
            }
            _ => {}
        }
        // An inner join's table is made over its right side: the smaller.
        if kind == JoinKind::Inner && was == JoinKind::Left && super::run::stream_rows(&left) < super::run::stream_rows(&right) {
            let wr = rshape.len();
            let residual = residual.map(|r| r.remap(&|i| if i < w { i + wr } else { i - w }));
            let join = Plan::Join { left: Box::new(right), right: Box::new(left), kind, lkeys: rkeys, rkeys: lkeys, residual };
            let at = |i: usize| if i < w { i + wr } else { i - w };
            let exprs = shape().into_iter().enumerate().map(|(i, (ty, db))| BE::col(at(i), ty, db)).collect();
            return over(Plan::Project { input: Box::new(join), exprs }, stay);
        }
        let join = Plan::Join { left: Box::new(left), right: Box::new(right), kind, lkeys, rkeys, residual };
        over(join, stay)
    }
}

/// What `plan` already tests its output column `col` for: comparisons with
/// constants, as conditions on that column.
fn facts(plan: &Plan, col: usize) -> Vec<BE> {
    let of = |e: &BE, at: usize, out: &mut Vec<BE>| {
        let mut all = Vec::new();
        conj(e.clone(), &mut all);
        out.extend(all.into_iter().filter(|e| {
            let on = |x: &BE| matches!(x.k, K::Col(i) if i == at);
            match &e.k {
                K::Cmp(_, a, b) => on(a) && b.is_const(),
                K::InList(a, _, false) => on(a),
                K::Or(v) => v.iter().all(|e| matches!(&e.k, K::Cmp(_, a, b) if on(a) && b.is_const())),
                _ => false,
            }
        }));
    };
    let as_col = |v: Vec<BE>| v.into_iter().map(|e| e.remap(&|_| col)).collect::<Vec<_>>();
    match plan {
        Plan::Scan { filter: Some(f), .. } => {
            let mut out = Vec::new();
            of(f, col, &mut out);
            out
        }
        Plan::Filter { input, pred } => {
            let mut out = facts(input, col);
            of(pred, col, &mut out);
            out
        }
        Plan::Project { input, exprs } => match exprs[col].k {
            K::Col(i) => as_col(facts(input, i)),
            _ => Vec::new(),
        },
        Plan::Agg { input, keys, .. } => match keys.get(col).map(|k| &k.k) {
            Some(K::Col(i)) => as_col(facts(input, *i)),
            _ => Vec::new(),
        },
        Plan::Sort { input, .. } | Plan::Limit { input, .. } | Plan::Distinct { input } => facts(input, col),
        Plan::Window { input, .. } if col < input.shape().len() => facts(input, col),
        Plan::Exists { left, .. } => facts(left, col),
        Plan::Join { left, right, kind, .. } => match (col.checked_sub(left.shape().len()), kind) {
            (_, JoinKind::Full) | (Some(_), JoinKind::Left) => Vec::new(),
            (Some(i), _) => as_col(facts(right, i)),
            _ => facts(left, col),
        },
        _ => Vec::new(),
    }
}

/// `e`, a condition on one column that joins, as one on the column of the
/// other side that equals it. `from` is where the first side's columns
/// start in `e`, `to` where the other's do in the answer.
fn across(e: &BE, keys: &[BE], others: &[BE], from: usize, to: usize) -> Option<BE> {
    let mut cols = Vec::new();
    e.columns(&mut cols);
    let [c] = cols[..] else { return None };
    if !safe(e) {
        return None;
    }
    let (_, other) = keys.iter().zip(others).find(|(k, o)| {
        matches!(k.k, K::Col(i) if i + from == c) && matches!(o.k, K::Col(_)) && k.ty == o.ty && (k.ty != Ty::Str || k.db == o.db)
    })?;
    let K::Col(o) = other.k else { return None };
    Some(e.with(&|_| BE::col(o + to, other.ty, other.db.clone())))
}

// --------------------------------------------------------- conditions

/// The conditions `v` are made of, simplified, without those that always
/// hold and with each once.
fn conditions(v: Vec<BE>) -> Vec<BE> {
    let mut out: Vec<BE> = Vec::new();
    for e in v {
        conj(simple(&e), &mut out);
    }
    out.retain(|e| !matches!(e.k, K::Lit(Scalar::Bool(true))));
    if out.len() > 1 {
        let mut seen = HashSet::new();
        out.retain(|e| seen.insert(format!("{e:?}")));
    }
    out
}

fn conj(e: BE, out: &mut Vec<BE>) {
    match e.k {
        K::And(v) => v.into_iter().for_each(|e| conj(e, out)),
        _ => out.push(e),
    }
}

fn and(mut v: Vec<BE>) -> Option<BE> {
    match v.len() {
        0 | 1 => v.pop(),
        _ => Some(BE::new(K::And(v), Ty::Bool)),
    }
}

fn over(plan: Plan, preds: Vec<BE>) -> Plan {
    match and(preds) {
        _ if matches!(plan, Plan::Empty(_)) => plan,
        Some(p) => super::plan::add_filter(plan, p),
        None => plan,
    }
}

/// Whether a condition keeps no row.
fn never(e: &BE) -> bool {
    matches!(e.k, K::Lit(Scalar::Bool(false) | Scalar::Null))
}

/// `e` with what is constant in it computed. What would fail is left.
fn simple(e: &BE) -> BE {
    let e = e.map(&mut |c| simple(c));
    let is = |e: &BE, b: bool| matches!(e.k, K::Lit(Scalar::Bool(x)) if x == b);
    let null = |e: &BE| matches!(e.k, K::Lit(Scalar::Null));
    let k = match e.k {
        K::And(v) | K::Or(v) if v.is_empty() => unreachable!("a condition of none"),
        K::And(v) => {
            let mut out = Vec::with_capacity(v.len());
            v.into_iter().for_each(|e| conj(e, &mut out));
            if out.iter().any(|e| is(e, false)) {
                return BE::lit(Scalar::Bool(false), Ty::Bool);
            }
            out.retain(|e| !is(e, true));
            return and(out).unwrap_or_else(|| BE::lit(Scalar::Bool(true), Ty::Bool));
        }
        K::Or(v) => {
            let mut out = Vec::with_capacity(v.len());
            let mut seen = HashSet::new();
            for e in v {
                match e.k {
                    K::Or(v) => out.extend(v),
                    _ => out.push(e),
                }
            }
            if out.iter().any(|e| is(e, true)) {
                return BE::lit(Scalar::Bool(true), Ty::Bool);
            }
            out.retain(|e| !is(e, false) && seen.insert(format!("{e:?}")));
            return match out.len() {
                0 => BE::lit(Scalar::Bool(false), Ty::Bool),
                1 => out.remove(0),
                _ => BE::new(K::Or(out), Ty::Bool),
            };
        }
        // NULL in, NULL out, whatever the other side.
        K::Arith(_, a, b) | K::Cmp(_, a, b) | K::Concat(a, b) if null(&a) || null(&b) => K::Lit(Scalar::Null),
        k => k,
    };
    BE { k, ..e }.folded()
}

/// Whether computing `e` cannot fail, whatever is in its columns.
fn safe(e: &BE) -> bool {
    let all = |v: &[BE]| v.iter().all(safe);
    match &e.k {
        K::Col(_) | K::Lit(_) => true,
        K::Cmp(_, a, b) => safe(a) && safe(b),
        K::And(v) | K::Or(v) => all(v),
        K::Not(e) | K::IsNull(e, _) | K::InList(e, _, _) | K::Like(e, _, _) | K::Extract(_, e) => safe(e),
        K::Case(w, o) => w.iter().all(|(a, b)| safe(a) && safe(b)) && o.as_ref().is_none_or(|o| safe(o)),
        K::Func(Func::Coalesce, v) => all(v),
        // To a type that holds every value of the other.
        K::Cast(x) => {
            safe(x) && matches!((x.ty, e.ty), (Ty::Int, Ty::Dec(_) | Ty::Num | Ty::F64) | (Ty::Dec(_), Ty::Num | Ty::F64) | (Ty::Date, Ty::Ts))
        }
        _ => false,
    }
}

/// Whether `e` reads columns, all among `own`.
fn within(e: &BE, own: &dyn Fn(usize) -> bool) -> bool {
    let mut cols = Vec::new();
    e.columns(&mut cols);
    !cols.is_empty() && cols.into_iter().all(own)
}

/// What `e` says of the columns `own` alone.
fn implied(e: &BE, own: &dyn Fn(usize) -> bool) -> Option<BE> {
    match &e.k {
        K::And(v) => and(v.iter().filter_map(|e| implied(e, own)).collect()),
        K::Or(v) => Some(BE::new(K::Or(v.iter().map(|e| implied(e, own)).collect::<Option<_>>()?), Ty::Bool)),
        _ => within(e, own).then(|| e.clone()),
    }
}

// ------------------------------------------------- values, not rows

/// What of a plan's rows its reader goes by.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Set {
    No,
    /// Which rows there are, not how often each.
    Rows,
    /// The same, and it makes a table of them, where one more of a row
    /// costs no more than finding out that there is one already.
    Keys,
}

impl Set {
    fn any(self) -> Set {
        if self == Set::No { Set::No } else { Set::Rows }
    }
}

/// `plan` with the joins that only test made semi joins, where `set` says
/// that how often a row is there does not matter.
fn thin(plan: Plan, set: Set) -> Plan {
    let rec = |p: Box<Plan>, set: Set| Box::new(thin(*p, set));
    match plan {
        Plan::Project { input, exprs } if set != Set::No => match only_tests(&input, &exprs) {
            Some((input, exprs)) => match fused(prune::prune_all(Plan::Project { input: Box::new(input), exprs })) {
                Plan::Project { input, exprs } => Plan::Project { input: rec(input, set), exprs },
                p => thin(p, set),
            },
            None => Plan::Project { input: rec(input, set), exprs },
        },
        Plan::Project { input, exprs } => Plan::Project { input: rec(input, set), exprs },
        Plan::Filter { input, pred } => Plan::Filter { input: rec(input, set), pred },
        Plan::Sort { input, keys } => Plan::Sort { input: rec(input, set.any()), keys },
        Plan::Limit { input, limit, offset } => Plan::Limit { input: rec(input, Set::No), limit, offset },
        Plan::Distinct { input } if set == Set::Keys => thin(*input, set),
        Plan::Distinct { input } => Plan::Distinct { input: rec(input, Set::Rows) },
        Plan::Agg { input, keys, aggs } if set == Set::Keys && aggs.is_empty() && !keys.is_empty() => {
            thin(Plan::Project { input, exprs: keys }, set)
        }
        Plan::Agg { input, keys, aggs } => {
            let once = |a: &AggSpec| a.distinct || matches!(a.f, AggF::Min | AggF::Max | AggF::Pick { .. } | AggF::Approx);
            let set = if aggs.iter().all(once) { Set::Rows } else { Set::No };
            Plan::Agg { input: rec(input, set), keys, aggs }
        }
        Plan::Window { input, parts, order, funcs } => Plan::Window { input: rec(input, Set::No), parts, order, funcs },
        Plan::Union { inputs, all } => Plan::Union { inputs: inputs.into_iter().map(|p| thin(p, set)).collect(), all },
        Plan::Exists { left, right, lkeys, rkeys, tests } => {
            Plan::Exists { left: rec(left, set.any()), right: rec(right, Set::Keys), lkeys, rkeys, tests }
        }
        Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
            let (l, r) = match kind {
                JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware => (set.any(), Set::Keys),
                _ => (set.any(), set.any()),
            };
            Plan::Join { left: rec(left, l), right: rec(right, r), kind, lkeys, rkeys, residual }
        }
        p @ (Plan::Scan { .. } | Plan::One | Plan::Empty(_) | Plan::Shared { .. }) => p,
    }
}

/// `plan` with projections of projections made one, and those that change
/// nothing left out.
pub fn fused(plan: Plan) -> Plan {
    let plan = plan.map(&mut fused);
    let Plan::Project { input, exprs } = plan else { return plan };
    let (input, exprs) = match *input {
        Plan::Project { input: below, exprs: under }
            if under.iter().all(|e| matches!(e.k, K::Col(_) | K::Lit(_)))
                || exprs.iter().enumerate().all(|(n, e)| {
                    // Each value made once, as the type it is made in.
                    let K::Col(i) = e.k else { return false };
                    let again = || exprs[n + 1..].iter().any(|e| matches!(e.k, K::Col(j) if j == i));
                    matches!(under[i].k, K::Col(_)) || (e.db == under[i].db && !again())
                }) =>
        {
            // (A column goes out as the type it is named with here.)
            let at = |e: &BE| match e.k {
                K::Col(i) => BE { db: e.db.clone(), ..under[i].clone() },
                _ => e.with(&|i| under[i].clone()),
            };
            let exprs = exprs.iter().map(at).collect::<Vec<_>>();
            (below, exprs)
        }
        p => (Box::new(p), exprs),
    };
    let same = |(i, (e, (ty, db))): (usize, (&BE, (Ty, crate::core::db_type::DbType)))| {
        matches!(e.k, K::Col(c) if c == i) && e.ty == ty && e.db == db
    };
    let shape = input.shape();
    if shape.len() == exprs.len() && exprs.iter().zip(shape).enumerate().all(same) {
        return *input;
    }
    Plan::Project { input, exprs }
}

/// `exprs` over a join of which they read one side alone: over that side,
/// tested for a match where the join was an inner one.
fn only_tests(input: &Plan, exprs: &[BE]) -> Option<(Plan, Vec<BE>)> {
    let (join, pred) = match input {
        // (Past the projection that leaves out what the join alone read.)
        Plan::Filter { input, pred } => match &**input {
            Plan::Project { input, exprs: cols } if matches!(**input, Plan::Join { .. }) && prune::plain(cols).is_some() => {
                let at = |e: &BE| e.with(&|i| cols[i].clone());
                let over: Vec<BE> = exprs.iter().map(at).collect();
                return only_tests(&Plan::Filter { input: input.clone(), pred: at(pred) }, &over);
            }
            input => (input, Some(pred)),
        },
        p => (p, None),
    };
    let Plan::Join { left, right, kind, lkeys, rkeys, residual } = join else { return None };
    let w = left.shape().len();
    let mut cols = Vec::new();
    exprs.iter().for_each(|e| e.columns(&mut cols));
    let on_left = cols.iter().all(|c| *c < w);
    let on_right = !cols.is_empty() && cols.iter().all(|c| *c >= w);
    if *kind == JoinKind::Left && on_left && pred.is_none_or(|p| within(p, &|i| i < w)) {
        return Some((over((**left).clone(), pred.into_iter().cloned().collect()), exprs.to_vec()));
    }
    if *kind != JoinKind::Inner || lkeys.is_empty() || !(on_left || on_right) {
        return None;
    }
    let test = and(residual.iter().chain(pred).cloned().collect());
    let (left, right, lkeys, rkeys) = (left.clone(), right.clone(), lkeys.clone(), rkeys.clone());
    if on_left {
        let semi = Plan::Join { left, right, kind: JoinKind::Semi, lkeys, rkeys, residual: test };
        return Some((semi, exprs.to_vec()));
    }
    let wr = right.shape().len();
    let residual = test.map(|t| t.remap(&|i| if i < w { i + wr } else { i - w }));
    let semi = Plan::Join { left: right, right: left, kind: JoinKind::Semi, lkeys: rkeys, rkeys: lkeys, residual };
    Some((semi, exprs.iter().map(|e| e.remap(&|i| i - w)).collect()))
}

// -------------------------------------------------------- WITH queries

/// What a plan's readers read of a WITH query.
struct Uses {
    need: Vec<usize>,
    set: bool,
    seen: bool,
}

impl Uses {
    fn of(&mut self, p: &Plan, key: &Key, set: Set, width: usize) {
        let here = |p: &Plan| matches!(p, Plan::Shared { key: k, .. } if k == key);
        match p {
            Plan::Project { input, exprs } if here(input) => {
                let mut cols = Vec::new();
                exprs.iter().for_each(|e| e.columns(&mut cols));
                self.add(cols, set);
            }
            p if here(p) => self.add((0..width).collect(), set),
            // (As [`thin`] has it.)
            Plan::Project { input, .. } | Plan::Filter { input, .. } => self.of(input, key, set, width),
            Plan::Distinct { input } => self.of(input, key, Set::Rows, width),
            Plan::Union { inputs, .. } => inputs.iter().for_each(|p| self.of(p, key, set, width)),
            Plan::Join { left, right, kind: JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware, .. }
            | Plan::Exists { left, right, .. } => {
                self.of(left, key, set, width);
                self.of(right, key, Set::Keys, width);
            }
            Plan::Join { left, right, .. } => {
                self.of(left, key, set, width);
                self.of(right, key, set, width);
            }
            p => p.inputs().into_iter().for_each(|p| self.of(p, key, Set::No, width)),
        }
    }

    fn add(&mut self, cols: Vec<usize>, set: Set) {
        self.need.extend(cols);
        self.need.sort_unstable();
        self.need.dedup();
        self.set &= set != Set::No;
        self.seen = true;
    }
}

/// `p` reading the WITH query `key` as `body`, which has of its columns
/// only `need`.
fn replaced(p: Plan, key: &Key, body: &Arc<Plan>, need: &[usize]) -> Plan {
    match p {
        Plan::Project { input, exprs } if matches!(&*input, Plan::Shared { key: k, .. } if k == key) => {
            let at = |i: usize| need.binary_search(&i).expect("every column read is made");
            let exprs = exprs.iter().map(|e| e.remap(&at)).collect();
            Plan::Project { input: Box::new(Plan::Shared { key: key.clone(), plan: body.clone() }), exprs }
        }
        Plan::Shared { key: k, .. } if k == *key => Plan::Shared { key: k, plan: body.clone() },
        p => p.map(&mut |p| replaced(p, key, body, need)),
    }
}

/// `p` with every WITH query in its final form.
fn placed(p: Plan, done: &HashMap<Key, Arc<Plan>>) -> Plan {
    match p {
        Plan::Shared { key, plan } => {
            let plan = done.get(&key).cloned().unwrap_or(plan);
            // (The same groups made once: what they read is put in place too.)
            let plan = if key.starts_with(SAME) { Arc::new(placed((*plan).clone(), done)) } else { plan };
            Plan::Shared { key, plan }
        }
        p => p.map(&mut |p| placed(p, done)),
    }
}

// --------------------------------------------------- the same groups

const SAME: char = '\u{2}';

fn named(print: &str) -> String {
    format!("{SAME}{print}")
}

/// Counts every GROUP BY and DISTINCT in `p` by what it says.
fn groups(p: &Plan, made: &mut HashMap<String, usize>) {
    if matches!(p, Plan::Agg { .. } | Plan::Distinct { .. }) {
        let n = made.entry(print(p)).or_insert(0);
        *n += 1;
        // (What it reads is then read once.)
        if *n > 1 {
            return;
        }
    }
    p.inputs().into_iter().for_each(|p| groups(p, made));
}

/// `p` with each of the groups `made` a shared result.
fn once(p: Plan, made: &HashMap<String, usize>) -> Plan {
    if made.is_empty() {
        return p;
    }
    if matches!(p, Plan::Agg { .. } | Plan::Distinct { .. }) {
        let said = print(&p);
        if made.contains_key(&said) {
            let plan = Arc::new(p.map(&mut |p| once(p, made)));
            return Plan::Shared { key: named(&said).into(), plan };
        }
    }
    p.map(&mut |p| once(p, made))
}

/// All a plan says, as text.
fn print(p: &Plan) -> String {
    let mut out = String::new();
    write(p, &mut out);
    out
}

fn write(p: &Plan, out: &mut String) {
    let _ = match p {
        Plan::Scan { table, cols, filter } => write!(out, "scan {} {cols:?} {filter:?}", table.name),
        Plan::Filter { pred, .. } => write!(out, "filter {pred:?}"),
        Plan::Project { exprs, .. } => write!(out, "project {exprs:?}"),
        Plan::Join { kind, lkeys, rkeys, residual, .. } => write!(out, "join {kind:?} {lkeys:?} {rkeys:?} {residual:?}"),
        Plan::Exists { lkeys, rkeys, tests, .. } => write!(out, "exists {lkeys:?} {rkeys:?} {tests:?}"),
        Plan::Agg { keys, aggs, .. } => write!(out, "agg {keys:?} {aggs:?}"),
        Plan::Sort { keys, .. } => write!(out, "sort {keys:?}"),
        Plan::Limit { limit, offset, .. } => write!(out, "limit {limit:?} {offset}"),
        Plan::Distinct { .. } => write!(out, "distinct"),
        Plan::Window { parts, order, funcs, .. } => write!(out, "window {parts:?} {order:?} {funcs:?}"),
        Plan::One => write!(out, "one"),
        Plan::Empty(shape) => write!(out, "empty {shape:?}"),
        Plan::Union { all, .. } => write!(out, "union {all}"),
        Plan::Shared { key, .. } => write!(out, "shared {key:?}"),
    };
    out.push('(');
    if !matches!(p, Plan::Shared { .. }) {
        for p in p.inputs() {
            write(p, out);
            out.push(',');
        }
    }
    out.push(')');
}
