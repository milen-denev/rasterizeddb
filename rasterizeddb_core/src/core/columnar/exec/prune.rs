//! Columns read by nobody, taken out of a plan.
//!
//! A scan reads what the statement names anywhere, and a join hands on all
//! its inputs have: keys that only joined, columns that only filtered.
//! [`prune`] walks the plan from the top with the columns wanted of each
//! node. What a scan or a join makes for itself alone stays inside it: the
//! node is put under a [`Plan::Project`] of plain columns, and the executor
//! makes only those ([`super::run`]'s `Emit`).

use super::expr::{BE, K};
use super::plan::{AggSpec, JoinKind, Plan, SortKey, WinSpec};

/// `plan` with every output column kept, and nothing under it that does not
/// reach one.
pub fn prune_all(plan: Plan) -> Plan {
    let all: Vec<usize> = (0..plan.shape().len()).collect();
    prune(plan, &all)
}

/// `plan` giving only the columns `keys` read, and the keys over those.
pub fn only(plan: &Plan, keys: &[BE]) -> (Plan, Vec<BE>) {
    let have = reads(keys, &[]);
    (prune(plan.clone(), &have), keys.iter().map(|k| moved(k, &have)).collect())
}

/// The columns `es` read and those of `more`, each once, in order.
fn reads<'a>(es: impl IntoIterator<Item = &'a BE>, more: &[usize]) -> Vec<usize> {
    let mut out = more.to_vec();
    es.into_iter().for_each(|e| e.columns(&mut out));
    out.sort_unstable();
    out.dedup();
    out
}

/// `e` over the columns `kept` of what it was written over.
fn moved(e: &BE, kept: &[usize]) -> BE {
    e.remap(&|i| kept.binary_search(&i).expect("every column read was kept"))
}

/// `plan`, whose output is the columns `have` of another, giving `need` of
/// those.
fn pick(plan: Plan, have: &[usize], need: &[usize]) -> Plan {
    if have == need {
        return plan;
    }
    let at = |i: &usize| have.binary_search(i).expect("a column needed was kept");
    if let Plan::Project { input, exprs } = plan {
        return Plan::Project { input, exprs: need.iter().map(|i| exprs[at(i)].clone()).collect() };
    }
    let shape = plan.shape();
    let exprs = need
        .iter()
        .map(|i| {
            let (ty, db) = &shape[at(i)];
            BE::col(at(i), *ty, db.clone())
        })
        .collect();
    Plan::Project { input: Box::new(plan), exprs }
}

/// `plan` giving its output columns `need` (ascending), in that order.
pub fn prune(plan: Plan, need: &[usize]) -> Plan {
    match plan {
        Plan::Scan { table, cols, filter } => {
            let have = reads(&filter, need);
            let cols = have.iter().map(|i| cols[*i]).collect();
            let filter = filter.map(|f| moved(&f, &have));
            pick(Plan::Scan { table, cols, filter }, &have, need)
        }
        Plan::Filter { input, pred } => {
            let have = reads([&pred], need);
            let pred = moved(&pred, &have);
            pick(Plan::Filter { input: Box::new(prune(*input, &have)), pred }, &have, need)
        }
        Plan::Project { input, exprs } => {
            let exprs: Vec<BE> = need.iter().map(|i| exprs[*i].clone()).collect();
            let have = reads(&exprs, &[]);
            let exprs = exprs.iter().map(|e| moved(e, &have)).collect();
            Plan::Project { input: Box::new(prune(*input, &have)), exprs }
        }
        Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
            let width = left.shape().len();
            let mut both = need.to_vec();
            if let Some(r) = &residual {
                r.columns(&mut both);
            }
            let (l, r): (Vec<usize>, Vec<usize>) = both.into_iter().partition(|i| *i < width);
            let r: Vec<usize> = r.into_iter().map(|i| i - width).collect();
            let (lhave, rhave) = (reads(&lkeys, &l), reads(&rkeys, &r));
            let lkeys = lkeys.iter().map(|k| moved(k, &lhave)).collect();
            let rkeys = rkeys.iter().map(|k| moved(k, &rhave)).collect();
            let mut have = lhave.clone();
            have.extend(rhave.iter().map(|i| i + width));
            let residual = residual.map(|r| moved(&r, &have));
            if !matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Cross | JoinKind::Full) {
                have.truncate(lhave.len());
            }
            let (left, right) = (Box::new(prune(*left, &lhave)), Box::new(prune(*right, &rhave)));
            pick(Plan::Join { left, right, kind, lkeys, rkeys, residual }, &have, need)
        }
        Plan::Exists { left, right, lkeys, rkeys, tests } => {
            let width = left.shape().len();
            let mut both = need.to_vec();
            tests.iter().filter_map(|(_, t)| t.as_ref()).for_each(|t| t.columns(&mut both));
            let (l, r): (Vec<usize>, Vec<usize>) = both.into_iter().partition(|i| *i < width);
            let r: Vec<usize> = r.into_iter().map(|i| i - width).collect();
            let (lhave, rhave) = (reads(&lkeys, &l), reads(&rkeys, &r));
            let mut have = lhave.clone();
            have.extend(rhave.iter().map(|i| i + width));
            let node = Plan::Exists {
                lkeys: lkeys.iter().map(|k| moved(k, &lhave)).collect(),
                rkeys: rkeys.iter().map(|k| moved(k, &rhave)).collect(),
                tests: tests.into_iter().map(|(has, t)| (has, t.map(|t| moved(&t, &have)))).collect(),
                left: Box::new(prune(*left, &lhave)),
                right: Box::new(prune(*right, &rhave)),
            };
            pick(node, &lhave, need)
        }
        // Every key stays: the groups are by all of them.
        Plan::Agg { input, keys, aggs } => {
            let mut have: Vec<usize> = (0..keys.len()).collect();
            have.extend(need.iter().filter(|i| **i >= keys.len()));
            let aggs: Vec<AggSpec> = have[keys.len()..].iter().map(|i| aggs[*i - keys.len()].clone()).collect();
            let below = reads(keys.iter().chain(aggs.iter().filter_map(|a| a.arg.as_ref())), &[]);
            let keys = keys.iter().map(|k| moved(k, &below)).collect();
            let aggs = aggs.into_iter().map(|a| AggSpec { arg: a.arg.as_ref().map(|e| moved(e, &below)), ..a }).collect();
            pick(Plan::Agg { input: Box::new(prune(*input, &below)), keys, aggs }, &have, need)
        }
        Plan::Sort { input, keys } => {
            let have = reads(keys.iter().map(|k| &k.e), need);
            let keys = keys.into_iter().map(|k| SortKey { e: moved(&k.e, &have), ..k }).collect();
            pick(Plan::Sort { input: Box::new(prune(*input, &have)), keys }, &have, need)
        }
        Plan::Limit { input, limit, offset } => {
            // (Kept on the sort itself, which a limit looks for.)
            match *input {
                Plan::Sort { input, keys } => {
                    let have = reads(keys.iter().map(|k| &k.e), need);
                    let keys = keys.into_iter().map(|k| SortKey { e: moved(&k.e, &have), ..k }).collect();
                    let sort = Plan::Sort { input: Box::new(prune(*input, &have)), keys };
                    pick(Plan::Limit { input: Box::new(sort), limit, offset }, &have, need)
                }
                other => Plan::Limit { input: Box::new(prune(other, need)), limit, offset },
            }
        }
        Plan::Distinct { input } => {
            let all: Vec<usize> = (0..input.shape().len()).collect();
            pick(Plan::Distinct { input: Box::new(prune(*input, &all)) }, &all, need)
        }
        // Windows nobody reads are not made.
        Plan::Window { input, parts, order, funcs } => {
            let width = input.shape().len();
            let (below, own): (Vec<usize>, Vec<usize>) = need.iter().partition(|i| **i < width);
            if own.is_empty() {
                return prune(*input, need);
            }
            let funcs: Vec<_> = own.iter().map(|i| funcs[*i - width].clone()).collect();
            let read = parts.iter().chain(order.iter().map(|k| &k.e)).chain(funcs.iter().filter_map(|f| f.arg.as_ref()));
            let have = reads(read, &below);
            let node = Plan::Window {
                parts: parts.iter().map(|e| moved(e, &have)).collect(),
                order: order.into_iter().map(|k| SortKey { e: moved(&k.e, &have), ..k }).collect(),
                funcs: funcs.into_iter().map(|f| WinSpec { arg: f.arg.as_ref().map(|e| moved(e, &have)), ..f }).collect(),
                input: Box::new(prune(*input, &have)),
            };
            let mut out = have.clone();
            out.extend(own);
            pick(node, &out, need)
        }
        Plan::Union { inputs, all } => Plan::Union { inputs: inputs.into_iter().map(|p| prune(p, need)).collect(), all },
        // Read in more than one place, by each its own columns.
        p @ Plan::Shared { .. } => {
            let all: Vec<usize> = (0..p.shape().len()).collect();
            pick(p, &all, need)
        }
        Plan::One => Plan::One,
        Plan::Empty(shape) => Plan::Empty(need.iter().map(|i| shape[*i].clone()).collect()),
    }
}

/// The plain columns a projection passes on, with the type each goes out
/// as; `None` when it computes anything.
pub fn plain(exprs: &[BE]) -> Option<Vec<(usize, crate::core::db_type::DbType)>> {
    exprs.iter().map(|e| if let K::Col(i) = e.k { Some((i, e.db.clone())) } else { None }).collect()
}
