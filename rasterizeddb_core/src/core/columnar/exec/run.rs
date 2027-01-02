//! Runs a plan. Called on a blocking thread: the work is spread over
//! scoped OS threads (plan §3.4: not tokio tasks), and the segment reads are
//! the only waits, made through the runtime handle.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use hashbrown::HashMap;

use super::held::More;
use super::expr::{BE, K, ends_cmp, eval, eval_col};
use super::keys::{Groups, IntTable, NONE, Pairs, RowTable, any_null, eval_cols, hash_rows, keep};
use super::plan::{AggF, AggSpec, JoinKind, Plan, TableMeta};
use super::prune::plain;
use super::room;
use super::sort;
use super::spill;
use super::value::*;
use crate::simds::cpu::kernels;
use rasterizeddb_asm::table::KeyTable;
use rasterizeddb_asm::{floats, group, pack, probe, vec64};
use crate::core::columnar::chunk;
use crate::core::storage_providers::traits::StorageIO;

type Map<K, V> = HashMap<K, V, ahash::RandomState>;

fn new_map<K, V>() -> Map<K, V> {
    HashMap::with_hasher(ahash::RandomState::new())
}

/// Worker threads for one query: `RDB_COLUMNAR_THREADS`, else every core.
pub fn threads() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("RDB_COLUMNAR_THREADS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n: &usize| *n > 0)
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get()))
    })
}

/// `f` over every item, on up to [`threads`] threads, results in order.
pub fn par_map<T: Send, R: Send>(items: Vec<T>, f: impl Fn(T) -> R + Sync) -> Vec<R> {
    par_on(threads(), items, f)
}

/// [`par_map`] on at most `most` threads.
fn par_on<T: Send, R: Send>(most: usize, items: Vec<T>, f: impl Fn(T) -> R + Sync) -> Vec<R> {
    let n = most.min(threads()).min(items.len());
    if n <= 1 {
        return items.into_iter().map(f).collect();
    }
    let slots: Vec<Mutex<Option<T>>> = items.into_iter().map(|t| Mutex::new(Some(t))).collect();
    let out: Vec<Mutex<Option<R>>> = (0..slots.len()).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    super::pool::share(n - 1, &|| loop {
        let i = next.fetch_add(1, Ordering::Relaxed);
        if i >= slots.len() {
            break;
        }
        let t = slots[i].lock().unwrap().take().unwrap();
        let r = f(t);
        *out[i].lock().unwrap() = Some(r);
    });
    out.into_iter().map(|m| m.into_inner().unwrap().unwrap()).collect()
}

/// [`par_map`] of what may fail. No item is begun once the statement is to
/// stop, or another one failed.
pub(super) fn try_par<T: Send, R: Send>(items: Vec<T>, f: impl Fn(T) -> Result<R, String> + Sync) -> Result<Vec<R>, String> {
    try_par_on(threads(), items, f)
}

/// [`try_par`] on at most `most` threads.
fn try_par_on<T: Send, R: Send>(most: usize, items: Vec<T>, f: impl Fn(T) -> Result<R, String> + Sync) -> Result<Vec<R>, String> {
    let failed = AtomicBool::new(false);
    let out = par_on(most, items, |t| {
        if failed.load(Ordering::Relaxed) {
            return Err(None);
        }
        room::check().and_then(|()| f(t)).map_err(|e| {
            failed.store(true, Ordering::Relaxed);
            Some(e)
        })
    });
    let mut all = Vec::with_capacity(out.len());
    let mut why = None;
    for r in out {
        match r {
            Ok(r) => all.push(r),
            // The first by order, of those that failed.
            Err(e) => why = why.or(e),
        }
    }
    if failed.into_inner() { Err(why.unwrap_or_else(|| "a worker failed".into())) } else { Ok(all) }
}

pub struct Ctx {
    pub handle: tokio::runtime::Handle,
    /// [`Plan::Shared`] results already computed in this statement.
    pub shared: Mutex<Map<Arc<str>, Arc<Vec<Batch>>>>,
}

impl Ctx {
    pub fn new(handle: tokio::runtime::Handle) -> Ctx {
        Ctx { handle, shared: Mutex::new(new_map()) }
    }
}

/// Whether every plan node logs its rows and time (`RDB_COLUMNAR_TRACE=1`).
pub(super) fn tracing() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_COLUMNAR_TRACE").is_ok_and(|v| v == "1"))
}

pub fn run(plan: &Plan, ctx: &Ctx) -> Result<Vec<Batch>, String> {
    let held = room::Frame::begin();
    let out = traced(plan, ctx)?;
    held.end(&out)?;
    Ok(out)
}

/// `b`, or what `exprs` make of it, to `sink`.
fn shown(b: Batch, exprs: Option<&[BE]>, wide: bool, sink: &mut Sink<'_>) -> Result<(), String> {
    match exprs {
        Some(exprs) => in_halves(b, wide, &|b| computed(b, exprs), &mut |b, x| sink(projected(b, exprs, x)?)),
        None => sink(b),
    }
}

/// The rows of a statement's whole plan, in their order, to `out`: written
/// out as they are made where the plan gives them so, and not held.
pub fn run_out(plan: &Plan, ctx: &Ctx, out: &super::answer::Writer) -> Result<(), String> {
    let held = room::Frame::begin();
    if tracing() || RAW.load(Ordering::Relaxed) {
        out.all(run(plan, ctx)?)?;
        return held.end(&[]);
    }
    let (below, exprs) = match plan {
        Plan::Project { input, exprs } => (&**input, Some(exprs.as_slice())),
        p => (p, None),
    };
    if let Plan::Sort { input, keys } = below {
        let wide = exprs.is_some_and(|e| e.iter().any(BE::widens));
        match to_sort(input, keys, ctx)? {
            ToSort::Held(batches) => {
                let all = in_one(batches, &input.shape())?;
                let sorted = sort::sort(&all, keys)?;
                drop(all);
                if wide {
                    let mut lot = out.lot(0);
                    shown(sorted, exprs, wide, &mut |b| lot.put(b))?;
                    lot.done()?;
                } else {
                    shown(sorted, exprs, wide, &mut |b| out.all(vec![b]))?;
                }
            }
            ToSort::Runs(runs) => {
                let mut lot = out.lot(0);
                runs.finish(&mut |b| shown(b, exprs, wide, &mut |b| lot.put(b)))?;
                lot.done()?;
            }
        }
    } else if streams(plan) {
        let s = stream(plan, ctx, Vec::new())?;
        try_par((0..s.pieces).collect(), |i| {
            let mut lot = out.lot(i);
            (s.make)(i, &mut |b| lot.put(b))?;
            lot.done()
        })?;
        if let Some(tail) = &s.tail {
            let mut lot = out.lot(s.pieces);
            tail(&mut |b| lot.put(b))?;
            lot.done()?;
        }
    } else {
        out.all(run(plan, ctx)?)?;
    }
    held.end(&[])
}

fn traced(plan: &Plan, ctx: &Ctx) -> Result<Vec<Batch>, String> {
    if !tracing() {
        return run_node(plan, ctx);
    }
    thread_local!(static DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
    let depth = DEPTH.with(|d| {
        d.set(d.get() + 1);
        d.get()
    });
    let started = std::time::Instant::now();
    let out = run_node(plan, ctx);
    DEPTH.with(|d| d.set(d.get() - 1));
    let out = out?;
    let rows: usize = out.iter().map(|b| b.rows).sum();
    let what = match plan {
        Plan::Scan { table, cols, filter } => {
            format!("Scan {} ({} cols{})", table.name, cols.len(), if filter.is_some() { ", filtered" } else { "" })
        }
        Plan::Join { kind, lkeys, residual, .. } => {
            format!("Join {kind:?} ({} keys{})", lkeys.len(), if residual.is_some() { ", residual" } else { "" })
        }
        Plan::Filter { .. } => "Filter".into(),
        Plan::Project { .. } => "Project".into(),
        Plan::Agg { keys, .. } => format!("Agg ({} keys)", keys.len()),
        Plan::Sort { .. } => "Sort".into(),
        Plan::Limit { .. } => "Limit".into(),
        Plan::Distinct { .. } => "Distinct".into(),
        Plan::One => "One".into(),
        Plan::Empty(_) => "Empty".into(),
        Plan::Shared { .. } => "Shared".into(),
        Plan::Union { .. } => "Union".into(),
        Plan::Window { funcs, .. } => format!("Window ({} functions)", funcs.len()),
        Plan::Exists { tests, .. } => format!("Exists ({} tests)", tests.len()),
    };
    log::warn!(
        "columnar trace: {}{what}: {rows} rows in {:.1} ms",
        "  ".repeat(depth - 1),
        started.elapsed().as_secs_f64() * 1000.0
    );
    Ok(out)
}

/// Whether `plan` comes in pieces and has a join in it, which may make many
/// more rows than are left of them: what is above it takes them as they come.
fn joins(plan: &Plan) -> bool {
    fn has(plan: &Plan) -> bool {
        match plan {
            Plan::Join { .. } => true,
            Plan::Filter { input, .. } | Plan::Project { input, .. } => has(input),
            _ => false,
        }
    }
    has(plan) && !RAW.load(Ordering::Relaxed) && streams(plan)
}

fn run_node(plan: &Plan, ctx: &Ctx) -> Result<Vec<Batch>, String> {
    match plan {
        Plan::One => Ok(vec![Batch::new(Vec::new(), 1)]),
        Plan::Empty(_) => Ok(Vec::new()),
        Plan::Shared { key, plan } => Ok(shared(key, plan, ctx)?.to_vec()),
        // A scan, and a join probed by one, piece by piece: what the join
        // does not keep is never gathered, and its keys are asked for by
        // the scan itself.
        Plan::Scan { .. } => collect(&stream(plan, ctx, Vec::new())?, &plan.shape()),
        Plan::Join { .. } if !RAW.load(Ordering::Relaxed) && streams(plan) => collect(&stream(plan, ctx, Vec::new())?, &plan.shape()),
        Plan::Filter { input, pred } => {
            // Of a shared result only what is kept is copied.
            if let Plan::Shared { key, plan } = &**input {
                return try_par(shared(key, plan, ctx)?.iter().collect(), |b| filter_batch(b, pred));
            }
            if let Plan::Agg { input, keys, aggs } = &**input {
                return group_by(input, keys, Folds { specs: aggs, having: Some(pred) }, ctx);
            }
            if joins(input) {
                return collect(&stream(plan, ctx, Vec::new())?, &plan.shape());
            }
            let batches = run(input, ctx)?;
            let wide = pred.widens();
            let kept = try_par(batches, |b| all_halves(b, wide, &|b| passes(b, pred), &|b, pass| Ok(b.filter(&pass))))?;
            Ok(kept.into_iter().flatten().collect())
        }
        Plan::Project { input, exprs } => {
            if let Plan::Shared { key, plan } = &**input {
                let made = |b: &Batch| {
                    let cols = exprs.iter().map(|e| {
                        let c = eval_col(e, b)?;
                        Ok(Col { db: e.db.clone(), ..c.into_owned() })
                    });
                    let out = Batch::new(cols.collect::<Result<_, String>>()?, b.rows);
                    room::grown(out.bytes())?;
                    Ok(out)
                };
                return try_par(shared(key, plan, ctx)?.iter().collect(), made);
            }
            if joins(input) {
                return collect(&stream(plan, ctx, Vec::new())?, &plan.shape());
            }
            let batches = run(input, ctx)?;
            project_all(batches, exprs)
        }
        Plan::Union { inputs, .. } => {
            let mut out = Vec::new();
            for p in inputs {
                out.extend(run(p, ctx)?);
                room::grown(0)?;
            }
            Ok(out)
        }
        // ORDER BY … LIMIT n: only the first offset + n rows are put in order.
        Plan::Limit { input, limit: Some(limit), offset } if matches!(&**input, Plan::Sort { .. }) => {
            let Plan::Sort { input: sorted, keys } = &**input else { unreachable!() };
            if let Some(out) = top_then_payload(sorted, keys, *limit as usize, *offset as usize, ctx)? {
                return Ok(out);
            }
            let (limit, offset) = (*limit as usize, *offset as usize);
            if limit == 0 {
                return Ok(Vec::new());
            }
            let top = offset.saturating_add(limit);
            let shape = sorted.shape();
            if top <= TOP_ROWS && !RAW.load(Ordering::Relaxed) {
                let s = if streams(sorted) { stream(sorted, ctx, Vec::new())? } else { pieces_of(run(sorted, ctx)?) };
                return Ok(cut(best_rows(&s, keys, shape.len(), top)?, offset, limit));
            }
            let first = match to_sort(sorted, keys, ctx)? {
                ToSort::Held(batches) => {
                    let all = in_one(batches, &shape)?;
                    let idx = sort::order(&all, keys, Some(top))?;
                    room::grown(0)?;
                    vec![all.gather(&idx)]
                }
                ToSort::Runs(runs) => {
                    let (mut out, mut rows) = (Vec::new(), 0);
                    let done = runs.finish(&mut |b| {
                        rows += b.rows;
                        room::grown(b.bytes())?;
                        out.push(b);
                        if rows >= top { Err(ENOUGH.into()) } else { Ok(()) }
                    });
                    match done {
                        Err(e) if e != ENOUGH => return Err(e),
                        _ => out,
                    }
                }
            };
            Ok(cut(first, offset, limit))
        }
        Plan::Limit { input, limit, offset } => {
            // Long texts are made of the rows that are kept only.
            let (input, exprs) = match &**input {
                Plan::Project { input, exprs } if exprs.iter().any(BE::holds_made_text) => (&**input, Some(exprs)),
                other => (other, None),
            };
            let batches = match limit {
                Some(n) if !RAW.load(Ordering::Relaxed) && streams(input) => {
                    let most = (*n as usize).saturating_add(*offset as usize);
                    first_rows(&stream(input, ctx, Vec::new())?, &input.shape(), most)?
                }
                _ => run(input, ctx)?,
            };
            let kept = cut(batches, *offset as usize, limit.map_or(usize::MAX, |l| l as usize));
            match exprs {
                Some(exprs) => project_all(kept, exprs),
                None => Ok(kept),
            }
        }
        Plan::Sort { input, keys } => match to_sort(input, keys, ctx)? {
            ToSort::Held(batches) => {
                let all = in_one(batches, &input.shape())?;
                Ok(vec![sort::sort(&all, keys)?])
            }
            ToSort::Runs(runs) => {
                let mut out = Vec::new();
                runs.finish(&mut |b| {
                    room::grown(b.bytes())?;
                    out.push(b);
                    Ok(())
                })?;
                Ok(out)
            }
        },
        // Over more rows than there is room for, the rows written to a file
        // in parts by their partitions' keys (as a join's side is), and the
        // functions run over a part at a time, as many at once as there is
        // room for. A partition is never split between parts.
        Plan::Window { input, parts, order, funcs } if !parts.is_empty() => match build_side(input, ctx, Vec::new(), parts, 48)? {
            Side::Whole(batches) => {
                let all = in_one(batches, &input.shape())?;
                Ok(vec![super::window::window(&all, parts, order, funcs)?])
            }
            Side::Parts(w) => {
                let most = (0..w.file.len()).map(|p| w.file.size(p)).map(|(rows, bytes)| rows * 24 + bytes * 4).max().unwrap_or(0);
                let at_once = (room::left() as usize / (most + (1 << 20))).clamp(1, threads());
                log::debug!("columnar: a window over {} rows in {} parts, {at_once} at once", w.rows, w.file.len());
                let made = try_par_on(at_once, (0..w.file.len()).collect(), |part| {
                    let rows = w.file.whole(part)?;
                    if rows.rows == 0 {
                        return Ok(None);
                    }
                    let held = room::holding(rows.bytes());
                    let out = super::window::window(&rows, parts, order, funcs)?;
                    drop((rows, held));
                    room::grown(out.bytes())?;
                    Ok(Some(out))
                })?;
                Ok(made.into_iter().flatten().collect())
            }
        },
        Plan::Window { .. } if !RAW.load(Ordering::Relaxed) && streams(plan) => {
            collect(&stream(plan, ctx, Vec::new())?, &plan.shape())
        }
        Plan::Window { input, parts, order, funcs } => {
            let shape = input.shape();
            let all = in_one(run(input, ctx)?, &shape)?;
            Ok(vec![super::window::window(&all, parts, order, funcs)?])
        }
        // Grouped by every column, with nothing to add up.
        Plan::Distinct { input } => {
            let keys: Vec<BE> = input.shape().into_iter().enumerate().map(|(i, (ty, db))| BE::col(i, ty, db)).collect();
            if keys.is_empty() {
                let rows: usize = run(input, ctx)?.iter().map(|b| b.rows).sum();
                return Ok(vec![Batch::new(Vec::new(), rows.min(1))]);
            }
            group_by(input, &keys, Folds::all(&[]), ctx)
        }
        Plan::Agg { input, keys, aggs } => group_by(input, keys, Folds::all(aggs), ctx),
        Plan::Exists { left, right, lkeys, rkeys, tests } => {
            let left = Batch::concat(run(left, ctx)?, &left.shape());
            exists(left, right, lkeys, rkeys, tests, ctx)
        }
        Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
            let (kind, residual) = (*kind, residual.as_ref());
            let lshape = left.shape();
            let rshape = right.shape();
            let lb = run(left, ctx)?;
            let left_rows: usize = lb.iter().map(|b| b.rows).sum();
            if left_rows == 0 && kind != JoinKind::Full {
                return Ok(Vec::new());
            }
            let fuse = !RAW.load(Ordering::Relaxed);
            // The right side groups by the join key (a decorrelated
            // subquery): only the groups the left side's keys reach are
            // computed, its input filtered to them first.
            if let Some(k) = keyed_agg(right, rkeys)
                && matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Semi)
                && (left_rows <= 1 << 18 || fuse && left_rows <= 1 << 24 && streams(k.input) && left_rows.saturating_mul(16) <= stream_rows(k.input))
            {
                let rb = reached_groups(&k, &lb, lkeys, ctx)?;
                return join(lb, rb, &lshape, &rshape, kind, lkeys, rkeys, residual);
            }
            // The smaller side on the left: the table is made over it, and
            // the right side's pieces are matched with it as they are made.
            // (An inner or a left join so is a stream itself.)
            if matches!(kind, JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware)
                && fuse
                && streams(right)
                && left_rows < stream_rows(right)
            {
                let table = LeftTable::new(Batch::concat(lb, &lshape), lkeys, kind)?;
                // (A NULL among the right keys decides NOT IN: not left out.)
                let tests = if kind == JoinKind::AntiNullAware { Vec::new() } else { key_tests(&table.table, &table.left, lkeys, rkeys) };
                let s = stream(right, ctx, tests)?;
                try_par((0..s.pieces).collect(), |i| (s.make)(i, &mut |b| table.take(b, rkeys, residual, &[], &mut |_| Ok(()))))?;
                if let Some(tail) = &s.tail {
                    tail(&mut |b| table.take(b, rkeys, residual, &[], &mut |_| Ok(())))?;
                }
                return Ok(vec![table.kept(&everything(&lshape, &[]))]);
            }
            let rb = run(right, ctx)?;
            join(lb, rb, &lshape, &rshape, kind, lkeys, rkeys, residual)
        }
    }
}

/// The rows of a [`Plan::Shared`], made when first asked for.
fn shared(key: &Arc<str>, plan: &Plan, ctx: &Ctx) -> Result<Arc<Vec<Batch>>, String> {
    if let Some(b) = ctx.shared.lock().unwrap().get(key) {
        return Ok(b.clone());
    }
    let out = Arc::new(run(plan, ctx)?);
    room::keep(&out);
    ctx.shared.lock().unwrap().insert(key.clone(), out.clone());
    Ok(out)
}

/// [`Plan::Exists`]: the right side read once, every test marking the left
/// rows it finds a match for.
fn exists(
    left: Batch,
    right: &Plan,
    lkeys: &[BE],
    rkeys: &[BE],
    tests: &[(bool, Option<BE>)],
    ctx: &Ctx,
) -> Result<Vec<Batch>, String> {
    if left.rows == 0 {
        return Ok(Vec::new());
    }
    let table = RowTable::new(&left, lkeys)?;
    let _held = room::hold(table.bytes() + left.rows * tests.len())?;
    let matched: Vec<Vec<AtomicBool>> =
        tests.iter().map(|_| (0..left.rows).map(|_| AtomicBool::new(false)).collect()).collect();
    // Where only whether there is a match counts, a key's rows are matched
    // all at once: the first tells of the others.
    let plain = tests.iter().all(|(_, test)| test.is_none());
    let at_once = plain && table.exact(&left);
    let known = |l: u32| at_once && matched.iter().all(|m| m[l as usize].load(Ordering::Relaxed));
    let left = if plain { left } else { left.shared() };
    let lot = tests.iter().map(|(_, test)| lot_of(&[], test.as_ref())).min().unwrap_or(super::keys::PAIRS);
    let take = |b: Batch| -> Result<(), String> {
        let from = Repeated::new(&b);
        table.each_pairs(&left, &b, rkeys, lot, &known, &mut |probe, build, done| {
            let b = from.rows(done < b.rows);
            for ((_, test), matched) in tests.iter().zip(&matched) {
                let (mut li, mut ri) = (build.clone(), probe.clone());
                // What has a match needs no second one.
                let open: Vec<bool> = li.iter().map(|l| !matched[*l as usize].load(Ordering::Relaxed)).collect();
                keep(&open, &mut li, &mut ri);
                if let Some(test) = test
                    && !li.is_empty()
                {
                    keep(&meets(test, &left, &li, b, &ri)?, &mut li, &mut ri);
                }
                li.iter().for_each(|l| matched[*l as usize].store(true, Ordering::Relaxed));
            }
            Ok(())
        })?;
        Ok(())
    };
    if !RAW.load(Ordering::Relaxed) && streams(right) {
        let s = stream(right, ctx, key_tests(&table, &left, lkeys, rkeys))?;
        try_par((0..s.pieces).collect(), |i| (s.make)(i, &mut |b| take(b)))?;
        if let Some(tail) = &s.tail {
            tail(&mut |b| take(b))?;
        }
    } else {
        try_par(run(right, ctx)?, take)?;
    }
    let held = |i: &u32| tests.iter().zip(&matched).all(|((has, _), m)| m[*i as usize].load(Ordering::Relaxed) == *has);
    let kept: Vec<u32> = (0..left.rows as u32).filter(held).collect();
    Ok(vec![left.gather(&kept)])
}

/// GROUP BY over a plan's rows. One that comes in pieces (a scan, filtered,
/// projected, joined) is folded by the worker that makes each piece, while
/// it is in cache, and nothing of it is kept whole.
fn group_by(input: &Plan, keys: &[BE], aggs: Folds<'_>, ctx: &Ctx) -> Result<Vec<Batch>, String> {
    if !RAW.load(Ordering::Relaxed) && streams(input) {
        // The join below, past a projection of plain columns, and the keys
        // and arguments as that has them.
        let (below, keys_at, aggs_at) = past_plain(input, keys, &aggs);
        if let Plan::Join { left, right, kind: JoinKind::Inner, lkeys, rkeys, residual: None } = below
            && keyed_agg(right, rkeys).is_none()
            && probes_left(left, right, JoinKind::Inner)
            && let (lshape, rshape) = (left.shape(), right.shape())
            && !room::over((likely_rows(right) * rshape.len() as f64 * 32.0) as u64)
            && let Some(out) = payload_later(lshape.len(), lkeys, rkeys, &keys_at, &aggs_at)
        {
            let built = Built::new(Batch::concat(run(right, ctx)?, &rshape), rkeys)?;
            let tests = key_tests(&built.table, &built.right, rkeys, lkeys);
            let s = stream(left, ctx, tests)?;
            if !built.table.unique {
                let emit = everything(&lshape, &rshape);
                let s = s.into_each(|b, sink| built.probe(b, JoinKind::Inner, lkeys, None, &emit, sink));
                return aggregate_stream(&s, emit.len(), &keys_at, Folds { specs: &aggs_at, having: aggs.having });
            }
            let grouped = aggregate_stream(&s, lshape.len(), lkeys, Folds::all(&aggs_at))?;
            let at: Vec<BE> = lkeys.iter().enumerate().map(|(i, k)| BE::col(i, k.ty, k.db.clone())).collect();
            return try_par(grouped, |b| aggs.kept(built.probe_whole(b, JoinKind::Inner, &at, &out)?));
        }
        let s = stream(input, ctx, Vec::new())?;
        return aggregate_stream(&s, input.shape().len(), keys, aggs);
    }
    aggregate(run(input, ctx)?, keys, aggs)
}

/// `input` without a projection of plain columns on it, and the group's
/// keys and aggregates as what is below has them.
fn past_plain<'a>(input: &'a Plan, keys: &[BE], aggs: &[AggSpec]) -> (&'a Plan, Vec<BE>, Vec<AggSpec>) {
    match input {
        Plan::Project { input, exprs } if plain(exprs).is_some() => {
            let at = |e: &BE| e.remap(&|i| if let K::Col(j) = exprs[i].k { j } else { i });
            let aggs = aggs.iter().map(|a| a.over(at)).collect();
            (input, keys.iter().map(at).collect(), aggs)
        }
        p => (p, keys.to_vec(), aggs.to_vec()),
    }
}

/// ORDER BY … LIMIT over groups that [`payload_later`] makes before their
/// join, ordered by what is known without it: the first groups are found
/// first, and the right side is read for those alone. Of the rest of the
/// right side only the keys are read, for which of them there are and that
/// each is there once. `None` when the plan is another, or a key is there
/// twice.
fn top_then_payload(sorted: &Plan, order: &[super::plan::SortKey], limit: usize, offset: usize, ctx: &Ctx) -> Result<Option<Vec<Batch>>, String> {
    let (agg, made) = match sorted {
        Plan::Project { input, exprs } => (&**input, Some(exprs)),
        p => (p, None),
    };
    let Plan::Agg { input, keys, aggs } = agg else { return Ok(None) };
    if RAW.load(Ordering::Relaxed) || distinct_arg(aggs).is_some() {
        return Ok(None);
    }
    let (below, keys, aggs) = past_plain(input, keys, aggs);
    let Plan::Join { left, right, kind: JoinKind::Inner, lkeys, rkeys, residual: None } = below else { return Ok(None) };
    if keyed_agg(right, rkeys).is_some() || !streams(right) || !streams(left) || !probes_left(left, right, JoinKind::Inner) {
        return Ok(None);
    }
    let (lshape, rshape) = (left.shape(), right.shape());
    let Some(out) = payload_later(lshape.len(), lkeys, rkeys, &keys, &aggs) else { return Ok(None) };
    // The order's keys over the groups alone.
    let width = lkeys.len() + aggs.len();
    let mut by = Vec::with_capacity(order.len());
    for k in order {
        let e = match (made, &k.e.k) {
            (Some(made), K::Col(i)) => &made[*i],
            (None, _) => &k.e,
            _ => return Ok(None),
        };
        let mut used = Vec::new();
        e.columns(&mut used);
        if used.iter().any(|i| out[*i].0 >= width) {
            return Ok(None);
        }
        by.push(super::plan::SortKey { e: e.remap(&|i| out[i].0), ..k.clone() });
    }
    // The right side's keys.
    let (only, at) = super::prune::only(right, rkeys);
    let shape = only.shape();
    let built = Built::new(Batch::concat(run(&only, ctx)?, &shape), &at)?;
    if !built.table.unique {
        return Ok(None);
    }
    let s = stream(left, ctx, key_tests(&built.table, &built.right, &at, lkeys))?;
    let grouped = aggregate_stream(&s, lshape.len(), lkeys, Folds::all(&aggs))?;
    let group_keys: Vec<BE> = lkeys.iter().enumerate().map(|(i, k)| BE::col(i, k.ty, k.db.clone())).collect();
    let held = try_par(grouped, |b| built.probe_whole(b, JoinKind::Semi, &group_keys, &group_emit(lkeys, &aggs)))?;
    let held: Vec<Batch> = held.into_iter().filter(|b| b.rows > 0).collect();
    if held.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let all = Batch::concat(held, &[]);
    let first = sort::order(&all, &by, Some(limit.saturating_add(offset)))?;
    let first: Vec<u32> = first.into_iter().skip(offset).take(limit).collect();
    let top = all.gather(&first);
    if top.rows == 0 {
        return Ok(Some(Vec::new()));
    }
    // And what the right side adds to them.
    let table = RowTable::new(&top, &group_keys)?;
    let s = stream(right, ctx, key_tests(&table, &top, &group_keys, rkeys))?;
    let added = Built::new(Batch::concat(collect(&s, &rshape)?, &rshape), rkeys)?;
    let b = added.probe_whole(top, JoinKind::Inner, &group_keys, &out)?;
    Ok(Some(vec![match made {
        Some(exprs) => project(b, exprs)?,
        None => b,
    }]))
}

/// The columns of groups made by `keys`: the keys, then the aggregates.
fn group_emit(keys: &[BE], aggs: &[AggSpec]) -> Emit {
    keys.iter().map(|k| k.db.clone()).chain(aggs.iter().map(|a| a.db.clone())).enumerate().collect()
}

/// GROUP BY over an inner join whose right side has one row a key: when the
/// join's keys are among the group's, the group's other keys come from the
/// right side and every aggregate from the left (`width` columns), then the
/// join's keys alone make the same groups. The left rows are grouped by
/// them first, and what the right side adds is read once a group, not once
/// a row. The answer says how the group's keys and the aggregates are then
/// found in the join of the groups (keys, aggregates) with the right side;
/// `None` when the query is another.
fn payload_later(width: usize, lkeys: &[BE], rkeys: &[BE], keys: &[BE], aggs: &[AggSpec]) -> Option<Emit> {
    let int = |k: &BE| matches!(k, BE { k: K::Col(_), ty: Ty::Int | Ty::Date | Ty::Ts, .. });
    if keys.len() < 2 || !lkeys.iter().chain(rkeys).all(int) {
        return None;
    }
    let mut used = Vec::new();
    aggs.iter().flat_map(|a| a.reads()).for_each(|a| a.columns(&mut used));
    if used.iter().any(|c| *c >= width) {
        return None;
    }
    let col = |e: &BE| if let K::Col(i) = e.k { Some(i) } else { None };
    let held = |e: &BE, shift: usize| keys.iter().any(|k| col(k) == col(e).map(|c| c + shift));
    if !lkeys.iter().zip(rkeys).all(|(l, r)| held(l, 0) || held(r, width)) {
        return None;
    }
    let first = lkeys.len() + aggs.len();
    let mut out = Vec::with_capacity(keys.len() + aggs.len());
    for k in keys {
        let at = match col(k)? {
            c if c >= width => first + c - width,
            c => lkeys.iter().position(|l| col(l) == Some(c))?,
        };
        out.push((at, k.db.clone()));
    }
    out.extend(aggs.iter().enumerate().map(|(j, a)| (lkeys.len() + j, a.db.clone())));
    Some(out)
}

/// The groups of `k` that some row of `lb` joins to by `lkeys`.
fn reached_groups(k: &KeyedAgg<'_>, lb: &[Batch], lkeys: &[BE], ctx: &Ctx) -> Result<Vec<Batch>, String> {
    let mut reached = Groups::new(0);
    for b in lb {
        reached.of(&eval_cols(b, lkeys)?, b.rows);
    }
    let rows = reached.len();
    let kb = Batch::new(reached.cols, rows);
    let cols: Vec<BE> = lkeys.iter().enumerate().map(|(i, e)| BE::col(i, e.ty, e.db.clone())).collect();
    let table = RowTable::new(&kb, &cols)?;
    let reach = |b: Batch| -> Result<Batch, String> {
        let mut held = vec![false; b.rows];
        table.pairs(&kb, &b, &k.key)?.probe.iter().for_each(|i| held[*i as usize] = true);
        Ok(b.filter(&held))
    };
    let grouped = if !RAW.load(Ordering::Relaxed) && streams(k.input) {
        let s = stream(k.input, ctx, key_tests(&table, &kb, &cols, &k.key))?.then(reach);
        aggregate_stream(&s, k.input.shape().len(), k.keys, Folds::all(k.aggs))?
    } else {
        aggregate(try_par(run(k.input, ctx)?, reach)?, k.keys, Folds::all(k.aggs))?
    };
    match k.project {
        Some(exprs) => try_par(grouped, |b| project(b, exprs)),
        None => Ok(grouped),
    }
}

/// A join's right side that groups by the join keys: an `Agg`, or a `Project` over one passing the keys through.
struct KeyedAgg<'a> {
    input: &'a Plan,
    /// The join keys as the aggregate's input computes them.
    key: Vec<BE>,
    keys: &'a [BE],
    aggs: &'a [AggSpec],
    project: Option<&'a [BE]>,
}

fn keyed_agg<'a>(right: &'a Plan, rkeys: &[BE]) -> Option<KeyedAgg<'a>> {
    if rkeys.is_empty() {
        return None;
    }
    let (agg, project) = match right {
        Plan::Project { input, exprs } => (&**input, Some(exprs.as_slice())),
        other => (other, None),
    };
    let Plan::Agg { input, keys, aggs } = agg else { return None };
    let mut key = Vec::with_capacity(rkeys.len());
    for rk in rkeys {
        let K::Col(i) = rk.k else { return None };
        let j = match project {
            Some(exprs) => {
                let K::Col(j) = exprs.get(i)?.k else { return None };
                j
            }
            None => i,
        };
        key.push(keys.get(j)?.clone());
    }
    Some(KeyedAgg { input, key, keys, aggs, project })
}

fn mask_of(c: &Col) -> Result<Vec<bool>, String> {
    let Data::Bool(v) = &c.data else { return Err("a condition did not give booleans".into()) };
    Ok(match &c.nulls {
        None => v.clone(),
        Some(n) => v.iter().zip(n).map(|(x, null)| *x && !null).collect(),
    })
}

/// `f` of `b`, handed to `sink` with it: at once, or, where a text it
/// computes grows past a worker's part of the room, of fewer rows at a time.
/// (`wide`: whether one may, [`BE::widens`].)
fn in_halves<T>(
    b: Batch,
    wide: bool,
    f: &dyn Fn(&Batch) -> Result<T, String>,
    sink: &mut dyn FnMut(Batch, T) -> Result<(), String>,
) -> Result<(), String> {
    if !wide || b.rows < 2 {
        let made = f(&b)?;
        return sink(b, made);
    }
    if let Some(made) = room::narrow(|| f(&b)) {
        return sink(b, made?);
    }
    // (A column nobody wants may be empty.)
    let part = |from: usize, rows: usize| Batch {
        cols: b.cols.iter().map(|c| if c.len() == 0 { c.clone() } else { c.slice(from, rows) }).collect(),
        rows,
    };
    let half = b.rows / 2;
    let (first, last) = (part(0, half), part(half, b.rows - half));
    drop(b);
    in_halves(first, wide, f, sink)?;
    in_halves(last, wide, f, sink)
}

/// [`in_halves`] into batches of their own, held while they are gathered.
fn all_halves<T>(
    b: Batch,
    wide: bool,
    f: &dyn Fn(&Batch) -> Result<T, String>,
    made: &dyn Fn(Batch, T) -> Result<Batch, String>,
) -> Result<Vec<Batch>, String> {
    let mut out = Vec::new();
    in_halves(b, wide, f, &mut |b, x| {
        let b = made(b, x)?;
        if wide {
            room::grown(b.bytes())?;
        }
        out.push(b);
        Ok(())
    })?;
    Ok(out)
}

/// The rows of `b` that `pred` is true for.
fn passes(b: &Batch, pred: &BE) -> Result<Vec<bool>, String> {
    mask_of(&*eval_col(pred, b)?)
}

fn filter_batch(b: &Batch, pred: &BE) -> Result<Batch, String> {
    let m = eval_col(pred, b)?;
    Ok(b.filter(&mask_of(&m)?))
}

/// [`project`] of every batch, whose columns are all held until the last.
fn project_all(batches: Vec<Batch>, exprs: &[BE]) -> Result<Vec<Batch>, String> {
    let wide = exprs.iter().any(BE::widens);
    let made = try_par(batches, |b| {
        all_halves(b, wide, &|b| computed(b, exprs), &|b, out: Vec<Option<Col>>| {
            // (A wide one is counted by [`all_halves`].)
            if !wide {
                room::grown(out.iter().flatten().map(|c| c.data.bytes()).sum())?;
            }
            projected(b, exprs, out)
        })
    })?;
    Ok(made.into_iter().flatten().collect())
}

/// `batches`, which are held already, in one, if there is room for them
/// written out beside each other.
fn in_one(batches: Vec<Batch>, shape: &[(Ty, crate::core::db_type::DbType)]) -> Result<Batch, String> {
    room::enough(batches.iter().map(Batch::spread).sum())?;
    let before: usize = batches.iter().map(Batch::bytes).sum();
    let all = Batch::concat(batches, shape);
    room::take(all.bytes() as i64 - before as i64);
    room::grown(0)?;
    Ok(all)
}

/// The batch's columns an expression list names: a column named once is
/// moved out, not copied.
fn project(b: Batch, exprs: &[BE]) -> Result<Batch, String> {
    let made = computed(&b, exprs)?;
    projected(b, exprs, made)
}

/// The columns of [`project`] that are computed, `None` for the others.
fn computed(b: &Batch, exprs: &[BE]) -> Result<Vec<Option<Col>>, String> {
    let mut out = Vec::with_capacity(exprs.len());
    let (mut held, mut bytes) = (crate::core::large_memory::Growth::default(), 0);
    for e in exprs {
        out.push(match e.k {
            K::Col(_) => None,
            _ => {
                let c = eval(e, b)?.held_col(b.rows)?;
                bytes += c.data.bytes() as u64;
                held.reach(bytes)?;
                Some(c)
            }
        });
    }
    Ok(out)
}

/// [`project`], what it computes being `out`.
fn projected(b: Batch, exprs: &[BE], out: Vec<Option<Col>>) -> Result<Batch, String> {
    let rows = b.rows;
    let mut uses = vec![0usize; b.cols.len()];
    for e in exprs {
        if let K::Col(i) = e.k {
            uses[i] += 1;
        }
    }
    let mut src: Vec<Option<Col>> = b.cols.into_iter().map(Some).collect();
    let mut cols = Vec::with_capacity(exprs.len());
    for (e, c) in exprs.iter().zip(out) {
        let c = match (c, &e.k) {
            (Some(c), _) => c,
            (None, K::Col(i)) => {
                uses[*i] -= 1;
                let mut c = if uses[*i] == 0 {
                    src[*i].take().ok_or("column moved twice")?
                } else {
                    src[*i].clone().ok_or("column moved twice")?
                };
                // The declared output type (a column keeps its own).
                if c.db != e.db {
                    c.db = e.db.clone();
                }
                c
            }
            (None, _) => unreachable!(),
        };
        cols.push(c);
    }
    Ok(Batch::new(cols, rows))
}

// ----------------------------------------------------------------- scan

type KeptSegment = crate::core::columnar::store::KeptSegment<crate::core::storage_providers::backend::DbStorageProvider>;

/// `RDB_COLUMNAR_FUSE=0`: every operator takes its input whole.
pub(super) static RAW: std::sync::LazyLock<AtomicBool> = std::sync::LazyLock::new(|| {
    AtomicBool::new(std::env::var("RDB_COLUMNAR_FUSE").is_ok_and(|v| v == "0"))
});

/// A plan whose rows come in independent pieces (a scan's row groups,
/// filtered and projected): how many, and how one becomes a batch, so the
/// operator above can take each piece as it is made.
struct Stream<'a> {
    pieces: usize,
    /// Hands piece `i`'s rows to the sink, at most [`MORSEL`] scanned rows
    /// at a time: the columns of one batch stay in the worker's own cache
    /// through every operator above.
    make: Box<dyn Fn(usize, &mut Sink<'_>) -> Result<(), String> + Sync + 'a>,
    /// Rows known only once every piece is made (a left join's without a
    /// match): handed over last, by one worker.
    tail: Option<Tail<'a>>,
    /// A scan of whole row groups: the least and the greatest value each
    /// piece can hold of the output column asked for, when that is an
    /// integer the row groups keep statistics of.
    ranges: Option<Ranges<'a>>,
}

type Tail<'a> = Box<dyn Fn(&mut Sink<'_>) -> Result<(), String> + Sync + 'a>;
type Ranges<'a> = Box<dyn Fn(usize) -> Option<Vec<(i64, i64)>> + Sync + 'a>;

impl<'a> Stream<'a> {
    fn new(pieces: usize, make: impl Fn(usize, &mut Sink<'_>) -> Result<(), String> + Sync + 'a) -> Stream<'a> {
        Stream { pieces, make: Box::new(make), tail: None, ranges: None }
    }

    /// Every batch passed through `f`; empty ones go no further.
    fn then(self, f: impl Fn(Batch) -> Result<Batch, String> + Send + Sync + 'a) -> Stream<'a> {
        self.into_each(move |b, sink| sink(f(b)?))
    }

    /// Every batch handed to `f`, which hands on any number of others; empty
    /// ones go no further.
    fn into_each(self, f: impl Fn(Batch, &mut Sink<'_>) -> Result<(), String> + Send + Sync + 'a) -> Stream<'a> {
        let f = Arc::new(f);
        let (make, g) = (self.make, f.clone());
        Stream {
            pieces: self.pieces,
            make: Box::new(move |i, sink| make(i, &mut |b| g(b, &mut some(sink)))),
            tail: self.tail.map(|tail| -> Tail<'a> { Box::new(move |sink| tail(&mut |b| f(b, &mut some(sink)))) }),
            ranges: None,
        }
    }
}

/// What takes a piece's batches, one after another.
type Sink<'s> = dyn FnMut(Batch) -> Result<(), String> + 's;

/// Every row of `s`, a batch for each piece that has some.
fn collect(s: &Stream<'_>, shape: &[(Ty, crate::core::db_type::DbType)]) -> Result<Vec<Batch>, String> {
    let kept = Kept::default();
    let mut made = try_par((0..s.pieces).collect(), |i| {
        let mut out = Vec::new();
        (s.make)(i, &mut |b| kept.add(&mut out, b))?;
        if out.len() > 1 {
            room::enough(out.iter().map(Batch::spread).sum())?;
        }
        Ok(Batch::concat(out, shape))
    })?;
    if let Some(tail) = &s.tail {
        tail(&mut |b| kept.add(&mut made, b))?;
    }
    Ok(made.into_iter().filter(|b| b.rows > 0).collect())
}

/// Ends what has made enough rows; no one but who asked for them sees it.
const ENOUGH: &str = "enough rows";

/// The first `most` rows of [`collect`], and no more of them made than the
/// workers have begun by then.
fn first_rows(s: &Stream<'_>, shape: &[(Ty, crate::core::db_type::DbType)], most: usize) -> Result<Vec<Batch>, String> {
    let kept = Kept::default();
    let part = |make: &dyn Fn(&mut Sink<'_>) -> Result<(), String>, most: usize| -> Result<Batch, String> {
        let (mut out, mut rows) = (Vec::new(), 0);
        let made = make(&mut |b| {
            rows += b.rows;
            kept.add(&mut out, b)?;
            if rows >= most { Err(ENOUGH.into()) } else { Ok(()) }
        });
        match made {
            Err(e) if e != ENOUGH => Err(e),
            _ => {
                if out.len() > 1 {
                    room::enough(out.iter().map(Batch::spread).sum())?;
                }
                Ok(Batch::concat(out, shape))
            }
        }
    };
    let (mut out, mut rows, mut from, mut step) = (Vec::new(), 0, 0, threads());
    while from < s.pieces && rows < most {
        let to = s.pieces.min(from + step);
        for b in try_par((from..to).collect(), |i| part(&|sink| (s.make)(i, sink), most - rows))? {
            rows += b.rows;
            out.push(b);
        }
        (from, step) = (to, step * 2);
    }
    if rows < most
        && let Some(tail) = &s.tail
    {
        out.push(part(&|sink| tail(sink), most - rows)?);
    }
    out.retain(|b| b.rows > 0);
    Ok(out)
}

/// What the rows gathered whole for one operator hold, by all its workers:
/// the text columns they were gathered from, which many of their batches
/// share and which are counted once.
#[derive(Default)]
struct Kept(Mutex<std::collections::HashSet<usize>>);

impl Kept {
    /// Puts `b` with the rows held, if there is room for it.
    fn add(&self, out: &mut Vec<Batch>, b: Batch) -> Result<(), String> {
        let bytes = b.bytes_beside(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()));
        room::grown(bytes)?;
        out.push(b);
        Ok(())
    }
}

/// `limit` rows of `batches`, after the first `offset`.
fn cut(batches: Vec<Batch>, offset: usize, limit: usize) -> Vec<Batch> {
    let (mut skip, mut left) = (offset, limit);
    let mut out = Vec::new();
    for b in batches {
        if left == 0 {
            break;
        }
        if skip >= b.rows {
            skip -= b.rows;
            continue;
        }
        let take = (b.rows - skip).min(left);
        let idx: Vec<u32> = (skip..skip + take).map(|i| i as u32).collect();
        out.push(b.gather(&idx));
        left -= take;
        skip = 0;
    }
    out
}

/// The most rows an ORDER BY … LIMIT may ask for (the skipped ones with
/// them) for every worker to keep that many; for more, all are put in order,
/// through files where there is not room.
const TOP_ROWS: usize = 1 << 13;

/// The first rows by an order, of those one worker has met.
#[derive(Default)]
struct Best {
    batches: Vec<Batch>,
    rows: usize,
    /// What they hold, and the text counted in it ([`Kept`]).
    bytes: usize,
    seen: std::collections::HashSet<usize>,
}

impl Best {
    fn add(&mut self, b: Batch, by: &[super::plan::SortKey], top: usize) -> Result<(), String> {
        // Of a large batch, one made whole below, only its own first rows.
        let b = if b.rows > top.max(1 << 14) { spill::own(b.gather(&sort::order(&b, by, Some(top))?)) } else { b };
        let bytes = b.bytes_beside(&mut self.seen);
        room::grown(bytes)?;
        self.rows += b.rows;
        self.bytes += bytes;
        self.batches.push(b);
        // (All workers' together a part of the room; and always with as many
        // rows to drop as are kept.)
        let most = (room::most() as usize / 4 / threads()).min(32 << 20);
        if self.rows >= 2 * top && (self.rows >= 1 << 14 || self.bytes >= most) { self.settle(by, top) } else { Ok(()) }
    }

    /// Lets go of all but the first `top` rows, and of the text of the others.
    fn settle(&mut self, by: &[super::plan::SortKey], top: usize) -> Result<(), String> {
        if self.rows <= top {
            return Ok(());
        }
        let all = Batch::concat(std::mem::take(&mut self.batches), &[]);
        let first = spill::own(all.gather(&sort::order(&all, by, Some(top))?));
        drop(all);
        self.seen.clear();
        let bytes = first.bytes_beside(&mut self.seen);
        room::take(bytes as i64 - self.bytes as i64);
        (self.rows, self.bytes) = (first.rows, bytes);
        self.batches.push(first);
        Ok(())
    }
}

/// The first `top` rows of `s`, whose batches have `width` columns, in the
/// order of `keys`: each worker keeps the first of those it makes, and never
/// many more, so that nothing of the others is held. Rows alike stay in the
/// order of the pieces.
fn best_rows(s: &Stream<'_>, keys: &[super::plan::SortKey], width: usize, top: usize) -> Result<Vec<Batch>, String> {
    // (The number of a row's piece, as the last key.)
    let mut by = keys.to_vec();
    by.push(super::plan::SortKey { e: BE::col(width, Ty::Int, Ty::Int.db()), desc: false, nulls_first: false });
    let idle: Mutex<Vec<Best>> = Mutex::default();
    let piece = |i: usize, make: &dyn Fn(&mut Sink<'_>) -> Result<(), String>| -> Result<(), String> {
        let mut best = idle.lock().unwrap_or_else(|e| e.into_inner()).pop().unwrap_or_default();
        make(&mut |mut b| {
            if b.rows == 0 {
                return Ok(());
            }
            b.cols.push(Col { ty: Ty::Int, db: Ty::Int.db(), data: Data::I64(vec![i as i64; b.rows]), nulls: None });
            best.add(b, &by, top)
        })?;
        idle.lock().unwrap_or_else(|e| e.into_inner()).push(best);
        Ok(())
    };
    try_par((0..s.pieces).collect(), |i| piece(i, &|sink| (s.make)(i, sink)))?;
    if let Some(tail) = &s.tail {
        piece(s.pieces, &|sink| tail(sink))?;
    }
    let found = try_par(idle.into_inner().unwrap_or_else(|e| e.into_inner()), |mut best| {
        best.settle(&by, top)?;
        Ok(best.batches)
    })?;
    let all = Batch::concat(found.into_iter().flatten().collect(), &[]);
    if all.rows == 0 {
        return Ok(Vec::new());
    }
    let mut out = all.gather(&sort::order(&all, &by, Some(top))?);
    out.cols.pop();
    Ok(vec![out])
}

/// `sink`, which gets no empty batch.
fn some(sink: &mut Sink<'_>) -> impl FnMut(Batch) -> Result<(), String> {
    move |b| if b.rows == 0 { Ok(()) } else { sink(b) }
}

/// A column of a scan whose rows a join above only keeps where `table` has
/// their key: what the join's other side is read for, asked while the
/// scan still decides which rows to read.
#[derive(Clone)]
struct KeyTest {
    col: usize,
    table: Arc<IntTable>,
}

/// Whether [`stream`] makes `plan` in pieces.
fn streams(plan: &Plan) -> bool {
    match plan {
        Plan::Scan { .. } => true,
        Plan::Filter { input, .. } | Plan::Project { input, .. } => streams(input),
        Plan::Join { kind: JoinKind::Full | JoinKind::Cross, .. } => true,
        Plan::Union { inputs, .. } => inputs.iter().any(streams),
        Plan::Window { parts, order, funcs, .. } => super::window::looks_back(parts, order, funcs),
        Plan::Join { left, right, kind, rkeys, .. } => {
            keyed_agg(right, rkeys).is_none()
                && match kind {
                    JoinKind::Inner | JoinKind::Left => streams(left) || streams(right),
                    JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware => {
                        streams(left) && (!streams(right) || likely_rows(right) < likely_rows(left))
                    }
                    JoinKind::Cross | JoinKind::Full => false,
                }
        }
        _ => false,
    }
}

/// `plan` (one that [`streams`]) in pieces. Rows failing `tests`, on its
/// output columns, may be left out: whoever passes them drops such rows
/// anyway.
fn stream<'a>(plan: &'a Plan, ctx: &'a Ctx, tests: Vec<KeyTest>) -> Result<Stream<'a>, String> {
    if let Plan::Project { input, exprs } = plan {
        let tests = tests
            .into_iter()
            .filter_map(|t| match exprs[t.col].k {
                K::Col(col) => Some(KeyTest { col, ..t }),
                _ => None,
            })
            .collect();
        return match plain(exprs) {
            // What a scan or a join makes for itself is not handed on.
            Some(emit) if matches!(&**input, Plan::Scan { .. } | Plan::Join { .. }) => stream_of(input, ctx, tests, emit),
            _ => {
                // (A column handed on as it is keeps what is known of it.)
                let mut below = stream(input, ctx, tests)?;
                let ranges = below.ranges.take();
                let wide = exprs.iter().any(BE::widens);
                let mut out = below.into_each(move |b, sink| {
                    in_halves(b, wide, &|b| computed(b, exprs), &mut |b, out| sink(projected(b, exprs, out)?))
                });
                out.ranges = ranges.map(|of| -> Ranges<'a> {
                    Box::new(move |col| match exprs.get(col)?.k {
                        K::Col(from) => of(from),
                        _ => None,
                    })
                });
                Ok(out)
            }
        };
    }
    let all = plan.shape().into_iter().enumerate().map(|(i, (_, db))| (i, db)).collect();
    stream_of(plan, ctx, tests, all)
}

/// The columns of its output a node hands on, with the type each goes out
/// as.
type Emit = Vec<(usize, crate::core::db_type::DbType)>;

/// [`stream`] of a node of which only the columns `emit` are asked. `tests`
/// are on all it has.
fn stream_of<'a>(plan: &'a Plan, ctx: &'a Ctx, mut tests: Vec<KeyTest>, emit: Emit) -> Result<Stream<'a>, String> {
    Ok(match plan {
        Plan::Scan { table, cols, filter } => {
            let seg = segment(table, ctx);
            let live: Vec<&super::plan::TableGroup> =
                table
                    .groups
                    .iter()
                    .filter(|g| filter.as_ref().is_none_or(|f| !pruned(f, g, table, cols)))
                    .filter(|g| {
                        // A join's keys all outside the group's own.
                        tests.iter().all(|t| match (int_range(t.col, g, table, cols), t.table.range()) {
                            (Some((lo, hi)), Some((a, b))) => lo <= b as i128 && hi >= a as i128,
                            (_, None) => false,
                            _ => true,
                        })
                    })
                    .collect();
            let mut conjuncts: Vec<BE> = Vec::new();
            if let Some(f) = filter {
                flatten_and(f, &mut conjuncts);
            }
            // The fewest keys first.
            tests.sort_by_key(|t| t.table.len());
            let parts = parts(&live, !cols.is_empty());
            // Each group's chunks, for as long as parts of it are left.
            let mut left = vec![0usize; live.len()];
            parts.iter().for_each(|p| left[p.group] += 1);
            let opened: Vec<Mutex<(Option<Arc<Opened>>, usize)>> = left.into_iter().map(|n| Mutex::new((None, n))).collect();
            let whole: Vec<Part> = parts.clone();
            let (asked, groups) = (emit.clone(), live.clone());
            let ranges: Ranges<'a> = Box::new(move |col| {
                let col = asked.get(col)?.0;
                whole
                    .iter()
                    .map(|p| {
                        let g = groups[p.group];
                        if p.from != 0 || p.n != g.rows as usize {
                            return None;
                        }
                        let (lo, hi) = int_range(col, g, table, cols)?;
                        Some((i64::try_from(lo).ok()?, i64::try_from(hi).ok()?))
                    })
                    .collect()
            });
            let scanned = Stream::new(parts.len(), move |i, sink| {
                let p = parts[i];
                let group = {
                    let mut slot = opened[p.group].lock().unwrap_or_else(|e| e.into_inner());
                    slot.1 -= 1;
                    let group = match slot.0.take() {
                        Some(g) => g,
                        None => Arc::new(open_group(table, cols, &seg, live[p.group], ctx)?),
                    };
                    if slot.1 > 0 {
                        slot.0 = Some(group.clone());
                    }
                    group
                };
                scan_group(table, cols, &conjuncts, &tests, &emit, &group, (p.from, p.n), sink)
            });
            Stream { ranges: Some(ranges), ..scanned }
        }
        Plan::Filter { input, pred } => {
            let mut below = stream(input, ctx, tests)?;
            let ranges = below.ranges.take();
            let wide = pred.widens();
            let mut out = below.into_each(move |b, sink| {
                in_halves(b, wide, &|b| passes(b, pred), &mut |b, pass| sink(b.filter(&pass)))
            });
            out.ranges = ranges;
            out
        }
        // One input's pieces after another's.
        Plan::Union { inputs, .. } => {
            let mut of = Vec::with_capacity(inputs.len());
            let mut tails = Vec::new();
            let mut starts = Vec::with_capacity(inputs.len());
            let mut pieces = 0;
            for p in inputs {
                let s = if streams(p) { stream(p, ctx, tests.clone())? } else { pieces_of(run(p, ctx)?) };
                starts.push(pieces);
                pieces += s.pieces;
                of.push(s.make);
                tails.extend(s.tail);
            }
            let all = Stream::new(pieces, move |i, sink| {
                let k = starts.partition_point(|s| *s <= i) - 1;
                of[k](i - starts[k], sink)
            });
            let tail = (!tails.is_empty()).then(|| -> Tail<'a> { Box::new(move |sink| tails.iter().try_for_each(|t| t(sink))) });
            Stream { tail, ..all }.then(move |b| Ok(emitted(b, &emit)))
        }
        // Every row of one side with every row of the other: the side that is
        // held whole beside each batch of the other.
        Plan::Join { left, right, kind: JoinKind::Cross, .. } => {
            let (lshape, rshape) = (left.shape(), right.shape());
            let none = || Stream::new(0, |_, _| Ok(()));
            let by_right = streams(right);
            // (The larger of two that come in pieces is the one not held.)
            if streams(left) && (!by_right || stream_rows(left) >= stream_rows(right)) {
                let right = Batch::concat(run(right, ctx)?, &rshape).shared();
                if right.rows == 0 {
                    return Ok(none());
                }
                tests.retain(|t| t.col < lshape.len());
                return Ok(stream(left, ctx, tests)?.into_each(move |b, sink| {
                    let b = if right.rows > 1 { b.shared() } else { b };
                    crossed(&b, &right, &emit, 0..every(&b, &right), sink)
                }));
            }
            let left = Batch::concat(run(left, ctx)?, &lshape).shared();
            if left.rows == 0 {
                return Ok(none());
            }
            if by_right {
                tests.retain(|t| t.col >= lshape.len());
                tests.iter_mut().for_each(|t| t.col -= lshape.len());
                return Ok(stream(right, ctx, tests)?.into_each(move |b, sink| {
                    let b = if left.rows > 1 { b.shared() } else { b };
                    crossed(&left, &b, &emit, 0..every(&left, &b), sink)
                }));
            }
            crossing(left, Batch::concat(run(right, ctx)?, &rshape), emit)
        }
        // The left (probe) side in pieces: the table over the right side is
        // made first, and each piece probes it as it is made.
        Plan::Join { left, right, kind, lkeys, rkeys, residual } if probes_left(left, right, *kind) => {
            let kind = *kind;
            let width = left.shape().len();
            // What a join above asks of the right side's columns.
            let asked: Vec<KeyTest> = if kind == JoinKind::Inner {
                tests.iter().filter(|t| t.col >= width).map(|t| KeyTest { col: t.col - width, ..t.clone() }).collect()
            } else {
                Vec::new()
            };
            let made = match build_side(right, ctx, asked, rkeys, 16)? {
                Side::Whole(made) => made,
                Side::Parts(made) => {
                    tests.retain(|t| t.col < width);
                    if kind == JoinKind::AntiNullAware && made.null {
                        return Ok(Stream::new(0, |_, _| Ok(())));
                    }
                    let probe = in_parts(stream(left, ctx, tests)?, left.shape(), lkeys, kind)?;
                    return Ok(joined_parts(made, probe, move |right, left, sink| {
                        let built = Built::new(right, rkeys)?;
                        left(&mut |b| built.probe(b, kind, lkeys, residual.as_ref(), &emit, &mut some(sink)))
                    }));
                }
            };
            let built = Built::new(Batch::concat(made, &right.shape()), rkeys)?;
            if kind == JoinKind::AntiNullAware && built.table.nulls.is_some() {
                return Ok(Stream::new(0, |_, _| Ok(())));
            }
            tests.retain(|t| t.col < width);
            if matches!(kind, JoinKind::Inner | JoinKind::Semi) {
                tests.extend(key_tests(&built.table, &built.right, rkeys, lkeys));
            }
            stream(left, ctx, tests)?.into_each(move |b, sink| built.probe(b, kind, lkeys, residual.as_ref(), &emit, sink))
        }
        // Only the right side in pieces: the table over the left, if that
        // is the smaller.
        Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
            let lshape = left.shape();
            let lb = run(left, ctx)?;
            let left_rows: usize = lb.iter().map(|b| b.rows).sum();
            let (kind, residual) = (*kind, residual.as_ref());
            let full = kind == JoinKind::Full;
            if left_rows == 0 && !full {
                return Ok(Stream::new(0, |_, _| Ok(())));
            }
            if left_rows >= stream_rows(right) && !full {
                let built = Built::new(Batch::concat(run(right, ctx)?, &right.shape()), rkeys)?;
                return Ok(pieces_of(lb).into_each(move |b, sink| built.probe(b, kind, lkeys, residual, &emit, sink)));
            }
            let width = lshape.len();
            tests.retain(|t| kind == JoinKind::Inner && t.col >= width);
            tests.iter_mut().for_each(|t| t.col -= width);
            let held: usize = lb.iter().map(Batch::bytes).sum();
            if left_rows > 0 && room::tight_with(held, left_rows * 16) {
                let made = in_parts(pieces_of(lb), lshape, lkeys, kind)?;
                room::take(-(held as i64));
                let right_side = if streams(right) { stream(right, ctx, tests)? } else { pieces_of(run(right, ctx)?) };
                let probe = in_parts(right_side, right.shape(), rkeys, kind)?;
                let rshape = right.shape();
                return Ok(joined_parts(made, probe, move |left, right, sink| {
                    let table = LeftTable::new(left, lkeys, kind)?;
                    right(&mut |b| table.take(b, rkeys, residual, &emit, sink))?;
                    if matches!(kind, JoinKind::Left | JoinKind::Full) {
                        let lone = table.alone(&rshape, &emit);
                        if lone.rows > 0 {
                            return sink(lone);
                        }
                    }
                    Ok(())
                }));
            }
            let table = Arc::new(LeftTable::new(Batch::concat(lb, &lshape), lkeys, kind)?);
            // (A full join keeps the right rows without a match too.)
            if !full {
                tests.extend(key_tests(&table.table, &table.left, lkeys, rkeys));
            }
            let right_side = if streams(right) { stream(right, ctx, tests)? } else { pieces_of(run(right, ctx)?) };
            let (of_right, rshape) = (right_side.tail, right.shape());
            let (make, t, e) = (right_side.make, table.clone(), emit.clone());
            Stream {
                pieces: right_side.pieces,
                ranges: None,
                make: Box::new(move |i, sink| make(i, &mut |b| t.take(b, rkeys, residual, &e, sink))),
                tail: Some(Box::new(move |sink| {
                    if let Some(tail) = &of_right {
                        tail(&mut |b| table.take(b, rkeys, residual, &emit, sink))?;
                    }
                    if matches!(kind, JoinKind::Left | JoinKind::Full) {
                        let lone = table.alone(&rshape, &emit);
                        if lone.rows > 0 {
                            return sink(lone);
                        }
                    }
                    Ok(())
                })),
            }
        }
        // Functions that look back, over all rows as one partition: where
        // there is not room for these, one after another from the files they
        // were put in order in.
        Plan::Window { input, parts, order, funcs } if super::window::looks_back(parts, order, funcs) => {
            let s = match to_sort(input, order, ctx)? {
                ToSort::Held(batches) => {
                    let all = in_one(batches, &input.shape())?;
                    let made = super::window::window(&all, parts, order, funcs)?;
                    drop(all);
                    room::take(made.bytes() as i64);
                    const PIECE: usize = 1 << 16;
                    if made.rows <= PIECE {
                        pieces_of(vec![made])
                    } else {
                        Stream::new(made.rows.div_ceil(PIECE), move |i, sink| {
                            let from = i * PIECE;
                            sink(made.slice(from, PIECE.min(made.rows - from)))
                        })
                    }
                }
                ToSort::Runs(runs) => {
                    log::debug!("columnar: a running window over rows put in order in files");
                    let runs = Mutex::new(Some(runs));
                    Stream::new(1, move |_, sink| {
                        let runs = runs.lock().unwrap_or_else(|e| e.into_inner()).take().ok_or("rows taken twice")?;
                        let mut over = super::window::Running::new(order, funcs);
                        runs.finish(&mut |b| over.take(b, sink))?;
                        over.finish(sink)
                    })
                }
            };
            s.then(move |b| Ok(emitted(b, &emit)))
        }
        _ => return Err("a plan that does not come in pieces".into()),
    })
}

/// A join's build side: in memory, or past the room there is written to a
/// file in parts by its key's hash.
enum Side {
    Whole(Vec<Batch>),
    Parts(Written),
}

/// The columns of a batch.
type Shape = Vec<(Ty, crate::core::db_type::DbType)>;

/// Rows in a file, in parts by their join key's hash.
struct Written {
    file: spill::Parts,
    rows: usize,
    /// Whether a key was NULL.
    null: bool,
}

/// Puts batches of one side of a join to a file.
struct Putting<'a> {
    file: spill::Parts,
    keys: &'a [BE],
    /// Rows with a NULL key match nothing and are not wanted.
    no_nulls: bool,
    rows: AtomicUsize,
    null: AtomicBool,
}

impl<'a> Putting<'a> {
    fn new(keys: &'a [BE], no_nulls: bool, shape: Shape) -> Result<Putting<'a>, String> {
        let file = spill::Parts::new(SPILL_PARTS, shape)?;
        Ok(Putting { file, keys, no_nulls, rows: AtomicUsize::new(0), null: AtomicBool::new(false) })
    }

    fn put(&self, b: Batch) -> Result<(), String> {
        let (b, to) = {
            let keys = eval_cols(&b, self.keys)?;
            let nulls = any_null(&keys);
            if nulls.is_some() {
                self.null.store(true, Ordering::Relaxed);
            }
            let to: Vec<u32> = hash_rows(&keys, b.rows, None).into_iter().map(|h| spill::part_of(h, SPILL_PARTS)).collect();
            drop(keys);
            match nulls {
                Some(n) if self.no_nulls => {
                    let kept: Vec<u32> = (0..b.rows as u32).filter(|i| !n[*i as usize]).collect();
                    (b.gather(&kept), kept.iter().map(|i| to[*i as usize]).collect())
                }
                _ => (b, to),
            }
        };
        self.rows.fetch_add(b.rows, Ordering::Relaxed);
        self.file.put(&b, &to)
    }

    fn done(self) -> Result<Written, String> {
        self.file.finish()?;
        log::debug!("columnar: one side of a join wrote {} MB to a file", self.file.written() >> 20);
        Ok(Written { file: self.file, rows: self.rows.into_inner(), null: self.null.into_inner() })
    }
}

/// Rows gathered before they are split into parts.
const GATHERED: usize = 1 << 16;
/// And the bytes, of wide rows.
const GATHERED_BYTES: usize = 16 << 20;

/// Hands the batches of `make` on in larger ones.
fn gathered(make: impl FnOnce(&mut Sink<'_>) -> Result<(), String>, sink: &mut Sink<'_>) -> Result<(), String> {
    let (mut held, mut rows, mut bytes) = (Vec::new(), 0, 0);
    let mut seen = Default::default();
    make(&mut |b| {
        rows += b.rows;
        bytes += b.bytes_beside(&mut seen);
        held.push(b);
        if rows < GATHERED && bytes < GATHERED_BYTES {
            return Ok(());
        }
        (rows, bytes) = (0, 0);
        seen.clear();
        sink(Batch::concat(std::mem::take(&mut held), &[]))
    })?;
    if rows > 0 { sink(Batch::concat(held, &[])) } else { Ok(()) }
}

/// Gathers the rows of `s`, held while there is room for them, and for
/// `beside` bytes more a row that whoever asked will need to go on with them.
/// `None` when there was not: every row then went to `put`, in batches of
/// any size.
fn held_or_put(
    s: Stream<'_>,
    shape: &[(Ty, crate::core::db_type::DbType)],
    beside: usize,
    put: &(dyn Fn(Batch) -> Result<(), String> + Sync),
) -> Result<Option<Vec<Batch>>, String> {
    // Batches and what was said of each; the rows and the bytes of all, those
    // a worker has yet to put there with them.
    let held: Mutex<Vec<(Batch, usize)>> = Mutex::default();
    let (all_rows, all_bytes) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let kept = Kept::default();
    let full = AtomicBool::new(false);
    let put_held = || -> Result<(), String> {
        let was = std::mem::take(&mut *held.lock().unwrap_or_else(|e| e.into_inner()));
        try_par(was, |(b, said)| {
            put(b)?;
            room::take(-(said as i64));
            Ok(())
        })?;
        Ok(())
    };
    // Whoever finds there is no more room writes what is held, at once.
    let say = |rows: usize, bytes: usize| -> Result<(), String> {
        room::take(bytes as i64);
        let rows = all_rows.fetch_add(rows, Ordering::Relaxed) + rows;
        let bytes = all_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if room::tight_with(bytes, rows * beside) && !full.swap(true, Ordering::Relaxed) { put_held() } else { Ok(()) }
    };
    let piece = |make: &dyn Fn(&mut Sink<'_>) -> Result<(), String>| -> Result<(), String> {
        let (mut mine, mut rows, mut said) = (Vec::new(), 0, 0);
        // Not said yet: a piece of a join may make many times what it reads,
        // and is not waited for.
        let (mut new_rows, mut new) = (0, 0);
        make(&mut |b| {
            rows += b.rows;
            new_rows += b.rows;
            new += b.bytes_beside(&mut kept.0.lock().unwrap_or_else(|e| e.into_inner()));
            mine.push(b);
            if new >= 1 << 20 {
                say(new_rows, new)?;
                said += new;
                (new_rows, new) = (0, 0);
            }
            if full.load(Ordering::Relaxed) && (rows >= GATHERED || said + new >= GATHERED_BYTES) {
                put(Batch::concat(std::mem::take(&mut mine), shape))?;
                room::take(-(said as i64));
                (rows, said, new_rows, new) = (0, 0, 0, 0);
            }
            Ok(())
        })?;
        if rows == 0 {
            return Ok(());
        }
        say(new_rows, new)?;
        said += new;
        let all = Batch::concat(mine, shape);
        if full.load(Ordering::Relaxed) {
            put(all)?;
            room::take(-(said as i64));
        } else {
            held.lock().unwrap_or_else(|e| e.into_inner()).push((all, said));
        }
        Ok(())
    };
    try_par((0..s.pieces).collect(), |i| piece(&|sink| (s.make)(i, sink)))?;
    if let Some(tail) = &s.tail {
        piece(&|sink| tail(sink))?;
    }
    drop(s);
    if full.load(Ordering::Relaxed) {
        // (Put there by a worker that did not know of it yet.)
        put_held()?;
        return Ok(None);
    }
    Ok(Some(held.into_inner().unwrap_or_else(|e| e.into_inner()).into_iter().map(|(b, _)| b).collect()))
}

/// The rows of `plan` a join's table is to be made over (or a window's
/// partitions), for which `beside` bytes a row are needed beside them.
fn build_side(plan: &Plan, ctx: &Ctx, asked: Vec<KeyTest>, keys: &[BE], beside: usize) -> Result<Side, String> {
    let shape = plan.shape();
    if !streams(plan) || RAW.load(Ordering::Relaxed) {
        let made = run(plan, ctx)?;
        let held: usize = made.iter().map(Batch::bytes).sum();
        let rows: usize = made.iter().map(|b| b.rows).sum();
        if rows == 0 || !room::tight_with(held, rows * beside) {
            return Ok(Side::Whole(made));
        }
        let out = in_parts(pieces_of(made), shape, keys, JoinKind::Inner)?;
        room::take(-(held as i64));
        return Ok(Side::Parts(out));
    }
    let file: std::sync::OnceLock<Result<Putting<'_>, String>> = std::sync::OnceLock::new();
    let put = |b: Batch| match file.get_or_init(|| Putting::new(keys, false, shape.clone())) {
        Ok(f) => f.put(b),
        Err(e) => Err(e.clone()),
    };
    if let Some(held) = held_or_put(stream(plan, ctx, asked)?, &shape, beside, &put)? {
        return Ok(Side::Whole(held));
    }
    match file.into_inner() {
        Some(f) => Ok(Side::Parts(f?.done()?)),
        None => Ok(Side::Whole(Vec::new())),
    }
}

/// The rows of a sort's input: held, or put in order in runs written to
/// files when there was not room to hold them.
enum ToSort<'k> {
    Held(Vec<Batch>),
    Runs(super::runs::Runs<'k>),
}

/// The rows of `plan` for a sort by `keys`, gathered as [`build_side`]
/// gathers a join's: held while there is room, and once there is not, put
/// in order a stretch at a time and written to files.
fn to_sort<'k>(plan: &Plan, keys: &'k [super::plan::SortKey], ctx: &Ctx) -> Result<ToSort<'k>, String> {
    let shape = plan.shape();
    if !streams(plan) || RAW.load(Ordering::Relaxed) {
        let made = run(plan, ctx)?;
        let held: usize = made.iter().map(Batch::bytes).sum();
        let rows: usize = made.iter().map(|b| b.rows).sum();
        if !room::tight_with(held, rows * sort::WORDS) {
            return Ok(ToSort::Held(made));
        }
        let runs = super::runs::Runs::new(shape, keys);
        for b in made {
            let bytes = b.bytes();
            runs.put(b)?;
            room::take(-(bytes as i64));
        }
        return Ok(ToSort::Runs(runs));
    }
    let runs: std::sync::OnceLock<super::runs::Runs<'k>> = std::sync::OnceLock::new();
    let put = |b: Batch| runs.get_or_init(|| super::runs::Runs::new(shape.clone(), keys)).put(b);
    if let Some(held) = held_or_put(stream(plan, ctx, Vec::new())?, &shape, sort::WORDS, &put)? {
        return Ok(ToSort::Held(held));
    }
    Ok(ToSort::Runs(runs.into_inner().unwrap_or_else(|| super::runs::Runs::new(shape, keys))))
}

/// Every row of `s`, in a file in parts by `keys`. `kind` is the join they
/// are for: in some of them a row with a NULL key is nobody's.
fn in_parts(s: Stream<'_>, shape: Shape, keys: &[BE], kind: JoinKind) -> Result<Written, String> {
    let to = Putting::new(keys, matches!(kind, JoinKind::Inner | JoinKind::Semi | JoinKind::AntiNullAware), shape)?;
    try_par((0..s.pieces).collect(), |i| gathered(|sink| (s.make)(i, sink), &mut |b| to.put(b)))?;
    if let Some(tail) = &s.tail {
        gathered(|sink| tail(sink), &mut |b| to.put(b))?;
    }
    to.done()
}

/// What hands a part's probe rows to a sink, a morsel at a time.
type Probe<'p> = &'p dyn Fn(&mut Sink<'_>) -> Result<(), String>;

/// A join of two files' parts, a piece for each. `join` gets a part of the
/// side the table is made over, whole, and the other side's.
fn joined_parts<'a>(
    made: Written,
    probe: Written,
    join: impl Fn(Batch, Probe<'_>, &mut Sink<'_>) -> Result<(), String> + Sync + 'a,
) -> Stream<'a> {
    // As many parts at once as there is room for.
    let most = (0..made.file.len()).map(|p| made.file.size(p)).map(|(rows, bytes)| rows * 24 + bytes * 4).max().unwrap_or(0);
    let at_once = (room::left() as usize / (most + (1 << 20))).clamp(1, threads());
    log::debug!("columnar: a join of {} with {} rows in {} parts, {at_once} at once", made.rows, probe.rows, made.file.len());
    let turns = (Mutex::new(at_once), std::sync::Condvar::new());
    Stream::new(made.file.len(), move |part, sink| {
        struct Turn<'a>(&'a (Mutex<usize>, std::sync::Condvar));
        impl Drop for Turn<'_> {
            fn drop(&mut self) {
                *self.0.0.lock().unwrap_or_else(|e| e.into_inner()) += 1;
                self.0.1.notify_one();
            }
        }
        let mut free = turns.0.lock().unwrap_or_else(|e| e.into_inner());
        while *free == 0 {
            free = turns.1.wait(free).unwrap_or_else(|e| e.into_inner());
        }
        *free -= 1;
        drop(free);
        let _turn = Turn(&turns);
        let table = made.file.whole(part)?;
        let blocks = probe.file.blocks(part);
        let rows = |sink: &mut Sink<'_>| -> Result<(), String> {
            for block in &blocks {
                for b in morsels(probe.file.read(*block)?) {
                    sink(b)?;
                }
            }
            Ok(())
        };
        let _held = room::holding(table.bytes());
        join(table, &rows, sink)
    })
}

/// The tests a scan can make for a join with `table`, made over `made`'s
/// columns `made_keys`, when the scan's side joins by `keys`: every integer
/// column among them, each by its own.
fn key_tests(table: &RowTable, made: &Batch, made_keys: &[BE], keys: &[BE]) -> Vec<KeyTest> {
    let int = |k: &BE| match k {
        BE { k: K::Col(c), ty: Ty::Int | Ty::Date | Ty::Ts, .. } => Some(*c),
        _ => None,
    };
    if let (Some(ints), [k]) = (table.ints(), keys) {
        return int(k).map(|col| KeyTest { col, table: ints.clone() }).into_iter().collect();
    }
    // Of several keys, a table each: worth it while they are few.
    if made.rows > 1 << 24 {
        return Vec::new();
    }
    made_keys
        .iter()
        .zip(keys)
        .filter_map(|(m, k)| {
            let (Data::I64(v), nulls) = (&made.cols[int(m)?].data, made.cols[int(m)?].nulls.as_deref()) else { return None };
            Some(KeyTest { col: int(k)?, table: Arc::new(IntTable::new(v, nulls, None).0) })
        })
        .collect()
}

/// Whether a join that [`streams`] takes its left side in pieces, its
/// table made over the right one; else the other way round. A left join
/// does where the left side scans the more rows; an inner join's smaller
/// side is the right one by plan.
fn probes_left(left: &Plan, right: &Plan, kind: JoinKind) -> bool {
    kind != JoinKind::Full && streams(left) && !(kind == JoinKind::Left && streams(right) && stream_rows(left) < stream_rows(right))
}

/// The rows a plan that [`streams`] scans: the most it can make, but for
/// joins with more than one match.
pub(super) fn stream_rows(plan: &Plan) -> usize {
    match plan {
        Plan::Scan { table, .. } => table.rows as usize,
        Plan::Filter { input, .. } | Plan::Project { input, .. } => stream_rows(input),
        Plan::Join { left, right, kind: JoinKind::Cross, .. } => stream_rows(left).max(1).saturating_mul(stream_rows(right).max(1)),
        Plan::Join { left, right, .. } => stream_rows(left).max(stream_rows(right)),
        Plan::Union { inputs, .. } => inputs.iter().map(stream_rows).sum(),
        Plan::Window { input, .. } if streams(plan) => stream_rows(input),
        _ => 0,
    }
}

/// The rows a plan that [`streams`] is thought to make: those it scans, cut
/// by its conditions and by the joins whose other side is cut.
fn likely_rows(plan: &Plan) -> f64 {
    fn kept(e: &BE, ndv: &dyn Fn(usize) -> f64) -> f64 {
        match &e.k {
            K::And(v) => v.iter().map(|e| kept(e, ndv)).product(),
            K::Or(v) => v.iter().map(|e| kept(e, ndv)).sum::<f64>().min(1.0),
            K::Cmp(super::expr::Cmp::Eq, a, _) => match a.k {
                K::Col(i) => 1.0 / ndv(i).max(1.0),
                _ => 0.1,
            },
            K::InList(a, l, false) => match a.k {
                K::Col(i) => (l.len() as f64 / ndv(i).max(1.0)).min(1.0),
                _ => 0.2,
            },
            K::IsNull(_, true) | K::Cmp(super::expr::Cmp::Ne, ..) => 0.9,
            _ => 0.3,
        }
    }
    match plan {
        Plan::Scan { table, cols, filter } => {
            let cut = filter.as_ref().map_or(1.0, |f| kept(f, &|i| cols.get(i).map_or(10.0, |c| table.ndv(*c))));
            (table.rows as f64 * cut).max(1.0)
        }
        Plan::Filter { input, pred } => (likely_rows(input) * kept(pred, &|_| 10.0)).max(1.0),
        Plan::Project { input, .. } => likely_rows(input),
        Plan::Join { left, right, kind, .. } => {
            let of = |p: &Plan| (likely_rows(p), (stream_rows(p) as f64).max(1.0));
            let ((l, l_all), (r, r_all)) = (of(left), of(right));
            match kind {
                JoinKind::Left | JoinKind::Anti | JoinKind::AntiNullAware => l,
                JoinKind::Full => l + r,
                JoinKind::Cross => l * r,
                JoinKind::Semi => l * (r / r_all).min(1.0),
                // The larger side's rows, as far as the other's are there.
                _ if l_all >= r_all => l * (r / r_all).min(1.0),
                _ => r * (l / l_all).min(1.0),
            }
            .max(1.0)
        }
        Plan::Union { inputs, .. } => inputs.iter().map(likely_rows).sum(),
        Plan::Window { input, .. } if streams(plan) => likely_rows(input),
        _ => 1.0,
    }
}

/// The segment file of a table's row groups: the table's kept reader
/// while the file has the length and modification time it was opened at,
/// else a new one (kept in its place).
fn segment(table: &TableMeta, ctx: &Ctx) -> Arc<KeptSegment> {
    let io_schema = table.table.io_schema.clone();
    let seg_name = crate::core::torn_tail::sidecar_name(&*io_schema, crate::core::columnar::store::SEG_SUFFIX);
    let stamp = io_schema
        .get_location()
        .map(|l| std::path::Path::new(&l).join(&seg_name))
        .and_then(|p| std::fs::metadata(p).ok())
        .and_then(|m| Some((m.len(), m.modified().ok()?)));
    let kept = &table.table.columnar_seg;
    if stamp.is_some()
        && let Some(seg) = &*kept.lock()
        && seg.stamp == stamp
    {
        return seg.clone();
    }
    let io = ctx.handle.block_on(io_schema.create_new(seg_name));
    let seg = Arc::new(KeptSegment { io, stamp, sound: Default::default() });
    *kept.lock() = stamp.map(|_| seg.clone());
    seg
}

/// The rows of one batch a scan hands on.
enum Pick<'a> {
    Range(usize, usize),
    Rows(&'a [u32]),
}

impl Pick<'_> {
    /// These rows of a whole column held as a slice.
    fn of(&self, v: &[i64]) -> Vec<i64> {
        match self {
            Pick::Range(start, len) => v[*start..start + len].to_vec(),
            Pick::Rows(s) => {
                let mut out = vec![0i64; s.len()];
                vec64::take_i64(kernels(), v, s, &mut out);
                out
            }
        }
    }

    fn nulls(&self, validity: Option<&crate::core::columnar::bits::Validity>) -> Option<Vec<bool>> {
        let v = validity?;
        let nulls: Vec<bool> = match self {
            // (A batch starts at a multiple of 64 rows.)
            Pick::Range(start, len) if start % 64 == 0 => {
                let mut nulls = vec![false; *len];
                vec64::clear_bits(kernels(), &v.words[start / 64..], &mut nulls);
                nulls
            }
            Pick::Range(start, len) => (*start..start + len).map(|i| !v.is_valid(i)).collect(),
            Pick::Rows(s) => s.iter().map(|i| !v.is_valid(*i as usize)).collect(),
        };
        (vec64::count_true(kernels(), &nulls) > 0).then_some(nulls)
    }
}

/// A row group's chunks as a scan's workers share them: the bytes, and what
/// cannot be read in parts, made by the first who asks.
struct Opened {
    /// The rows (a bit each) the group does not give.
    gone: Option<Arc<Vec<u64>>>,
    /// Per column its values' chunk, then its NULL flags'.
    bufs: Vec<Option<Arc<Bytes>>>,
    ints: Vec<Mutex<Option<Option<Arc<Ints>>>>>,
    dicts: Vec<Mutex<Option<Arc<StrVec>>>>,
    whole: Vec<Mutex<Option<Arc<Col>>>>,
}

/// A chunk's integers and which of them are values.
type Ints = (Vec<i64>, Option<crate::core::columnar::bits::Validity>);

/// What `slot` holds, made first if it is empty.
fn once<T: Clone>(slot: &Mutex<Option<T>>, make: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(v) = &*slot {
        return Ok(v.clone());
    }
    let v = make()?;
    *slot = Some(v.clone());
    Ok(v)
}

/// Rows `from..from + n` of a chunk's integers.
#[derive(Clone)]
struct Raw {
    all: Arc<Ints>,
    from: usize,
    n: usize,
    /// Of these rows.
    validity: Option<crate::core::columnar::bits::Validity>,
}

impl Raw {
    fn parts(&self) -> (&[i64], Option<&crate::core::columnar::bits::Validity>) {
        (&self.all.0[self.from..self.from + self.n], self.validity.as_ref())
    }
}

/// A dictionary text chunk: its values, shared by every batch cut from it,
/// and the reader of its codes.
type Text<'b> = (Arc<StrVec>, chunk::DictReader<'b>);

/// Whether wanted column `j` is dictionary text, its chunk opened into
/// `texts[j]` the first time it is asked.
fn open_text<'b>(
    table: &TableMeta,
    cols: &[usize],
    opened: &'b Opened,
    (from, n): (usize, usize),
    j: usize,
    tried: &mut [bool],
    texts: &mut [Option<Text<'b>>],
) -> Result<bool, String> {
    if !tried[j] {
        tried[j] = true;
        let f = &table.fields[cols[j]];
        let err = |e: String| format!("{}.{}: {e}", table.name, f.name);
        if f.ty == Ty::Str
            && let Some(bytes) = &opened.bufs[j]
        {
            let mut slot = opened.dicts[j].lock().unwrap_or_else(|e| e.into_inner());
            if let Some((values, r)) = chunk::DictReader::open(bytes, slot.is_none()).map_err(err)?
                && r.size() > 0
            {
                if slot.is_none()
                    && let Data::Str(s) = from_chunk_owned(values, f.class, f.ty, &f.db, f.scale)?.data
                {
                    *slot = Some(Arc::new(s));
                }
                texts[j] = slot.clone().map(|values| (values, r.window(from, n)));
            }
        }
    }
    Ok(texts[j].is_some())
}

/// Asks for the chunks of a group's columns that were never read here, all
/// at once: read from a cold disk one after the other, each waits for its
/// own pages. (`RDB_COLUMNAR_AHEAD=0`: not asked.)
fn ahead(table: &TableMeta, cols: &[usize], seg: &KeptSegment, g: &super::plan::TableGroup) {
    #[cfg(target_os = "linux")]
    {
        static ON: std::sync::LazyLock<bool> =
            std::sync::LazyLock::new(|| !std::env::var("RDB_COLUMNAR_AHEAD").is_ok_and(|v| v.trim() == "0"));
        if g.made.is_some() || !*ON {
            return;
        }
        for &c in cols {
            let Some(k) = g.fields.iter().position(|f| *f == table.fields[c].write_order) else { continue };
            let m = &g.columns[k];
            if g.tail_chunk(m).is_some() {
                continue;
            }
            let at = g.seg_offset + m.offset as u64;
            if !seg.unchecked(at) {
                continue;
            }
            let Some(b) = seg.io.try_borrow_range(at, m.len as usize) else { return };
            let bytes: &[u8] = b.as_slice();
            let start = bytes.as_ptr() as usize & !4095;
            let len = bytes.as_ptr() as usize + bytes.len() - start;
            // SAFETY: the range lies in the mapping `b` borrows; the call
            // only asks the kernel to read it.
            unsafe { libc::madvise(start as *mut libc::c_void, len, libc::MADV_WILLNEED) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (table, cols, seg, g);
}

/// The chunks of a row group's columns `cols`, each checked the first time
/// it is read.
fn open_group(
    table: &TableMeta,
    cols: &[usize],
    seg: &KeptSegment,
    g: &super::plan::TableGroup,
    ctx: &Ctx,
) -> Result<Opened, String> {
    let mut bufs = Vec::with_capacity(cols.len());
    ahead(table, cols, seg, g);
    for &c in cols {
        let Some(k) = g.fields.iter().position(|f| *f == table.fields[c].write_order) else {
            // A column added after the group was made.
            bufs.push(None);
            continue;
        };
        let m = &g.columns[k];
        if let Some(made) = &g.made {
            let at = m.offset as usize;
            bufs.push(Some(Arc::new(Bytes::Read(made[at..at + m.len as usize].to_vec()))));
            continue;
        }
        // A column added after the group was made, with a value for its rows.
        if let Some(chunk) = g.tail_chunk(m) {
            bufs.push(Some(Arc::new(Bytes::Read(chunk.to_vec()))));
            continue;
        }
        let at = g.seg_offset + m.offset as u64;
        let bytes = match seg.io.try_borrow_range(at, m.len as usize) {
            Some(b) => Bytes::Map(b),
            None => {
                let mut v = vec![0u8; m.len as usize];
                let mut read = [(at, v.as_mut_slice())];
                if !seg.io.try_read_vectored_sync(&mut read) {
                    ctx.handle
                        .block_on(seg.io.read_vectored(&mut read))
                        .map_err(|e| format!("reading row groups: {e}"))?;
                }
                Bytes::Read(v)
            }
        };
        if seg.unchecked(at) {
            chunk::verify(&bytes).map_err(|e| format!("{}.{}: {e}", table.name, table.fields[c].name))?;
            seg.checked(at);
        }
        bufs.push(Some(Arc::new(bytes)));
    }
    fn slots<T>(n: usize) -> Vec<Mutex<Option<T>>> {
        (0..n).map(|_| Mutex::new(None)).collect()
    }
    Ok(Opened { gone: g.gone.clone(), bufs, ints: slots(cols.len()), dicts: slots(cols.len()), whole: slots(cols.len()) })
}

/// Part of a row group: rows `from..from + n`.
#[derive(Clone, Copy)]
struct Part {
    group: usize,
    from: usize,
    n: usize,
}

/// Fewer rows than this are not worth a worker of their own.
const PART: usize = 4 * MORSEL;

/// The row groups `live` cut so that a small table too has work for every
/// worker; groups enough for all stay whole.
fn parts(live: &[&super::plan::TableGroup], cut: bool) -> Vec<Part> {
    let want = if cut && live.len() < threads() * 2 { (threads() * 3).div_ceil(live.len().max(1)) } else { 1 };
    let mut out = Vec::with_capacity(live.len() * want);
    for (group, g) in live.iter().enumerate() {
        let rows = g.rows as usize;
        let step = rows.div_ceil(want).max(PART).next_multiple_of(MORSEL);
        (0..rows).step_by(step).for_each(|from| out.push(Part { group, from, n: step.min(rows - from) }));
    }
    out
}

/// Leaves in `m` the bits that `with` has too.
fn and(m: &mut [u64], with: &[u64]) {
    m.iter_mut().zip(with).for_each(|(a, b)| *a &= b);
}

/// Leaves in `part`, the bits of the rows from `start` on, those of the rows
/// `at` that `held` has a bit for.
fn only(part: &mut [u64], start: usize, at: &[u32], held: &[u64]) {
    part.fill(0);
    for (i, r) in at.iter().enumerate() {
        let r = *r as usize - start;
        part[r / 64] |= (held[i / 64] >> (i % 64) & 1) << (r % 64);
    }
}

/// A key test of a scan: rows whose key the join above has none of leave
/// `mask` and are not read further. One that lets most rows by is given up.
#[allow(clippy::too_many_arguments)]
fn key_test(
    t: &KeyTest,
    table: &TableMeta,
    cols: &[usize],
    readers: &[Option<chunk::IntReader<'_>>],
    raw: &mut Vec<Option<Raw>>,
    decode_raw: &mut impl FnMut(usize, &mut Vec<Option<Raw>>) -> Result<bool, String>,
    n: usize,
    m: &mut [u64],
    holds: &mut [u64],
) -> Result<(), String> {
    if readers[t.col].is_none() && !decode_raw(t.col, raw)? {
        return Ok(());
    }
    let (mut tried, mut kept) = (0u32, 0u32);
    let mut buf: Vec<i64> = Vec::new();
    for start in (0..n).step_by(MORSEL) {
        let len = MORSEL.min(n - start);
        let part = &mut m[start / 64..(start + len).div_ceil(64)];
        let before: u32 = part.iter().map(|w| w.count_ones()).sum();
        if before == 0 {
            continue;
        }
        // Few rows left of these: theirs alone.
        if (before as usize) * 8 < len
            && let Some(r) = &readers[t.col]
            && r.validity().is_none()
        {
            let mut at: Vec<u32> = Vec::with_capacity(before as usize);
            vec64::positions(kernels(), part, len, &mut at);
            at.iter_mut().for_each(|i| *i += start as u32);
            buf.clear();
            r.gather(&at, &mut buf).map_err(|e| format!("{}.{}: {e}", table.name, table.fields[cols[t.col]].name))?;
            let held = &mut holds[..at.len().div_ceil(64)];
            t.table.contains(&buf, held);
            only(part, start, &at, held);
            continue;
        }
        // Asked once a run, and then of its rows.
        if let Some(r) = &readers[t.col]
            && r.has_runs()
        {
            r.by_run(start, len, holds, |keys, held| t.table.contains(keys, held));
            and(part, &holds[..part.len()]);
            if let Some(val) = r.validity() {
                and(part, &val.words[start / 64..]);
            }
            tried += before;
            kept += part.iter().map(|w| w.count_ones()).sum::<u32>();
            if tried >= 4 * MORSEL as u32 && kept > tried / 4 * 3 {
                break;
            }
            continue;
        }
        let (keys, validity) = match &readers[t.col] {
            Some(r) => {
                r.range(start, len, &mut buf).map_err(|e| format!("{}.{}: {e}", table.name, table.fields[cols[t.col]].name))?;
                (&buf[..], r.validity())
            }
            None => {
                let (v, validity) = raw[t.col].as_ref().unwrap().parts();
                (&v[start..start + len], validity)
            }
        };
        t.table.contains(keys, &mut holds[..part.len()]);
        and(part, &holds[..part.len()]);
        if let Some(val) = validity {
            and(part, &val.words[start / 64..]);
        }
        tried += before;
        kept += part.iter().map(|w| w.count_ones()).sum::<u32>();
        if tried >= 4 * MORSEL as u32 && kept > tried / 4 * 3 {
            break;
        }
    }
    Ok(())
}

/// Whether a key test is worth making before the filter's dearer parts: the
/// join has few of the keys there are between its smallest and largest.
fn picky(t: &KeyTest) -> bool {
    t.table.range().is_some_and(|(lo, hi)| (hi as i128 - lo as i128 + 1) >= t.table.len() as i128 * 8)
}

/// One part of a row group of a scan: its wanted chunks filtered, and
/// the rows that pass handed to `sink` a batch at a time.
#[allow(clippy::too_many_arguments)]
fn scan_group(
    table: &TableMeta,
    cols: &[usize],
    conjuncts: &[BE],
    tests: &[KeyTest],
    emit: &[(usize, crate::core::db_type::DbType)],
    opened: &Opened,
    (from, n): (usize, usize),
    sink: &mut Sink<'_>,
) -> Result<(), String> {
    let bufs = &opened.bufs;
    // Integer-like columns, decoded to their stored
    // integers (the filter's constants were brought to those).
    let mut raw: Vec<Option<Raw>> = vec![None; cols.len()];
    let mut raw_tried = vec![false; cols.len()];
    let mut decode_raw = |j: usize, raw: &mut Vec<Option<Raw>>| -> Result<bool, String> {
        if !raw_tried[j] {
            raw_tried[j] = true;
            let f = &table.fields[cols[j]];
            if matches!(f.ty, Ty::Int | Ty::Date | Ty::Ts | Ty::Dec(_)) && f.scale <= DEC_SCALE
                && let Some(bytes) = &bufs[j]
            {
                let all = once(&opened.ints[j], || {
                    let v = chunk::decode_ints(bytes).map_err(|e| format!("{}.{}: {e}", table.name, f.name))?;
                    Ok(v.map(Arc::new))
                })?;
                raw[j] = all.map(|all| Raw { from, n, validity: all.1.as_ref().map(|v| v.window(from, n)), all });
            }
        }
        Ok(raw[j].is_some())
    };
    // Integer columns that can be read a range or a row at a time
    // (frame-of-reference, dictionary, plain): filtered a morsel at a time
    // and gathered at the rows that pass, never decoded whole.
    let mut readers: Vec<Option<chunk::IntReader<'_>>> = Vec::with_capacity(cols.len());
    for (j, &c) in cols.iter().enumerate() {
        let f = &table.fields[c];
        let ok = matches!(f.ty, Ty::Int | Ty::Date | Ty::Ts | Ty::Dec(_)) && f.scale <= DEC_SCALE;
        readers.push(match &bufs[j] {
            Some(bytes) if ok => chunk::IntReader::open(bytes)
                .map_err(|e| format!("{}.{}: {e}", table.name, f.name))?
                .map(|r| r.window(from, n)),
            _ => None,
        });
    }
    // Doubles the same way.
    let mut floats: Vec<Option<chunk::FloatReader<'_>>> = Vec::with_capacity(cols.len());
    for (j, &c) in cols.iter().enumerate() {
        let f = &table.fields[c];
        floats.push(match &bufs[j] {
            Some(bytes) if f.ty == Ty::F64 => chunk::FloatReader::open(bytes)
                .map_err(|e| format!("{}.{}: {e}", table.name, f.name))?
                .map(|r| r.window(from, n)),
            _ => None,
        });
    }
    // The filter's stored-integer comparisons, as a mask of a bit a row.
    let words = n.div_ceil(64);
    let all = || {
        let mut m = vec![0u64; words];
        pack::fill_ones(&mut m, n);
        m
    };
    // (A part starts at a multiple of 64 rows.)
    let mut mask: Option<Vec<u64>> = opened.gone.as_ref().map(|gone| {
        let mut m = all();
        m.iter_mut().zip(&gone[from / 64..]).for_each(|(m, g)| *m &= !g);
        m
    });
    let mut holds = vec![0u64; words];
    let mut rest: Vec<&BE> = Vec::new();
    let mut pairs: Vec<(usize, super::expr::Cmp, usize)> = Vec::new();
    for c in conjuncts {
        match raw_pred(c, table, cols) {
            Some(RawPred::Never) => {
                mask = Some(vec![0u64; words]);
            }
            Some(RawPred::Always) => {}
            Some(RawPred::Cmp { col, op, k }) if readers[col].is_some() => {
                let r = readers[col].as_ref().expect("checked above");
                let m = mask.get_or_insert_with(all);
                r.compare(op.kernel(), k, &mut holds).map_err(|e| format!("{}.{}: {e}", table.name, table.fields[cols[col]].name))?;
                and(m, &holds);
                if let Some(val) = r.validity() {
                    and(m, &val.words);
                }
            }
            Some(RawPred::Cmp { col, op, k }) if decode_raw(col, &mut raw)? => {
                let (v, validity) = raw[col].as_ref().unwrap().parts();
                let m = mask.get_or_insert_with(all);
                vec64::compare(kernels(), v, op.kernel(), k, &mut holds);
                and(m, &holds);
                if let Some(val) = validity {
                    and(m, &val.words);
                }
            }
            _ => {
                // Two integer columns of one scale, compared row by row.
                if let super::expr::K::Cmp(op, l, r) = &c.k
                    && let (super::expr::K::Col(i), super::expr::K::Col(j)) = (&l.k, &r.k)
                    && readers[*i].is_some()
                    && readers[*j].is_some()
                    && table.fields[cols[*i]].ty == table.fields[cols[*j]].ty
                    && (l.ty, r.ty) == (table.fields[cols[*i]].ty, table.fields[cols[*j]].ty)
                    && table.fields[cols[*i]].scale == table.fields[cols[*j]].scale
                {
                    pairs.push((*i, *op, *j));
                    continue;
                }
                rest.push(c)
            }
        }
    }
    // What the joins above leave, where that is little; then two columns
    // compared, at the rows still in question where they are few.
    for t in tests.iter().filter(|t| picky(t)) {
        key_test(t, table, cols, &readers, &mut raw, &mut decode_raw, n, mask.get_or_insert_with(all), &mut holds)?;
    }
    for (i, op, j) in pairs {
        let (a, b) = (readers[i].as_ref().expect("checked above"), readers[j].as_ref().expect("checked above"));
        let m = mask.get_or_insert_with(all);
        let err = |e: String| format!("{}: {e}", table.name);
        let (mut x, mut y, mut at) = (Vec::new(), Vec::new(), Vec::new());
        for start in (0..n).step_by(MORSEL) {
            let len = MORSEL.min(n - start);
            let part = &mut m[start / 64..(start + len).div_ceil(64)];
            let left: u32 = part.iter().map(|w| w.count_ones()).sum();
            if left == 0 {
                continue;
            }
            for val in [a.validity(), b.validity()].into_iter().flatten() {
                and(part, &val.words[start / 64..]);
            }
            if (left as usize) * 8 < len {
                at.clear();
                vec64::positions(kernels(), part, len, &mut at);
                at.iter_mut().for_each(|i| *i += start as u32);
                x.clear();
                y.clear();
                a.gather(&at, &mut x).map_err(err)?;
                b.gather(&at, &mut y).map_err(err)?;
                let held = &mut holds[..at.len().div_ceil(64)];
                vec64::compare_cols(kernels(), &x, op.kernel(), &y, held);
                only(part, start, &at, held);
                continue;
            }
            a.range(start, len, &mut x).map_err(err)?;
            b.range(start, len, &mut y).map_err(err)?;
            vec64::compare_cols(kernels(), &x, op.kernel(), &y, &mut holds[..part.len()]);
            and(part, &holds[..part.len()]);
        }
    }
    // Doubles compared with a constant.
    let mut fbuf: Vec<f64> = Vec::new();
    let mut at: Vec<u32> = Vec::new();
    let mut undone: Vec<&BE> = Vec::with_capacity(rest.len());
    for c in rest {
        let super::expr::K::Cmp(op, l, r) = &c.k else {
            undone.push(c);
            continue;
        };
        let (super::expr::K::Col(j), super::expr::K::Lit(Scalar::F64(k))) = (&l.k, &r.k) else {
            undone.push(c);
            continue;
        };
        let Some(r) = floats[*j].as_ref().filter(|_| !k.is_nan()) else {
            undone.push(c);
            continue;
        };
        let err = |e: String| format!("{}.{}: {e}", table.name, table.fields[cols[*j]].name);
        let m = mask.get_or_insert_with(all);
        for start in (0..n).step_by(MORSEL) {
            let len = MORSEL.min(n - start);
            let part = &mut m[start / 64..(start + len).div_ceil(64)];
            let left: usize = part.iter().map(|w| w.count_ones() as usize).sum();
            if left == 0 {
                continue;
            }
            if left * 8 < len {
                at.clear();
                vec64::positions(kernels(), part, len, &mut at);
                at.iter_mut().for_each(|i| *i += start as u32);
                r.gather(&at, &mut fbuf).map_err(err)?;
                let held = &mut holds[..at.len().div_ceil(64)];
                floats::compare(kernels(), &fbuf, op.kernel(), *k, held);
                only(part, start, &at, held);
            } else {
                r.range(start, len, &mut fbuf).map_err(err)?;
                floats::compare(kernels(), &fbuf, op.kernel(), *k, &mut holds[..part.len()]);
                and(part, &holds[..part.len()]);
            }
            if let Some(val) = r.validity() {
                and(part, &val.words[start / 64..]);
            }
        }
    }
    let rest = undone;
    // A conjunct over one dictionary-coded text column: decided once
    // per distinct value, then looked up by each row's code.
    let mut texts: Vec<Option<Text<'_>>> = cols.iter().map(|_| None).collect();
    let mut text_tried = vec![false; cols.len()];
    let mut later: Vec<&BE> = Vec::with_capacity(rest.len());
    for c in rest {
        let mut used = Vec::new();
        c.columns(&mut used);
        let [j] = used[..] else {
            later.push(c);
            continue;
        };
        if !open_text(table, cols, opened, (from, n), j, &mut text_tried, &mut texts)? {
            later.push(c);
            continue;
        }
        let f = &table.fields[cols[j]];
        let (values, r) = texts[j].as_ref().expect("opened above");
        let e = c.remap(&|_| 0);
        let one = |data: Data, n: usize| Batch::new(vec![Col { ty: f.ty, db: f.db.clone(), data, nulls: None }], n);
        let pass = mask_of(&*eval_col(&e, &one(Data::Str((**values).clone()), values.len()))?)?;
        let null_pass = r.validity().is_some() && {
            let nb = Batch::new(vec![Col::repeat(&Scalar::Null, f.ty, f.db.clone(), 1)], 1);
            mask_of(&*eval_col(&e, &nb)?)?[0]
        };
        let m = mask.get_or_insert_with(all);
        for start in (0..n).step_by(MORSEL) {
            let len = MORSEL.min(n - start);
            let part = &mut m[start / 64..(start + len).div_ceil(64)];
            if part.iter().all(|w| *w == 0) {
                continue;
            }
            let codes = r.range(start, len).map_err(|e| format!("{}.{}: {e}", table.name, f.name))?;
            for (w, (m, codes)) in part.iter_mut().zip(codes.chunks(64)).enumerate() {
                let mut bits = codes.iter().enumerate().fold(0u64, |b, (i, c)| b | (pass[*c as usize] as u64) << i);
                if let Some(v) = r.validity() {
                    let v = v.words[start / 64 + w];
                    bits = (bits & v) | if null_pass { !v } else { 0 };
                }
                *m &= bits;
            }
        }
    }
    // One over a text column of its own strings: the chunk's at once, as
    // they lie, where most rows are still in question.
    let mut whole: Vec<Option<Col>> = vec![None; cols.len()];
    let mut rest: Vec<&BE> = Vec::with_capacity(later.len());
    for c in later {
        let mut used = Vec::new();
        c.columns(&mut used);
        let left = mask.as_ref().map_or(n, |m| m.iter().map(|w| w.count_ones() as usize).sum());
        let [j] = used[..] else {
            rest.push(c);
            continue;
        };
        let f = &table.fields[cols[j]];
        // An id looked for (`id = '…'`, a text or a uuid): each value is
        // compared where the decoded chunk holds it; no column is made of
        // the rows first.
        if let super::expr::K::Cmp(super::expr::Cmp::Eq, l, r) = &c.k
            && let (super::expr::K::Col(_), super::expr::K::Lit(Scalar::Str(key))) = (&l.k, &r.k)
            && matches!(f.ty, Ty::Str | Ty::Raw(_))
            && l.ty == f.ty
            && !padded(&l.db)
            && !padded(&r.db)
            && opened.bufs[j].is_some()
        {
            let stored = whole_all(table, cols, opened, j, from + n)?;
            if let Data::Str(values) = &stored.data
                && values.len() >= from + n
            {
                let m = mask.get_or_insert_with(all);
                // (Ids made in time order share their first bytes: the last
                // byte tells most rows apart.)
                let (len, last) = (key.len(), key.last().copied());
                for (w, word) in m.iter_mut().enumerate() {
                    let mut left = *word;
                    let mut keep = 0u64;
                    while left != 0 {
                        let bit = left.trailing_zeros() as usize;
                        left &= left - 1;
                        let i = from + w * 64 + bit;
                        let value = values.get(i);
                        if value.len() == len && value.last().copied() == last && value == &key[..] && !stored.nulls.as_ref().is_some_and(|nulls| nulls[i]) {
                            keep |= 1 << bit;
                        }
                    }
                    *word = keep;
                }
                continue;
            }
        }
        if f.ty != Ty::Str || left < n / 4 {
            rest.push(c);
            continue;
        }
        if whole[j].is_none() {
            whole[j] = Some(whole_part(table, cols, opened, (from, n), j)?);
        }
        let one = Batch::new(vec![whole[j].take().expect("just set")], n);
        let pass = mask_of(&*eval_col(&c.remap(&|_| 0), &one)?)?;
        whole[j] = one.cols.into_iter().next();
        let m = mask.get_or_insert_with(all);
        for (w, pass) in m.iter_mut().zip(pass.chunks(64)) {
            *w &= pass.iter().enumerate().fold(0u64, |b, (i, p)| b | (*p as u64) << i);
        }
    }
    for t in tests.iter().filter(|t| !picky(t)) {
        key_test(t, table, cols, &readers, &mut raw, &mut decode_raw, n, mask.get_or_insert_with(all), &mut holds)?;
    }
    let sel: Option<Vec<u32>> = mask.filter(|m| m.iter().map(|w| w.count_ones() as usize).sum::<usize>() < n).map(|m| {
        let mut s = Vec::new();
        vec64::positions(kernels(), &m, n, &mut s);
        s
    });
    let rows = sel.as_ref().map_or(n, |s| s.len());
    if rows == 0 {
        return Ok(());
    }
    let pred = match &rest[..] {
        [] => None,
        [one] => Some((*one).clone()),
        _ => Some(BE::new(super::expr::K::And(rest.into_iter().cloned().collect()), Ty::Bool)),
    };
    // Columns none of the readers above take, decoded whole; none that only
    // the mask was made from.
    let mut wanted = vec![false; cols.len()];
    emit.iter().for_each(|(i, _)| wanted[*i] = true);
    let mut used = Vec::new();
    pred.iter().for_each(|p| p.columns(&mut used));
    used.iter().for_each(|i| wanted[*i] = true);
    for j in 0..cols.len() {
        if !wanted[j]
            || whole[j].is_some()
            || readers[j].is_some()
            || floats[j].is_some()
            || open_text(table, cols, opened, (from, n), j, &mut text_tried, &mut texts)?
            || decode_raw(j, &mut raw)?
        {
            continue;
        }
        whole[j] = Some(whole_part(table, cols, opened, (from, n), j)?);
    }
    // Text goes on as where it lies: whoever needs the strings reads them.
    let lie: Vec<Option<Arc<StrVec>>> = whole
        .iter_mut()
        .map(|c| match &mut c.as_mut()?.data {
            Data::Str(v) => Some(Arc::new(std::mem::take(v))),
            _ => None,
        })
        .collect();
    let mut buf: Vec<i64> = Vec::new();
    let mut near: Vec<u32> = Vec::new();
    // A count of rows needs no batches of them.
    let step = if cols.is_empty() { rows } else { MORSEL };
    for k in (0..rows).step_by(step) {
        let len = step.min(rows - k);
        let pick = match &sel {
            Some(s) => Pick::Rows(&s[k..k + len]),
            None => Pick::Range(k, len),
        };
        // Rows that lie close together are read as the range they span and
        // picked from it; `near` is each one's place there.
        let mut span = None;
        if let Pick::Rows(s) = &pick {
            let (first, last) = (s[0], s[len - 1]);
            if (last - first) as usize <= len * 4 {
                near.clear();
                near.extend(s.iter().map(|i| i - first));
                span = Some((first as usize, (last - first) as usize + 1));
            }
        }
        let mut out = Vec::with_capacity(cols.len());
        for (j, &c) in cols.iter().enumerate() {
            let f = &table.fields[c];
            if !wanted[j] {
                out.push(Col { ty: f.ty, db: f.db.clone(), data: Data::empty(f.ty, 0), nulls: None });
                continue;
            }
            let err = |e: String| format!("{}.{}: {e}", table.name, f.name);
            let (data, nulls) = if let Some(r) = &readers[j] {
                let v = match (&pick, span) {
                    (Pick::Range(start, len), _) => {
                        let mut v = Vec::with_capacity(*len);
                        r.range(*start, *len, &mut v).map_err(err)?;
                        v
                    }
                    (Pick::Rows(_), Some((first, n))) => {
                        r.range(first, n, &mut buf).map_err(err)?;
                        // SAFETY: the kernel writes every value.
                        unsafe { vec64::written(near.len(), |out| vec64::take_i64(kernels(), &buf, &near, out)) }
                    }
                    (Pick::Rows(s), None) => {
                        let mut v = Vec::with_capacity(s.len());
                        r.gather(s, &mut v).map_err(err)?;
                        v
                    }
                };
                (int_data(v, f), pick.nulls(r.validity()))
            } else if let Some(r) = &floats[j] {
                let mut v = Vec::with_capacity(len);
                match (&pick, span) {
                    (Pick::Range(start, len), _) => r.range(*start, *len, &mut v).map_err(err)?,
                    (Pick::Rows(_), Some((first, n))) => {
                        r.range(first, n, &mut fbuf).map_err(err)?;
                        v.extend(near.iter().map(|i| fbuf[*i as usize]));
                    }
                    (Pick::Rows(s), None) => r.gather(s, &mut v).map_err(err)?,
                }
                (Data::F64(v), pick.nulls(r.validity()))
            } else if let Some((values, r)) = &texts[j] {
                let codes = match (&pick, span) {
                    (Pick::Range(start, len), _) => r.range(*start, *len).map_err(err)?,
                    (Pick::Rows(_), Some((first, n))) => {
                        let all = r.range(first, n).map_err(err)?;
                        // SAFETY: the kernel writes every value.
                        unsafe { vec64::written(near.len(), |out| vec64::take_u32(kernels(), &all, &near, out)) }
                    }
                    (Pick::Rows(s), None) => r.gather(s).map_err(err)?,
                };
                (Data::Str(StrVec::coded(values.clone(), codes)), pick.nulls(r.validity()))
            } else if let Some(v) = &raw[j] {
                let (v, validity) = v.parts();
                (int_data(pick.of(v), f), pick.nulls(validity))
            } else {
                let col = whole[j].as_ref().expect("every column is read one way");
                if let Some(text) = &lie[j] {
                    let (v, nulls) = match &pick {
                        Pick::Range(start, len) => (
                            StrVec::views(text, *start as u32..(start + len) as u32),
                            col.nulls.as_ref().map(|n| n[*start..start + len].to_vec()),
                        ),
                        Pick::Rows(s) => (
                            StrVec::views(text, s.iter().copied()),
                            col.nulls.as_ref().map(|n| s.iter().map(|i| n[*i as usize]).collect()),
                        ),
                    };
                    let nulls = nulls.filter(|n: &Vec<bool>| n.contains(&true));
                    out.push(Col { ty: f.ty, db: f.db.clone(), data: Data::Str(v), nulls });
                    continue;
                }
                out.push(match &pick {
                    Pick::Range(start, len) => col.slice(*start, *len),
                    Pick::Rows(s) => col.gather(s),
                });
                continue;
            };
            out.push(Col { ty: f.ty, db: f.db.clone(), data, nulls });
        }
        // (Not `Batch::new`: the columns not wanted are empty.)
        let b = Batch { cols: out, rows: len };
        let mut hand_on = |b: Batch| if b.rows > 0 { sink(b) } else { Ok(()) };
        match &pred {
            Some(p) => in_halves(b, p.widens(), &|b| passes(b, p), &mut |b, pass| hand_on(emitted(b, emit).filter(&pass)))?,
            None => hand_on(emitted(b, emit))?,
        }
    }
    Ok(())
}

/// Rows `from..from + n` of column `j`'s chunk, decoded whole by the first
/// part of the group that asks.
fn whole_part(table: &TableMeta, cols: &[usize], opened: &Opened, (from, n): (usize, usize), j: usize) -> Result<Col, String> {
    let f = &table.fields[cols[j]];
    let bytes = &opened.bufs[j];
    let all = whole_all(table, cols, opened, j, from + n)?;
    // (A group without the column: as many NULLs as the first asked for.)
    if bytes.is_none() && all.len() < from + n {
        return Ok(Col::repeat(&Scalar::Null, f.ty, f.db.clone(), n));
    }
    Ok(all.slice(from, n))
}

/// Column `j` of the group, decoded once for every part of it that asks.
fn whole_all(table: &TableMeta, cols: &[usize], opened: &Opened, j: usize, most: usize) -> Result<Arc<Col>, String> {
    let f = &table.fields[cols[j]];
    let bytes = &opened.bufs[j];
    let rows = match bytes {
        Some(b) => chunk::header(b).map(|h| h.rows),
        None => Ok(most),
    };
    once(&opened.whole[j], || whole_col(f, bytes, rows?).map(Arc::new)).map_err(|e| format!("{}.{}: {e}", table.name, f.name))
}

/// A chunk decoded whole; a group without the column has NULLs.
fn whole_col(f: &super::plan::FieldMeta, bytes: &Option<Arc<Bytes>>, n: usize) -> Result<Col, String> {
    Ok(match bytes {
        // Text stays where it is.
        Some(bytes) if f.ty == Ty::Str && let Some((offsets, at, validity)) = chunk::text_layout(bytes)? => {
            let nulls = validity.map(|v| (0..v.rows).map(|i| !v.is_valid(i)).collect::<Vec<bool>>());
            let data = Data::Str(StrVec::lent(offsets, bytes.clone(), at.start, at.end));
            Col { ty: f.ty, db: f.db.clone(), data, nulls: nulls.filter(|n| n.contains(&true)) }
        }
        Some(bytes) => from_chunk_owned(chunk::decode_checked(bytes)?, f.class, f.ty, &f.db, f.scale)?,
        None => Col::repeat(&Scalar::Null, f.ty, f.db.clone(), n),
    })
}

/// A column's stored integers as the engine's: a DECIMAL at its own scale.
fn int_data(v: Vec<i64>, f: &super::plan::FieldMeta) -> Data {
    if matches!(f.ty, Ty::Dec(_)) { Data::D64(v, f.scale) } else { Data::I64(v) }
}

fn flatten_and(e: &BE, out: &mut Vec<BE>) {
    match &e.k {
        super::expr::K::And(parts) => parts.iter().for_each(|p| flatten_and(p, out)),
        _ => out.push(e.clone()),
    }
}

/// A conjunct the scan evaluates on a column's stored integers.
enum RawPred {
    /// `cols[col] op k`, `k` at the column's stored scale.
    Cmp { col: usize, op: super::expr::Cmp, k: i64 },
    Never,
    Always,
}

fn raw_pred(e: &BE, table: &TableMeta, cols: &[usize]) -> Option<RawPred> {
    use super::expr::{Cmp, K};
    let K::Cmp(op, l, r) = &e.k else { return None };
    let (K::Col(i), K::Lit(s)) = (&l.k, &r.k) else { return None };
    let f = &table.fields[*cols.get(*i)?];
    if l.ty != f.ty {
        return None;
    }
    let op = *op;
    let k: i128 = match (f.ty, s) {
        (Ty::Int | Ty::Date | Ty::Ts, Scalar::Int(v)) => *v as i128,
        (Ty::Dec(_), Scalar::Dec(v)) => {
            if f.scale > DEC_SCALE {
                return None;
            }
            let m = 10i128.pow(DEC_SCALE - f.scale);
            let (q, rem) = (v.div_euclid(m), v.rem_euclid(m));
            let exact = rem == 0;
            // x * m OP v, for the stored integer x.
            match op {
                Cmp::Eq if !exact => return Some(RawPred::Never),
                Cmp::Ne if !exact => return Some(RawPred::Always),
                Cmp::Lt | Cmp::Ge if !exact => q + 1,
                _ => q,
            }
        }
        _ => return None,
    };
    let k = i64::try_from(k).ok()?;
    Some(RawPred::Cmp { col: *i, op, k })
}

/// The least and the greatest value of the scan's column `i` in a group,
/// where its statistics say: a DECIMAL's at the engine's scale.
fn int_range(i: usize, g: &crate::core::columnar::group::GroupMeta, table: &TableMeta, cols: &[usize]) -> Option<(i128, i128)> {
    let f = &table.fields[*cols.get(i)?];
    if !matches!(f.ty, Ty::Int | Ty::Dec(_) | Ty::Date | Ty::Ts) {
        return None;
    }
    let k = g.fields.iter().position(|w| *w == f.write_order)?;
    let (lo, hi) = g.columns[k].stats.int_range?;
    // Stored at the column's own places; constants are at the engine's.
    if matches!(f.ty, Ty::Dec(_)) && f.scale != DEC_SCALE {
        if f.scale > DEC_SCALE {
            return None;
        }
        let m = 10i128.pow(DEC_SCALE - f.scale);
        return Some((lo.checked_mul(m)?, hi.checked_mul(m)?));
    }
    Some((lo, hi))
}

/// Whether a group's statistics prove no row of it passes `filter`: some
/// conjunct compares a column with a constant its min and max rule out.
fn pruned(filter: &BE, g: &crate::core::columnar::group::GroupMeta, table: &TableMeta, cols: &[usize]) -> bool {
    use super::expr::Cmp;
    let range = |i: usize| int_range(i, g, table, cols);
    let constant = |s: &Scalar| -> Option<i128> {
        match s {
            Scalar::Int(v) => Some(*v as i128),
            Scalar::Dec(v) => Some(*v),
            _ => None,
        }
    };
    // A text or a uuid (an event's id, a device's): equal values are equal
    // bytes, so one outside the group's least and greatest is in no row.
    let bytes = |i: usize| -> Option<(&[u8], &[u8])> {
        let f = &table.fields[*cols.get(i)?];
        if !matches!(f.ty, Ty::Str | Ty::Raw(_)) || padded(&f.db) {
            return None;
        }
        let k = g.fields.iter().position(|w| *w == f.write_order)?;
        let (lo, hi) = g.columns[k].stats.byte_range.as_ref()?;
        Some((lo.as_slice(), hi.as_slice()))
    };
    let outside = |i: usize, s: &Scalar| -> bool {
        match (bytes(i), s) {
            (Some((lo, hi)), Scalar::Str(k)) => k.as_slice() < lo || k.as_slice() > hi,
            _ => false,
        }
    };
    let rules_out = |e: &BE| -> bool {
        match &e.k {
            K::Cmp(c, l, r) => {
                let (K::Col(i), K::Lit(s)) = (&l.k, &r.k) else { return false };
                if *c == Cmp::Eq && outside(*i, s) {
                    return true;
                }
                let (Some((lo, hi)), Some(k)) = (range(*i), constant(s)) else { return false };
                match c {
                    Cmp::Eq => k < lo || k > hi,
                    Cmp::Lt => lo >= k,
                    Cmp::Le => lo > k,
                    Cmp::Gt => hi <= k,
                    Cmp::Ge => hi < k,
                    Cmp::Ne => lo == hi && lo == k,
                }
            }
            K::InList(x, list, false) => {
                let K::Col(i) = x.k else { return false };
                if !list.is_empty() && list.iter().all(|s| outside(i, s)) {
                    return true;
                }
                let Some((lo, hi)) = range(i) else { return false };
                list.iter().all(|s| constant(s).is_some_and(|k| k < lo || k > hi))
            }
            _ => false,
        }
    };
    match &filter.k {
        K::And(parts) => parts.iter().any(|p| rules_out(p) || matches!(p.k, K::And(_)) && pruned(p, g, table, cols)),
        _ => rules_out(filter),
    }
}

// ----------------------------------------------------------------- keys

/// How a key column's values are numbered from 0, each batch's alike.
#[derive(Clone)]
enum Numbers {
    /// Text by its place in a dictionary.
    Text(Arc<StrVec>),
    /// An integer by its distance from the first; there are so many.
    Int(i64, u32),
}

impl Numbers {
    fn size(&self) -> usize {
        match self {
            Numbers::Text(d) => d.len(),
            Numbers::Int(_, n) => *n as usize,
        }
    }

    fn same(&self, other: &Numbers) -> bool {
        match (self, other) {
            (Numbers::Text(a), Numbers::Text(b)) => Arc::ptr_eq(a, b),
            (Numbers::Int(a, n), Numbers::Int(b, m)) => (a, n) == (b, m),
            _ => false,
        }
    }
}

/// Combinations of key values that an array of groups has a place for.
const COMBINATIONS: usize = 1 << 14;

/// Every key column's values as small numbers, when all are dictionary text
/// or integers close together and their combinations few enough for an array
/// of them. `before` is how the last batch's were numbered: an integer
/// column's numbers are kept for as long as they reach.
#[allow(clippy::type_complexity)]
fn numbered<'a, C: AsRef<Col>>(cols: &'a [C], before: &[Numbers]) -> Option<Vec<(Numbers, std::borrow::Cow<'a, [u32]>)>> {
    let mut size = 1usize;
    cols.iter()
        .enumerate()
        .map(|(j, c)| {
            let (by, codes) = match &c.as_ref().data {
                Data::Str(v) => {
                    let (d, codes) = v.dict()?;
                    (Numbers::Text(d.clone()), std::borrow::Cow::Borrowed(codes))
                }
                Data::I64(v) if !v.is_empty() => {
                    let (mut lo, mut hi) = vec64::min_max(kernels(), v);
                    if let Some(Numbers::Int(l, n)) = before.get(j) {
                        (lo, hi) = (lo.min(*l), hi.max(*l + (*n as i64 - 1)));
                    }
                    let n = u32::try_from(hi as i128 - lo as i128 + 1).ok().filter(|n| *n as usize <= COMBINATIONS)?;
                    // SAFETY: the kernel writes every value.
                    let codes = unsafe { vec64::written(v.len(), |out| vec64::narrow(kernels(), v, lo, out)) };
                    (Numbers::Int(lo, n), std::borrow::Cow::Owned(codes))
                }
                _ => return None,
            };
            size = size.checked_mul(by.size() + 1).filter(|s| *s <= COMBINATIONS)?;
            Some((by, codes))
        })
        .collect()
}

// ----------------------------------------------------------------- join

#[allow(clippy::too_many_arguments)]
fn join(
    lb: Vec<Batch>,
    rb: Vec<Batch>,
    lshape: &[(Ty, crate::core::db_type::DbType)],
    rshape: &[(Ty, crate::core::db_type::DbType)],
    kind: JoinKind,
    lkeys: &[BE],
    rkeys: &[BE],
    residual: Option<&BE>,
) -> Result<Vec<Batch>, String> {
    // A semi, anti or left join with a small left side (customers
    // left-joined to their orders): the table is made over the left, and
    // the right side marks which of it is matched.
    let emit = if matches!(kind, JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware) {
        everything(lshape, &[])
    } else {
        everything(lshape, rshape)
    };
    let left_rows: usize = lb.iter().map(|b| b.rows).sum();
    let right_rows: usize = rb.iter().map(|b| b.rows).sum();
    let kept = Kept::default();
    if kind == JoinKind::Full || !matches!(kind, JoinKind::Inner | JoinKind::Cross) && left_rows < right_rows {
        let table = LeftTable::new(Batch::concat(lb, lshape), lkeys, kind)?;
        let mut out = try_par(rb, |b| {
            let mut out = Vec::new();
            table.take(b, rkeys, residual, &emit, &mut |b| kept.add(&mut out, b))?;
            Ok(out)
        })?;
        out.push(vec![if matches!(kind, JoinKind::Left | JoinKind::Full) { table.alone(rshape, &emit) } else { table.kept(&emit) }]);
        return Ok(out.into_iter().flatten().collect());
    }
    let right = Batch::concat(rb, rshape);
    if kind == JoinKind::Cross {
        let shape: Shape = lshape.iter().chain(rshape).cloned().collect();
        return collect(&crossing(Batch::concat(lb, lshape), right, emit), &shape);
    }
    let built = Built::new(right, rkeys)?;
    if kind == JoinKind::AntiNullAware && built.table.nulls.is_some() {
        return Ok(Vec::new());
    }
    let out = try_par(lb, |left| {
        let mut out = Vec::new();
        built.probe(left, kind, lkeys, residual, &emit, &mut some(&mut |b| kept.add(&mut out, b)))?;
        Ok(out)
    })?;
    Ok(out.into_iter().flatten().collect())
}

/// How many pairs a cross join of two batches makes.
fn every(left: &Batch, right: &Batch) -> u128 {
    left.rows as u128 * right.rows as u128
}

/// The pairs `of` of a cross join, counted along the right rows of each left
/// row in turn, handed on a lot at a time.
fn crossed(
    left: &Batch,
    right: &Batch,
    emit: &[(usize, crate::core::db_type::DbType)],
    of: std::ops::Range<u128>,
    sink: &mut Sink<'_>,
) -> Result<(), String> {
    let mut at = of.start;
    let lot = super::keys::lot(emit.len()) as u128;
    while at < of.end {
        room::check()?;
        let n = (of.end - at).min(lot) as usize;
        crate::core::cancel::turn(8 * n)?;
        let (mut li, mut ri) = (Vec::with_capacity(n), Vec::with_capacity(n));
        let (mut l, mut r) = ((at / right.rows as u128) as u32, (at % right.rows as u128) as u32);
        for _ in 0..n {
            li.push(l);
            ri.push(r);
            r += 1;
            if r as usize == right.rows {
                (l, r) = (l + 1, 0);
            }
        }
        sink(joined(left, &li, right, &ri, emit))?;
        at += n as u128;
    }
    Ok(())
}

/// A cross join of two batches, cut into pieces for the workers.
fn crossing(left: Batch, right: Batch, emit: Emit) -> Stream<'static> {
    let (left, right) = (left.shared(), right.shared());
    let all = every(&left, &right);
    let lot = super::keys::lot(emit.len()) as u128;
    let each = all.div_ceil(4096).max(1).next_multiple_of(lot);
    Stream::new(all.div_ceil(each) as usize, move |i, sink| {
        let from = i as u128 * each;
        crossed(&left, &right, &emit, from..all.min(from + each), sink)
    })
}

/// Every column of one shape and then another.
fn everything(
    left: &[(Ty, crate::core::db_type::DbType)],
    right: &[(Ty, crate::core::db_type::DbType)],
) -> Emit {
    left.iter().chain(right).enumerate().map(|(i, (_, db))| (i, db.clone())).collect()
}

/// The columns `emit` of `left`'s rows `li` beside `right`'s rows `ri`
/// ([`NONE`]: none, all NULL; on the left for every row or for no row).
fn joined(
    left: &Batch,
    li: &[u32],
    right: &Batch,
    ri: &[u32],
    emit: &[(usize, crate::core::db_type::DbType)],
) -> Batch {
    let width = left.cols.len();
    let lone = li.first() == Some(&NONE);
    let cols = emit
        .iter()
        .map(|(i, db)| {
            let c = if *i < width { if lone { left.cols[*i].gather_opt(li) } else { left.cols[*i].gather(li) } } else { right.cols[*i - width].gather_opt(ri) };
            Col { db: db.clone(), ..c }
        })
        .collect();
    Batch::new(cols, li.len())
}

/// `b`'s columns `emit` (those named once moved, not copied).
fn emitted(b: Batch, emit: &[(usize, crate::core::db_type::DbType)]) -> Batch {
    let rows = b.rows;
    let mut src: Vec<Option<Col>> = b.cols.into_iter().map(Some).collect();
    let cols = emit
        .iter()
        .enumerate()
        .map(|(n, (i, db))| {
            let again = emit[n + 1..].iter().any(|(j, _)| j == i);
            let c = if again { src[*i].clone() } else { src[*i].take() };
            Col { db: db.clone(), ..c.expect("taken at its last use") }
        })
        .collect();
    Batch::new(cols, rows)
}

/// Batches already made, as a stream of one piece each.
fn pieces_of(batches: Vec<Batch>) -> Stream<'static> {
    let slots: Vec<Mutex<Option<Batch>>> = batches.into_iter().map(|b| Mutex::new(Some(b))).collect();
    Stream::new(slots.len(), move |i, sink| {
        sink(slots[i].lock().unwrap().take().ok_or_else(|| "batch taken twice".to_string())?)
    })
}

/// Whether each pair of `left`'s row `li[i]` and `right`'s row `ri[i]`
/// meets `residual`, which reads the two sides' columns one after the
/// other: only those it names are put together.
fn meets(residual: &BE, left: &Batch, li: &[u32], right: &Batch, ri: &[u32]) -> Result<Vec<bool>, String> {
    let mut used = Vec::new();
    residual.columns(&mut used);
    let sides = left.cols.iter().map(|c| (c, li)).chain(right.cols.iter().map(|c| (c, ri)));
    let cols = sides
        .enumerate()
        .map(|(i, (c, at))| if used.contains(&i) { c.gather(at) } else { c.gather(&[]) })
        .collect();
    // (Not `Batch::new`: the columns not read are empty.)
    let pairs = Batch { cols, rows: li.len() };
    mask_of(&*eval_col(residual, &pairs)?)
}

/// The pairs a join hands on at a time: columns `emit` of them are gathered,
/// and those `residual` reads.
fn lot_of(emit: &[(usize, crate::core::db_type::DbType)], residual: Option<&BE>) -> usize {
    let mut used = Vec::new();
    if let Some(res) = residual {
        res.columns(&mut used);
    }
    super::keys::lot(emit.len() + used.len())
}

/// A batch each of whose rows may be gathered many times: once there is more
/// than a lot of them, its text is no more copied for each.
struct Repeated<'b> {
    of: &'b Batch,
    shared: std::cell::OnceCell<Batch>,
}

impl<'b> Repeated<'b> {
    fn new(of: &'b Batch) -> Repeated<'b> {
        Repeated { of, shared: Default::default() }
    }

    /// The batch to gather from; `more`: this lot is not the last.
    fn rows(&self, more: bool) -> &Batch {
        if more { self.shared.get_or_init(|| self.of.clone().shared()) } else { self.shared.get().unwrap_or(self.of) }
    }
}

/// A hash join's table over its right (build) side.
struct Built {
    right: Batch,
    table: RowTable,
    _held: room::Hold,
}

impl Built {
    fn new(right: Batch, rkeys: &[BE]) -> Result<Built, String> {
        let table = RowTable::new(&right, rkeys)?;
        let _held = room::hold(table.bytes())?;
        Ok(Built { right: right.shared(), table, _held })
    }

    /// One left batch joined to the table, its rows handed on a lot at a
    /// time (at least one, which may be empty).
    fn probe(
        &self,
        left: Batch,
        kind: JoinKind,
        lkeys: &[BE],
        residual: Option<&BE>,
        emit: &[(usize, crate::core::db_type::DbType)],
        sink: &mut Sink<'_>,
    ) -> Result<(), String> {
        let right = &self.right;
        let meeting = |left: &Batch, li: &mut Vec<u32>, ri: &mut Vec<u32>| -> Result<(), String> {
            if let Some(res) = residual
                && !li.is_empty()
            {
                keep(&meets(res, left, li, right, ri)?, li, ri);
            }
            Ok(())
        };
        match kind {
            JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware => {
                let mut test = |li: &[u32], ri: &[u32]| match residual {
                    Some(res) => meets(res, &left, li, right, ri),
                    None => Ok(vec![true; li.len()]),
                };
                let (mut kept, nulls) = self.table.any(right, &left, lkeys, &mut test)?;
                if kind != JoinKind::Semi {
                    kept.iter_mut().for_each(|k| *k = !*k);
                }
                // NOT IN of a NULL is not true, unless there is nothing to
                // be in.
                if kind == JoinKind::AntiNullAware
                    && right.rows > 0
                    && let Some(n) = &nulls
                {
                    kept.iter_mut().zip(n).for_each(|(k, n)| *k &= !n);
                }
                sink(emitted(left, emit).filter(&kept))
            }
            JoinKind::Inner if self.table.unique => {
                let Pairs { probe: mut li, build: mut ri } = self.table.pairs(right, &left, lkeys)?;
                meeting(&left, &mut li, &mut ri)?;
                if li.len() != left.rows {
                    return sink(joined(&left, &li, right, &ri, emit));
                }
                // Each left row once, in order: the left columns as they are.
                let width = left.cols.len();
                let rows = left.rows;
                let mut all = left.cols;
                all.extend(right.cols.iter().enumerate().map(|(j, c)| {
                    if emit.iter().any(|(i, _)| *i == width + j) { c.gather(&ri) } else { c.gather(&[]) }
                }));
                // (Not `Batch::new`: the columns not asked for are empty.)
                sink(emitted(Batch { cols: all, rows }, emit))
            }
            JoinKind::Inner => {
                let from = Repeated::new(&left);
                self.table.each_pairs(right, &left, lkeys, lot_of(emit, residual), &|_| false, &mut |mut li, mut ri, done| {
                    let from = from.rows(done < left.rows);
                    meeting(from, &mut li, &mut ri)?;
                    sink(joined(from, &li, right, &ri, emit))
                })?;
                Ok(())
            }
            JoinKind::Left => {
                // The row whose pairs come next, and whether it had one in
                // an earlier lot.
                let (mut at, mut had) = (0u32, false);
                let from = Repeated::new(&left);
                self.table.each_pairs(right, &left, lkeys, lot_of(emit, residual), &|_| false, &mut |mut li, mut ri, done| {
                    let from = from.rows(done < left.rows);
                    meeting(from, &mut li, &mut ri)?;
                    let done = done as u32;
                    let (mut l2, mut r2) = (Vec::with_capacity(li.len()), Vec::with_capacity(li.len()));
                    let mut k = 0;
                    while at <= done && (at as usize) < left.rows {
                        while li.get(k) == Some(&at) {
                            l2.push(at);
                            r2.push(ri[k]);
                            k += 1;
                            had = true;
                        }
                        // The rest of its pairs are still to come.
                        if at == done {
                            break;
                        }
                        if !had {
                            l2.push(at);
                            r2.push(NONE);
                        }
                        (at, had) = (at + 1, false);
                    }
                    sink(joined(from, &l2, right, &r2, emit))
                })?;
                Ok(())
            }
            JoinKind::Cross | JoinKind::Full => unreachable!(),
        }
    }

    /// [`Built::probe`] for a side that matches few rows, in one batch.
    fn probe_whole(&self, left: Batch, kind: JoinKind, lkeys: &[BE], emit: &[(usize, crate::core::db_type::DbType)]) -> Result<Batch, String> {
        // Of no row it has the columns still: what is above reads them.
        let width = left.cols.len();
        let col = |i: usize| if i < width { left.cols.get(i) } else { self.right.cols.get(i - width) };
        let shape: Vec<(Ty, crate::core::db_type::DbType)> =
            emit.iter().filter_map(|(i, db)| col(*i).map(|c| (c.ty, db.clone()))).collect();
        let mut out = Vec::new();
        self.probe(left, kind, lkeys, None, emit, &mut |b| {
            out.push(b);
            Ok(())
        })?;
        Ok(Batch::concat(out, &shape))
    }
}

/// A hash join's table over its left side, for a right side that is the
/// larger: its batches are taken one by one, by any number of workers, and
/// the left rows they match are marked.
struct LeftTable {
    left: Batch,
    table: RowTable,
    kind: JoinKind,
    /// Whether a key's first row tells of its others: only whether there is
    /// a match is asked, and the rows found together have one key.
    exact: bool,
    _held: room::Hold,
    /// The left rows with a match, where the join asks for that.
    matched: Vec<AtomicBool>,
    /// Whether the right side had any row, and any with a NULL key.
    right_rows: AtomicBool,
    right_null: AtomicBool,
}

impl LeftTable {
    fn new(left: Batch, lkeys: &[BE], kind: JoinKind) -> Result<LeftTable, String> {
        let table = RowTable::new(&left, lkeys)?;
        let matched = if kind == JoinKind::Inner { 0 } else { left.rows };
        let _held = room::hold(table.bytes() + matched)?;
        let exact = matches!(kind, JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware) && table.exact(&left);
        Ok(LeftTable {
            left: left.shared(),
            table,
            kind,
            exact,
            _held,
            matched: (0..matched).map(|_| AtomicBool::new(false)).collect(),
            right_rows: AtomicBool::new(false),
            right_null: AtomicBool::new(false),
        })
    }

    /// Takes a batch of the right side: an inner or a left join's pairs go
    /// to `sink`.
    fn take(
        &self,
        b: Batch,
        rkeys: &[BE],
        residual: Option<&BE>,
        emit: &[(usize, crate::core::db_type::DbType)],
        sink: &mut Sink<'_>,
    ) -> Result<(), String> {
        if b.rows == 0 {
            return Ok(());
        }
        let left = &self.left;
        let pairs = matches!(self.kind, JoinKind::Inner | JoinKind::Left | JoinKind::Full);
        // Written only when it changes: the line stays shared.
        let set = |flag: &AtomicBool| {
            if !flag.load(Ordering::Relaxed) {
                flag.store(true, Ordering::Relaxed);
            }
        };
        set(&self.right_rows);
        let mut lone = vec![true; if self.kind == JoinKind::Full { b.rows } else { 0 }];
        // Where only whether there is a match counts, a key's rows are
        // matched all at once: the first tells of the others.
        let known = |l: u32| self.exact && residual.is_none() && self.matched[l as usize].load(Ordering::Relaxed);
        let from = Repeated::new(&b);
        let nulls = self.table.each_pairs(left, &b, rkeys, lot_of(if pairs { emit } else { &[] }, residual), &known, &mut |mut ri, mut li, done| {
            let b = from.rows(done < b.rows);
            if let Some(res) = residual {
                if !pairs {
                    // What has a match needs no second one.
                    let open: Vec<bool> = li.iter().map(|l| !self.matched[*l as usize].load(Ordering::Relaxed)).collect();
                    keep(&open, &mut li, &mut ri);
                }
                if !li.is_empty() {
                    keep(&meets(res, left, &li, b, &ri)?, &mut li, &mut ri);
                }
            }
            if !self.matched.is_empty() {
                li.iter().for_each(|l| set(&self.matched[*l as usize]));
            }
            if self.kind == JoinKind::Full {
                ri.iter().for_each(|r| lone[*r as usize] = false);
            }
            if !pairs || li.is_empty() { Ok(()) } else { sink(joined(left, &li, b, &ri, emit)) }
        })?;
        if nulls.is_some() {
            set(&self.right_null);
        }
        let lone: Vec<u32> = (0..lone.len() as u32).filter(|r| lone[*r as usize]).collect();
        if lone.is_empty() { Ok(()) } else { sink(joined(left, &vec![NONE; lone.len()], &b, &lone, emit)) }
    }

    /// A left join's rows without a match, once every batch was taken.
    fn alone(&self, rshape: &[(Ty, crate::core::db_type::DbType)], emit: &[(usize, crate::core::db_type::DbType)]) -> Batch {
        let lone: Vec<u32> = (0..self.left.rows as u32).filter(|i| !self.matched[*i as usize].load(Ordering::Relaxed)).collect();
        let none = Batch::concat(Vec::new(), rshape);
        joined(&self.left, &lone, &none, &vec![NONE; lone.len()], emit)
    }

    /// The left rows a semi or an anti join keeps, once every batch was
    /// taken.
    fn kept(&self, emit: &[(usize, crate::core::db_type::DbType)]) -> Batch {
        let aware = self.kind == JoinKind::AntiNullAware;
        let nothing = aware && self.right_null.load(Ordering::Relaxed);
        let semi = self.kind == JoinKind::Semi;
        // NOT IN of a NULL is not true, unless there is nothing to be in.
        let nulls = self.table.nulls.as_ref().filter(|_| aware && self.right_rows.load(Ordering::Relaxed));
        let kept: Vec<u32> = (0..self.matched.len() as u32)
            .filter(|i| {
                let i = *i as usize;
                !nothing && self.matched[i].load(Ordering::Relaxed) == semi && !nulls.is_some_and(|n| n[i])
            })
            .collect();
        joined(&self.left, &kept, &Batch::default(), &[], emit)
    }
}

// ------------------------------------------------------------ aggregate

/// The groups that were given a value that is no finite number: nothing,
/// until one is. An infinite sum of any other group is one past the range.
#[derive(Default)]
struct Endless(Vec<bool>);

impl Endless {
    fn note(&mut self, gid: &[u32], c: &Col) {
        let Data::F64(x) = &c.data else { return };
        // (A NULL's place may hold anything: looked at only then.)
        if x.iter().all(|x| x.is_finite()) {
            return;
        }
        for (i, g) in gid.iter().enumerate() {
            if !x[i].is_finite() && !c.is_null(i) {
                self.mark(*g as usize);
            }
        }
    }

    fn mark(&mut self, g: usize) {
        if self.0.len() <= g {
            self.0.resize(g + 1, false);
        }
        self.0[g] = true;
    }

    fn has(&self, g: usize) -> bool {
        self.0.get(g).is_some_and(|x| *x)
    }

    /// Refuses an infinite sum of finite numbers, as PostgreSQL does.
    fn check(&self, sums: &[f64]) -> Result<(), String> {
        if sums.iter().enumerate().any(|(g, v)| v.is_infinite() && !self.has(g)) {
            return Err(OVERFLOW.into());
        }
        Ok(())
    }
}

pub(super) const OVERFLOW: &str = "22003: value out of range: overflow";

enum Acc {
    Count(Vec<i64>),
    SumI(Vec<i128>, Vec<bool>),
    SumF(Vec<f64>, Vec<bool>, Endless),
    AvgI(Vec<i128>, Vec<i64>),
    AvgF(Vec<f64>, Vec<i64>, Endless),
    /// MIN or (`max`) MAX of integers, dates and decimals: the value, and
    /// whether there is one.
    Ends { max: bool, v: Vec<i128>, seen: Vec<bool> },
    /// SUM or (`avg`) AVG of decimals with places of their own: the sum,
    /// how many, and whether one went past the digits there are.
    Nums { avg: bool, v: Vec<PgNum>, n: Vec<i64>, past: bool },
    Spread(Vec<Moments>),
    /// MIN or MAX of anything else.
    EndsAny { max: bool, v: Vec<Scalar> },
    /// DISTINCT, beside aggregates that are not (or are of another
    /// argument): each (group, value) once, and how many groups there are.
    Distinct(Box<Groups>, usize),
    More(More),
}

/// A sum divided by its count, as PostgreSQL's AVG does; 0 by none.
pub fn quotient(sum: PgNum, n: i64) -> Result<PgNum, String> {
    match sum.div(PgNum::int(n as i128)) {
        _ if n == 0 => Ok(PgNum::int(0)),
        Ok(Some(q)) => Ok(q),
        _ => Err(crate::core::rql::expr::PAST_38_DIGITS.into()),
    }
}

fn quotients(sums: impl Iterator<Item = PgNum>, n: &[i64]) -> Result<Vec<PgNum>, String> {
    sums.zip(n).map(|(v, n)| quotient(v, *n)).collect()
}

/// What a variance is made from: how many, their sum, and the sum of their
/// squares; of doubles, the sum of the squares of their distances instead,
/// added up as PostgreSQL's `float8_accum` does.
#[derive(Clone, Copy, Default)]
struct Moments {
    n: i64,
    sum: i128,
    squares: i128,
    sx: f64,
    sxx: f64,
    past: bool,
    /// A value that is no finite number was among them.
    endless: bool,
}

impl Moments {
    fn add(&mut self, x: i128) {
        self.n += 1;
        self.sum += x;
        match x.checked_mul(x).and_then(|s| self.squares.checked_add(s)) {
            Some(s) => self.squares = s,
            None => self.past = true,
        }
    }

    fn add_float(&mut self, x: f64) {
        let before = self.n as f64;
        self.n += 1;
        self.endless |= !x.is_finite();
        self.sx += x;
        if before > 0.0 {
            let n = before + 1.0;
            let d = x * n - self.sx;
            self.sxx += d * d / (n * before);
        }
    }

    fn merge(&mut self, o: &Moments) {
        if o.n == 0 {
            return;
        }
        if self.n == 0 {
            *self = *o;
            return;
        }
        let (a, b) = (self.n as f64, o.n as f64);
        let d = self.sx / a - o.sx / b;
        self.sxx += o.sxx + a * b * d * d / (a + b);
        self.sx += o.sx;
        self.n += o.n;
        self.sum += o.sum;
        self.past |= o.past;
        self.endless |= o.endless;
        match self.squares.checked_add(o.squares) {
            Some(s) => self.squares = s,
            None => self.past = true,
        }
    }

    /// The variance or its `root`, of values `s` places down; `None` (NULL)
    /// where there are too few.
    fn exact(&self, root: bool, sample: bool, s: u8) -> Result<Option<PgNum>, String> {
        let past = || String::from(crate::core::rql::expr::PAST_38_DIGITS);
        if self.n == 0 || (sample && self.n == 1) {
            return Ok(None);
        }
        if self.past {
            return Err(past());
        }
        let n = self.n as i128;
        let sum = PgNum { m: self.sum, s: s as u32 };
        let squares = PgNum { m: self.squares, s: 2 * s as u32 };
        let top = PgNum::int(n).mul(squares).zip(sum.mul(sum)).and_then(|(a, b)| a.sub(b)).ok_or_else(past)?;
        if top.m <= 0 {
            return Ok(Some(PgNum::int(0)));
        }
        let v = top.div(PgNum::int(if sample { n * (n - 1) } else { n * n })).ok().flatten().ok_or_else(past)?;
        Ok(Some(if root { v.sqrt_at(v.s).ok_or_else(past)? } else { v }))
    }

    fn float(&self, root: bool, sample: bool) -> Result<Option<f64>, String> {
        if self.n == 0 || (sample && self.n == 1) {
            return Ok(None);
        }
        if self.endless {
            return Ok(Some(f64::NAN));
        }
        let v = self.sxx / if sample { self.n as f64 - 1.0 } else { self.n as f64 };
        if !v.is_finite() {
            return Err(OVERFLOW.into());
        }
        Ok(Some(if root { v.sqrt() } else { v }))
    }
}

impl Acc {
    fn new(s: &AggSpec) -> Acc {
        if s.distinct {
            return Acc::Distinct(Box::new(Groups::new(0)), 0);
        }
        if let Some(m) = More::new(s) {
            return Acc::More(m);
        }
        let float = s.arg.as_ref().is_some_and(|a| a.ty == Ty::F64);
        let own = s.arg.as_ref().is_some_and(|a| a.ty == Ty::Num);
        match s.f {
            AggF::CountStar | AggF::Count => Acc::Count(Vec::new()),
            AggF::Spread { .. } => Acc::Spread(Vec::new()),
            AggF::Sum | AggF::Avg if own => {
                Acc::Nums { avg: matches!(s.f, AggF::Avg), v: Vec::new(), n: Vec::new(), past: false }
            }
            AggF::Sum if float => Acc::SumF(Vec::new(), Vec::new(), Endless::default()),
            AggF::Sum => Acc::SumI(Vec::new(), Vec::new()),
            AggF::Avg if float => Acc::AvgF(Vec::new(), Vec::new(), Endless::default()),
            AggF::Avg => Acc::AvgI(Vec::new(), Vec::new()),
            AggF::Min | AggF::Max => {
                let max = matches!(s.f, AggF::Max);
                match s.arg.as_ref().map(|a| a.ty) {
                    Some(Ty::Int | Ty::Date | Ty::Ts | Ty::Dec(_)) => Acc::Ends { max, v: Vec::new(), seen: Vec::new() },
                    _ => Acc::EndsAny { max, v: Vec::new() },
                }
            }
            _ => unreachable!("made above"),
        }
    }

    /// About what it holds.
    fn bytes(&self) -> usize {
        match self {
            Acc::Count(v) => v.capacity() * 8,
            Acc::SumI(v, s) => v.capacity() * 16 + s.capacity(),
            Acc::SumF(v, s, e) => v.capacity() * 8 + s.capacity() + e.0.capacity(),
            Acc::AvgI(v, c) => v.capacity() * 16 + c.capacity() * 8,
            Acc::AvgF(v, c, e) => v.capacity() * 8 + c.capacity() * 8 + e.0.capacity(),
            Acc::Ends { v, seen, .. } => v.capacity() * 16 + seen.capacity(),
            Acc::EndsAny { v, .. } => Scalar::bytes_of(v),
            Acc::Spread(v) => v.capacity() * size_of::<Moments>(),
            Acc::Nums { v, n, .. } => v.capacity() * size_of::<PgNum>() + n.capacity() * 8,
            Acc::Distinct(g, _) => g.bytes(),
            Acc::More(m) => m.bytes(),
        }
    }

    fn grow(&mut self, n: usize) {
        match self {
            Acc::Count(v) => v.resize(n, 0),
            Acc::SumI(v, s) => {
                v.resize(n, 0);
                s.resize(n, false)
            }
            Acc::SumF(v, s, _) => {
                v.resize(n, 0.0);
                s.resize(n, false)
            }
            Acc::AvgI(v, c) => {
                v.resize(n, 0);
                c.resize(n, 0)
            }
            Acc::AvgF(v, c, _) => {
                v.resize(n, 0.0);
                c.resize(n, 0)
            }
            Acc::Ends { v, seen, .. } => {
                v.resize(n, 0);
                seen.resize(n, false)
            }
            Acc::EndsAny { v, .. } => v.resize(n, Scalar::Null),
            Acc::Spread(v) => v.resize(n, Moments::default()),
            Acc::Nums { v, n: c, .. } => {
                v.resize(n, PgNum::int(0));
                c.resize(n, 0)
            }
            Acc::Distinct(_, groups) => *groups = n,
            Acc::More(m) => m.grow(n),
        }
    }

    /// [`Acc::update`] of a column with `nulls`, where what is made of it
    /// needs no look at each row: whether it was.
    fn hiding(&mut self, gid: &[u32], data: &Data, nulls: &[bool], few: Option<&Few>) -> bool {
        let one = few.is_some_and(|f| f.counts.len() == 1);
        // Adds each group's values that are there to `to`.
        let held = |to: &mut dyn FnMut(usize, i64)| {
            if one {
                to(0, (nulls.len() - vec64::count_true(kernels(), nulls)) as i64);
            } else {
                gid.iter().zip(nulls).for_each(|(g, n)| to(*g as usize, !*n as i64));
            }
        };
        let filled = |x: &[i64], with: i64| {
            // SAFETY: the kernel writes every value.
            unsafe { vec64::written(x.len(), |out| vec64::fill_where(kernels(), x, nulls, with, out)) }
        };
        let avg = matches!(self, Acc::AvgI(..));
        let narrow = match data {
            Data::I64(x) => Some((&x[..], if avg { DEC_ONE } else { 1 })),
            Data::D64(x, s) => Some((&x[..], dec_mul(*s))),
            _ => None,
        };
        match (&mut *self, narrow, data) {
            (Acc::Count(v), ..) => held(&mut |g, n| v[g] += n),
            (Acc::SumI(v, _) | Acc::AvgI(v, _), Some((x, m)), _) => {
                let x = filled(x, 0);
                match few.and_then(|f| f.sums(&x)) {
                    Some(sums) => v.iter_mut().zip(sums).for_each(|(v, s)| *v += s as i128 * m),
                    None => gid.iter().zip(&x).for_each(|(g, x)| v[*g as usize] += *x as i128 * m),
                }
                match self {
                    Acc::SumI(_, seen) => held(&mut |g, n| seen[g] |= n > 0),
                    Acc::AvgI(_, c) => held(&mut |g, n| c[g] += n),
                    _ => {}
                }
            }
            (Acc::Ends { max, v, seen }, Some((x, m)), _) if one => {
                if vec64::count_true(kernels(), nulls) == x.len() {
                    return true;
                }
                let x = filled(x, if *max { i64::MIN } else { i64::MAX });
                let (lo, hi) = vec64::min_max(kernels(), &x);
                let x = if *max { hi } else { lo } as i128 * m;
                if !seen[0] || (if *max { x > v[0] } else { x < v[0] }) {
                    v[0] = x;
                    seen[0] = true;
                }
            }
            _ => return false,
        }
        true
    }

    /// Folds `arg` (None for COUNT(*)) of every row into its group; `by` is
    /// [`AggSpec::by`], and `few` the same rows by group, given when the
    /// groups are few.
    fn update(&mut self, gid: &[u32], arg: Option<&Col>, by: Option<&Col>, few: Option<&Few>) {
        crate::core::cancel::must_turn(gid.len() * 2);
        if let Acc::More(m) = self {
            return m.update(gid, arg, by);
        }
        let counts = few.map(|f| &f.counts[..]);
        if arg.is_none_or(|c| c.nulls.is_none()) {
            if let (Acc::Count(v), Some(cnt)) = (&mut *self, counts) {
                v.iter_mut().zip(cnt).for_each(|(v, c)| *v += *c);
                return;
            }
            // 64-bit numbers, `m` bringing each to what the group sums.
            let avg = matches!(self, Acc::AvgI(..));
            let narrow = match arg.map(|c| &c.data) {
                Some(Data::I64(x)) => Some((&x[..], if avg { DEC_ONE } else { 1 })),
                Some(Data::D64(x, s)) => Some((&x[..], dec_mul(*s))),
                _ => None,
            };
            if let Some((x, m)) = narrow
                && let Acc::SumI(v, _) | Acc::AvgI(v, _) = &mut *self
            {
                match few.and_then(|f| f.sums(x)) {
                    Some(sums) => v.iter_mut().zip(sums).for_each(|(v, s)| *v += s as i128 * m),
                    None => gid.iter().zip(x).for_each(|(g, x)| v[*g as usize] += *x as i128 * m),
                }
                match (&mut *self, counts) {
                    (Acc::SumI(_, seen), Some(cnt)) => seen.iter_mut().zip(cnt).for_each(|(s, c)| *s |= *c > 0),
                    (Acc::SumI(_, seen), None) => gid.iter().for_each(|g| seen[*g as usize] = true),
                    (Acc::AvgI(_, n), Some(cnt)) => n.iter_mut().zip(cnt).for_each(|(n, c)| *n += *c),
                    (Acc::AvgI(_, n), None) => gid.iter().for_each(|g| n[*g as usize] += 1),
                    _ => {}
                }
                return;
            }
        }
        // NULLs counted apart: a sum adds nothing for one, and the least or
        // greatest of one group passes it over.
        if let Some(Col { data, nulls: Some(nulls), .. }) = arg
            && self.hiding(gid, data, nulls, few)
        {
            return;
        }
        // A column with no NULL: the plain loops.
        if let Some(c) = arg
            && c.nulls.is_none()
        {
            match (&mut *self, &c.data) {
                (Acc::Count(v), _) => {
                    gid.iter().for_each(|g| v[*g as usize] += 1);
                    return;
                }
                (Acc::SumI(v, seen), Data::I128(x)) => {
                    for (g, x) in gid.iter().zip(x) {
                        v[*g as usize] += *x;
                        seen[*g as usize] = true;
                    }
                    return;
                }
                (Acc::AvgI(v, n), Data::I128(x)) => {
                    for (g, x) in gid.iter().zip(x) {
                        v[*g as usize] += *x;
                        n[*g as usize] += 1;
                    }
                    return;
                }
                (Acc::SumF(v, seen, endless), Data::F64(x)) => {
                    endless.note(gid, c);
                    for (g, x) in gid.iter().zip(x) {
                        v[*g as usize] += *x;
                        seen[*g as usize] = true;
                    }
                    return;
                }
                (Acc::AvgF(v, n, endless), Data::F64(x)) => {
                    endless.note(gid, c);
                    for (g, x) in gid.iter().zip(x) {
                        v[*g as usize] += *x;
                        n[*g as usize] += 1;
                    }
                    return;
                }
                _ => {}
            }
        }
        match (self, arg) {
            (Acc::Count(v), None) => gid.iter().for_each(|g| v[*g as usize] += 1),
            (Acc::Count(v), Some(c)) => {
                for (i, g) in gid.iter().enumerate() {
                    if !c.is_null(i) {
                        v[*g as usize] += 1;
                    }
                }
            }
            (Acc::SumI(v, seen), Some(c)) => match &c.wide().data {
                Data::I128(x) => {
                    for (i, g) in gid.iter().enumerate() {
                        if !c.is_null(i) {
                            v[*g as usize] += x[i];
                            seen[*g as usize] = true;
                        }
                    }
                }
                Data::I64(x) => {
                    for (i, g) in gid.iter().enumerate() {
                        if !c.is_null(i) {
                            v[*g as usize] += x[i] as i128;
                            seen[*g as usize] = true;
                        }
                    }
                }
                _ => {}
            },
            (Acc::SumF(v, seen, endless), Some(c)) => {
                endless.note(gid, c);
                if let Data::F64(x) = &c.data {
                    for (i, g) in gid.iter().enumerate() {
                        if !c.is_null(i) {
                            v[*g as usize] += x[i];
                            seen[*g as usize] = true;
                        }
                    }
                }
            }
            (Acc::AvgI(v, n), Some(c)) => {
                let c = &*c.wide();
                for (i, g) in gid.iter().enumerate() {
                    if c.is_null(i) {
                        continue;
                    }
                    let x = match &c.data {
                        Data::I128(x) => x[i],
                        Data::I64(x) => x[i] as i128 * DEC_ONE,
                        _ => continue,
                    };
                    v[*g as usize] += x;
                    n[*g as usize] += 1;
                }
            }
            (Acc::AvgF(v, n, endless), Some(c)) => {
                endless.note(gid, c);
                if let Data::F64(x) = &c.data {
                    for (i, g) in gid.iter().enumerate() {
                        if !c.is_null(i) {
                            v[*g as usize] += x[i];
                            n[*g as usize] += 1;
                        }
                    }
                }
            }
            (Acc::Ends { max, v, seen }, Some(c)) => {
                #[inline(always)]
                fn ends(v: &mut [i128], seen: &mut [bool], gid: &[u32], c: &Col, max: bool, at: impl Fn(usize) -> i128) {
                    for (i, g) in gid.iter().enumerate() {
                        if c.is_null(i) {
                            continue;
                        }
                        let (g, x) = (*g as usize, at(i));
                        if !seen[g] || (if max { x > v[g] } else { x < v[g] }) {
                            v[g] = x;
                            seen[g] = true;
                        }
                    }
                }
                let narrow = match &c.data {
                    Data::I64(x) => Some((x, 1)),
                    Data::D64(x, s) => Some((x, dec_mul(*s))),
                    _ => None,
                };
                match (narrow, &c.data) {
                    // One group: the column's own ends.
                    (Some((x, m)), _) if c.nulls.is_none() && v.len() == 1 && !x.is_empty() => {
                        let (lo, hi) = vec64::min_max(kernels(), x);
                        let x = if *max { hi } else { lo } as i128 * m;
                        if !seen[0] || (if *max { x > v[0] } else { x < v[0] }) {
                            v[0] = x;
                            seen[0] = true;
                        }
                    }
                    (Some((x, m)), _) => ends(v, seen, gid, c, *max, |i| x[i] as i128 * m),
                    (None, Data::I128(x)) => ends(v, seen, gid, c, *max, |i| x[i]),
                    _ => {}
                }
            }
            (Acc::Spread(v), Some(c)) => {
                let held = gid.iter().enumerate().filter(|(i, _)| !c.is_null(*i));
                // (A decimal's places are its type's: counted in those.)
                let unit = if let Ty::Dec(s) = c.ty { dec_mul(s as u32) } else { 1 };
                match &c.data {
                    Data::I64(x) => held.for_each(|(i, g)| v[*g as usize].add(x[i] as i128)),
                    Data::D64(x, s) if dec_mul(*s) == unit => held.for_each(|(i, g)| v[*g as usize].add(x[i] as i128)),
                    Data::D64(x, s) => held.for_each(|(i, g)| v[*g as usize].add(x[i] as i128 * dec_mul(*s) / unit)),
                    Data::I128(x) => held.for_each(|(i, g)| v[*g as usize].add(x[i] / unit)),
                    Data::F64(x) => held.for_each(|(i, g)| v[*g as usize].add_float(x[i])),
                    _ => {}
                }
            }
            (Acc::Nums { v, n, past, .. }, Some(c)) => {
                if let Data::Num(x) = &c.data {
                    for (i, g) in gid.iter().enumerate().filter(|(i, _)| !c.is_null(*i)) {
                        let g = *g as usize;
                        match v[g].add(x[i]) {
                            Some(s) => v[g] = s,
                            None => *past = true,
                        }
                        n[g] += 1;
                    }
                }
            }
            (Acc::EndsAny { max, v }, Some(c)) => {
                let better = if *max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                for (i, g) in gid.iter().enumerate().filter(|(i, _)| !c.is_null(*i)) {
                    let x = c.scalar(i);
                    let slot = &mut v[*g as usize];
                    if slot.is_null() || ends_cmp(&x, slot, padded(&c.db)) == Some(better) {
                        *slot = x;
                    }
                }
            }
            (Acc::Distinct(seen, _), Some(c)) => {
                let held: Vec<u32> = (0..gid.len() as u32).filter(|i| !c.is_null(*i as usize)).collect();
                let g: Vec<i64> = held.iter().map(|i| gid[*i as usize] as i64).collect();
                let g = Col { ty: Ty::Int, db: Ty::Int.db(), data: Data::I64(g), nulls: None };
                seen.of(&[g, c.gather(&held)], held.len());
            }
            _ => {}
        }
    }

    /// Merges `other`'s group `from[i]` into this one's group `to[i]`, for
    /// every `i`.
    fn merge_all(&mut self, to: &[u32], other: &Acc, from: &[u32], pad: bool) {
        crate::core::cancel::must_turn(from.len() * 8);
        let pairs = to.iter().zip(from).map(|(t, f)| (*t as usize, *f as usize));
        match (&mut *self, other) {
            (Acc::Count(a), Acc::Count(b)) => pairs.for_each(|(t, f)| a[t] += b[f]),
            (Acc::SumI(a, sa), Acc::SumI(b, sb)) => pairs.for_each(|(t, f)| {
                a[t] += b[f];
                sa[t] |= sb[f];
            }),
            (Acc::AvgI(a, na), Acc::AvgI(b, nb)) => pairs.for_each(|(t, f)| {
                a[t] += b[f];
                na[t] += nb[f];
            }),
            (Acc::Distinct(a, _), Acc::Distinct(b, groups)) => {
                let Some([g, x]) = b.cols.get(..2) else { return };
                let Data::I64(g) = &g.data else { return };
                let mut goes = vec![NONE; *groups];
                pairs.for_each(|(t, f)| goes[f] = t as u32);
                let held: Vec<u32> = (0..g.len() as u32).filter(|i| goes[g[*i as usize] as usize] != NONE).collect();
                let g: Vec<i64> = held.iter().map(|i| goes[g[*i as usize] as usize] as i64).collect();
                let g = Col { ty: Ty::Int, db: Ty::Int.db(), data: Data::I64(g), nulls: None };
                a.of(&[g, x.gather(&held)], held.len());
            }
            (Acc::More(a), Acc::More(b)) => a.merge(to, b, from, pad),
            _ => pairs.for_each(|(t, f)| self.merge(t, other, f, pad)),
        }
    }

    /// Merges `other`'s group `from` into this one's group `to`.
    fn merge(&mut self, to: usize, other: &Acc, from: usize, pad: bool) {
        match (self, other) {
            (Acc::Count(a), Acc::Count(b)) => a[to] += b[from],
            (Acc::SumI(a, sa), Acc::SumI(b, sb)) => {
                a[to] += b[from];
                sa[to] |= sb[from];
            }
            (Acc::SumF(a, sa, ea), Acc::SumF(b, sb, eb)) => {
                if eb.has(from) {
                    ea.mark(to);
                }
                a[to] += b[from];
                sa[to] |= sb[from];
            }
            (Acc::AvgI(a, na), Acc::AvgI(b, nb)) => {
                a[to] += b[from];
                na[to] += nb[from];
            }
            (Acc::AvgF(a, na, ea), Acc::AvgF(b, nb, eb)) => {
                if eb.has(from) {
                    ea.mark(to);
                }
                a[to] += b[from];
                na[to] += nb[from];
            }
            (Acc::Ends { max, v: a, seen: sa }, Acc::Ends { v: b, seen: sb, .. }) => {
                if sb[from] && (!sa[to] || (if *max { b[from] > a[to] } else { b[from] < a[to] })) {
                    a[to] = b[from];
                    sa[to] = true;
                }
            }
            (Acc::Spread(a), Acc::Spread(b)) => a[to].merge(&b[from]),
            (Acc::Nums { v: a, n: na, past, .. }, Acc::Nums { v: b, n: nb, past: other, .. }) => {
                match a[to].add(b[from]) {
                    Some(s) => a[to] = s,
                    None => *past = true,
                }
                *past |= other;
                na[to] += nb[from];
            }
            (Acc::EndsAny { max, v: a }, Acc::EndsAny { v: b, .. }) => {
                let better = if *max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                if !b[from].is_null() && (a[to].is_null() || ends_cmp(&b[from], &a[to], pad) == Some(better)) {
                    a[to] = b[from].clone();
                }
            }
            (a @ Acc::Distinct(..), Acc::Distinct(..)) | (a @ Acc::More(_), Acc::More(_)) => a.merge_all(&[to as u32], other, &[from as u32], pad),
            _ => {}
        }
    }

    /// Every group's result.
    fn finish(self, spec: &AggSpec) -> Result<Col, String> {
        let none = |seen: &[bool]| seen.iter().any(|s| !s).then(|| seen.iter().map(|s| !s).collect::<Vec<bool>>());
        let no_rows = |n: &[i64]| n.contains(&0).then(|| n.iter().map(|n| *n == 0).collect::<Vec<bool>>());
        let whole = |v: Vec<i128>| -> Result<Data, String> {
            let v: Result<Vec<i64>, _> = v.into_iter().map(i64::try_from).collect();
            Ok(Data::I64(v.map_err(|_| "bigint out of range")?))
        };
        let (data, nulls) = match self {
            Acc::Count(v) => (Data::I64(v), None),
            Acc::SumI(v, seen) => {
                let data = if spec.ty == Ty::Int {
                    whole(v)?
                } else if spec.arg.as_ref().is_some_and(|a| a.ty == Ty::Int) {
                    Data::I128(v.into_iter().map(|v| v * DEC_ONE).collect())
                } else {
                    Data::I128(v)
                };
                (data, none(&seen))
            }
            Acc::SumF(v, seen, endless) => {
                endless.check(&v)?;
                (Data::F64(v), none(&seen))
            }
            Acc::AvgI(v, n) => {
                let s = match spec.arg.as_ref().map(|a| a.ty) {
                    Some(Ty::Dec(s)) => s,
                    _ => 0,
                };
                (Data::Num(quotients(v.iter().map(|v| num_of(*v, s)), &n)?), no_rows(&n))
            }
            Acc::Spread(v) => {
                let AggF::Spread { root, sample } = spec.f else { return Err("a variance of something else".into()) };
                let of = spec.arg.as_ref().map(|a| a.ty);
                let mut b = ColBuilder::new(spec.ty, spec.db.clone(), v.len());
                for m in &v {
                    let s = match of {
                        Some(Ty::F64) => m.float(root, sample)?.map(Scalar::F64),
                        Some(Ty::Dec(s)) => m.exact(root, sample, s)?.map(Scalar::Num),
                        _ => m.exact(root, sample, 0)?.map(Scalar::Num),
                    };
                    b.push(&s.unwrap_or(Scalar::Null));
                }
                return Ok(b.finish());
            }
            Acc::Nums { past: true, .. } => return Err(crate::core::rql::expr::PAST_38_DIGITS.into()),
            Acc::Nums { avg, v, n, .. } => {
                let v = if avg { quotients(v.into_iter(), &n)? } else { v };
                (Data::Num(v), no_rows(&n))
            }
            Acc::AvgF(v, n, endless) => {
                endless.check(&v)?;
                let avg = |(v, n): (&f64, &i64)| if *n == 0 { 0.0 } else { *v / *n as f64 };
                (Data::F64(v.iter().zip(&n).map(avg).collect()), no_rows(&n))
            }
            Acc::Ends { v, seen, .. } => (if matches!(spec.ty, Ty::Dec(_)) { Data::I128(v) } else { whole(v)? }, none(&seen)),
            Acc::EndsAny { v, .. } => {
                let mut b = ColBuilder::new(spec.ty, spec.db.clone(), v.len());
                v.iter().for_each(|s| b.push(s));
                return Ok(b.finish());
            }
            Acc::More(m) => return m.finish(spec),
            // The values left, folded as any others.
            Acc::Distinct(seen, groups) => {
                let spec = AggSpec { distinct: false, ..spec.clone() };
                let mut acc = Acc::new(&spec);
                acc.grow(groups);
                if let Some([g, x]) = seen.cols.get(..2)
                    && let Data::I64(g) = &g.data
                {
                    let gid: Vec<u32> = g.iter().map(|g| *g as u32).collect();
                    acc.update(&gid, Some(x), None, None);
                }
                return acc.finish(&spec);
            }
        };
        let col = Col { ty: spec.ty, db: spec.db.clone(), data, nulls };
        if std::mem::discriminant(&col.data) == std::mem::discriminant(&Data::empty(spec.ty, 0)) {
            return Ok(col);
        }
        // The result's type is another than the sum's: value by value.
        let mut b = ColBuilder::new(spec.ty, spec.db.clone(), col.len());
        (0..col.len()).for_each(|i| b.push(&col.scalar(i)));
        Ok(b.finish())
    }
}

/// A morsel's rows by group, when the groups are few: each group's rows as
/// a bit mask, and how many they are.
struct Few {
    words: usize,
    masks: Vec<u64>,
    counts: Vec<i64>,
}

impl Few {
    fn new(gid: &[u32], groups: usize) -> Option<Few> {
        if groups == 0 || groups > group::MOST {
            return None;
        }
        let words = gid.len().div_ceil(64);
        let mut masks = vec![0u64; groups * words];
        let mut counts = vec![0i64; groups];
        if groups == 1 {
            pack::fill_ones(&mut masks, gid.len());
            counts[0] = gid.len() as i64;
        } else if words > 0 {
            group::masks(kernels(), gid, groups, &mut masks);
            for (c, m) in counts.iter_mut().zip(masks.chunks_exact(words)) {
                *c = group::count(kernels(), m) as i64;
            }
        }
        Some(Few { words, masks, counts })
    }

    /// Each group's sum of `x`; `None` when one might not fit 64 bits.
    fn sums(&self, x: &[i64]) -> Option<Vec<i64>> {
        if vec64::max_abs(kernels(), x) as u128 * x.len() as u128 > i64::MAX as u128 {
            return None;
        }
        if self.counts.len() == 1 {
            return Some(vec![vec64::sum(kernels(), x)]);
        }
        if self.words == 0 {
            return Some(vec![0; self.counts.len()]);
        }
        Some(self.masks.chunks_exact(self.words).map(|m| group::sum_where(kernels(), x, m)).collect())
    }
}

/// A partial aggregation: groups (first key values) and accumulators.
struct Partial {
    /// Groups by any other key, and their key columns.
    keys: Groups,
    /// Groups by one integer key (`int_key`): each group's key (0 for the
    /// NULL key's, which is `inull`), and how a key's group is found: by
    /// its distance from the smallest, where the piece's keys lie close
    /// together, or in a hash table.
    ikeys: Vec<i64>,
    iheads: Option<(i64, Vec<u32>)>,
    itable: KeyTable<u64>,
    inull: Option<u32>,
    /// The smallest and the largest key met.
    irange: Option<(i64, i64)>,
    /// Rows seen so far: what `iheads` may grow in proportion to.
    seen: usize,
    groups: usize,
    /// Merged groups of one integer key: their keys (`None` the NULL
    /// group).
    ints: Option<Vec<Option<i64>>>,
    accs: Vec<Acc>,
    /// What of it was said to the statement's room.
    said: usize,
}

/// Groups by the numbers of their keys' values: how those are numbered, and
/// the group of each combination ([`NONE`]: not met yet).
type Coded = (Vec<Numbers>, Vec<u32>);

impl Partial {
    fn new(aggs: &[AggSpec]) -> Self {
        Partial {
            keys: Groups::new(0),
            ikeys: Vec::new(),
            iheads: None,
            itable: KeyTable::with_capacity(0),
            inull: None,
            irange: None,
            groups: 0,
            seen: 0,
            ints: None,
            accs: aggs.iter().map(Acc::new).collect(),
            said: 0,
        }
    }

    /// Says what it holds now.
    fn say(&mut self) {
        let now = self.bytes();
        room::take(now as i64 - self.said as i64);
        self.said = now;
    }

    /// About what its groups hold.
    fn bytes(&self) -> usize {
        self.keys.bytes()
            + self.ikeys.capacity() * 8
            + self.iheads.as_ref().map_or(0, |(_, h)| h.capacity() * 4)
            + self.itable.bytes()
            + self.accs.iter().map(Acc::bytes).sum::<usize>()
    }

    /// Makes `iheads` cover the keys `v`, or leaves them to the hash table
    /// for as long as the keys met lie too far apart for their number.
    fn cover(&mut self, v: &[i64]) {
        self.seen += v.len();
        if v.is_empty() {
            return;
        }
        let (lo, hi) = vec64::min_max(kernels(), v);
        let (lo, hi) = self.irange.map_or((lo, hi), |(l, h)| (lo.min(l), hi.max(h)));
        self.irange = Some((lo, hi));
        if let Some((l, h)) = &self.iheads
            && lo >= *l
            && (hi as i128) < *l as i128 + h.len() as i128
        {
            return;
        }
        let span = hi as i128 - lo as i128 + 1;
        if span > (self.seen as i128 * 4).max(1 << 18) {
            if self.iheads.take().is_some() {
                for (g, k) in self.ikeys.iter().enumerate().filter(|(g, _)| Some(*g as u32) != self.inull) {
                    self.itable.entry(*k as u64, g as u32);
                }
            }
            return;
        }
        // Room for as much again upwards, the way keys stored in order go.
        let len = (span + (span / 2).min(i64::MAX as i128 - hi as i128)) as usize;
        match &mut self.iheads {
            Some((l, h)) if *l == lo => h.resize(len, u32::MAX),
            Some((l, h)) => {
                let mut heads = vec![u32::MAX; len];
                let at = (*l - lo) as usize;
                heads[at..at + h.len()].copy_from_slice(h);
                self.iheads = Some((lo, heads));
            }
            // The first keys, or enough of them now.
            None => {
                let mut heads = vec![u32::MAX; len];
                for (g, k) in self.ikeys.iter().enumerate().filter(|(g, _)| Some(*g as u32) != self.inull) {
                    heads[(*k - lo) as usize] = g as u32;
                }
                self.itable = KeyTable::with_capacity(0);
                self.iheads = Some((lo, heads));
            }
        }
    }

    /// Each row's group under one integer key, new ones added.
    fn int_gids(&mut self, c: &Col, v: &[i64]) -> Vec<u32> {
        self.cover(v);
        let mut gid = vec![u32::MAX; v.len()];
        if let Some((lo, heads)) = &self.iheads {
            probe::lookup(kernels(), v, *lo, heads, &mut gid);
        }
        // Rows stored in key order (lineitem by order) repeat the last
        // row's key: its group, with no lookup.
        let mut last: Option<(i64, u32)> = None;
        for (i, (g, k)) in gid.iter_mut().zip(v).enumerate() {
            let n = self.groups as u32;
            let found = if c.is_null(i) {
                *self.inull.get_or_insert(n)
            } else if *g != u32::MAX {
                continue;
            } else if let Some((l, g)) = last
                && l == *k
            {
                g
            } else {
                let slot = match &mut self.iheads {
                    Some((lo, heads)) => heads.get_mut(k.wrapping_sub(*lo) as u64 as usize),
                    None => None,
                };
                let g = match slot {
                    Some(h) => {
                        if *h == u32::MAX {
                            *h = n;
                        }
                        *h
                    }
                    None => self.itable.entry(*k as u64, n).map_or(n, |g| *g),
                };
                last = Some((*k, g));
                g
            };
            if found == n {
                self.groups += 1;
                self.ikeys.push(if c.is_null(i) { 0 } else { *k });
            }
            *g = found;
        }
        gid
    }

    /// The group of integer key `k`.
    fn int_group(&self, k: i64) -> Option<u32> {
        self.iheads
            .as_ref()
            .and_then(|(lo, h)| h.get(k.wrapping_sub(*lo) as u64 as usize).copied())
            .filter(|g| *g != u32::MAX)
            .or_else(|| self.itable.get(k as u64))
    }

    /// Its groups with an integer key: (group, key).
    fn int_keys(&self) -> impl Iterator<Item = (u32, i64)> + '_ {
        let null = self.inull;
        self.ikeys.iter().enumerate().map(|(g, k)| (g as u32, *k)).filter(move |(g, _)| Some(*g) != null)
    }
}

/// What a GROUP BY makes of each group, and which groups it hands on: a
/// condition on the finished rows (HAVING), asked by the worker that
/// finishes them.
#[derive(Clone, Copy)]
struct Folds<'a> {
    specs: &'a [AggSpec],
    having: Option<&'a BE>,
}

impl std::ops::Deref for Folds<'_> {
    type Target = [AggSpec];
    fn deref(&self) -> &[AggSpec] {
        self.specs
    }
}

impl<'a> Folds<'a> {
    fn all(specs: &'a [AggSpec]) -> Folds<'a> {
        Folds { specs, having: None }
    }

    /// The finished rows that are handed on.
    fn kept(&self, b: Batch) -> Result<Batch, String> {
        match self.having {
            Some(cond) => filter_batch(&b, cond),
            None => Ok(b),
        }
    }
}

fn aggregate(batches: Vec<Batch>, keys: &[BE], aggs: Folds<'_>) -> Result<Vec<Batch>, String> {
    let width = batches.first().map_or(0, |b| b.cols.len());
    let rows: usize = batches.iter().map(|b| b.rows).sum();
    let want = threads().max(1);
    // Fewer batches than threads (the output of a join that is not fused):
    // each large one is cut into ranges, so that every thread folds a share.
    if batches.len() < want && rows >= want * MORSEL * 2 {
        let per = rows.div_ceil(want).div_ceil(MORSEL) * MORSEL;
        let whole: Vec<Batch> = batches;
        let ranges: Vec<(usize, usize, usize)> = whole
            .iter()
            .enumerate()
            .flat_map(|(i, b)| (0..b.rows.div_ceil(per).max(1)).map(move |k| (i, k * per, per.min(b.rows - k * per))))
            .collect();
        let make = |i: usize, sink: &mut Sink<'_>| -> Result<(), String> {
            let (b, start, len) = ranges[i];
            (0..len).step_by(MORSEL).try_for_each(|k| sink(whole[b].slice(start + k, MORSEL.min(len - k))))
        };
        return aggregate_pieces(ranges.len(), &make, false, width, keys, aggs);
    }
    let n = batches.len();
    let slots: Vec<Mutex<Option<Batch>>> = batches.into_iter().map(|b| Mutex::new(Some(b))).collect();
    let make = |i: usize, sink: &mut Sink<'_>| -> Result<(), String> {
        sink(slots[i].lock().unwrap().take().ok_or_else(|| "batch taken twice".to_string())?)
    };
    aggregate_pieces(n, &make, false, width, keys, aggs)
}

/// Rows an operator takes at a time from a larger batch, so that the
/// columns it computes for them stay in cache.
const MORSEL: usize = 4096;

/// `b` cut into batches of [`MORSEL`] rows, each copied out as it is
/// taken (`b` itself when it is no larger).
fn morsels(b: Batch) -> impl Iterator<Item = Batch> {
    morsels_for(b, false)
}

/// [`morsels`]; with `wide`, for one who makes long texts of them: few rows
/// at first, and then as many as make a few megabytes.
fn morsels_for(b: Batch, wide: bool) -> impl Iterator<Item = Batch> {
    let rows = b.rows;
    let mut size = if wide { super::expr::FIRST_PART } else { MORSEL };
    let mut at = 0;
    let mut whole = Some(b);
    std::iter::from_fn(move || {
        if at == 0 && rows <= size {
            return whole.take();
        }
        if at >= rows {
            return None;
        }
        if wide && at > 0 {
            size = super::expr::next_part(size).min(MORSEL);
        }
        let w = whole.as_ref()?;
        let start = at;
        at = rows.min(start + size);
        Some(w.slice(start, at - start))
    })
}

/// GROUP BY over a stream: its pieces, and after them its tail, folded as
/// one piece more.
fn aggregate_stream(s: &Stream<'_>, width: usize, keys: &[BE], aggs: Folds<'_>) -> Result<Vec<Batch>, String> {
    let Some(tail) = &s.tail else {
        // Row groups stored in the key's order: each one's groups are its
        // own but for the keys two of them share, and are finished, and
        // asked the HAVING, when the row group is read.
        let bounds = match (&s.ranges, keys) {
            (Some(ranges), [k]) if matches!(k.ty, Ty::Int | Ty::Date | Ty::Ts) && distinct_arg(&aggs).is_none() => match k.k {
                K::Col(col) => ranges(col).filter(|b| b.len() == s.pieces && b.len() >= 2).and_then(|b| apart(&b)),
                _ => None,
            },
            _ => None,
        };
        if tracing() {
            let why = match (&s.ranges, keys) {
                (None, _) => "no ranges",
                (_, [k]) => match k.k {
                    K::Col(col) => match s.ranges.as_ref().and_then(|r| r(col)) {
                        None => "a piece without a range",
                        Some(b) if apart(&b).is_none() => "ranges overlap",
                        _ => "",
                    },
                    _ => "a computed key",
                },
                _ => "several keys",
            };
            log::warn!("columnar trace: GROUP BY over {} pieces, {} {why}", s.pieces, if bounds.is_some() { "each finished as it is read" } else { "merged at the end:" });
        }
        let Some(bounds) = bounds else { return aggregate_pieces(s.pieces, &*s.make, false, width, keys, aggs) };
        let early = Mutex::new(Vec::new());
        let mut out = aggregate_inner(s.pieces, &*s.make, false, width, keys, aggs, Some((&bounds, &early)))?;
        out.extend(early.into_inner().unwrap_or_else(|e| e.into_inner()));
        return Ok(out);
    };
    let make = |i: usize, sink: &mut Sink<'_>| -> Result<(), String> { if i < s.pieces { (s.make)(i, sink) } else { tail(sink) } };
    aggregate_pieces(s.pieces, &make, true, width, keys, aggs)
}

/// The argument every one of `aggs` takes DISTINCT, when there is one.
fn distinct_arg(aggs: &[AggSpec]) -> Option<&BE> {
    let arg = aggs.first()?.arg.as_ref()?;
    let text = format!("{arg:?}");
    aggs.iter().all(|a| a.distinct && a.arg.as_ref().is_some_and(|x| format!("{x:?}") == text)).then_some(arg)
}

/// GROUP BY over `pieces` pieces, piece `i`'s batches handed over by
/// `make(i)` in the worker that folds them; `width` is their column count.
/// With `tail`, `make(pieces)` is asked for too, once every piece is done.
fn aggregate_pieces(
    pieces: usize,
    make: &(dyn Fn(usize, &mut Sink<'_>) -> Result<(), String> + Sync),
    tail: bool,
    width: usize,
    keys: &[BE],
    aggs: Folds<'_>,
) -> Result<Vec<Batch>, String> {
    aggregate_inner(pieces, make, tail, width, keys, aggs, None)
}

/// A piece's least and greatest key, and whether another piece's range
/// ends at each.
type Apart = (i64, i64, bool, bool);

/// The pieces' key ranges, when no two of them share more than an end.
fn apart(ranges: &[(i64, i64)]) -> Option<Vec<Apart>> {
    if ranges.iter().any(|(lo, hi)| lo > hi) {
        return None;
    }
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    order.sort_unstable_by_key(|i| ranges[*i]);
    let mut out: Vec<Apart> = ranges.iter().map(|(lo, hi)| (*lo, *hi, false, false)).collect();
    for w in order.windows(2) {
        let (a, b) = (ranges[w[0]], ranges[w[1]]);
        if a.1 > b.0 {
            return None;
        }
        if a.1 == b.0 {
            out[w[0]].3 = true;
            out[w[1]].2 = true;
            // (A range of one key between two that end at it: both its ends.)
            if a.0 == a.1 {
                out[w[0]].2 = true;
            }
            if b.0 == b.1 {
                out[w[1]].3 = true;
            }
        }
    }
    Some(out)
}

/// [`aggregate_pieces`]. With `early`: each piece's key range, no two
/// sharing more than an end, and where the groups finished as their piece
/// ends are put; what is returned are the others.
fn aggregate_inner(
    pieces: usize,
    make: &(dyn Fn(usize, &mut Sink<'_>) -> Result<(), String> + Sync),
    tail: bool,
    width: usize,
    keys: &[BE],
    aggs: Folds<'_>,
    early: Option<(&[Apart], &Mutex<Vec<Batch>>)>,
) -> Result<Vec<Batch>, String> {
    let folds = aggs;
    // DISTINCT values of one argument: grouped with the keys first, which
    // leaves each once, then folded as if DISTINCT were not there.
    if let Some(arg) = distinct_arg(&aggs) {
        let wider: Vec<BE> = keys.iter().chain([arg]).cloned().collect();
        let once = aggregate_pieces(pieces, make, tail, width, &wider, Folds::all(&[]))?;
        let mut cols = wider.iter().enumerate().map(|(i, k)| BE::col(i, k.ty, k.db.clone()));
        let keys: Vec<BE> = cols.by_ref().take(keys.len()).collect();
        let arg = cols.next();
        let specs: Vec<AggSpec> = aggs.iter().map(|a| AggSpec { arg: arg.clone(), distinct: false, ..a.clone() }).collect();
        return aggregate(once, &keys, Folds { specs: &specs, having: aggs.having });
    }
    let global = keys.is_empty();
    // One integer-valued key (an id, a date): grouped by its value, no
    // encoded key per row.
    let int_key = keys.len() == 1 && matches!(keys[0].ty, Ty::Int | Ty::Date | Ty::Ts);
    // Arithmetic the arguments share (`price * (1 - disc)` in two sums) is
    // computed once per batch, as extra columns.
    let (mut shared, mut cse_aggs) = share_args(&aggs, width);
    // What may grow long is computed beside them, all of it before any group
    // is changed: of fewer rows at a time where it does.
    let mut keys_in = keys.to_vec();
    if width > 0 {
        let args = cse_aggs.iter_mut().flat_map(|a| a.arg.iter_mut().chain(a.by.iter_mut()));
        for e in keys_in.iter_mut().chain(args) {
            if e.widens() {
                let to = BE::col(width + shared.len(), e.ty, e.db.clone());
                shared.push(std::mem::replace(e, to));
            }
        }
    }
    let wide = shared.iter().any(BE::widens);
    let keys: &[BE] = &keys_in;
    let aggs_in: &[AggSpec] = &cse_aggs;
    // Texts made of their arguments are made few rows at a time.
    let long = keys.iter().chain(&shared).any(BE::makes_text)
        || aggs_in.iter().any(|a| [&a.arg, &a.by].into_iter().flatten().any(BE::makes_text));
    // MIN and MAX share one accumulator kind; which one is the spec's.
    //
    // A piece goes on with the groups of one that is done, so that there are
    // no more sets of groups than workers; but not where each piece has
    // integer keys of its own, which are final as they are (rows stored in
    // key order), nor where floats are added, whose sum is that of one order
    // of the pieces.
    let floats = aggs_in.iter().any(|a| a.arg.as_ref().is_some_and(|x| x.ty == Ty::F64));
    // Groups of which there are many, met in no order, are kept once for all
    // workers instead.
    let shares = Shares::new(aggs_in, int_key);
    let wide_ok = !global && !floats;
    let idle: Mutex<(Vec<(Partial, Coded)>, bool)> = Mutex::new((Vec::new(), !int_key && !floats));
    // Aggregates that keep their values hold as much as their rows do: they
    // are asked more often.
    let keeps = |a: &AggSpec| a.distinct || matches!(a.f, AggF::Cont(_) | AggF::Disc(_) | AggF::Mode | AggF::StringAgg(_));
    let every = if aggs_in.iter().any(keeps) { 1 << 13 } else { 1 << 16 };
    let fold = |i: usize| -> Result<Option<Partial>, String> {
        let aggs = aggs_in;
        let on = {
            let mut idle = idle.lock().unwrap_or_else(|e| e.into_inner());
            if idle.1 { idle.0.pop() } else { None }
        };
        let (mut p, mut coded) = on.unwrap_or_else(|| (Partial::new(aggs), Coded::default()));
        let mut held = shares.spare.lock().unwrap_or_else(|e| e.into_inner()).pop().unwrap_or_default();
        let mut rows = 0;
        let mut elsewhere = false;
        // A morsel at a time: what each one computes stays in cache.
        let mut one = |b: Batch, large: bool| -> Result<(), String> {
            rows += b.rows;
            if rows >= every || large {
                rows = 0;
                shares.say(&mut p, global)?;
                room::enough(0)?;
            }
            let kc = eval_cols(&b, keys)?;
            let gid: Vec<u32> = if global {
                p.groups = p.groups.max((b.rows > 0) as usize);
                vec![0; b.rows]
            } else if int_key {
                let Data::I64(v) = &kc[0].data else { return Err("an integer key held as another type".into()) };
                if shares.full.load(Ordering::Relaxed) || wide_ok && scattered(v) {
                    shares.take(&mut held, kc, None, &b)?;
                    elsewhere = true;
                    return Ok(());
                }
                p.int_gids(&kc[0], v)
            } else if !shares.full.load(Ordering::Relaxed)
                && let Some(nums) = numbered(&kc, &coded.0)
            {
                if coded.0.len() != nums.len() || !coded.0.iter().zip(&nums).all(|(a, (b, _))| a.same(b)) {
                    let size = nums.iter().map(|(by, _)| by.size() + 1).product();
                    coded = (nums.iter().map(|(by, _)| by.clone()).collect(), vec![NONE; size]);
                }
                // Every row's place among the combinations, and the group
                // there.
                let mut at = vec![0u32; b.rows];
                for (c, (by, codes)) in kc.iter().zip(&nums) {
                    let size = by.size() as u32 + 1;
                    match &c.nulls {
                        None => group::combine(kernels(), &mut at, size, codes),
                        Some(n) => {
                            for (i, a) in at.iter_mut().enumerate() {
                                *a = *a * size + if n[i] { size - 1 } else { codes[i] };
                            }
                        }
                    }
                }
                let mut gid = vec![0u32; b.rows];
                vec64::take_u32(kernels(), &coded.1, &at, &mut gid);
                // The combinations not met yet, by the first row of each.
                let mut fresh: Vec<u32> = Vec::new();
                for (i, _) in gid.iter().enumerate().filter(|(_, g)| **g == NONE) {
                    let slot = &mut coded.1[at[i] as usize];
                    if *slot == NONE {
                        *slot = 0;
                        fresh.push(i as u32);
                    }
                }
                if !fresh.is_empty() {
                    let firsts: Vec<Col> = kc.iter().map(|c| c.gather(&fresh)).collect();
                    for (i, g) in fresh.iter().zip(p.keys.of(&firsts, fresh.len())) {
                        coded.1[at[*i as usize] as usize] = g;
                    }
                    vec64::take_u32(kernels(), &coded.1, &at, &mut gid);
                }
                p.groups = p.keys.len();
                gid
            } else {
                let hashes = p.keys.hash(&kc, b.rows);
                if shares.full.load(Ordering::Relaxed) || wide_ok && shares.many(&p) {
                    shares.take(&mut held, kc, Some(hashes), &b)?;
                    elsewhere = true;
                    return Ok(());
                }
                let gid = p.keys.of_hashed(&kc, None, &hashes);
                p.seen += b.rows;
                p.groups = p.keys.len();
                gid
            };
            let groups = p.groups;
            let few = Few::new(&gid, groups);
            for (acc, spec) in p.accs.iter_mut().zip(aggs) {
                acc.grow(groups);
                let arg = spec.arg.as_ref().map(|a| eval_col(a, &b)).transpose()?;
                let by = spec.by.as_ref().map(|a| eval_col(a, &b)).transpose()?;
                acc.update(&gid, arg.as_deref(), by.as_deref(), few.as_ref());
            }
            Ok(())
        };
        make(i, &mut |piece| {
            for mut b in morsels_for(piece, long) {
                if wide {
                    in_halves(b, true, &|b| beside(b, &shared), &mut |mut b, more| {
                        let large = more.iter().map(|c| c.data.bytes()).sum::<usize>() >= 1 << 20;
                        b.cols.extend(more);
                        one(b, large)
                    })?;
                    continue;
                }
                for e in &shared {
                    let c = eval(e, &b)?.held_col(b.rows)?;
                    b.cols.push(c);
                }
                one(b, long)?;
            }
            Ok(())
        })?;
        shares.say(&mut p, global)?;
        if held.rows > 0 {
            shares.spare.lock().unwrap_or_else(|e| e.into_inner()).push(held);
        }
        // The piece's keys are its own, but for the ends of its range that
        // a neighbour's range ends at too: those groups wait for the merge,
        // the others are done.
        if let Some((bounds, done)) = early
            && int_key
            && !floats
            && !elsewhere
            && p.inull.is_none()
            && p.ikeys.len() == p.groups
            && let (lo, hi, lo_shared, hi_shared) = bounds[i]
            && p.irange.is_none_or(|(a, b)| a >= lo && b <= hi)
        {
            if p.groups == 0 {
                return Ok(None);
            }
            let mut shared = Vec::with_capacity(2);
            if lo_shared {
                shared.push(lo);
            }
            if hi_shared && !shared.contains(&hi) {
                shared.push(hi);
            }
            let mut q = Partial::new(aggs);
            let mut skip = vec![false; p.groups];
            for k in shared {
                let Some(g) = p.int_group(k) else { continue };
                let one = Col { ty: keys[0].ty, db: keys[0].db.clone(), data: Data::I64(vec![k]), nulls: None };
                let to = q.int_gids(&one, &[k])[0] as usize;
                for (j, (x, y)) in q.accs.iter_mut().zip(p.accs.iter()).enumerate() {
                    x.grow(to + 1);
                    let pad = folds[j].arg.as_ref().is_some_and(|a| padded(&a.db));
                    x.merge(to, y, g as usize, pad);
                }
                skip[g as usize] = true;
            }
            room::take(-(p.said as i64));
            shares.held.fetch_sub(p.said as i64, Ordering::Relaxed);
            p.said = 0;
            let mut ints = vec![None; p.groups];
            for (g, k) in p.int_keys() {
                ints[g as usize] = Some(k);
            }
            p.ints = Some(ints);
            let b = finish_groups(p, keys, folds)?;
            let b = folds.kept(if skip.iter().any(|x| *x) {
                let keep: Vec<bool> = skip.iter().map(|x| !x).collect();
                b.filter(&keep)
            } else {
                b
            })?;
            if b.rows > 0 {
                done.lock().unwrap_or_else(|e| e.into_inner()).push(b);
            }
            if q.groups > 0 {
                idle.lock().unwrap_or_else(|e| e.into_inner()).0.push((q, Coded::default()));
            }
            return Ok(None);
        }
        if floats {
            return Ok(Some(p));
        }
        let mut idle = idle.lock().unwrap_or_else(|e| e.into_inner());
        if !idle.1
            && let Some((lo, hi)) = p.irange
        {
            idle.1 = idle.0.iter().any(|(q, _)| q.irange.is_some_and(|(l, h)| lo < h && l < hi));
        }
        idle.0.push((p, coded));
        Ok(None)
    };
    let mut own = try_par((0..pieces).collect(), &fold)?;
    if tail {
        own.push(fold(pieces)?);
    }
    let mut partials: Vec<Partial> = own.into_iter().flatten().collect();
    partials.extend(idle.into_inner().unwrap_or_else(|e| e.into_inner()).0.into_iter().map(|(p, _)| p));
    // Merge. Each partial's groups go to one of `parts` partitions by their
    // key's hash, and the partitions merge in parallel, each into a total of
    // its own; their groups are then listed one partition after another.
    if global {
        let mut total = Partial::new(&aggs);
        total.groups = 1;
        for a in total.accs.iter_mut() {
            a.grow(1);
        }
        // (Each let go of once it is in the total.)
        for p in partials {
            if p.groups == 0 {
                continue;
            }
            for (j, (a, b)) in total.accs.iter_mut().zip(p.accs.iter()).enumerate() {
                let pad = aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db));
                a.merge(0, b, 0, pad);
            }
            total.say();
            room::take(-(p.said as i64));
            room::may_stay(total.said)?;
        }
        return Ok(vec![aggs.kept(finish_groups(total, keys, aggs)?)?]);
    }
    if let Some(out) = shares.finish(&partials, keys, aggs)? {
        return Ok(out);
    }
    // Integer keys whose partials hold disjoint ranges (rows stored in key
    // order): each partial's groups are final as they are.
    if let Some(out) = disjoint_int_groups(&mut partials, keys, aggs)? {
        return Ok(out);
    }
    if int_key {
        return merge_ints(&partials, keys, aggs);
    }
    merge_keyed(&partials, keys, aggs)
}

/// [`aggregate_pieces`]' merge of partials grouped by any other keys: their
/// groups split by the keys' hashes, each split merged by a worker of its
/// own.
fn merge_keyed(partials: &[Partial], keys: &[BE], aggs: Folds<'_>) -> Result<Vec<Batch>, String> {
    if let [p] = partials
        && p.groups < 20_000
    {
        let all: Vec<u32> = (0..p.groups as u32).collect();
        return Ok(vec![merge_part(std::iter::once((p, &all[..])), keys, aggs)?]);
    }
    let seen: usize = partials.iter().map(|p| p.groups).sum();
    let parts = if seen < 20_000 { 1 } else { threads().max(1) };
    let routed: Vec<Vec<Vec<u32>>> = try_par(partials.iter().collect(), |p: &Partial| {
        let mut to: Vec<Vec<u32>> = vec![Vec::with_capacity(p.groups / parts + 1); parts];
        for (g, h) in p.keys.hashes.iter().enumerate() {
            to[((h >> 32) * parts as u64 >> 32) as usize].push(g as u32);
        }
        Ok(to)
    })?;
    try_par((0..parts).collect(), |part| {
        merge_part(partials.iter().zip(&routed).map(|(p, r)| (p, &r[part][..])), keys, aggs)
    })
}

/// The groups `from` of each partial merged into one batch of rows.
fn merge_part<'a>(
    partials: impl Iterator<Item = (&'a Partial, &'a [u32])>,
    keys: &[BE],
    aggs: Folds<'_>,
) -> Result<Batch, String> {
    let mut total = Partial::new(&aggs);
    let partials: Vec<_> = partials.filter(|(_, from)| !from.is_empty()).collect();
    // Room for the largest share; all of them where that is little.
    let (most, all) = partials.iter().fold((0, 0), |(m, a), (_, f)| (f.len().max(m), a + f.len()));
    total.keys = Groups::new(if all <= 1 << 16 { all } else { most });
    for (p, from) in partials {
        let hashes: Vec<u64> = from.iter().map(|g| p.keys.hashes[*g as usize]).collect();
        let to = total.keys.of_hashed(&p.keys.cols, Some(from), &hashes);
        total.groups = total.keys.len();
        for (j, (a, b)) in total.accs.iter_mut().zip(&p.accs).enumerate() {
            a.grow(total.groups);
            a.merge_all(&to, b, from, aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db)));
        }
    }
    aggs.kept(finish_groups(total, keys, aggs)?)
}

/// Whether the integer keys `v` lie far apart and in no order: a worker that
/// grouped them by itself would meet most of the table's groups.
fn scattered(v: &[i64]) -> bool {
    if v.len() < 2 {
        return false;
    }
    let (lo, hi) = vec64::min_max(kernels(), v);
    hi as i128 - lo as i128 > 1 << 17 && v.windows(2).map(|w| (w[0] > w[1]) as usize).sum::<usize>() * 8 > v.len()
}

/// Rows a worker has yet to fold into the groups all workers share: the key
/// columns, the keys' hashes (not for an integer key), the arguments.
#[derive(Default)]
struct Held {
    batches: Vec<Batch>,
    rows: usize,
    /// What their texts take written out: computed ones may be long.
    text: usize,
}

/// What a worker holds of rows with long texts before it folds them.
const HELD_TEXT: usize = 16 << 20;

/// Groups kept once for all workers, in parts by their key. A worker gathers
/// rows, splits them by part, and folds each part's under that part's lock:
/// what one part holds fits a core's own cache, however many groups there
/// are, and no group is made twice.
struct Shares<'a> {
    aggs: &'a [AggSpec],
    /// The distinct arguments, and which of them each aggregate takes.
    args: Vec<&'a BE>,
    arg_of: Vec<[Option<usize>; 2]>,
    int_key: bool,
    parts: std::sync::OnceLock<Parts>,
    /// What workers hold between two pieces.
    spare: Mutex<Vec<Held>>,
    /// The groups take the room there is: the rows from now on are written
    /// to a file in parts, and grouped a part at a time when all are there.
    full: AtomicBool,
    /// What all the groups hold, every worker's.
    held: std::sync::atomic::AtomicI64,
    file: Mutex<Option<Arc<spill::Parts>>>,
}

struct Parts {
    /// An integer key's part: its distance from `lo`, shifted.
    lo: i64,
    shift: u32,
    all: Vec<Mutex<Partial>>,
}

impl Parts {
    /// The part of integer key `k`; those outside the range the parts were
    /// made for go to the first and the last.
    #[inline(always)]
    fn of_int(&self, k: i64) -> u32 {
        ((k.saturating_sub(self.lo).max(0) as u64) >> self.shift).min(self.all.len() as u64 - 1) as u32
    }

    /// The part of a key whose hash is `h`.
    #[inline(always)]
    fn of_hash(&self, h: u64) -> u32 {
        ((h >> 32) * self.all.len() as u64 >> 32) as u32
    }
}

/// The places of `parts` by part (`n` of them), and where each part's end.
pub(super) fn by_part(parts: &[u32], n: usize) -> (Vec<u32>, Vec<usize>) {
    let mut ends = vec![0usize; n + 1];
    parts.iter().for_each(|p| ends[*p as usize + 1] += 1);
    (0..n).for_each(|i| ends[i + 1] += ends[i]);
    let mut at = ends.clone();
    let mut order = vec![0u32; parts.len()];
    for (i, p) in parts.iter().enumerate() {
        order[at[*p as usize]] = i as u32;
        at[*p as usize] += 1;
    }
    (order, ends)
}

/// Parts a spill file has.
const SPILL_PARTS: usize = 128;

/// The spill part of an integer key (`None`: NULL).
#[inline(always)]
fn part_of_int(k: Option<i64>) -> u32 {
    k.map_or(0, |k| spill::part_of(k as u64, SPILL_PARTS))
}

impl<'a> Shares<'a> {
    /// Parts the groups are kept in, and the rows a worker gathers first.
    const PARTS: usize = 128;
    const ROWS: usize = 1 << 16;

    fn new(aggs: &'a [AggSpec], int_key: bool) -> Shares<'a> {
        let mut args: Vec<&BE> = Vec::new();
        let mut texts: Vec<String> = Vec::new();
        let arg_of = aggs
            .iter()
            .map(|a| {
                [&a.arg, &a.by].map(|arg| {
                    let arg = arg.as_ref()?;
                    let text = format!("{arg:?}");
                    Some(texts.iter().position(|t| *t == text).unwrap_or_else(|| {
                        args.push(arg);
                        texts.push(text);
                        args.len() - 1
                    }))
                })
            })
            .collect();
        Shares { aggs, args, arg_of, int_key, parts: std::sync::OnceLock::new(), spare: Mutex::default(), full: AtomicBool::new(false), held: Default::default(), file: Mutex::default() }
    }

    /// Whether rows of hashed keys are to come here: a worker has met many
    /// groups, and hardly any of them twice.
    fn many(&self, p: &Partial) -> bool {
        self.parts.get().is_some() || (p.groups > 1 << 14 && p.groups * 2 > p.seen)
    }

    /// Holds the rows of `b`, whose keys are `keys`, and folds what is held
    /// when that is enough.
    fn take(&self, held: &mut Held, keys: Vec<std::borrow::Cow<Col>>, hashes: Option<Vec<u64>>, b: &Batch) -> Result<(), String> {
        let mut keys: Vec<Col> = keys.into_iter().map(std::borrow::Cow::into_owned).collect();
        if let Some(h) = hashes {
            let h = h.into_iter().map(|h| h as i64).collect();
            keys.push(Col { ty: Ty::Int, db: Ty::Int.db(), data: Data::I64(h), nulls: None });
        }
        for a in &self.args {
            keys.push(eval_col(a, b)?.into_owned());
        }
        held.rows += b.rows;
        let b = Batch::new(keys, b.rows);
        held.text += b.spread();
        held.batches.push(b);
        if held.rows + MORSEL > Self::ROWS || held.text >= HELD_TEXT.min(room::piece_most()) {
            self.fold(std::mem::take(held), Self::PARTS)?;
        }
        Ok(())
    }

    /// The parts, made for the keys `cols` when there are none yet.
    fn parts(&self, cols: &[Col], parts: usize) -> &Parts {
        self.parts.get_or_init(|| {
            let (lo, hi) = match cols.first().map(|c| &c.data) {
                Some(Data::I64(v)) if self.int_key && !v.is_empty() => vec64::min_max(kernels(), v),
                _ => (0, 0),
            };
            let span = hi.saturating_sub(lo) as u64;
            let shift = (0..64).find(|s| span >> s < parts as u64).unwrap_or(63);
            Parts { lo, shift, all: (0..parts).map(|_| Mutex::new(Partial::new(self.aggs))).collect() }
        })
    }

    fn fold(&self, held: Held, parts: usize) -> Result<(), String> {
        static TURN: AtomicUsize = AtomicUsize::new(0);
        if held.rows == 0 {
            return Ok(());
        }
        let mut b = Batch::concat(held.batches, &[]);
        let keys = b.cols.len() - self.args.len() - !self.int_key as usize;
        if self.full.load(Ordering::Relaxed) {
            let to = match &b.cols[if self.int_key { 0 } else { keys }] {
                Col { data: Data::I64(v), nulls: Some(n), .. } if self.int_key => v.iter().zip(n).map(|(k, n)| part_of_int((!n).then_some(*k))).collect(),
                Col { data: Data::I64(v), .. } if self.int_key => v.iter().map(|k| part_of_int(Some(*k))).collect::<Vec<u32>>(),
                Col { data: Data::I64(h), .. } => h.iter().map(|h| spill::part_of(*h as u64, SPILL_PARTS)).collect(),
                _ => return Err("group keys held as another type".into()),
            };
            if !self.int_key {
                // Made again from the keys when they are read back.
                b.cols.remove(keys);
            }
            return self.file()?.put(&b, &to);
        }
        let parts = self.parts(&b.cols, parts);
        let at: Vec<u32> = match (&b.cols[if self.int_key { 0 } else { keys }].data, self.int_key) {
            // The NULL key's group is the first part's.
            (Data::I64(v), true) => match &b.cols[0].nulls {
                Some(n) => v.iter().zip(n).map(|(k, n)| if *n { 0 } else { parts.of_int(*k) }).collect(),
                None => v.iter().map(|k| parts.of_int(*k)).collect(),
            },
            (Data::I64(h), false) => h.iter().map(|h| parts.of_hash(*h as u64)).collect(),
            _ => return Err("group keys held as another type".into()),
        };
        let n = parts.all.len();
        let (order, ends) = by_part(&at, n);
        let fold = |part: usize, p: &mut Partial| -> Result<(), String> {
            let rows = &order[ends[part]..ends[part + 1]];
            let args: Vec<Col> = b.cols[b.cols.len() - self.args.len()..].iter().map(|c| c.gather(rows)).collect();
            let gid = if self.int_key {
                let k = b.cols[0].gather(rows);
                let Data::I64(v) = &k.data else { return Err("an integer key held as another type".into()) };
                p.int_gids(&k, v)
            } else {
                let Data::I64(h) = &b.cols[keys].data else { return Err("hashes held as another type".into()) };
                let h: Vec<u64> = rows.iter().map(|i| h[*i as usize] as u64).collect();
                let gid = p.keys.of_hashed(&b.cols[..keys], Some(rows), &h);
                p.groups = p.keys.len();
                gid
            };
            self.add(p, &gid, &args);
            self.say(p, false)
        };
        // Each worker starts at another part, and comes back to those that
        // were another's at the time.
        let first = TURN.fetch_add(1, Ordering::Relaxed).wrapping_mul(37);
        let mut busy = Vec::new();
        for part in (0..n).map(|i| (first.wrapping_add(i)) % n).filter(|p| ends[*p] < ends[*p + 1]) {
            match parts.all[part].try_lock() {
                Ok(mut p) => fold(part, &mut p)?,
                Err(_) => busy.push(part),
            }
        }
        for part in busy {
            let mut p = parts.all[part].lock().map_err(|_| "a worker failed while it grouped")?;
            fold(part, &mut p)?;
        }
        Ok(())
    }

    /// Says what `p`, one of the sets of groups, holds now, and turns to a
    /// file when they all hold too much. (One group cannot, and ends the
    /// statement.)
    fn say(&self, p: &mut Partial, global: bool) -> Result<(), String> {
        let before = p.said as i64;
        p.say();
        let more = p.said as i64 - before;
        let all = self.held.fetch_add(more, Ordering::Relaxed) + more;
        if global {
            return room::grown(0);
        }
        if room::tight(all.max(0) as usize) {
            self.full.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    /// The arguments `args` of rows of the groups `gid` to `p`.
    fn add(&self, p: &mut Partial, gid: &[u32], args: &[Col]) {
        let few = Few::new(gid, p.groups);
        for (acc, [arg, by]) in p.accs.iter_mut().zip(&self.arg_of) {
            acc.grow(p.groups);
            acc.update(gid, arg.map(|a| &args[a]), by.map(|a| &args[a]), few.as_ref());
        }
    }

    fn file(&self) -> Result<Arc<spill::Parts>, String> {
        let mut file = self.file.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(f) = &*file {
            return Ok(f.clone());
        }
        let new = Arc::new(spill::Parts::new(SPILL_PARTS, Vec::new())?);
        Ok(file.insert(new).clone())
    }

    /// [`Self::finish`] when rows were written to a file: part by part, the
    /// groups there were by then, and the rows since.
    fn finish_parts(&self, file: &spill::Parts, held: &[&Partial], keys: &[BE], aggs: Folds<'_>) -> Result<Vec<Batch>, String> {
        file.finish()?;
        log::debug!("columnar: a GROUP BY wrote {} MB to a file in {} parts", file.written() >> 20, file.len());
        let routed: Vec<(Vec<u32>, Vec<usize>)> = try_par(held.to_vec(), |p: &Partial| {
            let at: Vec<u32> = if self.int_key {
                (0..p.ikeys.len()).map(|g| part_of_int((Some(g as u32) != p.inull).then(|| p.ikeys[g]))).collect()
            } else {
                p.keys.hashes.iter().map(|h| spill::part_of(*h, SPILL_PARTS)).collect()
            };
            Ok(by_part(&at, SPILL_PARTS))
        })?;
        // As many at once as there is room for, were every row a group.
        let most = (0..file.len()).map(|p| file.size(p).0).max().unwrap_or(0);
        let each = most * (32 + 24 * (keys.len() + aggs.len())) + (1 << 20);
        let at_once = (room::left() as usize / each).clamp(1, threads());
        try_par_on(at_once, (0..file.len()).collect(), |part| {
            let mut total = Partial::new(&aggs);
            for (p, (order, ends)) in held.iter().zip(&routed) {
                self.merge(&mut total, p, &order[ends[part]..ends[part + 1]], keys, aggs);
            }
            for block in file.blocks(part) {
                let b = file.read(block)?;
                let (by, args) = b.cols.split_at(b.cols.len() - self.args.len());
                let gid = if self.int_key {
                    let Data::I64(v) = &by[0].data else { return Err("an integer key held as another type".into()) };
                    total.int_gids(&by[0], v)
                } else {
                    let h = total.keys.hash(by, b.rows);
                    let gid = total.keys.of_hashed(by, None, &h);
                    total.groups = total.keys.len();
                    gid
                };
                self.add(&mut total, &gid, args);
                total.say();
                room::may_stay(total.said)?;
            }
            let held = total.said;
            let out = self.total(total, keys, aggs);
            room::take(-(held as i64));
            out
        })
    }

    /// The groups `from` of `p` into `total`.
    fn merge(&self, total: &mut Partial, p: &Partial, from: &[u32], keys: &[BE], aggs: Folds<'_>) {
        if from.is_empty() {
            return;
        }
        let to = if self.int_key {
            let v: Vec<i64> = from.iter().map(|g| p.ikeys[*g as usize]).collect();
            let nulls = p.inull.map(|n| from.iter().map(|g| *g == n).collect());
            let k = Col { ty: keys[0].ty, db: keys[0].db.clone(), data: Data::I64(v), nulls };
            let Data::I64(v) = &k.data else { unreachable!("made above") };
            total.int_gids(&k, v)
        } else {
            let h: Vec<u64> = from.iter().map(|g| p.keys.hashes[*g as usize]).collect();
            let to = total.keys.of_hashed(&p.keys.cols, Some(from), &h);
            total.groups = total.keys.len();
            to
        };
        for (j, (a, b)) in total.accs.iter_mut().zip(&p.accs).enumerate() {
            a.grow(total.groups);
            a.merge_all(&to, b, from, aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db)));
        }
    }

    fn total(&self, mut total: Partial, keys: &[BE], aggs: Folds<'_>) -> Result<Batch, String> {
        if self.int_key {
            let mut ints = vec![None; total.groups];
            total.int_keys().for_each(|(g, k)| ints[g as usize] = Some(k));
            total.ints = Some(ints);
        }
        aggs.kept(finish_groups(total, keys, aggs)?)
    }

    /// Every group, those of `partials` merged in; `None` when no rows came
    /// here.
    fn finish(mut self, partials: &[Partial], keys: &[BE], aggs: Folds<'_>) -> Result<Option<Vec<Batch>>, String> {
        let spare = std::mem::take(&mut *self.spare.lock().unwrap_or_else(|e| e.into_inner()));
        let left: usize = spare.iter().map(|h| h.rows).sum();
        if left > 0 {
            let parts = (left / 512).clamp(1, Self::PARTS);
            try_par(spare, |h| self.fold(h, parts))?;
        }
        let file = self.file.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(file) = file {
            let mine: Vec<Partial> = match self.parts.get_mut() {
                Some(p) => std::mem::take(&mut p.all).into_iter().map(|p| p.into_inner().unwrap_or_else(|e| e.into_inner())).collect(),
                None => Vec::new(),
            };
            let held: Vec<&Partial> = partials.iter().chain(&mine).filter(|p| p.groups > 0).collect();
            return self.finish_parts(&file, &held, keys, aggs).map(Some);
        }
        let Some(parts) = self.parts.take() else { return Ok(None) };
        // The groups workers have of their own, by part.
        let routed: Vec<(Vec<u32>, Vec<usize>)> = try_par(partials.iter().collect(), |p: &Partial| {
            let at: Vec<u32> = if self.int_key {
                let mut at: Vec<u32> = p.ikeys.iter().map(|k| parts.of_int(*k)).collect();
                if let Some(n) = p.inull {
                    at[n as usize] = 0;
                }
                at
            } else {
                p.keys.hashes.iter().map(|h| parts.of_hash(*h)).collect()
            };
            Ok(by_part(&at, parts.all.len()))
        })?;
        let all: Vec<(usize, Mutex<Partial>)> = parts.all.into_iter().enumerate().collect();
        let out = try_par(all, |(part, total)| {
            let mut total = total.into_inner().map_err(|_| "a worker failed while it grouped")?;
            for (p, (order, ends)) in partials.iter().zip(&routed) {
                self.merge(&mut total, p, &order[ends[part]..ends[part + 1]], keys, aggs);
            }
            self.total(total, keys, aggs)
        })?;
        Ok(Some(out))
    }
}

/// `exprs` as columns to stand after those of `b`, each written over these
/// and the ones before it.
fn beside(b: &Batch, exprs: &[BE]) -> Result<Vec<Col>, String> {
    let mut all = b.clone();
    let own = all.cols.len();
    for e in exprs {
        let c = eval(e, &all)?.held_col(all.rows)?;
        all.cols.push(c);
    }
    Ok(all.cols.split_off(own))
}

/// The arithmetic subexpressions found more than once among `aggs`'
/// arguments, each written over the input's columns and those before it
/// (as column `width + j`), and the aggregates with them replaced.
fn share_args(aggs: &[AggSpec], width: usize) -> (Vec<BE>, Vec<AggSpec>) {
    // Each is told by its whole text, which for one long chain would be the
    // square of its length: arguments past `MOST_SHARED` are left as written.
    const MOST_SHARED: usize = 256;
    fn past(e: &BE, left: &mut usize) -> bool {
        let K::Arith(_, l, r) = &e.k else { return false };
        if *left == 0 {
            return true;
        }
        *left -= 1;
        past(l, left) || past(r, left)
    }
    let mut left = MOST_SHARED;
    if aggs.iter().filter_map(|a| a.arg.as_ref()).any(|e| past(e, &mut left)) {
        return (Vec::new(), aggs.to_vec());
    }
    fn walk(e: &BE, seen: &mut Vec<(String, usize, BE)>) {
        if let K::Arith(_, l, r) = &e.k {
            walk(l, seen);
            walk(r, seen);
            let key = format!("{e:?}");
            match seen.iter_mut().find(|(k, ..)| *k == key) {
                Some(x) => x.1 += 1,
                None => seen.push((key, 1, e.clone())),
            }
        }
    }
    fn rewrite(e: &BE, shared: &[(String, BE)], width: usize, skip_self: bool) -> BE {
        if let K::Arith(op, l, r) = &e.k {
            if !skip_self {
                let key = format!("{e:?}");
                if let Some(j) = shared.iter().position(|(k, _)| *k == key) {
                    return BE { k: K::Col(width + j), ty: e.ty, db: e.db.clone() };
                }
            }
            return BE {
                k: K::Arith(*op, Box::new(rewrite(l, shared, width, false)), Box::new(rewrite(r, shared, width, false))),
                ty: e.ty,
                db: e.db.clone(),
            };
        }
        e.clone()
    }
    let mut seen = Vec::new();
    for a in aggs {
        if let Some(e) = &a.arg {
            walk(e, &mut seen);
        }
    }
    // Children are walked first, so a shared subexpression precedes any
    // shared one containing it.
    let shared: Vec<(String, BE)> = seen.into_iter().filter(|(_, n, _)| *n >= 2).map(|(k, _, e)| (k, e)).collect();
    if shared.is_empty() || width == 0 {
        return (Vec::new(), aggs.to_vec());
    }
    let extra: Vec<BE> = shared.iter().map(|(_, e)| rewrite(e, &shared, width, true)).collect();
    let aggs = aggs
        .iter()
        .map(|a| AggSpec { arg: a.arg.as_ref().map(|e| rewrite(e, &shared, width, false)), ..a.clone() })
        .collect();
    (extra, aggs)
}

/// [`aggregate_pieces`]' merge when every partial grouped one integer key
/// and no two partials' key ranges overlap (at most one holding the NULL
/// group): the partials' own groups, each finished alone. `None` otherwise.
fn disjoint_int_groups(partials: &mut Vec<Partial>, keys: &[BE], aggs: Folds<'_>) -> Result<Option<Vec<Batch>>, String> {
    if keys.len() != 1 || partials.len() < 2 {
        return Ok(None);
    }
    let mut ranges: Vec<(i64, i64, usize)> = Vec::with_capacity(partials.len());
    let mut nulls = 0;
    for (i, p) in partials.iter().enumerate() {
        if p.ikeys.len() != p.groups {
            return Ok(None);
        }
        nulls += p.inull.is_some() as usize;
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for (_, k) in p.int_keys() {
            lo = lo.min(k);
            hi = hi.max(k);
        }
        if lo <= hi {
            ranges.push((lo, hi, i));
        }
    }
    if nulls > 1 {
        return Ok(None);
    }
    ranges.sort_unstable();
    // Neighbours may share their boundary key (one order's rows split
    // between two row groups); beyond that, no overlap.
    if ranges.windows(2).any(|w| w[0].1 > w[1].0) {
        return Ok(None);
    }
    // A shared key's group is merged into the first partial holding it and
    // left out of the others.
    let mut skip: Vec<Vec<bool>> = partials.iter().map(|p| vec![false; p.groups]).collect();
    let mut owner: Option<(i64, usize, u32)> = None;
    for &(lo, hi, i) in &ranges {
        if let Some((k, oi, og)) = owner
            && k == lo
        {
            let g = partials[i].int_group(lo).ok_or("a partial's range names a key it lacks")?;
            let (to, from) = if oi < i {
                let (a, b) = partials.split_at_mut(i);
                (&mut a[oi], &b[0])
            } else {
                let (a, b) = partials.split_at_mut(oi);
                (&mut b[0], &a[i])
            };
            for (j, (x, y)) in to.accs.iter_mut().zip(from.accs.iter()).enumerate() {
                let pad = aggs[j].arg.as_ref().is_some_and(|a| padded(&a.db));
                x.merge(og as usize, y, g as usize, pad);
            }
            skip[i][g as usize] = true;
            if hi == lo {
                continue;
            }
        }
        owner = Some((hi, i, partials[i].int_group(hi).ok_or("a partial's range names a key it lacks")?));
    }
    let parts: Vec<(Partial, Vec<bool>)> = std::mem::take(partials).into_iter().zip(skip).collect();
    let done = try_par(parts, |(mut p, skip)| {
        let mut ints = vec![None; p.groups];
        for (g, k) in p.int_keys() {
            ints[g as usize] = Some(k);
        }
        p.ints = Some(ints);
        let b = finish_groups(p, keys, aggs)?;
        aggs.kept(if skip.iter().any(|x| *x) {
            let keep: Vec<bool> = skip.iter().map(|x| !x).collect();
            b.filter(&keep)
        } else {
            b
        })
    })?;
    Ok(Some(done))
}

/// [`aggregate_pieces`]' merge of partials grouped by one integer key:
/// the keys split into ranges (or by hash, when they lie far apart), each
/// merged by a worker of its own into an array over its range.
fn merge_ints(partials: &[Partial], keys: &[BE], aggs: Folds<'_>) -> Result<Vec<Batch>, String> {
    let seen: usize = partials.iter().map(|p| p.ikeys.len()).sum();
    let parts = if seen < 20_000 { 1 } else { threads().max(1) };
    let (lo, hi) = partials
        .iter()
        .flat_map(|p| p.int_keys())
        .fold((i64::MAX, i64::MIN), |(lo, hi), (_, k)| (lo.min(k), hi.max(k)));
    let span = (hi as i128 - lo as i128 + 1).max(1);
    let width = (span <= seen as i128 * 8 + 1024).then(|| (span as u64).div_ceil(parts as u64));
    let part_of = |k: i64| -> usize {
        match width {
            Some(w) => (k.wrapping_sub(lo) as u64 / w) as usize,
            None => ((k as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize % parts,
        }
    };
    // Each partial's groups by the part they go to.
    let routed: Vec<Vec<Vec<u32>>> = try_par((0..partials.len()).collect(), |i| {
        let p = &partials[i];
        let mut to: Vec<Vec<u32>> = vec![Vec::with_capacity(p.ikeys.len() / parts + 1); parts];
        p.int_keys().for_each(|(g, k)| to[part_of(k)].push(g));
        Ok(to)
    })?;
    let totals = try_par((0..parts).collect(), |part| {
        let mut total = Partial::new(&aggs);
        let mut ints: Vec<Option<i64>> = Vec::new();
        let base = width.map(|w| (lo as i128 + part as i128 * w as i128, vec![u32::MAX; w as usize]));
        let (base, mut heads) = base.unwrap_or_default();
        let mut table: KeyTable<u64> = KeyTable::with_capacity(0);
        let mut null: Option<u32> = None;
        let mut to: Vec<u32> = Vec::new();
        for (p, routed) in partials.iter().zip(&routed) {
            let mut from: std::borrow::Cow<[u32]> = std::borrow::Cow::Borrowed(&routed[part]);
            to.clear();
            for g in from.iter() {
                let k = p.ikeys[*g as usize];
                let n = ints.len() as u32;
                let t = if width.is_some() {
                    let h = &mut heads[(k as i128 - base) as usize];
                    if *h == u32::MAX {
                        *h = n;
                    }
                    *h
                } else {
                    table.entry(k as u64, n).map_or(n, |g| *g)
                };
                if t == n {
                    ints.push(Some(k));
                }
                to.push(t);
            }
            if part == 0
                && let Some(g) = p.inull
            {
                let t = *null.get_or_insert_with(|| {
                    ints.push(None);
                    ints.len() as u32 - 1
                });
                to.push(t);
                from.to_mut().push(g);
            }
            for (j, (a, b)) in total.accs.iter_mut().zip(&p.accs).enumerate() {
                a.grow(ints.len());
                let pad = aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db));
                a.merge_all(&to, b, &from, pad);
            }
        }
        total.groups = ints.len();
        total.ints = Some(ints);
        aggs.kept(finish_groups(total, keys, aggs)?)
    })?;
    Ok(totals)
}

/// The output rows of merged groups: their keys, then each aggregate.
fn finish_groups(total: Partial, keys: &[BE], aggs: Folds<'_>) -> Result<Batch, String> {
    let groups = total.groups;
    let mut cols = Vec::with_capacity(keys.len() + aggs.len());
    if total.ints.as_ref().is_some_and(|v| v.len() != groups) || (total.ints.is_some() && keys.len() != 1) {
        return Err("integer and other group keys mixed".into());
    }
    if let (Some(ints), [k]) = (&total.ints, keys) {
        let any_null = ints.iter().any(|x| x.is_none());
        cols.push(Col {
            ty: k.ty,
            db: k.db.clone(),
            data: Data::I64(ints.iter().map(|x| x.unwrap_or(0)).collect()),
            nulls: any_null.then(|| ints.iter().map(|x| x.is_none()).collect()),
        });
    } else {
        let mut held = total.keys.cols.into_iter();
        for k in keys {
            cols.push(match held.next() {
                Some(c) => Col { ty: k.ty, db: k.db.clone(), ..c },
                None => Col { ty: k.ty, db: k.db.clone(), data: Data::empty(k.ty, 0), nulls: None },
            });
        }
    }
    for (acc, spec) in total.accs.into_iter().zip(aggs.specs) {
        cols.push(acc.finish(spec)?);
    }
    Ok(Batch::new(cols, groups))
}

/// For `DELETE … WHERE` on a column-only table: of `plan`, a filtered read
/// of one table (`SELECT 1 FROM t WHERE …`, planned), the rows of each of
/// its frozen groups the condition is true for, a flag a row, by group;
/// groups with none are left out, and so are the rows outside groups. A row
/// that is gone already is not looked at: the condition may fail on it.
pub(super) fn matching(plan: &Plan, ctx: &Ctx) -> Result<Vec<super::Hits>, String> {
    let mut node = plan;
    while let Plan::Project { input, .. } = node {
        node = input;
    }
    let mut preds: Vec<&BE> = Vec::new();
    while let Plan::Filter { input, pred } = node {
        preds.push(pred);
        node = input;
    }
    let Plan::Scan { table, cols, filter } = node else {
        return Err("its condition is not one the columnar engine tests a row at a time".into());
    };
    let seg = segment(table, ctx);
    let shape = node.shape();
    let emit: Emit = shape.iter().enumerate().map(|(i, (_, db))| (i, db.clone())).collect();
    let mut conds: Vec<&BE> = filter.iter().collect();
    conds.extend(preds);
    let mut out = Vec::new();
    for g in &table.groups {
        // (Rows outside the groups are the row files', deleted there.)
        if g.made.is_some() {
            continue;
        }
        if filter.as_ref().is_some_and(|f| pruned(f, g, table, cols)) {
            continue;
        }
        // The rows that are left, by their numbers in the group.
        let left: Option<Vec<u32>> = g.gone.as_ref().map(|bits| {
            (0..g.rows).filter(|i| !crate::core::columnar::marks::bit(bits, *i as usize)).collect()
        });
        let of = g.rows as usize;
        let rows = left.as_ref().map_or(of, |left| left.len());
        if rows == 0 {
            continue;
        }
        let b = if cols.is_empty() {
            Batch::new(Vec::new(), rows)
        } else {
            let opened = open_group(table, cols, &seg, g, ctx)?;
            let mut pieces = Vec::new();
            scan_group(table, cols, &[], &[], &emit, &opened, (0, of), &mut |b| {
                pieces.push(b);
                Ok(())
            })?;
            Batch::concat(pieces, &shape)
        };
        if b.rows != rows {
            return Err(format!("{}: a row group read {} rows of its {rows}", table.name, b.rows));
        }
        let mut hit = vec![true; rows];
        for c in &conds {
            let m = mask_of(&*eval_col(c, &b)?)?;
            match m.len() {
                1 if rows != 1 => {
                    if !m[0] {
                        hit.fill(false);
                    }
                }
                n if n == rows => hit.iter_mut().zip(m).for_each(|(h, m)| *h &= m),
                n => return Err(format!("{}: a condition gave {n} values for {rows} rows", table.name)),
            }
        }
        if hit.iter().any(|h| *h) {
            let hit = match &left {
                None => hit,
                Some(left) => {
                    let mut all = vec![false; of];
                    left.iter().zip(&hit).filter(|(_, hit)| **hit).for_each(|(i, _)| all[*i as usize] = true);
                    all
                }
            };
            out.push((g.meta.clone(), hit, g.gone.clone()));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::super::expr::Arith;
    use super::*;
    use crate::core::db_type::DbType;

    /// Rows that make long texts are taken few at a time, and every row once.
    #[test]
    fn wide_rows_are_taken_in_small_parts() {
        let whole = Batch { rows: 5000, ..Default::default() };
        let sizes: Vec<usize> = morsels_for(whole, true).map(|b| b.rows).collect();
        assert_eq!(sizes[0], super::super::expr::FIRST_PART);
        assert_eq!(sizes.iter().sum::<usize>(), 5000);
    }

    /// What two sums have in common is computed once; one long chain is not
    /// searched for it, which took the square of its length in memory.
    #[test]
    fn only_short_arguments_are_searched_for_common_parts() {
        let col = |i| BE::col(i, Ty::Int, DbType::I64);
        let add = |l: BE, r: BE| BE::new(K::Arith(Arith::Add, Box::new(l), Box::new(r)), Ty::Int);
        let sum = |e: BE| AggSpec { f: AggF::Sum, arg: Some(e), by: None, distinct: false, ty: Ty::Int, db: DbType::I64 };
        let both = [sum(add(add(col(0), col(1)), col(0))), sum(add(add(col(0), col(1)), col(1)))];
        assert_eq!(share_args(&both, 2).0.len(), 1);
        let long = (0..600).fold(col(0), |e, _| add(e, col(1)));
        let (shared, aggs) = share_args(&[sum(long.clone()), sum(long)], 2);
        assert!(shared.is_empty());
        assert_eq!(aggs.len(), 2);
    }
}
