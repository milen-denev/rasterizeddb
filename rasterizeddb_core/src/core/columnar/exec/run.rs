//! Runs a plan. Called on a blocking thread: the work is spread over
//! scoped OS threads (plan §3.4: not tokio tasks), and the segment reads are
//! the only waits, made through the runtime handle.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use hashbrown::HashMap;

use super::expr::{eval, eval_col, scalar_cmp, trim_pad, BE};
use super::plan::{AggF, AggSpec, JoinKind, Plan, SortKey, TableMeta};
use super::value::*;
use crate::simds::cpu::kernels;
use rasterizeddb_asm::table::KeyTable;
use rasterizeddb_asm::{group, pack, probe, vec64};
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
    let n = threads().min(items.len());
    if n <= 1 {
        return items.into_iter().map(f).collect();
    }
    let slots: Vec<Mutex<Option<T>>> = items.into_iter().map(|t| Mutex::new(Some(t))).collect();
    let out: Vec<Mutex<Option<R>>> = (0..slots.len()).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..n {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= slots.len() {
                    break;
                }
                let t = slots[i].lock().unwrap().take().unwrap();
                let r = f(t);
                *out[i].lock().unwrap() = Some(r);
            });
        }
    });
    out.into_iter().map(|m| m.into_inner().unwrap().unwrap()).collect()
}

fn try_par<T: Send, R: Send>(items: Vec<T>, f: impl Fn(T) -> Result<R, String> + Sync) -> Result<Vec<R>, String> {
    par_map(items, f).into_iter().collect()
}

pub struct Ctx {
    pub handle: tokio::runtime::Handle,
    /// [`Plan::Shared`] results already computed in this statement.
    pub shared: Mutex<Map<usize, Vec<Batch>>>,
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
        Plan::Shared { .. } => "Shared".into(),
        Plan::Union { .. } => "Union".into(),
    };
    log::warn!(
        "columnar trace: {}{what}: {rows} rows in {:.1} ms",
        "  ".repeat(depth - 1),
        started.elapsed().as_secs_f64() * 1000.0
    );
    Ok(out)
}

fn run_node(plan: &Plan, ctx: &Ctx) -> Result<Vec<Batch>, String> {
    match plan {
        Plan::One => Ok(vec![Batch::new(Vec::new(), 1)]),
        Plan::Shared { key, plan } => {
            if let Some(b) = ctx.shared.lock().unwrap().get(key) {
                return Ok(b.clone());
            }
            let out = run(plan, ctx)?;
            ctx.shared.lock().unwrap().insert(*key, out.clone());
            Ok(out)
        }
        // A scan, and an inner join probed by one, piece by piece: what the
        // join does not keep is never gathered, and its keys are asked for
        // by the scan itself.
        Plan::Scan { .. } => collect(&stream(plan, ctx, Vec::new())?, &plan.shape()),
        Plan::Join { kind: JoinKind::Inner, .. } if !RAW.load(Ordering::Relaxed) && streams(plan) => {
            collect(&stream(plan, ctx, Vec::new())?, &plan.shape())
        }
        Plan::Filter { input, pred } => {
            let batches = run(input, ctx)?;
            try_par(batches, |b| filter_batch(&b, pred))
        }
        Plan::Project { input, exprs } => {
            let batches = run(input, ctx)?;
            try_par(batches, |b| project(b, exprs))
        }
        Plan::Union { inputs, .. } => {
            let mut out = Vec::new();
            for p in inputs {
                out.extend(run(p, ctx)?);
            }
            Ok(out)
        }
        // ORDER BY … LIMIT n: only the first offset + n rows are put in order.
        Plan::Limit { input, limit: Some(limit), offset } if matches!(&**input, Plan::Sort { .. }) => {
            let Plan::Sort { input: sorted, keys } = &**input else { unreachable!() };
            let shape = sorted.shape();
            let all = Batch::concat(run(sorted, ctx)?, &shape);
            let top = (*offset as usize).saturating_add(*limit as usize);
            let idx = sort_idx(&all, keys, Some(top))?;
            let idx: Vec<u32> = idx.into_iter().skip(*offset as usize).take(*limit as usize).collect();
            Ok(vec![all.gather(&idx)])
        }
        Plan::Limit { input, limit, offset } => {
            let batches = run(input, ctx)?;
            let mut skip = *offset as usize;
            let mut left = limit.map_or(usize::MAX, |l| l as usize);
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
            Ok(out)
        }
        Plan::Sort { input, keys } => {
            let shape = input.shape();
            let batches = run(input, ctx)?;
            let all = Batch::concat(batches, &shape);
            Ok(vec![sort(&all, keys)?])
        }
        Plan::Distinct { input } => {
            let shape = input.shape();
            let batches = run(input, ctx)?;
            let all = Batch::concat(batches, &shape);
            let mut seen: Map<Vec<u8>, ()> = new_map();
            let mut keep = Vec::new();
            let mut key = Vec::new();
            for i in 0..all.rows {
                key.clear();
                encode_row_key(&all.cols, i, &mut key, true);
                if seen.insert(key.clone(), ()).is_none() {
                    keep.push(i as u32);
                }
            }
            Ok(vec![all.gather(&keep)])
        }
        Plan::Agg { input, keys, aggs } => {
            // A scan (filtered, projected) below: each worker makes a row
            // group's batch and folds it while it is in cache, nothing of the
            // input kept whole.
            if !RAW.load(Ordering::Relaxed) && streams(input) {
                let s = stream(input, ctx, Vec::new())?;
                return Ok(vec![aggregate_pieces(s.pieces, &*s.make, input.shape().len(), keys, aggs)?]);
            }
            let batches = run(input, ctx)?;
            Ok(vec![aggregate(batches, keys, aggs)?])
        }
        Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
            let lshape = left.shape();
            let rshape = right.shape();
            let lb = run(left, ctx)?;
            let rb = match keyed_agg(right, rkeys) {
                // The right side groups by the join key (a decorrelated
                // subquery): only the groups the left side's keys reach are
                // computed, its input filtered to them first.
                Some(k) if matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Semi)
                    && lb.iter().map(|b| b.rows).sum::<usize>() <= 1 << 18 =>
                {
                    match left_key_set(&lb, lkeys)? {
                        Some(set) => {
                            let input = run(k.input, ctx)?;
                            let filtered = try_par(input, |b| {
                                let kc = eval_cols(&b, &k.key)?;
                                let Keys::Int(v, nulls) = keys_of(&kc, b.rows) else { return Ok(b) };
                                let keep: Vec<bool> = (0..b.rows)
                                    .map(|i| !nulls.as_ref().is_some_and(|n| n[i]) && set.contains(&v[i]))
                                    .collect();
                                Ok(b.filter(&keep))
                            })?;
                            let grouped = vec![aggregate(filtered, k.keys, k.aggs)?];
                            match k.project {
                                Some(exprs) => try_par(grouped, |b| project(b, exprs))?,
                                None => grouped,
                            }
                        }
                        None => run(right, ctx)?,
                    }
                }
                // Only right rows that meet a left key matter here: the
                // scan below is asked for those.
                _ if matches!(kind, JoinKind::Semi | JoinKind::Anti | JoinKind::Left | JoinKind::Inner)
                    && !RAW.load(Ordering::Relaxed)
                    && streams(right)
                    && lb.iter().map(|b| b.rows).sum::<usize>() <= 1 << 20 =>
                {
                    let mut tests = Vec::new();
                    if let [BE { k: super::expr::K::Col(col), ty: Ty::Int | Ty::Date | Ty::Ts, .. }] = rkeys[..]
                        && let Some(table) = key_table(&lb, lkeys)?
                    {
                        tests.push(KeyTest { col, table });
                    }
                    let s = stream(right, ctx, tests)?;
                    collect(&s, &rshape)?
                }
                _ => run(right, ctx)?,
            };
            join(lb, rb, &lshape, &rshape, *kind, lkeys, rkeys, residual.as_ref())
        }
    }
}

/// A join's right side that groups by the join keys (one or two
/// integers): an `Agg`, or a `Project` over one passing the keys through.
struct KeyedAgg<'a> {
    input: &'a Plan,
    /// The join keys as the aggregate's input computes them.
    key: Vec<BE>,
    keys: &'a [BE],
    aggs: &'a [AggSpec],
    project: Option<&'a [BE]>,
}

fn keyed_agg<'a>(right: &'a Plan, rkeys: &[BE]) -> Option<KeyedAgg<'a>> {
    use super::expr::K;
    if rkeys.is_empty() || rkeys.len() > 2 {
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
        let k = keys.get(j)?;
        if !matches!(k.ty, Ty::Int | Ty::Date | Ty::Ts) {
            return None;
        }
        key.push(k.clone());
    }
    Some(KeyedAgg { input, key, keys, aggs, project })
}

/// The distinct non-NULL integer key tuples of `keys` over `batches`,
/// packed as [`keys_of`] packs them; `None` when they are not integers.
fn left_key_set(batches: &[Batch], keys: &[BE]) -> Result<Option<hashbrown::HashSet<i128, ahash::RandomState>>, String> {
    let mut set: hashbrown::HashSet<i128, ahash::RandomState> = hashbrown::HashSet::default();
    for b in batches {
        let kc = eval_cols(b, keys)?;
        let Keys::Int(v, nulls) = keys_of(&kc, b.rows) else { return Ok(None) };
        for (i, x) in v.iter().enumerate() {
            if !nulls.as_ref().is_some_and(|n| n[i]) {
                set.insert(*x);
            }
        }
    }
    Ok(Some(set))
}

fn mask_of(c: &Col) -> Result<Vec<bool>, String> {
    let Data::Bool(v) = &c.data else { return Err("a condition did not give booleans".into()) };
    Ok(match &c.nulls {
        None => v.clone(),
        Some(n) => v.iter().zip(n).map(|(x, null)| *x && !null).collect(),
    })
}

fn filter_batch(b: &Batch, pred: &BE) -> Result<Batch, String> {
    let m = eval_col(pred, b)?;
    Ok(b.filter(&mask_of(&m)?))
}

/// The batch's columns an expression list names: a column named once is
/// moved out, not copied.
fn project(b: Batch, exprs: &[BE]) -> Result<Batch, String> {
    use super::expr::K;
    let rows = b.rows;
    let mut uses = vec![0usize; b.cols.len()];
    for e in exprs {
        if let K::Col(i) = e.k {
            uses[i] += 1;
        }
    }
    // Computed values first, while the batch is whole.
    let mut out: Vec<Option<Col>> = Vec::with_capacity(exprs.len());
    for e in exprs {
        out.push(match e.k {
            K::Col(_) => None,
            _ => Some(eval(e, &b)?.into_col(rows)),
        });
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

type Seg = crate::core::storage_providers::backend::DbStorageProvider;

/// `RDB_COLUMNAR_FUSE=0`: every operator takes its input whole.
static RAW: std::sync::LazyLock<std::sync::atomic::AtomicBool> = std::sync::LazyLock::new(|| {
    std::sync::atomic::AtomicBool::new(std::env::var("RDB_COLUMNAR_FUSE").is_ok_and(|v| v == "0"))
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
}

/// What takes a piece's batches, one after another.
type Sink<'s> = dyn FnMut(Batch) -> Result<(), String> + 's;

/// Every row of `s`, a batch for each piece that has some.
fn collect(s: &Stream<'_>, shape: &[(Ty, crate::core::db_type::DbType)]) -> Result<Vec<Batch>, String> {
    let made = try_par((0..s.pieces).collect(), |i| {
        let mut out = Vec::new();
        (s.make)(i, &mut |b| {
            out.push(b);
            Ok(())
        })?;
        Ok(Batch::concat(out, shape))
    })?;
    Ok(made.into_iter().filter(|b| b.rows > 0).collect())
}

/// `sink`, for batches passed through `f` first; empty ones go no further.
fn through(f: impl Fn(Batch) -> Result<Batch, String>, sink: &mut Sink<'_>) -> impl FnMut(Batch) -> Result<(), String> {
    move |b| {
        let b = f(b)?;
        if b.rows == 0 { Ok(()) } else { sink(b) }
    }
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
        Plan::Join { left, right, kind: JoinKind::Inner, rkeys, .. } => keyed_agg(right, rkeys).is_none() && streams(left),
        _ => false,
    }
}

/// `plan` (one that [`streams`]) in pieces. Rows failing `tests`, on its
/// output columns, may be left out: whoever passes them drops such rows
/// anyway.
fn stream<'a>(plan: &'a Plan, ctx: &'a Ctx, mut tests: Vec<KeyTest>) -> Result<Stream<'a>, String> {
    use super::expr::K;
    Ok(match plan {
        Plan::Scan { table, cols, filter } => {
            let seg = segment(table, ctx);
            let live: Vec<&crate::core::columnar::group::GroupMeta> =
                table.groups.iter().filter(|g| filter.as_ref().is_none_or(|f| !pruned(f, g, table, cols))).collect();
            let mut conjuncts: Vec<BE> = Vec::new();
            if let Some(f) = filter {
                flatten_and(f, &mut conjuncts);
            }
            // The fewest keys first.
            tests.sort_by_key(|t| t.table.len());
            Stream {
                pieces: live.len(),
                make: Box::new(move |i, sink| scan_group(table, cols, &conjuncts, &tests, &*seg, live[i], ctx, sink)),
            }
        }
        Plan::Filter { input, pred } => {
            let s = stream(input, ctx, tests)?;
            Stream { pieces: s.pieces, make: Box::new(move |i, sink| (s.make)(i, &mut through(|b| filter_batch(&b, pred), sink))) }
        }
        Plan::Project { input, exprs } => {
            let tests = tests
                .into_iter()
                .filter_map(|t| match exprs[t.col].k {
                    K::Col(col) => Some(KeyTest { col, ..t }),
                    _ => None,
                })
                .collect();
            let s = stream(input, ctx, tests)?;
            Stream { pieces: s.pieces, make: Box::new(move |i, sink| (s.make)(i, &mut through(|b| project(b, exprs), sink))) }
        }
        // An inner join's left (probe) side in pieces: the table over the
        // right side is built first, and each piece probes it as it is made.
        Plan::Join { left, right, kind: JoinKind::Inner, lkeys, rkeys, residual } => {
            let rb = run(right, ctx)?;
            let built = Built::new(Batch::concat(rb, &right.shape()), rkeys)?;
            let width = left.shape().len();
            tests.retain(|t| t.col < width);
            if built.int_keys
                && let [BE { k: K::Col(col), ty: Ty::Int | Ty::Date | Ty::Ts, .. }] = lkeys[..]
            {
                tests.push(KeyTest { col, table: built.int_map.clone() });
            }
            let s = stream(left, ctx, tests)?;
            Stream {
                pieces: s.pieces,
                make: Box::new(move |i, sink| {
                    (s.make)(i, &mut through(|b| built.probe(b, JoinKind::Inner, lkeys, residual.as_ref()), sink))
                }),
            }
        }
        _ => return Err("a plan that does not come in pieces".into()),
    })
}

/// A table of the one integer key `lb`'s rows join by (no rows in it), when
/// that is what they join by.
fn key_table(lb: &[Batch], lkeys: &[BE]) -> Result<Option<Arc<IntTable>>, String> {
    let [k] = lkeys else { return Ok(None) };
    if !matches!(k.ty, Ty::Int | Ty::Date | Ty::Ts) {
        return Ok(None);
    }
    let mut keys: Vec<i128> = Vec::new();
    for b in lb {
        let c = eval_col(k, b)?;
        let Data::I64(v) = &c.data else { return Ok(None) };
        keys.extend(v.iter().enumerate().filter(|(i, _)| !c.is_null(*i)).map(|(_, x)| *x as i128));
    }
    let mut t = IntTable::default();
    t.prepare(&keys, None);
    for k in keys {
        t.insert(k, 0);
    }
    Ok(Some(Arc::new(t)))
}

/// The segment file of a table's row groups: the table's kept reader
/// while the file has the length and modification time it was opened at,
/// else a new one (kept in its place).
fn segment(table: &TableMeta, ctx: &Ctx) -> std::sync::Arc<Seg> {
    use crate::core::storage_providers::traits::StorageIO;
    let io_schema = table.table.io_schema.clone();
    let seg_name = crate::core::torn_tail::sidecar_name(&*io_schema, crate::core::columnar::store::SEG_SUFFIX);
    let stamp = io_schema
        .get_location()
        .map(|l| std::path::Path::new(&l).join(&seg_name))
        .and_then(|p| std::fs::metadata(p).ok())
        .and_then(|m| Some((m.len(), m.modified().ok()?)));
    let kept = &table.table.columnar_seg;
    if let Some((len, at)) = stamp
        && let Some((l, a, seg)) = &*kept.lock()
        && (*l, *a) == (len, at)
    {
        return seg.clone();
    }
    let seg = std::sync::Arc::new(ctx.handle.block_on(io_schema.create_new(seg_name)));
    *kept.lock() = stamp.map(|(len, at)| (len, at, seg.clone()));
    seg
}

/// A chunk's bytes: where the segment file is mapped, or read from it.
///
/// Segment files only grow (changing a table drops its groups from the
/// manifest, not from here), which is what lets a query hold mapped bytes
/// without a lock. Anything that comes to rewrite a segment must write
/// another file instead.
enum Bytes {
    Map(crate::core::storage_providers::traits::BorrowedBytes),
    Read(Vec<u8>),
}

impl std::ops::Deref for Bytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Bytes::Map(b) => b.as_slice(),
            Bytes::Read(v) => v,
        }
    }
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
            Pick::Range(start, len) => (*start..start + len).map(|i| !v.is_valid(i)).collect(),
            Pick::Rows(s) => s.iter().map(|i| !v.is_valid(*i as usize)).collect(),
        };
        nulls.iter().any(|x| *x).then_some(nulls)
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
    bufs: &'b [Option<Bytes>],
    j: usize,
    tried: &mut [bool],
    texts: &mut [Option<Text<'b>>],
) -> Result<bool, String> {
    if !tried[j] {
        tried[j] = true;
        let f = &table.fields[cols[j]];
        let err = |e: String| format!("{}.{}: {e}", table.name, f.name);
        if f.ty == Ty::Str
            && f.null_flag.is_none()
            && let Some(bytes) = &bufs[2 * j]
            && let Some((values, r)) = chunk::DictReader::open(bytes).map_err(err)?
            && values.rows > 0
            && let Data::Str(s) = from_chunk_owned(values, f.class, f.ty, &f.db, f.scale)?.data
        {
            texts[j] = Some((Arc::new(s), r));
        }
    }
    Ok(texts[j].is_some())
}

/// One row group of a scan: its wanted chunks (value, then NULL flag)
/// filtered, and the rows that pass handed to `sink` a batch at a time.
#[allow(clippy::too_many_arguments)]
fn scan_group(
    table: &TableMeta,
    cols: &[usize],
    conjuncts: &[BE],
    tests: &[KeyTest],
    seg: &Seg,
    g: &crate::core::columnar::group::GroupMeta,
    ctx: &Ctx,
    sink: &mut Sink<'_>,
) -> Result<(), String> {
    let mut bufs: Vec<Option<Bytes>> = Vec::with_capacity(cols.len() * 2);
    for &c in cols {
        for wo in [Some(table.fields[c].write_order), table.fields[c].null_flag] {
            bufs.push(match wo.and_then(|wo| g.fields.iter().position(|f| *f == wo)) {
                Some(k) => {
                    let m = &g.columns[k];
                    let at = g.seg_offset + m.offset as u64;
                    Some(match seg.try_borrow_range(at, m.len as usize) {
                        Some(b) => Bytes::Map(b),
                        None => {
                            let mut v = vec![0u8; m.len as usize];
                            let mut read = [(at, v.as_mut_slice())];
                            if !seg.try_read_vectored_sync(&mut read) {
                                ctx.handle
                                    .block_on(seg.read_vectored(&mut read))
                                    .map_err(|e| format!("reading row groups: {e}"))?;
                            }
                            Bytes::Read(v)
                        }
                    })
                }
                None => None,
            });
        }
    }
    let n = g.rows as usize;
    // Integer-like columns with no NULL flag, decoded to their stored
    // integers (the filter's constants were brought to those).
    let mut raw: Vec<Option<(Vec<i64>, Option<crate::core::columnar::bits::Validity>)>> = vec![None; cols.len()];
    let mut raw_tried = vec![false; cols.len()];
    let mut decode_raw = |j: usize, bufs: &Vec<Option<Bytes>>, raw: &mut Vec<Option<(Vec<i64>, Option<crate::core::columnar::bits::Validity>)>>| -> Result<bool, String> {
        if !raw_tried[j] {
            raw_tried[j] = true;
            let f = &table.fields[cols[j]];
            if f.null_flag.is_none() && matches!(f.ty, Ty::Int | Ty::Date | Ty::Ts | Ty::Dec) && f.scale <= DEC_SCALE
                && let Some(bytes) = &bufs[2 * j]
            {
                raw[j] = chunk::decode_ints(bytes).map_err(|e| format!("{}.{}: {e}", table.name, f.name))?;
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
        let ok = f.null_flag.is_none() && matches!(f.ty, Ty::Int | Ty::Date | Ty::Ts | Ty::Dec) && f.scale <= DEC_SCALE;
        readers.push(match &bufs[2 * j] {
            Some(bytes) if ok => chunk::IntReader::open(bytes).map_err(|e| format!("{}.{}: {e}", table.name, f.name))?,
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
    let and = |m: &mut [u64], with: &[u64]| m.iter_mut().zip(with).for_each(|(a, b)| *a &= b);
    let mut mask: Option<Vec<u64>> = None;
    let mut holds = vec![0u64; words];
    let mut rest: Vec<&BE> = Vec::new();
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
            Some(RawPred::Cmp { col, op, k }) if decode_raw(col, &bufs, &mut raw)? => {
                let (v, validity) = raw[col].as_ref().unwrap();
                let m = mask.get_or_insert_with(all);
                vec64::compare(kernels(), v, op.kernel(), k, &mut holds);
                and(m, &holds);
                if let Some(val) = validity {
                    and(m, &val.words);
                }
            }
            _ => {
                // Two integer columns of one scale compared row by row.
                if let super::expr::K::Cmp(op, l, r) = &c.k
                    && let (super::expr::K::Col(i), super::expr::K::Col(j)) = (&l.k, &r.k)
                    && let (Some(a), Some(b)) = (&readers[*i], &readers[*j])
                    && table.fields[cols[*i]].ty == table.fields[cols[*j]].ty
                    && (l.ty, r.ty) == (table.fields[cols[*i]].ty, table.fields[cols[*j]].ty)
                    && table.fields[cols[*i]].scale == table.fields[cols[*j]].scale
                {
                    let m = mask.get_or_insert_with(all);
                    let (mut x, mut y) = (Vec::new(), Vec::new());
                    for start in (0..n).step_by(MORSEL) {
                        let len = MORSEL.min(n - start);
                        let part = &mut m[start / 64..(start + len).div_ceil(64)];
                        if part.iter().all(|w| *w == 0) {
                            continue;
                        }
                        let err = |e: String| format!("{}: {e}", table.name);
                        a.range(start, len, &mut x).map_err(err)?;
                        b.range(start, len, &mut y).map_err(err)?;
                        vec64::compare_cols(kernels(), &x, op.kernel(), &y, &mut holds[..part.len()]);
                        and(part, &holds[..part.len()]);
                        for val in [a.validity(), b.validity()].into_iter().flatten() {
                            and(part, &val.words[start / 64..]);
                        }
                    }
                    continue;
                }
                rest.push(c)
            }
        }
    }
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
        if !open_text(table, cols, &bufs, j, &mut text_tried, &mut texts)? {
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
    let rest = later;
    // Keys a join above asks for: rows whose key it has none of are not
    // read further. A test that lets most rows by is given up.
    for t in tests {
        if readers[t.col].is_none() && !decode_raw(t.col, &bufs, &mut raw)? {
            continue;
        }
        let m = mask.get_or_insert_with(all);
        let (mut tried, mut kept) = (0u32, 0u32);
        let mut buf: Vec<i64> = Vec::new();
        for start in (0..n).step_by(MORSEL) {
            let len = MORSEL.min(n - start);
            let part = &mut m[start / 64..(start + len).div_ceil(64)];
            let before: u32 = part.iter().map(|w| w.count_ones()).sum();
            if before == 0 {
                continue;
            }
            let (keys, validity) = match &readers[t.col] {
                Some(r) => {
                    r.range(start, len, &mut buf).map_err(|e| format!("{}.{}: {e}", table.name, table.fields[cols[t.col]].name))?;
                    (&buf[..], r.validity())
                }
                None => {
                    let (v, validity) = raw[t.col].as_ref().unwrap();
                    (&v[start..start + len], validity.as_ref())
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
    // Columns none of the readers above take, decoded whole.
    let mut whole: Vec<Option<Col>> = Vec::with_capacity(cols.len());
    for (j, &c) in cols.iter().enumerate() {
        let f = &table.fields[c];
        if readers[j].is_some() || open_text(table, cols, &bufs, j, &mut text_tried, &mut texts)? || decode_raw(j, &bufs, &mut raw)? {
            whole.push(None);
            continue;
        }
        let mut col = match &bufs[2 * j] {
            Some(bytes) => {
                let c = chunk::decode(bytes).map_err(|e| format!("{}.{}: {e}", table.name, f.name))?;
                from_chunk_owned(c, f.class, f.ty, &f.db, f.scale)?
            }
            None => Col::repeat(&Scalar::Null, f.ty, f.db.clone(), n),
        };
        if let Some(bytes) = &bufs[2 * j + 1] {
            let flags = chunk::decode(bytes).map_err(|e| format!("{}.{}: {e}", table.name, f.name))?;
            if let chunk::Data::Int(v) = &flags.data {
                let mut nulls = col.nulls.take().unwrap_or_else(|| vec![false; n]);
                for (i, x) in v.iter().enumerate().take(n) {
                    nulls[i] |= *x != 0;
                }
                col.nulls = nulls.iter().any(|x| *x).then_some(nulls);
            }
        }
        whole.push(Some(col));
    }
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
                        let mut v = vec![0i64; near.len()];
                        vec64::take_i64(kernels(), &buf, &near, &mut v);
                        v
                    }
                    (Pick::Rows(s), None) => {
                        let mut v = Vec::with_capacity(s.len());
                        r.gather(s, &mut v).map_err(err)?;
                        v
                    }
                };
                (int_data(v, f), pick.nulls(r.validity()))
            } else if let Some((values, r)) = &texts[j] {
                let codes = match (&pick, span) {
                    (Pick::Range(start, len), _) => r.range(*start, *len).map_err(err)?,
                    (Pick::Rows(_), Some((first, n))) => {
                        let all = r.range(first, n).map_err(err)?;
                        let mut v = vec![0u32; near.len()];
                        vec64::take_u32(kernels(), &all, &near, &mut v);
                        v
                    }
                    (Pick::Rows(s), None) => r.gather(s).map_err(err)?,
                };
                (Data::Str(StrVec::coded(values.clone(), codes)), pick.nulls(r.validity()))
            } else if let Some((v, validity)) = &raw[j] {
                (int_data(pick.of(v), f), pick.nulls(validity.as_ref()))
            } else {
                let col = whole[j].as_ref().expect("every column is read one way");
                out.push(match &pick {
                    Pick::Range(start, len) => col.slice(*start, *len),
                    Pick::Rows(s) => col.gather(s),
                });
                continue;
            };
            out.push(Col { ty: f.ty, db: f.db.clone(), data, nulls });
        }
        let b = Batch::new(out, len);
        let b = match &pred {
            Some(p) => filter_batch(&b, p)?,
            None => b,
        };
        if b.rows > 0 {
            sink(b)?;
        }
    }
    Ok(())
}

/// A column's stored integers as the engine's: a DECIMAL at its own scale.
fn int_data(v: Vec<i64>, f: &super::plan::FieldMeta) -> Data {
    if f.ty == Ty::Dec { Data::D64(v, f.scale) } else { Data::I64(v) }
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
    if f.null_flag.is_some() || l.ty != f.ty {
        return None;
    }
    let op = *op;
    let k: i128 = match (f.ty, s) {
        (Ty::Int | Ty::Date | Ty::Ts, Scalar::Int(v)) => *v as i128,
        (Ty::Dec, Scalar::Dec(v)) => {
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

/// Whether a group's statistics prove no row of it passes `filter`: some
/// conjunct compares a column with a constant its min and max rule out.
fn pruned(filter: &BE, g: &crate::core::columnar::group::GroupMeta, table: &TableMeta, cols: &[usize]) -> bool {
    use super::expr::{Cmp, K};
    let range = |i: usize| -> Option<(i128, i128)> {
        let f = &table.fields[*cols.get(i)?];
        if f.null_flag.is_some() || !matches!(f.ty, Ty::Int | Ty::Dec | Ty::Date | Ty::Ts) {
            return None;
        }
        let k = g.fields.iter().position(|w| *w == f.write_order)?;
        let (lo, hi) = g.columns[k].stats.int_range?;
        // Stored at the column's own places; constants are at the engine's.
        if f.ty == Ty::Dec && f.scale != DEC_SCALE {
            if f.scale > DEC_SCALE {
                return None;
            }
            let m = 10i128.pow(DEC_SCALE - f.scale);
            return Some((lo.checked_mul(m)?, hi.checked_mul(m)?));
        }
        Some((lo, hi))
    };
    let constant = |s: &Scalar| -> Option<i128> {
        match s {
            Scalar::Int(v) => Some(*v as i128),
            Scalar::Dec(v) => Some(*v),
            _ => None,
        }
    };
    let rules_out = |e: &BE| -> bool {
        match &e.k {
            K::Cmp(c, l, r) => {
                let (K::Col(i), K::Lit(s)) = (&l.k, &r.k) else { return false };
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

/// Appends a row's key: every column's value, NULLs included as a marker
/// (for DISTINCT and GROUP BY, where NULLs are equal). Returns whether any
/// value was NULL.
fn encode_row_key<C: AsRef<Col>>(cols: &[C], i: usize, out: &mut Vec<u8>, _nulls_equal: bool) -> bool {
    let mut any_null = false;
    for c in cols {
        let c = c.as_ref();
        if c.is_null(i) {
            out.push(0);
            any_null = true;
            continue;
        }
        out.push(1);
        match &c.data {
            Data::Bool(v) => out.push(v[i] as u8),
            Data::I64(v) => out.extend_from_slice(&v[i].to_le_bytes()),
            Data::I128(v) => out.extend_from_slice(&v[i].to_le_bytes()),
            Data::D64(v, s) => out.extend_from_slice(&(v[i] as i128 * dec_mul(*s)).to_le_bytes()),
            Data::F64(v) => {
                let x = if v[i] == 0.0 { 0.0 } else { v[i] };
                out.extend_from_slice(&x.to_bits().to_le_bytes())
            }
            Data::Str(v) => {
                let s = if padded(&c.db) { trim_pad(v.get(i)) } else { v.get(i) };
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s);
            }
        }
    }
    any_null
}

/// Each row's key packed into a word, when every row's fits: per column a
/// tag byte (0 NULL, else 1 + length for text), then a Bool's byte or the
/// text's bytes (blank padding trimmed). Self-delimiting, so equal words
/// are equal keys. `None` when a column is of another type or a key is
/// too long.
fn pack_keys<C: AsRef<Col>>(cols: &[C], rows: usize) -> Option<Vec<u64>> {
    let cols: Vec<&Col> = cols.iter().map(|c| c.as_ref()).collect();
    let cols = &cols[..];
    if !cols.iter().all(|c| matches!(c.data, Data::Str(_) | Data::Bool(_))) {
        return None;
    }
    let pads: Vec<bool> = cols.iter().map(|c| padded(&c.db)).collect();
    let mut out = Vec::with_capacity(rows);
    for i in 0..rows {
        let mut w = [0u8; 8];
        let mut at = 0usize;
        for (c, pad) in cols.iter().zip(&pads) {
            if c.is_null(i) {
                *w.get_mut(at)? = 0;
                at += 1;
                continue;
            }
            match &c.data {
                Data::Bool(v) => {
                    *w.get_mut(at)? = 1;
                    *w.get_mut(at + 1)? = v[i] as u8;
                    at += 2;
                }
                Data::Str(v) => {
                    let s = if *pad { trim_pad(v.get(i)) } else { v.get(i) };
                    if at + 1 + s.len() > 8 {
                        return None;
                    }
                    w[at] = 1 + s.len() as u8;
                    w[at + 1..at + 1 + s.len()].copy_from_slice(s);
                    at += 1 + s.len();
                }
                _ => return None,
            }
        }
        out.push(u64::from_le_bytes(w));
    }
    Some(out)
}

/// Every key column's dictionary and codes, when all are dictionary text
/// and their combinations few enough for an array of them.
fn small_dicts<'a, C: AsRef<Col>>(cols: &'a [C]) -> Option<Vec<(&'a Arc<StrVec>, &'a [u32])>> {
    let mut size = 1usize;
    cols.iter()
        .map(|c| {
            let Data::Str(v) = &c.as_ref().data else { return None };
            let (d, codes) = v.dict()?;
            size = size.checked_mul(d.len() + 1).filter(|s| *s <= MORSEL)?;
            Some((d, codes))
        })
        .collect()
}

/// Each expression's column, the batch's own borrowed.
fn eval_cols<'a>(b: &'a Batch, exprs: &[BE]) -> Result<Vec<std::borrow::Cow<'a, Col>>, String> {
    exprs.iter().map(|e| eval_col(e, b)).collect()
}

/// A join's table over integer keys: key -> first row. Keys in a range at
/// most a few times their count (ids, dates) are an array indexed by the
/// key's distance from the smallest, with no hashing; others a hash map.
#[derive(Default)]
struct IntTable {
    dense: Option<(i128, Vec<u32>)>,
    map: Map<i128, u32>,
}

impl IntTable {
    fn prepare(&mut self, keys: &[i128], nulls: Option<&[bool]>) {
        let mut range: Option<(i128, i128)> = None;
        for (i, k) in keys.iter().enumerate() {
            if nulls.is_some_and(|n| n[i]) {
                continue;
            }
            range = Some(range.map_or((*k, *k), |(a, b)| (a.min(*k), b.max(*k))));
        }
        if let Some((lo, hi)) = range {
            let span = hi.saturating_sub(lo);
            if span >= 0 && (span as u128) < (keys.len() as u128) * 4 + 1024 {
                self.dense = Some((lo, vec![u32::MAX; span as usize + 1]));
                return;
            }
        }
        self.map.reserve(keys.len());
    }

    /// Makes `row` the head for `k`; the previous head, if any.
    #[inline]
    fn insert(&mut self, k: i128, row: u32) -> Option<u32> {
        match &mut self.dense {
            Some((lo, heads)) => {
                let slot = &mut heads[(k - *lo) as usize];
                let prev = std::mem::replace(slot, row);
                (prev != u32::MAX).then_some(prev)
            }
            None => self.map.insert(k, row),
        }
    }

    /// How many slots or keys, roughly: what tests are ordered by.
    fn len(&self) -> usize {
        self.dense.as_ref().map_or(self.map.len(), |(_, h)| h.len())
    }

    /// Each key's head (`u32::MAX`: none).
    fn heads(&self, keys: &[i64]) -> Vec<u32> {
        let mut out = vec![u32::MAX; keys.len()];
        match &self.dense {
            Some((lo, heads)) if let Ok(lo) = i64::try_from(*lo) => probe::lookup(kernels(), keys, lo, heads, &mut out),
            _ => out.iter_mut().zip(keys).for_each(|(o, k)| *o = self.get(*k as i128).unwrap_or(u32::MAX)),
        }
        out
    }

    /// Bit `i` set when the table has key `i`.
    fn contains(&self, keys: &[i64], out: &mut [u64]) {
        match &self.dense {
            Some((lo, heads)) if let Ok(lo) = i64::try_from(*lo) => probe::contains(kernels(), keys, lo, heads, out),
            _ => {
                for (o, k) in out.iter_mut().zip(keys.chunks(64)) {
                    *o = k.iter().enumerate().fold(0, |m, (i, k)| m | (self.get(*k as i128).is_some() as u64) << i);
                }
            }
        }
    }

    #[inline]
    fn get(&self, k: i128) -> Option<u32> {
        match &self.dense {
            Some((lo, heads)) => {
                let d = k.wrapping_sub(*lo);
                if d < 0 || d >= heads.len() as i128 {
                    return None;
                }
                let h = heads[d as usize];
                (h != u32::MAX).then_some(h)
            }
            None => self.map.get(&k).copied(),
        }
    }
}

/// One key per row: a single integer column as itself, else bytes.
enum Keys {
    /// One or two integer keys, packed.
    Int(Vec<i128>, Option<Vec<bool>>),
    Bytes(Vec<Vec<u8>>, Vec<bool>),
}

fn keys_of<C: AsRef<Col>>(cols: &[C], rows: usize) -> Keys {
    let refs: Vec<&Col> = cols.iter().map(|c| c.as_ref()).collect();
    match &refs[..] {
        [a] => {
            if let Data::I64(v) = &a.data {
                return Keys::Int(v.iter().map(|x| *x as i128).collect(), a.nulls.clone());
            }
        }
        [a, b] => {
            if let (Data::I64(x), Data::I64(y)) = (&a.data, &b.data) {
                let nulls = match (&a.nulls, &b.nulls) {
                    (None, None) => None,
                    _ => Some((0..rows).map(|i| a.is_null(i) || b.is_null(i)).collect()),
                };
                let packed = x.iter().zip(y).map(|(p, q)| ((*p as i128) << 64) | (*q as u64 as i128)).collect();
                return Keys::Int(packed, nulls);
            }
        }
        _ => {}
    }
    let mut out = Vec::with_capacity(rows);
    let mut nulls = Vec::with_capacity(rows);
    for i in 0..rows {
        let mut k = Vec::new();
        nulls.push(encode_row_key(cols, i, &mut k, false));
        out.push(k);
    }
    Keys::Bytes(out, nulls)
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
    // A semi or anti join with a small left side: the table is built over
    // the left keys, and the right side marks which of them it matches (the
    // residual checked over each candidate pair).
    let left_rows: usize = lb.iter().map(|b| b.rows).sum();
    let right_rows: usize = rb.iter().map(|b| b.rows).sum();
    if matches!(kind, JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware) && left_rows < right_rows {
        return semi_by_left(lb, rb, lshape, None, kind, lkeys, rkeys, residual);
    }
    // A left join with a small left side (customers left-joined to their
    // orders): built over the left, the right side probing in parallel.
    if kind == JoinKind::Left && left_rows < right_rows {
        return semi_by_left(lb, rb, lshape, Some(rshape), kind, lkeys, rkeys, residual);
    }
    let right = Batch::concat(rb, rshape);
    if kind == JoinKind::Cross {
        let left = Batch::concat(lb, lshape);
        let mut li = Vec::new();
        let mut ri = Vec::new();
        for i in 0..left.rows {
            for j in 0..right.rows {
                li.push(i as u32);
                ri.push(j as u32);
            }
        }
        let mut cols: Vec<Col> = left.cols.iter().map(|c| c.gather(&li)).collect();
        cols.extend(right.cols.iter().map(|c| c.gather(&ri)));
        return Ok(vec![Batch::new(cols, li.len())]);
    }
    let built = Built::new(right, rkeys)?;
    if kind == JoinKind::AntiNullAware && built.has_null {
        return Ok(Vec::new());
    }
    try_par(lb, |left| built.probe(left, kind, lkeys, residual))
}

/// A hash join's table over its right (build) side: key -> first row, and
/// a chain of further rows with the same key.
struct Built {
    right: Batch,
    keys: usize,
    int_keys: bool,
    int_map: Arc<IntTable>,
    /// No two rows have one key.
    unique: bool,
    byte_map: Map<Vec<u8>, u32>,
    next: Vec<u32>,
    has_null: bool,
}

impl Built {
    fn new(right: Batch, rkeys: &[BE]) -> Result<Built, String> {
        let rk = eval_cols(&right, rkeys)?;
        let build = keys_of(&rk, right.rows);
        drop(rk);
        let mut next = vec![u32::MAX; right.rows];
        let mut int_map = IntTable::default();
        let mut byte_map: Map<Vec<u8>, u32> = new_map();
        let mut has_null = false;
        let mut unique = true;
        match &build {
            Keys::Int(v, nulls) => {
                int_map.prepare(v, nulls.as_deref());
                for i in (0..right.rows).rev() {
                    if nulls.as_ref().is_some_and(|n| n[i]) {
                        has_null = true;
                        continue;
                    }
                    if let Some(head) = int_map.insert(v[i], i as u32) {
                        next[i] = head;
                        unique = false;
                    }
                }
            }
            Keys::Bytes(v, nulls) => {
                for i in (0..right.rows).rev() {
                    if nulls[i] {
                        has_null = true;
                        continue;
                    }
                    if let Some(head) = byte_map.insert(v[i].clone(), i as u32) {
                        next[i] = head;
                        unique = false;
                    }
                }
            }
        }
        let int_keys = matches!(build, Keys::Int(..));
        Ok(Built { right, keys: rkeys.len(), int_keys, int_map: Arc::new(int_map), unique, byte_map, next, has_null })
    }

    /// One left batch joined to the table.
    fn probe(&self, left: Batch, kind: JoinKind, lkeys: &[BE], residual: Option<&BE>) -> Result<Batch, String> {
        let right = &self.right;
        let right_empty = right.rows == 0;
        let (int_keys, int_map, byte_map, next) = (self.int_keys, &self.int_map, &self.byte_map, &self.next);
        let lk = eval_cols(&left, lkeys)?;
        // One integer key: every row's head at once.
        let heads: Option<Vec<u32>> = match &lk[..] {
            [c] if int_keys && self.keys == 1 && let Data::I64(v) = &c.data => {
                let mut h = int_map.heads(v);
                if let Some(nulls) = &c.nulls {
                    h.iter_mut().zip(nulls).filter(|(_, n)| **n).for_each(|(h, _)| *h = u32::MAX);
                }
                Some(h)
            }
            _ => None,
        };
        let probe = if heads.is_some() {
            Keys::Int(Vec::new(), lk[0].nulls.clone())
        } else if int_keys && lk.len() == self.keys && lk.iter().all(|c| matches!(c.data, Data::I64(_))) {
            keys_of(&lk, left.rows)
        } else {
            let mut out = Vec::with_capacity(left.rows);
            let mut nulls = Vec::with_capacity(left.rows);
            for i in 0..left.rows {
                let mut k = Vec::new();
                nulls.push(encode_row_key(&lk, i, &mut k, false));
                out.push(k);
            }
            Keys::Bytes(out, nulls)
        };
        drop(lk);
        let lookup = |i: usize| -> (bool, u32) {
            match &probe {
                Keys::Int(v, n) => {
                    if n.as_ref().is_some_and(|n| n[i]) {
                        (true, u32::MAX)
                    } else if let Some(h) = &heads {
                        (false, h[i])
                    } else {
                        (false, int_map.get(v[i]).unwrap_or(u32::MAX))
                    }
                }
                Keys::Bytes(v, n) => {
                    if n[i] {
                        (true, u32::MAX)
                    } else if int_keys {
                        (false, u32::MAX)
                    } else {
                        (false, byte_map.get(&v[i]).copied().unwrap_or(u32::MAX))
                    }
                }
            }
        };
        // Candidate pairs.
        let mut li: Vec<u32> = Vec::new();
        let mut ri: Vec<u32> = Vec::new();
        let mut null_key = vec![false; left.rows];
        if self.unique
            && let Some(h) = &heads
        {
            probe::hits(kernels(), h, &mut li, &mut ri);
            if let Keys::Int(_, Some(n)) = &probe {
                null_key.copy_from_slice(n);
            }
        }
        for i in if self.unique && heads.is_some() { 0..0 } else { 0..left.rows } {
            let (null, mut j) = lookup(i);
            null_key[i] = null;
            while j != u32::MAX {
                li.push(i as u32);
                ri.push(j);
                j = next[j as usize];
            }
        }
        // The residual over the pairs.
        if let Some(res) = residual {
            let mut cols: Vec<Col> = left.cols.iter().map(|c| c.gather(&li)).collect();
            cols.extend(right.cols.iter().map(|c| c.gather(&ri)));
            let pairs = Batch::new(cols, li.len());
            let mv = eval_col(res, &pairs)?;
            let m = mask_of(&mv)?;
            let (mut l2, mut r2) = (Vec::new(), Vec::new());
            for k in 0..li.len() {
                if m[k] {
                    l2.push(li[k]);
                    r2.push(ri[k]);
                }
            }
            li = l2;
            ri = r2;
        }
        Ok(match kind {
            JoinKind::Inner => {
                // Each left row once, in order: the left columns as they are.
                let mut cols: Vec<Col> = if self.unique && li.len() == left.rows {
                    left.cols
                } else {
                    left.cols.iter().map(|c| c.gather(&li)).collect()
                };
                cols.extend(right.cols.iter().map(|c| c.gather(&ri)));
                Batch::new(cols, li.len())
            }
            JoinKind::Left => {
                let mut matched = vec![false; left.rows];
                for &i in &li {
                    matched[i as usize] = true;
                }
                let (mut l2, mut r2) = (Vec::with_capacity(li.len()), Vec::with_capacity(li.len()));
                let mut k = 0;
                for i in 0..left.rows {
                    if matched[i] {
                        while k < li.len() && li[k] as usize == i {
                            l2.push(li[k]);
                            r2.push(ri[k]);
                            k += 1;
                        }
                    } else {
                        l2.push(i as u32);
                        r2.push(u32::MAX);
                    }
                }
                let mut cols: Vec<Col> = left.cols.iter().map(|c| c.gather(&l2)).collect();
                cols.extend(right.cols.iter().map(|c| c.gather_opt(&r2)));
                Batch::new(cols, l2.len())
            }
            JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware => {
                let mut matched = vec![false; left.rows];
                for &i in &li {
                    matched[i as usize] = true;
                }
                let keep: Vec<bool> = (0..left.rows)
                    .map(|i| match kind {
                        JoinKind::Semi => matched[i],
                        JoinKind::Anti => !matched[i],
                        _ => !matched[i] && (!null_key[i] || right_empty),
                    })
                    .collect();
                left.filter(&keep)
            }
            JoinKind::Cross => unreachable!(),
        })
    }
}

/// [`join`]'s semi and anti joins built over the left side, and its left
/// joins (`rshape` given: the matched pairs are its rows, then the
/// unmatched left rows with NULLs).
#[allow(clippy::too_many_arguments)]
fn semi_by_left(
    lb: Vec<Batch>,
    rb: Vec<Batch>,
    lshape: &[(Ty, crate::core::db_type::DbType)],
    rshape: Option<&[(Ty, crate::core::db_type::DbType)]>,
    kind: JoinKind,
    lkeys: &[BE],
    rkeys: &[BE],
    residual: Option<&BE>,
) -> Result<Vec<Batch>, String> {
    let emit = rshape.is_some();
    let left = Batch::concat(lb, lshape);
    let lk = eval_cols(&left, lkeys)?;
    let keys = keys_of(&lk, left.rows);
    let mut int_map = IntTable::default();
    let mut byte_map: Map<Vec<u8>, u32> = new_map();
    let mut next = vec![u32::MAX; left.rows];
    let mut null_key = vec![false; left.rows];
    match &keys {
        Keys::Int(v, nulls) => {
            int_map.prepare(v, nulls.as_deref());
            for i in (0..left.rows).rev() {
                if nulls.as_ref().is_some_and(|n| n[i]) {
                    null_key[i] = true;
                    continue;
                }
                if let Some(head) = int_map.insert(v[i], i as u32) {
                    next[i] = head;
                }
            }
        }
        Keys::Bytes(v, nulls) => {
            for i in (0..left.rows).rev() {
                if nulls[i] {
                    null_key[i] = true;
                    continue;
                }
                if let Some(head) = byte_map.insert(v[i].clone(), i as u32) {
                    next[i] = head;
                }
            }
        }
    }
    let int_keys = matches!(keys, Keys::Int(..));
    // Each right batch: the left rows it matches, whether it has a NULL key,
    // and for a left join its matched pairs.
    let found: Vec<(Vec<u32>, bool, Option<Batch>)> = try_par(rb, |right| {
        let rk = eval_cols(&right, rkeys)?;
        let heads: Option<Vec<u32>> = match &rk[..] {
            [c] if int_keys && lk.len() == 1 && let Data::I64(v) = &c.data => Some(int_map.heads(v)),
            _ => None,
        };
        let probe = if heads.is_some() {
            Keys::Int(Vec::new(), rk[0].nulls.clone())
        } else if int_keys && rk.len() == lk.len() && rk.iter().all(|c| matches!(c.data, Data::I64(_))) {
            keys_of(&rk, right.rows)
        } else {
            let mut out = Vec::with_capacity(right.rows);
            let mut nulls = Vec::with_capacity(right.rows);
            for i in 0..right.rows {
                let mut k = Vec::new();
                nulls.push(encode_row_key(&rk, i, &mut k, false));
                out.push(k);
            }
            Keys::Bytes(out, nulls)
        };
        let mut hit = Vec::new();
        let mut hit_right: Vec<u32> = Vec::new();
        let mut any_null = false;
        for i in 0..right.rows {
            let head = match &probe {
                Keys::Int(v, n) => {
                    if n.as_ref().is_some_and(|n| n[i]) {
                        any_null = true;
                        continue;
                    }
                    match &heads {
                        Some(h) => Some(h[i]),
                        None => int_map.get(v[i]),
                    }
                }
                Keys::Bytes(v, n) => {
                    if n[i] {
                        any_null = true;
                        continue;
                    }
                    if int_keys { None } else { byte_map.get(&v[i]).copied() }
                }
            };
            let mut j = head.unwrap_or(u32::MAX);
            while j != u32::MAX {
                hit.push(j);
                if residual.is_some() || emit {
                    hit_right.push(i as u32);
                }
                j = next[j as usize];
            }
        }
        if let Some(res) = residual
            && !hit.is_empty()
        {
            let mut cols: Vec<Col> = left.cols.iter().map(|c| c.gather(&hit)).collect();
            cols.extend(right.cols.iter().map(|c| c.gather(&hit_right)));
            let pairs = Batch::new(cols, hit.len());
            let mv = eval_col(res, &pairs)?;
            let m = mask_of(&mv)?;
            hit = hit.iter().zip(&m).filter(|(_, k)| **k).map(|(j, _)| *j).collect();
            hit_right = hit_right.iter().zip(&m).filter(|(_, k)| **k).map(|(j, _)| *j).collect();
        }
        let pairs = emit.then(|| {
            let mut cols: Vec<Col> = left.cols.iter().map(|c| c.gather(&hit)).collect();
            cols.extend(right.cols.iter().map(|c| c.gather(&hit_right)));
            Batch::new(cols, hit.len())
        });
        Ok((hit, any_null, pairs))
    })?;
    let mut matched = vec![false; left.rows];
    let mut right_null = false;
    if let Some(rshape) = rshape {
        let mut out = Vec::with_capacity(found.len() + 1);
        for (hit, _, pairs) in found {
            for j in hit {
                matched[j as usize] = true;
            }
            out.extend(pairs);
        }
        let lone: Vec<u32> = (0..left.rows as u32).filter(|i| !matched[*i as usize]).collect();
        let mut cols: Vec<Col> = left.cols.iter().map(|c| c.gather(&lone)).collect();
        cols.extend(rshape.iter().map(|(ty, db)| Col::repeat(&Scalar::Null, *ty, db.clone(), lone.len())));
        out.push(Batch::new(cols, lone.len()));
        return Ok(out);
    }
    for (hit, any_null, _) in &found {
        right_null |= any_null;
        for j in hit {
            matched[*j as usize] = true;
        }
    }
    if kind == JoinKind::AntiNullAware && right_null {
        return Ok(vec![Batch::concat(Vec::new(), lshape)]);
    }
    let right_empty = false; // right_rows > left_rows >= 0, so the right side has rows.
    let keep: Vec<bool> = (0..left.rows)
        .map(|i| match kind {
            JoinKind::Semi => matched[i],
            JoinKind::Anti => !matched[i],
            _ => !matched[i] && (!null_key[i] || right_empty),
        })
        .collect();
    Ok(vec![left.filter(&keep)])
}

// ------------------------------------------------------------ aggregate

enum Acc {
    Count(Vec<i64>),
    SumI(Vec<i128>, Vec<bool>),
    SumF(Vec<f64>, Vec<bool>),
    AvgI(Vec<i128>, Vec<i64>),
    AvgF(Vec<f64>, Vec<i64>),
    Min(Vec<Scalar>),
    Max(Vec<Scalar>),
    /// DISTINCT: each group's distinct values.
    Distinct(Vec<Map<Vec<u8>, Scalar>>),
}

impl Acc {
    fn new(s: &AggSpec) -> Acc {
        if s.distinct {
            return Acc::Distinct(Vec::new());
        }
        let float = s.arg.as_ref().is_some_and(|a| a.ty == Ty::F64);
        match s.f {
            AggF::CountStar | AggF::Count => Acc::Count(Vec::new()),
            AggF::Sum if float => Acc::SumF(Vec::new(), Vec::new()),
            AggF::Sum => Acc::SumI(Vec::new(), Vec::new()),
            AggF::Avg if float => Acc::AvgF(Vec::new(), Vec::new()),
            AggF::Avg => Acc::AvgI(Vec::new(), Vec::new()),
            AggF::Min => Acc::Min(Vec::new()),
            AggF::Max => Acc::Max(Vec::new()),
        }
    }

    fn grow(&mut self, n: usize) {
        match self {
            Acc::Count(v) => v.resize(n, 0),
            Acc::SumI(v, s) => {
                v.resize(n, 0);
                s.resize(n, false)
            }
            Acc::SumF(v, s) => {
                v.resize(n, 0.0);
                s.resize(n, false)
            }
            Acc::AvgI(v, c) => {
                v.resize(n, 0);
                c.resize(n, 0)
            }
            Acc::AvgF(v, c) => {
                v.resize(n, 0.0);
                c.resize(n, 0)
            }
            Acc::Min(v) | Acc::Max(v) => v.resize(n, Scalar::Null),
            Acc::Distinct(v) => v.resize_with(n, new_map),
        }
    }

    /// Folds `arg` (None for COUNT(*)) of every row into its group; `few`
    /// is the same rows by group, given when the groups are few.
    fn update(&mut self, gid: &[u32], arg: Option<&Col>, few: Option<&Few>) {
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
                (Acc::SumF(v, seen), Data::F64(x)) => {
                    for (g, x) in gid.iter().zip(x) {
                        v[*g as usize] += *x;
                        seen[*g as usize] = true;
                    }
                    return;
                }
                (Acc::AvgF(v, n), Data::F64(x)) => {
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
            (Acc::SumF(v, seen), Some(c)) => {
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
            (Acc::AvgF(v, n), Some(c)) => {
                if let Data::F64(x) = &c.data {
                    for (i, g) in gid.iter().enumerate() {
                        if !c.is_null(i) {
                            v[*g as usize] += x[i];
                            n[*g as usize] += 1;
                        }
                    }
                }
            }
            (Acc::Min(v), Some(c)) | (Acc::Max(v), Some(c)) => {
                let max = false;
                let _ = max;
                for (i, g) in gid.iter().enumerate() {
                    if c.is_null(i) {
                        continue;
                    }
                    let s = c.scalar(i);
                    let slot = &mut v[*g as usize];
                    if slot.is_null() {
                        *slot = s;
                    } else {
                        let o = scalar_cmp(&s, slot, padded(&c.db));
                        let better = o.is_some_and(|o| o == std::cmp::Ordering::Less);
                        if better {
                            *slot = s;
                        }
                    }
                }
            }
            (Acc::Distinct(v), Some(c)) => {
                for (i, g) in gid.iter().enumerate() {
                    if c.is_null(i) {
                        continue;
                    }
                    let mut k = Vec::new();
                    encode_row_key(std::slice::from_ref(c), i, &mut k, true);
                    v[*g as usize].entry(k).or_insert_with(|| c.scalar(i));
                }
            }
            _ => {}
        }
    }

    /// Merges `other`'s group `from[i]` into this one's group `to[i]`, for
    /// every `i`.
    fn merge_all(&mut self, to: &[u32], other: &Acc, from: &[u32], is_max: bool, pad: bool) {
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
            _ => pairs.for_each(|(t, f)| self.merge(t, other, f, is_max, pad)),
        }
    }

    /// Merges `other`'s group `from` into this one's group `to`.
    fn merge(&mut self, to: usize, other: &Acc, from: usize, is_max: bool, pad: bool) {
        match (self, other) {
            (Acc::Count(a), Acc::Count(b)) => a[to] += b[from],
            (Acc::SumI(a, sa), Acc::SumI(b, sb)) => {
                a[to] += b[from];
                sa[to] |= sb[from];
            }
            (Acc::SumF(a, sa), Acc::SumF(b, sb)) => {
                a[to] += b[from];
                sa[to] |= sb[from];
            }
            (Acc::AvgI(a, na), Acc::AvgI(b, nb)) => {
                a[to] += b[from];
                na[to] += nb[from];
            }
            (Acc::AvgF(a, na), Acc::AvgF(b, nb)) => {
                a[to] += b[from];
                na[to] += nb[from];
            }
            (Acc::Min(a), Acc::Min(b)) | (Acc::Max(a), Acc::Max(b)) => {
                let s = b[from].clone();
                if s.is_null() {
                    return;
                }
                if a[to].is_null() {
                    a[to] = s;
                    return;
                }
                let o = scalar_cmp(&s, &a[to], pad);
                let better = o.is_some_and(|o| if is_max { o == std::cmp::Ordering::Greater } else { o == std::cmp::Ordering::Less });
                if better {
                    a[to] = s;
                }
            }
            (Acc::Distinct(a), Acc::Distinct(b)) => {
                for (k, v) in &b[from] {
                    a[to].entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
            _ => {}
        }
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
    map: Map<Vec<u8>, u32>,
    /// Groups by one integer key (`int_key`): each group's key (0 for the
    /// NULL key's, which is `inull`), and how a key's group is found: by
    /// its distance from the smallest, where the piece's keys lie close
    /// together, or in a hash table.
    ikeys: Vec<i64>,
    iheads: Option<(i64, Vec<u32>)>,
    itable: KeyTable<u64>,
    inull: Option<u32>,
    /// Rows seen so far: what `iheads` may grow in proportion to.
    seen: usize,
    /// Groups by short keys packed into a word ([`pack_keys`]), this
    /// partial's only; merged through their byte encoding.
    pmap: Map<u64, u32>,
    groups: usize,
    /// Each group's key columns, for keys other than one integer.
    kcols: Vec<Col>,
    /// Merged groups of one integer key: their keys (`None` the NULL
    /// group).
    ints: Option<Vec<Option<i64>>>,
    accs: Vec<Acc>,
}

impl Partial {
    fn new(aggs: &[AggSpec]) -> Self {
        Partial {
            map: new_map(),
            ikeys: Vec::new(),
            iheads: None,
            itable: KeyTable::with_capacity(0),
            inull: None,
            pmap: new_map(),
            groups: 0,
            kcols: Vec::new(),
            seen: 0,
            ints: None,
            accs: aggs.iter().map(Acc::new).collect(),
        }
    }

    /// The rows `fresh` of the key columns `kc` as the newest groups' keys.
    fn add_keys<C: AsRef<Col>>(&mut self, kc: &[C], fresh: &[u32]) {
        if fresh.is_empty() {
            return;
        }
        let new = kc.iter().map(|c| c.as_ref().gather(fresh));
        if self.kcols.is_empty() {
            self.kcols = new.collect();
        } else {
            self.kcols.iter_mut().zip(new).for_each(|(a, b)| a.append(&b));
        }
    }

    /// Makes `iheads` cover the keys `v`, or gives it up for the hash table
    /// when its keys turn out to lie too far apart for their number.
    fn cover(&mut self, v: &[i64]) {
        let first = self.seen == 0;
        self.seen += v.len();
        if v.is_empty() || (self.iheads.is_none() && !first) {
            return;
        }
        let (mut lo, mut hi) = vec64::min_max(kernels(), v);
        if let Some((l, h)) = &self.iheads {
            let end = *l + (h.len() as i64 - 1);
            if lo >= *l && hi <= end {
                return;
            }
            lo = lo.min(*l);
            hi = hi.max(end);
        }
        let span = hi as i128 - lo as i128 + 1;
        if span > self.seen as i128 * 4 + 65_536 {
            self.iheads = None;
            for (g, k) in self.ikeys.iter().enumerate().filter(|(g, _)| Some(*g as u32) != self.inull) {
                self.itable.entry(*k as u64, g as u32);
            }
            return;
        }
        // Room for as much again upwards, the way keys stored in order go.
        let len = (span + (span / 2).min(i64::MAX as i128 - hi as i128)) as usize;
        match &mut self.iheads {
            Some((l, h)) if *l == lo => h.resize(len, u32::MAX),
            other => {
                let mut heads = vec![u32::MAX; len];
                if let Some((l, h)) = other {
                    let at = (*l - lo) as usize;
                    heads[at..at + h.len()].copy_from_slice(h);
                }
                *other = Some((lo, heads));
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

fn aggregate(batches: Vec<Batch>, keys: &[BE], aggs: &[AggSpec]) -> Result<Batch, String> {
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
        return aggregate_pieces(ranges.len(), &make, width, keys, aggs);
    }
    let n = batches.len();
    let slots: Vec<Mutex<Option<Batch>>> = batches.into_iter().map(|b| Mutex::new(Some(b))).collect();
    let make = |i: usize, sink: &mut Sink<'_>| -> Result<(), String> {
        sink(slots[i].lock().unwrap().take().ok_or_else(|| "batch taken twice".to_string())?)
    };
    aggregate_pieces(n, &make, width, keys, aggs)
}

/// Rows an operator takes at a time from a larger batch, so that the
/// columns it computes for them stay in cache.
const MORSEL: usize = 4096;

/// `b` cut into batches of [`MORSEL`] rows, each copied out as it is
/// taken (`b` itself when it is no larger).
fn morsels(b: Batch) -> impl Iterator<Item = Batch> {
    let rows = b.rows;
    let n = rows.div_ceil(MORSEL).max(1);
    let mut whole = Some(b);
    (0..n).map(move |k| {
        if n == 1 {
            return whole.take().expect("one morsel");
        }
        let w = whole.as_ref().expect("the batch is kept until the last morsel");
        let start = k * MORSEL;
        w.slice(start, MORSEL.min(rows - start))
    })
}

/// GROUP BY over `pieces` pieces, piece `i`'s batches handed over by
/// `make(i)` in the worker that folds them; `width` is their column count.
fn aggregate_pieces(
    pieces: usize,
    make: &(dyn Fn(usize, &mut Sink<'_>) -> Result<(), String> + Sync),
    width: usize,
    keys: &[BE],
    aggs: &[AggSpec],
) -> Result<Batch, String> {
    let global = keys.is_empty();
    // One integer-valued key (an id, a date): grouped by its value, no
    // encoded key per row.
    let int_key = keys.len() == 1 && matches!(keys[0].ty, Ty::Int | Ty::Date | Ty::Ts);
    // Arithmetic the arguments share (`price * (1 - disc)` in two sums) is
    // computed once per batch, as extra columns.
    let (shared, cse_aggs) = share_args(aggs, width);
    let aggs_in: &[AggSpec] = &cse_aggs;
    // MIN and MAX share one accumulator kind; which one is the spec's.
    let mut partials: Vec<Partial> = try_par((0..pieces).collect(), |i| {
        let aggs = aggs_in;
        let mut p = Partial::new(aggs);
        // Groups by dictionary codes: the keys' dictionaries, and the group
        // of each combination of codes (`u32::MAX`: not met yet).
        let mut coded: (Vec<Arc<StrVec>>, Vec<u32>) = Default::default();
        // A morsel at a time: what each one computes stays in cache.
        make(i, &mut |piece| {
          for mut b in morsels(piece) {
            for e in &shared {
                let c = eval(e, &b)?.into_col(b.rows);
                b.cols.push(c);
            }
            let kc = eval_cols(&b, keys)?;
            let mut gid = Vec::with_capacity(b.rows);
            // The first row of each group not met before.
            let mut fresh: Vec<u32> = Vec::new();
            if global {
                if b.rows > 0 {
                    p.groups = 1;
                    gid.resize(b.rows, 0);
                }
            } else if int_key && let Data::I64(v) = &kc[0].data {
                gid = p.int_gids(&kc[0], v);
            } else if let Some(dicts) = small_dicts(&kc) {
                if coded.0.len() != dicts.len() || !coded.0.iter().zip(&dicts).all(|(a, (b, _))| Arc::ptr_eq(a, b)) {
                    let size = dicts.iter().map(|(d, _)| d.len() + 1).product();
                    coded = (dicts.iter().map(|(d, _)| (*d).clone()).collect(), vec![u32::MAX; size]);
                }
                // Every row's place among the combinations of codes, and the
                // group there; the rows of one not met yet are few.
                let mut at = vec![0u32; b.rows];
                for (c, (d, codes)) in kc.iter().zip(&dicts) {
                    let size = d.len() as u32 + 1;
                    match &c.nulls {
                        None => group::combine(kernels(), &mut at, size, codes),
                        Some(n) => {
                            for (i, a) in at.iter_mut().enumerate() {
                                *a = *a * size + if n[i] { size - 1 } else { codes[i] };
                            }
                        }
                    }
                }
                gid.resize(b.rows, 0);
                vec64::take_u32(kernels(), &coded.1, &at, &mut gid);
                let mut k = Vec::new();
                for i in 0..b.rows {
                    if gid[i] != u32::MAX {
                        continue;
                    }
                    let mut g = coded.1[at[i] as usize];
                    if g == u32::MAX {
                        k.clear();
                        encode_row_key(&kc, i, &mut k, true);
                        let n = p.groups as u32;
                        g = *p.map.entry_ref(&k[..]).or_insert(n);
                        if g == n {
                            p.groups += 1;
                            fresh.push(i as u32);
                        }
                        coded.1[at[i] as usize] = g;
                    }
                    gid[i] = g;
                }
            } else if let Some(packed) = pack_keys(&kc, b.rows) {
                for (i, x) in packed.iter().enumerate() {
                    let n = p.groups as u32;
                    let g = *p.pmap.entry(*x).or_insert(n);
                    if g == n {
                        p.groups += 1;
                        fresh.push(i as u32);
                    }
                    gid.push(g);
                }
            } else {
                let mut k = Vec::new();
                for i in 0..b.rows {
                    k.clear();
                    encode_row_key(&kc, i, &mut k, true);
                    // Not `map.len()`: an earlier morsel's keys may be in `pmap`.
                    let n = p.groups as u32;
                    let g = *p.map.entry_ref(&k[..]).or_insert(n);
                    if g == n {
                        p.groups += 1;
                        fresh.push(i as u32);
                    }
                    gid.push(g);
                }
            }
            p.add_keys(&kc, &fresh);
            let groups = p.groups;
            let few = Few::new(&gid, groups);
            for (acc, spec) in p.accs.iter_mut().zip(aggs) {
                acc.grow(groups);
                let arg = spec.arg.as_ref().map(|a| eval_col(a, &b)).transpose()?;
                match (&spec.f, acc) {
                    (AggF::Max, Acc::Max(v)) => {
                        if let Some(c) = &arg {
                            for (i, g) in gid.iter().enumerate() {
                                if c.is_null(i) {
                                    continue;
                                }
                                let s = c.scalar(i);
                                let slot = &mut v[*g as usize];
                                if slot.is_null()
                                    || scalar_cmp(&s, slot, padded(&c.db)).is_some_and(|o| o == std::cmp::Ordering::Greater)
                                {
                                    *slot = s;
                                }
                            }
                        }
                    }
                    (_, acc) => acc.update(&gid, arg.as_deref(), few.as_ref()),
                }
            }
          }
          Ok(())
        })?;
        Ok(p)
    })?;
    // Merge. Each partial's groups go to one of `parts` partitions by their
    // key's hash, and the partitions merge in parallel, each into a total of
    // its own; their groups are then listed one partition after another.
    if global {
        let mut total = Partial::new(aggs);
        total.groups = 1;
        for a in total.accs.iter_mut() {
            a.grow(1);
        }
        for p in &partials {
            if p.groups == 0 {
                continue;
            }
            for (j, (a, b)) in total.accs.iter_mut().zip(p.accs.iter()).enumerate() {
                let is_max = matches!(aggs[j].f, AggF::Max);
                let pad = aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db));
                a.merge(0, b, 0, is_max, pad);
            }
        }
        return finish_groups(total, keys, aggs);
    }
    // Integer keys whose partials hold disjoint ranges (rows stored in key
    // order): each partial's groups are final as they are.
    if let Some(out) = disjoint_int_groups(&mut partials, keys, aggs)? {
        return Ok(out);
    }
    if int_key {
        return merge_ints(&partials, keys, aggs);
    }
    merge_bytes(partials, keys, aggs)
}

/// [`aggregate_pieces`]' merge of partials grouped by any other keys: their
/// groups split by the hash of the encoded key, each split merged by a
/// worker of its own.
fn merge_bytes(partials: Vec<Partial>, keys: &[BE], aggs: &[AggSpec]) -> Result<Batch, String> {
    let seen: usize = partials.iter().map(|p| p.groups).sum();
    let parts = if seen < 20_000 { 1 } else { threads().max(1) };
    let hasher = ahash::RandomState::with_seeds(1, 2, 3, 4);
    type Routed = Vec<(u32, Vec<u8>)>;
    let routed: Vec<(Partial, Vec<Mutex<Routed>>)> = try_par(partials, |mut p| {
        let mut to: Vec<Routed> = (0..parts).map(|_| Vec::with_capacity(p.groups / parts + 1)).collect();
        // Not the map's own keys: some groups were met packed in a word.
        p.map = new_map();
        for g in 0..p.groups {
            let mut k = Vec::new();
            encode_row_key(&p.kcols, g, &mut k, true);
            let part = if parts == 1 { 0 } else { (hasher.hash_one(&k) % parts as u64) as usize };
            to[part].push((g as u32, k));
        }
        Ok((p, to.into_iter().map(Mutex::new).collect()))
    })?;
    let totals: Vec<Batch> = try_par((0..parts).collect(), |part| {
        let mut total = Partial::new(aggs);
        let mut index: Map<Vec<u8>, u32> = new_map();
        for (p, routed) in &routed {
            let (mut to, mut from, mut fresh) = (Vec::new(), Vec::new(), Vec::new());
            for (g, k) in std::mem::take(&mut *routed[part].lock().unwrap()) {
                let n = total.groups as u32;
                let t = *index.entry(k).or_insert(n);
                if t == n {
                    total.groups += 1;
                    fresh.push(g);
                }
                to.push(t);
                from.push(g);
            }
            total.add_keys(&p.kcols, &fresh);
            for (j, (a, b)) in total.accs.iter_mut().zip(&p.accs).enumerate() {
                a.grow(total.groups);
                let is_max = matches!(aggs[j].f, AggF::Max);
                let pad = aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db));
                a.merge_all(&to, b, &from, is_max, pad);
            }
        }
        finish_groups(total, keys, aggs)
    })?;
    let shape: Vec<(Ty, crate::core::db_type::DbType)> = keys
        .iter()
        .map(|k| (k.ty, k.db.clone()))
        .chain(aggs.iter().map(|a| (a.ty, a.db.clone())))
        .collect();
    Ok(Batch::concat(totals, &shape))
}

/// The arithmetic subexpressions found more than once among `aggs`'
/// arguments, each written over the input's columns and those before it
/// (as column `width + j`), and the aggregates with them replaced.
fn share_args(aggs: &[AggSpec], width: usize) -> (Vec<BE>, Vec<AggSpec>) {
    use super::expr::K;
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
fn disjoint_int_groups(partials: &mut Vec<Partial>, keys: &[BE], aggs: &[AggSpec]) -> Result<Option<Batch>, String> {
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
                let is_max = matches!(aggs[j].f, AggF::Max);
                let pad = aggs[j].arg.as_ref().is_some_and(|a| padded(&a.db));
                x.merge(og as usize, y, g as usize, is_max, pad);
            }
            skip[i][g as usize] = true;
            if hi == lo {
                continue;
            }
        }
        owner = Some((hi, i, partials[i].int_group(hi).ok_or("a partial's range names a key it lacks")?));
    }
    let shape: Vec<(Ty, crate::core::db_type::DbType)> =
        keys.iter().map(|k| (k.ty, k.db.clone())).chain(aggs.iter().map(|a| (a.ty, a.db.clone()))).collect();
    let parts: Vec<(Partial, Vec<bool>)> = std::mem::take(partials).into_iter().zip(skip).collect();
    let done = try_par(parts, |(mut p, skip)| {
        let mut ints = vec![None; p.groups];
        for (g, k) in p.int_keys() {
            ints[g as usize] = Some(k);
        }
        p.ints = Some(ints);
        let b = finish_groups(p, keys, aggs)?;
        Ok(if skip.iter().any(|x| *x) {
            let keep: Vec<bool> = skip.iter().map(|x| !x).collect();
            b.filter(&keep)
        } else {
            b
        })
    })?;
    Ok(Some(Batch::concat(done, &shape)))
}

/// [`aggregate_pieces`]' merge of partials grouped by one integer key:
/// the keys split into ranges (or by hash, when they lie far apart), each
/// merged by a worker of its own into an array over its range.
fn merge_ints(partials: &[Partial], keys: &[BE], aggs: &[AggSpec]) -> Result<Batch, String> {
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
        let mut total = Partial::new(aggs);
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
                let is_max = matches!(aggs[j].f, AggF::Max);
                let pad = aggs[j].arg.as_ref().is_some_and(|x| padded(&x.db));
                a.merge_all(&to, b, &from, is_max, pad);
            }
        }
        total.groups = ints.len();
        total.ints = Some(ints);
        finish_groups(total, keys, aggs)
    })?;
    let shape: Vec<(Ty, crate::core::db_type::DbType)> =
        keys.iter().map(|k| (k.ty, k.db.clone())).chain(aggs.iter().map(|a| (a.ty, a.db.clone()))).collect();
    Ok(Batch::concat(totals, &shape))
}

/// The output rows of merged groups: their keys, then each aggregate.
fn finish_groups(total: Partial, keys: &[BE], aggs: &[AggSpec]) -> Result<Batch, String> {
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
    }
    if total.ints.is_none() {
        for (j, k) in keys.iter().enumerate() {
            cols.push(match total.kcols.get(j) {
                Some(c) => Col { ty: k.ty, db: k.db.clone(), data: c.data.clone(), nulls: c.nulls.clone() },
                None => Col { ty: k.ty, db: k.db.clone(), data: Data::empty(k.ty, 0), nulls: None },
            });
        }
    }
    for (acc, spec) in total.accs.iter().zip(aggs) {
        let mut b = ColBuilder::new(spec.ty, spec.db.clone(), groups);
        for g in 0..groups {
            let s = match acc {
                Acc::Count(v) => Scalar::Int(v[g]),
                Acc::SumI(v, seen) => {
                    if !seen[g] {
                        Scalar::Null
                    } else if spec.ty == Ty::Int {
                        Scalar::Int(i64::try_from(v[g]).map_err(|_| "bigint out of range")?)
                    } else if spec.arg.as_ref().is_some_and(|a| a.ty == Ty::Int) {
                        Scalar::Dec(v[g] * DEC_ONE)
                    } else {
                        Scalar::Dec(v[g])
                    }
                }
                Acc::SumF(v, seen) => {
                    if seen[g] {
                        Scalar::F64(v[g])
                    } else {
                        Scalar::Null
                    }
                }
                Acc::AvgI(v, n) => {
                    if n[g] == 0 {
                        Scalar::Null
                    } else {
                        Scalar::Dec(super::expr::div_round(v[g], n[g] as i128))
                    }
                }
                Acc::AvgF(v, n) => {
                    if n[g] == 0 {
                        Scalar::Null
                    } else {
                        Scalar::F64(v[g] / n[g] as f64)
                    }
                }
                Acc::Min(v) | Acc::Max(v) => v[g].clone(),
                Acc::Distinct(v) => match spec.f {
                    AggF::Count => Scalar::Int(v[g].len() as i64),
                    AggF::Sum => {
                        let mut t = 0i128;
                        let mut any = false;
                        for s in v[g].values() {
                            any = true;
                            t += match s {
                                Scalar::Int(x) => *x as i128 * if spec.ty == Ty::Int { 1 } else { DEC_ONE },
                                Scalar::Dec(x) => *x,
                                _ => 0,
                            };
                        }
                        match (any, spec.ty) {
                            (false, _) => Scalar::Null,
                            (true, Ty::Int) => Scalar::Int(t as i64),
                            _ => Scalar::Dec(t),
                        }
                    }
                    AggF::Min | AggF::Max => {
                        let mut best: Option<Scalar> = None;
                        for s in v[g].values() {
                            let take = match &best {
                                None => true,
                                Some(b) => scalar_cmp(s, b, false).is_some_and(|o| {
                                    if matches!(spec.f, AggF::Max) {
                                        o == std::cmp::Ordering::Greater
                                    } else {
                                        o == std::cmp::Ordering::Less
                                    }
                                }),
                            };
                            if take {
                                best = Some(s.clone());
                            }
                        }
                        best.unwrap_or(Scalar::Null)
                    }
                    _ => Scalar::Null,
                },
            };
            b.push(&s);
        }
        cols.push(b.finish());
    }
    Ok(Batch::new(cols, groups))
}

// ----------------------------------------------------------------- sort

fn sort(b: &Batch, keys: &[SortKey]) -> Result<Batch, String> {
    Ok(b.gather(&sort_idx(b, keys, None)?))
}

/// The row order of `b` under `keys` (ties in input order); with `top`, only
/// the first `top` positions are in order and the rest are left out.
fn sort_idx(b: &Batch, keys: &[SortKey], top: Option<usize>) -> Result<Vec<u32>, String> {
    let kc: Vec<Col> = keys.iter().map(|k| eval(&k.e, b).map(|v| v.into_col(b.rows))).collect::<Result<_, _>>()?;
    let mut idx: Vec<u32> = (0..b.rows as u32).collect();
    let cmp = |&x: &u32, &y: &u32| {
        for (k, c) in keys.iter().zip(&kc) {
            let (x, y) = (x as usize, y as usize);
            let (nx, ny) = (c.is_null(x), c.is_null(y));
            let o = match (nx, ny) {
                (true, true) => std::cmp::Ordering::Equal,
                (true, false) => {
                    if k.nulls_first {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    }
                }
                (false, true) => {
                    if k.nulls_first {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                }
                (false, false) => {
                    let o = match &c.data {
                        Data::I64(v) => v[x].cmp(&v[y]),
                        Data::I128(v) => v[x].cmp(&v[y]),
                        Data::D64(v, _) => v[x].cmp(&v[y]),
                        Data::F64(v) => v[x].total_cmp(&v[y]),
                        Data::Bool(v) => v[x].cmp(&v[y]),
                        Data::Str(v) => {
                            if padded(&c.db) {
                                trim_pad(v.get(x)).cmp(trim_pad(v.get(y)))
                            } else {
                                v.get(x).cmp(v.get(y))
                            }
                        }
                    };
                    if k.desc { o.reverse() } else { o }
                }
            };
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        x.cmp(&y)
    };
    match top {
        Some(n) if n < idx.len() => {
            if n == 0 {
                return Ok(Vec::new());
            }
            idx.select_nth_unstable_by(n - 1, cmp);
            idx.truncate(n);
            idx.sort_unstable_by(cmp);
        }
        _ => idx.sort_unstable_by(cmp),
    }
    Ok(idx)
}
