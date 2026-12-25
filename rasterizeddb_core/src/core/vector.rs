//! Vector search: pgvector's SQL surface.
//!
//! - `vector` is a column type of its own (`DbType::VECTOR`), stored as
//!   pgvector's binary form: four bytes an element. A `vector(n)` column
//!   carries a check on its length (`rql::vector_sql` writes the check and
//!   rewrites the operators `<->`, `<=>`, `<#>` and `<+>` before anything
//!   parses the statement). A `real[]` is read as a vector too.
//! - The distances are functions (`rql::pg_functions`: `l2_distance`,
//!   `cosine_distance`, `inner_product`, …) over the values read here.
//! - `ORDER BY embedding <-> '[…]' LIMIT k` is exact by default: every row's
//!   distance is computed. With an index declared `USING hnsw` or `USING
//!   ivfflat` on the column, the rows compared are the candidates of an
//!   approximate index, and the answer is approximate, as pgvector's is.
//!
//! # The approximate index
//!
//! An HNSW graph (`core::vector_graph`), one per index, built for the
//! distance its operator class names. A query of that distance reads the
//! graph for candidates and the engine orders them exactly.


/// The type OID `vector` is described with. pgvector's is whatever its
/// `CREATE EXTENSION` was handed, so clients look it up by name
/// (`pg_type`); this one is fixed, in a range PostgreSQL leaves unused.
pub const VECTOR_OID: u32 = 8490;

/// The type OID `halfvec` is described with: fixed, as [`VECTOR_OID`].
pub const HALFVEC_OID: u32 = 8492;

/// The type OID `sparsevec` is described with: fixed, as [`VECTOR_OID`].
pub const SPARSEVEC_OID: u32 = 8494;

/// The most dimensions a `sparsevec` has, and the most elements it stores
/// that are not zero: pgvector's.
pub const SPARSE_MAX_DIMS: usize = 1_000_000_000;
pub const SPARSE_MAX_NNZ: usize = 16_000;

/// Whether a vector index saves its graph's shape beside the table and
/// reads it back at the next open (`--vector-index-cache`, on by default).
/// Off, every open builds the graph from the rows.
static GRAPH_CACHE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

pub fn set_graph_cache(on: bool) {
    GRAPH_CACHE.store(on, std::sync::atomic::Ordering::Relaxed);
}

pub fn graph_cache() -> bool {
    GRAPH_CACHE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether a vector index keeps its vectors quantised to one byte an
/// element (`--vector-index-quantize`, off by default): a quarter of the
/// memory, its search proposing slightly different rows. Read when a graph
/// is made, so a change reaches an index at its next build or open.
static GRAPH_QUANTIZE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn set_graph_quantize(on: bool) {
    GRAPH_QUANTIZE.store(on, std::sync::atomic::Ordering::Relaxed);
}

pub fn graph_quantize() -> bool {
    GRAPH_QUANTIZE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether a scan feeding `ORDER BY distance LIMIT k` leaves out the rows
/// its own workers already know are not among the `k` nearest
/// (`--vector-nearest-scan`, on by default). Off, every row is handed to the
/// sort, as before.
static NEAREST_SCAN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

pub fn set_nearest_scan(on: bool) {
    NEAREST_SCAN.store(on, std::sync::atomic::Ordering::Relaxed);
}

pub fn nearest_scan() -> bool {
    NEAREST_SCAN.load(std::sync::atomic::Ordering::Relaxed)
}

thread_local! {
    /// `hnsw.ef_search` of the session whose statement this thread is
    /// rewriting, 0 when it set none ([`with_search_width`]).
    static SEARCH_WIDTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Runs `f` (a statement's text rewrites) with the session's
/// `hnsw.ef_search` in reach of [`search_width`].
pub fn with_search_width<T>(width: usize, f: impl FnOnce() -> T) -> T {
    let before = SEARCH_WIDTH.with(|w| w.replace(width));
    let out = f();
    SEARCH_WIDTH.with(|w| w.set(before));
    out
}

/// How wide the session asked a vector index to be searched, 0 for the
/// index's own choice.
pub fn search_width() -> usize {
    SEARCH_WIDTH.with(|w| w.get())
}

/// What a scan is told about the sort its rows go to: its leading key, an
/// ascending distance or a descending `search_text` score
/// (`expr::rank_of_serialized_number`), and the number of rows the statement
/// can use. Rows equal on that key are all kept, so further keys still
/// decide among them.
pub struct NearestKeep {
    pub where_clause: Box<str>,
    pub key: crate::core::rql::expr::Expr,
    pub schema: Vec<crate::core::row::schema::SchemaField>,
    pub cap: usize,
    /// A score's key only: whether further sort keys choose among rows of
    /// one score, and whether the columns' indexes are asked for the best
    /// rows' slots (`index::gin::search_top`).
    pub ties: bool,
    pub index_top: bool,
    /// How many times `cap` rows the indexes are asked for.
    pub top_factor: usize,
    /// The search is the clause's only condition.
    pub alone: bool,
    /// Every row the search finds is wanted, not the nearest few of its
    /// meaning side: the last resort of a page left short.
    pub every: bool,
    /// Set by the read when those slots left out rows that match: an
    /// answer short of `cap` is then asked of the rows.
    pub top_cut: std::sync::atomic::AtomicBool,
}

tokio::task_local! {
    static NEAREST: Option<std::sync::Arc<NearestKeep>>;
}

/// Runs `fut` with `keep` in scope (as `row::shaped::scope` does a shape).
pub fn nearest_scope<F: std::future::Future>(
    keep: Option<std::sync::Arc<NearestKeep>>,
    fut: F,
) -> impl std::future::Future<Output = F::Output> {
    NEAREST.scope(keep, fut)
}

/// The hint in scope, whatever its clause: for the one table the scope is
/// around.
pub(crate) fn nearest_in_scope() -> Option<std::sync::Arc<NearestKeep>> {
    NEAREST.try_with(|k| k.clone()).ok().flatten()
}

/// Whether this read's rows are a page's proposals, or its last resort
/// ([`NearestKeep::every`]). The query cache then has no part in it: kept
/// as the clause's answer, the few rows proposed for a page were every
/// later `count(*)`'s answer too, and the wider reads of a short page were
/// answered with the same few.
pub(crate) fn proposed_in_scope() -> bool {
    NEAREST.try_with(|k| k.as_ref().is_some_and(|k| k.index_top || k.every)).unwrap_or(false)
}

/// The hint in scope if it is for this read: this clause. The scope is one
/// table's read (the executor sets it around a single source), and the scan
/// knows that table by its cache scope, not its name, so the name is not
/// compared; a row without the key's column is never turned away.
pub(crate) fn nearest_for(where_clause: &str) -> Option<std::sync::Arc<NearestKeep>> {
    NEAREST
        .try_with(|k| k.as_ref().filter(|k| *k.where_clause == *where_clause).cloned())
        .ok()
        .flatten()
}

/// One scan worker's view of the `cap` nearest rows it has written.
///
/// A row is turned away only when `cap` rows this worker kept are strictly
/// nearer, so no row of the statement's page is ever lost; what a worker
/// keeps is more than the page, and the sort that follows picks from it. A
/// distance that is NULL, NaN or an error is never turned away: the sort
/// places or reports it as it always did.
pub(crate) struct NearestWorker {
    keep: std::sync::Arc<NearestKeep>,
    /// The `cap` smallest distances so far, the largest on top.
    held: std::collections::BinaryHeap<Held>,
    turned_away: u64,
}

/// Rows scans have left out of a nearest-rows sort, since the process began.
pub static NEAREST_TURNED_AWAY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Drop for NearestWorker {
    fn drop(&mut self) {
        if self.turned_away != 0 {
            NEAREST_TURNED_AWAY.fetch_add(self.turned_away, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

struct Held(f64);

impl PartialEq for Held {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0).is_eq()
    }
}
impl Eq for Held {}
impl PartialOrd for Held {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Held {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl NearestWorker {
    pub(crate) fn new(keep: std::sync::Arc<NearestKeep>) -> Self {
        NearestWorker { held: std::collections::BinaryHeap::with_capacity(keep.cap.min(4096) + 1), keep, turned_away: 0 }
    }

    /// Whether the serialized row `span`, just written, can be taken back.
    pub(crate) fn turns_away(&mut self, span: &[u8]) -> bool {
        let Some(Ok(Some(d))) = crate::core::rql::expr::rank_of_serialized_number(&self.keep.key, span, &self.keep.schema) else {
            return false;
        };
        if d.is_nan() {
            return false;
        }
        if self.held.len() < self.keep.cap {
            self.held.push(Held(d));
            return false;
        }
        match self.held.peek() {
            Some(worst) if d > worst.0 => {
                self.turned_away += 1;
                true
            }
            _ => {
                self.held.push(Held(d));
                self.held.pop();
                false
            }
        }
    }
}

/// The most dimensions a vector may have, as pgvector's type.
pub const MAX_DIMS: usize = 16_000;

/// The version of how a vector is indexed: raise it with any change to
/// what an index holds, and persisted indexes rebuild.
pub const ANN_DERIVE_VERSION: u32 = 2;

/// The candidates a search collects for `LIMIT k`: `filtered` when the
/// statement has a `WHERE` of its own, which drops candidates after the
/// index chose them, so more are asked for.
pub fn candidates_for(k: usize, filtered: bool) -> usize {
    if filtered { k.saturating_mul(64).clamp(2_000, 20_000) } else { k.saturating_mul(4).clamp(64, 10_000) }
}

fn parse_f32(text: &[u8]) -> Option<f32> {
    let text = std::str::from_utf8(text).ok()?.trim();
    let value: f32 = text.parse().ok()?;
    // `NaN` and `Infinity` are not elements of a vector.
    value.is_finite().then_some(value)
}

/// `[1, 2, 3]` (pgvector's text) or `{1,2,3}` (an array's) as its numbers.
pub fn parse_text(text: &str) -> Result<Vec<f32>, String> {
    let t = text.trim();
    let malformed = || format!("invalid input syntax for type vector: \"{}\"", if t.len() > 60 { &t[..60] } else { t });
    let inner = t
        .strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .or_else(|| t.strip_prefix('{').and_then(|r| r.strip_suffix('}')))
        .ok_or_else(malformed)?;
    if inner.trim().is_empty() {
        return Err("vector must have at least 1 dimension".to_string());
    }
    let mut out = Vec::with_capacity(inner.len() / 4 + 1);
    for piece in inner.split(',') {
        let piece = piece.trim().trim_matches('"');
        out.push(parse_f32(piece.as_bytes()).ok_or_else(malformed)?);
    }
    if out.len() > MAX_DIMS {
        return Err(format!("vector cannot have more than {MAX_DIMS} dimensions"));
    }
    Ok(out)
}

/// A stored array's numbers; `None` when it is not a one-dimensional array
/// of numbers without a NULL.
pub fn parse_array(raw: &[u8]) -> Option<Vec<f32>> {
    let (_, elements) = crate::core::value_codec::decode_array(raw)?;
    if elements.is_empty() || elements.len() > MAX_DIMS {
        return None;
    }
    elements.into_iter().map(|e| parse_f32(e?)).collect()
}

/// A `vector` value as it is stored, which is pgvector's binary form: the
/// dimensions and a zero, each a big-endian `u16`, then every element a
/// big-endian `f32`. `None` for no element, or more than [`MAX_DIMS`].
pub fn encode(v: &[f32]) -> Option<Vec<u8>> {
    if v.is_empty() || v.len() > MAX_DIMS || v.iter().any(|x| !x.is_finite()) {
        return None;
    }
    let mut out = Vec::with_capacity(4 + v.len() * 4);
    out.extend_from_slice(&(v.len() as u16).to_be_bytes());
    out.extend_from_slice(&[0, 0]);
    for x in v {
        out.extend_from_slice(&x.to_be_bytes());
    }
    Some(out)
}

/// The header's second `u16` of a stored `halfvec`: two bytes an element.
/// A `vector`'s is zero, as pgvector's binary form has it; on the wire a
/// `halfvec` is sent with zero there too (`wire_form`).
const HALF: [u8; 2] = [0, 1];

/// A `halfvec` value as it is stored: the header of [`encode`] with the
/// second `u16` one, then every element a big-endian IEEE half. An element
/// past a half's range is pgvector's error.
pub fn encode_half(v: &[f32]) -> Result<Vec<u8>, String> {
    if v.is_empty() {
        return Err("halfvec must have at least 1 dimension".to_string());
    }
    if v.len() > MAX_DIMS {
        return Err(format!("halfvec cannot have more than {MAX_DIMS} dimensions"));
    }
    let mut out = Vec::with_capacity(4 + v.len() * 2);
    out.extend_from_slice(&(v.len() as u16).to_be_bytes());
    out.extend_from_slice(&HALF);
    for x in v {
        let h = f32_to_f16(*x);
        if h & 0x7c00 == 0x7c00 {
            return Err(format!("\"{x}\" is out of range for type halfvec"));
        }
        out.extend_from_slice(&h.to_be_bytes());
    }
    Ok(out)
}

/// `x` as the nearest IEEE half (ties to even); past the range, infinity.
pub fn f32_to_f16(x: f32) -> u16 {
    let bits = x.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let exp = ((bits >> 23) & 0xff) as i32;
    let man = bits & 0x7f_ffff;
    if exp == 0xff {
        return sign | 0x7c00 | if man != 0 { 0x200 } else { 0 };
    }
    let e = exp - 127 + 15;
    if e >= 0x1f {
        return sign | 0x7c00;
    }
    if e <= 0 {
        // A subnormal half, or zero.
        if e < -10 {
            return sign;
        }
        let m = man | 0x80_0000;
        let shift = (14 - e) as u32;
        let half = m >> shift;
        let rest = m & ((1 << shift) - 1);
        let mid = 1 << (shift - 1);
        let round = rest > mid || (rest == mid && half & 1 == 1);
        return sign | (half + round as u32) as u16;
    }
    let half = ((e as u32) << 10) | (man >> 13);
    let rest = man & 0x1fff;
    let round = rest > 0x1000 || (rest == 0x1000 && half & 1 == 1);
    // A carry out of the mantissa raises the exponent, to infinity at most.
    sign | (half + round as u32) as u16
}

/// The IEEE half `h` as an `f32`, exactly.
pub fn f16_to_f32(h: u16) -> f32 {
    let sign = ((h & 0x8000) as u32) << 16;
    let exp = ((h >> 10) & 0x1f) as u32;
    let man = (h & 0x3ff) as u32;
    let bits = match (exp, man) {
        (0, 0) => sign,
        (0, _) => {
            // Subnormal: normalise.
            let mut e = 127 - 15 + 1;
            let mut m = man;
            while m & 0x400 == 0 {
                m <<= 1;
                e -= 1;
            }
            sign | (e << 23) | ((m & 0x3ff) << 13)
        }
        (0x1f, _) => sign | 0x7f80_0000 | (man << 13),
        _ => sign | ((exp + 127 - 15) << 23) | (man << 13),
    };
    f32::from_bits(bits)
}

/// Whether `raw` is a stored `vector` or `halfvec`, and of how many
/// dimensions. An array's bytes never are: they start with a dimension
/// count of at most 6 as a big-endian `i32`, which read as this header is
/// no dimensions.
#[inline]
pub fn stored_dims(raw: &[u8]) -> Option<usize> {
    let dims = u16::from_be_bytes([*raw.first()?, *raw.get(1)?]) as usize;
    let width = match raw.get(2..4)? {
        [0, 0] => 4,
        [0, 1] => 2,
        _ => return None,
    };
    (dims > 0 && raw.len() == 4 + dims * width).then_some(dims)
}

/// Whether stored `raw` is a `halfvec`'s.
#[inline]
pub fn is_half(raw: &[u8]) -> bool {
    raw.get(2..4) == Some(&HALF)
}

/// A stored `vector`'s (or `halfvec`'s) numbers.
pub fn decode(raw: &[u8]) -> Option<Vec<f32>> {
    let mut out = Vec::new();
    decode_into(raw, &mut out)?;
    Some(out)
}

/// A stored `vector`'s (or `halfvec`'s) numbers written over `out`, without
/// an allocation when `out` has the room.
pub fn decode_into(raw: &[u8], out: &mut Vec<f32>) -> Option<()> {
    stored_dims(raw)?;
    out.clear();
    if is_half(raw) {
        out.extend(raw[4..].chunks_exact(2).map(|c| f16_to_f32(u16::from_be_bytes([c[0], c[1]]))));
    } else {
        out.extend(raw[4..].chunks_exact(4).map(|c| f32::from_be_bytes([c[0], c[1], c[2], c[3]])));
    }
    Some(())
}

/// A `sparsevec`: its dimensions, and its elements that are not zero by
/// position (from zero, ascending, each once).
#[derive(Debug, Clone, PartialEq)]
pub struct Sparse {
    pub dims: usize,
    pub idx: Vec<u32>,
    pub val: Vec<f32>,
}

/// The header of a stored `sparsevec`: zero dimensions where a `vector`'s
/// count is, so no `vector` decoder takes it for one, then the mark.
const SPARSE_MARK: [u8; 4] = [0, 0, 0, 2];

impl Sparse {
    /// `{1:1.5,3:2}/5`, pgvector's text: positions from one, in any order,
    /// none twice; zeros are dropped, as pgvector drops them.
    pub fn parse(text: &str) -> Result<Sparse, String> {
        let t = text.trim();
        let malformed = || format!("invalid input syntax for type sparsevec: \"{}\"", if t.len() > 60 { &t[..60] } else { t });
        let (body, dims) = t.rsplit_once('/').ok_or_else(malformed)?;
        let dims: i64 = dims.trim().parse().map_err(|_| malformed())?;
        if dims < 1 {
            return Err("sparsevec must have at least 1 dimension".to_string());
        }
        if dims as usize > SPARSE_MAX_DIMS {
            return Err(format!("sparsevec cannot have more than {SPARSE_MAX_DIMS} dimensions"));
        }
        let inner = body.trim().strip_prefix('{').and_then(|r| r.strip_suffix('}')).ok_or_else(malformed)?;
        let mut pairs: Vec<(u32, f32)> = Vec::new();
        if !inner.trim().is_empty() {
            for piece in inner.split(',') {
                let (i, v) = piece.split_once(':').ok_or_else(malformed)?;
                let i: i64 = i.trim().parse().map_err(|_| malformed())?;
                let v = parse_f32(v.trim().as_bytes()).ok_or_else(malformed)?;
                if i < 1 || i > dims {
                    return Err(format!("sparsevec index out of bounds: {i}"));
                }
                if v != 0.0 {
                    pairs.push(((i - 1) as u32, v));
                }
            }
        }
        pairs.sort_unstable_by_key(|p| p.0);
        if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
            return Err("sparsevec indices must not contain duplicates".to_string());
        }
        if pairs.len() > SPARSE_MAX_NNZ {
            return Err(format!("sparsevec cannot have more than {SPARSE_MAX_NNZ} non-zero elements"));
        }
        Ok(Sparse { dims: dims as usize, idx: pairs.iter().map(|p| p.0).collect(), val: pairs.iter().map(|p| p.1).collect() })
    }

    /// A dense vector's elements that are not zero.
    pub fn from_dense(v: &[f32]) -> Result<Sparse, String> {
        let (mut idx, mut val) = (Vec::new(), Vec::new());
        for (i, x) in v.iter().enumerate() {
            if *x != 0.0 {
                idx.push(i as u32);
                val.push(*x);
            }
        }
        if idx.len() > SPARSE_MAX_NNZ {
            return Err(format!("sparsevec cannot have more than {SPARSE_MAX_NNZ} non-zero elements"));
        }
        Ok(Sparse { dims: v.len(), idx, val })
    }

    /// Every element, zeros too; refused past what a `vector` holds.
    pub fn to_dense(&self) -> Result<Vec<f32>, String> {
        if self.dims > MAX_DIMS {
            return Err(format!("vector cannot have more than {MAX_DIMS} dimensions"));
        }
        let mut out = vec![0f32; self.dims];
        for (i, v) in self.idx.iter().zip(&self.val) {
            out[*i as usize] = *v;
        }
        Ok(out)
    }

    /// As stored: the mark, the dimensions and the count as big-endian
    /// `u32`s, then the positions, then the values (big-endian `f32`).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(12 + self.idx.len() * 8);
        out.extend_from_slice(&SPARSE_MARK);
        out.extend_from_slice(&(self.dims as u32).to_be_bytes());
        out.extend_from_slice(&(self.idx.len() as u32).to_be_bytes());
        for i in &self.idx {
            out.extend_from_slice(&i.to_be_bytes());
        }
        for v in &self.val {
            out.extend_from_slice(&v.to_be_bytes());
        }
        out
    }

    /// A stored `sparsevec`; `None` for any other bytes.
    pub fn decode(raw: &[u8]) -> Option<Sparse> {
        if raw.get(..4)? != SPARSE_MARK {
            return None;
        }
        let u = |at: usize| raw.get(at..at + 4).map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]));
        let (dims, nnz) = (u(4)? as usize, u(8)? as usize);
        if dims == 0 || dims > SPARSE_MAX_DIMS || nnz > SPARSE_MAX_NNZ || raw.len() != 12 + nnz * 8 {
            return None;
        }
        let idx: Vec<u32> = (0..nnz).map(|k| u(12 + k * 4)).collect::<Option<_>>()?;
        let val = raw[12 + nnz * 4..].chunks_exact(4).map(|c| f32::from_be_bytes([c[0], c[1], c[2], c[3]])).collect();
        (idx.windows(2).all(|w| w[0] < w[1]) && idx.last().is_none_or(|l| (*l as usize) < dims)).then_some(Sparse { dims, idx, val })
    }

    /// pgvector's text: `{1:1.5,3:2}/5`.
    pub fn format(&self) -> String {
        use std::fmt::Write;
        let mut out = String::with_capacity(self.idx.len() * 10 + 8);
        out.push('{');
        for (k, (i, v)) in self.idx.iter().zip(&self.val).enumerate() {
            if k > 0 {
                out.push(',');
            }
            let _ = write!(out, "{}:{v}", i + 1);
        }
        let _ = write!(out, "}}/{}", self.dims);
        out
    }

    /// The distance between two sparse vectors, walking both lists of
    /// elements once: pgvector's sparsevec distances.
    pub fn distance(metric: Metric, a: &Sparse, b: &Sparse) -> Result<f64, String> {
        if a.dims != b.dims {
            return Err(format!("different sparsevec dimensions {} and {}", a.dims, b.dims));
        }
        let (mut i, mut j) = (0, 0);
        let (mut dot, mut l2, mut l1) = (0f64, 0f64, 0f64);
        while i < a.idx.len() || j < b.idx.len() {
            let (x, y) = match (a.idx.get(i), b.idx.get(j)) {
                (Some(p), Some(q)) if p == q => {
                    i += 1;
                    j += 1;
                    (a.val[i - 1], b.val[j - 1])
                }
                (Some(p), Some(q)) if p < q => {
                    i += 1;
                    (a.val[i - 1], 0.0)
                }
                (Some(_), None) => {
                    i += 1;
                    (a.val[i - 1], 0.0)
                }
                _ => {
                    j += 1;
                    (0.0, b.val[j - 1])
                }
            };
            let (x, y) = (x as f64, y as f64);
            dot += x * y;
            l2 += (x - y) * (x - y);
            l1 += (x - y).abs();
        }
        Ok(match metric {
            Metric::L2 => l2.sqrt(),
            Metric::L1 => l1,
            Metric::Inner => dot,
            Metric::NegativeInner => -dot,
            Metric::Cosine => {
                let na: f64 = a.val.iter().map(|x| (*x as f64) * (*x as f64)).sum();
                let nb: f64 = b.val.iter().map(|x| (*x as f64) * (*x as f64)).sum();
                let similarity = dot / (na * nb).sqrt();
                if similarity.is_nan() { f64::NAN } else { 1.0 - similarity.clamp(-1.0, 1.0) }
            }
        })
    }
}

/// `'{1:1,3:2}/5'` as a stored `sparsevec`.
pub fn encode_sparse_text(text: &str) -> Option<Vec<u8>> {
    Sparse::parse(text).ok().map(|s| s.encode())
}

/// A `sparsevec` received in pgvector's binary form (dims, nnz, unused as
/// `i32`, then the positions as `i32`, then the values), as stored.
pub fn sparse_from_wire(raw: &[u8]) -> Option<Vec<u8>> {
    let i = |at: usize| raw.get(at..at + 4).map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]));
    let (dims, nnz) = (usize::try_from(i(0)?).ok()?, usize::try_from(i(4)?).ok()?);
    if raw.len() != 12 + nnz * 8 {
        return None;
    }
    let idx: Vec<u32> = (0..nnz).map(|k| i(12 + k * 4).and_then(|v| u32::try_from(v).ok())).collect::<Option<_>>()?;
    let val: Vec<f32> = raw[12 + nnz * 4..].chunks_exact(4).map(|c| f32::from_be_bytes([c[0], c[1], c[2], c[3]])).collect();
    if val.iter().any(|v| !v.is_finite()) {
        return None;
    }
    let s = Sparse { dims, idx, val };
    let stored = s.encode();
    Sparse::decode(&stored).map(|_| stored)
}

/// A stored value as pgvector's binary send form: a `halfvec`'s header
/// carries zero where the stored one marks the width.
pub fn wire_form(raw: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    if is_half(raw) && raw.len() >= 4 {
        let mut out = raw.to_vec();
        out[2..4].copy_from_slice(&[0, 0]);
        std::borrow::Cow::Owned(out)
    } else {
        std::borrow::Cow::Borrowed(raw)
    }
}

/// A `halfvec` received in pgvector's binary form, as stored.
pub fn half_from_wire(raw: &[u8]) -> Option<Vec<u8>> {
    let dims = u16::from_be_bytes([*raw.first()?, *raw.get(1)?]) as usize;
    if dims == 0 || dims > MAX_DIMS || raw.get(2..4) != Some(&[0, 0]) || raw.len() != 4 + dims * 2 {
        return None;
    }
    let mut out = raw.to_vec();
    out[2..4].copy_from_slice(&HALF);
    // NaN and infinity are not elements.
    out[4..].chunks_exact(2).all(|c| u16::from_be_bytes([c[0], c[1]]) & 0x7c00 != 0x7c00).then_some(out)
}

/// `'[1,2,3]'` as a stored `halfvec`.
pub fn encode_half_text(text: &str) -> Option<Vec<u8>> {
    encode_half(&parse_text(text).ok()?).ok()
}

/// The numbers of a stored `vector` or of a stored array of numbers.
pub fn stored_floats(raw: &[u8]) -> Option<Vec<f32>> {
    decode(raw).or_else(|| parse_array(raw))
}

/// `'[1,2,3]'` as a stored `vector`.
pub fn encode_text(text: &str) -> Option<Vec<u8>> {
    encode(&parse_text(text).ok()?)
}

/// A stored `vector` as pgvector prints it: `[1,2.5,-3]`.
pub fn format_stored(raw: &[u8]) -> Option<String> {
    if let Some(sparse) = Sparse::decode(raw) {
        return Some(sparse.format());
    }
    let v = decode(raw)?;
    let mut out = String::with_capacity(v.len() * 8 + 2);
    out.push('[');
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        // The shortest text that reads back as the same `f32`, as
        // PostgreSQL's `float4out` prints.
        use std::fmt::Write;
        let _ = write!(out, "{x}");
    }
    out.push(']');
    Some(out)
}

/// A distance pgvector defines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    /// `<->`: Euclidean.
    L2,
    /// `<=>`: one minus the cosine of the angle.
    Cosine,
    /// `<#>`: the inner product, negated (smaller is nearer).
    NegativeInner,
    /// `<+>`: taxicab.
    L1,
    /// `inner_product(a, b)`.
    Inner,
}

/// Eight running sums, so the loop is not held to one addition at a time.
#[inline]
fn fold8(a: &[f32], b: &[f32], f: impl Fn(f32, f32) -> f32) -> f32 {
    let mut acc = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            acc[i] += f(x[i], y[i]);
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        sum += f(*x, *y);
    }
    sum
}

/// The distance between `a` and `b`.
pub fn distance(metric: Metric, a: &[f32], b: &[f32]) -> Result<f64, String> {
    if a.len() != b.len() {
        return Err(format!("different vector dimensions {} and {}", a.len(), b.len()));
    }
    Ok(match metric {
        Metric::L2 => (fold8(a, b, |x, y| (x - y) * (x - y)) as f64).sqrt(),
        Metric::L1 => fold8(a, b, |x, y| (x - y).abs()) as f64,
        Metric::Inner => fold8(a, b, |x, y| x * y) as f64,
        Metric::NegativeInner => -(fold8(a, b, |x, y| x * y) as f64),
        Metric::Cosine => {
            let (dot, na, nb) = (fold8(a, b, |x, y| x * y), fold8(a, a, |x, y| x * y), fold8(b, b, |x, y| x * y));
            let similarity = dot as f64 / ((na as f64) * (nb as f64)).sqrt();
            // A zero vector has no direction: NaN, as pgvector answers.
            if similarity.is_nan() { f64::NAN } else { 1.0 - similarity.clamp(-1.0, 1.0) }
        }
    })
}

/// pgvector's element-by-element `+`, `-` and `*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Elementwise {
    Add,
    Sub,
    Mul,
}

/// `a op b` element by element: pgvector's `vector_add`, `vector_sub`,
/// `vector_mul`. A result past `real`'s range is its overflow error, and a
/// nonzero product that rounds to zero its underflow, as pgvector checks.
pub fn elementwise(op: Elementwise, a: &[f32], b: &[f32]) -> Result<Vec<f32>, String> {
    if a.len() != b.len() {
        return Err(format!("different vector dimensions {} and {}", a.len(), b.len()));
    }
    let mut out = Vec::with_capacity(a.len());
    for (x, y) in a.iter().zip(b) {
        let v = match op {
            Elementwise::Add => x + y,
            Elementwise::Sub => x - y,
            Elementwise::Mul => x * y,
        };
        if v.is_infinite() {
            return Err("value out of range: overflow".to_string());
        }
        if op == Elementwise::Mul && v == 0.0 && *x != 0.0 && *y != 0.0 {
            return Err("value out of range: underflow".to_string());
        }
        out.push(v);
    }
    Ok(out)
}

/// The Euclidean length of `a`.
pub fn norm(a: &[f32]) -> f64 {
    a.iter().map(|x| (*x as f64) * (*x as f64)).sum::<f64>().sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_spellings_are_read_and_bad_ones_refused() {
        assert_eq!(parse_text("[1, 2.5,-3]").unwrap(), vec![1.0, 2.5, -3.0]);
        assert_eq!(parse_text("{1,2}").unwrap(), vec![1.0, 2.0]);
        assert!(parse_text("[]").is_err());
        assert!(parse_text("[1,a]").is_err());
        assert!(parse_text("[1,NaN]").is_err());
        assert!(parse_text("1,2").is_err());
        let raw = crate::core::value_codec::parse_array_literal_as("{0.5,2}", 700).unwrap();
        assert_eq!(parse_array(&raw).unwrap(), vec![0.5, 2.0]);
        // The stored form, and that an array's bytes are never taken for it.
        let stored = encode_text("[1, 2.5,-3]").unwrap();
        assert_eq!(stored.len(), 4 + 12);
        assert_eq!(decode(&stored).unwrap(), vec![1.0, 2.5, -3.0]);
        assert_eq!(format_stored(&stored).unwrap(), "[1,2.5,-3]");
        assert_eq!(stored_floats(&stored).unwrap(), vec![1.0, 2.5, -3.0]);
        assert_eq!(stored_floats(&raw).unwrap(), vec![0.5, 2.0]);
        assert!(decode(&raw).is_none() && parse_array(&stored).is_none());
        assert!(decode(&stored[..stored.len() - 1]).is_none() && encode(&[]).is_none() && encode(&[f32::NAN]).is_none());
        assert_eq!(format_stored(&encode(&[0.1, 1e-7, 16777216.0]).unwrap()).unwrap(), "[0.1,0.0000001,16777216]");
    }

    #[test]
    fn distances_are_pgvectors() {
        let (a, b) = ([1.0f32, 2.0, 3.0], [4.0f32, 6.0, 3.0]);
        assert_eq!(distance(Metric::L2, &a, &b).unwrap(), 5.0);
        assert_eq!(distance(Metric::L1, &a, &b).unwrap(), 7.0);
        assert_eq!(distance(Metric::Inner, &a, &b).unwrap(), 25.0);
        assert_eq!(distance(Metric::NegativeInner, &a, &b).unwrap(), -25.0);
        assert!(distance(Metric::Cosine, &a, &a).unwrap().abs() < 1e-6);
        assert!((distance(Metric::Cosine, &[1.0, 0.0], &[0.0, 1.0]).unwrap() - 1.0).abs() < 1e-6);
        assert!(distance(Metric::Cosine, &[0.0, 0.0], &[0.0, 1.0]).unwrap().is_nan());
        assert!(distance(Metric::L2, &a, &[1.0]).is_err());
        assert_eq!(norm(&[3.0, 4.0]), 5.0);
    }

    #[test]
    fn halves_round_to_nearest_even_and_read_back_exactly() {
        // Every half reads back as itself.
        for h in 0u16..=0xffff {
            if h & 0x7c00 == 0x7c00 {
                continue;
            }
            assert_eq!(f32_to_f16(f16_to_f32(h)), h, "{h:#06x}");
        }
        assert_eq!(f16_to_f32(f32_to_f16(1.0)), 1.0);
        assert_eq!(f16_to_f32(f32_to_f16(0.1)), 0.099975586);
        assert_eq!(f16_to_f32(f32_to_f16(65504.0)), 65504.0);
        assert_eq!(f32_to_f16(65520.0), 0x7c00, "rounds past the largest half");
        assert_eq!(f16_to_f32(f32_to_f16(1e-8)), 0.0);
        assert_eq!(f16_to_f32(f32_to_f16(6e-8)), 5.9604645e-8, "the least subnormal");
        // Ties go to even: 2049 lies halfway between 2048 and 2050.
        assert_eq!(f16_to_f32(f32_to_f16(2049.0)), 2048.0);
        assert_eq!(f16_to_f32(f32_to_f16(2051.0)), 2052.0);
        let stored = encode_half(&[1.0, -2.5, 0.1]).unwrap();
        assert_eq!(stored.len(), 4 + 6);
        assert_eq!(stored_dims(&stored), Some(3));
        assert_eq!(decode(&stored).unwrap(), [1.0, -2.5, 0.099975586]);
        assert_eq!(format_stored(&stored).unwrap(), "[1,-2.5,0.099975586]");
        assert!(encode_half(&[70000.0]).unwrap_err().contains("out of range for type halfvec"));
        let wire = wire_form(&stored);
        assert_eq!(&wire[2..4], &[0, 0]);
        assert_eq!(half_from_wire(&wire).unwrap(), stored);
        // A vector's bytes are not a halfvec's, nor the other way.
        let full = encode(&[1.0, 2.0]).unwrap();
        assert!(!is_half(&full) && is_half(&stored));
        assert!(half_from_wire(&full).is_none());
    }

    #[test]
    fn sparse_vectors_read_print_and_measure_as_pgvector() {
        let a = Sparse::parse("{3:2, 1:1.5}/5").unwrap();
        assert_eq!(a, Sparse { dims: 5, idx: vec![0, 2], val: vec![1.5, 2.0] });
        assert_eq!(a.format(), "{1:1.5,3:2}/5");
        assert_eq!(Sparse::parse("{}/3").unwrap().format(), "{}/3");
        assert_eq!(Sparse::parse("{2:0}/3").unwrap().idx, Vec::<u32>::new(), "zeros are dropped");
        assert!(Sparse::parse("{1:1,1:2}/3").unwrap_err().contains("duplicates"));
        assert!(Sparse::parse("{4:1}/3").unwrap_err().contains("out of bounds"));
        assert!(Sparse::parse("{0:1}/3").unwrap_err().contains("out of bounds"));
        assert!(Sparse::parse("{1:1}").is_err() && Sparse::parse("[1,2]").is_err() && Sparse::parse("{1:x}/2").is_err());
        assert!(Sparse::parse("{}/0").is_err());
        let stored = a.encode();
        assert_eq!(Sparse::decode(&stored).unwrap(), a);
        assert_eq!(format_stored(&stored).unwrap(), "{1:1.5,3:2}/5");
        // Never taken for a vector, nor a vector for one.
        assert!(stored_dims(&stored).is_none() && decode(&stored).is_none());
        assert!(Sparse::decode(&encode(&[1.0, 2.0]).unwrap()).is_none());
        // The distances agree with the dense ones.
        let b = Sparse::parse("{2:4,3:-1,5:0.5}/5").unwrap();
        let (da, db) = (a.to_dense().unwrap(), b.to_dense().unwrap());
        for m in [Metric::L2, Metric::L1, Metric::Inner, Metric::NegativeInner, Metric::Cosine] {
            let (s, d) = (Sparse::distance(m, &a, &b).unwrap(), distance(m, &da, &db).unwrap());
            assert!((s - d).abs() < 1e-6, "{m:?}: {s} vs {d}");
        }
        assert!(Sparse::distance(Metric::L2, &a, &Sparse::parse("{}/4").unwrap()).is_err());
        assert_eq!(Sparse::from_dense(&da).unwrap(), a);
        assert!(Sparse { dims: 20_000, idx: vec![], val: vec![] }.to_dense().is_err());
        // pgvector's binary form.
        let mut wire = Vec::new();
        for v in [5i32, 2, 0, 0, 2] {
            wire.extend_from_slice(&v.to_be_bytes());
        }
        wire.extend_from_slice(&1.5f32.to_be_bytes());
        wire.extend_from_slice(&2f32.to_be_bytes());
        assert_eq!(sparse_from_wire(&wire).unwrap(), stored);
        assert!(sparse_from_wire(&wire[..wire.len() - 1]).is_none());
    }

    #[test]
    fn arithmetic_is_element_by_element_and_checked() {
        let (a, b) = ([1.0f32, 2.0, 3.0], [4.0f32, 5.0, 6.0]);
        assert_eq!(elementwise(Elementwise::Add, &a, &b).unwrap(), [5.0, 7.0, 9.0]);
        assert_eq!(elementwise(Elementwise::Sub, &a, &b).unwrap(), [-3.0, -3.0, -3.0]);
        assert_eq!(elementwise(Elementwise::Mul, &a, &b).unwrap(), [4.0, 10.0, 18.0]);
        assert!(elementwise(Elementwise::Add, &a, &[1.0]).unwrap_err().contains("different vector dimensions"));
        assert!(elementwise(Elementwise::Mul, &[f32::MAX], &[2.0]).unwrap_err().contains("overflow"));
        assert!(elementwise(Elementwise::Mul, &[1e-30], &[1e-30]).unwrap_err().contains("underflow"));
    }
}
