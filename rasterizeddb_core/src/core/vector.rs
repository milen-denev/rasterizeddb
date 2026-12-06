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

/// What a scan is told about the sort its rows go to: one ascending
/// distance key and the number of rows the statement can use.
pub struct NearestKeep {
    pub where_clause: Box<str>,
    pub key: crate::core::rql::expr::Expr,
    pub schema: Vec<crate::core::row::schema::SchemaField>,
    pub cap: usize,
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
        let Some(Ok(Some(d))) = crate::core::rql::expr::distance_of_serialized_number(&self.keep.key, span, &self.keep.schema) else {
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
