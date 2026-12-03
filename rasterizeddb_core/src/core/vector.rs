//! Vector search: pgvector's SQL surface over `real[]` columns.
//!
//! - A `vector(n)` column is a `real[]` column with a check on its length
//!   (`rql::vector_sql` rewrites the type, the casts and the operators
//!   `<->`, `<=>`, `<#>` and `<+>` before anything parses the statement).
//! - The distances are functions (`rql::pg_functions`: `l2_distance`,
//!   `cosine_distance`, `inner_product`, …) over the values read here.
//! - `ORDER BY embedding <-> '[…]' LIMIT k` is exact by default: every row's
//!   distance is computed. With an index declared `USING hnsw` or `USING
//!   ivfflat` on the column, the rows compared are the candidates of an
//!   approximate index, and the answer is approximate, as pgvector's is.
//!
//! # The approximate index
//!
//! Not a graph: an inverted index (`index::gin`) over locality-sensitive
//! buckets, so it is built, persisted, vacuumed and paged as every inverted
//! index is. A vector has one bucket in each of [`TABLES`] tables: the signs
//! of its projections on [`BITS`] random directions (sign random projection:
//! two vectors at angle θ agree on one sign with probability 1 − θ/π). A
//! query reads its own bucket in every table, then the buckets one, two and
//! three signs away, least certain signs first (the projections closest to
//! zero), until it has the candidates asked for. The engine then orders the
//! candidates by their exact distance.
//!
//! The buckets are angular: the index serves cosine distance, and L2 or
//! inner product over vectors of similar length (normalized embeddings).
//! Declaring it with any of pgvector's operator classes is accepted.

use std::sync::Arc;

/// Hash tables a vector is filed in.
pub const TABLES: usize = 12;

/// Signs a bucket's number is made of.
pub const BITS: usize = 14;

/// The most dimensions a vector may have, as pgvector's type.
pub const MAX_DIMS: usize = 16_000;

/// The version of how a vector becomes its buckets: raise it with any
/// change that moves one, and persisted indexes rebuild.
pub const ANN_DERIVE_VERSION: u32 = 1;

/// Buckets a query reads in one table at most.
const PROBES_PER_TABLE: usize = 40;

/// The candidates an approximate search collects for `LIMIT k`.
pub fn candidates_for(k: usize) -> usize {
    k.saturating_mul(64).clamp(2_000, 50_000)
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

/// The distance between `a` and `b`.
pub fn distance(metric: Metric, a: &[f32], b: &[f32]) -> Result<f64, String> {
    if a.len() != b.len() {
        return Err(format!("different vector dimensions {} and {}", a.len(), b.len()));
    }
    Ok(match metric {
        Metric::L2 => {
            let mut sum = 0f32;
            for (x, y) in a.iter().zip(b) {
                let d = x - y;
                sum += d * d;
            }
            (sum as f64).sqrt()
        }
        Metric::L1 => {
            let mut sum = 0f32;
            for (x, y) in a.iter().zip(b) {
                sum += (x - y).abs();
            }
            sum as f64
        }
        Metric::Inner | Metric::NegativeInner => {
            let mut sum = 0f32;
            for (x, y) in a.iter().zip(b) {
                sum += x * y;
            }
            if metric == Metric::Inner { sum as f64 } else { -(sum as f64) }
        }
        Metric::Cosine => {
            let (mut dot, mut na, mut nb) = (0f32, 0f32, 0f32);
            for (x, y) in a.iter().zip(b) {
                dot += x * y;
                na += x * x;
                nb += y * y;
            }
            let similarity = dot as f64 / ((na as f64) * (nb as f64)).sqrt();
            // A zero vector has no direction: NaN, as pgvector answers.
            if similarity.is_nan() { f64::NAN } else { 1.0 - similarity.clamp(-1.0, 1.0) }
        }
    })
}

/// The Euclidean length of `a`.
pub fn norm(a: &[f32]) -> f64 {
    a.iter().map(|x| (*x as f64) * (*x as f64)).sum::<f64>().sqrt()
}

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The random directions for vectors of `dims` dimensions: `TABLES * BITS`
/// rows of `dims` signs (±1), the same in every process and every build.
fn directions(dims: usize) -> Arc<Vec<f32>> {
    use std::sync::Mutex;
    static CACHE: Mutex<Vec<(usize, Arc<Vec<f32>>)>> = Mutex::new(Vec::new());
    let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, found)) = cache.iter().find(|(d, _)| *d == dims) {
        return found.clone();
    }
    let mut state = 0x7264_625f_616e_6e00u64 ^ (dims as u64).wrapping_mul(0x1000_0000_01b3);
    let total = TABLES * BITS * dims;
    let mut signs = Vec::with_capacity(total);
    let mut word = 0u64;
    for i in 0..total {
        if i % 64 == 0 {
            word = splitmix(&mut state);
        }
        signs.push(if word & 1 == 1 { 1.0f32 } else { -1.0 });
        word >>= 1;
    }
    let made = Arc::new(signs);
    // A database has a few vector widths; the oldest goes past eight.
    if cache.len() >= 8 {
        cache.remove(0);
    }
    cache.push((dims, made.clone()));
    made
}

/// `v`'s projection on each direction, table by table.
fn projections(v: &[f32]) -> Vec<f32> {
    let dims = v.len();
    let directions = directions(dims);
    directions
        .chunks_exact(dims)
        .map(|direction| {
            let mut sum = 0f32;
            for (x, s) in v.iter().zip(direction) {
                sum += x * s;
            }
            sum
        })
        .collect()
}

fn signature(projections: &[f32]) -> u16 {
    projections.iter().enumerate().fold(0u16, |bits, (i, p)| if *p >= 0.0 { bits | (1 << i) } else { bits })
}

/// The item a vector of `dims` dimensions is filed under in `table`.
fn item(dims: usize, table: usize, signature: u16) -> u64 {
    crate::core::jsonb::gin_ann_item(dims as u32, table as u8, signature)
}

/// The buckets `v` is filed in, one per table, appended to `out`.
pub fn bucket_items(v: &[f32], out: &mut Vec<u64>) {
    if v.is_empty() {
        return;
    }
    let projected = projections(v);
    for (table, chunk) in projected.chunks_exact(BITS).enumerate() {
        out.push(item(v.len(), table, signature(chunk)));
    }
}

/// The buckets a search for the neighbours of `v` reads, nearest first:
/// each table's own bucket, then every table's next most likely one, and so
/// on.
pub fn probe_items(v: &[f32]) -> Vec<u64> {
    if v.is_empty() {
        return Vec::new();
    }
    let projected = projections(v);
    let mut per_table: Vec<Vec<u64>> = Vec::with_capacity(TABLES);
    for (table, chunk) in projected.chunks_exact(BITS).enumerate() {
        let base = signature(chunk);
        // Signs in order of doubt: a projection near zero is a sign the
        // neighbour may well not share.
        let mut order: Vec<usize> = (0..BITS).collect();
        order.sort_by(|a, b| chunk[*a].abs().total_cmp(&chunk[*b].abs()));
        // (how unlikely, which signs to turn): one sign, then pairs of the
        // six most doubtful, then triples of the five most doubtful.
        let mut flips: Vec<(f32, u16)> = Vec::with_capacity(PROBES_PER_TABLE);
        let cost = |i: usize| chunk[order[i]] * chunk[order[i]];
        for i in 0..BITS {
            flips.push((cost(i), 1 << order[i]));
        }
        for i in 0..6 {
            for j in i + 1..6 {
                flips.push((cost(i) + cost(j), (1 << order[i]) | (1 << order[j])));
            }
        }
        for i in 0..5 {
            for j in i + 1..5 {
                for k in j + 1..5 {
                    flips.push((cost(i) + cost(j) + cost(k), (1 << order[i]) | (1 << order[j]) | (1 << order[k])));
                }
            }
        }
        flips.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut items = Vec::with_capacity(PROBES_PER_TABLE);
        items.push(item(v.len(), table, base));
        items.extend(flips.iter().take(PROBES_PER_TABLE - 1).map(|(_, mask)| item(v.len(), table, base ^ mask)));
        per_table.push(items);
    }
    let mut out = Vec::with_capacity(TABLES * PROBES_PER_TABLE);
    for round in 0..PROBES_PER_TABLE {
        for items in &per_table {
            if let Some(item) = items.get(round) {
                out.push(*item);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn random_unit(state: &mut u64, dims: usize) -> Vec<f32> {
        let mut v: Vec<f32> = (0..dims).map(|_| (splitmix(state) % 2001) as f32 / 1000.0 - 1.0).collect();
        let n = norm(&v) as f32;
        v.iter_mut().for_each(|x| *x /= n);
        v
    }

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
    fn a_vector_is_found_in_its_own_buckets_first() {
        let mut state = 7u64;
        let v = random_unit(&mut state, 64);
        let mut filed = Vec::new();
        bucket_items(&v, &mut filed);
        assert_eq!(filed.len(), TABLES);
        let probes = probe_items(&v);
        assert_eq!(&probes[..TABLES], filed.as_slice());
        assert_eq!(probes.len(), TABLES * PROBES_PER_TABLE);
        // The same in every process: the directions are derived, not drawn.
        let mut again = Vec::new();
        bucket_items(&v, &mut again);
        assert_eq!(filed, again);
    }

    /// Near neighbours share probed buckets far more often than strangers:
    /// the property the index's recall rests on.
    #[test]
    fn neighbours_meet_in_the_probed_buckets() {
        let mut state = 42u64;
        let dims = 96;
        let (mut near_found, mut far_found) = (0, 0);
        let trials = 200;
        for _ in 0..trials {
            let q = random_unit(&mut state, dims);
            // A neighbour at cosine similarity of about 0.8, and a stranger.
            let noise = random_unit(&mut state, dims);
            let near: Vec<f32> = q.iter().zip(&noise).map(|(a, b)| 0.8 * a + 0.6 * b).collect();
            let far = random_unit(&mut state, dims);
            let probes: std::collections::HashSet<u64> = probe_items(&q).into_iter().collect();
            let meets = |v: &[f32]| {
                let mut filed = Vec::new();
                bucket_items(v, &mut filed);
                filed.iter().any(|i| probes.contains(i))
            };
            near_found += meets(&near) as usize;
            far_found += meets(&far) as usize;
        }
        assert!(near_found * 100 >= trials * 90, "near neighbours found: {near_found}/{trials}");
        assert!(far_found * 100 <= trials * 25, "strangers found: {far_found}/{trials}");
    }
}
