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
//! An HNSW graph (`core::vector_graph`), one per index, built for the
//! distance its operator class names. A query of that distance reads the
//! graph for candidates and the engine orders them exactly.


/// The most dimensions a vector may have, as pgvector's type.
pub const MAX_DIMS: usize = 16_000;

/// The version of how a vector is indexed: raise it with any change to
/// what an index holds, and persisted indexes rebuild.
pub const ANN_DERIVE_VERSION: u32 = 2;

/// The candidates a search collects for `LIMIT k`: `filtered` when the
/// statement has a `WHERE` of its own, which drops candidates after the
/// index chose them, so more are asked for.
pub fn candidates_for(k: usize, filtered: bool) -> usize {
    if filtered { k.saturating_mul(64).clamp(2_000, 20_000) } else { k.saturating_mul(8).clamp(128, 10_000) }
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
}
