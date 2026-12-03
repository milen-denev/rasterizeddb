//! The approximate vector index: a hierarchical navigable small world graph
//! (Malkov and Yashunin's HNSW), as pgvector's `hnsw` access method builds.
//!
//! One graph per index, in memory, keyed by row slot. It holds its own copy
//! of every indexed vector as `f32`, so a search touches no row: it returns
//! the slots of its nearest candidates and the engine then reads those rows
//! and orders them by their exact distance, checking visibility as it does
//! for any index.
//!
//! - **Derived, never stored.** The graph is rebuilt from the rows when the
//!   table opens, like every index under the default `rebuild` storage; a
//!   snapshot of it is refused so a load falls back to that rebuild.
//! - **Writes.** A new row version is a new node, inserted where the write
//!   path maintains its indexes. A slot vacuum reclaims is tombstoned: it
//!   still routes searches and is left out of their answers.
//! - **Locking.** One reader/writer lock: searches share it, an insert
//!   holds it alone for the node's own search and linking.
//!
//! Distances here are "smaller is nearer" and need not be the SQL
//! function's value: L2 is compared squared, and cosine as one minus the
//! dot product of vectors normalised when they are added.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

use parking_lot::RwLock;

/// The distance an index is built for: its operator class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AnnMetric {
    /// `vector_l2_ops`, `<->`.
    L2,
    /// `vector_cosine_ops`, `<=>`.
    Cosine,
    /// `vector_ip_ops`, `<#>`.
    Ip,
    /// `vector_l1_ops`, `<+>`.
    L1,
}

impl AnnMetric {
    pub fn opclass(self) -> &'static str {
        match self {
            AnnMetric::L2 => "vector_l2_ops",
            AnnMetric::Cosine => "vector_cosine_ops",
            AnnMetric::Ip => "vector_ip_ops",
            AnnMetric::L1 => "vector_l1_ops",
        }
    }

    pub fn from_opclass(name: &str) -> Option<AnnMetric> {
        Some(match name.to_ascii_lowercase().as_str() {
            "vector_l2_ops" => AnnMetric::L2,
            "vector_cosine_ops" => AnnMetric::Cosine,
            "vector_ip_ops" => AnnMetric::Ip,
            "vector_l1_ops" => AnnMetric::L1,
            _ => return None,
        })
    }

    /// The short name the planner's conjunct carries.
    pub fn tag(self) -> &'static str {
        match self {
            AnnMetric::L2 => "l2",
            AnnMetric::Cosine => "cosine",
            AnnMetric::Ip => "ip",
            AnnMetric::L1 => "l1",
        }
    }

    pub fn from_tag(tag: &str) -> Option<AnnMetric> {
        Some(match tag {
            "l2" => AnnMetric::L2,
            "cosine" => AnnMetric::Cosine,
            "ip" => AnnMetric::Ip,
            "l1" => AnnMetric::L1,
            _ => return None,
        })
    }

    /// The distance function (`rql::pg_functions`) an `ORDER BY` of this
    /// metric calls.
    pub fn function(self) -> &'static str {
        match self {
            AnnMetric::L2 => "l2_distance",
            AnnMetric::Cosine => "cosine_distance",
            AnnMetric::Ip => "vector_negative_inner_product",
            AnnMetric::L1 => "l1_distance",
        }
    }
}

/// Links a node keeps on every layer above the lowest.
const M: usize = 16;
/// Links a node keeps on the lowest layer.
const M0: usize = 32;
/// Candidates an insert considers on each layer.
const EF_CONSTRUCTION: usize = 100;
const MAX_LEVEL: usize = 14;

/// A total order over finite distances.
#[derive(Clone, Copy, PartialEq)]
struct Dist(f32);

impl Eq for Dist {}

impl PartialOrd for Dist {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Dist {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

// Eight running sums, so the loops vectorise without reordering one
// accumulator's additions.
fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        sum += x * y;
    }
    sum
}

fn l2_squared(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            let d = x[i] - y[i];
            acc[i] += d * d;
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        let d = x - y;
        sum += d * d;
    }
    sum
}

fn l1(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            acc[i] += (x[i] - y[i]).abs();
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        sum += (x - y).abs();
    }
    sum
}

struct Inner {
    /// 0 until the first vector sets it.
    dims: usize,
    /// Node `i`'s vector at `i * dims`; normalised under cosine.
    vectors: Vec<f32>,
    slots: Vec<u64>,
    dead: Vec<bool>,
    by_slot: HashMap<u64, u32>,
    level: Vec<u8>,
    /// The lowest layer: `M0` places a node, `base_len` of them used.
    base: Vec<u32>,
    base_len: Vec<u8>,
    /// Layers `1..=level` of the nodes that have any.
    upper: HashMap<u32, Vec<Vec<u32>>>,
    entry: Option<u32>,
    top: usize,
    rng: u64,
    live: usize,
}

impl Inner {
    fn new() -> Inner {
        Inner {
            dims: 0,
            vectors: Vec::new(),
            slots: Vec::new(),
            dead: Vec::new(),
            by_slot: HashMap::new(),
            level: Vec::new(),
            base: Vec::new(),
            base_len: Vec::new(),
            upper: HashMap::new(),
            entry: None,
            top: 0,
            rng: 0x9E37_79B9_7F4A_7C15,
            live: 0,
        }
    }

    fn vector(&self, node: u32) -> &[f32] {
        let at = node as usize * self.dims;
        &self.vectors[at..at + self.dims]
    }

    fn links(&self, node: u32, layer: usize) -> &[u32] {
        if layer == 0 {
            let at = node as usize * M0;
            &self.base[at..at + self.base_len[node as usize] as usize]
        } else {
            self.upper.get(&node).and_then(|l| l.get(layer - 1)).map_or(&[], Vec::as_slice)
        }
    }

    fn set_links(&mut self, node: u32, layer: usize, links: &[u32]) {
        if layer == 0 {
            let at = node as usize * M0;
            let n = links.len().min(M0);
            self.base[at..at + n].copy_from_slice(&links[..n]);
            self.base_len[node as usize] = n as u8;
        } else if let Some(list) = self.upper.get_mut(&node).and_then(|l| l.get_mut(layer - 1)) {
            list.clear();
            list.extend_from_slice(&links[..links.len().min(M)]);
        }
    }

    fn random_level(&mut self) -> usize {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        let unit = ((self.rng >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0);
        ((-unit.ln() / (M as f64).ln()) as usize).min(MAX_LEVEL)
    }
}

fn distance(metric: AnnMetric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        AnnMetric::L2 => l2_squared(a, b),
        AnnMetric::Cosine => 1.0 - dot(a, b),
        AnnMetric::Ip => -dot(a, b),
        AnnMetric::L1 => l1(a, b),
    }
}

/// The `ef` nearest nodes of `layer` to `q`, reached from `entries`,
/// nearest first.
fn search_layer(inner: &Inner, metric: AnnMetric, q: &[f32], entries: &[(Dist, u32)], ef: usize, layer: usize, seen: &mut [u64]) -> Vec<(Dist, u32)> {
    let mark = |seen: &mut [u64], n: u32| {
        let (w, b) = ((n / 64) as usize, 1u64 << (n % 64));
        let was = seen[w] & b != 0;
        seen[w] |= b;
        was
    };
    // Nearest first to expand; farthest first to drop.
    let mut frontier: BinaryHeap<Reverse<(Dist, u32)>> = BinaryHeap::new();
    let mut best: BinaryHeap<(Dist, u32)> = BinaryHeap::new();
    for &(d, n) in entries {
        if !mark(seen, n) {
            frontier.push(Reverse((d, n)));
            best.push((d, n));
        }
    }
    while best.len() > ef {
        best.pop();
    }
    while let Some(Reverse((d, n))) = frontier.pop() {
        if best.len() >= ef && best.peek().is_some_and(|worst| d > worst.0) {
            break;
        }
        for &next in inner.links(n, layer) {
            if mark(seen, next) {
                continue;
            }
            let dn = Dist(distance(metric, q, inner.vector(next)));
            if best.len() < ef || best.peek().is_some_and(|worst| dn < worst.0) {
                frontier.push(Reverse((dn, next)));
                best.push((dn, next));
                if best.len() > ef {
                    best.pop();
                }
            }
        }
    }
    let mut out = best.into_vec();
    out.sort_unstable();
    out
}

/// The links to keep out of `candidates` (nearest first): one is kept when
/// it is nearer the node than it is to any link already kept, so the links
/// spread over directions instead of crowding one cluster; the places left
/// are filled with the nearest of the rest.
fn select(inner: &Inner, metric: AnnMetric, candidates: &[(Dist, u32)], m: usize) -> Vec<u32> {
    let mut kept: Vec<u32> = Vec::with_capacity(m);
    let mut passed: Vec<u32> = Vec::new();
    for &(d, c) in candidates {
        if kept.len() >= m {
            break;
        }
        let spread = kept.iter().all(|&k| Dist(distance(metric, inner.vector(c), inner.vector(k))) > d);
        if spread { kept.push(c) } else { passed.push(c) }
    }
    for c in passed {
        if kept.len() >= m {
            break;
        }
        kept.push(c);
    }
    kept
}

pub struct Graph {
    metric: AnnMetric,
    inner: RwLock<Inner>,
}

impl Graph {
    pub fn new(metric: AnnMetric) -> Graph {
        Graph { metric, inner: RwLock::new(Inner::new()) }
    }

    pub fn metric(&self) -> AnnMetric {
        self.metric
    }

    /// Nodes that are not tombstones.
    pub fn len(&self) -> usize {
        self.inner.read().live
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&self) {
        *self.inner.write() = Inner::new();
    }

    /// `v` as the graph compares it: itself, or its unit vector under
    /// cosine. `None` for what the metric cannot place (no direction).
    fn prepared(&self, v: &[f32]) -> Option<Vec<f32>> {
        if v.is_empty() || v.iter().any(|x| !x.is_finite()) {
            return None;
        }
        if self.metric != AnnMetric::Cosine {
            return Some(v.to_vec());
        }
        let norm = dot(v, v).sqrt();
        (norm > 0.0 && norm.is_finite()).then(|| v.iter().map(|x| x / norm).collect())
    }

    /// Adds the row at `slot`. `false` when the vector cannot be placed (a
    /// length other than the index's, or no direction under cosine): the
    /// caller keeps such a row a candidate of every search.
    pub fn insert(&self, slot: u64, v: &[f32]) -> bool {
        let Some(q) = self.prepared(v) else { return false };
        let metric = self.metric;
        let mut guard = self.inner.write();
        let inner = &mut *guard;
        if inner.dims == 0 {
            inner.dims = q.len();
        }
        if q.len() != inner.dims || inner.slots.len() >= u32::MAX as usize - 1 {
            return false;
        }
        if inner.by_slot.contains_key(&slot) {
            return true;
        }
        let id = inner.slots.len() as u32;
        let level = inner.random_level();
        inner.vectors.extend_from_slice(&q);
        inner.slots.push(slot);
        inner.dead.push(false);
        inner.level.push(level as u8);
        let grown = inner.base.len() + M0;
        inner.base.resize(grown, 0);
        inner.base_len.push(0);
        if level > 0 {
            inner.upper.insert(id, vec![Vec::new(); level]);
        }
        inner.by_slot.insert(slot, id);
        inner.live += 1;
        let Some(entry) = inner.entry else {
            inner.entry = Some(id);
            inner.top = level;
            return true;
        };
        let top = inner.top;
        let mut seen = vec![0u64; inner.slots.len() / 64 + 1];
        let mut nearest = vec![(Dist(distance(metric, &q, inner.vector(entry))), entry)];
        // Down to the node's own top layer, one step at a time.
        for layer in (level + 1..=top).rev() {
            seen.iter_mut().for_each(|w| *w = 0);
            nearest = search_layer(&inner, metric, &q, &nearest, 1, layer, &mut seen);
        }
        for layer in (0..=level.min(top)).rev() {
            seen.iter_mut().for_each(|w| *w = 0);
            // The node itself is not its own neighbour.
            seen[(id / 64) as usize] |= 1 << (id % 64);
            let found = search_layer(&inner, metric, &q, &nearest, EF_CONSTRUCTION, layer, &mut seen);
            let links = select(&inner, metric, &found, M);
            inner.set_links(id, layer, &links);
            let most = if layer == 0 { M0 } else { M };
            for &n in &links {
                let mut theirs: Vec<u32> = inner.links(n, layer).to_vec();
                if theirs.contains(&id) {
                    continue;
                }
                theirs.push(id);
                if theirs.len() > most {
                    let mut ranked: Vec<(Dist, u32)> =
                        theirs.iter().map(|&t| (Dist(distance(metric, inner.vector(n), inner.vector(t))), t)).collect();
                    ranked.sort_unstable();
                    theirs = select(&inner, metric, &ranked, most);
                }
                inner.set_links(n, layer, &theirs);
            }
            nearest = found;
        }
        if level > top {
            inner.entry = Some(id);
            inner.top = level;
        }
        true
    }

    /// Tombstones the row at `slot`.
    pub fn remove(&self, slot: u64) {
        let mut inner = self.inner.write();
        if let Some(id) = inner.by_slot.remove(&slot)
            && !std::mem::replace(&mut inner.dead[id as usize], true)
        {
            inner.live -= 1;
        }
    }

    /// The slots of about the `ef` nearest rows to `query`, nearest first.
    /// `None` when the query is not of the index's length or cannot be
    /// placed: the caller answers without the index, and the distance
    /// function reports what is wrong with it.
    pub fn search(&self, query: &[f32], ef: usize) -> Option<Vec<u64>> {
        let q = self.prepared(query)?;
        let inner = self.inner.read();
        let Some(entry) = inner.entry else { return Some(Vec::new()) };
        if q.len() != inner.dims {
            return None;
        }
        // Tombstones take places in the search: ask for that many more.
        let nodes = inner.slots.len();
        let ef = ef.max(1).saturating_mul(nodes).div_ceil(inner.live.max(1));
        let ef = ef.clamp(1, nodes);
        let mut seen = vec![0u64; nodes / 64 + 1];
        let mut nearest = vec![(Dist(distance(self.metric, &q, inner.vector(entry))), entry)];
        for layer in (1..=inner.top).rev() {
            seen.iter_mut().for_each(|w| *w = 0);
            nearest = search_layer(&inner, self.metric, &q, &nearest, 1, layer, &mut seen);
        }
        seen.iter_mut().for_each(|w| *w = 0);
        let found = search_layer(&inner, self.metric, &q, &nearest, ef, 0, &mut seen);
        Some(found.into_iter().filter(|(_, n)| !inner.dead[*n as usize]).map(|(_, n)| inner.slots[n as usize]).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);

    impl Rng {
        fn unit(&mut self) -> f32 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            ((self.0 >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
        }
        fn vector(&mut self, d: usize) -> Vec<f32> {
            (0..d).map(|_| self.unit()).collect()
        }
    }

    fn exact(metric: AnnMetric, data: &[Vec<f32>], q: &[f32], k: usize) -> Vec<u64> {
        let score = |v: &[f32]| match metric {
            AnnMetric::Cosine => 1.0 - dot(v, q) / (dot(v, v).sqrt() * dot(q, q).sqrt()),
            other => distance(other, v, q),
        };
        let mut ranked: Vec<(Dist, u64)> = data.iter().enumerate().map(|(i, v)| (Dist(score(v)), i as u64)).collect();
        ranked.sort_unstable();
        ranked.into_iter().take(k).map(|(_, i)| i).collect()
    }

    /// Unclustered vectors, the hard case: the graph still finds nearly all
    /// of the true neighbours, under every metric.
    #[test]
    fn the_graph_finds_the_nearest_on_unclustered_vectors() {
        for metric in [AnnMetric::L2, AnnMetric::Cosine, AnnMetric::Ip, AnnMetric::L1] {
            let mut rng = Rng(0xDEAD_BEEF_1234_5678);
            let data: Vec<Vec<f32>> = (0..4000).map(|_| rng.vector(24)).collect();
            let graph = Graph::new(metric);
            for (i, v) in data.iter().enumerate() {
                assert!(graph.insert(i as u64, v));
            }
            assert_eq!(graph.len(), data.len());
            let (mut hits, mut asked) = (0usize, 0usize);
            for _ in 0..40 {
                let q = rng.vector(24);
                let truth = exact(metric, &data, &q, 10);
                let got = graph.search(&q, 100).unwrap();
                assert!(got.len() >= 10, "{metric:?}: {} candidates", got.len());
                hits += truth.iter().filter(|t| got.contains(t)).count();
                asked += truth.len();
            }
            let recall = hits as f64 / asked as f64;
            assert!(recall >= 0.95, "{metric:?}: recall {recall}");
        }
    }

    /// A measurement, not a check: `GRAPH_N`, `GRAPH_D` set the size.
    #[test]
    #[ignore]
    fn graph_build_and_search_cost() {
        let env = |k: &str, d: usize| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        let (n, d) = (env("GRAPH_N", 100_000), env("GRAPH_D", 128));
        let mut rng = Rng(7);
        let data: Vec<Vec<f32>> = (0..n).map(|_| rng.vector(d)).collect();
        let graph = Graph::new(AnnMetric::L2);
        let at = std::time::Instant::now();
        for (i, v) in data.iter().enumerate() {
            graph.insert(i as u64, v);
        }
        println!("built {n} x {d} in {:.1?}", at.elapsed());
        let probes: Vec<Vec<f32>> = (0..50).map(|_| rng.vector(d)).collect();
        let truth: Vec<Vec<u64>> = probes.iter().map(|q| exact(AnnMetric::L2, &data, q, 10)).collect();
        for ef in [64, 128, 256, 512, 1024, 2048] {
            let at = std::time::Instant::now();
            let mut hits = 0;
            for (q, t) in probes.iter().zip(&truth) {
                let got = graph.search(q, ef).unwrap();
                hits += t.iter().filter(|x| got.contains(x)).count();
            }
            println!("ef {ef}: recall@10 {:.3}, {:.3} ms/search", hits as f64 / 500.0, at.elapsed().as_secs_f64() * 1000.0 / 50.0);
        }
    }

    #[test]
    fn removed_rows_leave_the_answers_and_odd_vectors_are_declined() {
        let graph = Graph::new(AnnMetric::L2);
        let mut rng = Rng(42);
        let data: Vec<Vec<f32>> = (0..500).map(|_| rng.vector(8)).collect();
        for (i, v) in data.iter().enumerate() {
            assert!(graph.insert(i as u64, v));
        }
        let q = data[7].clone();
        assert_eq!(graph.search(&q, 10).unwrap()[0], 7);
        graph.remove(7);
        graph.remove(7);
        assert_eq!(graph.len(), 499);
        let after = graph.search(&q, 10).unwrap();
        assert!(!after.contains(&7) && after.len() >= 10, "{after:?}");
        // Another length is not placed, and not searched for.
        assert!(!graph.insert(1000, &[1.0, 2.0]));
        assert!(graph.search(&[1.0, 2.0], 10).is_none());
        assert!(!graph.insert(1001, &[f32::NAN; 8]));
        // No direction under cosine.
        let cosine = Graph::new(AnnMetric::Cosine);
        assert!(!cosine.insert(1, &[0.0; 4]));
        assert!(cosine.insert(2, &[0.0, 3.0, 0.0, 0.0]));
        assert_eq!(cosine.search(&[0.0, 9.0, 0.0, 0.0], 5).unwrap(), [2]);
        graph.clear();
        assert!(graph.is_empty() && graph.search(&q, 10).unwrap().is_empty());
    }
}
