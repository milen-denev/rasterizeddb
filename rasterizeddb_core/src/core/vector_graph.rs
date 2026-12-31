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
        // `halfvec_*_ops` and `sparsevec_*_ops` are the same distances over
        // those types (an index over a `sparsevec` is then refused by type).
        Some(match name.to_ascii_lowercase().as_str() {
            "vector_l2_ops" | "halfvec_l2_ops" | "sparsevec_l2_ops" => AnnMetric::L2,
            "vector_cosine_ops" | "halfvec_cosine_ops" | "sparsevec_cosine_ops" => AnnMetric::Cosine,
            "vector_ip_ops" | "halfvec_ip_ops" | "sparsevec_ip_ops" => AnnMetric::Ip,
            "vector_l1_ops" | "halfvec_l1_ops" | "sparsevec_l1_ops" => AnnMetric::L1,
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
//
// The dot product keeps thirty-two: four registers of eight, each its own
// chain of additions. With one register, every addition waited for the one
// before it, and a walk over a graph of 384-wide vectors spent a third of a
// search there.
fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 32];
    let (ca, cb) = (a.chunks_exact(32), b.chunks_exact(32));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..32 {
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

/// Every node's vector, in node order: as `f32`s, or quantised to one
/// signed byte an element with a scale for each node (a quarter of the
/// memory). A walk compares the query, kept whole, with the bytes; the
/// rows a search proposes are ordered by their exact distances after it,
/// so quantising moves which rows are proposed, never what is answered.
struct Store {
    quantized: bool,
    floats: Vec<f32>,
    codes: Vec<i8>,
    scales: Vec<f32>,
}

thread_local! {
    /// A node's vector decoded, to compare it with another's.
    static SCRATCH: std::cell::RefCell<Vec<f32>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl Store {
    fn new(quantized: bool) -> Store {
        Store { quantized, floats: Vec::new(), codes: Vec::new(), scales: Vec::new() }
    }

    /// `n` nodes of zeros, for a restored graph whose rows come later.
    fn zeros(&mut self, n: usize, dims: usize) -> Option<()> {
        if self.quantized {
            self.codes = vec![0i8; n.checked_mul(dims)?];
            self.scales = vec![0f32; n];
        } else {
            self.floats = vec![0f32; n.checked_mul(dims)?];
        }
        Some(())
    }

    fn quantize(v: &[f32], out: &mut [i8]) -> f32 {
        let most = v.iter().fold(0f32, |m, x| m.max(x.abs()));
        if most == 0.0 {
            out.iter_mut().for_each(|c| *c = 0);
            return 0.0;
        }
        let scale = most / 127.0;
        for (c, x) in out.iter_mut().zip(v) {
            *c = (x / scale).round().clamp(-127.0, 127.0) as i8;
        }
        scale
    }

    fn push(&mut self, v: &[f32]) {
        if self.quantized {
            let at = self.codes.len();
            self.codes.resize(at + v.len(), 0);
            let scale = Store::quantize(v, &mut self.codes[at..]);
            self.scales.push(scale);
        } else {
            self.floats.extend_from_slice(v);
        }
    }

    fn set(&mut self, node: usize, dims: usize, v: &[f32]) {
        if self.quantized {
            self.scales[node] = Store::quantize(v, &mut self.codes[node * dims..(node + 1) * dims]);
        } else {
            self.floats[node * dims..(node + 1) * dims].copy_from_slice(v);
        }
    }

    /// Node `node`'s vector written over `out`: exact, or as quantised.
    fn decode_into(&self, node: usize, dims: usize, out: &mut Vec<f32>) {
        out.clear();
        if self.quantized {
            let scale = self.scales[node];
            out.extend(self.codes[node * dims..(node + 1) * dims].iter().map(|c| *c as f32 * scale));
        } else {
            out.extend_from_slice(&self.floats[node * dims..(node + 1) * dims]);
        }
    }

    /// The distance from `q` to node `node`.
    fn distance(&self, metric: AnnMetric, q: &[f32], node: usize, dims: usize) -> f32 {
        if !self.quantized {
            return distance(metric, q, &self.floats[node * dims..(node + 1) * dims]);
        }
        let (codes, scale) = (&self.codes[node * dims..(node + 1) * dims], self.scales[node]);
        match metric {
            AnnMetric::L2 => fold_q(q, codes, |x, c| {
                let d = x - c * scale;
                d * d
            }),
            AnnMetric::L1 => fold_q(q, codes, |x, c| (x - c * scale).abs()),
            AnnMetric::Cosine => 1.0 - scale * fold_q(q, codes, |x, c| x * c),
            AnnMetric::Ip => -scale * fold_q(q, codes, |x, c| x * c),
        }
    }

    /// The distance between nodes `a` and `b`.
    fn between(&self, metric: AnnMetric, a: usize, b: usize, dims: usize) -> f32 {
        if !self.quantized {
            return distance(metric, &self.floats[a * dims..(a + 1) * dims], &self.floats[b * dims..(b + 1) * dims]);
        }
        SCRATCH.with(|scratch| {
            let mut scratch = scratch.borrow_mut();
            self.decode_into(a, dims, &mut scratch);
            self.distance(metric, &scratch, b, dims)
        })
    }
}

/// `f` summed over a query and a node's codes, thirty-two sums at a time.
#[inline]
fn fold_q(q: &[f32], codes: &[i8], f: impl Fn(f32, f32) -> f32) -> f32 {
    let mut acc = [0f32; 32];
    let (cq, cc) = (q.chunks_exact(32), codes.chunks_exact(32));
    let (rq, rc) = (cq.remainder(), cc.remainder());
    for (x, c) in cq.zip(cc) {
        for i in 0..32 {
            acc[i] += f(x[i], c[i] as f32);
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, c) in rq.iter().zip(rc) {
        sum += f(*x, *c as f32);
    }
    sum
}

struct Inner {
    /// 0 until the first vector sets it.
    dims: usize,
    /// Node `i`'s vector; normalised under cosine.
    vectors: Store,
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
    /// A node a saved graph named whose row has not been read yet, or
    /// never was: it has no vector, so no walk steps on it.
    absent: Vec<bool>,
    absent_n: usize,
    /// Each node's vector, hashed: what a saved node is confirmed by.
    hashes: Vec<u64>,
    /// Where a walk starts while the entry itself is still absent.
    alt_entry: Option<u32>,
    /// A restored graph whose rows are still being read. A row it does not
    /// know waits in `deferred` until they all have been: linked now, it
    /// would be tied to the few nodes confirmed so far.
    seeding: bool,
    deferred: HashMap<u64, Vec<f32>>,
}

impl Inner {
    /// An empty graph, quantised as `--vector-index-quantize` says.
    fn new() -> Inner {
        Inner::with(crate::core::vector::graph_quantize())
    }

    fn with(quantized: bool) -> Inner {
        Inner {
            dims: 0,
            vectors: Store::new(quantized),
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
            absent: Vec::new(),
            absent_n: 0,
            hashes: Vec::new(),
            alt_entry: None,
            seeding: false,
            deferred: HashMap::new(),
        }
    }

    /// Where a walk starts, and that node's top layer: the entry, or while
    /// a restored graph still waits for its entry's row, a node that is
    /// there.
    fn start(&self) -> Option<(u32, usize)> {
        match self.entry {
            Some(e) if !self.absent[e as usize] => Some((e, self.top)),
            None => None,
            Some(_) => match self.alt_entry {
                Some(a) if !self.absent[a as usize] => Some((a, self.level[a as usize] as usize)),
                _ => self.highest_present().map(|n| (n, self.level[n as usize] as usize)),
            },
        }
    }

    fn highest_present(&self) -> Option<u32> {
        (0..self.slots.len() as u32).filter(|&n| !self.absent[n as usize]).max_by_key(|&n| self.level[n as usize])
    }

    /// The distance from `q` to `node`.
    fn distance_to(&self, metric: AnnMetric, q: &[f32], node: u32) -> f32 {
        self.vectors.distance(metric, q, node as usize, self.dims)
    }

    /// The distance between nodes `a` and `b`.
    fn between(&self, metric: AnnMetric, a: u32, b: u32) -> f32 {
        self.vectors.between(metric, a as usize, b as usize, self.dims)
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
            if mark(seen, next) || inner.absent[next as usize] {
                continue;
            }
            let dn = Dist(inner.distance_to(metric, q, next));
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
        let spread = kept.iter().all(|&k| Dist(inner.between(metric, c, k)) > d);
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
    /// Nodes added or removed since the graph was last saved or restored.
    unsaved: std::sync::atomic::AtomicU64,
}

/// A vector's hash: what a saved node's row is recognised by.
fn hash_of(v: &[f32]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for x in v {
        h = (h ^ u64::from(x.to_bits())).wrapping_mul(0x0000_0100_0000_01b3);
        h ^= h >> 29;
    }
    h
}

const SAVED_MAGIC: &[u8; 8] = b"RDBHNSW1";
/// The saved graph's version: the digit its magic ends with. A graph saved
/// under another one is built again (`index_store::versions`).
pub(crate) const SAVED_VERSION: u32 = (SAVED_MAGIC[7] - b'0') as u32;

impl Graph {
    pub fn new(metric: AnnMetric) -> Graph {
        Graph { metric, inner: RwLock::new(Inner::new()), unsaved: std::sync::atomic::AtomicU64::new(0) }
    }

    /// [`Self::new`], quantised or not whatever the knob says: a
    /// `search_text` column's own index is always quantised
    /// (`search::is_vector_index`).
    pub fn with_quantized(metric: AnnMetric, quantized: bool) -> Graph {
        Graph { metric, inner: RwLock::new(Inner::with(quantized)), unsaved: std::sync::atomic::AtomicU64::new(0) }
    }

    /// Nodes added or removed since the last [`Self::saved`] or
    /// [`Self::restore`].
    pub fn unsaved(&self) -> u64 {
        self.unsaved.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The graph's shape, without its vectors: every node's slot, the hash
    /// of its vector, and its links. What [`Self::restore`] reads.
    ///
    /// ```text
    /// "RDBHNSW1"  metric u8  dims u32  n u32  entry u32 (or u32::MAX)  rng u64
    /// n nodes:    slot u64  hash u64  level u8
    ///             per layer 0..=level:  count u8  node ids u32 * count
    /// crc32 u32   of everything before it
    /// ```
    /// Little-endian. Tombstones and absent nodes are left out, and the
    /// links to them.
    pub fn saved(&self) -> Vec<u8> {
        let inner = self.inner.read();
        self.unsaved.store(0, std::sync::atomic::Ordering::Relaxed);
        let n = inner.slots.len();
        let mut renumbered = vec![u32::MAX; n];
        let mut kept = 0u32;
        for id in 0..n {
            if !inner.absent[id] && !inner.dead[id] {
                renumbered[id] = kept;
                kept += 1;
            }
        }
        let mut out = Vec::with_capacity(32 + kept as usize * 160);
        out.extend_from_slice(SAVED_MAGIC);
        out.push(self.metric as u8);
        out.extend_from_slice(&(inner.dims as u32).to_le_bytes());
        out.extend_from_slice(&kept.to_le_bytes());
        // The entry, or when it is a tombstone the highest node kept.
        let entry = inner
            .entry
            .map(|e| renumbered[e as usize])
            .filter(|e| *e != u32::MAX)
            .or_else(|| (0..n).filter(|&id| renumbered[id] != u32::MAX).max_by_key(|&id| inner.level[id]).map(|id| renumbered[id]))
            .unwrap_or(u32::MAX);
        out.extend_from_slice(&entry.to_le_bytes());
        out.extend_from_slice(&inner.rng.to_le_bytes());
        for id in 0..n {
            if renumbered[id] == u32::MAX {
                continue;
            }
            out.extend_from_slice(&inner.slots[id].to_le_bytes());
            out.extend_from_slice(&inner.hashes[id].to_le_bytes());
            let level = inner.level[id];
            out.push(level);
            for layer in 0..=level as usize {
                let links = inner.links(id as u32, layer);
                let at = out.len();
                out.push(0);
                let mut count = 0u8;
                for &l in links {
                    let to = renumbered[l as usize];
                    if to != u32::MAX {
                        out.extend_from_slice(&to.to_le_bytes());
                        count += 1;
                    }
                }
                out[at] = count;
            }
        }
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// A graph from what [`Self::saved`] wrote, every node of it absent
    /// until [`Self::insert`] is given its row's vector and the hash
    /// agrees. `None` for bytes that are not a whole saved graph of this
    /// metric.
    pub fn restore(metric: AnnMetric, bytes: &[u8]) -> Option<Graph> {
        Self::restore_quantized(metric, bytes, crate::core::vector::graph_quantize())
    }

    /// Whether the graph keeps its vectors as one byte an element.
    pub fn quantized(&self) -> bool {
        self.inner.read().vectors.quantized
    }

    /// [`Self::restore`], quantised or not whatever the knob says, as
    /// [`Self::with_quantized`] is. A `search_text` column's graph came
    /// back from its file as the knob said, four bytes an element, and was
    /// walked that way until it was next built.
    pub fn restore_quantized(metric: AnnMetric, bytes: &[u8], quantized: bool) -> Option<Graph> {
        let (body, crc) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
        if crc32fast::hash(body) != u32::from_le_bytes(crc.try_into().ok()?) {
            return None;
        }
        let mut at = 0usize;
        let mut take = |len: usize| -> Option<&[u8]> {
            let part = body.get(at..at.checked_add(len)?)?;
            at += len;
            Some(part)
        };
        if take(8)? != SAVED_MAGIC || take(1)?[0] != metric as u8 {
            return None;
        }
        let dims = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
        let n = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
        let entry = u32::from_le_bytes(take(4)?.try_into().ok()?);
        let rng = u64::from_le_bytes(take(8)?.try_into().ok()?);
        // Each node is at least 18 bytes: no count the bytes cannot hold.
        if n == 0 || dims == 0 || dims > 16_000 || n > body.len() / 18 || entry as usize >= n {
            return None;
        }
        let mut inner = Inner::with(quantized);
        inner.dims = dims;
        inner.rng = rng;
        inner.vectors.zeros(n, dims)?;
        inner.base = vec![0u32; n.checked_mul(M0)?];
        inner.base_len = vec![0u8; n];
        inner.dead = vec![false; n];
        inner.absent = vec![true; n];
        inner.absent_n = n;
        for id in 0..n as u32 {
            let slot = u64::from_le_bytes(take(8)?.try_into().ok()?);
            let hash = u64::from_le_bytes(take(8)?.try_into().ok()?);
            let level = take(1)?[0];
            if level as usize > MAX_LEVEL || inner.by_slot.insert(slot, id).is_some() {
                return None;
            }
            inner.slots.push(slot);
            inner.hashes.push(hash);
            inner.level.push(level);
            let mut upper = Vec::with_capacity(level as usize);
            for layer in 0..=level as usize {
                let count = take(1)?[0] as usize;
                if count > if layer == 0 { M0 } else { M } {
                    return None;
                }
                let mut links = Vec::with_capacity(count);
                for raw in take(count * 4)?.chunks_exact(4) {
                    let to = u32::from_le_bytes(raw.try_into().ok()?);
                    if to as usize >= n || to == id {
                        return None;
                    }
                    links.push(to);
                }
                if layer == 0 {
                    let base = id as usize * M0;
                    inner.base[base..base + count].copy_from_slice(&links);
                    inner.base_len[id as usize] = count as u8;
                } else {
                    upper.push(links);
                }
            }
            if level > 0 {
                inner.upper.insert(id, upper);
            }
        }
        if at != body.len() {
            return None;
        }
        inner.entry = Some(entry);
        inner.top = inner.level[entry as usize] as usize;
        inner.seeding = true;
        Some(Graph { metric, inner: RwLock::new(inner), unsaved: std::sync::atomic::AtomicU64::new(0) })
    }

    /// The end of the build that read every row: a restored node no row
    /// confirmed is a row that is gone, and is dropped. Returns whether the
    /// graph differs from what it was restored from (or was not restored).
    ///
    /// With a fifth of a restored graph gone its links are too thin to
    /// trust, and it is built again from the vectors it has.
    pub fn build_finished(&self) -> bool {
        let mut guard = self.inner.write();
        let inner = &mut *guard;
        let nodes = inner.slots.len();
        let mut lost = 0usize;
        for id in 0..nodes {
            if inner.absent[id] && !inner.dead[id] {
                inner.dead[id] = true;
                if inner.by_slot.get(&inner.slots[id]) == Some(&(id as u32)) {
                    inner.by_slot.remove(&inner.slots[id]);
                }
                lost += 1;
            }
        }
        if inner.entry.is_some_and(|e| inner.absent[e as usize]) {
            inner.entry = inner.highest_present();
            inner.top = inner.entry.map_or(0, |e| inner.level[e as usize] as usize);
        }
        inner.alt_entry = None;
        inner.seeding = false;
        let mut rows: Vec<(u64, Vec<f32>)> = Vec::new();
        if lost > 0 && lost * 5 > nodes {
            let dims = inner.dims;
            rows.extend(
                (0..nodes)
                    .filter(|&id| !inner.absent[id] && !inner.dead[id])
                    .map(|id| {
                        let mut v = Vec::with_capacity(dims);
                        inner.vectors.decode_into(id, dims, &mut v);
                        (inner.slots[id], v)
                    }),
            );
            let deferred = std::mem::take(&mut inner.deferred);
            *inner = Inner::with(inner.vectors.quantized);
            rows.extend(deferred);
        } else {
            rows.extend(std::mem::take(&mut inner.deferred));
        }
        drop(guard);
        // The rows the file did not know, now that every node it did know
        // is in place to link them to.
        for (slot, v) in rows {
            self.insert(slot, &v);
        }
        lost > 0 || self.unsaved() > 0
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
        let mut inner = self.inner.write();
        *inner = Inner::with(inner.vectors.quantized);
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
        if let Some(&known) = inner.by_slot.get(&slot) {
            let at = known as usize;
            if !inner.absent[at] {
                return true;
            }
            // A restored node, and its row: the same vector confirms it,
            // links and all.
            if inner.hashes[at] == hash_of(&q) {
                let dims = inner.dims;
                inner.vectors.set(at, dims, &q);
                inner.absent[at] = false;
                inner.absent_n -= 1;
                inner.live += 1;
                if inner.alt_entry.is_none_or(|a| inner.level[a as usize] < inner.level[at]) {
                    inner.alt_entry = Some(known);
                }
                return true;
            }
            // Another vector at that slot: the saved node is not this row.
            inner.dead[at] = true;
            inner.by_slot.remove(&slot);
        }
        self.unsaved.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if inner.seeding {
            inner.deferred.insert(slot, q);
            return true;
        }
        let id = inner.slots.len() as u32;
        let level = inner.random_level();
        inner.vectors.push(&q);
        inner.slots.push(slot);
        inner.dead.push(false);
        inner.absent.push(false);
        inner.hashes.push(hash_of(&q));
        inner.level.push(level as u8);
        let grown = inner.base.len() + M0;
        inner.base.resize(grown, 0);
        inner.base_len.push(0);
        if level > 0 {
            inner.upper.insert(id, vec![Vec::new(); level]);
        }
        inner.by_slot.insert(slot, id);
        inner.live += 1;
        let Some((entry, top)) = inner.start() else {
            // The first node there is. A restored graph still waiting for
            // every row keeps its own entry until the build ends.
            if inner.entry.is_none() {
                inner.entry = Some(id);
                inner.top = level;
            } else {
                inner.alt_entry = Some(id);
            }
            return true;
        };
        let mut seen = vec![0u64; inner.slots.len() / 64 + 1];
        let mut nearest = vec![(Dist(inner.distance_to(metric, &q, entry)), entry)];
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
                    // A link to a node not there yet is the first to go.
                    theirs.retain(|&t| !inner.absent[t as usize]);
                    let mut ranked: Vec<(Dist, u32)> =
                        theirs.iter().map(|&t| (Dist(inner.between(metric, n, t)), t)).collect();
                    ranked.sort_unstable();
                    theirs = select(&inner, metric, &ranked, most);
                }
                inner.set_links(n, layer, &theirs);
            }
            nearest = found;
        }
        if level > inner.top {
            inner.entry = Some(id);
            inner.top = level;
        }
        true
    }

    /// Tombstones the row at `slot`.
    pub fn remove(&self, slot: u64) {
        let mut inner = self.inner.write();
        inner.deferred.remove(&slot);
        if let Some(id) = inner.by_slot.remove(&slot)
            && !std::mem::replace(&mut inner.dead[id as usize], true)
            && !inner.absent[id as usize]
        {
            inner.live -= 1;
            self.unsaved.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The slots of about the `ef` nearest rows to `query`, nearest first.
    /// `None` when the query is not of the index's length or cannot be
    /// placed: the caller answers without the index, and the distance
    /// function reports what is wrong with it.
    pub fn search(&self, query: &[f32], ef: usize) -> Option<Vec<u64>> {
        let q = self.prepared(query)?;
        let inner = self.inner.read();
        let Some((entry, top)) = inner.start() else { return Some(Vec::new()) };
        if q.len() != inner.dims {
            return None;
        }
        // Tombstones take places in the search: ask for that many more.
        let nodes = inner.slots.len();
        let walked = nodes - inner.absent_n;
        let ef = ef.max(1).saturating_mul(walked).div_ceil(inner.live.max(1));
        let ef = ef.clamp(1, walked.max(1));
        let mut seen = vec![0u64; nodes / 64 + 1];
        let mut nearest = vec![(Dist(inner.distance_to(self.metric, &q, entry)), entry)];
        for layer in (1..=top).rev() {
            seen.iter_mut().for_each(|w| *w = 0);
            nearest = search_layer(&inner, self.metric, &q, &nearest, 1, layer, &mut seen);
        }
        seen.iter_mut().for_each(|w| *w = 0);
        let mut found = search_layer(&inner, self.metric, &q, &nearest, ef, 0, &mut seen);
        if found.len() < ef {
            // The walk ended with nodes left that no link leads to: a node
            // keeps so many links, and rows all about as near to a few of
            // them push each other out. Every vector is compared then.
            found = (0..nodes as u32)
                .filter(|&n| !inner.absent[n as usize])
                .map(|n| (Dist(inner.distance_to(self.metric, &q, n)), n))
                .collect();
            found.sort_unstable();
            found.truncate(ef);
        }
        Some(found.into_iter().filter(|(_, n)| !inner.dead[*n as usize]).map(|(_, n)| inner.slots[n as usize]).collect())
    }

    /// The slots of every row whose vector is more like `query` than
    /// `least` (their cosine), in no order: each vector the graph holds is
    /// compared, none found by the walk. A row the graph has not placed yet
    /// is among them, whatever its vector. `None` for a graph that does not
    /// measure by cosine, a query it cannot place, or more than `cap`.
    pub fn alike(&self, query: &[f32], least: f32, cap: usize) -> Option<Vec<u64>> {
        if self.metric != AnnMetric::Cosine {
            return None;
        }
        let q = self.prepared(query)?;
        let inner = self.inner.read();
        let mut out: Vec<u64> = inner.deferred.keys().copied().collect();
        if !inner.slots.is_empty() && q.len() != inner.dims {
            return None;
        }
        for (id, &slot) in inner.slots.iter().enumerate() {
            if inner.dead[id] {
                continue;
            }
            // Restored, its vector not read back yet.
            if inner.absent[id] || 1.0 - inner.distance_to(self.metric, &q, id as u32) > least {
                out.push(slot);
                if out.len() > cap {
                    return None;
                }
            }
        }
        Some(out)
    }

    /// How alike `query` and the row at each of `slots` are (the cosine of
    /// their vectors, as the graph holds them); `None` for a slot the graph
    /// does not hold. `None` altogether for a graph that does not measure
    /// by cosine or a query it cannot place.
    pub fn similarities(&self, query: &[f32], slots: &[u64]) -> Option<Vec<Option<f32>>> {
        if self.metric != AnnMetric::Cosine {
            return None;
        }
        let q = self.prepared(query)?;
        let inner = self.inner.read();
        if q.len() != inner.dims {
            return None;
        }
        Some(
            slots
                .iter()
                .map(|slot| {
                    let node = *inner.by_slot.get(slot)?;
                    (!inner.dead[node as usize]).then(|| 1.0 - inner.distance_to(self.metric, &q, node))
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quantised_graph_is_restored_quantised() {
        let graph = Graph::with_quantized(AnnMetric::Cosine, true);
        for i in 0..50u64 {
            let v: Vec<f32> = (0..48).map(|d| ((i * 31 + d * 7) % 13) as f32 - 6.0).collect();
            assert!(graph.insert(i, &v));
        }
        let bytes = graph.saved();
        let back = Graph::restore_quantized(AnnMetric::Cosine, &bytes, graph.quantized()).unwrap();
        assert!(back.quantized());
        assert!(!Graph::restore_quantized(AnnMetric::Cosine, &bytes, false).unwrap().quantized());
    }

    /// What comparing every vector costs, for the number: run by hand,
    /// `--ignored --nocapture`, in a release build.
    #[test]
    #[ignore]
    fn the_cost_of_comparing_every_vector() {
        const ROWS: usize = 20_000;
        let mut rng = Rng(5);
        let graph = Graph::with_quantized(AnnMetric::Cosine, true);
        for i in 0..ROWS {
            assert!(graph.insert(i as u64, &rng.vector(384)));
        }
        let q = rng.vector(384);
        let started = std::time::Instant::now();
        for _ in 0..50 {
            assert!(graph.alike(&q, 0.73, usize::MAX).unwrap().is_empty());
        }
        let every = started.elapsed().as_secs_f64() / 50.0;
        let started = std::time::Instant::now();
        for _ in 0..50 {
            graph.search(&q, 160).unwrap();
        }
        let walk = started.elapsed().as_secs_f64() / 50.0;
        eprintln!("{ROWS} vectors: every one {:.3} ms ({:.1} ms per million), the walk {:.3} ms", every * 1e3, every * 1e3 * 1e6 / ROWS as f64, walk * 1e3);
    }

    /// Rows about as near to each other as any two are, all near one
    /// direction: links that lead to most of them are dropped for nearer
    /// ones, and a search has as many as it asks for all the same.
    #[test]
    fn rows_no_link_leads_to_are_found() {
        const DIMS: usize = 384;
        let vector = |near: f32, other: usize| {
            let mut v = vec![0f32; DIMS];
            v[0] = near;
            v[1 + other % (DIMS - 1)] = (1.0 - near * near).sqrt();
            v
        };
        let query = vector(1.0, 0);
        for quantized in [false, true] {
            let graph = Graph::with_quantized(AnnMetric::Cosine, quantized);
            for i in 0..600usize {
                assert!(graph.insert(i as u64, &vector(0.94 - 0.04 * i as f32 / 600.0, i)));
            }
            for (i, near) in [(9001usize, 0.88f32), (9002, 0.82), (9003, 0.6), (9004, 0.3), (9005, 0.1)] {
                assert!(graph.insert(i as u64, &vector(near, i)));
            }
            for ef in [100, 400, 605] {
                let found = graph.search(&query, ef).unwrap();
                assert_eq!(found.len(), ef, "quantized: {quantized}");
                if !quantized {
                    assert_eq!(found[..100], (0..100).collect::<Vec<u64>>()[..], "{ef}");
                }
            }
            graph.remove(0);
            assert!(!graph.search(&query, 605).unwrap().contains(&0));
        }
    }

    /// Every row more alike than asked is found, whatever the walk would
    /// have found, and no deleted one; past the bound there is no answer.
    #[test]
    fn every_alike_row_is_found() {
        for quantized in [false, true] {
            let mut rng = Rng(77);
            let data: Vec<Vec<f32>> = (0..500).map(|_| rng.vector(48)).collect();
            let graph = Graph::with_quantized(AnnMetric::Cosine, quantized);
            for (i, v) in data.iter().enumerate() {
                assert!(graph.insert(i as u64, v));
            }
            graph.remove(3);
            let q = data[3].clone();
            let cosine = |v: &[f32]| dot(v, &q) / (dot(v, v).sqrt() * dot(&q, &q).sqrt());
            let wanted: Vec<u64> = (0..500u64).filter(|i| *i != 3 && cosine(&data[*i as usize]) > 0.1).collect();
            let sorted = |least: f32| {
                let mut found = graph.alike(&q, least, usize::MAX).unwrap();
                found.sort_unstable();
                found
            };
            let (tight, loose) = (sorted(0.11), sorted(0.09));
            assert!(!wanted.is_empty() && wanted.len() < 499);
            assert!(tight.iter().all(|s| wanted.contains(s)) && wanted.iter().all(|s| loose.contains(s)));
            assert_eq!(graph.alike(&q, 0.09, loose.len() - 1), None);
            assert!(graph.alike(&q[..40], 0.1, usize::MAX).is_none());
        }
        assert!(Graph::new(AnnMetric::L2).alike(&[1.0], 0.1, 10).is_none());
    }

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

    /// Quantised to a byte an element, the graph still proposes nearly
    /// every true neighbour among its candidates (which the engine then
    /// orders exactly), under every metric, and keeps a quarter of the bytes.
    #[test]
    fn a_quantised_graph_still_proposes_the_nearest() {
        for metric in [AnnMetric::L2, AnnMetric::Cosine, AnnMetric::Ip, AnnMetric::L1] {
            let mut rng = Rng(0xDEAD_BEEF_1234_5678);
            let data: Vec<Vec<f32>> = (0..4000).map(|_| rng.vector(64)).collect();
            let graph = Graph::with_quantized(metric, true);
            for (i, v) in data.iter().enumerate() {
                assert!(graph.insert(i as u64, v));
            }
            {
                let inner = graph.inner.read();
                assert!(inner.vectors.floats.is_empty() && inner.vectors.codes.len() == 4000 * 64);
            }
            let (mut hits, mut asked) = (0usize, 0usize);
            for _ in 0..40 {
                let q = rng.vector(64);
                let truth = exact(metric, &data, &q, 10);
                let got = graph.search(&q, 100).unwrap();
                hits += truth.iter().filter(|t| got.contains(t)).count();
                asked += truth.len();
            }
            let recall = hits as f64 / asked as f64;
            assert!(recall >= 0.93, "{metric:?}: recall {recall}");
            // Saved and restored, it stays quantised and confirms its rows.
            let bytes = graph.saved();
            let back = Graph::restore(metric, &bytes).unwrap();
            {
                let mut inner = back.inner.write();
                inner.vectors.quantized = true;
                inner.vectors.floats.clear();
                inner.vectors.zeros(4000, 64).unwrap();
            }
            for (i, v) in data.iter().enumerate() {
                assert!(back.insert(i as u64, v));
            }
            assert!(!back.build_finished() || back.unsaved() == 0, "every row confirmed its node");
            assert_eq!(back.len(), 4000);
        }
    }

    #[test]
    fn quantised_distances_are_close_to_the_exact_ones() {
        let mut rng = Rng(7);
        for metric in [AnnMetric::L2, AnnMetric::Cosine, AnnMetric::Ip, AnnMetric::L1] {
            let mut store = Store::new(true);
            let v = rng.vector(100);
            store.push(&v);
            store.push(&[0.0; 100]);
            let q = rng.vector(100);
            let (exact, quantised) = (distance(metric, &q, &v), store.distance(metric, &q, 0, 100));
            assert!((exact - quantised).abs() <= 0.02 * exact.abs().max(1.0), "{metric:?}: {exact} vs {quantised}");
            // A zero vector has a zero scale and zero codes.
            assert_eq!(store.scales[1], 0.0);
            assert!(store.between(metric, 0, 1, 100).is_finite());
        }
    }

    /// A graph saved and restored answers as it did once its rows are read
    /// again; rows that changed or went are not in it, and new ones are.
    #[test]
    fn a_saved_graph_is_confirmed_row_by_row() {
        for metric in [AnnMetric::L2, AnnMetric::Cosine] {
            let mut rng = Rng(99);
            let data: Vec<Vec<f32>> = (0..3000).map(|_| rng.vector(16)).collect();
            let graph = Graph::new(metric);
            for (i, v) in data.iter().enumerate() {
                assert!(graph.insert(i as u64, v));
            }
            graph.remove(5);
            assert!(graph.unsaved() > 0);
            let bytes = graph.saved();
            assert_eq!(graph.unsaved(), 0);
            let probes: Vec<Vec<f32>> = (0..30).map(|_| rng.vector(16)).collect();
            let before: Vec<Vec<u64>> = probes.iter().map(|q| graph.search(q, 50).unwrap()).collect();

            // Damage of any kind is refused, and another metric's file.
            assert!(Graph::restore(metric, &bytes[..bytes.len() - 1]).is_none());
            let mut flipped = bytes.clone();
            flipped[bytes.len() / 2] ^= 1;
            assert!(Graph::restore(metric, &flipped).is_none());
            assert!(Graph::restore(AnnMetric::L1, &bytes).is_none());

            // Every row read again: the same graph, with no insert paid.
            let again = Graph::restore(metric, &bytes).unwrap();
            assert_eq!(again.len(), 0);
            assert!(again.search(&probes[0], 10).unwrap().is_empty());
            for (i, v) in data.iter().enumerate().filter(|(i, _)| *i != 5) {
                assert!(again.insert(i as u64, v));
            }
            assert_eq!((again.len(), again.unsaved()), (2999, 0));
            assert!(!again.build_finished(), "nothing differs from the file");
            // The same answers, but for what only the dropped tombstone led to.
            let same: usize =
                probes.iter().zip(&before).map(|(q, want)| again.search(q, 50).unwrap().iter().take(10).filter(|s| want[..10].contains(s)).count()).sum();
            assert!(same >= 290, "{metric:?}: {same} of 300");

            // Slot 7 holds another vector, slots 100..200 are gone, and
            // 5000 is new: the answers are of the rows as they are now.
            let changed = Graph::restore(metric, &bytes).unwrap();
            let other = rng.vector(16);
            let fresh = rng.vector(16);
            for (i, v) in data.iter().enumerate().filter(|(i, _)| *i != 5 && !(100..200).contains(i)) {
                assert!(changed.insert(i as u64, if i == 7 { &other } else { v }));
            }
            assert!(changed.insert(5000, &fresh));
            assert!(changed.build_finished(), "it differs from the file");
            assert_eq!(changed.len(), 2900);
            assert_eq!(changed.search(&other, 20).unwrap()[0], 7);
            assert_eq!(changed.search(&fresh, 20).unwrap()[0], 5000);
            let now: Vec<Vec<f32>> = data.iter().enumerate().map(|(i, v)| if i == 7 { other.clone() } else { v.clone() }).collect();
            let (mut hits, mut asked) = (0usize, 0usize);
            for q in &probes {
                let got = changed.search(q, 100).unwrap();
                assert!(got.iter().all(|s| *s != 5 && !(100..200).contains(s)), "{got:?}");
                let truth: Vec<u64> = {
                    let mut ranked: Vec<(Dist, u64)> = now
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != 5 && !(100..200).contains(i))
                        .map(|(i, v)| {
                            let d = match metric {
                                AnnMetric::Cosine => 1.0 - dot(v, q) / (dot(v, v).sqrt() * dot(q, q).sqrt()),
                                m => distance(m, v, q),
                            };
                            (Dist(d), i as u64)
                        })
                        .collect();
                    ranked.sort_unstable();
                    ranked.into_iter().take(10).map(|(_, i)| i).collect()
                };
                hits += truth.iter().filter(|t| got.contains(t)).count();
                asked += truth.len();
            }
            assert!(hits as f64 / asked as f64 >= 0.95, "{metric:?}: recall {}", hits as f64 / asked as f64);

            // Most of it gone: rebuilt from what is left.
            let thin = Graph::restore(metric, &bytes).unwrap();
            for (i, v) in data.iter().enumerate().take(1000) {
                thin.insert(i as u64, v);
            }
            assert!(thin.build_finished());
            // Row 5 was a tombstone in the file: it is a row again here.
            assert_eq!(thin.len(), 1000);
            let got = thin.search(&data[3], 20).unwrap();
            assert_eq!(got[0], 3);
            assert!(got.iter().all(|s| *s < 1000));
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
