//! About how many rows an index lists in a key range, without reading them.
//!
//! The planner (`TableIndexes::eval_conjunction`) chose between indexes by
//! reading each one's range and keeping the shortest list: right, and paid for
//! in full every time, a range walked and copied only to learn it was the
//! longer one. And two choices it could not make by reading at all: whether a
//! second index is worth intersecting with the first, and whether an
//! `ORDER BY … LIMIT` is better read in index order or fetched and sorted,
//! which was decided by fixed thresholds.
//!
//! An estimate answers those from a **histogram** of the index: every
//! `step`-th key, with the number of slots listed under the keys before it.
//! A range's size is the difference of two interpolated positions, found by
//! two binary searches.
//!
//! **An estimate decides nothing about a row.** It orders the indexes the
//! planner reads, lets it skip one, and sizes a window; every list the planner
//! then returns is still read from an index in full and is a superset of the
//! matches, and every row is still tested by the scan. A wrong estimate costs
//! time, never an answer. That is what lets the histogram be stale: it is
//! rebuilt in the background once the index has changed by an eighth, and is
//! never locked against writers for more than a block of keys.
//!
//! Small ranges are counted, not estimated: the first [`PROBE`] keys of the
//! range are walked, and a range that ends within them is known exactly. That
//! is where precision matters (ten rows against a thousand), and where a
//! histogram's bucket says least.

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::RwLock;

use super::{Data, KeyBuf, LiveIndex};

/// Keys of a range walked before the histogram is asked: a range that ends
/// within them is counted exactly.
pub const PROBE: usize = 64;

/// Buckets a histogram aims for. A range's estimate is off by at most about
/// a bucket at each end, a five-hundredth of the index.
const BUCKETS: usize = 512;

/// A bucket holds at least this many keys, however small the index.
const MIN_STEP: usize = 8;

/// Keys walked under one hold of the index's read lock while building.
const BLOCK: usize = 8192;

/// An index of at most this many keys builds its first histogram on the
/// asking thread (well under a millisecond); a larger one answers "unknown"
/// until the background build lands.
const INLINE_KEYS: usize = 1 << 16;

/// Changes to an index before its histogram is rebuilt, at least.
const MIN_CHURN: u64 = 4096;

static ENABLED: std::sync::OnceLock<AtomicBool> = std::sync::OnceLock::new();

fn switch() -> &'static AtomicBool {
    ENABLED.get_or_init(|| AtomicBool::new(std::env::var("RDB_INDEX_ESTIMATES").map_or(true, |v| v != "0")))
}

/// Whether the planner asks for estimates. On unless `RDB_INDEX_ESTIMATES=0`
/// at start (for A/B) or a test turns it off; off, every choice is made as it
/// was before estimates existed.
pub fn enabled() -> bool {
    switch().load(Ordering::Relaxed)
}

/// Turns estimates on or off for the whole process.
pub fn set_enabled(on: bool) {
    switch().store(on, Ordering::Relaxed);
}

/// Held by each unit test whose outcome depends on the switch, since one of
/// them turns it off: tests of one process run side by side.
#[cfg(test)]
pub(crate) static SWITCH_IN_TEST: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// For tests and diagnostics, process-wide: ranges an index was not read for
/// because its estimate was far above the answer in hand, second indexes
/// intersected with the first, and histograms built.
pub static SKIPPED: AtomicU64 = AtomicU64::new(0);
pub static INTERSECTED: AtomicU64 = AtomicU64::new(0);
pub static BUILT: AtomicU64 = AtomicU64::new(0);
/// Conjunctions answered by distributing them over an `OR` beside them, and
/// ones answered by that `OR` alone.
pub static DISTRIBUTED: AtomicU64 = AtomicU64::new(0);
pub static NESTED: AtomicU64 = AtomicU64::new(0);

/// Every `step`-th key of an index as it was when built, and the slots
/// listed under the keys before each.
#[derive(Debug)]
pub struct Histogram {
    bounds: Vec<KeyBuf>,
    /// `cum[i]`: slots under keys below `bounds[i]`.
    cum: Vec<u64>,
    /// Slots under every key.
    total: u64,
    /// The index's change and insert counts when the walk began.
    changes: u64,
    inserts: u64,
}

impl Histogram {
    /// Slots under keys below `key`, about: the middle of the bucket it
    /// falls in. Also the bucket, which two positions compare by.
    fn below(&self, key: &[u8]) -> (usize, u64) {
        let i = self.bounds.partition_point(|b| b.as_slice() < key);
        let low = if i == 0 { 0 } else { self.cum[i - 1] };
        let high = self.cum.get(i).copied().unwrap_or(self.total);
        (i, low + (high - low) / 2)
    }

    /// Slots under the keys of a range, about. `grown` is what the index has
    /// had inserted since the build: counted into a range that runs past the
    /// last boundary, where a growing key (a serial id, a timestamp) puts it.
    fn between(&self, lo: Bound<&[u8]>, hi: Bound<&[u8]>, grown: u64) -> u64 {
        let (lo_bucket, lo_at) = match lo {
            Bound::Unbounded => (0, 0),
            Bound::Included(k) | Bound::Excluded(k) => self.below(k),
        };
        let (hi_bucket, hi_at) = match hi {
            Bound::Unbounded => (self.bounds.len(), self.total),
            Bound::Included(k) | Bound::Excluded(k) => self.below(k),
        };
        let mut est = if lo_bucket == hi_bucket {
            // Inside one bucket: half of it, the same guess as each end's.
            let low = if lo_bucket == 0 { 0 } else { self.cum[lo_bucket - 1] };
            let high = self.cum.get(lo_bucket).copied().unwrap_or(self.total);
            (high - low) / 2
        } else {
            hi_at.saturating_sub(lo_at)
        };
        if hi_bucket == self.bounds.len() {
            est += grown;
        }
        est
    }
}

/// What a [`LiveIndex`] keeps for its estimates.
#[derive(Default)]
pub(super) struct Stats {
    histogram: RwLock<Option<Arc<Histogram>>>,
    /// Entries added or removed, ever; and those added.
    changes: AtomicU64,
    inserts: AtomicU64,
    building: AtomicBool,
}

impl Stats {
    #[inline]
    pub(super) fn inserted(&self) {
        self.changes.fetch_add(1, Ordering::Relaxed);
        self.inserts.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(super) fn removed(&self) {
        self.changes.fetch_add(1, Ordering::Relaxed);
    }

    /// The index was emptied or loaded whole: nothing the histogram says
    /// holds. One a build still running puts back is stale by more than any
    /// threshold, and is replaced at the next ask.
    pub(super) fn reset(&self) {
        self.changes.fetch_add(1 << 40, Ordering::Relaxed);
        *self.histogram.write() = None;
    }
}

impl LiveIndex {
    /// About how many slots this index lists under the keys of a range, with
    /// its unkeyed slots (every lookup returns those too). `None` when it
    /// cannot say: estimates are off, the index is not an in-memory B-tree,
    /// or its first histogram is still being built.
    pub fn estimate_range(self: &Arc<Self>, lo: Bound<&[u8]>, hi: Bound<&[u8]>) -> Option<u64> {
        if !enabled() {
            return None;
        }
        let Data::BTree(map) = &self.data else { return None };
        let unkeyed = self.unkeyed.read().len() as u64;
        if let (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h)) = (lo, hi)
            && (l > h || (l == h && (matches!(lo, Bound::Excluded(_)) || matches!(hi, Bound::Excluded(_)))))
        {
            return Some(unkeyed);
        }
        // The first keys, counted.
        let mut probed = 0u64;
        {
            let map = map.read();
            let mut keys = 0usize;
            let mut ended = true;
            for (_, slots) in map.range(lo, hi) {
                if keys == PROBE {
                    ended = false;
                    break;
                }
                keys += 1;
                probed += slots.len() as u64;
            }
            if ended {
                return Some(probed + unkeyed);
            }
        }
        let histogram = self.histogram()?;
        let grown = self.stats.inserts.load(Ordering::Relaxed).saturating_sub(histogram.inserts);
        Some(histogram.between(lo, hi, grown).max(probed) + unkeyed)
    }

    /// About how many slots this index lists in all, or `None` as
    /// [`Self::estimate_range`] does.
    pub fn estimate_all(self: &Arc<Self>) -> Option<u64> {
        if !enabled() || !matches!(self.data, Data::BTree(_)) {
            return None;
        }
        let histogram = self.histogram()?;
        let grown = self.stats.inserts.load(Ordering::Relaxed).saturating_sub(histogram.inserts);
        Some(histogram.total + grown)
    }

    /// The histogram to estimate from: the one held unless the index has
    /// changed too much since, in which case a new one is built, in the
    /// background wherever there is a runtime to build it on (the stale one
    /// answers meanwhile), on this thread otherwise or when the index is
    /// small and has none.
    fn histogram(self: &Arc<Self>) -> Option<Arc<Histogram>> {
        let held = self.stats.histogram.read().clone();
        let changes = self.stats.changes.load(Ordering::Relaxed);
        let fresh = held
            .as_ref()
            .is_some_and(|h| changes.wrapping_sub(h.changes) <= (h.total / 8).max(MIN_CHURN));
        if fresh {
            return held;
        }
        if self.stats.building.swap(true, Ordering::AcqRel) {
            return held;
        }
        let keys = match &self.data {
            Data::BTree(map) => map.read().len(),
            _ => 0,
        };
        let runtime = tokio::runtime::Handle::try_current().ok();
        match runtime {
            Some(runtime) if held.is_some() || keys > INLINE_KEYS => {
                let index = self.clone();
                runtime.spawn_blocking(move || {
                    index.build_histogram();
                });
                held
            }
            _ => Some(self.build_histogram()),
        }
    }

    /// Walks the index a block of keys at a time and installs the histogram
    /// it made. Writers run between blocks, so what it describes is no one
    /// state of the index: near enough for an estimate.
    fn build_histogram(&self) -> Arc<Histogram> {
        let changes = self.stats.changes.load(Ordering::Relaxed);
        let inserts = self.stats.inserts.load(Ordering::Relaxed);
        let mut bounds: Vec<KeyBuf> = Vec::new();
        let mut cum: Vec<u64> = Vec::new();
        let mut total = 0u64;
        if let Data::BTree(map) = &self.data {
            let step = (map.read().len() / BUCKETS).max(MIN_STEP);
            let mut seen = 0usize;
            let mut last: Option<KeyBuf> = None;
            loop {
                let map = map.read();
                let from = match &last {
                    Some(key) => Bound::Excluded(key.as_slice()),
                    None => Bound::Unbounded,
                };
                let mut walked = 0usize;
                let mut reached: Option<KeyBuf> = None;
                for (key, slots) in map.range(from, Bound::Unbounded).take(BLOCK) {
                    if seen > 0 && seen % step == 0 {
                        bounds.push(key.clone());
                        cum.push(total);
                    }
                    seen += 1;
                    walked += 1;
                    total += slots.len() as u64;
                    if walked == BLOCK {
                        reached = Some(key.clone());
                    }
                }
                drop(map);
                match reached {
                    Some(key) => last = Some(key),
                    None => break,
                }
            }
        }
        let histogram = Arc::new(Histogram { bounds, cum, total, changes, inserts });
        *self.stats.histogram.write() = Some(histogram.clone());
        self.stats.building.store(false, Ordering::Release);
        BUILT.fetch_add(1, Ordering::Relaxed);
        histogram
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::index::{IndexDecl, Method, key};
    use crate::core::index_store::gate::{Proof, test_mint};

    fn index_of(keys: impl Iterator<Item = (u64, i64)>) -> Arc<LiveIndex> {
        let decl = IndexDecl { name: "i".into(), method: Method::BTree, unique: false, columns: vec![0], is_deleted: false };
        let index = Arc::new(LiveIndex::new(decl, vec![(0, DbType::I64)], false));
        let ticket = test_mint();
        for (slot, value) in keys {
            let mut k = Vec::new();
            key::encode_ordered(&DbType::I64, &value.to_le_bytes(), true, &mut k).unwrap();
            index.insert(Proof::from(&ticket), slot, Some(KeyBuf::from_vec(k)));
        }
        index
    }

    fn enc(value: i64) -> Vec<u8> {
        let mut k = Vec::new();
        key::encode_ordered(&DbType::I64, &value.to_le_bytes(), true, &mut k).unwrap();
        k
    }

    fn est(index: &Arc<LiveIndex>, lo: i64, hi: i64) -> u64 {
        let (lo, hi) = (enc(lo), enc(hi));
        index.estimate_range(Bound::Included(&lo), Bound::Excluded(&hi)).expect("an estimate")
    }

    #[test]
    fn a_small_range_is_counted_exactly() {
        let _switch = SWITCH_IN_TEST.lock();
        let index = index_of((0..50_000).map(|i| (i, i as i64)));
        for (lo, hi, rows) in [(10, 10, 0), (10, 11, 1), (100, 163, 63), (49_990, 60_000, 10), (-5, 3, 3), (70_000, 80_000, 0)] {
            assert_eq!(est(&index, lo, hi), rows, "[{lo}, {hi})");
        }
        // An inverted range is empty, not a panic.
        assert_eq!(est(&index, 500, 400), 0);
    }

    #[test]
    fn a_large_range_is_within_a_bucket_or_two() {
        let _switch = SWITCH_IN_TEST.lock();
        let n = 100_000u64;
        let index = index_of((0..n).map(|i| (i, i as i64)));
        let bucket = n / BUCKETS as u64 + 1;
        for (lo, hi) in [(0, 100_000), (1_000, 2_000), (5, 90_005), (40_000, 40_500), (99_000, 200_000), (-10, 700)] {
            let rows = (hi.min(n as i64) - lo.max(0)) as u64;
            let got = est(&index, lo, hi);
            assert!(got.abs_diff(rows) <= 2 * bucket, "[{lo}, {hi}): {got} for {rows}");
        }
        assert!(index.estimate_all().unwrap().abs_diff(n) == 0);
    }

    #[test]
    fn slots_are_counted_not_keys() {
        let _switch = SWITCH_IN_TEST.lock();
        // A thousand keys of a hundred slots each.
        let index = index_of((0..100_000).map(|i| (i, (i % 1000) as i64)));
        let got = est(&index, 100, 300);
        // A bucket is MIN_STEP keys of a hundred slots.
        assert!(got.abs_diff(20_000) <= 2 * MIN_STEP as u64 * 100, "{got}");
    }

    #[test]
    fn what_is_appended_since_the_build_counts_at_the_end() {
        let _switch = SWITCH_IN_TEST.lock();
        let index = index_of((0..20_000).map(|i| (i, i as i64)));
        assert!(est(&index, 19_000, 1_000_000).abs_diff(1_000) <= 100);
        // Fewer than the churn that rebuilds: the histogram is the old one.
        let ticket = test_mint();
        for i in 20_000..22_000u64 {
            index.insert(Proof::from(&ticket), i, Some(KeyBuf::from_vec(enc(i as i64))));
        }
        let tail = est(&index, 19_000, 1_000_000);
        assert!(tail.abs_diff(3_000) <= 100, "{tail}");
        // A range that stops short of the end is not given the growth.
        assert!(est(&index, 1_000, 2_000).abs_diff(1_000) <= 100);
    }

    #[test]
    fn a_changed_index_gets_a_new_histogram() {
        let _switch = SWITCH_IN_TEST.lock();
        let index = index_of((0..10_000).map(|i| (i, i as i64)));
        assert!(est(&index, 0, 5_000).abs_diff(5_000) <= 100);
        let ticket = test_mint();
        // Remove the lower half and more than MIN_CHURN entries with it.
        for i in 0..5_000u64 {
            index.remove(Proof::from(&ticket), i, &enc(i as i64));
        }
        assert!(est(&index, 0, 5_000) <= 100, "{}", est(&index, 0, 5_000));
        assert!(est(&index, 5_000, 10_000).abs_diff(5_000) <= 100);
    }

    #[test]
    fn off_says_nothing() {
        let _switch = SWITCH_IN_TEST.lock();
        let index = index_of((0..1_000).map(|i| (i, i as i64)));
        set_enabled(false);
        let (lo, hi) = (enc(1), enc(5));
        let got = index.estimate_range(Bound::Included(&lo), Bound::Excluded(&hi));
        set_enabled(true);
        assert_eq!(got, None);
    }
}
