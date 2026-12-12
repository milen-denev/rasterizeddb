//! A point lookup beside a B-tree index, read without the index's lock.
//!
//! A key's slots in a [`Ranged`](super::Ranged) B-tree are found under its
//! `RwLock`, by a descent that compares the key's bytes at every level: for
//! a million keys, twenty comparisons through four or five nodes that are
//! seldom in cache, and two writes to the lock's word, which every reader of
//! the index shares. A point read answered in a microsecond or two
//! (`core::rql::express`) spends a quarter of itself there.
//!
//! This keeps, beside the tree, a hash table of `(hash of key, slot)` pairs
//! that a reader probes with no lock at all:
//!
//! * **buckets of one cache line**, four pairs each, probed linearly: a hit
//!   is one line read, nearly always;
//! * **a sequence count** ([`PointAccel::seq`]) that every writer of the tree
//!   makes odd before it changes anything and even when it is done. A reader
//!   takes the count, probes, and takes it again: unchanged and even, what
//!   it read is what the tree held at that moment. Otherwise it asks the
//!   tree, under its lock, as before;
//! * **maintained or dropped, never trusted stale**: the tree's write guard
//!   ([`TreeWrite`](super::TreeWrite)) drops the table when it is released
//!   unless every change made under it was also made to the table. A change
//!   nobody taught the table about costs it the table, not its correctness.
//!
//! What a lookup returns is every slot listed under any key with the same
//! 64-bit hash: a superset of the key's slots, which is what a point read
//! is given anyway (it compares each candidate row's key cells). It is never
//! less: a pair is in the table from the insert that listed the slot until
//! the removal that unlisted it, both made under the tree's write lock with
//! the count odd; and a pair that found no place (`Table::put`) leaves its
//! whole probe run full, which a lookup reads as "ask the tree".
//!
//! The table is built the first time an index has been asked for points
//! often enough ([`BUILD_AFTER`]), from the tree, under its read lock, and
//! again after it was dropped, no sooner than a multiple of what the last
//! build took. It costs 16 bytes a slot at a load of at most 7/8, so 18 to
//! 37 bytes a key; all tables together stay under [`budget_bytes`]
//! (`RDB_POINT_ACCEL_MB`, default 512, `0` turns them off).

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use arc_swap::ArcSwapOption;
use smallvec::SmallVec;

/// Pairs in a bucket: one cache line.
const WAYS: usize = 4;
/// No pair, and none after it in the bucket.
const EMPTY: u64 = 0;
/// A pair that was removed: passed over, and taken by a later insert.
const TOMB: u64 = 1;
/// What a slot is stored as, clear of the two marks.
const BIAS: u64 = 2;
/// Buckets a lookup walks before it gives up and asks the tree.
const MAX_PROBE: usize = 12;
/// Lookups an index answers from its tree before a table is built for it.
pub(crate) const BUILD_AFTER: u32 = 512;
/// A table dropped is not built again before this many times what its last
/// build took has passed: an index something keeps changing in ways the
/// table is not taught spends at most a twentieth of the time rebuilding.
const REBUILD_BACKOFF: u32 = 20;

/// Bytes all tables of the process may hold together.
pub fn budget_bytes() -> usize {
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("RDB_POINT_ACCEL_MB").ok().and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(512) << 20
    })
}

/// Bytes held by the tables of the process now.
static HELD_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Tables built, for tests and reports.
pub static BUILT: AtomicU64 = AtomicU64::new(0);
/// Lookups answered from a table.
pub static HITS: crate::core::striped::Striped = crate::core::striped::Striped::new();

#[repr(C, align(64))]
struct Bucket {
    tags: [AtomicU64; WAYS],
    slots: [AtomicU64; WAYS],
}

impl Bucket {
    fn empty() -> Bucket {
        Bucket { tags: [const { AtomicU64::new(0) }; WAYS], slots: [const { AtomicU64::new(EMPTY) }; WAYS] }
    }
}

/// The pairs. Every field is written only under the tree's write lock with
/// the sequence odd (or before the table is published), and read with
/// relaxed loads that the sequence validates.
struct Table {
    buckets: Box<[Bucket]>,
    mask: usize,
    /// Pairs that are not [`EMPTY`]: live ones and tombstones.
    used: AtomicUsize,
}

impl Table {
    fn with_buckets(n: usize) -> Table {
        debug_assert!(n.is_power_of_two());
        HELD_BYTES.fetch_add(n * std::mem::size_of::<Bucket>(), Ordering::Relaxed);
        Table { buckets: (0..n).map(|_| Bucket::empty()).collect(), mask: n - 1, used: AtomicUsize::new(0) }
    }

    /// Buckets for `pairs` at a load of at most a half.
    fn buckets_for(pairs: usize) -> usize {
        (pairs.max(8) * 2 / WAYS + 1).next_power_of_two()
    }

    fn bytes_for(pairs: usize) -> usize {
        Self::buckets_for(pairs) * std::mem::size_of::<Bucket>()
    }

    #[inline]
    fn home(&self, tag: u64) -> usize {
        // The high bits: the low ones are what a striped or sharded caller
        // has usually spent already.
        (tag >> 20) as usize & self.mask
    }

    /// Puts `(tag, slot)` in the first free place of its probe run. When
    /// the run is full for [`MAX_PROBE`] buckets (a key with dozens of
    /// versions, at this load) the pair is left out, which loses nothing: a
    /// place that was filled is never [`EMPTY`] again, so [`Self::find`]
    /// for this tag walks the same full run to its end and says it cannot
    /// answer, and the reader asks the tree.
    fn put(&self, tag: u64, slot: u64) {
        let mut at = self.home(tag);
        for _ in 0..MAX_PROBE {
            let bucket = &self.buckets[at];
            for way in 0..WAYS {
                let held = bucket.slots[way].load(Ordering::Relaxed);
                if held == EMPTY || held == TOMB {
                    bucket.tags[way].store(tag, Ordering::Relaxed);
                    bucket.slots[way].store(slot + BIAS, Ordering::Relaxed);
                    if held == EMPTY {
                        self.used.fetch_add(1, Ordering::Relaxed);
                    }
                    return;
                }
            }
            at = (at + 1) & self.mask;
        }
    }

    /// Makes `(tag, slot)` a tombstone, if it is there.
    fn take(&self, tag: u64, slot: u64) {
        let mut at = self.home(tag);
        for _ in 0..MAX_PROBE {
            let bucket = &self.buckets[at];
            for way in 0..WAYS {
                let held = bucket.slots[way].load(Ordering::Relaxed);
                if held == EMPTY {
                    return;
                }
                if held == slot + BIAS && bucket.tags[way].load(Ordering::Relaxed) == tag {
                    bucket.slots[way].store(TOMB, Ordering::Relaxed);
                    return;
                }
            }
            at = (at + 1) & self.mask;
        }
    }

    /// Every slot under `tag`, appended to `out`. `false` when the run goes
    /// on past [`MAX_PROBE`]: a pair of this tag may have been left out
    /// ([`Self::put`]).
    #[inline]
    fn find(&self, tag: u64, out: &mut SmallVec<[u64; 8]>) -> bool {
        let mut at = self.home(tag);
        for _ in 0..MAX_PROBE {
            let bucket = &self.buckets[at];
            for way in 0..WAYS {
                let held = bucket.slots[way].load(Ordering::Relaxed);
                if held == EMPTY {
                    return true;
                }
                if held != TOMB && bucket.tags[way].load(Ordering::Relaxed) == tag {
                    out.push(held - BIAS);
                }
            }
            at = (at + 1) & self.mask;
        }
        false
    }

    /// Whether another pair still fits under the load a table is kept at.
    fn has_room(&self) -> bool {
        self.used.load(Ordering::Relaxed) * 8 < self.buckets.len() * WAYS * 7
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        HELD_BYTES.fetch_sub(self.buckets.len() * std::mem::size_of::<Bucket>(), Ordering::Relaxed);
    }
}

/// See the module.
pub(crate) struct PointAccel {
    /// Odd while a writer of the tree is changing it.
    seq: SeqCell,
    table: ArcSwapOption<Table>,
    hasher: ahash::RandomState,
    /// Lookups the tree answered since there was last a table.
    misses: AtomicU32,
    /// A build is running.
    building: AtomicBool,
    /// When the last build ended and how long it took, in milliseconds
    /// since [`clock`]'s start; 0 before the first.
    last_build_ms: AtomicU64,
    last_build_took_ms: AtomicU32,
}

#[repr(align(128))]
struct SeqCell(AtomicU64);

fn clock() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64 + 1
}

impl PointAccel {
    pub(crate) fn new() -> PointAccel {
        PointAccel {
            seq: SeqCell(AtomicU64::new(0)),
            table: ArcSwapOption::const_empty(),
            // Fixed: the tags of a table outlive nothing but the process.
            hasher: ahash::RandomState::with_seeds(0x9e37_79b9_7f4a_7c15, 0xbf58_476d_1ce4_e5b9, 0x94d0_49bb_1331_11eb, 0x2545_f491_4f6c_dd1d),
            misses: AtomicU32::new(0),
            building: AtomicBool::new(false),
            last_build_ms: AtomicU64::new(0),
            last_build_took_ms: AtomicU32::new(0),
        }
    }

    /// The tag of `key`.
    #[inline]
    pub(crate) fn tag(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key)
    }

    /// Every slot the tree lists under a key tagged `tag`, appended to
    /// `out`, read with no lock. `false`, `out` as it was, when there is no
    /// table or a writer was at the tree meanwhile: the caller asks the
    /// tree.
    #[inline]
    pub(crate) fn lookup(&self, tag: u64, out: &mut SmallVec<[u64; 8]>) -> bool {
        let before = self.seq.0.load(Ordering::Acquire);
        if before & 1 != 0 {
            return false;
        }
        let table = self.table.load();
        let Some(table) = table.as_ref() else {
            return false;
        };
        let mark = out.len();
        let found = table.find(tag, out);
        // The pairs were read after `before` and before this: no writer
        // began in between, so none was inside either.
        if found && self.seq.0.load(Ordering::Acquire) == before {
            HITS.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        out.truncate(mark);
        false
    }

    /// Called for a lookup the tree answered, whose slots number `slots`:
    /// whether a table should be built now, by this caller
    /// ([`Self::build`]), which is then the only one told so until it has.
    pub(crate) fn wants_build(&self, slots: usize) -> bool {
        self.wants_build_within(slots, budget_bytes())
    }

    /// [`Self::wants_build`] for a table that may also hold no more than
    /// `cap` bytes with every other table (an on-disk index's, kept to its
    /// block cache's size: `paged`).
    pub(crate) fn wants_build_within(&self, slots: usize, cap: usize) -> bool {
        self.miss_due() && self.claim(slots, cap)
    }

    /// Counts a lookup the tree answered: whether enough have been, with no
    /// table and no recent build, for a build to be weighed ([`Self::claim`]).
    /// Cheap, for a caller whose count of slots costs a walk.
    pub(crate) fn miss_due(&self) -> bool {
        if budget_bytes() == 0 || self.table.load().is_some() {
            return false;
        }
        if self.misses.fetch_add(1, Ordering::Relaxed) < BUILD_AFTER {
            return false;
        }
        let last = self.last_build_ms.load(Ordering::Relaxed);
        if last != 0 {
            let wait = u64::from(self.last_build_took_ms.load(Ordering::Relaxed).max(1)) * u64::from(REBUILD_BACKOFF);
            if clock().saturating_sub(last) < wait {
                return false;
            }
        }
        true
    }

    /// After [`Self::miss_due`]: whether a table for `slots` fits `cap` (and
    /// the process's budget), and this caller is to build it.
    pub(crate) fn claim(&self, slots: usize, cap: usize) -> bool {
        let cap = cap.min(budget_bytes());
        if HELD_BYTES.load(Ordering::Relaxed) + Table::bytes_for(slots) > cap {
            return false;
        }
        !self.building.swap(true, Ordering::AcqRel)
    }

    /// Builds the table from `pairs`, every `(key, slots)` of the tree,
    /// `slots` of them in all, read under the tree's read lock, which the
    /// caller holds: no writer is inside, so the pairs are the tree's and
    /// stay so until the lock is released, after the table is published.
    /// For the caller [`Self::wants_build`] said yes to.
    pub(crate) fn build<'k>(&self, slots: usize, pairs: impl Iterator<Item = (&'k [u8], &'k [u64])>) {
        let started = std::time::Instant::now();
        let table = Table::with_buckets(Table::buckets_for(slots));
        for (key, listed) in pairs {
            let tag = self.tag(key);
            for &slot in listed {
                table.put(tag, slot);
            }
        }
        // Under the read lock the sequence is even and stays so.
        debug_assert_eq!(self.seq.0.load(Ordering::Acquire) & 1, 0);
        self.table.store(Some(Arc::new(table)));
        BUILT.fetch_add(1, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.last_build_took_ms.store(started.elapsed().as_millis().min(u128::from(u32::MAX)) as u32, Ordering::Relaxed);
        self.last_build_ms.store(clock(), Ordering::Relaxed);
        self.building.store(false, Ordering::Release);
    }

    /// A table built away from the tree's lock, for the caller
    /// [`Self::wants_build`] said yes to: filled by [`Detached::add`] from a
    /// walk taken while writers carried on, brought up to date with what
    /// they did meanwhile, then [`Self::publish`]ed with writers kept out.
    pub(crate) fn detached(&self, slots: usize) -> Detached {
        Detached { table: Table::with_buckets(Table::buckets_for(slots)), started: std::time::Instant::now() }
    }

    /// Makes `built` the table. The caller keeps every writer out (holds
    /// what their [`Self::enter`] is taken under), so the sequence is even.
    pub(crate) fn publish(&self, built: Detached) {
        debug_assert_eq!(self.seq.0.load(Ordering::Acquire) & 1, 0);
        self.table.store(Some(Arc::new(built.table)));
        BUILT.fetch_add(1, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.ended(built.started);
    }

    /// A detached build that will not be published: the next is no sooner
    /// than a backoff from now, as after a dropped table.
    pub(crate) fn abandon(&self, built: Detached) {
        self.abandon_since(built.started);
    }

    /// [`Self::abandon`] for a build that never got a table.
    pub(crate) fn abandon_since(&self, started: std::time::Instant) {
        self.misses.store(0, Ordering::Relaxed);
        self.ended(started);
    }

    fn ended(&self, started: std::time::Instant) {
        self.last_build_took_ms.store(started.elapsed().as_millis().min(u128::from(u32::MAX)) as u32, Ordering::Relaxed);
        self.last_build_ms.store(clock(), Ordering::Relaxed);
        self.building.store(false, Ordering::Release);
    }

    /// A writer of the tree is about to change it: it holds the tree's
    /// write lock.
    #[inline]
    pub(crate) fn enter(&self) {
        self.seq.0.fetch_add(1, Ordering::AcqRel);
    }

    /// The writer is done. `applied` says every change it made to the tree
    /// was made to the table as well; when it was not, the table is dropped.
    #[inline]
    pub(crate) fn leave(&self, applied: bool) {
        if !applied && self.table.load().is_some() {
            self.table.store(None);
            self.misses.store(0, Ordering::Relaxed);
        }
        self.seq.0.fetch_add(1, Ordering::AcqRel);
    }

    /// Under the tree's write lock: `slot` was listed under a key tagged
    /// `tag`. `false` when the table is too full to take it, and is to be
    /// dropped (the caller's guard is left unapplied) and built larger.
    pub(crate) fn listed(&self, tag: u64, slot: u64) -> bool {
        match self.table.load().as_ref() {
            None => true,
            Some(table) => {
                if !table.has_room() {
                    return false;
                }
                table.put(tag, slot);
                true
            }
        }
    }

    /// Under the tree's write lock: `slot` is no longer listed under a key
    /// tagged `tag`.
    pub(crate) fn unlisted(&self, tag: u64, slot: u64) {
        if let Some(table) = self.table.load().as_ref() {
            table.take(tag, slot);
        }
    }

    /// Whether there is a table now. For tests.
    #[cfg(test)]
    pub(crate) fn built(&self) -> bool {
        self.table.load().is_some()
    }
}

/// See [`PointAccel::detached`]. Not yet seen by any reader: filled with no
/// lock and no sequence.
pub(crate) struct Detached {
    table: Table,
    started: std::time::Instant,
}

impl Detached {
    /// Lists every slot of `listed` under `key`. `false` when the table
    /// cannot take them all, and is to be abandoned.
    pub(crate) fn add(&self, accel: &PointAccel, key: &[u8], listed: &[u64]) -> bool {
        let tag = accel.tag(key);
        listed.iter().all(|&slot| self.listed(tag, slot))
    }

    /// One pair, by tag. `false` as for [`Self::add`].
    pub(crate) fn listed(&self, tag: u64, slot: u64) -> bool {
        if !self.table.has_room() {
            return false;
        }
        self.table.put(tag, slot);
        true
    }

    pub(crate) fn unlisted(&self, tag: u64, slot: u64) {
        self.table.take(tag, slot);
    }
}

impl std::fmt::Debug for PointAccel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PointAccel").field("built", &self.table.load().is_some()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slots_of(accel: &PointAccel, key: &[u8]) -> Option<Vec<u64>> {
        let mut out = SmallVec::new();
        accel.lookup(accel.tag(key), &mut out).then(|| {
            let mut v = out.to_vec();
            v.sort_unstable();
            v
        })
    }

    fn built(keys: u64) -> PointAccel {
        let accel = PointAccel::new();
        let pairs: Vec<(Vec<u8>, Vec<u64>)> = (0..keys).map(|k| (k.to_be_bytes().to_vec(), vec![k * 3])).collect();
        accel.build(pairs.len(), pairs.iter().map(|(k, s)| (k.as_slice(), s.as_slice())));
        accel
    }

    #[test]
    fn a_built_table_lists_every_key_and_no_other() {
        let accel = built(50_000);
        assert!(accel.built());
        for k in 0..50_000u64 {
            assert_eq!(slots_of(&accel, &k.to_be_bytes()), Some(vec![k * 3]), "key {k}");
        }
        for k in 50_000..50_500u64 {
            assert_eq!(slots_of(&accel, &k.to_be_bytes()), Some(vec![]), "key {k}");
        }
    }

    #[test]
    fn no_table_and_a_writer_inside_both_send_the_reader_to_the_tree() {
        let accel = PointAccel::new();
        assert_eq!(slots_of(&accel, b"k"), None);
        let accel = built(100);
        accel.enter();
        assert_eq!(slots_of(&accel, &7u64.to_be_bytes()), None);
        accel.leave(true);
        assert_eq!(slots_of(&accel, &7u64.to_be_bytes()), Some(vec![21]));
    }

    #[test]
    fn changes_made_to_both_are_seen_and_one_made_to_the_tree_alone_drops_the_table() {
        let accel = built(1_000);
        let key = 5u64.to_be_bytes();
        let tag = accel.tag(&key);
        accel.enter();
        assert!(accel.listed(tag, 9_999));
        accel.leave(true);
        assert_eq!(slots_of(&accel, &key), Some(vec![15, 9_999]));
        accel.enter();
        accel.unlisted(tag, 15);
        accel.leave(true);
        assert_eq!(slots_of(&accel, &key), Some(vec![9_999]));
        // A removed pair's place is taken again.
        accel.enter();
        assert!(accel.listed(tag, 15));
        accel.unlisted(tag, 9_999);
        accel.leave(true);
        assert_eq!(slots_of(&accel, &key), Some(vec![15]));

        accel.enter();
        accel.leave(false);
        assert!(!accel.built());
        assert_eq!(slots_of(&accel, &key), None);
    }

    #[test]
    fn a_table_that_fills_refuses_and_a_key_with_more_versions_than_a_run_holds_asks_the_tree() {
        // Filled with distinct keys: refused at 7/8, for the caller to drop.
        let accel = built(64);
        accel.enter();
        let mut taken = 0u64;
        while accel.listed(accel.tag(&(10_000 + taken).to_be_bytes()), taken) {
            taken += 1;
            assert!(taken < 10_000, "a table never refused");
        }
        accel.leave(false);
        assert!(taken > 0);
        assert!(!accel.built());

        // A few versions of one key are all listed.
        let key = 1u64.to_be_bytes();
        let accel = PointAccel::new();
        let slots: Vec<u64> = (0..6).collect();
        accel.build(slots.len(), std::iter::once((&key[..], slots.as_slice())));
        assert_eq!(slots_of(&accel, &key), Some(slots));

        // More of one key than its probe run holds: never a short answer.
        let accel = PointAccel::new();
        let many: Vec<u64> = (0..(MAX_PROBE * WAYS + 9) as u64).collect();
        let other = 2u64.to_be_bytes();
        accel.build(many.len() + 1, [(&key[..], many.as_slice()), (&other[..], &[77u64][..])].into_iter());
        assert_eq!(slots_of(&accel, &key), None);
        // Still none after some are removed: a place once filled is never empty.
        accel.enter();
        for slot in 0..20 {
            accel.unlisted(accel.tag(&key), slot);
        }
        accel.leave(true);
        assert_eq!(slots_of(&accel, &key), None);
    }

    #[test]
    fn readers_beside_a_writer_see_a_listed_key_or_ask_the_tree() {
        let accel = Arc::new(built(4_096));
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|t| {
                let (accel, stop) = (accel.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut answered = 0u64;
                    let mut k = t as u64;
                    while !stop.load(Ordering::Relaxed) {
                        k = (k * 31 + 7) % 4_096;
                        // Keys below 2048 are never touched: always one slot.
                        if let Some(slots) = slots_of(&accel, &k.to_be_bytes()) {
                            answered += 1;
                            if k < 2_048 {
                                assert_eq!(slots, vec![k * 3]);
                            } else {
                                assert!(slots.len() <= 2 && slots.iter().all(|s| *s == k * 3 || *s == k * 3 + 1), "{slots:?}");
                            }
                        }
                    }
                    answered
                })
            })
            .collect();
        for round in 0..20_000u64 {
            let k = 2_048 + round % 2_048;
            let tag = accel.tag(&k.to_be_bytes());
            accel.enter();
            if round / 2_048 % 2 == 0 {
                assert!(accel.listed(tag, k * 3 + 1));
            } else {
                accel.unlisted(tag, k * 3 + 1);
            }
            accel.leave(true);
        }
        stop.store(true, Ordering::Relaxed);
        let answered: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(answered > 0);
    }
}
