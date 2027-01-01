//! Secondary indexes: B-tree and hash, over one or more columns.
//!
//! ```sql
//! CREATE INDEX orders_customer ON orders (customer_id);          -- method chosen
//! CREATE INDEX orders_placed ON orders USING btree (placed_at);
//! CREATE INDEX sessions_token ON sessions USING hash (token);
//! CREATE INDEX orders_cust_day ON orders (customer_id, placed_at); -- composite
//! DROP INDEX orders_customer;
//! ```
//!
//! `PRIMARY KEY` and `UNIQUE` columns, and composite unique constraints, get a
//! B-tree implicitly, as PostgreSQL does.
//!
//! # Choosing the method
//!
//! With no `USING`, the method is chosen from the column types:
//!
//! - **Hash** when every column is one nothing asks a range of: a UUID, a
//!   document, a hardware address. One probe, no ordered structure.
//! - **B-tree** for everything else. It answers equality as well, so it is
//!   the safe default whenever a range might be asked.
//!
//! A type with no proven encoding for the chosen method is refused at
//! `CREATE INDEX`, with the reason. See [`key`].
//!
//! # A superset, never a subset
//!
//! A query asks an index for *candidate* slots. The scan then checks each
//! candidate's visibility and re-evaluates the whole `WHERE` clause, exactly
//! as without an index. So an index may hold extra entries, but it must never
//! miss a version a query could need. Everything here follows from that rule:
//!
//! - **Adding** happens when a version is written, before its transaction can
//!   commit, so no snapshot can see a version its index does not hold.
//! - **Removing** happens only when the removed value can never be read again:
//!   - after an in-place overwrite is durable (in-place writes happen only
//!     when nothing can roll them back and nobody else holds a snapshot);
//!   - when vacuum reclaims a version no snapshot can reach. It reads the key
//!     from the row before the space is freed.
//! - A version whose key cannot be built is held in an **unkeyed** list that is
//!   returned with every lookup, so a malformed row costs a candidate, never
//!   an answer.
//! - A slot appended after a lookup sampled the table's length is a
//!   candidate by default (the candidate bitmap's own rule).
//!
//! The index lives in memory and is rebuilt from the table at open, and after
//! `VACUUM FULL` renumbers slots. Until a build finishes, queries scan as they
//! would without it.

pub mod ddl;
pub mod gin;
pub mod decl;
pub mod estimate;
pub mod key;
pub mod ordered;
pub mod paged;
pub(crate) mod point_accel;
pub mod sorted;

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ahash::RandomState;
use parking_lot::RwLock;
use smallvec::SmallVec;

use crate::core::db_type::DbType;
use crate::core::filter::SargOp;
use crate::core::filter::sarg::{MaskExpr, SargPredicate};
use crate::core::index_store::gate::Proof;
use crate::core::row::row::RowWrite;
use crate::core::row::schema::SchemaField;
use crate::core::text_search::Config;

pub use decl::{IndexDecl, Method};
pub use sorted::{Sorted, SortedLoad, SortedReject};

/// A key, inline when short (most are: an integer, a UUID, a short string).
pub type KeyBuf = SmallVec<[u8; 24]>;
pub(super) type Slots = SmallVec<[u64; 2]>;

const HASH_SHARDS: usize = 64;
// A shard number fits the byte the hash install deals by.
const _: () = assert!(HASH_SHARDS <= 256);

/// Threads a hash index's load fills its shards with, at most: the shards
/// are independent, and past this the deal before them is the bound.
const INSTALL_WORKERS: usize = 8;

/// An `OR` of at most this many plain branches beside other predicates is
/// distributed over them (see `TableIndexes::eval_nested`): each branch is
/// planned on its own, so the planning is paid that many times.
const DISTRIBUTED_BRANCHES: usize = 16;

/// Above this many candidates an index answer is not worth returning: the
/// filter or a plain scan reads that many rows about as cheaply, and the
/// candidate list itself becomes the cost.
pub fn candidate_cap(n_slots: u64) -> usize {
    ((n_slots / 8) as usize).max(4096)
}

/// Above this many candidates an inverted index's answer is declined even as
/// a bitmap, which is how an answer past [`candidate_cap`] is returned.
///
/// A bitmap costs the scan a bit test per slot instead of a slot list's
/// jumps, and at a random scatter almost no 64-slot word is empty, so every
/// pointer record is still read. A fetched row costs 12-50 ns, against well
/// under a nanosecond for a masked one (the filter's measured ratio), so even
/// half the table left out pays for the bitmap many times over. The filter's
/// own gate sits at nine tenths, measured on contiguous masks. A scattered
/// mask mispredicts more and has not been measured, so this stays well short
/// of that.
pub fn dense_cap(n_slots: u64) -> usize {
    (n_slots / 2) as usize
}

enum Data {
    BTree(Tree),
    Hash(Box<[RwLock<HashMap<KeyBuf, Slots, RandomState>>]>, RandomState),
    /// On disk, under `hybrid` or `disk` residency (docs/disk-indexes.md).
    /// May list a slot under a key it no longer holds, never the reverse.
    Paged(paged::PagedStore),
}

/// A B-tree index's map and the point lookup kept beside it
/// ([`point_accel`]). The map is reached only through [`Tree::read`] and
/// [`Tree::write`], so no change to it can pass the lookup by: a writer that
/// does not say its changes were made to both ([`TreeWrite::applied`]) costs
/// the lookup its table when it lets go.
struct Tree {
    map: RwLock<Ranged>,
    accel: point_accel::PointAccel,
}

impl Tree {
    fn new() -> Tree {
        Tree { map: RwLock::new(Ranged::new()), accel: point_accel::PointAccel::new() }
    }

    #[inline]
    fn read(&self) -> parking_lot::RwLockReadGuard<'_, Ranged> {
        self.map.read()
    }

    #[inline]
    fn write(&self) -> TreeWrite<'_> {
        let guard = self.map.write();
        self.accel.enter();
        TreeWrite { guard, accel: &self.accel, applied: false }
    }

    /// Every slot listed under `key`, appended to `out`: from the lookup's
    /// table with no lock when it can say, else from the map, where a table
    /// is built once the index has been asked for points often enough.
    fn point(&self, key: &[u8], out: &mut SmallVec<[u64; 8]>) {
        let tag = self.accel.tag(key);
        if self.accel.lookup(tag, out) {
            return;
        }
        let map = self.map.read();
        if let Some(slots) = map.get(key) {
            out.extend_from_slice(slots);
        }
        // Under the read lock, so of the map as it stands and stays: the
        // one read that builds pays for a walk of the whole index.
        if self.accel.wants_build(map.len()) {
            let slots = map.values().map(|s| s.len()).sum();
            self.accel.build(slots, map.pairs().map(|(key, slots)| (key.as_slice(), slots.as_slice())));
        }
    }
}

/// [`Tree::write`]'s guard: the map, to change.
struct TreeWrite<'a> {
    guard: parking_lot::RwLockWriteGuard<'a, Ranged>,
    accel: &'a point_accel::PointAccel,
    /// Set by a writer whose every change to the map it also made to the
    /// lookup's table.
    applied: bool,
}

impl std::ops::Deref for TreeWrite<'_> {
    type Target = Ranged;
    fn deref(&self) -> &Ranged {
        &self.guard
    }
}

impl std::ops::DerefMut for TreeWrite<'_> {
    fn deref_mut(&mut self) -> &mut Ranged {
        &mut self.guard
    }
}

impl Drop for TreeWrite<'_> {
    fn drop(&mut self) {
        // Before the lock is released (the fields drop after this).
        self.accel.leave(self.applied);
    }
}

/// The slots an index holds under no key, and how many, readable without
/// the lock: nearly every index has none, and a point read asks each time.
struct Unkeyed {
    list: RwLock<Vec<u64>>,
    held: std::sync::atomic::AtomicUsize,
}

impl Unkeyed {
    fn new() -> Unkeyed {
        Unkeyed { list: RwLock::new(Vec::new()), held: std::sync::atomic::AtomicUsize::new(0) }
    }

    #[inline]
    fn read(&self) -> parking_lot::RwLockReadGuard<'_, Vec<u64>> {
        self.list.read()
    }

    #[inline]
    fn write(&self) -> UnkeyedWrite<'_> {
        UnkeyedWrite { guard: self.list.write(), held: &self.held }
    }

    /// Whether the list is empty, as of some moment during the call.
    #[inline]
    fn is_empty(&self) -> bool {
        self.held.load(Ordering::Acquire) == 0
    }
}

struct UnkeyedWrite<'a> {
    guard: parking_lot::RwLockWriteGuard<'a, Vec<u64>>,
    held: &'a std::sync::atomic::AtomicUsize,
}

impl std::ops::Deref for UnkeyedWrite<'_> {
    type Target = Vec<u64>;
    fn deref(&self) -> &Vec<u64> {
        &self.guard
    }
}

impl std::ops::DerefMut for UnkeyedWrite<'_> {
    fn deref_mut(&mut self) -> &mut Vec<u64> {
        &mut self.guard
    }
}

impl Drop for UnkeyedWrite<'_> {
    fn drop(&mut self) {
        self.held.store(self.guard.len(), Ordering::Release);
    }
}

/// One index, live.
pub struct LiveIndex {
    pub decl: IndexDecl,
    /// `(write_order, type)` per key column, in key order.
    pub columns: Vec<(u32, DbType)>,
    /// Whether it came from a constraint rather than `CREATE INDEX`.
    pub implicit: bool,
    data: Data,
    /// One bit per slot this index holds an entry for. Vacuum uses it to find
    /// the reclaimed versions whose keys must go, whatever retired them.
    /// Shared with a paged store, whose merges drop the slots it clears.
    present: Arc<RwLock<Vec<u64>>>,
    /// Slots whose key could not be built. Returned with every lookup.
    unkeyed: Unkeyed,
    /// For an index over a path into a document (`((doc->>'k'))`): the
    /// document column and the path. Its one key column is then a virtual
    /// one (see [`TableIndexes::path_column`]), whose value is the path's
    /// text, read out of the document.
    pub path: Option<(u32, Vec<crate::core::jsonb::Step>)>,
    /// What its row estimates are made from (`estimate`): counts of its
    /// changes, and a histogram of its keys. Nothing a lookup's answer reads.
    stats: estimate::Stats,
}

impl LiveIndex {
    pub fn new(decl: IndexDecl, columns: Vec<(u32, DbType)>, implicit: bool) -> LiveIndex {
        Self::new_in(decl, columns, implicit, None)
    }

    /// [`Self::new`], paged under `placement` when the residency is `hybrid`
    /// or `disk` (docs/disk-indexes.md). Without a placement (a table with no
    /// directory of its own) or when the store cannot be opened, in memory.
    pub fn new_in(
        decl: IndexDecl,
        columns: Vec<(u32, DbType)>,
        implicit: bool,
        placement: Option<&paged::Placement>,
    ) -> LiveIndex {
        let budgets = placement
            .filter(|_| paged::residency() != paged::Residency::Memory)
            .map(|p| (p, paged::Budgets::current()));
        Self::build(decl, columns, implicit, budgets)
    }

    /// A paged index under `placement` with `budgets` of its own, whatever
    /// the process's residency: for tests, which share one process and must
    /// not page each other's indexes.
    #[cfg(test)]
    pub(crate) fn new_paged(
        decl: IndexDecl,
        columns: Vec<(u32, DbType)>,
        placement: &paged::Placement,
        budgets: paged::Budgets,
    ) -> LiveIndex {
        let index = Self::build(decl, columns, false, Some((placement, budgets)));
        assert!(index.is_paged(), "the store must open");
        index
    }

    fn build(
        decl: IndexDecl,
        columns: Vec<(u32, DbType)>,
        implicit: bool,
        paged: Option<(&paged::Placement, paged::Budgets)>,
    ) -> LiveIndex {
        let present: Arc<RwLock<Vec<u64>>> = Arc::new(RwLock::new(Vec::new()));
        let paged = paged.and_then(|(placement, budgets)| {
            paged::PagedStore::open(placement, &decl.name, budgets, present.clone())
                .map_err(|e| log::error!("index {}: cannot page it, kept in memory: {e}", decl.name))
                .ok()
        });
        let data = match paged {
            Some(store) => Data::Paged(store),
            None => Self::memory_data(decl.method),
        };
        LiveIndex {
            decl,
            columns,
            implicit,
            data,
            present,
            unkeyed: Unkeyed::new(),
            path: None,
            stats: estimate::Stats::default(),
        }
    }

    /// Whether this index's entries live on disk.
    pub fn is_paged(&self) -> bool {
        matches!(self.data, Data::Paged(_))
    }

    /// A paged index's INDEX-section payload for a seal (phase 2): its
    /// entries written as one durable sealed run, and the reference to it
    /// with the unkeyed slots and presence words. `Ok(None)` for an index in
    /// memory, or when `cancelled` turned true midway.
    ///
    /// The bits are read before the run is written, as `for_each_sorted`
    /// reads them before its sweep; under the seal's gate nothing writes
    /// meanwhile either way.
    pub fn seal_run(&self, cancelled: &dyn Fn() -> bool) -> std::io::Result<Option<Vec<u8>>> {
        let Data::Paged(store) = &self.data else {
            return Ok(None);
        };
        let present = self.present.read().clone();
        let mut unkeyed = self.unkeyed.read().clone();
        unkeyed.sort_unstable();
        unkeyed.dedup();
        Ok(store
            .seal(cancelled)?
            .map(|run| paged::encode_run_ref(&run, &unkeyed, sorted::trimmed(&present))))
    }

    /// Takes a sealed run a snapshot names (phase 2): the presence bits and
    /// unkeyed slots first, then the run, the order a paged insert keeps.
    /// `Err` (the caller rebuilds) when `payload` is not a run reference, a
    /// slot or bit is past `n_slots`, or the run does not check out.
    pub fn adopt_run(&self, _proof: Proof<'_>, payload: &[u8], n_slots: u64) -> Result<(), String> {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "LiveIndex::adopt_run");
        let Data::Paged(store) = &self.data else {
            return Err("a run reference for an index kept in memory".to_string());
        };
        let (run, unkeyed, present) = paged::decode_run_ref(payload)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "not a run reference".to_string())?;
        if unkeyed.iter().any(|s| *s >= n_slots) {
            return Err("an unkeyed slot past the table's length".to_string());
        }
        if let Some(&last) = present.last() {
            let slot = (present.len() as u64 - 1) * 64 + 63 - last.leading_zeros() as u64;
            if last != 0 && slot >= n_slots {
                return Err("a presence bit past the table's length".to_string());
            }
        }
        {
            let mut held = self.unkeyed.write();
            held.extend(unkeyed);
            held.sort_unstable();
            held.dedup();
        }
        {
            let mut bits = self.present.write();
            if bits.len() < present.len() {
                bits.resize(present.len(), 0);
            }
            for (held, loaded) in bits.iter_mut().zip(&present) {
                *held |= *loaded;
            }
        }
        store.adopt(&run).map_err(|e| e.to_string())
    }

    /// Bytes of runs on disk and how many, for a paged index.
    pub fn paged_disk(&self) -> Option<(u64, usize)> {
        match &self.data {
            Data::Paged(store) => Some(store.disk()),
            _ => None,
        }
    }

    fn memory_data(method: Method) -> Data {
        match method {
            Method::BTree => Data::BTree(Tree::new()),
            // An inverted index is a `gin::GinIndex`, never one of these;
            // `for_schema` routes it there. A hash is the harmless reading.
            Method::Hash | Method::GinOps | Method::GinPathOps | Method::GinTsvector { .. } | Method::GinTrgm | Method::Ann { .. } => Data::Hash(
                (0..HASH_SHARDS)
                    .map(|_| RwLock::new(HashMap::with_hasher(RandomState::new())))
                    .collect(),
                RandomState::new(),
            ),
        }
    }

    /// An index over `doc->>'path'`: one virtual `STRING` key column,
    /// `virtual_column`, read out of the document in `document_column`.
    pub fn over_path(
        decl: IndexDecl,
        virtual_column: u32,
        document_column: u32,
        steps: Vec<crate::core::jsonb::Step>,
    ) -> LiveIndex {
        Self::over_path_in(decl, virtual_column, document_column, steps, None)
    }

    /// [`Self::over_path`], paged under `placement` as [`Self::new_in`] is.
    pub fn over_path_in(
        decl: IndexDecl,
        virtual_column: u32,
        document_column: u32,
        steps: Vec<crate::core::jsonb::Step>,
        placement: Option<&paged::Placement>,
    ) -> LiveIndex {
        let mut index = LiveIndex::new_in(decl, vec![(virtual_column, DbType::STRING)], false, placement);
        index.path = Some((document_column, steps));
        index
    }

    pub fn method(&self) -> Method {
        self.decl.method
    }

    pub fn leading(&self) -> u32 {
        self.columns[0].0
    }

    /// The key for a version, from a lookup of its column bytes.
    pub fn key_of<'a>(&self, get: impl Fn(u32) -> Option<&'a [u8]>) -> Option<KeyBuf> {
        if let Some((document, steps)) = &self.path {
            // `->>` of a missing path, or of a JSON null, is SQL NULL, which
            // no comparison matches. It is kept under an empty key rather than
            // as unkeyed: a range from below may return it, an equality never
            // asks for it, and either way it is rechecked.
            let text = get(*document)
                .and_then(|doc| crate::core::jsonb::get_path(doc, steps))
                .and_then(crate::core::jsonb::as_text);
            let Some(text) = text else {
                return Some(KeyBuf::new());
            };
            let mut out = Vec::with_capacity(text.len() + 2);
            key::encode_ordered(&DbType::STRING, text.as_bytes(), true, &mut out)?;
            return Some(KeyBuf::from_vec(out));
        }
        self.key_of_values(get)
    }

    /// The key for values given per key column, as the planner has them from
    /// a predicate. For a path index that is the path's text under its
    /// virtual column, not a document: reading it through [`Self::key_of`]
    /// would find no document and look up the empty key that `NULL` paths
    /// are kept under, missing every row with a value.
    pub fn key_of_values<'a>(&self, get: impl Fn(u32) -> Option<&'a [u8]>) -> Option<KeyBuf> {
        let mut out = Vec::with_capacity(24);
        let n = self.columns.len();
        for (i, (wo, ty)) in self.columns.iter().enumerate() {
            let value = get(*wo)?;
            match self.decl.method {
                Method::BTree => key::encode_ordered(ty, value, i + 1 == n, &mut out)?,
                Method::Hash | Method::GinOps | Method::GinPathOps | Method::GinTsvector { .. } | Method::GinTrgm | Method::Ann { .. } => {
                    key::encode_canonical(ty, value, &mut out)?
                }
            }
        }
        Some(KeyBuf::from_vec(out))
    }

    pub fn key_of_row(&self, row: &RowWrite) -> Option<KeyBuf> {
        self.key_of(|wo| {
            row.columns_writing_data
                .iter()
                .find(|c| c.write_order == wo)
                .map(|c| c.data.into_slice())
        })
    }

    fn shard(&self, key: &[u8]) -> usize {
        match &self.data {
            Data::Hash(_, state) => (state.hash_one(key) as usize) % HASH_SHARDS,
            Data::BTree(_) | Data::Paged(_) => 0,
        }
    }

    fn set_present(&self, slot: u64, on: bool) {
        let w = (slot / 64) as usize;
        let mut bits = self.present.write();
        if bits.len() <= w {
            if !on {
                return;
            }
            bits.resize((w + 1).next_power_of_two(), 0);
        }
        if on {
            bits[w] |= 1 << (slot % 64);
        } else {
            bits[w] &= !(1 << (slot % 64));
        }
    }

    /// Whether this index holds an entry for `slot`.
    pub fn holds(&self, slot: u64) -> bool {
        let w = (slot / 64) as usize;
        self.present.read().get(w).is_some_and(|word| word & (1 << (slot % 64)) != 0)
    }

    /// Adds `slot` under `key`, or to the unkeyed list when there is no key.
    pub fn insert(&self, _proof: Proof<'_>, slot: u64, key: Option<KeyBuf>) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "LiveIndex::insert");
        match key {
            None => {
                let mut unkeyed = self.unkeyed.write();
                if !unkeyed.contains(&slot) {
                    unkeyed.push(slot);
                }
            }
            Some(key) => match &self.data {
                Data::BTree(tree) => {
                    let tag = tree.accel.tag(&key);
                    let mut map = tree.write();
                    let added = add_sorted(map.entry(key), slot);
                    map.applied = !added || tree.accel.listed(tag, slot);
                    drop(map);
                    self.stats.inserted();
                }
                Data::Hash(shards, _) => {
                    add_sorted(shards[self.shard(&key)].write().entry(key).or_default(), slot);
                }
                Data::Paged(store) => {
                    // The bit before the entry, the reverse of the maps: a
                    // merge drops the slots whose bit it reads clear, so an
                    // entry must never reach a run ahead of its bit
                    // (`paged`'s module docs).
                    self.set_present(slot, true);
                    store.insert(slot, key);
                }
            },
        }
        self.set_present(slot, true);
    }

    /// Removes `slot` from under `key`. Removing a pair that is not there is a
    /// no-op, which is what makes a late or repeated removal harmless.
    pub fn remove(&self, _proof: Proof<'_>, slot: u64, key: &[u8]) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "LiveIndex::remove");
        /// Whether the pair was there.
        fn drop_slot<M: MapLike>(map: &mut M, key: &[u8], slot: u64) -> bool {
            let (removed, empty) = match map.slots_mut(key) {
                Some(slots) => {
                    let removed = match slots.binary_search(&slot) {
                        Ok(at) => {
                            slots.remove(at);
                            true
                        }
                        Err(_) => false,
                    };
                    (removed, slots.is_empty())
                }
                None => (false, false),
            };
            if empty {
                map.drop_key(key);
            }
            removed
        }
        match &self.data {
            Data::BTree(tree) => {
                let mut map = tree.write();
                if drop_slot(&mut *map, key, slot) {
                    tree.accel.unlisted(tree.accel.tag(key), slot);
                }
                map.applied = true;
                drop(map);
                self.stats.removed();
            }
            Data::Hash(shards, _) => {
                drop_slot(&mut *shards[self.shard(key)].write(), key, slot);
            }
            Data::Paged(store) => store.remove(slot, key),
        }
    }

    /// Forgets a slot that is gone for everyone: under `key` (read back from
    /// the row before its space was freed) and from the unkeyed list.
    pub fn forget(&self, proof: Proof<'_>, slot: u64, key: Option<&[u8]>) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "LiveIndex::forget");
        if let Some(key) = key {
            self.remove(proof, slot, key);
        }
        self.unkeyed.write().retain(|s| *s != slot);
        self.set_present(slot, false);
    }

    /// [`Self::forget`] of many slots, in one pass over each key's list and
    /// over the unkeyed one. Slot by slot, each moved the rest of its list
    /// along: a partition of millions of rows under few keys was busy for
    /// minutes after its rows were deleted, and its readers waited.
    pub fn forget_many(&self, proof: Proof<'_>, mut gone: Vec<(Option<KeyBuf>, u64)>) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "LiveIndex::forget_many");
        /// Takes `gone`, ascending, out of `slots`; the ones that were there.
        fn take(slots: &mut Slots, gone: &[(Option<KeyBuf>, u64)], mut taken: impl FnMut(u64)) {
            let mut at = 0;
            slots.retain(|slot| {
                while gone.get(at).is_some_and(|(_, g)| *g < *slot) {
                    at += 1;
                }
                let found = gone.get(at).is_some_and(|(_, g)| *g == *slot);
                if found {
                    taken(*slot);
                }
                !found
            });
        }
        gone.sort_unstable();
        for same in gone.chunk_by(|a, b| a.0 == b.0) {
            let Some(key) = &same[0].0 else { continue };
            if same.len() == 1 || self.is_paged() {
                same.iter().for_each(|(_, slot)| self.remove(proof, *slot, key));
                continue;
            }
            match &self.data {
                Data::BTree(tree) => {
                    let tag = tree.accel.tag(key);
                    let mut map = tree.write();
                    let empty = map.slots_mut(key).is_some_and(|slots| {
                        take(slots, same, |slot| tree.accel.unlisted(tag, slot));
                        slots.is_empty()
                    });
                    if empty {
                        map.drop_key(key);
                    }
                    map.applied = true;
                    drop(map);
                    same.iter().for_each(|_| self.stats.removed());
                }
                Data::Hash(shards, _) => {
                    let mut map = shards[self.shard(key)].write();
                    let empty = map.slots_mut(key).is_some_and(|slots| {
                        take(slots, same, |_| ());
                        slots.is_empty()
                    });
                    if empty {
                        map.drop_key(key);
                    }
                }
                Data::Paged(_) => unreachable!("removed one by one above"),
            }
        }
        let mut slots: Vec<u64> = gone.into_iter().map(|(_, slot)| slot).collect();
        slots.sort_unstable();
        if !self.unkeyed.is_empty() {
            self.unkeyed.write().retain(|s| slots.binary_search(s).is_err());
        }
        for slot in slots {
            self.set_present(slot, false);
        }
    }

    pub fn clear(&self, _proof: Proof<'_>) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "LiveIndex::clear");
        match &self.data {
            Data::BTree(map) => map.write().clear(),
            Data::Hash(shards, _) => shards.iter().for_each(|s| s.write().clear()),
            Data::Paged(store) => store.clear(),
        }
        self.stats.reset();
        self.present.write().clear();
        self.unkeyed.write().clear();
    }

    /// Distinct keys held, and entries (slots) under them.
    pub fn sizes(&self) -> (usize, usize) {
        match &self.data {
            Data::BTree(map) => {
                let map = map.read();
                (map.len(), map.values().map(|s| s.len()).sum())
            }
            Data::Hash(shards, _) => shards.iter().fold((0, 0), |(k, e), s| {
                let s = s.read();
                (k + s.len(), e + s.values().map(|v| v.len()).sum::<usize>())
            }),
            // An upper bound: a key or slot may sit in more than one run.
            Data::Paged(store) => store.sizes(),
        }
    }

    /// Every entry, then the unkeyed slots, then the presence bits, as one
    /// sorted stream (hook C3, see [`sorted`]): what a snapshot's INDEX
    /// section holds. Stops at the first error `f` returns, and returns it.
    ///
    /// A superset, never a subset: nothing is filtered by the presence bit,
    /// so the entries of a slot forgotten without its key go out too, as a
    /// lookup returns them too.
    ///
    /// The presence bits are read **before** the entries are swept, though
    /// they go out last. `insert` lists a slot's entry before it sets the
    /// slot's bit, so every slot whose bit the stream carries had its entry
    /// listed before the sweep began, and the sweep finds it: a loaded index
    /// never holds a slot it cannot find. Read after the sweep, the bits
    /// would also carry a slot inserted under a key the sweep had already
    /// passed, held and listed nowhere. That much no longer depends on the
    /// seal's gate; a slot inserted during the sweep goes out with its bit
    /// clear, and its entry if the sweep reached it, which is a superset too.
    ///
    /// The read lock is held for one block of [`sorted::SORTED_BLOCK`]
    /// entries at a time, never across `f`. So the stream is one state of
    /// the index only while nothing writes it, which is what a seal
    /// guarantees: it captures under a gate no ticket holds, and a ticket
    /// taken meanwhile cancels the capture (docs/persistent-indexes.md §3).
    /// An in-place move during the sweep (the new key behind it, the old
    /// one ahead) can still leave a slot listed under neither, so a capture
    /// that a write overlapped is never published.
    pub fn for_each_sorted<E>(&self, mut f: impl FnMut(Sorted<'_, &[u8]>) -> Result<(), E>) -> Result<(), E> {
        // Before the sweep: see above.
        let present = self.present.read().clone();
        match &self.data {
            Data::BTree(map) => {
                // Each block resumes after the last key of the one before,
                // so it holds no position a writer could move.
                let mut block: Vec<(KeyBuf, Slots)> = Vec::with_capacity(sorted::SORTED_BLOCK);
                let mut after: Option<KeyBuf> = None;
                loop {
                    block.clear();
                    let from = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                    block.extend(
                        map.read()
                            .range(from, Bound::Unbounded)
                            .take(sorted::SORTED_BLOCK)
                            .map(|(key, slots)| (key.clone(), slots.clone())),
                    );
                    for (key, slots) in &block {
                        f(Sorted::Entry(key, slots))?;
                    }
                    if block.len() < sorted::SORTED_BLOCK {
                        break;
                    }
                    after = block.pop().map(|(key, _)| key);
                }
            }
            Data::Hash(shards, _) => {
                // A hash map has no order, so the keys are gathered and
                // sorted by their bytes, which the per-process hasher never
                // reaches. A key gone since the sweep is skipped.
                let mut keys: Vec<KeyBuf> = Vec::new();
                for shard in shards.iter() {
                    keys.extend(shard.read().keys().cloned());
                }
                keys.sort_unstable();
                let mut block: Vec<(&KeyBuf, Slots)> = Vec::with_capacity(sorted::SORTED_BLOCK);
                for chunk in keys.chunks(sorted::SORTED_BLOCK) {
                    block.clear();
                    for key in chunk {
                        if let Some(slots) = shards[self.shard(key)].read().get(key) {
                            block.push((key, slots.clone()));
                        }
                    }
                    for (key, slots) in &block {
                        f(Sorted::Entry(key, slots))?;
                    }
                }
            }
            Data::Paged(store) => {
                // Merged across every source, a superset like the maps'. A
                // read that fails ends the stream before its closing parts,
                // which a `SortedLoad` refuses as truncated: a partial
                // stream can never pass for a whole one.
                let mut stopped: Option<E> = None;
                let read = store.for_each_key(false, |key, slots| {
                    f(Sorted::Entry(key, slots)).map_err(|e| {
                        stopped = Some(e);
                        std::io::Error::other("stopped")
                    })
                });
                if let Some(e) = stopped {
                    return Err(e);
                }
                if let Err(e) = read {
                    log::error!("index {}: reading its runs: {e}; the stream ends short", self.decl.name);
                    return Ok(());
                }
            }
        }
        // Distinct already (`insert` checks), but in arrival order.
        let mut unkeyed = self.unkeyed.read().clone();
        unkeyed.sort_unstable();
        unkeyed.dedup();
        f(Sorted::Unkeyed(&unkeyed))?;
        f(Sorted::Present(sorted::trimmed(&present)))
    }

    /// Builds this index from a sorted stream (hook C9, see [`sorted`]): a
    /// snapshot's INDEX section, as [`Self::for_each_sorted`] gave it. The
    /// stream was checked as it arrived and is checked complete here, before
    /// anything is touched, so a refused one leaves the index as it was,
    /// never part loaded; the caller then rebuilds from rows.
    ///
    /// Entries go in before the presence bits, as `insert` orders them. The
    /// unkeyed slots and presence bits are restored as captured, never
    /// inferred from the entries: a slot forgotten without its key is listed
    /// and not held, and vacuum's `holds` must keep reading it so.
    ///
    /// A superset, never a subset: the load adds and removes nothing. Into
    /// the empty index an open builds, that is the snapshot. Beside a write
    /// that got in first (one can, during a scan-only partition's deferred
    /// load on a `Dirty` word: `index_store::load`'s module docs) it is the
    /// union, which lists every version either did.
    pub fn load_sorted(&self, proof: Proof<'_>, stream: sorted::SortedLoad<KeyBuf>) -> Result<(), sorted::SortedReject> {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "LiveIndex::load_sorted");
        let (segments, unkeyed, present) = stream.into_segments()?;
        if let Data::Paged(store) = &self.data {
            let entries: Vec<(KeyBuf, Slots)> = segments.into_iter().flatten().collect();
            // Bits and unkeyed slots first, then the entries as a run: the
            // order `insert` keeps for a paged index (`paged`'s module docs).
            {
                let mut held = self.unkeyed.write();
                held.extend(unkeyed);
                held.sort_unstable();
                held.dedup();
            }
            {
                let mut bits = self.present.write();
                if bits.len() < present.len() {
                    bits.resize(present.len(), 0);
                }
                for (held, loaded) in bits.iter_mut().zip(&present) {
                    *held |= *loaded;
                }
            }
            if let Err(e) = store.load(entries) {
                // The caller treats a refused load as "rebuild from rows".
                log::error!("index {}: writing its loaded entries: {e}", self.decl.name);
                return Err(sorted::SortedReject::Truncated);
            }
            return Ok(());
        }
        match &self.data {
            Data::BTree(map) => {
                let mut map = map.write();
                if map.is_empty() {
                    // In key order already, as runs: a shard from each, built
                    // in parallel, each from its decoded vector itself.
                    *map = Ranged::from_runs(segments, install_workers());
                } else {
                    for (key, listed) in segments.into_iter().flatten() {
                        merge_sorted(map.entry(key), listed);
                    }
                }
                self.stats.reset();
            }
            Data::Hash(shards, _) => {
                // Dealt out to the shards first, so each is locked once, and
                // the shards then filled in parallel: they share nothing, and
                // filling 64 of them one after another was the slowest part of
                // a load (the hash section's install, 0.14 s for 1.5M keys).
                let workers = install_workers();
                // Hashed and dealt on every worker, each taking whole runs
                // into buckets of its own sized from its own count (dealing
                // 1.5M entries on one thread was the install's serial half),
                // then each shard filled from every worker's bucket for it.
                // One run (a version 1 section, or one chunk) is hashed in
                // pieces and dealt on one thread: its entries cannot be moved
                // from on several without copying the run apart first.
                let mut runs = segments;
                let groups: Vec<Vec<Vec<(KeyBuf, Slots)>>> = if runs.len() > 1 && workers > 1 {
                    let total: usize = runs.iter().map(Vec::len).sum();
                    let target = total.div_ceil(workers).max(1);
                    let mut groups: Vec<Vec<Vec<(KeyBuf, Slots)>>> = vec![Vec::new()];
                    let mut in_group = 0usize;
                    for run in runs.drain(..) {
                        if in_group >= target {
                            groups.push(Vec::new());
                            in_group = 0;
                        }
                        in_group += run.len();
                        groups.last_mut().expect("a group").push(run);
                    }
                    groups
                } else {
                    vec![runs]
                };
                let deal = |group: Vec<Vec<(KeyBuf, Slots)>>, parallel_hash: bool| -> Vec<Vec<(KeyBuf, Slots)>> {
                    let mut shard_of: Vec<Vec<u8>> = group.iter().map(|r| vec![0u8; r.len()]).collect();
                    let hash = |pieces: &mut [(&[(KeyBuf, Slots)], &mut [u8])]| {
                        for (part, out) in pieces.iter_mut() {
                            for ((key, _), at) in part.iter().zip(out.iter_mut()) {
                                *at = self.shard(key) as u8;
                            }
                        }
                    };
                    {
                        let total: usize = group.iter().map(Vec::len).sum();
                        let step = if parallel_hash { total.div_ceil(workers).max(4096) } else { usize::MAX };
                        let mut pieces: Vec<(&[(KeyBuf, Slots)], &mut [u8])> = Vec::new();
                        for (run, out) in group.iter().zip(shard_of.iter_mut()) {
                            pieces.extend(run.chunks(step.min(run.len().max(1))).zip(out.chunks_mut(step.min(run.len().max(1)))));
                        }
                        if !parallel_hash || pieces.len() <= 1 {
                            hash(&mut pieces);
                        } else {
                            let per = pieces.len().div_ceil(workers);
                            std::thread::scope(|scope| {
                                for piece in pieces.chunks_mut(per) {
                                    scope.spawn(move || hash(piece));
                                }
                            });
                        }
                    }
                    let mut sizes = [0usize; HASH_SHARDS];
                    for &at in shard_of.iter().flatten() {
                        sizes[at as usize] += 1;
                    }
                    let mut dealt: Vec<Vec<(KeyBuf, Slots)>> = sizes.iter().map(|&n| Vec::with_capacity(n)).collect();
                    for (run, ids) in group.into_iter().zip(shard_of) {
                        for (entry, at) in run.into_iter().zip(ids) {
                            dealt[at as usize].push(entry);
                        }
                    }
                    dealt
                };
                // Per group, then turned into per shard: bucket `s` of every
                // group, for the worker that fills shard `s`.
                let per_group: Vec<Vec<Vec<(KeyBuf, Slots)>>> = if groups.len() == 1 {
                    let group = groups.into_iter().next().expect("a group");
                    vec![deal(group, workers > 1)]
                } else {
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = groups.into_iter().map(|g| scope.spawn(move || deal(g, false))).collect();
                        handles.into_iter().map(|h| h.join().expect("a hash deal panicked")).collect()
                    })
                };
                let mut by_shard: Vec<Vec<Vec<(KeyBuf, Slots)>>> = (0..HASH_SHARDS).map(|_| Vec::new()).collect();
                for buckets in per_group {
                    for (s, bucket) in buckets.into_iter().enumerate() {
                        if !bucket.is_empty() {
                            by_shard[s].push(bucket);
                        }
                    }
                }
                let fill = |pairs: &mut [(&RwLock<HashMap<KeyBuf, Slots, RandomState>>, Vec<Vec<(KeyBuf, Slots)>>)]| {
                    for (shard, parts) in pairs.iter_mut() {
                        let parts = std::mem::take(parts);
                        let mut shard = shard.write();
                        shard.reserve(parts.iter().map(Vec::len).sum());
                        for (key, listed) in parts.into_iter().flatten() {
                            merge_sorted(shard.entry(key).or_default(), listed);
                        }
                    }
                };
                let mut pairs: Vec<_> = shards.iter().zip(by_shard).collect();
                if workers == 1 {
                    fill(&mut pairs);
                } else {
                    std::thread::scope(|scope| {
                        for run in pairs.chunks_mut(HASH_SHARDS.div_ceil(workers)) {
                            scope.spawn(move || fill(run));
                        }
                    });
                }
            }
            Data::Paged(_) => unreachable!("loaded above"),
        }
        {
            let mut held = self.unkeyed.write();
            if held.is_empty() {
                *held = unkeyed;
            } else {
                held.extend(unkeyed);
                held.sort_unstable();
                held.dedup();
            }
        }
        let mut bits = self.present.write();
        if bits.len() < present.len() {
            bits.resize(present.len(), 0);
        }
        for (held, loaded) in bits.iter_mut().zip(&present) {
            *held |= *loaded;
        }
        Ok(())
    }

    /// Appends the slots under exactly `key`. `false` when `cap` was exceeded.
    fn lookup_eq(&self, key: &[u8], out: &mut Vec<u64>, cap: usize) -> bool {
        // Measured before copying: a common key (`status = 'shipped'`) lists
        // a fifth of the table, and copying it only to find it over `cap`
        // cost more than the scan the answer was meant to save.
        let mut take = |slots: Option<&Slots>| match slots {
            Some(slots) if out.len() + slots.len() > cap => false,
            Some(slots) => {
                out.extend_from_slice(slots);
                true
            }
            None => out.len() <= cap,
        };
        match &self.data {
            Data::BTree(map) => take(map.read().get(key)),
            Data::Hash(shards, _) => take(shards[self.shard(key)].read().get(key)),
            // A read that fails is "over the cap": the planner then answers
            // without this index, by a scan, never with a short list.
            Data::Paged(store) => store
                .collect(Bound::Included(key), Bound::Included(key), out, cap)
                .unwrap_or_else(|e| {
                    log::error!("index {}: {e}; answering without it", self.decl.name);
                    false
                }),
        }
    }

    /// Appends the slots with keys in a range (B-tree only). `false` when `cap`
    /// was exceeded or the index is not ordered.
    fn lookup_range(&self, lo: Bound<&[u8]>, hi: Bound<&[u8]>, out: &mut Vec<u64>, cap: usize) -> bool {
        let map = match &self.data {
            Data::BTree(map) => map,
            // Ordered only for a B-tree; a hash's run order is its key bytes,
            // which bound nothing.
            Data::Paged(store) if self.decl.method == Method::BTree => {
                return store.collect(lo, hi, out, cap).unwrap_or_else(|e| {
                    log::error!("index {}: {e}; answering without it", self.decl.name);
                    false
                });
            }
            _ => return false,
        };
        // An inverted or empty range is legitimately empty: `BTreeMap::range`
        // panics on one, so it is answered here.
        if let (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h)) = (lo, hi) {
            if l > h || (l == h && (matches!(lo, Bound::Excluded(_)) || matches!(hi, Bound::Excluded(_)))) {
                return true;
            }
        }
        let map = map.read();
        for (_, slots) in map.range(lo, hi) {
            out.extend_from_slice(slots);
            if out.len() > cap {
                return false;
            }
        }
        true
    }

    /// Of `among` (sorted, distinct), the slots this index lists under a key
    /// of the range, or under no key: what a row matching the range can be
    /// at. In no order. `None` for an index that is not an in-memory B-tree,
    /// or once the range has listed more than `limit` slots.
    fn listed_among(&self, lo: Bound<&[u8]>, hi: Bound<&[u8]>, among: &[u64], limit: usize) -> Option<Vec<u64>> {
        let Data::BTree(map) = &self.data else { return None };
        let among = Among::of(among);
        let mut kept = Vec::new();
        if let (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h)) = (lo, hi)
            && (l > h || (l == h && (matches!(lo, Bound::Excluded(_)) || matches!(hi, Bound::Excluded(_)))))
        {
            // An empty range lists nothing under a key.
        } else {
            let map = map.read();
            let mut walked = 0usize;
            for (_, slots) in map.range(lo, hi) {
                walked += slots.len();
                if walked > limit {
                    return None;
                }
                kept.extend(slots.iter().filter(|slot| among.holds(**slot)));
            }
        }
        kept.extend(self.unkeyed.read().iter().filter(|slot| among.holds(**slot)));
        Some(kept)
    }

    /// Every slot that may hold exactly `key`: those under it, and the
    /// unkeyed ones.
    pub fn slots_for_key(&self, key: &[u8]) -> Vec<u64> {
        self.try_slots_for_key(key)
            .unwrap_or_else(|| panic!("index {}: its runs could not be read", self.decl.name))
    }

    /// [`Self::slots_for_key`], or `None` when a paged index's runs could not
    /// be read: the caller must then answer without the index (a UNIQUE
    /// check by scan), never from a short list.
    pub fn try_slots_for_key(&self, key: &[u8]) -> Option<Vec<u64>> {
        let mut out = Vec::new();
        if let Data::Paged(store) = &self.data {
            out = store
                .posting(key)
                .map_err(|e| log::error!("index {}: {e}; answering without it", self.decl.name))
                .ok()?;
        } else {
            self.lookup_eq(key, &mut out, usize::MAX);
        }
        self.append_unkeyed(&mut out);
        out.sort_unstable();
        out.dedup();
        Some(out)
    }

    /// [`Self::try_slots_for_key`] for a key expected to list a few slots (a
    /// unique index's), into `out` with nothing allocated for them: every
    /// slot that may hold exactly `key`, in no order, a slot possibly twice.
    /// `false`, `out` unspecified, when the answer is not certain (a paged
    /// index whose runs could not be read): the caller answers another way.
    pub(crate) fn point_slots(&self, key: &[u8], out: &mut SmallVec<[u64; 8]>) -> bool {
        match &self.data {
            Data::BTree(tree) => tree.point(key, out),
            Data::Hash(shards, _) => {
                if let Some(slots) = shards[self.shard(key)].read().get(key) {
                    out.extend_from_slice(slots);
                }
            }
            Data::Paged(store) => match store.point(key, out) {
                Ok(()) => {}
                Err(e) => {
                    log::error!("index {}: {e}; answering without it", self.decl.name);
                    return false;
                }
            },
        }
        if !self.unkeyed.is_empty() {
            out.extend_from_slice(&self.unkeyed.read());
        }
        true
    }

    fn append_unkeyed(&self, out: &mut Vec<u64>) {
        out.extend_from_slice(&self.unkeyed.read());
    }

    /// How many slots are listed under `key`, without reading them.
    fn listed_under(&self, key: &[u8]) -> usize {
        match &self.data {
            Data::BTree(map) => map.read().get(key).map_or(0, |s| s.len()),
            Data::Hash(shards, _) => shards[self.shard(key)].read().get(key).map_or(0, |s| s.len()),
            // An upper bound; a failed read reads as "too many to use".
            Data::Paged(store) => store.listed_under(key).unwrap_or(usize::MAX),
        }
    }

    /// Keeps the candidates that may hold exactly `key`: those listed under
    /// it, and the unkeyed ones. `candidates` must be sorted and distinct.
    ///
    /// Both lists are sorted, so this walks them together, galloping ahead
    /// in the posting list: sequential reads, and a few thousand candidates
    /// against a list of a fifth of the table cost microseconds, never a
    /// random probe per candidate into megabytes. The index's lock is held
    /// only for that walk.
    fn retain_under(&self, key: &[u8], candidates: &mut Vec<u64>) {
        // Almost always empty; otherwise unsorted, so sorted once here.
        let unkeyed: Vec<u64> = {
            let unkeyed = self.unkeyed.read();
            let mut copy = unkeyed.clone();
            copy.sort_unstable();
            copy
        };
        let keep = |slots: Option<&Slots>, candidates: &mut Vec<u64>| {
            let slots: &[u64] = slots.map_or(&[], |s| s.as_slice());
            let (mut at, mut at_unkeyed) = (0usize, 0usize);
            candidates.retain(|&c| {
                at = gallop_to(slots, at, c);
                if slots.get(at) == Some(&c) {
                    return true;
                }
                if unkeyed.is_empty() {
                    return false;
                }
                at_unkeyed = gallop_to(&unkeyed, at_unkeyed, c);
                unkeyed.get(at_unkeyed) == Some(&c)
            });
        };
        match &self.data {
            Data::BTree(map) => keep(map.read().get(key), candidates),
            Data::Hash(shards, _) => keep(shards[self.shard(key)].read().get(key), candidates),
            Data::Paged(store) => match store.posting(key) {
                Ok(listed) => keep(Some(&Slots::from_vec(listed)), candidates),
                // Narrowing nothing is a superset; a short list would not be.
                Err(e) => log::error!("index {}: {e}; not narrowing by it", self.decl.name),
            },
        }
    }
}

/// The first position at or after `from` whose value is not below `target`,
/// in a sorted slice: doubling steps from `from`, then a binary search
/// inside the last step. `O(log d)` for a distance `d`, so a sweep over
/// ascending targets reads the slice front to back once.
///
/// Correct only when every value before `from` is below `target`; the
/// pointer iterator's walk over a candidate list relies on the same rule.
pub(crate) fn gallop_to(sorted: &[u64], from: usize, target: u64) -> usize {
    if from >= sorted.len() || sorted[from] >= target {
        return from;
    }
    let mut step = 1;
    let mut lo = from;
    while lo + step < sorted.len() && sorted[lo + step] < target {
        lo += step;
        step *= 2;
    }
    let hi = (lo + step).min(sorted.len());
    lo + 1 + sorted[lo + 1..hi].partition_point(|v| *v < target)
}

/// Adds `slot` to a posting list, which is kept sorted and distinct.
///
/// Sorted so that membership is a binary search: a duplicate check by scan
/// cost a list's length per insert, which made building an index on a
/// column of five values quadratic (a million rows, five lists of 200k), and
/// every later insert into it read 1.6 MB. Slots almost always arrive in
/// ascending order, a new version being appended, so the common case is a
/// push.
fn add_sorted(slots: &mut Slots, slot: u64) -> bool {
    match slots.last() {
        None => slots.push(slot),
        Some(&last) if last < slot => slots.push(slot),
        Some(_) => match slots.binary_search(&slot) {
            Err(at) => slots.insert(at, slot),
            // Listed already.
            Ok(_) => return false,
        },
    }
    true
}

/// Adds a loaded posting list, sorted and distinct, to the one already held
/// under its key, which stays sorted and distinct: taken whole when there is
/// none, which is every key of a load into an empty index.
fn merge_sorted(into: &mut Slots, listed: Slots) {
    if into.is_empty() {
        *into = listed;
    } else {
        for slot in listed {
            add_sorted(into, slot);
        }
    }
}

/// The install's worker threads.
fn install_workers() -> usize {
    crate::core::index_store::load::settings::cores().clamp(1, INSTALL_WORKERS)
}

/// A B-tree index's map, as one or more B-trees over disjoint key ranges:
/// `maps[i]` holds the keys from `bounds[i - 1]` (the first from the
/// lowest) up to, not including, `bounds[i]` (the last to the highest).
///
/// One map until a load: an index loaded from a snapshot section of
/// several chunks builds a shard from each chunk's run, all in parallel and
/// each in place (`BTreeMap`'s bulk build of 1.5M entries was the open's
/// floor, ~0.1 s on one thread, docs/persistent-indexes.md §4). The bounds
/// stay as the load set them; inserts after go to the shard their key
/// falls in, so the shards may grow unevenly, which costs nothing but
/// balance. Ordered reads chain the shards in order, so every reader sees
/// one ordered map.
#[derive(Debug)]
pub(crate) struct Ranged {
    bounds: Vec<KeyBuf>,
    maps: Vec<BTreeMap<KeyBuf, Slots>>,
}

impl Ranged {
    fn new() -> Ranged {
        Ranged { bounds: Vec::new(), maps: vec![BTreeMap::new()] }
    }

    /// The shard `key` falls in.
    fn at(&self, key: &[u8]) -> usize {
        self.bounds.partition_point(|b| b.as_slice() <= key)
    }

    /// Runs in strictly ascending key order, no key in two, as one sharded
    /// map: a shard per non-empty run, built on up to `workers` threads.
    fn from_runs(runs: Vec<Vec<(KeyBuf, Slots)>>, workers: usize) -> Ranged {
        let runs: Vec<Vec<(KeyBuf, Slots)>> = runs.into_iter().filter(|r| !r.is_empty()).collect();
        if runs.len() <= 1 {
            // `collect` over a vector's own `into_iter` reuses it.
            return Ranged { bounds: Vec::new(), maps: vec![runs.into_iter().flatten().collect()] };
        }
        let bounds: Vec<KeyBuf> = runs[1..].iter().map(|r| r[0].0.clone()).collect();
        let slots: Vec<parking_lot::Mutex<Option<Vec<(KeyBuf, Slots)>>>> =
            runs.into_iter().map(|r| parking_lot::Mutex::new(Some(r))).collect();
        let built: Vec<parking_lot::Mutex<Option<BTreeMap<KeyBuf, Slots>>>> =
            slots.iter().map(|_| parking_lot::Mutex::new(None)).collect();
        let next = std::sync::atomic::AtomicUsize::new(0);
        let work = || loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            let Some(run) = slots.get(i).and_then(|s| s.lock().take()) else { return };
            *built[i].lock() = Some(run.into_iter().collect());
        };
        std::thread::scope(|scope| {
            for _ in 0..workers.clamp(1, slots.len()) {
                scope.spawn(work);
            }
        });
        let maps = built.into_iter().map(|m| m.into_inner().expect("every run is built")).collect();
        Ranged { bounds, maps }
    }

    fn is_empty(&self) -> bool {
        self.maps.iter().all(BTreeMap::is_empty)
    }

    fn len(&self) -> usize {
        self.maps.iter().map(BTreeMap::len).sum()
    }

    fn values(&self) -> impl Iterator<Item = &Slots> {
        self.maps.iter().flat_map(BTreeMap::values)
    }

    fn get(&self, key: &[u8]) -> Option<&Slots> {
        self.maps[self.at(key)].get(key)
    }

    /// Every key and its slots, in key order.
    fn pairs(&self) -> impl Iterator<Item = (&KeyBuf, &Slots)> {
        self.maps.iter().flat_map(BTreeMap::iter)
    }

    /// The slots under `key`, an empty list put there first if it has none.
    fn entry(&mut self, key: KeyBuf) -> &mut Slots {
        let at = self.at(&key);
        self.maps[at].entry(key).or_default()
    }

    /// Back to one empty map.
    fn clear(&mut self) {
        *self = Ranged::new();
    }

    /// The entries with keys in `(lo, hi)`, in order, over every shard the
    /// range reaches. The bounds must make a range `BTreeMap::range` takes.
    fn range<'a>(&'a self, lo: Bound<&'a [u8]>, hi: Bound<&'a [u8]>) -> impl Iterator<Item = (&'a KeyBuf, &'a Slots)> + 'a {
        let first = match lo {
            Bound::Included(k) | Bound::Excluded(k) => self.at(k),
            Bound::Unbounded => 0,
        };
        let last = match hi {
            Bound::Included(k) | Bound::Excluded(k) => self.at(k),
            Bound::Unbounded => self.maps.len() - 1,
        };
        self.maps[first..=last.max(first)].iter().flat_map(move |m| m.range::<[u8], _>((lo, hi)))
    }

    /// [`Self::range`] from its high end down.
    fn range_rev<'a>(&'a self, lo: Bound<&'a [u8]>, hi: Bound<&'a [u8]>) -> impl Iterator<Item = (&'a KeyBuf, &'a Slots)> + 'a {
        let first = match lo {
            Bound::Included(k) | Bound::Excluded(k) => self.at(k),
            Bound::Unbounded => 0,
        };
        let last = match hi {
            Bound::Included(k) | Bound::Excluded(k) => self.at(k),
            Bound::Unbounded => self.maps.len() - 1,
        };
        self.maps[first..=last.max(first)].iter().rev().flat_map(move |m| m.range::<[u8], _>((lo, hi)).rev())
    }
}

impl MapLike for Ranged {
    fn slots_mut(&mut self, key: &[u8]) -> Option<&mut Slots> {
        let at = self.at(key);
        self.maps[at].get_mut(key)
    }
    fn drop_key(&mut self, key: &[u8]) {
        let at = self.at(key);
        self.maps[at].remove(key);
    }
}

/// The two maps behind an index, for the one operation they share.
trait MapLike {
    fn slots_mut(&mut self, key: &[u8]) -> Option<&mut Slots>;
    fn drop_key(&mut self, key: &[u8]);
}

impl MapLike for BTreeMap<KeyBuf, Slots> {
    fn slots_mut(&mut self, key: &[u8]) -> Option<&mut Slots> {
        self.get_mut(key)
    }
    fn drop_key(&mut self, key: &[u8]) {
        self.remove(key);
    }
}

impl MapLike for HashMap<KeyBuf, Slots, RandomState> {
    fn slots_mut(&mut self, key: &[u8]) -> Option<&mut Slots> {
        self.get_mut(key)
    }
    fn drop_key(&mut self, key: &[u8]) {
        self.remove(key);
    }
}

/// Byte bounds on a B-tree for an equality prefix and the constraints on
/// the column after it.
///
/// `prefix` is the encoding of the first `k` columns, each fixed by an
/// equality. Every component encoding is prefix-free (fixed width, or a
/// terminated string), so the keys holding those `k` values are exactly the
/// keys that start with `prefix`, and the bounds on column `k` are its own
/// bounds with `prefix` in front.
struct LeadingRange {
    prefix: Vec<u8>,
    lo: Option<(Vec<u8>, bool)>, // (bytes, inclusive)
    hi: Option<(Vec<u8>, bool)>,
}

/// The encodings a leading-column value bounds a composite key with.
///
/// Keys whose first component equals `v` are exactly those in
/// `[prefix_lo(v), prefix_hi(v))`. For a fixed-width type `prefix_lo` is the
/// encoding and `prefix_hi` its successor. For a string that is not the last
/// component, the encoding ends with the terminator `00 00`, and nothing with a
/// different first component falls between that and `… 00 01`.
fn prefix_bounds(ty: &DbType, v: &[u8], whole_key: bool) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let mut lo = Vec::new();
    key::encode_ordered(ty, v, whole_key, &mut lo)?;
    if whole_key {
        return Some((lo.clone(), None));
    }
    let hi = if *ty == DbType::STRING {
        let mut h = lo.clone();
        let n = h.len();
        h[n - 1] = 1; // terminator 00 00 -> 00 01
        Some(h)
    } else {
        key::prefix_successor(&lo)
    };
    Some((lo, hi))
}

impl LeadingRange {
    /// The keys that start with `prefix`: all of them when it is empty.
    fn within(prefix: Vec<u8>) -> Self {
        if prefix.is_empty() {
            return LeadingRange { prefix, lo: None, hi: None };
        }
        let hi = key::prefix_successor(&prefix).map(|h| (h, false));
        LeadingRange {
            lo: Some((prefix.clone(), true)),
            hi,
            prefix,
        }
    }

    /// Narrows by one predicate on the column after the prefix. `whole_key`
    /// is true when that column is the key's last, whose encoding is then
    /// not a prefix of anything longer.
    fn narrow(&mut self, ty: &DbType, p: &SargPredicate, whole_key: bool) -> Option<()> {
        let (plo, phi) = prefix_bounds(ty, &p.value, whole_key)?;
        let with_prefix = |b: Vec<u8>| {
            let mut out = Vec::with_capacity(self.prefix.len() + b.len());
            out.extend_from_slice(&self.prefix);
            out.extend_from_slice(&b);
            out
        };
        let plo = with_prefix(plo);
        let phi = phi.map(with_prefix);
        // For a whole key, "equal to v" is [enc, enc]; for a prefix,
        // [plo, phi) with phi exclusive (or unbounded).
        let (eq_lo, eq_hi): ((Vec<u8>, bool), Option<(Vec<u8>, bool)>) = if whole_key {
            ((plo.clone(), true), Some((plo.clone(), true)))
        } else {
            ((plo.clone(), true), phi.clone().map(|h| (h, false)))
        };
        match p.op {
            SargOp::Eq => {
                self.raise_lo(eq_lo);
                if let Some(h) = eq_hi {
                    self.lower_hi(h);
                }
            }
            SargOp::Ge => self.raise_lo(eq_lo),
            SargOp::Gt => {
                if whole_key {
                    self.raise_lo((plo, false));
                } else {
                    match phi {
                        Some(h) => self.raise_lo((h, true)),
                        // Nothing sorts above every key starting with `v`:
                        // the range is empty.
                        None => self.lower_hi((Vec::new(), false)),
                    }
                }
            }
            SargOp::Le => match eq_hi {
                Some(h) => self.lower_hi(h),
                None => {}
            },
            SargOp::Lt => self.lower_hi((plo, false)),
        }
        Some(())
    }

    fn raise_lo(&mut self, b: (Vec<u8>, bool)) {
        let replace = match &self.lo {
            None => true,
            Some((cur, inc)) => b.0 > *cur || (b.0 == *cur && *inc && !b.1),
        };
        if replace {
            self.lo = Some(b);
        }
    }

    fn lower_hi(&mut self, b: (Vec<u8>, bool)) {
        let replace = match &self.hi {
            None => true,
            Some((cur, inc)) => b.0 < *cur || (b.0 == *cur && *inc && !b.1),
        };
        if replace {
            self.hi = Some(b);
        }
    }

    fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        fn f(b: &Option<(Vec<u8>, bool)>) -> Bound<&[u8]> {
            match b {
                None => Bound::Unbounded,
                Some((v, true)) => Bound::Included(v.as_slice()),
                Some((v, false)) => Bound::Excluded(v.as_slice()),
            }
        }
        (f(&self.lo), f(&self.hi))
    }
}

/// Lookups an inverted index answered, and lookups a path index answered,
/// process-wide. For tests: an index that is never consulted is invisible in
/// query results by design.
pub static GIN_LOOKUPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static PATH_LOOKUPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Of `GIN_LOOKUPS`, those answered as a bitmap (see [`dense_cap`]).
pub static GIN_DENSE_LOOKUPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Lookups a B-tree or hash index over columns (not a path) answered. Test
/// builds only: it sits on every point lookup, and a process-wide counter
/// nothing reads would be one contended cache line per lookup.
#[cfg(test)]
pub static KEY_LOOKUPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
thread_local! {
    /// `KEY_LOOKUPS` counted on this thread only, so a test's check is not
    /// passed by another test's lookup landing in between.
    pub(crate) static KEY_LOOKUPS_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[inline(always)]
fn count_key_lookup() {
    #[cfg(test)]
    {
        KEY_LOOKUPS.fetch_add(1, Ordering::Relaxed);
        KEY_LOOKUPS_HERE.with(|n| n.set(n.get() + 1));
    }
}

/// The slots in both sorted, distinct lists.
pub fn intersect_sorted(a: &[u64], b: &[u64]) -> Vec<u64> {
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

/// The bytes a write holds for one column, if it writes it.
fn document_of(row: &RowWrite, column: u32) -> Option<&[u8]> {
    row.columns_writing_data
        .iter()
        .find(|c| c.write_order == column)
        .map(|c| c.data.into_slice())
}

/// Every index a table has, built or building.
pub struct TableIndexes {
    pub list: Vec<Arc<LiveIndex>>,
    /// Inverted indexes over document columns. Kept apart from `list`: they
    /// hold many keys per row, and nothing that asks `list` for a whole-key
    /// lookup (a uniqueness probe, an equality plan) may ever be answered by
    /// one.
    pub gin: Vec<Arc<gin::GinIndex>>,
    /// Set once the build that follows open (or compaction) has finished.
    /// Until then a lookup would miss rows the build has not reached, so
    /// queries do not ask, and scan instead.
    ///
    /// Bit 0 is that flag; the rest is the renumbering epoch, which
    /// [`TableIndexes::invalidate`] bumps when slot numbers start and stop
    /// changing. One word, so a build that read its epoch before a
    /// renumbering can never publish ready after it: see
    /// [`TableIndexes::set_ready_at`].
    state: AtomicU64,
}

/// A table's indexes, read-only: what a reader (the catalog views) is given,
/// so it never holds what the mutators are called on and never needs a proof
/// (`core::index_store::gate`).
#[derive(Clone, Copy)]
pub struct IndexView<'a> {
    indexes: &'a TableIndexes,
}

impl<'a> IndexView<'a> {
    /// The B-tree and hash indexes.
    pub fn list(&self) -> &'a [Arc<LiveIndex>] {
        &self.indexes.list
    }

    /// The inverted indexes.
    pub fn gin(&self) -> &'a [Arc<gin::GinIndex>] {
        &self.indexes.gin
    }

    /// See [`TableIndexes::is_ready`].
    pub fn is_ready(&self) -> bool {
        self.indexes.is_ready()
    }
}

/// The `write_order`s handed to the virtual key columns of path indexes,
/// counting down from here. No table has that many columns.
const FIRST_PATH_COLUMN: u32 = u32::MAX - 1;

impl TableIndexes {
    pub fn new(list: Vec<Arc<LiveIndex>>) -> TableIndexes {
        TableIndexes::with_gin(list, Vec::new())
    }

    pub fn with_gin(list: Vec<Arc<LiveIndex>>, gin: Vec<Arc<gin::GinIndex>>) -> TableIndexes {
        TableIndexes {
            list,
            gin,
            state: AtomicU64::new(0),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty() && self.gin.is_empty()
    }

    /// These indexes, read-only.
    pub fn view(&self) -> IndexView<'_> {
        IndexView { indexes: self }
    }

    /// How many indexes there are, of either kind.
    pub fn len(&self) -> usize {
        self.list.len() + self.gin.len()
    }

    /// What these indexes are, as one number a persisted snapshot records and
    /// is checked against: equal shapes key every row under equal entries.
    /// Reached through [`shape_of`], which builds the indexes from the same
    /// schema whose fields it passes, so the two cannot come from different
    /// schemas.
    ///
    /// Per index, in this order (which [`for_schema`] fixes, dedup survivor
    /// included): kind, method, uniqueness, implicitness, and per key column
    /// its `write_order`, type and NUMERIC scale; a path index's document
    /// column and steps; a gin index's column and operator class. Never a
    /// name, which keys nothing. `fields` gives the scales, which the planner
    /// encodes literals at. Frozen like the keys (`core::hash`), since it is
    /// persisted. Every struct is destructured whole: a new field does not
    /// compile until it is hashed here or excluded with its reason.
    fn shape_hash(&self, fields: &[SchemaField]) -> u64 {
        use crate::core::jsonb::{GinOpclass, Step};
        let method = |m: Method| match m {
            Method::BTree => 1u8,
            Method::Hash => 2,
            Method::GinOps => 3,
            Method::GinPathOps => 4,
            Method::GinTsvector { config } => config.method_code(),
            Method::GinTrgm => 7,
            Method::Ann { metric } => 8 + metric as u8,
        };
        // `state` is readiness and the renumbering epoch, not what is keyed.
        let TableIndexes { list, gin, state: _ } = self;
        let mut h = crate::core::hash::ItemFeed::new(0);
        h.u64_le(list.len() as u64);
        for index in list {
            // The entries themselves are not the shape; `decl.columns` is
            // `columns` without the types.
            let LiveIndex {
                decl,
                columns,
                implicit,
                path,
                data: _,
                present: _,
                unkeyed: _,
                stats: _,
            } = &**index;
            let IndexDecl {
                name: _,
                method: m,
                unique,
                columns: _,
                is_deleted: _,
            } = decl;
            h.u8(1);
            h.u8(method(*m));
            h.u8(*unique as u8);
            h.u8(*implicit as u8);
            h.u64_le(columns.len() as u64);
            for (wo, ty) in columns {
                h.u64_le(*wo as u64);
                h.u8(ty.to_byte());
                let scale = fields
                    .iter()
                    .find(|f| f.write_order as u32 == *wo && !f.is_deleted)
                    .and_then(|f| f.scale);
                match scale {
                    None => h.u8(0),
                    Some(s) => {
                        h.u8(1);
                        h.u64_le(s as u64);
                    }
                }
            }
            match path {
                None => h.u8(0),
                Some((document, steps)) => {
                    h.u8(1);
                    h.u64_le(*document as u64);
                    h.u64_le(steps.len() as u64);
                    for step in steps {
                        match step {
                            Step::Key(k) => {
                                h.u8(1);
                                h.u64_le(k.len() as u64);
                                h.bytes(k.as_bytes());
                            }
                            Step::Index(n) => {
                                h.u8(2);
                                h.i64_le(*n);
                            }
                            Step::Either(t) => {
                                h.u8(3);
                                h.u64_le(t.len() as u64);
                                h.bytes(t.as_bytes());
                            }
                        }
                    }
                }
            }
        }
        h.u64_le(gin.len() as u64);
        for g in gin {
            let (decl, column, opclass, text) = g.shape();
            // `decl.columns` is `[column]`, or a full-text index's columns,
            // which `text` carries.
            let IndexDecl {
                name: _,
                method: m,
                unique,
                columns: _,
                is_deleted: _,
            } = decl;
            h.u8(2);
            h.u8(method(*m));
            h.u8(*unique as u8);
            h.u64_le(column as u64);
            h.u8(match opclass {
                GinOpclass::Ops => 1,
                GinOpclass::PathOps => 2,
            });
            if let Some(gin::TextSource { config, columns, trigram, ann, stored_vector, elements }) = text {
                // How a row became lexemes is part of what the entries are:
                // a stemmer that moved one would leave a persisted index
                // missing rows, so its version is in the shape. A trigram
                // index is tagged apart and carries its own version; a
                // full-text index hashes as it did before there was one.
                // A stored-vector index is tagged apart, so every other
                // full-text index still hashes as it did before there was one.
                // An array index is tagged apart too.
                h.u8(if *elements {
                    7
                } else if *stored_vector {
                    6
                } else if *ann {
                    5
                } else if *trigram {
                    4
                } else {
                    3
                });
                h.u8(config.number());
                h.u64_le(if *elements {
                    crate::core::jsonb::ELEMENT_DERIVE_VERSION as u64
                } else if *ann {
                    crate::core::vector::ANN_DERIVE_VERSION as u64
                } else if *trigram {
                    crate::core::jsonb::TRIGRAM_DERIVE_VERSION as u64
                } else {
                    config.derive_version() as u64
                });
                h.u64_le(columns.len() as u64);
                for c in columns {
                    h.u64_le(*c as u64);
                }
            }
        }
        h.finish()
    }

    /// The virtual column a path index keys `doc->>…` under, when one
    /// indexes exactly this path of this document column.
    pub fn path_column(&self, document: u32, steps: &[crate::core::jsonb::Step]) -> Option<u32> {
        self.list.iter().find_map(|i| match &i.path {
            Some((d, s)) if *d == document && s.as_slice() == steps => Some(i.columns[0].0),
            _ => None,
        })
    }

    pub fn is_ready(&self) -> bool {
        self.state.load(Ordering::Acquire) & 1 == 1
    }

    pub fn set_ready(&self, _proof: Proof<'_>, ready: bool) {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "TableIndexes::set_ready");
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |s| Some((s & !1) | ready as u64));
    }

    /// The renumbering epoch. A build reads it before its first slot and
    /// publishes with [`TableIndexes::set_ready_at`].
    pub fn epoch(&self) -> u64 {
        self.state.load(Ordering::Acquire) >> 1
    }

    /// Marks the indexes unready and starts a new epoch, in one step. Called
    /// when slot numbers start changing (`Table::compact` phase 2) and again
    /// when they stop, so any build that overlapped the renumbering, or read
    /// its epoch before it, cannot mark ready a structure keyed by slots
    /// that moved. Returns the new epoch.
    pub fn invalidate(&self, _proof: Proof<'_>) -> u64 {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "TableIndexes::invalidate");
        let prev = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |s| Some(((s >> 1) + 1) << 1))
            .unwrap_or_else(|s| s);
        (prev >> 1) + 1
    }

    /// Marks ready, but only if the epoch is still `epoch`: no renumbering
    /// began or ended since the caller read it. Returns whether it did.
    pub fn set_ready_at(&self, _proof: Proof<'_>, epoch: u64) -> bool {
        crate::core::index_store::census::mutation(_proof, self as *const Self as usize, "TableIndexes::set_ready_at");
        // Before the indexes are published: a vector graph restored from
        // its file drops what no row confirmed, so no query walks it.
        if self.epoch() == epoch {
            for g in &self.gin {
                g.build_finished(_proof);
            }
        }
        self.state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |s| (s >> 1 == epoch).then_some(s | 1))
            .is_ok()
    }

    /// The index whose key is exactly these columns, in any order, once built.
    pub fn exact(&self, columns: &[u32]) -> Option<&Arc<LiveIndex>> {
        if !self.is_ready() {
            return None;
        }
        self.list.iter().find(|i| {
            i.columns.len() == columns.len() && columns.iter().all(|c| i.columns.iter().any(|(wo, _)| wo == c))
        })
    }

    /// Whether some index over stored columns has this column first, so a
    /// range of it is a run of that index's keys.
    pub fn leads(&self, write_order: u32) -> bool {
        self.list.iter().any(|i| i.path.is_none() && i.columns.first().is_some_and(|(wo, _)| *wo == write_order))
    }

    /// Whether any index can answer a predicate on this column.
    pub fn covers(&self, write_order: u32) -> bool {
        self.list.iter().any(|i| i.columns.iter().any(|(wo, _)| *wo == write_order))
    }

    /// Every column some index reads, for the fetch vacuum and the build use.
    /// A path index reads its document column, not its virtual one.
    pub fn columns(&self) -> Vec<u32> {
        let mut cols: Vec<u32> = self
            .list
            .iter()
            .flat_map(|i| match &i.path {
                Some((document, _)) => vec![*document],
                None => i.columns.iter().map(|c| c.0).collect(),
            })
            .chain(self.gin.iter().flat_map(|g| match &g.text {
                Some(source) => source.columns.clone(),
                None => vec![g.column],
            }))
            .collect();
        cols.sort_unstable();
        cols.dedup();
        cols
    }

    /// Indexes a freshly written version.
    pub fn on_insert(&self, proof: Proof<'_>, slot: u64, row: &RowWrite) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::on_insert");
        for index in &self.list {
            index.insert(proof, slot, index.key_of_row(row));
        }
        for g in &self.gin {
            g.insert_from(proof, slot, &|c| document_of(row, c));
        }
    }

    /// Indexes a version read back from the table (the build).
    pub fn index_row<'a>(
        &self,
        proof: Proof<'_>,
        slot: u64,
        get: &dyn Fn(u32) -> Option<&'a [u8]>,
    ) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::index_row");
        for index in &self.list {
            index.insert(proof, slot, index.key_of(get));
        }
        for g in &self.gin {
            g.insert_from(proof, slot, get);
        }
    }

    /// A version whose columns could not be read: a candidate everywhere.
    pub fn index_unreadable(&self, proof: Proof<'_>, slot: u64) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::index_unreadable");
        for index in &self.list {
            index.insert(proof, slot, None);
        }
        for g in &self.gin {
            g.insert(proof, slot, None);
        }
    }

    /// The keys a version has, one per index, for removing later.
    pub fn keys_of(&self, row: &RowWrite) -> Vec<Option<KeyBuf>> {
        self.list.iter().map(|i| i.key_of_row(row)).collect()
    }

    /// An in-place overwrite, now durable: the slot moves from its old keys
    /// to its new ones.
    pub fn on_replace(&self, proof: Proof<'_>, slot: u64, old: &[Option<KeyBuf>], row: &RowWrite) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::on_replace");
        for (i, index) in self.list.iter().enumerate() {
            let new = index.key_of_row(row);
            let old = old.get(i).cloned().flatten();
            if old.as_deref() != new.as_deref() {
                index.insert(proof, slot, new);
                if let Some(old) = old {
                    index.remove(proof, slot, &old);
                }
            } else {
                index.insert(proof, slot, new);
            }
        }
        // The new document's items are added; the old ones stay, a stale
        // candidate rather than a missed row (see `gin`).
        for g in &self.gin {
            g.insert_from(proof, slot, &|c| document_of(row, c));
        }
    }

    /// Whether any index holds this slot (vacuum asks, per reclaimable slot).
    pub fn holds(&self, slot: u64) -> bool {
        self.list.iter().any(|i| i.holds(slot)) || self.gin.iter().any(|g| g.holds(slot))
    }

    /// Forgets a reclaimed slot, given its column bytes read back from the row
    /// (or `None` when they could not be read, which removes only what needs
    /// no key).
    pub fn forget<'a>(
        &self,
        proof: Proof<'_>,
        slot: u64,
        get: Option<&dyn Fn(u32) -> Option<&'a [u8]>>,
    ) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::forget");
        for index in &self.list {
            let key = get.and_then(|g| index.key_of(g));
            index.forget(proof, slot, key.as_deref());
        }
        for g in &self.gin {
            g.forget(proof, slot);
        }
    }

    /// The key `slot`'s row has in each index but the GIN ones, added to
    /// `gone`, one list per index: for [`Self::forget_many`].
    pub(crate) fn note_gone<'a>(
        &self,
        gone: &mut Vec<Vec<(Option<KeyBuf>, u64)>>,
        slot: u64,
        get: Option<&dyn Fn(u32) -> Option<&'a [u8]>>,
    ) {
        gone.resize_with(self.list.len(), Vec::new);
        for (index, gone) in self.list.iter().zip(gone) {
            gone.push((get.and_then(|g| index.key_of(g)), slot));
        }
    }

    /// [`Self::forget`] of the reclaimed `slots`, whose keys were noted in
    /// `gone` ([`Self::note_gone`]).
    pub(crate) fn forget_many(&self, proof: Proof<'_>, slots: &[u64], gone: Vec<Vec<(Option<KeyBuf>, u64)>>) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::forget_many");
        for (index, gone) in self.list.iter().zip(gone) {
            index.forget_many(proof, gone);
        }
        for g in &self.gin {
            g.forget_unkeyed(proof, slots);
            slots.iter().for_each(|slot| g.forget(proof, *slot));
        }
    }

    pub fn clear(&self, proof: Proof<'_>) {
        crate::core::index_store::census::mutation(proof, self as *const Self as usize, "TableIndexes::clear");
        self.list.iter().for_each(|i| i.clear(proof));
        self.gin.iter().for_each(|g| g.clear(proof));
    }

    /// Candidate slots for a predicate tree, sorted and distinct, or `None`
    /// when no index narrows it enough to be worth using.
    pub fn plan(&self, expr: &MaskExpr, fields: &[SchemaField], cap: usize) -> Option<Vec<u64>> {
        let mut out = self.eval(expr, fields, cap)?;
        out.sort_unstable();
        out.dedup();
        Some(out)
    }

    /// Candidate slots an inverted index gives for a clause's JSON operators,
    /// sorted and distinct, or `None` when none can narrow it within `cap`.
    ///
    /// `AND` narrows by every answerable child (the intersection of supersets
    /// is a superset); `OR` needs every branch answerable.
    pub fn plan_json(&self, expr: &gin::JsonExpr, cap: usize) -> Option<Vec<u64>> {
        use gin::JsonExpr;
        if self.gin.is_empty() || !self.is_ready() {
            return None;
        }
        match expr {
            JsonExpr::Opaque => None,
            JsonExpr::Leaf { column, op } => {
                // Each index is asked in turn until one answers. One that
                // declines says nothing about another's answer: a `jsonb_ops`
                // query with an empty container (`{"a":{}}`) has a key item
                // where `jsonb_path_ops` has none at all.
                let answer = self.ask_order(*column, op).iter().find_map(|(_, g, q)| g.lookup(q, cap));
                if answer.is_some() {
                    GIN_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                }
                answer
            }
            JsonExpr::And(children) => {
                let mut answers: Vec<Vec<u64>> = children.iter().filter_map(|c| self.plan_json(c, cap)).collect();
                answers.sort_by_key(|a| a.len());
                let mut it = answers.into_iter();
                let mut acc = it.next()?;
                for next in it {
                    acc = intersect_sorted(&acc, &next);
                }
                Some(acc)
            }
            JsonExpr::Or(children) => {
                let mut out = Vec::new();
                for c in children {
                    out.extend(self.plan_json(c, cap)?);
                    if out.len() > cap {
                        return None;
                    }
                }
                out.sort_unstable();
                out.dedup();
                Some(out)
            }
        }
    }

    /// The inverted indexes that can answer `op` on `column`, each with its
    /// query, in the order to ask them.
    ///
    /// With both operator classes declared, the two answers differ in cost
    /// far more than in size: `{"user":{"id":7}}` is one short list under
    /// `jsonb_path_ops`, and under `jsonb_ops` a value list filtered through
    /// the key lists of `user` and `id`, which every document has. The index
    /// whose shortest list is shortest is asked first, and between equal
    /// bounds the one with less to read.
    fn ask_order(&self, column: u32, op: &gin::JsonOp) -> Vec<((usize, usize), &gin::GinIndex, gin::GinQuery)> {
        let mut asked: Vec<((usize, usize), &gin::GinIndex, gin::GinQuery)> = self
            .gin
            .iter()
            // A lexeme names its columns itself; `column` is its first.
            .filter(|g| (g.column == column || matches!(op, gin::JsonOp::Lexeme { .. })) && g.answers(op))
            .filter_map(|g| {
                let q = g.query_for(op)?;
                Some((g.estimate_and_cost(&q), g.as_ref(), q))
            })
            .collect();
        asked.sort_by_key(|(order, ..)| *order);
        asked
    }

    /// The answer [`plan_json`](Self::plan_json) declines as too broad for a
    /// slot list, as one bit per slot below `n_slots` (the table length
    /// sampled before asking), or `None` past `limit` slots.
    ///
    /// For a single operator, operators `AND`ed together, or an `OR` whose
    /// every child answers: a `doc @> '{"status":"paid"}'` that names a
    /// fifth of the table is the case this exists for. Everything else
    /// stays as `plan_json` left it, so bitmaps are never mixed with slot
    /// lists. Any child of an
    /// `AND` may be left out, since the intersection of the rest is still a
    /// superset. The caller asks only after `plan_json` declined every one.
    ///
    /// `AND`s nest: the rewriter guards each operator with its column's
    /// `NULL` companion, so `a @> x AND a @> y` arrives as
    /// `(__null_a = 0 AND a @> x) AND (__null_a = 0 AND a @> y)`.
    pub fn plan_json_dense(&self, expr: &gin::JsonExpr, n_slots: u64, limit: usize) -> Option<Vec<u64>> {
        use gin::JsonExpr;
        if self.gin.is_empty() || !self.is_ready() {
            return None;
        }
        match expr {
            JsonExpr::Leaf { column, op } => {
                let answer = self
                    .ask_order(*column, op)
                    .iter()
                    .find_map(|(_, g, q)| g.lookup_dense(q, n_slots, limit));
                if answer.is_some() {
                    GIN_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                    GIN_DENSE_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                }
                answer
            }
            JsonExpr::And(children) => {
                let mut acc: Option<Vec<u64>> = None;
                for child in children.iter().filter(|c| matches!(c, JsonExpr::Leaf { .. } | JsonExpr::And(_) | JsonExpr::Or(_))) {
                    let Some(words) = self.plan_json_dense(child, n_slots, limit) else {
                        continue;
                    };
                    acc = Some(match acc {
                        None => words,
                        Some(mut acc) => {
                            for (a, w) in acc.iter_mut().zip(&words) {
                                *a &= *w;
                            }
                            acc
                        }
                    });
                }
                acc
            }
            JsonExpr::Or(children) => {
                // Every branch has to answer, as for a slot list. A search's
                // word is such an `OR`, of the word, its corrections and
                // its completions: most are short lists, set a slot at a
                // time, and the few long ones come as bits.
                let n_words = crate::core::filter::bitmap_words(n_slots);
                let mut acc = vec![0u64; n_words];
                for child in children {
                    if let Some(slots) = self.plan_json(child, n_words.max(1024)) {
                        for s in slots.into_iter().filter(|s| *s < n_slots) {
                            acc[(s / 64) as usize] |= 1 << (s % 64);
                        }
                    } else {
                        let words = self.plan_json_dense(child, n_slots, limit)?;
                        for (a, w) in acc.iter_mut().zip(&words) {
                            *a |= *w;
                        }
                    }
                }
                let listed: usize = acc.iter().map(|w| w.count_ones() as usize).sum();
                (listed <= limit).then_some(acc)
            }
            JsonExpr::Opaque => None,
        }
    }

    /// A key column's type: the field's, or `STRING` for a path index's
    /// virtual column, since `->>` yields text.
    fn type_of(&self, fields: &[SchemaField], wo: u32) -> Option<DbType> {
        if self.list.iter().any(|i| i.path.is_some() && i.columns[0].0 == wo) {
            return Some(DbType::STRING);
        }
        fields.iter().find(|f| f.write_order as u32 == wo && !f.is_deleted).map(|f| f.db_type.clone())
    }

    fn eval(&self, expr: &MaskExpr, fields: &[SchemaField], cap: usize) -> Option<Vec<u64>> {
        crate::core::stack_limit::must();
        match expr {
            MaskExpr::All => None,
            MaskExpr::Pred(p) => self.eval_conjunction(&[p], fields, cap),
            MaskExpr::And(children) => {
                let preds: Vec<&SargPredicate> = children
                    .iter()
                    .filter_map(|c| match c {
                        MaskExpr::Pred(p) => Some(p),
                        _ => None,
                    })
                    .collect();
                if let Some(found) = self.eval_nested(children, &preds, fields, cap) {
                    return Some(found);
                }
                if let Some(found) = self.eval_conjunction(&preds, fields, cap) {
                    return Some(found);
                }
                // No index answers the predicates at this level: any one
                // child that is answerable bounds the conjunction.
                children
                    .iter()
                    .filter(|c| !matches!(c, MaskExpr::Pred(_)))
                    .find_map(|c| self.eval(c, fields, cap))
            }
            MaskExpr::Or(children) => {
                // A union is only as good as its worst branch: one branch no
                // index can answer means any row may match.
                let mut out = Vec::new();
                for c in children {
                    out.extend(self.eval(c, fields, cap)?);
                    if out.len() > cap {
                        return None;
                    }
                }
                Some(out)
            }
        }
    }

    /// A conjunction with an `OR` among its children (`kind = 3 AND (account
    /// = 7 OR account = 9)`, `kind IN (1, 4) AND ts < 50`), answered through
    /// the `OR` where the estimates say that is shorter than the predicates
    /// beside it. `None` leaves the conjunction to its predicates alone.
    ///
    /// Two ways, both supersets of the matches:
    /// - a short `OR` of plain predicates is distributed: `P AND (a OR b)` is
    ///   `(P AND a) OR (P AND b)`, and each branch then has every index to
    ///   choose from, a composite one that needs both `P` and `a` included;
    /// - any other `OR` is asked on its own, up to what the predicates are
    ///   estimated to give, and stands in for them when it comes back shorter.
    ///
    /// An estimate decides only which lists are read: each is read in full.
    fn eval_nested(
        &self,
        children: &[MaskExpr],
        preds: &[&SargPredicate],
        fields: &[SchemaField],
        cap: usize,
    ) -> Option<Vec<u64>> {
        if !estimate::enabled() || children.len() == preds.len() {
            return None;
        }
        let beside = self.estimate_conjunction(preds, fields);
        // A handful of rows already: nothing an `OR` could save.
        if beside.is_some_and(|rows| rows <= estimate::PROBE as u64) {
            return None;
        }
        let nested = || children.iter().filter(|c| !matches!(c, MaskExpr::Pred(_)));
        let mut held: Option<Vec<u64>> = None;
        let mut keep = |found: Vec<u64>| {
            if held.as_ref().is_none_or(|h| found.len() < h.len()) {
                held = Some(found);
            }
        };
        for child in nested() {
            let MaskExpr::Or(branches) = child else { continue };
            // Distributed, where every branch is plain and each one's
            // estimate is known and their sum is under the predicates' own.
            let merged: Option<Vec<Vec<&SargPredicate>>> = (branches.len() <= DISTRIBUTED_BRANCHES)
                .then(|| {
                    branches
                        .iter()
                        .map(|b| {
                            let mut all: Vec<&SargPredicate> = match b {
                                MaskExpr::Pred(p) => vec![p],
                                MaskExpr::And(inner) => inner
                                    .iter()
                                    .map(|c| match c {
                                        MaskExpr::Pred(p) => Some(p),
                                        _ => None,
                                    })
                                    .collect::<Option<Vec<_>>>()?,
                                _ => return None,
                            };
                            // The branch's own predicates first: where both
                            // fix one column, the branch's value is the key.
                            all.extend(preds.iter().copied());
                            Some(all)
                        })
                        .collect()
                })
                .flatten();
            if let Some(merged) = merged {
                let total: Option<u64> = merged
                    .iter()
                    .map(|m| self.estimate_conjunction(m, fields))
                    .try_fold(0u64, |sum, e| Some(sum.saturating_add(e?)));
                if let Some(total) = total.filter(|t| beside.is_none_or(|rows| *t < rows) && *t <= cap as u64) {
                    let mut out = Vec::with_capacity(total as usize);
                    let all = merged.iter().all(|m| match self.eval_conjunction(m, fields, cap) {
                        Some(found) => {
                            out.extend(found);
                            out.len() <= cap
                        }
                        None => false,
                    });
                    if all {
                        estimate::DISTRIBUTED.fetch_add(1, Ordering::Relaxed);
                        keep(out);
                        continue;
                    }
                }
            }
            // On its own, and not past what the predicates would give.
            let limit = beside.map_or(cap, |rows| cap.min(rows as usize));
            if let Some(found) = self.eval(child, fields, limit) {
                keep(found);
            }
        }
        let mut held = held?;
        // The predicates beside it are read as well only when they are not
        // estimated far longer, and then both narrow.
        let longer = |rows: u64| rows > (held.len() as u64).saturating_mul(5) / 4 + estimate::PROBE as u64;
        if beside.is_none_or(|rows| !longer(rows))
            && let Some(mut found) = self.eval_conjunction(preds, fields, cap)
        {
            found.sort_unstable();
            found.dedup();
            held.sort_unstable();
            held.dedup();
            return Some(intersect_sorted(&found, &held));
        }
        estimate::NESTED.fetch_add(1, Ordering::Relaxed);
        Some(held)
    }

    /// The best index answer for a set of ANDed predicates.
    fn eval_conjunction(&self, preds: &[&SargPredicate], fields: &[SchemaField], cap: usize) -> Option<Vec<u64>> {
        if preds.is_empty() {
            return None;
        }
        let eq_of = |wo: u32| preds.iter().find(|p| p.write_order == wo && p.op == SargOp::Eq);

        // 1. A whole key by equality: the most selective lookup there is.
        //    Prefer the index with the most columns so matched.
        let mut whole: Vec<&Arc<LiveIndex>> = self
            .list
            .iter()
            .filter(|i| i.columns.iter().all(|(wo, _)| eq_of(*wo).is_some()))
            .collect();
        whole.sort_by_key(|i| std::cmp::Reverse(i.columns.len()));
        let keyed: Vec<(&Arc<LiveIndex>, KeyBuf)> = whole
            .into_iter()
            .filter_map(|index| Some((index, index.key_of_values(|wo| eq_of(wo).map(|p| p.value.as_slice()))?)))
            .collect();
        let mut best: Option<Vec<u64>> = None;
        // Which of `keyed` gave `best`, so it is not asked to filter itself.
        let mut best_from: Option<usize> = None;
        for (i, (index, key)) in keyed.iter().enumerate() {
            let mut out = Vec::new();
            if index.lookup_eq(key, &mut out, cap) {
                index.append_unkeyed(&mut out);
                if index.path.is_some() {
                    PATH_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                } else {
                    count_key_lookup();
                }
                best = Some(out);
                best_from = Some(i);
                break;
            }
        }
        // A whole key is usually one row, and then nothing can beat it. It
        // can also be a fifth of the table (`doc->>'status' = 'paid'`), when
        // a range on another index (`id < 2000`) is far smaller: so it is
        // only the answer to beat, and each range below stops reading once
        // it is no longer smaller.
        if best.as_ref().is_some_and(|b| b.len() <= 1) {
            return best;
        }

        // 2. A B-tree constrained on a leading run of its columns: equality
        //    on the first `k`, and any bounds on column `k`, as one range
        //    scan. `cat = 5 AND price > 990` over `(cat, price)` reads the
        //    `cat = 5` keys above `990` and no others.
        //
        //    Where there is a choice, each range is estimated first
        //    (`estimate`) and they are read smallest estimate first, so the
        //    first read is usually the answer; one estimated far above the
        //    answer in hand is not read at all. An estimate only orders and
        //    skips: every list kept was read in full from its index.
        let plans = self.leading_ranges(preds, fields);
        let estimates: Vec<Option<u64>> = if plans.len() > 1 || (best.is_some() && !plans.is_empty()) {
            plans.iter().map(|plan| plan.estimate()).collect()
        } else {
            vec![None; plans.len()]
        };
        let mut order: Vec<usize> = (0..plans.len()).collect();
        // Stable: ranges with no estimate keep their place, after the rest.
        order.sort_by_key(|i| estimates[*i].unwrap_or(u64::MAX));
        // The columns the answer in hand was read by, and the ranges not
        // read into it, which step 4 may still narrow it by.
        let mut best_columns: SmallVec<[u32; 4]> = match best_from {
            Some(i) => keyed[i].0.columns.iter().map(|(wo, _)| *wo).collect(),
            None => SmallVec::new(),
        };
        let mut unread: SmallVec<[usize; 4]> = SmallVec::new();
        for i in order {
            let plan = &plans[i];
            // Not read when it is estimated longer than the answer in hand,
            // by more than an estimate is off by: it would be read up to
            // that answer's length and dropped.
            if let (Some(estimate), Some(held)) = (estimates[i], best.as_ref())
                && estimate > (held.len() as u64 + held.len() as u64 / 4).saturating_add(estimate::PROBE as u64)
            {
                estimate::SKIPPED.fetch_add(1, Ordering::Relaxed);
                unread.push(i);
                continue;
            }
            let (lo, hi) = plan.range.bounds();
            let mut out = Vec::new();
            let limit = best.as_ref().map_or(cap, |b| b.len().saturating_sub(1));
            if !plan.index.lookup_range(lo, hi, &mut out, limit) {
                unread.push(i);
                continue;
            }
            plan.index.append_unkeyed(&mut out);
            if best.as_ref().is_none_or(|b| out.len() < b.len()) {
                if plan.index.path.is_some() {
                    PATH_LOOKUPS.fetch_add(1, Ordering::Relaxed);
                } else {
                    count_key_lookup();
                }
                best = Some(out);
                best_from = None;
                best_columns = plan.columns.clone();
            } else {
                unread.push(i);
            }
        }

        // 3. Every other whole key the conjunction fixes still narrows the
        //    answer: a row matching all of it is listed under each such key
        //    (or unkeyed), so a candidate under none of them cannot match.
        //    `status = 'paid' AND id < 2000` reads the two thousand from the
        //    primary key and keeps the fifth of them listed under 'paid'
        //    rather than fetching every one.
        //    Shortest list first, so each narrows what the next is walked
        //    against. A list of half the table or more keeps too much to pay
        //    for the walk (`cap` is an eighth of the table), and is skipped.
        if let Some(found) = best.as_mut() {
            let mut filters: Vec<(usize, usize)> = keyed
                .iter()
                .enumerate()
                .filter(|(i, _)| best_from != Some(*i))
                .map(|(i, (index, key))| (index.listed_under(key), i))
                .filter(|(listed, _)| *listed < cap.saturating_mul(4))
                .collect();
            if !filters.is_empty() && found.len() > 1 {
                found.sort_unstable();
                found.dedup();
                filters.sort_unstable();
                for (_, i) in filters {
                    if found.len() <= 1 {
                        break;
                    }
                    let (index, key) = &keyed[i];
                    index.retain_under(key, found);
                }
            }
        }

        // 4. A range of another index, over a column the answer was not read
        //    by, narrows it the same way: `account < 500 AND ts > 9000` reads
        //    the shorter of the two ranges and keeps the slots the other
        //    lists too. The other range is walked, not copied: each slot it
        //    lists is looked for in the answer, so the cost is its entries,
        //    about a twentieth of a row fetched each. Worth it only when
        //    that range is short enough beside the answer and leaves most of
        //    its index out, which is what its estimate says; without an
        //    estimate it is not tried. Both lists are supersets of the
        //    matches, so their intersection is one.
        if let Some(found) = best.as_mut() {
            let mut others: Vec<(u64, usize)> = unread
                .iter()
                .filter(|i| plans[**i].columns.iter().any(|wo| !best_columns.contains(wo)))
                .filter_map(|i| Some((estimates[*i]?, *i)))
                .collect();
            others.sort_unstable();
            let mut sorted = false;
            for (estimate, i) in others {
                let plan = &plans[i];
                let held = found.len() as u64;
                if held < estimate::PROBE as u64 || estimate > held.saturating_mul(8) {
                    break;
                }
                // A range that lists most of its index keeps most of
                // anything.
                let Some(all) = plan.index.estimate_all() else { continue };
                if estimate.saturating_mul(4) > all {
                    continue;
                }
                if !sorted {
                    found.sort_unstable();
                    found.dedup();
                    sorted = true;
                }
                let (lo, hi) = plan.range.bounds();
                // Walked no further than twice its estimate and the cap:
                // past that the estimate was wrong, and the answer stays.
                let limit = (estimate as usize).saturating_mul(2).max(cap);
                let Some(mut kept) = plan.index.listed_among(lo, hi, found, limit) else { continue };
                kept.sort_unstable();
                kept.dedup();
                *found = kept;
                estimate::INTERSECTED.fetch_add(1, Ordering::Relaxed);
            }
        }
        best
    }

    /// The ranges a conjunction makes of each in-memory or paged B-tree: its
    /// leading columns fixed by equality and the next one bounded, in the
    /// order the indexes are declared. An index every column of which is
    /// fixed is a whole key, not a range, and is left out.
    fn leading_ranges<'a>(&'a self, preds: &[&SargPredicate], fields: &[SchemaField]) -> Vec<RangePlan<'a>> {
        let eq_of = |wo: u32| preds.iter().find(|p| p.write_order == wo && p.op == SargOp::Eq);
        let mut plans = Vec::new();
        'index: for index in self.list.iter().filter(|i| i.method() == Method::BTree) {
            let n = index.columns.len();
            let mut prefix = Vec::new();
            let mut columns: SmallVec<[u32; 4]> = SmallVec::new();
            let mut k = 0;
            while k < n {
                let (wo, _) = &index.columns[k];
                let Some(p) = eq_of(*wo) else { break };
                let Some(ty) = self.type_of(fields, *wo) else { continue 'index };
                if key::encode_ordered(&ty, &p.value, k + 1 == n, &mut prefix).is_none() {
                    continue 'index;
                }
                columns.push(*wo);
                k += 1;
            }
            // Every column fixed is a whole key.
            if k == n {
                continue;
            }
            let next = index.columns[k].0;
            let on_next: Vec<&&SargPredicate> = preds.iter().filter(|p| p.write_order == next).collect();
            if k == 0 && on_next.is_empty() {
                continue;
            }
            let Some(ty) = self.type_of(fields, next) else { continue };
            let whole_key = k + 1 == n;
            let mut range = LeadingRange::within(prefix);
            if on_next.iter().any(|p| range.narrow(&ty, p, whole_key).is_none()) {
                continue;
            }
            if !on_next.is_empty() {
                columns.push(next);
            }
            plans.push(RangePlan { index, range, columns });
        }
        plans
    }

    /// About how many candidate slots the indexes would give for a set of
    /// ANDed predicates: the least of what each whole key lists (counted)
    /// and each range is estimated to. `None` when no index answers them or
    /// none can say (see [`LiveIndex::estimate_range`]).
    pub fn estimate_conjunction(&self, preds: &[&SargPredicate], fields: &[SchemaField]) -> Option<u64> {
        if preds.is_empty() || !estimate::enabled() {
            return None;
        }
        let eq_of = |wo: u32| preds.iter().find(|p| p.write_order == wo && p.op == SargOp::Eq);
        let whole = self
            .list
            .iter()
            .filter(|i| !i.is_paged() && i.columns.iter().all(|(wo, _)| eq_of(*wo).is_some()))
            .filter_map(|index| {
                let key = index.key_of_values(|wo| eq_of(wo).map(|p| p.value.as_slice()))?;
                Some((index.listed_under(&key) + index.unkeyed.read().len()) as u64)
            })
            .min();
        let ranged = self.leading_ranges(preds, fields).iter().filter_map(|plan| plan.estimate()).min();
        match (whole, ranged) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
}

/// A sorted, distinct slot list, asked many times whether it holds a slot:
/// as one bit per slot between its first and last when that is not much
/// more than the list itself (a probe is then one load, where a search of
/// ten thousand slots is fourteen that miss the cache), as the list
/// otherwise.
enum Among<'a> {
    Bits { first: u64, words: Vec<u64> },
    Sorted(&'a [u64]),
}

impl<'a> Among<'a> {
    fn of(sorted: &'a [u64]) -> Among<'a> {
        let (Some(first), Some(last)) = (sorted.first().copied(), sorted.last().copied()) else {
            return Among::Sorted(sorted);
        };
        let words = ((last - first) / 64 + 1) as usize;
        // A word per slot listed, at most sixteen times over.
        if words > sorted.len().saturating_mul(16) {
            return Among::Sorted(sorted);
        }
        let mut bits = vec![0u64; words];
        for slot in sorted {
            let at = slot - first;
            bits[(at / 64) as usize] |= 1 << (at % 64);
        }
        Among::Bits { first, words: bits }
    }

    #[inline]
    fn holds(&self, slot: u64) -> bool {
        match self {
            Among::Sorted(sorted) => sorted.binary_search(&slot).is_ok(),
            Among::Bits { first, words } => slot
                .checked_sub(*first)
                .and_then(|at| words.get((at / 64) as usize).map(|word| word & (1 << (at % 64)) != 0))
                .unwrap_or(false),
        }
    }
}

/// One B-tree's range for a conjunction ([`TableIndexes::leading_ranges`]).
struct RangePlan<'a> {
    index: &'a Arc<LiveIndex>,
    range: LeadingRange,
    /// The columns whose predicates made the range.
    columns: SmallVec<[u32; 4]>,
}

impl RangePlan<'_> {
    fn estimate(&self) -> Option<u64> {
        let (lo, hi) = self.range.bounds();
        self.index.estimate_range(lo, hi)
    }
}

/// The live indexes a table has: what `CREATE INDEX` declared, and a B-tree
/// (or, for a type with no order, a hash) for each `PRIMARY KEY`, `UNIQUE`
/// column and composite unique constraint, as PostgreSQL creates one for
/// each.
///
/// A declaration whose column has since been dropped, or whose types no
/// longer allow its method, is left out with a warning rather than built
/// wrongly.
/// The shape ([`TableIndexes::shape_hash`]) of the indexes [`for_schema`]
/// builds for `schema`: what a persisted snapshot records, and what it is
/// checked against at open.
pub fn shape_of(schema: &crate::core::row::schema::TableSchema) -> u64 {
    for_schema(schema).shape_hash(&schema.fields)
}

pub fn for_schema(schema: &crate::core::row::schema::TableSchema) -> TableIndexes {
    for_schema_in(schema, None)
}

/// [`for_schema`], with every index paged under `placement` when the
/// residency asks for it (docs/disk-indexes.md; gin from phase 3).
pub fn for_schema_in(schema: &crate::core::row::schema::TableSchema, placement: Option<&paged::Placement>) -> TableIndexes {
    let live = |wo: u32| {
        schema
            .fields
            .iter()
            .find(|f| f.write_order as u32 == wo && !f.is_deleted)
    };
    let by_name = |name: &str| {
        schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
            .map(|f| f.write_order as u32)
    };
    let mut out: Vec<Arc<LiveIndex>> = Vec::new();
    let add = |decl: IndexDecl, implicit: bool, out: &mut Vec<Arc<LiveIndex>>| {
        let mut columns = Vec::with_capacity(decl.columns.len());
        for wo in &decl.columns {
            match live(*wo) {
                Some(f) => columns.push((*wo, f.db_type.clone())),
                None => {
                    if !implicit {
                        log::warn!(
                            "index {} on {} names a column that no longer exists; not built",
                            decl.name,
                            schema.name
                        );
                    }
                    return;
                }
            }
        }
        let types: Vec<DbType> = columns.iter().map(|c| c.1.clone()).collect();
        let requested = if implicit { None } else { Some(decl.method) };
        match choose_method(requested, &types) {
            // One index per columns and method, compared by the method built,
            // not the one declared: an implicit key declares B-tree and may
            // build hash, so a primary key also recorded as a unique key was
            // built, maintained and listed twice. A key's own index is only
            // for finding equal values, which any index on its columns does,
            // so it takes whichever is there — `CREATE INDEX … USING btree
            // (id)` over a uuid key is one index, not two.
            Ok(method)
                if out
                    .iter()
                    .any(|i| i.decl.columns == decl.columns && (implicit || i.decl.method == method)) => {}
            Ok(method) => {
                let decl = IndexDecl { method, ..decl };
                out.push(Arc::new(LiveIndex::new_in(decl, columns, implicit, placement)));
            }
            Err(e) => {
                if !implicit {
                    log::warn!("index {} on {} not built: {}", decl.name, schema.name, e);
                }
            }
        }
    };
    let mut gins: Vec<Arc<gin::GinIndex>> = Vec::new();
    for decl in &schema.secondary_indexes {
        if let Method::GinTsvector { config } = decl.method {
            // Every column a live text column, or the index is not built: a
            // dropped or retyped column leaves a declaration this cannot key.
            // Or one `tsvector` column (`USING gin (v)`), keyed by the
            // lexemes it stores.
            let stored_vector = matches!(decl.columns.as_slice(), [wo] if live(*wo).is_some_and(|f| f.db_type == DbType::TSVECTOR));
            let columns: Option<Vec<u32>> = decl
                .columns
                .iter()
                .map(|wo| {
                    live(*wo)
                        .filter(|f| (f.db_type == DbType::STRING && !f.json_text) || stored_vector)
                        .map(|f| f.write_order as u32)
                })
                .collect();
            match columns.filter(|c| !c.is_empty()) {
                Some(columns) => gins.push(Arc::new(gin::GinIndex::new_text_in(
                    decl.clone(),
                    gin::TextSource { config, columns, trigram: false, ann: false, stored_vector, elements: false },
                    placement,
                ))),
                None => log::warn!(
                    "full-text index {} on {} no longer names text columns; not built",
                    decl.name,
                    schema.name
                ),
            }
            continue;
        }
        if decl.method.is_ann() {
            // One live vector column (or an array of numbers).
            let column = match decl.columns.as_slice() {
                [wo] => live(*wo).filter(|f| matches!(f.db_type, DbType::VECTOR | DbType::HALFVEC | DbType::ARRAY)).map(|f| f.write_order as u32),
                _ => None,
            };
            match column {
                Some(column) => gins.push(Arc::new(gin::GinIndex::new_text_in(
                    decl.clone(),
                    gin::TextSource { config: Config::ENGLISH, columns: vec![column], trigram: false, ann: true, stored_vector: false, elements: false },
                    placement,
                ))),
                None => log::warn!("vector index {} on {} no longer names a vector column; not built", decl.name, schema.name),
            }
            continue;
        }
        if decl.method.is_trgm() {
            // One live text column, as for a full-text index.
            let column = match decl.columns.as_slice() {
                [wo] => live(*wo).filter(|f| f.db_type == DbType::STRING && !f.json_text).map(|f| f.write_order as u32),
                _ => None,
            };
            match column {
                Some(column) => gins.push(Arc::new(gin::GinIndex::new_text_in(
                    decl.clone(),
                    gin::TextSource { config: Config::ENGLISH, columns: vec![column], trigram: true, ann: false, stored_vector: false, elements: false },
                    placement,
                ))),
                None => log::warn!("trigram index {} on {} no longer names a text column; not built", decl.name, schema.name),
            }
            continue;
        }
        if let Some(opclass) = decl.method.opclass() {
            let column = decl.columns.first().copied();
            match column.and_then(live) {
                Some(f) if decl.columns.len() == 1 && f.db_type == DbType::JSONB => {
                    gins.push(Arc::new(gin::GinIndex::new_in(decl.clone(), f.write_order as u32, opclass, placement)));
                }
                // `USING gin (tags)` over an array: keyed by its elements.
                Some(f) if decl.columns.len() == 1 && f.db_type == DbType::ARRAY && opclass == crate::core::jsonb::GinOpclass::Ops => {
                    gins.push(Arc::new(gin::GinIndex::new_text_in(
                        decl.clone(),
                        gin::TextSource {
                            config: Config::ENGLISH,
                            columns: vec![f.write_order as u32],
                            trigram: false,
                            ann: false,
                            stored_vector: false,
                            elements: true,
                        },
                        placement,
                    )));
                }
                _ => log::warn!(
                    "gin index {} on {} no longer names one jsonb or array column; not built",
                    decl.name,
                    schema.name
                ),
            }
            continue;
        }
        add(decl.clone(), false, &mut out);
    }
    // Paths declared with `CREATE INDEX ((doc->>'k'))`: a B-tree over the
    // text each path reads, under a virtual column of its own.
    let mut next_path_column = FIRST_PATH_COLUMN;
    for declared in schema.path_indexes.iter().filter(|p| !p.is_deleted) {
        let Some(path) = crate::core::jsonb::parse_path_expression(&declared.path) else {
            log::warn!("path index {} on {} has an unreadable path; not built", declared.name, schema.name);
            continue;
        };
        let document = schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&path.column) && f.db_type == DbType::JSONB);
        let Some(document) = document else {
            log::warn!(
                "path index {} on {} names no jsonb column {}; not built",
                declared.name,
                schema.name,
                path.column
            );
            continue;
        };
        let decl = IndexDecl {
            name: declared.name.clone(),
            method: Method::BTree,
            unique: false,
            columns: vec![next_path_column],
            is_deleted: false,
        };
        out.push(Arc::new(LiveIndex::over_path_in(
            decl,
            next_path_column,
            document.write_order as u32,
            path.steps,
            placement,
        )));
        next_path_column -= 1;
    }
    let implicit = |name: String, columns: Vec<u32>| IndexDecl {
        name,
        method: Method::BTree,
        unique: true,
        columns,
        is_deleted: false,
    };
    if let Some(pk) = schema.primary_key.as_deref().and_then(by_name) {
        // Under the key's own name (`unique_key::primary_key_of`): a renamed
        // primary key had this index as `<table>_pkey` beside its record's.
        let name = crate::core::rql::unique_key::primary_key_of(schema)
            .map_or_else(|| crate::core::rql::unique_key::pkey_name(&schema.name), |key| key.name);
        add(implicit(name, vec![pk]), true, &mut out);
    }
    for f in schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted) {
        add(
            implicit(
                crate::core::rql::unique_key::implicit_key_name(&schema.name, &f.name),
                vec![f.write_order as u32],
            ),
            true,
            &mut out,
        );
    }
    // A partial unique key gets the same index as a full one, over every row,
    // not only the rows its predicate holds for. That keeps it a superset for
    // any query, so the planner may use it without knowing about predicates;
    // only the uniqueness check reads the predicate.
    // (An exclusion constraint's is over the columns it compares with `=`,
    // which several rows may share, and after every key's: one over the same
    // columns serves both, and says that it is unique.)
    let (excluding, keys): (Vec<_>, Vec<_>) =
        schema.unique_keys.iter().filter(|u| !u.is_deleted).partition(|u| u.exclusion.is_some());
    for uk in keys.into_iter().chain(excluding) {
        let columns: Option<Vec<u32>> = match &uk.exclusion {
            Some(exclusion) => exclusion.equal_columns(&uk.columns).map(|c| by_name(c)).collect(),
            None => uk.columns.iter().map(|c| by_name(c)).collect(),
        };
        if let Some(columns) = columns.filter(|c| !c.is_empty() && c.len() <= decl::MAX_COLUMNS) {
            let unique = uk.exclusion.is_none();
            add(IndexDecl { unique, ..implicit(uk.name.clone(), columns) }, true, &mut out);
        }
    }
    TableIndexes::with_gin(out, gins)
}

/// How the method is chosen when `CREATE INDEX` names none, and whether the
/// types allow the one asked for.
pub fn choose_method(requested: Option<Method>, types: &[DbType]) -> Result<Method, String> {
    let all = |f: fn(&DbType) -> bool| types.iter().all(f);
    match requested {
        Some(m @ Method::GinTsvector { .. }) => {
            if types == [DbType::TSVECTOR] {
                return Ok(m);
            }
            if let Some(t) = types.iter().find(|t| **t != DbType::STRING) {
                return Err(format!(
                    "a full-text index is not supported over a {t:?} column: to_tsvector reads text columns"
                ));
            }
            Ok(m)
        }
        Some(m @ Method::Ann { .. }) => match types {
            [DbType::VECTOR | DbType::HALFVEC | DbType::ARRAY] => Ok(m),
            [DbType::SPARSEVEC] => Err(
                "a vector index over a sparsevec column is not supported yet: its nearest-neighbour queries are answered exactly".to_string(),
            ),
            [t] => Err(format!("a vector index is not supported on a {t:?} column: it covers one vector column")),
            _ => Err("a vector index is not supported over several columns: it covers one vector column".to_string()),
        },
        Some(Method::GinTrgm) => match types {
            [DbType::STRING] => Ok(Method::GinTrgm),
            [t] => Err(format!("gin_trgm_ops is not supported on a {t:?} column: a trigram index covers one text column")),
            _ => Err("gin_trgm_ops is not supported over several columns: a trigram index covers one text column".to_string()),
        },
        // `USING gin (v)` over a `tsvector` column: a full-text index keyed
        // by the lexemes it stores (`gin::TextSource::stored_vector`).
        Some(Method::GinOps) if types == [DbType::TSVECTOR] => Ok(Method::GinTsvector { config: Config::ENGLISH }),
        // `USING gin (tags)` over an array: PostgreSQL's `array_ops`, keyed
        // by its elements (`gin::TextSource::elements`).
        Some(Method::GinOps) if types == [DbType::ARRAY] => Ok(Method::GinOps),
        Some(m @ (Method::GinOps | Method::GinPathOps)) => {
            if types.len() == 1 && types[0] == DbType::JSONB {
                Ok(m)
            } else {
                // "not supported" is what makes it 0A000 rather than an
                // internal error: the statement asked for a feature, it did
                // not trip a fault.
                Err(match (m, types) {
                    (Method::GinPathOps, [t]) => format!(
                        "USING gin (… jsonb_path_ops) is not supported on a {t:?} column: jsonb_path_ops covers one jsonb column"
                    ),
                    (_, [t]) => format!(
                        "USING gin is not supported on a {t:?} column: a gin index covers one jsonb, array or tsvector column"
                    ),
                    _ => "USING gin is not supported over several columns: a gin index covers one jsonb, array or tsvector column"
                        .to_string(),
                })
            }
        }
        Some(Method::BTree) => {
            if let Some(t) = types.iter().find(|t| !key::btree_supported(t)) {
                return Err(format!(
                    "a B-tree cannot order a {t:?} column: its values have no order this engine's \
                     comparisons and an index could both keep; use USING hash for equality lookups"
                ));
            }
            Ok(Method::BTree)
        }
        Some(Method::Hash) => {
            if let Some(t) = types.iter().find(|t| !key::hash_supported(t)) {
                return Err(format!(
                    "a hash index cannot key a {t:?} column: two equal values of that type can \
                     differ in their bytes, so a lookup by one would miss the other"
                ));
            }
            Ok(Method::Hash)
        }
        None => {
            if all(key::equality_only) && all(key::hash_supported) {
                Ok(Method::Hash)
            } else if all(key::btree_supported) {
                Ok(Method::BTree)
            } else if all(key::hash_supported) {
                Ok(Method::Hash)
            } else {
                let t = types
                    .iter()
                    .find(|t| !key::hash_supported(t))
                    .expect("some type is unsupported");
                Err(format!(
                    "a {t:?} column cannot be indexed: neither an order nor an equality on its bytes \
                     matches how this engine compares it"
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod vectors;
