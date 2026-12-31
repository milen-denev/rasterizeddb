//! Row locks taken by `SELECT … FOR UPDATE`.
//!
//! A lock is held by a transaction and released when that transaction ends, so
//! the lock table is keyed by `(table, row key)` and holds the owning [`TxId`].
//!
//! # Why a key rather than a position
//!
//! A row's position in the file moves when it is updated, so a lock keyed by
//! position would be released against a row that no longer lives there. The key
//! is the value of the table's unique column, which is what the statement
//! taking the lock is addressing the row by in the first place.
//!
//! # What a lock is worth
//!
//! Only if writers consult it. `UPDATE` and `DELETE` take the same lock before
//! rewriting a row, so a row another transaction holds `FOR UPDATE` cannot be
//! written underneath it — which is the whole point of taking one.
//!
//! # Transactions and owners (docs/persistent-indexes.md §7, slice B2)
//!
//! Two identities, resolved differently:
//! - the **transaction** ([`RowLocks::txn_of`], the top-level id) holds row and
//!   referenced-key locks, and ending it ([`RowLocks::release_rows`], from
//!   `Database::commit_transaction` and `abort_transaction`) frees them. A
//!   statement's conflict retry runs each attempt under a fresh id, and
//!   attempt 1's `FOR UPDATE` and referenced-key locks must not carry into
//!   attempt 2.
//! - the **owner** ([`RowLocks::owner_of`]) holds table locks and is the node
//!   of the wait-for graph. A block's owner is its root; an autocommit
//!   statement's is its owner O, to which each attempt is aliased
//!   ([`RowLocks::owner_alias`]), so the statement's table locks and its graph
//!   node survive its retries and the graph ages it by O. They are freed by
//!   [`RowLocks::release_owner`] once the statement's or block's last
//!   durability step is done (finding L4), never by an attempt's end.
//!
//! For a block, transaction and owner are the same id, so nothing about its
//! locks changes; the split only matters once an id is aliased.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use smallvec::SmallVec;

use crate::core::mvcc::TxId;
use crate::core::mvcc::transaction::TransactionManager;
use crate::core::rql::row_lock::LockStrength;

pub use crate::core::mvcc::table_locks::LockOwner;
use crate::core::mvcc::table_locks::{LockError, LockTimeout, TableLocks, TableMode, WaitRole, choose_victim, CycleMember};

/// Who holds one row's lock.
#[derive(Debug, Clone)]
enum Holder {
    /// One transaction, exclusively.
    Exclusive(TxId),
    /// Any number of transactions, none of which may write.
    Shared(SmallVec<[TxId; 2]>),
}

/// The outcome of asking for a lock.
#[derive(Debug, PartialEq, Eq)]
pub enum Acquired {
    /// The caller now holds it.
    Yes,
    /// Someone else does. The transaction named is the one to wait for.
    Held(TxId),
}

/// A row key, inline up to 16 bytes: an integer or UUID key never allocates.
type Key = SmallVec<[u8; 16]>;
/// A table name (or `table\0column` for a referenced-key lock), interned.
type NameId = u32;

/// Which of the three lock spaces an owned entry lives in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Space {
    /// `SELECT … FOR UPDATE / FOR SHARE` and the writers that honour it,
    /// keyed by the table's identifying column.
    Row,
    /// Referenced keys, taken by foreign-key checks; see
    /// [`RowLocks::acquire_referenced`].
    Referenced,
}

#[derive(Default)]
struct Inner {
    /// How often an owner gave marks back and went on
    /// ([`RowLocks::forget_marks_since`]), until it ends.
    gave_back: HashMap<TxId, u64>,
    /// Every name a lock has been taken under, so the maps key on a `u32`
    /// rather than an owned `String` per lock.
    ///
    /// Cleared whenever every map is empty, which bounds it by the names in use
    /// at once rather than by every name ever locked — CTE materialisation
    /// creates a uniquely named relation per statement.
    names: HashMap<Box<str>, NameId>,
    rows: HashMap<(NameId, Key), Holder>,
    /// Which holders in `rows` do not have the row yet: they wait for a
    /// writer that marked it before they asked ([`Asks::Read`]). Their entry
    /// keeps their place before writers to come, and gives way to one whose
    /// mark they wait for ([`Inner::give_way`]).
    pending: HashMap<(NameId, Key), SmallVec<[TxId; 2]>>,
    referenced: HashMap<(NameId, Key), Holder>,
    /// What each transaction holds, so ending one costs its own locks rather
    /// than a walk of every lock in the database under the global mutex.
    ///
    /// May name an entry the transaction no longer holds — a dead holder's
    /// lock is taken over lazily — so release checks before removing.
    owned: HashMap<TxId, Vec<(Space, NameId, Key)>>,
    /// Rows an `UPDATE`/`DELETE` is writing, by table and row-lock key, and
    /// the owners writing them, held to each owner's end
    /// ([`RowLocks::mark_row_writes`]). A locker that has taken a row's lock
    /// waits for these: a writer that found no row locked does not take its
    /// rows' locks, and stamps a row after checking only its mark.
    row_marks: HashMap<Box<str>, HashMap<Key, SmallVec<[TxId; 1]>>>,
    /// What each owner marked, for its release and for the escalation bound.
    marked_by: HashMap<TxId, HashMap<Box<str>, Vec<Key>>>,
    /// Tables an owner writes more than [`ROW_MARKS_PER_TABLE`] rows of: one
    /// mark for the whole table instead of one per row, to bound memory.
    table_marks: HashMap<TxId, SmallVec<[TableMark; 1]>>,
}

/// An owner's mark on a whole table.
struct TableMark {
    table: Box<str>,
    /// Statements at their writes under it. While one is, a row it has not
    /// come to may be written without another look at the locks.
    writing: u32,
    /// How many statements have begun to write under it.
    begun: u64,
}

impl TableMark {
    fn new(table: &str) -> Self {
        TableMark { table: table.into(), writing: 0, begun: 0 }
    }
}

/// What an owner had marked at some time: how many rows of each table, and
/// which tables whole; and how many locks its transaction had
/// ([`RowLocks::marks_so_far`]).
#[derive(Default)]
pub struct MarkPoint {
    rows: SmallVec<[(Box<str>, usize); 1]>,
    tables: SmallVec<[Box<str>; 1]>,
    locks: usize,
}

/// Who asks for a row's lock, and what the marks of the row's writers
/// ([`RowLocks::mark_row_writes`]) mean to it. Each has the test of whether a
/// mark's owner still counts.
#[derive(Clone, Copy)]
enum Asks<'a> {
    /// For the lock alone.
    Lock,
    /// To read the row and keep it as it is: another's mark is waited for,
    /// with the lock in place.
    Read(&'a dyn Fn(TxId) -> bool),
    /// To write the row: another's mark is no refusal, since the row itself
    /// says whether it was changed.
    Write(&'a dyn Fn(TxId) -> bool),
}

/// What [`RowLocks::mark_row_writes`] left: the rows' own marks, or one mark
/// on the whole table, which covers every later row of it — a writer then
/// need only check a row it is about to stamp while some row is locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Marked {
    Rows,
    Table,
}

/// Rows of one table one owner marks individually before its marks become
/// one mark on the table ([`RowLocks::mark_row_writes`]).
pub const ROW_MARKS_PER_TABLE: usize = 1024;

impl Inner {
    fn intern(&mut self, name: &str) -> NameId {
        if let Some(id) = self.names.get(name) {
            return *id;
        }
        let id = self.names.len() as NameId;
        self.names.insert(name.into(), id);
        id
    }

    fn map(&mut self, space: Space) -> &mut HashMap<(NameId, Key), Holder> {
        match space {
            Space::Row => &mut self.rows,
            Space::Referenced => &mut self.referenced,
        }
    }

    /// Drops `tx` from one entry. True if it was there.
    fn drop_holder(holder: &mut Holder, tx: TxId) -> (bool, bool) {
        // (was a holder, entry now empty)
        match holder {
            Holder::Exclusive(owner) => {
                if *owner == tx {
                    (true, true)
                } else {
                    (false, false)
                }
            }
            Holder::Shared(owners) => {
                let before = owners.len();
                owners.retain(|o| *o != tx);
                (owners.len() != before, owners.is_empty())
            }
        }
    }

    /// Whether `owner` has marked `key` of `table`, or the table, as written.
    fn marked(&self, table: &str, key: &[u8], owner: TxId) -> bool {
        self.row_marks.get(table).and_then(|rows| rows.get(key)).is_some_and(|owners| owners.contains(&owner))
            || self.table_marks.get(&owner).is_some_and(|tables| tables.iter().any(|t| &*t.table == table))
    }

    /// An owner for which `other` holds that marked `key` of `table`, or the
    /// whole table.
    fn writer_on(&self, table: &str, key: &[u8], other: &dyn Fn(TxId) -> bool) -> Option<TxId> {
        if let Some(o) =
            self.row_marks.get(table).and_then(|rows| rows.get(key)).and_then(|owners| owners.iter().find(|o| other(**o)))
        {
            return Some(*o);
        }
        self.table_marks
            .iter()
            // The name first: `other` asks the transaction manager, under
            // this mutex every lock operation takes.
            .filter(|(o, tables)| tables.iter().any(|t| &*t.table == table) && other(**o))
            .map(|(o, _)| *o)
            .next()
    }

    /// See [`RowLocks::idle_table_writer`].
    fn idle_table_writer(&self, table: &str, key: &[u8], other: &dyn Fn(TxId) -> bool) -> Option<(TxId, u64)> {
        if self.row_marks.get(table).and_then(|rows| rows.get(key)).is_some_and(|owners| owners.iter().any(|o| other(*o))) {
            return None;
        }
        let mut found = None;
        for (owner, marks) in &self.table_marks {
            let Some(mark) = marks.iter().find(|m| &*m.table == table).filter(|_| other(*owner)) else { continue };
            if mark.writing > 0 || found.is_some() {
                return None;
            }
            found = Some((*owner, mark.begun));
        }
        found
    }

    fn is_pending(&self, entry: &(NameId, Key), tx: TxId) -> bool {
        !self.pending.is_empty() && self.pending.get(entry).is_some_and(|txs| txs.contains(&tx))
    }

    fn not_pending(&mut self, entry: &(NameId, Key), tx: TxId) {
        if self.pending.is_empty() {
            return;
        }
        if let Some(txs) = self.pending.get_mut(entry) {
            txs.retain(|t| *t != tx);
            if txs.is_empty() {
                self.pending.remove(entry);
            }
        }
    }

    /// Takes out of `entry` the holders that wait for a writer of the row, for
    /// that writer: the owner of `tx`, which has marked it. They have not read
    /// the row and ask again before they do, and then meet the mark or `tx`'s
    /// own lock. Left in, the writer waited for them on its next write of the
    /// row, and they for it: a deadlock of one row (40P01), where PostgreSQL's
    /// writer has the row and goes on.
    fn give_way(&mut self, entry: &(NameId, Key), tx: TxId) {
        let Some(waiting) = self.pending.get(entry).cloned() else { return };
        for other in waiting.into_iter().filter(|t| *t != tx) {
            if let Some(holder) = self.rows.get_mut(entry)
                && let (true, true) = Self::drop_holder(holder, other)
            {
                self.rows.remove(entry);
            }
            self.not_pending(entry, other);
        }
    }

    /// Everything `tx` holds, gone. Returns how many row entries were
    /// removed.
    fn release(&mut self, tx: TxId) -> usize {
        self.release_where(tx, |_| true)
    }

    /// What `tx` holds in the spaces `space_filter` accepts, gone; the rest
    /// stays recorded under it.
    fn release_where(&mut self, tx: TxId, space_filter: impl Fn(Space) -> bool) -> usize {
        let Some(mut list) = self.owned.remove(&tx) else {
            return 0;
        };
        let kept: Vec<(Space, NameId, Key)> = {
            let mut kept = Vec::new();
            list.retain(|entry| {
                if space_filter(entry.0) {
                    true
                } else {
                    kept.push(entry.clone());
                    false
                }
            });
            kept
        };
        if !kept.is_empty() {
            self.owned.insert(tx, kept);
        }
        let mut rows_removed = 0;
        for (space, name, key) in list {
            let entry = (name, key);
            if space == Space::Row {
                self.not_pending(&entry, tx);
            }
            let map = self.map(space);
            if let Some(holder) = map.get_mut(&entry) {
                if let (_, true) = Self::drop_holder(holder, tx) {
                    map.remove(&entry);
                    if space == Space::Row {
                        rows_removed += 1;
                    }
                }
            }
        }
        rows_removed
    }

    /// The locks `tx` took after its first `kept`, gone. True if there were
    /// any. One it had and took again more strongly stays as it is.
    fn release_since(&mut self, tx: TxId, kept: usize) -> bool {
        let Some(list) = self.owned.get_mut(&tx).filter(|list| list.len() > kept) else { return false };
        let later = list.split_off(kept);
        if list.is_empty() {
            self.owned.remove(&tx);
        }
        // (Given back by itself and taken again since, one may stand in the
        // list twice.)
        let before: std::collections::HashSet<(bool, NameId, Key)> =
            self.owned.get(&tx).into_iter().flatten().map(|(s, n, k)| (*s == Space::Row, *n, k.clone())).collect();
        for (space, name, key) in later {
            if before.contains(&(space == Space::Row, name, key.clone())) {
                continue;
            }
            let entry = (name, key);
            if space == Space::Row {
                self.not_pending(&entry, tx);
            }
            let map = self.map(space);
            if let Some(holder) = map.get_mut(&entry)
                && let (_, true) = Self::drop_holder(holder, tx)
            {
                map.remove(&entry);
            }
        }
        true
    }

    /// Drops every mark `owner` made ([`RowLocks::mark_row_writes`]).
    fn forget_marks(&mut self, owner: TxId) {
        self.table_marks.remove(&owner);
        let Some(marked) = self.marked_by.remove(&owner) else {
            return;
        };
        for (table, keys) in marked {
            if let Some(rows) = self.row_marks.get_mut(&*table) {
                for key in keys {
                    if let Some(owners) = rows.get_mut(&key) {
                        owners.retain(|o| *o != owner);
                        if owners.is_empty() {
                            rows.remove(&key);
                        }
                    }
                }
                if rows.is_empty() {
                    self.row_marks.remove(&*table);
                }
            }
        }
    }

    /// Drops the marks `owner` made after `point` ([`RowLocks::marks_so_far`]).
    fn forget_marks_since(&mut self, owner: TxId, point: &MarkPoint) {
        let before = |table: &str| point.rows.iter().find(|(t, _)| **t == *table).map_or(0, |(_, n)| *n);
        let more_tables = self.table_marks.get(&owner).is_some_and(|marks| marks.iter().any(|m| !point.tables.contains(&m.table)));
        let more_rows = self.marked_by.get(&owner).is_some_and(|marked| marked.iter().any(|(t, keys)| keys.len() > before(t)));
        if more_tables || more_rows {
            *self.gave_back.entry(owner).or_default() += 1;
        }
        if let Some(marks) = self.table_marks.get_mut(&owner) {
            marks.retain(|m| point.tables.contains(&m.table));
            if marks.is_empty() {
                self.table_marks.remove(&owner);
            }
        }
        let Some(marked) = self.marked_by.get_mut(&owner) else { return };
        for (table, keys) in marked.iter_mut() {
            let Some(rows) = self.row_marks.get_mut(&**table) else { continue };
            for key in keys.drain(before(table).min(keys.len())..) {
                if let Some(owners) = rows.get_mut(&key) {
                    owners.retain(|o| *o != owner);
                    if owners.is_empty() {
                        rows.remove(&key);
                    }
                }
            }
            if rows.is_empty() {
                self.row_marks.remove(&**table);
            }
        }
        marked.retain(|_, keys| !keys.is_empty());
        if marked.is_empty() {
            self.marked_by.remove(&owner);
        }
    }

    /// Gives back memory a burst left behind. A single large `FOR UPDATE`
    /// would otherwise pin its high-water capacity for the life of the process.
    fn shrink(&mut self) {
        fn shrink_map<K: std::hash::Hash + Eq, V>(map: &mut HashMap<K, V>) {
            if map.capacity() > 64 && map.len() < map.capacity() / 4 {
                map.shrink_to(map.len() * 2);
            }
        }
        shrink_map(&mut self.rows);
        shrink_map(&mut self.referenced);
        shrink_map(&mut self.owned);
        if self.rows.is_empty() && self.referenced.is_empty() {
            self.pending.clear();
            self.names.clear();
            shrink_map(&mut self.names);
        }
    }
}

#[derive(Default)]
pub struct RowLocks {
    /// One mutex for every space: a lock is taken once per claimed row or
    /// referenced key and held for a transaction, so this is nowhere near the
    /// per-row hot path, and one lock keeps "is it still held" answerable
    /// without a second acquisition.
    inner: Mutex<Inner>,
    /// `inner.rows.len()`, readable without the mutex. Every UPDATE and
    /// DELETE asks, and nearly always the answer is "none", so it should not
    /// cost a lock round trip.
    row_count: AtomicUsize,
    /// Table locks: the one owner-keyed manager (`table_locks`,
    /// docs/persistent-indexes.md §7). Its waits share this graph: a table
    /// waiter's edges are its queue's, a row waiter's are in `waits`, and
    /// both deadlock checks walk the union (see
    /// [`RowLocks::deadlock_victim`] and [`RowLocks::table_deadlock_check`]).
    table_locks: TableLocks,
    /// Resolves a savepoint's id to the transaction that owns it. A lock is
    /// held by a transaction, not by one of its savepoints: keyed by the
    /// savepoint id it was never released by the transaction's end, and the
    /// transaction then conflicted with its own savepoint's lock.
    transactions: Option<std::sync::Arc<TransactionManager>>,
    /// Who each long-waiting transaction is waiting for: the wait-for graph a
    /// deadlock is a cycle in. Only waits that have already lasted
    /// [`DEADLOCK_TIMEOUT`] are entered, as PostgreSQL's `deadlock_timeout`
    /// does, so the graph stays empty unless something is actually stuck. A
    /// mutex of its own: lock operations never take it.
    waits: Mutex<HashMap<TxId, SmallVec<[TxId; 4]>>>,
    /// `waits.len()`, published under its mutex: clearing an owner's edge
    /// when the graph is empty (every statement's end, and since B8b every
    /// first attempt's, which is its own owner) costs one load, not the
    /// mutex.
    waits_len: AtomicUsize,
    /// Attempt id → its statement's owner O ([`RowLocks::owner_alias`]).
    aliases: dashmap::DashMap<TxId, TxId>,
    /// `aliases.len()`, readable without touching the map: with no alias in
    /// place `owner_of` is the transaction, as it always was.
    alias_count: AtomicUsize,
    /// Conflict retries that waited on the transaction they met (slice B6,
    /// finding L1; `rql::conflict_wait`). Diagnostic and for tests.
    pub conflict_waits: ConflictWaitStats,
}

/// Counts of conflict-retry waits, per retry site (`rql::conflict_wait::Site`
/// indexes them): how many waits began on a live blocker, and how many
/// ended because it did.
#[derive(Default, Debug)]
pub struct ConflictWaitStats {
    pub waits: [AtomicUsize; 3],
    pub woken: [AtomicUsize; 3],
}

impl ConflictWaitStats {
    /// (waits begun, waits ended by their blocker's end) at `site`.
    pub fn at(&self, site: usize) -> (usize, usize) {
        (self.waits[site].load(Ordering::Acquire), self.woken[site].load(Ordering::Acquire))
    }
}

/// See [`RowLocks::owner_alias`]. Dropping it ends the alias.
pub struct AliasGuard<'a> {
    locks: &'a RowLocks,
    tx: TxId,
    owner: TxId,
}

impl Drop for AliasGuard<'_> {
    fn drop(&mut self) {
        // An attempt that is its owner's own transaction (slice B8b) was
        // never aliased.
        if self.tx == self.owner {
            return;
        }
        if self.locks.aliases.remove_if(&self.tx, |_, o| *o == self.owner).is_some() {
            self.locks.alias_count.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// See [`RowLocks::waiting_guard`].
pub struct WaitingGuard<'a> {
    locks: &'a RowLocks,
    waiter: TxId,
}

impl Drop for WaitingGuard<'_> {
    fn drop(&mut self) {
        self.locks.clear_waiting(self.waiter);
    }
}

/// How long a lock wait lasts before it is checked for a deadlock.
pub const DEADLOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// A row, key or conflict wait that has lasted [`DEADLOCK_TIMEOUT`] is logged
/// once (WARN), with its holders and whether each is itself waiting for a
/// lock or is running / idle in its transaction, and again when it ends.
/// PostgreSQL's `log_lock_waits`, minus the statement text (no session
/// registry holds it). n8n's pools stalled for 60 s on .7 (2026-12-02) with
/// nothing in the log to say who held what. A wait under a second logs
/// nothing, so the cost is one clock read per poll.
pub struct WaitLog<'a> {
    locks: &'a RowLocks,
    waiter: TxId,
    table: &'a str,
    kind: &'static str,
    started: std::time::Instant,
    logged: bool,
}

impl<'a> WaitLog<'a> {
    pub fn new(locks: &'a RowLocks, waiter: TxId, table: &'a str, kind: &'static str) -> Self {
        WaitLog { locks, waiter, table, kind, started: std::time::Instant::now(), logged: false }
    }

    /// Called on each poll; logs once the wait has lasted a second.
    /// `blockers` is asked only then.
    pub fn check(&mut self, blockers: impl FnOnce() -> SmallVec<[TxId; 4]>) {
        if self.logged || self.started.elapsed() < DEADLOCK_TIMEOUT {
            return;
        }
        self.logged = true;
        let holders: Vec<String> = blockers()
            .iter()
            .map(|b| {
                let on = self.locks.waiting_on(*b);
                if on.is_empty() {
                    format!("{b} (not waiting for a lock: running, or idle in its transaction)")
                } else {
                    format!("{b} (itself waiting for {:?})", on.as_slice())
                }
            })
            .collect();
        log::warn!(
            "lock wait: transaction {} has waited {} ms for a {} on \"{}\", held by {}",
            self.waiter,
            self.started.elapsed().as_millis(),
            self.kind,
            self.table,
            if holders.is_empty() { "nobody it can name".to_string() } else { holders.join(", ") }
        );
    }
}

impl Drop for WaitLog<'_> {
    fn drop(&mut self) {
        if self.logged {
            log::warn!(
                "lock wait: transaction {} stopped waiting for a {} on \"{}\" after {} ms",
                self.waiter,
                self.kind,
                self.table,
                self.started.elapsed().as_millis()
            );
        }
    }
}

/// Everything one block's transaction holds here, as it is kept with a
/// prepared transaction and taken again after a restart
/// ([`RowLocks::held_by_block`], [`RowLocks::retake`]). Names and keys are
/// values (a table's name, a row's key as stored), never positions, so they
/// mean the same in the next run; and no name can change meanwhile, since the
/// table locks among them keep every rename and drop out.
#[cfg(feature = "sharding_2pc")]
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HeldLocks {
    pub tables: Vec<(String, TableMode)>,
    pub rows: Vec<HeldKey>,
    /// The rows it wrote ([`RowLocks::mark_row_writes`]).
    pub marks: Vec<(String, Vec<u8>)>,
    /// The tables marked whole.
    pub table_marks: Vec<String>,
}

/// One row lock, or one referenced key's.
#[cfg(feature = "sharding_2pc")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldKey {
    /// A referenced key's lock; `name` is then the table and the column
    /// ([`referenced_name`]).
    pub referenced: bool,
    pub exclusive: bool,
    pub name: String,
    pub key: Vec<u8>,
}

#[cfg(feature = "sharding_2pc")]
impl RowLocks {
    /// What the block whose root is `root` holds: its table locks, its row
    /// and referenced-key locks and its marks. Locks on a session's own
    /// temporary tables are left out: nobody else reaches those.
    pub fn held_by_block(&self, root: TxId) -> HeldLocks {
        let mut held = HeldLocks::default();
        for lock in self.table_locks.listed() {
            if lock.granted && lock.owner.id() == root && !is_temporary(&lock.table) {
                held.tables.push((lock.table.to_string(), lock.mode));
            }
        }
        let inner = self.lock();
        if let Some(owned) = inner.owned.get(&root) {
            let names: HashMap<NameId, &str> = inner.names.iter().map(|(name, id)| (*id, &**name)).collect();
            for (space, name, key) in owned {
                let map = match space {
                    Space::Row => &inner.rows,
                    Space::Referenced => &inner.referenced,
                };
                // `owned` may name a lock taken over since.
                let exclusive = match map.get(&(*name, key.clone())) {
                    Some(Holder::Exclusive(owner)) if *owner == root => true,
                    Some(Holder::Shared(owners)) if owners.contains(&root) => false,
                    _ => continue,
                };
                let Some(name) = names.get(name).filter(|n| !is_temporary(n)) else { continue };
                held.rows.push(HeldKey {
                    referenced: *space == Space::Referenced,
                    exclusive,
                    name: name.to_string(),
                    key: key.to_vec(),
                });
            }
        }
        for (table, keys) in inner.marked_by.get(&root).into_iter().flatten() {
            if !is_temporary(table) {
                held.marks.extend(keys.iter().map(|key| (table.to_string(), key.to_vec())));
            }
        }
        let whole = inner.table_marks.get(&root).into_iter().flatten();
        held.table_marks.extend(whole.filter(|t| !is_temporary(&t.table)).map(|t| t.table.to_string()));
        held
    }

    /// Block `root` has been prepared: its locks stay until its outcome
    /// ([`RowLocks::release_owner`]), and what belongs to a running session
    /// goes now. Its write tickets, which an index's seal and every strong
    /// gate would wait for, and which stand for writes that are all done; its
    /// wait-for edge; and its locks on the session's temporary tables, which
    /// that session drops when it ends. A prepared transaction waits for
    /// nobody, so it has no edges and is in no deadlock: whoever waits for it
    /// waits for the outcome, or its own `lock_timeout`.
    pub fn leave_prepared(&self, root: TxId) {
        if let Some(transactions) = &self.transactions {
            transactions.family_tickets().release(root);
        }
        self.clear_waiting_owner(root);
        for lock in self.table_locks.listed() {
            if lock.granted && lock.owner.id() == root && is_temporary(&lock.table) {
                self.table_locks.release_mode(lock.owner, &lock.table, lock.mode);
            }
        }
    }

    /// Takes `held` for `root`, a transaction still prepared from before a
    /// restart. At the open of its database, before anyone else can ask for
    /// a lock; what other prepared transactions took before it they held
    /// beside it in the run before, so nothing conflicts. The error names
    /// what could not be had.
    pub fn retake(&self, root: TxId, held: &HeldLocks) -> Result<(), String> {
        let owner = LockOwner::block(root).ok_or("not a transaction that can hold locks")?;
        let mut refused: Vec<String> = Vec::new();
        for (table, mode) in &held.tables {
            if !self.table_locks.try_acquire(owner, table, *mode) {
                refused.push(format!("{mode:?} on \"{table}\""));
            }
        }
        for lock in &held.rows {
            let space = if lock.referenced { Space::Referenced } else { Space::Row };
            let strength = if lock.exclusive { LockStrength::Update } else { LockStrength::Share };
            if self.acquire_in(space, &lock.name, &lock.key, root, strength, &|_| true, Asks::Lock) != Acquired::Yes {
                refused.push(format!("a key of \"{}\"", lock.name.replace('\0', ".")));
            }
        }
        for (table, key) in &held.marks {
            // Only a row lock refuses a mark, and the locks above are what
            // was held beside it.
            if self.mark_row_writes(table, &[key.as_slice()], root, &|_| false).is_err() {
                refused.push(format!("a written row of \"{table}\""));
            }
        }
        if !held.table_marks.is_empty() {
            let mut inner = self.lock();
            let marks = inner.table_marks.entry(root).or_default();
            for table in &held.table_marks {
                if !marks.iter().any(|m| *m.table == **table) {
                    marks.push(TableMark::new(table));
                }
            }
        }
        if refused.is_empty() { Ok(()) } else { Err(refused.join(", ")) }
    }
}

/// A statement's own relation, the table a `.crdb` file is read into, or a
/// session's temporary table: no other session's statement can name it.
#[cfg(feature = "sharding_2pc")]
pub(crate) fn is_temporary(name: &str) -> bool {
    name.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
        || name.starts_with(crate::core::tenant_quota::CLIENT_TEMP_PREFIX)
        || crate::core::rql::cte::is_file_stage(name)
}

impl RowLocks {
    /// Locks whose holders are resolved through `transactions`, so a
    /// savepoint's locks belong to its transaction.
    pub fn for_transactions(transactions: std::sync::Arc<TransactionManager>) -> Self {
        let locks = RowLocks {
            transactions: Some(transactions.clone()),
            ..Default::default()
        };
        // A table lock whose owner aborted without releasing it is nobody's
        // (`TableLocks::set_liveness`); a committed one waits for its release.
        // An autocommit statement's O is its first attempt's transaction
        // (slice B8b), which a conflict retry aborts while the statement
        // goes on holding O's locks: the scope registers O first
        // (`TransactionManager::owner_outlives`), and that is asked before
        // the outcome, so a request blocked by a retrying statement never
        // prunes its locks.
        locks.table_locks.set_liveness(move |owner| {
            transactions.outlives(owner)
                || transactions.outcome(owner) != crate::core::mvcc::TxOutcome::Aborted
        });
        locks
    }

    /// The transaction `tx` belongs to: itself, or for a savepoint the
    /// top-level transaction. Row and referenced-key locks are held by it.
    #[inline]
    pub fn txn_of(&self, tx: TxId) -> TxId {
        match &self.transactions {
            Some(manager) => manager.top_level(tx),
            None => tx,
        }
    }

    /// The lock owner `tx` acts for: its transaction, or the statement owner
    /// O that transaction is aliased to. Table locks and wait-for edges are
    /// keyed by it.
    #[inline]
    pub fn owner_of(&self, tx: TxId) -> TxId {
        let txn = self.txn_of(tx);
        if self.alias_count.load(Ordering::Acquire) == 0 {
            return txn;
        }
        self.aliases.get(&txn).map_or(txn, |o| *o)
    }

    /// Makes `tx` (an autocommit statement's attempt) act for `owner` (the
    /// statement's O) until the guard drops: its table locks and wait-for
    /// edges are O's. Its row and referenced-key locks stay its own, freed
    /// when it ends (§7 Owner; finding L4).
    ///
    /// The caller keeps the guard across the attempt's commit or abort.
    pub fn owner_alias(&self, tx: TxId, owner: LockOwner) -> AliasGuard<'_> {
        let txn = self.txn_of(tx);
        debug_assert_ne!(txn, crate::core::mvcc::transaction::FROZEN_TX, "FROZEN_TX acts for no owner");
        if txn != owner.id() && self.aliases.insert(txn, owner.id()).is_none() {
            self.alias_count.fetch_add(1, Ordering::AcqRel);
        }
        AliasGuard {
            locks: self,
            tx: txn,
            owner: owner.id(),
        }
    }

    /// Whether `owner`'s scope outlives its transaction
    /// (`TransactionManager::owner_outlives`).
    #[inline]
    fn owner_outlives(&self, owner: TxId) -> bool {
        self.transactions.as_ref().is_some_and(|m| m.outlives(owner))
    }

    /// How many ids are aliased to an owner. Diagnostic and for tests.
    pub fn alias_len(&self) -> usize {
        self.alias_count.load(Ordering::Acquire)
    }

    /// The map, even after a panic while it was held. A poisoned lock used
    /// to fail every later row-locking statement on the table until a
    /// restart, which in an embedding process is the host's restart. The
    /// guarded updates are small and finish before anything that could panic
    /// runs, so the map a panic leaves behind is still consistent.
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The wait graph, as [`Self::lock`] takes the map.
    fn waits(&self) -> std::sync::MutexGuard<'_, HashMap<TxId, SmallVec<[TxId; 4]>>> {
        self.waits.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn publish_counts(&self, inner: &Inner) {
        self.row_count.store(inner.rows.len(), Ordering::Release);
    }

    /// The shared acquire, for the row and referenced-key spaces.
    #[allow(clippy::too_many_arguments)]
    fn acquire_in(
        &self,
        space: Space,
        name: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
        asks: Asks<'_>,
    ) -> Acquired {
        let me = self.owner_of(tx);
        let tx = self.txn_of(tx);
        // `FROZEN_TX` is not a transaction: nothing ever commits or aborts it,
        // so a lock recorded under it is never released and wedges the row for
        // the life of the process. A statement running outside a transaction
        // cannot hold a lock past its own execution anyway, so it only ever
        // *checks*.
        if tx == crate::core::mvcc::transaction::FROZEN_TX {
            return match self.conflict_in(space, name, key, tx, strength, is_live) {
                Some(owner) => Acquired::Held(owner),
                None => match asks {
                    Asks::Read(live) => match self.lock().writer_on(name, key, &|o| o != me && o != tx && live(o)) {
                        Some(writer) => Acquired::Held(writer),
                        None => Acquired::Yes,
                    },
                    Asks::Lock | Asks::Write(_) => Acquired::Yes,
                },
            };
        }

        let mut inner = self.lock();
        let name_id = inner.intern(name);
        let entry_key = (name_id, Key::from_slice(key));
        let is_row = space == Space::Row;
        if is_row && inner.pending.contains_key(&entry_key) && inner.marked(name, key, me) {
            inner.give_way(&entry_key, tx);
        }
        // A row it has already is its own whatever is marked since: a writer
        // of the whole table still has to ask for this lock.
        let had = is_row
            && !inner.is_pending(&entry_key, tx)
            && match inner.rows.get(&entry_key) {
                Some(Holder::Exclusive(owner)) => *owner == tx,
                Some(Holder::Shared(owners)) => owners.contains(&tx),
                None => false,
            };
        let mut dead: SmallVec<[TxId; 2]> = SmallVec::new();
        let exclusive = matches!(strength, LockStrength::Update);
        let decision = decide(
            inner.map(space).get_mut(&entry_key),
            tx,
            exclusive,
            is_live,
            &mut dead,
        );
        let outcome = match decision {
            Decision::Return(outcome) => outcome,
            Decision::Joined { newly } => {
                if newly {
                    inner
                        .owned
                        .entry(tx)
                        .or_default()
                        .push((space, entry_key.0, entry_key.1.clone()));
                }
                Acquired::Yes
            }
            Decision::Insert { already_mine } => {
                let holder = if exclusive {
                    Holder::Exclusive(tx)
                } else {
                    Holder::Shared(smallvec::smallvec![tx])
                };
                inner.map(space).insert(entry_key.clone(), holder);
                if !already_mine {
                    inner
                        .owned
                        .entry(tx)
                        .or_default()
                        .push((space, entry_key.0, entry_key.1.clone()));
                }
                Acquired::Yes
            }
        };
        // The writers are asked for in the same turn of the mutex the lock is
        // put in: a writer that looks in between would take a lock that waits
        // for it for one that has the row.
        let outcome = match (outcome, asks) {
            (Acquired::Yes, Asks::Read(live) | Asks::Write(live)) if is_row && !had => {
                match inner.writer_on(name, key, &|o| o != me && o != tx && live(o)) {
                    Some(writer) => {
                        if !inner.is_pending(&entry_key, tx) {
                            inner.pending.entry(entry_key).or_default().push(tx);
                        }
                        if matches!(asks, Asks::Read(_)) { Acquired::Held(writer) } else { Acquired::Yes }
                    }
                    None => {
                        inner.not_pending(&entry_key, tx);
                        Acquired::Yes
                    }
                }
            }
            (outcome, _) => outcome,
        };
        // Holders found dead lose everything they hold, so an owner whose
        // transaction ended without running cleanup does not leave its index
        // entry behind. Done after the entry above was rewritten: `release`
        // only removes what the dead owner still holds, and this is now `tx`'s.
        for owner in dead {
            inner.release(owner);
        }
        self.publish_counts(&inner);
        outcome
    }

    fn conflict_in(
        &self,
        space: Space,
        name: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> Option<TxId> {
        let tx = self.txn_of(tx);
        let mut inner = self.lock();
        let name_id = *inner.names.get(name)?;
        let map = inner.map(space);
        match map.get(&(name_id, Key::from_slice(key)))? {
            Holder::Exclusive(owner) if *owner != tx && is_live(*owner) => Some(*owner),
            Holder::Shared(owners) if matches!(strength, LockStrength::Update) => {
                owners.iter().find(|o| **o != tx && is_live(**o)).copied()
            }
            _ => None,
        }
    }

    /// Takes `strength` on one row for `tx`, or reports who has it.
    ///
    /// Re-taking a lock the caller already holds succeeds: the claim idiom
    /// selects rows `FOR UPDATE` and then updates them in the same
    /// transaction, which asks for the same lock twice.
    pub fn acquire(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> Acquired {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        self.acquire_in(Space::Row, table, key, tx, strength, is_live, Asks::Lock)
    }

    /// [`Self::acquire`] for a locking read, which also waits for a writer
    /// that marked the row ([`Self::mark_row_writes`]) and for which
    /// `owner_live` still holds: `Held` names it. The lock is in place then,
    /// before any writer to come, but gives way to the one that is waited
    /// for, until this is asked again and answers `Yes`.
    pub fn acquire_to_read(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
        owner_live: &dyn Fn(TxId) -> bool,
    ) -> Acquired {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        self.acquire_in(Space::Row, table, key, tx, strength, is_live, Asks::Read(owner_live))
    }

    /// [`Self::acquire`] for a write of the row. Another writer's mark does
    /// not refuse it (a mark on the whole table says nothing of this row), but
    /// the lock gives way to that writer: whether the row was changed is asked
    /// of the row, before it is written.
    pub fn acquire_to_write(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        is_live: &dyn Fn(TxId) -> bool,
        owner_live: &dyn Fn(TxId) -> bool,
    ) -> Acquired {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        self.acquire_in(Space::Row, table, key, tx, LockStrength::Update, is_live, Asks::Write(owner_live))
    }

    /// Whether `tx`'s transaction already holds a row lock on this row, of
    /// either strength. A locking read asks before it acquires: a row it
    /// locked earlier cannot have changed under it since, and one it locks
    /// now may have been changed after its scan's snapshot (the executor's
    /// `lock_selected_rows`). Not of a lock that waits for a writer.
    pub fn holds(&self, table: &str, key: &[u8], tx: TxId) -> bool {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        if self.row_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        let tx = self.txn_of(tx);
        let inner = self.lock();
        let Some(name_id) = inner.names.get(table).copied() else {
            return false;
        };
        let entry = (name_id, Key::from_slice(key));
        let held = match inner.rows.get(&entry) {
            Some(Holder::Exclusive(owner)) => *owner == tx,
            Some(Holder::Shared(owners)) => owners.contains(&tx),
            None => false,
        };
        held && !inner.is_pending(&entry, tx)
    }

    /// Who holds a conflicting lock on this row, without taking one.
    ///
    /// The read-only half of [`RowLocks::acquire`], for callers that must not
    /// record ownership.
    pub fn conflict(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> Option<TxId> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        if self.row_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.conflict_in(Space::Row, table, key, tx, strength, is_live)
    }

    /// Locks a referenced key — the value `column` of `table` holds — for a
    /// foreign-key check or for the write that would remove it.
    ///
    /// PostgreSQL's `FOR KEY SHARE` and its conflict with a `DELETE`: a child
    /// insert takes [`LockStrength::Share`] on the parent key it references and
    /// holds it to commit, and a `DELETE` of the parent takes
    /// [`LockStrength::Update`] on the same key before deciding what its
    /// referencing rows mean. Whichever comes second waits for the first, so
    /// the two can never both commit and leave an orphan.
    ///
    /// A space of its own rather than the row space: `FOR UPDATE` locks are
    /// keyed by the table's identifying column, which need not be the
    /// referenced one, and an `UPDATE` of a non-key column must not wait for a
    /// child insert — `FOR NO KEY UPDATE` does not conflict with `FOR KEY
    /// SHARE` either. `key` is the value's *stored* bytes, so both sides name
    /// one key however the literal that found it was spelled.
    pub fn acquire_referenced(
        &self,
        table: &str,
        column: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> Acquired {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let name = referenced_name(table, column);
        self.acquire_in(Space::Referenced, &name, key, tx, strength, is_live, Asks::Lock)
    }

    /// The table-lock manager.
    pub fn table_locks(&self) -> &TableLocks {
        &self.table_locks
    }

    /// Takes `mode` on `table` for `tx`'s owner if it can be had at once,
    /// queueing nothing, or reports one owner it conflicts with. The
    /// synchronous probe the owner tests use; statements wait through
    /// [`RowLocks::wait_for_table`]. Under `FROZEN_TX`, which owns nothing,
    /// it only checks.
    pub fn acquire_table(&self, table: &str, tx: TxId, mode: TableMode) -> Acquired {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let id = self.owner_of(tx);
        let Some(owner) = LockOwner::block(id) else {
            return match self.table_conflict(table, tx, mode != TableMode::AccessShare) {
                Some(holder) => Acquired::Held(holder),
                None => Acquired::Yes,
            };
        };
        if self.table_locks.try_acquire(owner, table, mode) {
            return Acquired::Yes;
        }
        // A refused strong request migrated the table's fast-path entries,
        // and a weak one conflicts only with S and AE, so the main path names
        // every conflicting holder. None is a conflicting waiter ahead.
        let holder = self
            .table_locks
            .conflicting_holder(owner, table, mode)
            .map_or(0, |o| o.id());
        Acquired::Held(holder)
    }

    /// Who, other than `tx`'s owner, holds a table lock a write
    /// (`for_write`: ROW EXCLUSIVE) or a read (ACCESS SHARE) would conflict
    /// with. Diagnostic and for tests: statements take the lock instead.
    pub fn table_conflict(&self, table: &str, tx: TxId, for_write: bool) -> Option<TxId> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let id = self.owner_of(tx);
        // `FROZEN_TX` is nobody's owner, so everything held is another's.
        let owner = LockOwner::block(id).unwrap_or(LockOwner::block(u64::MAX).expect("a real id"));
        let mode = if for_write { TableMode::RowExclusive } else { TableMode::AccessShare };
        self.table_locks.conflicting_holder(owner, table, mode).map(|o| o.id())
    }

    /// Waits for `mode` on `table` for `owner`: the one table-lock wait
    /// (§7 "The wait"), granted in the manager's queue order, failing with
    /// [`LockError::Timeout`] past `timeout`, [`LockError::Cancelled`] once
    /// `cancelled` says so, and [`LockError::Deadlock`] when the check over
    /// the whole graph, rows included, picks it.
    pub async fn wait_for_table(
        &self,
        owner: LockOwner,
        table: &str,
        mode: TableMode,
        role: WaitRole,
        timeout: LockTimeout,
        cancelled: &(dyn Fn() -> bool + Sync),
    ) -> Result<(), LockError> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        self.table_locks
            .acquire_with(owner, table, mode, role, timeout, cancelled, &|o| self.table_deadlock_check(o))
            .await
    }

    /// The table side of the one deadlock check: the manager's own cycle
    /// search, with the row and referenced-key waits recorded here as the
    /// edges of owners that wait outside it. The edges are copied first, so
    /// the graph mutex is never held while the manager's is taken.
    pub fn table_deadlock_check(&self, owner: LockOwner) -> Option<LockOwner> {
        let outside = self.waits().clone();
        self.table_locks.deadlock_check_with(owner, &outside)
    }

    /// Releases everything `tx` holds and everything its owner holds: both
    /// halves below at once. Not what a transaction's end does any more (see
    /// [`RowLocks::release_rows`]); kept for callers that own both.
    pub fn release_all(&self, tx: TxId) {
        self.release_rows(tx);
        if let Some(owner) = LockOwner::block(self.owner_of(tx)) {
            self.release_owner(owner);
        }
    }

    /// Releases the row and referenced-key locks of `tx`'s transaction.
    /// Called when a transaction ends, however it ends, including an
    /// autocommit attempt that conflicted: its owner's table locks survive it
    /// (finding L4) and go with [`RowLocks::release_owner`].
    ///
    /// Proportional to what `tx` holds, not to every lock in the database: it
    /// runs on every commit, under the one mutex every lock operation takes.
    pub fn release_rows(&self, tx: TxId) {
        let txn = self.txn_of(tx);
        // The edge belongs to the owner. An attempt's wait has ended (its
        // guard cleared the edge) before the attempt can end, so clearing here
        // only matters for a transaction that is its own owner, as before.
        if self.owner_of(tx) == txn {
            self.clear_waiting(txn);
        }
        let mut inner = self.lock();
        if !inner.owned.contains_key(&txn) {
            return;
        }
        inner.release(txn);
        inner.shrink();
        self.publish_counts(&inner);
    }

    /// Marks the rows `tx`'s owner is about to stamp in `table`, by row-lock
    /// key, or names the live transaction holding a row lock on one of them
    /// (the writer is refused, as the slow path refuses it).
    ///
    /// The lock check and the mark are one critical section of the mutex a
    /// locker's lock is inserted under before it asks
    /// [`RowLocks::row_writer_on`]: either the writer finds the locker's lock,
    /// or the locker finds the writer's mark and waits for its owner to end.
    /// The fast path (no row locked anywhere at the statement's check) took
    /// no row lock and stamped regardless, so a locker that came between the
    /// check and the stamp locked and read a row the writer then changed and
    /// committed: a lost update. A whole-table mark (`31f88c2`) closed that
    /// and stopped every locker of the table, including a `SKIP LOCKED` queue
    /// claim on other rows; a row's mark stops only that row's.
    ///
    /// Past [`ROW_MARKS_PER_TABLE`] rows of one table an owner's marks become
    /// one mark on the table. The mark lasts to the owner's end
    /// ([`RowLocks::release_owner`]): the write is uncommitted until then. An
    /// autocommit attempt that is replayed takes its marks with it
    /// ([`RowLocks::forget_ended_marks`]).
    pub fn mark_row_writes(
        &self,
        table: &str,
        keys: &[&[u8]],
        tx: TxId,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> Result<Marked, TxId> {
        self.mark_statement_writes(table, keys, tx, is_live, false)
    }

    /// [`Self::mark_row_writes`] for a statement that stops asking once the
    /// table is marked whole. With `begins`, for the first time: where the
    /// answer is [`Marked::Table`], the statement counts as writing until it
    /// says [`Self::table_write_done`].
    pub fn mark_statement_writes(
        &self,
        table: &str,
        keys: &[&[u8]],
        tx: TxId,
        is_live: &dyn Fn(TxId) -> bool,
        begins: bool,
    ) -> Result<Marked, TxId> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let txn = self.txn_of(tx);
        // Nothing ends `FROZEN_TX`, so a mark under it would never go.
        if txn == crate::core::mvcc::transaction::FROZEN_TX || keys.is_empty() {
            return Ok(Marked::Rows);
        }
        let owner = self.owner_of(tx);
        let mut inner = self.lock();
        let mut gave_way = false;
        if !inner.rows.is_empty() {
            if let Some(name_id) = inner.names.get(table).copied() {
                // Whoever has the row's own lock is not held up for the sake of
                // one who waits for another row: that one's writer may be
                // waiting for this row (40P01).
                let own = keys.first().map(|key| (name_id, Key::from_slice(key))).is_some_and(|entry| {
                    matches!(inner.rows.get(&entry), Some(Holder::Exclusive(o)) if *o == txn) && !inner.is_pending(&entry, txn)
                });
                for key in keys {
                    if own && *key == crate::core::row::identifying_key::RowLockKey::ANY_NULL {
                        continue;
                    }
                    if !inner.pending.is_empty() && inner.marked(table, key, owner) {
                        inner.give_way(&(name_id, Key::from_slice(key)), txn);
                        gave_way = true;
                    }
                    let holder = match inner.rows.get(&(name_id, Key::from_slice(key))) {
                        Some(Holder::Exclusive(o)) => (*o != txn && is_live(*o)).then_some(*o),
                        Some(Holder::Shared(os)) => os.iter().find(|o| **o != txn && is_live(**o)).copied(),
                        None => None,
                    };
                    if let Some(holder) = holder {
                        self.publish_counts(&inner);
                        return Err(holder);
                    }
                }
            }
        }
        if gave_way {
            self.publish_counts(&inner);
        }
        let begin = |mark: &mut TableMark| {
            if begins {
                mark.writing += 1;
                mark.begun += 1;
            }
        };
        if let Some(mark) = inner.table_marks.get_mut(&owner).and_then(|t| t.iter_mut().find(|m| &*m.table == table)) {
            begin(mark);
            return Ok(Marked::Table);
        }
        let marked = inner.marked_by.get(&owner).and_then(|m| m.get(table)).map_or(0, Vec::len);
        if marked + keys.len() > ROW_MARKS_PER_TABLE {
            let mut mark = TableMark::new(table);
            begin(&mut mark);
            inner.table_marks.entry(owner).or_default().push(mark);
            return Ok(Marked::Table);
        }
        let Inner { row_marks, marked_by, .. } = &mut *inner;
        if !row_marks.contains_key(table) {
            row_marks.insert(table.into(), HashMap::new());
        }
        let rows = row_marks.get_mut(table).expect("just made");
        let by_table = marked_by.entry(owner).or_default();
        if !by_table.contains_key(table) {
            by_table.insert(table.into(), Vec::new());
        }
        let mine = by_table.get_mut(table).expect("just made");
        for key in keys {
            let owners = rows.entry(Key::from_slice(key)).or_default();
            if !owners.contains(&owner) {
                owners.push(owner);
                mine.push(Key::from_slice(key));
            }
        }
        Ok(Marked::Rows)
    }

    /// The end of the writes of a statement of `owner`'s that began them
    /// under its mark on `table` ([`Self::mark_statement_writes`]).
    pub fn table_write_done(&self, table: &str, owner: TxId) {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        if let Some(mark) =
            self.lock().table_marks.get_mut(&owner).and_then(|t| t.iter_mut().find(|m| &*m.table == table))
        {
            mark.writing = mark.writing.saturating_sub(1);
        }
    }

    /// The one writer `tx` waits for on this row with its lock in place
    /// ([`Self::acquire_to_read`]), where that is only for its mark on the
    /// whole table and none of its statements is at its writes: with a number
    /// that changes when one begins. What it has written is there to be read
    /// then, and what it writes from now on it asks for.
    pub fn idle_table_writer(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        is_live_owner: &dyn Fn(TxId) -> bool,
    ) -> Option<(TxId, u64)> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let (me, txn) = (self.owner_of(tx), self.txn_of(tx));
        let inner = self.lock();
        let name_id = *inner.names.get(table)?;
        if !inner.is_pending(&(name_id, Key::from_slice(key)), txn) {
            return None;
        }
        inner.idle_table_writer(table, key, &|o| o != me && o != txn && is_live_owner(o))
    }

    /// Gives `tx` the row it waits for, the lock of which is in place
    /// ([`Self::acquire_to_read`]), beside the writer `beside`
    /// ([`Self::idle_table_writer`]), which was found not to have written it.
    /// False where that no longer holds: a statement of the writer's has begun
    /// since, or another has marked the row.
    pub fn take_beside(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        beside: (TxId, u64),
        is_live_owner: &dyn Fn(TxId) -> bool,
    ) -> bool {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let (me, txn) = (self.owner_of(tx), self.txn_of(tx));
        let mut inner = self.lock();
        let Some(name_id) = inner.names.get(table).copied() else { return false };
        let entry = (name_id, Key::from_slice(key));
        if !inner.is_pending(&entry, txn)
            || inner.idle_table_writer(table, key, &|o| o != me && o != txn && is_live_owner(o)) != Some(beside)
        {
            return false;
        }
        inner.not_pending(&entry, txn);
        true
    }

    /// An owner other than `tx`'s that marked `key` of `table` (or the whole
    /// table) as being written, and is still live: the one a locker that has
    /// just taken that row's lock must wait for before it reads the row.
    pub fn row_writer_on(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        is_live_owner: &dyn Fn(TxId) -> bool,
    ) -> Option<TxId> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let (me, txn) = (self.owner_of(tx), self.txn_of(tx));
        let inner = self.lock();
        inner.writer_on(table, key, &|o| o != me && o != txn && is_live_owner(o))
    }

    /// Every owner [`Self::row_writer_on`] could name: whoever waits for the
    /// row waits for all of them, and a deadlock through one that was not
    /// named was not seen.
    pub fn row_writers(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        is_live_owner: &dyn Fn(TxId) -> bool,
    ) -> SmallVec<[TxId; 4]> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let (me, txn) = (self.owner_of(tx), self.txn_of(tx));
        let inner = self.lock();
        let of_row = inner.row_marks.get(table).and_then(|rows| rows.get(key)).into_iter().flatten().copied();
        let of_table =
            inner.table_marks.iter().filter(|(_, marks)| marks.iter().any(|m| &*m.table == table)).map(|(o, _)| *o);
        of_row.chain(of_table).filter(|o| *o != me && *o != txn && is_live_owner(*o)).collect()
    }

    /// Whom a write by `tx` that `holder` keeps from this row is to wait for.
    /// Where `holder` only waits itself, for a writer of the row
    /// ([`Self::acquire_to_read`]), that writer: `holder` may give up, and its
    /// transaction go on for long without the row. Its place is met again
    /// when the write is run again. Not for a mark on the whole table, beside
    /// which `holder` may have the row in a moment.
    pub fn blocker_behind(
        &self,
        table: &str,
        key: &[u8],
        holder: TxId,
        tx: TxId,
        is_live: &dyn Fn(TxId) -> bool,
        is_live_owner: &dyn Fn(TxId) -> bool,
    ) -> TxId {
        let folded = &*crate::core::mvcc::fold_lock_name(table);
        let (its, me, txn) = (self.owner_of(holder), self.owner_of(tx), self.txn_of(tx));
        let writer = {
            let inner = self.lock();
            let Some(name_id) = inner.names.get(folded).copied() else { return holder };
            if !inner.is_pending(&(name_id, Key::from_slice(key)), holder) {
                return holder;
            }
            let writers = inner.row_marks.get(folded).and_then(|rows| rows.get(key));
            let other = |o: TxId| o != its && o != holder && o != me && o != txn && is_live_owner(o);
            writers.and_then(|owners| owners.iter().copied().find(|o| other(*o)))
        };
        writer.and_then(|writer| self.acting_for(writer, is_live)).unwrap_or(holder)
    }

    /// The transaction in progress that acts for `owner`: the one aliased to
    /// it, or else itself. The alias first: the owner of a statement that
    /// runs in blocks of its own (a `DO` that commits) is in progress until
    /// the statement ends, and what it wrote is free at the block's end.
    /// `None` between an autocommit statement's attempts. Walks the aliases,
    /// so only for a wait or a replay.
    pub fn acting_for(&self, owner: TxId, is_live: &dyn Fn(TxId) -> bool) -> Option<TxId> {
        if self.alias_count.load(Ordering::Acquire) > 0 {
            let attempts: SmallVec<[TxId; 2]> =
                self.aliases.iter().filter(|entry| *entry.value() == owner).map(|entry| *entry.key()).collect();
            if let Some(tx) = attempts.into_iter().find(|tx| is_live(*tx)) {
                return Some(tx);
            }
        }
        is_live(owner).then_some(owner)
    }

    /// Drops `owner`'s marks once nothing acts for it: its attempt was
    /// aborted and it is about to wait and replay. What the marks guarded is
    /// gone, and left to the statement's end they kept a locker of those rows
    /// waiting for a statement that may be waiting for the locker.
    pub fn forget_ended_marks(&self, owner: TxId, is_live: &dyn Fn(TxId) -> bool) {
        if self.acting_for(owner, is_live).is_none() {
            self.lock().forget_marks(owner);
        }
    }

    /// What `tx`'s owner has marked so far, for [`Self::forget_marks_since`].
    pub fn marks_so_far(&self, tx: TxId) -> MarkPoint {
        let owner = self.owner_of(tx);
        let inner = self.lock();
        MarkPoint {
            rows: inner.marked_by.get(&owner).into_iter().flatten().map(|(t, keys)| (t.clone(), keys.len())).collect(),
            tables: inner.table_marks.get(&owner).into_iter().flatten().map(|m| m.table.clone()).collect(),
            locks: inner.owned.get(&self.txn_of(tx)).map_or(0, Vec::len),
        }
    }

    /// Drops the marks of an attempt that met another writer and is over,
    /// before its statement waits for that one with its transaction still
    /// open: those made since `point`. A reader of one of those rows waited
    /// for this statement, with its lock in place, and the other writer for
    /// that reader (40P01).
    ///
    /// With them the row locks the attempt took, which it asks for again: two
    /// upserts, one with the lock of a row and at the wait for the other that
    /// had written it, waited for each other.
    pub fn forget_marks_since(&self, tx: TxId, point: &MarkPoint) {
        let (owner, txn) = (self.owner_of(tx), self.txn_of(tx));
        let mut inner = self.lock();
        inner.forget_marks_since(owner, point);
        if inner.release_since(txn, point.locks) {
            *inner.gave_back.entry(owner).or_default() += 1;
            self.publish_counts(&inner);
        }
    }

    /// How often `tx`'s owner has given marks back. Who met one of them waits
    /// for the owner's end, and tries again when this has grown: the owner may
    /// be waiting for it by now.
    pub fn gave_back(&self, tx: TxId) -> u64 {
        let owner = self.owner_of(tx);
        self.lock().gave_back.get(&owner).copied().unwrap_or(0)
    }

    /// Gives back a row lock `tx` took and will not keep (a `SKIP LOCKED` or
    /// `NOWAIT` that met a fast-path writer after taking it).
    pub fn release_row(&self, table: &str, key: &[u8], tx: TxId) {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let tx = self.txn_of(tx);
        let mut inner = self.lock();
        let Some(name_id) = inner.names.get(table).copied() else {
            return;
        };
        let entry = (name_id, Key::from_slice(key));
        inner.not_pending(&entry, tx);
        if let Some(holder) = inner.rows.get_mut(&entry) {
            if let (true, true) = Inner::drop_holder(holder, tx) {
                inner.rows.remove(&entry);
            }
        }
        self.publish_counts(&inner);
    }

    /// Gives back the place of `tx`'s that still waits for a writer of the row
    /// ([`Self::acquire_to_read`]), if there is one: whoever waited has given
    /// up. A lock it has stays.
    pub fn stop_waiting_for_row(&self, table: &str, key: &[u8], tx: TxId) {
        let folded = &*crate::core::mvcc::fold_lock_name(table);
        let txn = self.txn_of(tx);
        let waits = {
            let inner = self.lock();
            inner.names.get(folded).is_some_and(|id| inner.is_pending(&(*id, Key::from_slice(key)), txn))
        };
        if waits {
            self.release_row(table, key, tx);
        }
    }

    /// Releases everything `owner` holds: its table locks, anything its own
    /// transaction id still holds in the row spaces, its wait-for edge and
    /// any alias still pointing at it. Called once the statement's or block's
    /// last durability step is done (§7 Lifetime; finding L4), on every exit
    /// path.
    pub fn release_owner(&self, owner: LockOwner) {
        let id = owner.id();
        // The family's write tickets first, with nothing else changed yet:
        // its outcome is final and its post-commit work done (§2 Ticket
        // lifetime), and by the time a strong lock its table locks held off
        // is granted, no ticket of this family counts on a gate word.
        if let Some(transactions) = &self.transactions {
            transactions.family_tickets().release(id);
        }
        if self.alias_count.load(Ordering::Acquire) > 0 {
            let before = self.aliases.len();
            self.aliases.retain(|_, o| *o != id);
            let removed = before.saturating_sub(self.aliases.len());
            if removed > 0 {
                self.alias_count.fetch_sub(removed, Ordering::AcqRel);
            }
        }
        self.clear_waiting_owner(id);
        self.table_locks.release_owner(owner);
        let mut inner = self.lock();
        inner.gave_back.remove(&id);
        inner.forget_marks(id);
        if !inner.owned.contains_key(&id) {
            return;
        }
        inner.release(id);
        inner.shrink();
        self.publish_counts(&inner);
    }

    /// Whether `owner` still holds (or awaits) a table lock. Diagnostic and
    /// for tests.
    pub fn owner_holds_tables(&self, owner: TxId) -> bool {
        LockOwner::block(owner).is_some_and(|o| self.table_locks.holds_any(o))
    }

    /// Whether `tx`'s transaction holds a row lock on a row of `table`. A
    /// DDL that would change what those locks are keyed by (the table's name,
    /// the key that names its rows) asks first: after it, the locks would
    /// name rows nobody looks up, and the rows would be unprotected.
    pub fn txn_holds_rows_on(&self, table: &str, tx: TxId) -> bool {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        if self.row_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        let txn = self.txn_of(tx);
        let inner = self.lock();
        let Some(name_id) = inner.names.get(table).copied() else {
            return false;
        };
        inner.owned.get(&txn).is_some_and(|list| {
            list.iter().any(|(space, name, key)| {
                matches!(space, Space::Row)
                    && *name == name_id
                    && match inner.rows.get(&(*name, key.clone())) {
                        Some(Holder::Exclusive(owner)) => *owner == txn,
                        Some(Holder::Shared(owners)) => owners.contains(&txn),
                        None => false,
                    }
            })
        })
    }

    /// Whether `tx`'s transaction still holds a row or referenced-key lock.
    /// Diagnostic and for tests.
    pub fn txn_holds_rows(&self, tx: TxId) -> bool {
        let txn = self.txn_of(tx);
        self.lock().owned.get(&txn).is_some_and(|list| !list.is_empty())
    }

    fn blockers_of(holder: Option<&Holder>, tx: TxId, exclusive: bool, is_live: &dyn Fn(TxId) -> bool) -> SmallVec<[TxId; 4]> {
        match holder {
            Some(Holder::Exclusive(owner)) if *owner != tx && is_live(*owner) => {
                smallvec::smallvec![*owner]
            }
            Some(Holder::Shared(owners)) if exclusive => owners
                .iter()
                .copied()
                .filter(|o| *o != tx && is_live(*o))
                .collect(),
            _ => SmallVec::new(),
        }
    }

    fn blockers_in(
        &self,
        space: Space,
        name: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> SmallVec<[TxId; 4]> {
        let me = self.owner_of(tx);
        let tx = self.txn_of(tx);
        let mut inner = self.lock();
        let Some(name_id) = inner.names.get(name).copied() else {
            return SmallVec::new();
        };
        let exclusive = matches!(strength, LockStrength::Update);
        let entry = (name_id, Key::from_slice(key));
        let mut blockers = Self::blockers_of(inner.map(space).get(&entry), tx, exclusive, is_live);
        // Not those that wait for `tx` (`Inner::give_way`).
        if space == Space::Row && !blockers.is_empty() && inner.pending.contains_key(&entry) && inner.marked(name, key, me) {
            blockers.retain(|o| !inner.is_pending(&entry, *o));
        }
        blockers
    }

    /// Every live transaction a row lock request by `tx` is blocked by — all
    /// sharers, not just the first, so no cycle through any of them is missed.
    pub fn row_blockers(
        &self,
        table: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> SmallVec<[TxId; 4]> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        self.blockers_in(Space::Row, table, key, tx, strength, is_live)
    }

    /// [`Self::row_blockers`] for a referenced-key lock.
    pub fn referenced_blockers(
        &self,
        table: &str,
        column: &str,
        key: &[u8],
        tx: TxId,
        strength: LockStrength,
        is_live: &dyn Fn(TxId) -> bool,
    ) -> SmallVec<[TxId; 4]> {
        let table = &*crate::core::mvcc::fold_lock_name(table);
        let name = referenced_name(table, column);
        self.blockers_in(Space::Referenced, &name, key, tx, strength, is_live)
    }

    /// Records that `waiter` is waiting for `blockers`. Called by a wait loop
    /// once its wait has lasted [`DEADLOCK_TIMEOUT`], and on every poll after
    /// that, so the edge follows the holder as it changes.
    pub fn set_waiting(&self, waiter: TxId, blockers: &[TxId]) {
        let waiter = self.owner_of(waiter);
        if waiter == crate::core::mvcc::transaction::FROZEN_TX {
            // Its edge is dropped, which is only harmless while it holds
            // nothing anyone could wait for: `FROZEN_TX` never holds a table
            // lock (§7 Owner; `LockOwner` cannot be built from it).
            debug_assert!(
                !self.owner_holds_tables(waiter),
                "FROZEN_TX holds a table lock, so its dropped edge can hide a cycle"
            );
            return;
        }
        let mut waits = self.waits();
        if blockers.is_empty() {
            waits.remove(&waiter);
        } else {
            waits.insert(waiter, blockers.iter().map(|b| self.owner_of(*b)).collect());
        }
        self.waits_len.store(waits.len(), Ordering::Release);
    }

    /// Every wait for another transaction's row or referenced key that has
    /// lasted [`DEADLOCK_TIMEOUT`]: who waits, and for whom. For `pg_locks`.
    pub fn listed_waits(&self) -> Vec<(TxId, SmallVec<[TxId; 4]>)> {
        self.waits().iter().map(|(waiter, blockers)| (*waiter, blockers.clone())).collect()
    }

    /// `waiter` is no longer waiting — it got the lock, gave up, or ended.
    pub fn clear_waiting(&self, waiter: TxId) {
        self.clear_waiting_owner(self.owner_of(waiter));
    }

    fn clear_waiting_owner(&self, waiter: TxId) {
        // An edge of `waiter`'s was entered by `waiter`'s own task, after
        // which the count it published is at least one: zero means it has
        // none to clear.
        if self.waits_len.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut waits = self.waits();
        waits.remove(&waiter);
        self.waits_len.store(waits.len(), Ordering::Release);
        if waits.is_empty() && waits.capacity() > 64 {
            waits.shrink_to(0);
        }
    }

    /// Whether `waiter` is on a cycle of the wait-for graph **and** is the
    /// one member of that cycle that should give up. Every participant asks;
    /// exactly one is told yes, so the others go on waiting and get their
    /// locks once the victim's transaction ends.
    ///
    /// The graph is one with the table locks' (§7): a member waiting for a
    /// table lock has its queue's edges ([`TableLocks::blockers`]), any other
    /// the edges recorded here. A cycle of row waits alone fails its
    /// youngest member, the highest id, as the least work is lost. A cycle
    /// through a table wait is decided by the table locks' rule
    /// ([`choose_victim`]: a DDL, then an S, X or AE requester, then the
    /// youngest that is not an autocommit reader), which the table side
    /// applies to the same cycle; when it picks a table waiter, the table
    /// side fails that wait and every row waiter here is told no.
    pub fn deadlock_victim(&self, waiter: TxId, is_live: &dyn Fn(TxId) -> bool) -> bool {
        let waiter = self.owner_of(waiter);
        self.cycle_through(waiter, is_live)
            .is_some_and(|members| Self::victim_of(&members).is_some_and(|v| v.id() == waiter))
    }

    /// [`RowLocks::deadlock_victim`] for a conflict retry's wait (slice B6,
    /// finding L1), which also settles a cycle whose victim waits for a
    /// table lock: that wait is failed now, through the table side's check
    /// from the victim, rather than when the victim's own poll next asks.
    /// A conflict wait is bounded (its retry budget), so it cannot rely on
    /// the victim's `deadlock_timeout` coming round before the budget ends.
    pub fn conflict_deadlock_victim(&self, waiter: TxId, is_live: &dyn Fn(TxId) -> bool) -> bool {
        let waiter = self.owner_of(waiter);
        let Some(members) = self.cycle_through(waiter, is_live) else {
            return false;
        };
        let Some(victim) = Self::victim_of(&members) else {
            return false;
        };
        if victim.id() == waiter {
            return true;
        }
        if members.iter().any(|m| m.owner == victim && m.mode.is_some()) {
            let outside = self.waits().clone();
            let _ = self.table_locks.deadlock_check_with(victim, &outside);
        }
        false
    }

    /// The members of a cycle of the one graph through `waiter` (an owner
    /// id), each weighed as it was found: a table waiter with the mode and
    /// role its edges were read with (`TableLocks::wait_edges`, one lock),
    /// any other as a row waiter. `None` when there is no cycle.
    fn cycle_through(&self, waiter: TxId, is_live: &dyn Fn(TxId) -> bool) -> Option<SmallVec<[CycleMember; 8]>> {
        // Copied, so the graph mutex is not held while the table locks' is
        // taken below (the table side takes them in the other order).
        let waits = self.waits().clone();
        if !waits.contains_key(&waiter) {
            return None;
        }
        let row_member = |node: TxId| LockOwner::block(node).map(|owner| CycleMember { owner, mode: None, role: WaitRole::Other });
        let edges_of = |node: TxId| -> Option<(SmallVec<[TxId; 4]>, Option<CycleMember>)> {
            if let Some(e) = waits.get(&node) {
                return Some((e.clone(), row_member(node)));
            }
            let owner = LockOwner::block(node)?;
            let (blockers, mode, role) = self.table_locks.wait_edges(owner)?;
            (!blockers.is_empty()).then(|| {
                (
                    blockers.iter().map(|o| o.id()).collect(),
                    Some(CycleMember { owner, mode: Some(mode), role }),
                )
            })
        };
        // Depth-first from the waiter, looking for a path back to it.
        let mut path: Vec<(Option<CycleMember>, SmallVec<[TxId; 4]>, usize)> =
            vec![(row_member(waiter), waits.get(&waiter).cloned().unwrap_or_default(), 0)];
        let mut visited: std::collections::HashSet<TxId> = std::collections::HashSet::new();
        visited.insert(waiter);
        while let Some((_, edges, next)) = path.last_mut() {
            if *next >= edges.len() {
                path.pop();
                continue;
            }
            let to = edges[*next];
            *next += 1;
            if to == waiter {
                return Some(path.iter().filter_map(|(m, ..)| *m).collect());
            }
            // A finished holder is not waiting for anything; nor is one
            // waiting nowhere. `to` is an owner: one whose transaction ended
            // while its scope goes on (an autocommit statement retrying after
            // its first attempt, which is O, aborted; slice B8b) is live.
            if !(is_live(to) || self.owner_outlives(to)) || !visited.insert(to) {
                continue;
            }
            let Some((e, member)) = edges_of(to) else {
                continue;
            };
            path.push((member, e, 0));
        }
        None
    }

    /// The member of the cycle `members` that fails: the youngest when no
    /// member waits for a table lock, otherwise [`choose_victim`]'s pick.
    fn victim_of(members: &[CycleMember]) -> Option<LockOwner> {
        if members.iter().all(|m| m.mode.is_none()) {
            return members.iter().map(|m| m.owner).max();
        }
        choose_victim(members)
    }

    /// Whether `owner` (an owner id) has written anything: its own family
    /// (a block's root, a `WITH` statement's adopted transaction) or any
    /// attempt aliased to it (an autocommit statement's). The victim rule's
    /// reader is an owner for which this is false (slice B6, finding L8).
    /// Walks the aliases, so only for a wait that has queued.
    pub fn owner_wrote(&self, owner: TxId) -> bool {
        let Some(transactions) = &self.transactions else {
            return false;
        };
        if transactions.wrote_family(owner) {
            return true;
        }
        self.alias_count.load(Ordering::Acquire) > 0
            && self
                .aliases
                .iter()
                .any(|entry| *entry.value() == owner && transactions.wrote_family(*entry.key()))
    }

    /// Every recorded wait, owner by owner: the cluster's deadlock detector
    /// reads it whole (sharding-plan.md B4.2). A copy, taken under the lock.
    pub fn wait_graph(&self) -> Vec<(TxId, SmallVec<[TxId; 4]>)> {
        if self.waits_len.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        self.waits().iter().map(|(w, b)| (*w, b.clone())).collect()
    }

    /// The owners `waiter`'s recorded row, referenced-key or conflict wait
    /// is waiting for. Diagnostic and for tests.
    pub fn waiting_on(&self, waiter: TxId) -> SmallVec<[TxId; 4]> {
        let waiter = self.owner_of(waiter);
        self.waits
            .lock()
            .expect("wait graph poisoned")
            .get(&waiter)
            .cloned()
            .unwrap_or_default()
    }

    /// Clears `waiter`'s wait-for edge when dropped, however the wait ends —
    /// granted, timed out, cancelled. An edge left behind by a wait that
    /// stopped would let a later waiter find a cycle that is not there.
    pub fn waiting_guard(&self, waiter: TxId) -> WaitingGuard<'_> {
        WaitingGuard {
            locks: self,
            waiter,
        }
    }

    /// How many rows are locked. Diagnostic.
    pub fn len(&self) -> usize {
        self.row_count.load(Ordering::Acquire)
    }

    /// True when no row is locked `FOR UPDATE`/`FOR SHARE`. Referenced-key
    /// locks are not counted: they never block an ordinary row write.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many referenced keys are locked. Diagnostic.
    pub fn referenced_len(&self) -> usize {
        self.lock().referenced.len()
    }

    /// Capacity the maps are holding, for tests of the shrink. Diagnostic.
    pub fn capacity(&self) -> usize {
        let inner = self.lock();
        inner.rows.capacity() + inner.referenced.capacity() + inner.owned.capacity()
    }
}

/// What an acquire should do, given the entry as it stands.
enum Decision {
    /// Answered without changing the entry's holders (beyond pruning the dead).
    Return(Acquired),
    /// Added to an existing shared entry; `newly` if it was not already there.
    Joined { newly: bool },
    /// Write a fresh holder. `already_mine` when the caller held the entry
    /// before (an upgrade), so the owner index already names it.
    Insert { already_mine: bool },
}

/// The conflict rules, in one place for rows, referenced keys and tables.
///
/// Holders whose transaction has ended are pruned and reported in `dead`: a
/// lock whose owner has finished is nobody's — transactions end in ways that
/// do not run cleanup, a crashed session, an aborted block — and a lock that
/// outlived its holder would wedge the row until restart.
fn decide(
    holder: Option<&mut Holder>,
    tx: TxId,
    exclusive: bool,
    is_live: &dyn Fn(TxId) -> bool,
    dead: &mut SmallVec<[TxId; 2]>,
) -> Decision {
    match holder {
        None => Decision::Insert {
            already_mine: false,
        },
        Some(Holder::Exclusive(owner)) => {
            // Re-taking a lock already held succeeds, whatever strength is
            // asked for: exclusive covers shared.
            if *owner == tx {
                return Decision::Return(Acquired::Yes);
            }
            if is_live(*owner) {
                return Decision::Return(Acquired::Held(*owner));
            }
            dead.push(*owner);
            Decision::Insert {
                already_mine: false,
            }
        }
        Some(Holder::Shared(owners)) => {
            owners.retain(|owner| {
                let keep = *owner == tx || is_live(*owner);
                if !keep {
                    dead.push(*owner);
                }
                keep
            });
            let mine = owners.contains(&tx);
            if !exclusive {
                if !mine {
                    owners.push(tx);
                }
                return Decision::Joined { newly: !mine };
            }
            match owners.iter().find(|owner| **owner != tx) {
                Some(other) => Decision::Return(Acquired::Held(*other)),
                // Only this transaction shares it, so it may upgrade.
                None => Decision::Insert { already_mine: mine },
            }
        }
    }
}

/// The name a referenced-key lock is taken under. Case-folded: a foreign key
/// records the parent's name as its DDL spelled it, and a `DELETE` names the
/// table as its statement did.
fn referenced_name(table: &str, column: &str) -> String {
    let mut name = String::with_capacity(table.len() + column.len() + 1);
    name.push_str(&table.to_ascii_lowercase());
    name.push('\0');
    name.push_str(&column.to_ascii_lowercase());
    name
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_marks_are_per_row_until_the_bound_then_per_table() {
        let locks = RowLocks::default();
        let live = |_: TxId| true;
        let (writer, locker) = (10, 20);
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, &live), Ok(Marked::Rows));
        // Only the marked row's locker waits, and never the writer itself.
        assert_eq!(locks.row_writer_on("t", &[1], locker, &live), Some(writer));
        assert_eq!(locks.row_writer_on("t", &[2], locker, &live), None);
        assert_eq!(locks.row_writer_on("u", &[1], locker, &live), None);
        assert_eq!(locks.row_writer_on("t", &[1], writer, &live), None);
        assert_eq!(locks.row_writer_on("t", &[1], locker, &|_| false), None, "a dead writer");
        // A row another transaction has locked refuses the writer.
        assert_eq!(locks.acquire("t", &[3], locker, LockStrength::Update, &live), Acquired::Yes);
        assert_eq!(locks.mark_row_writes("t", &[&[3u8][..]], writer, &live), Err(locker));
        // Past the bound, one mark on the table.
        let keys: Vec<Vec<u8>> = (0..ROW_MARKS_PER_TABLE as u32).map(|i| (i + 100).to_le_bytes().to_vec()).collect();
        let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        assert_eq!(locks.mark_row_writes("t", &refs, writer, &live), Ok(Marked::Table));
        assert_eq!(locks.row_writer_on("t", &[2], locker, &live), Some(writer));
        // All of it goes with the owner.
        locks.release_owner(LockOwner::block(writer).unwrap());
        assert_eq!(locks.row_writer_on("t", &[1], locker, &live), None);
        assert_eq!(locks.row_writer_on("t", &[2], locker, &live), None);
        assert!(locks.lock().row_marks.is_empty() && locks.lock().marked_by.is_empty());
    }

    /// Mutation: `give_way` left out: the writer is told to wait for the
    /// reader that waits for it.
    #[test]
    fn a_reader_that_waits_for_a_writer_gives_way_to_it() {
        let locks = RowLocks::default();
        let (writer, reader, third) = (10, 20, 30);
        let read = |tx| locks.acquire_to_read("t", &[1], tx, LockStrength::Update, LIVE, LIVE);
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Ok(Marked::Rows));
        assert_eq!(read(reader), Acquired::Held(writer));
        assert!(!locks.holds("t", &[1], reader), "it does not have the row yet");
        // Its place is kept before a writer that comes now.
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], third, LIVE), Err(reader));
        assert_eq!(locks.acquire_to_write("t", &[1], third, LIVE, LIVE), Acquired::Held(reader));
        // The one it waits for writes the row again, by its mark or its lock.
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Ok(Marked::Rows));
        assert!(locks.is_empty());
        assert_eq!(read(reader), Acquired::Held(writer));
        assert!(locks.row_blockers("t", &[1], writer, LockStrength::Update, LIVE).is_empty());
        assert_eq!(locks.acquire_to_write("t", &[1], writer, LIVE, LIVE), Acquired::Yes);
        assert!(locks.holds("t", &[1], writer));
        assert_eq!(read(reader), Acquired::Held(writer));
        locks.release_all(writer);
        assert_eq!(read(reader), Acquired::Yes);
        assert!(locks.holds("t", &[1], reader));
        // Now it has the row, whatever is marked.
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Err(reader));
        locks.release_all(reader);
        assert!(locks.lock().pending.is_empty() && locks.is_empty());
    }

    /// Mutation: the place is left behind: the next writer waits for one that
    /// waits no more. Or a lock that was had goes with it.
    #[test]
    fn who_gives_up_waiting_for_a_row_leaves_no_lock() {
        let locks = RowLocks::default();
        let (writer, reader, third) = (10, 20, 30);
        let read = |key: u8| locks.acquire_to_read("t", &[key], reader, LockStrength::Update, LIVE, LIVE);
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Ok(Marked::Rows));
        assert_eq!((read(1), read(2)), (Acquired::Held(writer), Acquired::Yes));
        locks.stop_waiting_for_row("T", &[1], reader);
        locks.stop_waiting_for_row("t", &[2], reader);
        locks.release_all(writer);
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], third, LIVE), Ok(Marked::Rows));
        assert_eq!(locks.mark_row_writes("t", &[&[2u8][..]], third, LIVE), Err(reader));
    }

    /// Mutation: the holder is named though it only waits itself: the write
    /// waits for its transaction after it has given up.
    #[test]
    fn who_is_behind_a_reader_that_waits_is_waited_for() {
        let locks = RowLocks::default();
        let (writer, other, reader, third) = (10, 11, 20, 30);
        let read = || locks.acquire_to_read("t", &[1], reader, LockStrength::Update, LIVE, LIVE);
        let behind = || locks.blocker_behind("T", &[1], reader, third, LIVE, LIVE);
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Ok(Marked::Rows));
        assert_eq!(read(), Acquired::Held(writer));
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], third, LIVE), Err(reader));
        assert_eq!(behind(), writer);
        // Of a table marked by several, each is waited for.
        let keys: Vec<Vec<u8>> = (0..=ROW_MARKS_PER_TABLE as u32).map(|i| (i + 100).to_le_bytes().to_vec()).collect();
        let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        assert_eq!(locks.mark_row_writes("t", &keys, other, LIVE), Ok(Marked::Table));
        let mut all = locks.row_writers("t", &[1], reader, LIVE).to_vec();
        all.sort_unstable();
        assert_eq!(all, [writer, other]);
        locks.release_all(writer);
        assert_eq!(behind(), reader, "the writer of many may not have written the row");
        locks.release_all(other);
        assert_eq!(behind(), reader, "its place is still in front");
        assert_eq!(read(), Acquired::Yes);
        assert_eq!(behind(), reader);
    }

    /// The one lock for all rows whose key is NULL, marked with each of them.
    ///
    /// Mutation: the writer asks for it and does not mark it: a reader that
    /// waits for the writer keeps it from its next row.
    #[test]
    fn a_shared_place_gives_way_to_the_writer_it_waits_for() {
        let locks = RowLocks::default();
        let (writer, reader, third) = (10, 20, 30);
        let (one, two, any) = (&[1u8][..], &[2u8][..], &[9u8][..]);
        let read = || locks.acquire_to_read("t", any, reader, LockStrength::Share, LIVE, LIVE);
        assert_eq!(locks.mark_row_writes("t", &[one, any], writer, LIVE), Ok(Marked::Rows));
        assert_eq!(read(), Acquired::Held(writer));
        assert_eq!(locks.mark_row_writes("t", &[two, any], third, LIVE), Err(reader));
        assert_eq!(locks.mark_row_writes("t", &[two, any], writer, LIVE), Ok(Marked::Rows));
        assert_eq!(read(), Acquired::Held(writer));
        locks.release_all(writer);
        assert_eq!(read(), Acquired::Yes);
        assert_eq!(locks.mark_row_writes("t", &[two, any], third, LIVE), Err(reader));
    }

    /// Mutation: whether the lock is in place is not asked: a row somebody
    /// else holds is taken for one that only the writer of many keeps.
    #[test]
    fn a_row_that_another_holds_is_not_asked_of_the_writer_of_the_table() {
        let locks = RowLocks::default();
        let (writer, holder, reader) = (10, 20, 30);
        let read = |tx| locks.acquire_to_read("t", &[1], tx, LockStrength::Update, LIVE, LIVE);
        assert_eq!(read(holder), Acquired::Yes);
        let keys: Vec<Vec<u8>> = (0..=ROW_MARKS_PER_TABLE as u32).map(|i| (i + 100).to_le_bytes().to_vec()).collect();
        let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        assert_eq!(locks.mark_statement_writes("t", &keys, writer, LIVE, true), Ok(Marked::Table));
        locks.table_write_done("t", writer);
        assert_eq!(read(reader), Acquired::Held(holder));
        assert_eq!(locks.idle_table_writer("t", &[1], reader, LIVE), None);
        locks.release_all(holder);
        assert_eq!(read(reader), Acquired::Held(writer));
        assert_eq!(locks.idle_table_writer("t", &[1], reader, LIVE), Some((writer, 1)));
    }

    /// Mutation: `had` left out: a row that was read under its lock goes to
    /// the writer that marked the whole table after it.
    #[test]
    fn a_row_that_is_locked_is_kept_from_the_writer_of_the_table() {
        let locks = RowLocks::default();
        let (writer, reader) = (10, 20);
        let read = |key: u8| locks.acquire_to_read("t", &[key], reader, LockStrength::Update, LIVE, LIVE);
        let keys: Vec<Vec<u8>> = (0..=ROW_MARKS_PER_TABLE as u32).map(|i| (i + 100).to_le_bytes().to_vec()).collect();
        let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        assert_eq!(read(1), Acquired::Yes);
        assert_eq!(locks.mark_statement_writes("t", &keys, writer, LIVE, true), Ok(Marked::Table));
        assert_eq!(read(1), Acquired::Yes);
        assert_eq!(locks.acquire_to_write("t", &[1], writer, LIVE, LIVE), Acquired::Held(reader));
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Err(reader));
        // Another row is not had while the statement writes, and not once
        // another has begun since the writer was asked about.
        assert_eq!(read(2), Acquired::Held(writer));
        assert_eq!(locks.idle_table_writer("t", &[2], reader, LIVE), None);
        locks.table_write_done("t", writer);
        let idle = locks.idle_table_writer("t", &[2], reader, LIVE).expect("nothing is being written");
        assert_eq!(locks.mark_statement_writes("t", &[&[3u8][..]], writer, LIVE, true), Ok(Marked::Table));
        assert!(!locks.take_beside("t", &[2], reader, idle, LIVE));
        locks.table_write_done("t", writer);
        assert!(!locks.take_beside("t", &[2], reader, idle, LIVE), "a statement has written meanwhile");
        let idle = locks.idle_table_writer("t", &[2], reader, LIVE).unwrap();
        assert!(locks.take_beside("t", &[2], reader, idle, LIVE));
        assert_eq!(locks.mark_statement_writes("t", &[&[2u8][..]], writer, LIVE, true), Err(reader));
    }

    /// Mutation: the marks go while an outer attempt of the owner runs.
    #[test]
    fn marks_go_with_the_last_attempt_acting_for_their_owner() {
        let locks = RowLocks::default();
        let (owner, attempt, locker) = (10, 11, 20);
        let _alias = locks.owner_alias(attempt, LockOwner::block(owner).unwrap());
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], attempt, LIVE), Ok(Marked::Rows));
        let attempt_runs = |tx: TxId| tx == attempt;
        assert_eq!(locks.acting_for(owner, &attempt_runs), Some(attempt));
        locks.forget_ended_marks(owner, &attempt_runs);
        assert_eq!(locks.row_writer_on("t", &[1], locker, LIVE), Some(owner));
        locks.forget_ended_marks(owner, DEAD);
        assert_eq!(locks.row_writer_on("t", &[1], locker, LIVE), None);
    }

    /// Who waits for a writer is told when it gives marks back, and nothing
    /// of it is left when the writer ends. Mutation: it is not counted.
    #[test]
    fn marks_given_back_are_counted_until_the_owner_ends() {
        let locks = RowLocks::default();
        let writer = 10;
        assert_eq!(locks.mark_row_writes("t", &[&[1u8][..]], writer, LIVE), Ok(Marked::Rows));
        let point = locks.marks_so_far(writer);
        locks.forget_marks_since(writer, &point);
        assert_eq!(locks.gave_back(writer), 0, "nothing was given back");
        assert_eq!(locks.mark_row_writes("t", &[&[2u8][..]], writer, LIVE), Ok(Marked::Rows));
        locks.forget_marks_since(writer, &point);
        assert_eq!(locks.gave_back(writer), 1);
        assert_eq!(locks.row_writer_on("t", &[1], 20, LIVE), Some(writer));
        assert_eq!(locks.row_writer_on("t", &[2], 20, LIVE), None);
        locks.release_owner(LockOwner::block(writer).unwrap());
        assert_eq!(locks.gave_back(writer), 0);
    }

    /// Mutation: the locks of the attempt kept: an upsert that waited for the
    /// writer of a row had its lock, and that writer waited for it (40P01).
    #[test]
    fn an_attempts_row_locks_go_with_its_marks() {
        let locks = RowLocks::default();
        let (tx, other) = (10, 20);
        let take = |key: &[u8], tx| locks.acquire("t", key, tx, LockStrength::Update, LIVE);
        assert_eq!(take(&[1], tx), Acquired::Yes);
        let point = locks.marks_so_far(tx);
        assert_eq!((take(&[1], tx), take(&[2], tx)), (Acquired::Yes, Acquired::Yes));
        locks.forget_marks_since(tx, &point);
        assert_eq!(locks.gave_back(tx), 1);
        assert_eq!((take(&[1], other), take(&[2], other)), (Acquired::Held(tx), Acquired::Yes));
        // One it gave back by itself and took again stands there twice.
        locks.release_row("t", &[1], tx);
        assert_eq!(take(&[1], tx), Acquired::Yes);
        locks.forget_marks_since(tx, &point);
        assert_eq!(take(&[1], other), Acquired::Held(tx));
        locks.release_all(tx);
        assert_eq!(take(&[1], other), Acquired::Yes);
        locks.release_all(other);
        assert!(locks.is_empty());
    }

    /// Mutation: the owner answered before its alias: a wait for a row a `DO`
    /// block wrote went on past the block's `COMMIT`, to the statement's end.
    #[test]
    fn the_block_acts_for_a_statement_still_in_progress() {
        let locks = RowLocks::default();
        let (owner, block) = (10, 11);
        assert_eq!(locks.acting_for(owner, LIVE), Some(owner), "no block of its own");
        let _alias = locks.owner_alias(block, LockOwner::block(owner).unwrap());
        assert_eq!(locks.acting_for(owner, LIVE), Some(block));
        // The block has committed, and the statement goes on.
        assert_eq!(locks.acting_for(owner, &|tx| tx == owner), Some(owner));
        assert_eq!(locks.acting_for(owner, DEAD), None);
    }

    const LIVE: &dyn Fn(TxId) -> bool = &|_| true;
    const DEAD: &dyn Fn(TxId) -> bool = &|_| false;

    #[test]
    fn an_exclusive_lock_excludes_everyone_else() {
        let locks = RowLocks::default();
        assert_eq!(
            locks.acquire("t", b"1", 10, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire("t", b"1", 20, LockStrength::Update, LIVE),
            Acquired::Held(10)
        );
        // A different row is unaffected.
        assert_eq!(
            locks.acquire("t", b"2", 20, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        // As is the same key in a different table.
        assert_eq!(
            locks.acquire("u", b"1", 20, LockStrength::Update, LIVE),
            Acquired::Yes
        );
    }

    #[test]
    fn a_holder_may_take_its_own_lock_again() {
        // The claim idiom locks rows and then updates them in the same
        // transaction, which asks for the same lock a second time. Refusing
        // that would deadlock a statement against itself.
        let locks = RowLocks::default();
        assert_eq!(
            locks.acquire("t", b"1", 10, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire("t", b"1", 10, LockStrength::Update, LIVE),
            Acquired::Yes
        );
    }

    #[test]
    fn releasing_a_transaction_frees_every_row_it_held() {
        let locks = RowLocks::default();
        locks.acquire("t", b"1", 10, LockStrength::Update, LIVE);
        locks.acquire("t", b"2", 10, LockStrength::Update, LIVE);
        assert_eq!(locks.len(), 2);
        locks.release_all(10);
        assert!(locks.is_empty());
        assert_eq!(
            locks.acquire("t", b"1", 20, LockStrength::Update, LIVE),
            Acquired::Yes
        );
    }

    #[test]
    fn a_statement_outside_a_transaction_never_records_a_lock() {
        // Nothing commits or aborts `FROZEN_TX`, so a lock recorded under it is
        // released by nothing and wedges the row until the process restarts.
        // One `SELECT … FOR UPDATE` run outside a transaction block did exactly
        // that, and every later write to the row was refused as "locked by
        // transaction 1".
        use crate::core::mvcc::transaction::FROZEN_TX;
        let locks = RowLocks::default();
        assert_eq!(
            locks.acquire("t", b"1", FROZEN_TX, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        assert!(locks.is_empty(), "nothing may be recorded");
        // And a real transaction is still free to take it afterwards.
        assert_eq!(
            locks.acquire("t", b"1", 20, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        // It still *sees* a lock somebody else holds, so SKIP LOCKED and
        // NOWAIT keep working outside a transaction.
        assert_eq!(
            locks.acquire("t", b"1", FROZEN_TX, LockStrength::Update, LIVE),
            Acquired::Held(20)
        );
    }

    #[test]
    fn a_lock_whose_owner_has_ended_is_not_held() {
        // Transactions end in ways that run no cleanup. A lock that outlived
        // its owner would wedge the row until the process restarted.
        let locks = RowLocks::default();
        locks.acquire("t", b"1", 10, LockStrength::Update, LIVE);
        assert_eq!(
            locks.acquire("t", b"1", 20, LockStrength::Update, DEAD),
            Acquired::Yes
        );
    }

    #[test]
    fn a_table_lock_excludes_other_transactions() {
        let locks = RowLocks::default();
        assert_eq!(
            locks.acquire_table("t", 10, TableMode::AccessExclusive),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire_table("t", 20, TableMode::AccessExclusive),
            Acquired::Held(10)
        );
        // It blocks readers as well as writers, which is what ACCESS EXCLUSIVE
        // means.
        assert_eq!(locks.table_conflict("t", 20, false), Some(10));
        assert_eq!(locks.table_conflict("t", 20, true), Some(10));
        // Its own holder is never blocked by it.
        assert_eq!(locks.table_conflict("t", 10, true), None);
        // Another table is unaffected.
        assert_eq!(locks.table_conflict("u", 20, true), None);
    }

    #[test]
    fn a_shared_table_lock_admits_readers_and_blocks_writers() {
        let locks = RowLocks::default();
        locks.acquire_table("t", 10, TableMode::Share);
        assert_eq!(
            locks.acquire_table("t", 20, TableMode::Share),
            Acquired::Yes
        );
        assert_eq!(locks.table_conflict("t", 30, false), None);
        assert_eq!(locks.table_conflict("t", 30, true), Some(10));
    }

    #[test]
    fn ending_a_transaction_releases_its_table_locks_too() {
        // A stranded table lock would wedge the whole table until restart.
        let locks = RowLocks::default();
        locks.acquire_table("t", 10, TableMode::AccessExclusive);
        locks.acquire("t", b"1", 10, LockStrength::Update, LIVE);
        locks.release_all(10);
        assert_eq!(
            locks.acquire_table("t", 20, TableMode::AccessExclusive),
            Acquired::Yes
        );
        assert!(locks.is_empty());
    }

    #[test]
    fn shared_locks_coexist_but_exclude_a_writer() {
        let locks = RowLocks::default();
        assert_eq!(
            locks.acquire("t", b"1", 10, LockStrength::Share, LIVE),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire("t", b"1", 20, LockStrength::Share, LIVE),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire("t", b"1", 30, LockStrength::Update, LIVE),
            Acquired::Held(10)
        );
        // Once the other sharer is gone, the remaining one may upgrade.
        locks.release_all(20);
        assert_eq!(
            locks.acquire("t", b"1", 10, LockStrength::Update, LIVE),
            Acquired::Yes
        );
    }

    #[test]
    fn a_referenced_key_lock_is_its_own_space() {
        // A child insert's key-share lock must not make every UPDATE and
        // DELETE in the database pay for the row-lock lookup, and must not
        // collide with a FOR UPDATE keyed by a different column.
        let locks = RowLocks::default();
        assert_eq!(
            locks.acquire_referenced("p", "id", b"1", 10, LockStrength::Share, LIVE),
            Acquired::Yes
        );
        assert!(locks.is_empty(), "row space untouched");
        assert_eq!(locks.referenced_len(), 1);
        assert_eq!(
            locks.acquire("p", b"1", 20, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        // Children share; a delete of the key waits for them.
        assert_eq!(
            locks.acquire_referenced("p", "id", b"1", 11, LockStrength::Share, LIVE),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire_referenced("P", "ID", b"1", 30, LockStrength::Update, LIVE),
            Acquired::Held(10),
            "names are case-folded: a DELETE names the table as its statement spells it"
        );
        // A different column of the same table is a different key.
        assert_eq!(
            locks.acquire_referenced("p", "alt", b"1", 30, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        locks.release_all(10);
        locks.release_all(11);
        assert_eq!(
            locks.acquire_referenced("p", "id", b"1", 30, LockStrength::Update, LIVE),
            Acquired::Yes
        );
        // And a child now waits for the delete.
        assert_eq!(
            locks.acquire_referenced("p", "id", b"1", 12, LockStrength::Share, LIVE),
            Acquired::Held(30)
        );
    }

    #[test]
    fn a_shared_holder_upgrading_keeps_one_index_entry() {
        let locks = RowLocks::default();
        locks.acquire("t", b"1", 10, LockStrength::Share, LIVE);
        locks.acquire("t", b"1", 10, LockStrength::Update, LIVE);
        locks.acquire("t", b"1", 10, LockStrength::Share, LIVE);
        assert_eq!(locks.lock().owned.get(&10).map(|v| v.len()), Some(1));
        locks.release_all(10);
        assert!(locks.is_empty());
        assert!(locks.lock().owned.is_empty());
    }

    #[test]
    fn a_dead_owner_found_on_acquire_loses_all_its_locks() {
        // A transaction whose end ran no cleanup must not keep its index entry
        // — or its other locks — for the life of the process.
        let locks = RowLocks::default();
        locks.acquire("t", b"1", 10, LockStrength::Update, LIVE);
        locks.acquire("t", b"2", 10, LockStrength::Update, LIVE);
        let only_20: &dyn Fn(TxId) -> bool = &|tx| tx == 20;
        assert_eq!(
            locks.acquire("t", b"1", 20, LockStrength::Update, only_20),
            Acquired::Yes
        );
        assert_eq!(locks.len(), 1, "10's other lock went with it");
        assert!(!locks.lock().owned.contains_key(&10));
    }

    #[test]
    fn a_large_claim_gives_its_memory_back() {
        let locks = RowLocks::default();
        for i in 0u32..50_000 {
            locks.acquire("t", &i.to_le_bytes(), 10, LockStrength::Update, LIVE);
        }
        let peak = locks.capacity();
        assert!(peak >= 50_000, "{}", peak);
        locks.release_all(10);
        assert!(locks.is_empty());
        assert!(
            locks.capacity() < peak / 100,
            "capacity {} kept after release (peak {})",
            locks.capacity(),
            peak
        );
        assert!(locks.lock().names.is_empty(), "interned names cleared when idle");
    }

    #[test]
    fn release_touches_only_the_releasing_transactions_locks() {
        let locks = RowLocks::default();
        for i in 0u32..1_000 {
            locks.acquire("t", &i.to_le_bytes(), 10, LockStrength::Update, LIVE);
        }
        locks.acquire("t", b"x", 20, LockStrength::Update, LIVE);
        locks.release_all(20);
        assert_eq!(locks.len(), 1_000);
        locks.release_all(99); // holds nothing
        assert_eq!(locks.len(), 1_000);
    }

    /// Table and row waits are one graph (§7 "The wait"): a cycle through
    /// a table wait and a row wait is found from either side, and both sides
    /// pick the same victim by the table locks' rule, so exactly one wait
    /// fails. Here every member is an `Other`, so the victim is the youngest.
    ///
    /// Mutation: `table_deadlock_check` leaves the row edges out (the table
    /// side finds no cycle when its own waiter is the victim).
    #[test]
    fn a_cycle_through_a_table_wait_and_a_row_wait_has_one_victim() {
        use crate::core::mvcc::table_locks::{Request, WaitOutcome};
        let manager = std::sync::Arc::new(TransactionManager::in_memory());
        let locks = RowLocks::for_transactions(manager.clone());
        let live: &dyn Fn(TxId) -> bool = &|_| true;

        // The table waiter is the younger: it is the victim, failed by the
        // table side; the row side says no to its own waiter.
        let (old, young) = (manager.begin(), manager.begin());
        assert_eq!(locks.acquire("t", b"k", young, LockStrength::Update, live), Acquired::Yes);
        assert_eq!(locks.acquire_table("u", old, TableMode::AccessExclusive), Acquired::Yes);
        locks.set_waiting(old, &[young]);
        let young_owner = LockOwner::block(young).unwrap();
        let Request::Queued(wait) =
            locks.table_locks().request(young_owner, "u", TableMode::AccessShare, WaitRole::Other)
        else {
            panic!("the AS should queue behind the AE");
        };
        assert!(!locks.deadlock_victim(old, live), "the row waiter is not the victim");
        assert_eq!(locks.table_deadlock_check(young_owner), Some(young_owner));
        assert_eq!(wait.outcome(), WaitOutcome::Deadlock);
        locks.clear_waiting(old);
        locks.release_all(old);
        locks.release_all(young);

        // The row waiter is the younger: the row side fails it, the table
        // side leaves its own waiter waiting.
        let (old, young) = (manager.begin(), manager.begin());
        assert_eq!(locks.acquire("t", b"k", old, LockStrength::Update, live), Acquired::Yes);
        assert_eq!(locks.acquire_table("u", young, TableMode::AccessExclusive), Acquired::Yes);
        locks.set_waiting(young, &[old]);
        let old_owner = LockOwner::block(old).unwrap();
        let Request::Queued(wait) =
            locks.table_locks().request(old_owner, "u", TableMode::AccessShare, WaitRole::Other)
        else {
            panic!("the AS should queue behind the AE");
        };
        assert!(locks.deadlock_victim(young, live), "the younger row waiter is the victim");
        assert_eq!(locks.table_deadlock_check(old_owner), None);
        assert_eq!(wait.outcome(), WaitOutcome::Waiting);
        locks.table_locks().abandon(&wait);
    }

    /// A wait's edge goes when the wait does: cleared, its guard dropped,
    /// its owner released. Clearing reads the graph's count first (B8b), so
    /// a count left behind would leave edges a later waiter finds a cycle in.
    #[test]
    fn a_waits_edge_goes_with_the_wait() {
        let locks = RowLocks::default();
        locks.set_waiting(10, &[20]);
        assert_eq!(locks.waiting_on(10).as_slice(), &[20]);
        locks.clear_waiting(10);
        assert!(locks.waiting_on(10).is_empty(), "a cleared edge stayed");
        {
            let _guard = locks.waiting_guard(11);
            locks.set_waiting(11, &[21]);
            locks.set_waiting(12, &[11]);
        }
        assert!(locks.waiting_on(11).is_empty(), "an edge outlived its guard");
        assert_eq!(locks.waiting_on(12).as_slice(), &[11], "another waiter's edge went with it");
        locks.release_owner(LockOwner::block(12).unwrap());
        assert!(locks.waiting_on(12).is_empty(), "an edge outlived its owner's release");
        locks.set_waiting(13, &[14]);
        locks.set_waiting(14, &[13]);
        locks.clear_waiting(13);
        assert!(!locks.deadlock_victim(14, &|_| true), "a cycle through a cleared edge");
    }

    #[test]
    fn a_savepoints_lock_belongs_to_its_transaction() {
        let manager = std::sync::Arc::new(TransactionManager::in_memory());
        let locks = RowLocks::for_transactions(manager.clone());
        let top = manager.begin();
        let sub = manager.begin_savepoint(top);
        let live: &dyn Fn(TxId) -> bool = &|tx| tx == top || tx == sub;

        assert_eq!(
            locks.acquire("t", b"1", top, LockStrength::Update, live),
            Acquired::Yes
        );
        // Not somebody else's lock from inside the savepoint.
        assert_eq!(
            locks.acquire("t", b"1", sub, LockStrength::Update, live),
            Acquired::Yes
        );
        assert_eq!(
            locks.acquire("t", b"2", sub, LockStrength::Update, live),
            Acquired::Yes
        );
        // Ending the transaction releases what the savepoint took.
        locks.release_all(top);
        assert!(locks.is_empty());
    }
}
