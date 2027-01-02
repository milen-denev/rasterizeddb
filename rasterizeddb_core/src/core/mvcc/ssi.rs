//! Serializable snapshot isolation: what makes `SERIALIZABLE` more than
//! `REPEATABLE READ` (docs/mvcc.md §9).
//!
//! A snapshot alone allows write skew: two transactions each read a set and
//! each write a row the other's read would have matched, and both commit.
//! Cahill's observation is that every such anomaly has a *pivot*: a
//! transaction with a read/write dependency coming in from a concurrent
//! transaction and one going out to another. This module records, for
//! serializable transactions only, what each read and wrote, finds those
//! dependencies, and fails a transaction (40001) rather than let a pivot
//! commit.
//!
//! # What is recorded
//!
//! Tables, and for the simplest statements single keys. The record is made
//! where every statement reaches a table, `Database::lock_table`, from the
//! lock mode it asks for:
//!
//! - ACCESS SHARE is a read of the whole table;
//! - ROW EXCLUSIVE is a read and a write of the whole table;
//! - anything stronger (a DDL's) is both.
//!
//! A statement's [`Hint`], read off its text by the wire and carried in a
//! task-local for exactly as long as the statement runs, narrows that for
//! its own target: a statement that cannot write reads only, a plain
//! `INSERT … VALUES` writes without reading, and a single-table statement
//! whose `WHERE` has a top-level `column = constant` reads and writes only
//! rows with that value ([`Access::Keys`]). Two key sets on one column
//! conflict when they share a value; everything else conflicts.
//!
//! This is coarser than PostgreSQL's predicate locks, so it reports more
//! false conflicts, never fewer real ones: a superset of the true
//! dependencies is recorded, and the rule below is sound over any superset.
//!
//! # The rule
//!
//! `R → W` is a dependency from a reader to a concurrent writer of what it
//! read ("concurrent": `W` had not committed when `R` took its snapshot).
//! When one is found, by whichever of the two acts second:
//!
//! - if `W` has committed (or passed its commit check) and has a dependency
//!   out, `R` fails: `W` is a pivot that can no longer be stopped;
//! - if `R` has committed (or passed its check) and has a dependency in,
//!   `W` fails, for the same reason;
//! - otherwise `R` is marked "out" and `W` "in".
//!
//! A transaction with both marks fails at its next statement or at its
//! commit. A committed transaction's record is kept while any transaction
//! that began before its commit still runs, since a dependency on it can
//! still be found.
//!
//! # Prepared transactions
//!
//! One that was prepared (`PREPARE TRANSACTION`) has passed its commit check
//! and waits as one that is committing. What it read and wrote is kept with
//! it on disk ([`Ssi::touched`]), and the next run of the server takes it
//! back ([`Ssi::restore_prepared`]) with both marks set, as PostgreSQL does:
//! which dependencies it had by the time the server stopped is not known. So
//! after a restart a serializable transaction that writes what it read, or
//! reads what it wrote, fails until it has ended.
//!
//! # Order with the snapshot
//!
//! [`Ssi::begin`] is called *before* the transaction's snapshot is pinned,
//! and [`Ssi::committed`] *after* the transaction manager committed it. So
//! a transaction this module calls "committed before `T` began" was visible
//! to `T`'s snapshot; the reverse error (calling two transactions
//! concurrent that were not) only adds a dependency.
//!
//! # Cost when unused
//!
//! One relaxed load per table-lock request ([`Ssi::idle`]) while no
//! serializable transaction is recorded. `--serializable snapshot` turns
//! the level back into `REPEATABLE READ` altogether ([`set_enforced`]).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;

use super::TxId;
use super::table_locks::TableMode;

/// What a failed transaction is told; the wire maps "could not serialize
/// access" to 40001.
pub const FAILURE: &str = "could not serialize access due to read/write dependencies among transactions \
                           (HINT: the transaction might succeed if retried)";

static ENFORCED: AtomicBool = AtomicBool::new(true);

/// Whether `SERIALIZABLE` is enforced (the default) or runs as `REPEATABLE
/// READ`, as it did before this module (`--serializable snapshot`).
pub fn enforced() -> bool {
    ENFORCED.load(Ordering::Relaxed)
}

/// Sets [`enforced`]; at start-up, before any session.
pub fn set_enforced(on: bool) {
    ENFORCED.store(on, Ordering::Relaxed);
}

/// A constant a `column = constant` conjunct compares with, normalised so
/// that two spellings of one value are one key: an integer however written
/// (`5`, `'5'`, `'005'`), or a UUID in lowercase. Anything else is no key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Int(i128),
    Uuid(Box<str>),
}

impl Key {
    /// The key a literal's text is, if it is one: digits (with `negative`
    /// for a leading minus), or a quoted string holding an integer or a
    /// UUID and nothing else.
    pub fn from_literal(text: &str, negative: bool) -> Option<Key> {
        let body = match text.strip_prefix('\'') {
            Some(rest) => {
                let inner = rest.strip_suffix('\'')?;
                if inner.contains('\'') || inner.contains('\\') {
                    return None;
                }
                inner
            }
            None => text,
        };
        if !body.is_empty() && body.len() <= 30 && body.bytes().all(|b| b.is_ascii_digit()) {
            let n: i128 = body.parse().ok()?;
            return Some(Key::Int(if negative { -n } else { n }));
        }
        if negative || !text.starts_with('\'') {
            return None;
        }
        let b = body.as_bytes();
        let uuid = b.len() == 36
            && b.iter().enumerate().all(|(i, c)| match i {
                8 | 13 | 18 | 23 => *c == b'-',
                _ => c.is_ascii_hexdigit(),
            });
        uuid.then(|| Key::Uuid(body.to_ascii_lowercase().into_boxed_str()))
    }
}

/// How much of a table a transaction read or wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Access {
    /// Any row.
    All,
    /// Only rows whose `column` holds one of `values`, before and after.
    Keys { column: Box<str>, values: HashSet<Key> },
}

impl Access {
    fn key(column: &str, key: Key) -> Access {
        Access::Keys { column: column.into(), values: HashSet::from([key]) }
    }

    /// Whether a row can be in both.
    fn overlaps(&self, other: &Access) -> bool {
        match (self, other) {
            (Access::Keys { column: a, values: x }, Access::Keys { column: b, values: y }) => {
                a != b || x.iter().any(|k| y.contains(k))
            }
            _ => true,
        }
    }

    /// Widens `self` to cover `other` too.
    fn merge(&mut self, other: Access) {
        match (&mut *self, other) {
            (Access::Keys { column: a, values: x }, Access::Keys { column: b, values: y }) if *a == b => x.extend(y),
            (Access::All, _) => {}
            _ => *self = Access::All,
        }
    }

    /// Whether `self` already covers `other` (nothing new to look for).
    fn covers(&self, other: &Access) -> bool {
        match (self, other) {
            (Access::All, _) => true,
            (Access::Keys { column: a, values: x }, Access::Keys { column: b, values: y }) => {
                a == b && y.iter().all(|k| x.contains(k))
            }
            _ => false,
        }
    }
}

/// What the running statement's text says about it; see the module comment.
/// Absent, every access is taken from its lock mode alone.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Hint {
    /// The statement can write (anything but a plain query).
    pub writes: bool,
    /// Its one target, under the key its lock is taken by.
    pub target: Option<Target>,
}

/// A statement's single target table and how it is reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub table: String,
    /// A plain `INSERT … VALUES`: it reads nothing of the table.
    pub insert_only: bool,
    /// A top-level `column = constant` of its `WHERE`.
    pub point: Option<(String, Key)>,
}

/// What a serializable transaction read and wrote of one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Touched {
    /// As its lock is named, in lowercase.
    pub table: String,
    pub read: Option<Access>,
    pub write: Option<Access>,
}

tokio::task_local! {
    static HINT: Option<Hint>;
    static UNTRACKED: ();
}

/// Runs `fut`, one statement, with `hint` for its table accesses.
pub async fn scope<F: std::future::Future>(hint: Option<Hint>, fut: F) -> F::Output {
    HINT.scope(hint, fut).await
}

/// Runs `fut` with its table accesses left unrecorded: a foreign-key check,
/// which row and key locks already serialise (PostgreSQL takes no predicate
/// lock for one either).
pub async fn untracked<F: std::future::Future>(fut: F) -> F::Output {
    UNTRACKED.scope((), fut).await
}

fn is_untracked() -> bool {
    UNTRACKED.try_with(|_| ()).is_ok()
}

/// The read and the write a lock request in `mode` on `table` stands for.
fn accesses(table: &str, mode: TableMode) -> (Option<Access>, Option<Access>) {
    let by_mode = |writes: bool| match mode {
        TableMode::AccessShare => (Some(Access::All), None),
        TableMode::RowExclusive if !writes => (Some(Access::All), None),
        _ => (Some(Access::All), Some(Access::All)),
    };
    HINT.try_with(|hint| {
        let Some(hint) = hint else { return by_mode(true) };
        let Some(target) = hint.target.as_ref().filter(|t| t.table == table) else {
            return by_mode(hint.writes);
        };
        match (mode, &target.point) {
            (TableMode::RowExclusive, _) if target.insert_only => (None, Some(Access::All)),
            (TableMode::AccessShare, Some((column, key))) => (Some(Access::key(column, key.clone())), None),
            (TableMode::RowExclusive, Some((column, key))) => {
                let access = Access::key(column, key.clone());
                (Some(access.clone()), hint.writes.then_some(access))
            }
            _ => by_mode(hint.writes),
        }
    })
    .unwrap_or_else(|_| by_mode(true))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    /// Passed its commit check; its commit is under way.
    Prepared,
    /// Committed, at this sequence number.
    Committed(u64),
    /// Failed, and refused until it rolls back. What it read and wrote is
    /// forgotten: it will not commit, so nothing can depend on it.
    Doomed,
}

#[derive(Debug)]
struct Record {
    /// The sequence number when it began, before its snapshot.
    began: u64,
    state: State,
    /// A concurrent transaction read what this one wrote.
    conflict_in: bool,
    /// This one read what a concurrent transaction wrote.
    conflict_out: bool,
    reads: HashMap<Box<str>, Access>,
    writes: HashMap<Box<str>, Access>,
}

impl Record {
    /// Committed, or past its commit check.
    fn finished(&self) -> bool {
        matches!(self.state, State::Prepared | State::Committed(_))
    }

    fn doom(&mut self) {
        self.state = State::Doomed;
        self.reads = HashMap::new();
        self.writes = HashMap::new();
    }

    /// Whether this record's transaction had not committed when one that
    /// began at `began` took its snapshot.
    fn concurrent_with(&self, began: u64) -> bool {
        match self.state {
            State::Committed(at) => at > began,
            _ => true,
        }
    }
}

#[derive(Debug, Default)]
struct Inner {
    sequence: u64,
    records: HashMap<TxId, Record>,
}

/// One database's serializable transactions.
#[derive(Debug, Default)]
pub struct Ssi {
    /// `inner.records.len()`, readable without the mutex.
    recorded: AtomicUsize,
    inner: Mutex<Inner>,
}

impl Ssi {
    /// Whether nothing is recorded: no serializable transaction runs and
    /// none that ran still matters. The lock path asks this first.
    #[inline]
    pub fn idle(&self) -> bool {
        self.recorded.load(Ordering::Relaxed) == 0
    }

    /// Starts recording `tx`, a block's root. Before its snapshot is pinned.
    pub fn begin(&self, tx: TxId) {
        let mut inner = self.inner.lock();
        inner.sequence += 1;
        let began = inner.sequence;
        inner.records.insert(
            tx,
            Record {
                began,
                state: State::Active,
                conflict_in: false,
                conflict_out: false,
                reads: HashMap::new(),
                writes: HashMap::new(),
            },
        );
        self.recorded.store(inner.records.len(), Ordering::Relaxed);
    }

    /// Whether `tx` is a recorded transaction that has not ended.
    pub fn tracks(&self, tx: TxId) -> bool {
        !self.idle() && self.inner.lock().records.get(&tx).is_some_and(|r| r.state == State::Active)
    }

    /// Records what a lock request in `mode` on `table` by `tx` reads and
    /// writes. `Err` when `tx` must fail now.
    pub fn on_lock(&self, tx: TxId, table: &str, mode: TableMode) -> Result<(), &'static str> {
        if is_untracked() {
            return Ok(());
        }
        let (read, write) = accesses(table, mode);
        let recorded = self.record(tx, table, read, write);
        // Outside a statement's scope (a rollback's undo, a commit's
        // deferred drops, a path that sets no hint) nothing is refused: the
        // transaction stays marked, and its commit check fails it.
        if recorded.is_err() && HINT.try_with(|_| ()).is_err() {
            return Ok(());
        }
        recorded
    }

    /// Records a read and a write of `table` by `tx` and looks for the
    /// dependencies they make.
    pub fn record(&self, tx: TxId, table: &str, read: Option<Access>, write: Option<Access>) -> Result<(), &'static str> {
        let mut inner = self.inner.lock();
        let Some(own) = inner.records.get(&tx) else { return Ok(()) };
        match own.state {
            State::Active => {}
            State::Doomed => return Err(FAILURE),
            State::Prepared | State::Committed(_) => return Ok(()),
        }
        if own.conflict_in && own.conflict_out {
            // A pivot, marked by the others since its last statement.
            inner.records.get_mut(&tx).expect("looked up above").doom();
            return Err(FAILURE);
        }
        let began = own.began;
        // Nothing to look for when an earlier statement recorded as much.
        let read = read.filter(|a| !own.reads.get(table).is_some_and(|have| have.covers(a)));
        let write = write.filter(|a| !own.writes.get(table).is_some_and(|have| have.covers(a)));
        if read.is_none() && write.is_none() {
            return Ok(());
        }

        // Stored before the search, under the one mutex: whichever of two
        // transactions acts second finds the other's record.
        let own = inner.records.get_mut(&tx).expect("looked up above");
        if let Some(read) = &read {
            match own.reads.get_mut(table) {
                Some(have) => have.merge(read.clone()),
                None => {
                    own.reads.insert(table.into(), read.clone());
                }
            }
        }
        if let Some(write) = &write {
            match own.writes.get_mut(table) {
                Some(have) => have.merge(write.clone()),
                None => {
                    own.writes.insert(table.into(), write.clone());
                }
            }
        }

        // Found first, applied only if `tx` goes on: a transaction that
        // fails here leaves no mark on the others, or two transactions
        // contending for one key would fail each other.
        let (mut own_in, mut own_out) = (false, false);
        let mut fail = false;
        let mut marks: smallvec::SmallVec<[(TxId, bool, bool); 4]> = smallvec::SmallVec::new();
        for (other_id, other) in inner.records.iter() {
            if *other_id == tx || other.state == State::Doomed || !other.concurrent_with(began) {
                continue;
            }
            // tx → other: tx read what other wrote.
            let out = read.as_ref().is_some_and(|read| other.writes.get(table).is_some_and(|w| w.overlaps(read)));
            // other → tx: other read what tx writes.
            let into = write.as_ref().is_some_and(|write| other.reads.get(table).is_some_and(|r| r.overlaps(write)));
            if (out && other.finished() && other.conflict_out) || (into && other.finished() && other.conflict_in) {
                fail = true;
            }
            own_out |= out;
            own_in |= into;
            if out || into {
                marks.push((*other_id, out, into));
            }
        }
        let own = inner.records.get_mut(&tx).expect("looked up above");
        if fail || ((own.conflict_in || own_in) && (own.conflict_out || own_out)) {
            own.doom();
            return Err(FAILURE);
        }
        own.conflict_in |= own_in;
        own.conflict_out |= own_out;
        for (other_id, out, into) in marks {
            if let Some(other) = inner.records.get_mut(&other_id) {
                other.conflict_in |= out;
                other.conflict_out |= into;
            }
        }
        Ok(())
    }

    /// The commit check: `false` when `tx` is a pivot and must roll back
    /// instead. `true` marks it as committing, and for a transaction this
    /// does not record.
    pub fn precommit(&self, tx: TxId) -> bool {
        if self.idle() {
            return true;
        }
        let mut inner = self.inner.lock();
        match inner.records.get_mut(&tx) {
            Some(r) if r.state == State::Doomed || (r.conflict_in && r.conflict_out) => {
                r.doom();
                false
            }
            Some(r) => {
                r.state = State::Prepared;
                true
            }
            None => true,
        }
    }

    /// What `tx` read and wrote, by table; `None` for one that is not
    /// recorded, which was not serializable.
    pub fn touched(&self, tx: TxId) -> Option<Vec<Touched>> {
        if self.idle() {
            return None;
        }
        let inner = self.inner.lock();
        let own = inner.records.get(&tx).filter(|r| r.state != State::Doomed)?;
        let mut tables: Vec<&str> = own.reads.keys().chain(own.writes.keys()).map(|t| &**t).collect();
        tables.sort_unstable();
        tables.dedup();
        let of = |table: &str| Touched {
            table: table.to_string(),
            read: own.reads.get(table).cloned(),
            write: own.writes.get(table).cloned(),
        };
        Some(tables.into_iter().map(of).collect())
    }

    /// Records `tx`, which an earlier run of the server prepared, with what
    /// it read and wrote ([`Ssi::touched`]). Both marks are set: the ones it
    /// had when the server stopped are not known.
    pub fn restore_prepared(&self, tx: TxId, touched: Vec<Touched>) {
        let (mut reads, mut writes) = (HashMap::new(), HashMap::new());
        for Touched { table, read, write } in touched {
            let table: Box<str> = table.into();
            if let Some(read) = read {
                reads.insert(table.clone(), read);
            }
            if let Some(write) = write {
                writes.insert(table, write);
            }
        }
        let mut inner = self.inner.lock();
        inner.sequence += 1;
        let began = inner.sequence;
        inner.records.insert(tx, Record { began, state: State::Prepared, conflict_in: true, conflict_out: true, reads, writes });
        self.recorded.store(inner.records.len(), Ordering::Relaxed);
    }

    /// `tx` committed in the transaction manager.
    pub fn committed(&self, tx: TxId) {
        if self.idle() {
            return;
        }
        let mut inner = self.inner.lock();
        if !inner.records.contains_key(&tx) {
            return;
        }
        inner.sequence += 1;
        let at = inner.sequence;
        if let Some(r) = inner.records.get_mut(&tx) {
            r.state = State::Committed(at);
        }
        self.prune(&mut inner);
    }

    /// `tx` rolled back: what it read and wrote no longer matters. The
    /// marks it left on others stay, which costs at most a false failure.
    pub fn aborted(&self, tx: TxId) {
        if self.idle() {
            return;
        }
        let mut inner = self.inner.lock();
        if inner.records.remove(&tx).is_some() {
            self.prune(&mut inner);
        }
    }

    /// Drops the committed records no running transaction can depend on:
    /// those committed before every running one began. One past its commit
    /// check looks for no more dependencies, and does not count: prepared
    /// (`PREPARE TRANSACTION`) it may stay for days, and kept every
    /// serializable transaction since in memory.
    fn prune(&self, inner: &mut Inner) {
        let oldest = inner.records.values().filter(|r| r.state == State::Active).map(|r| r.began).min();
        inner.records.retain(|_, r| !matches!(r.state, State::Committed(at) if oldest.is_none_or(|oldest| at < oldest)));
        self.recorded.store(inner.records.len(), Ordering::Relaxed);
    }

    /// How many transactions are recorded, running or kept.
    pub fn recorded(&self) -> usize {
        self.recorded.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(ssi: &Ssi, tx: TxId, table: &str) -> Result<(), &'static str> {
        ssi.record(tx, table, Some(Access::All), None)
    }

    fn write(ssi: &Ssi, tx: TxId, table: &str) -> Result<(), &'static str> {
        ssi.record(tx, table, None, Some(Access::All))
    }

    fn key(n: i128) -> Access {
        Access::key("id", Key::Int(n))
    }

    #[test]
    fn write_skew_fails_one_of_the_two() {
        let ssi = Ssi::default();
        ssi.begin(1);
        ssi.begin(2);
        read(&ssi, 1, "doctors").unwrap();
        read(&ssi, 2, "doctors").unwrap();
        write(&ssi, 1, "doctors").unwrap();
        // 2 read what 1 wrote and now writes what 1 read: a pivot.
        assert!(write(&ssi, 2, "doctors").is_err());
        assert!(read(&ssi, 2, "other").is_err());
        assert!(!ssi.precommit(2));
        ssi.aborted(2);
        assert!(ssi.precommit(1));
        ssi.committed(1);
        assert_eq!(ssi.recorded(), 0);
    }

    #[test]
    fn a_committed_pivot_fails_the_one_that_completes_it() {
        let ssi = Ssi::default();
        ssi.begin(1);
        ssi.begin(2);
        ssi.begin(3);
        // 2 → 3: 2 read t, 3 wrote it. 3 commits.
        read(&ssi, 2, "t").unwrap();
        write(&ssi, 3, "t").unwrap();
        assert!(ssi.precommit(3));
        ssi.committed(3);
        // 2 writes u and commits: out only.
        write(&ssi, 2, "u").unwrap();
        assert!(ssi.precommit(2));
        ssi.committed(2);
        // 1 → 2 would make the committed 2 a pivot: 1 fails.
        assert!(read(&ssi, 1, "u").is_err());
    }

    #[test]
    fn disjoint_keys_do_not_conflict() {
        let ssi = Ssi::default();
        ssi.begin(1);
        ssi.begin(2);
        ssi.record(1, "acct", Some(key(1)), Some(key(1))).unwrap();
        ssi.record(2, "acct", Some(key(2)), Some(key(2))).unwrap();
        assert!(ssi.precommit(1));
        ssi.committed(1);
        assert!(ssi.precommit(2));
        ssi.committed(2);
    }

    #[test]
    fn the_same_key_conflicts_and_so_does_a_whole_table_read() {
        let ssi = Ssi::default();
        ssi.begin(1);
        ssi.begin(2);
        ssi.record(1, "acct", Some(key(1)), Some(key(1))).unwrap();
        assert!(ssi.record(2, "acct", Some(key(1)), Some(key(1))).is_err());
        ssi.aborted(2);

        ssi.begin(3);
        read(&ssi, 3, "acct").unwrap();
        // 3 read every row, 1 wrote one: 3 → 1. 3 writing another key that
        // 1 did not read adds nothing in.
        ssi.record(3, "acct", None, Some(key(9))).unwrap();
        assert!(ssi.precommit(3));
    }

    #[test]
    fn keys_on_different_columns_conflict() {
        let a = Access::key("id", Key::Int(1));
        let b = Access::key("owner", Key::Int(2));
        assert!(a.overlaps(&b));
        let mut merged = a.clone();
        merged.merge(b);
        assert_eq!(merged, Access::All);
    }

    #[test]
    fn a_transaction_that_began_after_a_commit_is_not_concurrent_with_it() {
        let ssi = Ssi::default();
        ssi.begin(1);
        ssi.begin(9);
        write(&ssi, 1, "t").unwrap();
        assert!(ssi.precommit(1));
        ssi.committed(1);
        // Kept for 9, which began before the commit.
        assert_eq!(ssi.recorded(), 2);
        ssi.begin(2);
        read(&ssi, 2, "t").unwrap();
        write(&ssi, 2, "t").unwrap();
        assert!(ssi.precommit(2));
        ssi.committed(2);
        ssi.aborted(9);
        assert_eq!(ssi.recorded(), 0);
    }

    #[test]
    fn a_pair_of_inserts_does_not_conflict() {
        let ssi = Ssi::default();
        ssi.begin(1);
        ssi.begin(2);
        write(&ssi, 1, "log").unwrap();
        write(&ssi, 2, "log").unwrap();
        assert!(ssi.precommit(1));
        assert!(ssi.precommit(2));
    }

    /// Breaks when a write skew passes because one half of it was prepared
    /// by an earlier run of the server.
    #[test]
    fn a_prepared_one_taken_back_conflicts_with_what_touches_its_rows() {
        let before = Ssi::default();
        before.begin(1);
        before.record(1, "x", Some(key(1)), None).unwrap();
        write(&before, 1, "y").unwrap();
        assert!(before.precommit(1));
        let touched = before.touched(1).unwrap();
        assert_eq!(
            touched,
            [
                Touched { table: "x".into(), read: Some(key(1)), write: None },
                Touched { table: "y".into(), read: None, write: Some(Access::All) },
            ]
        );
        assert_eq!(before.touched(2), None, "it was not serializable");

        let ssi = Ssi::default();
        ssi.restore_prepared(1, touched);
        // Reading what it wrote is enough, and so is writing what it read:
        // its other dependency may be of before the restart.
        ssi.begin(2);
        assert!(read(&ssi, 2, "y").is_err());
        ssi.aborted(2);
        ssi.begin(3);
        assert!(ssi.record(3, "x", None, Some(key(1))).is_err());
        ssi.aborted(3);
        // Another key, and the reads of both, are free.
        ssi.begin(4);
        ssi.record(4, "x", Some(key(1)), Some(key(2))).unwrap();
        assert!(ssi.precommit(4));
        ssi.committed(4);
        // Committed, it still counts for one that began before.
        ssi.begin(5);
        ssi.committed(1);
        assert!(read(&ssi, 5, "y").is_err());
        ssi.aborted(5);
        assert_eq!(ssi.recorded(), 0);
    }

    #[test]
    fn a_prepared_one_keeps_no_others_in_memory() {
        let ssi = Ssi::default();
        ssi.begin(1);
        write(&ssi, 1, "t").unwrap();
        assert!(ssi.precommit(1));
        for tx in 2..50 {
            ssi.begin(tx);
            write(&ssi, tx, "u").unwrap();
            assert!(ssi.precommit(tx));
            ssi.committed(tx);
        }
        assert_eq!(ssi.recorded(), 1, "itself");
        // It is not forgotten with them: this one reads what it wrote, and
        // would be a pivot with a second dependency.
        ssi.begin(60);
        read(&ssi, 60, "t").unwrap();
        ssi.begin(61);
        read(&ssi, 61, "v").unwrap();
        assert!(write(&ssi, 60, "v").is_err());
        ssi.aborted(60);
        ssi.aborted(61);
        ssi.aborted(1);
        assert_eq!(ssi.recorded(), 0);
    }

    #[test]
    fn literals_normalise_to_one_key() {
        assert_eq!(Key::from_literal("5", false), Some(Key::Int(5)));
        assert_eq!(Key::from_literal("'005'", false), Some(Key::Int(5)));
        assert_eq!(Key::from_literal("5", true), Some(Key::Int(-5)));
        assert_eq!(Key::from_literal("'a'", false), None);
        assert_eq!(Key::from_literal("5.0", false), None);
        assert_eq!(Key::from_literal("'it''s'", false), None);
        assert_eq!(
            Key::from_literal("'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", false),
            Some(Key::Uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()))
        );
    }

    #[tokio::test]
    async fn a_hint_narrows_the_target_only() {
        let point = Hint {
            writes: true,
            target: Some(Target { table: "acct".into(), insert_only: false, point: Some(("id".into(), Key::Int(7))) }),
        };
        scope(Some(point), async {
            assert_eq!(accesses("acct", TableMode::RowExclusive), (Some(key(7)), Some(key(7))));
            assert_eq!(accesses("other", TableMode::RowExclusive), (Some(Access::All), Some(Access::All)));
            assert_eq!(accesses("acct", TableMode::AccessExclusive), (Some(Access::All), Some(Access::All)));
        })
        .await;
        let insert = Hint { writes: true, target: Some(Target { table: "log".into(), insert_only: true, point: None }) };
        scope(Some(insert), async {
            assert_eq!(accesses("log", TableMode::RowExclusive), (None, Some(Access::All)));
            assert_eq!(accesses("log", TableMode::AccessShare), (Some(Access::All), None));
        })
        .await;
        scope(Some(Hint::default()), async {
            assert_eq!(accesses("t", TableMode::RowExclusive), (Some(Access::All), None));
        })
        .await;
        assert_eq!(accesses("t", TableMode::RowExclusive), (Some(Access::All), Some(Access::All)));
        untracked(async { assert!(is_untracked()) }).await;
    }
}
