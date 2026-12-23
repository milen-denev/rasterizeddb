//! Commit timestamps from a hybrid logical clock, and snapshots at one
//! timestamp across shards (sharding-plan.md B6.1).
//!
//! **Stamps.** While this is on (`--commit-timestamps`), every committing
//! write transaction takes a timestamp from this process's clock
//! ([`HybridClock`]) at the moment it becomes visible. A part of a
//! two-phase commit takes instead the timestamp its coordinator decided:
//! every part answers its `PREPARE TRANSACTION … WITH CLOCK` with a
//! timestamp, the commit's is the highest of them, and `COMMIT PREPARED
//! 'gid' AT '<timestamp>'` hands it to each. So a transaction that spans
//! shards has one timestamp on all of them.
//!
//! **A snapshot at T** sees exactly the commits at or below T. The gateway
//! takes one in two steps, each sent to every shard at once:
//!
//! 1. `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` and `SHOW
//!    TRANSACTION CLOCK`: the shard answers its clock and from then on
//!    records the timestamp of every commit ([`Reservation`]);
//! 2. T is the highest answer. `SET TRANSACTION SNAPSHOT 'hlc:<T>'`: the
//!    shard moves its clock past T, waits for the transactions prepared
//!    here to end, and takes the block's snapshot without the recorded
//!    commits above T.
//!
//! **Why a spanning transaction P, committed at p, is wholly in or wholly
//! out.** Let A and B hold parts of it, `u` be a shard's step 2.
//! - P prepared at A after `u`: A's clock was past T by then, so its
//!   prepare stamp, and p with it, is above T. At B it is left out too: it
//!   commits there after B's step 1 (every step 1 was over before any `u`),
//!   so it was recorded, above T.
//! - P prepared at A before `u`: A waits until it ends there, and then
//!   compares p with T, as B does. A commit visible at B before B's step 1
//!   has p below B's clock there, so p ≤ T, and A counts it in as well.
//!
//! A `COMMIT PREPARED` without a timestamp (an older gateway, or an
//! operator's) has none that the other parts would agree on. A snapshot
//! being taken while one runs is refused (`40001`, to be tried again): the
//! first case above still leaves it out everywhere or meets it at some
//! shard between its two steps.
//!
//! **What it does not order.** Two transactions on different shards, each
//! on one shard alone, are ordered by their shards' clocks. A client that
//! commits on A and then on B while a snapshot is between its steps can
//! find the second in it without the first, by as much as the two clocks
//! differ. The barrier mode has the same gap.
//!
//! **Raft groups.** Each entry carries the leader's clock at its proposal
//! ([`capture::Command::clock`]), and a follower moves its own past it, so
//! a new leader's stamps are above those of the commits it applied. A
//! transaction prepared on a leader is not replicated before it commits
//! (as before this module), and a leadership change between the two steps
//! of a snapshot is not covered.
//!
//! **Restarts.** Clocks never go back: a bound above every timestamp handed
//! out is kept in `rdb_shard_clock`, synced before the clock passes it, and
//! a start begins there.
//!
//! [`capture::Command::clock`]: super::capture::Command

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use crate::core::mvcc::TxId;
use crate::core::mvcc::transaction::{BlindHold, TransactionManager};
use crate::replication::hlc::{Hlc, HybridClock, NO_HLC, physical_ms};

pub const FILE: &str = "rdb_shard_clock";
/// How far ahead of the clock its kept bound is set, and how close the
/// clock may come before the bound is raised.
const AHEAD_MS: u64 = 10_000;
const RAISE_MS: u64 = 5_000;
/// How long a snapshot waits for the transactions prepared here to end.
const WAIT: Duration = Duration::from_secs(2);
/// A timestamp this far past the wall clock is refused as a snapshot's: it
/// would drag every shard's clock with it.
const MAX_AHEAD_MS: u64 = 3_600_000;

static ACTIVE: AtomicBool = AtomicBool::new(false);
static CLOCK: LazyLock<HybridClock> = LazyLock::new(HybridClock::new);
/// The newest commit's timestamp.
static LAST_COMMIT: AtomicU64 = AtomicU64::new(NO_HLC);
/// Snapshots between their two steps, and transactions prepared here: while
/// both are 0 a commit touches no lock of this module.
static OPEN: AtomicUsize = AtomicUsize::new(0);
static PREPARED: AtomicUsize = AtomicUsize::new(0);
/// The kept bound (`rdb_shard_clock`), in milliseconds.
static CEILING_MS: AtomicU64 = AtomicU64::new(0);
/// Held (shared) over a commit that leaves no record, and taken whole by a
/// reservation as it opens: such a commit is visible before the block's
/// clock is read, or finds the reservation open.
static UNRECORDED: parking_lot::RwLock<()> = parking_lot::RwLock::new(());
/// Commits recorded at most. A block that asked for its clock and then sat
/// idle would have them pile up; past this they are dropped, and every
/// snapshot being taken is sent back to be tried again.
const MAX_RECENT: usize = 1 << 18;
static STATE: LazyLock<Mutex<State>> = LazyLock::new(Default::default);
static KEPT: Mutex<Option<PathBuf>> = Mutex::new(None);

#[derive(Default)]
struct State {
    /// Transactions prepared here, by database and id, and once its COMMIT
    /// PREPARED came, the timestamp it brought (`Some(None)`: none).
    prepared: HashMap<(u64, TxId), Option<Option<Hlc>>>,
    /// Commits since the oldest open reservation: timestamp, database and
    /// the transaction's ids. Kept only while one is open.
    recent: Vec<(Hlc, u64, BTreeSet<TxId>)>,
    /// COMMIT PREPAREDs that brought no timestamp, ever (and times the
    /// record overflowed): a snapshot being taken across one is refused.
    unstamped: u64,
}

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Whether commits are stamped here.
#[inline]
pub fn active() -> bool {
    ACTIVE.load(Ordering::Relaxed)
}

/// Turns stamping on (`--commit-timestamps`), with the clock's bound kept in
/// `root`, before the shard serves anyone. The transactions `catalog` holds
/// prepared from an earlier run are known from here on.
pub fn activate(root: &std::path::Path, catalog: &crate::core::database::catalog::DatabaseCatalog) -> Result<(), String> {
    let path = root.join(FILE);
    let kept: Hlc = match std::fs::read_to_string(&path) {
        Ok(t) => t.trim().parse().map_err(|_| format!("{}: not a timestamp", path.display()))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => NO_HLC,
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    *KEPT.lock().unwrap() = Some(path);
    let now = CLOCK.observe(kept);
    raise(physical_ms(now) + AHEAD_MS)?;
    #[cfg(feature = "sharding_2pc")]
    for db in catalog.all() {
        for tx in db.prepared()?.into_values() {
            note(db.id, tx);
        }
    }
    let _ = catalog;
    ACTIVE.store(true, Ordering::SeqCst);
    Ok(())
}

/// Raises the kept bound to `ms`, synced before anyone may pass it.
fn raise(ms: u64) -> Result<(), String> {
    use std::io::Write;
    let kept = KEPT.lock().unwrap();
    let Some(path) = kept.as_ref() else {
        // A test, with nothing to keep it in.
        CEILING_MS.fetch_max(ms, Ordering::SeqCst);
        return Ok(());
    };
    if CEILING_MS.load(Ordering::SeqCst) >= ms {
        return Ok(());
    }
    let io = |e: std::io::Error| format!("{}: {e}", path.display());
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp).map_err(io)?;
    f.write_all(format!("{}\n", ms << 16).as_bytes()).map_err(io)?;
    f.sync_all().map_err(io)?;
    drop(f);
    std::fs::rename(&tmp, path).map_err(io)?;
    if let Some(dir) = path.parent() {
        crate::core::sync_path::sync_dir(dir).map_err(io)?;
    }
    CEILING_MS.store(ms, Ordering::SeqCst);
    Ok(())
}

/// `ts` may be used: the kept bound is above it. Raised on a thread of its
/// own well before the clock gets there, and here when that was too slow. A
/// bound that cannot be written is logged, and stamping goes on: what it
/// protects is a clock that also goes back across the next restart.
fn covered(ts: Hlc) -> Hlc {
    static RAISING: AtomicBool = AtomicBool::new(false);
    if !active() {
        return ts;
    }
    let ms = physical_ms(ts);
    let ceiling = CEILING_MS.load(Ordering::Relaxed);
    if ms >= ceiling {
        if let Err(e) = raise(ms + AHEAD_MS) {
            log::error!("the commit clock's bound could not be written: {e}");
            CEILING_MS.fetch_max(ms + 1_000, Ordering::SeqCst);
        }
    } else if ms + RAISE_MS >= ceiling && !RAISING.swap(true, Ordering::AcqRel) {
        let raised = std::thread::Builder::new().name("rdb-shard-clock".into()).spawn(move || {
            if let Err(e) = raise(ms + AHEAD_MS) {
                log::error!("the commit clock's bound could not be written: {e}");
            }
            RAISING.store(false, Ordering::Release);
        });
        if raised.is_err() {
            RAISING.store(false, Ordering::Release);
        }
    }
    ts
}

/// The clock now, for a message or an entry that others will observe.
pub fn now() -> Hlc {
    covered(CLOCK.now())
}

/// Moves the clock past `ts`, another node's.
pub fn observe(ts: Hlc) {
    if ts > CLOCK.read() {
        covered(CLOCK.observe(ts));
    }
}

/// Commits `tx` of database `db` by `commit` (which makes it visible), and
/// stamps it. Every commit of a write comes through here
/// (`Database::commit_family`).
pub fn commit(db: u64, manager: &TransactionManager, tx: TxId, commit: impl FnOnce()) {
    if !active() {
        return commit();
    }
    // A commit that finds nobody interested leaves no record of itself.
    if OPEN.load(Ordering::SeqCst) == 0 && PREPARED.load(Ordering::SeqCst) == 0 {
        let _held = UNRECORDED.read();
        if OPEN.load(Ordering::SeqCst) == 0 {
            if manager.wrote_family(tx) {
                LAST_COMMIT.fetch_max(now(), Ordering::Relaxed);
            }
            return commit();
        }
    }
    let mut st = state();
    let prepared = st.prepared.remove(&(db, tx));
    let wrote = prepared.is_some() || manager.wrote_family(tx);
    if !wrote {
        drop(st);
        return commit();
    }
    let ts = match prepared {
        Some(decided) => {
            PREPARED.fetch_sub(1, Ordering::SeqCst);
            match decided.flatten() {
                Some(ts) => {
                    observe(ts);
                    ts
                }
                None => {
                    st.unstamped += 1;
                    now()
                }
            }
        }
        None => now(),
    };
    LAST_COMMIT.fetch_max(ts, Ordering::Relaxed);
    if OPEN.load(Ordering::SeqCst) > 0 {
        if st.recent.len() >= MAX_RECENT {
            st.recent = Vec::new();
            st.unstamped += 1;
        }
        let ids = manager.family_of(tx);
        st.recent.push((ts, db, ids));
    }
    // Visible while the lock is held: a snapshot reads the list either with
    // this commit in it or before it is visible.
    commit();
}

/// `tx` of database `db` is prepared here, before its `PREPARE TRANSACTION`
/// is answered: the timestamp to answer it with, 0 where none are given.
pub fn note_prepared(db: u64, tx: TxId) -> Hlc {
    if !active() {
        return NO_HLC;
    }
    note(db, tx)
}

fn note(db: u64, tx: TxId) -> Hlc {
    let mut st = state();
    if st.prepared.insert((db, tx), None).is_none() {
        PREPARED.fetch_add(1, Ordering::SeqCst);
    }
    now()
}

/// The `COMMIT PREPARED` of `tx` came, with the timestamp `at` it brought.
pub fn note_decided(db: u64, tx: TxId, at: Option<Hlc>) {
    if let Some(at) = at {
        // At once, so an entry proposed for it carries a clock past it.
        observe(at);
    }
    if let Some(p) = state().prepared.get_mut(&(db, tx)) {
        *p = Some(at);
    }
}

/// `tx` was rolled back, or its preparing failed.
pub fn note_undone(db: u64, tx: TxId) {
    if state().prepared.remove(&(db, tx)).is_some() {
        PREPARED.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A block between `SHOW TRANSACTION CLOCK` and `SET TRANSACTION SNAPSHOT`:
/// commits are recorded while it lives, and the versions they replace are
/// kept (by the block's own first snapshot, and this holding back the
/// precise version horizon, which that snapshot alone would not).
#[derive(Debug)]
pub struct Reservation {
    /// The clock the block was answered.
    pub clock: Hlc,
    unstamped: u64,
    _hold: BlindHold,
}

impl Reservation {
    /// `manager`'s database; the caller's block has its snapshot already.
    pub fn open(manager: &TransactionManager) -> Reservation {
        let hold = manager.hold_blind();
        let unstamped = {
            let st = state();
            OPEN.fetch_add(1, Ordering::SeqCst);
            st.unstamped
        };
        drop(UNRECORDED.write());
        Reservation { clock: now(), unstamped, _hold: hold }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut st = state();
        if OPEN.fetch_sub(1, Ordering::SeqCst) == 1 {
            st.recent = Vec::new();
        }
    }
}

/// Reads `hlc:<timestamp>`, the text of `SET TRANSACTION SNAPSHOT`.
pub fn parse_snapshot(text: &str) -> Option<Hlc> {
    text.strip_prefix("hlc:")?.parse().ok().filter(|t| *t != NO_HLC)
}

/// Gives block `own` the snapshot at `ts` in place of its first one
/// (module docs, step 2). An `Err` leads with its SQLSTATE.
pub async fn take_snapshot(db: u64, manager: &TransactionManager, own: TxId, held: &Reservation, ts: Hlc) -> Result<(), String> {
    if ts < held.clock {
        return Err(format!("22023: the snapshot's timestamp {ts} is below this block's clock {}", held.clock));
    }
    let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64);
    if physical_ms(ts) > wall.max(physical_ms(held.clock)) + MAX_AHEAD_MS {
        return Err(format!("22023: the snapshot's timestamp {ts} is over an hour ahead of this shard's clock"));
    }
    // From here on nothing prepares or commits at or below `ts`, except
    // what is prepared already.
    let waited: Vec<(u64, TxId)> = {
        let st = state();
        observe(ts);
        st.prepared.keys().filter(|(d, _)| *d == db).copied().collect()
    };
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        {
            let st = state();
            if st.unstamped != held.unstamped {
                return Err("40001: a transaction across shards ended here without a commit timestamp while the snapshot was \
                            taken (or too many commits passed); retry"
                    .to_string());
            }
            if !waited.iter().any(|p| st.prepared.contains_key(p)) {
                let late: BTreeSet<TxId> =
                    st.recent.iter().filter(|(at, d, _)| *at > ts && *d == db).flat_map(|(_, _, ids)| ids.iter().copied()).collect();
                // Under the lock: no commit becomes visible in between.
                manager.repin_without(own, &late);
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("40001: a transaction prepared here has not ended (rdb-shard resolve ends one whose gateway is gone); \
                        retry the read"
                .to_string());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// What `SHOW SHARD CLOCK` reports.
#[derive(Clone, Copy, Debug, Default)]
pub struct Shown {
    pub active: bool,
    pub clock: Hlc,
    pub last_commit: Hlc,
    pub prepared: usize,
    pub open_snapshots: usize,
}

pub fn shown() -> Shown {
    if !active() {
        return Shown::default();
    }
    Shown {
        active: true,
        clock: CLOCK.read(),
        last_commit: LAST_COMMIT.load(Ordering::Relaxed),
        prepared: PREPARED.load(Ordering::Relaxed),
        open_snapshots: OPEN.load(Ordering::Relaxed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::mvcc::TxOutcome;
    use std::sync::Arc;

    /// The state is the process's: one test at a time, with stamping on.
    fn alone() -> MutexGuard<'static, ()> {
        static ONE: Mutex<()> = Mutex::new(());
        let held = ONE.lock().unwrap_or_else(|e| e.into_inner());
        ACTIVE.store(true, Ordering::SeqCst);
        held
    }

    struct Shard {
        id: u64,
        m: Arc<TransactionManager>,
    }

    impl Shard {
        fn new(id: u64) -> Shard {
            Shard { id, m: Arc::new(TransactionManager::in_memory()) }
        }
        fn begin_write(&self) -> TxId {
            let tx = self.m.begin();
            self.m.mark_wrote(tx);
            tx
        }
        fn commit(&self, tx: TxId) {
            commit(self.id, &self.m, tx, || self.m.commit(tx));
        }
        fn sees(&self, reader: TxId, writer: TxId) -> bool {
            self.m.snapshot(reader).sees(writer, 0, &|t| self.m.outcome(t))
        }
        fn read_block(&self) -> (TxId, Reservation) {
            let r = self.m.begin();
            self.m.pin_snapshot(r);
            (r, Reservation::open(&self.m))
        }
    }

    #[tokio::test]
    async fn a_snapshot_at_a_timestamp_holds_the_commits_up_to_it() {
        let _one = alone();
        let s = Shard::new(9_000_001);
        let before = s.begin_write();
        s.commit(before);
        let (r, held) = s.read_block();
        let within = s.begin_write();
        s.commit(within);
        let ts = now();
        let after = s.begin_write();
        s.commit(after);
        let running = s.begin_write();
        assert!(!s.sees(r, within), "the block's first snapshot is older");
        take_snapshot(s.id, &s.m, r, &held, ts).await.unwrap();
        assert!(s.sees(r, before) && s.sees(r, within));
        assert!(!s.sees(r, after), "committed above the timestamp");
        assert!(!s.sees(r, running));
        s.commit(running);
        assert!(!s.sees(r, running), "the snapshot stands");
        // A version the late commit deleted is still this snapshot's to see.
        assert!(s.m.snapshot(r).sees(before, after, &|t| s.m.outcome(t)));
        assert!(s.m.oldest_snapshot_xmin().unwrap() <= after, "and is kept from vacuum");
        drop(held);
        assert!(state().recent.is_empty());
        s.m.abort(r);
    }

    /// Two shards, a transaction on both, in each order the pieces of its
    /// commit and of a snapshot can fall: never seen on one alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transaction_on_two_shards_is_seen_on_both_or_neither() {
        let _one = alone();
        // Both "shards" are this process's one clock and state, which the
        // rules do not lean on: each step below is one shard's alone.
        // `cut` is how many of the commit's 4 steps are done before the
        // first step of the snapshot; the rest run between or after.
        for cut in 0..=4usize {
            for between in cut..=4usize {
                let (a, b) = (Shard::new(9_100_001), Shard::new(9_100_002));
                let (pa, pb) = (a.begin_write(), b.begin_write());
                let mut stamps = Vec::new();
                let step = |i: usize, stamps: &mut Vec<Hlc>| match i {
                    0 => stamps.push(note_prepared(a.id, pa)),
                    1 => stamps.push(note_prepared(b.id, pb)),
                    2 => {
                        note_decided(a.id, pa, stamps.iter().max().copied());
                        a.commit(pa);
                    }
                    _ => {
                        note_decided(b.id, pb, stamps.iter().max().copied());
                        b.commit(pb);
                    }
                };
                for i in 0..cut {
                    step(i, &mut stamps);
                }
                let (ra, ha) = a.read_block();
                let (rb, hb) = b.read_block();
                for i in cut..between {
                    step(i, &mut stamps);
                }
                let ts = ha.clock.max(hb.clock);
                let snap = async {
                    let one = take_snapshot(a.id, &a.m, ra, &ha, ts).await;
                    let two = take_snapshot(b.id, &b.m, rb, &hb, ts).await;
                    one.and(two)
                };
                let rest = async {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    for i in between..4 {
                        step(i, &mut stamps);
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                };
                let (snapped, ()) = tokio::join!(snap, rest);
                snapped.unwrap();
                assert_eq!(a.sees(ra, pa), b.sees(rb, pb), "seen on one shard alone: {cut} steps before, {between} by the second");
                if cut == 4 {
                    assert!(a.sees(ra, pa), "committed before the snapshot began");
                }
                a.m.abort(ra);
                b.m.abort(rb);
            }
        }
    }

    #[tokio::test]
    async fn a_commit_without_a_timestamp_sends_the_snapshot_back() {
        let _one = alone();
        let s = Shard::new(9_200_001);
        let p = s.begin_write();
        note_prepared(s.id, p);
        let (r, held) = s.read_block();
        note_decided(s.id, p, None);
        s.commit(p);
        let refused = take_snapshot(s.id, &s.m, r, &held, now()).await.unwrap_err();
        assert!(refused.starts_with("40001: "), "{refused}");
        // One begun afterwards is fine, and sees it.
        drop(held);
        let (r2, held) = s.read_block();
        take_snapshot(s.id, &s.m, r2, &held, now()).await.unwrap();
        assert!(s.sees(r2, p));
        // And one rolled back is not waited for.
        let q = s.begin_write();
        note_prepared(s.id, q);
        note_undone(s.id, q);
        s.m.abort(q);
        assert_eq!(s.m.outcome(q), TxOutcome::Aborted);
        drop(held);
        let (r3, held) = s.read_block();
        take_snapshot(s.id, &s.m, r3, &held, now()).await.unwrap();
        assert!(!s.sees(r3, q));
    }

    #[test]
    fn a_snapshot_text_is_read() {
        assert_eq!(parse_snapshot("hlc:123"), Some(123));
        assert_eq!(parse_snapshot("hlc:0"), None);
        assert_eq!(parse_snapshot("00000003-0000001B-1"), None);
    }
}
