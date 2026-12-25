//! What ran recently, what it cost, and how much of the table it had to read.
//!
//! ```text
//! SHOW QUERIES                 -- the last N statements, newest first
//! SHOW QUERY STATS             -- one row per distinct statement shape
//! RESET QUERY STATS            -- empty both
//! SELECT * FROM pg_stat_statements   -- the same aggregate, PostgreSQL's shape
//! ```
//!
//! # Why this is in memory and not a table
//!
//! The obvious implementation is a table the executor inserts into. It is the
//! wrong one here: a statement would cost a second statement, the log would be
//! the busiest relation in the database, and the write path would be the thing
//! being measured *and* the thing doing the measuring. The question this
//! answers — "what has this server been doing for the last few minutes, and
//! which statement is the slow one" — only ever wants the recent past, so the
//! recent past is all that is kept: a fixed ring of records and a bounded map
//! of per-shape totals, neither of which touches storage while the server runs.
//!
//! The totals, not the ring, are kept over a clean stop
//! (`--stats-warm-restart`, on by default): written once as the process ends,
//! in each database's own directory, and read once as it starts
//! ([`crate::core::warm_file`]). A crash loses them.
//!
//! # What `rows_scanned` counts
//!
//! Row pointers the scan handed to its workers — the candidate rows it had to
//! look at to answer, before the predicate was evaluated on any of them. It is
//! counted in [`crate::core::processor::concurrent_processor`] at the one point
//! every scan dispatches from, which has three consequences worth knowing:
//!
//! * Rows the filter index pruned are **not** counted. The candidate bitmap is
//!   applied inside the pointer iterator, so a scan that skipped nine tenths of
//!   a table reports a tenth of it — which is exactly the number that shows the
//!   index is working.
//! * A query answered from the query cache reports **zero**. It read no
//!   pointers, which is the point of the cache.
//! * A join counts every relation it scanned, because each one dispatches
//!   through the same place.
//!
//! Against `rows`, which is what the client received, the ratio is the reason a
//! statement is slow *when the statement is scan-bound*: ten million scanned to
//! return three is a missing index, and ten million scanned to return ten
//! million is a query asking for the whole table.
//!
//! # What `rows_scanned` cannot see, and what `materialised` does
//!
//! `rows_scanned` is a scan-cost proxy, and not every expensive statement is
//! expensive because of a scan. A CTE and a derived table are each built as a
//! real relation before the outer statement runs — a `CREATE TABLE __cte_…`, a
//! multi-row `INSERT` and a `DROP TABLE` through the ordinary executor — so a
//! statement wrapping a trivial query in `WITH … AS` copies the whole subquery
//! result into a table before it reads anything. No scan happened, so
//! `rows_scanned` reports that statement honestly and uselessly: the column
//! that exists to say *why* says "it did no work" for what may be the most
//! expensive shape on the server. A correct number that means nothing is
//! harder to distrust than a wrong one.
//!
//! `materialised` and `materialised_us` are that second cost centre, counted
//! at each of the two places a relation is actually built. They are kept apart
//! from `rows_scanned` rather than summed into one "cost", because they are
//! different kinds of number: `rows_scanned` means something *against* `rows`
//! as a ratio, while a materialisation count means something on its own and
//! has no denominator. A statement can be expensive for either reason or both,
//! and one column would hide the mix.
//!
//! # Why this counter exists, which is no longer why it hurts
//!
//! Those relations used to be durable. Five files created and five deleted per
//! materialisation, every one an fsync, measured at a flat ~130 ms against the
//! deployment on 192.168.1.7 — independent of row count, column count and
//! whether the outer query aggregated. `SELECT COUNT(*) FROM t` at 0.08 ms
//! became 126 ms wrapped in a derived table. Since a statement-scoped relation
//! has no reader that could outlive it, they are memory-backed now
//! ([`crate::core::database::temp_seed`]) and that cost is gone.
//!
//! The counter is not therefore pointless: materialising is still a full copy
//! of a subquery's result into a relation, still invisible to `rows_scanned`,
//! and still the reason a statement with a trivial plan can be the slow one. It
//! is also how anyone confirms the durability fix is still in place rather than
//! taking it on trust — which matters more than usual here, because **no test
//! could have caught the original problem**. The same materialisation measures
//! 0.97 ms on tmpfs against 200-695 ms on ext4, and `tempfile::tempdir()` puts
//! every test on tmpfs.
//!
//! # How a statement's counters find it
//!
//! Through a [`tokio::task_local`]. The alternative — threading a counter from
//! the wire protocol down through the executor, the join planner and the scan
//! — is a parameter on a dozen signatures that exist for other reasons. A
//! statement runs to completion in the task that read it off the socket, and
//! the scan's dispatch loop is *awaited* by that task rather than spawned from
//! it, so the counters are reachable from where they are incremented without
//! any of those signatures changing. Worker tasks never touch them: they are
//! spawned, so they could not see the task-local anyway, and a per-row atomic
//! shared by sixteen workers is a contended cache line in the hottest loop in
//! the engine. One add per batch of ten thousand is not measurable.
//!
//! # Passwords
//!
//! `CREATE ROLE … PASSWORD '…'` and `IMPORT … PASSWORD '…'` carry a secret in
//! their text. Anything containing the word is truncated at it before being
//! stored, because this surface is readable by any session that can run
//! `SHOW QUERIES` and a password that reached the ring would outlive the
//! statement that set it.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

/// Statements kept in the ring by default.
///
/// Enough to cover the burst a page load produces and to still hold the slow
/// statement an operator is looking for; small enough that the whole surface is
/// a few hundred kilobytes at the truncation limit below.
const DEFAULT_RECENT: usize = 256;

/// Distinct statement shapes the aggregate will hold.
///
/// A workload whose literals defeat normalisation — an `IN` list of a different
/// length every time — would otherwise grow this map without bound. At the cap
/// the least recently seen tenth ([`EVICT_BATCH`]) is dropped in one scan, so a
/// stream of new shapes pays that scan once per batch rather than per shape.
const MAX_DISTINCT: usize = 5_000;

/// Shapes evicted at once when the map is full: a tenth of it.
const EVICT_BATCH: usize = MAX_DISTINCT / 10;

/// Characters of a statement kept. A generated `INSERT` can be megabytes, and
/// no one reads past the first screen of one in a console.
const MAX_SQL_CHARS: usize = 2_048;

/// Master switch. On by default: the cost is one mutex acquisition per
/// statement and one atomic add per batch of rows scanned, and a server whose
/// statements cannot be seen is a server that cannot be diagnosed.
static ENABLED: AtomicBool = AtomicBool::new(true);

static RECENT_CAPACITY: AtomicUsize = AtomicUsize::new(DEFAULT_RECENT);

/// Whether a successful introspection statement (a catalogue read: see
/// [`is_introspection`]) is recorded too. Off by default, so a console
/// polling the catalogue does not flood the log. On, for finding where an
/// app's install spends its time: Keycloak's Liquibase spent ~240 of ~350 s
/// in pgjdbc's catalogue reads, which this log could not show.
static INTROSPECTION: AtomicBool = AtomicBool::new(false);

/// Whether a clean stop hands the totals to the next start.
static WARM_RESTART: AtomicBool = AtomicBool::new(true);

pub fn warm_restart() -> bool {
    WARM_RESTART.load(Ordering::Relaxed)
}

/// Before a database is opened: its open reads it.
pub fn set_warm_restart(on: bool) {
    WARM_RESTART.store(on, Ordering::Relaxed);
}

pub fn introspection_recorded() -> bool {
    INTROSPECTION.load(Ordering::Relaxed)
}

pub fn set_introspection_recorded(on: bool) {
    INTROSPECTION.store(on, Ordering::Relaxed);
}

#[inline]
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

pub fn capacity() -> usize {
    RECENT_CAPACITY.load(Ordering::Relaxed)
}

/// Resizes the ring, dropping the oldest records when it shrinks.
pub fn set_capacity(n: usize) {
    let n = n.min(100_000);
    RECENT_CAPACITY.store(n, Ordering::Relaxed);
    settle();
    let mut dropped = Vec::new();
    let mut log = log().lock();
    while log.recent.len() > n {
        dropped.extend(log.recent.pop_back());
    }
    drop(log);
}

/// One statement, as it was answered.
#[derive(Clone, Debug)]
pub struct Record {
    /// When it started, in microseconds since the Unix epoch.
    pub started_unix_us: i64,
    pub duration_us: u64,
    /// Rows the client received, plus rows a write reported as affected —
    /// which is what PostgreSQL's `pg_stat_statements.rows` counts too.
    pub rows: u64,
    /// See the module docs: candidate rows the scan read, not rows returned.
    pub rows_scanned: u64,
    /// Relations this statement had to build before it could answer: one per
    /// CTE and per derived table. See [`note_materialised`].
    pub materialised: u64,
    /// Microseconds spent building them.
    pub materialised_us: u64,
    pub database: String,
    pub username: String,
    /// The failure this statement reported, if it failed.
    pub error: Option<String>,
    /// Hash of the normalised text, so a record can be tied to its aggregate.
    pub queryid: u64,
    /// The statement as sent, truncated and with any password removed.
    pub sql: String,
}

/// Every execution of one statement shape, folded together.
#[derive(Clone, Debug)]
pub struct Aggregate {
    pub queryid: u64,
    /// The database the statements ran in. A shape is totalled per database,
    /// as `pg_stat_statements` keys by `dbid`: a server that holds several
    /// databases tells each one's work apart, and one database is never
    /// shown another's statements.
    pub database: String,
    /// The normalised text: literals replaced by `$n`, whitespace collapsed.
    pub query: String,
    pub calls: u64,
    pub errors: u64,
    pub total_us: u64,
    pub min_us: u64,
    pub max_us: u64,
    /// Sum of the squared durations, which is what a standard deviation needs
    /// and what keeping the durations themselves would cost too much to give.
    pub sum_sq_us: f64,
    pub rows: u64,
    pub rows_scanned: u64,
    /// Relations built across every execution of this shape, and the time it
    /// took. Totals, like `rows` and `rows_scanned` beside them — divide by
    /// `calls` for the per-execution figure.
    pub materialised: u64,
    pub materialised_us: u64,
    pub last_seen_unix_us: i64,
    /// The SQLSTATE of this shape's latest failure, empty when it never
    /// failed. Tells "not supported" (0A000) and "syntax error" (42601)
    /// apart from a statement that failed on its data.
    pub last_sqlstate: String,
    /// The message of this shape's latest failure, empty when it never
    /// failed; cut as a statement's text is.
    pub last_error: String,
    /// Whose statement that was: the message is worded for that role.
    pub last_error_of: String,
}

impl Aggregate {
    pub fn mean_us(&self) -> f64 {
        if self.calls == 0 {
            return 0.0;
        }
        self.total_us as f64 / self.calls as f64
    }

    /// Population standard deviation of the durations, in microseconds.
    ///
    /// From the running sum of squares rather than from the samples, so the
    /// aggregate stays a fixed size per shape. The `max(0.0)` guards the one
    /// way that formula misbehaves: catastrophic cancellation on a shape whose
    /// durations are large and nearly equal can leave the variance a very
    /// small negative number, and `sqrt` of that is `NaN` on the wire.
    pub fn stddev_us(&self) -> f64 {
        if self.calls == 0 {
            return 0.0;
        }
        let mean = self.mean_us();
        let variance = (self.sum_sq_us / self.calls as f64) - mean * mean;
        variance.max(0.0).sqrt()
    }
}

struct Log {
    /// Newest first, so `SHOW QUERIES` reads off the front and a shrink drops
    /// from the back.
    recent: VecDeque<StoredRecord>,
    aggregate: HashMap<u64, Aggregate, BuildIdentity>,
    /// Database and user names seen so far, shared by every record that
    /// carries them: a server has a handful of each, and two `to_string`s per
    /// statement were two allocations for text the ring already held.
    names: Vec<Arc<str>>,
}

/// The most distinct names interned. Past it a name is still stored, just
/// not shared — so a client cycling through user names cannot grow this.
const MAX_INTERNED: usize = 64;

impl Log {
    /// Room for the shape `key`, if it is new: a new shape into a full map
    /// evicts the coldest tenth in one scan, so the scan is paid once per
    /// `EVICT_BATCH` new shapes rather than once each. What leaves is put in
    /// `evicted`, for the caller to drop after the lock.
    fn make_room(&mut self, key: u64, evicted: &mut Vec<Aggregate>) {
        if self.aggregate.len() < MAX_DISTINCT || self.aggregate.contains_key(&key) {
            return;
        }
        let mut by_age: Vec<(i64, u64)> =
            self.aggregate.values().map(|a| (a.last_seen_unix_us, shape_key(a.queryid, &a.database))).collect();
        let batch = EVICT_BATCH.min(by_age.len());
        if batch > 0 && batch < by_age.len() {
            by_age.select_nth_unstable(batch - 1);
        }
        evicted.reserve(batch);
        for &(_, coldest) in &by_age[..batch] {
            evicted.extend(self.aggregate.remove(&coldest));
        }
    }

    fn intern(&mut self, name: &str) -> Arc<str> {
        if let Some(known) = self.names.iter().find(|n| ***n == *name) {
            return known.clone();
        }
        let fresh: Arc<str> = Arc::from(name);
        if self.names.len() < MAX_INTERNED {
            self.names.push(fresh.clone());
        }
        fresh
    }
}

/// [`Record`] as the ring keeps it: names shared, texts exactly sized.
struct StoredRecord {
    started_unix_us: i64,
    duration_us: u64,
    rows: u64,
    rows_scanned: u64,
    materialised: u64,
    materialised_us: u64,
    database: Arc<str>,
    username: Arc<str>,
    error: Option<Box<str>>,
    queryid: u64,
    sql: Box<str>,
}

impl StoredRecord {
    fn to_record(&self) -> Record {
        Record {
            started_unix_us: self.started_unix_us,
            duration_us: self.duration_us,
            rows: self.rows,
            rows_scanned: self.rows_scanned,
            materialised: self.materialised,
            materialised_us: self.materialised_us,
            database: self.database.to_string(),
            username: self.username.to_string(),
            error: self.error.as_deref().map(str::to_string),
            queryid: self.queryid,
            sql: self.sql.to_string(),
        }
    }
}

/// The aggregate's key is a `queryid`, which is already a hash: SipHashing it
/// again under the global lock buys nothing.
#[derive(Default)]
struct IdentityHasher(u64);

impl std::hash::Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        // Only `u64` keys reach this map; anything else folds, never panics.
        for &b in bytes {
            self.0 = (self.0 << 8) | b as u64;
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

type BuildIdentity = std::hash::BuildHasherDefault<IdentityHasher>;

static LOG: OnceLock<Mutex<Log>> = OnceLock::new();

fn log() -> &'static Mutex<Log> {
    LOG.get_or_init(|| {
        Mutex::new(Log {
            recent: VecDeque::with_capacity(DEFAULT_RECENT),
            aggregate: HashMap::default(),
            names: Vec::new(),
        })
    })
}

/// The counters one statement accumulates while it runs.
#[derive(Default)]
pub struct Probe {
    rows: AtomicU64,
    rows_scanned: AtomicU64,
    materialised: AtomicU64,
    materialised_us: AtomicU64,
    /// The learned statement this is an execution of, when one is: see
    /// [`note_shape`].
    shape: OnceLock<Arc<ShapeStats>>,
}

/// What [`finish`] reads from a statement's text that is the same for every
/// execution of one learned statement: its `queryid`, its normalised text and
/// whether it is introspection.
///
/// A learned statement (a prepared `SELECT`, or a text one matched to a
/// template) differs between executions only in its values, and normalising
/// turns every value into a placeholder. So the scan, the normalising pass and
/// the hash `finish` makes over each statement's text give one answer per
/// learned statement, and were most of what recording a point query cost.
/// The answer is kept here, held by the learned statement, and the text is
/// not read again.
///
/// Not trusted blindly. About one execution in [`SHAPE_CHECK_EVERY`] still
/// works its answer out from the text, and a single disagreement turns this
/// off for good, so a statement whose values do change its shape (a value
/// that is sometimes negative, a string that sometimes carries a comment
/// marker) is recorded as the text says. A wrong answer here would group a
/// statement under the wrong entry of `SHOW QUERY STATS`. It can never change
/// a query's result.
#[derive(Default)]
pub struct ShapeStats {
    known: OnceLock<KnownShape>,
    disagreed: AtomicBool,
}

struct KnownShape {
    queryid: u64,
    normalized: Box<str>,
    introspection: bool,
}

/// Executions recorded from a learned statement's answer rather than from
/// their text. For tests: it is how one tells that what supplies the answer
/// (`note_shape`) is reached at all.
#[cfg(test)]
pub(crate) static SHAPES_SERVED: AtomicU64 = AtomicU64::new(0);

/// The log is process-wide, so the tests that read it back cannot run at the
/// same time as each other, nor as a test elsewhere that records statements
/// on purpose. Taken by every test that calls `reset` and by those.
#[cfg(test)]
pub(crate) static TEST_SERIAL: Mutex<()> = Mutex::new(());

/// The thread of the test holding [`exclusive`], whose statements alone
/// reach the log while it does.
#[cfg(test)]
static EXCLUSIVE_OWNER: Mutex<Option<std::thread::ThreadId>> = Mutex::new(None);

/// Held by a test that counts what the log holds exactly. Every other
/// thread's statements are dropped while it is held: a test elsewhere that
/// runs SQL through a measured path (any native request, any pgwire
/// statement) records into the same process-wide log, and filled the map
/// past the count the test was checking. Those tests do not read the log, so
/// losing their records costs them nothing; serialising them all on
/// [`TEST_SERIAL`] instead would cost the suite its parallelism.
#[cfg(test)]
pub(crate) struct Exclusive(#[allow(dead_code)] parking_lot::MutexGuard<'static, ()>);

#[cfg(test)]
pub(crate) fn exclusive() -> Exclusive {
    let serial = TEST_SERIAL.lock();
    *EXCLUSIVE_OWNER.lock() = Some(std::thread::current().id());
    Exclusive(serial)
}

#[cfg(test)]
impl Drop for Exclusive {
    fn drop(&mut self) {
        // Before the serial lock this holds is released, with the field.
        *EXCLUSIVE_OWNER.lock() = None;
    }
}

/// One execution in this many of a learned statement is checked against its
/// text: chosen by the statement's start time, so the check needs no counter
/// shared across connections.
const SHAPE_CHECK_EVERY: i64 = 64;

impl ShapeStats {
    /// The cached answer, unless there is none yet, it was found wrong once,
    /// or this execution is one of those checked against its text.
    fn known(&self, started_unix_us: i64) -> Option<&KnownShape> {
        if self.disagreed.load(Ordering::Relaxed) || started_unix_us.rem_euclid(SHAPE_CHECK_EVERY) == 0 {
            return None;
        }
        self.known.get()
    }

    /// Records what this execution's text gave: the answer, if there is none
    /// yet; otherwise a check of it.
    fn learn(&self, normalized: &str, queryid: u64, introspection: bool) {
        if self.disagreed.load(Ordering::Relaxed) {
            return;
        }
        match self.known.get() {
            None => {
                let _ = self.known.set(KnownShape {
                    queryid,
                    normalized: normalized.into(),
                    introspection,
                });
            }
            Some(k) => {
                if k.queryid != queryid || k.introspection != introspection || *k.normalized != *normalized {
                    self.disagreed.store(true, Ordering::Relaxed);
                }
            }
        }
    }
}

/// Tells the running statement that it is an execution of the learned
/// statement `shape` stands for, so [`finish`] can take its `queryid` and
/// normalised text from there rather than from the text. A no-op outside a
/// measured statement, and for every call after the first in one.
#[inline]
pub fn note_shape(shape: &Arc<ShapeStats>) {
    let _ = PROBE.try_with(|p| {
        let _ = p.shape.set(shape.clone());
    });
}

tokio::task_local! {
    /// The statement running in this task, if it is being measured.
    static PROBE: Arc<Probe>;
}

/// A statement being timed. Handed back to [`finish`], which is what writes the
/// record; dropping it instead records nothing, which is what a statement that
/// never reached its end should leave behind.
pub struct Recording {
    probe: Arc<Probe>,
    started: Instant,
    started_unix_us: i64,
}

impl Recording {
    pub fn probe(&self) -> Arc<Probe> {
        self.probe.clone()
    }
}

/// Starts timing a statement, or returns `None` when this surface is off.
pub fn begin() -> Option<Recording> {
    if !enabled() {
        return None;
    }
    Some(Recording {
        probe: Arc::new(Probe::default()),
        started: Instant::now(),
        started_unix_us: now_unix_us(),
    })
}

/// Records a statement that was ended before it ran, while its text was read
/// or described: `began` is when that started, `sqlstate` says why it ended.
pub fn never_ran(began: Instant, sql: &str, database: &str, username: &str, error: &str, sqlstate: &str) {
    let Some(mut recording) = begin() else { return };
    let spent = i64::try_from(began.elapsed().as_micros()).unwrap_or(0);
    recording.started = began;
    recording.started_unix_us = recording.started_unix_us.saturating_sub(spent);
    finish_coded(recording, sql, database, username, Some(error), Some(sqlstate));
}

/// Runs `fut` with `probe` as the statement's counters.
///
/// Not an `async fn`, so `fut` is stored once rather than once as an
/// argument and again where it is awaited: this wraps every statement, and
/// its future is copied whole each time it moves.
pub fn observe<F: Future>(probe: Arc<Probe>, fut: F) -> impl Future<Output = F::Output> {
    PROBE.scope(probe, fut)
}

/// Adds to what the running statement returned or affected.
///
/// A no-op outside a [`observe`] scope, which is every internal statement the
/// engine runs for itself — the temporary relations a catalogue view is built
/// from would otherwise appear in the log as user statements.
#[inline]
pub fn note_rows(n: u64) {
    let _ = PROBE.try_with(|p| p.rows.fetch_add(n, Ordering::Relaxed));
}

/// Adds to the candidate rows the running statement's scans have read.
#[inline]
pub fn note_rows_scanned(n: u64) {
    let _ = PROBE.try_with(|p| p.rows_scanned.fetch_add(n, Ordering::Relaxed));
}

/// Records one relation built for the running statement, and what it cost.
///
/// A CTE or a derived table is not a plan node here: it is built as a real
/// relation before the outer statement runs — a `CREATE TABLE`, a multi-row
/// `INSERT` and a `DROP TABLE` through the ordinary executor. That work is
/// invisible to `rows_scanned`, which counts only what a *scan* read, so a
/// statement can spend almost all of its time here and report having read
/// almost nothing. This is the counter that says so.
///
/// Called once per relation *that was built*, with the microseconds it took. A
/// materialisation that failed is not counted: it produced nothing to have been
/// slow for, and the statement carrying it is recorded as the failure it was —
/// so on a failed statement this figure is a floor rather than a total.
///
/// A no-op outside a measured statement, like the counters above it, so the
/// temporary relations the engine builds for its own catalogue views cost
/// nothing here.
#[inline]
pub fn note_materialised(micros: u64) {
    let _ = PROBE.try_with(|p| {
        p.materialised.fetch_add(1, Ordering::Relaxed);
        p.materialised_us.fetch_add(micros, Ordering::Relaxed);
    });
}

/// Records a finished statement.
pub fn finish(
    recording: Recording,
    sql: &str,
    database: &str,
    username: &str,
    error: Option<&str>,
) {
    finish_coded(recording, sql, database, username, error, error.and_then(sqlstate_in_message));
}

/// The SQLSTATE a native error message ends with (`… (SQLSTATE 0A000)`),
/// which is how the native protocol carries it.
pub fn sqlstate_in_message(message: &str) -> Option<&str> {
    let rest = message.trim_end().strip_suffix(')')?;
    let at = rest.rfind("(SQLSTATE ")?;
    let code = &rest[at + "(SQLSTATE ".len()..];
    (code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric())).then_some(code)
}

/// [`finish`] with the failure's SQLSTATE given by the caller, as pgwire
/// knows it apart from the message.
pub fn finish_coded(
    recording: Recording,
    sql: &str,
    database: &str,
    username: &str,
    error: Option<&str>,
    sqlstate: Option<&str>,
) {
    #[cfg(test)]
    if EXCLUSIVE_OWNER.lock().is_some_and(|owner| owner != std::thread::current().id()) {
        return;
    }
    // A console asking the server about itself is not what this log is for.
    // Dropped here rather than before the statement ran, because that is the
    // one place the text is known and the cost of having timed it is an
    // `Instant` and an `Arc`. See [`is_introspection`].
    //
    // One that *failed* is kept. "What did the server refuse, and why" is half
    // of what this surface is for, and a refused `SHOW COLUMNS FROM …` is the
    // thing somebody is looking for when a console has gone blank. Keeping
    // them costs nothing against the flooding this filter exists to stop: a
    // failing introspection statement is rare by construction, and a console
    // that produced them at the rate it polls would be a console reporting an
    // error on every refresh.
    let shape = recording.probe.shape.get();
    let known = shape.and_then(|s| s.known(recording.started_unix_us));
    let introspection = match known {
        Some(k) => k.introspection,
        None => is_introspection(sql),
    };
    if error.is_none() && introspection && !introspection_recorded() {
        return;
    }

    let duration_us = recording
        .started
        .elapsed()
        .as_micros()
        .min(u64::MAX as u128) as u64;
    let rows = recording.probe.rows.load(Ordering::Relaxed);
    let rows_scanned = recording.probe.rows_scanned.load(Ordering::Relaxed);
    let materialised = recording.probe.materialised.load(Ordering::Relaxed);
    let materialised_us = recording.probe.materialised_us.load(Ordering::Relaxed);

    // Redacted and cut in one bounded pass: a multi-megabyte bulk `INSERT`
    // costs a copy of its first `MAX_SQL_CHARS` characters, not of itself.
    // By the statement's own database's encrypted columns, never another's.
    let text = crate::core::redact::in_database(database, || crate::core::redact::statement_bounded(sql, MAX_SQL_CHARS));
    // A learned statement's answer stands only for its text as written: one
    // that redaction or the length cut changed is normalised as it is kept.
    let as_written = text.len() == sql.len() && text == sql;
    let (normalized, queryid) = match known {
        Some(k) if as_written => {
            #[cfg(test)]
            SHAPES_SERVED.fetch_add(1, Ordering::Relaxed);
            (None, k.queryid)
        }
        _ => {
            let normalized = normalize(&text);
            let queryid = hash_query(&normalized);
            if as_written && let Some(s) = shape {
                s.learn(&normalized, queryid, introspection);
            }
            (Some(normalized), queryid)
        }
    };

    // Exactly sized: `statement_bounded` and `normalize` both reserve for the
    // worst case, and the ring and the map keep these for a long time.
    let sql_text = text.into_boxed_str();
    let error_text = error.map(|e| bounded(e).into_boxed_str());
    // Only a new shape keeps its normalised text; for the rest it is dropped
    // after the lock, below. `None` when a learned statement's answer stood in
    // for it, which then supplies the text if the shape is new.
    let mut normalized = normalized;

    let capacity = capacity();
    // What leaves the ring and the map is freed after the lock is released:
    // every statement on the server takes this lock, and a record's strings
    // are not free to drop.
    let mut evicted_records: Vec<StoredRecord> = Vec::new();
    let mut evicted_shapes: Vec<Aggregate> = Vec::new();
    let mut log = log().lock();

    let record = StoredRecord {
        started_unix_us: recording.started_unix_us,
        duration_us,
        rows,
        rows_scanned,
        materialised,
        materialised_us,
        database: log.intern(database),
        username: log.intern(username),
        error: error_text,
        queryid,
        sql: sql_text,
    };

    let in_database = record.database.clone();
    let key = shape_key(queryid, &in_database);
    if capacity > 0 {
        log.recent.push_front(record);
        while log.recent.len() > capacity {
            evicted_records.extend(log.recent.pop_back());
        }
    } else {
        evicted_records.push(record);
    }

    log.make_room(key, &mut evicted_shapes);

    let entry = log.aggregate.entry(key).or_insert_with(|| Aggregate {
        queryid,
        database: in_database.to_string(),
        query: normalized
            .take()
            .map(|n| n.into_boxed_str().into_string())
            .or_else(|| known.map(|k| k.normalized.to_string()))
            .unwrap_or_default(),
        calls: 0,
        errors: 0,
        total_us: 0,
        min_us: u64::MAX,
        max_us: 0,
        sum_sq_us: 0.0,
        rows: 0,
        rows_scanned: 0,
        materialised: 0,
        materialised_us: 0,
        last_seen_unix_us: 0,
        last_sqlstate: String::new(),
        last_error: String::new(),
        last_error_of: String::new(),
    });
    entry.calls += 1;
    entry.errors += u64::from(error.is_some());
    if let Some(e) = error {
        entry.last_sqlstate.clear();
        entry.last_sqlstate.push_str(sqlstate.unwrap_or("XX000"));
        entry.last_error = bounded(e);
        entry.last_error_of = username.to_string();
    }
    entry.total_us += duration_us;
    entry.min_us = entry.min_us.min(duration_us);
    entry.max_us = entry.max_us.max(duration_us);
    let d = duration_us as f64;
    entry.sum_sq_us += d * d;
    entry.rows += rows;
    entry.rows_scanned += rows_scanned;
    entry.materialised += materialised;
    entry.materialised_us += materialised_us;
    entry.last_seen_unix_us = recording.started_unix_us;
    drop(log);
    drop(evicted_records);
    drop(evicted_shapes);
    drop(normalized);
}

// ---------------------------------------------------------------------------
// Statements answered on their caller's thread
// ---------------------------------------------------------------------------
//
// [`finish`] takes the log's lock, which every statement on the server
// takes, and keeps the statement's text: a copy, a pass over it for
// secrets, an exact-size allocation. For a statement that takes forty
// microseconds that is noise. For one answered in under two
// (`core::rql::express`) it was a tenth of the whole, and with eight threads
// at it the lock was where they met.
//
// Such a statement is recorded on its own thread instead: into that
// thread's [`Lane`], under a mutex no other thread takes while it runs. Its
// counts are added to the lane's entry for its shape; its record goes into
// the lane's own ring as the request's bytes, copied into a buffer the ring
// already owns, and is made into text only if someone reads it. Every reader
// of the log ([`recent`], [`aggregated`], [`counts`], [`reset`],
// [`set_capacity`]) first moves what the lanes hold into it ([`settle`]), so
// what a reader sees is what it would have seen had each statement taken
// the lock itself.

/// A learned statement's executions on one thread since the lanes were last
/// settled.
struct LaneShape {
    shape: Arc<ShapeStats>,
    database: Box<str>,
    username: Box<str>,
    /// Whether the statement's text, its values aside, is kept as written
    /// (`redact::keeps`). When it is not, its executions are recorded by
    /// [`finish`], which redacts.
    clean: bool,
    calls: u64,
    total_us: u64,
    min_us: u64,
    max_us: u64,
    sum_sq_us: f64,
    rows: u64,
    last_seen_unix_us: i64,
}

/// One execution, as a lane's ring keeps it.
struct LaneRecord {
    started_unix_us: i64,
    duration_us: u64,
    rows: u64,
    /// Its [`LaneShape`], by position.
    shape: u32,
    /// The request as it arrived (`rastcp::exec`).
    request: Vec<u8>,
}

#[derive(Default)]
struct LaneState {
    shapes: Vec<LaneShape>,
    /// Newest first.
    recent: VecDeque<LaneRecord>,
}

struct Lane(Mutex<LaneState>);

/// Every thread's lane, for [`settle`].
static LANES: Mutex<Vec<Arc<Lane>>> = Mutex::new(Vec::new());

thread_local! {
    static LANE: Arc<Lane> = {
        let lane = Arc::new(Lane(Mutex::new(LaneState::default())));
        LANES.lock().push(lane.clone());
        lane
    };
    /// A moment on the monotonic clock and the wall clock's reading then,
    /// so a statement's start is one clock read, not two.
    static WALL: std::cell::Cell<Option<(Instant, i64)>> = const { std::cell::Cell::new(None) };
}

/// Shapes a lane holds between two settles. Past it a new shape's
/// executions are recorded by [`finish`].
const LANE_SHAPES: usize = 128;
/// Records a lane's ring holds, whatever the log's capacity.
const LANE_RECENT: usize = 1_024;
/// How long a thread's reading of the wall clock stands in for the next.
const WALL_FOR: std::time::Duration = std::time::Duration::from_secs(20);

/// A statement answered on its caller's thread, being timed
/// ([`express_begin`]).
pub(crate) struct ExpressClock {
    started: Instant,
    started_unix_us: i64,
}

/// Starts timing a statement answered on its caller's thread, or `None`
/// when this surface is off.
#[inline]
pub(crate) fn express_begin() -> Option<ExpressClock> {
    if !enabled() {
        return None;
    }
    let started = Instant::now();
    let started_unix_us = WALL
        .try_with(|wall| match wall.get() {
            Some((at, unix)) if started.duration_since(at) < WALL_FOR => {
                unix.saturating_add(started.duration_since(at).as_micros().min(i64::MAX as u128) as i64)
            }
            _ => {
                let unix = now_unix_us();
                wall.set(Some((started, unix)));
                unix
            }
        })
        .unwrap_or_else(|_| now_unix_us());
    Some(ExpressClock { started, started_unix_us })
}

/// Records an execution of the learned statement `shape`, answered on this
/// thread with `rows` rows, in this thread's lane. `request` is the request
/// as it arrived, `sql` and `literals` its text and values (`rastcp::exec`).
///
/// `false`, nothing recorded, when it has to be recorded from its text
/// ([`express_finish`]): the shape's answer is not known yet or is due a
/// check, the statement is introspection, or keeping it as written is not
/// certain to be what redaction would keep.
pub(crate) fn express_record(
    clock: &ExpressClock,
    shape: &Arc<ShapeStats>,
    rows: u64,
    database: &str,
    username: &str,
    request: &[u8],
    sql: &str,
    literals: &[&str],
) -> bool {
    #[cfg(test)]
    if EXCLUSIVE_OWNER.lock().is_some_and(|owner| owner != std::thread::current().id()) {
        return true;
    }
    let Some(known) = shape.known(clock.started_unix_us) else {
        return false;
    };
    // Far from the cut, and no value that redaction would act on: a number
    // holds no keyword, a string is looked at.
    if known.introspection
        || request.len() > MAX_SQL_CHARS / 2
        || !keeps_strings(database, literals)
    {
        return false;
    }
    let duration_us = clock.started.elapsed().as_micros().min(u64::MAX as u128) as u64;
    let recorded = LANE
        .try_with(|lane| {
            let mut state = lane.0.lock();
            let at = match state
                .shapes
                .iter()
                .position(|s| Arc::ptr_eq(&s.shape, shape) && *s.database == *database && *s.username == *username)
            {
                Some(at) => at,
                None => {
                    if state.shapes.len() >= LANE_SHAPES {
                        return false;
                    }
                    // Not under the lane's lock: this looks the database up.
                    // Only this thread adds to its lane, so what may change
                    // meanwhile is that a reader empties it.
                    drop(state);
                    let clean = crate::core::redact::in_database(database, || crate::core::redact::keeps(sql));
                    state = lane.0.lock();
                    state.shapes.push(LaneShape {
                        shape: shape.clone(),
                        database: database.into(),
                        username: username.into(),
                        clean,
                        calls: 0,
                        total_us: 0,
                        min_us: u64::MAX,
                        max_us: 0,
                        sum_sq_us: 0.0,
                        rows: 0,
                        last_seen_unix_us: 0,
                    });
                    state.shapes.len() - 1
                }
            };
            let entry = &mut state.shapes[at];
            if !entry.clean {
                return false;
            }
            entry.calls += 1;
            entry.total_us += duration_us;
            entry.min_us = entry.min_us.min(duration_us);
            entry.max_us = entry.max_us.max(duration_us);
            let d = duration_us as f64;
            entry.sum_sq_us += d * d;
            entry.rows += rows;
            entry.last_seen_unix_us = clock.started_unix_us;

            let keep = capacity().min(LANE_RECENT);
            if keep > 0 {
                // The oldest record's buffer, when the ring is full.
                let mut buffer = if state.recent.len() >= keep {
                    state.recent.pop_back().map(|r| r.request).unwrap_or_default()
                } else {
                    Vec::new()
                };
                buffer.clear();
                buffer.extend_from_slice(request);
                state.recent.push_front(LaneRecord {
                    started_unix_us: clock.started_unix_us,
                    duration_us,
                    rows,
                    shape: at as u32,
                    request: buffer,
                });
            }
            true
        })
        .unwrap_or(false);
    #[cfg(test)]
    if recorded {
        SHAPES_SERVED.fetch_add(1, Ordering::Relaxed);
    }
    recorded
}

/// Whether redaction would keep every string among `literals` as it is, for
/// a statement of `database`.
fn keeps_strings(database: &str, literals: &[&str]) -> bool {
    let mut strings = literals.iter().filter(|l| l.starts_with('\'')).peekable();
    // Most point statements hold only numbers: they do not pay for the scope.
    strings.peek().is_none()
        || crate::core::redact::in_database(database, || strings.all(|l| crate::core::redact::keeps(l)))
}

/// Records, from its text, a statement [`express_record`] did not.
pub(crate) fn express_finish(
    clock: ExpressClock,
    shape: &Arc<ShapeStats>,
    rows: u64,
    sql: &str,
    database: &str,
    username: &str,
) {
    let recording =
        Recording { probe: Arc::new(Probe::default()), started: clock.started, started_unix_us: clock.started_unix_us };
    let _ = recording.probe.shape.set(shape.clone());
    recording.probe.rows.fetch_add(rows, Ordering::Relaxed);
    finish(recording, sql, database, username, None);
}

/// Held while a [`settle`] carries records from the lanes to the log, so that
/// when another returns, none is between the two: [`forget_database`] would
/// miss it there.
static SETTLING: Mutex<()> = Mutex::new(());

/// Moves what every thread's lane holds into the log. Called by every
/// reader of the log before it reads.
fn settle() {
    let _settling = SETTLING.lock();
    let lanes: Vec<Arc<Lane>> = LANES.lock().clone();
    let mut drained: Vec<LaneState> = Vec::new();
    for lane in &lanes {
        let mut state = lane.0.lock();
        if !state.shapes.is_empty() {
            drained.push(std::mem::take(&mut *state));
        }
    }
    // A lane whose thread is gone is held by the list and by `lanes` alone.
    LANES.lock().retain(|lane| Arc::strong_count(lane) > 2);
    drop(lanes);
    if drained.is_empty() {
        return;
    }

    let capacity = capacity();
    // The records' text, made before the lock: (lane, record, text).
    let mut texts: Vec<(usize, usize, Box<str>)> = Vec::new();
    if capacity > 0 {
        for (l, state) in drained.iter().enumerate() {
            for (r, record) in state.recent.iter().enumerate() {
                if let Some(Ok(exec)) = rastcp::exec::decode(&record.request) {
                    let database = &state.shapes[record.shape as usize].database;
                    let text = crate::core::redact::in_database(database, || {
                        crate::core::redact::statement_bounded(&exec.render(), MAX_SQL_CHARS)
                    });
                    texts.push((l, r, text.into_boxed_str()));
                }
            }
        }
    }

    let mut evicted_records: Vec<StoredRecord> = Vec::new();
    let mut evicted_shapes: Vec<Aggregate> = Vec::new();
    let mut log = log().lock();
    for state in &drained {
        for shape in state.shapes.iter().filter(|s| s.calls > 0) {
            // Recorded only once known (`express_record`).
            let Some(known) = shape.shape.known.get() else { continue };
            let key = shape_key(known.queryid, &shape.database);
            log.make_room(key, &mut evicted_shapes);
            let entry = log.aggregate.entry(key).or_insert_with(|| Aggregate {
                queryid: known.queryid,
                database: shape.database.to_string(),
                query: known.normalized.to_string(),
                calls: 0,
                errors: 0,
                total_us: 0,
                min_us: u64::MAX,
                max_us: 0,
                sum_sq_us: 0.0,
                rows: 0,
                rows_scanned: 0,
                materialised: 0,
                materialised_us: 0,
                last_seen_unix_us: 0,
                last_sqlstate: String::new(),
                last_error: String::new(),
                last_error_of: String::new(),
            });
            entry.calls += shape.calls;
            entry.total_us += shape.total_us;
            entry.min_us = entry.min_us.min(shape.min_us);
            entry.max_us = entry.max_us.max(shape.max_us);
            entry.sum_sq_us += shape.sum_sq_us;
            entry.rows += shape.rows;
            entry.last_seen_unix_us = entry.last_seen_unix_us.max(shape.last_seen_unix_us);
        }
    }
    if !texts.is_empty() {
        for (l, r, text) in texts {
            let record = &drained[l].recent[r];
            let shape = &drained[l].shapes[record.shape as usize];
            let Some(known) = shape.shape.known.get() else { continue };
            let stored = StoredRecord {
                started_unix_us: record.started_unix_us,
                duration_us: record.duration_us,
                rows: record.rows,
                rows_scanned: 0,
                materialised: 0,
                materialised_us: 0,
                database: log.intern(&shape.database),
                username: log.intern(&shape.username),
                error: None,
                queryid: known.queryid,
                sql: text,
            };
            log.recent.push_front(stored);
        }
        // The lanes' records among the log's, newest first by their start:
        // a stable sort, so statements that took the lock keep their order.
        log.recent.make_contiguous().sort_by(|a, b| b.started_unix_us.cmp(&a.started_unix_us));
        while log.recent.len() > capacity {
            evicted_records.extend(log.recent.pop_back());
        }
    }
    drop(log);
    drop(evicted_records);
    drop(evicted_shapes);
}

/// The most recent statements, newest first.
pub fn recent(limit: usize) -> Vec<Record> {
    settle();
    log()
        .lock()
        .recent
        .iter()
        .take(limit)
        .map(StoredRecord::to_record)
        .collect()
}

/// How much is being kept: statements in the ring, and distinct shapes.
///
/// Separate from [`recent`] and [`aggregated`] because the database statistics
/// want the two sizes and nothing else, and cloning several hundred records to
/// call `.len()` on them is a strange way to answer that.
pub fn counts() -> (usize, usize) {
    settle();
    let log = log().lock();
    (log.recent.len(), log.aggregate.len())
}

/// Every statement shape, slowest by total time first — which is the order the
/// question "what should I fix" is asked in.
/// The aggregate map's key: the shape within its database. Both parts are
/// already 64-bit hashes of text, so a collision is as unlikely as one
/// between two shapes.
fn shape_key(queryid: u64, database: &str) -> u64 {
    if database.is_empty() { queryid } else { queryid ^ hash_query(database).rotate_left(29) }
}

/// [`aggregated`], for one database only.
pub fn aggregated_in(database: &str) -> Vec<Aggregate> {
    aggregated().into_iter().filter(|a| a.database == database).collect()
}

pub fn aggregated() -> Vec<Aggregate> {
    settle();
    let mut out: Vec<Aggregate> = log().lock().aggregate.values().cloned().collect();
    out.sort_by(|a, b| {
        b.total_us
            .cmp(&a.total_us)
            .then_with(|| a.queryid.cmp(&b.queryid))
    });
    out
}

/// Empties both, and reports what was dropped.
pub fn reset() -> (usize, usize) {
    settle();
    let mut log = log().lock();
    let counts = (log.recent.len(), log.aggregate.len());
    log.recent.clear();
    log.aggregate.clear();
    log.names.clear();
    // A workload that filled the map to its cap should not keep that memory
    // after being asked to forget it.
    log.aggregate.shrink_to_fit();
    counts
}

/// Drops every statement and every shape recorded in the database called
/// `name`, those still in the threads' lanes included.
///
/// The log knows a database by its name, so without this whoever is given a
/// dropped name next reads the statements of the one that had it. Called when
/// a database is dropped, after its last session is gone, and before one that
/// is made or restored under the name takes a session. Not with an entry of
/// the catalogue's map held: cutting a statement's text looks there.
pub fn forget_database(name: &str) {
    settle();
    // Freed after the lock is released, as in [`finish_coded`].
    let mut records: Vec<StoredRecord> = Vec::new();
    let mut shapes: Vec<Aggregate> = Vec::new();
    let mut log = log().lock();
    let (gone, kept): (VecDeque<_>, VecDeque<_>) =
        std::mem::take(&mut log.recent).into_iter().partition(|r| *r.database == *name);
    log.recent = kept;
    records.extend(gone);
    let keys: Vec<u64> = log.aggregate.iter().filter(|(_, a)| a.database == name).map(|(k, _)| *k).collect();
    for key in keys {
        shapes.extend(log.aggregate.remove(&key));
    }
    drop(log);
    drop(records);
    drop(shapes);
}

// ---------------------------------------------------------------------------
// Over a clean stop
// ---------------------------------------------------------------------------
//
// The payload of `stats.warm`, little-endian: version u32, count u32, then
// per shape its text, its nine counters, the sum of squares, when it was last
// seen, and its latest failure's SQLSTATE, message and user; a text is its length
// u32 and its bytes. The texts are the ones held here, so redacted and cut
// already. The shape's id is not in it: it is the text's hash.

const WARM_VERSION: u32 = 2;
/// The most a payload is, written or read: far more than the few megabytes
/// a full map takes.
const WARM_MAX: usize = 64 << 20;
/// The longest text in one. A normalised statement is cut before its values
/// become placeholders, which can be the longer.
const WARM_TEXT_MAX: usize = 64 << 10;

/// What a shape takes in a payload.
fn warm_size(a: &Aggregate) -> usize {
    4 * 4 + 11 * 8 + a.query.len() + a.last_sqlstate.len() + a.last_error.len() + a.last_error_of.len()
}

fn encode_warm(shapes: &[&Aggregate], out: &mut dyn std::io::Write) -> std::io::Result<()> {
    fn text(out: &mut dyn std::io::Write, t: &str) -> std::io::Result<()> {
        out.write_all(&(t.len() as u32).to_le_bytes())?;
        out.write_all(t.as_bytes())
    }
    out.write_all(&WARM_VERSION.to_le_bytes())?;
    out.write_all(&(shapes.len() as u32).to_le_bytes())?;
    for a in shapes {
        text(out, &a.query)?;
        for n in [
            a.calls,
            a.errors,
            a.total_us,
            a.min_us,
            a.max_us,
            a.rows,
            a.rows_scanned,
            a.materialised,
            a.materialised_us,
        ] {
            out.write_all(&n.to_le_bytes())?;
        }
        out.write_all(&a.sum_sq_us.to_le_bytes())?;
        out.write_all(&a.last_seen_unix_us.to_le_bytes())?;
        text(out, &a.last_sqlstate)?;
        text(out, &a.last_error)?;
        text(out, &a.last_error_of)?;
    }
    Ok(())
}

/// The shapes of a payload, all of them `database`'s whatever it says; `None`
/// when it does not read whole.
fn decode_warm(mut bytes: &[u8], database: &str) -> Option<Vec<Aggregate>> {
    fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
        let (head, rest) = bytes.split_first_chunk::<N>()?;
        *bytes = rest;
        Some(*head)
    }
    fn text(bytes: &mut &[u8]) -> Option<String> {
        let len = u32::from_le_bytes(take(bytes)?) as usize;
        if len > WARM_TEXT_MAX || len > bytes.len() {
            return None;
        }
        let (head, rest) = bytes.split_at(len);
        *bytes = rest;
        String::from_utf8(head.to_vec()).ok()
    }
    let bytes = &mut bytes;
    if u32::from_le_bytes(take(bytes)?) != WARM_VERSION {
        return None;
    }
    let count = u32::from_le_bytes(take(bytes)?) as usize;
    if count > MAX_DISTINCT {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let query = text(bytes)?;
        let mut n = [0u64; 9];
        for n in &mut n {
            *n = u64::from_le_bytes(take(bytes)?);
        }
        let [calls, errors, total_us, min_us, max_us, rows, rows_scanned, materialised, materialised_us] = n;
        let sum_sq_us = f64::from_le_bytes(take(bytes)?);
        let last_seen_unix_us = i64::from_le_bytes(take(bytes)?);
        let last_sqlstate = text(bytes)?;
        let last_error = text(bytes)?;
        let last_error_of = text(bytes)?;
        out.push(Aggregate {
            queryid: hash_query(&query),
            database: database.to_string(),
            query,
            calls,
            errors,
            total_us,
            min_us,
            max_us,
            sum_sq_us,
            rows,
            rows_scanned,
            materialised,
            materialised_us,
            last_seen_unix_us,
            last_sqlstate,
            last_error,
            last_error_of,
        });
    }
    bytes.is_empty().then_some(out)
}

/// Writes one database's totals for the next start: `shapes`, the costliest
/// first, as far as they fit.
pub(crate) fn write_warm(dir: &std::path::Path, mark: u64, until: Instant, shapes: &[Aggregate]) {
    use crate::core::warm_file::{Kind, write};
    let mut size = 8;
    let fits: Vec<&Aggregate> = shapes
        .iter()
        .take(MAX_DISTINCT)
        .filter(|a| [&a.query, &a.last_sqlstate, &a.last_error, &a.last_error_of].iter().all(|t| t.len() <= WARM_TEXT_MAX))
        .take_while(|a| {
            size += warm_size(a);
            size <= WARM_MAX
        })
        .collect();
    if let Err(e) = write(dir, Kind::Statements, mark, size as u64, until, |out| encode_warm(&fits, out)) {
        log::warn!("the statement statistics are not kept over this restart: {}: {e}", dir.display());
    }
}

/// Takes up the totals the last clean stop left for the database `name` in
/// `dir`, if this is the open they were for (`core::warm_file`).
pub(crate) fn read_warm(dir: &std::path::Path, name: &str, opened_at: u64) {
    use crate::core::warm_file::{Kind, discard, find};
    if !warm_restart() {
        return discard(dir, Kind::Statements);
    }
    let Some(found) = find(dir, Kind::Statements, opened_at) else { return };
    if found.payload_len() > WARM_MAX as u64 {
        return discard(dir, Kind::Statements);
    }
    let mut bytes = Vec::with_capacity(found.payload_len() as usize);
    let Some(mut payload) = found.take() else { return };
    let whole = std::io::Read::read_to_end(&mut payload, &mut bytes).is_ok();
    match decode_warm(&bytes, name).filter(|_| whole) {
        Some(shapes) => {
            let shapes = take_up(name, shapes);
            log::info!("database {name}: the statistics of {shapes} statement shapes kept over the restart");
        }
        None => log::info!("database {name}: the statement statistics the last stop left do not read; they start empty"),
    }
}

/// Puts `shapes` of `database` into the log, unless it holds some of that
/// database already: an engine stopped and started again within its process
/// kept them, and these are the same. Returns how many it took.
fn take_up(database: &str, shapes: Vec<Aggregate>) -> usize {
    settle();
    let mut evicted: Vec<Aggregate> = Vec::new();
    let mut log = log().lock();
    if log.aggregate.values().any(|a| a.database == database) {
        return 0;
    }
    let taken = shapes.len();
    for a in shapes {
        let key = shape_key(a.queryid, &a.database);
        log.make_room(key, &mut evicted);
        log.aggregate.insert(key, a);
    }
    drop(log);
    taken
}

fn now_unix_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros().min(i64::MAX as u128) as i64)
        // A clock behind the epoch is a misconfigured machine, not a state to
        // propagate into every timestamp downstream.
        .unwrap_or(0)
}

/// Cuts a statement at the first `PASSWORD`, whatever the statement is.
///
/// Deliberately cruder than parsing: the two grammars that carry a secret today
/// are role management and the PostgreSQL import, and a third one added later
/// would be redacted by this without anyone having to remember to come back
/// here. What is left is enough to see *that* a role was created.
#[cfg(test)]
fn redact(sql: &str) -> String {
    crate::core::redact::statement(sql)
}

#[inline]
fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// The first `MAX_SQL_CHARS` characters of `text`, `…` marking a cut, copied
/// without copying the rest.
fn bounded(text: &str) -> String {
    match text.char_indices().nth(MAX_SQL_CHARS) {
        None => text.to_string(),
        Some((cut, _)) => {
            let mut kept = String::with_capacity(cut + '…'.len_utf8());
            kept.push_str(&text[..cut]);
            kept.push('…');
            kept
        }
    }
}

/// Replaces the parts of a statement that are data with `$n`, so every
/// execution of one shape folds into one aggregate.
///
/// String literals and numbers become placeholders; quoted identifiers, bare
/// identifiers and keywords are kept as written; runs of whitespace collapse to
/// one space and comments to nothing. This is what makes `WHERE id = 1` and
/// `WHERE id = 2` one entry rather than two, and it is the same normalisation
/// `pg_stat_statements` describes — minus its ability to see through the
/// parser, so `select 1` and `SELECT 1` remain two shapes here where
/// PostgreSQL would also keep them apart, and `IN (1,2)` and `IN (1,2,3)` stay
/// apart where recent PostgreSQL folds them together.
pub fn normalize(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let mut placeholder = 0usize;
    // Leading whitespace is dropped by starting as though space had just been
    // written.
    let mut pending_space = false;

    // Only ASCII bytes are ever tested, and no ASCII byte occurs inside a
    // multi-byte UTF-8 sequence, so every index taken here is a char boundary.
    while i < bytes.len() {
        let b = bytes[i];

        if b.is_ascii_whitespace() {
            pending_space = !out.is_empty();
            i += 1;
            continue;
        }

        // `-- …` to end of line, and `/* … */`. The wire protocol strips these
        // before a statement is executed, but the native protocol does not, and
        // a comment must not be what tells two identical statements apart.
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            pending_space = !out.is_empty();
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i < bytes.len() && !(bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/')) {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            pending_space = !out.is_empty();
            continue;
        }

        if pending_space {
            out.push(' ');
            pending_space = false;
        }

        match b {
            // A string literal, `''` escapes included. What it holds is data.
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                placeholder += 1;
                out.push('$');
                out.push_str(&placeholder.to_string());
            }
            // A quoted identifier is a name. Kept, quotes and all.
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            // An identifier or keyword, digits inside it included: `col1` is a
            // name, not a name and a literal.
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && (is_ident_byte(bytes[i]) || bytes[i] == b'$') {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            // A dollar-quoted literal, `$$…$$` or `$tag$…$tag$`. Data like any
            // other string: kept verbatim, every distinct function body or
            // `DO` block became its own shape and churned the map.
            b'$' if dollar_tag_len(&bytes[i..]).is_some() => {
                let tag_len = dollar_tag_len(&bytes[i..]).expect("checked");
                let tag = &bytes[i..i + tag_len];
                let body = i + tag_len;
                // An unterminated one runs to the end, as PostgreSQL's lexer
                // reads it; the rest of the text is inside the literal.
                i = bytes[body..]
                    .windows(tag_len)
                    .position(|w| w == tag)
                    .map_or(bytes.len(), |at| body + at + tag_len);
                placeholder += 1;
                out.push('$');
                out.push_str(&placeholder.to_string());
            }
            // A parameter the client already wrote as one. Left as it is: the
            // statement's own numbering is more use than a renumbering of it.
            b'$' if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            // A number, in any of the spellings a literal takes.
            _ if b.is_ascii_digit() => {
                while i < bytes.len()
                    && (bytes[i].is_ascii_digit()
                        || bytes[i] == b'.'
                        || bytes[i] == b'e'
                        || bytes[i] == b'E'
                        || (i > 0
                            && (bytes[i] == b'+' || bytes[i] == b'-')
                            && matches!(bytes.get(i - 1), Some(b'e') | Some(b'E'))))
                {
                    i += 1;
                }
                placeholder += 1;
                out.push('$');
                out.push_str(&placeholder.to_string());
            }
            // Punctuation, an operator, or the first byte of a multi-byte
            // character: copied whole.
            _ => {
                let width = utf8_width(b);
                let end = (i + width).min(bytes.len());
                out.push_str(&sql[i..end]);
                i = end;
            }
        }
    }

    out
}

/// The length of the opening delimiter of a dollar-quoted literal at the
/// start of `at` — `$$` or `$tag$`, where a tag is an identifier that does not
/// start with a digit — or `None` if `at` does not open one.
fn dollar_tag_len(at: &[u8]) -> Option<usize> {
    if at.first() != Some(&b'$') {
        return None;
    }
    let mut j = 1;
    if at.get(1).is_some_and(u8::is_ascii_digit) {
        return None;
    }
    while j < at.len() && (is_ident_byte(at[j]) || at[j] >= 0x80) {
        j += 1;
    }
    (at.get(j) == Some(&b'$')).then_some(j + 1)
}

#[inline]
fn utf8_width(first: u8) -> usize {
    match first {
        0x00..=0x7F => 1,
        0xC0..=0xDF => 2,
        0xE0..=0xEF => 3,
        _ => 4,
    }
}

/// FNV-1a over the normalised text.
///
/// Hand-rolled rather than `ahash`, which is randomly seeded: a `queryid` has
/// to name the same statement across restarts and across the nodes of a
/// cluster, or a dashboard keyed on it starts a new series every time the
/// server comes back.
pub fn hash_query(normalized: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in normalized.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    hash
}

/// Whether a statement describes the server rather than using it.
///
/// These are not recorded when they succeed — not in `SHOW QUERIES`, not in
/// `SHOW QUERY STATS`, not in `pg_stat_statements`. One that *failed* is kept,
/// because what the server refused is half of what that surface answers. A
/// console refreshes its table list, its column lists and its statistics every
/// few seconds, and every one of those refreshes is a statement. Recorded, they are the overwhelming majority of what this
/// surface holds: the last-statements ring fills with `SHOW COLUMNS FROM …`
/// before a single query the user typed reaches the bottom of it, and the
/// costliest-shape list ranks the console's own polling above the application's
/// slowest query. The log answers "what has this server been doing for the
/// application", and a client asking the server about itself is not that.
///
/// Four families count:
///
/// * **Introspection and settings statements** — `SHOW …`, `SET …`, `RESET …`,
///   `DISCARD …`. Everything the `SHOW`/`SET CONFIG` surface owns, plus the
///   session variables a driver sets on connect.
/// * **Catalogue queries** — anything naming `pg_catalog.…`,
///   `information_schema.…`, or a bare `pg_…` relation. PostgreSQL reserves
///   the `pg_` prefix for system use, so a bare `pg_` identifier is a
///   catalogue reference and not somebody's table.
/// * **Internal relations** — the `__…` tables: a JSON column's shadow table,
///   the temporary relation a CTE or a catalogue view materialises into.
/// * **The stores asked about themselves** — `KV DBSIZE`, `KV SCAN`,
///   `BROKER SHOW …`, `VAULT v LIST` ([`asks_a_store`]).
///
/// Names inside string literals do not count. `SELECT … WHERE relname =
/// 'pg_class'` is a query *about* the catalogue name, not one against it, and
/// on a table the application owns.
pub fn is_introspection(sql: &str) -> bool {
    let statement = strip_leading_noise(sql);

    let head_len = statement
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(statement.len());
    let head = &statement[..head_len];
    if ["show", "set", "reset", "discard", "describe", "desc"]
        .iter()
        .any(|k| head.eq_ignore_ascii_case(k))
    {
        return true;
    }
    if ["kv", "broker", "vault"].iter().any(|k| head.eq_ignore_ascii_case(k)) {
        return asks_a_store(head, &statement[head_len..]);
    }

    names_internal_relation(statement)
}

/// Whether a `KV`, `BROKER` or `VAULT` statement asks the store about itself:
/// `KV DBSIZE`, `BROKER SHOW TOPICS`, `VAULT v LIST`. A command that reads or
/// writes one key, topic or secret is the application's. `KV SCAN` is how a
/// console lists keys, a page a statement, so it counts with the first.
fn asks_a_store(store: &str, rest: &str) -> bool {
    let mut words = rest.split(|c: char| c.is_whitespace() || c == ';').filter(|w| !w.is_empty());
    let mut verb = words.next().unwrap_or("");
    let asking: &[&str] = if store.eq_ignore_ascii_case("broker") {
        &["show"]
    } else if store.eq_ignore_ascii_case("vault") {
        // The vault's name is first.
        verb = words.next().unwrap_or("");
        &["list", "audit"]
    } else {
        if verb.eq_ignore_ascii_case("binary") {
            verb = words.next().unwrap_or("");
        }
        &[
            "dbsize", "scan", "info", "config", "client", "command", "slowlog", "lastsave", "pubsub", "time", "ping",
        ]
    };
    asking.iter().any(|a| verb.eq_ignore_ascii_case(a))
}

/// The statement itself, with leading whitespace and leading comments removed.
///
/// The native protocol does not strip comments, and a leading `-- refresh`
/// would otherwise hide the `SHOW` behind it.
fn strip_leading_noise(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(after) = rest.strip_prefix("--") {
            rest = match after.find('\n') {
                Some(end) => after[end + 1..].trim_start(),
                None => return "",
            };
            continue;
        }
        if let Some(after) = rest.strip_prefix("/*") {
            rest = match after.find("*/") {
                Some(end) => after[end + 2..].trim_start(),
                None => return "",
            };
            continue;
        }
        return rest;
    }
}

/// Whether the statement names a catalogue relation or an internal one, outside
/// of any string literal.
fn names_internal_relation(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];

        // A single-quoted literal is data, skipped whole — doubled quotes
        // included, so `'it''s pg_class'` cannot end early and leave the rest
        // of it being read as identifiers.
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        // A double-quoted *identifier*, which is a name and not data:
        // `SELECT * FROM "__json_users"` names the shadow table as surely as
        // the unquoted spelling does.
        if b == b'"' {
            let start = i + 1;
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            let word = &sql[start..i];
            // Past the closing quote, or past the end when there is none.
            i += 1;
            if is_internal_name(word) {
                return true;
            }
            continue;
        }

        if !(b.is_ascii_alphabetic() || b == b'_') {
            i += 1;
            continue;
        }

        // One identifier, qualifier included: `pg_catalog.pg_class` is one
        // name, and splitting it would leave `pg_catalog` to be matched on its
        // own.
        let start = i;
        while i < bytes.len() {
            let c = bytes[i];
            if c.is_ascii_alphanumeric() || c == b'_' || c == b'.' {
                i += 1;
            } else {
                break;
            }
        }
        if is_internal_name(&sql[start..i]) {
            return true;
        }
    }

    false
}

/// Whether one name belongs to the catalogue or to the engine's own plumbing.
fn is_internal_name(word: &str) -> bool {
    if word.starts_with("__") {
        return true;
    }
    // Compared in place: this runs on every identifier of every recorded
    // statement, and a lowercased copy per word was an allocation each.
    let starts = |prefix: &str| word.get(..prefix.len()).is_some_and(|w| w.eq_ignore_ascii_case(prefix));
    starts("pg_") || starts("information_schema.")
}

#[cfg(test)]
mod tests {
    use super::*;


    // --- what the log refuses to hold

    /// The console's own polling. Every one of these arrives a few times a
    /// second while a console is open, and recorded they are the only thing
    /// the log ends up holding.
    #[test]
    fn a_console_asking_about_the_server_is_not_recorded() {
        for sql in [
            "SHOW DATABASE STATS",
            "show stats",
            "SHOW COLUMNS FROM \"utrn_ffe8aa15c0b04023ae305f9d4922e243\"",
            "SHOW TABLES",
            "SHOW CONFIG",
            "SET CONFIG filter.enabled = on",
            "SET client_encoding TO 'UTF8'",
            "RESET QUERY STATS",
            "DISCARD ALL",
            "SELECT * FROM pg_catalog.pg_class",
            "select relname from pg_class",
            "SELECT * FROM information_schema.columns WHERE table_name = 'users'",
            "SELECT * FROM pg_stat_statements ORDER BY total_exec_time DESC",
            "SELECT * FROM __json_users",
            "SELECT * FROM \"__json_users\"",
            "  -- refresh\n  SHOW TABLES",
            "/* console */ SHOW DATABASE STATS",
            "KV DBSIZE",
            "kv scan 0 MATCH '*' COUNT 100",
            "KV BINARY SCAN 0",
            "KV INFO;",
            "BROKER SHOW TOPICS",
            "broker\n show partitions orders",
            "VAULT app LIST",
            "DESCRIBE users",
        ] {
            assert!(is_introspection(sql), "still recorded: {sql}");
        }
    }

    /// The application's statements, which are the whole point of the log. A
    /// filter that swallowed one of these would be worse than no filter.
    ///
    /// This is not a test of what [`is_introspection`] does today; it is the
    /// guard on what it can *become*. Every plausible future edit to that
    /// function widens it — one more prefix, one more keyword — and a rule
    /// widened one step too far drops the application's own statements while
    /// leaving the log looking perfectly healthy. There is no symptom to
    /// notice: `SHOW QUERIES` still returns rows, and they are simply the
    /// wrong ones. Widen the filter and this list has to widen with it, never
    /// shrink to accommodate it.
    #[test]
    fn an_application_statement_is_still_recorded() {
        for sql in [
            "SELECT * FROM users WHERE id = 1",
            "INSERT INTO vynchat_message (body) VALUES ('hi')",
            "UPDATE users SET name = 'bob' WHERE id = 1",
            "DELETE FROM users WHERE id = 1",
            "SELECT COUNT(*) FROM \"users\"",
            "BEGIN",
            "COMMIT",
            "CREATE TABLE t (id INT)",
            // Names the catalogue only inside a literal: a query about the
            // name, run against a table the application owns.
            "SELECT * FROM audit WHERE relation = 'pg_class'",
            "SELECT * FROM audit WHERE note = 'it''s __json_users'",
            // `SET` only counts as the statement, not as a clause.
            "UPDATE t SET show = 1 WHERE id = 2",
            // A key, a message or a secret of the application's.
            "KV GET scan",
            "KV SET dbsize 1",
            "KV HSCAN h 0",
            "BROKER PUBLISH show 'x'",
            "BROKER READ orders FROM 0",
            "VAULT list GET SECRET 'a'",
            "SELECT * FROM kv WHERE scan = 1",
        ] {
            assert!(!is_introspection(sql), "wrongly dropped: {sql}");
        }
    }

    // --- what materialisation costs

    /// The counter has to see each relation exactly once, and a plain statement
    /// has to leave it at zero.
    ///
    /// The double-counting trap this guards: a CTE body may itself contain a
    /// derived table, which is materialised through `materialize_query` and
    /// counts itself. Timing the whole `WITH` iteration instead of just the
    /// relation it builds would count that nested one twice — and the symptom
    /// would be a `materialised_ms` slightly larger than the statement's own
    /// duration, which reads as a rounding artefact rather than as a bug.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_built_relation_is_counted_exactly_once() {
        use crate::core::database::Database;
        use crate::core::mvcc::transaction::FROZEN_TX;

        let _ = crate::MAX_PERMITS_THREADS.get_or_init(|| 8);
        let _ = crate::BATCH_SIZE.get_or_init(|| 1024 * 8);

        // `rclite::Arc`, not the `std::sync::Arc` this module uses for its own
        // probe: the engine's handles are the small one, and the two are
        // distinct types with the same name.
        let dir = tempfile::tempdir().expect("tempdir");
        let database: rclite::Arc<Database> =
            rclite::Arc::new(Database::new(dir.path().to_str().expect("a UTF-8 path")).await);

        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(
            "CREATE TABLE t (id INT, amount INT)",
        )
        .expect("recognised");
        crate::core::rql::executor::execute(purpose, database.clone()).await;

        // One CTE: one relation.
        let probe = Arc::new(Probe::default());
        let db = database.clone();
        observe(probe.clone(), async move {
            crate::core::rql::cte::materialize(
                "WITH s AS (SELECT id FROM t) SELECT id FROM s",
                &db,
                FROZEN_TX,
            )
            .await
            .expect("the CTE materialises");
        })
        .await;
        assert_eq!(
            probe.materialised.load(Ordering::Relaxed),
            1,
            "one CTE, one relation"
        );

        // Two derived tables: two relations, counted where they are built and
        // not once more at the entry point that walks them.
        let probe = Arc::new(Probe::default());
        let db = database.clone();
        observe(probe.clone(), async move {
            crate::core::rql::cte::materialize_derived(
                "SELECT a.id FROM (SELECT id FROM t) a JOIN (SELECT id FROM t) b ON a.id = b.id",
                &db,
                FROZEN_TX,
            )
            .await
            .expect("the derived tables materialise");
        })
        .await;
        assert_eq!(
            probe.materialised.load(Ordering::Relaxed),
            2,
            "two derived tables"
        );

        // A statement that builds nothing leaves the counter alone, so a zero
        // here means "built nothing" rather than "not measured".
        let probe = Arc::new(Probe::default());
        let db = database.clone();
        observe(probe.clone(), async move {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose("SELECT id FROM t")
                .expect("recognised");
            crate::core::rql::executor::execute(purpose, db).await;
        })
        .await;
        assert_eq!(probe.materialised.load(Ordering::Relaxed), 0);
        assert_eq!(probe.materialised_us.load(Ordering::Relaxed), 0);
    }

    /// The counters have to survive into both halves of the log, or the columns
    /// read zero however well they were counted.
    #[test]
    fn what_was_materialised_reaches_the_record_and_the_aggregate() {
        let _guard = super::exclusive();
        reset();
        set_enabled(true);

        let recording = begin().expect("recording is on");
        recording.probe.materialised.fetch_add(2, Ordering::Relaxed);
        recording
            .probe
            .materialised_us
            .fetch_add(4_000, Ordering::Relaxed);
        finish(
            recording,
            "WITH s AS (SELECT 1) SELECT * FROM s",
            "db",
            "milen",
            None,
        );

        let recent = recent(10);
        assert_eq!(recent[0].materialised, 2);
        assert_eq!(recent[0].materialised_us, 4_000);

        let aggregate = aggregated();
        assert_eq!(aggregate[0].materialised, 2);
        assert_eq!(aggregate[0].materialised_us, 4_000);
        reset();
    }

    /// A refused `SHOW` is the one somebody is looking for when a console has
    /// gone blank, and it cannot flood the log: an introspection statement that
    /// failed is rare by construction.
    #[test]
    fn an_introspection_statement_that_failed_is_kept() {
        let _guard = super::exclusive();
        reset();
        set_enabled(true);

        let recording = begin().expect("recording is on");
        finish(
            recording,
            "SHOW TABLE STATS gone",
            "db",
            "milen",
            Some("relation does not exist"),
        );

        let recent = recent(10);
        assert_eq!(
            recent.len(),
            1,
            "the refusal was dropped with the successes"
        );
        assert_eq!(recent[0].sql, "SHOW TABLE STATS gone");
        assert!(
            recent[0].error.is_some(),
            "the reason is what makes it worth keeping"
        );
        reset();
    }

    /// `query_stats.introspection = on` keeps successful catalogue reads,
    /// which are dropped by default.
    #[test]
    fn catalogue_reads_are_kept_when_asked_for() {
        let _guard = super::exclusive();
        reset();
        set_enabled(true);
        let sql = "SELECT c.relname FROM pg_catalog.pg_class c WHERE c.relname = 'org_domain'";
        assert!(is_introspection(sql));

        finish(begin().expect("recording is on"), sql, "db", "milen", None);
        assert!(recent(10).is_empty(), "dropped by default");

        set_introspection_recorded(true);
        finish(begin().expect("recording is on"), sql, "db", "milen", None);
        set_introspection_recorded(false);
        let recent = recent(10);
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].sql, sql);
        reset();
    }

    /// A dropped statement leaves nothing behind — not a record, not a shape,
    /// not a call on an existing shape.
    #[test]
    fn a_dropped_statement_reaches_neither_half_of_the_log() {
        let _guard = super::exclusive();
        reset();
        set_enabled(true);

        let recording = begin().expect("recording is on");
        finish(recording, "SHOW DATABASE STATS", "db", "milen", None);
        let recording = begin().expect("recording is on");
        finish(recording, "SELECT * FROM users", "db", "milen", None);

        let (recorded, shapes) = counts();
        assert_eq!(recorded, 1, "the SHOW was logged");
        assert_eq!(shapes, 1, "the SHOW made a shape");
        assert_eq!(recent(10).len(), 1);
        assert!(
            aggregated().iter().all(|a| !a.query.contains("SHOW")),
            "a SHOW reached the aggregate"
        );
        reset();
    }

    #[test]
    fn literals_become_placeholders() {
        assert_eq!(
            normalize("SELECT * FROM t WHERE id = 42 AND name = 'bob'"),
            "SELECT * FROM t WHERE id = $1 AND name = $2"
        );
        // Two executions of one shape hash the same; a different shape does not.
        let a = hash_query(&normalize("SELECT * FROM t WHERE id = 1"));
        let b = hash_query(&normalize("SELECT * FROM t WHERE id = 2"));
        let c = hash_query(&normalize("SELECT * FROM t WHERE id > 1"));
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn names_are_not_literals() {
        // A digit inside an identifier is part of the name.
        assert_eq!(
            normalize("SELECT col1, \"weird name\" FROM t2"),
            "SELECT col1, \"weird name\" FROM t2"
        );
        // An escaped quote does not end the literal early.
        assert_eq!(normalize("SELECT 'o''brien'"), "SELECT $1");
    }

    /// `$$…$$` is a string literal. Kept verbatim, every distinct body was its
    /// own shape and a workload of `DO` blocks churned the aggregate map.
    #[test]
    fn dollar_quoted_literals_become_placeholders() {
        assert_eq!(
            normalize("SELECT $$it's here$$, $fn$ body $$ inner $fn$ FROM t"),
            "SELECT $1, $2 FROM t"
        );
        let a = hash_query(&normalize("DO $$BEGIN PERFORM 1; END$$"));
        let b = hash_query(&normalize("DO $$BEGIN PERFORM 2; RAISE 'x'; END$$"));
        assert_eq!(a, b, "two DO bodies are one shape");
        // Parameters and identifiers containing `$` are not literals.
        assert_eq!(normalize("SELECT a$b FROM t WHERE x = $1"), "SELECT a$b FROM t WHERE x = $1");
        // An unterminated body is all literal, not a stream of tokens.
        assert_eq!(normalize("SELECT $q$ never 'closed"), "SELECT $1");
        // A multibyte body survives slicing.
        assert_eq!(normalize("SELECT $$ünï$$ AS v"), "SELECT $1 AS v");
    }

    #[test]
    fn whitespace_and_comments_do_not_make_a_new_shape() {
        let a = normalize("SELECT   a\n  FROM t -- why\n");
        let b = normalize("SELECT a FROM t");
        assert_eq!(a, b);
        assert_eq!(normalize("SELECT /* hi */ a FROM t"), "SELECT a FROM t");
    }

    #[test]
    fn multibyte_text_survives() {
        // The literal is replaced and the identifier is not mangled.
        assert_eq!(
            normalize("SELECT ключ FROM t WHERE v = 'ünïcode'"),
            "SELECT ключ FROM t WHERE v = $1"
        );
    }

    /// The other grammar that puts a credential in statement text. A store's
    /// S3 keys are written to a second file at mode 0600 precisely so they stay
    /// out of the ordinary configuration; recording the statement that set them
    /// would put them straight back into a surface any session can read.
    #[test]
    fn store_credentials_never_reach_the_log() {
        let statement = "STORAGE ADD STORE vault S3 WITH (ENDPOINT = 'http://127.0.0.1:9000', \
                         BUCKET = 'b', ACCESS_KEY_ID = 'AKIAEXAMPLE', \
                         SECRET_ACCESS_KEY = 'sh-hunter2', SESSION_TOKEN = 'tok-abc')";
        let kept = redact(statement);
        for secret in ["AKIAEXAMPLE", "sh-hunter2", "tok-abc"] {
            assert!(
                !kept.contains(secret),
                "{secret} survived redaction: {kept}"
            );
        }
        // What is left still identifies the statement, which is the whole
        // reason to truncate rather than to drop the record.
        assert!(kept.starts_with("STORAGE ADD STORE vault S3"), "{kept}");
    }

    /// Every spelling the store grammar accepts, each on its own.
    #[test]
    fn each_credential_spelling_is_caught() {
        for option in [
            "ACCESS_KEY_ID",
            "ACCESS_KEY",
            "SECRET_ACCESS_KEY",
            "SECRET_KEY",
            "SECRET",
            "SESSION_TOKEN",
            "TOKEN",
        ] {
            let statement = format!("STORAGE ADD STORE s S3 WITH ({} = 'leaked')", option);
            assert!(
                !redact(&statement).contains("leaked"),
                "{option} did not redact: {}",
                redact(&statement)
            );
        }
    }

    #[test]
    fn passwords_never_reach_the_log() {
        assert_eq!(
            redact("CREATE USER alice PASSWORD 's3cret'"),
            "CREATE USER alice PASSWORD <redacted>"
        );
        assert_eq!(
            redact("IMPORT FROM POSTGRES HOST 'h' USER 'u' PASSWORD 'p' INTO t"),
            "IMPORT FROM POSTGRES HOST 'h' USER 'u' PASSWORD <redacted>"
        );
        // A column that merely contains the word is not a secret.
        assert_eq!(
            redact("SELECT password_hash FROM users"),
            "SELECT password_hash FROM users"
        );
    }

    #[tokio::test]
    async fn a_statement_records_what_it_did() {
        let _serial = super::exclusive();
        reset();
        set_capacity(8);
        let recording = begin().expect("enabled by default");
        let probe = recording.probe();
        observe(probe, async {
            note_rows_scanned(1_000);
            note_rows(3);
        })
        .await;
        finish(
            recording,
            "SELECT * FROM t WHERE id = 7",
            "db",
            "alice",
            None,
        );

        let recent = recent(10);
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].rows, 3);
        assert_eq!(recent[0].rows_scanned, 1_000);
        assert_eq!(recent[0].username, "alice");
        assert!(recent[0].error.is_none());

        let agg = aggregated();
        assert_eq!(agg.len(), 1);
        assert_eq!(agg[0].calls, 1);
        assert_eq!(agg[0].query, "SELECT * FROM t WHERE id = $1");
        assert_eq!(agg[0].queryid, recent[0].queryid);
        reset();
    }

    #[tokio::test]
    async fn counters_outside_a_scope_go_nowhere() {
        // Every statement the engine runs for itself — the temporary tables a
        // catalogue view is built from, above all — runs outside a scope, and
        // must not be charged to whatever statement is running.
        note_rows(5);
        note_rows_scanned(5);
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// query_stats_finish_bench --nocapture`. `finish` for statements of new
    /// shapes once the map is full (each one evicts), and for a 1 MB one.
    #[test]
    #[ignore]
    fn query_stats_finish_bench() {
        let _serial = super::exclusive();
        reset();
        let texts: Vec<String> = (0..MAX_DISTINCT * 5)
            .map(|i| format!("SELECT c{i} FROM some_table WHERE x = 1"))
            .collect();
        for t in &texts[..MAX_DISTINCT] {
            finish(begin().unwrap(), t, "db", "u", None);
        }
        for round in 0..3 {
            let start = std::time::Instant::now();
            let base = MAX_DISTINCT * (1 + round);
            for t in &texts[base..base + MAX_DISTINCT] {
                finish(begin().unwrap(), t, "db", "u", None);
            }
            println!(
                "round {round}: new shape into a full map {:.2} us/statement",
                start.elapsed().as_secs_f64() * 1e6 / MAX_DISTINCT as f64
            );
        }
        let mut big = String::from("INSERT INTO t VALUES ");
        while big.len() < 1 << 20 {
            big.push_str("(1, 'some text'),");
        }
        big.push_str("(2, 'x')");
        let start = std::time::Instant::now();
        for _ in 0..200 {
            finish(begin().unwrap(), &big, "db", "u", None);
        }
        println!("1 MB statement: {:.1} us/statement", start.elapsed().as_secs_f64() * 1e6 / 200.0);
        reset();
    }

    /// The next database of a dropped name starts with an empty history,
    /// whether a statement took the log's lock or is still in a thread's
    /// lane; another database keeps its own.
    #[test]
    fn a_forgotten_database_leaves_nothing_behind() {
        let _serial = super::exclusive();
        reset();
        finish(begin().unwrap(), "SELECT mine FROM t WHERE id = 1", "gone", "u", Some("no (SQLSTATE 42P01)"));
        finish(begin().unwrap(), "SELECT mine FROM t WHERE id = 1", "kept", "u", None);
        // A learned statement, which goes to this thread's lane.
        let shape = Arc::new(ShapeStats::default());
        let sql = "SELECT mine FROM t WHERE id = 1";
        let normalized = normalize(sql);
        shape.learn(&normalized, hash_query(&normalized), false);
        // Not a start time that is due a check against the text.
        let clock = ExpressClock { started: Instant::now(), started_unix_us: now_unix_us() | 1 };
        for database in ["gone", "kept"] {
            assert!(express_record(&clock, &shape, 1, database, "u", b"", sql, &["1"]), "not in a lane");
        }

        forget_database("gone");
        assert!(recent(100).iter().all(|r| r.database == "kept"), "a statement stayed");
        assert!(aggregated_in("gone").is_empty(), "a shape stayed");
        let kept = aggregated_in("kept");
        assert_eq!((kept.len(), kept[0].calls), (1, 2));
        forget_database("never there");
        assert_eq!(aggregated_in("kept").len(), 1);
        reset();
    }

    #[test]
    fn a_full_map_evicts_a_batch_of_the_coldest() {
        let _serial = super::exclusive();
        reset();
        for i in 0..MAX_DISTINCT {
            let r = begin().unwrap();
            finish(r, &format!("SELECT c{} FROM t", i), "db", "u", None);
        }
        assert_eq!(counts().1, MAX_DISTINCT);
        std::thread::sleep(std::time::Duration::from_millis(2));
        // Touched again, so it is the warmest of the old shapes.
        let r = begin().unwrap();
        finish(r, "SELECT c0 FROM t", "db", "u", None);

        let r = begin().unwrap();
        finish(r, "SELECT brand_new FROM t", "db", "u", None);
        let shapes = aggregated();
        assert_eq!(shapes.len(), MAX_DISTINCT - EVICT_BATCH + 1);
        assert!(shapes.iter().any(|a| a.query == "SELECT brand_new FROM t"));
        let warm = shapes.iter().find(|a| a.query == "SELECT c0 FROM t");
        assert_eq!(warm.map(|a| a.calls), Some(2), "a recently seen shape was evicted");
        // The next new shape needs no eviction.
        let r = begin().unwrap();
        finish(r, "SELECT another FROM t", "db", "u", None);
        assert_eq!(counts().1, MAX_DISTINCT - EVICT_BATCH + 2);
        reset();
    }

    /// A statement far past the cut is kept as its first characters, and a
    /// secret beyond the cut is not kept either.
    #[test]
    fn a_huge_statement_is_kept_bounded() {
        let _serial = super::exclusive();
        reset();
        let mut sql = String::from("INSERT INTO t VALUES ");
        while sql.len() < 1 << 20 {
            sql.push_str("(1, 'x'),");
        }
        sql.push_str("(2, 'y') PASSWORD 'hunter2'");
        let r = begin().unwrap();
        finish(r, &sql, "db", "u", None);
        let kept = &recent(1)[0].sql;
        assert_eq!(kept.chars().count(), MAX_SQL_CHARS + 1);
        assert!(kept.ends_with('…') && !kept.contains("hunter2"));
        reset();
    }

    fn shape(query: &str, calls: u64) -> Aggregate {
        Aggregate {
            queryid: hash_query(query),
            database: "warm_a".into(),
            query: query.into(),
            calls,
            errors: 1,
            total_us: 30,
            min_us: 10,
            max_us: 20,
            sum_sq_us: 500.5,
            rows: 4,
            rows_scanned: 5,
            materialised: 6,
            materialised_us: 7,
            last_seen_unix_us: 1_800_000_000_000_000,
            last_sqlstate: "42P01".into(),
            last_error: "relation \"é\" does not exist".into(),
            last_error_of: "ann".into(),
        }
    }

    #[test]
    fn totals_survive_one_clean_stop() {
        let _serial = super::exclusive();
        reset();
        let dir = tempfile::tempdir().unwrap();
        let until = Instant::now() + std::time::Duration::from_secs(60);
        let mut shapes = vec![shape("SELECT a FROM t WHERE b = $1", 2), shape("SELECT 'é'", 3)];
        // One no reader would take is left out, not the rest with it.
        shapes.push(shape(&"$1, ".repeat(WARM_TEXT_MAX / 4 + 1), 4));
        write_warm(dir.path(), 7, until, &shapes);
        // Another start came in between.
        read_warm(dir.path(), "warm_a", 8);
        assert!(aggregated_in("warm_a").is_empty());
        write_warm(dir.path(), 7, until, &shapes);
        // Whatever the file says, they are the opened database's.
        read_warm(dir.path(), "warm_b", 7);
        assert!(aggregated_in("warm_a").is_empty());
        let mut kept = aggregated_in("warm_b");
        kept.sort_by_key(|a| a.calls);
        assert_eq!(kept.len(), 2);
        for (mut kept, was) in kept.into_iter().zip(&shapes) {
            kept.database = was.database.clone();
            assert_eq!(format!("{kept:?}"), format!("{was:?}"));
        }
        // Once; and never on top of totals this process has already.
        reset();
        read_warm(dir.path(), "warm_b", 7);
        assert!(aggregated_in("warm_b").is_empty());
        assert_eq!(take_up("warm_b", vec![Aggregate { database: "warm_b".into(), ..shape("SELECT 1", 1) }]), 1);
        assert_eq!(take_up("warm_b", vec![Aggregate { database: "warm_b".into(), ..shape("SELECT 1", 1) }]), 0);
        assert_eq!(aggregated_in("warm_b")[0].calls, 1);
        reset();
    }

    #[test]
    fn a_damaged_payload_is_refused_whole() {
        let one = shape("SELECT 1", 1);
        let mut bytes = Vec::new();
        encode_warm(&[&one, &one], &mut bytes).unwrap();
        assert_eq!(bytes.len(), 8 + 2 * warm_size(&one));
        assert_eq!(decode_warm(&bytes, "d").unwrap().len(), 2);
        for cut in 0..bytes.len() {
            assert!(decode_warm(&bytes[..cut], "d").is_none(), "cut to {cut}");
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(decode_warm(&longer, "d").is_none());
        // Counts and lengths that would have it allocate what is not there.
        for at in [4, 8] {
            let mut huge = bytes.clone();
            huge[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert!(decode_warm(&huge, "d").is_none());
        }
    }

    #[test]
    fn the_ring_and_the_map_are_bounded() {
        let _serial = super::exclusive();
        reset();
        set_capacity(4);
        for i in 0..20 {
            let r = begin().unwrap();
            finish(r, &format!("SELECT {}", i), "db", "u", None);
        }
        assert_eq!(recent(100).len(), 4);
        // Every one of those normalises to the same shape.
        assert_eq!(aggregated().len(), 1);
        assert_eq!(aggregated()[0].calls, 20);
        reset();
        set_capacity(DEFAULT_RECENT);
    }

    #[test]
    fn a_shape_is_totalled_per_database() {
        let _serial = super::exclusive();
        reset();
        for (db, n) in [("app", 3), ("other", 2)] {
            for i in 0..n {
                let r = begin().unwrap();
                finish(r, &format!("SELECT * FROM t WHERE id = {i}"), db, "u", None);
            }
        }
        let all = aggregated();
        assert_eq!(all.len(), 2, "one shape, two databases");
        assert_eq!(aggregated_in("app").len(), 1);
        assert_eq!(aggregated_in("app")[0].calls, 3);
        assert_eq!(aggregated_in("other")[0].calls, 2);
        assert_eq!(aggregated_in("app")[0].queryid, aggregated_in("other")[0].queryid, "the same shape keeps the same queryid");
        assert!(aggregated_in("nobody").is_empty());
        reset();
    }

    #[test]
    fn a_failure_is_recorded_as_one() {
        let _serial = super::exclusive();
        reset();
        let r = begin().unwrap();
        finish(r, "SELECT * FROM nope", "db", "u", Some("table not found"));
        let recent = recent(1);
        assert_eq!(recent[0].error.as_deref(), Some("table not found"));
        assert_eq!(aggregated()[0].errors, 1);
        assert_eq!(aggregated()[0].last_error, "table not found");
        assert_eq!(aggregated()[0].last_error_of, "u");
        assert_eq!(aggregated()[0].last_sqlstate, "XX000", "a message without a code is an internal error");
        reset();
    }

    #[test]
    fn a_failure_keeps_its_sqlstate() {
        let _serial = super::exclusive();
        reset();
        // Native: the code ends the message.
        finish(begin().unwrap(), "MERGE INTO t USING s ON true", "db", "u", Some("MERGE is not supported (SQLSTATE 0A000)"));
        // pgwire: the code given apart.
        finish_coded(begin().unwrap(), "SELEC 1", "db", "u", Some("syntax error"), Some("42601"));
        finish(begin().unwrap(), "SELECT 1", "db", "u", None);
        let all = aggregated();
        let code = |q: &str| all.iter().find(|a| a.query.split_whitespace().next() == Some(q)).map(|a| a.last_sqlstate.clone());
        assert_eq!(code("MERGE").as_deref(), Some("0A000"));
        assert_eq!(code("SELEC").as_deref(), Some("42601"));
        assert_eq!(code("SELECT").as_deref(), Some(""), "a shape that never failed has no code");
        assert_eq!(sqlstate_in_message("x (SQLSTATE 22P02)"), Some("22P02"));
        assert_eq!(sqlstate_in_message("x (SQLSTATE bad)"), None);
        assert_eq!(sqlstate_in_message("no code"), None);
        reset();
    }

    #[test]
    fn a_statement_that_never_ran_is_recorded_with_why() {
        let _serial = super::exclusive();
        reset();
        let began = Instant::now();
        std::thread::sleep(std::time::Duration::from_millis(3));
        never_ran(began, "SELECT never FROM t", "db", "u", "canceling statement due to statement timeout", "57014");
        let all = recent(usize::MAX);
        let one = all.iter().find(|r| r.sql.contains("never")).expect("recorded");
        assert_eq!(one.error.as_deref(), Some("canceling statement due to statement timeout"));
        assert!(one.duration_us >= 3_000 && one.rows_scanned == 0, "{}", one.duration_us);
        set_enabled(false);
        never_ran(began, "SELECT neither", "db", "u", "canceling statement due to statement timeout", "57014");
        set_enabled(true);
        assert!(!recent(usize::MAX).iter().any(|r| r.sql.contains("neither")));
        reset();
    }

    #[test]
    fn statistics_are_computable_from_what_is_kept() {
        let mut agg = Aggregate {
            queryid: 1,
            database: String::new(),
            query: String::new(),
            calls: 0,
            errors: 0,
            total_us: 0,
            min_us: u64::MAX,
            max_us: 0,
            sum_sq_us: 0.0,
            rows: 0,
            rows_scanned: 0,
            materialised: 0,
            materialised_us: 0,
            last_seen_unix_us: 0,
            last_sqlstate: String::new(),
            last_error: String::new(),
            last_error_of: String::new(),
        };
        for d in [10u64, 20, 30] {
            agg.calls += 1;
            agg.total_us += d;
            agg.min_us = agg.min_us.min(d);
            agg.max_us = agg.max_us.max(d);
            agg.sum_sq_us += (d * d) as f64;
        }
        assert_eq!(agg.mean_us(), 20.0);
        // Population standard deviation of 10/20/30 is sqrt(200/3).
        assert!((agg.stddev_us() - (200.0f64 / 3.0).sqrt()).abs() < 1e-9);
    }

    // --- learned statements

    /// A statement run as an execution of the learned `shape`, started at
    /// `started_unix_us` (a multiple of [`SHAPE_CHECK_EVERY`] is a checked
    /// execution).
    fn run_learned(shape: &Arc<ShapeStats>, sql: &str, started_unix_us: i64) {
        let mut recording = begin().unwrap();
        recording.started_unix_us = started_unix_us;
        let _ = recording.probe.shape.set(shape.clone());
        finish(recording, sql, "db", "u", None);
    }

    fn seeded(queryid: u64, normalized: &str) -> Arc<ShapeStats> {
        let shape = Arc::new(ShapeStats::default());
        let _ = shape.known.set(KnownShape {
            queryid,
            normalized: normalized.into(),
            introspection: false,
        });
        shape
    }

    /// Executions of one learned statement land in one entry, under the
    /// `queryid` and text its statement's own text gives, whichever values
    /// each carried and whether or not it was a checked one.
    #[test]
    fn a_learned_statement_is_recorded_as_its_text_would_be() {
        let _serial = super::exclusive();
        reset();
        let shape = Arc::new(ShapeStats::default());
        let texts: Vec<String> = (0..200)
            .map(|i| format!("SELECT * FROM t WHERE a = {i} AND b = 'v{i}' AND c = {}.5", i * 3))
            .collect();
        for (i, sql) in texts.iter().enumerate() {
            run_learned(&shape, sql, 1_000 + i as i64);
        }
        let normalized = normalize(&texts[0]);
        let mine: Vec<Aggregate> = aggregated().into_iter().filter(|a| a.query.contains("FROM t WHERE a =")).collect();
        assert_eq!(mine.len(), 1, "one learned statement, one entry");
        assert_eq!(mine[0].query, normalized);
        assert_eq!(mine[0].queryid, hash_query(&normalized));
        assert_eq!(mine[0].calls, 200);
        assert!(!shape.disagreed.load(Ordering::Relaxed), "the checked executions agreed");
        reset();
    }

    /// The cached answer is what an unchecked execution is recorded under,
    /// and a checked execution whose text disagrees with it ends that for
    /// good: what follows is recorded as its text says.
    #[test]
    fn a_checked_execution_that_disagrees_turns_the_cache_off() {
        let _serial = super::exclusive();
        reset();
        let sql = "SELECT * FROM t WHERE id = 7";
        let truth = hash_query(&normalize(sql));
        let shape = seeded(42, "a stale answer");
        run_learned(&shape, sql, 1);
        let cached = aggregated().into_iter().find(|a| a.queryid == 42).expect("served from the cache");
        assert_eq!(cached.query, "a stale answer", "a new entry takes the cached text too");
        assert!(aggregated().iter().all(|a| a.queryid != truth), "not from the text");

        run_learned(&shape, sql, SHAPE_CHECK_EVERY * 3);
        assert!(shape.disagreed.load(Ordering::Relaxed), "the check found it wrong");
        run_learned(&shape, sql, 5);
        let truthful = aggregated().into_iter().find(|a| a.queryid == truth).expect("recorded as its text says");
        assert_eq!(truthful.calls, 2, "the checked execution and the one after it");
        reset();
    }

    /// A statement whose kept text is not its text as written (a secret cut
    /// out of it, or a length cut) is normalised as it is kept: the learned
    /// statement's answer was for its text as written.
    #[test]
    fn a_statement_kept_otherwise_than_written_is_normalised_as_kept() {
        let _serial = super::exclusive();
        reset();
        let shape = seeded(42, "a stale answer");
        let sql = "SELECT * FROM t WHERE a = 1 AND note = 'x' PASSWORD 'hunter2'";
        run_learned(&shape, sql, 1);
        let agg = aggregated();
        assert!(agg.iter().all(|a| a.queryid != 42), "not from the cache");
        let kept = agg.iter().find(|a| a.query.contains("note = $2")).expect("recorded as kept");
        assert!(!kept.query.contains("hunter2"));
        assert_eq!(kept.queryid, hash_query(&kept.query));
        reset();
    }

    /// `note_shape` inside a measured statement is what reaches `finish`;
    /// outside one it goes nowhere.
    #[tokio::test]
    async fn a_noted_shape_reaches_the_record() {
        let _serial = super::exclusive();
        reset();
        let shape = seeded(42, "SELECT * FROM t WHERE id = $1");
        note_shape(&shape);
        let mut recording = begin().unwrap();
        recording.started_unix_us = 1;
        observe(recording.probe(), async { note_shape(&shape) }).await;
        finish(recording, "SELECT * FROM t WHERE id = 7", "db", "u", None);
        assert!(aggregated().iter().any(|a| a.queryid == 42), "the noted shape's answer");
        reset();
    }
}
