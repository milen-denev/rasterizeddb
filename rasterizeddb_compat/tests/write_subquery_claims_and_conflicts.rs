//! A write that reads first, under two kinds of concurrency its statement
//! snapshot must not mishandle.
//!
//! * A `FOR UPDATE SKIP LOCKED` claim inside the write's subquery (the job
//!   queue: `UPDATE workers SET job = (SELECT id FROM jobs … FOR UPDATE SKIP
//!   LOCKED) … RETURNING job`, then the job marked done) claims each job
//!   once. Its locking read shared the statement's snapshot, re-read a row
//!   it had just locked under that same stale snapshot, and handed out jobs
//!   already done: 79 of 300 claimed twice, 276 with a read before it.
//! * Contention on the target alone (a second session incrementing the same
//!   row) replays as a plain write's does: the subqueries read nothing that
//!   changed, so the target is scanned at a fresh snapshot. Scanned under
//!   the subqueries', 91-94% of `… WHERE id IN (SELECT k FROM one)` and all
//!   of its CTE form ended in 40001. No increment is lost either way.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Executor, Row};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const JOBS: i64 = 300;
const WORKERS: i64 = 6;

async fn run(c: &mut sqlx::PgConnection, sql: &str) -> Result<u64, sqlx::Error> {
    c.execute(sqlx::raw_sql(AssertSqlSafe(sql.to_string()))).await.map(|r| r.rows_affected())
}

/// Every job claimed exactly once by `claim` (`{w}` is the worker), each
/// worker in a block: claim, mark the job done, commit.
async fn claims_once(claim: &str, partitioned: bool) {
    struct Root(std::path::PathBuf);
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    // A partitioned table needs a file-backed database, in a directory only
    // this run names.
    let root = partitioned.then(|| {
        Root(std::env::temp_dir().join(format!("write_subquery_claims_part_{}_{}", std::process::id(), claim.len())))
    });
    let server = match &root {
        Some(root) => {
            let _ = std::fs::remove_dir_all(&root.0);
            std::fs::create_dir_all(&root.0).expect("root");
            TestServer::start_file_backed(&root.0.to_string_lossy()).await.expect("server")
        }
        None => TestServer::start().await.expect("server"),
    };
    let pool = server.connect_sqlx().await.expect("pool");
    let jobs = if partitioned {
        "CREATE TABLE jobs (id INT PRIMARY KEY, state TEXT NOT NULL) PARTITION BY HASH (id) PARTITIONS 4"
    } else {
        "CREATE TABLE jobs (id INT PRIMARY KEY, state TEXT NOT NULL)"
    };
    pool.execute(AssertSqlSafe(format!(
        "{jobs}; CREATE TABLE workers (id INT PRIMARY KEY, job INT); CREATE TABLE pad (id INT PRIMARY KEY)"
    )))
    .await
    .expect("schema");
    let values: Vec<String> = (1..=JOBS).map(|i| format!("({i}, 'new')")).collect();
    pool.execute(AssertSqlSafe(format!("INSERT INTO jobs VALUES {}", values.join(",")))).await.expect("jobs");
    let values: Vec<String> = (1..=WORKERS).map(|i| format!("({i}, NULL)")).collect();
    pool.execute(AssertSqlSafe(format!("INSERT INTO workers VALUES {}", values.join(",")))).await.expect("workers");
    let values: Vec<String> = (1..=500).map(|i| format!("({i})")).collect();
    pool.execute(AssertSqlSafe(format!("INSERT INTO pad VALUES {}", values.join(",")))).await.expect("pad");

    let deadline = Instant::now() + Duration::from_secs(120);
    let mut handles = Vec::new();
    for w in 1..=WORKERS {
        let pool = pool.clone();
        let sql = claim.replace("{w}", &w.to_string());
        handles.push(tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            let (mut claimed, mut empty, mut errors) = (Vec::new(), 0, 0u64);
            while empty < 5 {
                assert!(Instant::now() < deadline, "worker {w} did not finish in time");
                run(&mut c, "BEGIN").await.expect("begin");
                let attempt: Result<Option<i32>, sqlx::Error> = async {
                    let rows = c.fetch_all(sqlx::raw_sql(AssertSqlSafe(sql.clone()))).await?;
                    let job: Option<i32> = rows.first().and_then(|r| r.get::<Option<i32>, _>(0));
                    if let Some(j) = job {
                        run(&mut c, &format!("UPDATE jobs SET state = 'done' WHERE id = {j}")).await?;
                    }
                    Ok(job)
                }
                .await;
                match attempt {
                    Ok(job) => {
                        run(&mut c, "COMMIT").await.expect("commit");
                        match job {
                            Some(j) => {
                                claimed.push(j);
                                empty = 0;
                            }
                            None => empty += 1,
                        }
                    }
                    Err(_) => {
                        errors += 1;
                        let _ = run(&mut c, "ROLLBACK").await;
                    }
                }
            }
            (w, claimed, errors)
        }));
    }
    let mut by: BTreeMap<i32, Vec<i64>> = BTreeMap::new();
    let mut errors = 0;
    for h in handles {
        let (w, claimed, e) = h.await.expect("worker");
        errors += e;
        for j in claimed {
            by.entry(j).or_default().push(w);
        }
    }
    let twice: Vec<(&i32, &Vec<i64>)> = by.iter().filter(|(_, ws)| ws.len() > 1).collect();
    let left: i64 = pool.fetch_one("SELECT count(*) FROM jobs WHERE state = 'new'").await.expect("left").get(0);
    assert!(
        twice.is_empty(),
        "{claim} (partitioned {partitioned}): {} jobs claimed twice, e.g. {:?}; {errors} errors",
        twice.len(),
        &twice[..twice.len().min(4)]
    );
    assert_eq!((by.len() as i64, left), (JOBS, 0), "{claim} (partitioned {partitioned}): {errors} errors");
}

const CLAIM: &str =
    "UPDATE workers SET job = (SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) \
     WHERE id = {w} RETURNING job";
/// The same, with a read of another table in the statement before the claim.
const CLAIM_AFTER_A_READ: &str = "UPDATE workers SET job = (SELECT id FROM jobs WHERE state = 'new' \
     AND id > (SELECT min(id) - 1000000 FROM pad) ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) \
     WHERE id = {w} RETURNING job";

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_claim_in_a_writes_subquery_takes_each_job_once() {
    claims_once(CLAIM, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_claim_after_a_read_takes_each_job_once() {
    claims_once(CLAIM_AFTER_A_READ, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_claim_from_a_partitioned_queue_takes_each_job_once() {
    claims_once(CLAIM, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_claim_after_a_read_from_a_partitioned_queue_takes_each_job_once() {
    claims_once(CLAIM_AFTER_A_READ, true).await;
}

/// `stmt` 200 times against a second session incrementing the same row in
/// a tight loop: at least half succeed (a plain write's rate is all of
/// them; scanned under the subqueries' snapshot, 12-18 and 0 did), and no
/// increment is lost.
async fn replays_like_a_plain_write(stmt: &str, block: bool) {
    counts_every_increment(stmt, block, 200, 100).await;
}

const MIXED_SCHEMA: &str = "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL); CREATE TABLE one (k INT PRIMARY KEY);
     CREATE TABLE step (id INT PRIMARY KEY, d INT, big BIGINT, day DATE);
     INSERT INTO t VALUES (1, 0); INSERT INTO one VALUES (1); INSERT INTO step VALUES (1, 1, 1, '2026-01-01');";

/// Set when dropped, a panic's unwinding too: a helper that loops until it is
/// set would otherwise spin on its dead connection and the test never end,
/// its message unseen.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// `stmt`, which adds one to the row, `times` times against a second session
/// incrementing it: `least` succeed, and every increment answered is kept.
async fn counts_every_increment(stmt: &str, block: bool, times: u64, least: u64) {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(sqlx::raw_sql(MIXED_SCHEMA)).await.expect("schema");
    let stop = Arc::new(AtomicBool::new(false));
    let _stops = StopOnDrop(stop.clone());
    let other_ok = Arc::new(AtomicU64::new(0));
    let other = {
        let (pool, stop, other_ok) = (pool.clone(), stop.clone(), other_ok.clone());
        tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            while !stop.load(Ordering::Relaxed) {
                if let Ok(1) = run(&mut c, "UPDATE t SET v = v + 1 WHERE id = 1").await {
                    other_ok.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
    };
    let mut c = pool.acquire().await.expect("connection");
    let (mut ok, mut failed) = (0u64, 0u64);
    let mut first = None;
    let deadline = Instant::now() + Duration::from_secs(120);
    for _ in 0..times {
        assert!(Instant::now() < deadline, "{stmt} (block {block}): not finished in time, {ok} succeeded and {failed} failed; first {first:?}");
        if block {
            run(&mut c, "BEGIN ISOLATION LEVEL READ COMMITTED").await.expect("begin");
        }
        let r = run(&mut c, stmt).await;
        let r = match (r, block) {
            (Ok(n), true) => run(&mut c, "COMMIT").await.map(|_| n),
            (Err(e), true) => {
                let _ = run(&mut c, "ROLLBACK").await;
                Err(e)
            }
            (r, false) => r,
        };
        match r {
            Ok(1) => ok += 1,
            Ok(n) => panic!("{stmt}: touched {n} rows"),
            Err(e) => {
                failed += 1;
                first.get_or_insert(e.to_string());
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    other.await.expect("incrementer");
    let v: i32 = pool.fetch_one("SELECT v FROM t WHERE id = 1").await.expect("v").get(0);
    let other_ok = other_ok.load(Ordering::Relaxed);
    assert_eq!(v as u64, ok + other_ok, "{stmt} (block {block}): an increment was lost or doubled");
    assert!(other_ok > 0, "{stmt}: the incrementer never ran");
    assert!(ok >= least, "{stmt} (block {block}): {ok} of {times} succeeded, {failed} failed; first {first:?}");
    // With nobody else writing it succeeds at the first try, whatever the
    // contended tries did.
    assert_eq!(run(&mut c, stmt).await.expect("uncontended"), 1, "{stmt}: uncontended");
    let after: i32 = pool.fetch_one("SELECT v FROM t WHERE id = 1").await.expect("v").get(0);
    assert_eq!(after, v + 1, "{stmt}: uncontended");
}

const CONFLICT_FORMS: [&str; 4] = [
    "UPDATE t SET v = v + 1 WHERE id IN (SELECT k FROM one)",
    "UPDATE t SET v = v + 1 WHERE EXISTS (SELECT 1 FROM one WHERE one.k = t.id)",
    "WITH c AS (SELECT k FROM one) UPDATE t SET v = v + 1 WHERE id IN (SELECT k FROM c)",
    "UPDATE t SET v = t.v + 1 FROM (SELECT k FROM one) d WHERE t.id = d.k",
];

/// Assignments that read the target beside their source. Their value was
/// worked out by the join, from the row as the join read it, and written back
/// as a number: 501 of 800 increments kept (PostgreSQL 18 keeps all).
///
/// The number is how many of 100 must succeed against the tight loop. A
/// form the row's own write cannot work out (an unqualified source column, a
/// date, a subquery) is written under the join's snapshot, where a row
/// changed since is a conflict: autocommit, its next run locks the row first
/// and gets through (`joined_write_constant_writer.rs`).
const MIXED_FORMS: [(&str, u64); 6] = [
    ("UPDATE t SET v = v + s.d FROM step s WHERE s.id = t.id", 50),
    ("UPDATE t SET v = t.v + d FROM step s WHERE s.id = t.id", 0),
    ("UPDATE t SET v = CASE WHEN t.v >= 0 THEN t.v + s.d ELSE s.d END FROM step s WHERE s.id = t.id", 50),
    ("UPDATE t SET v = v + s.big FROM step s WHERE s.id = t.id", 50),
    ("UPDATE t SET v = v + extract(day FROM s.day)::int FROM step s WHERE s.id = t.id", 0),
    ("UPDATE t SET v = (SELECT t.v + s.d FROM step s WHERE s.id = t.id) WHERE id = 1", 0),
];

/// The same through a source read before the write runs. In a block such a
/// statement cannot be replayed, so these are held to losing nothing only.
const MIXED_WIRE_FORMS: [&str; 2] = [
    "UPDATE t SET v = v + q.d FROM (SELECT id, d FROM step) q WHERE q.id = t.id",
    "WITH q AS (SELECT id, d FROM step) UPDATE t SET v = v + q.d FROM q WHERE q.id = t.id",
];

/// Rounds for a form written under the join's snapshot.
const STARVED: u64 = 8;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_assignment_reading_target_and_source_loses_no_increment() {
    for (stmt, least) in MIXED_FORMS.into_iter().filter(|(_, least)| *least > 0) {
        counts_every_increment(stmt, false, 100, least).await;
    }
    for stmt in MIXED_WIRE_FORMS {
        counts_every_increment(stmt, false, 100, 50).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_assignment_written_under_the_joins_snapshot_loses_no_increment() {
    for (stmt, _) in MIXED_FORMS.into_iter().filter(|(_, least)| *least == 0) {
        counts_every_increment(stmt, false, STARVED, STARVED).await;
    }
}

/// In a block nothing is replayed for the others, and none may succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_assignment_reading_target_and_source_in_a_block_loses_no_increment() {
    for (stmt, least) in MIXED_FORMS {
        counts_every_increment(stmt, true, 40, if least == 50 { 20 } else { 0 }).await;
    }
    for stmt in MIXED_WIRE_FORMS {
        counts_every_increment(stmt, true, 40, 0).await;
    }
}

/// The SQL Server front end's write to a CTE (`executor::CHOSEN_BEFORE`): the
/// value was worked out before the write, whose text reads nothing of the row
/// but its key.
///
/// Mutation: without the alias's rule the stale number is stored, and every
/// increment made between the two is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_worked_out_before_the_write_loses_no_increment() {
    let stmt = "WITH q AS (SELECT id AS k, v + 1 AS n FROM t WHERE id = 1) \
                UPDATE t AS rdb_target SET v = q.n FROM q WHERE rdb_target.id = q.k";
    for block in [false, true] {
        counts_every_increment(stmt, block, 40, 0).await;
    }
}

/// The values a correlated subquery of the SET list gives are looked up by
/// the row's own columns: read under another snapshot than the rows, a row
/// changed between the two found none and was set to NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_correlated_assignment_never_finds_its_own_row_missing() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(sqlx::raw_sql(MIXED_SCHEMA)).await.expect("schema");
    pool.execute(sqlx::raw_sql("CREATE TABLE seen (id INT PRIMARY KEY, n INT); INSERT INTO seen VALUES (1, 0)"))
        .await
        .expect("nullable");
    let mut handles = Vec::new();
    for _ in 0..4 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            for _ in 0..60 {
                let _ = run(&mut c, "UPDATE seen SET n = (SELECT seen.n + s.d FROM step s WHERE s.id = seen.id) WHERE id = 1").await;
                let n: Option<i32> = c.fetch_one("SELECT n FROM seen WHERE id = 1").await.expect("n").get(0);
                assert!(n.is_some(), "a value no subquery gave was written");
            }
        }));
    }
    for h in handles {
        h.await.expect("writer");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn target_contention_replays_like_a_plain_write_autocommit() {
    for stmt in CONFLICT_FORMS {
        replays_like_a_plain_write(stmt, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn target_contention_replays_like_a_plain_write_read_committed() {
    for stmt in CONFLICT_FORMS {
        replays_like_a_plain_write(stmt, true).await;
    }
}

/// A CTE-fed write replayed at the wire keeps its table locks across the
/// replay: a session holding ACCESS EXCLUSIVE on `t` never sees `t` change.
/// The replay aborted the statement's owner O, which was its adopted `WITH`
/// transaction, without registering O as outliving it; O's locks then read
/// as a dead owner's and were pruned, and the replay wrote under the other
/// session's lock (10 changes in 1,146 windows; base 0 in 294). A writer
/// incrementing the same row keeps the CTE write conflicting and replaying.
///
/// Mutation: `outlive_adopted` not called before the replay's abort.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replayed_write_keeps_its_table_locks() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(sqlx::raw_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL); INSERT INTO t VALUES (1, 0);"))
        .await
        .expect("schema");
    let stop = Arc::new(AtomicBool::new(false));
    let incrementer = {
        let (pool, stop) = (pool.clone(), stop.clone());
        tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            while !stop.load(Ordering::Relaxed) {
                let _ = run(&mut c, "UPDATE t SET v = v + 1 WHERE id = 1").await;
            }
        })
    };
    let (windows, changed) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let locker = {
        let (pool, stop, windows, changed) = (pool.clone(), stop.clone(), windows.clone(), changed.clone());
        tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            let mut first = None;
            while !stop.load(Ordering::Relaxed) {
                if run(&mut c, "BEGIN").await.is_err() {
                    continue;
                }
                if run(&mut c, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await.is_err() {
                    let _ = run(&mut c, "ROLLBACK").await;
                    continue;
                }
                windows.fetch_add(1, Ordering::Relaxed);
                let a: i32 = c.fetch_one("SELECT v FROM t WHERE id = 1").await.map(|r| r.get(0)).unwrap_or(-1);
                tokio::time::sleep(Duration::from_millis(30)).await;
                let b: i32 = c.fetch_one("SELECT v FROM t WHERE id = 1").await.map(|r| r.get(0)).unwrap_or(-1);
                if a != b {
                    changed.fetch_add(1, Ordering::Relaxed);
                    first.get_or_insert((a, b));
                }
                let _ = run(&mut c, "COMMIT").await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            first
        })
    };
    let mut c = pool.acquire().await.expect("connection");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut writes = 0;
    while writes < 400 && Instant::now() < deadline {
        let _ = run(
            &mut c,
            "WITH c AS (SELECT id FROM t WHERE id = 1) UPDATE t SET v = v + 1 WHERE id IN (SELECT id FROM c)",
        )
        .await;
        writes += 1;
    }
    stop.store(true, Ordering::Relaxed);
    incrementer.await.expect("incrementer");
    let first = locker.await.expect("locker");
    let (windows, changed) = (windows.load(Ordering::Relaxed), changed.load(Ordering::Relaxed));
    assert!(windows > 0, "the locker never held its lock");
    assert_eq!(changed, 0, "t changed under ACCESS EXCLUSIVE {changed} times in {windows} windows, first {first:?}");
}
