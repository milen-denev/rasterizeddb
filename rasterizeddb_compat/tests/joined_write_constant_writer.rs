//! A joined write whose value or condition a subquery works out from the
//! target or the source, beside a writer of the same row that never pauses.
//!
//! Such a write runs under its join's snapshot, so a row changed since is a
//! conflict and the statement runs again. Each run lost the same race, and
//! the statement ended in 40001 after two hundred of them (11 of 12 tried on an
//! earlier build); PostgreSQL waits for the row and goes on. Its next run locks
//! the rows it lost before it reads (`rql::lock_first`).
//!
//! Every wait here has a bound of its own: a hang is a failure, not a stuck
//! run.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Executor, Row};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// What one statement may take. It took 4 to 7 seconds to be refused.
const STATEMENT: Duration = Duration::from_secs(30);

const TABLES: &str = "CREATE TABLE step (id INT PRIMARY KEY, d INT NOT NULL, n INT NOT NULL, day DATE NOT NULL);
     INSERT INTO step VALUES (1, 1, 0, '2026-01-01'), (2, 1, 0, '2026-01-01');
     CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, uid INT NOT NULL)";
const ROWS: &str = "INSERT INTO t VALUES (1, 0, 1), (2, 0, 1)";

/// Each adds one to row 1, by a value or under a condition only its join can
/// work out.
const FORMS: [&str; 5] = [
    "UPDATE t SET v = (SELECT t.v + s.d FROM step s WHERE s.id = t.id) WHERE id = 1",
    "UPDATE t SET v = v + extract(day FROM s.day)::int FROM step s WHERE s.id = t.id AND t.id = 1",
    "UPDATE t SET v = t.v + s.d FROM step s WHERE s.id = t.id AND t.id = 1 \
     AND t.v = (SELECT max(x.v) FROM t x WHERE x.id = t.id)",
    "UPDATE t SET v = t.v + s.d FROM step s WHERE s.id = t.id AND t.id = 1 \
     AND EXISTS (SELECT 1 FROM step x WHERE x.id = t.id AND x.n >= s.n)",
    "UPDATE t SET v = (SELECT t.v + s.d FROM step s WHERE s.id = t.id) WHERE id = 1 RETURNING v",
];

async fn run(c: &mut sqlx::PgConnection, sql: &str) -> Result<u64, sqlx::Error> {
    tokio::time::timeout(STATEMENT, c.execute(sqlx::raw_sql(AssertSqlSafe(sql.to_string()))))
        .await
        .unwrap_or_else(|_| panic!("not answered in {STATEMENT:?}: {sql}"))
        .map(|r| r.rows_affected())
}

fn code(e: &sqlx::Error) -> String {
    e.as_database_error().and_then(|e| e.code()).map(|c| c.to_string()).unwrap_or_default()
}

async fn value(pool: &sqlx::PgPool, sql: &str) -> i64 {
    pool.fetch_one(AssertSqlSafe(sql.to_string())).await.expect("value").get(0)
}

/// Runs its statements over and over until dropped, a panic's unwinding too.
struct Writer {
    stop: Arc<AtomicBool>,
    /// Rounds that were committed.
    rounds: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<Vec<String>>,
}

impl Writer {
    fn start(pool: &sqlx::PgPool, statements: &'static [&'static str]) -> Writer {
        let (stop, rounds) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(0)));
        let (pool, stopped, counted) = (pool.clone(), stop.clone(), rounds.clone());
        let task = tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            let mut errors = Vec::new();
            while !stopped.load(Ordering::Relaxed) && errors.len() < 10 {
                let mut failed = false;
                for sql in statements {
                    if let Err(e) = run(&mut c, sql).await {
                        errors.push(format!("{sql}: {e}"));
                        let _ = run(&mut c, "ROLLBACK").await;
                        failed = true;
                        break;
                    }
                }
                if !failed {
                    counted.fetch_add(1, Ordering::Relaxed);
                }
            }
            errors
        });
        Writer { stop, rounds, task }
    }

    /// Waits until it is under way.
    async fn started(&self) {
        tokio::time::timeout(STATEMENT, async {
            while self.rounds.load(Ordering::Relaxed) < 5 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the writer did not start");
    }

    /// How many rounds it made; none of its statements may have failed.
    async fn end(mut self) -> i64 {
        self.stop.store(true, Ordering::Relaxed);
        let errors = tokio::time::timeout(STATEMENT, &mut self.task).await.expect("the writer hangs").expect("writer");
        assert!(errors.is_empty(), "the writer failed: {errors:?}");
        self.rounds.load(Ordering::Relaxed) as i64
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

const BOTH_TABLES: &[&str] = &["UPDATE t SET v = v + 1 WHERE id = 1", "UPDATE step SET n = n + 1 WHERE id = 1"];

/// Every form `times` times beside [`BOTH_TABLES`]: all succeed, and no
/// increment of either side is lost.
async fn every_form_gets_through(pool: &sqlx::PgPool, begin: Option<&str>, times: i64) {
    let mut c = pool.acquire().await.expect("connection");
    for form in FORMS {
        let before = value(pool, "SELECT v::bigint FROM t WHERE id = 1").await;
        let writer = Writer::start(pool, BOTH_TABLES);
        writer.started().await;
        for n in 0..times {
            if let Some(begin) = begin {
                run(&mut c, begin).await.expect("begin");
            }
            match run(&mut c, form).await {
                Ok(rows) => assert_eq!(rows, 1, "{form}"),
                Err(e) => panic!("{form} (block {begin:?}, statement {n}): {e}"),
            }
            if begin.is_some() {
                run(&mut c, "COMMIT").await.expect("commit");
            }
        }
        let rounds = writer.end().await;
        let after = value(pool, "SELECT v::bigint FROM t WHERE id = 1").await;
        assert_eq!(after - before, rounds + times, "{form} (block {begin:?}): an increment was lost or doubled");
    }
}

/// Mutation: `lock_first::next` always `None`: refused with 40001.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joined_write_gets_past_a_writer_that_never_pauses() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}"))).await.expect("schema");
    every_form_gets_through(&pool, None, 10).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joined_write_in_a_read_committed_block_does_too() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}"))).await.expect("schema");
    every_form_gets_through(&pool, Some("BEGIN ISOLATION LEVEL READ COMMITTED"), 10).await;
}

/// The lock is on the partitioned table's row, whichever partition it is in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joined_write_of_a_partitioned_table_does_too() {
    struct Root(std::path::PathBuf);
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let root = Root(std::env::temp_dir().join(format!("joined_write_constant_writer_{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&root.0);
    std::fs::create_dir_all(&root.0).expect("root");
    let server = TestServer::start_file_backed(&root.0.to_string_lossy()).await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES} PARTITION BY HASH (id) PARTITIONS 4; {ROWS}"))).await.expect("schema");
    every_form_gets_through(&pool, None, 5).await;
}

/// A snapshot that is fixed stays so: the row changed since is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeatable_read_block_is_still_refused() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}"))).await.expect("schema");
    let mut c = pool.acquire().await.expect("connection");
    for form in FORMS {
        run(&mut c, "BEGIN ISOLATION LEVEL REPEATABLE READ").await.expect("begin");
        run(&mut c, "SELECT v FROM t WHERE id = 1").await.expect("snapshot");
        pool.execute("UPDATE t SET v = v + 1 WHERE id = 1").await.expect("other");
        let e = run(&mut c, form).await.expect_err("a row changed since the snapshot was written");
        assert_eq!(code(&e), "40001", "{form}: {e}");
        run(&mut c, "ROLLBACK").await.expect("rollback");
    }
}

/// The row is moved out of the condition by the transaction it waits for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_that_stops_matching_while_it_is_waited_for_is_left() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}"))).await.expect("schema");
    let mut holder = pool.acquire().await.expect("connection");
    run(&mut holder, "BEGIN").await.expect("begin");
    run(&mut holder, "UPDATE t SET uid = 2 WHERE id = 1").await.expect("move");
    let waiting = {
        let pool = pool.clone();
        tokio::spawn(async move {
            let mut c = pool.acquire().await.expect("connection");
            run(
                &mut c,
                "DELETE FROM t USING step u WHERE u.id = 1 \
                 AND EXISTS (SELECT 1 FROM step x WHERE x.id = t.uid AND x.id = u.id)",
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "it did not wait for the row");
    run(&mut holder, "COMMIT").await.expect("commit");
    assert_eq!(waiting.await.expect("waiter").expect("delete"), 1, "row 2 alone matches");
    assert_eq!(value(&pool, "SELECT count(*) FROM t WHERE id = 1 AND uid = 2").await, 1, "the moved row was deleted");
}

/// Both rows, beside blocks that lock them in the other order: neither side
/// is a deadlock's victim, since the joined write holds nothing while it
/// waits for long.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_locked_in_the_other_order_are_no_deadlock() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}"))).await.expect("schema");
    let writer = Writer::start(
        &pool,
        &["BEGIN", "UPDATE t SET v = v + 1 WHERE id = 2", "UPDATE t SET v = v + 1 WHERE id = 1", "COMMIT"],
    );
    writer.started().await;
    let mut c = pool.acquire().await.expect("connection");
    for _ in 0..10 {
        let n = run(&mut c, "UPDATE t SET v = (SELECT t.v + s.d FROM step s WHERE s.id = t.id)").await.expect("joined");
        assert_eq!(n, 2);
    }
    let rounds = writer.end().await;
    assert_eq!(value(&pool, "SELECT sum(v)::bigint FROM t").await, 2 * (rounds + 10), "an increment was lost");
}

/// The wait for the row ends with the statement's own bounds, and leaves no
/// lock behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_wait_ends_with_the_statements_timeouts() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}"))).await.expect("schema");
    let mut holder = pool.acquire().await.expect("connection");
    let mut c = pool.acquire().await.expect("connection");
    for (set, reset, expected) in [
        ("SET statement_timeout = '400ms'", "SET statement_timeout = 0", "57014"),
        ("SET lock_timeout = '400ms'", "SET lock_timeout = 0", "55P03"),
    ] {
        run(&mut holder, "BEGIN").await.expect("begin");
        run(&mut holder, "UPDATE t SET v = v + 1 WHERE id = 1").await.expect("hold");
        run(&mut c, set).await.expect("set");
        let e = run(&mut c, FORMS[0]).await.expect_err("written over a row being changed");
        assert_eq!(code(&e), expected, "{set}: {e}");
        run(&mut c, reset).await.expect("reset");
        run(&mut holder, "COMMIT").await.expect("commit");
        assert_eq!(run(&mut holder, "UPDATE t SET v = v + 1 WHERE id = 1").await.expect("free"), 1);
        assert_eq!(run(&mut c, FORMS[0]).await.expect("free"), 1);
    }
}

/// No key, no lock: it may be refused beside such a writer, and loses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_with_no_key_loses_no_increment() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("pool");
    pool.execute(AssertSqlSafe(format!("{TABLES}; {ROWS}; CREATE TABLE nk (id INT NOT NULL, v INT NOT NULL); INSERT INTO nk VALUES (1, 0)")))
        .await
        .expect("schema");
    let writer = Writer::start(&pool, &["UPDATE nk SET v = v + 1 WHERE id = 1"]);
    writer.started().await;
    let mut c = pool.acquire().await.expect("connection");
    let mut done = 0;
    for _ in 0..3 {
        match run(&mut c, "UPDATE nk SET v = v + extract(day FROM s.day)::int FROM step s WHERE s.id = nk.id").await {
            Ok(n) => done += n as i64,
            Err(e) => assert_eq!(code(&e), "40001", "{e}"),
        }
    }
    let rounds = writer.end().await;
    assert_eq!(value(&pool, "SELECT v::bigint FROM nk").await, rounds + done, "an increment was lost or doubled");
}
