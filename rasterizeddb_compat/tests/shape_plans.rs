//! Plans written for one statement shape each, and the rule they share: a
//! shape plan may only ever be faster. Every answer here is compared with the
//! ordinary plan's (the shape plan switched off), and each test also reads the
//! engine's count of how often the shape plan ran, since one that never runs
//! passes any comparison.
//!
//! - `ORDER BY … LIMIT` read from an index in the order asked for
//!   (`index::ordered`).
//! - A filter written with grouping parentheses, `WHERE (a = 1) AND (b = 2)`,
//!   learned as one without them is (`pgwire::text_template`).
//! - `DELETE` by a unique key under the shared write lock and its key's
//!   stripe (`Table::delete_rows_locked`).
//! - Index choice by estimated rows (`index::estimate`): which range is
//!   read, a second range narrowing the first, and an ordered walk chosen
//!   against fetching and sorting.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::core::index::ordered;
use rasterizeddb_core::core::row::table::{POINT_DELETES, set_point_deletes};
use rasterizeddb_core::pgwire::{TEXT_RUNS, set_text_shapes};
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection, Row};
use std::sync::atomic::Ordering;

/// Waits until `tables`' filters and indexes are ready. They are built, and
/// rebuilt after writes, in the background: until then a statement is
/// answered by a scan, with the same rows and none of the plan decisions
/// these tests count. A slow runner (two cores on CI) asked before they were
/// ready and failed "… were not read by their keys" / "did not narrow".
async fn indexes_ready(server: &TestServer, tables: &[&str]) {
    for table in tables {
        let t = server.database().table_for_tests(table).expect("the table");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !t.filters_ready().unwrap() || t.indexes().unwrap().is_some_and(|ix| !ix.is_ready()) {
            assert!(std::time::Instant::now() < deadline, "{table}: the filter or the indexes never became ready");
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
}

/// The switches and the counts are process-wide: one test at a time.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn render(row: &sqlx::postgres::PgRow) -> String {
    (0..row.len())
        .map(|i| {
            if let Ok(v) = row.try_get::<Option<i64>, _>(i) {
                return format!("{v:?}");
            }
            if let Ok(v) = row.try_get::<Option<i32>, _>(i) {
                return format!("{v:?}");
            }
            if let Ok(v) = row.try_get::<Option<String>, _>(i) {
                return format!("{v:?}");
            }
            "?".to_string()
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// The statement's rows as a simple query, or its error.
async fn simple(conn: &mut PgConnection, sql: &str) -> Result<Vec<String>, String> {
    sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .fetch_all(&mut *conn)
        .await
        .map(|rows| rows.iter().map(render).collect())
        .map_err(|e| e.to_string())
}

async fn run(conn: &mut PgConnection, sql: &str) {
    conn.execute(AssertSqlSafe(sql.to_string())).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> i64 {
        (self.next() % n) as i64
    }
    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[(self.next() % of.len() as u64) as usize]
    }
}

/// `ev`: an id, a group and a time that repeat a lot (ties), a nullable
/// column, and two indexes besides the key's: `(grp, ts)` and `(small)`.
async fn ordered_setup(conn: &mut PgConnection, rng: &mut Rng, rows: i64) {
    run(
        conn,
        "CREATE TABLE ev (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, ts BIGINT NOT NULL, small INT NOT NULL, \
         opt BIGINT, st TEXT NOT NULL)",
    )
    .await;
    run(conn, "CREATE INDEX ev_grp_ts ON ev (grp, ts)").await;
    run(conn, "CREATE INDEX ev_small ON ev (small)").await;
    run(conn, "CREATE INDEX ev_opt ON ev (opt)").await;
    run(conn, "CREATE INDEX ev_grp_st ON ev (grp, st)").await;
    for chunk in (1..=rows).collect::<Vec<_>>().chunks(500) {
        let values: Vec<String> = chunk
            .iter()
            .map(|i| {
                let id = if i % 11 == 0 { -i } else { *i };
                let opt = if rng.below(5) == 0 { "NULL".to_string() } else { (rng.below(100) - 50).to_string() };
                format!(
                    "({id}, {}, {}, {}, {opt}, '{}')",
                    rng.below(6),
                    rng.below(40) - 20,
                    rng.below(7) - 3,
                    rng.pick(&["a", "b", "c"])
                )
            })
            .collect();
        run(conn, &format!("INSERT INTO ev VALUES {}", values.join(", "))).await;
    }
}

fn ordered_statement(rng: &mut Rng, rows: i64) -> String {
    let mut conds: Vec<String> = Vec::new();
    for _ in 0..rng.below(4) {
        conds.push(match rng.below(11) {
            0 => format!("grp = {}", rng.below(7)),
            1 => format!("id > {}", rng.below(rows as u64 + 60) - 30),
            2 => format!("id <= {}", rng.below(rows as u64 + 60) - 30),
            3 => format!("ts > {}", rng.below(44) - 22),
            4 => format!("ts <= {}", rng.below(44) - 22),
            5 => format!("small = {}", rng.below(7) - 3),
            6 => format!("st = '{}'", rng.pick(&["a", "b", "c", "z"])),
            7 => rng.pick(&["opt IS NULL", "opt IS NOT NULL", "opt > 0"]).to_string(),
            8 => format!("(grp = {} OR small = {})", rng.below(6), rng.below(7) - 3),
            9 => format!("(grp = {})", rng.below(6)),
            _ => format!("ts = {}", rng.below(44) - 22),
        });
    }
    let filter = if conds.is_empty() { String::new() } else { format!(" WHERE {}", conds.join(" AND ")) };
    let first = rng.pick(&["id", "ts", "small", "grp", "opt", "st", "st", "opt"]);
    let mut keys = vec![format!("{first}{}", rng.pick(&["", " ASC", " DESC"]))];
    // Ending on the unique key makes the page one answer.
    if first != "id" {
        if rng.below(3) == 0 {
            keys.push(format!("{}{}", rng.pick(&["small", "ts", "grp"]), rng.pick(&["", " DESC"])));
        }
        keys.push(format!("id{}", rng.pick(&["", " DESC"])));
    }
    let limit = [1, 2, 3, 5, 10, 20, 64, 300, 5000][rng.below(9) as usize];
    let offset = if rng.below(4) == 0 { format!(" OFFSET {}", rng.below(25)) } else { String::new() };
    let columns = rng.pick(&["id, grp, ts, small, opt, st", "id", "*", "ts, id", "st, id, small"]);
    format!("SELECT {columns} FROM ev{filter} ORDER BY {} LIMIT {limit}{offset}", keys.join(", "))
}

/// Random ordered, limited reads over a table that is churned between
/// batches (keys moved by updates, rows deleted and added): each answered
/// with ordered windows off, then on, and the two answers equal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordered_window_answers_as_the_full_plan_does() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    // The learned parse is not what is under test, and a statement text is
    // never repeated here anyway.
    set_text_shapes(false);
    let mut rng = Rng(0x5EED_0F_0DE2);
    let rows = 3000;
    ordered_setup(&mut conn, &mut rng, rows).await;
    indexes_ready(&server, &["ev"]).await;

    let answered_before = ordered::ANSWERED.load(Ordering::Relaxed);
    let mut next_id = rows + 1;
    for round in 0..12 {
        // Churn: move keys, delete, add.
        for _ in 0..4 {
            let sql = match rng.below(7) {
                0 => format!("UPDATE ev SET ts = {} WHERE small = {} AND grp = {}", rng.below(40) - 20, rng.below(7) - 3, rng.below(6)),
                1 => format!("UPDATE ev SET grp = {} WHERE ts = {}", rng.below(6), rng.below(40) - 20),
                2 => format!("UPDATE ev SET small = {} WHERE ts = {}", rng.below(7) - 3, rng.below(40) - 20),
                3 => format!("DELETE FROM ev WHERE ts = {} AND small = {}", rng.below(40) - 20, rng.below(7) - 3),
                4 => {
                    let id = rng.below(rows as u64) + 1;
                    next_id += 1;
                    format!("UPDATE ev SET id = {} WHERE id = {id}", next_id + 100_000)
                }
                5 => format!("UPDATE ev SET opt = NULL WHERE small = {}", rng.below(7) - 3),
                _ => {
                    let values: Vec<String> = (0..40)
                        .map(|_| {
                            next_id += 1;
                            format!("({next_id}, {}, {}, {}, {}, 'a')", rng.below(6), rng.below(40) - 20, rng.below(7) - 3, rng.below(9))
                        })
                        .collect();
                    format!("INSERT INTO ev VALUES {}", values.join(", "))
                }
            };
            run(&mut conn, &sql).await;
        }
        for _ in 0..50 {
            let sql = ordered_statement(&mut rng, rows);
            ordered::set_enabled(false);
            let want = simple(&mut conn, &sql).await;
            ordered::set_enabled(true);
            let got = simple(&mut conn, &sql).await;
            assert_eq!(got, want, "round {round}: {sql}");
        }
    }
    let answered = ordered::ANSWERED.load(Ordering::Relaxed) - answered_before;
    assert!(answered > 100, "only {answered} statements were answered from a window");
    set_text_shapes(true);
}

/// The shapes a window must answer, each checked to have been answered from
/// one, and the ones it must leave to the full plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn which_statements_a_window_answers() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    ordered::set_enabled(true);
    let mut rng = Rng(77);
    ordered_setup(&mut conn, &mut rng, 2000).await;
    indexes_ready(&server, &["ev"]).await;

    let answered = || ordered::ANSWERED.load(Ordering::Relaxed);
    for (sql, from_a_window) in [
        // The key in order, either way, with and without a bound on it.
        ("SELECT id FROM ev ORDER BY id LIMIT 5", true),
        ("SELECT id FROM ev ORDER BY id DESC LIMIT 5", true),
        ("SELECT id, st FROM ev WHERE id > 700 ORDER BY id LIMIT 20", true),
        ("SELECT id FROM ev WHERE id <= 700 ORDER BY id DESC LIMIT 20 OFFSET 3", true),
        // A column fixed in front of the ordered one, in a composite index.
        ("SELECT id, ts FROM ev WHERE grp = 3 ORDER BY ts DESC, id LIMIT 10", true),
        ("SELECT id, ts FROM ev WHERE grp = 3 AND st <> 'a' ORDER BY ts, id LIMIT 10", true),
        // A filter no index reads leaves fewer rows than a first window
        // holds: answered from a larger one.
        ("SELECT id FROM ev WHERE st = 'c' ORDER BY id LIMIT 40", true),
        // A nullable key read upwards: its NULLs come last, after the page.
        ("SELECT id, opt FROM ev ORDER BY opt, id LIMIT 5", true),
        ("SELECT id, opt FROM ev WHERE opt > 10 ORDER BY opt, id LIMIT 30", true),
        // Text that ends an index, under what the clause fixes in front of it.
        ("SELECT id, st FROM ev WHERE grp = 4 ORDER BY st, id LIMIT 5", true),
        ("SELECT id, st FROM ev WHERE grp = 4 ORDER BY st DESC, id LIMIT 5", true),
        // A nullable key read downwards (its NULLs come first), text no
        // index ends with, a key no index leads with: the full plan.
        ("SELECT id, opt FROM ev ORDER BY opt DESC, id LIMIT 5", false),
        ("SELECT id FROM ev ORDER BY st, id LIMIT 5", false),
        ("SELECT id FROM ev ORDER BY ts, id LIMIT 5", false),
        // No limit; and another index naming the few rows outright.
        ("SELECT id FROM ev WHERE id > 1990 ORDER BY id", false),
        ("SELECT id FROM ev WHERE small = 2 AND grp = 1 AND ts = 3 ORDER BY id LIMIT 5", false),
    ] {
        ordered::set_enabled(false);
        let want = simple(&mut conn, sql).await;
        ordered::set_enabled(true);
        let before = answered();
        let got = simple(&mut conn, sql).await;
        assert_eq!(got, want, "{sql}");
        assert_eq!(answered() > before, from_a_window, "{sql}");
    }
    set_text_shapes(true);
}

/// A window is read under the statement's snapshot: a row another
/// transaction has not committed is no part of the page, and the page is
/// still whole (the rows after it move up).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_reads_the_statements_snapshot() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    let mut other = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    ordered::set_enabled(true);
    run(&mut conn, "CREATE TABLE q (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)").await;
    let values: Vec<String> = (1..=200).map(|i| format!("({}, {i})", i * 10)).collect();
    run(&mut conn, &format!("INSERT INTO q VALUES {}", values.join(", "))).await;

    run(&mut other, "BEGIN").await;
    // Uncommitted: three rows in front of the page, two of the page's deleted,
    // one moved out of it.
    run(&mut other, "INSERT INTO q VALUES (1, 0), (2, 0), (3, 0)").await;
    run(&mut other, "DELETE FROM q WHERE id IN (10, 30)").await;
    run(&mut other, "UPDATE q SET id = 5000 WHERE id = 20").await;

    let page = "SELECT id FROM q ORDER BY id LIMIT 5";
    let last = "SELECT id FROM q ORDER BY id DESC LIMIT 3";
    let was = simple(&mut conn, page).await.unwrap();
    assert_eq!(was, ["Some(10)", "Some(20)", "Some(30)", "Some(40)", "Some(50)"]);
    assert_eq!(simple(&mut conn, last).await.unwrap(), ["Some(2000)", "Some(1990)", "Some(1980)"]);
    // Its own transaction sees its own writes.
    assert_eq!(simple(&mut other, page).await.unwrap(), ["Some(1)", "Some(2)", "Some(3)", "Some(40)", "Some(50)"]);
    assert_eq!(simple(&mut other, last).await.unwrap(), ["Some(5000)", "Some(2000)", "Some(1990)"]);

    run(&mut other, "COMMIT").await;
    assert_eq!(simple(&mut conn, page).await.unwrap(), ["Some(1)", "Some(2)", "Some(3)", "Some(40)", "Some(50)"]);
    assert_eq!(simple(&mut conn, last).await.unwrap(), ["Some(5000)", "Some(2000)", "Some(1990)"]);
    set_text_shapes(true);
}

/// A filter whose conjuncts are each in parentheses, as a query builder
/// writes them, runs from a learned parse like the same filter without them,
/// and answers as the text path does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parenthesised_filter_is_learned() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE kt (store TEXT NOT NULL, id TEXT NOT NULL, n BIGINT NOT NULL, note TEXT, PRIMARY KEY (store, id))").await;
    let values: Vec<String> =
        (0..400).map(|i| format!("('s{}', 'r{i:05}', {i}, {})", i % 4, if i % 3 == 0 { "NULL".into() } else { format!("'n{i}'") })).collect();
    run(&mut conn, &format!("INSERT INTO kt VALUES {}", values.join(", "))).await;

    let shapes: [(&str, Vec<[&str; 2]>); 4] = [
        (
            "SELECT store, id, n, note FROM kt WHERE (store = $1) AND (id = $2) LIMIT 1",
            vec![["'s1'", "'r00001'"], ["'s3'", "'r00399'"], ["'s0'", "'r00008'"], ["'s2'", "'r00001'"], ["'s9'", "'r00001'"]],
        ),
        (
            "SELECT n FROM kt WHERE ((store = $1) AND (id = $2))",
            vec![["'s1'", "'r00005'"], ["'s2'", "'r00006'"], ["'s3'", "'r00007'"], ["'s3'", "'r00008'"]],
        ),
        (
            "SELECT id, n FROM kt WHERE (store = $1) AND NOT (n > $2) ORDER BY n LIMIT 4",
            vec![["'s1'", "40"], ["'s2'", "90"], ["'s0'", "7"], ["'s3'", "0"]],
        ),
        (
            "SELECT id FROM kt WHERE ( store = $1 ) AND ( n >= $2 ) ORDER BY n LIMIT 3",
            vec![["'s1'", "100"], ["'s2'", "390"], ["'s0'", "396"], ["'s3'", "1000"]],
        ),
    ];
    let statement = |shape: &str, values: &[&str; 2]| shape.replace("$2", values[1]).replace("$1", values[0]);
    for (shape, value_sets) in &shapes {
        set_text_shapes(false);
        let mut want = Vec::new();
        for values in value_sets {
            want.push(simple(&mut conn, &statement(shape, values)).await);
        }
        set_text_shapes(true);
        let before = TEXT_RUNS.load(Ordering::Relaxed);
        for _round in 0..3 {
            for (values, want) in value_sets.iter().zip(&want) {
                let sql = statement(shape, values);
                assert_eq!(&simple(&mut conn, &sql).await, want, "{sql}");
            }
        }
        assert!(TEXT_RUNS.load(Ordering::Relaxed) > before, "never ran from a learned parse: {shape}");
    }

    // As a prepared statement, values bound.
    let prepared = "SELECT n FROM kt WHERE (store = $1) AND (id = $2) LIMIT 1";
    for (store, id, n) in [("s1", "r00001", Some(1i64)), ("s2", "r00002", Some(2)), ("s3", "r00003", Some(3)), ("s3", "r00002", None), ("s0", "r00396", Some(396))] {
        let got: Option<i64> = sqlx::query_scalar(prepared).bind(store).bind(id).fetch_optional(&mut conn).await.expect("prepared");
        assert_eq!(got, n, "{store} {id}");
    }
}

/// What is in parentheses and is not the filter's grouping stays as it was:
/// run as text, answered as the text path answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_parentheses_keep_the_text_path() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE p (k BIGINT PRIMARY KEY, v BIGINT NOT NULL)").await;
    let values: Vec<String> = (1..=100).map(|i| format!("({i}, {})", i % 10)).collect();
    run(&mut conn, &format!("INSERT INTO p VALUES {}", values.join(", "))).await;
    for shape in [
        "SELECT k FROM p WHERE (k IN ($1, $2)) ORDER BY k",
        "SELECT k FROM p WHERE (v = $1) AND k IN (SELECT k FROM p WHERE k < $2) ORDER BY k",
        "SELECT k FROM p WHERE (k = abs($1)) AND (v < $2)",
    ] {
        let sets = [["3", "50"], ["7", "20"], ["9", "100"], ["2", "10"]];
        let statement = |values: &[&str; 2]| shape.replace("$2", values[1]).replace("$1", values[0]);
        set_text_shapes(false);
        let mut want = Vec::new();
        for values in &sets {
            want.push(simple(&mut conn, &statement(values)).await);
        }
        set_text_shapes(true);
        for _round in 0..3 {
            for (values, want) in sets.iter().zip(&want) {
                let sql = statement(values);
                assert_eq!(&simple(&mut conn, &sql).await, want, "{sql}");
            }
        }
    }
}

/// A delete by a unique key takes the point path and removes what the
/// ordinary delete removes: by the primary key, by another unique key, by a
/// composite key, with `RETURNING`, a key that matches nothing, in a block
/// that rolls back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_by_key_takes_the_point_path() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    let statements = [
        ("DELETE FROM u WHERE id = 5", true),
        ("DELETE FROM u WHERE email = 'e7'", true),
        ("DELETE FROM u WHERE id = 9 AND v > 100", true),
        ("DELETE FROM u WHERE id = 11 RETURNING id, email, v", true),
        ("DELETE FROM u WHERE id = 5", true),
        ("DELETE FROM u WHERE id = 999", true),
        ("DELETE FROM c WHERE a = 2 AND b = 3", true),
        ("DELETE FROM c WHERE (a = 4) AND (b = 1) RETURNING n", true),
        // Not a point: part of a key, a range, no unique key named.
        ("DELETE FROM c WHERE a = 1", false),
        ("DELETE FROM u WHERE id > 38", false),
        ("DELETE FROM u WHERE v = 20", false),
    ];
    let mut answers: Vec<Vec<Result<Vec<String>, String>>> = Vec::new();
    for point in [false, true] {
        set_point_deletes(point);
        run(&mut conn, "DROP TABLE IF EXISTS u").await;
        run(&mut conn, "DROP TABLE IF EXISTS c").await;
        run(&mut conn, "CREATE TABLE u (id BIGINT PRIMARY KEY, email TEXT NOT NULL UNIQUE, v BIGINT NOT NULL)").await;
        run(&mut conn, "CREATE TABLE c (a BIGINT NOT NULL, b BIGINT NOT NULL, n BIGINT, PRIMARY KEY (a, b))").await;
        let values: Vec<String> = (1..=40).map(|i| format!("({i}, 'e{i}', {})", i * 10)).collect();
        run(&mut conn, &format!("INSERT INTO u VALUES {}", values.join(", "))).await;
        let values: Vec<String> = (0..30).map(|i| format!("({}, {}, {i})", i / 5, i % 5)).collect();
        run(&mut conn, &format!("INSERT INTO c VALUES {}", values.join(", "))).await;

        let mut seen = Vec::new();
        for (sql, is_point) in statements {
            let before = POINT_DELETES.load(Ordering::Relaxed);
            seen.push(simple(&mut conn, sql).await);
            let ran = POINT_DELETES.load(Ordering::Relaxed) > before;
            assert_eq!(ran, point && is_point, "{sql} (point deletes {point})");
        }
        // A block that deletes by key and rolls back deletes nothing.
        run(&mut conn, "BEGIN").await;
        seen.push(simple(&mut conn, "DELETE FROM u WHERE id = 20").await);
        seen.push(simple(&mut conn, "SELECT COUNT(*) FROM u WHERE id = 20").await);
        run(&mut conn, "ROLLBACK").await;
        seen.push(simple(&mut conn, "SELECT id, email, v FROM u ORDER BY id").await);
        seen.push(simple(&mut conn, "SELECT a, b, n FROM c ORDER BY a, b").await);
        // The freed keys are free: both unique keys of a deleted row.
        seen.push(simple(&mut conn, "INSERT INTO u VALUES (5, 'e7', 1)").await);
        seen.push(simple(&mut conn, "SELECT id, email, v FROM u WHERE id = 5").await);
        answers.push(seen);
    }
    set_point_deletes(true);
    assert_eq!(answers[1], answers[0], "point deletes answered differently");
}

/// Deletes and updates of the same rows by two different keys, at once: each
/// row ends deleted or not, exactly as the statements reported, never both
/// and never twice. The rule a point statement rests on (every writer of a
/// row it can match needs a stripe it holds) is what this would break.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn point_deletes_and_updates_of_one_row_do_not_fork_it() {
    let _one = ONE_AT_A_TIME.lock().await;
    set_point_deletes(true);
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE f (id BIGINT PRIMARY KEY, email TEXT NOT NULL UNIQUE, v BIGINT NOT NULL)").await;
    let rows = 600i64;
    let values: Vec<String> = (1..=rows).map(|i| format!("({i}, 'e{i}', 0)")).collect();
    run(&mut conn, &format!("INSERT INTO f VALUES {}", values.join(", "))).await;

    let before = POINT_DELETES.load(Ordering::Relaxed);
    let url = server.url();
    let mut tasks = Vec::new();
    for worker in 0..8i64 {
        let url = url.clone();
        tasks.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.expect("connect");
            // (deleted, updated) as the statements reported them.
            let (mut deleted, mut updated) = (Vec::new(), 0u64);
            for i in 1..=rows {
                // Each row is deleted by two workers, one through each key,
                // and updated by two more, one through each key.
                let sql = match (i + worker) % 4 {
                    0 => format!("DELETE FROM f WHERE id = {i}"),
                    1 => format!("DELETE FROM f WHERE email = 'e{i}'"),
                    2 => format!("UPDATE f SET v = v + 1 WHERE id = {i}"),
                    _ => format!("UPDATE f SET v = v + 1 WHERE email = 'e{i}'"),
                };
                // A statement that lost a race for its row is replayed by
                // the server; one that still reports the conflict is sent
                // again, as an application would.
                let mut tries = 0;
                let done = loop {
                    match conn.execute(AssertSqlSafe(sql.clone())).await {
                        Ok(done) => break done,
                        Err(e) if tries < 50 && (e.to_string().contains("40001") || e.to_string().contains("serialize")) => {
                            tries += 1;
                        }
                        Err(e) => panic!("{sql}: {e}"),
                    }
                };
                if sql.starts_with("DELETE") {
                    if done.rows_affected() == 1 {
                        deleted.push(i);
                    }
                    assert!(done.rows_affected() <= 1, "{sql} deleted {}", done.rows_affected());
                } else {
                    updated += done.rows_affected();
                }
            }
            (deleted, updated)
        }));
    }
    let mut deleted = Vec::new();
    let mut updated = 0u64;
    let all = tokio::time::timeout(std::time::Duration::from_secs(240), futures_all(tasks)).await.expect("the workers stalled");
    for (d, u) in all {
        deleted.extend(d);
        updated += u;
    }
    deleted.sort_unstable();
    let once = deleted.len();
    deleted.dedup();
    assert_eq!(deleted.len(), once, "a row was reported deleted twice");
    assert_eq!(deleted.len() as i64, rows, "every row has two deletes aimed at it, so each goes exactly once");

    let left = simple(&mut conn, "SELECT COUNT(*) FROM f").await.unwrap();
    assert_eq!(left, ["Some(0)"], "rows left behind after every one was reported deleted");
    // Read past the indexes too: no version of any row survives.
    let left = simple(&mut conn, "SELECT COUNT(*) FROM f WHERE v >= 0").await.unwrap();
    assert_eq!(left, ["Some(0)"]);
    assert!(updated <= (rows * 4) as u64);
    assert!(POINT_DELETES.load(Ordering::Relaxed) > before, "no delete took the point path");
}

async fn futures_all<T: Send + 'static>(tasks: Vec<tokio::task::JoinHandle<T>>) -> Vec<T> {
    let mut out = Vec::new();
    for t in tasks {
        out.push(t.await.expect("a worker panicked"));
    }
    out
}

/// Deletes of different keys from many connections at once, each on the
/// point path: every named row goes and no other does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_point_deletes_leave_what_they_did_not_name() {
    let _one = ONE_AT_A_TIME.lock().await;
    set_point_deletes(true);
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE d (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)").await;
    let values: Vec<String> = (1..=1600).map(|i| format!("({i}, {i})")).collect();
    run(&mut conn, &format!("INSERT INTO d VALUES {}", values.join(", "))).await;
    let url = server.url();
    let mut tasks = Vec::new();
    for worker in 0..8i64 {
        let url = url.clone();
        tasks.push(tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.expect("connect");
            let mut n = 0u64;
            // Even ids of this worker's hundred-row slices.
            for i in (1..=1600i64).filter(|i| i % 8 == worker && i % 2 == 0) {
                n += conn.execute(AssertSqlSafe(format!("DELETE FROM d WHERE id = {i}"))).await.expect("delete").rows_affected();
            }
            n
        }));
    }
    let deleted: u64 = futures_all(tasks).await.into_iter().sum();
    assert_eq!(deleted, 800);
    let left = simple(&mut conn, "SELECT COUNT(*), MIN(id), MAX(id) FROM d").await.unwrap();
    // The odd ids are left: 800 of them, 1 to 1599.
    assert_eq!(left, ["Some(800)|Some(1)|Some(1599)"]);
    let odd = simple(&mut conn, "SELECT COUNT(*) FROM d WHERE id = 801").await.unwrap();
    assert_eq!(odd, ["Some(1)"]);
}

/// A filter holding a constant (`AND v >= 0`, `AND st <> 'gone'`) is learned
/// with the constant pinned, runs from its parse while the constant is the
/// one it was learned with, and answers as the text path does when another
/// comes in its place, the first time and every time after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_constant_in_a_filter_is_pinned_not_fatal() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE g (k BIGINT PRIMARY KEY, v BIGINT NOT NULL, st TEXT NOT NULL)").await;
    let values: Vec<String> = (1..=300).map(|i| format!("({i}, {}, '{}')", i % 20, ["new", "done", "gone"][(i % 3) as usize])).collect();
    run(&mut conn, &format!("INSERT INTO g VALUES {}", values.join(", "))).await;

    // (shape, the values of $1, the constants $2 takes in turn)
    let shapes: [(&str, [&str; 5], [&str; 3]); 4] = [
        ("SELECT k, v, st FROM g WHERE k = $1 AND v >= $2", ["5", "17", "250", "300", "999"], ["0", "10", "0"]),
        ("SELECT k, v FROM g WHERE k = $1 AND st <> $2", ["6", "18", "251", "299", "1"], ["'gone'", "'done'", "'gone'"]),
        ("SELECT k FROM g WHERE k >= $1 AND k < 290 AND v < $2 ORDER BY k LIMIT 5", ["5", "17", "250", "100", "280"], ["10", "3", "10"]),
        ("SELECT k FROM g WHERE (k = $1) AND (st = $2) LIMIT 1", ["3", "4", "6", "300", "150"], ["'new'", "'gone'", "'new'"]),
    ];
    for (shape, keys, constants) in &shapes {
        let statement = |key: &str, constant: &str| shape.replace("$2", constant).replace("$1", key);
        // The text path's answers for every pair.
        set_text_shapes(false);
        let mut want = Vec::new();
        for constant in constants {
            for key in keys {
                want.push(simple(&mut conn, &statement(key, constant)).await);
            }
        }
        set_text_shapes(true);
        let before = TEXT_RUNS.load(Ordering::Relaxed);
        for _round in 0..2 {
            let mut at = 0;
            for constant in constants {
                for key in keys {
                    let sql = statement(key, constant);
                    assert_eq!(simple(&mut conn, &sql).await, want[at], "{sql}");
                    at += 1;
                }
            }
        }
        let learned = TEXT_RUNS.load(Ordering::Relaxed) - before;
        // 30 executions; the first two teach, and each change of the constant
        // is watched once at most.
        assert!(learned >= 20, "{shape}: only {learned} of 30 ran from the learned parse");
    }
}

/// A lone `MIN` or `MAX` reads the one row that answers it, and answers as
/// the fold over every row does: over a whole table, under a filter, over
/// nothing, and never for a column that can be NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_extremum_reads_one_row() {
    use rasterizeddb_core::core::rql::executor::{EXTREMUM_ROWS, set_extremum_rows};
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    let mut rng = Rng(4242);
    ordered_setup(&mut conn, &mut rng, 1500).await;
    indexes_ready(&server, &["ev"]).await;
    run(&mut conn, "CREATE TABLE none (id BIGINT PRIMARY KEY, v INT NOT NULL)").await;
    run(&mut conn, "DELETE FROM ev WHERE id IN (1, 2, 3, 1500, 1499)").await;
    run(&mut conn, "UPDATE ev SET ts = 77 WHERE id = 700").await;

    for (sql, one_row) in [
        ("SELECT MIN(id) FROM ev", true),
        ("SELECT MAX(id) FROM ev", true),
        ("SELECT MAX(ts) FROM ev", true),
        ("SELECT MIN(ts) FROM ev WHERE grp = 2", true),
        ("SELECT MAX(ts) FROM ev WHERE grp = 2 AND st = 'b'", true),
        ("SELECT MAX(id) FROM ev WHERE id < 40", true),
        ("SELECT MIN(id) FROM ev WHERE id > 40 AND small = 1", true),
        ("SELECT MAX(small) AS top FROM ev WHERE st = 'zz'", true),
        ("SELECT MIN(id) FROM none", true),
        ("SELECT MAX(v) FROM none WHERE id > 5", true),
        // A column that can be NULL, a text column, two items, a group.
        ("SELECT MAX(opt) FROM ev", false),
        ("SELECT MIN(opt) FROM ev WHERE grp = 1", false),
        ("SELECT MIN(st) FROM ev", false),
        ("SELECT MIN(id), MAX(id) FROM ev", false),
        ("SELECT MAX(id), COUNT(*) FROM ev", false),
        ("SELECT grp, MAX(id) FROM ev GROUP BY grp ORDER BY grp", false),
        ("SELECT MAX(id) + 1 FROM ev", false),
        ("SELECT MAX(DISTINCT id) FROM ev", false),
    ] {
        set_extremum_rows(false);
        let want = simple(&mut conn, sql).await;
        set_extremum_rows(true);
        let before = EXTREMUM_ROWS.load(Ordering::Relaxed);
        let got = simple(&mut conn, sql).await;
        assert_eq!(got, want, "{sql}");
        assert_eq!(EXTREMUM_ROWS.load(Ordering::Relaxed) > before, one_row, "{sql}");
    }
    // The description is the fold's too: a prepared read of the value.
    let top: Option<i64> = sqlx::query_scalar("SELECT MAX(id) FROM ev WHERE id < $1").bind(40i64).fetch_one(&mut conn).await.expect("max");
    assert_eq!(top, Some(39));
    let none: Option<i64> = sqlx::query_scalar("SELECT MIN(id) FROM none").fetch_one(&mut conn).await.expect("min");
    assert_eq!(none, None);
    set_text_shapes(true);
}

/// A statement calling a function of its arguments alone (`upper`,
/// `COALESCE`) is learned, and answers as the text path does; a value may
/// still not be such a function's argument.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pure_function_does_not_keep_the_text_path() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE fx (k BIGINT PRIMARY KEY, s TEXT NOT NULL, n BIGINT, f DOUBLE PRECISION)").await;
    let values: Vec<String> =
        (1..=120).map(|i| format!("({i}, 'Name {i}', {}, {})", if i % 4 == 0 { "NULL".into() } else { (i - 60).to_string() }, i as f64 / 8.0)).collect();
    run(&mut conn, &format!("INSERT INTO fx VALUES {}", values.join(", "))).await;
    for (shape, learned) in [
        ("SELECT k, upper(s), lower(s), length(s) FROM fx WHERE k = $1", true),
        ("SELECT k, COALESCE(n, 0), abs(COALESCE(n, 0)) FROM fx WHERE k = $1", true),
        ("SELECT k, n * 2 + 1, round(f) FROM fx WHERE k = $1", true),
        ("SELECT k FROM fx WHERE k = abs($1)", false),
        ("SELECT k FROM fx WHERE upper(s) = $1", false),
    ] {
        let keys = ["3", "8", "60", "120", "121", "4"];
        let statement = |key: &str| shape.replace("$1", if shape.contains("upper(s) =") { "'NAME 7'" } else { key });
        set_text_shapes(false);
        let mut want = Vec::new();
        for key in keys {
            want.push(simple(&mut conn, &statement(key)).await);
        }
        set_text_shapes(true);
        let before = TEXT_RUNS.load(Ordering::Relaxed);
        for _round in 0..2 {
            for (key, want) in keys.iter().zip(&want) {
                let sql = statement(key);
                assert_eq!(&simple(&mut conn, &sql).await, want, "{sql}");
            }
        }
        assert_eq!(TEXT_RUNS.load(Ordering::Relaxed) > before, learned, "{shape}");
    }
}

/// `column IN ($1, $2, …)`, a plain list of values, runs from a learned
/// parse and answers as the list means: whatever order the values come in,
/// repeated, consecutive, some of them matching nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_in_list_is_learned() {
    use rasterizeddb_core::pgwire::PREPARED_RUNS;
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE il (k BIGINT PRIMARY KEY, v BIGINT NOT NULL, s TEXT NOT NULL)").await;
    let values: Vec<String> = (1..=100).map(|i| format!("({i}, {}, 'n{}')", i % 10, i % 25)).collect();
    run(&mut conn, &format!("INSERT INTO il VALUES {}", values.join(", "))).await;
    run(&mut conn, "CREATE TABLE ic (a TEXT NOT NULL, b BIGINT NOT NULL, n BIGINT, PRIMARY KEY (a, b))").await;
    let values: Vec<String> = (0..60).map(|i| format!("('t{}', {i}, {})", i % 3, i * 2)).collect();
    run(&mut conn, &format!("INSERT INTO ic VALUES {}", values.join(", "))).await;

    let before = PREPARED_RUNS.load(Ordering::Relaxed);
    // By the key: what comes back is the values that are keys, each once, in order.
    let sets: [[i64; 3]; 9] =
        [[1, 2, 3], [10, 20, 30], [4, 5, 6], [5, 5, 7], [99, 100, 101], [3, 1, 2], [0, 500, 77], [50, 50, 50], [8, 9, 10]];
    for _round in 0..2 {
        for set in sets {
            let got: Vec<i64> = sqlx::query_scalar("SELECT k FROM il WHERE k IN ($1, $2, $3) ORDER BY k")
                .bind(set[0])
                .bind(set[1])
                .bind(set[2])
                .fetch_all(&mut conn)
                .await
                .expect("in list");
            let mut want: Vec<i64> = set.iter().copied().filter(|k| (1..=100).contains(k)).collect();
            want.sort_unstable();
            want.dedup();
            assert_eq!(got, want, "{set:?}");
        }
    }
    // Beside another condition, and over a column that is no key.
    for (v, a, b) in [(3i64, 13i64, 24i64), (7, 7, 17), (0, 10, 11), (5, 4, 6), (9, 99, 9), (1, 1, 1)] {
        let got: Vec<i64> = sqlx::query_scalar("SELECT k FROM il WHERE v = $1 AND k IN ($2, $3) ORDER BY k")
            .bind(v)
            .bind(a)
            .bind(b)
            .fetch_all(&mut conn)
            .await
            .expect("in list");
        let mut want: Vec<i64> = [a, b].into_iter().filter(|k| (1..=100).contains(k) && k % 10 == v).collect();
        want.sort_unstable();
        want.dedup();
        assert_eq!(got, want, "v={v} in ({a}, {b})");
    }
    // Strings, and a composite key's last column.
    for (x, y) in [("n1", "n2"), ("n24", "n0"), ("zz", "n3"), ("n3", "n3"), ("n7", "N7"), ("n10", "n11")] {
        let got: Vec<i64> = sqlx::query_scalar("SELECT k FROM il WHERE s IN ($1, $2) ORDER BY k").bind(x).bind(y).fetch_all(&mut conn).await.expect("strings");
        let want: Vec<i64> = (1..=100i64).filter(|i| [x, y].contains(&format!("n{}", i % 25).as_str())).collect();
        assert_eq!(got, want, "{x} {y}");
    }
    for (a, b1, b2, b3) in [("t0", 0i64, 3i64, 4i64), ("t1", 1, 4, 5), ("t2", 2, 59, 60), ("t0", 9, 9, 12), ("t9", 0, 1, 2), ("t1", 7, 10, 13)] {
        let got: Vec<i64> = sqlx::query_scalar("SELECT n FROM ic WHERE a = $1 AND b IN ($2, $3, $4) ORDER BY b")
            .bind(a)
            .bind(b1)
            .bind(b2)
            .bind(b3)
            .fetch_all(&mut conn)
            .await
            .expect("composite");
        let mut keys: Vec<i64> = [b1, b2, b3].into_iter().filter(|b| (0..60).contains(b) && format!("t{}", b % 3) == a).collect();
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(got, keys.iter().map(|b| b * 2).collect::<Vec<_>>(), "{a} in ({b1}, {b2}, {b3})");
    }
    assert!(PREPARED_RUNS.load(Ordering::Relaxed) > before + 20, "the lists did not run from a learned parse");

    // What is not a plain list answers as it always did.
    let got: Vec<i64> = sqlx::query_scalar("SELECT k FROM il WHERE k < 6 AND k NOT IN ($1, $2) ORDER BY k").bind(2i64).bind(4i64).fetch_all(&mut conn).await.expect("not in");
    assert_eq!(got, [1, 3, 5]);
    for _ in 0..3 {
        let got: Vec<i64> = sqlx::query_scalar("SELECT k FROM il WHERE k IN ($1, 5) ORDER BY k").bind(2i64).fetch_all(&mut conn).await.expect("mixed");
        assert_eq!(got, [2, 5]);
    }
}

/// `WHERE b.id = 7 AND EXISTS (… o.bench_id = b.id)`: the pin of the outer
/// column goes into the subquery, and the statement answers as it does when
/// the subquery lists every value: for a row with matches, with none, a
/// missing row, `NOT EXISTS`, more conditions inside, text keys, and NULLs
/// in the inner column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pinned_exists_asks_for_one_row() {
    use rasterizeddb_core::core::rql::executor::{EXISTS_PINS, set_exists_pins};
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    run(&mut conn, "CREATE TABLE par (id BIGINT PRIMARY KEY, code TEXT NOT NULL, q BIGINT NOT NULL)").await;
    run(&mut conn, "CREATE TABLE chi (id BIGINT PRIMARY KEY, par_id BIGINT, par_code TEXT, amount BIGINT NOT NULL)").await;
    let values: Vec<String> = (1..=60).map(|i| format!("({i}, 'c{i}', {})", i % 5)).collect();
    run(&mut conn, &format!("INSERT INTO par VALUES {}", values.join(", "))).await;
    // Parents 1..=40 have children (several each for the low ones); some
    // children have no parent at all.
    let values: Vec<String> = (1..=300)
        .map(|i| {
            let p = i % 41;
            if p == 0 { format!("({i}, NULL, NULL, {i})") } else { format!("({i}, {p}, 'c{p}', {})", i % 7) }
        })
        .collect();
    run(&mut conn, &format!("INSERT INTO chi VALUES {}", values.join(", "))).await;

    let mut cases: Vec<(String, bool)> = Vec::new();
    for id in [1, 7, 40, 41, 55, 60, 61, 999] {
        for (shape, pinned) in [
            ("SELECT p.id, p.code FROM par p WHERE p.id = $ AND EXISTS (SELECT 1 FROM chi c WHERE c.par_id = p.id)", true),
            ("SELECT p.id FROM par p WHERE p.id = $ AND NOT EXISTS (SELECT 1 FROM chi c WHERE c.par_id = p.id)", true),
            ("SELECT p.id FROM par p WHERE EXISTS (SELECT 1 FROM chi c WHERE c.par_id = p.id AND c.amount > 4) AND p.id = $", true),
            ("SELECT p.id FROM par p WHERE (p.id = $) AND p.q >= 0 AND EXISTS (SELECT 1 FROM chi c WHERE p.id = c.par_id AND c.amount = 0)", true),
            ("SELECT p.id FROM par p WHERE p.code = 'c$' AND EXISTS (SELECT 1 FROM chi c WHERE c.par_code = p.code)", true),
            ("SELECT p.id FROM par p WHERE p.code = 'c$' AND NOT EXISTS (SELECT 1 FROM chi c WHERE c.par_code = p.code AND c.amount < 3)", true),
            // Not pinned: no equality, an OR, another column.
            ("SELECT p.id FROM par p WHERE p.id >= $ AND p.id < 45 AND EXISTS (SELECT 1 FROM chi c WHERE c.par_id = p.id) ORDER BY p.id", false),
            ("SELECT p.id FROM par p WHERE (p.id = $ OR p.id = 3) AND EXISTS (SELECT 1 FROM chi c WHERE c.par_id = p.id) ORDER BY p.id", false),
            ("SELECT p.id FROM par p WHERE p.q = 2 AND p.id < $ AND EXISTS (SELECT 1 FROM chi c WHERE c.par_id = p.id) ORDER BY p.id", false),
        ] {
            cases.push((shape.replace('$', &id.to_string()), pinned));
        }
    }
    for (sql, pinned) in &cases {
        set_exists_pins(false);
        let want = simple(&mut conn, sql).await;
        set_exists_pins(true);
        let before = EXISTS_PINS.load(Ordering::Relaxed);
        let got = simple(&mut conn, sql).await;
        assert_eq!(&got, &want, "{sql}");
        assert!(want.is_ok(), "{sql}: {want:?}");
        assert_eq!(EXISTS_PINS.load(Ordering::Relaxed) > before, *pinned, "{sql}");
    }
    // In an UPDATE and a DELETE too.
    for sql in [
        "UPDATE par SET q = q + 10 WHERE id = 5 AND EXISTS (SELECT 1 FROM chi c WHERE c.par_id = par.id)",
        "UPDATE par SET q = q + 10 WHERE id = 50 AND EXISTS (SELECT 1 FROM chi c WHERE c.par_id = par.id)",
        "DELETE FROM par WHERE id = 51 AND NOT EXISTS (SELECT 1 FROM chi c WHERE c.par_id = par.id)",
        "DELETE FROM par WHERE id = 6 AND NOT EXISTS (SELECT 1 FROM chi c WHERE c.par_id = par.id)",
    ] {
        run(&mut conn, sql).await;
    }
    assert_eq!(
        simple(&mut conn, "SELECT id, q FROM par WHERE id IN (5, 6, 50, 51) ORDER BY id").await.unwrap(),
        ["Some(5)|Some(10)", "Some(6)|Some(1)", "Some(50)|Some(0)"]
    );
    set_text_shapes(true);
}

/// Constants a nullable column is compared with (`AND paid = 0`), two of
/// one value in a statement, a plain `BETWEEN`: each learned, each answering
/// as the text path does; and a page filtered on a nullable column is read
/// from the index in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zeros_on_nullable_columns_and_between_are_learned() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE z (k BIGINT PRIMARY KEY, grp BIGINT NOT NULL, ts BIGINT NOT NULL, paid BIGINT, closed BIGINT, note TEXT)").await;
    run(&mut conn, "CREATE INDEX z_grp_ts ON z (grp, ts)").await;
    let values: Vec<String> = (1..=400)
        .map(|i| {
            let paid = match i % 5 { 0 => "NULL".to_string(), 1 | 2 => "0".to_string(), _ => (i * 3).to_string() };
            let closed = if i % 7 == 0 { "NULL" } else if i % 2 == 0 { "0" } else { "1" };
            format!("({i}, {}, {}, {paid}, {closed}, 'n{i}')", i % 4, 1000 - i)
        })
        .collect();
    run(&mut conn, &format!("INSERT INTO z VALUES {}", values.join(", "))).await;
    indexes_ready(&server, &["z"]).await;

    let shapes: [(&str, [[&str; 2]; 5]); 6] = [
        ("SELECT k, paid FROM z WHERE k = $1 AND paid = 0", [["1", ""], ["2", ""], ["3", ""], ["5", ""], ["401", ""]]),
        ("SELECT k FROM z WHERE k = $1 AND paid >= 0 AND closed = 0", [["2", ""], ["4", ""], ["6", ""], ["14", ""], ["7", ""]]),
        ("SELECT k FROM z WHERE k > $1 AND paid = 0 AND closed = 0 ORDER BY k LIMIT 4", [["0", ""], ["100", ""], ["390", ""], ["7", ""], ["400", ""]]),
        ("SELECT k FROM z WHERE k BETWEEN $1 AND $2 ORDER BY k", [["1", "4"], ["10", "12"], ["7", "7"], ["9", "3"], ["398", "500"]]),
        ("SELECT k FROM z WHERE (k BETWEEN $1 AND $2) AND paid = 0 ORDER BY k", [["1", "9"], ["10", "30"], ["50", "50"], ["90", "30"], ["396", "500"]]),
        ("SELECT k FROM z WHERE k NOT BETWEEN $1 AND $2 AND k < 12 ORDER BY k", [["1", "4"], ["3", "7"], ["0", "20"], ["5", "5"], ["11", "30"]]),
    ];
    for (i, (shape, sets)) in shapes.iter().enumerate() {
        let statement = |values: &[&str; 2]| shape.replace("$2", values[1]).replace("$1", values[0]);
        set_text_shapes(false);
        let mut want = Vec::new();
        for values in sets {
            want.push(simple(&mut conn, &statement(values)).await);
        }
        set_text_shapes(true);
        let before = TEXT_RUNS.load(Ordering::Relaxed);
        for _round in 0..3 {
            for (values, want) in sets.iter().zip(&want) {
                let sql = statement(values);
                assert_eq!(&simple(&mut conn, &sql).await, want, "{sql}");
            }
        }
        // All but the negated range run from a learned parse.
        assert_eq!(TEXT_RUNS.load(Ordering::Relaxed) > before, i != 5, "{shape}");
    }

    // A page under a filter on a nullable column: from the index, in order.
    set_text_shapes(false);
    for sql in [
        "SELECT k, ts FROM z WHERE grp = 1 AND paid = 0 ORDER BY ts LIMIT 5",
        "SELECT k, ts FROM z WHERE grp = 2 AND paid = 0 AND closed = 0 ORDER BY ts DESC LIMIT 5",
        "SELECT k, ts FROM z WHERE grp = 3 AND paid IS NULL ORDER BY ts LIMIT 3",
    ] {
        ordered::set_enabled(false);
        let want = simple(&mut conn, sql).await;
        ordered::set_enabled(true);
        let before = ordered::ANSWERED.load(Ordering::Relaxed);
        assert_eq!(simple(&mut conn, sql).await, want, "{sql}");
        assert!(ordered::ANSWERED.load(Ordering::Relaxed) > before, "{sql}");
    }
    set_text_shapes(true);
}

/// A keyset written as a row comparison starts the walk at its bound, and
/// answers as the full plan does on both sides of the bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_comparison_keyset_bounds_the_walk() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    let mut rng = Rng(909);
    ordered_setup(&mut conn, &mut rng, 2500).await;
    indexes_ready(&server, &["ev"]).await;
    for grp in 0..6 {
        for (ts, id) in [(-20, 0), (-3, 700), (0, -44), (5, 1200), (19, 2499), (25, 1)] {
            for sql in [
                format!("SELECT id, ts FROM ev WHERE grp = {grp} AND (ts, id) > ({ts}, {id}) ORDER BY ts, id LIMIT 7"),
                format!("SELECT id, ts FROM ev WHERE grp = {grp} AND (ts, id) < ({ts}, {id}) ORDER BY ts DESC, id DESC LIMIT 7"),
                format!("SELECT id, ts FROM ev WHERE grp = {grp} AND (ts, id) >= ({ts}, {id}) AND st <> 'b' ORDER BY ts, id LIMIT 4"),
            ] {
                ordered::set_enabled(false);
                let want = simple(&mut conn, &sql).await;
                ordered::set_enabled(true);
                assert_eq!(simple(&mut conn, &sql).await, want, "{sql}");
                assert!(want.is_ok(), "{sql}: {want:?}");
            }
        }
    }
    set_text_shapes(true);
}

/// An integer column compared with a number past sixty-four bits: a
/// comparison with a larger number, as in PostgreSQL. It was an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_integer_compares_with_a_literal_past_sixty_four_bits() {
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE w (id BIGINT PRIMARY KEY, i4 INT NOT NULL, i2 SMALLINT)").await;
    run(&mut conn, "INSERT INTO w VALUES (1, 10, 1), (2, 20, NULL), (3, 30, 3)").await;
    let huge = "99999999999999999999999";
    for (sql, want) in [
        (format!("SELECT id FROM w WHERE id = {huge} ORDER BY id"), vec![]),
        (format!("SELECT id FROM w WHERE id < {huge} ORDER BY id"), vec![1, 2, 3]),
        (format!("SELECT id FROM w WHERE id <> {huge} ORDER BY id"), vec![1, 2, 3]),
        (format!("SELECT id FROM w WHERE id >= {huge} ORDER BY id"), vec![]),
        (format!("SELECT id FROM w WHERE i4 = {huge} ORDER BY id"), vec![]),
        (format!("SELECT id FROM w WHERE i4 <= {huge} ORDER BY id"), vec![1, 2, 3]),
        (format!("SELECT id FROM w WHERE i2 < {huge} ORDER BY id"), vec![1, 3]),
        (format!("SELECT id FROM w WHERE i2 > {huge} ORDER BY id"), vec![]),
        (format!("SELECT id FROM w WHERE id = 2 AND i4 < {huge}"), vec![2]),
    ] {
        let got = simple(&mut conn, &sql).await;
        let want: Vec<String> = want.iter().map(|i: &i64| format!("Some({i})")).collect();
        assert_eq!(got, Ok(want), "{sql}");
    }
}

/// `LIMIT n` with no order, over more candidates than it needs: the rows it
/// returns are `n` of the rows the clause admits (or all of them when there
/// are fewer), each once, whether or not the lowest slots held enough.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unordered_limit_reads_its_lowest_candidates_first() {
    use rasterizeddb_core::core::row::table::{LIMIT_WINDOWS, set_limit_windows};
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    run(&mut conn, "CREATE TABLE lw (store TEXT NOT NULL, id BIGINT NOT NULL, st TEXT NOT NULL, v BIGINT, PRIMARY KEY (store, id))").await;
    // Two stores of 1500 rows; in `a` the rows that are 'rare' are its last
    // forty, so the lowest slots hold none of them.
    for store in ["a", "b"] {
        for chunk in (0..1500).collect::<Vec<i64>>().chunks(500) {
            let values: Vec<String> = chunk
                .iter()
                .map(|i| format!("('{store}', {i}, '{}', {})", if *i >= 1460 { "rare" } else if i % 3 == 0 { "x" } else { "y" }, i % 11))
                .collect();
            run(&mut conn, &format!("INSERT INTO lw VALUES {}", values.join(", "))).await;
        }
    }
    run(&mut conn, "DELETE FROM lw WHERE store = 'a' AND id < 10").await;

    for (clause, limit) in [
        ("store = 'a'", 1), ("store = 'a'", 5), ("store = 'a'", 100), ("store = 'a'", 5000),
        ("store = 'a' AND st = 'x'", 1), ("store = 'a' AND st = 'x'", 30),
        ("store = 'a' AND st = 'rare'", 1), ("store = 'a' AND st = 'rare'", 39), ("store = 'a' AND st = 'rare'", 41),
        ("store = 'a' AND st = 'none'", 3), ("store = 'b' AND v = 7", 2), ("store = 'zz'", 1),
    ] {
        let all: Vec<String> = simple(&mut conn, &format!("SELECT id FROM lw WHERE {clause} ORDER BY id")).await.unwrap();
        let want = all.len().min(limit);
        for on in [false, true] {
            set_limit_windows(on);
            let before = LIMIT_WINDOWS.load(Ordering::Relaxed);
            let got = simple(&mut conn, &format!("SELECT id FROM lw WHERE {clause} LIMIT {limit}")).await.unwrap();
            assert_eq!(got.len(), want, "{clause} LIMIT {limit} (windows {on})");
            let mut seen = got.clone();
            seen.sort();
            seen.dedup();
            assert_eq!(seen.len(), got.len(), "{clause} LIMIT {limit}: a row twice");
            assert!(got.iter().all(|id| all.contains(id)), "{clause} LIMIT {limit}: a row the clause does not admit");
            if !on {
                assert_eq!(LIMIT_WINDOWS.load(Ordering::Relaxed), before);
            }
        }
    }
    // The probe an application makes: one row of a store, from its first slots.
    set_limit_windows(true);
    let before = LIMIT_WINDOWS.load(Ordering::Relaxed);
    assert_eq!(simple(&mut conn, "SELECT 1 FROM lw WHERE store = 'b' LIMIT 1").await.unwrap().len(), 1);
    assert!(LIMIT_WINDOWS.load(Ordering::Relaxed) > before, "the probe was not answered from its first candidates");
    set_text_shapes(true);
}

/// A join's page ordered by its first relation's unique key reads that
/// relation a page at a time, and answers as the whole join does: with the
/// join dropping rows (so the page needs more of them), with an outer join,
/// an OFFSET, either direction, more keys, and for the statements that must
/// read the whole join.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joins_page_reads_its_first_relation_a_page_at_a_time() {
    use rasterizeddb_core::core::rql::executor::{JOIN_PAGES, set_join_pages};
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    run(&mut conn, "CREATE TABLE jo (id BIGINT PRIMARY KEY, item BIGINT NOT NULL, amount BIGINT NOT NULL, tag TEXT)").await;
    run(&mut conn, "CREATE TABLE ji (id BIGINT PRIMARY KEY, name TEXT NOT NULL, kind BIGINT NOT NULL)").await;
    // A key declared for the table, not on its column.
    run(&mut conn, "CREATE TABLE jt (id BIGINT NOT NULL, item BIGINT NOT NULL, PRIMARY KEY (id))").await;
    run(&mut conn, "INSERT INTO jt SELECT id, item FROM jo WHERE id <= 900").await;
    // 3000 orders; items 1..=200, of which only every tenth is of kind 7.
    for chunk in (1..=3000).collect::<Vec<i64>>().chunks(500) {
        let values: Vec<String> = chunk.iter().map(|i| format!("({i}, {}, {}, 't{}')", (i * 37) % 260 + 1, i % 13, i % 4)).collect();
        run(&mut conn, &format!("INSERT INTO jo VALUES {}", values.join(", "))).await;
    }
    let values: Vec<String> = (1..=200).map(|i| format!("({i}, 'item {i}', {})", if i % 10 == 0 { 7 } else { i % 5 })).collect();
    run(&mut conn, &format!("INSERT INTO ji VALUES {}", values.join(", "))).await;

    for (sql, paged) in [
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item WHERE o.id > 100 ORDER BY o.id LIMIT 10", true),
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item ORDER BY o.id DESC LIMIT 7", true),
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item ORDER BY o.id LIMIT 5 OFFSET 12", true),
        // The join keeps one row in thirty: the page needs many of them.
        ("SELECT o.id, i.kind FROM jo o JOIN ji i ON i.id = o.item WHERE i.kind = 7 ORDER BY o.id LIMIT 10", true),
        ("SELECT o.id, i.kind FROM jo o JOIN ji i ON i.id = o.item WHERE i.kind = 7 AND o.amount = 3 ORDER BY o.id DESC LIMIT 4", true),
        // Fewer rows in all than the page asks for.
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item WHERE o.id > 2990 ORDER BY o.id LIMIT 50", true),
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item WHERE i.kind = 99 ORDER BY o.id LIMIT 5", true),
        // An outer join keeps every first-relation row; more keys after the first.
        ("SELECT o.id, i.name FROM jo o LEFT JOIN ji i ON i.id = o.item WHERE o.id >= 40 ORDER BY o.id LIMIT 9", true),
        ("SELECT o.id, i.name, o.amount FROM jo o JOIN ji i ON i.id = o.item ORDER BY o.id, i.name LIMIT 6", true),
        ("SELECT t.id, i.name FROM jt t JOIN ji i ON i.id = t.item WHERE t.id > 5 ORDER BY t.id LIMIT 8", true),
        // The whole join: ordered by the other relation, by a column that
        // repeats, no limit, an aggregate, DISTINCT, the first relation on
        // the side an outer join pads.
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item ORDER BY i.id, o.id LIMIT 5", false),
        ("SELECT o.id, o.amount FROM jo o JOIN ji i ON i.id = o.item ORDER BY o.amount, o.id LIMIT 5", false),
        ("SELECT o.id FROM jo o JOIN ji i ON i.id = o.item WHERE o.id < 20 ORDER BY o.id", false),
        ("SELECT COUNT(*) FROM jo o JOIN ji i ON i.id = o.item WHERE o.id < 500", false),
        ("SELECT DISTINCT o.amount FROM jo o JOIN ji i ON i.id = o.item ORDER BY o.amount LIMIT 3", false),
        ("SELECT o.id, i.id FROM jo o RIGHT JOIN ji i ON i.id = o.item ORDER BY o.id LIMIT 5", false),
    ] {
        set_join_pages(false);
        let want = simple(&mut conn, sql).await;
        set_join_pages(true);
        let before = JOIN_PAGES.load(Ordering::Relaxed);
        let got = simple(&mut conn, sql).await;
        assert_eq!(got, want, "{sql}");
        assert!(want.is_ok(), "{sql}: {want:?}");
        assert_eq!(JOIN_PAGES.load(Ordering::Relaxed) > before, paged, "{sql}");
    }

    // An index names the few rows of the other relation: after one short page
    // the join is made whole, from those.
    run(&mut conn, "CREATE TABLE jk (id BIGINT PRIMARY KEY, kind BIGINT NOT NULL)").await;
    run(&mut conn, "INSERT INTO jk SELECT id, kind FROM ji").await;
    run(&mut conn, "CREATE INDEX jk_kind ON jk (kind)").await;
    for sql in [
        "SELECT o.id, i.kind FROM jo o JOIN jk i ON i.id = o.item WHERE i.kind = 7 ORDER BY o.id LIMIT 100",
        "SELECT o.id, i.kind FROM jo o JOIN jk i ON i.id = o.item WHERE i.kind = 99 ORDER BY o.id LIMIT 5",
    ] {
        set_join_pages(false);
        let want = simple(&mut conn, sql).await;
        set_join_pages(true);
        let before = JOIN_PAGES.load(Ordering::Relaxed);
        assert_eq!(simple(&mut conn, sql).await, want, "{sql}");
        assert!(want.is_ok(), "{sql}: {want:?}");
        assert_eq!(JOIN_PAGES.load(Ordering::Relaxed), before, "{sql}");
    }

    // In no order: any rows of the join, as many as are asked for.
    run(&mut conn, "CREATE TABLE jn (item BIGINT NOT NULL, note TEXT)").await;
    run(&mut conn, "INSERT INTO jn SELECT id, name FROM ji").await;
    run(&mut conn, "CREATE TABLE jf (id BIGINT PRIMARY KEY, item BIGINT NOT NULL)").await;
    run(&mut conn, "INSERT INTO jf SELECT id, 1000 + id FROM jo WHERE id <= 2990").await;
    run(&mut conn, "INSERT INTO jf SELECT id, id - 2990 FROM jo WHERE id > 2990").await;
    for (join, limit, rows, paged) in [
        ("SELECT o.id, i.name FROM jo o JOIN ji i ON i.id = o.item", "LIMIT 10", 10, true),
        ("SELECT o.id, i.kind FROM jo o JOIN ji i ON i.id = o.item WHERE o.amount = 3", "LIMIT 15 OFFSET 5", 15, true),
        ("SELECT o.id, i.kind FROM jo o JOIN ji i ON i.id = o.item WHERE o.amount = 99", "LIMIT 5", 0, true),
        // The condition on the other relation may keep one row of many: that
        // relation is read first, as in the whole join.
        ("SELECT o.id, i.kind FROM jo o JOIN ji i ON i.id = o.item WHERE i.kind = 7", "LIMIT 15 OFFSET 5", 15, false),
        ("SELECT o.id, i.kind FROM jo o CROSS JOIN ji i WHERE i.kind = 99", "LIMIT 5", 0, false),
        ("SELECT o.id, i.name || '!' AS n FROM jo o JOIN ji i ON i.id = o.item", "LIMIT 5", 5, false),
        // Two pages find no partner, and the join is made whole.
        ("SELECT f.id, i.name FROM jf f JOIN ji i ON i.id = f.item", "LIMIT 2", 2, false),
        ("SELECT o.id, n.note FROM jo o LEFT JOIN jn n ON n.item = o.item", "LIMIT 9", 9, true),
        ("SELECT o.id, n.note FROM jo o CROSS JOIN jn n WHERE o.id <= 50", "LIMIT 300", 300, true),
        // The other relation would be scanned again for each page.
        ("SELECT o.id, n.note FROM jo o JOIN jn n ON n.item = o.item", "LIMIT 9", 9, false),
    ] {
        set_join_pages(false);
        let all: std::collections::HashSet<String> = simple(&mut conn, join).await.unwrap().into_iter().collect();
        set_join_pages(true);
        let before = JOIN_PAGES.load(Ordering::Relaxed);
        let got = simple(&mut conn, &format!("{join} {limit}")).await.unwrap();
        assert_eq!(got.len(), rows, "{join} {limit}");
        assert!(got.iter().all(|row| all.contains(row)), "{join} {limit}: {got:?}");
        assert_eq!(got.iter().collect::<std::collections::HashSet<_>>().len(), rows, "{join} {limit}: a row twice");
        assert_eq!(JOIN_PAGES.load(Ordering::Relaxed) > before, paged, "{join} {limit}");
    }
    set_text_shapes(true);
}

/// Several indexes over one table, and statements each of which more than
/// one of them could answer. With estimates on, which index is read, whether
/// a second narrows the first and whether an `ORDER BY … LIMIT` walks an
/// index in order are all decided by estimated rows; the rows returned are
/// those returned with estimates off, and with ordered walks off as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_choice_by_estimate_changes_no_answer() {
    use rasterizeddb_core::core::index::estimate;
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    set_text_shapes(false);
    run(&mut conn, "CREATE TABLE ev (id BIGINT NOT NULL, account BIGINT NOT NULL, kind BIGINT NOT NULL, ts BIGINT NOT NULL, late BIGINT NOT NULL, amount BIGINT, PRIMARY KEY (id))").await;
    const ROWS: i64 = 20_000;
    for chunk in (0..ROWS).collect::<Vec<i64>>().chunks(2_000) {
        let values: Vec<String> = chunk
            .iter()
            .map(|i| format!("({i}, {}, {}, {}, {}, {})", i % 400, i % 10, (i * 7) % 20_011, i64::from(*i >= 19_000), i % 97))
            .collect();
        run(&mut conn, &format!("INSERT INTO ev VALUES {}", values.join(", "))).await;
    }
    for ddl in [
        "CREATE INDEX ev_account ON ev (account)",
        "CREATE INDEX ev_ts ON ev (ts)",
        "CREATE INDEX ev_kind_ts ON ev (kind, ts)",
        "CREATE INDEX ev_late ON ev (late)",
    ] {
        run(&mut conn, ddl).await;
    }
    // Versions the indexes still list and no reader sees, and rows moved.
    run(&mut conn, "DELETE FROM ev WHERE id % 53 = 0").await;
    run(&mut conn, "UPDATE ev SET account = account + 1 WHERE id % 41 = 0").await;
    run(&mut conn, "UPDATE ev SET amount = amount + 1 WHERE id % 17 = 0").await;
    indexes_ready(&server, &["ev"]).await;

    // Each statement under the three plans.
    async fn three_ways(conn: &mut PgConnection, sql: &str) -> Vec<String> {
        estimate::set_enabled(false);
        ordered::set_enabled(false);
        let plain = simple(conn, sql).await.unwrap();
        ordered::set_enabled(true);
        let unestimated = simple(conn, sql).await.unwrap();
        estimate::set_enabled(true);
        let estimated = simple(conn, sql).await.unwrap();
        assert_eq!(unestimated, plain, "{sql}: ordered walks change the answer");
        assert_eq!(estimated, plain, "{sql}: estimates change the answer");
        estimated
    }

    // What each decision is for, and that it is made.
    let counted = |counter: &'static std::sync::atomic::AtomicU64| counter.load(Ordering::Relaxed);
    // Two ranges, each a tenth of its index or less: one narrows the other.
    let before = counted(&estimate::INTERSECTED);
    let rows = three_ways(&mut conn, "SELECT id FROM ev WHERE account >= 10 AND account < 30 AND ts < 2000 ORDER BY id").await;
    assert!(!rows.is_empty());
    assert!(counted(&estimate::INTERSECTED) > before, "the second range did not narrow the first");
    // A long range beside a short one: the long one is not read.
    let before = counted(&estimate::SKIPPED);
    assert_eq!(three_ways(&mut conn, "SELECT id FROM ev WHERE account < 380 AND ts < 5 ORDER BY id").await.len(), 4);
    assert!(counted(&estimate::SKIPPED) > before, "the long range was read");
    // A tenth of the table by `kind`, wanted in `id` order, two rows: the
    // walk of the key finds them in its first rows.
    let before = (counted(&ordered::ESTIMATE_WALKED), counted(&ordered::ANSWERED));
    assert_eq!(three_ways(&mut conn, "SELECT id FROM ev WHERE kind = 3 ORDER BY id LIMIT 2").await, ["Some(3)", "Some(13)"]);
    assert!(counted(&ordered::ESTIMATE_WALKED) > before.0, "the walk was not chosen by estimate");
    assert!(counted(&ordered::ANSWERED) > before.1, "the walk did not answer");
    // Fifty rows by `account`, wanted in `id` order: fetching fifty beats
    // walking the key four hundred rows in.
    let before = counted(&ordered::ESTIMATE_DECLINED);
    assert_eq!(three_ways(&mut conn, "SELECT id FROM ev WHERE account = 7 ORDER BY id LIMIT 1").await, ["Some(7)"]);
    assert!(counted(&ordered::ESTIMATE_DECLINED) > before, "the walk was not declined by estimate");
    // The estimate's hope fails: every `late` row is at the far end of the
    // key. The walk comes up short and the ordinary plan answers.
    assert_eq!(
        three_ways(&mut conn, "SELECT id FROM ev WHERE late = 1 ORDER BY id LIMIT 3").await,
        ["Some(19000)", "Some(19001)", "Some(19002)"]
    );

    // An `OR` beside a long predicate: each branch is answered with the
    // predicate, from the index that is shortest for the two together.
    let before = counted(&estimate::DISTRIBUTED);
    let rows = three_ways(&mut conn, "SELECT id FROM ev WHERE kind = 3 AND (account = 3 OR account = 13) ORDER BY id").await;
    assert!(!rows.is_empty());
    assert!(counted(&estimate::DISTRIBUTED) > before, "the OR was not distributed");
    let before = counted(&estimate::DISTRIBUTED);
    let rows = three_ways(&mut conn, "SELECT id FROM ev WHERE kind IN (1, 4, 7) AND ts >= 100 AND ts < 700 ORDER BY id").await;
    assert!(!rows.is_empty());
    assert!(counted(&estimate::DISTRIBUTED) > before, "the IN list was not distributed over the range");
    // A list too long to distribute, and far shorter than the predicate
    // beside it: the list answers alone.
    let before = counted(&estimate::NESTED);
    let rows = three_ways(
        &mut conn,
        "SELECT id FROM ev WHERE kind = 3 AND account IN (3, 13, 23, 33, 43, 53, 63, 73, 83, 93, 103, 113, 123, 133, 143, 153, 163) ORDER BY id",
    )
    .await;
    assert!(!rows.is_empty());
    assert!(counted(&estimate::NESTED) > before, "the long list did not answer in place of the predicate");

    // A list on the column in front of the ordered one: a range for each
    // value, walked together in order.
    let before = (counted(&ordered::MERGED_WALKS), counted(&ordered::ANSWERED));
    let rows = three_ways(&mut conn, "SELECT id, ts FROM ev WHERE kind IN (2, 5, 2) ORDER BY ts, id LIMIT 7").await;
    assert_eq!(rows.len(), 7);
    let rows = three_ways(&mut conn, "SELECT id, ts FROM ev WHERE kind IN (8, 1) AND ts < 9000 ORDER BY ts DESC, id LIMIT 3").await;
    assert_eq!(rows.len(), 3);
    assert!(counted(&ordered::MERGED_WALKS) >= before.0 + 2, "the list was not walked as ranges");
    assert!(counted(&ordered::ANSWERED) >= before.1 + 2, "the merged walk did not answer");

    // And at random.
    let mut rng = Rng(0x00e5_71a7_e5u64);
    for _ in 0..200 {
        let mut terms: Vec<String> = Vec::new();
        if rng.below(3) != 0 {
            let lo = rng.below(400);
            match rng.below(3) {
                0 => terms.push(format!("account = {lo}")),
                _ => {
                    let span = if rng.below(2) == 0 { 30 } else { 400 };
                    terms.push(format!("account >= {lo} AND account < {}", lo + 1 + rng.below(span)));
                }
            }
        }
        if rng.below(3) != 0 {
            let lo = rng.below(20_011);
            let span = if rng.below(2) == 0 { 600 } else { 20_000 };
            terms.push(format!("ts >= {lo} AND ts < {}", lo + 1 + rng.below(span)));
        }
        if rng.below(3) == 0 {
            terms.push(format!("kind = {}", rng.below(10)));
        }
        if rng.below(6) == 0 {
            terms.push(format!("late = {}", rng.below(2)));
        }
        if rng.below(5) == 0 {
            terms.push(format!("amount < {}", rng.below(97)));
        }
        // An `OR`, or a list, beside whatever else there is.
        match rng.below(8) {
            0 => terms.push(format!("(account = {} OR account = {})", rng.below(400), rng.below(400))),
            1 => terms.push(format!("kind IN ({}, {})", rng.below(10), rng.below(10))),
            6 => terms.push(format!("kind IN ({}, {}, {})", rng.below(10), rng.below(12), rng.below(10))),
            2 => terms.push(format!("(ts < {} OR account = {})", rng.below(3_000), rng.below(400))),
            3 => {
                let n = 3 + rng.below(22);
                let list: Vec<String> = (0..n).map(|_| rng.below(420).to_string()).collect();
                terms.push(format!("account IN ({})", list.join(", ")));
            }
            4 => {
                let (a, b, c) = (rng.below(400), rng.below(20_011), rng.below(10));
                terms.push(format!("(account = {a} AND ts < {b} OR kind = {c} AND ts >= {b} AND ts < {})", b + 1 + rng.below(900)));
            }
            5 => terms.push(format!("(amount = {} OR account = {} OR ts = {})", rng.below(97), rng.below(400), rng.below(20_011))),
            _ => {}
        }
        if terms.is_empty() {
            terms.push(format!("id >= {}", rng.below(ROWS as u64)));
        }
        let order = ["id", "id DESC", "ts, id", "ts DESC, id", "account, id", "kind, ts, id"][rng.below(6) as usize];
        let limit = [1, 2, 5, 20, 200][rng.below(5) as usize];
        let sql = format!("SELECT id, account, ts FROM ev WHERE {} ORDER BY {order} LIMIT {limit}", terms.join(" AND "));
        three_ways(&mut conn, &sql).await;
        // The same rows, all of them, in key order.
        three_ways(&mut conn, &format!("SELECT id FROM ev WHERE {} ORDER BY id", terms.join(" AND "))).await;
    }
    set_text_shapes(true);
}

/// A join whose scanned relation holds more distinct keys than a term in
/// the other's clause is worth: the other relation is read through its
/// index by those keys. With the pushdown off, every relation is scanned by
/// its own predicate alone, and the rows are the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_reads_its_other_side_by_a_long_key_list() {
    use rasterizeddb_core::core::rql::join;
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE acct (id BIGINT NOT NULL, city BIGINT NOT NULL, active BIGINT NOT NULL, small INTEGER, PRIMARY KEY (id))").await;
    run(&mut conn, "CREATE TABLE moves (id BIGINT NOT NULL, acct BIGINT NOT NULL, ts BIGINT NOT NULL, kind BIGINT NOT NULL, opt BIGINT, PRIMARY KEY (id))").await;
    const ACCTS: i64 = 6_000;
    const MOVES: i64 = 24_000;
    for chunk in (1..=ACCTS).collect::<Vec<i64>>().chunks(2_000) {
        let values: Vec<String> = chunk.iter().map(|i| format!("({i}, {}, {}, {})", i % 40, i64::from(i % 3 != 0), i % 500)).collect();
        run(&mut conn, &format!("INSERT INTO acct VALUES {}", values.join(", "))).await;
    }
    for chunk in (1..=MOVES).collect::<Vec<i64>>().chunks(2_000) {
        // Some accounts no row of `acct` holds, and some keys that are NULL.
        let values: Vec<String> = chunk
            .iter()
            .map(|i| {
                let opt = if i % 11 == 0 { "NULL".to_string() } else { ((i * 13) % 7_000).to_string() };
                format!("({i}, {}, {}, {}, {opt})", (i * 31) % 6_500, (i * 7) % 24_007, i % 8)
            })
            .collect();
        run(&mut conn, &format!("INSERT INTO moves VALUES {}", values.join(", "))).await;
    }
    run(&mut conn, "CREATE INDEX moves_acct ON moves (acct)").await;
    run(&mut conn, "CREATE INDEX moves_ts ON moves (ts)").await;
    run(&mut conn, "CREATE INDEX moves_opt ON moves (opt)").await;
    run(&mut conn, "CREATE INDEX acct_city ON acct (city)").await;
    run(&mut conn, "CREATE INDEX acct_small ON acct (small)").await;
    // Versions the indexes still list and no reader sees, and keys moved.
    run(&mut conn, "DELETE FROM moves WHERE id % 37 = 0").await;
    run(&mut conn, "UPDATE moves SET acct = acct + 1 WHERE id % 29 = 0").await;
    run(&mut conn, "DELETE FROM acct WHERE id % 61 = 0").await;
    indexes_ready(&server, &["acct", "moves"]).await;

    async fn both_ways(conn: &mut PgConnection, sql: &str) -> Vec<String> {
        join::set_key_pushdown(false);
        let plain = simple(conn, sql).await;
        join::set_key_pushdown(true);
        let pushed = simple(conn, sql).await;
        let (plain, pushed) = (plain.unwrap(), pushed.unwrap());
        assert_eq!(pushed, plain, "{sql}: the key list changes the answer");
        pushed
    }

    // A range of `moves` holding some six hundred accounts, joined to each.
    let before = join::key_lists();
    let rows = both_ways(
        &mut conn,
        "SELECT m.id, a.city FROM moves m JOIN acct a ON a.id = m.acct WHERE m.ts >= 1000 AND m.ts < 1700 AND a.active = 1 ORDER BY m.id",
    )
    .await;
    assert!(rows.len() > 200, "{} rows", rows.len());
    assert!(join::key_lists() > before, "the accounts were not read by their keys");
    // The other way round: a city's accounts, and the moves an index lists
    // under them.
    let before = join::key_lists();
    let rows = both_ways(
        &mut conn,
        "SELECT a.id, COUNT(*) FROM acct a JOIN moves m ON m.acct = a.id WHERE a.city = 7 GROUP BY a.id ORDER BY a.id",
    )
    .await;
    assert!(rows.len() > 100, "{} rows", rows.len());
    assert!(join::key_lists() > before, "the moves were not read by their keys");

    let mut rng = Rng(0x10_1157_0f_4e75);
    for _ in 0..60 {
        let lo = rng.below(24_007);
        let span = [150, 600, 3_000, 30_000][rng.below(4) as usize];
        let moves_term = match rng.below(4) {
            0 => format!("m.ts >= {lo} AND m.ts < {}", lo + span),
            1 => format!("m.kind = {}", rng.below(8)),
            2 => format!("m.opt >= {} AND m.opt < {}", lo % 7_000, lo % 7_000 + span / 4),
            _ => format!("m.id > {}", rng.below(MOVES as u64)),
        };
        let acct_term = match rng.below(5) {
            0 => format!(" AND a.city = {}", rng.below(40)),
            1 => " AND a.active = 1".to_string(),
            2 => format!(" AND a.small < {}", rng.below(500)),
            3 => format!(" AND a.id < {}", rng.below(7_000)),
            _ => String::new(),
        };
        // The key the join is on: the primary key of one side, a nullable
        // column of the other, an INTEGER against a BIGINT.
        let (join_kind, on) = match rng.below(6) {
            0 => ("LEFT JOIN", "a.id = m.acct"),
            1 => ("JOIN", "a.id = m.opt"),
            2 => ("JOIN", "a.small = m.kind"),
            _ => ("JOIN", "a.id = m.acct"),
        };
        let (first, second) = if rng.below(2) == 0 { ("moves m", "acct a") } else { ("acct a", "moves m") };
        let sql = match rng.below(3) {
            0 => format!("SELECT COUNT(*), SUM(m.id), COUNT(a.id) FROM {first} {join_kind} {second} ON {on} WHERE {moves_term}{acct_term}"),
            1 => format!("SELECT a.city, COUNT(*) FROM {first} {join_kind} {second} ON {on} WHERE {moves_term}{acct_term} GROUP BY a.city ORDER BY a.city"),
            _ => format!("SELECT m.id, a.id, a.city FROM {first} {join_kind} {second} ON {on} WHERE {moves_term}{acct_term} ORDER BY m.id, a.id LIMIT 300"),
        };
        both_ways(&mut conn, &sql).await;
    }
}


/// A point read whose clause is its key's equalities is answered without a
/// scan (`Table::point_rows`), and as the scan answers it: for keys that
/// exist, that do not, that were updated (several versions under one key),
/// deleted and inserted again, a text key, a two-column key in either order,
/// a nullable column that is NULL, and a LIMIT. A clause that says more than
/// the key is not answered so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exact_key_read_answers_as_the_scan_does() {
    use rasterizeddb_core::core::row::table::{POINT_ROWS, set_point_rows};
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE pr (id BIGINT NOT NULL, code TEXT NOT NULL UNIQUE, name TEXT, qty BIGINT, PRIMARY KEY (id))").await;
    run(&mut conn, "CREATE TABLE pc (a BIGINT NOT NULL, b BIGINT NOT NULL, v BIGINT, PRIMARY KEY (a, b))").await;
    let values: Vec<String> = (1..=400)
        .map(|i| format!("({i}, 'c{i:04}', {}, {})", if i % 7 == 0 { "NULL".to_string() } else { format!("'n{i}'") }, if i % 5 == 0 { "NULL".to_string() } else { (i % 13).to_string() }))
        .collect();
    run(&mut conn, &format!("INSERT INTO pr VALUES {}", values.join(", "))).await;
    let values: Vec<String> = (0..300).map(|i| format!("({}, {}, {})", i / 10, i % 10, i)).collect();
    run(&mut conn, &format!("INSERT INTO pc VALUES {}", values.join(", "))).await;
    // Versions under one key, a key gone, a key gone and back, a key moved.
    for round in 0..3 {
        run(&mut conn, &format!("UPDATE pr SET qty = qty + {round} WHERE id < 40")).await;
    }
    run(&mut conn, "DELETE FROM pr WHERE id >= 100 AND id < 120").await;
    run(&mut conn, "INSERT INTO pr VALUES (105, 'c0105', 'back', 1)").await;
    run(&mut conn, "UPDATE pr SET id = 1000 + id WHERE id >= 200 AND id < 210").await;
    run(&mut conn, "UPDATE pc SET v = v + 1 WHERE a = 3").await;

    let mut rng = Rng(0x51ED_270B_19C3_A7D5);
    let mut answered = 0u64;
    for round in 0..260 {
        let id = match round % 6 {
            0 => 1 + rng.below(40),
            1 => 100 + rng.below(20),
            2 => 200 + rng.below(12),
            3 => 1200 + rng.below(12),
            4 => 5000 + rng.below(10),
            _ => 1 + rng.below(400),
        };
        let (a, b) = (rng.below(32), rng.below(11));
        let statements: [(String, bool); 9] = [
            (format!("SELECT id, code, name, qty FROM pr WHERE id = {id}"), true),
            (format!("SELECT name FROM pr WHERE id = {id}"), true),
            (format!("SELECT id FROM pr WHERE id = {id}"), true),
            (format!("SELECT qty, id FROM pr WHERE code = 'c{:04}'", id % 420), true),
            (format!("SELECT id, name FROM pr WHERE id = {id} LIMIT 1"), true),
            (format!("SELECT a, b, v FROM pc WHERE a = {a} AND b = {b}"), true),
            (format!("SELECT v FROM pc WHERE b = {b} AND a = {a}"), true),
            // More than the key: the clause is evaluated.
            (format!("SELECT id, qty FROM pr WHERE id = {id} AND qty > 3"), false),
            (format!("SELECT v FROM pc WHERE a = {a} AND b = {b} AND v > 100"), false),
        ];
        for (sql, exact) in &statements {
            set_point_rows(false);
            let scan = simple(&mut conn, sql).await;
            set_point_rows(true);
            let before = POINT_ROWS.load(Ordering::Relaxed);
            let point = simple(&mut conn, sql).await;
            let took = POINT_ROWS.load(Ordering::Relaxed) - before;
            assert_eq!(point, scan, "{sql}");
            if round % 4 == 0 {
                rasterizeddb_core::core::row::shaped::set_enabled(false);
                assert_eq!(simple(&mut conn, sql).await, scan, "{sql} (rows shaped after the read)");
                rasterizeddb_core::core::row::shaped::set_enabled(true);
            }
            if *exact {
                answered += took;
            } else {
                assert_eq!(took, 0, "{sql}: answered without its clause");
            }
        }
    }
    assert!(answered > 600, "exact key reads answered without a scan: {answered}");

    // The same through a prepared statement, the path a driver takes.
    for id in [1i64, 7, 35, 105, 110, 203, 1203, 399, 9999] {
        let mut answers = Vec::new();
        for on in [false, true] {
            set_point_rows(on);
            let rows = sqlx::query("SELECT id, code, name, qty FROM pr WHERE id = $1").bind(id).fetch_all(&mut conn).await.unwrap();
            answers.push(rows.iter().map(render).collect::<Vec<_>>());
        }
        assert_eq!(answers[0], answers[1], "prepared id = {id}");
    }
    set_point_rows(true);
}

/// A result's rows are written straight from the file's bytes
/// (`RowPointer::try_serialize_into`) and retyped for their NULLs cell by
/// cell (`row::extend_retyped`), and are the rows the decoding paths give:
/// with NULLs in every nullable column, empty strings, a sort key that is
/// not selected, a predicate on a column that is not selected, OFFSET and
/// LIMIT, and with the statements that still decode their rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_written_from_cells_are_the_decoded_rows() {
    use rasterizeddb_core::core::processor::concurrent_processor::set_direct_rows;
    use rasterizeddb_core::core::rql::executor::{ROW_RETRIMS, set_row_retrim};
    use rasterizeddb_core::core::row::shaped;
    let _one = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    run(&mut conn, "CREATE TABLE rc (id BIGINT NOT NULL, name TEXT, tag TEXT NOT NULL, qty BIGINT, small INTEGER, PRIMARY KEY (id))").await;
    for chunk in (1..=3000).collect::<Vec<i64>>().chunks(500) {
        let values: Vec<String> = chunk
            .iter()
            .map(|i| {
                let name = match i % 9 {
                    0 => "NULL".to_string(),
                    1 => "''".to_string(),
                    2 => format!("'{}'", "long ".repeat((i % 40) as usize + 30)),
                    _ => format!("'name-{i}'"),
                };
                let qty = if i % 4 == 0 { "NULL".to_string() } else { (i % 17).to_string() };
                let small = if i % 6 == 0 { "NULL".to_string() } else { (i % 5).to_string() };
                format!("({i}, {name}, 't{}', {qty}, {small})", i % 3)
            })
            .collect();
        run(&mut conn, &format!("INSERT INTO rc VALUES {}", values.join(", "))).await;
    }
    run(&mut conn, "CREATE INDEX rc_small ON rc (small)").await;
    run(&mut conn, "UPDATE rc SET name = NULL, qty = 0 WHERE id % 50 = 3").await;
    run(&mut conn, "DELETE FROM rc WHERE id % 71 = 0").await;
    indexes_ready(&server, &["rc"]).await;

    let mut rng = Rng(0xA5A5_1234_9E37_79B9);
    let before = ROW_RETRIMS.load(Ordering::Relaxed);
    let shaped_before = shaped::SHAPED.load(Ordering::Relaxed);
    for _ in 0..120 {
        let lo = 1 + rng.below(2900);
        let hi = lo + 1 + rng.below(300);
        let columns = rng.pick(&["id, name, tag, qty, small", "name", "qty, id", "small, name, qty", "id", "tag, name", "*"]);
        let clause = match rng.below(6) {
            0 => format!("id >= {lo} AND id < {hi}"),
            1 => format!("id >= {lo} AND id < {hi} AND qty IS NULL"),
            2 => format!("small = {} AND id < {hi}", rng.below(5)),
            3 => format!("id >= {lo} AND id < {hi} AND name IS NOT NULL AND qty > 3"),
            4 => format!("qty = {} AND id >= {lo}", rng.below(17)),
            _ => format!("id >= {lo} AND id < {hi} AND tag = 't1'"),
        };
        let tail = match rng.below(7) {
            0 => " ORDER BY id".to_string(),
            1 => format!(" ORDER BY id LIMIT {}", 1 + rng.below(40)),
            2 => format!(" ORDER BY id LIMIT {} OFFSET {}", 1 + rng.below(40), rng.below(30)),
            3 => format!(" ORDER BY qty, id OFFSET {}", rng.below(20)),
            4 => " ORDER BY id DESC".to_string(),
            _ => String::new(),
        };
        let distinct = if rng.below(9) == 0 { "DISTINCT " } else { "" };
        let sql = format!("SELECT {distinct}{columns} FROM rc WHERE {clause}{tail}");
        let mut answers = Vec::new();
        for (direct, retrim, shapes) in
            [(false, false, false), (true, true, true), (true, true, false), (true, false, true), (false, true, true), (false, true, false)]
        {
            set_direct_rows(direct);
            set_row_retrim(retrim);
            shaped::set_enabled(shapes);
            let mut got = simple(&mut conn, &sql).await;
            // Without an order the rows are a set.
            if !tail.contains("ORDER BY") && let Ok(rows) = got.as_mut() {
                rows.sort();
            }
            answers.push(got);
        }
        for other in &answers[1..] {
            assert_eq!(*other, answers[0], "{sql}");
        }
    }
    set_direct_rows(true);
    set_row_retrim(true);
    shaped::set_enabled(true);
    assert!(ROW_RETRIMS.load(Ordering::Relaxed) > before + 100, "results retyped from their cells");
    assert!(shaped::SHAPED.load(Ordering::Relaxed) > shaped_before + 100, "results shaped by their scan");
    // A NULL is a NULL and an empty string is not, on the cell paths alone.
    let rows = simple(&mut conn, "SELECT id, name, qty FROM rc WHERE id >= 9 AND id < 13 ORDER BY id").await.unwrap();
    assert_eq!(rows, vec!["Some(9)|None|Some(9)", "Some(10)|Some(\"\")|Some(10)", "Some(11)|Some(\"long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long long \")|Some(11)", "Some(12)|Some(\"name-12\")|None"]);
}
