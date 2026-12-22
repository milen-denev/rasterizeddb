//! What a driver that prepares its statements meets and a simple query does
//! not: describing `SELECT … WHERE id IN (SELECT … FOR UPDATE)` answered the
//! subquery with its row locks, in no transaction the block knew, and waited
//! for the block's own lock for ever. And `ORDER BY` a bound text or a
//! function's variable, and two spellings of one output column: refused
//! once as a constant and as ambiguous; PostgreSQL runs them.

use rasterizeddb_compat::TestServer;
use std::time::{Duration, Instant};
use tokio_postgres::Client;

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn run(c: &Client, sql: &str) {
    c.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()));
}

const BOUND: Duration = Duration::from_secs(8);

/// Prepared, described and run; the first column of each row.
async fn ids(c: &Client, sql: &str) -> Vec<i32> {
    let rows = tokio::time::timeout(BOUND, c.query(sql, &[]))
        .await
        .unwrap_or_else(|_| panic!("no answer: {sql}"))
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()));
    rows.iter().map(|r| r.get(0)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_does_not_wait_for_its_own_row() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE l (id int PRIMARY KEY, v int); INSERT INTO l VALUES (1, 3), (2, 2), (3, 1)").await;
    for before in ["UPDATE l SET v = v WHERE id = 1", "SELECT id FROM l WHERE id = 1 FOR UPDATE"] {
        for sql in [
            "SELECT id FROM l WHERE id IN (SELECT id FROM l ORDER BY id LIMIT 1 FOR UPDATE)",
            "SELECT id FROM l WHERE id = (SELECT id FROM l ORDER BY id LIMIT 1 FOR SHARE)",
            "SELECT id FROM l WHERE id = ANY (SELECT id FROM l ORDER BY id LIMIT 1 FOR NO KEY UPDATE)",
            "WITH q AS (SELECT id FROM l WHERE id = 1 FOR UPDATE) SELECT id FROM q",
        ] {
            run(&c, &format!("BEGIN; {before}")).await;
            let started = Instant::now();
            assert_eq!(ids(&c, sql).await, [1], "{sql}");
            assert!(started.elapsed() < Duration::from_secs(5), "{sql}: {:?}", started.elapsed());
            run(&c, "COMMIT").await;
        }
    }
    // The locks are the block's, and gone with its client.
    let other = client(&server).await;
    run(&other, "SET lock_timeout = '300ms'").await;
    run(&c, "BEGIN; UPDATE l SET v = 9 WHERE id = 1").await;
    assert_eq!(ids(&c, "SELECT id FROM l WHERE id IN (SELECT id FROM l WHERE id < 3 ORDER BY id FOR UPDATE) ORDER BY id").await, [1, 2]);
    let held = other.batch_execute("SELECT id FROM l WHERE id = 2 FOR UPDATE").await.expect_err("row 2 is locked");
    assert_eq!(held.code().map(|c| c.code()), Some("55P03"), "{held:?}");
    drop(c);
    run(&other, "SET lock_timeout = '5s'").await;
    run(&other, "UPDATE l SET v = 0 WHERE id IN (1, 2)").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_another_session_holds_is_waited_for_as_told() {
    let server = TestServer::start().await.expect("server");
    let (holder, c) = (client(&server).await, client(&server).await);
    run(&holder, "CREATE TABLE l (id int PRIMARY KEY, v int); INSERT INTO l VALUES (1, 3), (2, 2)").await;
    run(&holder, "BEGIN; UPDATE l SET v = 4 WHERE id = 1").await;
    let sql = "SELECT id FROM l WHERE id IN (SELECT id FROM l ORDER BY id LIMIT 1 FOR UPDATE)";
    // Described at once, whoever holds the row.
    let prepared = tokio::time::timeout(Duration::from_secs(3), c.prepare(sql)).await.expect("describe waits").expect("prepare");
    assert_eq!(prepared.columns().len(), 1);
    for (setting, code) in [("SET lock_timeout = '700ms'", "55P03"), ("SET lock_timeout = 0; SET statement_timeout = '700ms'", "57014")] {
        run(&c, setting).await;
        let started = Instant::now();
        let e = tokio::time::timeout(BOUND, c.query(&prepared, &[])).await.expect("no end").expect_err("held");
        assert_eq!(e.code().map(|c| c.code()), Some(code), "{e:?}");
        assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
    }
    run(&c, "SET statement_timeout = 0").await;
    run(&holder, "COMMIT").await;
    assert_eq!(ids(&c, sql).await, [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bound_text_or_a_variable_sorts_by_nothing() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE t (id int PRIMARY KEY, g text); INSERT INTO t VALUES (2, 'b'), (1, 'c'), (3, 'a')").await;
    for sql in ["SELECT id FROM t ORDER BY $1, id", "SELECT id FROM t ORDER BY $1::text, id"] {
        let rows = c.query(sql, &[&"g"]).await.unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()));
        assert_eq!(rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>(), [1, 2, 3], "{sql}");
    }
    run(&c, "PREPARE q (text) AS SELECT id FROM t ORDER BY $1, id; EXECUTE q('v')").await;
    run(
        &c,
        "CREATE FUNCTION f(o text) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN \
         PERFORM id FROM t ORDER BY o; SELECT id INTO r FROM t ORDER BY o, id LIMIT 1; RETURN r; END $$",
    )
    .await;
    assert_eq!(ids(&c, "SELECT f('v')").await, [1]);
    run(&c, "DO $$ DECLARE o text := 'g'; r int; BEGIN SELECT id INTO r FROM t ORDER BY o, id LIMIT 1; IF r <> 1 THEN RAISE EXCEPTION 'got %', r; END IF; END $$").await;
}

/// A PL/pgSQL function that writes, called by a client that prepares: its
/// column is described, and describing it writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_that_writes_is_described_and_not_run() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(
        &c,
        "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TABLE t (id int PRIMARY KEY, g text); \
         CREATE FUNCTION put(i int, o text) RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t VALUES (i, o); RETURN i * 10; END $$; \
         CREATE FUNCTION wipe() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DELETE FROM t; END $$; \
         CREATE FUNCTION feel() RETURNS mood LANGUAGE plpgsql AS $$ BEGIN PERFORM id FROM t; RETURN 'ok'; END $$",
    )
    .await;
    let prepared = c.prepare("SELECT put($1, $2)").await.expect("prepare");
    let described: Vec<_> = prepared.columns().iter().map(|c| (c.name().to_string(), c.type_().name().to_string())).collect();
    assert_eq!(described, [("put".to_string(), "int4".to_string())]);
    assert!(ids(&c, "SELECT id FROM t").await.is_empty(), "describing wrote a row");
    assert_eq!(ids(&c, "SELECT put(1, 'a')").await, [10]);
    assert_eq!(ids(&c, "SELECT put(2, 'b') + 1 AS n").await, [21]);
    assert_eq!(ids(&c, "SELECT id FROM t ORDER BY id").await, [1, 2]);
    assert_eq!(c.prepare("SELECT feel() AS m").await.expect("feel").columns().len(), 1);
    c.query("SELECT wipe()", &[]).await.expect("wipe");
    assert!(ids(&c, "SELECT id FROM t").await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn one_column_in_two_spellings_is_not_ambiguous() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1, 30), (2, 20), (3, 10)").await;
    for (sql, sorted) in [
        (r#"SELECT "public"."t"."id", "t"."id" FROM "public"."t" ORDER BY "id" DESC"#, [3, 2, 1]),
        (r#"SELECT "id", "public"."t"."id" FROM "public"."t" ORDER BY "id""#, [1, 2, 3]),
        ("SELECT v + 1 AS x, (v) + 1 AS x FROM t ORDER BY x", [11, 21, 31]),
        ("SELECT t.v + 1 AS x, v + (1) AS x FROM t GROUP BY v ORDER BY x", [11, 21, 31]),
    ] {
        assert_eq!(ids(&c, sql).await, sorted, "{sql}");
    }
    for sql in ["SELECT id AS x, v AS x FROM t ORDER BY x", r#"SELECT "t"."id" AS x, "public"."t"."v" AS x FROM t ORDER BY x"#, "SELECT (v) + 1 AS x, v + 2 AS x FROM t ORDER BY x"] {
        let e = c.simple_query(sql).await.expect_err(sql);
        assert_eq!(e.code().map(|c| c.code()), Some("42702"), "{sql}");
    }
}
