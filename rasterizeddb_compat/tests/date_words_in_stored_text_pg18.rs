//! `'today'`, `'now'` and the like in a view, a prepared statement, a policy
//! and a trigger's condition are the constant they were when it was made; in
//! a function's body, the time of each call. Every expected answer is
//! PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn connect(server: &TestServer) -> Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn run(c: &Client, sql: &str) {
async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

const WORDS: &str = "today|now|yesterday|tomorrow";

#[tokio::test(flavor = "multi_thread")]
async fn a_views_date_words_are_constants() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(
        &c,
        "CREATE VIEW v1 AS SELECT 'today'::date d, 'now'::timestamptz n, date 'yesterday' y, 'tomorrow'::timestamp t, \
         timestamp 'now' n2, cast('tomorrow' AS date) t2, time 'now' x, 'now'::time z, ' Today '::date l, \
         'epoch'::timestamptz e, 'infinity'::timestamptz i",
    )
    .await;
    assert_eq!(rows(&c, &format!("SELECT lower(pg_get_viewdef('v1')) ~ '{WORDS}'")).await, ["f"]);
    run(&c, "CREATE TABLE s AS SELECT * FROM v1").await;
    run(&c, "SELECT pg_sleep(0.1)").await;
    assert_eq!(
        rows(
            &c,
            "SELECT v1.n = s.n, v1.n2 = s.n2, v1.x = s.x, v1.z = s.z, v1.d = s.d, v1.y = v1.d - 1, v1.t = v1.d + 1, v1.t2 = v1.d + 1, \
             v1.l = v1.d, v1.e, v1.i FROM v1, s"
        )
        .await,
        ["t|t|t|t|t|t|t|t|t|1970-01-01 00:00:00+00|infinity"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn words_compared_with_a_views_columns_are_constants() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE t (id int, d date, at timestamptz, note text)").await;
    run(&c, "INSERT INTO t VALUES (1, current_date, now(), 'today'), (2, current_date - 1, now() - interval '1 day', 'now')").await;
    run(
        &c,
        "CREATE VIEW v (id, d) AS SELECT x.id, x.d FROM t x WHERE x.d = 'today' AND 'yesterday' < x.d AND x.at <= 'now' \
         AND x.d IN ('today', 'epoch') AND x.d BETWEEN 'yesterday' AND 'tomorrow' AND x.d IS NOT DISTINCT FROM 'today' \
         AND coalesce(x.d, 'today') = x.d",
    )
    .await;
    assert_eq!(rows(&c, "SELECT id FROM v").await, ["1"]);
    assert_eq!(rows(&c, &format!("SELECT pg_get_viewdef('v') ~ '{WORDS}'")).await, ["f"]);
    // Made before this row, the view's `now` is before its time.
    run(&c, "SELECT pg_sleep(0.05)").await;
    run(&c, "INSERT INTO t VALUES (3, current_date, now(), 'x')").await;
    assert_eq!(rows(&c, "SELECT id FROM v").await, ["1"]);
    // A text column's `today` is a word.
    run(&c, "CREATE VIEW w AS SELECT id, 'now' AS said, 'today'::text AS u FROM t WHERE note = 'today'").await;
    assert_eq!(rows(&c, "SELECT * FROM w").await, ["1|now|today"]);

    run(&c, "PREPARE q AS SELECT count(*) FROM t WHERE at <= 'now'").await;
    assert_eq!(rows(&c, "EXECUTE q").await, ["3"]);
    run(&c, "SELECT pg_sleep(0.05)").await;
    run(&c, "INSERT INTO t VALUES (4, current_date, now(), 'x')").await;
    assert_eq!(rows(&c, "EXECUTE q").await, ["3"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_functions_date_words_are_read_at_each_call() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE FUNCTION fs() RETURNS timestamptz LANGUAGE sql AS $$ SELECT 'now'::timestamptz $$").await;
    run(&c, "CREATE FUNCTION fp() RETURNS timestamptz LANGUAGE plpgsql AS $$ DECLARE x timestamptz := 'now'; BEGIN RETURN x; END $$").await;
    run(&c, "CREATE TABLE r AS SELECT fs() a, fp() b").await;
    run(&c, "SELECT pg_sleep(0.05)").await;
    assert_eq!(rows(&c, "SELECT fs() = a, fp() = b FROM r").await, ["f|f"]);
}
