//! Window functions over every shape of frame, answered as PostgreSQL 18 does,
//! and in time that grows with the rows: each row's frame was copied and
//! folded whole, 27 seconds over 40,000 rows.
//!
//! `fixtures/window_frames.sql` holds one statement a line, and `.pg18` what
//! `psql -XAtq` prints for them there.

use rasterizeddb_compat::TestServer;
use std::time::{Duration, Instant};
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

const SCRIPT: &str = include_str!("fixtures/window_frames.sql");
const ANSWERS: &str = include_str!("fixtures/window_frames.pg18");

async fn connect(server: &TestServer) -> Client {
    let config: Config = server.url().parse().expect("a connection string");
    let (client, conn) = config.connect(NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn rows(client: &Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(row) => {
                    Some((0..row.len()).map(|i| row.get(i).unwrap_or("")).collect::<Vec<_>>().join("|"))
                }
                _ => None,
            })
            .collect(),
        Err(e) => panic!("{sql}: {e:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn frames_hold_the_rows_postgresql_puts_in_them() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&server).await;
    let mut want = ANSWERS.lines();
    let mut wrong = Vec::new();
    for sql in SCRIPT.lines().filter(|l| !l.trim().is_empty()) {
        let got = rows(&client, sql).await;
        let differing: Vec<String> = got
            .iter()
            .map(|g| (g, want.next().unwrap_or("nothing")))
            .filter(|(g, w)| g != w)
            .map(|(g, w)| format!("  got {g}\n want {w}"))
            .collect();
        if let Some(first) = differing.first() {
            let over = sql.split(" WINDOW ").nth(1).unwrap_or(sql);
            wrong.push(format!("{} of {} rows, {over}\n{first}", differing.len(), got.len()));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(want.next(), None, "PostgreSQL answered more rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_in_brackets_has_windows_of_its_own() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&server).await;
    rows(&client, "CREATE TABLE f (id int PRIMARY KEY, n int)").await;
    rows(&client, "INSERT INTO f SELECT i, i FROM generate_series(1, 5) i").await;
    for (sql, want) in [
        ("SELECT max(s) FROM (SELECT sum(n) OVER w AS s FROM f WINDOW w AS (ORDER BY id)) x", "15"),
        ("WITH x AS (SELECT sum(n) OVER w AS s FROM f WINDOW w AS (ORDER BY id)) SELECT min(s) FROM x", "1"),
        ("SELECT sum(s) OVER w FROM (SELECT sum(n) OVER w AS s FROM f WINDOW w AS (ORDER BY id DESC)) x WINDOW w AS (ORDER BY s) ORDER BY 1 LIMIT 1", "5"),
    ] {
        assert_eq!(rows(&client, sql).await, [want], "{sql}");
    }
    // An outer window is not a subquery's.
    let error = client
        .simple_query("SELECT sum(s) OVER w FROM (SELECT sum(n) OVER w AS s FROM f) x WINDOW w AS (ORDER BY s)")
        .await
        .expect_err("no window w in the subquery");
    assert!(error.code().is_some(), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_frame_does_not_cost_its_length_for_every_row() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&server).await;
    rows(&client, "CREATE TABLE f (id int PRIMARY KEY, n numeric)").await;
    rows(&client, "INSERT INTO f SELECT i, i % 97 FROM generate_series(1, 40000) i").await;
    for frame in [
        "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN 15000 PRECEDING AND 15000 FOLLOWING",
        "RANGE BETWEEN 15000 PRECEDING AND 15000 FOLLOWING",
        "GROUPS BETWEEN 15000 PRECEDING AND 15000 FOLLOWING",
    ] {
        let started = Instant::now();
        let got = rows(
            &client,
            &format!(
                "SELECT count(*), sum(s), sum(m) FROM (SELECT sum(n) OVER w AS s, max(n) OVER w AS m FROM f \
                 WINDOW w AS (ORDER BY id {frame})) x"
            ),
        )
        .await;
        assert!(got[0].starts_with("40000|"), "{got:?}");
        // A debug build on a busy machine; folding each frame took minutes.
        assert!(started.elapsed() < Duration::from_secs(20), "{frame}: {:?}", started.elapsed());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_frame_folded_for_each_row_stops_at_the_timeout() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&server).await;
    rows(&client, "CREATE TABLE f (id int PRIMARY KEY, n numeric)").await;
    rows(&client, "INSERT INTO f SELECT i, i % 97 FROM generate_series(1, 40000) i").await;
    rows(&client, "SET statement_timeout = 1000").await;
    let started = Instant::now();
    let error = client
        .simple_query(
            "SELECT sum(n) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
             EXCLUDE CURRENT ROW) FROM f",
        )
        .await
        .expect_err("a second is not enough");
    assert_eq!(error.code().map(|c| c.code()), Some("57014"), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subquery_run_for_every_outer_value_stops_at_the_timeout() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&server).await;
    rows(&client, "CREATE TABLE h (id int, m int)").await;
    rows(&client, "INSERT INTO h SELECT i, i % 3 FROM generate_series(1, 6000) i").await;
    rows(&client, "SET statement_timeout = 1000").await;
    let started = Instant::now();
    let error = client
        .simple_query("SELECT count(*) FROM h a WHERE EXISTS (SELECT 1 FROM h b WHERE b.m = a.m AND b.id > a.id + 50000)")
        .await
        .expect_err("a second is not enough");
    assert_eq!(error.code().map(|c| c.code()), Some("57014"), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
}
