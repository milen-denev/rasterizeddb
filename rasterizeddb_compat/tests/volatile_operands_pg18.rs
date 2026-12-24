//! An operand whose every call is another value (`nextval`, `random`) in a
//! simple `CASE`, an `IN` list and a `BETWEEN` is computed as often as
//! PostgreSQL 18 computes it. Every expected answer is PostgreSQL 18's.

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
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Each statement, run once and in order, and its rows.
async fn in_turn(c: &Client, cases: &[(&str, &[&str])]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = rows(c, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_volatile_operand_is_computed_as_often_as_postgres_does() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for n in 1..=9 {
        run(&c, &format!("CREATE SEQUENCE s{n}")).await;
    }
    run(&c, "CREATE TABLE g (i int)").await;
    run(&c, "INSERT INTO g VALUES (1), (2), (3), (4), (5), (6)").await;
    in_turn(
        &c,
        &[
            (
                "SELECT i, CASE nextval('s1') WHEN 1 THEN 'a' WHEN 2 THEN 'b' WHEN 3 THEN 'c' ELSE 'z' END FROM g ORDER BY i",
                &["1|a", "2|b", "3|c", "4|z", "5|z", "6|z"],
            ),
            ("SELECT nextval('s1')", &["7"]),
            ("SELECT CASE nextval('s2') WHEN 5 THEN 'a' WHEN 6 THEN 'b' WHEN 7 THEN 'c' ELSE 'z' END", &["z"]),
            ("SELECT nextval('s2')", &["2"]),
            ("SELECT i FROM g WHERE nextval('s3') IN (2, 4, 6) ORDER BY i", &["2", "4", "6"]),
            ("SELECT nextval('s3')", &["7"]),
            // BETWEEN is two comparisons, the second made when the first holds.
            ("SELECT i FROM g WHERE nextval('s4') BETWEEN 2 AND 4 ORDER BY i", &["2"]),
            ("SELECT nextval('s4')", &["12"]),
            ("SELECT nextval('s5') BETWEEN 1 AND 1, nextval('s5') IN (5, 6, 2)", &["f|f"]),
            ("SELECT nextval('s5')", &["4"]),
            (
                "SELECT i, nextval('s6') NOT IN (1, 3), nextval('s6') NOT BETWEEN 3 AND 5 FROM g ORDER BY i",
                &["1|f|t", "2|f|f", "3|t|t", "4|t|t", "5|t|t", "6|t|t"],
            ),
            ("SELECT nextval('s6')", &["18"]),
            // Every item of a list is computed, past the first that matches too.
            ("SELECT 5 IN (nextval('s7'), nextval('s7'), 5, nextval('s7'))", &["t"]),
            ("SELECT nextval('s7')", &["4"]),
            ("SELECT 1 BETWEEN nextval('s8') AND nextval('s8')", &["t"]),
            ("SELECT nextval('s8')", &["3"]),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_volatile_case_operand_in_writes_joins_and_aggregates() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE SEQUENCE s").await;
    run(&c, "CREATE TABLE g (i int)").await;
    run(&c, "INSERT INTO g VALUES (1), (2), (3), (4), (5), (6)").await;
    run(&c, "CREATE TABLE w (a int, b text)").await;
    run(&c, "INSERT INTO w SELECT i, CASE nextval('s') WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'more' END FROM g").await;
    in_turn(
        &c,
        &[
            ("SELECT a, b FROM w ORDER BY 1", &["1|one", "2|two", "3|more", "4|more", "5|more", "6|more"]),
            ("SELECT nextval('s')", &["7"]),
        ],
    )
    .await;
    run(&c, "UPDATE w SET b = CASE nextval('s') WHEN 8 THEN 'x' WHEN 9 THEN 'y' WHEN 10 THEN 'z' ELSE 'n' END").await;
    in_turn(
        &c,
        &[
            ("SELECT nextval('s')", &["14"]),
            ("SELECT b, count(*) FROM w GROUP BY b ORDER BY b", &["n|3", "x|1", "y|1", "z|1"]),
            ("SELECT sum(CASE nextval('s') WHEN 15 THEN 1 WHEN 16 THEN 10 ELSE 100 END) FROM g", &["411"]),
            ("SELECT nextval('s')", &["21"]),
            (
                "SELECT g.i, CASE nextval('s') WHEN 22 THEN 'p' WHEN 23 THEN 'q' ELSE 'r' END FROM g JOIN w ON g.i = w.a ORDER BY 1",
                &["1|p", "2|q", "3|r", "4|r", "5|r", "6|r"],
            ),
            ("SELECT nextval('s')", &["28"]),
        ],
    )
    .await;
}

/// `random()` in a `CASE` that names every value it can have never takes the
/// `ELSE`, nor is such a value outside the list of them all.
#[tokio::test(flavor = "multi_thread")]
async fn random_is_one_value_in_a_case_and_a_list() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    in_turn(
        &c,
        &[
            (
                "SELECT count(*) FROM (SELECT CASE (random() * 3)::int WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' WHEN 3 THEN 'd' ELSE 'e' END v FROM generate_series(1, 2000)) x WHERE v = 'e'",
                &["0"],
            ),
            ("SELECT count(*) FROM generate_series(1, 2000) WHERE (random() * 3)::int NOT IN (0, 1, 2, 3)", &["0"]),
            ("SELECT count(*) FROM generate_series(1, 2000) WHERE ((random() * 3)::int)::text NOT IN ('0', '1', '2', '3')", &["0"]),
            ("SELECT count(*) FROM generate_series(1, 2000) WHERE random() BETWEEN 0 AND 1", &["2000"]),
        ],
    )
    .await;
}
