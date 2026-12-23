//! `JOIN … USING` beside items of every kind, and queries inside a query that
//! read the row around it.
//!
//! Every answer here is PostgreSQL 18's, made by running the same text on it.

use rasterizeddb_compat::TestServer;

/// `sql` over the simple protocol: its rows as `a|b`, a NULL as `NULL`, or
/// `ERROR <sqlstate>` where it stops.
async fn answer(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len()).map(|i| row.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"),
                ),
                _ => None,
            })
            .collect(),
        Err(e) => {
            let _ = client.simple_query("ROLLBACK").await;
            match e.code() {
                Some(code) => vec![format!("ERROR {}", code.code())],
                None => panic!("{sql}: {e}"),
            }
        }
    }
}

async fn connected() -> (TestServer, tokio_postgres::Client) {
    let server = TestServer::start().await.expect("server");
    let (client, connection) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (server, client)
}

/// Each statement's answer beside PostgreSQL's, every difference shown.
async fn check(setup: &str, cases: &[(&str, &[&str])]) {
    let (_server, client) = connected().await;
    client.batch_execute(setup).await.expect("setup");
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = answer(&client, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n  got      {got:?}\n  expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `SELECT *` listed `id` of both sides, or the join was "missing its ON
/// condition".
#[tokio::test(flavor = "multi_thread")]
async fn using_lists_its_column_once_beside_any_item() {
    check(
        "CREATE TABLE a (id int, x int); CREATE TABLE b (id int, y int); CREATE TABLE c (id int, z int); INSERT INTO a VALUES (1,10); INSERT INTO b VALUES (1,100),(3,300); INSERT INTO c VALUES (1,7),(3,8)",
        &[
            (
                "SELECT * FROM (SELECT * FROM a) a, b JOIN c USING (id) ORDER BY 1,3",
                &["1|10|1|100|7", "1|10|3|300|8"],
            ),
            (
                "SELECT * FROM (SELECT id, x FROM a) q, b JOIN c USING (id) ORDER BY 1,3",
                &["1|10|1|100|7", "1|10|3|300|8"],
            ),
            (
                "SELECT * FROM b JOIN c USING (id), (SELECT * FROM a) q ORDER BY 1",
                &["1|100|7|1|10", "3|300|8|1|10"],
            ),
            (
                "SELECT * FROM (VALUES (1,2)) v(p,q), b JOIN c USING (id) ORDER BY 1,3",
                &["1|2|1|100|7", "1|2|3|300|8"],
            ),
            (
                "SELECT * FROM generate_series(1,2) g, b JOIN c USING (id) ORDER BY 1,2",
                &["1|1|100|7", "1|3|300|8", "2|1|100|7", "2|3|300|8"],
            ),
            (
                "WITH w AS (SELECT * FROM a) SELECT * FROM w, b JOIN c USING (id) ORDER BY 1,3",
                &["1|10|1|100|7", "1|10|3|300|8"],
            ),
            (
                "WITH w AS (SELECT * FROM a) SELECT * FROM w JOIN c USING (id)",
                &["1|10|7"],
            ),
            (
                "WITH w AS (SELECT * FROM a) SELECT id, x, z FROM w RIGHT JOIN c USING (id) ORDER BY id",
                &["1|10|7", "3|NULL|8"],
            ),
            (
                "WITH w AS (SELECT * FROM a), v AS (SELECT * FROM w JOIN b USING (id)) SELECT * FROM v NATURAL JOIN c",
                &["1|10|100|7"],
            ),
            (
                "WITH w AS (SELECT * FROM a) SELECT w.x FROM w w",
                &["10"],
            ),
            (
                "SELECT * FROM a, (b JOIN c USING (id)) ORDER BY 1,3",
                &["1|10|1|100|7", "1|10|3|300|8"],
            ),
            (
                "SELECT * FROM a, (b JOIN c ON b.id = c.id) ORDER BY 1,3",
                &["1|10|1|100|1|7", "1|10|3|300|3|8"],
            ),
            (
                "SELECT * FROM (SELECT * FROM a) a, b NATURAL JOIN c ORDER BY 1,3",
                &["1|10|1|100|7", "1|10|3|300|8"],
            ),
        ],
    )
    .await;
}

/// Taken for a query that reads nothing around it: "missing FROM-clause
/// entry for table t".
#[tokio::test(flavor = "multi_thread")]
async fn exists_and_in_over_a_derived_table_of_the_outer_row() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1,1),(2,2),(3,3); CREATE TABLE c (id int, tid int, m int); INSERT INTO c VALUES (1,1,5),(2,1,6),(3,2,7)",
        &[
            (
                "SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT m FROM c WHERE c.tid = t.id) w WHERE m > 5) ORDER BY 1",
                &["1", "2"],
            ),
            (
                "SELECT t.id FROM t WHERE EXISTS (WITH w AS (SELECT m FROM c WHERE c.tid = t.id) SELECT 1 FROM w WHERE m > 5) ORDER BY 1",
                &["1", "2"],
            ),
            (
                "SELECT t.id FROM t WHERE t.id IN (SELECT tid FROM (SELECT tid FROM c WHERE c.m > t.v) w) ORDER BY 1",
                &["1", "2"],
            ),
            (
                "SELECT t.id FROM t WHERE NOT EXISTS (SELECT 1 FROM (SELECT m FROM c WHERE c.tid = t.id) w) ORDER BY 1",
                &["3"],
            ),
            (
                "SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT t.m FROM c t WHERE t.tid = 2) w) ORDER BY 1",
                &["1", "2", "3"],
            ),
            (
                "BEGIN; DELETE FROM t WHERE EXISTS (SELECT 1 FROM (SELECT m FROM c WHERE c.tid = t.id) w); SELECT * FROM t ORDER BY id; ROLLBACK",
                &["3|3"],
            ),
        ],
    )
    .await;
}

/// In a LATERAL item, and where one definition reads another.
#[tokio::test(flavor = "multi_thread")]
async fn a_with_that_reads_the_outer_row() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1,1),(2,2),(3,3); CREATE TABLE c (id int, tid int, m int); INSERT INTO c VALUES (1,1,5),(2,1,6),(3,2,7)",
        &[
            (
                "SELECT t.id, (WITH w AS (SELECT m FROM c WHERE c.tid = t.id), x AS (SELECT max(m) q FROM w) SELECT q FROM x) FROM t ORDER BY 1",
                &["1|6", "2|7", "3|NULL"],
            ),
            (
                "SELECT t.id, x.s FROM t LEFT JOIN LATERAL (WITH w AS (SELECT m FROM c WHERE c.tid = t.id) SELECT m s FROM w) x ON true ORDER BY 1,2",
                &["1|5", "1|6", "2|7", "3|NULL"],
            ),
            (
                "SELECT t.id, x.s FROM t LEFT JOIN LATERAL (WITH w AS (SELECT sum(m) s FROM c WHERE c.tid = t.id) SELECT s FROM w) x ON true ORDER BY 1,2",
                &["1|11", "2|7", "3|NULL"],
            ),
            (
                "WITH w AS (SELECT m FROM c), x AS (SELECT max(m) q FROM w) SELECT q FROM x",
                &["7"],
            ),
            (
                "SELECT (WITH w AS (SELECT m FROM c), x AS (SELECT max(m) q FROM w) SELECT q FROM x)",
                &["7"],
            ),
        ],
    )
    .await;
}

/// "Table not found": the recursion was read as a table.
#[tokio::test(flavor = "multi_thread")]
async fn a_recursion_that_reads_the_outer_row() {
    check(
        "CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1,1),(2,2),(3,3); CREATE TABLE c (id int, tid int, m int); INSERT INTO c VALUES (1,1,5),(2,1,6),(3,2,7)",
        &[
            (
                "SELECT t.id, (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<t.v) SELECT sum(n) FROM r) FROM t ORDER BY 1",
                &["1|1", "2|3", "3|6"],
            ),
            (
                "SELECT t.id, (SELECT sum(n) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<t.v) SELECT n FROM r) q) FROM t ORDER BY 1",
                &["1|1", "2|3", "3|6"],
            ),
            (
                "SELECT t.id, x.s FROM t, LATERAL (WITH RECURSIVE r(n) AS (SELECT t.v UNION ALL SELECT n-1 FROM r WHERE n>1) SELECT sum(n) s FROM r) x ORDER BY 1",
                &["1|1", "2|3", "3|6"],
            ),
        ],
    )
    .await;
}

/// The column list was cut at it.
#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_name_may_hold_a_comma() {
    check(
        "CREATE TABLE q (id int PRIMARY KEY, \"sel,ect\" int)",
        &[
            (
                "INSERT INTO q (id, \"sel,ect\") VALUES (1,1),(2,NULL)",
                &[],
            ),
            (
                "INSERT INTO q VALUES (3,3)",
                &[],
            ),
            (
                "INSERT INTO q (id, \"sel,ect\") SELECT 4, 4",
                &[],
            ),
            (
                "SELECT * FROM q ORDER BY id",
                &["1|1", "2|NULL", "3|3", "4|4"],
            ),
        ],
    )
    .await;
}
