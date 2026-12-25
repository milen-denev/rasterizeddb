//! Writes that answered nothing, without an error: `UPDATE … FROM (SELECT …)
//! x` with an `EXISTS` comparing by anything but `=`. Every expectation is
//! PostgreSQL 18's (`docker run --rm postgres:18`).

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn started(setup: &[&str]) -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    for sql in setup {
        rows(&c, sql).await;
    }
    (server, c)
}

/// The rows, columns by `|` and rows by a space.
async fn rows(c: &Client, sql: &str) -> String {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

const TABLES: &[&str] = &[
    "CREATE TABLE t (id INT PRIMARY KEY, v INT, k CHAR(4))",
    "INSERT INTO t VALUES (1,0,'ab'),(2,0,'cd'),(3,0,'x')",
    "CREATE TABLE c (id INT PRIMARY KEY, m INT, vc VARCHAR(6))",
    "INSERT INTO c VALUES (1,1,'ab'),(2,1,'cd'),(3,1,'zz')",
    "CREATE TABLE hold (id INT PRIMARY KEY, v INT)",
    "INSERT INTO hold VALUES (1,7),(2,0),(3,5)",
];

/// In a block and outside one: the wire materialises the derived table and
/// takes the statement's snapshot, and the write runs under an id of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_derived_source_and_an_exists_that_compares_otherwise() {
    let (_server, c) = started(TABLES).await;
    let of = |condition: &str| {
        [
            format!("UPDATE t a SET v = 1 FROM (SELECT id, m FROM c) x WHERE a.id = x.id AND {condition}"),
            format!("WITH x AS (SELECT id, m FROM c) UPDATE t a SET v = 1 FROM x WHERE a.id = x.id AND {condition}"),
        ]
    };
    for (condition, want) in [
        ("EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > x.m)", "1 3"),
        ("EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > a.v)", "1 3"),
        ("NOT EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > x.m)", "2"),
        ("(a.v = 9 OR EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > x.m))", "1 3"),
        ("a.id IN (SELECT id FROM hold WHERE hold.v > x.m)", "1 3"),
    ] {
        for sql in of(condition) {
            rows(&c, &sql).await;
            assert_eq!(rows(&c, "SELECT id FROM t WHERE v = 1 ORDER BY id").await, want, "{sql}");
            rows(&c, "UPDATE t SET v = 0").await;
            rows(&c, "BEGIN").await;
            rows(&c, &sql).await;
            assert_eq!(rows(&c, "SELECT id FROM t WHERE v = 1 ORDER BY id").await, want, "in a block: {sql}");
            rows(&c, "ROLLBACK").await;
        }
    }
}
