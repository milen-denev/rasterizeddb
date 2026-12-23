//! Statements with thousands of terms, which are read in one pass: the
//! answers are PostgreSQL 18's. Each was read again from its start at every
//! term by some step.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    (server, client)
}

async fn rows(client: &Client, sql: &str) -> Vec<String> {
    let messages = client.simple_query(sql).await.unwrap_or_else(|e| panic!("{:.200}: {e:?}", sql));
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL")).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

fn joined(n: usize, between: &str, term: impl Fn(usize) -> String) -> String {
    (0..n).map(term).collect::<Vec<_>>().join(between)
}

#[tokio::test(flavor = "multi_thread")]
async fn thousands_of_terms_answer_as_a_few_do() {
    let (_server, client) = started().await;
    client
        .batch_execute("CREATE TABLE q (id INT, b TEXT); INSERT INTO q SELECT g, 'x' || g FROM generate_series(1, 50) g")
        .await
        .expect("setup");
    let values = joined(3000, ",", |i| format!("({i},'t{i} (')"));
    assert_eq!(rows(&client, &format!("SELECT count(*), sum(a), max(b) FROM (VALUES {values}) v(a, b)")).await, [
        "3000|4498500|t999 ("
    ]);
    assert_eq!(rows(&client, &format!("WITH v(a, b) AS (VALUES {values}) SELECT count(*), max(a) FROM v")).await, [
        "3000|2999"
    ]);
    let either = joined(1500, " OR ", |i| format!("(id = {i} AND b = 'x{}')", i - i % 2));
    assert_eq!(rows(&client, &format!("SELECT count(*), sum(id) FROM q WHERE {either}")).await, ["25|650"]);
    let whens = joined(1000, " ", |i| format!("WHEN {i} THEN {}", i * 2));
    assert_eq!(rows(&client, &format!("SELECT sum(CASE id {whens} ELSE 0 END) FROM q")).await, ["2550"]);
    let texts = joined(400, " || ", |i| format!("'{}'", i % 10));
    assert_eq!(rows(&client, &format!("SELECT max(length(b || {texts})), min(left(b || {texts}, 5)) FROM q")).await, [
        "403|x1001"
    ]);
    let ones = joined(400, " + ", |_| "1".to_string());
    assert_eq!(rows(&client, &format!("SELECT max(id + {ones} - id * 2) FROM q")).await, ["399"]);
    client.batch_execute(&format!("UPDATE q SET id = CASE id {whens} ELSE 0 END")).await.expect("update");
    assert_eq!(rows(&client, "SELECT min(id), max(id), sum(id) FROM q").await, ["2|100|2550"]);
}

/// What a chain of `||` is, from the types of what is joined so far.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_of_concatenations_keeps_its_types() {
    let (_server, client) = started().await;
    client
        .batch_execute(
            r#"CREATE TABLE lc (id INT, n NUMERIC(10,2), b BOOL, ts TIMESTAMP, y BYTEA, a INT[], j JSONB, t TEXT, x TEXT);
               INSERT INTO lc VALUES (1, 2.50, true, '2024-01-02 03:04:05', '\x0102', '{1,2}', '{"a":1}', 'é', NULL)"#,
        )
        .await
        .expect("setup");
    for (sql, expected) in [
        ("SELECT 'x' || n || '-' || b || '-' || ts || '-' || id * 2 FROM lc", "x2.50-true-2024-01-02 03:04:05-2"),
        (r"SELECT y || '\x03'::bytea || y FROM lc", r"\x0102030102"),
        ("SELECT t || y || 'z' FROM lc", r"é\x0102z"),
        ("SELECT a || 3 || a || '{9}' FROM lc", "{1,2,3,1,2,9}"),
        ("SELECT 0 || a || 3 FROM lc", "{0,1,2,3}"),
        (r#"SELECT j || '{"b":2}' || '{"a":3}' FROM lc"#, r#"{"a": 3, "b": 2}"#),
        ("SELECT t || j || '!' || id FROM lc", r#"é{"a": 1}!1"#),
        ("SELECT coalesce(t || x || 'z', 'none') FROM lc", "none"),
        ("SELECT '1' || 2 + 3 || 'k' FROM lc", "15k"),
        ("SELECT to_tsquery('simple','p') || to_tsquery('simple','q') || to_tsquery('simple','r')", "'p' | 'q' | 'r'"),
    ] {
        assert_eq!(rows(&client, sql).await, [expected], "{sql}");
    }
}
