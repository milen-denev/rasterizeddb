//! A value read from a document and cast, compared with a column of any
//! numeric type, indexed or not. Every expected answer is PostgreSQL 18's.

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

/// The count of the rows of `d` each condition holds for.
async fn counts(c: &Client, cases: &[(&str, u32)]) {
    let mut wrong = Vec::new();
    for (condition, expected) in cases {
        let sql = format!("SELECT count(*) FROM d WHERE {condition}");
        match c.simple_query(&sql).await {
            Err(e) => wrong.push(format!("{condition}: {e}")),
            Ok(_) => {
                let got = rows(c, &sql).await;
                if got != [expected.to_string()] {
                    wrong.push(format!("{condition}: {got:?}, not {expected}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const CASES: &[(&str, u32)] = &[
    ("(doc->>'n')::numeric = n", 20),
    ("n = (doc->>'n')::numeric", 20),
    ("b = (doc->>'n')::numeric", 20),
    ("s = (doc->>'n')::numeric", 20),
    ("f = (doc->>'n')::numeric", 20),
    ("m = (doc->>'n')::numeric", 20),
    ("n < (doc->>'h')::numeric", 8),
    ("n > (doc->>'h')::numeric", 12),
    ("(doc->>'h')::numeric > n", 8),
    ("(doc->>'n')::numeric <> n", 0),
    ("NOT ((doc->>'n')::numeric = n)", 0),
    ("((doc->>'n')::numeric) = n OR id = 1", 20),
    ("CAST(doc->>'n' AS numeric) = n", 20),
    ("(doc #>> '{n}')::numeric = n", 20),
    ("(doc->>'n')::numeric(5,1) = n", 20),
    ("(doc->>'n')::float8 = n", 20),
    ("(doc->>'h')::float8 < f", 12),
    ("(doc->>'n')::numeric::int = n", 20),
    ("n IN ((doc->>'n')::numeric, 77)", 20),
    ("(doc->>'n')::numeric IN (n, 77)", 20),
    ("n BETWEEN (doc->>'h')::numeric AND 3", 8),
    ("(doc->>'n')::numeric BETWEEN n AND n + 1", 20),
    ("n IS DISTINCT FROM (doc->>'n')::numeric", 0),
    // Beside the primary key.
    ("id = (doc->>'n')::numeric", 4),
    ("id < (doc->>'h')::numeric", 1),
    ("id >= ('{\"n\":\"3.5\"}'::jsonb->>'n')::numeric", 17),
    ("id = ('{\"n\":\"3.5\"}'::jsonb->>'n')::numeric", 0),
    // Beside constants, and a document as its text.
    ("(doc->>'n')::numeric = 3", 4),
    ("(doc->>'n')::numeric > 2", 8),
    ("(doc->>'n')::numeric BETWEEN 1 AND 2", 8),
    ("(doc->>'h')::numeric > (doc->>'n')::numeric", 8),
    ("(doc->'n')::text = '\"1\"'", 2),
    ("(doc->'h')::text::jsonb = '\"1.5\"'", 20),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_cast_document_value_beside_a_column_of_any_numeric_type() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE d (id int PRIMARY KEY, doc jsonb, n int, b bigint, s smallint, f float8, m numeric(10,2))").await;
    run(
        &c,
        "INSERT INTO d SELECT i, jsonb_build_object('n', (i % 5)::text || CASE WHEN i % 2 = 0 THEN '.0' ELSE '' END, 'h', '1.5'), \
         i % 5, i % 5, i % 5, i % 5, i % 5 FROM generate_series(1, 20) i",
    )
    .await;
    counts(&c, CASES).await;
    for column in ["n", "b", "s", "f", "m"] {
        run(&c, &format!("CREATE INDEX d_{column} ON d ({column})")).await;
    }
    counts(&c, CASES).await;
    run(&c, "CREATE INDEX d_doc ON d (((doc->>'n')::numeric))").await;
    counts(&c, CASES).await;

    run(&c, "UPDATE d SET f = 9 WHERE n = (doc->>'n')::numeric AND n = 3").await;
    run(&c, "DELETE FROM d WHERE (doc->>'n')::numeric = n AND n = 4").await;
    assert_eq!(rows(&c, "SELECT count(*), count(*) FILTER (WHERE f = 9) FROM d").await, ["16|4"]);
}
