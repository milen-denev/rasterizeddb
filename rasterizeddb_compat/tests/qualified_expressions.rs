//! An expression over alias-qualified columns, in every place a query takes
//! one. What follows the last dot of `f.p * f.q` was taken for a column name,
//! so `sum(f.p * f.q)` answered `sum(q)` and `ORDER BY f.p * f.q` sorted by
//! `q`.
//!
//! `qualified_expressions.txt` holds each statement and PostgreSQL 18's
//! answer, as `pg18_answers.txt` does; they run in order on one table.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{NoTls, SimpleQueryMessage};

const SETUP: &str = "CREATE TABLE jf (id INT PRIMARY KEY, k INT, q INT, p NUMERIC(10,2));
    INSERT INTO jf SELECT g, g % 5, CASE WHEN g % 13 = 0 THEN NULL ELSE g % 3 END, g / 4.0 FROM generate_series(1, 40) g;
    CREATE TABLE jd (id INT PRIMARY KEY, n INT); INSERT INTO jd SELECT g, g % 3 FROM generate_series(0, 4) g;";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_qualified_expression_is_not_its_last_column() {
    let server = TestServer::start().await.expect("start");
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    client.batch_execute(SETUP).await.expect("setup");

    let mut wrong = Vec::new();
    let mut asked = 0;
    let recorded = include_str!("qualified_expressions.txt").replace("\r\n", "\n");
    for entry in recorded.split("\n\n") {
        let Some((query, expected)) = entry.trim_end_matches('\n').split_once('\n') else {
            panic!("no answer is recorded for {entry:?}");
        };
        asked += 1;
        let got = match client.simple_query(query).await {
            Err(e) => e.as_db_error().map_or_else(|| format!("!{e}"), |db| format!("!{} {}", db.code().code(), db.message())),
            Ok(messages) => messages
                .iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(row) => {
                        Some((0..row.len()).map(|i| row.get(i).unwrap_or("~")).collect::<Vec<_>>().join("|"))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\\n"),
        };
        if got != expected && !(expected.starts_with('!') && got.starts_with(expected)) {
            wrong.push(format!("{query}\n   got {got}\n  want {expected}"));
        }
    }
    assert!(asked > 60, "only {asked} statements were read from the file");
    assert!(wrong.is_empty(), "{} of {asked} differ:\n{}", wrong.len(), wrong.join("\n"));
}
