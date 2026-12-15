//! PostgreSQL 18's own answers to a few hundred one-line queries: its
//! functions, aggregates and the SQL forms around them.
//!
//! `pg18_answers.txt` holds each query, the answer `psql -At` printed for it
//! under `TimeZone = UTC` (a NULL as `~`, an error as `!` and its SQLSTATE),
//! and an empty line.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{NoTls, SimpleQueryMessage};

/// Queries answered differently on purpose, each with why.
const DIFFERENT: &[(&str, &str)] = &[];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_recorded_query_answers_as_postgresql_does() {
    let server = TestServer::start().await.expect("start");
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    client.batch_execute("SET TimeZone = 'UTC'").await.expect("time zone");

    let mut wrong = Vec::new();
    let mut asked = 0;
    for entry in include_str!("pg18_answers.txt").split("\n\n") {
        let Some((query, expected)) = entry.trim_end_matches('\n').split_once('\n') else {
            // A query that answers one empty string, or no row.
            let query = entry.trim();
            if !query.is_empty() {
                asked += 1;
                let got = ask(&client, query).await;
                if !got.is_empty() {
                    wrong.push(format!("{query}\n   got {got}\n  want (nothing)"));
                }
            }
            continue;
        };
        asked += 1;
        let got = ask(&client, query).await;
        let reads = |got: &str| match (expected.strip_prefix('!'), got.strip_prefix('!')) {
            (Some(code), Some(refusal)) => refusal.starts_with(code),
            _ => got == expected,
        };
        if !reads(&got) && !DIFFERENT.iter().any(|(q, _)| *q == query) {
            wrong.push(format!("{query}\n   got {got}\n  want {expected}"));
        }
    }
    assert!(asked > 350, "only {asked} queries were read from the file");
    assert!(wrong.is_empty(), "{} of {asked} differ:\n{}", wrong.len(), wrong.join("\n"));
}

async fn ask(client: &tokio_postgres::Client, query: &str) -> String {
    match client.simple_query(query).await {
        Err(e) => match e.as_db_error() {
            Some(db) => format!("!{} {}", db.code().code(), db.message()),
            None => format!("!connection: {e}"),
        },
        Ok(messages) => {
            let rows: Vec<String> = messages
                .iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(row) => {
                        Some((0..row.len()).map(|i| row.get(i).unwrap_or("~")).collect::<Vec<_>>().join("|"))
                    }
                    _ => None,
                })
                .collect();
            rows.join("\n").replace('\\', "\\\\").replace('\n', "\\n")
        }
    }
}
