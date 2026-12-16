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
    // A Windows checkout may end its lines with a carriage return.
    let recorded = include_str!("pg18_answers.txt").replace("\r\n", "\n");
    for entry in recorded.split("\n\n") {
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
            _ => got == expected || one_number(got, expected),
        };
        if !reads(&got) && !DIFFERENT.iter().any(|(q, _)| *q == query) {
            wrong.push(format!("{query}\n   got {got}\n  want {expected}"));
        }
    }
    assert!(asked > 350, "only {asked} queries were read from the file");
    assert!(wrong.is_empty(), "{} of {asked} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// Whether both are one floating-point number, apart by no more than the
/// last digits: `erf`, `gamma` and the rest are the platform's, and were
/// recorded on glibc.
fn one_number(got: &str, expected: &str) -> bool {
    if !expected.contains('.') || expected.len() < 12 {
        return false;
    }
    match (got.parse::<f64>(), expected.parse::<f64>()) {
        (Ok(a), Ok(b)) => (a - b).abs() <= b.abs() * 1e-14,
        _ => false,
    }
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
