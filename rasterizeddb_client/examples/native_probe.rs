//! Runs statements over the native protocol and prints what came back, one
//! line per answer: each row's values joined by `|`, `OK` for a statement
//! without rows, `ERR <message>` for an error (and carries on).
//!
//! ```text
//! RDB_ADDR=127.0.0.1:61170 RDB_USER=acme_admin RDB_PASSWORD=… RDB_DATABASE=acme \
//!   cargo run --example native_probe -- "SELECT 1" "TX:INSERT INTO t VALUES (1) ;; sleep=2000 ;; SELECT count(*) FROM t"
//! ```
//!
//! An argument `SIMPLE:a; b` is sent as one simple query on a session of
//! its own, as rdb_studio's editor sends a script.
//! An argument `TX:a ;; b ;; …` runs its parts in one transaction (a
//! `sleep=MS` part waits inside it) and commits; `sleep=MS` alone waits.
//! Without `RDB_USER` the login is trust.

use rasterizeddb_client::prelude::*;
use rasterizeddb_client::Login;

fn show(r: std::result::Result<Rows, Error>) {
    match r {
        Ok(rows) if rows.is_empty() => println!("OK"),
        Ok(rows) => {
            for row in rows.iter() {
                match row.values() {
                    Ok(v) => println!("{}", v.iter().map(|v| format!("{v:?}")).collect::<Vec<_>>().join("|")),
                    Err(e) => println!("ERR {e}"),
                }
            }
        }
        Err(e) => println!("ERR {e}"),
    }
}

fn sleep_of(s: &str) -> Option<u64> {
    s.trim().strip_prefix("sleep=").and_then(|v| v.parse().ok())
}

#[tokio::main]
async fn main() {
    let addr = std::env::var("RDB_ADDR").unwrap_or_else(|_| "127.0.0.1:61170".into());
    let login = match (std::env::var("RDB_USER"), std::env::var("RDB_PASSWORD")) {
        (Ok(u), Ok(p)) => Login::password(u, p),
        _ => Login::Trust,
    };
    let options = Options { login, database: std::env::var("RDB_DATABASE").ok(), ..Options::default() };
    let client = match Client::connect(&addr, options).await {
        Ok(c) => c,
        Err(e) => {
            println!("CONNECT ERR {e}");
            std::process::exit(1);
        }
    };
    for arg in std::env::args().skip(1) {
        if let Some(ms) = sleep_of(&arg) {
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            continue;
        }
        // `SIMPLE:a; b; …`: one simple-query request on a session of its
        // own, as rdb_studio's editor sends a script.
        if let Some(script) = arg.strip_prefix("SIMPLE:") {
            match client.simple_session().await {
                Ok(session) => match session.query_with(script, &rasterizeddb_client::SimpleOptions::default()).await {
                    Ok(answer) => {
                        for r in &answer.results {
                            println!("{r:?}");
                        }
                    }
                    Err(e) => println!("ERR {e}"),
                },
                Err(e) => println!("ERR {e}"),
            }
            continue;
        }
        let Some(body) = arg.strip_prefix("TX:") else {
            show(client.run(&arg).await);
            continue;
        };
        let tx = match client.begin().await {
            Ok(t) => t,
            Err(e) => {
                println!("ERR {e}");
                continue;
            }
        };
        for part in body.split(";;") {
            match sleep_of(part) {
                Some(ms) => tokio::time::sleep(std::time::Duration::from_millis(ms)).await,
                None => show(tx.run(part.trim()).await),
            }
        }
        match tx.commit().await {
            Ok(()) => println!("COMMIT"),
            Err(e) => println!("ERR {e}"),
        }
    }
}
