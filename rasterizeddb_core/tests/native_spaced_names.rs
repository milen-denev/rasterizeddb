//! A quoted name holding a space (`"Report Id"`) over the native protocol:
//! the statement text is stored with a stand-in for the space
//! (`sql_scan::spaced_identifiers`), and what the client is shown has the
//! space again. The native binary answer carries no column names, so there
//! the check is the values and the error text; the simple-query form carries
//! names, and they are the ones written. The same over pgwire is
//! `rasterizeddb_compat/tests/migration_statement_gaps.rs`.
//!
//! The server is the one `native_notices_timeouts.rs` runs. Every wait is
//! bounded, and the directory is a `TempDir`.

#![cfg(unix)]
// As the library and the server binary: proving this file's server future
// `Send` runs past the default 128 since the database gained the broker.
#![recursion_limit = "256"]

use std::future::Future;
use std::time::Duration;

use rastcp::server::TcpServerBuilder;
use rasterizeddb_client::{Client, Options, Param, SimpleResult};
use rasterizeddb_core::core::database::{Database, serve_native};
use rclite::Arc;

const TEST_LIMIT: Duration = Duration::from_secs(90);

/// The server's request timeout: how long a statement may run, and how long
/// a connection may sit idle.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

async fn bounded<F: Future>(test: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, test)
        .await
        .expect("the test wedged")
}

/// The server: its own thread and runtime, ended when this is dropped.
struct Harness {
    socket: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    // Last: removed once the server thread has ended.
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn start() -> Harness {
        let dir = tempfile::Builder::new()
            .prefix("rdb_n9a")
            .tempdir()
            .expect("a temp dir");
        let socket_path = dir.path().join("n.sock");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel::<()>();
        let path = socket_path.clone();
        let thread = std::thread::Builder::new()
            .name("native-9a-server".to_string())
            .stack_size(32 * 1024 * 1024)
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(4)
                    .thread_stack_size(32 * 1024 * 1024)
                    .enable_all()
                    .build()
                    .expect("server runtime");
                runtime.block_on(async move {
                    let database = Arc::new(Database::new(data.to_str().unwrap()).await);
                    let server = TcpServerBuilder::unix(&path)
                        .request_timeout(REQUEST_TIMEOUT)
                        .handler_timeout(None)
                        .build()
                        .await
                        .expect("the native socket binds");
                    let _ = bound_tx.send(());
                    tokio::select! {
                        _ = serve_native(&server, database.clone(), false) => {}
                        _ = shutdown_rx => {}
                    }
                });
                runtime.shutdown_timeout(Duration::from_secs(2));
            })
            .expect("the server thread");
        tokio::time::timeout(Duration::from_secs(30), bound_rx)
            .await
            .expect("the server started in time")
            .expect("the server thread bound its socket");
        Harness {
            socket: format!("unix:{}", socket_path.display()),
            shutdown: Some(shutdown),
            thread: Some(thread),
            _dir: dir,
        }
    }

    async fn client(&self) -> Client {
        Client::connect(
            &self.socket,
            Options {
                timeout: Some(Duration::from_secs(20)),
                ..Options::default()
            },
        )
        .await
        .expect("the client connects")
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_with_punctuation_is_a_name_over_the_native_protocol() {
    bounded(async {
        let harness = Harness::start().await;
        let client = harness.client().await;
        client.run(r#"CREATE TABLE "s.t" (id INT PRIMARY KEY, "a""b" TEXT, "a]b" INT)"#).await.expect("create");
        client.run(r#"INSERT INTO "s.t" (id, "a""b", "a]b") VALUES (1, 'r1', NULL), (2, 'r2', 7)"#).await.expect("insert");
        let rows = client
            .query(r#"SELECT "a""b", "a]b" FROM "s.t" WHERE "a]b" > $1"#, &[Param::I32(6)])
            .await
            .expect("select");
        assert_eq!(rows.len(), 1);
        let row = rows.get(0).expect("a row");
        assert_eq!((row.get_text(0).unwrap(), row.get_i32(1).unwrap()), ("r2", 7));
        let answer = client.simple_query(r#"SELECT * FROM "s.t" WHERE "a]b" IS NULL"#).await.expect("simple query");
        let SimpleResult::Rows { columns, rows, .. } = &answer.results[0] else { panic!("{answer:?}") };
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "a\"b", "a]b"]);
        assert_eq!(rows.len(), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spaced_name_is_a_name_over_the_native_protocol() {
    bounded(async {
        let harness = Harness::start().await;
        let client = harness.client().await;
        client
            .run(r#"CREATE TABLE rp (id INT PRIMARY KEY, "Report Id" TEXT, "Total Amount x" INT NOT NULL DEFAULT 0)"#)
            .await
            .expect("create");
        client
            .run(r#"INSERT INTO rp (id, "Report Id", "Total Amount x") VALUES (1, 'r1', 5), (2, 'r2', 7)"#)
            .await
            .expect("insert");

        // The binary answer: values by position.
        let rows = client
            .query(r#"SELECT "Report Id", "Total Amount x" FROM rp WHERE "Total Amount x" > $1 ORDER BY "Report Id""#, &[Param::I32(6)])
            .await
            .expect("select");
        assert_eq!(rows.len(), 1);
        let row = rows.get(0).expect("a row");
        assert_eq!((row.get_text(0).unwrap(), row.get_i32(1).unwrap()), ("r2", 7));

        let updated = client
            .execute(r#"UPDATE rp SET "Report Id" = $1 WHERE "Total Amount x" = $2"#, &[Param::Text("zz"), Param::I32(5)])
            .await
            .expect("update");
        assert_eq!(updated, 1);

        // An error names the column as it was written.
        client.run(r#"CREATE UNIQUE INDEX rp_u ON rp ("Total Amount x")"#).await.expect("index");
        let refused = client
            .run(r#"INSERT INTO rp (id, "Report Id", "Total Amount x") VALUES (3, 'q', 5)"#)
            .await
            .expect_err("a duplicate");
        let message = refused.to_string();
        assert!(message.contains("Total Amount x"), "{message}");
        assert!(!message.contains("_0x20_"), "{message}");
        let unknown = client.run(r#"SELECT "No Such" FROM rp"#).await.expect_err("no such column").to_string();
        assert!(!unknown.contains("_0x20_"), "{unknown}");

        // The simple-query form: names, and the catalogue's.
        let answer = client
            .simple_query(r#"SELECT "Report Id", "Total Amount x" AS "An Alias", * FROM rp ORDER BY id"#)
            .await
            .expect("simple query");
        let SimpleResult::Rows { columns, rows, .. } = &answer.results[0] else { panic!("{answer:?}") };
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["Report Id", "An Alias", "id", "Report Id", "Total Amount x"]);
        assert_eq!(rows[0][0].as_deref(), Some("zz"));
        let answer = client
            .simple_query("SELECT column_name FROM information_schema.columns WHERE table_name = 'rp' ORDER BY ordinal_position")
            .await
            .expect("catalogue");
        let SimpleResult::Rows { rows, .. } = &answer.results[0] else { panic!("{answer:?}") };
        let listed: Vec<&str> = rows.iter().map(|r| r[0].as_deref().unwrap_or("NULL")).collect();
        assert_eq!(listed, ["id", "Report Id", "Total Amount x"]);
    })
    .await;
}
