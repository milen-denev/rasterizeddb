//! PREVIEW: `LANGUAGE javascript` functions (`core::js`) over the native
//! protocol, with the answers the PostgreSQL wire gives
//! (`rasterizeddb_compat/tests/javascript_functions.rs`).
//!
//! A real native listener on a unix socket over an on-disk database, as
//! `native_notices_timeouts.rs` runs one. Every wait is bounded.

#![cfg(all(unix, feature = "js_functions"))]
#![recursion_limit = "256"]

use std::future::Future;
use std::time::Duration;

use rastcp::server::TcpServerBuilder;
use rasterizeddb_client::{Client, Executor, Options};
use rasterizeddb_core::core::database::{Database, serve_native};
use rclite::Arc;

const TEST_LIMIT: Duration = Duration::from_secs(120);

async fn bounded<F: Future>(test: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, test).await.expect("the test wedged")
}

struct Harness {
    socket: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn start() -> Harness {
        // This binary is no server: its JavaScript runs in workers of the one
        // Cargo built beside it.
        rasterizeddb_core::core::js::use_program(
            env!("CARGO_BIN_EXE_rasterizeddb_core").into(),
            vec![rasterizeddb_core::core::js::WORKER_ARGUMENT.into()],
        );
        let dir = tempfile::Builder::new().prefix("rdb_njs").tempdir().expect("a temp dir");
        let socket_path = dir.path().join("n.sock");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel::<()>();
        let path = socket_path.clone();
        let thread = std::thread::Builder::new()
            .name("native-js-server".to_string())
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
                        .request_timeout(Duration::from_secs(30))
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
        Harness { socket: format!("unix:{}", socket_path.display()), shutdown: Some(shutdown), thread: Some(thread), _dir: dir }
    }

    async fn client(&self) -> Client {
        Client::connect(&self.socket, Options { timeout: Some(Duration::from_secs(30)), ..Options::default() })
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

/// Each row's cells as text, joined by `|`; the statement casts to text
/// where the cell is not one.
async fn rows(client: &Client, sql: &str) -> Vec<String> {
    let answer = client.run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    answer
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|i| row.get_opt_text(i).unwrap_or_else(|e| panic!("{sql}: cell {i}: {e}")).unwrap_or("NULL").to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

async fn refused(client: &Client, sql: &str) -> String {
    match client.run(sql).await {
        Ok(_) => panic!("{sql}: ran"),
        Err(e) => e.to_string(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn javascript_functions_answer_over_native_as_over_pgwire() {
    bounded(async {
        let h = Harness::start().await;
        let c = h.client().await;
        c.run("SET CONFIG js.enabled = on").await.expect("enable");

        c.run("CREATE TABLE jt (id INT PRIMARY KEY, name TEXT, qty INT, price NUMERIC(10,2), doc JSONB)").await.expect("table");
        c.run(
            "INSERT INTO jt (id, name, qty, price, doc) VALUES \
             (1, 'widget', 3, 9.50, '{\"tags\": [\"a\", \"b\"]}'), \
             (2, 'gadget', 0, 100.00, '{\"tags\": []}'), \
             (3, NULL, 7, 0.25, NULL)",
        )
        .await
        .expect("rows");

        let made = c
            .run("CREATE FUNCTION label(n text, q int) RETURNS text LANGUAGE javascript AS $$ return (n ?? 'none') + ' x' + q $$")
            .await
            .expect("create");
        assert!(
            made.notices().iter().any(|n| n.message.contains("preview")),
            "the preview notice reaches a native client: {:?}",
            made.notices()
        );
        c.run("CREATE FUNCTION half(a int) RETURNS int LANGUAGE javascript AS 'return a / 2'").await.expect("half");
        c.run("CREATE FUNCTION tagcount(d jsonb) RETURNS int LANGUAGE javascript AS 'return d === null ? -1 : d.tags.length'")
            .await
            .expect("tagcount");
        c.run("CREATE FUNCTION total(p numeric, q int) RETURNS numeric LANGUAGE javascript AS 'return (Number(p) * q).toFixed(2)'")
            .await
            .expect("total");

        // In a select list, a filter and an ordering.
        assert_eq!(rows(&c, "SELECT label(name, qty) FROM jt ORDER BY id").await, ["widget x3", "gadget x0", "none x7"]);
        assert_eq!(rows(&c, "SELECT CAST(half(4) AS TEXT)").await, ["2"]);
        assert_eq!(rows(&c, "SELECT CAST(id AS TEXT) FROM jt WHERE tagcount(doc) = 2").await, ["1"]);
        assert_eq!(rows(&c, "SELECT CAST(id AS TEXT) FROM jt ORDER BY tagcount(doc) DESC, id").await, ["1", "2", "3"]);
        assert_eq!(rows(&c, "SELECT CAST(total(price, qty) AS TEXT) FROM jt ORDER BY id").await, ["28.50", "0.00", "1.75"]);
        // A native typed cell, not only its text.
        let answer = c.run("SELECT half(10)").await.expect("typed");
        assert_eq!(answer.get(0).expect("a row").get_i32(0).expect("an int"), 5);

        // In a write, and in a block.
        c.run("UPDATE jt SET name = label(name, qty) WHERE id = 2").await.expect("update");
        assert_eq!(rows(&c, "SELECT name FROM jt WHERE id = 2").await, ["gadget x0"]);
        let tx = c.begin().await.expect("begin");
        tx.run("INSERT INTO jt (id, name, qty) VALUES (4, label('in', half(8)), half(8))").await.expect("insert in a block");
        tx.commit().await.expect("commit");
        assert_eq!(rows(&c, "SELECT name FROM jt WHERE id = 4").await, ["in x4"]);

        // Errors name the function.
        c.run("CREATE FUNCTION boom(a int) RETURNS int LANGUAGE javascript AS 'throw new Error(\"no \" + a)'").await.expect("boom");
        let message = refused(&c, "SELECT boom(7)").await;
        assert!(message.contains("boom") && message.contains("no 7"), "{message}");
        // The connection answers after it.
        assert_eq!(rows(&c, "SELECT CAST(half(6) AS TEXT)").await, ["3"]);

        // STRICT, a set in FROM, a procedure and a trigger.
        c.run("CREATE FUNCTION sfn(a text) RETURNS text LANGUAGE javascript STRICT AS 'return a + \"!\"'").await.expect("strict");
        assert_eq!(rows(&c, "SELECT sfn(name) FROM jt WHERE id = 3").await, ["NULL"]);
        c.run("CREATE FUNCTION upto(n int) RETURNS SETOF int LANGUAGE javascript AS 'return Array.from({length: n}, (_, i) => i + 1)'")
            .await
            .expect("set");
        assert_eq!(rows(&c, "SELECT CAST(x AS TEXT) FROM upto(3) AS x").await, ["1", "2", "3"]);
        c.run("CREATE PROCEDURE jp(a int) LANGUAGE javascript AS 'if (a < 0) throw new Error(\"negative\")'").await.expect("procedure");
        c.run("CALL jp(1)").await.expect("call");
        let message = refused(&c, "CALL jp(-1)").await;
        assert!(message.contains("negative"), "{message}");
        c.run("CREATE TABLE tt (id INT PRIMARY KEY, v TEXT)").await.expect("trigger table");
        c.run("CREATE FUNCTION up() RETURNS trigger LANGUAGE javascript AS 'NEW.v = NEW.v.toUpperCase(); return NEW'").await.expect("trigger function");
        c.run("CREATE TRIGGER tt_up BEFORE INSERT ON tt FOR EACH ROW EXECUTE FUNCTION up()").await.expect("trigger");
        c.run("INSERT INTO tt (id, v) VALUES (1, 'a')").await.expect("triggered insert");
        assert_eq!(rows(&c, "SELECT v FROM tt").await, ["A"]);

        // The internal call written by hand is refused: its source is no
        // function's.
        let message = refused(&c, "SELECT __rdb_js('i:', '660a0a72657475726e203432')").await;
        assert!(message.contains("internal"), "{message}");

        // Turned off, a function that exists is refused, not run.
        c.run("SET CONFIG js.enabled = off").await.expect("disable");
        let message = refused(&c, "SELECT half(4)").await;
        assert!(message.contains("js.enabled"), "{message}");
        c.run("SET CONFIG js.enabled = on").await.expect("enable again");
    })
    .await
}
