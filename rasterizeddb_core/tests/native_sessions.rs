//! A native (rastcp) connection is a session, as a PostgreSQL connection is:
//! what one request sets the next one finds. The twins, over the native
//! protocol, of `rasterizeddb_compat/tests/tools_connect_and_sessions.rs`.
//!
//! Each request made a session of its own once, outside a block. `SET ROLE`
//! was then answered and forgotten, so a person who had given up a
//! superuser's rights still had them; an advisory lock was reported taken
//! and not held.
//!
//! A real server on a unix socket, over an on-disk database. Every wait is
//! bounded, and every test's directory is a `TempDir`.

#![cfg(unix)]
// As the library and the server binary (see `native_notices_timeouts.rs`).
#![recursion_limit = "256"]

use std::future::Future;
use std::time::Duration;

use rastcp::client::{TcpClient, TcpClientBuilder};
use rastcp::mux::MuxClient;
use rastcp::server::TcpServerBuilder;
use rasterizeddb_core::core::database::{Database, serve_native};
use rclite::Arc;

const TEST_LIMIT: Duration = Duration::from_secs(90);

/// The server's request timeout: also how long a connection may sit idle.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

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
            .prefix("rdb_nses")
            .tempdir()
            .expect("a temp dir");
        let socket_path = dir.path().join("n.sock");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel::<()>();
        let path = socket_path.clone();
        let thread = std::thread::Builder::new()
            .name("native-sessions-server".to_string())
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

    /// A plain (`rastcp/1`) connection: a session of its own.
    async fn raw(&self) -> TcpClient {
        let mut client = TcpClientBuilder::new(&self.socket)
            .timeout(Duration::from_secs(20))
            .build()
            .await
            .expect("a native connection");
        client.connect().await.expect("connects");
        client
    }

    /// A multiplexed (`rastcp/2`) connection, which many callers share.
    async fn multiplexed(&self) -> MuxClient {
        let client = TcpClientBuilder::new(&self.socket)
            .timeout(Duration::from_secs(20))
            .build_multiplexed()
            .await
            .expect("a multiplexed connection");
        client.connect().await.expect("connects");
        client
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

async fn send(c: &mut TcpClient, sql: &str) -> Vec<u8> {
    c.send(sql.as_bytes().to_vec()).await.unwrap_or_else(|e| panic!("{sql}: the connection was lost: {e}"))
}

/// Runs `sql`, which must not fail.
async fn ok(c: &mut TcpClient, sql: &str) {
    let answer = send(c, sql).await;
    assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
}

/// The bytes of the first cell of `sql`'s first row: after the answer's tag
/// and the row's length, a cell is its own length, twelve more bytes of
/// header, and its data.
async fn cell(c: &mut TcpClient, sql: &str) -> Vec<u8> {
    let answer = send(c, sql).await;
    assert_eq!(answer.first(), Some(&2), "{sql} gives rows: {}", String::from_utf8_lossy(&answer));
    assert!(answer.len() > 21, "{sql} gives a row: {answer:?}");
    let len = u32::from_le_bytes(answer[5..9].try_into().unwrap()) as usize;
    answer[21..21 + len].to_vec()
}

async fn text(c: &mut TcpClient, sql: &str) -> String {
    String::from_utf8(cell(c, sql).await).expect("text")
}

/// `sql` must fail with `sqlstate`.
async fn fails(c: &mut TcpClient, sql: &str, sqlstate: &str) {
    refused(&send(c, sql).await, sql, sqlstate);
}

fn refused(answer: &[u8], sql: &str, sqlstate: &str) {
    let said = String::from_utf8_lossy(answer).into_owned();
    assert_eq!(answer.first(), Some(&3), "{sql} fails: {said}");
    assert!(said.contains(&format!("SQLSTATE {sqlstate}")), "{sql}: {said}");
}

/// Catches a session made anew for each request: `SET ROLE` was forgotten
/// and the next statement ran as the superuser.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_request_sets_the_next_one_finds() {
    bounded(async {
        let h = Harness::start().await;
        let mut c = h.raw().await;
        ok(&mut c, "CREATE ROLE reader").await;
        ok(&mut c, "CREATE TABLE secret (id INT PRIMARY KEY)").await;

        ok(&mut c, "SET search_path = public").await;
        assert_eq!(text(&mut c, "SHOW search_path").await, "public");
        ok(&mut c, "SELECT set_config('app.org', '7', false)").await;
        assert_eq!(text(&mut c, "SELECT current_setting('app.org')").await, "7");
        ok(&mut c, "SET application_name = 'x'").await;
        assert_eq!(text(&mut c, "SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()").await, "x");

        ok(&mut c, "SET ROLE reader").await;
        assert_eq!(text(&mut c, "SELECT current_user").await, "reader");
        // The rights are the role's too, on the ordinary path as well.
        fails(&mut c, "SELECT id FROM secret", "42501").await;
        // Another connection is another session.
        let mut other = h.raw().await;
        assert_ne!(text(&mut other, "SELECT current_user").await, "reader");
        assert_ne!(text(&mut other, "SHOW search_path").await, "public");
        ok(&mut c, "RESET ROLE").await;
        assert_ne!(text(&mut c, "SELECT current_user").await, "reader");
        ok(&mut c, "SELECT id FROM secret").await;

        // A setting made in a block ends with it: a client's pool gives
        // block after block to different callers.
        ok(&mut c, "RESET ALL").await;
        let before = text(&mut c, "SHOW search_path").await;
        for sql in ["BEGIN", "SET search_path = public", "COMMIT"] {
            ok(&mut c, sql).await;
        }
        assert_eq!(text(&mut c, "SHOW search_path").await, before);
    })
    .await
}

/// Catches a lock let go, and a prepared statement lost, with the request
/// that made it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_advisory_lock_and_a_prepared_statement_last() {
    bounded(async {
        let h = Harness::start().await;
        let mut c = h.raw().await;
        let mut other = h.raw().await;
        ok(&mut c, "SELECT pg_advisory_lock(991)").await;
        assert_eq!(cell(&mut other, "SELECT pg_try_advisory_lock(991)").await, [0], "held by the first");
        assert_eq!(cell(&mut c, "SELECT pg_advisory_unlock(991)").await, [1]);
        assert_eq!(cell(&mut other, "SELECT pg_try_advisory_lock(991)").await, [1]);
        // A session's end lets its locks go.
        drop(other);
        let mut free = false;
        for _ in 0..200 {
            free = cell(&mut c, "SELECT pg_try_advisory_lock(991)").await == [1];
            if free {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(free, "the lock outlived its connection");

        ok(&mut c, "PREPARE px AS SELECT 5").await;
        assert_eq!(cell(&mut c, "EXECUTE px").await.first(), Some(&5));
        ok(&mut c, "DEALLOCATE px").await;
        fails(&mut c, "EXECUTE px", "26000").await;
    })
    .await
}

/// Catches an answer that says "set" on a connection many callers share,
/// where nothing can be kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multiplexed_connection_refuses_what_must_outlast_the_request() {
    bounded(async {
        let h = Harness::start().await;
        let mux = h.multiplexed().await;
        for sql in ["SET search_path = public", "SELECT pg_advisory_lock(5)", "PREPARE p AS SELECT 1", "SELECT set_config('app.org', '1', false)"] {
            refused(&mux.send(sql.as_bytes()).await.unwrap(), sql, "0A000");
        }
        assert_eq!(mux.send(b"SELECT 1").await.unwrap().first(), Some(&2));
        // The refused lock is not held.
        let mut c = h.raw().await;
        assert_eq!(cell(&mut c, "SELECT pg_try_advisory_lock(5)").await, [1]);
    })
    .await
}

/// Catches a role's or a database's settings read by the sessions of the
/// other protocols alone: a plain statement wrote under
/// `default_transaction_read_only` and showed its times in UTC, and an
/// `idle_session_timeout` made a shared connection refuse what ran in a
/// session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_statement_runs_under_the_settings_of_its_login() {
    bounded(async {
        let h = Harness::start().await;
        let mut c = h.raw().await;
        ok(&mut c, "CREATE TABLE ls (id INT PRIMARY KEY, ts TIMESTAMPTZ)").await;
        ok(&mut c, "INSERT INTO ls VALUES (1, '2026-01-01 12:00:00+00')").await;

        ok(&mut c, "ALTER ROLE ALL SET idle_session_timeout = '1h'").await;
        ok(&mut c, "ALTER ROLE ALL SET idle_in_transaction_session_timeout = '1h'").await;
        let mux = h.multiplexed().await;
        for sql in ["SELECT current_user", "WITH w AS (SELECT id FROM ls) SELECT id FROM w"] {
            let answer = mux.send(sql.as_bytes()).await.unwrap();
            assert_eq!(answer.first(), Some(&2), "{sql}: {}", String::from_utf8_lossy(&answer));
        }

        ok(&mut c, "ALTER ROLE ALL SET timezone = 'Asia/Tokyo'").await;
        ok(&mut c, "ALTER ROLE ALL SET default_transaction_read_only = on").await;
        let mut later = h.raw().await;
        assert_eq!(text(&mut later, "SELECT ts::text FROM ls WHERE id = 1").await, "2026-01-01 21:00:00+09");
        let writes = ["INSERT INTO ls VALUES (2, NULL)", "UPDATE ls SET ts = NULL WHERE id = 1", "DELETE FROM ls WHERE id = 1"];
        for sql in writes {
            fails(&mut later, sql, "25006").await;
        }
        let mux = h.multiplexed().await;
        for sql in writes {
            refused(&mux.send(sql.as_bytes()).await.unwrap(), sql, "25006");
        }
        // As a connection's first statement too.
        for sql in ["CREATE ROLE lsr LOGIN PASSWORD 'pw'", "ALTER ROLE ALL SET timezone = 'UTC'", "DROP ROLE IF EXISTS lsr"] {
            let mut first = h.raw().await;
            fails(&mut first, sql, "25006").await;
            refused(&mux.send(sql.as_bytes()).await.unwrap(), sql, "25006");
        }
        // The session may turn it off for itself, as in PostgreSQL.
        ok(&mut later, "SET default_transaction_read_only = off").await;
        ok(&mut later, writes[0]).await;
        ok(&mut later, "CREATE ROLE lsr LOGIN PASSWORD 'pw'").await;
        assert_eq!(cell(&mut c, "SELECT count(*) FROM ls").await.first(), Some(&2));
    })
    .await
}

/// Catches a statement the protocol cannot serve that is accepted (`LISTEN`)
/// or that loses the connection (`COPY … FROM STDIN` waited for rows no
/// request can carry), in either form of request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listen_and_copy_in_are_refused_and_the_connection_goes_on() {
    bounded(async {
        let h = Harness::start().await;
        let mut c = h.raw().await;
        ok(&mut c, "CREATE TABLE cpy (id INT PRIMARY KEY)").await;
        for sql in ["LISTEN a", "COPY cpy FROM STDIN"] {
            fails(&mut c, sql, "0A000").await;
            assert_eq!(cell(&mut c, "SELECT 1").await.first(), Some(&1), "after {sql}");
            let answer = send(&mut c, &format!("\x01SIMPLE;{sql}")).await;
            assert!(String::from_utf8_lossy(&answer).contains("0A000"), "{sql}: {}", String::from_utf8_lossy(&answer));
            assert_eq!(cell(&mut c, "SELECT 1").await.first(), Some(&1), "after {sql}, as a simple query");
        }
    })
    .await
}

/// Catches a `pg_backend_pid()` that is not the pid the session is listed
/// under, and a native session that no other can end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_session_is_listed_and_ended_by_its_pid() {
    bounded(async {
        let h = Harness::start().await;
        let mut c = h.raw().await;
        let mut other = h.raw().await;
        let pid = i32::from_le_bytes(cell(&mut c, "SELECT pg_backend_pid()").await.try_into().expect("an int4"));
        assert_ne!(pid, 0);
        assert_eq!(cell(&mut other, &format!("SELECT count(*) FROM rdb_sessions WHERE pid = {pid}")).await.first(), Some(&1));
        assert_eq!(cell(&mut other, &format!("SELECT pg_terminate_backend({pid})")).await, [1]);
        fails(&mut c, "SELECT 1", "57P01").await;
        assert_eq!(cell(&mut other, "SELECT 1").await.first(), Some(&1));
    })
    .await
}

/// Catches `EXPLAIN` left to the engine, which has no such statement: it
/// answered over the PostgreSQL protocol and failed over this one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_answers_as_over_the_postgresql_protocol() {
    bounded(async {
        let h = Harness::start().await;
        let mut c = h.raw().await;
        ok(&mut c, "CREATE TABLE plan (id INT PRIMARY KEY, v INT)").await;
        assert!(!text(&mut c, "EXPLAIN SELECT v FROM plan").await.is_empty());
        let json = text(&mut c, "EXPLAIN (FORMAT JSON) SELECT v FROM plan").await;
        assert!(json.trim_start().starts_with('[') && json.contains("\"Relation Name\""), "{json}");
        // A shared connection answers it too: it leaves nothing behind.
        let mux = h.multiplexed().await;
        assert_eq!(mux.send(b"EXPLAIN SELECT v FROM plan").await.unwrap().first(), Some(&2));
    })
    .await
}
