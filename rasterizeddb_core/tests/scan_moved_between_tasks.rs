//! A scan that is polled from another task than it began on finishes.
//!
//! A multiplexed native connection (`rastcp/2`) runs a statement that is
//! alone on it inside the connection's own task, and moves it to a task of
//! its own when a second one arrives or the client goes away. A scan was
//! then waiting for its workers with the first task's waker, was never woken
//! again, and held its table's lock until the server was restarted.
//!
//! A file of its own, because the sizes it sets are the process's: many
//! small batches and two workers keep the scan waiting nearly all the time.

#![cfg(unix)]
#![recursion_limit = "256"]

use std::time::Duration;

use rastcp::client::{TcpClient, TcpClientBuilder};
use rastcp::server::TcpServerBuilder;
use rasterizeddb_core::core::database::{Database, serve_native};
use rclite::Arc;

const ROWS: usize = 40_000;
const ROUNDS: u64 = 12;
/// Far past what a scan of [`ROWS`], or the rewrite an `ADD COLUMN` is,
/// takes on a busy machine (9 s for the rewrite in a debug build).
const ANSWER_LIMIT: Duration = Duration::from_secs(60);
const SCAN: &str = "SELECT id FROM t WHERE upper(s) LIKE '%ZZ%'";

struct Server {
    socket: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl Server {
    async fn start() -> Server {
        let _ = rasterizeddb_core::BATCH_SIZE.set(50);
        let _ = rasterizeddb_core::MAX_PERMITS_THREADS.set(2);
        let dir = tempfile::Builder::new().prefix("rdb_moved").tempdir().expect("a temp dir");
        let path = dir.path().join("n.sock");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let socket = format!("unix:{}", path.display());
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::Builder::new()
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
                        .request_timeout(Duration::from_secs(120))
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
        tokio::time::timeout(Duration::from_secs(30), bound_rx).await.expect("started in time").expect("bound");
        let server = Server { socket, shutdown: Some(shutdown), thread: Some(thread), _dir: dir };

        let mut c = server.plain().await;
        run(&mut c, "CREATE TABLE t (id BIGINT PRIMARY KEY, s TEXT)").await;
        for from in (0..ROWS).step_by(1000) {
            let rows: Vec<String> = (from..from + 1000).map(|i| format!("({i}, 'row number {i} of the table')")).collect();
            run(&mut c, &format!("INSERT INTO t (id, s) VALUES {}", rows.join(", "))).await;
        }
        server
    }

    fn builder(&self) -> TcpClientBuilder {
        TcpClientBuilder::new(&self.socket).timeout(Duration::from_secs(120))
    }

    async fn plain(&self) -> TcpClient {
        let mut client = self.builder().build().await.expect("a native connection");
        client.connect().await.expect("connects");
        client
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// An answer that is not an error (whose first byte is 3).
fn good(sql: &str, answer: &[u8]) {
    assert!(matches!(answer.first(), Some(0..=2)), "{sql}: {}", String::from_utf8_lossy(answer));
}

async fn run(c: &mut TcpClient, sql: &str) {
    let answer = tokio::time::timeout(ANSWER_LIMIT, c.send_borrowed(sql.as_bytes()))
        .await
        .unwrap_or_else(|_| panic!("no answer: {}", &sql[..sql.len().min(80)]))
        .expect("an answer");
    good(sql, &answer);
}

/// How long the scan takes with nothing beside it.
async fn alone(server: &Server) -> Duration {
    let mux = server.builder().build_multiplexed().await.unwrap();
    good(SCAN, &mux.send(SCAN.as_bytes()).await.unwrap());
    let start = std::time::Instant::now();
    good(SCAN, &mux.send(SCAN.as_bytes()).await.unwrap());
    start.elapsed()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_statement_on_the_connection_does_not_stop_the_scan() {
    let server = Server::start().await;
    let alone = alone(&server).await;
    for round in 0..ROUNDS {
        let mux = server.builder().build_multiplexed().await.unwrap();
        // The connection is open and idle before the scan is sent.
        good("SELECT 1", &mux.send(b"SELECT 1").await.unwrap());
        let scan = tokio::spawn({
            let mux = mux.clone();
            async move { mux.send(SCAN.as_bytes()).await }
        });
        tokio::time::sleep(alone.mul_f64((round + 1) as f64 / (ROUNDS + 2) as f64)).await;
        good("SELECT 1", &mux.send(b"SELECT 1").await.unwrap());
        let answer = tokio::time::timeout(ANSWER_LIMIT, scan)
            .await
            .unwrap_or_else(|_| panic!("round {round}: the scan never answered (alone it takes {alone:?})"));
        good(SCAN, &answer.unwrap().unwrap());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_leaves_mid_scan_leaves_no_lock_behind() {
    let server = Server::start().await;
    let alone = alone(&server).await;
    let mut other = server.plain().await;
    for round in 0..ROUNDS {
        let mux = server.builder().build_multiplexed().await.unwrap();
        good("SELECT 1", &mux.send(b"SELECT 1").await.unwrap());
        let scan = tokio::spawn({
            let mux = mux.clone();
            async move { mux.send(SCAN.as_bytes()).await }
        });
        tokio::time::sleep(alone.mul_f64((round + 1) as f64 / (ROUNDS + 2) as f64)).await;
        scan.abort();
        let _ = scan.await;
        drop(mux);
        // Needs the table to itself.
        run(&mut other, &format!("ALTER TABLE t ADD COLUMN c{round} BIGINT")).await;
    }
}
