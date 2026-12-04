//! The embedded engine end to end: start, query through the client SDK,
//! stop, and reopen a directory to find what was written.

use rasterizeddb_embedded::Builder;
use rasterizeddb_embedded::client::Executor;

fn builder(b: Builder) -> Builder {
    // Off unix the endpoint is a loopback port: these tests use a password,
    // which also exercises the SCRAM login.
    if cfg!(unix) { b } else { b.password("app", "embedded-test-password") }
}

/// One engine runs in a process at a time (a second start is refused), and
/// the test functions here run in parallel: each holds this while its
/// engine runs.
static ONE_ENGINE: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn one_engine() -> std::sync::MutexGuard<'static, ()> {
    ONE_ENGINE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

async fn count(client: &rasterizeddb_embedded::Client, sql: &str) -> i64 {
    let rows = client.query(sql, &[]).await.unwrap();
    assert_eq!(rows.len(), 1, "{sql}");
    rows.iter().next().unwrap().get::<i64>(0).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_memory_round_trip() {
    let _one = one_engine();
    let db = builder(Builder::in_memory()).worker_threads(2).start().await.unwrap();
    let client = db.connect().await.unwrap();
    client.execute("CREATE TABLE notes (id BIGINT, body TEXT)", &[]).await.unwrap();
    for i in 0..10i64 {
        client
            .execute(&format!("INSERT INTO notes VALUES ({i}, 'note {i}')"), &[])
            .await
            .unwrap();
    }
    assert_eq!(count(&client, "SELECT COUNT(*) FROM notes").await, 10);
    let rows = client.query("SELECT body FROM notes WHERE id = 7", &[]).await.unwrap();
    assert_eq!(rows.iter().next().unwrap().get::<String>(0).unwrap(), "note 7");
    drop(client);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_directory_survives_shutdown_and_reopen() {
    let _one = one_engine();
    let dir = tempfile::tempdir().unwrap();
    {
        let db = builder(Builder::open(dir.path())).worker_threads(2).start().await.unwrap();
        let client = db.connect().await.unwrap();
        client.execute("CREATE TABLE kept (id BIGINT, v TEXT)", &[]).await.unwrap();
        client.execute("INSERT INTO kept VALUES (1, 'a'), (2, 'b'), (3, 'c')", &[]).await.unwrap();
        drop(client);
        db.shutdown().await.unwrap();
    }
    {
        let db = builder(Builder::open(dir.path())).worker_threads(2).start().await.unwrap();
        let client = db.connect().await.unwrap();
        assert_eq!(count(&client, "SELECT COUNT(*) FROM kept").await, 3);
        assert_eq!(count(&client, "SELECT SUM(id) FROM kept").await, 6);
        drop(client);
        // Stopped by the drop this time.
        drop(db);
    }
    let db = builder(Builder::open(dir.path())).worker_threads(2).start().await.unwrap();
    let client = db.connect().await.unwrap();
    assert_eq!(count(&client, "SELECT COUNT(*) FROM kept").await, 3);
    drop(client);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_rolls_back() {
    let _one = one_engine();
    let db = builder(Builder::in_memory()).worker_threads(2).start().await.unwrap();
    let client = db.connect().await.unwrap();
    client.execute("CREATE TABLE t (id BIGINT)", &[]).await.unwrap();
    client.execute("INSERT INTO t VALUES (1)", &[]).await.unwrap();
    let tx = client.begin().await.unwrap();
    tx.execute("INSERT INTO t VALUES (2)", &[]).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(&client, "SELECT COUNT(*) FROM t").await, 1);
    drop(client);
    db.shutdown().await.unwrap();
}

#[test]
fn starts_and_stops_without_a_runtime() {
    let _one = one_engine();
    let db = builder(Builder::in_memory()).worker_threads(1).start_blocking().unwrap();
    assert!(!db.endpoint().is_empty());
    db.shutdown_blocking().unwrap();
}

#[cfg(not(unix))]
#[test]
fn loopback_without_a_password_is_refused() {
    let _one = one_engine();
    let err = Builder::in_memory().start_blocking().err().expect("refused");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

/// The 1.2.1 settings start an engine, and what they turn on works through
/// the client: a vector round trip, and a checksummed table that verifies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn newer_settings_start_and_their_features_answer() {
    use rasterizeddb_embedded::Serializable;
    use rasterizeddb_embedded::client::{Vector, params};

    let _one = one_engine();
    let dir = tempfile::tempdir().unwrap();
    let db = builder(Builder::open(dir.path()))
        .worker_threads(2)
        .data_checksums(true)
        .serializable(Serializable::Ssi)
        .vector_index_cache(false)
        .logical_slot_memory(8 << 20)
        .start()
        .await
        .unwrap();
    let client = db.connect().await.unwrap();
    client.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(2))", &[]).await.unwrap();
    client.exec("INSERT INTO items VALUES ($1, $2)", params![1i64, Vector::from(vec![0.5, -2.0])]).await.unwrap();
    let (v,): (Vector,) = client.fetch_one("SELECT embedding FROM items WHERE id = 1", params![]).await.unwrap();
    assert_eq!(v.as_slice(), &[0.5, -2.0]);

    let report = client.admin().verify_table("items").await.unwrap();
    assert!(report.is_ok(), "{report:?}");
    assert!(report.checksums.contains("1 matched"), "a table created under data_checksums keeps them: {report:?}");
    drop(client);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_memory_limit_that_is_no_size_is_refused() {
    let _one = one_engine();
    let err = builder(Builder::in_memory()).memory_limit("lots").start().await.err().expect("refused");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
    let err = builder(Builder::in_memory()).write_min_free(1 << 30).start().await.err().expect("refused");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
}
