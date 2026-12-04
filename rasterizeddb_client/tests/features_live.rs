//! What server 1.2.1 added, through the client: vectors over the native
//! protocol and their index, verification, deferred foreign keys, change
//! data capture and serializable snapshot isolation.
//!
//! Needs `RDB_SERVER_BIN`, as `live.rs` does; without it each test says so and
//! passes.
#![cfg(unix)]

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use rasterizeddb_client::admin::{Index, SearchIndex, VectorOps};
use rasterizeddb_client::prelude::*;
use tokio::process::{Child, Command};

struct Server {
    child: Child,
    dir: PathBuf,
    socket: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn server(name: &str) -> Option<Server> {
    let Ok(bin) = std::env::var("RDB_SERVER_BIN") else {
        eprintln!("RDB_SERVER_BIN is not set: skipping {name}");
        return None;
    };
    let dir = std::env::temp_dir().join(format!("rdb_feat_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("db")).unwrap();
    let socket = dir.join("s.sock");
    let child = Command::new(bin)
        .arg("--location")
        .arg(dir.join("db"))
        .arg("--rdb-socket")
        .arg(&socket)
        .args([
            "--rdb-tcp",
            "off",
            "--rdb-socket-auth",
            "trust",
            "--socket-mode",
            "600",
        ])
        .args(["--log-level", "warn"])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("start the server");
    let server = Server {
        child,
        dir,
        socket: format!("unix:{}", socket.display()),
    };
    for _ in 0..600 {
        if std::os::unix::net::UnixStream::connect(&socket).is_ok() {
            return Some(server);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the server did not open {} within 60 s", socket.display());
}

fn options() -> Options {
    Options {
        timeout: Some(Duration::from_secs(30)),
        ..Options::default()
    }
}

async fn connect(server: &Server) -> Client {
    Client::connect(&server.socket, options()).await.expect("connect")
}

#[tokio::test]
async fn vectors_round_trip_over_the_native_protocol_and_their_index_answers_the_same() {
    let Some(server) = server("vectors").await else { return };
    let client = connect(&server).await;
    client.run("CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(3))").await.unwrap();
    let rows: [(i64, [f32; 3]); 4] = [(1, [1.0, 2.0, 3.0]), (2, [4.0, 5.0, 6.0]), (3, [3.0, 1.0, 2.0]), (4, [-1.5, 0.25, 9.0])];
    for (id, v) in rows {
        client.exec("INSERT INTO items VALUES ($1, $2)", params![id, Vector::from(v.to_vec())]).await.unwrap();
    }

    // The column reads back as the vector written, typed and untyped.
    let (back,): (Vector,) = client.fetch_one("SELECT embedding FROM items WHERE id = $1", params![4i64]).await.unwrap();
    assert_eq!(back.as_slice(), &[-1.5, 0.25, 9.0]);
    let all = client.query("SELECT embedding FROM items WHERE id = 1", &[]).await.unwrap();
    assert_eq!(all.iter().next().unwrap().values().unwrap(), vec![Value::Text("[1,2,3]".into())]);

    let query = Vector::from(vec![3.0, 1.0, 2.0]);
    let exact: Vec<(i64, f64)> = client
        .fetch_all("SELECT id, embedding <-> $1 FROM items ORDER BY embedding <-> $1 LIMIT 2", params![query])
        .await
        .unwrap();
    assert_eq!(exact[0], (3, 0.0));
    assert_eq!(exact[1].0, 1);

    client
        .admin()
        .create_index(&Index::on("items", &["embedding"]).search(SearchIndex::Hnsw(VectorOps::L2)))
        .await
        .unwrap();
    // Until the graph is built a query is answered by the scan; either way the
    // answer is the true nearest rows here.
    let mut indexed: Vec<(i64, f64)> = Vec::new();
    for _ in 0..50 {
        indexed = client
            .fetch_all("SELECT id, embedding <-> $1 FROM items ORDER BY embedding <-> $1 LIMIT 2", params![query])
            .await
            .unwrap();
        if indexed == exact {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(indexed, exact);
}

#[tokio::test]
async fn trigram_index_serves_contains_searches() {
    let Some(server) = server("trigram").await else { return };
    let client = connect(&server).await;
    client.run("CREATE TABLE people (id BIGINT PRIMARY KEY, name TEXT)").await.unwrap();
    for (id, name) in [(1i64, "Ada Lovelace"), (2, "Grace Hopper"), (3, "Alan Turing")] {
        client.exec("INSERT INTO people VALUES ($1, $2)", params![id, name]).await.unwrap();
    }
    client.admin().create_index(&Index::on("people", &["name"]).search(SearchIndex::Trigram)).await.unwrap();
    let ids: Vec<(i64,)> = client
        .fetch_all("SELECT id FROM people WHERE name LIKE $1 ORDER BY id", params!["%ace%"])
        .await
        .unwrap();
    assert_eq!(ids, vec![(1,), (2,)]);
}

#[tokio::test]
async fn verification_reports_each_table() {
    let Some(server) = server("verify").await else { return };
    let client = connect(&server).await;
    client.run("CREATE TABLE t (id BIGINT PRIMARY KEY, body TEXT)").await.unwrap();
    client.run("INSERT INTO t VALUES (1, 'a'), (2, 'b')").await.unwrap();
    let admin = client.admin();
    let report = admin.verify_table("t").await.unwrap();
    assert!(report.is_ok(), "{report:?}");
    assert_eq!(report.table, "t");
    assert_eq!(report.rows_decoded, 2);
    assert_eq!(report.columns, 2);
    let all = admin.verify_database().await.unwrap();
    assert!(all.iter().any(|r| r.table == "t" && r.is_ok()), "{all:?}");
    assert!(admin.verify_table("no_such_table").await.is_err());
}

#[tokio::test]
async fn deferred_foreign_keys_wait_for_commit() {
    let Some(server) = server("deferred").await else { return };
    let client = connect(&server).await;
    client
        .run("CREATE TABLE emp (id BIGINT PRIMARY KEY, manager BIGINT REFERENCES emp (id) DEFERRABLE INITIALLY IMMEDIATE)")
        .await
        .unwrap();

    // Immediate: the first insert's parent does not exist yet.
    let tx = client.begin().await.unwrap();
    assert!(tx.run("INSERT INTO emp VALUES (1, 2)").await.is_err());
    tx.rollback().await.unwrap();

    // Deferred: the rows reference each other and commit together.
    let tx = client.begin().await.unwrap();
    tx.defer_constraints(&[]).await.unwrap();
    tx.run("INSERT INTO emp VALUES (1, 2)").await.unwrap();
    tx.run("INSERT INTO emp VALUES (2, 1)").await.unwrap();
    tx.commit().await.unwrap();
    let n: i64 = client.fetch_scalar("SELECT count(*) FROM emp", params![]).await.unwrap();
    assert_eq!(n, 2);

    // Deferred and still missing at COMMIT: the commit fails.
    let tx = client.begin().await.unwrap();
    tx.defer_constraints(&[]).await.unwrap();
    tx.run("INSERT INTO emp VALUES (3, 99)").await.unwrap();
    assert!(tx.commit().await.is_err());
    let n: i64 = client.fetch_scalar("SELECT count(*) FROM emp", params![]).await.unwrap();
    assert_eq!(n, 2);
}

#[tokio::test]
async fn a_logical_slot_hands_out_committed_changes() {
    let Some(server) = server("cdc").await else { return };
    let client = connect(&server).await;
    client.run("CREATE TABLE orders (id BIGINT PRIMARY KEY, total BIGINT)").await.unwrap();
    let admin = client.admin();
    admin.create_publication("orders_pub", &["orders"]).await.unwrap();
    assert!(admin.publications().await.unwrap().contains(&"orders_pub".to_string()));
    admin.create_logical_slot("feed").await.unwrap();
    client.run("INSERT INTO orders VALUES (7, 100)").await.unwrap();

    let peeked = admin.slot_changes("feed", false, None).await.unwrap();
    assert!(peeked.iter().any(|c| c.data.contains("INSERT") && c.data.contains("orders")), "{peeked:?}");
    let taken = admin.slot_changes("feed", true, None).await.unwrap();
    assert_eq!(peeked, taken);
    assert!(admin.slot_changes("feed", true, None).await.unwrap().is_empty());

    admin.drop_logical_slot("feed").await.unwrap();
    admin.drop_publication("orders_pub", false).await.unwrap();
    admin.drop_publication("orders_pub", true).await.unwrap();
}

#[tokio::test]
async fn serializable_write_skew_fails_one_transaction() {
    let Some(server) = server("ssi").await else { return };
    let client = connect(&server).await;
    client.run("CREATE TABLE doctors (id BIGINT PRIMARY KEY, on_call BOOLEAN)").await.unwrap();
    client.run("INSERT INTO doctors VALUES (1, true), (2, true)").await.unwrap();
    let serializable = TransactionOptions { isolation: Some(Isolation::Serializable), ..TransactionOptions::default() };

    // Each checks that someone else stays on call, then leaves.
    let a = client.begin_with(serializable.clone()).await.unwrap();
    let b = client.begin_with(serializable).await.unwrap();
    let on_a: i64 = a.fetch_scalar("SELECT count(*) FROM doctors WHERE on_call", params![]).await.unwrap();
    let on_b: i64 = b.fetch_scalar("SELECT count(*) FROM doctors WHERE on_call", params![]).await.unwrap();
    assert_eq!((on_a, on_b), (2, 2));
    let wa = a.exec("UPDATE doctors SET on_call = false WHERE id = $1", params![1i64]).await;
    let wb = b.exec("UPDATE doctors SET on_call = false WHERE id = $1", params![2i64]).await;
    let ca = match wa {
        Ok(_) => a.commit().await,
        Err(e) => Err(e),
    };
    let cb = match wb {
        Ok(_) => b.commit().await,
        Err(e) => Err(e),
    };
    let failures: Vec<_> = [&ca, &cb].into_iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!(failures.len(), 1, "exactly one of the two must fail: {ca:?} {cb:?}");
    assert!(failures[0].is_serialization_failure(), "{:?}", failures[0]);
    let on: i64 = client.fetch_scalar("SELECT count(*) FROM doctors WHERE on_call", params![]).await.unwrap();
    assert_eq!(on, 1);
}
