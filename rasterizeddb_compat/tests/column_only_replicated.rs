//! `UPDATE` and `DELETE` of a column-only table between two nodes that
//! replicate by statements: each keeps the rows in groups of its own, so a
//! statement that names its rows by their values changes the same ones on
//! both, and one that takes them by their place is refused before it runs.

use rclite::Arc;
use std::time::Duration;

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::core::database::Database;
use rasterizeddb_core::replication::config::{PeerConfig, ReplicationConfig};
use tokio_postgres::{Client, SimpleQueryMessage};

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

fn listener() -> (std::net::TcpListener, u16) {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    (l, port)
}

fn replicate(database: &Arc<Database>, node_id: u64, bound: (std::net::TcpListener, u16), peer_port: u16) {
    let (socket, port) = bound;
    let mut config = ReplicationConfig {
        node_id,
        listen_port: port,
        peers: vec![PeerConfig::new("other", format!("127.0.0.1:{peer_port}"))],
        ..Default::default()
    };
    config.listen_addr = "127.0.0.1".to_string();
    config.batch_linger = Duration::from_micros(200);
    config.reconnect_base = Duration::from_millis(25);
    config.reconnect_max = Duration::from_millis(200);
    database.replication.set_config(config).expect("config");
    database.replication.serve_on(socket);
    Database::start_replication(database.clone()).expect("replication starts");
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_nodes_change_the_same_rows_of_a_column_only_table() {
    let root = std::env::temp_dir().join(format!("column_only_replicated_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (one, two) = (
        TestServer::start_file_backed(&root.join("one").to_string_lossy()).await.expect("one"),
        TestServer::start_file_backed(&root.join("two").to_string_lossy()).await.expect("two"),
    );
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    replicate(one.database(), 1, bound_one, port_two);
    replicate(two.database(), 2, bound_two, port_one);
    let (a, b) = (client(&one).await, client(&two).await);

    let all = "SELECT a, b, c FROM r ORDER BY 1, 2, 3";
    for (what, sql) in [
        ("the table", "CREATE TABLE r (a INT, b TEXT, c INT) USING column_only"),
        ("equal rows", "INSERT INTO r SELECT i % 50, 'b' || i % 3, 0 FROM generate_series(1, 9000) i"),
        ("an UPDATE", "UPDATE r SET c = c + 1, b = b || a WHERE a < 20"),
        ("a DELETE", "DELETE FROM r WHERE a % 7 = 3"),
        ("rows after", "INSERT INTO r SELECT i % 50, NULL, 5 FROM generate_series(1, 500) i"),
        ("a block", "BEGIN; UPDATE r SET c = 9 WHERE b IS NULL AND a < 5; SAVEPOINT s; DELETE FROM r; ROLLBACK TO SAVEPOINT s; DELETE FROM r WHERE c = 0; COMMIT"),
        ("an UPDATE of all", "UPDATE r SET c = a"),
        ("an ordered LIMIT", "DELETE FROM r WHERE a IN (SELECT a FROM r GROUP BY a ORDER BY a LIMIT 2)"),
    ] {
        a.batch_execute(sql).await.unwrap_or_else(|e| panic!("{what}: {e:?}"));
        if what == "the table" {
            continue;
        }
        let want = rows(&a, all).await;
        // Read on node two alone now and then: its rows move there, and not
        // on node one.
        let mut same = false;
        for _ in 0..200 {
            if b.simple_query("SELECT 1 FROM r LIMIT 0").await.is_ok() && rows(&b, all).await == want {
                same = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(same, "{what}: node two has other rows");
    }

    let before = rows(&a, all).await;
    a.batch_execute("CREATE SEQUENCE rs").await.unwrap();
    a.batch_execute("CREATE TABLE r_plain (a INT, c INT)").await.unwrap();
    for sql in [
        "UPDATE r SET c = nextval('rs')",
        "DELETE FROM r WHERE a IN (SELECT a FROM r LIMIT 3)",
        "DELETE FROM r WHERE (a, c) IN (SELECT a, c FROM r ORDER BY a LIMIT 3)",
        "INSERT INTO r_plain SELECT a, c FROM r LIMIT 3",
        "UPDATE r SET c = random() * 10",
    ] {
        let e = a.batch_execute(sql).await.expect_err(sql);
        assert_eq!(e.as_db_error().map(|d| d.code().code().to_string()).as_deref(), Some("0A000"), "{sql}: {e:?}");
    }
    assert!(rows(&a, all).await == before, "a refused statement changed rows");
    drop((a, b));
    drop((one, two));
    let _ = std::fs::remove_dir_all(&root);
}
