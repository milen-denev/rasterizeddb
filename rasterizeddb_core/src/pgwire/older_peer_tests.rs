//! What a node asks of its replication peers before a change that 1.2.9 does
//! not know, as a client meets it while a peer has not been reached.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::session;
use crate::core::database::Database;
use crate::replication::{PeerConfig, ReplicationConfig};

/// Breaks when what the server writes by itself is held to what a client
/// writes: a partition could not be made while a peer was away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitions_are_kept_up_while_a_peer_is_away() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id INT GENERATED ALWAYS AS IDENTITY, k INT, who TEXT DEFAULT current_user) PARTITION BY RANGE (k)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE s (id SERIAL, k INT) PARTITION BY RANGE (k)",
        "CREATE TABLE s1 PARTITION OF s FOR VALUES FROM (0) TO (10)",
        "INSERT INTO s (k) VALUES (1)",
        "CREATE TABLE g (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED, c INT)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // One that takes the connection and never answers.
    let (_silent, away) = crate::replication::test_support::listener();
    let (socket, port) = crate::replication::test_support::listener();
    let config = ReplicationConfig {
        node_id: 1,
        listen_addr: "127.0.0.1".to_string(),
        listen_port: port,
        peers: vec![PeerConfig::new("two", format!("127.0.0.1:{away}"))],
        ..Default::default()
    };
    db.replication.set_config(config).expect("a valid configuration");
    db.replication.serve_on(socket);
    Database::start_replication(db.clone()).expect("replication should start");

    for sql in [
        "CREATE TABLE x (who TEXT DEFAULT current_user)",
        "CREATE TABLE x (a INT, EXCLUDE (a WITH =))",
        "CREATE TABLE x (a INT, UNIQUE NULLS NOT DISTINCT (a))",
        "ALTER TABLE g DROP COLUMN a CASCADE",
        "ALTER TABLE g ALTER COLUMN c DROP IDENTITY IF EXISTS",
        "ALTER TABLE p ALTER COLUMN id DROP IDENTITY",
    ] {
        let e = q(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("C0A000\0") && e.contains("\"two\""), "{sql}: {e}");
    }
    for sql in [
        "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
        "INSERT INTO p (k) VALUES (1), (11)",
        "ALTER TABLE p DETACH PARTITION p1",
        "ALTER TABLE p ATTACH PARTITION p1 FOR VALUES FROM (0) TO (10)",
        "INSERT INTO p (k) VALUES (2)",
        "ALTER TABLE s RENAME TO s9",
        "CREATE TABLE s (id SERIAL, k INT)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let read = async |s: &mut _, sql: &str| ok(&db, s, sql).await[0][0].clone().unwrap_or_default();
    assert_eq!(read(&mut s, "SELECT string_agg(id::text, ',' ORDER BY id) FROM p").await, "1,2,3");
    // The sequence went with the table that was renamed.
    assert_eq!(read(&mut s, "INSERT INTO s (k) VALUES (1) RETURNING id").await, "1");
    assert_eq!(read(&mut s, "INSERT INTO s9 (k) VALUES (1) RETURNING id").await, "2");
}
