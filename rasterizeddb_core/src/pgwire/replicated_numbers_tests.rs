//! What one of two replicating nodes writes under numbers of sequences, and
//! under foreign keys that are checked late, is what the other has.

use super::feature_round_tests::{ok, q};
use super::owner_tests::session;
use crate::core::database::Database;
use crate::replication::test_support::{in_memory_database, listener};
use crate::replication::{PeerConfig, ReplicationConfig};
use rclite::Arc;
use std::time::{Duration, Instant};

async fn node(node_id: u64, bound: (std::net::TcpListener, u16), peer: (&str, u16)) -> Arc<Database> {
    let (socket, port) = bound;
    let db = in_memory_database().await;
    let config = ReplicationConfig {
        node_id,
        listen_addr: "127.0.0.1".to_string(),
        listen_port: port,
        peers: vec![PeerConfig::new(peer.0, format!("127.0.0.1:{}", peer.1))],
        batch_linger: Duration::from_micros(200),
        reconnect_base: Duration::from_millis(25),
        reconnect_max: Duration::from_millis(200),
        ..Default::default()
    };
    db.replication.set_config(config).expect("a valid configuration");
    db.replication.serve_on(socket);
    Database::start_replication(db.clone()).expect("replication should start");
    db
}

async fn pair() -> [Arc<Database>; 2] {
    let (one, two) = (listener(), listener());
    let (port_one, port_two) = (one.1, two.1);
    [node(1, one, ("two", port_two)).await, node(2, two, ("one", port_one)).await]
}

/// Runs `sql` on the first of `nodes`, waits for the second, and gives the
/// one value `read` has on each.
async fn after(nodes: &[Arc<Database>; 2], mark: &str, sql: &[&str], read: &str) -> [String; 2] {
    let (mut s, mut t) = (session(&nodes[0]), session(&nodes[1]));
    for sql in sql {
        ok(&nodes[0], &mut s, sql).await;
    }
    ok(&nodes[0], &mut s, &format!("CREATE TABLE {mark} (id INT)")).await;
    let end = Instant::now() + Duration::from_secs(60);
    while q(&nodes[1], &mut t, &format!("SELECT count(*) FROM {mark}")).await.is_err() {
        assert!(Instant::now() < end, "{mark}: the second node stopped following: {:?}", nodes[0].replication.peers()[0].snapshot(0).last_error);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let first = ok(&nodes[0], &mut s, read).await[0][0].clone().unwrap_or_default();
    [first, ok(&nodes[1], &mut t, read).await[0][0].clone().unwrap_or_default()]
}

/// Breaks when a peer is left to count for itself: the row after one that was
/// rolled back had another id there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_has_the_numbers_a_row_took_here() {
    let nodes = pair().await;
    let read = "SELECT string_agg(id || ':' || a, ',' ORDER BY a) FROM ";
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE TABLE n (id SERIAL PRIMARY KEY, a INT)",
            "INSERT INTO n (a) VALUES (1)",
            "BEGIN",
            "INSERT INTO n (a) VALUES (90), (91)",
            "ROLLBACK",
            "INSERT INTO n (a) VALUES (2), (3)",
            "SELECT setval('n_id_seq', 100)",
            "INSERT INTO n (a) VALUES (4) ON CONFLICT (id) DO UPDATE SET a = 0",
            "INSERT INTO n (a) SELECT 5",
        ],
        &format!("{read}n"),
    )
    .await;
    assert_eq!(here, "1:1,4:2,5:3,101:4,102:5");
    assert_eq!(there, here);

    let [here, there] = after(
        &nodes,
        "m2",
        &[
            "CREATE TABLE i (id INT GENERATED ALWAYS AS IDENTITY, a INT)",
            "INSERT INTO i (a) VALUES (1)",
            "INSERT INTO i OVERRIDING SYSTEM VALUE VALUES (50, 2)",
            "BEGIN",
            "INSERT INTO i (a) VALUES (90)",
            "ROLLBACK",
            "INSERT INTO i (a) VALUES (3)",
        ],
        &format!("{read}i"),
    )
    .await;
    assert_eq!(here, "1:1,50:2,3:3");
    assert_eq!(there, here);
}

/// Breaks when the call goes as it was written: the peer has no session it is
/// a number of, and stopped following.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_has_the_numbers_a_statement_asked_for() {
    let nodes = pair().await;
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE SEQUENCE sq START 10",
            "CREATE TABLE n (id INT PRIMARY KEY, a BIGINT, b BIGINT)",
            "INSERT INTO n VALUES (nextval('sq'), currval('sq') * 2, 0)",
            "INSERT INTO n VALUES (nextval('sq'), lastval(), 1), (nextval('sq'), lastval(), 1)",
            "UPDATE n SET a = nextval('sq') WHERE id = 10",
            "UPDATE n SET b = currval('sq')",
            "DELETE FROM n WHERE id = currval('sq') - 1",
        ],
        "SELECT string_agg(concat_ws(':', id, a, b), ',' ORDER BY id) FROM n",
    )
    .await;
    assert_eq!(here, "10:13:13,11:11:13");
    assert_eq!(there, here);

    // Which row has which number is not the same there.
    let mut s = session(&nodes[0]);
    let refused = q(&nodes[0], &mut s, "UPDATE n SET a = nextval('sq')").await.expect_err("one for each row");
    assert!(refused.contains("C0A000\0"), "{refused}");
}

/// Breaks when a key that waits for the COMMIT, or for the end of the
/// statement, is asked of each statement that is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_takes_a_child_before_its_parent() {
    let nodes = pair().await;
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE c (id INT, p INT REFERENCES p DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE d (id INT, p INT REFERENCES p DEFERRABLE)",
            "CREATE TABLE tree (id INT PRIMARY KEY, up INT REFERENCES tree)",
            "BEGIN",
            "INSERT INTO c VALUES (1, 7)",
            "SET CONSTRAINTS ALL DEFERRED",
            "INSERT INTO d VALUES (2, 7)",
            "INSERT INTO p VALUES (7)",
            "COMMIT",
            "BEGIN",
            "DELETE FROM p",
            "INSERT INTO p VALUES (7)",
            "COMMIT",
            "INSERT INTO tree VALUES (1, 3), (2, 1), (3, NULL)",
        ],
        "SELECT concat_ws(',', (SELECT sum(p) FROM c), (SELECT sum(p) FROM d), (SELECT count(*) FROM p), (SELECT count(*) FROM tree))",
    )
    .await;
    assert_eq!(here, "7,7,1,3");
    assert_eq!(there, here);
}

/// Breaks when a read is taken for a write: what its function writes goes to
/// the peers as statements of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_may_call_a_function_that_writes() {
    let nodes = pair().await;
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE TABLE f (id INT PRIMARY KEY, a INT)",
            "INSERT INTO f VALUES (1, 0), (2, 0), (3, 0)",
            "CREATE FUNCTION mark(x INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN UPDATE f SET a = x * 10 WHERE id = x; RETURN x; END $$",
            "SELECT mark(id) FROM f WHERE id < 3",
        ],
        "SELECT string_agg(a::text, ',' ORDER BY id) FROM f",
    )
    .await;
    assert_eq!(here, "10,20,0");
    assert_eq!(there, here);
}
