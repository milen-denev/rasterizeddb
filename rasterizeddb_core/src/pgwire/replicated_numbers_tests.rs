//! What one of two replicating nodes writes under numbers of sequences, under
//! foreign keys that are checked late and beside temporary tables is what the
//! other has.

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
    let nodes = [node(1, one, ("two", port_two)).await, node(2, two, ("one", port_one)).await];
    // What 1.2.9 has not is refused until each has said that it has it.
    let end = Instant::now() + Duration::from_secs(60);
    while let Some(why) = nodes.iter().find_map(|node| node.replication.peers_know_1_2_10().err()) {
        assert!(Instant::now() < end, "{why}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    nodes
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

/// Waits until `read` answers `wanted` on `node`.
async fn until(node: &Arc<Database>, read: &str, wanted: &str) {
    let mut s = session(node);
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let got = q(node, &mut s, read).await.ok().and_then(|rows| rows.first()?.first()?.clone()).unwrap_or_default();
        if got == wanted {
            return;
        }
        assert!(Instant::now() < end, "{read}: {got}, not {wanted}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Breaks when a `setval`, or a `RESTART` of a serial column's sequence, stays
/// on the node it was run on: the other went on from its own count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_goes_on_where_a_sequence_was_set() {
    let nodes = pair().await;
    let mut t = session(&nodes[1]);
    let next = "INSERT INTO n (a) VALUES (0) RETURNING id";
    let one = |rows: Vec<Vec<Option<String>>>| rows[0][0].clone().unwrap_or_default();
    after(
        &nodes,
        "m1",
        &[
            "CREATE SEQUENCE sq",
            "CREATE TABLE n (id SERIAL PRIMARY KEY, a INT)",
            "INSERT INTO n (a) VALUES (1), (2)",
            "SELECT setval('n_id_seq', 100)",
            "SELECT setval('sq', 500)",
        ],
        "SELECT 1",
    )
    .await;
    assert_eq!(one(ok(&nodes[1], &mut t, next).await), "101");
    let far: i64 = one(ok(&nodes[1], &mut t, "SELECT nextval('sq')").await).parse().unwrap();
    assert!(far > 500, "{far}");
    until(&nodes[0], "SELECT count(*) FROM n WHERE id = 101", "1").await;

    // Back, too.
    after(&nodes, "m2", &["SELECT setval('n_id_seq', 50)", "SELECT setval('sq', 10)"], "SELECT 1").await;
    assert_eq!(one(ok(&nodes[1], &mut t, next).await), "51");
    let back: i64 = one(ok(&nodes[1], &mut t, "SELECT nextval('sq')").await).parse().unwrap();
    assert!(back > 10 && back < 500, "{back}");
    until(&nodes[0], "SELECT count(*) FROM n WHERE id = 51", "1").await;

    after(&nodes, "m3", &["ALTER SEQUENCE n_id_seq RESTART WITH 200"], "SELECT 1").await;
    assert_eq!(one(ok(&nodes[1], &mut t, next).await), "200");

    // Of a table that comes with the same block, and before a value.
    after(
        &nodes,
        "m4",
        &["BEGIN", "CREATE TABLE late (id SERIAL, a INT)", "SELECT setval('late_id_seq', 40, false)", "COMMIT"],
        "SELECT 1",
    )
    .await;
    assert_eq!(one(ok(&nodes[1], &mut t, "INSERT INTO late (a) VALUES (0) RETURNING id").await), "40");
    until(&nodes[0], "SELECT count(*) FROM late", "1").await;

    // Before rows of the same block, which are past it.
    after(
        &nodes,
        "m5",
        &["BEGIN", "ALTER TABLE late ADD COLUMN b INT", "SELECT setval('late_id_seq', 60)", "INSERT INTO late (a) VALUES (1), (2)", "COMMIT"],
        "SELECT 1",
    )
    .await;
    assert_eq!(one(ok(&nodes[1], &mut t, "INSERT INTO late (a) VALUES (0) RETURNING id").await), "63");
}

/// Breaks when a peer hears of a table a block dropped after the block's other
/// statements: it still had the table when the new one of its name came, and
/// stopped following.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_has_the_table_a_block_made_in_the_place_of_another() {
    let nodes = pair().await;
    let read = "SELECT string_agg(id || b, ',' ORDER BY id) FROM t";
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
            "INSERT INTO t VALUES (1, 1)",
            "BEGIN",
            "DROP TABLE t",
            "CREATE TABLE t (id INT, b TEXT)",
            "INSERT INTO t VALUES (7, 'x')",
            "COMMIT",
            "BEGIN",
            "SAVEPOINT s",
            "DROP TABLE t",
            "ROLLBACK TO s",
            "INSERT INTO t VALUES (8, 'y')",
            "COMMIT",
        ],
        read,
    )
    .await;
    assert_eq!(here, "7x,8y");
    assert_eq!(there, here);

    // As a migration builds a table again; and all of it is one record, which
    // a crash cannot come between.
    let mut s = session(&nodes[0]);
    ok(&nodes[0], &mut s, "CREATE TABLE u (id INT, b TEXT)").await;
    ok(&nodes[0], &mut s, "INSERT INTO u VALUES (9, 'z')").await;
    let before = nodes[0].replication.local_seq();
    for sql in ["BEGIN", "DROP TABLE t", "ALTER TABLE u RENAME TO t", "COMMIT"] {
        ok(&nodes[0], &mut s, sql).await;
    }
    assert_eq!(nodes[0].replication.local_seq(), before + 1);
    let [here, there] = after(&nodes, "m2", &[], read).await;
    assert_eq!(here, "9z");
    assert_eq!(there, here);
}

/// Breaks when a number both nodes took at once ends in two different rows
/// under one key with nothing said: an `ON CONFLICT` of the number's column
/// updated, or kept, the other node's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_number_taken_on_both_nodes_is_a_unique_violation() {
    for (one, two) in [
        ("ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a", "ON CONFLICT (id) DO NOTHING"),
        ("ON CONFLICT ON CONSTRAINT n_pkey DO UPDATE SET a = EXCLUDED.a", "ON CONFLICT DO NOTHING"),
    ] {
        taken_on_both(&format!("INSERT INTO n (a) VALUES ('one') {one}"), &format!("INSERT INTO n (a) VALUES ('two') {two}")).await;
    }
}

async fn taken_on_both(one: &str, two: &str) {
    let nodes = pair().await;
    after(&nodes, "m1", &["CREATE TABLE n (id SERIAL PRIMARY KEY, a TEXT)"], "SELECT 1").await;
    // Neither hears of the other's row before it has taken the number.
    let hold = |held: bool| nodes.iter().for_each(|node| node.replication.peers()[0].set_paused(held));
    hold(true);
    for (node, sql) in [(&nodes[0], one), (&nodes[1], two)] {
        ok(node, &mut session(node), sql).await;
    }
    hold(false);
    let end = Instant::now() + Duration::from_secs(60);
    for node in &nodes {
        loop {
            let said = node.replication.peers()[0].snapshot(0).last_error.unwrap_or_default();
            if said.to_ascii_lowercase().contains("unique") || said.contains("23505") {
                break;
            }
            assert!(Instant::now() < end, "the row was taken: {said:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    for (node, own) in [(&nodes[0], "one"), (&nodes[1], "two")] {
        let rows = ok(node, &mut session(node), "SELECT string_agg(id || a, ',') FROM n").await;
        assert_eq!(rows[0][0].as_deref(), Some(format!("1{own}").as_str()));
    }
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
            "INSERT INTO n VALUES (nextval('sq'), currval('sq') * 2, 0) RETURNING currval('sq')",
            "INSERT INTO n VALUES (nextval('sq'), lastval(), 1), (nextval('sq'), lastval(), 1)",
            "UPDATE n SET a = nextval('sq') WHERE id = 10",
            "UPDATE n SET b = currval('sq') RETURNING id, lastval()",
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
    // Nor can it be called there by a name that only the row has.
    let refused = q(&nodes[0], &mut s, "UPDATE n SET a = nextval(concat('s', b)) WHERE id = 10").await.expect_err("read from the row");
    assert!(refused.contains("C0A000\0"), "{refused}");
}

/// Breaks when only a default that names the sequence itself is looked at.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_has_the_numbers_a_defaults_function_took() {
    let nodes = pair().await;
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE SEQUENCE sq",
            "CREATE FUNCTION nx() RETURNS BIGINT LANGUAGE sql AS $$ SELECT nextval('sq') + 100 $$",
            "CREATE TABLE n (id INT PRIMARY KEY, a BIGINT DEFAULT nx())",
            "INSERT INTO n (id) VALUES (1), (2)",
            "INSERT INTO n VALUES (3, DEFAULT)",
        ],
        "SELECT string_agg(id || ':' || a, ',' ORDER BY id) FROM n",
    )
    .await;
    assert_eq!(here, "1:101,2:102,3:103");
    assert_eq!(there, here);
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
            "SET CONSTRAINTS ALL DEFERRED",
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

/// Breaks when a key asked at the end of each statement here still waits at
/// the peer as its table is changed: that was refused there (55006).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_alters_a_table_whose_keys_were_asked_here() {
    let nodes = pair().await;
    let [here, there] = after(
        &nodes,
        "m1",
        &[
            "CREATE TABLE w (id INT PRIMARY KEY, k INT UNIQUE DEFERRABLE)",
            "INSERT INTO w VALUES (1, 1), (2, 2)",
            "BEGIN",
            "UPDATE w SET k = 3 - k",
            "ALTER TABLE w ADD COLUMN z INT DEFAULT 4",
            "UPDATE w SET z = 5 WHERE id = 1",
            "COMMIT",
        ],
        "SELECT string_agg(concat_ws(':', id, k, z), ',' ORDER BY id) FROM w",
    )
    .await;
    assert_eq!(here, "1:2:5,2:1:4");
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

/// Breaks when what a session writes to its temporary table is asked of a
/// peer that was started again since the table was made, and has it no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_goes_on_without_a_sessions_temporary_table() {
    let nodes = pair().await;
    let mut s = session(&nodes[0]);
    ok(&nodes[0], &mut s, "CREATE TABLE r (id INT)").await;
    ok(&nodes[0], &mut s, "CREATE TABLE emptied (id INT)").await;
    ok(&nodes[0], &mut s, "CREATE TEMP TABLE tt (id INT PRIMARY KEY)").await;
    ok(&nodes[0], &mut s, "CREATE INDEX ti ON tt (id)").await;
    ok(&nodes[0], &mut s, "INSERT INTO tt VALUES (1), (2)").await;
    let [_, there] = after(&nodes, "m1", &[], "SELECT 1").await;
    assert_eq!(there, "1");
    let copies: Vec<String> =
        nodes[1].table_names().into_iter().filter(|name| name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX)).collect();
    assert_eq!(copies.len(), 1, "{copies:?}");
    assert!(nodes[1].drop_table(&copies[0]).await.expect("the copy goes"));
    for sql in [
        "INSERT INTO tt VALUES (3)",
        "UPDATE tt SET id = id + 10 WHERE id > 1",
        "DELETE FROM tt WHERE id = 12",
        "INSERT INTO r SELECT id FROM tt",
        "UPDATE r SET id = id + 1 WHERE id IN (SELECT id FROM tt WHERE id > 1)",
        "ALTER TABLE tt ADD COLUMN a INT",
        "CREATE INDEX tj ON tt (a)",
        "ALTER INDEX tj RENAME TO tk",
        "DROP INDEX ti",
        "CREATE TEMP TABLE kid (id INT REFERENCES tt (id))",
        "INSERT INTO kid VALUES (1)",
        "DROP TABLE kid",
        "CREATE TEMP TABLE tree (id INT PRIMARY KEY, up INT REFERENCES tree (id))",
        "INSERT INTO tree VALUES (1, NULL), (2, 1)",
        "TRUNCATE tree",
        "TRUNCATE tt",
        "INSERT INTO emptied VALUES (1)",
        "TRUNCATE tt, emptied",
        "INSERT INTO emptied VALUES (7)",
        "DROP TABLE tt",
    ] {
        ok(&nodes[0], &mut s, sql).await;
    }
    let [here, there] = after(&nodes, "m2", &[], "SELECT string_agg(id::text, ',' ORDER BY id) FROM r").await;
    assert_eq!(here, "1,14");
    assert_eq!(there, here);
    let [here, there] = after(&nodes, "m3", &[], "SELECT string_agg(id::text, ',' ORDER BY id) FROM emptied").await;
    assert_eq!(here, "7");
    assert_eq!(there, here);
}

/// Breaks when what becomes of a temporary table outside its session's
/// statements stays on the node the session is on: the peer kept the table
/// until it was started again, and rows whose keys the next ones met.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_lets_go_of_a_sessions_temporary_tables() {
    let nodes = pair().await;
    let copies = |on: usize| {
        let session = |name: &String| name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX);
        nodes[on].table_names().into_iter().filter(session).collect::<Vec<_>>()
    };
    let mut s = session(&nodes[0]);
    for sql in [
        "CREATE TABLE r (id INT)",
        "CREATE TEMP TABLE kept (id INT PRIMARY KEY)",
        "CREATE TEMP TABLE below (id INT REFERENCES kept)",
        "CREATE TEMP TABLE emptied (id INT PRIMARY KEY) ON COMMIT DELETE ROWS",
        "BEGIN",
        "INSERT INTO emptied VALUES (1)",
        "INSERT INTO r SELECT id FROM emptied",
        "COMMIT",
        "BEGIN",
        "INSERT INTO emptied VALUES (1)",
        "INSERT INTO r SELECT id + 1 FROM emptied",
        "COMMIT",
        "BEGIN",
        "CREATE TEMP TABLE short (id INT) ON COMMIT DROP",
        "INSERT INTO short VALUES (3)",
        "INSERT INTO r SELECT id FROM short",
        "COMMIT",
    ] {
        ok(&nodes[0], &mut s, sql).await;
    }
    let read = "SELECT string_agg(id::text, ',' ORDER BY id) FROM r";
    let [here, there] = after(&nodes, "m1", &[], read).await;
    assert_eq!(here, "1,2,3");
    assert_eq!(there, here);
    assert_eq!(copies(0).len(), 3, "{:?}", copies(0));
    assert_eq!(copies(1).len(), 3, "the one dropped at its COMMIT stayed: {:?}", copies(1));
    // As the end of the session does.
    ok(&nodes[0], &mut s, "DISCARD TEMP").await;
    after(&nodes, "m2", &[], read).await;
    assert!(copies(0).is_empty() && copies(1).is_empty(), "{:?}", copies(1));
}
