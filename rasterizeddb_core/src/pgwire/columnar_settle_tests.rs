//! Settling tables beside other tables: a row that another table's rows
//! reference, whatever its foreign key does on a DELETE; on two nodes that
//! replicate to each other; and altered.

use super::correlated_subquery_tests::pg_rows;
use super::declared_partition_statements::analytics::{move_waiting, pass_now};
use super::owner_tests::{Session, ok, send, session};
use super::*;

pub(super) async fn failed(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    send(db, s, sql).await.expect_err(sql)
}

pub(super) async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql).await[0][0].clone().unwrap_or_default()
}

/// The tag `sql` is answered with.
pub(super) async fn tag(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return String::from_utf8_lossy(&body).trim_end_matches('\0').to_string(),
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// The first column of `sql`'s rows.
pub(super) async fn column(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    pg_rows(db, s, sql).await.into_iter().map(|mut row| row.remove(0).unwrap_or_default()).collect()
}

/// What the background job last said of settling table `name`.
async fn job_error(db: &Arc<Database>, s: &mut Session, name: &str) -> String {
    one(db, s, &format!("SELECT last_error FROM pg_rdb_analytics_jobs WHERE table_name = '{name}' AND job = 'settle'")).await
}

/// `o` with rows 1 to 6, the first three done, and a row of `items` and of
/// `items2` for each.
async fn with_children(db: &Arc<Database>, s: &mut Session) {
    for sql in [
        "CREATE SETTLING TABLE o (id INT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE items (id INT PRIMARY KEY, o_id INT NOT NULL REFERENCES o(id) ON DELETE CASCADE)",
        "CREATE TABLE items2 (id INT PRIMARY KEY, o_id INT REFERENCES o(id) ON DELETE SET NULL)",
        "INSERT INTO o SELECT i, i <= 3 FROM generate_series(1, 6) i",
        "INSERT INTO items SELECT i, i FROM generate_series(1, 6) i",
        "INSERT INTO items2 SELECT i, i FROM generate_series(1, 6) i",
    ] {
        ok(db, s, sql).await;
    }
}

/// The move deletes what it settles: the rows of a table whose foreign key
/// is `ON DELETE CASCADE` went with it, and one that is `SET NULL` was
/// blanked. A row that is referenced stays while it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_leaves_the_rows_that_reference_its_own() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    with_children(&db, &mut s).await;
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE o").await, "SETTLE 0");
    pass_now(&db).await;
    let said = job_error(&db, &mut s, "o").await;
    assert!(said.contains("3 rows of \"o\"") && said.contains("\"items\", \"items2\""), "{said}");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM items").await, "6");
    assert_eq!(one(&db, &mut s, "SELECT count(o_id) FROM items2").await, "6");
    // One is referenced no longer, by either; another by one of the two.
    for sql in ["DELETE FROM items WHERE o_id = 1", "DELETE FROM items2 WHERE o_id IN (1, 2)"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE o").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT id FROM o_settled").await, ["1"]);
    // The settled rows in row groups, and more of them by the job's pass.
    move_waiting(&db, "o_settled").await.unwrap();
    ok(&db, &mut s, "DELETE FROM items WHERE o_id = 2").await;
    pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM o_settled ORDER BY id").await, ["1", "2"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM o ORDER BY id").await, ["3", "4", "5", "6"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM o_all ORDER BY id").await, ["1", "2", "3", "4", "5", "6"]);
    assert_eq!(column(&db, &mut s, "SELECT o_id FROM items ORDER BY id").await, ["3", "4", "5", "6"]);
    assert_eq!(column(&db, &mut s, "SELECT o_id FROM items2 ORDER BY id").await, ["3", "4", "5", "6"]);
    assert!(job_error(&db, &mut s, "o").await.contains("1 rows of \"o\""));
    // A settled row is one no new row can reference.
    assert!(failed(&db, &mut s, "INSERT INTO items VALUES (10, 1)").await.contains("23503"));
}

/// A foreign key with the default action refused the whole move for one
/// row that is referenced.
#[tokio::test(flavor = "multi_thread")]
async fn one_referenced_row_does_not_hold_the_others() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE p (id BIGINT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE c (id INT PRIMARY KEY, p_id BIGINT REFERENCES p(id))",
        "INSERT INTO p SELECT i, i <= 2500 FROM generate_series(1, 2600) i",
        "INSERT INTO c VALUES (1, 7), (2, NULL)",
        // Named by several columns, and referenced by them.
        "CREATE SETTLING TABLE q (a INT NOT NULL, b TEXT NOT NULL, done BOOLEAN, PRIMARY KEY (a, b)) SETTLE WHEN (done)",
        "CREATE TABLE d (a INT, b TEXT, FOREIGN KEY (a, b) REFERENCES q (a, b) ON DELETE CASCADE)",
        "INSERT INTO q SELECT i / 10, 'it''s ' || i, i % 2 = 0 FROM generate_series(1, 400) i",
        "INSERT INTO d VALUES (1, 'it''s 12'), (1, 'it''s 13'), (1, NULL)",
        // By rows of its own.
        "CREATE SETTLING TABLE tree (id INT PRIMARY KEY, up INT REFERENCES tree(id) ON DELETE CASCADE, done BOOLEAN) SETTLE WHEN (done)",
        "INSERT INTO tree VALUES (1, NULL, true), (2, 1, true), (3, 1, false), (4, 2, true)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE p").await, "SETTLE 2499");
    assert_eq!(column(&db, &mut s, "SELECT id FROM p WHERE done").await, ["7"]);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM p_all").await, "2600");
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE q").await, "SETTLE 199");
    assert_eq!(column(&db, &mut s, "SELECT b FROM q WHERE done").await, ["it's 12"]);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM d").await, "3");
    // From the leaves up, a row to each move.
    for (left, settled) in [("1,2,3", "4"), ("1,3", "2,4")] {
        assert_eq!(tag(&db, &mut s, "SETTLE TABLE tree").await, "SETTLE 1");
        assert_eq!(column(&db, &mut s, "SELECT id FROM tree ORDER BY id").await.join(","), left);
        assert_eq!(column(&db, &mut s, "SELECT id FROM tree_settled ORDER BY id").await.join(","), settled);
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE tree").await, "SETTLE 0");
}

/// The table's owner may have no right to read the table that references it.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_reads_what_the_tables_owner_may_not() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE maker LOGIN PASSWORD 'pw'",
        "CREATE SETTLING TABLE o (id INT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE hidden (id INT PRIMARY KEY, o_id INT NOT NULL REFERENCES o(id))",
        "INSERT INTO o VALUES (1, true), (2, true), (3, false)",
        "INSERT INTO hidden VALUES (1, 2)",
        "ALTER TABLE o OWNER TO maker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    s.state.principal = Principal { name: "maker".to_string(), superuser: false, authenticated: true };
    assert!(failed(&db, &mut s, "SELECT * FROM hidden").await.contains("42501"));
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE o").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT id FROM o ORDER BY id").await, ["2", "3"]);
}

/// A node whose replication has one peer.
pub(super) async fn replicating(node_id: u64, bound: (std::net::TcpListener, u16), peer: (&str, u16)) -> Arc<Database> {
    use crate::replication::config::{PeerConfig, ReplicationConfig};
    use std::time::Duration;
    let (socket, port) = bound;
    let database = crate::replication::test_support::in_memory_database().await;
    let config = ReplicationConfig {
        node_id,
        listen_port: port,
        peers: vec![PeerConfig::new(peer.0, format!("127.0.0.1:{}", peer.1))],
        listen_addr: "127.0.0.1".to_string(),
        batch_linger: Duration::from_micros(200),
        reconnect_base: Duration::from_millis(25),
        reconnect_max: Duration::from_millis(200),
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(5),
        ack_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    database.replication.set_config(config).expect("a valid configuration");
    database.replication.serve_on(socket);
    Database::start_replication(database.clone()).expect("replication should start");
    database
}

/// Two nodes, each the other's peer: `one` and `two`.
pub(super) async fn two_nodes() -> (Arc<Database>, Arc<Database>) {
    use crate::replication::test_support::listener;
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    (replicating(1, bound_one, ("two", port_two)).await, replicating(2, bound_two, ("one", port_one)).await)
}

/// Stops or starts what `first` and `second` send each other.
pub(super) async fn paused(first: &Arc<Database>, second: &Arc<Database>, on: bool) {
    first.replication.peer("two").expect("the first node's peer").set_paused(on);
    second.replication.peer("one").expect("the second node's peer").set_paused(on);
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
}

/// Waits until `sql` answers `want` in its first cell.
pub(super) async fn until(db: &Arc<Database>, s: &mut Session, sql: &str, want: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        if send(db, s, sql).await.is_ok() {
            let got = one(db, s, sql).await;
            if got == want {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{sql}: {got}, and not {want}");
        }
        assert!(std::time::Instant::now() < deadline, "{sql}: never answered");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Two nodes that settle the same rows doubled them. One settles, and its
/// moves name the rows: a peer ran the rule against its own, and lost one
/// that had come to meet it there.
#[tokio::test(flavor = "multi_thread")]
async fn one_node_settles_for_its_peers() {
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    ok(&first, &mut s, "CREATE SETTLING TABLE carts (id BIGINT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)").await;
    ok(&first, &mut s, "INSERT INTO carts VALUES (1, true), (2, true), (3, true)").await;
    until(&second, &mut t, "SELECT count(*) FROM carts_all", "3").await;
    paused(&first, &second, true).await;
    // Neither node's job was told to.
    for (db, s) in [(&first, &mut s), (&second, &mut t)] {
        pass_now(db).await;
        assert!(job_error(db, s, "carts").await.contains("analytics.settle_here"));
        assert_eq!(one(db, s, "SELECT count(*) FROM carts").await, "3");
    }
    ok(&second, &mut t, "INSERT INTO carts VALUES (4, true)").await;
    assert_eq!(tag(&first, &mut s, "SETTLE TABLE carts").await, "SETTLE 3");
    ok(&first, &mut s, "INSERT INTO carts VALUES (5, true)").await;
    // (The setting is the process's, here both nodes'.)
    ok(&first, &mut s, "SET CONFIG analytics.settle_here = on").await;
    pass_now(&first).await;
    ok(&first, &mut s, "SET CONFIG analytics.settle_here = off").await;
    assert_eq!(job_error(&first, &mut s, "carts").await, "");
    paused(&first, &second, false).await;
    for (db, s) in [(&first, &mut s), (&second, &mut t)] {
        until(db, s, "SELECT count(*) FROM carts_settled", "4").await;
        until(db, s, "SELECT count(*) FROM carts_all", "5").await;
        assert_eq!(column(db, s, "SELECT id FROM carts_settled ORDER BY id").await, ["1", "2", "3", "5"]);
        assert_eq!(column(db, s, "SELECT id FROM carts").await, ["4"]);
    }
    // Rows with no key to be named by are not settled beside a peer.
    ok(&first, &mut s, "CREATE SETTLING TABLE loose (v INT, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&first, &mut s, "INSERT INTO loose VALUES (1, true)").await;
    assert!(failed(&first, &mut s, "SETTLE TABLE loose").await.contains("0A000"));
    assert_eq!(one(&first, &mut s, "SELECT count(*) FROM loose").await, "1");
}

/// What an ALTER does to a view's column, and to a settling table's. A view
/// went on over whatever had the name next, and settled rows read NULL.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_a_view_or_a_settled_row_has_is_not_changed_under_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE vt (id INT PRIMARY KEY, a INT, b INT, c TEXT, d INT)",
        "INSERT INTO vt VALUES (1, 10, 20, 'x', 5)",
        "CREATE VIEW v1 AS SELECT id, sum(a) AS total FROM vt GROUP BY id",
        "CREATE MATERIALIZED VIEW m1 AS SELECT x.b FROM vt x",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, code, says) in [
        ("ALTER TABLE vt RENAME COLUMN a TO aa", "0A000", "v1"),
        ("ALTER TABLE vt RENAME a TO aa", "0A000", "v1"),
        ("ALTER TABLE vt ALTER COLUMN a TYPE BIGINT", "0A000", "cannot alter type of a column used by a view or rule"),
        ("ALTER TABLE vt ALTER a SET DATA TYPE BIGINT", "0A000", "cannot alter type of a column used by a view or rule"),
        ("ALTER TABLE vt DROP COLUMN a", "2BP01", "cannot drop column a of table vt because other objects depend on it"),
        ("ALTER TABLE vt DROP COLUMN d, DROP COLUMN b", "2BP01", "materialized view m1 depends on column b of table vt"),
        ("ALTER TABLE vt DROP COLUMN a CASCADE", "0A000", "v1"),
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains(code) && e.contains(says), "{sql}: {e}");
    }
    // A column no view names, and one that is not there.
    ok(&db, &mut s, "ALTER TABLE vt RENAME COLUMN c TO label").await;
    ok(&db, &mut s, "ALTER TABLE vt ALTER COLUMN d TYPE BIGINT").await;
    ok(&db, &mut s, "ALTER TABLE vt DROP COLUMN d, DROP COLUMN IF EXISTS nope").await;
    assert!(failed(&db, &mut s, "ALTER TABLE vt DROP COLUMN nope").await.contains("42703"));
    assert_eq!(one(&db, &mut s, "SELECT total FROM v1").await, "10");
    ok(&db, &mut s, "DROP VIEW v1").await;
    ok(&db, &mut s, "ALTER TABLE vt RENAME COLUMN a TO aa").await;

    for sql in [
        "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT) SETTLE WHEN (done)",
        "INSERT INTO carts VALUES (1, true, 1), (2, false, 2)",
        "SETTLE TABLE carts",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "ALTER TABLE carts RENAME COLUMN v TO w",
        "ALTER TABLE carts DROP COLUMN v",
        "ALTER TABLE carts ALTER COLUMN v TYPE BIGINT",
        "ALTER TABLE carts ADD COLUMN n INT DEFAULT 7",
        "ALTER TABLE carts ADD COLUMN n INT GENERATED ALWAYS AS (v + 1) STORED",
        "ALTER TABLE carts ADD COLUMN doc JSONB",
        "ALTER TABLE carts ADD COLUMN n INT, DROP COLUMN v",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("0A000") && e.contains("settling table"), "{sql}: {e}");
    }
    // What the settled side follows, and what does not concern it.
    for sql in [
        "ALTER TABLE carts ADD COLUMN n INT",
        "ALTER TABLE carts ALTER COLUMN v SET DEFAULT 3",
        "ALTER TABLE carts ADD CONSTRAINT v_up CHECK (v > 0)",
        "INSERT INTO carts VALUES (3, true, 3, 33)",
        "SETTLE TABLE carts",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT v FROM carts_all ORDER BY id").await, ["1", "2", "3"]);
    assert_eq!(column(&db, &mut s, "SELECT n FROM carts_all WHERE n IS NOT NULL").await, ["33"]);
}

/// The same of a partitioned table, whose ALTER is carried to its
/// partitions before the tables' own guards are asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_tables_column_is_not_changed_under_a_view() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, n INT, m INT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits VALUES ('2026-01-05 10:00:00+00', 1, 2), ('2026-02-05 10:00:00+00', 3, 4)",
        "CREATE VIEW per AS SELECT sum(n) AS total FROM hits",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, code) in [("ALTER TABLE hits RENAME COLUMN n TO k", "0A000"), ("ALTER TABLE hits DROP COLUMN n", "2BP01")] {
        assert!(failed(&db, &mut s, sql).await.contains(code), "{sql}");
    }
    assert_eq!(one(&db, &mut s, "SELECT total FROM per").await, "4");
}
