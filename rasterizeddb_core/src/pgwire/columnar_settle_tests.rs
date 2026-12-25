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

/// The notices `sql` is answered with, before its tag.
async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut said = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return said,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            b'N' => said.push(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// A statement in a block of its own ran its COMMIT before it was answered,
/// and that took what it had to say: a client heard it inside BEGIN only.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_outside_a_block_says_what_it_has_to() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for block in [false, true] {
        for sql in ["DROP TABLE IF EXISTS pieces", "DROP TABLE IF EXISTS taken", "DROP TABLE IF EXISTS src", "DROP SETTLING TABLE IF EXISTS st"] {
            ok(&db, &mut s, sql).await;
        }
        for sql in [
            "CREATE TABLE src (id INT PRIMARY KEY)",
            "INSERT INTO src VALUES (1), (2)",
            "CREATE TABLE taken (id INT)",
            "EXPORT CRDB FROM src INTO pieces",
            "IMPORT CRDB INTO taken FROM pieces ONCE",
            "CREATE SETTLING TABLE st (id INT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
            "INSERT INTO st VALUES (1, true)",
            "SETTLE TABLE st",
        ] {
            ok(&db, &mut s, sql).await;
        }
        for (sql, words) in [
            ("IMPORT CRDB INTO taken FROM pieces ONCE", "was imported into \"taken\" before"),
            ("UNSETTLE TABLE st WHERE (id = 1)", "1 rows of \"st\" meet its rule"),
            ("DROP SETTLING TABLE IF EXISTS never_was", "does not exist, skipping"),
        ] {
            if block {
                ok(&db, &mut s, "BEGIN").await;
            }
            let heard = said(&db, &mut s, sql).await;
            if block {
                ok(&db, &mut s, "COMMIT").await;
            }
            assert!(heard.len() == 1 && heard[0].contains(words), "{sql}, in a block: {block}: {heard:?}");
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
    // (The server's own mover may be at them: told to try again, as it is.)
    for attempt in 0.. {
        match move_waiting(&db, "o_settled").await {
            Ok(_) => break,
            Err((code, _)) if code == "40001" && attempt < 100 => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
            Err(e) => panic!("{e:?}"),
        }
    }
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

/// What a job failed with is for the table's owner and for a superuser, and
/// that it ran for everyone.
#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_error_is_told_to_the_tables_owner() {
    use crate::core::cancel::{VIEWER, Viewer};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in ["CREATE ROLE ow", "CREATE ROLE other", "GRANT CREATE ON SCHEMA public TO ow"] {
        ok(&db, &mut s, sql).await;
    }
    s.state.principal = Principal { name: "ow".to_string(), superuser: false, authenticated: true };
    with_children(&db, &mut s).await;
    pass_now(&db).await;
    for (user, superuser, told) in [("ow", false, true), ("other", false, false), ("root", true, true)] {
        s.state.principal = Principal { name: user.to_string(), superuser, authenticated: true };
        for view in ["pg_rdb_analytics_jobs", "pg_rdb_settling_tables"] {
            let sql = format!("SELECT last_error, last_run IS NOT NULL FROM {view} WHERE table_name = 'o'");
            let viewer = Viewer { user: user.to_string(), superuser };
            let rows = VIEWER.scope(viewer, Box::pin(pg_rows(&db, &mut s, &sql))).await;
            assert_eq!(rows.len(), 1, "{user}: {view}: {rows:?}");
            assert_eq!(rows[0][0].as_deref().is_some_and(|e| e.contains("rows of \"o\"")), told, "{user}: {view}: {rows:?}");
            assert!(told || rows[0][0].is_none(), "{user}: {view}: {rows:?}");
            assert_eq!(rows[0][1].as_deref(), Some("t"), "{user}: {view}");
        }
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

/// A view reads a renamed column under its new name and shows the old one,
/// whatever has the old name next: it went on over that.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_follows_a_renamed_column() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE vt (id INT PRIMARY KEY, a INT, b INT, c TEXT, d INT)",
        "INSERT INTO vt VALUES (1, 10, 20, 'x', 5), (2, 30, 40, 'y', 6)",
        "CREATE VIEW v1 AS SELECT id, sum(a) AS total FROM vt GROUP BY id",
        "CREATE VIEW v2 AS SELECT a, b, c::text FROM vt WHERE a > 5",
        "CREATE VIEW v3 AS SELECT * FROM vt",
        "CREATE VIEW v4 AS SELECT v2.a + 1 AS n FROM v2 WHERE a < 20",
        "CREATE VIEW v5 (x, y) AS SELECT t.a, u.b FROM vt t JOIN vt u ON u.id = t.id",
        "CREATE MATERIALIZED VIEW m1 AS SELECT x.a, x.b FROM vt x",
    ] {
        ok(&db, &mut s, sql).await;
    }
    async fn as_they_were(db: &Arc<Database>, s: &mut Session) {
        let some = |v: &[&str]| v.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>();
        assert_eq!(pg_rows(db, s, "SELECT * FROM v1 ORDER BY id").await, [some(&["1", "10"]), some(&["2", "30"])]);
        assert_eq!(pg_rows(db, s, "SELECT * FROM v2 ORDER BY a").await, [some(&["10", "20", "x"]), some(&["30", "40", "y"])]);
        assert_eq!(pg_rows(db, s, "SELECT * FROM v3 ORDER BY id").await[0], some(&["1", "10", "20", "x", "5"]));
        assert_eq!(pg_rows(db, s, "SELECT * FROM v4").await, [some(&["11"])]);
        assert_eq!(pg_rows(db, s, "SELECT * FROM v5 ORDER BY x").await, [some(&["10", "20"]), some(&["30", "40"])]);
        ok(db, s, "REFRESH MATERIALIZED VIEW m1").await;
        assert_eq!(pg_rows(db, s, "SELECT a, b FROM m1 ORDER BY a").await, [some(&["10", "20"]), some(&["30", "40"])]);
    }
    // Undone with its block, and done.
    for sql in ["BEGIN", "ALTER TABLE vt RENAME a TO q"] {
        ok(&db, &mut s, sql).await;
    }
    as_they_were(&db, &mut s).await;
    ok(&db, &mut s, "ROLLBACK").await;
    as_they_were(&db, &mut s).await;
    assert_eq!(column(&db, &mut s, "SELECT a FROM vt ORDER BY id").await, ["10", "30"]);
    assert_eq!(tag(&db, &mut s, "ALTER TABLE vt RENAME COLUMN a TO aa").await, "ALTER TABLE");
    for sql in ["ALTER TABLE vt ADD COLUMN a INT", "UPDATE vt SET a = -1"] {
        ok(&db, &mut s, sql).await;
    }
    as_they_were(&db, &mut s).await;
    // The new name is a word of a query, or a column of the other table.
    ok(&db, &mut s, "ALTER TABLE vt RENAME COLUMN b TO total").await;
    as_they_were(&db, &mut s).await;

    for (sql, code, says) in [
        ("ALTER TABLE vt ALTER COLUMN aa TYPE BIGINT", "0A000", "cannot alter type of a column used by a view or rule"),
        ("ALTER TABLE vt ALTER aa SET DATA TYPE BIGINT", "0A000", "cannot alter type of a column used by a view or rule"),
        ("ALTER TABLE vt DROP COLUMN aa", "2BP01", "cannot drop column aa of table vt because other objects depend on it"),
        ("ALTER TABLE vt DROP COLUMN total", "2BP01", "depends on column total of table vt"),
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains(code) && e.contains(says), "{sql}: {e}");
    }
    // With CASCADE they go, and what reads them; another view stays.
    ok(&db, &mut s, "CREATE VIEW v6 AS SELECT id, d FROM vt").await;
    for sql in ["BEGIN", "ALTER TABLE vt DROP COLUMN aa CASCADE"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT viewname FROM pg_views WHERE schemaname = 'public'").await, ["v6"]);
    ok(&db, &mut s, "ROLLBACK").await;
    as_they_were(&db, &mut s).await;
    ok(&db, &mut s, "ALTER TABLE vt DROP COLUMN aa CASCADE").await;
    assert_eq!(column(&db, &mut s, "SELECT viewname FROM pg_views WHERE schemaname = 'public'").await, ["v6"]);
    assert_eq!(column(&db, &mut s, "SELECT d FROM v6 ORDER BY id").await, ["5", "6"]);
    assert!(failed(&db, &mut s, "SELECT * FROM v4").await.contains("42P01"));
    // One that is not there is the engine's to say.
    assert!(failed(&db, &mut s, "ALTER TABLE vt DROP COLUMN nope").await.contains("42703"));
    ok(&db, &mut s, "ALTER TABLE vt DROP COLUMN IF EXISTS nope").await;
}

/// A rename a view's text does not tell apart is refused, and nothing of it
/// is done.
#[tokio::test(flavor = "multi_thread")]
async fn a_rename_a_view_cannot_follow_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE l (id INT, a INT)",
        "CREATE TABLE r (id INT, a INT)",
        "INSERT INTO l VALUES (1, 2)",
        "INSERT INTO r VALUES (1, 2)",
        "CREATE VIEW j AS SELECT l.id FROM l JOIN r USING (id, a)",
        "CREATE VIEW p AS SELECT a FROM l",
        "CREATE VIEW g AS SELECT id % 2 AS c, count(*) AS n FROM r GROUP BY c",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let e = failed(&db, &mut s, "ALTER TABLE l RENAME COLUMN a TO b").await;
    assert!(e.contains("0A000") && e.contains("\"j\""), "{e}");
    assert_eq!(one(&db, &mut s, "SELECT a FROM l").await, "2");
    // A query without the column may have its new name.
    assert!(failed(&db, &mut s, "ALTER TABLE r RENAME COLUMN a TO c").await.contains("0A000"));
    ok(&db, &mut s, "DROP VIEW j").await;
    ok(&db, &mut s, "ALTER TABLE l RENAME COLUMN a TO b").await;
    assert_eq!(one(&db, &mut s, "SELECT a FROM p").await, "2");
}

/// The settled side and what an ALTER does to it: a column it did not follow
/// read NULL there.
#[tokio::test(flavor = "multi_thread")]
async fn a_settled_rows_column_is_not_changed_under_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT) SETTLE WHEN (done)",
        "INSERT INTO carts VALUES (1, true, 1), (2, false, 2)",
        "SETTLE TABLE carts",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // (A type is given before a column is added, in PostgreSQL too.)
    for (sql, code, said) in [
        ("ALTER TABLE carts ADD COLUMN doc JSON", "0A000", "settling table"),
        ("ALTER TABLE carts ADD COLUMN n INT DEFAULT 7, ALTER COLUMN n TYPE BIGINT USING n + 1", "42703", "\"n\" does not exist"),
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains(code) && e.contains(said), "{sql}: {e}");
    }
    // The settled side's columns are the table's to say.
    let e = failed(&db, &mut s, "ALTER TABLE carts_settled RENAME COLUMN v TO w").await;
    assert!(e.contains("0A000") && e.contains("holds the settled rows of"), "{e}");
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

/// What an ALTER gives the rows of the table it gives the settled ones, as
/// though they had never moved. The rows are PostgreSQL 18's, of one table.
#[tokio::test(flavor = "multi_thread")]
async fn a_settled_row_is_given_what_an_alter_gives() {
    for grouped in [false, true] {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        for sql in [
            "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT) SETTLE WHEN (done AND (v IS NULL OR v > 0))",
            "INSERT INTO carts VALUES (1, true, 1), (2, false, 2), (4, true, NULL)",
            "SETTLE TABLE carts",
        ] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts_settled").await, "2");
        if grouped {
            move_waiting(&db, "carts_settled").await.unwrap();
        }
        let v = "SELECT coalesce(v::text, '-') FROM carts_all ORDER BY id";
        // Of both sides, or neither.
        for sql in ["BEGIN", "ALTER TABLE carts ALTER COLUMN v TYPE BIGINT USING v * 10", "ALTER TABLE carts ADD COLUMN a INT DEFAULT 7"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(column(&db, &mut s, "SELECT a FROM carts_all").await, ["7", "7", "7"]);
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(column(&db, &mut s, v).await, ["1", "2", "-"]);
        for (sql, code) in [
            // (The row that breaks it is a settled one.)
            ("ALTER TABLE carts ALTER COLUMN v TYPE SMALLINT USING CASE WHEN done THEN 40000 ELSE v END", "22003"),
            ("ALTER TABLE carts ADD COLUMN z INT NOT NULL", "23502"),
            ("ALTER TABLE carts ADD COLUMN z INT NOT NULL GENERATED ALWAYS AS (v + 1) STORED", "23502"),
            ("ALTER TABLE carts ADD COLUMN z INT DEFAULT 1 / 0", "22012"),
        ] {
            let e = failed(&db, &mut s, sql).await;
            assert!(e.contains(code), "{sql}: {e}");
            assert_eq!(column(&db, &mut s, v).await, ["1", "2", "-"], "{sql}");
            assert!(failed(&db, &mut s, "SELECT z FROM carts_settled").await.contains("42703"), "{sql}");
        }

        ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN a INT NOT NULL DEFAULT 7").await;
        assert_eq!(tag(&db, &mut s, "ALTER TABLE carts ALTER COLUMN v TYPE BIGINT USING v * 10").await, "ALTER TABLE");
        ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN g BIGINT GENERATED ALWAYS AS (v + a) STORED").await;
        // (The settled side keeps the values, not the expression.)
        let e = failed(&db, &mut s, "ALTER TABLE carts ALTER COLUMN g SET EXPRESSION AS (v)").await;
        assert!(e.contains("0A000") && e.contains("settling table"), "{e}");
        ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN u UUID DEFAULT gen_random_uuid(), ADD COLUMN t TIMESTAMPTZ DEFAULT now()").await;
        assert_eq!(one(&db, &mut s, "SELECT count(DISTINCT u) || ':' || count(DISTINCT t) FROM carts_all").await, "3:1");
        ok(&db, &mut s, "ALTER TABLE carts DROP COLUMN u, DROP COLUMN t").await;
        let all = "SELECT concat_ws('|', id, v, a, g) FROM carts_all ORDER BY id";
        assert_eq!(column(&db, &mut s, all).await, ["1|10|7|17", "2|20|7|27", "4|7"]);

        // What settles after it: the columns of the settled side are plain.
        ok(&db, &mut s, "INSERT INTO carts (id, done, v) VALUES (5, true, 5000000000)").await;
        ok(&db, &mut s, "ALTER TABLE carts ALTER COLUMN a SET DEFAULT 8").await;
        ok(&db, &mut s, "INSERT INTO carts (id, done, v) VALUES (6, true, 6)").await;
        assert_eq!(tag(&db, &mut s, "SETTLE TABLE carts").await, "SETTLE 2");
        let after = ["1|10|7|17", "2|20|7|27", "4|7", "5|5000000000|7|5000000007", "6|6|8|14"];
        assert_eq!(column(&db, &mut s, all).await, after);

        // Several at once, and one that is there.
        ok(&db, &mut s, "ALTER TABLE carts DROP COLUMN g").await;
        ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN x INT DEFAULT 1, ADD COLUMN y INT GENERATED ALWAYS AS (x + 1) STORED, DROP COLUMN a").await;
        ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN IF NOT EXISTS x INT DEFAULT 5").await;
        assert_eq!(column(&db, &mut s, "SELECT DISTINCT x || ':' || y FROM carts_all").await, ["1:2"]);

        // Not a type the rule cannot be asked over, nor one a view reads.
        let e = failed(&db, &mut s, "ALTER TABLE carts ALTER COLUMN done TYPE TEXT USING CASE WHEN done THEN 'yes' ELSE 'no' END").await;
        assert!(e.contains("SETTLE WHEN"), "{e}");
        ok(&db, &mut s, "CREATE VIEW xs AS SELECT x FROM carts_all").await;
        let e = failed(&db, &mut s, "ALTER TABLE carts ALTER COLUMN x TYPE BIGINT").await;
        assert!(e.contains("0A000") && e.contains("used by a view or rule"), "{e}");
        assert_eq!(column(&db, &mut s, "SELECT id FROM carts_all WHERE done ORDER BY id").await, ["1", "4", "5", "6"]);
    }
}

/// An ALTER of a settling table is one of both sides and of the view of
/// both, whose owner, grants and readers stay.
#[tokio::test(flavor = "multi_thread")]
async fn a_settling_tables_columns_are_altered_on_both_sides() {
    for grouped in [false, true] {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        for sql in [
            "CREATE ROLE reader LOGIN PASSWORD 'pw'",
            "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT) SETTLE WHEN (done AND v > 0)",
            "GRANT SELECT ON carts_all TO reader",
            "INSERT INTO carts VALUES (1, true, 1), (2, false, 2)",
            "SETTLE TABLE carts",
            "CREATE VIEW up AS SELECT v + 1 AS n FROM carts_all",
            "CREATE VIEW st AS SELECT * FROM carts_all",
        ] {
            ok(&db, &mut s, sql).await;
        }
        if grouped {
            move_waiting(&db, "carts_settled").await.unwrap();
        }
        let whole = "SELECT id || ':' || w FROM carts_all ORDER BY id";
        // Undone with its block, and done.
        for sql in ["BEGIN", "ALTER TABLE carts RENAME COLUMN v TO w"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(column(&db, &mut s, whole).await, ["1:1", "2:2"]);
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(column(&db, &mut s, "SELECT v FROM carts_all ORDER BY id").await, ["1", "2"]);
        assert_eq!(tag(&db, &mut s, "ALTER TABLE carts RENAME COLUMN v TO w").await, "ALTER TABLE");
        assert_eq!(column(&db, &mut s, whole).await, ["1:1", "2:2"]);
        assert_eq!(column(&db, &mut s, "SELECT n FROM up ORDER BY n").await, ["2", "3"]);
        // (PostgreSQL's view shows what its columns were called.)
        assert_eq!(column(&db, &mut s, "SELECT v FROM st ORDER BY id").await, ["1", "2"]);
        // The rule reads the column under its new name.
        for sql in ["INSERT INTO carts VALUES (3, true, 0), (4, true, 4)", "SETTLE TABLE carts"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(column(&db, &mut s, "SELECT id FROM carts_settled ORDER BY id").await, ["1", "4"]);
        // A new column is there at once, NULL for what settled before it.
        for sql in ["ALTER TABLE carts ADD COLUMN c TEXT", "INSERT INTO carts VALUES (5, false, 5, 'x')"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(column(&db, &mut s, "SELECT coalesce(c, '-') FROM carts_all ORDER BY id").await, ["-", "-", "-", "-", "x"]);
        // What the rule or a view needs is not dropped.
        assert!(failed(&db, &mut s, "ALTER TABLE carts DROP COLUMN w").await.contains("SETTLE WHEN"));
        ok(&db, &mut s, "CREATE VIEW cs AS SELECT c FROM carts_all").await;
        let e = failed(&db, &mut s, "ALTER TABLE carts DROP COLUMN c").await;
        assert!(e.contains("2BP01") && e.contains("view cs"), "{e}");
        s.state.principal = Principal { name: "reader".to_string(), superuser: false, authenticated: true };
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts_all").await, "5");
        assert!(failed(&db, &mut s, "SELECT * FROM carts").await.contains("42501"));
        assert!(failed(&db, &mut s, "ALTER TABLE carts RENAME COLUMN w TO v").await.contains("42501"));
    }
}

/// A settling table made under a quoted name with capitals is found by its
/// ALTER, its rename and its drop: one side alone was changed.
#[tokio::test(flavor = "multi_thread")]
async fn a_settling_table_with_capitals_is_altered_on_both_sides() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE \"Carts\" (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT) SETTLE WHEN (done AND v > 0)",
        "INSERT INTO \"Carts\" VALUES (1, true, 1), (2, false, 2)",
        "SETTLE TABLE \"Carts\"",
        "ALTER TABLE \"Carts\" RENAME COLUMN v TO w",
        "INSERT INTO \"Carts\" VALUES (3, true, 3)",
        "SETTLE TABLE \"Carts\"",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT w FROM \"Carts_settled\" ORDER BY id").await, ["1", "3"]);
    assert_eq!(column(&db, &mut s, "SELECT w FROM \"Carts_all\" ORDER BY id").await, ["1", "2", "3"]);
    let tables = "SELECT count(*) FROM pg_rdb_settling_tables";
    assert_eq!(one(&db, &mut s, tables).await, "1");
    ok(&db, &mut s, "ALTER TABLE \"Carts\" RENAME TO \"Trays\"").await;
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE \"Trays\"").await, "SETTLE 0");
    ok(&db, &mut s, "DROP VIEW \"Carts_all\"").await;
    ok(&db, &mut s, "DROP TABLE \"Trays\"").await;
    assert_eq!(one(&db, &mut s, tables).await, "0");
}

/// In a block, SETTLE TABLE is a statement of that block: it moves what the
/// block changed, is undone with it, and leaves the block open.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_in_a_block_is_the_blocks() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let mut other = session(&db);
    for sql in [
        "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE items (id INT PRIMARY KEY, cart INT REFERENCES carts(id))",
        "INSERT INTO carts SELECT i, i = 1 FROM generate_series(1, 5) i",
        "INSERT INTO items VALUES (1, 3)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let sides = ["SELECT count(*) FROM carts", "SELECT count(*) FROM carts_settled", "SELECT count(*) FROM carts_all"];
    async fn counts(db: &Arc<Database>, s: &mut Session, sides: &[&str]) -> Vec<String> {
        let mut out = Vec::new();
        for sql in sides {
            out.push(one(db, s, sql).await);
        }
        out
    }
    for end in ["ROLLBACK", "COMMIT"] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "UPDATE carts SET done = true WHERE id IN (2, 3)").await;
        assert_eq!(tag(&db, &mut s, "SETTLE TABLE carts").await, "SETTLE 2");
        assert_eq!(counts(&db, &mut s, &sides).await, ["3", "2", "5"]);
        // Nobody else sees it yet, and the block goes on.
        assert_eq!(counts(&db, &mut other, &sides).await, ["5", "0", "5"]);
        ok(&db, &mut s, "INSERT INTO carts VALUES (6, true)").await;
        ok(&db, &mut s, "SAVEPOINT more").await;
        assert_eq!(tag(&db, &mut s, "SETTLE TABLE carts").await, "SETTLE 1");
        ok(&db, &mut s, "ROLLBACK TO SAVEPOINT more").await;
        assert_eq!(counts(&db, &mut s, &sides).await, ["4", "2", "6"]);
        ok(&db, &mut s, end).await;
        let left: &[&str] = if end == "COMMIT" { &["4", "2", "6"] } else { &["5", "0", "5"] };
        assert_eq!(counts(&db, &mut other, &sides).await, left);
    }
    assert_eq!(column(&db, &mut s, "SELECT id FROM carts WHERE done ORDER BY id").await, ["3", "6"]);

    // One that finds nothing, or no settling table: the block is as it was,
    // or failed as by any statement.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "UPDATE carts SET done = false").await;
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE carts").await, "SETTLE 0");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts WHERE done").await, "0");
    ok(&db, &mut s, "BEGIN").await;
    assert!(failed(&db, &mut s, "SETTLE TABLE items").await.contains("42809"));
    assert!(failed(&db, &mut s, "SELECT 1").await.contains("25P02"));
    ok(&db, &mut s, "ROLLBACK").await;

    // Under one snapshot, a row changed since is a conflict.
    ok(&db, &mut s, "UPDATE carts SET done = true WHERE id = 4").await;
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts WHERE done").await, "1");
    ok(&db, &mut other, "UPDATE carts SET done = false WHERE id = 4").await;
    let e = failed(&db, &mut s, "SETTLE TABLE carts").await;
    assert!(e.contains("40001"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(counts(&db, &mut s, &sides).await, ["4", "2", "6"]);
}

/// A database on disk, opened again.
async fn opened(dir: &std::path::Path, name: &str) -> Arc<Database> {
    crate::replication::test_support::init_globals();
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

/// Lets go of a database opened by [`opened`].
async fn closed(s: Session, db: Arc<Database>, dir: &std::path::Path) {
    drop(s);
    // (A move behind a statement may still hold it.)
    for _ in 0..100 {
        if Arc::strong_count(&db) == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    #[cfg(feature = "broker")]
    db.broker.shutdown();
    drop(db);
    crate::core::wal::remove_for(&dir.to_string_lossy());
}

/// A JSONB column settles with its row, one added later too, and is read
/// through the view of both; as after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_settling_table_takes_jsonb() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path(), "settle_jsonb").await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE ev (id INT PRIMARY KEY, done BOOLEAN NOT NULL, e JSONB) SETTLE WHEN (done AND (e->>'k') <> 'stay')",
        "INSERT INTO ev VALUES (1, true, '{\"k\": \"a\", \"n\": [1, 2]}'), (2, false, '{\"k\": \"b\"}'), (3, true, NULL), (4, true, '{\"k\": \"stay\"}')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE ev").await, "SETTLE 1");
    // Undone with its block.
    for sql in ["BEGIN", "ALTER TABLE ev ADD COLUMN doc JSONB", "INSERT INTO ev VALUES (9, true, '{\"k\": \"c\"}', '{}')", "ROLLBACK"] {
        ok(&db, &mut s, sql).await;
    }
    assert!(failed(&db, &mut s, "SELECT doc FROM ev_all").await.contains("42703"));
    for sql in [
        "ALTER TABLE ev ADD COLUMN doc JSONB",
        "INSERT INTO ev VALUES (5, true, '{\"k\": \"d\"}', '{\"x\": {\"y\": \"deep\"}}'), (6, false, '{\"k\": \"e\"}', '{\"x\": 1}')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE ev").await, "SETTLE 1");
    async fn read(db: &Arc<Database>, s: &mut Session) {
        assert_eq!(column(db, s, "SELECT id FROM ev_settled ORDER BY id").await, ["1", "5"]);
        assert_eq!(column(db, s, "SELECT coalesce(e->>'k', '-') FROM ev_all ORDER BY id").await, ["a", "b", "-", "stay", "d", "e"]);
        assert_eq!(column(db, s, "SELECT id FROM ev_all WHERE doc IS NOT NULL ORDER BY id").await, ["5", "6"]);
        assert_eq!(one(db, s, "SELECT doc->'x'->>'y' FROM ev_all WHERE id = 5").await, "deep");
        assert_eq!(one(db, s, "SELECT e->'n'->>1 FROM ev_all WHERE id = 1").await, "2");
    }
    read(&db, &mut s).await;
    move_waiting(&db, "ev_settled").await.unwrap();
    read(&db, &mut s).await;
    closed(s, db, dir.path()).await;

    let db = opened(dir.path(), "settle_jsonb").await;
    let mut s = session(&db);
    read(&db, &mut s).await;
    ok(&db, &mut s, "ALTER TABLE ev RENAME COLUMN doc TO d").await;
    assert_eq!(one(&db, &mut s, "SELECT d->'x'->>'y' FROM ev_all WHERE id = 5").await, "deep");
    closed(s, db, dir.path()).await;
    let db = opened(dir.path(), "settle_jsonb").await;
    let mut s = session(&db);
    assert_eq!(one(&db, &mut s, "SELECT d->'x'->>'y' FROM ev_all WHERE id = 5").await, "deep");
    closed(s, db, dir.path()).await;
}

/// A dropped column goes from both sides and from the view of both.
#[tokio::test(flavor = "multi_thread")]
async fn a_settling_tables_column_is_dropped_on_both_sides() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT, c TEXT) SETTLE WHEN (done)",
        "INSERT INTO carts VALUES (1, true, 1, 'a'), (2, false, 2, 'b')",
        "SETTLE TABLE carts",
        "BEGIN",
        "ALTER TABLE carts DROP COLUMN v",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let row = |v: &[&str]| v.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>();
    let short = [row(&["1", "t", "a"]), row(&["2", "f", "b"])];
    assert_eq!(pg_rows(&db, &mut s, "SELECT * FROM carts_all ORDER BY id").await, short);
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(column(&db, &mut s, "SELECT v FROM carts_all ORDER BY id").await, ["1", "2"]);
    ok(&db, &mut s, "ALTER TABLE carts DROP COLUMN v").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT * FROM carts_all ORDER BY id").await, short);
    // One made again under the name is a new one.
    ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN v INT").await;
    assert_eq!(one(&db, &mut s, "SELECT count(v) FROM carts_all").await, "0");
    ok(&db, &mut s, "UPDATE carts SET done = true").await;
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE carts").await, "SETTLE 1");
}

/// The same of a partitioned table, whose ALTER is carried to its
/// partitions, and of a rollup of it, which keeps expressions of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_tables_views_follow_a_renamed_column() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, k INT, v INT) WITH (partition_interval = '1 month')",
        "INSERT INTO hits SELECT '2026-01-05 10:00:00+00'::timestamptz + i * INTERVAL '1 hour', i % 2, i FROM generate_series(1, 100) i",
        "CREATE VIEW per AS SELECT sum(v) AS total FROM hits",
        "CREATE MATERIALIZED VIEW roll WITH (refresh = 'continuous') AS \
         SELECT time_bucket('1 day', ts) AS day, k, sum(v) AS total FROM hits WHERE v > 0 GROUP BY time_bucket('1 day', ts), k",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // 2 + 4 + … + 100, and 1 + 3 + … + 99.
    async fn rolled(db: &Arc<Database>, s: &mut Session) -> [String; 2] {
        [one(db, s, "SELECT sum(total) FROM roll WHERE k = 0").await, one(db, s, "SELECT sum(total) FROM roll WHERE k = 1").await]
    }
    assert_eq!(rolled(&db, &mut s).await, ["2550", "2500"]);
    assert!(failed(&db, &mut s, "ALTER TABLE hits DROP COLUMN v").await.contains("2BP01"));
    for sql in ["BEGIN", "ALTER TABLE hits RENAME COLUMN v TO w"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(one(&db, &mut s, "SELECT total FROM per").await, "5050");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT total FROM per").await, "5050");
    // Another column under the old name is not the one they read.
    for sql in [
        "ALTER TABLE hits RENAME COLUMN v TO w",
        "ALTER TABLE hits ADD COLUMN v INT",
        "INSERT INTO hits (ts, k, w, v) VALUES ('2026-01-20 10:00:00+00', 0, 1, 1000)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(rolled(&db, &mut s).await, ["2551", "2500"]);
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW roll").await;
    assert_eq!(rolled(&db, &mut s).await, ["2551", "2500"]);
    assert_eq!(one(&db, &mut s, "SELECT total FROM per").await, "5051");
}

/// The options a dump of `db` gives table `name`, as `pg_dump` reads them.
async fn dumped_options(db: &Arc<Database>, name: &str) -> String {
    let mut s = session(db);
    ok(db, &mut s, "SET synchronize_seqscans TO off").await;
    let asked = "SELECT c.relname, c.relkind, c.relpersistence, c.reloptions FROM pg_class c WHERE c.relkind IN ('r', 'S', 'v')\nORDER BY c.oid";
    let rows = pg_rows(db, &mut s, asked).await;
    let row = rows.into_iter().find(|row| row[0].as_deref() == Some(name)).expect(name);
    row[3].clone().unwrap_or_default()
}

/// A dump carries the rule. The restored table settles nothing until its
/// owner says so: its foreign keys come after its rows, and found the rows
/// that they reference gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_dump_carries_the_rule_and_the_restored_table_waits() {
    const RULE: &str = "note = 'it''s \"done\"' OR made < now() - '1 day'::interval";
    const OPTION: &str = r#"{"settle_when=note = 'it''s \"done\"' OR made < now() - '1 day'::interval"}"#;
    const ROWS: &str = "INSERT INTO carts VALUES (1, 'it''s \"done\"', now()), (2, 'open', now()), (3, NULL, now() - INTERVAL '3 days')";
    let first = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&first);
    ok(&first, &mut s, &format!("CREATE SETTLING TABLE carts (id INT PRIMARY KEY, note TEXT, made TIMESTAMPTZ) SETTLE WHEN ({RULE})")).await;
    ok(&first, &mut s, ROWS).await;
    let shown = "SELECT table_name, rule, settled_table, whole_view, rows_settled, held FROM pg_rdb_settling_tables";
    let texts = |row: &[&str]| vec![row.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>()];
    assert_eq!(pg_rows(&first, &mut s, shown).await, texts(&["carts", RULE, "carts_settled", "carts_all", "0", "f"]));
    assert_eq!(dumped_options(&first, "carts").await, OPTION);
    assert_eq!(dumped_options(&first, "carts_settled").await, "");

    // In a dump's order: the tables, their view, the rows, the keys.
    let again = crate::replication::test_support::in_memory_database().await;
    let mut r = session(&again);
    let quoted = RULE.replace('\'', "''");
    for sql in [
        format!("CREATE TABLE public.carts (\n    id integer NOT NULL,\n    note text,\n    made timestamp with time zone\n)\nWITH (settle_when='{quoted}');").as_str(),
        "CREATE TABLE public.carts_settled (\n    id integer NOT NULL,\n    note text,\n    made timestamp with time zone\n) USING column_only;",
        "CREATE VIEW public.carts_all AS\n SELECT id, note, made FROM public.carts UNION ALL SELECT id, note, made FROM public.carts_settled;",
        "CREATE TABLE public.items (\n    id integer NOT NULL,\n    cart integer\n);",
        ROWS,
        "INSERT INTO carts_settled VALUES (9, 'gone', now())",
        "INSERT INTO items VALUES (1, 1), (2, 2)",
        "ALTER TABLE ONLY public.carts ADD CONSTRAINT carts_pkey PRIMARY KEY (id);",
    ] {
        ok(&again, &mut r, sql).await;
    }
    move_waiting(&again, "carts_settled").await.unwrap();
    pass_now(&again).await;
    assert_eq!(one(&again, &mut r, "SELECT count(*) FROM carts").await, "3");
    ok(&again, &mut r, "ALTER TABLE ONLY public.items ADD CONSTRAINT items_cart_fkey FOREIGN KEY (cart) REFERENCES public.carts(id);").await;
    assert_eq!(pg_rows(&again, &mut r, shown).await, texts(&["carts", RULE, "carts_settled", "carts_all", "1", "t"]));
    assert_eq!(dumped_options(&again, "carts").await, OPTION);

    // Rolled back, it is held as it was.
    ok(&again, &mut r, "BEGIN").await;
    assert_eq!(tag(&again, &mut r, "SETTLE TABLE carts").await, "SETTLE 1");
    ok(&again, &mut r, "ROLLBACK").await;
    assert_eq!(one(&again, &mut r, "SELECT held FROM pg_rdb_settling_tables").await, "t");
    // The rows that settle in the first one, but for the one that is
    // referenced.
    assert_eq!(tag(&again, &mut r, "SETTLE TABLE carts").await, "SETTLE 1");
    assert_eq!(column(&again, &mut r, "SELECT id FROM carts_all ORDER BY id").await, ["1", "2", "3", "9"]);
    assert_eq!(one(&again, &mut r, "SELECT held FROM pg_rdb_settling_tables").await, "f");
    ok(&again, &mut r, "DELETE FROM items WHERE cart = 1").await;
    pass_now(&again).await;
    assert_eq!(column(&again, &mut r, "SELECT id FROM carts").await, ["2"]);
    assert_eq!(tag(&first, &mut s, "SETTLE TABLE carts").await, "SETTLE 2");
    assert_eq!(column(&first, &mut s, "SELECT id FROM carts").await, ["2"]);
}

/// The view of both sides is known by the name it was given last: a later
/// column goes into it, and a dump names it. Rolled back, by the old one.
#[tokio::test(flavor = "multi_thread")]
async fn the_view_of_both_sides_can_be_renamed() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE SETTLING TABLE carts (id INT PRIMARY KEY, done BOOLEAN) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "INSERT INTO carts VALUES (1, true), (2, false)").await;
    let named = "SELECT whole_view FROM pg_rdb_settling_tables";
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER VIEW carts_all RENAME TO carts_whole").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, named).await, "carts_all");
    ok(&db, &mut s, "ALTER VIEW carts_all RENAME TO carts_whole").await;
    assert_eq!(one(&db, &mut s, named).await, "carts_whole");
    ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN note TEXT").await;
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE carts").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT id FROM carts_whole WHERE note IS NULL ORDER BY id").await, ["1", "2"]);
    failed(&db, &mut s, "SELECT * FROM carts_all").await;
    assert!(dumped_options(&db, "carts").await.contains("whole_view=carts_whole"));
}

/// What a dump's rule says is looked at when the table's owner lets it
/// settle, and only then does it.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_table_is_let_go_by_its_owner() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE maker LOGIN PASSWORD 'pw'",
        "CREATE ROLE other LOGIN PASSWORD 'pw'",
        "CREATE TABLE t (id INT PRIMARY KEY, done BOOLEAN) WITH (settle_when = done, settled_table = past, whole_view = t_both)",
        "INSERT INTO t VALUES (1, true), (2, false)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // Without its other side it stays a table as any other.
    let e = failed(&db, &mut s, "SETTLE TABLE t").await;
    assert!(e.contains("55000") && e.contains("\"past\""), "{e}");
    ok(&db, &mut s, "ALTER TABLE t ADD COLUMN note TEXT").await;
    for sql in [
        "CREATE TABLE past (id INT, done BOOLEAN) USING column_only",
        "CREATE VIEW t_both AS SELECT id, done FROM t UNION ALL SELECT id, done FROM past",
        "ALTER TABLE t OWNER TO maker",
        "GRANT SELECT, DELETE ON t TO other",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(dumped_options(&db, "t").await, r#"{"settle_when=done","settled_table=past","whole_view=t_both"}"#);
    let superuser = s.state.principal.clone();
    let as_role = |name: &str| Principal { name: name.to_string(), superuser: false, authenticated: true };
    // By another role, or over what another role owns: not.
    s.state.principal = as_role("other");
    assert!(failed(&db, &mut s, "SETTLE TABLE t").await.contains("42501"));
    s.state.principal = as_role("maker");
    for sql in ["SETTLE TABLE t", "ALTER SETTLING TABLE t SETTLE WHEN (true)", "DROP SETTLING TABLE t"] {
        assert!(failed(&db, &mut s, sql).await.contains("42501"), "{sql}");
    }
    s.state.principal = superuser.clone();
    for sql in ["ALTER TABLE past OWNER TO maker", "ALTER VIEW t_both OWNER TO maker"] {
        ok(&db, &mut s, sql).await;
    }
    s.state.principal = as_role("maker");
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE t").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT id FROM t_both ORDER BY id").await, ["1", "2"]);
    // A column of before is on the other side too by now.
    assert_eq!(column(&db, &mut s, "SELECT id FROM past WHERE note IS NULL").await, ["1"]);
    s.state.principal = superuser;

    // A rule that does not fit the table is told of, and another taken.
    for sql in [
        "CREATE TABLE u (id INT) WITH (settle_when = 'no_such_column')",
        "CREATE TABLE u_settled (id INT) USING column_only",
        "CREATE VIEW u_all AS SELECT id FROM u UNION ALL SELECT id FROM u_settled",
        "INSERT INTO u VALUES (1), (2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert!(failed(&db, &mut s, "SETTLE TABLE u").await.contains("no_such_column"));
    assert_eq!(one(&db, &mut s, "SELECT held FROM pg_rdb_settling_tables WHERE table_name = 'u'").await, "t");
    ok(&db, &mut s, "ALTER SETTLING TABLE u SETTLE WHEN (id = 1)").await;
    pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM u").await, ["2"]);

    // What takes no rule refuses it, and none is left of a dropped table.
    assert!(failed(&db, &mut s, "CREATE TABLE v (id INT) WITH (settle_when = 'id = 1) OR (true')").await.contains("22023"));
    ok(&db, &mut s, "CREATE TABLE v (id INT) WITH (settle_when = 'id = 1')").await;
    ok(&db, &mut s, "ALTER TABLE v RENAME TO w").await;
    assert_eq!(one(&db, &mut s, "SELECT rule FROM pg_rdb_settling_tables WHERE table_name = 'w'").await, "id = 1");
    ok(&db, &mut s, "DROP TABLE w").await;
    assert_eq!(column(&db, &mut s, "SELECT table_name FROM pg_rdb_settling_tables").await, ["t", "u"]);
}

/// Settled rows come back to be changed, all of them or none.
#[tokio::test(flavor = "multi_thread")]
async fn settled_rows_come_back() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE us (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note TEXT, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "INSERT INTO us (note, done) SELECT 'n' || i, i <= 4 FROM generate_series(1, 6) i",
        "SETTLE TABLE us",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // From row groups, and with a row in a row file beside them.
    move_waiting(&db, "us_settled").await.unwrap();
    ok(&db, &mut s, "UPDATE us SET done = true WHERE id = 5").await;
    ok(&db, &mut s, "SETTLE TABLE us").await;
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(tag(&db, &mut s, "UNSETTLE TABLE us WHERE (id IN (1, 5))").await, "UNSETTLE 2");
    assert_eq!(column(&db, &mut s, "SELECT id FROM us ORDER BY id").await, ["1", "5", "6"]);
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM us").await, ["6"]);

    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(tag(&db, &mut s, "UNSETTLE TABLE us WHERE (id IN (1, 5))").await, "UNSETTLE 2");
    ok(&db, &mut s, "UPDATE us SET done = false, note = 'again' WHERE id = 1").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(tag(&db, &mut s, "UNSETTLE TABLE us WHERE (id = 99)").await, "UNSETTLE 0");
    assert_eq!(column(&db, &mut s, "SELECT id FROM us_settled ORDER BY id").await, ["2", "3", "4"]);
    // The one whose rule still holds goes again.
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE us").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT note FROM us ORDER BY id").await, ["again", "n6"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM us_all ORDER BY id").await, ["1", "2", "3", "4", "5", "6"]);

    // Its key was given to another row: nothing is moved.
    ok(&db, &mut s, "INSERT INTO us OVERRIDING SYSTEM VALUE VALUES (3, 'new', false)").await;
    assert!(failed(&db, &mut s, "UNSETTLE TABLE us WHERE (id >= 2)").await.contains("23505"));
    assert_eq!(column(&db, &mut s, "SELECT id FROM us_settled ORDER BY id").await, ["2", "3", "4", "5"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM us ORDER BY id").await, ["1", "3", "6"]);
    for (sql, code) in [
        ("UNSETTLE TABLE us", "42601"),
        ("UNSETTLE TABLE us WHERE (id IN (SELECT 1))", "0A000"),
        ("UNSETTLE TABLE us WHERE (random() < 0.5)", "0A000"),
        ("UNSETTLE TABLE us_settled WHERE (true)", "42809"),
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains(code), "{sql}: {e}");
    }

    // By a role with the rights of an INSERT here and a DELETE there.
    for sql in ["CREATE ROLE clerk LOGIN PASSWORD 'pw'", "GRANT SELECT, INSERT ON us TO clerk", "GRANT SELECT ON us_settled TO clerk"] {
        ok(&db, &mut s, sql).await;
    }
    let superuser = s.state.principal.clone();
    let clerk = Principal { name: "clerk".to_string(), superuser: false, authenticated: true };
    s.state.principal = clerk.clone();
    assert!(failed(&db, &mut s, "UNSETTLE TABLE us WHERE (id = 2)").await.contains("42501"));
    s.state.principal = superuser;
    ok(&db, &mut s, "GRANT DELETE ON us_settled TO clerk").await;
    s.state.principal = clerk;
    assert_eq!(tag(&db, &mut s, "UNSETTLE TABLE us WHERE (id = 2)").await, "UNSETTLE 1");
}

/// They come back through the table's INSERT triggers, of every kind.
#[tokio::test(flavor = "multi_thread")]
async fn settled_rows_come_back_through_the_insert_triggers() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE seen (n INT)",
        "CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen VALUES (NEW.id); RETURN NEW; END $$",
        "CREATE FUNCTION once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen VALUES (0); RETURN NULL; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (at, (when, seen)) in [
        ("AFTER INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION keep()", "1"),
        ("BEFORE INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION keep()", "1"),
        ("AFTER INSERT ON {t} FOR EACH STATEMENT EXECUTE FUNCTION once()", "0"),
    ]
    .into_iter()
    .enumerate()
    {
        let t = format!("ut{at}");
        for sql in [
            "CREATE SETTLING TABLE {t} (id INT PRIMARY KEY, v INT) SETTLE WHEN (v > 5)",
            "INSERT INTO {t} VALUES (1, 9)",
            "SETTLE TABLE {t}",
            &format!("CREATE TRIGGER tr {when}"),
            "DELETE FROM seen",
        ] {
            ok(&db, &mut s, &sql.replace("{t}", &t)).await;
        }
        assert_eq!(tag(&db, &mut s, &format!("UNSETTLE TABLE {t} WHERE (id = 1)")).await, "UNSETTLE 1", "{when}");
        assert_eq!(column(&db, &mut s, &format!("SELECT id FROM {t}")).await, ["1"], "{when}");
        assert_eq!(column(&db, &mut s, "SELECT n FROM seen").await, [seen], "{when}");
    }
}

/// The catalogue's row counts have the rows in row groups, which no slot of
/// the row file holds: they were 0.
#[tokio::test(flavor = "multi_thread")]
async fn the_catalogue_counts_the_rows_in_row_groups() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE co (id INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO co SELECT g FROM generate_series(1, 5000) g").await;
    move_waiting(&db, "co").await.unwrap();
    let live = "SELECT n_live_tup::bigint FROM pg_stat_user_tables WHERE relname = 'co'";
    assert_eq!(one(&db, &mut s, "SELECT reltuples::bigint FROM pg_class WHERE relname = 'co'").await, "5000");
    assert_eq!(one(&db, &mut s, live).await, "5000");
    ok(&db, &mut s, "DELETE FROM co WHERE id <= 1000").await;
    assert_eq!(one(&db, &mut s, live).await, "4000");
    ok(&db, &mut s, "CREATE TABLE ce (id INT) USING column_only").await;
    assert_eq!(one(&db, &mut s, "SELECT reltuples::bigint FROM pg_class WHERE relname = 'ce'").await, "0");
}

/// `GROUP BY` of computed keys named without an `AS`, in a continuous view.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_view_takes_a_name_without_an_as() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ANALYTICS TABLE ba (ts TIMESTAMPTZ NOT NULL, tn BIGINT, u INT, kd TEXT)").await;
    ok(&db, &mut s, "INSERT INTO ba VALUES ('2025-01-01 00:00:00+00', 4, 1, 'x'), ('2025-01-02 00:00:00+00', 7, 2, 'y')").await;
    for (at, (query, want)) in [
        ("SELECT tn%3 t, count(*) c FROM ba GROUP BY 1", "1|2"),
        ("SELECT tn%3 t, count(*) c FROM ba GROUP BY tn%3", "1|2"),
        ("SELECT u/2 t, count(*) c FROM ba GROUP BY t", "0|1,1|1"),
        ("SELECT kd||'a' t, count(*) c FROM ba GROUP BY 1", "xa|1,ya|1"),
        ("SELECT CASE WHEN u > 1 THEN 1 ELSE 0 END t, count(*) c FROM ba GROUP BY 1", "0|1,1|1"),
        ("SELECT tn%3 t, sum(tn)+1 c FROM ba GROUP BY 1", "1|12"),
        ("SELECT tn%3 t, count(*)*2 c FROM ba GROUP BY 1", "1|4"),
    ]
    .into_iter()
    .enumerate()
    {
        ok(&db, &mut s, &format!("CREATE MATERIALIZED VIEW ba{at} WITH (refresh = 'continuous') AS {query}")).await;
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW ba{at}")).await;
        assert_eq!(column(&db, &mut s, &format!("SELECT t || '|' || c FROM ba{at} ORDER BY 1")).await.join(","), want, "{query}");
    }
}

/// A view whose output has the table's own name, or the dropped column's,
/// does not read the column.
#[tokio::test(flavor = "multi_thread")]
async fn an_alias_of_a_view_is_no_column_it_reads() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE c (k INT, z INT)",
        "CREATE VIEW v1 AS SELECT count(*) c FROM c",
        "CREATE VIEW v2 AS SELECT k AS c FROM c",
        "CREATE VIEW v3 AS SELECT count(*) z FROM c",
        "CREATE VIEW v4 AS SELECT k c FROM c ORDER BY c",
        "ALTER TABLE c DROP COLUMN z",
        "INSERT INTO c VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(column(&db, &mut s, "SELECT * FROM v3").await, ["1"]);
    assert!(failed(&db, &mut s, "ALTER TABLE c DROP COLUMN k").await.contains("2BP01"));
}

/// A view over a column-only table keeps its columns from a drop, and goes
/// with CASCADE; the rows in groups are read without the column.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_column_of_a_column_only_table_takes_its_views() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cv (id INT, a INT, b INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO cv VALUES (1, 10, 100), (2, 20, 200)").await;
    super::declared_partition_statements::analytics::move_waiting(&db, "cv").await.unwrap();
    ok(&db, &mut s, "INSERT INTO cv VALUES (3, 30, 300)").await;
    ok(&db, &mut s, "CREATE VIEW of_a AS SELECT id, a FROM cv").await;
    ok(&db, &mut s, "CREATE VIEW of_b AS SELECT id, b FROM cv").await;
    let e = failed(&db, &mut s, "ALTER TABLE cv DROP COLUMN a").await;
    assert!(e.contains("2BP01"), "{e}");
    ok(&db, &mut s, "ALTER TABLE cv DROP COLUMN a CASCADE").await;
    assert!(failed(&db, &mut s, "SELECT * FROM of_a").await.contains("42P01"));
    assert_eq!(column(&db, &mut s, "SELECT b FROM of_b ORDER BY id").await, ["100", "200", "300"]);
    assert_eq!(column(&db, &mut s, "SELECT sum(b) FROM cv").await, ["600"]);
}

/// Breaks when a peer asks of the settled rows' table what a client is told:
/// that its columns are changed by an `ALTER` of the other.
#[tokio::test(flavor = "multi_thread")]
async fn an_alter_of_a_settling_table_reaches_a_replica() {
    let (first, second) = two_nodes().await;
    let (mut s, mut t) = (session(&first), session(&second));
    for sql in [
        "CREATE SETTLING TABLE ca (id INT PRIMARY KEY, done BOOLEAN, v INT) SETTLE WHEN (done)",
        "ALTER TABLE ca ADD COLUMN note TEXT DEFAULT 'n'",
        "ALTER TABLE ca ALTER COLUMN v TYPE BIGINT USING v * 2",
        "ALTER TABLE ca RENAME COLUMN note TO said",
        "ALTER TABLE ca DROP COLUMN v",
    ] {
        ok(&first, &mut s, sql).await;
    }
    let columns = "SELECT string_agg(table_name || '.' || column_name || ' ' || data_type, ',' ORDER BY table_name, ordinal_position) \
                   FROM information_schema.columns WHERE table_name IN ('ca', 'ca_settled')";
    let here = one(&first, &mut s, columns).await;
    assert_eq!(here.matches(".said text").count(), 2, "{here}");
    until(&second, &mut t, columns, &here).await;
}
