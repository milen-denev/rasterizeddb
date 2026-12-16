//! Writes in a transaction block that meet another session: one that waits
//! for a row and is run again applies each row once, and undoing a savepoint
//! undoes nobody else's.

use std::time::Duration;

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn connect(server: &TestServer) -> Client {
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    client
}

async fn run(client: &Client, sql: &str) {
    client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

async fn shown(client: &Client, sql: &str) -> String {
    let rows = client.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let cells = rows.iter().filter_map(|m| match m {
        SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("~")).collect::<Vec<_>>().join(":")),
        _ => None,
    });
    cells.collect::<Vec<_>>().join(" ")
}

const SETUP: &str = "DROP TABLE IF EXISTS c; DROP TABLE IF EXISTS w; DROP TABLE IF EXISTS src;
    CREATE TABLE w (id INT PRIMARY KEY, k VARCHAR NOT NULL, u VARCHAR UNIQUE, n INT);
    INSERT INTO w SELECT g, 'k' || g, 'u' || g, 0 FROM generate_series(1, 6) g;
    CREATE TABLE c (id INT PRIMARY KEY, w INT REFERENCES w (id) ON DELETE CASCADE);
    INSERT INTO c SELECT g, g FROM generate_series(1, 6) g;
    CREATE TABLE src (id INT PRIMARY KEY, add INT); INSERT INTO src SELECT g, 1 FROM generate_series(1, 6) g;";

const SETUP_PARTS: &str = "DROP TABLE IF EXISTS c; DROP TABLE IF EXISTS w;
    CREATE TABLE w (id INT PRIMARY KEY, k VARCHAR NOT NULL, n INT) PARTITION BY RANGE (id);
    CREATE TABLE w1 PARTITION OF w FOR VALUES FROM (0) TO (3);
    CREATE TABLE w2 PARTITION OF w FOR VALUES FROM (3) TO (100);
    INSERT INTO w SELECT g, 'k' || g, 0 FROM generate_series(1, 6) g;";

/// What a write that waited leaves: each row's `id:n:k`.
async fn waited(server: &TestServer, setup: &str, held: &str, end: &str, write: &str) -> (u64, String) {
    let (look, holder, writer) = (connect(server).await, connect(server).await, connect(server).await);
    run(&look, setup).await;
    run(&holder, "BEGIN").await;
    run(&holder, held).await;
    run(&writer, "BEGIN").await;
    let waiting = async {
        let messages = writer.simple_query(write).await.unwrap_or_else(|e| panic!("{write}: {e:?}"));
        messages.iter().find_map(|m| if let SimpleQueryMessage::CommandComplete(n) = m { Some(*n) } else { None }).expect("a count")
    };
    let ends = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        run(&holder, end).await;
    };
    let (count, ()) = tokio::join!(waiting, ends);
    run(&writer, "COMMIT").await;
    (count, shown(&look, "SELECT id, n, k FROM w ORDER BY id").await)
}

/// The rows written before the one a statement waited for were written again
/// when it went on: `n + 1` was 2 in each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_waited_in_a_block_applies_each_row_once() {
    let server = TestServer::start().await.expect("start");
    let each = |row: &dyn Fn(i32) -> Option<String>| (1..=6).filter_map(row).collect::<Vec<_>>().join(" ");
    let one = |i: i32| Some(format!("{i}:1:k{i}"));
    let mut wrong = Vec::new();
    let holds = "UPDATE w SET n = 100 WHERE id = 4";
    for (setup, write, longer) in [
        (SETUP, "UPDATE w SET n = n + 1", ""),
        (SETUP, "UPDATE w SET n = n + 1, k = k || 'xxxxxxxx'", "xxxxxxxx"),
        (SETUP, "UPDATE w SET n = n + 1 WHERE id IN (1, 2, 3, 4, 5, 6) RETURNING id", ""),
        (SETUP, "UPDATE w SET n = w.n + src.add FROM src WHERE src.id = w.id", ""),
        (SETUP, "WITH moved AS (UPDATE w SET n = n + 1 RETURNING id) SELECT id FROM moved", ""),
        (SETUP, "MERGE INTO w USING src ON src.id = w.id WHEN MATCHED THEN UPDATE SET n = w.n + src.add", ""),
        (SETUP, "INSERT INTO w SELECT id, 'z', NULL, 0 FROM src ON CONFLICT (id) DO UPDATE SET n = w.n + 1", ""),
        (SETUP_PARTS, "UPDATE w SET n = n + 1", ""),
        (SETUP_PARTS, "UPDATE w SET n = n + 1, k = k || 'xxxxxxxx'", "xxxxxxxx"),
    ] {
        for end in ["ROLLBACK", "COMMIT"] {
            let want = each(&|i| {
                let n = if end == "COMMIT" && i == 4 { 101 } else { 1 };
                Some(format!("{i}:{n}:k{i}{longer}"))
            });
            let (count, got) = waited(&server, setup, holds, end, write).await;
            if got != want || count != 6 {
                wrong.push(format!("{write} after {end}: {count} rows\n   got {got}\n  want {want}"));
            }
        }
    }
    // The row waited for is gone, and one that clashes only while it waits.
    for (held, end, write, want, rows) in [
        ("DELETE FROM w WHERE id = 4", "COMMIT", "UPDATE w SET n = n + 1", each(&|i| one(i).filter(|_| i != 4)), 5),
        ("INSERT INTO w VALUES (9, 'z', 'u4!', 0)", "ROLLBACK", "UPDATE w SET n = n + 1, u = u || '!'", each(&one), 6),
        (holds, "COMMIT", "DELETE FROM w WHERE n < 50", "4:100:k4".to_string(), 5),
        (holds, "ROLLBACK", "DELETE FROM w WHERE n < 50", String::new(), 6),
        (holds, "COMMIT", "MERGE INTO w USING src ON src.id = w.id WHEN MATCHED AND w.n < 50 THEN DELETE", "4:100:k4".to_string(), 5),
        ("DELETE FROM w WHERE id = 4", "COMMIT", "MERGE INTO w USING src ON src.id = w.id WHEN MATCHED THEN UPDATE SET n = w.n + 1", each(&|i| one(i).filter(|_| i != 4)), 5),
        (holds, "COMMIT", "MERGE INTO w USING (SELECT 7 AS id) src ON src.id = w.id WHEN NOT MATCHED BY SOURCE AND w.n < 50 THEN UPDATE SET n = w.n + 1",
            each(&|i| if i == 4 { Some("4:100:k4".into()) } else { one(i) }), 5),
    ] {
        let (count, got) = waited(&server, SETUP, held, end, write).await;
        if got != want || count != rows {
            wrong.push(format!("{write} while {held}, {end}: {count} rows, not {rows}\n   got {got}\n  want {want}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A statement that fails leaves the block's earlier work to its savepoint,
/// and none of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_failed_part_way_is_undone_whole() {
    let server = TestServer::start().await.expect("start");
    let c = connect(&server).await;
    run(&c, SETUP).await;
    run(&c, "BEGIN; UPDATE w SET n = 5 WHERE id = 1; SAVEPOINT s").await;
    let of_one = ["UPDATE w SET n = 6 / (id - 4) WHERE id = 4", "UPDATE w SET u = 'u3' WHERE id = 4", "UPDATE w SET id = 3 WHERE id = 4"];
    for write in ["UPDATE w SET n = 6 / (id - 4)", "UPDATE w SET u = 'same'", "UPDATE w SET id = id + 1 WHERE id < 6"].iter().chain(&of_one) {
        c.batch_execute(write).await.expect_err(write);
        run(&c, "ROLLBACK TO SAVEPOINT s").await;
    }
    // On its own, and in a block with no savepoint, which its failure ends.
    let other = connect(&server).await;
    run(&other, "CREATE TABLE o AS SELECT id, u, n FROM w; ALTER TABLE o ADD PRIMARY KEY (id); CREATE UNIQUE INDEX ON o (u)").await;
    for write in ["UPDATE o SET n = 6 / (id - 4) WHERE id = 4", "UPDATE o SET u = 'u3' WHERE id = 4"] {
        other.batch_execute(write).await.expect_err(write);
        run(&other, "BEGIN").await;
        other.batch_execute(write).await.expect_err(write);
        run(&other, "COMMIT").await;
        assert_eq!(shown(&other, "SELECT id, n, u FROM o WHERE id = 4").await, "4:0:u4", "{write}");
    }
    run(&c, "UPDATE w SET n = n + 1; COMMIT").await;
    assert_eq!(shown(&c, "SELECT id, n, k FROM w ORDER BY id").await, "1:6:k1 2:1:k2 3:1:k3 4:1:k4 5:1:k5 6:1:k6");
}

/// `ROLLBACK TO SAVEPOINT` discarded every savepoint opened later, whoever
/// had opened it: the other session committed without its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_savepoint_is_rolled_back_for_its_own_session_only() {
    let server = TestServer::start().await.expect("start");
    let (mine, other) = (connect(&server).await, connect(&server).await);
    run(&mine, "CREATE TABLE s (id INT PRIMARY KEY, n INT); INSERT INTO s VALUES (1, 0), (2, 0)").await;
    run(&mine, "BEGIN; SAVEPOINT a; UPDATE s SET n = 1 WHERE id = 1").await;
    run(&other, "BEGIN; SAVEPOINT b; UPDATE s SET n = 7 WHERE id = 2; SAVEPOINT c; INSERT INTO s VALUES (3, 7)").await;
    run(&mine, "ROLLBACK TO SAVEPOINT a").await;
    run(&other, "INSERT INTO s VALUES (4, 7); COMMIT").await;
    run(&mine, "COMMIT").await;
    assert_eq!(shown(&mine, "SELECT id, n FROM s ORDER BY id").await, "1:0 2:7 3:7 4:7");
}

/// A prepared write whose first runs met one partition kept writing to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_write_finds_each_rows_partition() {
    let server = TestServer::start().await.expect("start");
    let c = connect(&server).await;
    run(&c, SETUP_PARTS).await;
    let update = c.prepare("UPDATE w SET n = n + $1 WHERE id = $2").await.expect("prepare");
    for (add, id) in [(1, 1), (2, 2), (3, 1), (4, 2), (5, 5), (6, 6), (7, 1), (8, 4)] {
        assert_eq!(c.execute(&update, &[&add, &id]).await.expect("update"), 1, "row {id}");
    }
    let delete = c.prepare("DELETE FROM w WHERE id = $1").await.expect("prepare");
    for id in [1, 2, 4, 5] {
        assert_eq!(c.execute(&delete, &[&id]).await.expect("delete"), 1, "row {id}");
    }
    assert_eq!(shown(&c, "SELECT id, n FROM w ORDER BY id").await, "3:0 6:6");
    assert_eq!(shown(&c, "SELECT id FROM w WHERE id BETWEEN SYMMETRIC 6 AND 2 ORDER BY id").await, "3 6");
    run(&c, "UPDATE w SET n = 9 WHERE id BETWEEN SYMMETRIC 6 AND 2").await;
    assert_eq!(shown(&c, "SELECT id, n FROM w ORDER BY id").await, "3:9 6:9");
}

/// What the engine calls for itself is not a client's to call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_test_of_a_held_list_is_refused_to_a_client() {
    let server = TestServer::start().await.expect("start");
    let c = connect(&server).await;
    run(&c, SETUP).await;
    for sql in ["SELECT __rdb_in_keys(5, 1)", "SELECT id FROM w WHERE __RDB_IN_KEYS(id, 1)"] {
        let e = c.simple_query(sql).await.expect_err(sql);
        assert_eq!(e.code().map(|s| s.code()), Some("42501"), "{sql}: {e:?}");
    }
}

/// `TRY_CAST` casts the value, and `WITH TIES` ranks by what `ORDER BY`
/// names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn try_cast_and_with_ties_read_what_they_are_given() {
    let server = TestServer::start().await.expect("start");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE t (a INT, b INT); INSERT INTO t VALUES (1, 9), (2, 8), (2, 7), (3, 6), (4, 5)").await;
    for (sql, want) in [
        ("SELECT try_cast(3.7 AS int), try_cast('3.7' AS int), try_cast(3.0 AS int), try_cast(true AS int)", "4:~:3:1"),
        ("SELECT try_cast('x' AS int), try_cast(' 7 ' AS int), try_cast(NULL AS int), try_cast('2024-02-30' AS date)", "~:7:~:~"),
        ("SELECT try_cast(12345.678 AS numeric(5,2)), try_cast(123.456 AS numeric(5,2)), try_cast(99999999999 AS int)", "~:123.46:~"),
        ("SELECT try_cast(a AS text), try_cast(b / 2.0 AS int) FROM t WHERE a = 1", "1:5"),
        ("SELECT a FROM t ORDER BY 1 FETCH FIRST 2 ROWS WITH TIES", "1 2 2"),
        ("SELECT a, b FROM t ORDER BY 2 DESC FETCH FIRST 2 ROWS WITH TIES", "1:9 2:8"),
        ("SELECT -a AS b FROM t ORDER BY b FETCH FIRST 3 ROWS WITH TIES", "-4 -3 -2 -2"),
        ("SELECT a AS x FROM t ORDER BY x DESC NULLS LAST FETCH FIRST 3 ROWS WITH TIES", "4 3 2 2"),
        ("SELECT a FROM t ORDER BY a OFFSET 1 FETCH FIRST ROW WITH TIES", "2 2"),
        ("SELECT substring('a.b-c_d' SIMILAR '%#\"[b-c]+-c#\"%' ESCAPE '#')", "b-c"),
    ] {
        assert_eq!(shown(&c, sql).await, want, "{sql}");
    }
}

/// A `MERGE` that only deletes asks for no more than `DELETE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_that_only_deletes_needs_no_update_privilege() {
    let server = TestServer::start().await.expect("start");
    let c = connect(&server).await;
    run(&c, SETUP).await;
    run(&c, "CREATE ROLE only_deletes; GRANT SELECT, DELETE ON w TO only_deletes; GRANT SELECT ON src TO only_deletes").await;
    run(&c, "SET ROLE only_deletes; MERGE INTO w USING src ON src.id = w.id WHEN MATCHED AND w.id > 2 THEN DELETE; RESET ROLE").await;
    assert_eq!(shown(&c, "SELECT id FROM w ORDER BY id").await, "1 2");
}
