//! `UPDATE` and `DELETE` of many rows of a row table: what they hold is on
//! the statement's account, what waits for the commit goes in parts, and a
//! statement that fails at a late row has changed nothing.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;
use crate::core::row::table::staged_test_hooks::{AT_MOST, PARTS};
use std::sync::atomic::Ordering;

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    rows[0].iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|")
}

/// 60,000 rows matched take over 3 MB: more than the statement may hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_of_many_rows_is_held_to_the_statements_memory() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE w (id INT PRIMARY KEY, v BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO w SELECT g, g FROM generate_series(1, 60000) g").await;
    ok(&db, &mut s, "SET statement_memory = '1MB'").await;
    for sql in ["UPDATE w SET v = v + 1", "DELETE FROM w", "DELETE FROM w WHERE v > 0"] {
        let refused = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(refused.contains("53200"), "{sql}: {refused}");
    }
    // What a statement held is given back with it: many small ones go on.
    ok(&db, &mut s, "DO $$ BEGIN FOR i IN 1..300 LOOP UPDATE w SET v = v WHERE id <= 200; END LOOP; END $$").await;
    ok(&db, &mut s, "RESET statement_memory").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*), sum(v) FROM w").await, "60000|1800030000");
    ok(&db, &mut s, "UPDATE w SET v = v + 1").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*), sum(v) FROM w").await, "60000|1800090000");
}

/// Rows committed to the log in parts are one statement's all the same, and
/// are found by filter and index afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_whose_rows_go_to_the_log_in_parts_is_one_statement() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "large_write").await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE p (id INT PRIMARY KEY, v INT, t TEXT)").await;
    ok(&db, &mut s, "CREATE INDEX p_v ON p (v)").await;
    ok(&db, &mut s, "INSERT INTO p SELECT g, g, 'text ' || g FROM generate_series(1, 3000) g").await;
    // A reader's snapshot: the update writes versions, not over them.
    let mut reader = session(&db);
    ok(&db, &mut reader, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(one(&db, &mut reader, "SELECT sum(v) FROM p").await, "4501500");
    AT_MOST.store(20_000, Ordering::Relaxed);
    let parts = PARTS.load(Ordering::Relaxed);
    ok(&db, &mut s, "UPDATE p SET v = v + 10000, t = t || '!'").await;
    let made = PARTS.load(Ordering::Relaxed) - parts;
    let failed = send(&db, &mut s, "UPDATE p SET v = 60 / (3000 - id)").await;
    AT_MOST.store(0, Ordering::Relaxed);
    assert!(made > 3, "{made} parts");
    assert!(failed.is_err_and(|e| e.contains("22012")));
    assert_eq!(one(&db, &mut s, "SELECT count(*), sum(v) FROM p").await, "3000|34501500");
    assert_eq!(one(&db, &mut s, "SELECT id, t FROM p WHERE v = 10007").await, "7|text 7!");
    assert_eq!(one(&db, &mut s, "SELECT id FROM p WHERE t = 'text 2999!'").await, "2999");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM p WHERE v < 10000").await, "0");
    assert_eq!(one(&db, &mut reader, "SELECT sum(v) FROM p").await, "4501500");
    ok(&db, &mut reader, "COMMIT").await;
}

/// The rows of a large RETURNING may lie in a file when the write is through,
/// and a statement that cannot read them back is undone: it writes new
/// versions, also where it could overwrite the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_that_returns_many_rows_overwrites_none() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "large_returning").await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE n (id INT NOT NULL, v INT NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO n SELECT g, g FROM generate_series(1, 6000) g").await;
    let slots = async || match db.relation("n") {
        Some(crate::core::database::Relation::Plain(table)) => table.row_slots().await.unwrap(),
        _ => panic!("no table n"),
    };
    let before = slots().await;
    assert_eq!(ok(&db, &mut s, "UPDATE n SET v = 7 RETURNING id, v").await, 6000);
    assert!(slots().await >= before + 6000, "{before} slots, then {}", slots().await);
    assert_eq!(one(&db, &mut s, "SELECT count(*), sum(v) FROM n").await, "6000|42000");
}

/// The rows a `RETURNING` list is made of are held as few bytes, and past a
/// size in a file; all of them come back, in the order they were written:
/// rows lie where they were written last, so the rows the first `UPDATE`
/// changed come after those it left, in each partition, as in PostgreSQL 18.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rows_a_large_write_returns_take_little_memory() {
    use crate::core::row::written_rows::BLOCKS;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for kind in ["", " PARTITION BY RANGE (id)"] {
        ok(&db, &mut s, &format!("CREATE TABLE r (id INT PRIMARY KEY, v BIGINT, t TEXT){kind}")).await;
        if !kind.is_empty() {
            ok(&db, &mut s, "CREATE TABLE r1 PARTITION OF r FOR VALUES FROM (0) TO (7000)").await;
            ok(&db, &mut s, "CREATE TABLE r2 PARTITION OF r FOR VALUES FROM (7000) TO (90000)").await;
        }
        ok(&db, &mut s, "INSERT INTO r SELECT g, g, 'text ' || g FROM generate_series(1, 20000) g").await;
        // Decoded, 4,000 rows alone took over 5 MB.
        ok(&db, &mut s, "SET statement_memory = '3MB'").await;
        let rows = pg_rows(&db, &mut s, "UPDATE r SET v = v + 1 WHERE id <= 4000 RETURNING id, v, t").await;
        assert_eq!(rows.len(), 4000, "{kind}");
        ok(&db, &mut s, "RESET statement_memory").await;
        let blocks = BLOCKS.load(Ordering::Relaxed);
        for (sql, more) in [("UPDATE r SET v = v + 1 RETURNING id, v - id, t", 1), ("DELETE FROM r RETURNING id, v - id, t", 1)] {
            let rows = pg_rows(&db, &mut s, sql).await;
            assert_eq!(rows.len(), 20_000, "{kind}: {sql}");
            let ids: Vec<usize> = if kind.is_empty() {
                (4001..=20_000).chain(1..=4000).collect()
            } else {
                (4001..7000).chain(1..=4000).chain(7000..=20_000).collect()
            };
            for (id, row) in ids.into_iter().zip(&rows) {
                let v = if id <= 4000 { more + 1 } else { more };
                assert_eq!(*row, [Some(id.to_string()), Some(v.to_string()), Some(format!("text {id}"))], "{kind}: {sql}");
            }
        }
        assert!(BLOCKS.load(Ordering::Relaxed) > blocks, "{kind}");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM r").await, "0");
        ok(&db, &mut s, "DROP TABLE r").await;
    }
}
