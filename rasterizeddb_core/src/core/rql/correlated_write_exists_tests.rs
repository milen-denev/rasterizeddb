//! A write `rql::correlated` rewrites over a derived table keeps the
//! statement's own `WHERE` beside the key join. When that `WHERE` held an
//! `EXISTS`, the joined write path, which folds no subquery, matched no row:
//! the statement wrote nothing and answered `UPDATE 0` (found against
//! PostgreSQL 17, 2026-12-02). Each test here states the rows PostgreSQL
//! writes.

use rclite::Arc;

use super::tests::{close, exec, exec_ok, ints, open};
use crate::core::database::Database;

fn affected(out: &[u8], sql: &str) -> u64 {
    assert_eq!(out.first(), Some(&0u8), "{sql}: {}", String::from_utf8_lossy(out));
    u64::from_le_bytes(out[1..9].try_into().unwrap())
}

/// `p` 1..=6 and their `c` rows: 1 has a flagged and a plain one, 2 a plain
/// one, 3 a flagged one, 4 none, 5 two flagged, 6 none.
async fn fill(db: &Arc<Database>) {
    exec_ok(db, "CREATE TABLE p (id BIGINT PRIMARY KEY, qty BIGINT NOT NULL, price BIGINT)").await;
    exec_ok(db, "CREATE TABLE c (id BIGINT PRIMARY KEY, p_id BIGINT, amt BIGINT, flag BOOLEAN)").await;
    exec_ok(db, "INSERT INTO p (id, qty, price) VALUES (1, 0, 0), (2, 0, 0), (3, 0, 0), (4, 0, 0), (5, 0, 0), (6, 0, 0)").await;
    exec_ok(
        db,
        "INSERT INTO c (id, p_id, amt, flag) VALUES (1, 1, 10, true), (2, 1, 20, false), (3, 2, 5, false), \
         (4, 3, 7, true), (5, 5, 9, true), (6, 5, 1, true)",
    )
    .await;
}

const HAS_FLAGGED: &str = "EXISTS (SELECT 1 FROM c WHERE c.p_id = p.id AND c.flag)";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correlated_set_under_an_exists_writes_the_rows_the_exists_keeps() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "correlated_set_exists").await;
    fill(&db).await;
    let sql = format!("UPDATE p SET price = (SELECT max(amt) FROM c WHERE c.p_id = p.id) WHERE {HAS_FLAGGED}");
    assert_eq!(affected(&exec(&db, &sql).await, &sql), 3);
    assert_eq!(ints(&db, "SELECT price FROM p ORDER BY id").await, vec![20, 0, 7, 0, 9, 0]);

    // Under NOT EXISTS the others are written: 2 has one child, 4 and 6 none.
    exec_ok(&db, "UPDATE p SET qty = 9").await;
    let sql = format!("UPDATE p SET qty = (SELECT count(*) FROM c WHERE c.p_id = p.id) WHERE NOT {HAS_FLAGGED}");
    assert_eq!(affected(&exec(&db, &sql).await, &sql), 3);
    assert_eq!(ints(&db, "SELECT qty FROM p ORDER BY id").await, vec![9, 1, 9, 0, 9, 0]);
    close(db, dir.path());
}

/// A `WHERE` holding a correlated subquery that is no equality `EXISTS`
/// (rewritten over `__cw`) beside one that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correlated_where_beside_an_exists_writes_and_deletes_the_rows_both_keep() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "correlated_where_exists").await;
    fill(&db).await;
    // Children of later parents: 4 for p 1, 3 for p 2, 2 for p 3 and 4, none
    // after. Of 1 and 2 only 1 has a flagged child.
    let both = format!("(SELECT count(*) FROM c WHERE c.p_id > p.id) > 2 AND {HAS_FLAGGED}");
    let sql = format!("UPDATE p SET qty = 7 WHERE {both}");
    assert_eq!(affected(&exec(&db, &sql).await, &sql), 1);
    assert_eq!(ints(&db, "SELECT qty FROM p ORDER BY id").await, vec![7, 0, 0, 0, 0, 0]);

    let sql = format!("DELETE FROM p WHERE {both}");
    assert_eq!(affected(&exec(&db, &sql).await, &sql), 1);
    assert_eq!(ints(&db, "SELECT id FROM p ORDER BY id").await, vec![2, 3, 4, 5, 6]);
    close(db, dir.path());
}
