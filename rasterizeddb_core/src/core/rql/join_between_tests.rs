//! `BETWEEN` in the `WHERE` of a join. The join split its `WHERE` at every
//! top-level `AND`, the one between a `BETWEEN`'s bounds included, so `p.qty
//! BETWEEN 1 AND 2` was the terms `p.qty BETWEEN 1` and `2`. The stray bound
//! went to the first relation's filter: beside a column of that relation the
//! two met again and the statement answered, and beside any other it was
//! refused, "BETWEEN bounds must be separated by AND" (found against
//! PostgreSQL 17, 2026-12-03; in 1.1.1 too). Each test states PostgreSQL's
//! rows.

use super::tests::{close, exec, exec_ok, ints, open};

async fn fill(db: &rclite::Arc<crate::core::database::Database>) {
    exec_ok(db, "CREATE TABLE p (id BIGINT PRIMARY KEY, qty BIGINT NOT NULL)").await;
    exec_ok(db, "CREATE TABLE c (id BIGINT PRIMARY KEY, p_id BIGINT, amt BIGINT)").await;
    exec_ok(db, "INSERT INTO p (id, qty) VALUES (1, 1), (2, 2), (3, 3), (4, 0)").await;
    exec_ok(db, "INSERT INTO c (id, p_id, amt) VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, 7), (5, 4, 9), (6, NULL, 1)").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_between_over_any_relation_of_a_join_is_one_term() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "join_between").await;
    fill(&db).await;
    for (sql, want) in [
        // The second relation's column: refused before.
        ("SELECT c.id FROM c, p WHERE c.p_id = p.id AND qty BETWEEN 1 AND 2 ORDER BY c.id", vec![1, 2, 3]),
        ("SELECT c.id FROM c, p WHERE p.qty BETWEEN 1 AND 2 AND c.p_id = p.id ORDER BY c.id", vec![1, 2, 3]),
        ("SELECT c.id FROM c JOIN p ON c.p_id = p.id WHERE p.qty BETWEEN 2 AND 3 ORDER BY c.id", vec![3, 4]),
        ("SELECT c.id FROM c JOIN p ON c.p_id = p.id WHERE p.qty NOT BETWEEN 1 AND 2 ORDER BY c.id", vec![4, 5]),
        ("SELECT c.id FROM c JOIN p ON c.p_id = p.id WHERE p.qty BETWEEN 1 AND 2 AND c.amt > 5 ORDER BY c.id", vec![1, 2]),
        // Both relations, and the first relation's on the other side.
        ("SELECT c.id FROM c JOIN p ON c.p_id = p.id WHERE c.amt BETWEEN 5 AND 10 AND p.qty BETWEEN 1 AND 3 ORDER BY c.id", vec![1, 3, 4]),
        ("SELECT c.id FROM p JOIN c ON c.p_id = p.id WHERE c.amt BETWEEN 5 AND 10 ORDER BY c.id", vec![1, 3, 4, 5]),
        // The bounds from the other relation: a term of both.
        ("SELECT c.id FROM c JOIN p ON c.p_id = p.id WHERE c.amt BETWEEN p.qty AND 9 ORDER BY c.id", vec![3, 4, 5]),
    ] {
        assert_eq!(ints(&db, sql).await, want, "{sql}");
    }
    close(db, dir.path());
}

/// The joined writes read the same `WHERE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joined_write_reads_a_between_as_one_term() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "join_between_write").await;
    fill(&db).await;
    let out = exec(&db, "UPDATE c SET amt = amt * 2 FROM p WHERE c.p_id = p.id AND qty BETWEEN 1 AND 2").await;
    assert_eq!(out.first(), Some(&0u8), "{}", String::from_utf8_lossy(&out));
    assert_eq!(ints(&db, "SELECT amt FROM c ORDER BY id").await, vec![20, 40, 10, 7, 9, 1]);
    let out = exec(&db, "DELETE FROM c USING p WHERE c.p_id = p.id AND p.qty NOT BETWEEN 1 AND 2").await;
    assert_eq!(out.first(), Some(&0u8), "{}", String::from_utf8_lossy(&out));
    assert_eq!(ints(&db, "SELECT id FROM c ORDER BY id").await, vec![1, 2, 3, 6]);
    close(db, dir.path());
}
