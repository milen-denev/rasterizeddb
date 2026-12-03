//! `UPDATE … SET c = NULL` over a `NOT NULL` column. The constraint is a
//! row's: PostgreSQL raises 23502 when a row would hold the NULL and answers
//! `UPDATE 0` when the statement matches none. It was refused from the
//! statement's text, before a row was looked at (found against PostgreSQL 17,
//! 2026-12-03).

use super::tests::{close, exec, exec_ok, ints, open};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_null_assignment_that_matches_no_row_updates_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "update_not_null").await;
    exec_ok(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, m BIGINT)").await;
    exec_ok(&db, "INSERT INTO t (id, n, m) VALUES (1, 10, 100), (2, 20, NULL)").await;

    for sql in [
        "UPDATE t SET n = NULL WHERE id = 99",
        "UPDATE t SET n = NULL WHERE m > 1000",
        "UPDATE t AS x SET n = NULL, m = 5 WHERE x.id = 99 AND x.m IS NULL",
    ] {
        let out = exec(&db, sql).await;
        assert_eq!(out.first(), Some(&0u8), "{sql}: {}", String::from_utf8_lossy(&out));
        assert_eq!(u64::from_le_bytes(out[1..9].try_into().unwrap()), 0, "{sql}");
    }
    let out = exec(&db, "UPDATE t SET n = NULL WHERE id = 99 RETURNING id").await;
    assert_eq!(out, vec![2u8], "no row to return: {}", String::from_utf8_lossy(&out));
    // A row that would hold the NULL: refused, and nothing written.
    for sql in [
        "UPDATE t SET n = NULL WHERE id = 1",
        "UPDATE t SET n = NULL",
        "UPDATE t SET n = NULL, m = 5 WHERE m IS NULL",
    ] {
        let out = exec(&db, sql).await;
        assert_eq!(out.first(), Some(&3u8), "{sql} was accepted");
        let text = String::from_utf8_lossy(&out[1..]).into_owned();
        assert!(text.contains("null value in column \"n\""), "{sql}: {text}");
    }
    assert_eq!(ints(&db, "SELECT n FROM t ORDER BY id").await, vec![10, 20]);
    assert_eq!(ints(&db, "SELECT id FROM t WHERE m IS NULL").await, vec![2]);
    close(db, dir.path());
}
