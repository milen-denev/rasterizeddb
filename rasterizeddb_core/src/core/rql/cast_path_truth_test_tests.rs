//! A cast path beside a tested condition: `(doc->>'k')::numeric < 1.5 AND
//! (a < 0) IS NULL`. The truth-test pass renders the clause back to text, and
//! the second lex read the path's cast as its key's and dropped it, so the
//! statement was refused with "operator does not exist: text < numeric" where
//! the comparison alone answered (found against PostgreSQL 17, 2026-12-02).
//! Each test here states the rows PostgreSQL returns.
//!
//! The second test is the NULL-operand fold beside it: arithmetic over a
//! NULL in a comparison.

use super::tests::{close, exec_ok, ints, open};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_path_beside_a_tested_condition_keeps_its_cast() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "cast_path_truth_test").await;
    exec_ok(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, j JSONB)").await;
    exec_ok(
        &db,
        r#"INSERT INTO t (id, a, j) VALUES (1, 5, '{"k": 1}'), (2, NULL, '{"k": 2}'), (3, -1, '{"k": 0.5}'), (4, NULL, '{"k": 1.25}')"#,
    )
    .await;
    let low = "(j->>'k')::numeric < 1.5";
    for (rest, want) in [
        ("AND (a < 0) IS NULL", vec![4]),
        ("AND (a < 0) IS NOT NULL", vec![1, 3]),
        ("AND (a < 0) IS NOT TRUE", vec![1, 4]),
        ("AND (a < 0) IS TRUE", vec![3]),
        ("AND (a < 0) IS UNKNOWN", vec![4]),
        ("AND (a = 5) = true", vec![1]),
        ("AND (a = 5) = false", vec![3]),
        ("OR (a < 0) IS NULL", vec![1, 2, 3, 4]),
        ("AND true IS TRUE", vec![1, 3, 4]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {low} {rest} ORDER BY id");
        assert_eq!(ints(&db, &sql).await, want, "{sql}");
        // The tested condition first: the cast is after the rewritten text.
        let rest = rest.trim_start_matches("AND ").trim_start_matches("OR ");
        let joiner = if sql.contains(" OR ") { "OR" } else { "AND" };
        let sql = format!("SELECT id FROM t WHERE {rest} {joiner} {low} ORDER BY id");
        assert_eq!(ints(&db, &sql).await, want, "{sql}");
    }
    // Equality reads the cast too: as text, '2' equals no number.
    assert_eq!(ints(&db, "SELECT id FROM t WHERE (j->>'k')::numeric = 2 AND (a < 0) IS NULL ORDER BY id").await, vec![2]);
    close(db, dir.path());
}

/// Arithmetic over a NULL — what a NULL parameter in `a + $1 > 1` becomes —
/// is NULL, and the comparison keeps no row. It was refused: "unknown column
/// 'null' is not defined in the schema".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comparison_of_arithmetic_over_a_null_keeps_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "null_arithmetic").await;
    exec_ok(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT)").await;
    exec_ok(&db, "INSERT INTO t (id, a) VALUES (1, 5), (2, NULL), (3, -1)").await;
    for (clause, want) in [
        ("a + NULL > 1", vec![]),
        ("a + NULL::bigint > 1", vec![]),
        ("1 < a * NULL", vec![]),
        ("a = id + NULL", vec![]),
        ("NOT (a + NULL > 1)", vec![]),
        ("a - NULL = 3 OR id = 1", vec![1]),
        ("a > 0 AND id - NULL < 9", vec![]),
        ("a + coalesce(NULL, 1) > 1", vec![1]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {clause} ORDER BY id");
        assert_eq!(ints(&db, &sql).await, want, "{sql}");
    }
    close(db, dir.path());
}
