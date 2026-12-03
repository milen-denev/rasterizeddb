//! A `date` column compared with a `timestamp` column of the same table in a
//! `WHERE`. The scan compared the two columns' bytes as one type: `d <= ts`
//! kept the wrong rows and reported success, and `ts >= d` was refused
//! ("operand size does not match the column type being evaluated"). The
//! select list answered both correctly (found against PostgreSQL 17,
//! 2026-12-03). PostgreSQL compares the date as the timestamp at its
//! midnight; each expectation here is its answer.

use super::tests::{close, exec_ok, ints, open};

/// The statement as the wire entries hand it on, its constants folded
/// (`pgwire`, `Database::execute_sql`): these tests enter below them.
fn folded(sql: &str) -> String {
    crate::core::rql::executor::fold_where_constants_checked(sql).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_date_column_against_a_timestamp_column_compares_at_midnight() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "date_vs_timestamp").await;
    exec_ok(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, d DATE, ts TIMESTAMP, tz TIMESTAMPTZ)").await;
    exec_ok(
        &db,
        "INSERT INTO t (id, d, ts, tz) VALUES \
         (1, '2024-01-10', '2024-01-10 00:00:00', '2024-01-10 00:00:00+00'), \
         (2, '2024-01-10', '2024-01-09 23:59:59', '2024-01-09 23:59:59+00'), \
         (3, '2024-01-10', '2024-01-10 12:00:00', '2024-01-10 12:00:00+00'), \
         (4, NULL, '2024-01-10 12:00:00', '2024-01-10 12:00:00+00'), \
         (5, '2023-12-31', '2024-06-01 08:30:00', '2024-06-01 08:30:00+00'), \
         (6, '2025-01-01', '2024-06-01 08:30:00', NULL)",
    )
    .await;
    for (clause, want) in [
        ("d <= ts", vec![1, 3, 5]),
        ("ts >= d", vec![1, 3, 5]),
        ("d = ts", vec![1]),
        ("ts = d", vec![1]),
        ("d <> ts", vec![2, 3, 5, 6]),
        ("d > ts", vec![2, 6]),
        ("ts < d", vec![2, 6]),
        ("d < ts", vec![3, 5]),
        ("NOT (d <= ts)", vec![2, 6]),
        ("d <= ts AND id > 1", vec![3, 5]),
        ("d > ts OR id = 4", vec![2, 4, 6]),
        // A bound of a BETWEEN is the same comparison.
        ("d BETWEEN ts AND '2030-01-01'", vec![1, 2, 6]),
        ("ts BETWEEN d AND '2024-03-01 00:00:00'", vec![1, 3]),
        ("d NOT BETWEEN ts AND '2030-01-01'", vec![3, 5]),
        ("ts BETWEEN '2024-01-01 00:00:00' AND d AND id < 6", vec![1, 2]),
        // Against a timestamptz (the session's zone is UTC here).
        ("d <= tz", vec![1, 3, 5]),
        ("tz < d", vec![2]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {clause} ORDER BY id");
        assert_eq!(ints(&db, &sql).await, want, "{sql}");
    }
    // Across a join the same comparison is the post-join filter's.
    for (sql, want) in [
        ("SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE a.d <= b.ts ORDER BY a.id", vec![1, 3, 5]),
        ("SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE b.ts >= a.d ORDER BY a.id", vec![1, 3, 5]),
        ("SELECT a.id FROM t a JOIN t b ON a.id = b.id AND a.d > b.ts ORDER BY a.id", vec![2, 6]),
        ("SELECT count(*) FROM t a, t b WHERE a.d <= b.ts AND a.id = 1", vec![5]),
    ] {
        assert_eq!(ints(&db, sql).await, want, "{sql}");
    }
    // A computed operand of the other kind, the two under `IS [NOT] DISTINCT
    // FROM` or in an `IN` list, and arithmetic over the date: refused, or
    // (`d IN (ts, tz)`) answered with no row.
    for (clause, want) in [
        ("date_trunc('day', ts) = d", vec![1, 3]),
        ("d = date_trunc('day', ts)", vec![1, 3]),
        ("ts - '1 day'::interval < d", vec![1, 2, 3, 6]),
        ("coalesce(ts, d) = d", vec![1]),
        ("least(ts, d) = d", vec![1, 3, 5]),
        ("CASE WHEN id > 2 THEN ts ELSE d END >= d", vec![1, 2, 3, 5]),
        ("d BETWEEN ts - '1 day'::interval AND ts + '1 day'::interval", vec![1, 2, 3]),
        ("ts IS DISTINCT FROM d", vec![2, 3, 4, 5, 6]),
        ("d IS NOT DISTINCT FROM ts", vec![1]),
        ("d IS DISTINCT FROM tz AND id > 1", vec![2, 3, 4, 5, 6]),
        ("d IN (ts, tz)", vec![1]),
        ("d NOT IN (ts, tz)", vec![2, 3, 5]),
        ("ts IN (d, tz)", vec![1, 2, 3, 4, 5]),
        ("d IN (ts)", vec![1]),
        ("ts > d + 1", vec![5]),
        ("d + 1 > ts", vec![1, 2, 3, 6]),
        ("d + 1 > d", vec![1, 2, 3, 5, 6]),
        ("d - 10 < '2024-01-01'", vec![1, 2, 3, 5]),
        ("d - d = 0 AND id < 3", vec![1, 2]),
    ] {
        let sql = folded(&format!("SELECT id FROM t WHERE {clause} ORDER BY id"));
        assert_eq!(ints(&db, &sql).await, want, "{sql}");
    }
    // A join's key: a date meets the timestamp at its midnight. Matched by
    // bytes the two never met, and the join answered no row.
    for (sql, want) in [
        ("SELECT a.id FROM t a JOIN t b ON a.d = b.ts ORDER BY a.id", vec![1, 2, 3]),
        ("SELECT b.id FROM t a JOIN t b ON a.ts = b.d WHERE a.id = 1 ORDER BY b.id", vec![1, 2, 3]),
        ("SELECT a.id FROM t a JOIN t b ON a.tz = b.d AND a.id = b.id ORDER BY a.id", vec![1]),
        ("SELECT coalesce(b.id, 0) FROM t a LEFT JOIN t b ON a.d = b.ts ORDER BY a.id", vec![1, 1, 1, 0, 0, 0]),
        ("SELECT count(*) FROM t a JOIN t b ON a.d = b.ts AND a.id < b.id", vec![0]),
        ("SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE a.ts IS DISTINCT FROM b.d ORDER BY a.id", vec![2, 3, 4, 5, 6]),
        ("SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE a.d IN (b.ts, b.tz) ORDER BY a.id", vec![1]),
    ] {
        assert_eq!(ints(&db, sql).await, want, "{sql}");
    }
    close(db, dir.path());
}
