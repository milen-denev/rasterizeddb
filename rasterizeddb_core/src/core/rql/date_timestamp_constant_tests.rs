//! A `date` column compared with a timestamp constant in a `WHERE`: `now()`,
//! `TIMESTAMP '…'`, `'…'::timestamp`, a `timestamp` parameter. The statement's
//! fold wrote the constant as a bare literal, which a `date` column reads as a
//! date, its time of day dropped: `due < now()` missed today's rows, `due >=
//! now()` kept them and `due = now()` matched today, all reporting success
//! (found against PostgreSQL 17, 2026-12-03). PostgreSQL compares the date at
//! its midnight with the timestamp; each expectation here is its answer.

use super::tests::{close, exec_ok, ints, open};

/// The statement as the wire entries hand it on, its constants folded
/// (`pgwire`, `Database::execute_sql`): these tests enter below them.
/// Typed constants are spelled as casts here: the `TIMESTAMP '…'` spelling is
/// the wire front end's to respell.
fn folded(sql: &str) -> String {
    crate::core::rql::executor::fold_where_constants_checked(sql).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_date_column_against_a_timestamp_constant_compares_at_midnight() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "date_vs_stamp_constant").await;
    exec_ok(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, d DATE, ts TIMESTAMP)").await;
    exec_ok(&db, "CREATE INDEX t_d ON t (d)").await;
    exec_ok(
        &db,
        "INSERT INTO t (id, d, ts) VALUES \
         (1, '2024-01-01', '2024-01-01 00:00:00'), \
         (2, '2024-01-02', '2024-01-02 12:00:00'), \
         (3, '2024-01-03', '2024-01-02 12:00:01'), \
         (4, NULL, NULL), \
         (5, CURRENT_DATE, now()::timestamp), \
         (6, CURRENT_DATE + 1, now()::timestamp)",
    )
    .await;
    let noon = "'2024-01-02 12:00:00'::timestamp";
    let cases: Vec<(String, Vec<i64>)> = vec![
        (format!("d < {noon}"), vec![1, 2]),
        (format!("d <= {noon}"), vec![1, 2]),
        (format!("d > {noon}"), vec![3, 5, 6]),
        (format!("d >= {noon}"), vec![3, 5, 6]),
        (format!("d = {noon}"), vec![]),
        (format!("d <> {noon}"), vec![1, 2, 3, 5, 6]),
        (format!("NOT (d = {noon})"), vec![1, 2, 3, 5, 6]),
        (format!("NOT (d < {noon})"), vec![3, 5, 6]),
        (format!("{noon} > d"), vec![1, 2]),
        (format!("{noon} <= d"), vec![3, 5, 6]),
        ("d < '2024-01-02 12:00:00'::timestamp".to_string(), vec![1, 2]),
        ("d >= CAST('2024-01-02 12:00:00' AS timestamp)".to_string(), vec![3, 5, 6]),
        ("d < '2024-01-02 12:00:00+00'::timestamptz".to_string(), vec![1, 2]),
        ("d >= '2024-01-02 23:30:00-02'::timestamptz AND id < 5".to_string(), vec![]),
        ("d BETWEEN '2024-01-01 12:00:00'::timestamp AND '2024-01-03 12:00:00'::timestamp".to_string(), vec![2, 3]),
        ("d NOT BETWEEN '2024-01-01 12:00:00'::timestamp AND '2024-01-02 12:00:00'::timestamp AND id < 5".to_string(), vec![1, 3]),
        (format!("d < {noon} - '1 day'::interval"), vec![1]),
        (format!("id > 1 AND (d < {noon} OR id = 3)"), vec![2, 3]),
        // A constant at midnight reads the same either way.
        ("d < '2024-01-02 00:00:00'::timestamp".to_string(), vec![1]),
        ("d = '2024-01-02 00:00:00'::timestamp".to_string(), vec![2]),
        // An untyped literal is a date, its time of day discarded, as
        // PostgreSQL reads it.
        ("d = '2024-01-02 12:00:00'".to_string(), vec![2]),
        // The clock: today's date is before now, and is not now.
        ("d < now() AND id >= 5".to_string(), vec![5]),
        ("d >= now() AND id >= 5".to_string(), vec![6]),
        ("d = now()".to_string(), vec![]),
        ("d >= CURRENT_TIMESTAMP AND id >= 5".to_string(), vec![6]),
        ("d < LOCALTIMESTAMP AND id >= 5".to_string(), vec![5]),
        ("d > now() - '1 second'::interval AND id >= 5".to_string(), vec![6]),
        // A timestamp column against the same constants is as it was.
        (format!("ts < {noon}"), vec![1]),
        (format!("ts = {noon}"), vec![2]),
        (format!("ts >= {noon} AND id < 5"), vec![2, 3]),
        ("ts <= now() AND id >= 5".to_string(), vec![5, 6]),
    ];
    for (clause, want) in &cases {
        let sql = folded(&format!("SELECT id FROM t WHERE {clause} ORDER BY id"));
        assert_eq!(&ints(&db, &sql).await, want, "{sql}");
    }
    // A subquery's timestamps are the same constants: a list, a quantified
    // comparison, an EXISTS. (One value, `d = (SELECT ts …)`, is still read
    // as a date.)
    exec_ok(&db, "CREATE TABLE u (id BIGINT PRIMARY KEY, ts TIMESTAMP)").await;
    exec_ok(&db, "INSERT INTO u (id, ts) VALUES (1, '2024-01-01 00:00:00'), (2, '2024-01-02 12:00:00'), (3, '2024-01-03 00:00:00')").await;
    for (clause, want) in [
        ("d = (SELECT ts FROM u WHERE id = 3)", vec![3]),
        ("d IN (SELECT ts FROM u)", vec![1, 3]),
        ("d NOT IN (SELECT ts FROM u) AND id < 5", vec![2]),
        ("d IN (SELECT ts FROM u WHERE id = 2)", Vec::<i64>::new()),
        ("d = ANY (SELECT ts FROM u)", vec![1, 3]),
        ("d <= ALL (SELECT ts FROM u)", vec![1]),
        ("EXISTS (SELECT 1 FROM u WHERE u.ts = t.d)", vec![1, 3]),
        ("ts IN (SELECT ts FROM u)", vec![1, 2]),
        ("ts = (SELECT ts FROM u WHERE id = 2)", vec![2]),
    ] {
        let sql = folded(&format!("SELECT id FROM t WHERE {clause} ORDER BY id"));
        assert_eq!(ints(&db, &sql).await, want, "{sql}");
    }
    exec_ok(&db, "UPDATE u SET ts = (SELECT ts FROM t WHERE id = 3) WHERE id = 1").await;
    assert_eq!(ints(&db, "SELECT id FROM u WHERE ts = '2024-01-02 12:00:01' ORDER BY id").await, vec![1]);
    // A write judges its rows the same way.
    exec_ok(&db, &folded("UPDATE t SET ts = NULL WHERE d < '2024-01-02 12:00:00'::timestamp")).await;
    assert_eq!(ints(&db, "SELECT id FROM t WHERE ts IS NULL ORDER BY id").await, vec![1, 2, 4]);
    exec_ok(&db, &folded("DELETE FROM t WHERE d >= now()")).await;
    assert_eq!(ints(&db, "SELECT id FROM t ORDER BY id").await, vec![1, 2, 3, 4, 5]);
    close(db, dir.path());
}

/// `d = (SELECT max(ts) …)`: a subquery standing for one value, compared in
/// a `WHERE`. Its timestamp was written bare and read as a date, so the row
/// of that day matched and `<` missed it. In a select list it is typed as
/// before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scalar_subquery_timestamp_against_a_date_column_compares_at_midnight() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "date_vs_scalar_subquery").await;
    exec_ok(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, d DATE, ts TIMESTAMP)").await;
    exec_ok(
        &db,
        "INSERT INTO t (id, d, ts) VALUES \
         (1, '2024-01-01', '2024-01-01 00:00:00'), \
         (2, '2024-01-02', '2024-01-02 12:00:00'), \
         (3, '2024-01-03', NULL)",
    )
    .await;
    let cases: Vec<(&str, Vec<i64>)> = vec![
        ("d = (SELECT max(ts) FROM t)", vec![]),
        ("d < (SELECT max(ts) FROM t)", vec![1, 2]),
        ("d <= (SELECT max(ts) FROM t)", vec![1, 2]),
        ("d > (SELECT max(ts) FROM t)", vec![3]),
        ("(SELECT max(ts) FROM t) > d", vec![1, 2]),
        ("id > 0 AND d >= (SELECT max(ts) FROM t)", vec![3]),
        ("d BETWEEN (SELECT min(ts) FROM t) AND (SELECT max(ts) FROM t)", vec![1, 2]),
        // At midnight the two readings agree.
        ("d = (SELECT min(ts) FROM t)", vec![1]),
        // A timestamp column sees the value it always did.
        ("ts = (SELECT max(ts) FROM t)", vec![2]),
        ("ts < (SELECT max(ts) FROM t)", vec![1]),
    ];
    for (clause, expected) in cases {
        let sql = folded(&format!("SELECT id FROM t WHERE {clause} ORDER BY id"));
        assert_eq!(ints(&db, &sql).await, expected, "{clause}");
    }
    exec_ok(&db, &folded("UPDATE t SET ts = (SELECT max(ts) FROM t) WHERE d > (SELECT max(ts) FROM t)")).await;
    assert_eq!(ints(&db, "SELECT id FROM t WHERE ts = '2024-01-02 12:00:00' ORDER BY id").await, vec![2, 3]);
    close(db, dir.path());
}
