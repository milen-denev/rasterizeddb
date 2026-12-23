//! `ROLLUP`, `CUBE` and `GROUPING()`, enums that rows are sorted or kept by,
//! `ORDER BY` an aggregate, and window functions over booleans, timestamps and
//! computed arguments, as a client sees them. Every answer here is PostgreSQL
//! 18's.

use tokio::io::AsyncReadExt;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

/// The tables, without `a`, which each layout makes in its own way.
const OTHERS: [&str; 4] = [
    "CREATE TABLE x (k int, v int)",
    "INSERT INTO x VALUES (1, 1), (2, 2), (3, 3)",
    "CREATE TABLE y (k int, v int)",
    "INSERT INTO y VALUES (1, 30), (2, 10), (3, 20)",
];
const A: &str = r#"CREATE TABLE a (id int, k int, s int, t text, e gw_mood, bo bool, ts timestamp, j jsonb, "by" text)"#;
const A_ROWS: &str = r#"INSERT INTO a VALUES (1, 1, 5, 'aa', 'happy', true, '2024-01-01', '{"a": 1}', 'p'), (2, 2, 6, 'bb', 'ok', false, '2024-01-02 03:00', '{"a": 2}', 'q'), (3, 2, NULL, 'a|b', 'sad', NULL, NULL, NULL, NULL), (4, NULL, 7, NULL, NULL, true, '2024-01-03', '{"a": 1}', 'p')"#;

async fn memory() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

async fn fill(db: &Arc<Database>, s: &mut Session, table: &str, parts: &[&str]) {
    ok(db, s, "CREATE TYPE gw_mood AS ENUM ('sad', 'ok', 'happy')").await;
    ok(db, s, &format!("{A}{table}")).await;
    for part in parts {
        ok(db, s, part).await;
    }
    ok(db, s, A_ROWS).await;
    for sql in OTHERS {
        ok(db, s, sql).await;
    }
}

/// Each statement with its rows: cells joined by `|`, rows by ` / `.
async fn answers(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &str)]) {
    for (sql, want) in cases {
        let rows = pg_rows(db, s, sql).await;
        let got: Vec<String> = rows
            .iter()
            .map(|r| r.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|"))
            .collect();
        assert_eq!(got.join(" / "), *want, "{sql}");
    }
}

/// The type of each column that `sql` answers with.
async fn types_of(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<u32> {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut types = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'T' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                for _ in 0..n {
                    // The name and its zero, then the table (4) and the column (2).
                    at += body[at..].iter().position(|b| *b == 0).unwrap() + 1 + 6;
                    types.push(u32::from_be_bytes(body[at..at + 4].try_into().unwrap()));
                    at += 12;
                }
            }
            b'C' => return types,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

const GROUPING: [(&str, &str); 23] = [
    (
        "SELECT k, k+1, count(*) FROM a GROUP BY CUBE (k, k + 1) ORDER BY 1, 2, 3",
        "1|2|1 / 1|NULL|1 / 2|3|2 / 2|NULL|2 / NULL|2|1 / NULL|3|2 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT k, 2 * k + 1, count(*) FROM a GROUP BY CUBE (k, k + 1) ORDER BY 1, 2, 3",
        "1|3|1 / 1|3|1 / 2|5|2 / 2|5|2 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|2 / NULL|NULL|4",
    ),
    (
        "SELECT k+1, count(*) FROM a GROUP BY ROLLUP (k + 1) ORDER BY 1, 2",
        "2|1 / 3|2 / NULL|1 / NULL|4",
    ),
    (
        "SELECT k, k + 1, count(*) FROM a GROUP BY CUBE (k, k + 1) ORDER BY 1, 2, 3",
        "1|2|1 / 1|NULL|1 / 2|3|2 / 2|NULL|2 / NULL|2|1 / NULL|3|2 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT t, upper(t), count(*) FROM a GROUP BY CUBE (t, upper(t)) ORDER BY 1, 2, 3",
        "aa|AA|1 / aa|NULL|1 / a|b|A|B|1 / a|b|NULL|1 / bb|BB|1 / bb|NULL|1 / NULL|AA|1 / NULL|A|B|1 / NULL|BB|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT k, abs(k), array_agg(id ORDER BY id) FROM a GROUP BY GROUPING SETS ((k), (abs(k))) ORDER BY 1, 2, 3",
        "1|NULL|{1} / 2|NULL|{2,3} / NULL|1|{1} / NULL|2|{2,3} / NULL|NULL|{4} / NULL|NULL|{4}",
    ),
    (
        "SELECT k, k + 1, count(*) FROM a GROUP BY GROUPING SETS ((k), (k + 1)) HAVING k + 1 > 0 ORDER BY 1, 2",
        "NULL|2|1 / NULL|3|2",
    ),
    (
        "SELECT bo, count(*) FROM a GROUP BY ROLLUP (bo) ORDER BY 1, 2",
        "f|1 / t|2 / NULL|1 / NULL|4",
    ),
    (
        r#"SELECT bo, "by", count(*) FROM a GROUP BY ROLLUP (bo, "by") ORDER BY 1, 2, 3"#,
        "f|q|1 / f|NULL|1 / t|p|2 / t|NULL|2 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT bo, array_agg(id ORDER BY id) FROM a GROUP BY ROLLUP (bo) ORDER BY 1, 2",
        "f|{2} / t|{1,4} / NULL|{1,2,3,4} / NULL|{3}",
    ),
    (
        "SELECT j, count(*) FROM a GROUP BY ROLLUP (j) ORDER BY 1, 2",
        r#"{"a": 1}|2 / {"a": 2}|1 / NULL|1 / NULL|4"#,
    ),
    (
        "SELECT k, k = 2, count(*) FROM a GROUP BY CUBE (k, (k = 2)) ORDER BY 1, 2, 3",
        "1|f|1 / 1|NULL|1 / 2|t|2 / 2|NULL|2 / NULL|f|1 / NULL|t|2 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT ts, count(*) FROM a GROUP BY ROLLUP (ts) ORDER BY 1, 2",
        "2024-01-01 00:00:00|1 / 2024-01-02 03:00:00|1 / 2024-01-03 00:00:00|1 / NULL|1 / NULL|4",
    ),
    (
        "SELECT k FROM a GROUP BY ROLLUP (k) HAVING GROUPING(k) = 1",
        "NULL",
    ),
    (
        "SELECT k FROM a GROUP BY ROLLUP (k) HAVING GROUPING(k) = 0 ORDER BY 1",
        "1 / 2 / NULL",
    ),
    (
        "SELECT k FROM a GROUP BY ROLLUP (k) HAVING GROUPING(k) > 1",
        "",
    ),
    (
        "SELECT k, count(*) FROM a GROUP BY ROLLUP (k) HAVING GROUPING(k) = 0 AND count(*) > 1",
        "2|2",
    ),
    (
        "SELECT k, count(*) FROM a GROUP BY ROLLUP (k) HAVING GROUPING(k) = 1 OR count(*) > 1 ORDER BY 1",
        "2|2 / NULL|4",
    ),
    (
        "SELECT k, s, count(*) FROM a GROUP BY ROLLUP (k, s) HAVING GROUPING(k, s) IN (1, 3) ORDER BY 1, 2, 3",
        "1|NULL|1 / 2|NULL|2 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT k, s, count(*) FROM a GROUP BY ROLLUP (k, s) HAVING NOT GROUPING(s) = 1 ORDER BY 1, 2",
        "1|5|1 / 2|6|1 / 2|NULL|1 / NULL|7|1",
    ),
    (
        "SELECT GROUPING(k)+GROUPING(s), count(*) FROM a GROUP BY CUBE (k, s) HAVING count(*) > 1 ORDER BY 1, 2",
        "1|2 / 2|4",
    ),
    (
        "SELECT coalesce(GROUPING(k), 0), count(*) FROM a GROUP BY ROLLUP (k) ORDER BY 1, 2",
        "0|1 / 0|1 / 0|2 / 1|4",
    ),
    (
        "SELECT CASE GROUPING(k) WHEN 1 THEN 'all' ELSE k::text END, count(*) FROM a GROUP BY ROLLUP (k) ORDER BY 1, 2",
        "1|1 / 2|2 / all|4 / NULL|1",
    ),
];
const ENUMS: [(&str, &str); 13] = [
    (
        "SELECT DISTINCT ON (e) e, id FROM a ORDER BY e, id",
        "sad|3 / ok|2 / happy|1 / NULL|4",
    ),
    (
        "SELECT DISTINCT ON (1) e, id FROM a ORDER BY e DESC, id",
        "NULL|4 / happy|1 / ok|2 / sad|3",
    ),
    (
        "SELECT DISTINCT ON (e) id FROM a ORDER BY e",
        "3 / 2 / 1 / 4",
    ),
    (
        "SELECT DISTINCT ON (a.e) id FROM a ORDER BY e",
        "3 / 2 / 1 / 4",
    ),
    (
        "SELECT DISTINCT ON (k, e) k, e, id FROM a ORDER BY e, k, id",
        "2|sad|3 / 2|ok|2 / 1|happy|1 / NULL|NULL|4",
    ),
    (
        "SELECT DISTINCT ON (a.e) a.e, x.k FROM a JOIN x ON x.k = a.id ORDER BY a.e, x.k",
        "sad|3 / ok|2 / happy|1",
    ),
    (
        "SELECT DISTINCT ON (e) e, count(*) OVER () FROM a ORDER BY e",
        "sad|4 / ok|4 / happy|4 / NULL|4",
    ),
    (
        "SELECT id, rank() OVER (PARTITION BY id % 2 ORDER BY e), lag(id) OVER (PARTITION BY id % 2 ORDER BY e) FROM a ORDER BY id",
        "1|2|3 / 2|1|NULL / 3|1|NULL / 4|2|2",
    ),
    (
        "SELECT e, k % 2, count(*) FROM a GROUP BY ROLLUP (e, k % 2) ORDER BY 1, 2, 3",
        "sad|0|1 / sad|NULL|1 / ok|0|1 / ok|NULL|1 / happy|1|1 / happy|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|4",
    ),
    (
        "SELECT e, id, id FROM a UNION ALL SELECT e, id, id FROM a WHERE id = 1 ORDER BY 1, 2",
        "sad|3|3 / ok|2|2 / happy|1|1 / happy|1|1 / NULL|4|4",
    ),
    (
        "SELECT CASE WHEN s > 5 THEN 'hi' ELSE 'lo' END, max(e) FROM a GROUP BY 1 ORDER BY max(e)",
        "hi|ok / lo|happy",
    ),
    (
        "SELECT CASE WHEN s > 5 THEN 'hi' WHEN s > 0 THEN 'lo' END, k FROM a GROUP BY s, k ORDER BY max(e)",
        "NULL|2 / hi|2 / lo|1 / hi|NULL",
    ),
    (
        "SELECT e > 'ok', id FROM a ORDER BY e > 'ok', id",
        "f|2 / f|3 / t|1 / NULL|4",
    ),
];
const DISTINCT_ON: [(&str, &str); 5] = [
    (
        "SELECT DISTINCT ON (1) k, id FROM a ORDER BY k, id",
        "1|1 / 2|2 / NULL|4",
    ),
    (
        "SELECT DISTINCT ON (k, s) k, s, id FROM a ORDER BY s, k, id",
        "1|5|1 / 2|6|2 / NULL|7|4 / 2|NULL|3",
    ),
    (
        "SELECT DISTINCT ON (k, s) id FROM a ORDER BY s",
        "1 / 2 / 4 / 3",
    ),
    (
        "SELECT DISTINCT ON (k) k AS z, id FROM a ORDER BY z, id",
        "1|1 / 2|2 / NULL|4",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT ON (1) k, id FROM a) q",
        "3",
    ),
];
const SORTED: [(&str, &str); 21] = [
    (
        "SELECT k, sum(s)/count(*) FROM a GROUP BY k ORDER BY sum(s)/count(*)",
        "2|3 / 1|5 / NULL|7",
    ),
    (
        "SELECT k, sum(s)::text FROM a GROUP BY k ORDER BY sum(s)::text DESC",
        "NULL|7 / 2|6 / 1|5",
    ),
    (
        "SELECT k, sum(s ORDER BY id) FROM a GROUP BY k ORDER BY sum(s ORDER BY id)",
        "1|5 / 2|6 / NULL|7",
    ),
    (
        "SELECT k, coalesce(sum(s), 0) + 1 FROM a GROUP BY k ORDER BY coalesce(sum(s), 0) + 1 DESC",
        "NULL|8 / 2|7 / 1|6",
    ),
    (
        "SELECT x.k AS z, sum(y.v) / 5 FROM x JOIN y ON x.k = y.k GROUP BY x.k ORDER BY x.k DESC",
        "3|4 / 2|2 / 1|6",
    ),
    (
        "SELECT x.k, sum(y.v) / 5 FROM x JOIN y ON x.k = y.k GROUP BY x.k ORDER BY sum(y.v) / 5",
        "2|2 / 3|4 / 1|6",
    ),
    (
        "SELECT k * -1 total, count(*) FROM a GROUP BY k ORDER BY total",
        "-2|2 / -1|1 / NULL|1",
    ),
    (
        "SELECT x.k, sum(x.v), sum(y.v) FROM x JOIN y ON x.k = y.k GROUP BY x.k ORDER BY sum(y.v)",
        "2|2|10 / 3|3|20 / 1|1|30",
    ),
    (
        "SELECT x.k, sum(x.v), sum(y.v) FROM x JOIN y ON x.k = y.k GROUP BY x.k ORDER BY 3",
        "2|2|10 / 3|3|20 / 1|1|30",
    ),
    (
        "SELECT x.v, y.v AS w, count(*) FROM x JOIN y ON x.k = y.k GROUP BY x.v, y.v ORDER BY y.v",
        "2|10|1 / 3|20|1 / 1|30|1",
    ),
    (
        "SELECT k, sum(s) FILTER (WHERE s > 5) AS u, sum(s) AS w FROM a GROUP BY k ORDER BY sum(s), k",
        "1|NULL|5 / 2|6|6 / NULL|7|7",
    ),
    (
        "SELECT k, sum(s * -1), sum(s) FROM a GROUP BY k ORDER BY sum(s)",
        "1|-5|5 / 2|-6|6 / NULL|-7|7",
    ),
    (
        "SELECT k, sum(v)::text AS w FROM y GROUP BY k UNION ALL SELECT 9, '9' ORDER BY 1",
        "1|30 / 2|10 / 3|20 / 9|9",
    ),
    (
        "SELECT k, (sum(v) / 4)::text AS w FROM y GROUP BY k ORDER BY sum(v)",
        "2|2 / 3|5 / 1|7",
    ),
    (
        "SELECT k, sum(v * 5)::text AS w FROM y GROUP BY k ORDER BY sum(v * 5) DESC",
        "1|150 / 3|100 / 2|50",
    ),
    (
        "SELECT k kk, count(*) n FROM y GROUP BY k ORDER BY max(v)",
        "2|1 / 3|1 / 1|1",
    ),
    (
        "SELECT CASE WHEN k > 1 THEN 'b' ELSE 'a' END, k IS NULL FROM y GROUP BY k ORDER BY max(v)",
        "b|f / b|f / a|f",
    ),
    (
        "SELECT * FROM (SELECT k, sum(s) AS w FROM a GROUP BY k ORDER BY sum(id) DESC LIMIT 1) q",
        "2|6",
    ),
    (
        "WITH q AS (SELECT k, sum(s) AS w FROM a GROUP BY k ORDER BY sum(s) * -1 LIMIT 1) SELECT * FROM q",
        "NULL|7",
    ),
    (
        "SELECT (SELECT sum(s) FROM a GROUP BY k ORDER BY sum(id) DESC LIMIT 1)",
        "6",
    ),
    (
        "SELECT id FROM a WHERE k IN (SELECT k FROM a GROUP BY k ORDER BY sum(id) DESC LIMIT 1) ORDER BY id",
        "2 / 3",
    ),
];
const WINDOWS: [(&str, &str); 14] = [
    (
        "SELECT id, bool_and(bo) OVER (ORDER BY id), bool_or(bo) OVER (ORDER BY id DESC), every(bo) OVER () FROM a ORDER BY id",
        "1|t|t|f / 2|f|t|f / 3|f|t|f / 4|f|t|f",
    ),
    (
        "SELECT id, bool_and(id > 1) OVER (ORDER BY id DESC) FROM a ORDER BY id",
        "1|f / 2|t / 3|t / 4|t",
    ),
    (
        "SELECT id, bool_or(bo) FILTER (WHERE id > 1) OVER (ORDER BY id) FROM a ORDER BY id",
        "1|NULL / 2|f / 3|f / 4|t",
    ),
    (
        "SELECT id, bool_and(bo) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM a ORDER BY id",
        "1|f / 2|t / 3|f / 4|NULL",
    ),
    (
        "SELECT id, lead(k << 2, 1) OVER (ORDER BY id) FROM a ORDER BY id",
        "1|8 / 2|8 / 3|NULL / 4|NULL",
    ),
    (
        "SELECT id, lag(k + 1, 1, 0) OVER (ORDER BY id) FROM a ORDER BY id",
        "1|0 / 2|2 / 3|3 / 4|3",
    ),
    (
        "SELECT id, nth_value(k + 1, 2) OVER (ORDER BY id) FROM a ORDER BY id",
        "1|NULL / 2|3 / 3|3 / 4|3",
    ),
    (
        "SELECT id, lead(upper(t), 1, 'none') OVER (ORDER BY id) FROM a ORDER BY id",
        "1|BB / 2|A|B / 3|NULL / 4|none",
    ),
    (
        "SELECT id, lag(5, 1) OVER (ORDER BY id) FROM a ORDER BY id",
        "1|NULL / 2|5 / 3|5 / 4|5",
    ),
    (
        "SELECT id, max(ts) OVER (ORDER BY id), lag(ts) OVER (ORDER BY id) FROM a ORDER BY id",
        "1|2024-01-01 00:00:00|NULL / 2|2024-01-02 03:00:00|2024-01-01 00:00:00 / 3|2024-01-02 03:00:00|2024-01-02 03:00:00 / 4|2024-01-03 00:00:00|NULL",
    ),
    (
        "SELECT id, (lag(ts) OVER (ORDER BY id))::text, lag(ts) OVER (ORDER BY id) + interval '1 day' FROM a ORDER BY id",
        "1|NULL|NULL / 2|2024-01-01 00:00:00|2024-01-02 00:00:00 / 3|2024-01-02 03:00:00|2024-01-03 03:00:00 / 4|NULL|NULL",
    ),
    (
        "SELECT m FROM (SELECT id, max(ts) OVER (ORDER BY id) AS m FROM a) q ORDER BY id",
        "2024-01-01 00:00:00 / 2024-01-02 03:00:00 / 2024-01-02 03:00:00 / 2024-01-03 00:00:00",
    ),
    (
        "SELECT * FROM (SELECT id, sum(id) OVER w AS r FROM a WINDOW w AS (ORDER BY id ROWS 1 PRECEDING)) q ORDER BY id",
        "1|1 / 2|3 / 3|5 / 4|7",
    ),
    (
        "WITH q AS (SELECT id, sum(id) OVER w AS r FROM a WINDOW w AS (ORDER BY id ROWS 1 PRECEDING)) SELECT * FROM q ORDER BY id",
        "1|1 / 2|3 / 3|5 / 4|7",
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn grouping_sets_over_every_kind_of_key() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    answers(&db, &mut s, &GROUPING).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_enum_sorts_by_its_labels_order_everywhere() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    answers(&db, &mut s, &ENUMS).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn distinct_on_takes_positions_and_any_order_of_its_keys() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    answers(&db, &mut s, &DISTINCT_ON).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn order_by_an_aggregate_sorts_by_that_aggregate() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    answers(&db, &mut s, &SORTED).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn windows_over_booleans_timestamps_and_computed_arguments() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    answers(&db, &mut s, &WINDOWS).await;
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_column_table_answers_the_same() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, " USING columnar", &[]).await;
    answers(&db, &mut s, &GROUPING).await;
    answers(&db, &mut s, &ENUMS).await;
    answers(&db, &mut s, &DISTINCT_ON).await;
    answers(&db, &mut s, &SORTED).await;
    answers(&db, &mut s, &WINDOWS).await;
}

/// The partitions fold on their own, and the parent puts their groups together.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_table_answers_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let name = "grouping_and_windows".to_string();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, &name).await);
    let mut s = session(&db);
    let parts = [
        "CREATE TABLE a1 PARTITION OF a FOR VALUES FROM (0) TO (3)",
        "CREATE TABLE a2 PARTITION OF a FOR VALUES FROM (3) TO (10)",
    ];
    fill(&db, &mut s, " PARTITION BY RANGE (id)", &parts).await;
    answers(&db, &mut s, &GROUPING).await;
    answers(&db, &mut s, &ENUMS).await;
    answers(&db, &mut s, &DISTINCT_ON).await;
    answers(&db, &mut s, &SORTED).await;
    answers(&db, &mut s, &WINDOWS).await;
}

/// `GROUPING()` is an `int4`, and a window's value has its argument's type.
#[tokio::test(flavor = "multi_thread")]
async fn grouping_and_window_columns_are_described() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    for (sql, want) in [
        ("SELECT GROUPING(k), count(*) FROM a GROUP BY ROLLUP (k)", vec![23, 20]),
        ("SELECT k, GROUPING(k, s) AS g FROM a GROUP BY CUBE (k, s)", vec![23, 23]),
        ("SELECT max(ts) OVER (), lag(ts) OVER (ORDER BY id) FROM a", vec![1114, 1114]),
        ("SELECT bool_and(bo) OVER (), every(bo) OVER (ORDER BY id) FROM a", vec![16, 16]),
    ] {
        assert_eq!(types_of(&db, &mut s, sql).await, want, "{sql}");
    }
}

/// A timestamp has no zone, so the session's does not move it.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_over_timestamps_keeps_them_in_another_zone() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    ok(&db, &mut s, "SET TIME ZONE 'Europe/Sofia'").await;
    answers(
        &db,
        &mut s,
        &[(
            "SELECT id, max(ts) OVER (ORDER BY id), lag(ts) OVER (ORDER BY id) FROM a ORDER BY id",
            "1|2024-01-01 00:00:00|NULL / 2|2024-01-02 03:00:00|2024-01-01 00:00:00 / \
             3|2024-01-02 03:00:00|2024-01-02 03:00:00 / 4|2024-01-03 00:00:00|NULL",
        )],
    )
    .await;
}

/// What PostgreSQL refuses stays refused.
#[tokio::test(flavor = "multi_thread")]
async fn what_postgresql_refuses_is_refused() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    for sql in [
        "SELECT max(bo) FROM a",
        "SELECT DISTINCT ON (3) k, id FROM a",
        "SELECT DISTINCT ON (k) k, id FROM a ORDER BY id",
        "SELECT bool_and(k) OVER () FROM a",
    ] {
        assert!(send(&db, &mut s, sql).await.is_err(), "{sql}");
    }
}
