//! Set operations whose branches have other types, `json` where values are
//! compared or sorted, groups sorted by an aggregate under a cast, `HAVING`
//! past a double's digits, `DISTINCT ON` an expression, and windows with an
//! offset per row. Every answer here is PostgreSQL 18's.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

const O: &str = "CREATE TABLE o (k int, l bigint, n numeric, ts timestamp, d date, t text, vb bit varying, ia int[], na numeric[], ta text[], j jsonb, js json, r real, si smallint, rg int4range)";
const O_ROWS: &str = r#"INSERT INTO o VALUES (1, 9007199254740992, 1.5, '2024-02-01 10:00', '2024-02-01', 'a', '101', '{1,2}', '{1.0}', '{a,b}', '{"a": 1}', '{"a":1}', 2.2, 1, '[1,5)'), (2, 9007199254740993, 2.5, '2024-03-01 10:00', '2024-03-01', '10', '1', '{1}', '{1}', '{c}', '{}', '[]', 3.5, 2, '[5,9)'), (3, 7, 10, NULL, NULL, '9', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"#;
const P: [&str; 4] = [
    "CREATE TABLE p (k int, g int, n numeric)",
    "INSERT INTO p VALUES (1, 1, 2.4), (2, 2, 10), (3, 3, 2.1), (4, 4, 9.5)",
    "CREATE TABLE pk (id int PRIMARY KEY, js json)",
    r#"INSERT INTO pk VALUES (1, '{"a":1}'), (2, '[]')"#,
];

const UNIONS: [(&str, &str); 39] = [
    (
        "SELECT '{1.0}' UNION SELECT na FROM o WHERE k = 2",
        "{1.0}",
    ),
    (
        "SELECT '{1,2}' UNION SELECT ia FROM o WHERE k = 1",
        "{1,2}",
    ),
    (
        "SELECT '{1,2}' UNION ALL SELECT ia FROM o WHERE k = 2",
        "{1,2} / {1}",
    ),
    (
        "SELECT ia FROM o WHERE k = 2 UNION SELECT na FROM o WHERE k IN (1, 2)",
        "{1}",
    ),
    // Of equal rows PostgreSQL shows those of the side it takes for the
    // smaller: `na`, two groups against three, once the table is analyzed.
    // (Before, it guesses both alike and shows the left.)
    (
        "SELECT ia FROM o INTERSECT SELECT na FROM o ORDER BY 1",
        "{1.0} / NULL",
    ),
    (
        "SELECT ia FROM o WHERE k = 2 INTERSECT SELECT na FROM o",
        "{1}",
    ),
    (
        "SELECT na FROM o WHERE k = 1 INTERSECT SELECT ia FROM o",
        "{1.0}",
    ),
    (
        "SELECT ia FROM o INTERSECT SELECT na FROM o WHERE k = 1",
        "{1.0}",
    ),
    (
        "SELECT '1' UNION SELECT k FROM o ORDER BY 1",
        "1 / 2 / 3",
    ),
    (
        "SELECT '2' INTERSECT SELECT k FROM o",
        "2",
    ),
    (
        "SELECT k FROM o INTERSECT SELECT '2'",
        "2",
    ),
    (
        "SELECT '2' EXCEPT SELECT k FROM o",
        "",
    ),
    (
        "SELECT '4' EXCEPT SELECT k FROM o",
        "4",
    ),
    (
        "SELECT k FROM o EXCEPT SELECT '2' ORDER BY 1",
        "1 / 3",
    ),
    (
        "SELECT '1' UNION SELECT '2' INTERSECT SELECT k FROM o ORDER BY 1",
        "1 / 2",
    ),
    (
        "SELECT '1' UNION (SELECT '2' INTERSECT SELECT k FROM o) ORDER BY 1",
        "1 / 2",
    ),
    (
        "SELECT NULL UNION SELECT '2' INTERSECT SELECT k FROM o ORDER BY 1",
        "2 / NULL",
    ),
    (
        "SELECT '1' UNION SELECT NULL INTERSECT SELECT k FROM o ORDER BY 1",
        "1",
    ),
    (
        "SELECT '{1}' UNION SELECT '{1,2}' INTERSECT SELECT ia FROM o ORDER BY 1",
        "{1} / {1,2}",
    ),
    (
        "SELECT n FROM o UNION SELECT '2' INTERSECT SELECT k FROM o ORDER BY 1",
        "1.5 / 2 / 2.5 / 10",
    ),
    (
        "SELECT '7' UNION SELECT '2' INTERSECT SELECT k FROM o UNION SELECT n FROM o ORDER BY 1",
        "1.5 / 2 / 2.5 / 7 / 10",
    ),
    (
        "SELECT * FROM (SELECT '1' AS a UNION SELECT '2' INTERSECT SELECT k FROM o) q ORDER BY 1",
        "1 / 2",
    ),
    (
        "SELECT 1 UNION SELECT '2' UNION SELECT 2.5 ORDER BY 1",
        "1 / 2 / 2.5",
    ),
    (
        "SELECT '10' UNION SELECT k FROM o UNION SELECT n FROM o ORDER BY 1",
        "1 / 1.5 / 2 / 2.5 / 3 / 10",
    ),
    (
        "SELECT NULL UNION SELECT k FROM o ORDER BY 1",
        "1 / 2 / 3 / NULL",
    ),
    (
        "SELECT '2024-02-01' UNION SELECT d FROM o ORDER BY 1",
        "2024-02-01 / 2024-03-01 / NULL",
    ),
    (
        "SELECT '2024-02-01' INTERSECT SELECT ts::date FROM o",
        "2024-02-01",
    ),
    (
        "SELECT '2024-02-01 10:00' UNION SELECT ts FROM o ORDER BY 1",
        "2024-02-01 10:00:00 / 2024-03-01 10:00:00 / NULL",
    ),
    (
        "SELECT '[1,4]' UNION SELECT rg FROM o ORDER BY 1",
        "[1,5) / [5,9) / NULL",
    ),
    (
        "SELECT '[1,4]' INTERSECT SELECT rg FROM o",
        "[1,5)",
    ),
    (
        "SELECT '101' UNION SELECT vb FROM o ORDER BY 1",
        "1 / 101 / NULL",
    ),
    (
        r#"SELECT '{"a": 1}' UNION SELECT j FROM o ORDER BY 1"#,
        r#"{} / {"a": 1} / NULL"#,
    ),
    (
        "SELECT d FROM o WHERE k = 1 UNION SELECT ts FROM o WHERE k = 1 ORDER BY 1",
        "2024-02-01 00:00:00 / 2024-02-01 10:00:00",
    ),
    (
        "SELECT ts FROM o WHERE k = 1 UNION SELECT ts::timestamptz FROM o WHERE k = 1",
        "2024-02-01 10:00:00+00",
    ),
    (
        "SELECT 'x' UNION SELECT t FROM o ORDER BY 1",
        "10 / 9 / a / x",
    ),
    (
        "SELECT NULL AS a, 'q' AS b UNION ALL SELECT k, t FROM o ORDER BY 1",
        "1|a / 2|10 / 3|9 / NULL|q",
    ),
    (
        "(SELECT NULL UNION SELECT k FROM o) UNION SELECT 4 ORDER BY 1",
        "1 / 2 / 3 / 4 / NULL",
    ),
    (
        "(SELECT '1' UNION SELECT 'b') UNION SELECT t FROM o ORDER BY 1",
        "1 / 10 / 9 / a / b",
    ),
    (
        "SELECT ts FROM o WHERE k = 1 UNION ALL SELECT any_value(ts) FROM o WHERE k = 1",
        "2024-02-01 10:00:00 / 2024-02-01 10:00:00",
    ),
];

const GROUPED: [(&str, &str); 23] = [
    (
        "SELECT max(n)::text FROM p GROUP BY k ORDER BY max(n)",
        "2.1 / 2.4 / 9.5 / 10",
    ),
    (
        "SELECT max(n)::text FROM p GROUP BY k ORDER BY max(n) DESC",
        "10 / 9.5 / 2.4 / 2.1",
    ),
    (
        "SELECT sum(n)::bigint, k FROM p GROUP BY k ORDER BY sum(n)",
        "2|3 / 2|1 / 10|4 / 10|2",
    ),
    (
        "SELECT sum(n)::numeric(5,0), k FROM p GROUP BY k ORDER BY sum(n)",
        "2|3 / 2|1 / 10|4 / 10|2",
    ),
    (
        "SELECT max(p.n)::text FROM p JOIN o ON o.k = p.k GROUP BY p.k ORDER BY max(p.n)",
        "2.1 / 2.4 / 10",
    ),
    (
        "SELECT * FROM (SELECT max(n)::text AS m FROM p GROUP BY k ORDER BY max(n) LIMIT 2) q",
        "2.1 / 2.4",
    ),
    (
        "SELECT l, count(*) FROM o GROUP BY l HAVING l = 9007199254740992.5",
        "",
    ),
    (
        "SELECT l, count(*) FROM o GROUP BY l HAVING l > 9007199254740992.5",
        "9007199254740993|1",
    ),
    (
        "SELECT count(*) FROM o GROUP BY k HAVING max(l) > 9007199254740992.5",
        "1",
    ),
    (
        "SELECT count(*) FROM o GROUP BY k HAVING max(l) = 9007199254740992.5",
        "",
    ),
    (
        "SELECT k FROM o GROUP BY k HAVING min(r) = '2.2'",
        "1",
    ),
    (
        "SELECT k FROM o GROUP BY k HAVING min(r) = 2.2",
        "",
    ),
    (
        "SELECT k FROM o GROUP BY k HAVING min(r) = 2.2::real",
        "1",
    ),
    (
        "SELECT DISTINCT ON (abs(k)) abs(k) AS z, t FROM o ORDER BY z",
        "1|a / 2|10 / 3|9",
    ),
    (
        "SELECT DISTINCT ON (k + 1) k + 1, t FROM o ORDER BY 1",
        "2|a / 3|10 / 4|9",
    ),
    (
        "SELECT DISTINCT ON (k % 2) k % 2 AS m, k FROM o ORDER BY m, k DESC",
        "0|2 / 1|3",
    ),
    (
        "SELECT DISTINCT ON (k > 1) k FROM o ORDER BY k > 1, k",
        "1 / 2",
    ),
    (
        "SELECT DISTINCT ON (k > 1) k > 1 AS z, k FROM o ORDER BY z, k",
        "f|1 / t|2",
    ),
    (
        "SELECT k FROM o GROUP BY k HAVING sum(n) > 2.46::numeric(10,1) ORDER BY k",
        "3",
    ),
    (
        "SELECT k FROM o GROUP BY k HAVING sum(n) = 2.50::numeric(10,2) ORDER BY k",
        "2",
    ),
    (
        "SELECT k FROM o GROUP BY k HAVING sum(n) >= 2.5::int ORDER BY k",
        "3",
    ),
    (
        "SELECT o.k FROM o JOIN p ON o.k = p.k GROUP BY o.k HAVING sum(o.n) > 2.46::numeric(10,1) ORDER BY 1",
        "3",
    ),
    (
        "SELECT o.k FROM o JOIN p ON o.k = p.k GROUP BY o.k HAVING sum(o.n) = 2.50::numeric(10,2) ORDER BY 1",
        "2",
    ),
];

const WINDOWS: [(&str, &str); 12] = [
    (
        "SELECT k, lag(k, k) OVER (ORDER BY k) FROM o ORDER BY k",
        "1|NULL / 2|NULL / 3|NULL",
    ),
    (
        "SELECT k, lag(k, k - 1) OVER (ORDER BY k) FROM o ORDER BY k",
        "1|1 / 2|1 / 3|1",
    ),
    (
        "SELECT k, lead(k, 3 - k) OVER (ORDER BY k) FROM o ORDER BY k",
        "1|3 / 2|3 / 3|3",
    ),
    (
        "SELECT k, lead(t, k, 'z') OVER (ORDER BY k) FROM o ORDER BY k",
        "1|10 / 2|z / 3|z",
    ),
    (
        "SELECT k, lag(k, k, k * 10) OVER (ORDER BY k) FROM o ORDER BY k",
        "1|10 / 2|20 / 3|30",
    ),
    (
        "SELECT k, lag(k, -1) OVER (ORDER BY k) FROM o ORDER BY k",
        "1|2 / 2|3 / 3|NULL",
    ),
    (
        "SELECT avg(DISTINCT k), sum(DISTINCT n), sum(DISTINCT l) FROM o",
        "2.0000000000000000|14.0|18014398509481992",
    ),
    (
        "SELECT avg(DISTINCT l), avg(DISTINCT si), avg(DISTINCT r), avg(DISTINCT n) FROM o",
        "6004799503160664.0000|1.5000000000000000|2.850000023841858|4.6666666666666667",
    ),
    (
        "SELECT sum(DISTINCT si), sum(DISTINCT r), sum(DISTINCT k) FROM o",
        "3|5.7|6",
    ),
    (
        "SELECT k, avg(DISTINCT l), sum(DISTINCT n), avg(DISTINCT si) FROM o GROUP BY k ORDER BY k",
        "1|9007199254740992.0000|1.5|1.00000000000000000000 / 2|9007199254740993.0000|2.5|2.0000000000000000 / 3|7.0000000000000000|10|NULL",
    ),
    (
        "SELECT k, sum(1) OVER (), sum(k) OVER (ORDER BY k), avg(k) OVER () FROM o ORDER BY k",
        "1|3|1|2.0000000000000000 / 2|3|3|2.0000000000000000 / 3|3|6|2.0000000000000000",
    ),
    (
        "SELECT k, sum(1.5) OVER (), avg(l) OVER (), avg(si) OVER (), sum(r) OVER () FROM o ORDER BY k",
        "1|4.5|6004799503160664.0000|1.5000000000000000|5.7 / 2|4.5|6004799503160664.0000|1.5000000000000000|5.7 / 3|4.5|6004799503160664.0000|1.5000000000000000|5.7",
    ),
];

const REFUSED: [(&str, &str, &str); 21] = [
    (
        "SELECT js FROM o UNION SELECT js FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT js FROM o INTERSECT SELECT js FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT js FROM o UNION ALL SELECT js FROM o ORDER BY 1",
        "42883",
        "could not identify an ordering operator for type json",
    ),
    (
        "SELECT DISTINCT js FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT DISTINCT * FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT DISTINCT ON (js) js FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT js FROM o GROUP BY js",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT js, count(*) FROM o GROUP BY js",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT count(DISTINCT js) FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT js FROM o ORDER BY js",
        "42883",
        "could not identify an ordering operator for type json",
    ),
    (
        "SELECT k, count(*) OVER (PARTITION BY js) FROM o",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT k, row_number() OVER (ORDER BY js) FROM o",
        "42883",
        "could not identify an ordering operator for type json",
    ),
    (
        "SELECT DISTINCT a.js FROM o a JOIN p b ON a.k = b.k",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT a.js, count(*) FROM o a JOIN p b ON a.k = b.k GROUP BY a.js",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT count(DISTINCT a.js) FROM o a JOIN p b ON a.k = b.k",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "SELECT a.js FROM o a JOIN p b ON a.k = b.k ORDER BY a.js",
        "42883",
        "could not identify an ordering operator for type json",
    ),
    (
        "SELECT 'x' UNION SELECT k FROM o",
        "22P02",
        r#"invalid input syntax for type integer: "x""#,
    ),
    (
        "SELECT 'x' UNION SELECT 'y' UNION SELECT k FROM o",
        "42804",
        "UNION types text and integer cannot be matched",
    ),
    (
        "SELECT ia FROM o UNION SELECT array[d] FROM o",
        "42846",
        "UNION could not convert type date[] to integer[]",
    ),
    (
        "SELECT a.js, count(*) FROM pk a JOIN p b ON b.k = a.id GROUP BY a.id, a.js",
        "42883",
        "could not identify an equality operator for type json",
    ),
    (
        "(SELECT 'x' UNION SELECT 'y') UNION SELECT k FROM o",
        "42804",
        "UNION types text and integer cannot be matched",
    ),
];

const JSON: [(&str, &str); 9] = [
    (
        "SELECT js FROM o WHERE k < 3 UNION ALL SELECT js FROM o WHERE k = 1",
        r#"{"a":1} / [] / {"a":1}"#,
    ),
    (
        "SELECT DISTINCT js::text FROM o ORDER BY 1",
        r#"[] / {"a":1} / NULL"#,
    ),
    (
        "SELECT count(js) FROM o",
        "2",
    ),
    (
        "SELECT a.js, b.k FROM o a JOIN p b ON a.k = b.k ORDER BY b.k",
        r#"{"a":1}|1 / []|2 / NULL|3"#,
    ),
    (
        "SELECT DISTINCT j FROM o WHERE k = 1",
        r#"{"a": 1}"#,
    ),
    (
        "SELECT j, count(*) FROM o WHERE k = 1 GROUP BY j",
        r#"{"a": 1}|1"#,
    ),
    (
        "SELECT js::text, count(*) FROM o GROUP BY js::text ORDER BY 1",
        r#"[]|1 / {"a":1}|1 / NULL|1"#,
    ),
    (
        "SELECT js, count(*) FROM pk GROUP BY id ORDER BY id",
        r#"{"a":1}|1 / []|1"#,
    ),
    (
        "SELECT a.js, count(*) FROM pk a JOIN p b ON b.k = a.id GROUP BY a.id ORDER BY a.id",
        r#"{"a":1}|1 / []|1"#,
    ),
];

async fn memory() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

async fn fill(db: &Arc<Database>, s: &mut Session, table: &str, parts: &[&str]) {
    ok(db, s, &format!("{O}{table}")).await;
    for part in parts {
        ok(db, s, part).await;
    }
    ok(db, s, O_ROWS).await;
    for sql in P {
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

/// Every statement of this file over the table as `fill` made it.
async fn all(db: &Arc<Database>, s: &mut Session) {
    answers(db, s, &UNIONS).await;
    answers(db, s, &GROUPED).await;
    answers(db, s, &WINDOWS).await;
    answers(db, s, &JSON).await;
    for (sql, code, message) in REFUSED {
        let error = send(db, s, sql).await.expect_err(sql);
        assert!(error.contains(message), "{sql}: {error}");
        assert!(error.contains(&format!("\0C{code}\0")), "{sql}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn set_operations_groups_and_windows_answer_as_postgresql() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "", &[]).await;
    all(&db, &mut s).await;
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread")]
async fn column_tables_answer_the_same() {
    for using in [" USING columnar", " USING column_only"] {
        let db = memory().await;
        let mut s = session(&db);
        fill(&db, &mut s, using, &[]).await;
        all(&db, &mut s).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_table_answers_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let name = "set_operation_types".to_string();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, &name).await);
    let mut s = session(&db);
    let parts = [
        "CREATE TABLE o1 PARTITION OF o FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE o2 PARTITION OF o FOR VALUES FROM (2) TO (10)",
    ];
    fill(&db, &mut s, " PARTITION BY RANGE (k)", &parts).await;
    all(&db, &mut s).await;
}
