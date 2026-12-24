//! The branches of a set operation, each rewritten and typed as the query it
//! is; subqueries and `DISTINCT` over the rows an outer join pads; grouping
//! keys that are expressions. Every answer here is PostgreSQL 18's, the rows
//! of each in the order of their text.

use super::correlated_subquery_tests::{native_rows, pg_named, pg_rows};
use super::owner_tests::{Session, ok, send, session};
use super::*;

const TABLES: [&str; 5] = [
    "CREATE TABLE e1(id int PRIMARY KEY, s smallint, b bigint, n numeric(10,2), r int, t text, ts timestamp, f float8)",
    "CREATE TABLE e2(id int PRIMARY KEY, s smallint, b bigint, n numeric(10,2), r int, t text, ts timestamp, f float8)",
    "INSERT INTO e1 VALUES (1,4,10,1.5,2,'a','2024-01-01',1.5),(2,NULL,20,NULL,NULL,NULL,NULL,NULL),(3,2,30,2.5,9,'c','2024-01-02',2.5)",
    "INSERT INTO e2 VALUES (1,5,10,1.5,1,'a','2024-01-01',1.5),(2,6,NULL,NULL,1,NULL,NULL,NULL),(3,7,3,7.5,3,'z','2024-03-02',0.5)",
    "CREATE TABLE z1(a int, b int)",
];

const BRANCHES: [(&str, &str, &str); 18] = [
    (
        "SELECT * FROM (SELECT a FROM z1 UNION (SELECT (SELECT max(k.a) FROM z1 k WHERE k.b = x.b) FROM z1 x WHERE EXISTS (SELECT 1 FROM z1 k WHERE k.a = x.a) LIMIT 6) UNION SELECT (SELECT count(*) FROM z1 k WHERE k.b = x.a) FROM z1 x) s",
        "a",
        "",
    ),
    (
        "SELECT * FROM (SELECT id FROM e1 UNION (SELECT (SELECT max(k.id) FROM e2 k WHERE k.r = x.r) FROM e2 x WHERE EXISTS (SELECT 1 FROM e1 k WHERE k.id = x.id) ORDER BY 1 LIMIT 6) UNION SELECT (SELECT count(*) + 7 FROM e1 k WHERE k.id = x.r) FROM e2 x) s",
        "id",
        "1 / 2 / 3 / 8",
    ),
    (
        "SELECT x.id FROM e1 x, LATERAL (SELECT * FROM e2 q WHERE q.r = x.id LIMIT 1) y UNION ALL SELECT x.id FROM e2 x WHERE x.id = 99",
        "id",
        "1 / 3",
    ),
    (
        "SELECT x.id FROM e1 x JOIN LATERAL (SELECT * FROM e2 q WHERE q.r = x.id LIMIT 1) y ON true EXCEPT SELECT x.id FROM e2 x WHERE x.id = 1",
        "id",
        "3",
    ),
    (
        "SELECT x.id, g FROM e1 x, generate_series(1, x.id) g UNION ALL SELECT x.id, 0 FROM e2 x WHERE x.id = 2",
        "id|g",
        "1|1 / 2|0 / 2|1 / 2|2 / 3|1 / 3|2 / 3|3",
    ),
    (
        "SELECT n FROM (SELECT y.n, count(*) FROM e1 x JOIN e1 y ON x.b = y.b GROUP BY ROLLUP (y.n) HAVING count(*) >= (SELECT 1)) s",
        "n",
        "1.50 / 2.50 / NULL / NULL",
    ),
    (
        "SELECT id, n FROM e1 UNION ALL SELECT row_number() OVER (PARTITION BY id % 2 ORDER BY id), n FROM e2",
        "id|n",
        "1|1.50 / 1|1.50 / 1|NULL / 2|7.50 / 2|NULL / 3|2.50",
    ),
    (
        "SELECT n FROM e1 UNION ALL VALUES ('0.1'::float8)",
        "n",
        "0.1 / 1.5 / 2.5 / NULL",
    ),
    (
        "SELECT id, n FROM e1 UNION ALL VALUES (1, 0.5::float8)",
        "id|n",
        "1|0.5 / 1|1.5 / 2|NULL / 3|2.5",
    ),
    (
        "SELECT b FROM e1 UNION VALUES (6)",
        "b",
        "10 / 20 / 30 / 6",
    ),
    (
        "SELECT id FROM e1 UNION ALL VALUES (0.5::float8)",
        "id",
        "0.5 / 1 / 2 / 3",
    ),
    (
        "SELECT s, t FROM e1 UNION ALL VALUES (1, 'q'), (2, NULL)",
        "s|t",
        "1|q / 2|NULL / 2|c / 4|a / NULL|NULL",
    ),
    (
        "SELECT row_number() OVER (PARTITION BY y.t ORDER BY x.id) FROM e1 x LEFT JOIN e2 y ON y.id = x.id UNION ALL SELECT id FROM e1",
        "row_number",
        "1 / 1 / 1 / 1 / 2 / 3",
    ),
    (
        "SELECT id FROM e1 UNION ALL SELECT row_number() OVER (PARTITION BY id % 2 ORDER BY id) FROM e2",
        "id",
        "1 / 1 / 1 / 2 / 2 / 3",
    ),
    (
        "(SELECT x.id FROM e2 x JOIN e1 y ON y.id = x.r ORDER BY 1 LIMIT 2) UNION ALL SELECT id FROM e1",
        "id",
        "1 / 1 / 2 / 2 / 3",
    ),
    (
        "(SELECT id FROM e1 WHERE id = 99 LIMIT 1) INTERSECT SELECT id FROM e2 GROUP BY ROLLUP (id)",
        "id",
        "",
    ),
    (
        "(SELECT id FROM e1 WHERE id = 1 LIMIT 1) EXCEPT SELECT id FROM e2 GROUP BY ROLLUP (id)",
        "id",
        "",
    ),
    (
        "SELECT ts FROM e1 WHERE id = 1 UNION ALL SELECT y.ts + interval '1 hour' FROM e1 x JOIN e2 y ON y.id = x.id GROUP BY y.ts + interval '1 hour'",
        "ts",
        "2024-01-01 00:00:00 / 2024-01-01 01:00:00 / 2024-03-02 01:00:00 / NULL",
    ),
];

const OUTER: [(&str, &str, &str); 26] = [
    (
        "SELECT x.id, (SELECT count(*) FROM e2 k WHERE k.r = y.r) AS c, (SELECT max(k.id) FROM e2 k WHERE k.r = y.r) AS m FROM e1 x LEFT JOIN e2 y ON y.id = x.r AND x.id = 1",
        "id|c|m",
        "1|2|2 / 2|0|NULL / 3|0|NULL",
    ),
    (
        "SELECT x.id, (SELECT coalesce(sum(k.n), 0) FROM e2 k WHERE k.id >= y.id) AS c FROM e1 x LEFT JOIN e2 y ON y.id = x.id AND x.id < 3",
        "id|c",
        "1|9.00 / 2|7.50 / 3|0",
    ),
    (
        "SELECT (SELECT count(*) FROM e2 k WHERE k.r = y.r) AS c, count(*) FROM e1 x LEFT JOIN e2 y ON y.id = x.r GROUP BY y.r",
        "c|count",
        "0|2 / 2|1",
    ),
    (
        "SELECT x.id FROM e1 x WHERE (x.id < ALL (SELECT k.b FROM e2 k WHERE k.id >= x.id)) IS NULL",
        "id",
        "1 / 2",
    ),
    (
        "SELECT x.id FROM e1 x WHERE (x.id < ANY (SELECT k.b FROM e2 k WHERE k.id >= x.id)) = false",
        "id",
        "3",
    ),
    (
        "SELECT x.id FROM e1 x WHERE x.id > 1 AND (x.id < ALL (SELECT k.b FROM e2 k WHERE k.id > x.id) OR x.id = 9)",
        "id",
        "2 / 3",
    ),
    (
        "SELECT x.id, (SELECT count(*) FROM e2 k WHERE k.r = y.r) AS c FROM e1 x LEFT JOIN e2 y ON y.id = x.r",
        "id|c",
        "1|2 / 2|0 / 3|0",
    ),
    (
        "SELECT x.id, (SELECT coalesce(max(k.id), -1) FROM e2 k WHERE k.r = y.r) AS c FROM e1 x LEFT JOIN e2 y ON y.id = x.r",
        "id|c",
        "1|2 / 2|-1 / 3|-1",
    ),
    (
        "SELECT x.id, (SELECT max(k.id) FROM e2 k WHERE k.r = y.r) AS c FROM e1 x LEFT JOIN e2 y ON y.id = x.r",
        "id|c",
        "1|2 / 2|NULL / 3|NULL",
    ),
    (
        "SELECT x.id, (SELECT count(*) FROM e2 k WHERE k.r = y.r AND k.id <> x.id) FROM e1 x LEFT JOIN e2 y ON y.id = x.r",
        "id|count",
        "1|1 / 2|0 / 3|0",
    ),
    (
        "SELECT x.id, y.id FROM e2 y RIGHT JOIN e1 x ON y.id = x.r WHERE NOT EXISTS (SELECT 1 FROM e2 k WHERE k.id > y.r)",
        "id|id",
        "2|NULL / 3|NULL",
    ),
    (
        "SELECT x.id FROM e1 x LEFT JOIN e2 y ON y.id = x.r WHERE NOT EXISTS (SELECT 1 FROM e2 k WHERE k.id > y.r)",
        "id",
        "2 / 3",
    ),
    (
        "SELECT x.id FROM e1 x LEFT JOIN e2 y ON y.id = x.r WHERE x.id NOT IN (SELECT k.id FROM e2 k WHERE k.r = y.r)",
        "id",
        "2 / 3",
    ),
    (
        "SELECT x.id FROM e1 x LEFT JOIN e2 y ON y.id = x.r WHERE (SELECT count(*) FROM e2 k WHERE k.r = y.r) = 0",
        "id",
        "2 / 3",
    ),
    (
        "SELECT x.id, s.c FROM e1 x LEFT JOIN e2 y ON y.id = x.r CROSS JOIN LATERAL (SELECT count(*) AS c FROM e2 k WHERE k.r = y.r) s",
        "id|c",
        "1|2 / 2|0 / 3|0",
    ),
    (
        "SELECT x.id, s.id FROM e1 x LEFT JOIN e2 y ON y.id = x.r LEFT JOIN LATERAL (SELECT k.id FROM e2 k WHERE k.r = y.r ORDER BY k.id LIMIT 1) s ON true",
        "id|id",
        "1|1 / 2|NULL / 3|NULL",
    ),
    (
        "SELECT DISTINCT y.b FROM e1 x LEFT JOIN e2 y ON y.id = x.r",
        "b",
        "NULL",
    ),
    (
        "SELECT DISTINCT y.n, y.ts, y.t FROM e1 x LEFT JOIN e2 y ON y.id = x.r",
        "n|ts|t",
        "NULL|NULL|NULL",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT y.b FROM e1 x LEFT JOIN e2 y ON y.id = x.r) s",
        "count",
        "1",
    ),
    (
        "SELECT DISTINCT (SELECT b FROM e2 WHERE e2.id = x.r) AS c FROM e1 x",
        "c",
        "NULL",
    ),
    (
        "SELECT x.id FROM e1 x WHERE x.id < ALL (SELECT k.r FROM e2 k WHERE k.id >= x.id)",
        "id",
        "",
    ),
    (
        "SELECT x.id FROM e1 x WHERE x.id <= ALL (SELECT k.r + 1 FROM e2 k WHERE k.id = x.id)",
        "id",
        "1 / 2 / 3",
    ),
    (
        "SELECT x.id FROM e1 x WHERE x.id < ANY (SELECT k.b FROM e2 k WHERE k.id >= x.id)",
        "id",
        "1 / 2",
    ),
    (
        "SELECT x.id FROM e1 x WHERE NOT x.id < ALL (SELECT k.b FROM e2 k WHERE k.id >= x.id)",
        "id",
        "3",
    ),
    (
        "SELECT x.id, x.id < ALL (SELECT k.b FROM e2 k WHERE k.id >= x.id) AS c FROM e1 x",
        "id|c",
        "1|NULL / 2|NULL / 3|f",
    ),
    (
        "SELECT x.id FROM e1 x WHERE x.id < ALL (SELECT max(k.r) FROM e2 k WHERE k.id >= x.id)",
        "id",
        "1 / 2",
    ),
];

const GROUPS: [(&str, &str, &str); 8] = [
    (
        "SELECT n AS c1, n AS c2, count(*) FROM e1 GROUP BY ROLLUP (1, 2)",
        "c1|c2|count",
        "1.50|1.50|1 / 1.50|NULL|1 / 2.50|2.50|1 / 2.50|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|3",
    ),
    (
        "SELECT n AS c1, n AS c2, count(*) FROM e1 GROUP BY CUBE (2, n)",
        "c1|c2|count",
        "1.50|1.50|1 / 1.50|NULL|1 / 2.50|2.50|1 / 2.50|NULL|1 / NULL|1.50|1 / NULL|2.50|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|1 / NULL|NULL|3",
    ),
    (
        "SELECT x.id, (x.id + 1) FROM e1 x JOIN e2 y ON y.id = x.id GROUP BY ROLLUP ((x.id + 1), x.id)",
        "id|?column?",
        "1|2 / 2|3 / 3|4 / NULL|2 / NULL|3 / NULL|4 / NULL|NULL",
    ),
    (
        "SELECT x.id, (x.id + 1) FROM e1 x JOIN e2 y ON y.id = x.id GROUP BY ROLLUP (2, x.id)",
        "id|?column?",
        "1|2 / 2|3 / 3|4 / NULL|2 / NULL|3 / NULL|4 / NULL|NULL",
    ),
    (
        "SELECT (y.r + 1), count(*) FROM e1 x JOIN e2 y ON y.id = x.id GROUP BY ROLLUP (1)",
        "?column?|count",
        "2|2 / 4|1 / NULL|3",
    ),
    (
        "SELECT * FROM (SELECT y.ts + interval '1 day' c, count(*) n FROM e1 x JOIN e2 y ON y.id = x.id GROUP BY y.ts + interval '1 day') s",
        "c|n",
        "2024-01-02 00:00:00|1 / 2024-03-03 00:00:00|1 / NULL|1",
    ),
    (
        "SELECT (y.r + 1) * 2, count(*) FROM e1 x JOIN e2 y ON y.id = x.id GROUP BY y.r + 1",
        "?column?|count",
        "4|2 / 8|1",
    ),
    (
        "SELECT max(y.ts)::text FROM e1 x JOIN e2 y ON y.id = x.id",
        "max",
        "2024-03-02 00:00:00",
    ),
];

const EVERY_KIND: [(&str, &str, &str); 9] = [
    (
        "SELECT upper(t) || '-', k * 2, count(*) FROM w GROUP BY upper(t), k",
        "?column?|?column?|count",
        "X-|10|1 / Y-|12|1 / Z-|14|1",
    ),
    (
        "SELECT (k+1)*2, count(*) FROM w GROUP BY k+1",
        "?column?|count",
        "12|1 / 14|1 / 16|1",
    ),
    (
        "SELECT (k + 1) * 2 AS twice, count(*) FROM w GROUP BY k+1 ORDER BY (k+1)*2 DESC",
        "twice|count",
        "12|1 / 14|1 / 16|1",
    ),
    (
        "SELECT coalesce(upper(t),'all'), count(*) FROM w GROUP BY ROLLUP(upper(t))",
        "coalesce|count",
        "X|1 / Y|1 / Z|1 / all|3",
    ),
    (
        "SELECT k, coalesce(k+1,0), sum(k) FROM w GROUP BY ROLLUP(k+1, k)",
        "k|coalesce|sum",
        "5|6|5 / 6|7|6 / 7|8|7 / NULL|0|18 / NULL|6|5 / NULL|7|6 / NULL|8|7",
    ),
    (
        "SELECT id, sum(k) OVER w FROM w WINDOW w AS (ORDER BY id) UNION ALL SELECT id, sum(k) OVER w FROM w WINDOW w AS (ORDER BY id DESC)",
        "id|sum",
        "1|18 / 1|5 / 2|11 / 2|13 / 3|18 / 3|7",
    ),
    (
        "SELECT c FROM cc UNION SELECT NULL",
        "c",
        "NULL / x    / y   ",
    ),
    (
        "SELECT d FROM cc EXCEPT SELECT v FROM cc WHERE v = 'ab'",
        "d",
        "cd    ",
    ),
    (
        "SELECT x.id FROM w x WHERE x.k <= ALL (SELECT y.k FROM w y WHERE y.id >= x.id)",
        "id",
        "1 / 2 / 3",
    ),
];

const REFUSED: [(&str, &str, &str); 4] = [
    (
        "SELECT DISTINCT ON (2.25) id FROM e1 ORDER BY 2.25, id",
        "42601",
        "non-integer constant in ORDER BY",
    ),
    (
        "SELECT DISTINCT ON ('x') id FROM e1",
        "42601",
        "non-integer constant in DISTINCT ON",
    ),
    (
        "SELECT k + 1 * 2 FROM w GROUP BY k + 1",
        "42803",
        "must appear in the GROUP BY clause or be used in an aggregate function",
    ),
    (
        "SELECT sum(k) OVER v FROM w UNION SELECT sum(k) OVER v FROM w WINDOW v AS (ORDER BY id)",
        "42704",
        "window \"v\" does not exist",
    ),
];

async fn memory() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

async fn fill(db: &Arc<Database>, s: &mut Session, using: &str) {
    for sql in TABLES {
        ok(db, s, sql).await;
    }
    ok(db, s, &format!("CREATE TABLE cc(c char(4), d char(6), v varchar(6)){using}")).await;
    ok(db, s, "INSERT INTO cc VALUES ('x','ab','ab'),('y','cd','cd')").await;
    ok(db, s, &format!("CREATE TABLE w(id int, k int, t text){using}")).await;
    ok(db, s, "INSERT INTO w VALUES (1,5,'x'),(2,6,'y'),(3,7,'z')").await;
}

fn row_text(row: &[Option<String>]) -> String {
    row.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|")
}

/// Each statement with the names of its columns and its rows, sorted.
async fn answers(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &str, &str)]) {
    let mut wrong = Vec::new();
    for (sql, names, want) in cases {
        let (got_names, rows) = pg_named(db, s, sql).await;
        let mut got: Vec<String> = rows.iter().map(|r| row_text(r)).collect();
        got.sort();
        let got = got.join(" / ");
        if got != *want || got_names.join("|") != *names {
            wrong.push(format!("{sql}\n  got  {} {got}\n  want {names} {want}", got_names.join("|")));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_branch_is_a_query_of_its_own() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "").await;
    answers(&db, &mut s, &BRANCHES).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_matched_nothing_is_one_of_nulls() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "").await;
    answers(&db, &mut s, &OUTER).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_may_be_an_expression() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "").await;
    answers(&db, &mut s, &GROUPS).await;
    answers(&db, &mut s, &EVERY_KIND).await;
    for (sql, code, message) in REFUSED {
        let error = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(error.contains(message), "{sql}: {error}");
        assert!(error.contains(&format!("\0C{code}\0")), "{sql}: {error}");
    }
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread")]
async fn column_tables_answer_the_same() {
    for using in [" USING columnar", " USING column_only"] {
        let db = memory().await;
        let mut s = session(&db);
        fill(&db, &mut s, using).await;
        answers(&db, &mut s, &EVERY_KIND).await;
    }
}

/// What a set operation stores: a timestamp as it is, whatever the zone of
/// the session, and the rows of each branch.
#[tokio::test(flavor = "multi_thread")]
async fn a_set_operation_is_stored_as_it_is_read() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "").await;
    let grouped = "SELECT ts FROM e1 WHERE id = 1 UNION ALL SELECT y.ts + interval '1 hour' FROM e1 x \
                   JOIN e2 y ON y.id = x.id GROUP BY y.ts + interval '1 hour'";
    for sql in [
        "SET TIME ZONE 'America/New_York'",
        "CREATE TABLE d1(c timestamp)",
        &format!("INSERT INTO d1 {grouped}"),
        &format!("CREATE TABLE d2 AS {grouped}"),
        "CREATE TABLE d3(id int)",
        "INSERT INTO d3 SELECT x.id FROM e1 x, LATERAL (SELECT * FROM e2 q WHERE q.r = x.id LIMIT 1) y \
         UNION ALL SELECT x.id FROM e2 x WHERE x.id = 99",
        "INSERT INTO d3 SELECT s FROM e1 WHERE id = 1 UNION VALUES (50)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let times = "2024-01-01 00:00:00 / 2024-01-01 01:00:00 / 2024-03-02 01:00:00 / NULL";
    for (sql, want) in [
        ("SELECT c FROM d1 ORDER BY 1", times),
        ("SELECT * FROM d2 ORDER BY 1", times),
        ("SELECT id FROM d3 ORDER BY 1", "1 / 3 / 4 / 50"),
    ] {
        let rows = pg_rows(&db, &mut s, sql).await;
        assert_eq!(rows.iter().map(|r| row_text(r)).collect::<Vec<_>>().join(" / "), want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_native_protocol_answers_the_same() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "").await;
    for (sql, want) in [
        (
            "SELECT x.id FROM e1 x, LATERAL (SELECT * FROM e2 q WHERE q.r = x.id LIMIT 1) y UNION ALL SELECT x.id FROM e2 x WHERE x.id = 99",
            "1 / 3",
        ),
        ("SELECT b FROM e1 UNION VALUES (6)", "10 / 20 / 30 / 6"),
        (
            "SELECT x.id FROM e1 x LEFT JOIN e2 y ON y.id = x.r WHERE (SELECT count(*) FROM e2 k WHERE k.r = y.r) = 0",
            "2 / 3",
        ),
        ("SELECT x.id FROM e1 x WHERE x.id < ANY (SELECT k.b FROM e2 k WHERE k.id >= x.id)", "1 / 2"),
    ] {
        let mut got: Vec<String> = native_rows(&db, sql).await.iter().map(|r| row_text(r)).collect();
        got.sort();
        assert_eq!(got.join(" / "), want, "{sql}");
    }
}

/// A `NULL` with a type gives its column the type: the other branches'
/// constants are read as it, and numbers widened to it. `NULL::bigint`
/// before an integer lost the integer, without an error.
const TYPED_NULLS: [(&str, &str, &str); 27] = [
    ("SELECT NULL::bigint AS x UNION ALL SELECT 15", "x", "15 / NULL"),
    ("SELECT CAST(NULL AS bigint) AS x UNION SELECT 15 UNION SELECT 16", "x", "15 / 16 / NULL"),
    ("SELECT 15 AS x UNION ALL SELECT NULL::bigint UNION ALL SELECT 5000000000", "x", "15 / 5000000000 / NULL"),
    ("SELECT NULL::bigint AS x, 'a' AS y UNION ALL SELECT 15, 'b' UNION ALL SELECT 16, 'c'", "x|y", "15|b / 16|c / NULL|a"),
    ("SELECT NULL::bigint AS x UNION ALL SELECT length('abc')", "x", "3 / NULL"),
    ("SELECT NULL::bigint AS x UNION ALL (SELECT 15 UNION ALL SELECT 16)", "x", "15 / 16 / NULL"),
    ("SELECT NULL AS x UNION ALL SELECT 15", "x", "15 / NULL"),
    ("SELECT NULL::numeric AS x UNION ALL SELECT 15", "x", "15 / NULL"),
    ("SELECT NULL::numeric AS x UNION ALL SELECT 15 UNION ALL SELECT 2.50", "x", "15 / 2.50 / NULL"),
    ("SELECT NULL::float8 AS x UNION ALL SELECT 15", "x", "15 / NULL"),
    ("SELECT NULL::float8 AS x UNION ALL SELECT '0.1'::real", "x", "0.10000000149011612 / NULL"),
    ("SELECT NULL::real AS x UNION ALL SELECT 5000000000", "x", "5e+09 / NULL"),
    ("SELECT NULL::date AS x UNION ALL SELECT '2024-05-06'", "x", "2024-05-06 / NULL"),
    ("SELECT NULL::timestamp AS x UNION ALL SELECT '2024-05-06'::date", "x", "2024-05-06 00:00:00 / NULL"),
    ("SELECT '2024-05-06'::date AS x UNION ALL SELECT NULL::timestamptz", "x", "2024-05-06 00:00:00+00 / NULL"),
    ("SELECT NULL::uuid AS x UNION SELECT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "x", "NULL / a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    ("SELECT NULL::jsonb AS x UNION ALL SELECT '{\"a\":1}'", "x", "NULL / {\"a\": 1}"),
    ("SELECT '{\"a\":1}' AS x UNION ALL SELECT NULL::jsonb", "x", "NULL / {\"a\": 1}"),
    ("SELECT NULL::interval AS x UNION ALL SELECT '1 day'", "x", "1 day / NULL"),
    ("SELECT NULL::int[] AS x UNION ALL SELECT '{1,2}'", "x", "NULL / {1,2}"),
    ("SELECT NULL::bytea AS x UNION ALL SELECT '\\x0102'", "x", "NULL / \\x0102"),
    ("SELECT NULL::char(4) AS x UNION ALL SELECT c FROM cc", "x", "NULL / x    / y   "),
    ("SELECT c FROM cc UNION ALL SELECT NULL::char(4)", "c", "NULL / x    / y   "),
    ("SELECT 'ab'::char(4) AS x", "x", "ab  "),
    ("SELECT 'ab'::char(4) AS x UNION ALL SELECT 'ab'::char(4)", "x", "ab   / ab  "),
    (
        "SELECT x, x + 1 AS y, pg_typeof(x) AS t FROM (SELECT NULL::bigint AS x UNION ALL SELECT 15) q",
        "x|y|t",
        "15|16|bigint / NULL|NULL|bigint",
    ),
    // As `SHOW TENANTS` lists them, the first tenant without limits.
    (
        "SELECT 'a' AS tenant, CAST(NULL AS BIGINT) AS connections, CAST(NULL AS BIGINT) AS max_bytes, CAST(NULL AS BOOLEAN) AS over_quota \
         UNION ALL SELECT 'b' AS tenant, 15 AS connections, 5368709120 AS max_bytes, FALSE AS over_quota \
         UNION ALL SELECT 'c' AS tenant, 300 AS connections, CAST(NULL AS BIGINT) AS max_bytes, TRUE AS over_quota",
        "tenant|connections|max_bytes|over_quota",
        "a|NULL|NULL|NULL / b|15|5368709120|f / c|300|NULL|t",
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_null_with_a_type_gives_its_column_the_type() {
    let db = memory().await;
    let mut s = session(&db);
    fill(&db, &mut s, "").await;
    answers(&db, &mut s, &TYPED_NULLS).await;
    for (sql, types) in [
        ("SELECT NULL::text UNION ALL SELECT 15", "text and integer"),
        ("SELECT 15 UNION ALL SELECT NULL::text", "integer and text"),
        ("SELECT CAST(NULL AS text) UNION SELECT id FROM e1", "text and integer"),
        ("SELECT id FROM e1 EXCEPT SELECT NULL::date", "integer and date"),
        ("SELECT NULL::date UNION ALL SELECT 15", "date and integer"),
        ("SELECT NULL::boolean UNION ALL SELECT 15", "boolean and integer"),
        ("SELECT NULL::int UNION ALL SELECT NULL::text", "integer and text"),
        ("SELECT NULL::json UNION ALL SELECT 'a'::text", "json and text"),
        ("SELECT NULL::int[] UNION ALL SELECT 'a'::text", "integer[] and text"),
        ("SELECT * FROM (SELECT NULL::text UNION ALL SELECT 15) q", "text and integer"),
    ] {
        let error = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(error.contains("\0C42804\0") && error.contains(&format!("types {types} cannot be matched")), "{sql}: {error}");
    }
}

/// A bare `NULL` has the type of the other side's column, also where the
/// rows are written into another table: that was refused on a column-only
/// table, as a text beside an integer.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_bare_null_beside_a_column_of_a_column_table() {
    for using in ["", " USING columnar", " USING column_only"] {
        let db = memory().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE un(i int, b bigint, d date){using}")).await;
        for sql in [
            "INSERT INTO un VALUES (1, 5000000000, '2024-01-02'), (2, 7, NULL)",
            "CREATE TABLE c1 AS SELECT NULL AS x UNION ALL SELECT b FROM un",
            "CREATE TABLE c2(x bigint, y date)",
            "INSERT INTO c2 SELECT NULL, NULL UNION ALL SELECT i, d FROM un UNION ALL SELECT b, NULL FROM un",
        ] {
            ok(&db, &mut s, sql).await;
        }
        answers(
            &db,
            &mut s,
            &[
                ("SELECT x, pg_typeof(x) AS t FROM c1", "x|t", "5000000000|bigint / 7|bigint / NULL|bigint"),
                ("SELECT * FROM c2", "x|y", "1|2024-01-02 / 2|NULL / 5000000000|NULL / 7|NULL / NULL|NULL"),
                ("SELECT i, NULL AS n FROM un UNION ALL SELECT i, b FROM un", "i|n", "1|5000000000 / 1|NULL / 2|7 / 2|NULL"),
                ("SELECT NULL AS x UNION SELECT i FROM un UNION SELECT b FROM un", "x", "1 / 2 / 5000000000 / 7 / NULL"),
            ],
        )
        .await;
    }
}
