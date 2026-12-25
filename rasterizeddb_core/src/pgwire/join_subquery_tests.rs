//! Joins and subqueries answered as PostgreSQL 18 answers them: a subquery's
//! value where a function or an operator reads it, `EXISTS` of a NULL outer
//! key, a grouped join's order, a constant `WHERE` over an outer join, and
//! the types of a join's aggregates. The answers are PostgreSQL's.

use super::correlated_subquery_tests::native_rows;
use super::feature_round_tests::{db, q};
use super::owner_tests::{Session, ok, session};
use super::*;

/// A statement, and its rows: cells apart by `|`, rows by ` / `.
type Case = (&'static str, &'static str);

fn shown(rows: Vec<Vec<Option<String>>>) -> String {
    let row = |r: Vec<Option<String>>| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".to_string())).collect::<Vec<_>>().join("|");
    rows.into_iter().map(row).collect::<Vec<_>>().join(" / ")
}

/// Every case is asked before the test fails, with all that differ.
async fn check(db: &Arc<Database>, s: &mut Session, cases: &[Case]) {
    let mut wrong = Vec::new();
    for (sql, want) in cases {
        let got = match q(db, s, sql).await {
            Ok(rows) => shown(rows),
            Err(e) => format!("error: {}", e.replace('\0', " ")),
        };
        if got != *want {
            wrong.push(format!("{sql}\n  got  {got}\n  want {want}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

async fn run(db: &Arc<Database>, s: &mut Session, statements: &[&str]) {
    for sql in statements {
        ok(db, s, sql).await;
    }
}

const TABLES: [&str; 6] = [
    "CREATE TABLE ja (id INT PRIMARY KEY, k INT, s INT, bo BOOL)",
    "INSERT INTO ja VALUES (1, 1, 1, true), (2, 2, NULL, true), (3, 3, 9, true)",
    "CREATE TABLE jt (id INT PRIMARY KEY, k INT, a INT, b INT, t TEXT, ts TIMESTAMP, tz TIMESTAMPTZ, d DATE, js JSON)",
    r#"INSERT INTO jt VALUES (1, 1, 10, 3, 'x', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00', '2026-01-02', '{"a": 1}'), (2, 1, 20, 2, 'Y', '2026-02-02 03:04:05', '2026-02-02 03:04:05+00', '2026-02-02', '[2]'), (3, 2, 5, 9, 'z', NULL, NULL, NULL, NULL)"#,
    "CREATE TABLE sv (id INT PRIMARY KEY, b BYTEA, ar INT[], tx TEXT[], r INT4RANGE, ts TIMESTAMP, tz TIMESTAMPTZ, d DATE, tm TIME, iv INTERVAL, bt BIT(4), vb VARBIT, u UUID, ip INET, jb JSONB, js JSON, n NUMERIC(10,2), bo BOOL, t TEXT)",
    r#"INSERT INTO sv VALUES (1, '\x0102ff', '{1,2,3}', '{a,"b c"}', '[1,5)', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00', '2026-01-02', '03:04:05', '1 day 02:00:00', '1010', '101', '11111111-2222-3333-4444-555555555555', '10.0.0.1', '{"a": 1}', '{"a":  1}', 1.50, true, 'it''s')"#,
];

const EXISTS_CASES: [Case; 13] = [
    ("SELECT id FROM ja f WHERE NOT (EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s)) ORDER BY id", "2 / 3"),
    ("SELECT id FROM ja f WHERE NOT (EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s) AND f.bo) ORDER BY id", "2 / 3"),
    ("SELECT id FROM ja f WHERE NOT (EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s) OR NOT f.bo) ORDER BY id", "2 / 3"),
    ("SELECT id FROM ja f WHERE EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s) ORDER BY id", "1"),
    ("SELECT id FROM ja f WHERE (f.id = 3 OR EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s)) ORDER BY id", "1 / 3"),
    ("SELECT id FROM ja f WHERE NOT EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s) ORDER BY id", "2 / 3"),
    ("SELECT id FROM ja f WHERE (EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s)) IS FALSE ORDER BY id", "2 / 3"),
    ("SELECT id, EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s) AS e FROM ja f ORDER BY id", "1|t / 2|f / 3|f"),
    ("SELECT id, f.bo AND EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s) AS e FROM ja f ORDER BY id", "1|t / 2|f / 3|f"),
    ("SELECT id, NOT (EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s)) AS e FROM ja f ORDER BY id", "1|f / 2|t / 3|t"),
    ("SELECT id, EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s AND g.id = f.id) AS e FROM ja f ORDER BY id", "1|t / 2|f / 3|f"),
    ("SELECT id FROM ja f WHERE NOT (EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s AND g.id = f.id)) ORDER BY id", "2 / 3"),
    ("SELECT id FROM ja f WHERE EXISTS (SELECT 1 FROM ja g WHERE g.k = f.s AND g.id = f.id) ORDER BY id", "1"),
];

/// `EXISTS` is true or false, never NULL: under `NOT`, or as a value, a row
/// whose outer key is NULL was lost, or shown a NULL.
#[tokio::test(flavor = "multi_thread")]
async fn exists_of_a_null_key_is_false() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    check(&db, &mut s, &EXISTS_CASES).await;
    // Native too.
    let sql = EXISTS_CASES[0].0;
    assert_eq!(shown(native_rows(&db, sql).await), EXISTS_CASES[0].1, "{sql}");
}

const ORDER_CASES: [Case; 12] = [
    ("SELECT f.k, g.k, count(*) FROM ja f CROSS JOIN ja g GROUP BY f.k, g.k ORDER BY g.k DESC, f.k LIMIT 3", "1|3|1 / 2|3|1 / 3|3|1"),
    ("SELECT f.k, g.k, count(*) FROM ja f CROSS JOIN ja g GROUP BY 1, 2 ORDER BY 2, 1 LIMIT 4", "1|1|1 / 2|1|1 / 3|1|1 / 1|2|1"),
    ("SELECT f.k, g.k AS y FROM ja f CROSS JOIN ja g GROUP BY f.k, g.k ORDER BY g.k DESC, f.k LIMIT 3", "1|3 / 2|3 / 3|3"),
    ("SELECT max(f.a), max(g.b) FROM jt f JOIN jt g ON f.k = g.k GROUP BY f.k ORDER BY max(g.b)", "20|3 / 5|9"),
    ("SELECT max(f.a), max(g.b) FROM jt f JOIN jt g ON f.k = g.k GROUP BY f.k ORDER BY max(f.a)", "5|9 / 20|3"),
    ("SELECT f.k + 0 AS y, count(*) FROM ja f JOIN ja g ON f.k = g.k GROUP BY f.k + 0 ORDER BY f.k + 0 DESC", "3|1 / 2|1 / 1|1"),
    ("SELECT max(a), max(b) FROM jt GROUP BY k ORDER BY max(b)", "20|3 / 5|9"),
    ("SELECT sum(a), sum(b * 2) FROM jt GROUP BY k ORDER BY sum(b * 2)", "30|10 / 5|18"),
    ("SELECT sum(a), sum(b * 2) FROM jt GROUP BY k ORDER BY sum(a)", "5|18 / 30|10"),
    ("SELECT max(a), max(b) FROM jt ORDER BY max(a * b)", "20|9"),
    ("SELECT max(f.a), max(g.b) FROM jt f JOIN jt g ON f.id = g.id ORDER BY max(f.a * g.b)", "20|9"),
    ("SELECT f.k AS a, max(f.a) AS k FROM jt f JOIN jt g ON f.id = g.id GROUP BY f.k ORDER BY f.k DESC", "2|5 / 1|20"),
];

/// Two items with one label: the order is by the one the term names, and so
/// the rows a `LIMIT` keeps.
#[tokio::test(flavor = "multi_thread")]
async fn a_grouped_order_is_by_the_item_it_names() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    check(&db, &mut s, &ORDER_CASES).await;
}

const CONSTANT_CASES: [Case; 14] = [
    ("SELECT count(*) FROM ja f RIGHT JOIN ja g ON f.k = g.s WHERE false", "0"),
    ("SELECT count(*) FROM ja f RIGHT JOIN ja g ON f.k = g.s WHERE 1 = 2", "0"),
    ("SELECT count(*) FROM ja f RIGHT JOIN ja g ON f.k = g.s WHERE 'zz' LIKE 'f%'", "0"),
    ("SELECT count(*) FROM ja f RIGHT JOIN ja g ON f.k = g.s WHERE true", "3"),
    ("SELECT count(*) FROM ja f FULL JOIN ja g ON f.k = g.s WHERE false", "0"),
    ("SELECT count(*) FROM ja f FULL JOIN ja g ON f.k = g.s WHERE 1 = 2", "0"),
    ("SELECT count(*) FROM ja f FULL JOIN ja g ON f.k = g.s WHERE 'zz' LIKE 'f%'", "0"),
    ("SELECT count(*) FROM ja f FULL JOIN ja g ON f.k = g.s WHERE true", "5"),
    ("SELECT count(*) FROM ja f LEFT JOIN ja g ON f.k = g.s WHERE false", "0"),
    ("SELECT count(*) FROM ja f LEFT JOIN ja g ON f.k = g.s WHERE 1 = 2", "0"),
    ("SELECT count(*) FROM ja f LEFT JOIN ja g ON f.k = g.s WHERE 'zz' LIKE 'f%'", "0"),
    ("SELECT count(*) FROM ja f LEFT JOIN ja g ON f.k = g.s WHERE true", "3"),
    ("SELECT f.id, g.id FROM ja f FULL JOIN ja g ON f.k = g.s WHERE 1 = 0", ""),
    ("SELECT f.id, g.id FROM ja f RIGHT JOIN ja g ON f.k = g.s WHERE 1 = 1 ORDER BY g.id", "1|1 / NULL|2 / NULL|3"),
];

/// A constant `WHERE` was tested on the scan of the first relation alone, whose
/// missing rows a RIGHT or FULL join pads.
#[tokio::test(flavor = "multi_thread")]
async fn a_constant_where_is_of_the_joined_rows() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    check(&db, &mut s, &CONSTANT_CASES).await;
}

const TIMESTAMP_CASES: [Case; 5] = [
    ("SELECT min(f.ts), max(f.tz) FROM jt f JOIN jt g ON f.id = g.id", "2026-01-02 03:04:05|2026-02-02 03:04:05+00"),
    ("SELECT max(coalesce(f.ts, g.ts)) FROM jt f JOIN jt g ON f.id = g.id", "2026-02-02 03:04:05"),
    ("SELECT max(f.ts)::text FROM jt f JOIN jt g ON f.id = g.id", "2026-02-02 03:04:05"),
    ("SELECT min(f.ts) + interval '1 hour' FROM jt f JOIN jt g ON f.id = g.id", "2026-01-02 04:04:05"),
    ("SELECT f.k, max(g.ts) FROM jt f JOIN jt g ON f.id = g.id GROUP BY f.k ORDER BY f.k", "1|2026-02-02 03:04:05 / 2|NULL"),
];

const TIMESTAMP_CASES_NEW_YORK: [Case; 5] = [
    ("SELECT min(f.ts), max(f.tz) FROM jt f JOIN jt g ON f.id = g.id", "2026-01-02 03:04:05|2026-02-01 22:04:05-05"),
    ("SELECT max(coalesce(f.ts, g.ts)) FROM jt f JOIN jt g ON f.id = g.id", "2026-02-02 03:04:05"),
    ("SELECT max(f.ts)::text FROM jt f JOIN jt g ON f.id = g.id", "2026-02-02 03:04:05"),
    ("SELECT min(f.ts) + interval '1 hour' FROM jt f JOIN jt g ON f.id = g.id", "2026-01-02 04:04:05"),
    ("SELECT f.k, max(g.ts) FROM jt f JOIN jt g ON f.id = g.id GROUP BY f.k ORDER BY f.k", "1|2026-02-02 03:04:05 / 2|NULL"),
];

/// `min(f.ts)` of a `timestamp` over a join was a `timestamptz`.
#[tokio::test(flavor = "multi_thread")]
async fn a_joins_aggregate_of_a_timestamp_has_no_zone() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    check(&db, &mut s, &TIMESTAMP_CASES).await;
    ok(&db, &mut s, "SET timezone = 'America/New_York'").await;
    check(&db, &mut s, &TIMESTAMP_CASES_NEW_YORK).await;
}

const AGG_ORDER_CASES: [Case; 5] = [
    ("SELECT string_agg(f.t, ',' ORDER BY upper(f.t)) FROM jt f JOIN jt g ON f.id = g.id", "x,Y,z"),
    ("SELECT string_agg(DISTINCT upper(f.t), ',' ORDER BY upper(f.t)) FROM jt f JOIN jt g ON f.k = g.k", "X,Y,Z"),
    ("SELECT string_agg(f.t, ',' ORDER BY f.a + g.b DESC) FROM jt f JOIN jt g ON f.id = g.id", "Y,z,x"),
    ("SELECT array_agg(f.k ORDER BY f.b * -1) FROM jt f JOIN jt g ON f.id = g.id", "{2,1,1}"),
    ("SELECT json_agg(f.js ORDER BY f.id) FROM jt f JOIN jt g ON f.id = g.id WHERE f.id < 3", r#"[{"a": 1}, [2]]"#),
];

/// An expression orders an aggregate over a join, and `json_agg` keeps a
/// `json` column's documents.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_over_a_join_is_ordered_by_an_expression() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    check(&db, &mut s, &AGG_ORDER_CASES).await;
}

const VALUE_CASES: [Case; 23] = [
    ("SELECT length((SELECT b FROM sv WHERE id = 1))", "3"),
    ("SELECT octet_length((SELECT b FROM sv WHERE id = 1))", "3"),
    ("SELECT encode((SELECT b FROM sv WHERE id = 1), 'hex')", "0102ff"),
    ("SELECT array_length((SELECT ar FROM sv WHERE id = 1), 1)", "3"),
    ("SELECT cardinality((SELECT tx FROM sv WHERE id = 1))", "2"),
    ("SELECT upper((SELECT r FROM sv WHERE id = 1))", "5"),
    ("SELECT (SELECT r FROM sv WHERE id = 1) @> 3", "t"),
    ("SELECT (SELECT d FROM sv WHERE id = 1) + 1", "2026-01-03"),
    ("SELECT (SELECT ts FROM sv WHERE id = 1) + interval '1 day'", "2026-01-03 03:04:05"),
    ("SELECT date_trunc('day', (SELECT ts FROM sv WHERE id = 1))", "2026-01-02 00:00:00"),
    ("SELECT octet_length((SELECT bt FROM sv WHERE id = 1))", "1"),
    ("SELECT length((SELECT vb FROM sv WHERE id = 1))", "3"),
    ("SELECT (SELECT jb FROM sv WHERE id = 1) -> 'a'", "1"),
    ("SELECT 'v=' || (SELECT t FROM sv WHERE id = 1)", "v=it's"),
    ("SELECT 'v=' || (SELECT bo FROM sv WHERE id = 1)", "v=true"),
    ("SELECT coalesce((SELECT bo FROM sv WHERE id = 1), false)", "t"),
    ("SELECT CASE WHEN (SELECT bo FROM sv WHERE id = 1) THEN 1 ELSE 2 END", "1"),
    ("SELECT (SELECT n FROM sv WHERE id = 1) * 2", "3.00"),
    ("SELECT abs((SELECT n FROM sv WHERE id = 1) - 5)", "3.50"),
    ("SELECT 5-(SELECT -k FROM ja WHERE id = 1)", "6"),
    ("SELECT (SELECT -k FROM ja WHERE id = 1)::text", "-1"),
    ("SELECT (SELECT max(f.ts) FROM jt f JOIN jt g ON f.id = g.id) + interval '1 day'", "2026-02-03 03:04:05"),
    ("SELECT date_trunc('day', (SELECT f.ts FROM jt f JOIN jt g ON f.id = g.id WHERE f.id = 1))", "2026-01-02 00:00:00"),
];

const WHERE_CASES: [Case; 44] = [
    ("SELECT id FROM sv WHERE length((SELECT b FROM sv WHERE id = 1)) = 3", "1"),
    ("SELECT id FROM sv WHERE b = (SELECT b FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE ar = (SELECT ar FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE ts = (SELECT ts FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE tz = (SELECT tz FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE d = (SELECT d FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE bt = (SELECT bt FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE u = (SELECT u FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE iv = (SELECT iv FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE r = (SELECT r FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE bo = (SELECT bo FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE (SELECT bo FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE NOT (SELECT bo FROM sv WHERE id = 1)", ""),
    ("SELECT id FROM sv WHERE substr(b, 1, 2) = substr((SELECT b FROM sv WHERE id = 1), 1, 2)", "1"),
    ("SELECT id FROM sv WHERE d + 1 = (SELECT d FROM sv WHERE id = 1) + 1", "1"),
    ("SELECT id FROM sv WHERE u IN ((SELECT u FROM sv WHERE id = 1))", "1"),
    ("SELECT id FROM sv WHERE (SELECT d FROM sv WHERE id = 1) = '2026-01-02'", "1"),
    ("SELECT id FROM sv WHERE (SELECT ts FROM sv WHERE id = 1) > '2026-01-01'", "1"),
    ("SELECT id FROM sv WHERE array_length((SELECT ar FROM sv WHERE id = 1), 1) = 3", "1"),
    ("SELECT id FROM sv WHERE t = (SELECT t FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM ja WHERE k = 0-(SELECT -k FROM ja WHERE id = 1) AND id < 9", "1"),
    ("SELECT id FROM ja WHERE (0 - k)::text = (SELECT -k FROM ja WHERE id = 1)::text", "1"),
    ("SELECT id FROM sv WHERE (SELECT bo FROM sv WHERE id = 1) = 'true'", "1"),
    ("SELECT id FROM sv WHERE 't' = (SELECT bo FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE (SELECT bo FROM sv WHERE id = 1) = (SELECT bo FROM sv WHERE id = 1)", "1"),
    ("SELECT id FROM sv WHERE bo::text = (SELECT bo FROM sv WHERE id = 1)::text", "1"),
    ("SELECT id FROM sv WHERE (SELECT bo FROM sv WHERE id = 1) = bo", "1"),
    ("SELECT id FROM jt WHERE date_trunc('day', ts) = date_trunc('day', (SELECT f.ts FROM jt f JOIN jt g ON f.id = g.id WHERE f.id = 1))", "1"),
    ("SELECT id FROM sv WHERE (SELECT bo FROM sv WHERE id = 1) AND id = 1", "1"),
    ("SELECT id FROM sv WHERE (SELECT NOT bo FROM sv WHERE id = 1) OR id = 1", "1"),
    ("SELECT count(*) FROM ja WHERE (SELECT bo FROM sv WHERE id = 1)", "3"),
    ("SELECT f.id FROM ja f JOIN jt g ON f.id = g.id WHERE (SELECT bo FROM sv WHERE id = 1) ORDER BY 1", "1 / 2 / 3"),
    ("SELECT f.id FROM ja f JOIN jt g ON f.id = g.id AND (SELECT bo FROM sv WHERE id = 1) ORDER BY 1", "1 / 2 / 3"),
    ("SELECT bo, count(*) FROM ja GROUP BY bo HAVING (SELECT bo FROM sv WHERE id = 1)", "t|3"),
    ("SELECT id FROM sv WHERE (SELECT bo FROM sv WHERE id = 1)::text = 'true'", "1"),
    ("SELECT id FROM sv WHERE (SELECT id FROM sv)::text = '1'", "1"),
    ("SELECT id FROM ja WHERE k::text = (SELECT id FROM sv)::text", "1"),
    // The constant itself, with its type and beside a string.
    ("SELECT id FROM sv WHERE true::boolean", "1"),
    ("SELECT id FROM sv WHERE NOT true::boolean", ""),
    ("SELECT id FROM sv WHERE id = 1 AND true::boolean IS TRUE", "1"),
    ("SELECT id FROM sv WHERE true = 'true'", "1"),
    ("SELECT id FROM sv WHERE 't' = true", "1"),
    ("SELECT id FROM sv WHERE 'f' = true", ""),
    ("SELECT id FROM sv WHERE true <> 'f'", "1"),
];

/// A subquery's value is read with its type.
#[tokio::test(flavor = "multi_thread")]
async fn a_subquerys_value_keeps_its_type() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    check(&db, &mut s, &VALUE_CASES).await;
    check(&db, &mut s, &WHERE_CASES).await;
}

const WRITES: [&str; 6] = [
    "CREATE TABLE w1 (id INT, b BYTEA, d DATE, t TEXT, n INT)",
    "INSERT INTO w1 (id, b, t, n) SELECT 1, substr((SELECT b FROM sv WHERE id = 1), 1, 2), 'v' || (SELECT bo FROM sv WHERE id = 1), length((SELECT b FROM sv WHERE id = 1))",
    "INSERT INTO w1 (id, b, d, n) VALUES (2, (SELECT b FROM sv WHERE id = 1), (SELECT d FROM sv WHERE id = 1) + 1, length((SELECT b FROM sv WHERE id = 1)))",
    "INSERT INTO w1 (id) VALUES (3)",
    "UPDATE w1 SET b = substr((SELECT b FROM sv WHERE id = 1), 2, 1), d = (SELECT d FROM sv WHERE id = 1) - 1, n = array_length((SELECT ar FROM sv WHERE id = 1), 1) WHERE id = 3",
    "CREATE TABLE w2 AS SELECT (SELECT b FROM sv WHERE id = 1) AS b, (SELECT u FROM sv WHERE id = 1) AS u, (SELECT ts FROM sv WHERE id = 1) AS ts, (SELECT ar FROM sv WHERE id = 1) AS ar, (SELECT jb FROM sv WHERE id = 1) AS jb, (SELECT bo FROM sv WHERE id = 1) AS bo, (SELECT d FROM sv WHERE id = 9) AS d",
];

const WRITTEN_CASES: [Case; 3] = [
    ("SELECT id, b, d, t, n FROM w1 ORDER BY id", r#"1|\x0102|NULL|vtrue|3 / 2|\x0102ff|2026-01-03|NULL|3 / 3|\x02|2026-01-01|NULL|3"#),
    ("SELECT * FROM w2", r#"\x0102ff|11111111-2222-3333-4444-555555555555|2026-01-02 03:04:05|{1,2,3}|{"a": 1}|t|NULL"#),
    ("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'w2' ORDER BY ordinal_position", "b|bytea / u|uuid / ts|timestamp without time zone / ar|ARRAY / jb|jsonb / bo|boolean / d|date"),
];

/// Written, the text of a `bytea` was cut and stored as its hex digits, and
/// `CREATE TABLE AS` made text columns.
#[tokio::test(flavor = "multi_thread")]
async fn a_subquerys_value_is_stored_with_its_type() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    run(&db, &mut s, &WRITES).await;
    check(&db, &mut s, &WRITTEN_CASES).await;
}

const WIDE: [&str; 3] = [
    "CREATE TABLE wn (id INT, w NUMERIC(60,20))",
    "INSERT INTO wn VALUES (2, 1234567890123456789012345678901234567890.5)",
    "CREATE TABLE wc AS SELECT * FROM wn",
];

const WIDE_CASES: [Case; 3] = [
    ("WITH a AS (SELECT * FROM wn) SELECT * FROM a", "2|1234567890123456789012345678901234567890.50000000000000000000"),
    ("SELECT * FROM (SELECT * FROM wn OFFSET 0) s", "2|1234567890123456789012345678901234567890.50000000000000000000"),
    ("SELECT id, w FROM wc", "2|1234567890123456789012345678901234567890.50000000000000000000"),
];

/// A value past 38 digits, alone in its column, goes through a relation the
/// statement makes.
#[tokio::test(flavor = "multi_thread")]
async fn a_lone_wide_numeric_goes_through_with() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &WIDE).await;
    check(&db, &mut s, &WIDE_CASES).await;
}

/// The same through a parent of column-only partitions, and `_all`.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread")]
async fn a_lone_wide_numeric_is_read_from_column_tables() {
    let db = db().await;
    let mut s = session(&db);
    let writes = [
        "CREATE TABLE b8 (id INT, w NUMERIC(60,20)) PARTITION BY RANGE (id) USING column_only",
        "CREATE TABLE b8a PARTITION OF b8 FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE b8b PARTITION OF b8 FOR VALUES FROM (2) TO (20)",
        "INSERT INTO b8 VALUES (1, 1234567890123456789012345678901234567890.5), (2, 1)",
        "CREATE SETTLING TABLE sw (id INT PRIMARY KEY, w NUMERIC(60,20)) SETTLE WHEN (id < 5)",
        "INSERT INTO sw VALUES (1, 1234567890123456789012345678901234567890.5), (9, 1)",
        "SETTLE TABLE sw",
    ];
    run(&db, &mut s, &writes).await;
    let wide = "1234567890123456789012345678901234567890.50000000000000000000";
    for (sql, want) in [
        ("SELECT id, w FROM b8 ORDER BY id", format!("1|{wide} / 2|1.00000000000000000000")),
        ("SELECT w FROM b8 WHERE id = 1", wide.to_string()),
        ("SELECT id, w FROM sw_all ORDER BY id", format!("1|{wide} / 9|1.00000000000000000000")),
        ("SELECT count(*) FROM b8a WHERE id = 1 AND w > 1", "1".to_string()),
        ("SELECT w FROM b8a WHERE id = 1 UNION ALL SELECT w FROM b8b WHERE id = 7", wide.to_string()),
    ] {
        assert_eq!(q(&db, &mut s, sql).await.map(shown), Ok(want), "{sql}");
    }
    // A write that reads one, by a condition on its key.
    run(&db, &mut s, &["CREATE TABLE b9 (id INT, w NUMERIC(60,20))", "INSERT INTO b9 SELECT id, w FROM b8 WHERE id = 1"]).await;
    assert_eq!(q(&db, &mut s, "SELECT id, w FROM b9").await.map(shown), Ok(format!("1|{wide}")));
    // A column the table has not is named, and not a refusal of the engine.
    let e = q(&db, &mut s, "WITH x AS (SELECT nosuch FROM b8a) SELECT * FROM x").await.expect_err("no such column");
    assert!(e.contains("nosuch") && !e.contains("column-only"), "{e}");
}

/// A correlated aggregate keyed on a date or a timestamp is one grouped
/// query, as one keyed on an integer is: it read the table once for each
/// date. A `timestamp` against a `timestamptz` still runs for each.
#[tokio::test(flavor = "multi_thread")]
async fn a_date_key_is_asked_once_for_every_outer_row() {
    use crate::core::rql::lateral::test_hooks::take_batched;
    const A: &str = "odate";
    let db = db().await;
    let mut s = session(&db);
    let writes = [
        "CREATE TABLE dk (id INT PRIMARY KEY, da DATE, ts TIMESTAMP, tz TIMESTAMPTZ, v INT)",
        "INSERT INTO dk VALUES (1, '2026-01-01', '2026-01-01 10:00', '2026-01-01 10:00+00', 5), \
         (2, '2026-01-01', '2026-01-01 10:00', '2026-01-01 10:00+00', 7), \
         (3, '2026-01-02', '2026-01-02 10:00', '2026-01-02 10:00+00', 1), (4, NULL, NULL, NULL, 9), \
         (5, '2026-02-03', '2026-02-03 00:00', '2026-02-03 00:00+00', 2)",
    ];
    run(&db, &mut s, &writes).await;
    let counted = "1|2 / 2|2 / 3|1 / 4|0 / 5|1";
    for (item, want, grouped) in [
        ("sum(g.v) FROM dk g WHERE g.da = odate.da AND g.id <> 2", "1|5 / 2|5 / 3|1 / 4|NULL / 5|2", 1),
        ("count(*) FROM dk g WHERE g.ts = odate.ts", counted, 1),
        ("count(*) FROM dk g WHERE g.tz = odate.tz", counted, 1),
        ("count(*) FROM dk g WHERE g.ts = odate.tz", counted, 0),
    ] {
        for zone in ["UTC", "America/New_York"] {
            // (The two kinds are equal in UTC only.)
            if grouped == 0 && zone != "UTC" {
                continue;
            }
            ok(&db, &mut s, &format!("SET timezone = '{zone}'")).await;
            take_batched(A);
            let sql = format!("SELECT {A}.id, (SELECT {item}) FROM dk {A} ORDER BY {A}.id");
            assert_eq!(q(&db, &mut s, &sql).await.map(shown).as_deref(), Ok(want), "{zone}: {sql}");
            assert_eq!(take_batched(A), grouped, "{zone}: {sql}");
        }
    }
    ok(&db, &mut s, "SET timezone = 'UTC'").await;
    let sql = "SELECT id FROM dk f WHERE NOT EXISTS (SELECT 1 FROM dk g WHERE g.da = f.da AND g.id <> f.id \
               AND date_trunc('month', g.ts) = '2026-01-01') ORDER BY id";
    assert_eq!(q(&db, &mut s, sql).await.map(shown).as_deref(), Ok("3 / 4 / 5"), "{sql}");
}

/// What a client is sent, names and values: an aggregate of a `timestamp`
/// over a join was described as a `timestamptz` in a session at UTC, its
/// value with `+00`, and an expression over aggregates was `?column?`.
#[tokio::test(flavor = "multi_thread")]
async fn a_joins_aggregates_are_described_as_one_tables_are() {
    let db = db().await;
    let mut s = session(&db);
    run(&db, &mut s, &TABLES).await;
    let cases = [
        ("SELECT max(f.ts) FROM jt f JOIN jt g ON f.id = g.id", "max", "2026-02-02 03:04:05"),
        ("SELECT max(f.tz) FROM jt f JOIN jt g ON f.id = g.id", "max", "2026-02-02 03:04:05+00"),
        ("SELECT max(f.ts) AS m FROM jt f LEFT JOIN jt g ON f.id = g.id GROUP BY f.k HAVING f.k = 1", "m", "2026-02-02 03:04:05"),
        ("SELECT max(coalesce(f.ts, g.ts)) FROM jt f JOIN jt g ON f.id = g.id", "max", "2026-02-02 03:04:05"),
        ("SELECT coalesce(max(f.ts), min(g.ts)) FROM jt f JOIN jt g ON f.id = g.id", "coalesce", "2026-02-02 03:04:05"),
        ("SELECT max(f.k)::text FROM jt f JOIN jt g ON f.id = g.id", "max", "2"),
        ("SELECT count(*)::int FROM jt f JOIN jt g ON f.id = g.id", "count", "3"),
        ("SELECT upper(max(f.k)::text) FROM jt f JOIN jt g ON f.id = g.id", "upper", "2"),
        ("SELECT CASE WHEN max(f.k) > 0 THEN 1 END FROM jt f JOIN jt g ON f.id = g.id", "case", "1"),
        ("SELECT max(f.k) + 1 FROM jt f JOIN jt g ON f.id = g.id", "?column?", "3"),
    ];
    let mut wrong = Vec::new();
    for (sql, name, value) in cases {
        let (names, rows) = super::correlated_subquery_tests::pg_named(&db, &mut s, sql).await;
        if names != [name] || rows != [[Some(value.to_string())]] {
            wrong.push(format!("{sql}\n  got {names:?} {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const HAVING_TABLES: [&str; 2] = [
    "CREATE TABLE hx (id INT, k INT, t TEXT, bo BOOL, u UUID, n NUMERIC(10,2), ts TIMESTAMP, c CHAR(4), a INT, d DATE, js JSONB){using}",
    r#"INSERT INTO hx VALUES (1, 1, 'a', true, '11111111-2222-3333-4444-555555555555', 1.50, '2026-01-01 10:00', 'ab', 10, '2026-01-01', '{"a":1}'), (2, 1, 'a', true, '11111111-2222-3333-4444-555555555555', 1.50, '2026-01-01 10:00', 'ab', 20, '2026-01-01', '{"a":1}'), (3, 2, 'b', false, NULL, 2, '2026-01-02', 'cd', 5, '2026-01-02', NULL), (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"#,
];

/// `max(f.a)` of the groups of a self-join: the keys, the HAVING, the rows.
const HAVING_CASES: [(&str, &str, &str); 25] = [
    ("f.k", "f.k = 1", "20"),
    ("f.k", "f.k = 1 AND count(*) > 1", "20"),
    ("f.k", "f.k = 2 OR count(*) > 1", "5 / 20"),
    ("f.k", "f.k IS NULL", "NULL"),
    ("f.k", "f.k IS NOT NULL AND f.k IN (1, 2)", "5 / 20"),
    ("f.k", "f.k BETWEEN 2 AND 3", "5"),
    ("f.k", "f.k = (SELECT 1)", "20"),
    ("f.k", "(f.k = 1) IS TRUE", "20"),
    ("f.k", "1 = 0", ""),
    ("f.bo", "f.bo", "20"),
    ("f.bo", "NOT f.bo", "5"),
    ("f.bo", "f.bo OR count(*) > 5", "20"),
    ("f.u", "f.u = '11111111-2222-3333-4444-555555555555'", "20"),
    ("f.n", "f.n = 1.5", "20"),
    ("f.ts", "f.ts > '2026-01-01 12:00'", "5"),
    ("f.c", "f.c = 'ab'", "20"),
    ("f.t", "f.t LIKE 'a%'", "20"),
    ("f.d", "f.d = date '2026-01-01'", "20"),
    ("f.js", r#"f.js = '{"a":1}'"#, "20"),
    ("f.k, g.t", "f.k = 1 AND g.t = 'a'", "20"),
    ("f.k + 1", "f.k + 1 = 2", "20"),
    ("upper(f.t)", "upper(f.t) = 'A' AND max(f.a) > 1", "20"),
    ("upper(f.t)", "upper(f.t) = 'B' OR max(f.a) > 100", "5"),
    ("f.k", "f.a = 1", "error"),
    ("f.k", "f.a = 1 OR count(*) > 1", "error"),
];

const HAVING_STATEMENTS: [Case; 7] = [
    ("SELECT f.k AS y, max(f.a) FROM hx f LEFT JOIN hx g ON f.id = g.id GROUP BY y HAVING f.k = 1", "1|20"),
    ("SELECT f.k + 1 AS y, max(f.a) FROM hx f LEFT JOIN hx g ON f.id = g.id GROUP BY 1 HAVING f.k + 1 = 2", "2|20"),
    // The rows an outer join fills with NULL are of the NULL group.
    ("SELECT max(g.a) FROM hx f RIGHT JOIN hx g ON f.k = g.id GROUP BY f.k HAVING f.k IS NULL", "5"),
    ("SELECT max(g.a) FROM hx f RIGHT JOIN hx g ON f.k = g.id WHERE g.id < 4 OR g.id = 9 GROUP BY f.k HAVING f.k IS NULL", "5"),
    ("SELECT f.k, sum(g.a) FROM hx f JOIN hx g ON f.k = g.k GROUP BY f.k HAVING sum(g.a) > f.k * 20 ORDER BY 1", "1|60"),
    ("SELECT count(*) FROM hx f JOIN hx g USING (k) GROUP BY k HAVING k = 1", "4"),
    ("SELECT max(f.a) FROM hx f, hx g WHERE f.id = g.id GROUP BY f.k HAVING f.k = 1", "20"),
];

/// A join's HAVING reads its grouping keys, as one table's does: it was
/// refused unless every term tested an aggregate alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_joins_having_reads_its_grouping_keys() {
    let kinds: &[&str] = if cfg!(feature = "columnar") { &["", " USING columnar"] } else { &[""] };
    for using in kinds {
        let db = db().await;
        let mut s = session(&db);
        for sql in HAVING_TABLES {
            ok(&db, &mut s, &sql.replace("{using}", using)).await;
        }
        let mut wrong = Vec::new();
        for (keys, having, want) in HAVING_CASES {
            let sql = format!("SELECT max(f.a) FROM hx f LEFT JOIN hx g ON f.id = g.id GROUP BY {keys} HAVING {having} ORDER BY 1");
            let got = match q(&db, &mut s, &sql).await {
                Ok(rows) => shown(rows),
                Err(e) if e.contains("must appear in the GROUP BY clause") => "error".to_string(),
                Err(e) => format!("error: {}", e.replace('\0', " ")),
            };
            if got != want {
                wrong.push(format!("{using}: {sql}\n  got  {got}\n  want {want}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        check(&db, &mut s, &HAVING_STATEMENTS).await;
    }
}
