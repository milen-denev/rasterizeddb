//! Three answers PostgreSQL gives that were wrong or refused: a HAVING term
//! over a grouping expression, a WITH item over a columnar table read by the
//! row executor outside a block, and a product on a column-only table that
//! needs more than 38 digits with its places.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};

fn texts(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn having_reads_a_grouping_expression() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gh (id int, x numeric)").await;
    ok(&db, &mut s, "INSERT INTO gh SELECT i, i * 1.25 - 40 FROM generate_series(1, 60) i").await;
    for (q, want) in [
        ("SELECT id % 3 AS k, count(*) FROM gh GROUP BY id % 3 HAVING id % 3 > 0 ORDER BY 1", vec!["1|20", "2|20"]),
        ("SELECT id % 3 AS k, count(*) FROM gh GROUP BY 1 HAVING id % 3 = 1 ORDER BY 1", vec!["1|20"]),
        ("SELECT id % 3 AS k, count(*) FROM gh GROUP BY k HAVING (id % 3) * 2 = 2 ORDER BY 1", vec!["1|20"]),
        ("SELECT id % 3 AS k, sum(id) FROM gh GROUP BY id % 3 HAVING sum(id) > 600 AND id % 3 <> 2 ORDER BY 1", vec!["0|630"]),
        ("SELECT lower(id::text) AS k FROM gh GROUP BY lower(id::text) HAVING lower(id::text) = '7'", vec!["7"]),
        ("SELECT x * 2 AS v, count(*) FROM gh GROUP BY 1 HAVING x * 2 > 3 ORDER BY 1 LIMIT 2", vec!["5.00|1", "7.50|1"]),
        // Beside an aggregate, where the term cannot be asked of the rows.
        ("SELECT id % 3 AS k, count(*) FROM gh GROUP BY id % 3 HAVING id % 3 = 2 OR sum(id) > 1000 ORDER BY 1", vec!["2|20"]),
    ] {
        assert_eq!(texts(pg_rows(&db, &mut s, q).await), want, "{q}");
    }
    // A term reading a column outside the grouping is still refused.
    for q in [
        "SELECT id % 3 AS k, count(*) FROM gh GROUP BY id % 3 HAVING id > 5",
        "SELECT id % 3 AS k, count(*) FROM gh GROUP BY id % 3 HAVING (id % 3) + id > 5",
        "SELECT id % 3 AS k, count(*) FROM gh GROUP BY id % 3 HAVING pid % 3 > 0",
        "SELECT id % 3 AS k, count(*) FROM gh GROUP BY id % 3 HAVING id % 3 = 1 OR x = 5",
        "SELECT id, count(*) FROM gh GROUP BY id HAVING id = 1 OR x = 5",
        "SELECT id, count(*) FROM gh GROUP BY id HAVING count(*) > 5 OR x = 5",
    ] {
        let e = send(&db, &mut s, q).await.expect_err(q);
        assert!(e.contains("must appear in the GROUP BY clause") || e.contains("does not exist"), "{q}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_with_item_over_a_columnar_table_keeps_its_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wcc (x numeric) USING columnar").await;
    ok(&db, &mut s, "INSERT INTO wcc VALUES (1.50), (2.25)").await;
    // pg_typeof sends the statement to the row executor, after the engine
    // took a snapshot and gave the statement up.
    for q in [
        "WITH a AS (SELECT x FROM wcc) SELECT x, pg_typeof(x) FROM a ORDER BY x",
        "WITH a AS (SELECT x FROM wcc), t AS (SELECT x FROM a) SELECT x, pg_typeof(x) FROM t ORDER BY x",
    ] {
        assert_eq!(texts(pg_rows(&db, &mut s, q).await), ["1.50|numeric", "2.25|numeric"], "{q}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_product_keeps_its_places() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cop (id int, d numeric(12,4)) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO cop SELECT i, i * 0.5 FROM generate_series(1, 5) i").await;
    // PostgreSQL 18: every place of the factors, past 38 digits.
    for (q, want) in [
        ("SELECT sum(d) * 1e33 FROM cop", "7500000000000000000000000000000000.0000"),
        ("SELECT sum(d) * 1e35 FROM cop", "750000000000000000000000000000000000.0000"),
        ("SELECT d * 1e35 FROM cop WHERE id = 1", "50000000000000000000000000000000000.0000"),
    ] {
        assert_eq!(texts(pg_rows(&db, &mut s, q).await), [want], "{q}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn to_char_shows_scientific_notation() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    // PostgreSQL 18's answers, bracketed for the leading space.
    for (expr, want) in [
        ("to_char(exp(100.0), '9.99EEEE')", "[ 2.69e+43]"),
        ("to_char(12345.678::numeric, '9.999EEEE')", "[ 1.235e+04]"),
        ("to_char(0.000123, '99.9EEEE')", "[ 1.2e-04]"),
        ("to_char(-1.5, '9.9EEEE')", "[-1.5e+00]"),
        ("to_char(0, '9.99EEEE')", "[ 0.00e+00]"),
        ("to_char(1e100::float8, '9.99EEEE')", "[ 1.00e+100]"),
        ("to_char(123::int, '9EEEE')", "[ 1e+02]"),
        ("to_char(9.99, '9.9EEEE')", "[ 10.0e+00]"),
        ("to_char(-0.000123::float8, '0.99EEEE')", "[-1.23e-04]"),
    ] {
        let q = format!("SELECT '[' || {expr} || ']'");
        assert_eq!(texts(pg_rows(&db, &mut s, &q).await), [want], "{expr}");
    }
    for (expr, says) in [("to_char(123, 'FM9.99EEEE')", "incompatible"), ("to_char(1.5, '9.99EEEE PR')", "last pattern")] {
        let e = send(&db, &mut s, &format!("SELECT {expr}")).await.expect_err(expr);
        assert!(e.contains(says), "{expr}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_numeric_past_38_digits_stores_them() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dn (a numeric(60,10))").await;
    ok(&db, &mut s, "INSERT INTO dn VALUES (1.5), (1234567890123456789012345678.5)").await;
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT a FROM dn ORDER BY a").await), ["1.5000000000", "1234567890123456789012345678.5000000000"]);
    // Past 38 digits too: the column keeps each value at its own scale.
    ok(&db, &mut s, "INSERT INTO dn VALUES (12345678901234567890123456789012345678901234.5678901234)").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT max(a) FROM dn").await),
        ["12345678901234567890123456789012345678901234.5678901234"]
    );
}
