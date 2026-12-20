//! NUMERIC values past 38 digits or places (`core::rql::wide_numeric`):
//! computed as PostgreSQL computes them, and stored in an unconstrained
//! column, whose seventeen-byte slot then points at the value in its row's
//! tail (`row_pointer::WIDE_NUMERIC_ESCAPE`). Expected answers are
//! PostgreSQL 18's.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};
use super::*;

const BIG: &str = "123456789012345678901234567890123456789012345.6789";
const EXP_M83: &str = "0.0000000000000000000000000000000000008985825944049381";

fn texts(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
        .collect()
}

/// Every way a value reaches a row stores it whole: a written number, a
/// computed one, `INSERT … SELECT`, `UPDATE`, `CREATE TABLE AS`; and it is
/// read, compared, ordered and summed as the number it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_past_38_digits_is_stored_whole() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE w (id int, v numeric, t text)").await;
    ok(&db, &mut s, &format!("INSERT INTO w VALUES (1, {BIG}, 'a'), (2, 1.5, 'b'), (3, exp(-83.0), 'c'), (4, NULL, 'd')")).await;
    ok(&db, &mut s, "INSERT INTO w SELECT 5, 1e-50, 'e'").await;
    ok(&db, &mut s, "INSERT INTO w VALUES (6, -1e50, 'f')").await;
    // A row whose value grows past 38 digits, and one whose text grows
    // beside a value already in its tail.
    ok(&db, &mut s, "UPDATE w SET v = v * 1e40 WHERE id = 2").await;
    ok(&db, &mut s, "UPDATE w SET t = 'a much longer text than before' WHERE id = 1").await;
    let rows = texts(pg_rows(&db, &mut s, "SELECT id, v, t FROM w ORDER BY id").await);
    assert_eq!(
        rows,
        vec![
            format!("1|{BIG}|a much longer text than before"),
            "2|15000000000000000000000000000000000000000.0|b".to_string(),
            format!("3|{EXP_M83}|c"),
            "4|NULL|d".to_string(),
            "5|0.00000000000000000000000000000000000000000000000001|e".to_string(),
            "6|-100000000000000000000000000000000000000000000000000|f".to_string(),
        ]
    );
    let order = texts(pg_rows(&db, &mut s, "SELECT id FROM w WHERE v IS NOT NULL ORDER BY v DESC").await);
    assert_eq!(order, ["1", "2", "3", "5", "6"]);
    let eq = texts(pg_rows(&db, &mut s, &format!("SELECT id FROM w WHERE v = {BIG}")).await);
    assert_eq!(eq, ["1"]);
    let agg = texts(pg_rows(&db, &mut s, "SELECT min(v), max(v), count(v) FROM w").await);
    assert_eq!(agg, [format!("-100000000000000000000000000000000000000000000000000|{BIG}|5")]);
    ok(&db, &mut s, "CREATE TABLE w2 AS SELECT id, v FROM w WHERE id IN (1, 3)").await;
    let copied = texts(pg_rows(&db, &mut s, "SELECT id, v FROM w2 ORDER BY id").await);
    assert_eq!(copied, [format!("1|{BIG}"), format!("3|{EXP_M83}")]);
    // Back to a value that fits: the slot holds it again.
    ok(&db, &mut s, "UPDATE w SET v = 7 WHERE id = 1").await;
    let seven = texts(pg_rows(&db, &mut s, "SELECT v FROM w WHERE id = 1").await);
    assert_eq!(seven, ["7"]);
    ok(&db, &mut s, "DELETE FROM w WHERE id = 6").await;
    let left = texts(pg_rows(&db, &mut s, "SELECT count(*), sum(v) > 1e40 FROM w").await);
    assert_eq!(left, ["5|t"]);
}

/// A declared scale still rounds a wide result into the column, and a
/// columnar table, whose row groups keep 38 digits, refuses one.
#[tokio::test(flavor = "multi_thread")]
async fn declared_scales_round_and_columnar_tables_refuse() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE d (v numeric(20,4))").await;
    ok(&db, &mut s, "INSERT INTO d VALUES (exp(-83.0)), (exp(10.0))").await;
    let rows = texts(pg_rows(&db, &mut s, "SELECT v FROM d ORDER BY v").await);
    assert_eq!(rows, ["0.0000", "22026.4658"]);
    #[cfg(feature = "columnar")]
    for using in ["columnar", "column_only"] {
        ok(&db, &mut s, &format!("CREATE TABLE c_{using} (v numeric) USING {using}")).await;
        let e = send(&db, &mut s, &format!("INSERT INTO c_{using} VALUES (1e60)")).await.expect_err(using);
        assert!(e.contains("more than 38 digits") && e.contains("columnar"), "{using}: {e}");
        ok(&db, &mut s, &format!("INSERT INTO c_{using} VALUES (1.5)")).await;
    }
}

/// An index finds a row whose value is past 38 digits (an ordered key cannot
/// hold one, so the row is a candidate of every lookup), and a unique
/// constraint holds equal such values equal whatever their display scale.
#[tokio::test(flavor = "multi_thread")]
async fn indexes_and_unique_constraints_see_wide_values() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE i (id int, v numeric)").await;
    ok(&db, &mut s, "CREATE INDEX i_v ON i (v)").await;
    ok(&db, &mut s, &format!("INSERT INTO i VALUES (1, {BIG}), (2, 2.5), (3, 1e60)")).await;
    let found = texts(pg_rows(&db, &mut s, &format!("SELECT id FROM i WHERE v = {BIG}")).await);
    assert_eq!(found, ["1"]);
    let range = texts(pg_rows(&db, &mut s, "SELECT id FROM i WHERE v > 1e50 ORDER BY id").await);
    assert_eq!(range, ["3"]);
    let small = texts(pg_rows(&db, &mut s, "SELECT id FROM i WHERE v = 2.5").await);
    assert_eq!(small, ["2"]);
    ok(&db, &mut s, "CREATE TABLE u (v numeric UNIQUE)").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1e40)").await;
    let e = send(&db, &mut s, "INSERT INTO u VALUES (10000000000000000000000000000000000000000.00)").await.expect_err("duplicate");
    assert!(e.contains("duplicate") || e.contains("unique"), "{e}");
    ok(&db, &mut s, "INSERT INTO u VALUES (1e40 + 1)").await;
}
