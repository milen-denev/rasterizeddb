//! pgvector's arithmetic and aggregates over `vector`: `+`, `-` and `*`
//! element by element, `sum` and `avg`. `sum` and `avg` over a vector
//! answered NULL, and the operators were "needs numeric operands".

use super::feature_round_tests::{column, db, ok, q};
use super::owner_tests::session;
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vectors_add_subtract_and_multiply_element_by_element() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE v (id INT PRIMARY KEY, e vector(3))").await;
    ok(&db, &mut s, "INSERT INTO v VALUES (1, '[1,2,3]'), (2, '[4,5,6]')").await;
    let one = async |s: &mut _, sql: &str| column(&ok(&db, s, sql).await);
    assert_eq!(one(&mut s, "SELECT e + '[1,1,1]' FROM v ORDER BY id").await, ["[2,3,4]", "[5,6,7]"]);
    assert_eq!(one(&mut s, "SELECT e - '[1,1,1]'::vector FROM v ORDER BY id").await, ["[0,1,2]", "[3,4,5]"]);
    assert_eq!(one(&mut s, "SELECT e * e FROM v ORDER BY id").await, ["[1,4,9]", "[16,25,36]"]);
    assert_eq!(one(&mut s, "SELECT '[1,2]'::vector + '[3,4]'::vector").await, ["[4,6]"]);
    assert_eq!(one(&mut s, "SELECT id FROM v WHERE e + '[1,1,1]' = '[2,3,4]'").await, ["1"]);
    assert_eq!(one(&mut s, "SELECT id FROM v ORDER BY (e - '[4,5,6]') <-> '[0,0,0]' LIMIT 1").await, ["2"]);
    // The result is a vector: stored back into a vector column.
    ok(&db, &mut s, "UPDATE v SET e = e + '[10,10,10]' WHERE id = 1").await;
    assert_eq!(one(&mut s, "SELECT e FROM v WHERE id = 1").await, ["[11,12,13]"]);
    // pgvector's refusals.
    let err = |r: Result<_, String>| r.expect_err("refused");
    assert!(err(q(&db, &mut s, "SELECT e + '[1,2]' FROM v").await).contains("different vector dimensions 3 and 2"));
    assert!(err(q(&db, &mut s, "SELECT e * 2 FROM v").await).contains("operator does not exist: vector * integer"));
    assert!(err(q(&db, &mut s, "SELECT e / e FROM v").await).contains("operator does not exist"));
    assert!(err(q(&db, &mut s, "SELECT '[3e38]'::vector + '[3e38]'::vector").await).contains("overflow"));
    // NULL beside a vector is NULL.
    assert_eq!(ok(&db, &mut s, "SELECT e + NULL FROM v WHERE id = 2").await, vec![vec![None]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sum_and_avg_of_vectors_are_vectors() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE v (id INT PRIMARY KEY, g INT, e vector(3))").await;
    ok(&db, &mut s, "INSERT INTO v VALUES (1, 0, '[1,2,3]'), (2, 1, '[4,5,6]'), (3, 1, '[7,8,9]'), (4, 1, NULL)").await;
    let row = |r: Vec<Vec<Option<String>>>| r.into_iter().map(|r| r.into_iter().map(|c| c.unwrap_or("NULL".into())).collect::<Vec<_>>()).collect::<Vec<_>>();
    assert_eq!(row(ok(&db, &mut s, "SELECT sum(e), avg(e) FROM v").await), [["[12,15,18]", "[4,5,6]"]]);
    assert_eq!(
        row(ok(&db, &mut s, "SELECT g, avg(e) FROM v GROUP BY g ORDER BY g").await),
        [["0", "[1,2,3]"], ["1", "[5.5,6.5,7.5]"]]
    );
    // Over no rows: NULL, as every sum.
    assert_eq!(row(ok(&db, &mut s, "SELECT sum(e), avg(e) FROM v WHERE id > 9").await), [["NULL", "NULL"]]);
    // Vectors of two widths are pgvector's error, not a sum of the first.
    let mixed = "SELECT avg(e) FROM (SELECT e FROM v UNION ALL SELECT '[1,2]'::vector) x";
    assert!(q(&db, &mut s, mixed).await.expect_err("refused").contains("expected 3 dimensions, not 2"));
    // A centroid is a vector a distance takes.
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM v WHERE e IS NOT NULL ORDER BY e <-> (SELECT avg(e) FROM v) LIMIT 1").await), ["2"]);
}
