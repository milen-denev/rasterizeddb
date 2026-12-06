//! pgvector's arithmetic and aggregates over `vector`: `+`, `-` and `*`
//! element by element, `sum` and `avg`. `sum` and `avg` over a vector
//! answered NULL, and the operators were "needs numeric operands".

use super::feature_round_tests::{column, db, ok, q};
use super::owner_tests::session;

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

/// pgvector's `halfvec`: two bytes an element, the same operators, casts
/// to and from `vector`, and an approximate index over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn halfvec_stores_halves_and_measures_like_a_vector() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE h (id INT PRIMARY KEY, e halfvec(3))").await;
    ok(&db, &mut s, "INSERT INTO h VALUES (1, '[1,2,3]'), (2, '[0.1,5,6]'), (3, NULL)").await;
    let one = async |s: &mut _, sql: &str| column(&ok(&db, s, sql).await);
    // Kept at half precision, printed as pgvector prints it.
    assert_eq!(one(&mut s, "SELECT e FROM h WHERE id = 2").await, ["[0.099975586,5,6]"]);
    assert_eq!(one(&mut s, "SELECT e <-> '[1,2,4]' FROM h WHERE id = 1").await, ["1"]);
    assert_eq!(one(&mut s, "SELECT id FROM h WHERE e IS NOT NULL ORDER BY e <-> '[0,5,6]' LIMIT 1").await, ["2"]);
    assert_eq!(one(&mut s, "SELECT vector_dims(e) FROM h WHERE id = 1").await, ["3"]);
    assert_eq!(one(&mut s, "SELECT e + e FROM h WHERE id = 1").await, ["[2,4,6]"]);
    assert_eq!(one(&mut s, "SELECT avg(e) FROM h").await, ["[0.5498047,3.5,4.5]"], "avg(halfvec) is a halfvec");
    // To and from `vector`.
    assert_eq!(one(&mut s, "SELECT '[0.1,2]'::vector::halfvec").await, ["[0.099975586,2]"]);
    assert_eq!(one(&mut s, "SELECT e::vector FROM h WHERE id = 1").await, ["[1,2,3]"]);
    // The width check and the range check.
    assert!(q(&db, &mut s, "INSERT INTO h VALUES (4, '[1,2]')").await.is_err(), "two dimensions in halfvec(3)");
    assert!(q(&db, &mut s, "INSERT INTO h VALUES (4, '[1,2,70000]')").await.is_err(), "past a half's range");
    let e = q(&db, &mut s, "SELECT '[70000]'::halfvec").await.expect_err("refused");
    assert!(e.contains("out of range for type halfvec"), "{e}");
    let e = q(&db, &mut s, "INSERT INTO h VALUES (5, '[1,2,70000]')").await.expect_err("refused");
    assert!(e.contains("out of range for type halfvec"), "{e}");
    // The catalogue names the type.
    assert_eq!(one(&mut s, "SELECT typname FROM pg_type WHERE oid = 8492").await, ["halfvec"]);
    // An approximate index over the column answers as the scan does.
    ok(&db, &mut s, "CREATE INDEX h_ann ON h USING hnsw (e halfvec_l2_ops)").await;
    super::vector_filter_tests::wait_for_index(&db, "h").await;
    assert_eq!(one(&mut s, "SELECT id FROM h ORDER BY e <-> '[0,5,6]' LIMIT 2").await, ["2", "1"]);
}

/// pgvector's `sparsevec`: only the elements that are not zero, with the
/// four distances, casts to and from `vector`, and its refusals.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparsevec_keeps_what_is_not_zero_and_measures_exactly() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sp (id INT PRIMARY KEY, e sparsevec(30522))").await;
    ok(&db, &mut s, "INSERT INTO sp VALUES (1, '{1:1,30522:2}/30522'), (2, '{5:3,1:0.5}/30522'), (3, NULL)").await;
    let one = async |s: &mut _, sql: &str| column(&ok(&db, s, sql).await);
    assert_eq!(one(&mut s, "SELECT e FROM sp WHERE id = 2").await, ["{1:0.5,5:3}/30522"]);
    assert_eq!(one(&mut s, "SELECT vector_dims(e) FROM sp WHERE id = 1").await, ["30522"]);
    assert_eq!(one(&mut s, "SELECT e <#> '{5:1}/30522' FROM sp WHERE id = 2").await, ["-3"]);
    assert_eq!(one(&mut s, "SELECT e <-> '{1:1}/30522' FROM sp WHERE id = 1").await, ["2"]);
    assert_eq!(one(&mut s, "SELECT e <+> '{}/30522' FROM sp WHERE id = 2").await, ["3.5"]);
    assert_eq!(one(&mut s, "SELECT id FROM sp WHERE e IS NOT NULL ORDER BY e <=> '{5:1}/30522' LIMIT 1").await, ["2"]);
    assert_eq!(one(&mut s, "SELECT inner_product(e, e) FROM sp WHERE id = 1").await, ["5"]);
    // To and from `vector`.
    assert_eq!(one(&mut s, "SELECT '[0,2,0,1.5]'::vector::sparsevec").await, ["{2:2,4:1.5}/4"]);
    assert_eq!(one(&mut s, "SELECT '{2:2}/3'::sparsevec::vector").await, ["[0,2,0]"]);
    // Its refusals.
    let refused = async |s: &mut _, sql: &str| q(&db, s, sql).await.expect_err(sql);
    assert!(refused(&mut s, "INSERT INTO sp VALUES (4, '{1:1}/3')").await.contains("violates check constraint"));
    assert!(refused(&mut s, "SELECT '{1:1,1:2}/3'::sparsevec").await.contains("duplicates"));
    assert!(refused(&mut s, "SELECT '{4:1}/3'::sparsevec").await.contains("index out of bounds"));
    assert!(refused(&mut s, "SELECT e <-> '{1:1}/5' FROM sp WHERE id = 1").await.contains("different sparsevec dimensions"));
    assert!(refused(&mut s, "SELECT e + e FROM sp").await.contains("operator does not exist: sparsevec + sparsevec"));
    assert!(refused(&mut s, "SELECT sum(e) FROM sp").await.contains("function sum(sparsevec) does not exist"));
    assert!(refused(&mut s, "SELECT e::vector FROM sp WHERE id = 1").await.contains("more than 16000 dimensions"));
    assert_eq!(one(&mut s, "SELECT typname FROM pg_type WHERE oid = 8494").await, ["sparsevec"]);
    assert!(refused(&mut s, "CREATE INDEX ON sp USING hnsw (e sparsevec_l2_ops)").await.contains("sparsevec column is not supported yet"));
}
