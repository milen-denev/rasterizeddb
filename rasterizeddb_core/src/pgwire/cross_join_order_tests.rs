//! The statement that ran at 100% CPU without end on a production catalogue
//! (2026-12-06), over pgwire as written: CTEs, then `brands CROSS JOIN
//! featurevalues` before the inner joins that narrow `featurevalues`
//! (`rql::join::execution_order` defers the cross join). PostgreSQL's
//! answer, at a size where the old order (brands × every value, then the
//! joins) costs far more than the new.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, session};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_production_cross_join_statement_answers_over_pgwire() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE products (id BIGINT PRIMARY KEY, kind BIGINT NOT NULL)",
        "CREATE TABLE features (id BIGINT PRIMARY KEY, name TEXT NOT NULL)",
        "CREATE TABLE \"denevcloud.erp.featurevalues\" (id BIGINT PRIMARY KEY, productid BIGINT NOT NULL, featureid BIGINT NOT NULL, val TEXT)",
        "INSERT INTO features (id, name) VALUES (10, 'Compatible Brand'), (20, 'Compatible Model'), (30, 'Colour')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    // 400 products, 4 values each; the first 40 are eligible (kind 0). Two
    // brands; the eligible products' models name them.
    let products: Vec<String> = (0..400).map(|p| format!("({p}, {})", (p >= 40) as i64)).collect();
    ok(&db, &mut s, &format!("INSERT INTO products (id, kind) VALUES {}", products.join(", "))).await;
    let mut values = Vec::new();
    for p in 0..400i64 {
        let brand = if p % 2 == 0 { "Acme" } else { "Zeta" };
        values.push(format!("({}, {p}, 10, '{brand}')", p * 4));
        values.push(format!("({}, {p}, 20, '{brand}-{p}')", p * 4 + 1));
        values.push(format!("({}, {p}, 30, 'c{}')", p * 4 + 2, p % 7));
        values.push(format!("({}, {p}, 30, 'd{}')", p * 4 + 3, p % 5));
    }
    for chunk in values.chunks(400) {
        ok(&db, &mut s, &format!("INSERT INTO \"denevcloud.erp.featurevalues\" (id, productid, featureid, val) VALUES {}", chunk.join(", "))).await;
    }
    let sql = "WITH eligible AS (SELECT id FROM products WHERE kind = 0), \
               brands AS (SELECT DISTINCT f.val AS brand FROM \"denevcloud.erp.featurevalues\" f \
                          JOIN features t ON t.id = f.featureid JOIN eligible e ON e.id = f.productid \
                          WHERE t.name = 'Compatible Brand') \
               SELECT b.brand, count(DISTINCT m.val) FROM brands b CROSS JOIN \"denevcloud.erp.featurevalues\" m \
               JOIN features mt ON mt.id = m.featureid JOIN eligible e ON e.id = m.productid \
               WHERE mt.name = 'Compatible Model' \
               AND EXISTS (SELECT 1 FROM \"denevcloud.erp.featurevalues\" x \
                           WHERE x.productid = m.productid AND x.featureid = 10 AND x.val = b.brand) \
               GROUP BY b.brand ORDER BY b.brand";
    let started = std::time::Instant::now();
    let got = pg_rows(&db, &mut s, sql).await;
    let want = vec![
        vec![Some("Acme".to_string()), Some("20".to_string())],
        vec![Some("Zeta".to_string()), Some("20".to_string())],
    ];
    assert_eq!(got, want);
    // A generous bound: debug build, shared machine. The old order took
    // brands × 1600 values through two joins and an EXISTS per pair.
    assert!(started.elapsed() < std::time::Duration::from_secs(30), "took {:?}", started.elapsed());
}
