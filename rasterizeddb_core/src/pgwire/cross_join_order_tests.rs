//! The statement that ran at 100% CPU without end on a production catalogue
//! (2026-12-06), over pgwire as written: CTEs, then `brands CROSS JOIN
//! featurevalues` before the inner joins that narrow `featurevalues`
//! (`rql::join::execution_order` defers the cross join). PostgreSQL's
//! answer, at a size where the old order (brands × every value, then the
//! joins) costs far more than the new.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, session};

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

/// TPC-H Q7's shape: an `OR` over two nations' names implies a filter of each
/// nation alone (`join::implied_by_disjuncts`), and the answer is the `OR`'s.
/// A branch with no term of one relation implies nothing of it; a NULL name
/// is in no branch's `=`; the null-supplying side of a `LEFT JOIN` takes no
/// implied filter (its padded row must still reach the `OR`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_or_over_two_relations_answers_as_written() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let names: [Option<&str>; 6] = [Some("A"), Some("B"), Some("C"), None, Some("A"), Some("B")];
    let lit = |n: Option<&str>| n.map_or("NULL".to_string(), |n| format!("'{n}'"));
    for sql in [
        "CREATE TABLE xs_n (nk BIGINT PRIMARY KEY, name TEXT)".to_string(),
        "CREATE TABLE xs_s (sk BIGINT PRIMARY KEY, nk BIGINT)".to_string(),
        "CREATE TABLE xs_c (ck BIGINT PRIMARY KEY, nk BIGINT)".to_string(),
        "CREATE TABLE xs_o (ok BIGINT PRIMARY KEY, ck BIGINT, sk BIGINT, v BIGINT)".to_string(),
        format!(
            "INSERT INTO xs_n VALUES {}",
            names.iter().enumerate().map(|(i, n)| format!("({i}, {})", lit(*n))).collect::<Vec<_>>().join(", ")
        ),
        "INSERT INTO xs_s SELECT g, g % 6 FROM generate_series(0, 29) g".to_string(),
        "INSERT INTO xs_c SELECT g, (g * 5) % 6 FROM generate_series(0, 39) g".to_string(),
        "INSERT INTO xs_o SELECT g, g % 40, (g * 7) % 30, g % 10 FROM generate_series(0, 599) g".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    // By hand: (n1, n2) → sum(v).
    let mut want: std::collections::BTreeMap<(Option<&str>, Option<&str>), i64> = Default::default();
    for o in 0..600i64 {
        let (ck, sk, v) = (o % 40, (o * 7) % 30, o % 10);
        let (n1, n2) = (names[(sk % 6) as usize], names[((ck * 5) % 6) as usize]);
        let keep = (n1 == Some("A") && n2 == Some("B")) || (n1 == Some("B") && n2 == Some("A")) || (n1.is_none() && v > 5);
        if keep {
            *want.entry((n1, n2)).or_default() += v;
        }
    }
    let want: Vec<Vec<Option<String>>> = want
        .iter()
        .map(|((a, b), v)| vec![a.map(str::to_string), b.map(str::to_string), Some(v.to_string())])
        .collect();
    let sql = "SELECT n1.name, n2.name, sum(o.v) FROM xs_s, xs_o o, xs_c, xs_n n1, xs_n n2 \
               WHERE xs_s.sk = o.sk AND xs_c.ck = o.ck AND xs_s.nk = n1.nk AND xs_c.nk = n2.nk \
               AND ((n1.name = 'A' AND n2.name = 'B') OR (n1.name = 'B' AND n2.name = 'A') OR (n1.name IS NULL AND o.v > 5)) \
               GROUP BY n1.name, n2.name ORDER BY n1.name NULLS LAST, n2.name";
    let mut got = pg_rows(&db, &mut s, sql).await;
    got.sort();
    let mut want_sorted = want.clone();
    want_sorted.sort();
    assert_eq!(got, want_sorted);
    // The padded row of a LEFT JOIN reaches the OR.
    let sql = "SELECT n1.nk, n2.nk FROM xs_n n1 LEFT JOIN xs_n n2 ON n2.nk = n1.nk + 1 \
               WHERE (n1.name = 'A' AND n2.name = 'B') OR (n1.name = 'B' AND n2.name IS NULL) ORDER BY n1.nk";
    let mut want = Vec::new();
    for (i, n1) in names.iter().enumerate() {
        let n2 = names.get(i + 1);
        let padded = n2.is_none();
        let n2v = n2.copied().flatten();
        if (*n1 == Some("A") && n2v == Some("B")) || (*n1 == Some("B") && n2v.is_none()) {
            want.push(vec![Some(i.to_string()), (!padded).then(|| (i + 1).to_string())]);
        }
    }
    assert_eq!(pg_rows(&db, &mut s, sql).await, want);
}

/// A large relation with no index on its join key is read only for the
/// keys its filtered neighbour holds, as a key set (`join::key_set_edge`),
/// folded ahead of the join or not, and answers as the whole read did. NULL
/// keys pair with nothing; the preserved side of a `LEFT JOIN` is read whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_relation_is_read_for_its_neighbours_keys() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE xk_a (id BIGINT PRIMARY KEY, flag BIGINT, g BIGINT)",
        "CREATE TABLE xk_b (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)",
        "INSERT INTO xk_a SELECT g, CASE WHEN g % 10 = 0 THEN 1 ELSE 0 END, g % 3 FROM generate_series(1, 2000) g",
        "INSERT INTO xk_b SELECT g, CASE WHEN g % 101 = 0 THEN NULL ELSE g % 2500 END, g % 7 FROM generate_series(1, 30000) g",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let b: Vec<(Option<i64>, i64)> = (1..=30000i64).map(|g| (if g % 101 == 0 { None } else { Some(g % 2500) }, g % 7)).collect();
    let kept = |id: i64| (1..=2000).contains(&id) && id % 10 == 0;
    let (mut n, mut sum) = (0i64, 0i64);
    let mut by_g = [0i64; 3];
    for (k, v) in &b {
        if let Some(k) = k.filter(|k| kept(*k)) {
            n += 1;
            sum += v;
            by_g[(k % 3) as usize] += v;
        }
    }
    let before = crate::core::rql::executor::join_key_sets();
    let c = |v: i64| Some(v.to_string());
    // Rows, not an aggregate: no relation is folded ahead of the join.
    let mut rows: Vec<(i64, i64)> = (1..=30000i64)
        .filter(|g| g % 101 != 0 && kept(g % 2500))
        .map(|g| (g, g % 2500))
        .collect();
    rows.sort();
    let want: Vec<Vec<Option<String>>> = rows.iter().map(|(id, k)| vec![c(*id), c(*k)]).collect();
    let sql = "SELECT xk_b.id, xk_a.id FROM xk_a JOIN xk_b ON xk_b.k = xk_a.id WHERE xk_a.flag = 1 ORDER BY xk_b.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, want);
    assert!(crate::core::rql::executor::join_key_sets() > before);
    let sql = "SELECT count(*), sum(xk_b.v) FROM xk_a JOIN xk_b ON xk_b.k = xk_a.id WHERE xk_a.flag = 1";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c(n), c(sum)]]);
    let sql = "SELECT xk_a.g, sum(xk_b.v) FROM xk_a, xk_b WHERE xk_b.k = xk_a.id AND xk_a.flag = 1 GROUP BY xk_a.g ORDER BY xk_a.g";
    let want: Vec<Vec<Option<String>>> = (0..3).filter(|g| by_g[*g as usize] != 0).map(|g| vec![c(g), c(by_g[g as usize])]).collect();
    assert_eq!(pg_rows(&db, &mut s, sql).await, want);
    // Every row of the preserved side, matched or not.
    let sql = "SELECT count(*), count(xk_a.id) FROM xk_b LEFT JOIN xk_a ON xk_a.id = xk_b.k AND xk_a.flag = 1";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c(30000), c(n)]]);
}
