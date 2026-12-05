//! A cross join waits for the inner joins that do not need it
//! (`join::execution_order`). `FROM brands b CROSS JOIN featurevalues m JOIN
//! features mt ON mt.id = m.featureid JOIN eligible e ON e.id = m.productid`
//! built brands × every feature value before either join narrowed `m`, and
//! ran at 100% CPU without end on a production catalogue (2026-12-06). The
//! answers are the same in any order; each test states PostgreSQL's.

use rclite::Arc;

use super::tests::{close, exec_ok, open};
use crate::core::row::row::vec_into_rows;
use crate::core::database::Database;

async fn fill(db: &Arc<Database>) {
    exec_ok(db, "CREATE TABLE products (id BIGINT PRIMARY KEY, kind BIGINT NOT NULL)").await;
    exec_ok(db, "CREATE TABLE features (id BIGINT PRIMARY KEY, name TEXT NOT NULL)").await;
    exec_ok(db, "CREATE TABLE fv (id BIGINT PRIMARY KEY, productid BIGINT NOT NULL, featureid BIGINT NOT NULL, val TEXT)").await;
    exec_ok(db, "CREATE TABLE brands (brand TEXT)").await;
    exec_ok(db, "INSERT INTO products (id, kind) VALUES (1, 0), (2, 0), (3, 1)").await;
    exec_ok(db, "INSERT INTO features (id, name) VALUES (10, 'Compatible Brand'), (20, 'Compatible Model'), (30, 'Colour')").await;
    exec_ok(
        db,
        "INSERT INTO fv (id, productid, featureid, val) VALUES \
         (1, 1, 10, 'Acme'), (2, 1, 20, 'A1'), (3, 1, 20, 'A2'), \
         (4, 2, 10, 'Zeta'), (5, 2, 20, 'Z9'), (6, 2, 30, 'red'), \
         (7, 3, 10, 'Acme'), (8, 3, 20, 'X')",
    )
    .await;
    exec_ok(db, "INSERT INTO brands (brand) VALUES ('Acme'), ('Zeta'), ('None')").await;
}

/// The first column of every row, as text, through the native statement
/// path. (The production query's CTEs reach the same join executor once the
/// PostgreSQL front end inlines them; the native path refuses CTEs.)
async fn pairs(db: &Arc<Database>, sql: &str) -> Vec<String> {
    let out = crate::core::database::run_native_query_for_tests(sql, db.clone()).await;
    assert_eq!(out.first(), Some(&2u8), "{sql}: {}", String::from_utf8_lossy(&out));
    vec_into_rows(&out[1..])
        .unwrap()
        .iter()
        .map(|r| String::from_utf8_lossy(r.columns[0].data.into_slice()).into_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_join_waits_for_the_inner_joins_that_do_not_need_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "join_cross_order").await;
    fill(&db).await;
    let acme_zeta = vec!["Acme|A1".to_string(), "Acme|A2".into(), "Zeta|Z9".into()];
    for (sql, want) in [
        // The production shape: the cross-joined relation first.
        (
            "SELECT DISTINCT b.brand || '|' || m.val FROM brands b CROSS JOIN fv m \
             JOIN features mt ON mt.id = m.featureid JOIN products e ON e.id = m.productid \
             WHERE mt.name = 'Compatible Model' AND e.kind = 0 \
             AND EXISTS (SELECT 1 FROM fv x WHERE x.productid = m.productid AND x.val = b.brand) \
             ORDER BY 1",
            acme_zeta.clone(),
        ),
        // Cross-joined in the middle, and with the old comma.
        (
            "SELECT b.brand || '|' || m.val FROM fv m JOIN features mt ON mt.id = m.featureid \
             CROSS JOIN brands b JOIN products e ON e.id = m.productid \
             WHERE mt.name = 'Compatible Model' AND e.kind = 0 AND b.brand = 'None' ORDER BY 1",
            vec!["None|A1".to_string(), "None|A2".into(), "None|Z9".into()],
        ),
        (
            "SELECT count(*)::text FROM brands b, fv m JOIN features mt ON mt.id = m.featureid \
             WHERE mt.name = 'Colour'",
            vec!["3".to_string()],
        ),
        // A later join keyed on the cross-joined relation: it joins first.
        (
            "SELECT b.brand || '|' || x.val FROM brands b CROSS JOIN features mt \
             JOIN fv x ON x.val = b.brand WHERE mt.name = 'Colour' ORDER BY 1",
            vec!["Acme|Acme".to_string(), "Acme|Acme".into(), "Zeta|Zeta".into()],
        ),
        // An outer join keeps the written order.
        (
            "SELECT b.brand || '|' || coalesce(m.val, '-') FROM brands b CROSS JOIN features mt \
             LEFT JOIN fv m ON m.featureid = mt.id AND m.val = b.brand WHERE mt.name = 'Compatible Brand' ORDER BY 1",
            vec!["Acme|Acme".to_string(), "Acme|Acme".into(), "None|-".into(), "Zeta|Zeta".into()],
        ),
    ] {
        assert_eq!(pairs(&db, sql).await, want, "{sql}");
    }
    close(db, dir.path());
}

