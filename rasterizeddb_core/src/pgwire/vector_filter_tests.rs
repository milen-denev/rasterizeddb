//! A nearest-neighbour query with a filter, over a column with an
//! approximate index. The index proposes the rows nearest the query vector
//! and the filter then drops some: a filter that keeps few of the rows
//! near the query must still get the nearest rows it does match, not fewer
//! than `LIMIT` asked for while more match.

use super::feature_round_tests::{column, db, ok};
use super::owner_tests::{Session, session};
use super::*;

pub(super) async fn wait_for_index(db: &Arc<Database>, table: &str) {
    let t = db.table_for_tests(table).expect("the table");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    while t.indexes().unwrap().is_some_and(|ix| !ix.is_ready()) {
        assert!(std::time::Instant::now() < deadline, "the index build never finished");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        t.indexes().unwrap().is_some_and(|ix| ix.gin().iter().any(|g| g.metric().is_some())),
        "the graph was not built"
    );
}

/// 3,000 `common` rows close to the query vector and five `rare` ones far
/// from it: every candidate the graph proposes is a `common` row.
async fn clustered(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE items (id INT PRIMARY KEY, cat TEXT, embedding vector(3))").await;
    for start in (0..3000).step_by(500) {
        let rows: Vec<String> = (start..start + 500)
            .map(|i| {
                let f = i as f32 / 3000.0;
                format!("({i}, 'common', '[{f},{},{}]')", 1.0 - f, f / 2.0)
            })
            .collect();
        ok(db, s, &format!("INSERT INTO items (id, cat, embedding) VALUES {}", rows.join(", "))).await;
    }
    let rare: Vec<String> = (0..5).map(|i| format!("({}, 'rare', '[{},50,50]')", 10_000 + i, 50 + i)).collect();
    ok(db, s, &format!("INSERT INTO items (id, cat, embedding) VALUES {}", rare.join(", "))).await;
}

const PROBE: &str = "ORDER BY embedding <-> '[0.5,0.5,0.25]'";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_selective_filter_gets_every_match_it_has() {
    let db = db().await;
    let mut s = session(&db);
    clustered(&db, &mut s).await;
    let rare = format!("SELECT id FROM items WHERE cat = 'rare' {PROBE} LIMIT 10");
    let exact = column(&ok(&db, &mut s, &rare).await);
    assert_eq!(exact, ["10000", "10001", "10002", "10003", "10004"], "without the index");

    ok(&db, &mut s, "CREATE INDEX items_ann ON items USING hnsw (embedding vector_l2_ops)").await;
    wait_for_index(&db, "items").await;
    let rescans = || crate::core::rql::executor::KNN_EXACT_RESCANS.load(std::sync::atomic::Ordering::Relaxed);
    let before = rescans();
    assert_eq!(column(&ok(&db, &mut s, &rare).await), exact, "with the index");
    assert!(rescans() > before, "the short page was not answered by the scan");
    // OFFSET counts toward what the page needs.
    let paged = format!("SELECT id FROM items WHERE cat = 'rare' {PROBE} LIMIT 2 OFFSET 2");
    assert_eq!(column(&ok(&db, &mut s, &paged).await), ["10002", "10003"]);
    // A filter that keeps most rows is still answered from the graph.
    let common = format!("SELECT id FROM items WHERE cat = 'common' {PROBE} LIMIT 10");
    assert_eq!(column(&ok(&db, &mut s, &common).await).len(), 10);

    // The filter's column indexed too: the two answers intersect, and that
    // intersection is empty here.
    ok(&db, &mut s, "CREATE INDEX items_cat ON items (cat)").await;
    wait_for_index(&db, "items").await;
    assert_eq!(column(&ok(&db, &mut s, &rare).await), exact, "with an index on the filter's column");
}

/// A query with fewer matching rows than `LIMIT`, no filter: deleted rows
/// the graph still proposes leave the page short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_neighbours_do_not_shorten_the_page() {
    let db = db().await;
    let mut s = session(&db);
    clustered(&db, &mut s).await;
    ok(&db, &mut s, "CREATE INDEX items_ann ON items USING hnsw (embedding vector_l2_ops)").await;
    wait_for_index(&db, "items").await;
    ok(&db, &mut s, "DELETE FROM items WHERE cat = 'common' AND id >= 1000").await;
    let sql = format!("SELECT id FROM items {PROBE} LIMIT 20");
    let got = column(&ok(&db, &mut s, &sql).await);
    assert_eq!(got.len(), 20, "{got:?}");
}
