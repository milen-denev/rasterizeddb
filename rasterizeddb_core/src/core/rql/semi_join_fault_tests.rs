//! A correlated `EXISTS` (and an `IN`) runs its inner query alone, over
//! every row. PostgreSQL plans both as a semi-join that compares the key
//! first, so an arithmetic fault on an inner row no outer row matches is
//! never raised there; here it failed the statement ("integer out of
//! range", protocheck crazy, every protocol). Each test states PostgreSQL's
//! answer.

use super::tests::{close, exec, exec_ok, ints, open};

/// `o` holds 1 and 2; `i` a row for each and one for 9, whose `v * 2^42`
/// overflows a BIGINT.
async fn fill(db: &rclite::Arc<crate::core::database::Database>) {
    exec_ok(db, "CREATE TABLE o (id BIGINT PRIMARY KEY)").await;
    exec_ok(db, "CREATE TABLE i (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)").await;
    exec_ok(db, "INSERT INTO o (id) VALUES (1), (2)").await;
    exec_ok(db, "INSERT INTO i (id, k, v) VALUES (1, 1, 5), (2, 2, -5), (3, 9, 9000000)").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_on_a_row_no_outer_row_matches_is_not_raised() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "semi_join_fault").await;
    fill(&db).await;
    let product = "i.v * 4398046511104 > 0";
    assert_eq!(
        ints(&db, &format!("SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.id AND {product}) ORDER BY id")).await,
        vec![1]
    );
    assert_eq!(
        ints(&db, &format!("SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.id AND {product}) ORDER BY id")).await,
        vec![2]
    );
    assert_eq!(ints(&db, &format!("SELECT id FROM o WHERE id IN (SELECT i.k FROM i WHERE {product}) ORDER BY id")).await, vec![1]);
    // An outer row that does match the faulting row: raised, as there.
    exec_ok(&db, "INSERT INTO o (id) VALUES (9)").await;
    let out = exec(&db, &format!("SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.id AND {product})")).await;
    assert_eq!(out.first(), Some(&3u8), "{}", String::from_utf8_lossy(&out));
    close(db, dir.path());
}
