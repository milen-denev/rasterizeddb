//! The filter backfill and old row versions: a version an UPDATE replaced,
//! whose bytes reclamation has since reused, cannot be read, and must not
//! keep the filter from pruning (rdb-465b8dcf, 2026-12-05: 899 of 927 slots
//! of one table, and every busy table's filter pruned nothing after each
//! restart). A live row that cannot be read still does
//! (`partition::lazy_tests::a_row_the_backfill_cannot_read_stays_a_candidate`).

use rclite::Arc;

use super::feature_round_tests::ok;
use super::owner_tests::session;
use crate::core::database::{Database, Relation};
use crate::core::row::table::backfill_test_hooks;
use crate::core::storage_providers::traits::StorageIO;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_old_version_does_not_keep_the_filter_from_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = Arc::new(Database::new_named(&path, false, "backfill_reclaimed").await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE br (id INT PRIMARY KEY, name TEXT, n INT)").await;
    let values: Vec<String> = (0..200).map(|i| format!("({i}, 'name {i}', {i})")).collect();
    ok(&db, &mut s, &format!("INSERT INTO br (id, name, n) VALUES {}", values.join(", "))).await;
    // Row 0's version (slot 0) is ended: its deleter committed, its pointer
    // keeps the xmax (the shard's slot 0: xmin 1590587, xmax 1590607).
    ok(&db, &mut s, "DELETE FROM br WHERE id = 0").await;
    let t = match db.relation("br") {
        Some(Relation::Plain(t)) => t,
        _ => panic!("br is a plain table"),
    };
    let root = t.io_rows().unwrap().get_location().unwrap_or_default();

    let filters = t.data().unwrap().filters.as_ref().expect("the filter is on");
    // As an open leaves it: every slot unindexed until the backfill vouches.
    let unindexed = || {
        let build = crate::core::index_store::gate::test_mint();
        filters.set_unindexed_prefix(crate::core::index_store::gate::Proof::from(&build), 200);
    };

    // The replaced version cannot be read (its bytes were reused).
    unindexed();
    backfill_test_hooks::fail_slot(&root, 0);
    t.backfill_filters().await.unwrap();
    backfill_test_hooks::clear_failing(&root);
    assert!(filters.is_complete(), "an old version whose deleter committed kept the filter's unindexed prefix");

    // A live row that cannot be read keeps it, as before: slot 1 is row 1.
    unindexed();
    backfill_test_hooks::fail_slot(&root, 1);
    t.backfill_filters().await.unwrap();
    backfill_test_hooks::clear_failing(&root);
    assert!(!filters.is_complete(), "a live row the backfill could not read stays a candidate");
    let rows = ok(&db, &mut s, "SELECT id FROM br WHERE n = 1").await;
    assert_eq!(rows, vec![vec![Some("1".to_string())]], "the live row is still found");

    // A row of a transaction that never committed (a kill between an
    // INSERT's pointer and its bytes leaves one, unreadable at every open)
    // does not keep it, once that transaction is over; while it runs, it does.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO br (id, name, n) VALUES (900, 'never', 900)").await;
    let slots = t.io_pointers().unwrap().get_len().await / crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN as u64;
    let last = slots - 1;
    let unindexed_all = || {
        let build = crate::core::index_store::gate::test_mint();
        filters.set_unindexed_prefix(crate::core::index_store::gate::Proof::from(&build), slots);
    };
    unindexed_all();
    backfill_test_hooks::fail_slot(&root, last);
    t.backfill_filters().await.unwrap();
    assert!(!filters.is_complete(), "a row of a transaction still running may yet be read");
    ok(&db, &mut s, "ROLLBACK").await;
    let after = t.io_pointers().unwrap().get_len().await / crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN as u64;
    assert_eq!(after, slots, "the rolled-back row keeps its pointer");
    unindexed_all();
    t.backfill_filters().await.unwrap();
    backfill_test_hooks::clear_failing(&root);
    assert!(filters.is_complete(), "an unreadable row no transaction committed kept the filter's unindexed prefix");
    let rows = ok(&db, &mut s, "SELECT id FROM br WHERE n = 5").await;
    assert_eq!(rows, vec![vec![Some("5".to_string())]]);

    drop(t);
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}
