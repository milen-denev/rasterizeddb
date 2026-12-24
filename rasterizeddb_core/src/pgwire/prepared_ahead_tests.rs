//! Transactions prepared on a member of a Raft group that leads it no
//! longer (`Database::prepared_gives_way`).

use super::owner_tests::{ok, send, session};
use super::*;
use crate::core::shard::raft_apply::{exec, past_prepared};

/// Breaks when an entry waits for a transaction prepared on a leader
/// that is one no longer: nothing decides it here, and the apply loop
/// stood still at the first `ALTER TABLE` of a table it had written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_goes_past_a_prepared_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "overtaken").await);
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE other (id INT PRIMARY KEY)",
        "INSERT INTO t VALUES (1, 1)",
        "BEGIN",
        "INSERT INTO other VALUES (1)",
        "PREPARE TRANSACTION 'elsewhere'",
        "BEGIN",
        "UPDATE t SET v = 2 WHERE id = 1",
        "PREPARE TRANSACTION 'in-the-way'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let tx = db.transactions.begin();
    let owner = crate::core::mvcc::owner::OwnerRelease::for_root(&db.row_locks, tx);
    let alter = past_prepared(&db, tx, async {
        exec(&db, "ALTER TABLE t ADD COLUMN w INT", Some(tx)).await?;
        db.commit_written_transaction(tx).map(drop).map_err(|e| e.to_string())
    });
    tokio::time::timeout(std::time::Duration::from_secs(8), alter).await.expect("it waits no longer").unwrap();
    owner.release();
    // It is gone, and says so until it is asked to go.
    let e = send(&db, &mut s, "COMMIT PREPARED 'in-the-way'").await.expect_err("it was rolled back");
    assert!(e.contains("40001"), "{e}");
    ok(&db, &mut s, "UPDATE t SET v = 3 WHERE id = 1 AND v = 1 AND w IS NULL").await;
    ok(&db, &mut s, "ROLLBACK PREPARED 'in-the-way'").await;
    // One that was in nobody's way stands.
    ok(&db, &mut s, "COMMIT PREPARED 'elsewhere'").await;
    assert!(db.prepared().unwrap().is_empty());

    // Its own commit, met again in the log, is its commit.
    for sql in ["BEGIN", "UPDATE t SET v = 4 WHERE id = 1", "PREPARE TRANSACTION 'came-back'"] {
        ok(&db, &mut s, sql).await;
    }
    // (Its rows are written from the entry, which is not here.)
    let tx = db.prepared().unwrap()["came-back"];
    db.prepared_went_through(tx);
    assert_eq!(db.transactions.outcome(tx), crate::core::mvcc::TxOutcome::Aborted, "it holds nothing the entry writes");
    let e = send(&db, &mut s, "ROLLBACK PREPARED 'came-back'").await.expect_err("it is committed");
    assert!(e.contains("55000"), "{e}");
    ok(&db, &mut s, "COMMIT PREPARED 'came-back'").await;
    ok(&db, &mut s, "UPDATE t SET v = 5 WHERE id = 1").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}
