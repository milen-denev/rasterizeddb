//! Prepared transactions below SQL: the ids and the files, over a restart.

use super::*;
use TxOutcome::{Aborted, Committed, InProgress};

async fn open(dir: &Path) -> Database {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    Database::new_named(&dir.to_string_lossy(), false, "prepared").await
}

/// The next start.
async fn reopened(db: Database, dir: &Path) -> Database {
    drop(db);
    crate::core::wal::remove_for(&dir.to_string_lossy());
    open(dir).await
}

/// A transaction with a released savepoint, one inside it, and one rolled
/// back.
fn block(db: &Database) -> [TxId; 4] {
    let t = &db.transactions;
    let root = t.begin();
    let released = t.begin_savepoint(root);
    let nested = t.begin_savepoint(released);
    let undone = t.begin_savepoint(root);
    for id in [root, released, nested, undone] {
        t.mark_wrote(id);
    }
    t.release_savepoint(released);
    t.rollback_savepoint(undone);
    [root, released, nested, undone]
}

fn outcomes(db: &Database, ids: &[TxId; 4]) -> [TxOutcome; 4] {
    ids.map(|id| db.transactions.outcome(id))
}

/// Every id of a prepared transaction is ended with it after a restart, or
/// two: the first start had taken its savepoints for what a crash left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_keeps_its_savepoints_over_a_restart() {
    for commit in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path()).await;
        let ids = block(&db);
        let [root, _, nested, _] = ids;
        db.prepare_transaction(root, "a b", "u", || Ok(())).unwrap();
        // The line is as 1.2.9 writes it.
        assert_eq!(std::fs::read_to_string(dir.path().join(FILE)).unwrap(), format!("a b {root}\n"));
        // Later work moves everything that must not pass a prepared id.
        db.transactions.commit(db.transactions.begin());
        for _ in 0..2 {
            db = reopened(db, dir.path()).await;
            assert_eq!(outcomes(&db, &ids), [InProgress, InProgress, InProgress, Aborted]);
            assert_eq!(db.transactions.top_level(nested), root);
            assert_eq!(db.transactions.oldest_active(), root, "neither settled nor swept past");
        }
        assert_eq!(db.finish_prepared("a b", None, commit, || {}).unwrap().tx, root);
        let end = if commit { Committed } else { Aborted };
        assert_eq!(outcomes(&db, &ids), [end, end, end, Aborted]);
        assert!(db.transactions.oldest_active() > nested, "nothing of it is left running");
        assert!(!Kept::path(dir.path(), root).exists());
        let again = db.finish_prepared("a b", None, commit, || {}).err().unwrap();
        assert!(again.starts_with("42704"), "{again}");
        let db = reopened(db, dir.path()).await;
        assert_eq!(outcomes(&db, &ids), [end, end, end, Aborted]);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }
}

/// One that ended while its line was still there answers how it ended, and
/// is not ended the other way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_that_has_ended_is_not_ended_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let (went, gone) = (db.transactions.begin(), db.transactions.begin());
    for (tx, gid) in [(went, "went"), (gone, "gone")] {
        db.transactions.mark_wrote(tx);
        db.prepare_transaction(tx, gid, "u", || Ok(())).unwrap();
    }
    db.transactions.commit(went);
    db.transactions.abort(gone);
    db.transactions.flush().unwrap();
    let db = reopened(db, dir.path()).await;
    let refused = |gid: &str, commit| db.finish_prepared(gid, None, commit, || {}).err().unwrap();
    assert!(refused("went", false).starts_with("55000"));
    assert!(refused("gone", true).starts_with("40001"));
    db.finish_prepared("went", None, true, || {}).unwrap();
    db.finish_prepared("gone", None, false, || {}).unwrap();
    assert_eq!((db.transactions.outcome(went), db.transactions.outcome(gone)), (Committed, Aborted));
    assert!(db.prepared().unwrap().is_empty());
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// Its savepoints were given up by a server that did not know of the file
/// beside the line: the rest is not committed for the whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_is_committed_whole_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let ids = block(&db);
    db.prepare_transaction(ids[0], "g", "u", || Ok(())).unwrap();
    let kept = Kept::path(dir.path(), ids[0]);
    let aside = dir.path().join("aside");
    std::fs::rename(&kept, &aside).unwrap();
    let db = reopened(db, dir.path()).await;
    assert_eq!(outcomes(&db, &ids), [InProgress, Aborted, Aborted, Aborted]);
    std::fs::rename(&aside, &kept).unwrap();
    let db = reopened(db, dir.path()).await;
    let refused = db.finish_prepared("g", None, true, || {}).err().unwrap();
    assert!(refused.starts_with("55000"), "{refused}");
    db.finish_prepared("g", None, false, || {}).unwrap();
    assert_eq!(outcomes(&db, &ids), [Aborted; 4]);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

#[test]
fn what_is_kept_reads_back_and_a_damaged_file_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let kept = Kept {
        savepoints: vec![8, 9],
        changes: Some((u64::MAX, vec![1, 2, 3])),
        statements: Some((vec!["UPDATE t SET n = 'ä'".to_string(), String::new()], vec!["t".to_string()])),
    };
    for (tx, kept) in [(7, kept), (8, Kept { savepoints: vec![9], ..Default::default() })] {
        kept.write(dir.path(), tx).unwrap();
        assert_eq!(Kept::read(dir.path(), tx).unwrap(), Some(kept));
    }
    assert_eq!(Kept::read(dir.path(), 6).unwrap(), None);
    let path = Kept::path(dir.path(), 7);
    let bytes = std::fs::read(&path).unwrap();
    for damaged in [&bytes[..bytes.len() - 1], &[], &bytes[1..]] {
        std::fs::write(&path, damaged).unwrap();
        assert!(Kept::read(dir.path(), 7).is_err());
    }
    // Neither is named by a line: a crash left them.
    assert!(families_at_open(dir.path()).is_empty());
    assert!(!path.exists());
}
