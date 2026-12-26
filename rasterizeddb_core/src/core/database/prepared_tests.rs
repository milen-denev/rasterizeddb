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
        ledger: Some(vec![4, 5]),
    };
    let rows = Kept { ledger: Some(vec![6]), ..Default::default() };
    assert!(!rows.is_empty());
    for (tx, kept) in [(7, kept), (8, Kept { savepoints: vec![9], ..Default::default() }), (9, rows)] {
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

const CHILD_ENV: &str = "RDB_PREPARED_CHILD";

/// Runs test `child` in a process of its own: a group and a ledger policy are
/// the whole process's.
fn in_a_child(child: &str) {
    let module = module_path!().split_once("::").unwrap().1;
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{module}::{child}"), "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, "1")
        .output()
        .unwrap();
    let said = format!("{}\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success() && said.contains("1 passed"), "{:?}\n{said}", out.status);
}

#[test]
fn ledger_rows_are_chained_as_a_prepared_transaction_commits() {
    if std::env::var(CHILD_ENV).is_err() {
        in_a_child("ledger_child");
    }
}

/// The child half of the test above. Mutation: `commit_prepared` does not put
/// back what was kept for the chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ledger_child() {
    use crate::core::ledger_hooks::{self, LedgerHooks, LedgerReply, LedgerRequest, WriteKind};
    use crate::core::row::schema::{SpecialTable, TableSchema};
    use std::sync::Mutex;
    /// Which transactions have rows to chain, and those it chained.
    #[derive(Default)]
    struct Ledger {
        pending: Mutex<Vec<TxId>>,
        chained: Mutex<Vec<TxId>>,
    }
    impl LedgerHooks for Ledger {
        fn check_open(&self, _: &TableSchema) -> Result<(), String> {
            Ok(())
        }
        fn admit(&self, _: &TableSchema, _: WriteKind<'_>) -> Result<(), String> {
            Ok(())
        }
        fn admit_row_delete(&self, _: &TableSchema, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn create_policy(&self, _: SpecialTable, _: &str) -> Result<Vec<u8>, String> {
            Ok(Vec::new())
        }
        fn now_micros(&self) -> i64 {
            0
        }
        fn on_insert(&self, _: &TableSchema, _: TxId, _: i64, _: &[(u32, &[u8])]) {}
        fn on_delete(&self, _: &TableSchema, _: TxId, _: i64) {}
        fn admit_row_update(&self, _: &TableSchema, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn on_update(&self, _: &TableSchema, _: TxId, _: i64, _: &[(u32, &[u8])]) {}
        fn keeps_versions(&self, _: &TableSchema) -> bool {
            false
        }
        fn prepare_commit(&self, _: &str, members: &[(TxId, bool)]) -> Result<(), String> {
            let mut pending = self.pending.lock().unwrap();
            self.chained.lock().unwrap().extend(pending.iter().filter(|tx| members.contains(&(**tx, true))));
            pending.retain(|tx| !members.iter().any(|(id, _)| id == tx));
            Ok(())
        }
        fn copy_pending(&self, _: &str, members: &[(TxId, bool)]) -> Result<Option<Vec<u8>>, String> {
            let pending = self.pending.lock().unwrap();
            Ok(pending.iter().find(|tx| members.contains(&(**tx, true))).map(|tx| tx.to_le_bytes().to_vec()))
        }
        fn put_pending_back(&self, _: &str, members: &[(TxId, bool)], kept: &[u8]) -> Result<(), String> {
            let tx = TxId::from_le_bytes(kept.try_into().map_err(|_| "not what was kept")?);
            assert!(members.contains(&(tx, true)));
            let mut pending = self.pending.lock().unwrap();
            if !pending.contains(&tx) {
                pending.push(tx);
            }
            Ok(())
        }
        fn discard(&self, tx: TxId) {
            self.pending.lock().unwrap().retain(|t| *t != tx);
        }
        fn has_pending(&self, ids: &[TxId]) -> bool {
            self.pending.lock().unwrap().iter().any(|tx| ids.contains(tx))
        }
        fn statement(&self, _: &str, _: LedgerRequest<'_>) -> Result<LedgerReply, String> {
            Err("0A000: no ledger statement here".to_string())
        }
    }
    if std::env::var(CHILD_ENV).is_err() {
        return;
    }
    let ledger: &'static Ledger = Box::leak(Box::new(Ledger::default()));
    ledger_hooks::install(Box::new(ledger), &[]).unwrap();
    for commit in [true, false] {
        for restart in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut db = open(dir.path()).await;
            let tx = db.transactions.begin();
            db.transactions.mark_wrote(tx);
            ledger.pending.lock().unwrap().push(tx);
            db.prepare_transaction(tx, "g", "u", || Ok(())).unwrap();
            if restart {
                db = reopened(db, dir.path()).await;
                // As a new process has it.
                ledger.pending.lock().unwrap().clear();
            }
            assert!(ledger.chained.lock().unwrap().is_empty(), "an entry stays for good");
            assert_eq!(db.chained_tx_aborted(tx), Ok(true), "its rows do not count yet");
            db.finish_prepared("g", None, commit, || {}).unwrap();
            assert_eq!(db.chained_tx_aborted(tx), Ok(!commit), "restart {restart}");
            let chained = std::mem::take(&mut *ledger.chained.lock().unwrap());
            assert_eq!(chained, if commit { vec![tx] } else { Vec::new() }, "restart {restart}");
            assert!(ledger.pending.lock().unwrap().is_empty(), "commit {commit}, restart {restart}");
            drop(db);
            crate::core::wal::remove_for(&dir.path().to_string_lossy());
        }
    }
}

/// What the group has of a transaction ends it before ROLLBACK PREPARED does;
/// one the group never got is rolled back.
#[cfg(feature = "sharding_raft")]
#[test]
fn a_rollback_waits_for_what_the_group_has() {
    if std::env::var(CHILD_ENV).is_err() {
        in_a_child("certified_rollback_child");
    }
}

/// The child half of the test above. Mutation: `proposal_settled` does not
/// wait in certified mode.
#[cfg(feature = "sharding_raft")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn certified_rollback_child() {
    use crate::core::database::catalog::DatabaseCatalog;
    use crate::core::shard::raft_group::{Group, Options, StateMachine, Transport};
    use crate::core::shard::{capture, certified, certify, raft_apply, raft_store};
    use rasterizeddb_raft::{Index, SnapshotMeta};
    use std::time::Duration;
    struct Nobody;
    impl Transport for Nobody {
        fn send(&self, _: u64, _: rasterizeddb_raft::Message) {}
    }
    /// Applies an entry a while after it was committed.
    struct Late(raft_apply::ShardMachine);
    impl StateMachine for Late {
        fn apply(&mut self, index: Index, command: &[u8]) -> Result<(), String> {
            std::thread::sleep(Duration::from_millis(400));
            self.0.apply(index, command)
        }
        fn point(&mut self) -> (Index, Vec<u8>) {
            self.0.point()
        }
        fn checkpoint(&mut self, at_most: Index) -> Option<(Index, Vec<u8>)> {
            self.0.checkpoint(at_most)
        }
        fn restore(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String> {
            self.0.restore(meta, data)
        }
    }
    if std::env::var(CHILD_ENV).is_err() {
        return;
    }
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), "postgres").await.unwrap();
    let guard = catalog.connect("postgres").unwrap();
    let db = guard.database().clone();
    let (store, restored) = raft_store::RaftStore::open(&dir.path().join("raft")).unwrap();
    let machine = Box::new(Late(raft_apply::ShardMachine::new(catalog.clone(), 1, 0).unwrap()));
    let alone = rasterizeddb_raft::Config::new([1]);
    let group = Group::start(1, store, restored, alone, Default::default(), machine, std::sync::Arc::new(Nobody), Options::default());
    certified::activate(1, 0);
    raft_apply::install(group.clone(), 1, catalog.clone());
    while group.read_index().await.is_err() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let entry = |origin_tx: TxId, snapshot: u64| {
        let cert = Some(certify::Cert { snapshot, keys: Vec::new() });
        let ops = vec![capture::Op::Insert { table: "t".to_string(), row: vec![(0, 0, vec![1])] }];
        capture::encode(&capture::Command { origin_node: 1, origin_tx, database: "postgres".to_string(), ops, cert })
    };
    // As after a COMMIT PREPARED with no answer.
    let prepared = |gid: &str| {
        let tx = db.transactions.begin();
        db.transactions.mark_wrote(tx);
        db.prepare_transaction(tx, gid, "u", || Ok(())).unwrap();
        UNKNOWN.lock().unwrap().insert((db.id, tx));
        tx
    };
    let (went, never) = (prepared("went"), prepared("never"));
    // One that no index passes: where the log is.
    let first = group.propose_any(entry(0, u64::MAX)).await.unwrap();
    let (proposer, went_entry) = (group.clone(), entry(went, 0));
    let answer = tokio::spawn(async move { proposer.propose_any(went_entry).await });
    while group.status().committed <= first {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(db.transactions.outcome(went), InProgress, "not applied yet, or nothing is shown");
    let refused = db.finish_prepared("went", None, false, || {}).err().unwrap();
    assert!(refused.starts_with("55000"), "{refused}");
    answer.await.unwrap().unwrap();
    db.finish_prepared("went", None, true, || {}).unwrap();
    db.finish_prepared("never", None, false, || {}).unwrap();
    assert_eq!((db.transactions.outcome(went), db.transactions.outcome(never)), (Committed, Aborted));
    assert_eq!(group.halted(), None);
}
