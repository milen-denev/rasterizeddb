//! Prepared transactions below SQL: the ids, the locks and the files, over a
//! restart and over a crash at each step. What sessions see is in
//! `pgwire/prepared_tx_tests.rs`.

use super::*;
use crate::core::mvcc::row_locks::Acquired;
use crate::core::mvcc::status::StatusLog;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::rql::row_lock::LockStrength;

async fn open(dir: &Path) -> Database {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    Database::new_named(&dir.to_string_lossy(), false, "prepared").await
}

/// The next start after a clean stop.
async fn reopened(db: Database, dir: &Path) -> Database {
    drop(db);
    crate::core::wal::remove_for(&dir.to_string_lossy());
    open(dir).await
}

/// The next start after a crash now: what is on disk, and nothing a stop
/// would still have written.
async fn crashed(dir: &Path) -> (tempfile::TempDir, Database) {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let to = to.join(entry.file_name());
            if entry.path().is_dir() {
                copy(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).unwrap();
            }
        }
    }
    let to = tempfile::tempdir().unwrap();
    copy(dir, to.path());
    let db = open(to.path()).await;
    (to, db)
}

struct Ids {
    root: TxId,
    released: TxId,
    nested: TxId,
    undone: TxId,
}

/// A transaction with a released savepoint, one inside it, and one rolled
/// back.
fn block(db: &Database) -> Ids {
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
    Ids { root, released, nested, undone }
}

fn outcomes(db: &Database, ids: &Ids) -> [TxOutcome; 4] {
    [ids.root, ids.released, ids.nested, ids.undone].map(|id| db.transactions.outcome(id))
}

use TxOutcome::{Aborted, Committed, InProgress};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_id_of_a_prepared_transaction_is_ended_with_it_after_a_restart() {
    for (commit, clean) in [(true, true), (true, false), (false, true), (false, false)] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path()).await;
        let ids = block(&db);
        db.prepare_transaction(ids.root, "a b", || Ok(())).unwrap();
        // Later work moves everything that must not pass a prepared id.
        db.transactions.commit(db.transactions.begin());

        let (copy, db) = match clean {
            true => (None, reopened(db, dir.path()).await),
            false => {
                let (copy, next) = crashed(dir.path()).await;
                (Some(copy), next)
            }
        };
        let at = copy.as_ref().map_or(dir.path(), |c| c.path()).to_path_buf();
        assert_eq!(outcomes(&db, &ids), [InProgress, InProgress, InProgress, Aborted]);
        assert_eq!(db.transactions.top_level(ids.nested), ids.root);
        assert_eq!(db.transactions.oldest_active(), ids.root, "neither settled nor swept past");
        assert!(db.transactions.wrote_family(ids.root));
        assert_eq!(db.prepared().unwrap().into_iter().collect::<Vec<_>>(), [("a b".to_string(), ids.root)]);

        assert_eq!(db.finish_prepared("a b", commit, None, || {}).unwrap(), ids.root);
        let end = if commit { Committed } else { Aborted };
        assert_eq!(outcomes(&db, &ids), [end, end, end, Aborted]);
        assert!(db.transactions.oldest_active() > ids.nested, "nothing of it is left running");
        let again = db.finish_prepared("a b", commit, None, || {}).unwrap_err();
        assert!(again.starts_with("42704"), "{again}");
        assert!(!held::path(&at, ids.root).exists());

        let db = reopened(db, &at).await;
        assert_eq!(outcomes(&db, &ids), [end, end, end, Aborted]);
        assert!(db.prepared().unwrap().is_empty());
    }
}

/// The steps of PREPARE and of the outcomes, stopped after each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_each_step_leaves_a_transaction_that_can_be_ended() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let ids = block(&db);
    // PREPARE got as far as the outcomes: `keep` runs before the line.
    let kept = std::cell::RefCell::new(None);
    db.prepare_transaction(ids.root, "g", || {
        let to = tempfile::tempdir().unwrap();
        for entry in std::fs::read_dir(dir.path()).unwrap().flatten().filter(|e| e.path().is_file()) {
            std::fs::copy(entry.path(), to.path().join(entry.file_name())).unwrap();
        }
        kept.replace(Some(to));
        Ok(())
    })
    .unwrap();
    let before_line = kept.into_inner().unwrap();
    assert!(held::path(before_line.path(), ids.root).exists() && !before_line.path().join(FILE).exists());
    let next = open(before_line.path()).await;
    assert_eq!(outcomes(&next, &ids), [Aborted; 4], "nobody was told of it, and nobody can end it");
    assert!(next.transactions.oldest_active() > ids.nested);
    assert!(!held::path(before_line.path(), ids.root).exists());
    let next = reopened(next, before_line.path()).await;
    assert_eq!(outcomes(&next, &ids), [Aborted; 4]);
    drop(next);

    // An outcome that reached the disk for the first id alone.
    for (recorded, end) in [(Committed, Committed), (Aborted, Aborted)] {
        let (copy, next) = crashed(dir.path()).await;
        next.transactions.status().record(ids.root, recorded);
        next.transactions.flush().unwrap();
        let next = reopened(next, copy.path()).await;
        assert_eq!(outcomes(&next, &ids), [end, end, end, Aborted]);
        assert!(next.prepared().unwrap().is_empty(), "ended: nothing is left to name");
        assert!(!held::path(copy.path(), ids.root).exists());
        let next = reopened(next, copy.path()).await;
        assert_eq!(outcomes(&next, &ids), [end, end, end, Aborted]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_ended_while_the_file_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let ids = block(&db);
    db.prepare_transaction(ids.root, "g", || Ok(())).unwrap();
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let file = dir.path().join(FILE);
    let good = std::fs::read(&file).unwrap();
    std::fs::write(&file, "g not-an-id\n").unwrap();
    let db = open(dir.path()).await;
    assert_eq!(outcomes(&db, &ids), [InProgress, InProgress, InProgress, Aborted]);
    assert!(db.finish_prepared("g", true, None, || {}).unwrap_err().contains("malformed"));
    // Readable again, but its savepoints are strangers to this run.
    std::fs::write(&file, &good).unwrap();
    for commit in [true, false] {
        let e = db.finish_prepared("g", commit, None, || {}).unwrap_err();
        assert!(e.starts_with("55000"), "{e}");
    }
    let db = reopened(db, dir.path()).await;
    db.finish_prepared("g", true, None, || {}).unwrap();
    assert_eq!(outcomes(&db, &ids), [Committed, Committed, Committed, Aborted]);
}

#[test]
fn a_line_with_and_without_savepoints_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    assert!(prepared_in(dir.path()).unwrap().is_empty());
    // As 1.2.9 writes it, and still written for a transaction with none.
    std::fs::write(dir.path().join(FILE), "rdb2pc:a 7\nwith a space 9\n").unwrap();
    let old = prepared_in(dir.path()).unwrap();
    assert_eq!(old["with a space"], Prepared { tx: 9, savepoints: vec![] });
    assert_eq!(prepared_line("rdb2pc:a", 7, &[]), "rdb2pc:a 7\n");
    let mut all = old;
    all.insert("s".to_string(), Prepared { tx: 11, savepoints: vec![12, 14] });
    save_in(dir.path(), &all).unwrap();
    assert_eq!(prepared_in(dir.path()).unwrap(), all);
    std::fs::write(dir.path().join(FILE), "s 11\t12,x\n").unwrap();
    assert!(prepared_in(dir.path()).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn its_locks_last_to_its_outcome_and_over_a_restart() {
    let live = |_: TxId| true;
    let temporary = format!("{}00000000000000a1_t", crate::core::rql::cte::SESSION_TABLE_PREFIX);
    for (restart, commit) in [(false, true), (false, false), (true, true), (true, false)] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path()).await;
        let root = db.transactions.begin();
        db.transactions.mark_wrote(root);
        let locks = db.row_locks.clone();
        for (table, mode) in [("par", TableMode::RowExclusive), ("ch", TableMode::Share), (&temporary, TableMode::AccessExclusive)] {
            assert_eq!(locks.acquire_table(table, root, mode), Acquired::Yes);
        }
        assert_eq!(locks.acquire("par", b"1", root, LockStrength::Update, &live), Acquired::Yes);
        assert_eq!(locks.acquire_referenced("par", "id", b"2", root, LockStrength::Share, &live), Acquired::Yes);
        locks.mark_row_writes("par", &[b"3"], root, &live).unwrap();
        db.prepare_transaction(root, "g", || Ok(())).unwrap();
        // What the session does with its block.
        crate::core::mvcc::owner::OwnerRelease::for_root(&locks, root).leave_prepared();
        drop(locks);
        if restart {
            db = reopened(db, dir.path()).await;
        }

        let live = |tx: TxId| db.transactions.outcome(tx) == InProgress;
        let locks = &db.row_locks;
        let other = db.transactions.begin();
        let held = Acquired::Held(root);
        assert_eq!(locks.acquire_table("par", other, TableMode::AccessExclusive), held);
        assert_eq!(locks.acquire_table("ch", other, TableMode::RowExclusive), held);
        assert_eq!(locks.acquire_table("par", other, TableMode::RowExclusive), Acquired::Yes, "writers go on");
        assert_eq!(locks.acquire_table(&temporary, other, TableMode::AccessExclusive), Acquired::Yes, "the session's own");
        assert_eq!(locks.acquire("par", b"1", other, LockStrength::Update, &live), held);
        assert_eq!(locks.acquire_referenced("par", "id", b"2", other, LockStrength::Update, &live), held);
        assert_eq!(locks.acquire_referenced("par", "id", b"2", other, LockStrength::Share, &live), Acquired::Yes);
        assert_eq!(locks.row_writer_on("par", b"3", other, &live), Some(root));
        db.transactions.abort(other);
        locks.release_all(other);

        db.finish_prepared("g", commit, None, || {}).unwrap();
        assert!(!db.row_locks.txn_holds_rows(root) && !db.row_locks.owner_holds_tables(root));
        let other = db.transactions.begin();
        assert_eq!(db.row_locks.acquire_table("par", other, TableMode::AccessExclusive), Acquired::Yes);
        assert_eq!(db.row_locks.acquire("par", b"1", other, LockStrength::Update, &live), Acquired::Yes);
        assert_eq!(db.row_locks.row_writer_on("par", b"3", other, &live), None);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_ended_under_its_name_is_never_said_to_be_committed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let ids = block(&db);
    db.prepare_transaction(ids.root, "g", || Ok(())).unwrap();

    // Another under the same name takes nothing from the first.
    let second = db.transactions.begin();
    assert!(db.prepare_transaction(second, "g", || panic!("not its name")).unwrap_err().starts_with("42710"));
    assert!(held::path(dir.path(), ids.root).exists() && !held::path(dir.path(), second).exists());
    // One whose notifications cannot be kept is not prepared.
    assert_eq!(db.prepare_transaction(second, "h", || Err("58030: full".to_string())).unwrap_err(), "58030: full");
    assert!(!held::path(dir.path(), second).exists());
    assert_eq!(db.prepared().unwrap().len(), 1);
    db.transactions.abort(second);

    // Aborted by a conflict from another node (`certified::doom_transaction`).
    db.abort_transaction(ids.root);
    let e = db.finish_prepared("g", true, None, || panic!("it did not end")).unwrap_err();
    assert!(e.starts_with("40001"), "{e}");
    db.finish_prepared("g", false, None, || {}).unwrap();
    assert!(db.prepared().unwrap().is_empty());
    assert_eq!(outcomes(&db, &ids), [Aborted; 4]);
}

fn replicating(db: &Database) {
    let config = crate::replication::ReplicationConfig { node_id: 1, ..Default::default() };
    db.replication.set_config(config).unwrap();
    db.open_replication_storage().unwrap();
    db.replication.start_gathering(&db.transactions);
}

/// Breaks when a transaction is committed whose statements no peer is ever
/// sent: they were not gathered, or not all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_the_peers_would_miss_is_not_committed_while_this_node_replicates() {
    for restart in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path()).await;
        let ids = block(&db);
        db.prepare_transaction(ids.root, "g", || Ok(())).unwrap();
        let begun = block(&db);
        if restart {
            db = reopened(db, dir.path()).await;
        }
        replicating(&db);
        let before = db.replication.local_seq();
        for _ in 0..2 {
            let e = db.finish_prepared("g", true, None, || panic!("it did not end")).unwrap_err();
            assert!(e.starts_with("55000") && e.contains("REPLICATION DISABLE"), "{e}");
            assert_eq!(outcomes(&db, &ids), [InProgress, InProgress, InProgress, Aborted], "still prepared");
        }
        if !restart {
            // Its first statements ran before any was gathered.
            let e = db.prepare_transaction(begun.root, "h", || Ok(())).unwrap_err();
            assert!(e.starts_with("55000"), "{e}");
            db.abort_transaction(begun.root);
        }
        // On this node alone, as asked for.
        db.replication.set_active(false);
        db.finish_prepared("g", true, None, || {}).unwrap();
        assert_eq!(outcomes(&db, &ids), [Committed, Committed, Committed, Aborted]);
        assert_eq!(db.replication.local_seq(), before);
    }
}

/// Breaks when a transaction that only locked rows cannot be committed after
/// a restart, though the peers miss nothing of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_only_locked_rows_is_committed_while_this_node_replicates() {
    for restart in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path()).await;
        let root = db.transactions.begin();
        let savepoint = db.transactions.begin_savepoint(root);
        db.transactions.release_savepoint(savepoint);
        let taken = db.row_locks.acquire("t", b"1", root, LockStrength::Update, &|_: TxId| true);
        assert_eq!(taken, Acquired::Yes);
        db.prepare_transaction(root, "g", || Ok(())).unwrap();
        if restart {
            db = reopened(db, dir.path()).await;
        }
        replicating(&db);
        let before = db.replication.local_seq();
        assert!(db.row_locks.txn_holds_rows(root) && !db.transactions.wrote_family(root), "restart {restart}");
        db.finish_prepared("g", true, None, || {}).unwrap();
        assert_eq!([root, savepoint].map(|id| db.transactions.outcome(id)), [Committed; 2]);
        assert!(!db.row_locks.txn_holds_rows(root));
        assert_eq!(db.replication.local_seq(), before);
    }
}

/// Breaks when nothing is said of a statement that the peers run over rows
/// which came after the PREPARE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_of_others_since_the_prepare_are_told_of() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    replicating(&db);
    let kept = |sql: &str| (vec![sql.to_string()], vec!["t".to_string(), "u".to_string()]);
    let over_many = kept("UPDATE t SET n = 1 WHERE n < 5");
    db.replication.stamp_tables(&["t".to_string()], db.replication.clock().now(), 1);
    let at = db.replication.clock().read();
    assert!(db.written_since(&over_many, at).is_empty(), "written before it");
    db.replication.stamp_tables(&["t".to_string()], db.replication.clock().now(), 1);
    assert_eq!(db.written_since(&over_many, at), ["t"]);
    assert_eq!(db.written_since(&kept("INSERT INTO t (n) SELECT n FROM u"), at), ["t"]);
    assert!(db.written_since(&kept("INSERT INTO t (n) VALUES (1)"), at).is_empty(), "the same row everywhere");
    assert!(db.written_since(&over_many, 0).is_empty(), "nobody knows since when");
}

/// Its statements reach the peers also when it commits after a restart, or
/// at a second attempt, once and in their order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn its_statements_are_sent_after_a_restart() {
    for restart in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path()).await;
        replicating(&db);
        for gid in ["kept", "undone"] {
            let ids = block(&db);
            for (tx, sql) in [(ids.root, "one"), (ids.nested, "two"), (ids.undone, "never"), (ids.root, "three")] {
                db.replication.note_statement(tx, &format!("{gid} {sql}"), Some("t"));
            }
            db.prepare_transaction(ids.root, gid, || Ok(())).unwrap();
        }
        if restart {
            db = reopened(db, dir.path()).await;
            replicating(&db);
        }
        let before = db.replication.local_seq();
        db.finish_prepared("undone", false, None, || {}).unwrap();
        db.finish_prepared("kept", true, None, || {}).unwrap();
        assert_eq!(db.replication.local_seq(), before + 1, "restart {restart}");
        let sent = db.replication.log().unwrap().read_after(1, before, 10, 1 << 20).unwrap().0;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].statements, ["kept one", "kept two", "kept three"]);
        assert_eq!(sent[0].tables, ["t"]);
        assert_eq!(db.replication.open_captures(), 0);
    }
}

/// A commit that could not be written down is finished by the next COMMIT
/// PREPARED, and is not taken back by a ROLLBACK PREPARED.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_line_could_not_be_removed_is_finished_later() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let ids = block(&db);
    db.prepare_transaction(ids.root, "g", || Ok(())).unwrap();
    // The replacement cannot be written: its name is a directory's.
    let tmp = dir.path().join(FILE).with_extension("tmp");
    std::fs::create_dir(&tmp).unwrap();
    db.finish_prepared("g", true, None, || panic!("not finished")).unwrap_err();
    assert_eq!(outcomes(&db, &ids), [Committed, Committed, Committed, Aborted]);
    assert!(db.finish_prepared("g", false, None, || {}).unwrap_err().starts_with("55000"));
    std::fs::remove_dir(&tmp).unwrap();
    let mut ended = false;
    db.finish_prepared("g", true, None, || ended = true).unwrap();
    assert!(ended && db.prepared().unwrap().is_empty());
}

/// Another session flushes all the time, as commits do, and the server may
/// stop after any of those flushes: each leaves whole families.
#[test]
fn a_flush_never_writes_part_of_a_prepared_family() {
    const FAMILIES: u64 = 200;
    const IDS: u64 = 2_000;
    let ids = |family: u64| (0..IDS).map(move |i| 8 + family + i * FAMILIES).collect::<Vec<TxId>>();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s");
    let status = StatusLog::open(&path).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|threads| {
        threads.spawn(|| {
            for family in 0..FAMILIES {
                status.record_prepared_family(&ids(family), &[]);
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            done.store(true, std::sync::atomic::Ordering::Release);
        });
        loop {
            let last = done.load(std::sync::atomic::Ordering::Acquire);
            status.flush().unwrap();
            let copy = dir.path().join("copy");
            std::fs::copy(&path, &copy).unwrap();
            let next = StatusLog::open(&copy).unwrap();
            let mut found = [0; FAMILIES as usize];
            for id in next.prepared_at_open() {
                found[((id - 8) % FAMILIES) as usize] += 1;
            }
            assert!(found.iter().all(|n| *n == 0 || *n == IDS), "of {IDS} ids in each family: {found:?}");
            if last {
                assert_eq!(found, [IDS; FAMILIES as usize]);
                break;
            }
        }
    });
}

/// `PREPARE` is answered once its outcome is on disk, also when another
/// session's commit put the record in the log and left the sync for later.
#[test]
fn a_prepare_beside_deferred_flushes_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, _) = crate::core::wal::open_and_recover(&dir.path().to_string_lossy()).unwrap();
    let status = StatusLog::open(dir.path().join("db_transactions.status")).unwrap();
    status.attach_wal(wal.clone()).unwrap();
    let transactions = TransactionManager::new(status);
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|threads| {
        threads.spawn(|| {
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                transactions.flush_deferred().unwrap();
            }
        });
        let mut late = 0;
        for _ in 0..500 {
            let tx = transactions.begin();
            transactions.mark_wrote(tx);
            transactions.prepare(tx).unwrap();
            // Nothing was recorded since: the log's last record is its own.
            late += u32::from(wal.durable_through() < wal.issued_through());
        }
        done.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(late, 0, "answered before the outcome was on disk");
    });
}

/// In a Raft group, when an entry of the transaction may still be applied.
#[cfg(feature = "sharding_raft")]
#[test]
fn an_outcome_waits_until_no_earlier_entry_can_be_applied() {
    let one_leader = |settled, commit, lost, earlier_run| what_to_wait_for(false, settled, commit, lost, earlier_run);
    for (commit, lost, earlier_run) in [(true, true, false), (false, true, false), (true, false, true), (false, false, true)] {
        assert_eq!(one_leader(true, commit, lost, earlier_run), Wait::Nothing, "decided: applied, or never will be");
    }
    assert_eq!(one_leader(false, true, true, false), Wait::Lost);
    assert_eq!(one_leader(false, false, true, false), Wait::Lost, "the group could still commit what was rolled back");
    assert_eq!(one_leader(false, true, false, false), Wait::Log);
    assert_eq!(one_leader(false, false, false, true), Wait::Log, "proposed before the restart, perhaps");
    assert_eq!(one_leader(false, false, false, false), Wait::Nothing, "never proposed");
    let certified = |commit, lost, earlier_run| what_to_wait_for(true, false, commit, lost, earlier_run);
    for commit in [true, false] {
        assert_eq!(certified(commit, true, false), Wait::Entry, "the group could still commit it");
        assert_eq!(certified(commit, false, true), Wait::Entry, "proposed before the restart, perhaps");
        assert_eq!(certified(commit, false, false), Wait::Nothing, "never proposed");
    }
}

/// What a prepared transaction did to sequences is there after a restart: one
/// it altered is its own until it ends, as in PostgreSQL, and is then as the
/// outcome leaves it; and no value it took or set comes a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn its_sequences_go_on_after_a_restart() {
    use std::sync::Arc;
    use crate::pgwire::owner_tests::{ok, send, session};
    for commits in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(open(dir.path()).await);
        let mut s = session(&db);
        for sql in [
            "CREATE SEQUENCE altered",
            "CREATE SEQUENCE placed",
            "CREATE SEQUENCE taken",
            "CREATE TABLE t (id BIGSERIAL PRIMARY KEY, v INT)",
            "CREATE TABLE of_altered (id BIGINT PRIMARY KEY)",
            "CREATE TABLE of_placed (id BIGINT PRIMARY KEY)",
            "CREATE TABLE of_taken (id BIGINT PRIMARY KEY)",
            "INSERT INTO of_altered VALUES (nextval('altered'))",
            "BEGIN",
            "ALTER SEQUENCE altered INCREMENT BY 10",
            "SELECT setval('placed', 100)",
            "INSERT INTO of_taken VALUES (nextval('taken')), (nextval('taken'))",
            "INSERT INTO t (v) VALUES (1), (2), (3)",
            "PREPARE TRANSACTION 'g'",
        ] {
            ok(&db, &mut s, sql).await;
        }
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());

        let db = Arc::new(open(dir.path()).await);
        let mut s = session(&db);
        // Rows of others come after its own, which nobody sees yet.
        ok(&db, &mut s, "INSERT INTO t (v) VALUES (4)").await;
        assert_eq!(ok(&db, &mut s, "SELECT id FROM t WHERE id > 3").await, 1);
        ok(&db, &mut s, "SET lock_timeout = '200ms'").await;
        let e = send(&db, &mut s, "INSERT INTO of_altered VALUES (nextval('altered'))").await.expect_err("it is the transaction's");
        assert!(e.contains("55P03"), "{e}");
        ok(&db, &mut s, if commits { "COMMIT PREPARED 'g'" } else { "ROLLBACK PREPARED 'g'" }).await;

        for _ in 0..2 {
            ok(&db, &mut s, "INSERT INTO of_altered VALUES (nextval('altered'))").await;
        }
        let apart = if commits { 10 } else { 1 };
        let next = format!("SELECT a.id FROM of_altered a JOIN of_altered b ON b.id = a.id + {apart} WHERE a.id > 1");
        assert_eq!(ok(&db, &mut s, &next).await, 1, "commits: {commits}");
        // (A `setval` is not undone.)
        ok(&db, &mut s, "INSERT INTO of_placed VALUES (nextval('placed'))").await;
        assert_eq!(ok(&db, &mut s, "SELECT id FROM of_placed WHERE id > 100").await, 1, "commits: {commits}");
        ok(&db, &mut s, "INSERT INTO of_taken VALUES (nextval('taken'))").await;
        assert_eq!(ok(&db, &mut s, "SELECT id FROM of_taken WHERE id > 2").await, 1, "commits: {commits}");
        assert_eq!(ok(&db, &mut s, "SELECT id FROM t").await, if commits { 4 } else { 1 });
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }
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
    use crate::core::ledger_hooks::{self, Chained, LedgerHooks, LedgerReply, LedgerRequest, WriteKind};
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
            db.prepare_transaction(tx, "g", || Ok(())).unwrap();
            if restart {
                db = reopened(db, dir.path()).await;
                // As a new process has it.
                ledger.pending.lock().unwrap().clear();
            }
            assert!(ledger.chained.lock().unwrap().is_empty(), "an entry stays for good");
            assert_eq!(db.ledger_moment().chained(tx), Ok(Chained::Later), "its rows do not count yet");
            db.finish_prepared("g", commit, None, || {}).unwrap();
            let stands = if commit { Chained::Committed } else { Chained::NotCommitted };
            assert_eq!(db.ledger_moment().chained(tx), Ok(stands), "restart {restart}");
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

/// The child half of the test above. Mutation: `what_to_wait_for` does not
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
    let run = async |sql: &str| {
        let answer = crate::core::database::run_native_query_for_tests(sql, db.clone()).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
        crate::core::row::row::vec_into_rows(answer.get(1..).unwrap_or_default()).map_or(0, |rows| rows.len())
    };
    run("CREATE TABLE t (id BIGINT PRIMARY KEY)").await;
    let id = db.relation("t").unwrap().schema().fields.iter().find(|f| f.name == "id").map(|f| (f.write_order as u32, f.db_type.to_byte())).unwrap();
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
        let ops = vec![capture::Op::Insert { table: "t".to_string(), row: vec![(id.0, id.1, (origin_tx as i64).to_le_bytes().to_vec())] }];
        capture::encode(&capture::Command { origin_node: 1, origin_tx, database: "postgres".to_string(), ops, cert, clock: 0 })
    };
    // As after a COMMIT PREPARED with no answer.
    let prepared = |gid: &str| {
        let tx = db.transactions.begin();
        db.transactions.mark_wrote(tx);
        db.prepare_transaction(tx, gid, || Ok(())).unwrap();
        in_set(&UNKNOWN, |u| u.insert((db.id, tx)));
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
    let refused = db.finish_prepared("went", false, None, || {}).err().unwrap();
    assert!(refused.starts_with("55000"), "{refused}");
    answer.await.unwrap().unwrap();
    db.finish_prepared("went", true, None, || {}).unwrap();
    db.finish_prepared("never", false, None, || {}).unwrap();
    // (What the group has of it is written from its entry.)
    assert_eq!(run(&format!("SELECT id FROM t WHERE id = {went}")).await, 1);
    assert_eq!(run(&format!("SELECT id FROM t WHERE id = {never}")).await, 0);
    assert_eq!(db.transactions.outcome(never), Aborted);
    assert_eq!(group.reads().halted(), None);
}
