//! A restore at a mark is the database at that instant: exactly the commits
//! before it, and the prepared transactions of it.

use rclite::Arc;

use super::super::activity_tests::{config, init_globals, ok, path_str};
use super::super::manifest::RecoveryTarget;
use super::super::{BackupService, fake_s3, restore_from};
use super::*;
use crate::core::database::Database;
use crate::core::rql::executor::{execute, execute_in_txn};
use crate::core::rql::lexer_s1::recognize_query_purpose;

async fn ids(db: &Arc<Database>) -> Vec<i32> {
    let out = execute(recognize_query_purpose("SELECT id FROM t ORDER BY id").unwrap(), db.clone()).await;
    assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out[1..]));
    crate::core::row::row::vec_into_rows(&out[1..])
        .unwrap()
        .iter()
        .map(|r| i32::from_le_bytes(r.columns[0].data.into_slice().try_into().unwrap()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_at_a_mark_holds_the_commits_before_it() {
    init_globals();
    let s3 = fake_s3::start();
    let base = tempfile::tempdir().unwrap();
    let live = base.path().join("live");
    std::fs::create_dir_all(&live).unwrap();
    let live_str = path_str(&live);
    let db = Arc::new(Database::new(&live_str).await);
    ok(&db, "CREATE TABLE t (id INT, note STRING)").await;
    ok(&db, "INSERT INTO t (id, note) VALUES (1, 'snapshot')").await;
    let cfg = config(&s3, 0);
    let service = BackupService::connect(cfg.clone(), &live_str).await.expect("connect");
    service.snapshot_now().await.expect("snapshot");
    ok(&db, "INSERT INTO t (id, note) VALUES (2, 'before')").await;

    // A transaction prepared before the mark and decided after it: at the
    // mark it is prepared. One finished before it is not.
    let write = async |tx, id: i32| {
        let sql = format!("INSERT INTO t (id, note) VALUES ({id}, 'prepared')");
        let out = execute_in_txn(recognize_query_purpose(&sql).unwrap(), db.clone(), tx).await;
        assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out[1..]));
    };
    #[cfg(feature = "sharding_2pc")]
    let (undecided, held) = {
        let (done, open) = (db.transactions.begin(), db.transactions.begin());
        write(done, 10).await;
        write(open, 11).await;
        // As a session's statement in the block takes them.
        let locked = crate::core::mvcc::row_locks::HeldLocks {
            tables: vec![("t".to_string(), crate::core::mvcc::table_locks::TableMode::RowExclusive)],
            ..db.row_locks.held_by_block(open)
        };
        db.row_locks.retake(open, &locked).unwrap();
        let held = db.row_locks.held_by_block(open);
        db.prepare_transaction(done, "rdb2pc:gw:done", || Ok(())).unwrap();
        db.finish_prepared("rdb2pc:gw:done", true, None, || {}).unwrap();
        db.prepare_transaction(open, "rdb2pc:gw:open", || Ok(())).unwrap();
        (open, held)
    };
    #[cfg(not(feature = "sharding_2pc"))]
    let _ = &write;

    let mark = service.take_mark("m'1", None).await.expect("mark");
    assert!(service.take_mark("m'1", None).await.unwrap_err().to_string().starts_with("42710"), "one name, one point");
    ok(&db, "INSERT INTO t (id, note) VALUES (3, 'after')").await;
    #[cfg(feature = "sharding_2pc")]
    db.finish_prepared("rdb2pc:gw:open", true, None, || {}).unwrap();
    assert_eq!(service.marks().await.unwrap(), vec![(mark.clone(), false, false)], "waiting for a flush");
    service.archive_wal_barrier().await.expect("archive");
    let all = service.marks().await.unwrap();
    assert_eq!(all.len(), 1);
    assert!(all[0].1 && all[0].2, "archived and restorable: {all:?}");
    assert!(read_pending(&live).unwrap().is_empty());

    let to = base.path().join("restored");
    restore_from(&cfg, &to, RecoveryTarget::Mark("m'1".to_string())).await.expect("restore");
    let copy = Arc::new(Database::new(&path_str(&to)).await);
    #[cfg(feature = "sharding_2pc")]
    {
        assert_eq!(ids(&copy).await, [1, 2, 10], "the undecided one is not visible");
        assert_eq!(copy.prepared().unwrap().into_iter().collect::<Vec<_>>(), [("rdb2pc:gw:open".to_string(), undecided)]);
        let locks = copy.row_locks.held_by_block(undecided);
        assert!(!locks.tables.is_empty(), "its locks came with it");
        assert_eq!(locks, held);
        copy.finish_prepared("rdb2pc:gw:open", false, None, || {}).unwrap();
        assert!(copy.prepared().unwrap().is_empty());
    }
    #[cfg(not(feature = "sharding_2pc"))]
    assert_eq!(ids(&copy).await, [1, 2]);
    ok(&copy, "INSERT INTO t (id, note) VALUES (4, 'on')").await;
    // (In the order of their ids, not of their writes.)
    let committed: &[i32] = if cfg!(feature = "sharding_2pc") { &[1, 2, 4, 10] } else { &[1, 2, 4] };
    assert_eq!(ids(&copy).await, committed);

    let none = restore_from(&cfg, &base.path().join("none"), RecoveryTarget::Mark("m2".to_string())).await.unwrap_err();
    assert!(none.to_string().contains("no backup mark named \"m2\"") && none.to_string().contains("m'1"), "{none}");
    assert!(service.drop_mark("m'1").await.unwrap());
    assert!(!service.drop_mark("m'1").await.unwrap());

    drop(db);
    drop(copy);
    crate::core::wal::remove_for(&live_str);
    crate::core::wal::remove_for(&path_str(&to));
}

/// A mark that falls between a COMMIT PREPARED's outcome and the end of its
/// line holds the transaction committed, all its rows, and not prepared.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mark_between_an_outcome_and_the_end_of_its_line_holds_the_outcome() {
    init_globals();
    let s3 = fake_s3::start();
    let base = tempfile::tempdir().unwrap();
    let live = base.path().join("live");
    std::fs::create_dir_all(&live).unwrap();
    let live_str = path_str(&live);
    let db = Arc::new(Database::new(&live_str).await);
    ok(&db, "CREATE TABLE t (id INT, note STRING)").await;
    ok(&db, "INSERT INTO t (id, note) VALUES (1, 'snapshot')").await;
    let cfg = config(&s3, 0);
    let service = BackupService::connect(cfg.clone(), &live_str).await.expect("connect");
    service.snapshot_now().await.expect("snapshot");

    let tx = db.transactions.begin();
    for id in [10, 11] {
        let sql = format!("INSERT INTO t (id, note) VALUES ({id}, 'prepared')");
        let out = execute_in_txn(recognize_query_purpose(&sql).unwrap(), db.clone(), tx).await;
        assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out[1..]));
    }
    db.prepare_transaction(tx, "rdb2pc:gw:between", || Ok(())).unwrap();
    // `Database::end_prepared`, as far as the outcome.
    let family = db.commit_written_transaction(tx).unwrap();
    db.log_ended(false).unwrap();
    db.sync_own_location().unwrap();
    let mark = service.take_mark("between", None).await.expect("mark");
    assert_eq!(mark.prepared.len(), 1, "its line is still there");
    service.archive_wal_barrier().await.expect("archive");

    let to = base.path().join("restored");
    restore_from(&cfg, &to, RecoveryTarget::Mark("between".to_string())).await.expect("restore");
    let copy = Arc::new(Database::new(&path_str(&to)).await);
    assert_eq!(ids(&copy).await, [1, 10, 11]);
    assert!(copy.prepared().unwrap().is_empty(), "nothing is left to roll back");

    drop(family);
    drop(db);
    drop(copy);
    crate::core::wal::remove_for(&live_str);
    crate::core::wal::remove_for(&path_str(&to));
}

/// `rdb-shard backup` waits for the decided transactions of every database
/// in the backup, not of the one it is connected to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_prepared_transactions_of_every_database_are_listed() {
    init_globals();
    let s3 = fake_s3::start();
    let base = tempfile::tempdir().unwrap();
    let (root, shop) = (path_str(base.path()), path_str(&base.path().join("shop")));
    let db = Arc::new(Database::new(&root).await);
    std::fs::create_dir_all(&shop).unwrap();
    let other = Arc::new(Database::new(&shop).await);
    ok(&other, "CREATE TABLE t (id INT)").await;
    let service = BackupService::connect(config(&s3, 0), &root).await.expect("connect");
    let none = |name: &str| -> (String, Option<String>) { (name.to_string(), None) };
    assert_eq!(service.prepared_everywhere().unwrap(), [none("default"), none("shop")]);
    #[cfg(feature = "sharding_2pc")]
    {
        let tx = other.transactions.begin();
        let out = execute_in_txn(recognize_query_purpose("INSERT INTO t (id) VALUES (1)").unwrap(), other.clone(), tx).await;
        assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out[1..]));
        other.prepare_transaction(tx, "rdb2pc:gw:1", || Ok(())).unwrap();
        let listed = service.prepared_everywhere().unwrap();
        assert_eq!(listed, [none("default"), ("shop".to_string(), Some("rdb2pc:gw:1".to_string()))]);
        other.finish_prepared("rdb2pc:gw:1", true, None, || {}).unwrap();
        assert_eq!(service.prepared_everywhere().unwrap(), [none("default"), none("shop")]);
    }
    drop(db);
    drop(other);
    crate::core::wal::remove_for(&root);
    crate::core::wal::remove_for(&shop);
}

/// A mark goes with the last snapshot it can be restored from, and one
/// taken with no snapshot before it is never called restorable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mark_goes_with_the_snapshots_it_needs() {
    init_globals();
    let s3 = fake_s3::start();
    let base = tempfile::tempdir().unwrap();
    let live_str = path_str(base.path());
    let db = Arc::new(Database::new(&live_str).await);
    ok(&db, "CREATE TABLE t (id INT)").await;
    let service = BackupService::connect(config(&s3, 0), &live_str).await.expect("connect");
    service.snapshot_now().await.expect("snapshot");
    ok(&db, "INSERT INTO t (id) VALUES (1)").await;
    service.take_mark("m", None).await.expect("mark");
    service.archive_wal_barrier().await.expect("archive");
    assert!(service.marks().await.unwrap()[0].2);
    ok(&db, "INSERT INTO t (id) VALUES (2)").await;
    service.snapshot_now().await.expect("a second snapshot");
    assert!(service.marks().await.unwrap()[0].2, "the first still serves it");
    service.prune_keeping(1).await.expect("prune");
    assert!(service.marks().await.unwrap().is_empty());
    drop(db);
    crate::core::wal::remove_for(&live_str);
}

#[cfg(feature = "sharding")]
#[test]
fn a_restored_shard_serves_the_marks_map_and_refuses_another() {
    use crate::core::shard::{ownership, start};
    use rasterizeddb_router::ShardMap;
    use rasterizeddb_router::shard_map::ShardInfo;
    let dir = tempfile::tempdir().unwrap();
    let shards = |port: u16| (0..2).map(|i| ShardInfo { id: i, addr: format!("shard{i}:{port}"), standbys: vec![] }).collect();
    let map = ShardMap::initial(0xabc, shards(7700)).unwrap();
    let mark = BackupMark {
        name: "m".to_string(),
        taken_at: 1,
        lsns: vec![CutLsn { database: String::new(), lsn: Some(5) }],
        segment_sequence: 1,
        prepared: vec![PreparedAt {
            database: "shop".to_string(),
            gid: "rdb2pc:g:1".to_string(),
            transaction: 7,
            savepoints: vec![8, 9],
            held: "aGVsZA==".to_string(),
        }],
        shard: Some(ShardAt { shard: 1, map_epoch: map.epoch(), map_digest: String::new(), map: map.to_text(), signature: None }),
    };
    // What the snapshot copied, of another moment.
    std::fs::create_dir_all(dir.path().join("shop")).unwrap();
    std::fs::create_dir_all(dir.path().join("raft")).unwrap();
    for f in ["rdb_prepared", "rdb_2pc_decisions", ownership::STATE_FILE] {
        std::fs::write(dir.path().join(f), "stale 1\n").unwrap();
    }
    apply(dir.path(), &mark, &[String::new(), "shop".to_string()]).unwrap();
    let gone = |f: &str| !dir.path().join(f).exists();
    assert!(gone("rdb_prepared") && gone("rdb_2pc_decisions") && gone(ownership::STATE_FILE) && gone("raft"));
    assert_eq!(std::fs::read_to_string(dir.path().join("shop/rdb_prepared")).unwrap(), "rdb2pc:g:1 7\t8,9\n");
    assert_eq!(std::fs::read(dir.path().join("shop/rdb_prepared.7")).unwrap(), b"held");
    assert!(dir.path().join("shop").join(RESET_APPLIED_FILE).exists());
    assert_eq!(start::recorded_epoch(dir.path()).unwrap(), Some((map.epoch(), map.digest())));

    check_first_map(dir.path(), &map, 1).unwrap();
    let moved = map.reassign(0, 16, 1).unwrap();
    assert!(check_first_map(dir.path(), &moved, 1).unwrap_err().contains("restored at a cluster backup mark"));
    map_changed(dir.path()).unwrap();
    check_first_map(dir.path(), &moved, 1).unwrap();
}
