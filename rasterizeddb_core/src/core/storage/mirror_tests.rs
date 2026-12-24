//! The mirror on its own files and logs, without a database above it. The
//! same through one is in `placement_tests`.

use super::*;
use crate::core::storage_providers::file_sync::failed_appends::{FAIL_APPEND_TO, FAIL_INPLACE_IN, SHORT_INPLACE};

struct Pair {
    root: tempfile::TempDir,
    backup: tempfile::TempDir,
}

impl Pair {
    fn new() -> Pair {
        Pair { root: tempfile::tempdir().unwrap(), backup: tempfile::tempdir().unwrap() }
    }

    fn with_logs() -> Pair {
        let pair = Pair::new();
        pair.open_logs();
        pair
    }

    fn open_logs(&self) {
        for dir in [&self.root, &self.backup] {
            let dir = dir.path().to_string_lossy().into_owned();
            let (wal, _) = crate::core::wal::open_and_recover(&dir).unwrap();
            crate::core::wal::install_for(&dir, wal);
        }
    }

    fn close_logs(&self) {
        for dir in [&self.root, &self.backup] {
            let dir = dir.path().to_string_lossy().into_owned();
            if let Some(wal) = crate::core::wal::wal_for(&dir) {
                wal.sync_pending().unwrap();
            }
            crate::core::wal::remove_for(&dir);
        }
    }

    async fn attach(&self, name: &str) -> MirrorStorageProvider {
        let backup = self.backup.path().to_string_lossy().into_owned();
        MirrorStorageProvider::attach(&self.root.path().to_string_lossy(), &[backup], name).await
    }

    fn primary(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.root.path().join(name)).unwrap()
    }

    fn copy(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.backup.path().join(name)).unwrap()
    }

    fn assert_same(&self, name: &str, when: &str) {
        let (primary, copy) = (self.primary(name), self.copy(name));
        assert_eq!(primary.len(), copy.len(), "{when}: {name}: the lengths differ");
        let first = primary.iter().zip(&copy).position(|(a, b)| a != b);
        assert!(first.is_none(), "{when}: {name}: the copy differs at byte {first:?}");
    }

    /// What the mirror keeps about itself in the backup location.
    fn notes(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.backup.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with("__mirror_") && n != compared::FILE)
            .collect();
        names.sort();
        names
    }
}

/// Appends at once to one file, of lengths that tell them apart: without the copy lock over the primary's append and the
/// backup's, two landed A, B in the one and B, A in the other, and every
/// offset recorded for them named another record in the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn appends_at_once_land_alike_in_every_copy() {
    let pair = Pair::with_logs();
    let shared = pair.attach("ma.db").await;
    let mut tasks = Vec::new();
    for task in 0..16u8 {
        let io = shared.clone();
        tasks.push(tokio::spawn(async move {
            let mut landed = Vec::new();
            for i in 0..100usize {
                let record = vec![task + 1; 1 + (task as usize * 37 + i * 13) % 300];
                let at = if i % 2 == 0 {
                    io.append_data_returning_offset(&record, true).await
                } else {
                    let (at, token) = io.append_data_txn(io.begin_txn(), &record).await;
                    io.commit_durable(token).await.unwrap();
                    at
                };
                landed.push((at as usize, record));
            }
            landed
        }));
    }
    let mut landed = Vec::new();
    for task in tasks {
        landed.extend(task.await.unwrap());
    }
    drop(shared);
    pair.close_logs();
    pair.assert_same("ma.db", "after the appends");
    let copy = pair.copy("ma.db");
    for (at, record) in landed {
        assert!(copy[at..at + record.len()] == record[..], "the copy has another record at {at}");
    }
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
}

/// A copy a version before 1.2.10 left with the records in another order: the
/// same length, and no mark. Compared and rebuilt at the first open, and not
/// compared again at the second.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_copy_that_differs_is_rebuilt_once() {
    let pair = Pair::new();
    let mut old = vec![7u8; 3 * RESYNC_CHUNK];
    std::fs::write(pair.root.path().join("mo.db"), &old).unwrap();
    std::fs::write(pair.root.path().join("me.db"), &old).unwrap();
    std::fs::write(pair.backup.path().join("me.db"), &old).unwrap();
    old[2 * RESYNC_CHUNK + 5] = 8;
    std::fs::write(pair.backup.path().join("mo.db"), &old).unwrap();

    pair.open_logs();
    drop(pair.attach("mo.db").await);
    drop(pair.attach("me.db").await);
    pair.assert_same("mo.db", "after the first open");
    pair.assert_same("me.db", "after the first open");
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
    let noted = pair.copy(compared::FILE);
    pair.close_logs();

    // Nothing but a comparison sees this: were one made, it would be undone.
    let mut changed = pair.copy("mo.db");
    changed[5] = 9;
    std::fs::write(pair.backup.path().join("mo.db"), &changed).unwrap();
    pair.open_logs();
    drop(pair.attach("mo.db").await);
    assert_eq!(pair.copy("mo.db")[5], 9, "the copy was compared at a second open");
    assert_eq!(pair.copy(compared::FILE), noted);

    // Until the location starts over.
    start_over(&pair.backup.path().to_string_lossy()).unwrap();
    drop(pair.attach("mo.db").await);
    pair.close_logs();
    pair.assert_same("mo.db", "after the location started over");
}

/// A rebuild that cannot be finished leaves the old copy whole and says so;
/// the next open makes it good.
#[tokio::test(flavor = "multi_thread")]
async fn a_rebuild_that_fails_keeps_the_old_copy() {
    let pair = Pair::new();
    std::fs::write(pair.root.path().join("mf.db"), vec![1u8; 5000]).unwrap();
    std::fs::write(pair.backup.path().join("mf.db"), vec![2u8; 4000]).unwrap();
    // Where the new copy is written there is a directory.
    let taken = pair.backup.path().join("__mirror_new.mf.db");
    std::fs::create_dir(&taken).unwrap();

    pair.open_logs();
    let first = pair.attach("mf.db").await;
    assert_eq!(pair.copy("mf.db"), vec![2u8; 4000], "the old copy was changed");
    // As a table opens its pointers file, by the seed and then by itself.
    drop(pair.attach("mf.db").await);
    assert_eq!(pair.copy("mf.db"), vec![2u8; 4000], "a second open changed the old copy");
    drop(first);
    let dir = pair.backup.path();
    assert_eq!(pair.notes(), ["__mirror_behind.mf.db", "__mirror_incomplete", "__mirror_new.mf.db"]);
    assert!(copy_check::refuse(dir).is_err(), "a copy left behind would open as a database");
    pair.close_logs();

    std::fs::remove_dir(&taken).unwrap();
    pair.open_logs();
    copy_check::begin(dir);
    drop(pair.attach("mf.db").await);
    assert!(BehindMark::left_in(dir).is_empty());
    copy_check::complete(dir);
    pair.close_logs();
    pair.assert_same("mf.db", "after the next open");
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
}

/// The backup's log still has the records of the file a rebuild replaced. A
/// replay must not write them into the new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_replay_leaves_a_rebuilt_copy_alone() {
    let pair = Pair::with_logs();
    let backup = pair.backup.path().to_string_lossy().into_owned();
    {
        let old = LocalStorageProvider::new(&backup, Some("ml.db")).await;
        old.append_data(&[9u8; 600], true).await;
    }
    std::fs::write(pair.root.path().join("ml.db"), vec![3u8; 600]).unwrap();
    let io = pair.attach("ml.db").await;
    io.append_data(&[4u8; 50], true).await;
    drop(io);
    pair.close_logs();
    pair.assert_same("ml.db", "after the rebuild");
    pair.open_logs();
    pair.close_logs();
    pair.assert_same("ml.db", "after the replay");
}

/// A backup append that fails puts every later one at another offset: the
/// mark stays, and the next open rebuilds the copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_backup_append_is_marked_and_made_good() {
    let pair = Pair::with_logs();
    let io = pair.attach("mg.db").await;
    io.append_data(&[1u8; 100], true).await;
    let dir = pair.backup.path().file_name().unwrap().to_string_lossy().into_owned();
    FAIL_APPEND_TO.lock().push(format!("{dir}/mg.db"));
    let (at, token) = io.append_data_txn(io.begin_txn(), &[2u8; 100]).await;
    io.commit_durable(token).await.expect("a statement does not fail for its backup copy");
    assert_eq!(at, 100);
    assert_eq!(pair.notes(), ["__mirror_behind.mg.db", "__mirror_incomplete"]);
    // Said, and kept, whatever follows.
    io.append_data(&[3u8; 100], true).await;
    assert_eq!(pair.notes(), ["__mirror_behind.mg.db", "__mirror_incomplete"]);
    drop(io);
    pair.close_logs();
    assert_eq!(pair.primary("mg.db").len(), 300);

    pair.open_logs();
    copy_check::begin(pair.backup.path());
    drop(pair.attach("mg.db").await);
    copy_check::complete(pair.backup.path());
    pair.close_logs();
    pair.assert_same("mg.db", "after the next open");
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
}

/// The database is closed and opened again in one process, and something of
/// the closed one has the copy open still, as a table's background task may.
/// Taken for an instance that had tried, it kept the copy behind. One that did
/// try, in this open, is not followed.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_left_behind_is_rebuilt_at_a_reopen_beside_a_closed_tables_tasks() {
    let pair = Pair::with_logs();
    let (root, backup) = (pair.root.path().to_string_lossy().into_owned(), pair.backup.path().to_string_lossy().into_owned());
    let old = pair.attach("mh.db").await;
    old.append_data(&[1u8; 100], true).await;
    FAIL_INPLACE_IN.lock().push(backup.clone());
    let token = old.write_data_txn(old.begin_txn(), 10, &[2u8; 20]).await;
    old.commit_durable(token).await.unwrap();
    assert_eq!(pair.copy("mh.db"), [1u8; 100], "the copy was written");
    assert_eq!(pair.notes(), ["__mirror_behind.mh.db", "__mirror_incomplete"]);
    // The table's second open, in the open that found it wrong.
    drop(pair.attach("mh.db").await);
    assert_eq!(pair.copy("mh.db"), [1u8; 100], "a copy that was left wrong is emptied under who has it open");
    pair.close_logs();

    pair.open_logs();
    begin(&root, std::slice::from_ref(&backup)).unwrap();
    let new = pair.attach("mh.db").await;
    pair.assert_same("mh.db", "after the reopen");
    copy_check::complete(pair.backup.path());
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
    new.append_data(&[3u8; 50], true).await;
    drop((old, new));
    pair.close_logs();
    pair.assert_same("mh.db", "after an append");
}

/// What is left of the closed database fails the copy only after the new open
/// began, and before that has come to the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_a_closed_table_fails_during_the_reopen_is_rebuilt() {
    let pair = Pair::with_logs();
    let (root, backup) = (pair.root.path().to_string_lossy().into_owned(), pair.backup.path().to_string_lossy().into_owned());
    let old = pair.attach("mi.db").await;
    old.append_data(&[1u8; 100], true).await;
    begin(&root, std::slice::from_ref(&backup)).unwrap();
    FAIL_INPLACE_IN.lock().push(backup.clone());
    let token = old.write_data_txn(old.begin_txn(), 10, &[2u8; 20]).await;
    old.commit_durable(token).await.unwrap();
    assert_eq!(pair.copy("mi.db"), [1u8; 100], "the copy was written");
    let new = pair.attach("mi.db").await;
    pair.assert_same("mi.db", "after the reopen");
    // Of the whole location, and safe: a write to it did fail in this open.
    assert_eq!(pair.notes(), ["__mirror_incomplete"]);
    drop((old, new));
    pair.close_logs();
}

/// The mark of a copy that a write did not reach could not be written. It is
/// there before the copy is emptied to be rebuilt in place.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_rebuilt_in_place_has_its_mark_though_an_earlier_one_failed() {
    let pair = Pair::with_logs();
    let (root, backup) = (pair.root.path().to_string_lossy().into_owned(), pair.backup.path().to_string_lossy().into_owned());
    let old = pair.attach("mj.db").await;
    old.append_data(&[1u8; 100], true).await;
    let mark = pair.backup.path().join("__mirror_behind.mj.db");
    // Where the mark is written there is a directory.
    std::fs::create_dir(&mark).unwrap();
    FAIL_INPLACE_IN.lock().push(backup.clone());
    let token = old.write_data_txn(old.begin_txn(), 10, &[2u8; 20]).await;
    old.commit_durable(token).await.unwrap();
    std::fs::remove_dir(&mark).unwrap();
    begin(&root, std::slice::from_ref(&backup)).unwrap();
    let seen = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (sees, at) = (seen.clone(), mark.clone());
    test_hooks::AT_REBUILT.lock().push((pair.backup.path().to_path_buf(), Box::new(move || sees.lock().push(at.is_file()))));
    let new = pair.attach("mj.db").await;
    assert_eq!(*seen.lock(), [true], "the copy was rewritten without its mark");
    pair.assert_same("mj.db", "after the reopen");
    assert!(!mark.exists());
    drop((old, new));
    pair.close_logs();
}

/// A copy whose mark could not be written is as long as its primary: the next
/// process compares it, whatever was known of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_could_not_be_marked_is_compared_at_the_next_start() {
    let pair = Pair::with_logs();
    let io = pair.attach("mk.db").await;
    io.append_data(&[1u8; 100], true).await;
    drop(io);
    // Compared, now that there is something in it, and known from here on.
    let io = pair.attach("mk.db").await;
    assert!(pair.copy(compared::FILE).ends_with(b"\tmk.db\n"));
    let mark = pair.backup.path().join("__mirror_behind.mk.db");
    std::fs::create_dir(&mark).unwrap();
    FAIL_INPLACE_IN.lock().push(pair.backup.path().to_string_lossy().into_owned());
    let token = io.write_data_txn(io.begin_txn(), 10, &[2u8; 20]).await;
    io.commit_durable(token).await.unwrap();
    drop(io);
    pair.close_logs();
    assert_eq!(pair.copy("mk.db"), [1u8; 100], "the copy was written");
    std::fs::remove_dir(&mark).unwrap();
    // What only this process knows.
    MARKS.lock().remove(&mark);

    pair.open_logs();
    drop(pair.attach("mk.db").await);
    pair.close_logs();
    pair.assert_same("mk.db", "after the next start");
}

/// An append the primary refuses reaches no copy. Taken by the copy, it made
/// a file longer than accounted for and its copy equally long with other
/// bytes, which no later open looks at again.
#[tokio::test(flavor = "multi_thread")]
async fn an_append_the_primary_refuses_is_in_no_copy() {
    for at_once in [false, true] {
        let pair = Pair::with_logs();
        let io = pair.attach("mp.db").await;
        io.append_data(&[1u8; 100], true).await;
        drop(io);
        // The end is only asked for at the first append after an open.
        let io = pair.attach("mp.db").await;
        let mut file = std::fs::File::options().append(true).open(pair.root.path().join("mp.db")).unwrap();
        file.write_all(&[9u8; 64]).unwrap();
        if at_once {
            io.append_data(&[2u8; 64], true).await;
        } else {
            let (_, token) = io.append_data_txn(io.begin_txn(), &[2u8; 64]).await;
            io.commit_durable(token).await.expect_err("a refused append committed");
        }
        assert_eq!(pair.primary("mp.db").len(), 164, "the append was not refused");
        assert_eq!(pair.copy("mp.db"), [1u8; 100], "the copy took what the primary refused");
        drop(io);
        pair.close_logs();

        pair.open_logs();
        drop(pair.attach("mp.db").await);
        pair.close_logs();
        pair.assert_same("mp.db", "after the next open");
    }
}

/// A record the primary's log refuses is zeros in its file, and as many zeros
/// in the copy. Left out of the copy, as it was, it put every later record one
/// place too low there, and the copy was behind until the next start.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_the_primarys_log_refuses_is_zeros_in_the_copy_too() {
    use crate::core::wal::test_hooks::SHORT_WAL_WRITE;
    for at_once in [false, true] {
        let pair = Pair::with_logs();
        for dir in [&pair.root, &pair.backup] {
            std::fs::write(dir.path().join("mz_schema.db"), b"x").unwrap();
        }
        let io = pair.attach("mz_pointers.db").await;
        io.append_data(&[1u8; 74], true).await;
        // The primary's log is the first one written to.
        SHORT_WAL_WRITE.with(|h| h.set(Some(3)));
        if at_once {
            io.append_data(&[2u8; 37], true).await;
        } else {
            let (_, token) = io.append_data_txn(io.begin_txn(), &[2u8; 37]).await;
            io.commit_durable(token).await.expect_err("a refused append committed");
        }
        assert_eq!(pair.primary("mz_pointers.db")[74..], [0u8; 37], "the append was not refused");
        pair.assert_same("mz_pointers.db", "after the refusal");

        let (at, token) = io.append_data_txn(io.begin_txn(), &[3u8; 37]).await;
        io.commit_durable(token).await.unwrap();
        assert_eq!(at, 111);
        pair.assert_same("mz_pointers.db", "after the next append");
        assert!(pair.notes().is_empty(), "{:?}", pair.notes());

        // Row bytes stay in both.
        let rows = pair.attach("mz.db").await;
        SHORT_WAL_WRITE.with(|h| h.set(Some(3)));
        let (_, token) = rows.append_data_txn(rows.begin_txn(), &[4u8; 50]).await;
        rows.commit_durable(token).await.expect_err("a refused append committed");
        let (_, token) = rows.append_data_txn(rows.begin_txn(), &[5u8; 50]).await;
        rows.commit_durable(token).await.unwrap();
        pair.assert_same("mz.db", "after a refused row");
        assert!(pair.notes().is_empty(), "{:?}", pair.notes());
        drop((io, rows));
        pair.close_logs();
    }
}

/// An overwrite the primary refuses, or fails and puts back, reaches no copy.
/// The copy took it: the same length, other bytes, and no mark, so a failover
/// brought back a write its statement had been told had failed.
#[tokio::test]
async fn an_overwrite_the_primary_does_not_keep_is_in_no_copy() {
    // Without a log the primary writes at once, here a part of it, and puts
    // the old bytes back.
    let pair = Pair::new();
    let io = pair.attach("mw.db").await;
    io.append_data(&[1u8; 100], true).await;
    SHORT_INPLACE.set(Some(5));
    io.write_data(10, &[2u8; 20]).await;
    assert!(SHORT_INPLACE.take().is_none(), "nothing failed");
    assert_eq!(pair.primary("mw.db"), [1u8; 100]);
    assert_eq!(pair.copy("mw.db"), [1u8; 100], "write_data gave the copy what the primary put back");
    SHORT_INPLACE.set(Some(5));
    let token = io.write_data_txn(io.begin_txn(), 10, &[2u8; 20]).await;
    assert_eq!(token, 0);
    assert_eq!(pair.copy("mw.db"), [1u8; 100], "write_data_txn gave the copy what the primary put back");
    io.commit_durable(token).await.expect_err("a failed overwrite committed");
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
    // One that succeeds is in both.
    let token = io.write_data_txn(io.begin_txn(), 10, &[3u8; 20]).await;
    io.commit_durable(token).await.unwrap();
    io.write_data(40, &[4u8; 20]).await;
    assert_eq!((pair.primary("mw.db")[10], pair.primary("mw.db")[40]), (3, 4));
    pair.assert_same("mw.db", "after two overwrites");

    // With one, the primary refuses it.
    let pair = Pair::with_logs();
    let io = pair.attach("mw.db").await;
    io.append_data(&[1u8; 100], true).await;
    let root = pair.root.path().to_string_lossy().into_owned();
    FAIL_INPLACE_IN.lock().push(root.clone());
    io.write_data(10, &[2u8; 20]).await;
    assert!(!FAIL_INPLACE_IN.lock().contains(&root), "nothing failed");
    assert_eq!(pair.primary("mw.db"), [1u8; 100]);
    assert_eq!(pair.copy("mw.db"), [1u8; 100], "the copy took what the primary's log refused");
    io.write_data(10, &[3u8; 20]).await;
    assert_eq!(pair.primary("mw.db")[10], 3);
    drop(io);
    pair.close_logs();
    pair.assert_same("mw.db", "after an overwrite");
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());
}

/// A write that leaves it open what the primary holds (cut short past its
/// end, not flushed, or a seek write that failed) is not made to the copy,
/// which is marked and made good at the next open.
#[tokio::test]
async fn a_copy_of_a_primary_in_doubt_is_marked() {
    for how in ["past the end", "not flushed", "token 0 not flushed", "seek"] {
        let pair = Pair::new();
        let io = pair.attach("mi.db").await;
        io.append_data(&[1u8; 100], true).await;
        match how {
            "past the end" => {
                SHORT_INPLACE.set(Some(15));
                io.write_data(90, &[2u8; 20]).await;
                assert_eq!(pair.primary("mi.db").len(), 105);
            }
            "not flushed" => {
                io.primary.fail_next_flush_for_tests();
                io.write_data(10, &[2u8; 20]).await;
            }
            "token 0 not flushed" => {
                io.primary.fail_next_flush_for_tests();
                let token = io.write_data_txn(io.begin_txn(), 10, &[2u8; 20]).await;
                io.commit_durable(token).await.expect_err("a lost flush committed");
            }
            _ => {
                FAIL_INPLACE_IN.lock().push(pair.root.path().to_string_lossy().into_owned());
                io.write_data_seek(SeekFrom::Start(10), &[2u8; 20]).await;
            }
        }
        assert_eq!(pair.copy("mi.db"), [1u8; 100], "{how}: the copy took it");
        assert_eq!(pair.notes(), ["__mirror_behind.mi.db", "__mirror_incomplete"], "{how}");
        drop(io);

        copy_check::begin(pair.backup.path());
        drop(pair.attach("mi.db").await);
        copy_check::complete(pair.backup.path());
        pair.assert_same("mi.db", how);
        assert!(pair.notes().is_empty(), "{how}: {:?}", pair.notes());
    }
}

/// A copy another instance has open is rebuilt in the file that one has, not
/// replaced under it: its appends go on into the copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_in_use_is_rebuilt_in_its_file() {
    let pair = Pair::with_logs();
    let first = pair.attach("mu.db").await;
    first.append_data(&[1u8; 100], true).await;
    // Of a commit on its way to the copy.
    let mark = BehindMark::make_at(pair.backup.path(), "mu.db");
    {
        use crate::core::pos_io::FileExt;
        let file = std::fs::File::options().write(true).open(pair.backup.path().join("mu.db")).unwrap();
        file.write_all_at(&[9u8; 10], 20).unwrap();
    }
    // The old bytes are gone before the new ones are there: refused meanwhile.
    let dir = pair.backup.path().to_path_buf();
    let looked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    test_hooks::AT_REBUILT.lock().push((dir.clone(), {
        let (dir, looked) = (dir.clone(), looked.clone());
        Box::new(move || {
            assert!(copy_check::refuse(&dir).is_err(), "a copy cut short would open as a database");
            looked.store(true, std::sync::atomic::Ordering::Release);
        })
    }));
    let second = pair.attach("mu.db").await;
    assert!(looked.load(std::sync::atomic::Ordering::Acquire));
    test_hooks::AT_REBUILT.lock().retain(|(at, _)| *at != dir);
    mark.release(true);
    pair.assert_same("mu.db", "after the rebuild");
    assert!(copy_check::refuse(&dir).is_ok());
    let (at, token) = first.append_data_txn(first.begin_txn(), &[3u8; 40]).await;
    first.commit_durable(token).await.unwrap();
    assert_eq!((at, pair.copy("mu.db").len()), (100, 140), "the first instance writes to another file now");
    assert!(!pair.notes().contains(&"__mirror_behind.mu.db".to_string()), "{:?}", pair.notes());
    drop((first, second));
    pair.close_logs();
    pair.assert_same("mu.db", "after an append through the first");
}

/// A write past the end of one file, committed through another's provider: a
/// compaction's rows, committed with their pointers. The rows file's provider
/// did not know it had grown, refused the read for the copy, and the copy was
/// behind until the next start.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_past_the_end_committed_through_another_file_is_copied() {
    let pair = Pair::with_logs();
    let rows = pair.attach("mp.db").await;
    let pointers = pair.attach("mp_pointers.db").await;
    rows.append_data(&[1u8; 64], true).await;
    pointers.append_data(&[1u8; 37], true).await;

    let txn = pointers.begin_txn();
    let token = rows.write_data_txn(txn, 64, &[2u8; 500]).await;
    assert_ne!(token, 0, "the write was not logged, so nothing waits to be copied");
    pointers.write_data_txn(txn, 0, &[3u8; 8]).await;
    pointers.commit_durable(token).await.unwrap();
    assert_eq!(pair.copy("mp.db").len(), 564, "the rows were not copied");
    assert!(pair.notes().is_empty(), "{:?}", pair.notes());

    // And the next append lands behind them in both.
    assert_eq!(rows.append_data_returning_offset(&[4u8; 10], true).await, 564);
    drop((rows, pointers));
    pair.close_logs();
    pair.assert_same("mp.db", "after the commit");
    pair.assert_same("mp_pointers.db", "after the commit");
}

/// A copy that cannot be marked incomplete is not emptied to be rebuilt.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_cannot_be_marked_is_not_emptied() {
    let pair = Pair::with_logs();
    let io = pair.attach("mk.db").await;
    io.append_data(&[1u8; 100], true).await;
    // No file can be made of this name, nor is it one yet.
    let taken = pair.backup.path().join(copy_check::INCOMPLETE_FILE);
    std::os::unix::fs::symlink(pair.backup.path().join("none/file"), &taken).unwrap();
    assert!(!rebuild_in_place(&io.primary, &io.backups[0]).await);
    assert_eq!(pair.copy("mk.db"), [1u8; 100]);
    std::fs::remove_file(&taken).unwrap();
    drop(io);
    pair.close_logs();
}

/// The copy of a table the original did not open was not looked at, so the
/// location does not count as whole.
#[test]
fn a_table_that_was_not_opened_leaves_the_copy_incomplete() {
    use crate::core::mvcc::{TransactionManager, status::StatusLog};
    let backup = tempfile::tempdir().unwrap();
    let backups = [backup.path().to_string_lossy().into_owned()];
    let transactions = TransactionManager::new(StatusLog::in_memory());
    copy_check::begin(backup.path());
    finish(&backups, &transactions, &["orders".to_string()]);
    let why = copy_check::refuse(backup.path()).unwrap_err();
    assert!(why.contains("orders"), "{why}");
    copy_check::begin(backup.path());
    finish(&backups, &transactions, &[]);
    assert!(copy_check::refuse(backup.path()).is_ok());
}

/// The original was written to by a version that keeps no outcomes in its
/// copies, in place and at the same length: its next start compares again.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_missed_commits_is_compared_again() {
    let pair = Pair::with_logs();
    let io = pair.attach("mv.db").await;
    io.append_data(&[1u8; 100], true).await;
    drop(io);
    pair.close_logs();
    let (root, backups) = (
        pair.root.path().to_string_lossy().into_owned(),
        [pair.backup.path().to_string_lossy().into_owned()],
    );
    for dir in [&pair.root, &pair.backup] {
        std::fs::write(dir.path().join(copy_check::STATUS_FILE), [0b01u8]).unwrap();
    }
    let stamped = [vec![2u8; 8], vec![1u8; 92]].concat();
    std::fs::write(pair.root.path().join("mv.db"), &stamped).unwrap();

    // The same outcomes: nothing says so, and nothing is read.
    begin(&root, &backups).unwrap();
    drop(pair.attach("mv.db").await);
    assert_ne!(pair.copy("mv.db"), stamped, "the copy was compared though nothing had happened");
    std::fs::write(pair.root.path().join(copy_check::STATUS_FILE), [0b0101u8]).unwrap();
    begin(&root, &backups).unwrap();
    drop(pair.attach("mv.db").await);
    pair.assert_same("mv.db", "after the commit the copy missed");
}
