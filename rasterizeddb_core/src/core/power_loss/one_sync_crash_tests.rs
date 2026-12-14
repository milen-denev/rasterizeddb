//! An autocommit `UPDATE` or `DELETE` takes one sync of the log, with its
//! outcome record written ahead of it (`mvcc::commit_ahead`), where it took
//! two. The sync is then the only point the statement can be cut at, and a
//! cut inside it must leave the statement whole: every image opens with the
//! table as it was before the statement or as the statement left it.

use super::*;
use parking_lot::Mutex;
use std::sync::Arc as StdArc;

/// One of each shape: an overwrite in place, a relocation (the text grows),
/// a delete by key, an update of several rows under the table's write lock,
/// a delete of several, and an update that matches nothing.
const STATEMENTS: &[&str] = &[
    "UPDATE os SET n = 100 WHERE id = 3",
    "UPDATE os SET s = 'a text a good deal longer than the one it replaces' WHERE id = 4",
    "DELETE FROM os WHERE id = 5",
    "UPDATE os SET n = n + 1000 WHERE id < 3",
    "UPDATE os SET s = 'second pass, longer again than the first one was' WHERE id = 4",
    "DELETE FROM os WHERE n = 6",
    "UPDATE os SET n = 7 WHERE id = 12",
    "UPDATE os SET n = n WHERE id = 10",
];

const PLAIN: &str = "CREATE TABLE os (id BIGINT PRIMARY KEY, n BIGINT, s TEXT)";
/// The same rows over hash partitions: a statement keyed on `id` writes one
/// partition and takes the one sync; one that visits several does not.
const PARTITIONED: &str = "CREATE TABLE os (id BIGINT PRIMARY KEY, n BIGINT, s TEXT) PARTITION BY HASH (id) PARTITIONS 4";

async fn seeded(dir: &Path, name: &str) -> Arc<Database> {
    seeded_as(dir, name, PLAIN).await
}

async fn seeded_as(dir: &Path, name: &str, ddl: &str) -> Arc<Database> {
    let db = open(dir, name).await.unwrap();
    exec(&db, ddl).await.unwrap();
    let values: Vec<String> = (0..20).map(|i| format!("({i}, {}, 'w{i}')", i % 7)).collect();
    exec(&db, &format!("INSERT INTO os (id, n, s) VALUES {}", values.join(", "))).await.unwrap();
    db.sync_durable().unwrap();
    db
}

fn log_syncs(watch: &crate::core::sync_audit::Watch) -> usize {
    watch.take().into_iter().filter(|(tag, _)| *tag == "wal.log").count()
}

/// Each statement is one `fdatasync` of the log, and the table reads the same
/// after a reopen.
///
/// Mutation: `commit_ahead::log_before_sync` returns `Ok(None)` at once;
/// every statement that changes a row takes two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_or_a_delete_takes_one_sync_of_the_log() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = seeded(&dir, "one_sync").await;
    let watch = crate::core::sync_audit::watch(&dir);
    for sql in STATEMENTS {
        let _ = log_syncs(&watch);
        exec(&db, sql).await.unwrap();
        let syncs = log_syncs(&watch);
        assert!(syncs <= 1, "{sql}: {syncs} syncs of the log");
    }
    // An INSERT is one as it was, and a statement with work after its write
    // (RETURNING) keeps the two-step commit.
    let _ = log_syncs(&watch);
    exec(&db, "INSERT INTO os VALUES (50, 1, 'x')").await.unwrap();
    assert_eq!(log_syncs(&watch), 1);
    exec(&db, "UPDATE os SET n = 9 WHERE id = 50 RETURNING n").await.unwrap();
    assert_eq!(log_syncs(&watch), 2);
    drop(watch);
    let live = rows(&db, "SELECT id, n, s FROM os").await.unwrap();
    close(&dir, db);
    let db = open(&dir, "one_sync").await.unwrap();
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), live);
    // And goes on taking writes: nothing was left half committed.
    exec(&db, "UPDATE os SET n = 1 WHERE id = 0").await.unwrap();
    close(&dir, db);
}

/// The power cut: each statement's one sync is cut, under every seed kind,
/// and each image opens holding exactly the rows before that statement or
/// after it. A statement kept in part (the old version stamped deleted with
/// the new one uncommitted, or both versions live) would read as a row
/// missing or a row twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_the_one_sync_keeps_the_statement_whole() {
    cut_inside(PLAIN).await;
}

/// The same over hash partitions, where a keyed statement's one partition
/// takes the one sync.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_partitions_one_sync_keeps_the_statement_whole() {
    cut_inside(PARTITIONED).await;
}

/// A keyed `UPDATE` or `DELETE` of a partitioned table is one sync of the
/// log, as a plain table's is; one that visits several partitions keeps a
/// sync for each.
///
/// Mutation: `write_partitions_as_of` never arms; the keyed ones take two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_write_of_a_partitioned_table_takes_one_sync() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = seeded_as(&dir, "one_sync_part", PARTITIONED).await;
    let watch = crate::core::sync_audit::watch(&dir);
    for sql in ["UPDATE os SET n = 100 WHERE id = 3", "UPDATE os SET s = 'a text a good deal longer than the one it replaces' WHERE id = 4", "DELETE FROM os WHERE id = 5"] {
        let _ = log_syncs(&watch);
        exec(&db, sql).await.unwrap();
        assert_eq!(log_syncs(&watch), 1, "{sql}");
    }
    let _ = log_syncs(&watch);
    exec(&db, "UPDATE os SET n = 9 WHERE id = 7 RETURNING n").await.unwrap();
    assert_eq!(log_syncs(&watch), 2, "RETURNING keeps the two-step commit");
    exec(&db, "UPDATE os SET n = n + 1000 WHERE id < 3").await.unwrap();
    assert!(log_syncs(&watch) >= 2, "several partitions are not one sync");
    drop(watch);
    let live = rows(&db, "SELECT id, n, s FROM os").await.unwrap();
    close(&dir, db);
    let db = open(&dir, "one_sync_part").await.unwrap();
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), live);
    exec(&db, "UPDATE os SET n = 1 WHERE id = 0").await.unwrap();
    close(&dir, db);
}

async fn cut_inside(ddl: &str) {
    let seeds = env_count("RDB_POWER_LOSS_SEEDS", 5, 1024);
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = seeded_as(&dir, "one_sync_cut", ddl).await;
    let mut states = vec![rows(&db, "SELECT id, n, s FROM os").await.unwrap()];

    let rec = Recorder::start(&dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let watch = crate::core::sync_audit::watch(&dir);
    // Which statement each sync of the log belongs to, as the run finds it.
    let mut owner_of_sync: Vec<usize> = Vec::new();
    let guards: Vec<_> = (1..=STATEMENTS.len() as u64)
        .map(|nth| failpoint::arm("sync:wal.log", &dir, nth, rec.cut_action(format!("{nth}"), sink.clone())))
        .collect();
    for (at, sql) in STATEMENTS.iter().enumerate() {
        exec(&db, sql).await.unwrap();
        for _ in 0..log_syncs(&watch) {
            owner_of_sync.push(at);
        }
        states.push(rows(&db, "SELECT id, n, s FROM os").await.unwrap());
        // The reads above take no sync of the log.
        assert_eq!(log_syncs(&watch), 0);
    }
    drop(guards);
    drop(watch);
    close(&dir, db);
    drop(rec);

    let points: Vec<CrashPoint> = sink
        .lock()
        .drain(..)
        .filter_map(|p| p.map_err(|why| eprintln!("{why}")).ok())
        .collect();
    assert!(points.len() >= owner_of_sync.len().min(STATEMENTS.len()) / 2, "too many cuts were disturbed: {}", points.len());
    let img = base.path().join("image");
    let (mut before, mut after) = (0, 0);
    let mut problems = Vec::new();
    for point in &points {
        let nth: usize = point.label.split(',').next().and_then(|n| n.parse().ok()).expect("a sync's number");
        let Some(&statement) = owner_of_sync.get(nth - 1) else {
            continue;
        };
        for seed in 0..seeds {
            point.write_image(seed, &img);
            let label = format!("sync {nth} ({}) seed {seed}", STATEMENTS[statement]);
            match open(&img, "one_sync_cut").await {
                Err(e) => problems.push(format!("{label}: does not open: {e}")),
                Ok(db) => {
                    match rows(&db, "SELECT id, n, s FROM os").await {
                        Ok(got) if got == states[statement + 1] => after += 1,
                        Ok(got) if got == states[statement] => before += 1,
                        Ok(got) => problems.push(format!(
                            "{label}: {} rows, neither the {} before the statement nor the {} after it",
                            got.len(),
                            states[statement].len(),
                            states[statement + 1].len()
                        )),
                        Err(e) => problems.push(format!("{label}: the table does not read: {e}")),
                    }
                    // The image takes writes: nothing in it is half committed.
                    if let Err(e) = exec(&db, "UPDATE os SET n = n + 1 WHERE id = 0").await {
                        problems.push(format!("{label}: a write after the open failed: {e}"));
                    }
                    close(&img, db);
                }
            }
            let _ = std::fs::remove_dir_all(&img);
        }
    }
    assert!(problems.is_empty(), "{} problems:\n{}", problems.len(), problems.join("\n"));
    assert!(before > 0 && after > 0, "every image fell on one side (before {before}, after {after}); the cuts test nothing");
    eprintln!("one sync cut: {} points, {before} images before, {after} after", points.len());
}

/// The one sync fails (a writeback error) after the outcome record went into
/// the log. The client is told the statement failed, so until a restart the
/// table must read as it did before it: the transaction aborted in memory,
/// not committed with the old version left unmarked (the row read twice).
/// After a restart the statement is whole either way: the record may or may
/// not have reached the disk.
#[tokio::test]
async fn a_failed_sync_leaves_the_statement_aborted_in_memory() {
    for sql in [
        "UPDATE os SET n = 100 WHERE id = 3",
        "UPDATE os SET s = 'a text a good deal longer than the one it replaces' WHERE id = 4",
        "DELETE FROM os WHERE id = 5",
        "UPDATE os SET n = n + 1000 WHERE id < 3",
    ] {
        let base = tempfile::tempdir().unwrap();
        let dir = base.path().join("db");
        let db = seeded(&dir, "one_sync_fail").await;
        let before = rows(&db, "SELECT id, n, s FROM os").await.unwrap();
        crate::core::wal::test_hooks::FAIL_LOG_SYNC.with(|f| f.set(Some(5)));
        let failed = exec(&db, sql).await;
        let armed = crate::core::wal::test_hooks::FAIL_LOG_SYNC.with(|f| f.take());
        assert!(armed.is_none(), "{sql}: the sync ran on another thread, so nothing was failed");
        assert!(failed.is_err(), "{sql}: reported success over a failed sync");
        assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), before, "{sql}: read after the failed sync");
        close(&dir, db);
        let db = open(&dir, "one_sync_fail").await.unwrap();
        let after = rows(&db, "SELECT id, n, s FROM os").await.unwrap();
        let mut ids: Vec<_> = after.iter().map(|r| r[0].clone()).collect();
        let listed = ids.len();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), listed, "{sql}: a row twice after the restart: {after:?}");
        close(&dir, db);
    }
}
