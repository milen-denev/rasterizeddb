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
    // The background round (`log_writer`) syncs too, every 200 ms: one landing
    // in a slow statement counted as the statement's.
    let _held = crate::core::log_writer::test_hooks::hold(base.path());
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
    // Two where the old version's stamp waits for its log record; one where
    // it goes to the file at once (`RowPointer::stamps_ahead`).
    let syncs = log_syncs(&watch);
    assert!((1..=2).contains(&syncs), "RETURNING: {syncs} syncs of the log");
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
    // The background round (`log_writer`) syncs too, every 200 ms: one landing
    // in a slow statement counted as the statement's.
    let _held = crate::core::log_writer::test_hooks::hold(base.path());
    let db = seeded_as(&dir, "one_sync_part", PARTITIONED).await;
    let watch = crate::core::sync_audit::watch(&dir);
    for sql in ["UPDATE os SET n = 100 WHERE id = 3", "UPDATE os SET s = 'a text a good deal longer than the one it replaces' WHERE id = 4", "DELETE FROM os WHERE id = 5"] {
        let _ = log_syncs(&watch);
        exec(&db, sql).await.unwrap();
        assert_eq!(log_syncs(&watch), 1, "{sql}");
    }
    let _ = log_syncs(&watch);
    exec(&db, "UPDATE os SET n = 9 WHERE id = 7 RETURNING n").await.unwrap();
    let syncs = log_syncs(&watch);
    assert!((1..=2).contains(&syncs), "RETURNING: {syncs} syncs of the log");
    exec(&db, "UPDATE os SET n = n + 1000 WHERE id < 3").await.unwrap();
    assert!(log_syncs(&watch) >= 1);
    drop(watch);
    let live = rows(&db, "SELECT id, n, s FROM os").await.unwrap();
    close(&dir, db);
    let db = open(&dir, "one_sync_part").await.unwrap();
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), live);
    exec(&db, "UPDATE os SET n = 1 WHERE id = 0").await.unwrap();
    close(&dir, db);
}

/// `UPDATE … FROM` and `DELETE … USING` write a batch of rows to a statement
/// of their own, and are whole over a cut between two of those as well.
///
/// Mutation: `may_commit_ahead` does not ask `is_statement_scoped`; the first
/// batch commits the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_between_the_batches_of_a_joined_write_keeps_it_whole() {
    let more = [
        "INSERT INTO os SELECT g, g, 'w' || g FROM generate_series(20, 599) g",
        "CREATE TABLE src (id BIGINT PRIMARY KEY, n BIGINT)",
        "INSERT INTO src SELECT g, g FROM generate_series(0, 599) g",
    ];
    let joined = [
        "UPDATE os SET n = s.n + 1000 FROM src s WHERE s.id = os.id",
        "UPDATE os SET s = 'a text a good deal longer than the one it replaces' FROM src s WHERE s.id = os.id AND s.id > 0",
        "DELETE FROM os USING src s WHERE s.id = os.id AND s.id > 0",
    ];
    cut_inside_of(PLAIN, &more, &joined, 60).await;
}

async fn cut_inside(ddl: &str) {
    cut_inside_of(ddl, &[], STATEMENTS, STATEMENTS.len() as u64).await;
}

/// Cuts each of the first `most` syncs of the log under `statements`, run
/// after `more`.
async fn cut_inside_of(ddl: &str, more: &[&str], statements: &[&str], most: u64) {
    let seeds = env_count("RDB_POWER_LOSS_SEEDS", 5, 1024);
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = seeded_as(&dir, "one_sync_cut", ddl).await;
    for sql in more {
        exec(&db, sql).await.unwrap();
    }
    db.sync_durable().unwrap();
    let mut states = vec![rows(&db, "SELECT id, n, s FROM os").await.unwrap()];

    let rec = Recorder::start(&dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let watch = crate::core::sync_audit::watch(&dir);
    // Which statement each sync of the log belongs to, as the run finds it.
    let mut owner_of_sync: Vec<usize> = Vec::new();
    let guards: Vec<_> = (1..=most)
        .map(|nth| failpoint::arm("sync:wal.log", &dir, nth, rec.cut_action(format!("{nth}"), sink.clone())))
        .collect();
    for (at, sql) in statements.iter().enumerate() {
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
    assert!(points.len() >= owner_of_sync.len().min(most as usize) / 2, "too many cuts were disturbed: {}", points.len());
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
            let label = format!("sync {nth} ({}) seed {seed}", statements[statement]);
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


/// The blocks of [`a_block_takes_one_sync_at_its_commit`] and of the cut
/// test: each is `BEGIN`, its statements, `COMMIT`. The rows they write
/// (ids below 13, and the versions the earlier blocks appended) have their
/// `xmax` inside one sector; id 13's record crosses a sector boundary, so
/// its stamp waits for its log record and the block that writes it takes a
/// sync before its commit's.
const BLOCKS: &[&[&str]] = &[
    &["UPDATE os SET n = n + 10 WHERE id = 1", "UPDATE os SET n = n + 10 WHERE id = 2", "INSERT INTO os VALUES (60, 1, 'h')", "UPDATE os SET n = n - 10 WHERE id = 3"],
    &["DELETE FROM os WHERE id = 4", "UPDATE os SET s = 'longer than the text it replaces, by some way' WHERE id = 5"],
    &["UPDATE os SET n = n + 1 WHERE id = 1", "UPDATE os SET n = n + 1 WHERE id = 1", "DELETE FROM os WHERE id = 2"],
    &["UPDATE os SET n = 77 WHERE id = 13", "UPDATE os SET n = 78 WHERE id = 6"],
    &["UPDATE os SET n = n + 5 WHERE id < 4"],
];

/// Runs `statements` as one transaction and commits it as the wire front
/// end's `COMMIT` does: committed in memory, the outcome record into the
/// log, one sync.
async fn run_block(db: &Arc<Database>, statements: &[&str]) {
    let tx = db.transactions.begin();
    for sql in statements {
        exec_in(db, tx, sql).await.unwrap();
    }
    let family = db.commit_written_transaction(tx).unwrap();
    db.transactions.flush_deferred().unwrap();
    db.sync_own_location().unwrap();
    drop(family);
}

/// A block's `UPDATE`s and `DELETE`s take no sync of their own: the block is
/// one sync of the log, at its commit, where each of them took one before.
///
/// Mutation: `RowPointer::stamps_ahead` returns `false`; every block takes a
/// sync per `UPDATE` and `DELETE` besides its commit's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_takes_one_sync_at_its_commit() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    // The background round (`log_writer`) syncs too, every 200 ms: one landing
    // in a slow statement counted as the statement's.
    let _held = crate::core::log_writer::test_hooks::hold(base.path());
    let db = seeded(&dir, "one_sync_block").await;
    let watch = crate::core::sync_audit::watch(&dir);
    for (at, block) in BLOCKS.iter().enumerate() {
        let _ = log_syncs(&watch);
        run_block(&db, block).await;
        let syncs = log_syncs(&watch);
        // The fourth block writes the record that crosses a sector.
        let most = if at == 3 { 2 } else { 1 };
        assert!((1..=most).contains(&syncs), "block {at}: {syncs} syncs of the log");
    }
    drop(watch);
    let live = rows(&db, "SELECT id, n, s FROM os").await.unwrap();
    close(&dir, db);
    let db = open(&dir, "one_sync_block").await.unwrap();
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), live);
    exec(&db, "UPDATE os SET n = 1 WHERE id = 0").await.unwrap();
    close(&dir, db);
}

/// A block rolled back after its stamps went to the file leaves every row
/// as it was, at once and after a reopen; and a second writer meets the
/// stamp of a block still open, as it met one applied after a sync.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rolled_back_block_leaves_its_rows_and_an_open_one_holds_them() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = seeded(&dir, "one_sync_rollback").await;
    let before = rows(&db, "SELECT id, n, s FROM os").await.unwrap();

    let tx = db.transactions.begin();
    exec_in(&db, tx, "UPDATE os SET n = 500 WHERE id = 1").await.unwrap();
    exec_in(&db, tx, "DELETE FROM os WHERE id = 2").await.unwrap();
    // Others still read the rows as they were, and cannot write them.
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), before);
    let other = db.transactions.begin();
    let met = exec_in(&db, other, "UPDATE os SET n = 9 WHERE id = 1").await;
    assert!(met.is_err(), "a second writer took a row an open block had updated");
    db.abort_transaction(other);
    db.abort_transaction(tx);
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), before);
    // The rows are free again.
    exec(&db, "UPDATE os SET n = n WHERE id = 1").await.unwrap();
    db.sync_durable().unwrap();
    close(&dir, db);
    let db = open(&dir, "one_sync_rollback").await.unwrap();
    assert_eq!(rows(&db, "SELECT id, n, s FROM os").await.unwrap(), before);
    close(&dir, db);
}

/// The power cut over blocks: every sync of the log a block takes is cut,
/// under every seed kind, with the block's stamps already in the pointers
/// file and its log records perhaps not on the disk. Each image opens
/// holding the rows before that block or after it, never a block in part
/// (a row stamped deleted whose replacement is not there reads as missing).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_blocks_commit_keeps_the_block_whole() {
    let seeds = env_count("RDB_POWER_LOSS_SEEDS", 5, 1024);
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = seeded(&dir, "one_sync_block_cut").await;
    let mut states = vec![rows(&db, "SELECT id, n, s FROM os").await.unwrap()];

    let rec = Recorder::start(&dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let watch = crate::core::sync_audit::watch(&dir);
    let mut owner_of_sync: Vec<usize> = Vec::new();
    let guards: Vec<_> = (1..=2 * BLOCKS.len() as u64)
        .map(|nth| failpoint::arm("sync:wal.log", &dir, nth, rec.cut_action(format!("{nth}"), sink.clone())))
        .collect();
    for (at, block) in BLOCKS.iter().enumerate() {
        run_block(&db, block).await;
        for _ in 0..log_syncs(&watch) {
            owner_of_sync.push(at);
        }
        states.push(rows(&db, "SELECT id, n, s FROM os").await.unwrap());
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
    assert!(points.len() >= BLOCKS.len() / 2, "too many cuts were disturbed: {}", points.len());
    let img = base.path().join("image");
    let (mut before, mut after) = (0, 0);
    let mut problems = Vec::new();
    for point in &points {
        let nth: usize = point.label.split(',').next().and_then(|n| n.parse().ok()).expect("a sync's number");
        let Some(&block) = owner_of_sync.get(nth - 1) else {
            continue;
        };
        for seed in 0..seeds {
            point.write_image(seed, &img);
            let label = format!("sync {nth} (block {block}) seed {seed}");
            match open(&img, "one_sync_block_cut").await {
                Err(e) => problems.push(format!("{label}: does not open: {e}")),
                Ok(db) => {
                    match rows(&db, "SELECT id, n, s FROM os").await {
                        Ok(got) if got == states[block + 1] => after += 1,
                        Ok(got) if got == states[block] => before += 1,
                        Ok(got) => problems.push(format!(
                            "{label}: {} rows, neither the {} before the block nor the {} after it",
                            got.len(),
                            states[block].len(),
                            states[block + 1].len()
                        )),
                        Err(e) => problems.push(format!("{label}: the table does not read: {e}")),
                    }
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
    eprintln!("block cut: {} points, {before} images before, {after} after", points.len());
}
