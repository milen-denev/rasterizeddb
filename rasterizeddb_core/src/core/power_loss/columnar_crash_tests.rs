//! A column-only table under a power cut. Its single rows wait in row files
//! and are moved into row groups in one transaction; a load, an `ALTER`, a
//! `DELETE` of every row and a `TRUNCATE` change the groups themselves. A cut
//! inside any sync one of these takes must leave the step whole: every image
//! opens with the table as it read before the step or after it, no row lost
//! and none read twice (once waiting and once in a group).

use super::*;
use crate::pgwire::declared_partition_statements::analytics;
use parking_lot::Mutex;
use std::sync::Arc as StdArc;

const READ: &str = "SELECT * FROM os";

/// `M` moves the waiting rows into groups, `P` tidies the groups up, `R`
/// deletes rows in a transaction that is rolled back; anything else is a
/// statement.
const STEPS: &[&str] = &[
    "INSERT INTO os (id, n, s) VALUES (100, 1, 'single'), (101, 2, 'rows')",
    "M",
    "INSERT INTO os (id, n, s) SELECT g, g % 7, 'load ' || g FROM generate_series(200, 899) g",
    "INSERT INTO os (id, n, s) VALUES (102, 3, NULL)",
    "ALTER TABLE os ADD COLUMN z INT",
    "INSERT INTO os (id, n, s, z) VALUES (103, 4, 'after the column', 9)",
    "M",
    "DELETE FROM os",
    "INSERT INTO os (id, n, s) VALUES (104, 5, 'after the delete')",
    "M",
    "INSERT INTO os (id, n, s) SELECT g, g, 'second load' FROM generate_series(1000, 1399) g",
    "TRUNCATE os",
    "INSERT INTO os (id, n, s) VALUES (105, 6, 'after the truncate')",
    "M",
];

async fn step(db: &Arc<Database>, what: &str) -> Result<(), String> {
    use crate::core::columnar::store;
    if what == "M" {
        analytics::move_waiting(db, "os").await.map(|_| ()).map_err(|e| e.1.clone())
    } else if what == "P" || what == "R" {
        let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation("os") else { return Err("no table".to_string()) };
        if what == "P" {
            return store::rewrite::pass(&*table, false).await.map(|_| ()).map_err(|e| e.to_string());
        }
        let tx = db.transactions.begin();
        let seen = table.visibility_for(tx);
        let deleted = Box::pin(store::delete_where(&table, "id % 3 = 1", None, None, &seen, tx)).await;
        drop(seen);
        db.abort_transaction(tx);
        deleted.map(|_| ()).map_err(|e| e.to_string())
    } else {
        exec(db, what).await.map(|_| ())
    }
}

async fn sorted(db: &Arc<Database>) -> Result<Vec<Vec<Vec<u8>>>, String> {
    rows(db, READ).await
}

/// The ids an image holds that neither state does, or holds more than once.
fn strangers(got: &[Vec<Vec<u8>>], before: &[Vec<Vec<u8>>], after: &[Vec<Vec<u8>>]) -> String {
    let id = |r: &Vec<Vec<u8>>| String::from_utf8_lossy(&r[0]).into_owned();
    let mut odd: Vec<String> = got.iter().filter(|r| !before.contains(r) && !after.contains(r)).map(id).collect();
    let mut twice: Vec<String> = got.windows(2).filter(|w| w[0] == w[1]).map(|w| id(&w[0])).collect();
    odd.truncate(12);
    twice.truncate(12);
    format!("{odd:?}, twice: {twice:?}")
}

/// Every sync of the run is cut, whatever file it is of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_column_only_tables_step_keeps_the_step_whole() {
    cut_each("CREATE TABLE os (id BIGINT NOT NULL, n BIGINT, s TEXT) USING column_only", STEPS).await;
}

/// Rows deleted from groups that keep their bytes, groups written again
/// without them, and the manifest made short.
const MARK_STEPS: &[&str] = &[
    "DELETE FROM os WHERE id < 3",
    "R",
    "P",
    "INSERT INTO os (id, n, s) SELECT g, g % 7, 'load ' || g FROM generate_series(200, 899) g",
    "DELETE FROM os WHERE id % 2 = 0",
    "P",
    "INSERT INTO os (id, n, s) VALUES (100, 1, 'single'), (101, 2, NULL)",
    "M",
    "DELETE FROM os WHERE id = 301",
    "VACUUM FULL os",
    "INSERT INTO os (id, n, s) SELECT g, g, 'second load' FROM generate_series(1000, 1399) g",
    "DELETE FROM os WHERE id >= 1000 AND id < 1010",
    "R",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_delete_from_row_groups_keeps_the_step_whole() {
    cut_each("CREATE TABLE os (id BIGINT NOT NULL, n BIGINT, s TEXT) USING column_only", MARK_STEPS).await;
}

/// Columns given a value in the rows there are, by a note and by writing every
/// group again, over deleted rows and rows that wait.
const ALTER_STEPS: &[&str] = &[
    "ALTER TABLE os ADD COLUMN z INT NOT NULL DEFAULT 5",
    "INSERT INTO os (id, n, s) VALUES (100, 1, 'single'), (101, 2, NULL)",
    "DELETE FROM os WHERE id < 3",
    "ALTER TABLE os ALTER COLUMN n TYPE INT USING n * 2",
    "INSERT INTO os (id, n, s) VALUES (102, 3, 'after the type')",
    "ALTER TABLE os ADD COLUMN r FLOAT8 DEFAULT random()",
    "ALTER TABLE os ADD COLUMN g BIGINT GENERATED ALWAYS AS (id * 2) STORED",
    "INSERT INTO os (id, n, s) VALUES (103, 4, 'after the column')",
    "ALTER TABLE os ALTER COLUMN g SET EXPRESSION AS (id * 3)",
    "M",
    "ALTER TABLE os ADD COLUMN y TEXT DEFAULT 'noted'",
    "VACUUM FULL os",
    "ALTER TABLE os DROP COLUMN y",
    "ALTER TABLE os ADD COLUMN y INT DEFAULT 7",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_an_alter_that_gives_values_keeps_the_table_whole() {
    cut_each("CREATE TABLE os (id BIGINT NOT NULL, n BIGINT, s TEXT) USING column_only", ALTER_STEPS).await;
}

/// The table made a row table, a columnar one and a column-only one again,
/// with rows deleted, rows that wait and a column with a noted value.
const KIND_STEPS: &[&str] = &[
    "INSERT INTO os (id, n, s) VALUES (100, 1, 'single'), (101, 2, NULL)",
    "DELETE FROM os WHERE id < 3",
    "ALTER TABLE os SET ACCESS METHOD heap",
    "INSERT INTO os (id, n, s) VALUES (102, 3, 'in the row files')",
    "ALTER TABLE os SET ACCESS METHOD column_only",
    "M",
    "ALTER TABLE os ADD COLUMN z INT NOT NULL DEFAULT 5",
    "DELETE FROM os WHERE id = 4",
    "ALTER TABLE os SET ACCESS METHOD columnar",
    "INSERT INTO os (id, n, s) VALUES (103, 4, 'last')",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_change_of_access_method_keeps_the_table_whole() {
    cut_each("CREATE TABLE os (id BIGINT NOT NULL, n BIGINT, s TEXT) USING column_only", KIND_STEPS).await;
}

/// The same table with a primary key: every image keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_keyed_tables_step_keeps_the_key() {
    let ddl = "CREATE TABLE os (id BIGINT PRIMARY KEY, n BIGINT, s TEXT) USING column_only";
    cut_each(ddl, STEPS).await;
    cut_each(ddl, MARK_STEPS).await;
    cut_each(ddl, KEY_STEPS).await;
}

/// The key given other values and the rows written again, over deleted rows
/// and rows that wait.
const KEY_STEPS: &[&str] = &[
    "ALTER TABLE os ALTER COLUMN n TYPE INT USING n * 2",
    "INSERT INTO os (id, n, s) VALUES (100, 1, 'single'), (101, 2, NULL)",
    "DELETE FROM os WHERE id < 3",
    "ALTER TABLE os ALTER COLUMN id TYPE BIGINT USING id + 100000",
    "INSERT INTO os (id, n, s) VALUES (4, 3, 'an old key')",
    "ALTER TABLE os ADD COLUMN g BIGINT GENERATED ALWAYS AS (id * 2) STORED",
    "M",
];

/// Deletes and compactions over a row table, cut the same way: what a
/// column-only table's row files go through when its rows leave them.
const ROW_STEPS: &[&str] = &[
    "INSERT INTO os (id, n, s) VALUES (100, 1, 'single'), (101, 2, 'rows')",
    "DELETE FROM os WHERE id >= 0",
    "VACUUM FULL os",
    "INSERT INTO os (id, n, s) SELECT g, g % 7, 'load ' || g FROM generate_series(200, 899) g",
    "INSERT INTO os (id, n, s) VALUES (102, 3, NULL)",
    "DELETE FROM os WHERE id >= 200",
    "INSERT INTO os (id, n, s) VALUES (103, 4, 'after the delete')",
    "DELETE FROM os WHERE id = 102",
    "VACUUM FULL os",
    "INSERT INTO os (id, n, s) VALUES (104, 5, 'last')",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_inside_a_row_tables_compaction_keeps_the_step_whole() {
    cut_each("CREATE TABLE os (id BIGINT NOT NULL, n BIGINT, s TEXT)", ROW_STEPS).await;
}

/// Rows are deleted, changed and added by commits that do not wait for the
/// log, and the groups they were in are written again at once. A cut at any
/// sync of that, or after it, leaves the table as one of the commits left it:
/// never a later one without an earlier, and no row lost or twice for the
/// groups having changed places.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_after_commits_that_did_not_wait_keeps_their_order() {
    use crate::core::columnar::store;
    use crate::core::power_loss::phase1_tests::exec_sync;
    let seeds = env_count("RDB_POWER_LOSS_SEEDS", 5, 1024).max(5);
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir, "col_cut").await.unwrap();
    exec(&db, "CREATE TABLE os (id BIGINT NOT NULL, n BIGINT, s TEXT) USING column_only").await.unwrap();
    // (As many small groups as are put together at a time.)
    for g in 0..8 {
        let load = format!("INSERT INTO os (id, n, s) SELECT g, g % 7, 'load ' || g FROM generate_series({}, {}) g", g * 100, g * 100 + 99);
        exec(&db, &load).await.unwrap();
        analytics::move_waiting(&db, "os").await.map_err(|e| e.1.clone()).unwrap();
    }
    db.sync_durable().unwrap();
    let groups = async || {
        let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation("os") else { panic!("no table") };
        store::manifest(&table.io_schema).await.unwrap().live().count()
    };
    assert_eq!(groups().await, 8);
    let mut states = vec![sorted(&db).await.unwrap()];

    let rec = Recorder::start(&dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let guards: Vec<_> = ["wal.log", "file.data", "wal.checkpoint.data_file", "wal.truncate"]
        .iter()
        .flat_map(|tag| (1..=40u64).map(move |nth| (*tag, nth)))
        .map(|(tag, nth)| failpoint::arm(&format!("sync:{tag}"), &dir, nth, rec.cut_action(format!("{tag},{nth}"), sink.clone())))
        .collect();
    // (A cut beside a sync of the log writer's is no cut: made again.)
    let cut = |label: &str| {
        let made = (0..20).find_map(|_| {
            std::thread::sleep(std::time::Duration::from_millis(5));
            rec.cut_quiescent(label).ok()
        });
        sink.lock().push(made.ok_or_else(|| format!("{label}: disturbed")));
    };
    for sql in [
        "DELETE FROM os WHERE id % 2 = 0",
        "UPDATE os SET n = n + 100 WHERE id % 3 = 0",
        "INSERT INTO os (id, n, s) VALUES (900, 1, 'single'), (901, 2, NULL)",
    ] {
        exec_sync(&db, sql, false).await.unwrap();
        states.push(sorted(&db).await.unwrap());
        cut(sql);
    }
    for _ in 0..80 {
        step(&db, "P").await.unwrap();
        if groups().await < 8 {
            break;
        }
        // (Another test's merge may be running.)
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(groups().await < 8, "nothing was merged");
    cut("the merge");
    step(&db, "M").await.unwrap();
    cut("the move");
    assert_eq!(&sorted(&db).await.unwrap(), states.last().unwrap());
    drop(guards);
    close(&dir, db);
    drop(rec);

    let points: Vec<CrashPoint> = sink.lock().drain(..).filter_map(|p| p.map_err(|why| eprintln!("{why}")).ok()).collect();
    assert!(points.len() >= 4, "too few cuts: {}", points.len());
    let img = base.path().join("image");
    let mut problems = Vec::new();
    let mut met = vec![0usize; states.len()];
    for point in &points {
        for seed in 0..seeds {
            // (As in `cut_each`.)
            if point.label.starts_with("wal.truncate") && seed % 5 >= 3 {
                continue;
            }
            point.write_image(seed, &img);
            let label = format!("{} seed {seed}", point.label);
            match open(&img, "col_cut").await {
                Err(e) => problems.push(format!("{label}: does not open: {e}")),
                Ok(db) => {
                    let had = match sorted(&db).await {
                        Ok(got) => {
                            match states.iter().position(|s| *s == got) {
                                Some(at) => met[at] += 1,
                                None => problems.push(format!(
                                    "{label}: {} rows, as no commit left them: {}",
                                    got.len(),
                                    strangers(&got, &states[0], states.last().unwrap())
                                )),
                            }
                            got.len()
                        }
                        Err(e) => {
                            problems.push(format!("{label}: the table does not read: {e}"));
                            0
                        }
                    };
                    let after = async {
                        exec(&db, "INSERT INTO os (id, n, s) VALUES (9000, 0, 'after the cut')").await?;
                        step(&db, "M").await?;
                        step(&db, "P").await?;
                        sorted(&db).await
                    };
                    match after.await {
                        Ok(got) if got.len() == had + 1 => {}
                        Ok(got) => problems.push(format!("{label}: {} rows after one more, from {had}", got.len())),
                        Err(e) => problems.push(format!("{label}: a write after the open failed: {e}")),
                    }
                    close(&img, db);
                }
            }
            let _ = std::fs::remove_dir_all(&img);
        }
    }
    eprintln!("{} cuts; images that hold each commit's rows: {met:?}", points.len());
    assert!(problems.is_empty(), "{} problems:\n{}", problems.len(), problems.join("\n"));
    assert!(met.last().is_some_and(|n| *n > 0), "no image has every commit: {met:?}");
}

async fn cut_each(ddl: &str, steps: &[&str]) {
    let seeds = env_count("RDB_POWER_LOSS_SEEDS", 4, 1024);
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("db");
    let db = open(&dir, "col_cut").await.unwrap();
    exec(&db, ddl).await.unwrap();
    let seed_rows: Vec<String> = (0..20).map(|i| format!("({i}, {}, 'w{i}')", i % 7)).collect();
    exec(&db, &format!("INSERT INTO os (id, n, s) VALUES {}", seed_rows.join(", "))).await.unwrap();
    analytics::move_waiting(&db, "os").await.map_err(|e| e.1.clone()).unwrap();
    db.sync_durable().unwrap();
    let mut states = vec![sorted(&db).await.unwrap()];

    // Cuts are armed per tag and counted per tag; which step each sync
    // belongs to is found as the run goes.
    let rec = Recorder::start(&dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let watch = crate::core::sync_audit::watch(&dir);
    // Every sync a step takes of the log or of a data file, a checkpoint's
    // and the truncation of the log after it among them.
    let tags = ["wal.log", "file.data", "wal.checkpoint.data_file", "wal.truncate"];
    let guards: Vec<_> = tags
        .iter()
        .flat_map(|tag| (1..=60u64).map(move |nth| (*tag, nth)))
        .map(|(tag, nth)| failpoint::arm(&format!("sync:{tag}"), &dir, nth, rec.cut_action(format!("{tag},{nth}"), sink.clone())))
        .collect();
    let mut owner: std::collections::HashMap<(String, usize), usize> = Default::default();
    let mut seen: std::collections::HashMap<&'static str, usize> = Default::default();
    let mut tags_met: std::collections::BTreeMap<&'static str, usize> = Default::default();
    for (at, what) in steps.iter().enumerate() {
        step(&db, what).await.unwrap_or_else(|e| panic!("{what}: {e}"));
        for (tag, _) in watch.take() {
            *tags_met.entry(tag).or_default() += 1;
            let n = seen.entry(tag).or_default();
            *n += 1;
            owner.insert((tag.to_string(), *n), at);
        }
        states.push(sorted(&db).await.unwrap());
        for (tag, _) in watch.take() {
            // A read's own sync belongs to no step; count it so the numbers
            // stay those the failpoints count.
            *seen.entry(tag).or_default() += 1;
        }
    }
    drop(guards);
    drop(watch);
    close(&dir, db);
    drop(rec);
    eprintln!("syncs met: {tags_met:?}");

    let points: Vec<CrashPoint> = sink.lock().drain(..).filter_map(|p| p.map_err(|why| eprintln!("{why}")).ok()).collect();
    assert!(points.len() >= steps.len() / 2, "too few cuts: {}", points.len());
    let img = base.path().join("image");
    let (mut before, mut after) = (0, 0);
    let mut cut_steps = std::collections::BTreeSet::new();
    let mut problems = Vec::new();
    for point in &points {
        let mut parts = point.label.split(',');
        let tag = parts.next().unwrap().to_string();
        let nth: usize = parts.next().and_then(|n| n.parse().ok()).expect("a sync's number");
        let Some(&at) = owner.get(&(tag.clone(), nth)) else {
            continue;
        };
        cut_steps.insert(at);
        for seed in 0..seeds {
            // A log cut while it is truncated to nothing is imaged whole or
            // empty. The seeds that mix pages (kinds 3 and 4) also give it a
            // length in between, a part of the old log over files that hold
            // all of it, and replaying that part puts older records back
            // over newer ones, for a row table as for this one. A file
            // system that journals a file's length does not leave that.
            if tag == "wal.truncate" && seed % 5 >= 3 {
                continue;
            }
            point.write_image(seed, &img);
            let label = format!("{tag} sync {nth} (step {at}: {}) seed {seed}", &steps[at][..steps[at].len().min(40)]);
            match open(&img, "col_cut").await {
                Err(e) => problems.push(format!("{label}: does not open: {e}")),
                Ok(db) => {
                    if ddl.contains("PRIMARY KEY")
                        && let Some(Ok(id)) = sorted(&db).await.ok().and_then(|got| got.first().map(|r| r[0][..].try_into()))
                    {
                        // A key that is there is not taken again.
                        let again = format!("INSERT INTO os (id, n, s) VALUES ({}, 0, 'again')", i64::from_le_bytes(id));
                        if !exec(&db, &again).await.is_err_and(|e| e.contains("duplicate key value")) {
                            problems.push(format!("{label}: a key was taken twice"));
                        }
                    }
                    match sorted(&db).await {
                        Ok(got) if got == states[at + 1] => after += 1,
                        Ok(got) if got == states[at] => before += 1,
                        Ok(got) => problems.push(format!(
                            "{label}: {} rows, neither the {} before the step nor the {} after it; not in either: {}",
                            got.len(),
                            states[at].len(),
                            states[at + 1].len(),
                            strangers(&got, &states[at], &states[at + 1])
                        )),
                        Err(e) => problems.push(format!("{label}: the table does not read: {e}")),
                    }
                    // The image takes a write and a move, and holds both.
                    let had = sorted(&db).await.map(|r| r.len()).unwrap_or(0);
                    if let Err(e) = exec(&db, "INSERT INTO os (id, n, s) VALUES (9000, 0, 'after the cut')").await {
                        problems.push(format!("{label}: a write after the open failed: {e}"));
                    } else if let Err(e) = step(&db, "M").await {
                        problems.push(format!("{label}: a move after the open failed: {e}"));
                    } else {
                        match sorted(&db).await {
                            Ok(got) if got.len() == had + 1 => {}
                            Ok(got) => problems.push(format!("{label}: {} rows after one more, from {had}", got.len())),
                            Err(e) => problems.push(format!("{label}: does not read after a move: {e}")),
                        }
                    }
                    close(&img, db);
                }
            }
            let _ = std::fs::remove_dir_all(&img);
        }
    }
    assert!(problems.is_empty(), "{} problems:\n{}", problems.len(), problems.join("\n"));
    eprintln!("cut: {} points over steps {cut_steps:?}, {before} images before, {after} after", points.len());
    assert!(before > 0 && after > 0, "every image fell on one side (before {before}, after {after})");
    assert!(cut_steps.len() >= steps.len() - 2, "steps with no cut: only {cut_steps:?} of {}", steps.len());
}
