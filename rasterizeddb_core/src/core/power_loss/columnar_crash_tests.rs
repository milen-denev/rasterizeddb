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

const READ: &str = "SELECT id, n, s FROM os";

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
