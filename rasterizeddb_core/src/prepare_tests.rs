//! The prepare before a restart, and the short tail a stop leaves to the
//! next open (`index_store::seal::kept_base`), on real databases: what is
//! kept, what is written instead, and that every index answers as the data
//! does after the reopen, also from crash images.

use std::collections::BTreeMap;

use super::*;
use crate::core::database::index_checkpoint::ShutdownReport;
use crate::core::index_store::load::settings::IndexStorage;
use crate::core::index_store::load::{Origin, storage_override};
use crate::core::index_store::seal::{TAIL_SLOTS, short_tail};
use crate::core::power_loss::failpoint;
use crate::core::power_loss::image::{CrashPoint, Recorder};

type DbTable = Table<DbStorageProvider>;

const SETTLE: Duration = Duration::from_secs(60);
const NAME: &str = "prep";

async fn open(dir: &Path) -> Arc<Database> {
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    Arc::new(Database::try_new_named(&dir.to_string_lossy(), false, "prepare").await.expect("open the database"))
}

fn close(dir: &Path, db: Arc<Database>) {
    drop(db);
    crate::core::wal::remove_for(&dir.to_string_lossy());
}

async fn exec(db: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap_or_else(|| panic!("parse {sql}"));
    let out = crate::core::rql::executor::execute_with_sync(purpose, db.clone(), true).await;
    assert!(!out.is_empty() && out[0] != 3, "{sql}: {}", String::from_utf8_lossy(&out));
    out
}

/// A block that writes and is rolled back.
async fn rolled_back(db: &Arc<Database>, sql: &str) {
    let tx = db.transactions.begin();
    let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap_or_else(|| panic!("parse {sql}"));
    let out = Box::pin(crate::core::rql::executor::execute_with_context(purpose, db.clone(), 0, tx)).await;
    assert!(!out.is_empty() && out[0] != 3, "{sql}: {}", String::from_utf8_lossy(&out));
    db.abort_transaction(tx);
}

async fn ids(db: &Arc<Database>, clause: &str) -> Vec<i64> {
    let out = exec(db, &format!("SELECT id FROM {NAME} WHERE {clause}")).await;
    assert_eq!(out[0], 2, "not a row set");
    let mut v: Vec<i64> = crate::core::row::row::vec_into_rows(&out[1..])
        .unwrap_or_default()
        .iter()
        .map(|r| i64::from_le_bytes(r.columns[0].data.into_slice().try_into().expect("an i64 id")))
        .collect();
    v.sort_unstable();
    v
}

fn table(db: &Database) -> Arc<DbTable> {
    db.table_for_tests(NAME).expect("the table")
}

async fn settled(t: &DbTable) {
    let deadline = Instant::now() + SETTLE;
    tokio::time::timeout(SETTLE, t.index_load_settled()).await.expect("the index load never settled");
    while !t.filters_ready().unwrap() || t.indexes().unwrap().is_some_and(|ix| !ix.is_ready()) {
        assert!(Instant::now() < deadline, "the filter or the indexes never became ready");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// What the table should hold: `a`, `s` and the document's `k` by id.
#[derive(Default, Clone)]
struct Model(BTreeMap<i64, (i64, String, String)>);

impl Model {
    async fn create(db: &Arc<Database>, rows: i64) -> Model {
        exec(db, &format!("CREATE TABLE {NAME} (id BIGINT PRIMARY KEY, a BIGINT, s TEXT, doc JSONB)")).await;
        exec(db, &format!("CREATE INDEX {NAME}_a ON {NAME} (a)")).await;
        exec(db, &format!("CREATE INDEX {NAME}_s ON {NAME} USING hash (s)")).await;
        exec(db, &format!("CREATE INDEX {NAME}_g ON {NAME} USING gin (doc)")).await;
        let mut m = Model::default();
        m.insert(db, 0..rows).await;
        settled(&table(db)).await;
        m
    }

    async fn insert(&mut self, db: &Arc<Database>, ids: std::ops::Range<i64>) {
        let ids: Vec<i64> = ids.collect();
        for chunk in ids.chunks(250) {
            let values: Vec<String> =
                chunk.iter().map(|i| format!("({i}, {}, 's{i}', '{{\"k\":\"k{}\"}}')", i * 3, i % 97)).collect();
            exec(db, &format!("INSERT INTO {NAME} (id, a, s, doc) VALUES {}", values.join(", "))).await;
            for i in chunk {
                self.0.insert(*i, (i * 3, format!("s{i}"), format!("k{}", i % 97)));
            }
        }
    }

    /// An update of the integer column alone: overwritten in place unless
    /// held back.
    async fn set_a(&mut self, db: &Arc<Database>, id: i64, a: i64) {
        exec(db, &format!("UPDATE {NAME} SET a = {a} WHERE id = {id}")).await;
        self.0.get_mut(&id).unwrap().0 = a;
    }

    async fn delete(&mut self, db: &Arc<Database>, id: i64) {
        exec(db, &format!("DELETE FROM {NAME} WHERE id = {id}")).await;
        self.0.remove(&id);
    }

    /// Every index against the model: the values of `touched` rows, some
    /// others, and values no row has.
    async fn check(&self, db: &Arc<Database>, touched: &[i64], label: &str) {
        let mut problems = Vec::new();
        let all: Vec<i64> = self.0.keys().copied().collect();
        let got = ids(db, "1 = 1").await;
        if got != all {
            problems.push(format!("a scan: {} rows, not {}", got.len(), all.len()));
        }
        let mut asked: Vec<i64> = touched.to_vec();
        asked.extend(all.iter().step_by((all.len() / 12).max(1)));
        for id in asked {
            let got = ids(db, &format!("id = {id}")).await;
            let want: Vec<i64> = self.0.contains_key(&id).then_some(id).into_iter().collect();
            if got != want {
                problems.push(format!("id = {id}: {got:?}"));
            }
            let Some((a, s, k)) = self.0.get(&id) else { continue };
            for (clause, matches) in [
                (format!("a = {a}"), self.select(|r| r.0 == *a)),
                (format!("s = '{s}'"), self.select(|r| r.1 == *s)),
                (format!("doc @> '{{\"k\":\"{k}\"}}'"), self.select(|r| r.2 == *k)),
                // The value it had before `set_a`.
                (format!("a = {}", id * 3), self.select(|r| r.0 == id * 3)),
            ] {
                let got = ids(db, &clause).await;
                if got != matches {
                    problems.push(format!("{clause}: {} ids, not {}", got.len(), matches.len()));
                }
            }
        }
        for clause in ["a = -7", "s = 'none'", "doc @> '{\"k\":\"none\"}'"] {
            if !ids(db, clause).await.is_empty() {
                problems.push(format!("{clause} finds a row"));
            }
        }
        assert!(problems.is_empty(), "{label}:\n{}", problems.join("\n"));
    }

    fn select(&self, f: impl Fn(&(i64, String, String)) -> bool) -> Vec<i64> {
        self.0.iter().filter(|(_, r)| f(r)).map(|(id, _)| *id).collect()
    }
}

async fn prepared(db: &Arc<Database>) -> Summary {
    prepare(vec![db.clone()], Duration::from_secs(60), STANDS).await
}

async fn stopped(db: &Arc<Database>) -> SealOutcome {
    let report: ShutdownReport = db.seal_for_shutdown(Duration::from_secs(60)).await;
    assert!(report.skipped.is_empty(), "{report:?}");
    report.sealed.into_iter().find(|s| s.name.contains(NAME)).expect("the table's seal").outcome
}

#[test]
fn a_tail_is_short_up_to_its_limits() {
    for (tail, slots, short) in [
        (0, 0, true),
        (0, 50, true),
        (1, 99, false),
        (1, 100, true),
        (100, 10_000, true),
        (101, 10_000, false),
        (TAIL_SLOTS, 1_000_000, true),
        (TAIL_SLOTS + 1, 10_000_000, false),
        (u64::MAX, u64::MAX, false),
    ] {
        assert_eq!(short_tail(tail, slots), short, "{tail} of {slots}");
    }
}

/// Prepared, then written a little: the stop keeps the snapshot, and the
/// open indexes what came after. The writes are the kinds that could spoil
/// it: an integer update (which would be made in place), a delete, a block
/// rolled back. A second stop and open of the extended table answer alike.
///
/// Mutation (`holds_overwrites` false): the update unlinks the snapshot and
/// the stop writes a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_after_a_prepare_keeps_the_snapshot_and_the_open_adds_the_tail() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let _snap = storage_override::set(d, IndexStorage::Snapshot);
    let db = open(d).await;
    let mut model = Model::create(&db, 4_000).await;
    let summary = prepared(&db).await;
    assert_eq!(summary.ready, summary.tables, "{summary}");
    assert!(summary.written >= 1, "{summary}");

    let t = table(&db);
    let before = t.in_place_column_updates();
    model.insert(&db, 4_000..4_010).await;
    for id in [17, 170, 1_700] {
        model.set_a(&db, id, 900_000 + id).await;
    }
    model.delete(&db, 33).await;
    rolled_back(&db, &format!("INSERT INTO {NAME} (id, a, s, doc) VALUES (9999, -7, 'none', '{{\"k\":\"none\"}}')")).await;
    assert_eq!(t.in_place_column_updates(), before, "a prepared table was overwritten in place");
    assert!(t.snapshot_stands().await, "a few writes spoiled the snapshot");
    drop(t);
    let touched = [17, 170, 1_700, 33, 4_000, 4_009, 9_999];

    let snapshot = std::fs::metadata(d.join(format!("{NAME}.ixs"))).unwrap().modified().unwrap();
    match stopped(&db).await {
        SealOutcome::BaseKept { tail } => assert!((14..=40).contains(&tail), "{tail}"),
        other => panic!("the snapshot was not kept: {}", other.describe()),
    }
    assert_eq!(std::fs::metadata(d.join(format!("{NAME}.ixs"))).unwrap().modified().unwrap(), snapshot);
    close(d, db);
    scoped::give_up(d);

    for round in 0..2 {
        let db = open(d).await;
        let t = table(&db);
        settled(&t).await;
        assert!(matches!(t.index_origin(), Origin::Extended | Origin::Loaded), "round {round}: {:?}", t.index_origin());
        drop(t);
        model.check(&db, &touched, &format!("round {round}")).await;
        let outcome = stopped(&db).await;
        assert!(outcome.is_clean(), "round {round}: {}", outcome.describe());
        close(d, db);
    }
}

/// More rows than a short tail: the stop writes the snapshot again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_tail_is_sealed_in_full() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let _snap = storage_override::set(d, IndexStorage::Snapshot);
    let db = open(d).await;
    let mut model = Model::create(&db, 1_000).await;
    prepared(&db).await;
    model.insert(&db, 1_000..1_200).await;
    assert!(!table(&db).snapshot_stands().await);
    let outcome = stopped(&db).await;
    assert!(matches!(outcome, SealOutcome::Published), "{}", outcome.describe());
    close(d, db);
    scoped::give_up(d);
    let db = open(d).await;
    let t = table(&db);
    settled(&t).await;
    assert_eq!(t.index_origin(), Origin::Loaded);
    drop(t);
    model.check(&db, &[1_000, 1_199], "after a full seal").await;
    close(d, db);
}

/// A vacuum between the prepare and the stop, and rows that take the slots
/// it freed: whichever way the stop decides, the reopened table answers as
/// its data does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vacuum_after_the_prepare_loses_no_row() {
    for full in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let _snap = storage_override::set(d, IndexStorage::Snapshot);
        let db = open(d).await;
        let mut model = Model::create(&db, 3_000).await;
        for id in 100..120 {
            model.delete(&db, id).await;
        }
        prepared(&db).await;
        for id in 200..210 {
            model.delete(&db, id).await;
        }
        exec(&db, &format!("{} {NAME}", if full { "VACUUM FULL" } else { "VACUUM" })).await;
        model.insert(&db, 5_000..5_015).await;
        let outcome = stopped(&db).await;
        assert!(outcome.is_clean(), "full {full}: {}", outcome.describe());
        close(d, db);
        scoped::give_up(d);
        let db = open(d).await;
        settled(&table(&db)).await;
        model.check(&db, &[100, 119, 205, 5_000, 5_014], &format!("full {full}, {}", outcome.describe())).await;
        close(d, db);
    }
}

/// Given up, rows are overwritten in place again, which unlinks the
/// snapshot, and the stop writes it anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_preparation_given_up_lets_rows_be_overwritten_again() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let _snap = storage_override::set(d, IndexStorage::Snapshot);
    let db = open(d).await;
    let mut model = Model::create(&db, 1_000).await;
    prepared(&db).await;
    let t = table(&db);
    let before = t.in_place_column_updates();
    model.set_a(&db, 5, 700_005).await;
    assert_eq!(t.in_place_column_updates(), before);
    scoped::give_up(d);
    model.set_a(&db, 6, 700_006).await;
    assert!(t.in_place_column_updates() > before, "overwrites in place did not come back");
    drop(t);
    let outcome = stopped(&db).await;
    assert!(matches!(outcome, SealOutcome::Published), "{}", outcome.describe());
    close(d, db);
    let db = open(d).await;
    settled(&table(&db)).await;
    model.check(&db, &[5, 6], "given up").await;
    close(d, db);
}

/// The power fails around every step of the snapshot a prepare writes, after
/// it, and after the stop that kept it: each image opens and answers as the
/// rows committed by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_in_a_prepare_or_after_a_kept_snapshot_loses_nothing() {
    let base = tempfile::tempdir().unwrap();
    let _snap = storage_override::set(base.path(), IndexStorage::Snapshot);
    let dir = base.path().join("db");
    std::fs::create_dir(&dir).unwrap();
    let db = open(&dir).await;
    let mut model = Model::create(&db, 2_000).await;
    db.sync_durable().unwrap();
    let rec = Recorder::start(&dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let guards: Vec<_> = ["snapshot_after_fsync", "snapshot_after_rename", "clean_append_before_fsync", "clean_after_fsync"]
        .iter()
        .map(|name| failpoint::arm(name, &dir, 1, rec.cut_action(name.to_string(), sink.clone())))
        .collect();
    prepared(&db).await;
    drop(guards);
    let mut points: Vec<(CrashPoint, Model)> =
        sink.lock().drain(..).filter_map(Result::ok).map(|p| (p, model.clone())).collect();
    assert!(!points.is_empty(), "no step of the snapshot was cut");
    model.set_a(&db, 9, 800_009).await;
    model.insert(&db, 2_000..2_008).await;
    model.delete(&db, 11).await;
    db.sync_durable().unwrap();
    points.push((rec.cut_quiescent("written after the prepare").unwrap(), model.clone()));
    let outcome = stopped(&db).await;
    assert!(matches!(outcome, SealOutcome::BaseKept { .. }), "{}", outcome.describe());
    points.push((rec.cut_quiescent("after the stop").unwrap(), model.clone()));
    close(&dir, db);
    drop(rec);
    scoped::give_up(&dir);
    for (n, (point, model)) in points.iter().enumerate() {
        for seed in 0..3 {
            let img = base.path().join(format!("image_{n}_{seed}"));
            point.write_image(seed, &img);
            let db = open(&img).await;
            settled(&table(&db)).await;
            model.check(&db, &[9, 11, 2_000, 2_007], &format!("{} seed {seed}", point.label)).await;
            close(&img, db);
            let _ = std::fs::remove_dir_all(&img);
        }
    }
}

/// Sessions that write all the while: none waits long for a prepare, not one
/// write is lost, and the prepare ends in its time even when it is short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_go_on_through_a_prepare() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let _snap = storage_override::set(d, IndexStorage::Snapshot);
    let db = open(d).await;
    let mut model = Model::create(&db, 3_000).await;
    let stop = StdArc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3i64)
        .map(|w| {
            let (db, stop) = (db.clone(), stop.clone());
            tokio::spawn(async move {
                let (mut n, mut worst) = (0i64, Duration::ZERO);
                while !stop.load(Ordering::Acquire) {
                    let id = 100_000 * (w + 1) + n;
                    let at = Instant::now();
                    exec(&db, &format!("INSERT INTO {NAME} (id, a, s, doc) VALUES ({id}, {}, 's{id}', '{{\"k\":\"k{}\"}}')", id * 3, id % 97)).await;
                    worst = worst.max(at.elapsed());
                    n += 1;
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                (w, n, worst)
            })
        })
        .collect();
    for within in [Duration::from_millis(200), Duration::from_secs(10)] {
        let at = Instant::now();
        let summary = prepare(vec![db.clone()], within, STANDS).await;
        // The seals under way are told to end, and given a moment.
        assert!(at.elapsed() < within + CANCEL_GRACE * 3 + Duration::from_secs(5), "{:?} of {within:?}: {summary}", at.elapsed());
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.store(true, Ordering::Release);
    let mut touched = Vec::new();
    for w in writers {
        let (w, n, worst) = tokio::time::timeout(SETTLE, w).await.expect("a writer hangs").unwrap();
        assert!(n > 0, "writer {w} wrote nothing");
        // Generous: a debug build beside others. The seal itself waits for
        // half a second at most before it lets the writers go.
        assert!(worst < Duration::from_secs(5), "writer {w} waited {worst:?}");
        for id in 100_000 * (w + 1)..100_000 * (w + 1) + n {
            model.0.insert(id, (id * 3, format!("s{id}"), format!("k{}", id % 97)));
        }
        touched.push(100_000 * (w + 1) + n - 1);
    }
    let outcome = stopped(&db).await;
    assert!(outcome.is_clean(), "{}", outcome.describe());
    close(d, db);
    scoped::give_up(d);
    let db = open(d).await;
    settled(&table(&db)).await;
    model.check(&db, &touched, "after the writers").await;
    close(d, db);
}

/// A block may hold the locks of many tables: a prepare and a stop wait for
/// all of them together no longer than their limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_holds_many_tables_does_not_outlast_the_limit() {
    use crate::core::mvcc::row_locks::Acquired;
    use crate::core::mvcc::table_locks::{LockOwner, TableMode};
    const TABLES: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let _snap = storage_override::set(d, IndexStorage::Snapshot);
    let db = open(d).await;
    let model = Model::create(&db, 500).await;
    let holder = LockOwner::block(db.transactions.begin_owner()).unwrap();
    for i in 0..TABLES {
        exec(&db, &format!("CREATE TABLE held_{i} (id BIGINT PRIMARY KEY)")).await;
        let got = db.row_locks.acquire_table(&format!("held_{i}"), holder.id(), TableMode::AccessExclusive);
        assert_eq!(got, Acquired::Yes, "held_{i}");
    }

    // One name after another, the prepare would wait 40 s and the stop 200 s.
    let within = Duration::from_secs(3);
    let at = Instant::now();
    let summary = prepare(vec![db.clone()], within, STANDS).await;
    assert!(at.elapsed() < within + Duration::from_secs(10), "{:?}: {summary}", at.elapsed());
    let at = Instant::now();
    db.seal_for_shutdown(within).await;
    assert!(at.elapsed() < within + Duration::from_secs(10), "the stop took {:?}", at.elapsed());

    db.row_locks.release_owner(holder);
    db.transactions.end_owner(holder.id());
    close(d, db);
    scoped::give_up(d);
    let db = open(d).await;
    settled(&table(&db)).await;
    model.check(&db, &[], "after the held tables").await;
    close(d, db);
}
