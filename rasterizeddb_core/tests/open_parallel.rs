//! A catalogue of fifty databases opened several at once holds what it holds
//! opened one after the other: the same rows, the next ids, and no more files
//! or memory on the way there than a few databases' worth.
//!
//! One test in a process of its own: it counts the process's descriptors.

#![cfg(target_os = "linux")]
#![recursion_limit = "256"]

use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rasterizeddb_core::core::database::Database;
use rasterizeddb_core::core::database::catalog::DatabaseCatalog;
use rasterizeddb_core::core::database::opening::set_open_parallel;
use rasterizeddb_core::core::row::row::{Row, vec_into_rows};
use rasterizeddb_core::core::rql::executor::execute;
use rasterizeddb_core::core::rql::lexer_s1::recognize_query_purpose;
use rclite::Arc;

const DATABASES: usize = 50;
/// The most ids a restart that was no clean stop leaves out
/// (`row::table_serials`, `MOST_STEP`).
const LARGEST_GAP: i64 = 1024;

async fn run(database: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(sql).unwrap_or_else(|| panic!("unrecognised: {sql}"));
    let response = execute(purpose, database.clone()).await;
    if response.first() == Some(&3) {
        panic!("`{sql}` failed: {}", String::from_utf8_lossy(&response[1..]));
    }
    response
}

async fn rows(database: &Arc<Database>, sql: &str) -> Vec<Row> {
    vec_into_rows(&run(database, sql).await[1..]).expect("a decodable result set")
}

fn int(row: &Row, column: usize) -> i64 {
    i64::from_le_bytes(row.columns[column].data.into_slice().try_into().expect("eight bytes"))
}

async fn contents(database: &Arc<Database>) -> Vec<(i64, i64)> {
    rows(database, "SELECT id, n FROM t ORDER BY id").await.iter().map(|r| (int(r, 0), int(r, 1))).collect()
}

/// The most descriptors and resident bytes the process had while it lived.
struct Peak {
    stop: StdArc<AtomicBool>,
    files: StdArc<AtomicU64>,
    resident: StdArc<AtomicU64>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Peak {
    fn watch() -> Self {
        let (stop, files, resident): (StdArc<AtomicBool>, StdArc<AtomicU64>, StdArc<AtomicU64>) = Default::default();
        let (s, f, r) = (stop.clone(), files.clone(), resident.clone());
        let thread = std::thread::spawn(move || {
            while !s.load(Ordering::Acquire) {
                f.fetch_max(descriptors(), Ordering::AcqRel);
                r.fetch_max(resident_bytes(), Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(2));
            }
        });
        Peak { stop, files, resident, thread: Some(thread) }
    }

    fn end(mut self) -> (u64, u64) {
        self.stop.store(true, Ordering::Release);
        self.thread.take().unwrap().join().unwrap();
        (self.files.load(Ordering::Acquire), self.resident.load(Ordering::Acquire))
    }
}

fn descriptors() -> u64 {
    std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count() as u64)
}

fn resident_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1).and_then(|pages| pages.parse::<u64>().ok()))
        .map_or(0, |pages| pages * 4096)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fifty_databases_open_at_once_as_they_do_in_turn() {
    let _ = rasterizeddb_core::MAX_PERMITS_THREADS.set(4);
    let _ = rasterizeddb_core::BATCH_SIZE.set(1024);
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_string_lossy().into_owned();
    let names: Vec<String> = (0..DATABASES).map(|n| format!("db{n:02}")).collect();
    // The logs stay installed for the process; a restart has none.
    let forget = || {
        let _ = rasterizeddb_core::core::wal::remove_for(&root);
        for name in &names {
            let _ = rasterizeddb_core::core::wal::remove_for(&tmp.path().join(name).to_string_lossy());
        }
    };
    {
        let catalogue = DatabaseCatalog::open(Some(&root), "main").await.unwrap();
        for (n, name) in names.iter().enumerate() {
            catalogue.create(name).await.unwrap();
            let db = catalogue.get(name).unwrap();
            run(&db, "CREATE TABLE t (id BIGSERIAL PRIMARY KEY, n BIGINT)").await;
            for k in 0..3 {
                run(&db, &format!("INSERT INTO t (n) VALUES ({})", n * 10 + k)).await;
            }
        }
    }
    forget();

    // What each table holds, as read back once written.
    let mut held: Vec<Vec<(i64, i64)>> =
        (0..DATABASES as i64).map(|n| (0..3).map(|k| (k + 1, n * 10 + k)).collect()).collect();
    let mut peaks = Vec::new();
    // In turn, eight at once, and what the server decides by itself.
    for (round, at_once) in [1, 8, 0].into_iter().enumerate() {
        set_open_parallel(at_once);
        let before = descriptors();
        let peak = Peak::watch();
        let started = Instant::now();
        let catalogue = DatabaseCatalog::open(Some(&root), "main").await.unwrap();
        let took = started.elapsed();
        let (files, resident) = peak.end();
        println!("{at_once} at once: {took:?}, {files} descriptors (from {before}), {} MiB", resident >> 20);
        peaks.push((files.saturating_sub(before), resident));

        for (n, name) in names.iter().enumerate() {
            let db = catalogue.get(name).unwrap_or_else(|| panic!("{name} did not open"));
            assert_eq!(contents(&db).await, held[n], "{name}, {at_once} at once");
            // The next id is above every id the table has had, and no further
            // above than its own reservation: never one that a row has.
            let value = 1000 + round as i64;
            run(&db, &format!("INSERT INTO t (n) VALUES ({value})")).await;
            let now = contents(&db).await;
            let (id, stored) = *now.last().unwrap();
            let last = held[n].last().unwrap().0;
            assert!(last < id && id <= last + LARGEST_GAP + 1, "{name}, {at_once} at once: {id} after {last}");
            assert_eq!((now.len(), stored), (held[n].len() + 1, value), "{name}, {at_once} at once");
            assert_eq!(now[..held[n].len()], held[n][..], "{name}, {at_once} at once");
            held[n] = now;
        }
        drop(catalogue);
        forget();
    }
    set_open_parallel(0);

    let (files, resident) = peaks[0];
    for (more_files, more_resident) in &peaks[1..] {
        assert!(*more_files <= files + 8 * 64, "{more_files} descriptors opening at once, {files} in turn");
        assert!(*more_resident <= resident + (512 << 20), "{more_resident} bytes opening at once, {resident} in turn");
    }
}
