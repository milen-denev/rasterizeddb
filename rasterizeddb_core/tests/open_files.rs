//! The open-file budget (`storage_providers::handles`): the files of idle
//! tables are closed past it and opened again by their next use, with every
//! row where it was; and a process with no handles left refuses a new table
//! instead of dying.
//!
//! One test, in a process of its own: the budget and the limits are the
//! process's.
#![cfg(target_os = "linux")]

use rasterizeddb_core::{
    BATCH_SIZE, MAX_PERMITS_THREADS,
    core::{
        database::Database,
        row::row::vec_into_rows,
        rql::{executor::execute, lexer_s1::recognize_query_purpose},
        storage_providers::handles,
    },
};
use rclite::Arc;

const TABLES: usize = 220;

async fn run(db: &Arc<Database>, q: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(q).unwrap_or_else(|| panic!("not recognized: {q}"));
    execute(purpose, db.clone()).await
}

async fn ok(db: &Arc<Database>, q: &str) {
    let r = run(db, q).await;
    assert_ne!(r.first(), Some(&3u8), "{q}: {}", String::from_utf8_lossy(&r));
}

async fn number(db: &Arc<Database>, q: &str) -> i64 {
    let r = run(db, q).await;
    assert_eq!(r.first(), Some(&2u8), "{q}: {}", String::from_utf8_lossy(&r));
    let rows = vec_into_rows(&r[1..]).expect("rows");
    let bytes = rows[0].columns[0].data.into_slice();
    let mut buf = [0u8; 8];
    buf[..bytes.len().min(8)].copy_from_slice(&bytes[..bytes.len().min(8)]);
    i64::from_le_bytes(buf)
}

/// Files under `dir` this process holds: through a descriptor or a mapping.
fn held_under(dir: &str) -> (usize, usize) {
    let fds = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|e| std::fs::read_link(e.ok()?.path()).ok())
        .filter(|p| p.starts_with(dir))
        .count();
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap().lines().filter(|l| l.contains(dir)).count();
    (fds, maps)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_tables_give_up_their_files_and_no_row() {
    MAX_PERMITS_THREADS.get_or_init(|| 4);
    BATCH_SIZE.get_or_init(|| 1_000);
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().canonicalize().unwrap().to_string_lossy().to_string();
    let db = Arc::new(Database::new(&at).await);

    // Unlimited first: what the tables would hold.
    handles::set_max_open_files(u64::MAX);
    for t in 0..TABLES {
        ok(&db, &format!("CREATE TABLE t{t} (id INT, n BIGINT, note VARCHAR)")).await;
        ok(&db, &format!("INSERT INTO t{t} (id, n, note) VALUES (1, {t}, 'a'), (2, 10, 'b')")).await;
    }
    let all = handles::open_files();
    println!("open without a budget: {all} for {TABLES} tables, held {:?}", held_under(&at));
    assert!(all > 512, "the budget below must bite: {all}");
    assert_eq!(handles::files_closed(), 0);

    handles::set_max_open_files(256);
    // Every table in turn, three times over, written and read; two tasks
    // stay on the same few tables while the rest come and go.
    let busy: Vec<_> = (0..2)
        .map(|w| {
            let db = db.clone();
            tokio::spawn(async move {
                for i in 0..300 {
                    ok(&db, &format!("INSERT INTO t{w} (id, n, note) VALUES ({}, 1, 'busy')", 100 + i)).await;
                    let n = number(&db, &format!("SELECT COUNT(*) FROM t{w} WHERE id >= 100")).await;
                    assert_eq!(n, i + 1, "a row written before is missing from t{w}");
                }
            })
        })
        .collect();
    for round in 0..3 {
        for t in 2..TABLES {
            ok(&db, &format!("UPDATE t{t} SET n = n + 1 WHERE id = 2")).await;
            ok(&db, &format!("INSERT INTO t{t} (id, n, note) VALUES ({}, 5, 'c')", 3 + round)).await;
            let sum = number(&db, &format!("SELECT SUM(n) FROM t{t}")).await;
            assert_eq!(sum, t as i64 + 10 + 6 * (round + 1), "t{t}, round {round}");
        }
    }
    for task in busy {
        task.await.unwrap();
    }
    let (open, closed) = (handles::open_files(), handles::files_closed());
    let (fds, maps) = held_under(&at);
    println!("under a budget of 256: open {open}, closed {closed}, fds {fds}, maps {maps}");
    assert!(closed > 500, "only {closed} files were closed");
    // Soft: files in use stay open. Each thread's cache may keep a mapping.
    assert!(open <= 400, "{open} handles open under a budget of 256");
    assert!(fds <= 500 && maps <= 500, "{fds} descriptors, {maps} mappings");

    // A table dropped while its files are closed, and made again: nothing of
    // the first shows in the second.
    ok(&db, "DROP TABLE t5").await;
    ok(&db, "CREATE TABLE t5 (id INT, n BIGINT, note VARCHAR)").await;
    assert_eq!(number(&db, "SELECT COUNT(*) FROM t5").await, 0);
    ok(&db, "INSERT INTO t5 (id, n, note) VALUES (1, 77, 'new')").await;
    assert_eq!(number(&db, "SELECT SUM(n) FROM t5").await, 77);

    // No handles left at all: refused, and the server goes on.
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) }, 0);
    let mut hogs = Vec::new();
    let low = libc::rlimit { rlim_cur: limit.rlim_cur.min(1024), rlim_max: limit.rlim_max };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &low) }, 0);
    while let Ok(f) = std::fs::File::open("/dev/null") {
        hogs.push(f);
    }
    // Idle files make room for the one table; with those handles taken too,
    // nothing is left to give.
    let mut refused = None;
    for i in 0..60 {
        let r = run(&db, &format!("CREATE TABLE full{i} (id INT)")).await;
        if r.first() == Some(&3u8) {
            refused = Some(String::from_utf8_lossy(&r).to_string());
            break;
        }
        while let Ok(f) = std::fs::File::open("/dev/null") {
            hogs.push(f);
        }
    }
    drop(hogs);
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
    let refused = refused.expect("a table was made with no handles left");
    assert!(refused.contains("insufficient resources"), "{refused}");
    ok(&db, "CREATE TABLE after (id INT)").await;
    for t in (2..TABLES).filter(|t| *t != 5) {
        assert_eq!(number(&db, &format!("SELECT SUM(n) FROM t{t}")).await, t as i64 + 28, "t{t} at the end");
    }
}
