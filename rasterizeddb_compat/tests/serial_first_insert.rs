//! The first insert after a restart learns how far a table's ids got. It read
//! every row into memory for that, about 900 bytes each, and so did every
//! other session whose first insert came at the same time: two million rows
//! took 1.8 GB for one insert, and eight at once had the server killed.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::core::row::table::counts::TABLES_READ;
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection, Row};

/// One test at a time: they count what the process reads and holds.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// No statement here waits for longer than this unless it waits for ever.
const LIMIT: Duration = Duration::from_secs(60);

/// The most a stop that recorded nothing may skip (`row::table::serials`).
const WIDEST_GAP: i64 = 8192;

struct Site {
    root: PathBuf,
    server: Option<TestServer>,
}

impl Site {
    async fn start(name: &str) -> Site {
        let root = std::env::temp_dir().join(format!("serial_first_insert_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let mut site = Site { root, server: None };
        site.open().await;
        site
    }

    async fn open(&mut self) {
        self.server = Some(TestServer::start_file_backed(&self.root.to_string_lossy()).await.expect("server"));
    }

    /// The server again, as after an update (`clean`) or a kill.
    async fn restart(&mut self, clean: bool) {
        let server = self.server.take().expect("a running server");
        if clean {
            let _ = server.database().seal_for_shutdown(Duration::from_secs(10)).await;
        }
        drop(server);
        self.open().await;
    }

    async fn connect(&self) -> PgConnection {
        PgConnection::connect(&self.server.as_ref().expect("a running server").url()).await.expect("connect")
    }

    fn end(mut self) {
        self.server = None;
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn run(c: &mut PgConnection, sql: &str) {
    tokio::time::timeout(LIMIT, c.execute(AssertSqlSafe(sql)))
        .await
        .unwrap_or_else(|_| panic!("{sql}: still waiting"))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn number(c: &mut PgConnection, sql: &str) -> i64 {
    tokio::time::timeout(LIMIT, sqlx::query(AssertSqlSafe(sql)).fetch_one(c))
        .await
        .unwrap_or_else(|_| panic!("{sql}: still waiting"))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .get(0)
}

/// A field of `/proc/self/status` in bytes; `None` where there is none.
fn held(field: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with(field))?;
    line.split_whitespace().nth(1)?.parse::<u64>().ok().map(|kb| kb * 1024)
}

/// Eight sessions insert first at the same time: one reads the table, a
/// batch of rows at a time, and all get ids of their own.
///
/// Mutations: `sequence::Reading` a no-op, or `is_read` not asked again once
/// it is held (the table is read eight times); the rows gathered before the
/// largest is taken (the memory).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn eight_first_inserts_at_once_read_the_table_once_and_hold_none_of_it() {
    const ROWS: i64 = 200_000;
    let _alone = ALONE.lock().await;
    let mut site = Site::start("eight").await;
    let mut c = site.connect().await;
    // (No index: it is read from end to end.)
    run(&mut c, "CREATE TABLE big (id BIGSERIAL, v BIGINT)").await;
    run(&mut c, &format!("INSERT INTO big (v) SELECT g FROM generate_series(1, {ROWS}) AS g")).await;
    // Above everything any counter recorded, so that only the rows say.
    let top = 10 * ROWS;
    run(&mut c, &format!("INSERT INTO big (id, v) VALUES ({top}, 0)")).await;
    drop(c);
    site.restart(true).await;

    let mut sessions = Vec::new();
    for _ in 0..8 {
        sessions.push(site.connect().await);
    }
    let read = TABLES_READ.load(Ordering::Relaxed);
    // The peak is counted from here on, where the system can.
    let measured = std::fs::write("/proc/self/clear_refs", "5").is_ok();
    let before = held("VmRSS:");
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(sessions.len()));
    let mut inserts = Vec::new();
    for mut c in sessions {
        let start = start.clone();
        inserts.push(tokio::spawn(async move {
            start.wait().await;
            number(&mut c, "INSERT INTO big (v) VALUES (0) RETURNING id").await
        }));
    }
    let mut ids = Vec::new();
    for insert in inserts {
        ids.push(insert.await.expect("insert"));
    }
    let peak = held("VmHWM:");
    ids.sort_unstable();
    assert_eq!(ids, (top + 1..=top + 8).collect::<Vec<_>>());
    assert_eq!(TABLES_READ.load(Ordering::Relaxed) - read, 1, "read once for all eight");
    if let (true, Some(before), Some(peak)) = (measured, before, peak) {
        let grown = peak.saturating_sub(before) >> 20;
        // One reader's rows were about 170 MB, eight readers' 1.4 GB.
        assert!(grown < 100, "eight first inserts held {grown} MB");
    }
    site.end();
}

/// What an id is counted from: the largest a committed row holds. Not one
/// that was rolled back or deleted, even the largest there is, from which
/// there would be no next one. With an index over the column and without.
///
/// Mutation: `largest_counts` without its visibility test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ids_are_counted_from_the_rows_that_are_there() {
    let _alone = ALONE.lock().await;
    for clean in [true, false] {
        let mut site = Site::start(&format!("tops_{clean}")).await;
        let mut c = site.connect().await;
        let mut tables = Vec::new();
        for (suffix, key) in [("keyed", " PRIMARY KEY"), ("bare", "")] {
            for case in ["undone", "gone", "above", "empty"] {
                let table = format!("{case}_{suffix}");
                run(&mut c, &format!("CREATE TABLE {table} (id SERIAL{key}, v BIGINT)")).await;
                if case != "empty" {
                    run(&mut c, &format!("INSERT INTO {table} (v) VALUES (1), (2), (3)")).await;
                }
                tables.push((case, table));
            }
        }
        for (case, table) in &tables {
            match *case {
                "undone" => {
                    run(&mut c, "BEGIN").await;
                    run(&mut c, &format!("INSERT INTO {table} (id, v) VALUES (2147483647, 0)")).await;
                    run(&mut c, "ROLLBACK").await;
                }
                "gone" => {
                    run(&mut c, &format!("INSERT INTO {table} (id, v) VALUES (2147483647, 0)")).await;
                    run(&mut c, &format!("DELETE FROM {table} WHERE id = 2147483647")).await;
                }
                "above" => run(&mut c, &format!("INSERT INTO {table} (id, v) VALUES (100000, 0)")).await,
                _ => {}
            }
        }
        drop(c);
        site.restart(clean).await;
        let mut c = site.connect().await;
        for (case, table) in &tables {
            let id = number(&mut c, &format!("INSERT INTO {table} (v) VALUES (0) RETURNING id::bigint")).await;
            let what = format!("{table}, {}", if clean { "stopped" } else { "killed" });
            match *case {
                "above" => assert_eq!(id, 100_001, "{what}"),
                "empty" => assert_eq!(id, 1, "{what}"),
                _ if clean => assert_eq!(id, 4, "{what}"),
                _ => assert!((4..=4 + WIDEST_GAP).contains(&id), "{what}: {id}"),
            }
        }
        drop(c);
        site.end();
    }
}

/// Each counter of a table with several takes its own column's largest,
/// whatever their widths and wherever they stand in the row.
///
/// Mutation: `largest_counts` answering in the order of the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_counter_of_a_table_takes_its_own_column() {
    let _alone = ALONE.lock().await;
    let mut site = Site::start("widths").await;
    let mut c = site.connect().await;
    run(&mut c, "CREATE TABLE w (b BIGSERIAL, t TEXT, s SMALLSERIAL, v INT, i SERIAL)").await;
    // More rows than one batch, the largest of each in another place.
    run(&mut c, "INSERT INTO w (b, t, s, v, i) SELECT g, 'x', 1, 2147483647, 1 FROM generate_series(1, 9000) AS g").await;
    run(&mut c, "UPDATE w SET s = 700 WHERE b = 1").await;
    run(&mut c, "UPDATE w SET i = 80000 WHERE b = 5000").await;
    run(&mut c, "UPDATE w SET b = 5000000000 WHERE b = 8999").await;
    drop(c);
    site.restart(true).await;
    let mut c = site.connect().await;
    let row = sqlx::query("INSERT INTO w (t) VALUES ('y') RETURNING b, s::bigint, i::bigint")
        .fetch_one(&mut c)
        .await
        .expect("insert");
    assert_eq!((row.get::<i64, _>(0), row.get::<i64, _>(1), row.get::<i64, _>(2)), (5_000_000_001, 701, 80_001));
    drop(c);
    site.end();
}

/// A `nextval` waits for a table another session holds exclusively, and that
/// session's own first insert goes on meanwhile.
///
/// Mutation: `sequence::Reading` taken before the table's lock (both wait
/// for ever).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nextval_waiting_for_the_table_does_not_stop_its_holders_insert() {
    let _alone = ALONE.lock().await;
    let mut site = Site::start("exclusive").await;
    let mut c = site.connect().await;
    run(&mut c, "CREATE TABLE x (id BIGSERIAL PRIMARY KEY, v BIGINT)").await;
    run(&mut c, "INSERT INTO x (v) VALUES (1), (2), (3)").await;
    drop(c);
    site.restart(true).await;

    let mut holder = site.connect().await;
    run(&mut holder, "BEGIN").await;
    run(&mut holder, "LOCK TABLE x IN ACCESS EXCLUSIVE MODE").await;
    let mut other = site.connect().await;
    let waiting = tokio::spawn(async move { number(&mut other, "SELECT nextval('x_id_seq')").await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let inserted = number(&mut holder, "INSERT INTO x (v) VALUES (0) RETURNING id").await;
    run(&mut holder, "COMMIT").await;
    let drawn = waiting.await.expect("nextval");
    let mut ids = [inserted, drawn];
    ids.sort_unstable();
    assert_eq!(ids, [4, 5]);
    drop(holder);
    site.end();
}
