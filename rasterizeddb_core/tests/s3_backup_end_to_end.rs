//! Backup and restore a real database, through a real object store.
//!
//! Skipped unless `RDB_S3_TEST_ENDPOINT` is set. See `s3_backup_minio.rs` for
//! how to bring one up.
//!
//! These are the tests that justify the feature: a database is written to while
//! a snapshot is taken, the snapshot and the archived log are restored into a
//! fresh directory, and the restored directory is *opened as a database* and
//! queried. Anything short of that — checking bytes, checking file counts —
//! would not catch a backup that produces files the engine cannot open.

#![recursion_limit = "256"]

#![cfg(feature = "s3_backup")]

use std::path::Path;

use rasterizeddb_core::core::backup::manifest::RecoveryTarget;
use rasterizeddb_core::core::backup::s3::{Credentials, Endpoint};
use rasterizeddb_core::core::backup::{BackupConfig, BackupService};
use rasterizeddb_core::core::database::Database;
use rasterizeddb_core::core::row::row::vec_into_rows;
use rasterizeddb_core::core::rql::executor::execute;
use rasterizeddb_core::core::rql::lexer_s1::recognize_query_purpose;

use rclite::Arc;

/// Identifies this run of the suite.
fn run_id() -> &'static str {
    static ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ID.get_or_init(|| format!("{:016x}", fastrand::u64(..)))
}

/// A raw client against the same bucket, for tests that need to reach past the
/// service and disturb what it wrote.
fn client_for(config: &BackupConfig) -> rasterizeddb_core::core::backup::s3::S3Client {
    use rasterizeddb_core::core::backup::s3::{S3Client, S3Config};
    S3Client::new(S3Config {
        endpoint: config.endpoint.clone(),
        region: config.region.clone(),
        bucket: config.bucket.clone(),
        credentials: config.credentials.clone(),
        path_style: config.path_style,
        max_attempts: config.max_attempts,
    })
    .expect("client")
}

/// Seeds the process-wide knobs that `main` normally sets.
///
/// The query processor reads its worker count from a `OnceLock` that only the
/// binary populates, so an integration test has to stand in for it.
fn init_engine_globals() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rasterizeddb_core::MAX_PERMITS_THREADS.set(4);
        let _ = rasterizeddb_core::BATCH_SIZE.set(10_000);
    });
}

/// A configuration pointed at the test bucket under a prefix of its own, so
/// tests do not see each other's catalogues.
///
/// Without `RDB_S3_TEST_ENDPOINT` the suite runs against the in-process
/// [`fake_s3`](rasterizeddb_core::core::backup::fake_s3), so it runs everywhere;
/// set the variable to run it against a real store as well.
fn config(prefix: &str) -> Option<BackupConfig> {
    let (endpoint, credentials) = match std::env::var("RDB_S3_TEST_ENDPOINT") {
        Ok(endpoint) => (
            endpoint,
            Credentials::from_env().expect("AWS credentials must be set"),
        ),
        Err(_) => (
            rasterizeddb_core::core::backup::fake_s3::shared().endpoint(),
            Credentials {
                access_key: "fake".to_string(),
                secret_key: "fake".to_string(),
                session_token: None,
            },
        ),
    };
    Some(BackupConfig {
        bucket: std::env::var("RDB_S3_TEST_BUCKET").unwrap_or_else(|_| "rdbtest".to_string()),
        // Unique per run as well as per test: each run builds a fresh database
        // in a fresh temp directory, and a prefix already holding a *different*
        // database's catalogue is refused — correctly, but it would make the
        // second run of the suite fail for the wrong reason.
        // `RDB_S3_TEST_PREFIX` puts a run against a real bucket under a root
        // of its own, apart from any production prefix in the same bucket.
        prefix: format!(
            "{}/{}/{prefix}",
            std::env::var("RDB_S3_TEST_PREFIX").unwrap_or_else(|_| "e2e".to_string()),
            run_id()
        ),
        region: std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
        endpoint: Endpoint::parse(&endpoint).expect("endpoint must be a URL"),
        credentials,
        path_style: true,
        // Low levels: these tests are about correctness, and a high level would
        // spend seconds proving something the compression round-trip test in
        // the unit suite already covers.
        snapshot_level: 3,
        segment_level: 3,
        compression_threads: 1,
        long_range: true,
        part_size: 5 * 1024 * 1024,
        upload_concurrency: 2,
        max_attempts: 3,
        // Every schedule off: these tests drive each step explicitly, so a
        // background flush firing mid-assertion could not confuse them.
        snapshot_interval_secs: 0,
        wal_flush_secs: 0,
        wal_bundle_bytes: 0,
        rollover_interval_secs: 0,
        verify_interval_secs: 0,
        retain_snapshots: 0,
        staging_max_bytes: 0,
        incremental_min_bytes: 0,
        incremental_chunk_bytes: 0,
        // `RDB_S3_TEST_ENCRYPTION_KEY=file:/path` runs the whole suite sealed.
        options: rasterizeddb_core::core::backup::BackupOptions {
            encryption_key: std::env::var("RDB_S3_TEST_ENCRYPTION_KEY").ok(),
            ..Default::default()
        },
    })
}

/// The catalogue's key under a config's prefix.
///
/// `BackupConfig::key` is private and widening it so a test can reach the
/// manifest would be the wrong trade — the prefix rule is one line.
fn manifest_key(config: &BackupConfig) -> String {
    format!(
        "{}{}",
        config.normalized_prefix(),
        rasterizeddb_core::core::backup::manifest::MANIFEST_KEY
    )
}

async fn run(database: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose =
        recognize_query_purpose(sql).unwrap_or_else(|| panic!("could not recognise {sql:?}"));
    let response = execute(purpose, database.clone()).await;
    assert_ne!(
        response.first(),
        Some(&3u8),
        "{sql} failed: {}",
        String::from_utf8_lossy(&response[1..])
    );
    response
}

/// Runs a statement inside an explicit transaction.
async fn run_in_txn(
    database: &Arc<Database>,
    sql: &str,
    tx: rasterizeddb_core::core::mvcc::transaction::TxId,
) -> Vec<u8> {
    let purpose =
        recognize_query_purpose(sql).unwrap_or_else(|| panic!("could not recognise {sql:?}"));
    let response =
        rasterizeddb_core::core::rql::executor::execute_in_txn(purpose, database.clone(), tx).await;
    assert_ne!(
        response.first(),
        Some(&3u8),
        "{sql} failed: {}",
        String::from_utf8_lossy(&response[1..])
    );
    response
}

/// Rows a `SELECT` returned.
async fn count_rows(database: &Arc<Database>, sql: &str) -> usize {
    let response = run(database, sql).await;
    assert_eq!(response.first(), Some(&2u8), "{sql} returned no result set");
    vec_into_rows(&response[1..]).expect("rows decode").len()
}

/// Opens a restored directory as a database and counts what survived.
async fn count_in_restored(dir: &Path, sql: &str) -> usize {
    let database = Arc::new(Database::new(dir.to_str().unwrap()).await);
    count_rows(&database, sql).await
}

/// A directory no earlier test in this process has used.
///
/// `temp_testdir::TempDir::default()` hands out the first free name of
/// `rstest`, `rstest.1`, …, so a test gets the very path a finished test just
/// deleted. The write-ahead log registry is process-wide and keyed by path,
/// and the finished test's databases never left it: a `BackupService` at the
/// reused path archives every log registered under it as a stream of its
/// own, the dead test's included. That gave
/// `archiving_suspends_when_staging_fills_and_resumes_when_it_drains`
/// staging directories for `early` and `late`, the databases of
/// `a_created_database_is_archived_and_restored`.
fn fresh_root() -> temp_testdir::TempDir {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    temp_testdir::TempDir::new(
        std::env::temp_dir().join(format!("rdb_s3_e2e_{}_{n}", std::process::id())),
        true,
    )
}

/// Every entry under a staging directory, with its size (or `dir`), for a
/// failure message: which segment appeared says which checkpoint staged it.
fn staging_listing(dir: &Path) -> String {
    fn walk(base: &Path, at: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(at) else { return };
        let mut entries: Vec<_> = entries.flatten().collect();
        entries.sort_by_key(|e| e.file_name());
        for e in entries {
            let path = e.path();
            let rel = path.strip_prefix(base).unwrap_or(&path).display().to_string();
            match std::fs::metadata(e.path()) {
                Ok(m) if m.is_dir() => {
                    out.push(format!("{rel}/ (dir)"));
                    walk(base, &path, out);
                }
                Ok(m) => out.push(format!("{rel} ({} bytes)", m.len())),
                Err(err) => out.push(format!("{rel} (unreadable: {err})")),
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    format!("[{}]", out.join(", "))
}

macro_rules! e2e_test {
    ($name:ident, $config:ident, $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            let Some($config) = config(stringify!($name)) else {
                eprintln!(
                    "skipping {}: RDB_S3_TEST_ENDPOINT is not set",
                    stringify!($name)
                );
                return;
            };
            init_engine_globals();
            $body
        }
    };
}

e2e_test!(
    restores_a_database_that_can_be_opened_and_queried,
    config,
    {
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE people (id INT, name STRING)").await;
        for i in 0..50 {
            run(
                &database,
                &format!("INSERT INTO people (id, name) VALUES ({i}, 'person{i}')"),
            )
            .await;
        }
        assert_eq!(count_rows(&database, "SELECT * FROM people").await, 50);

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        service.snapshot_now().await.expect("snapshot");

        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");

        assert_eq!(
            count_in_restored(&target, "SELECT * FROM people").await,
            50,
            "the restored database must hold every row the original did"
        );
    }
);

e2e_test!(captures_writes_that_happened_after_the_snapshot, config, {
    // The snapshot is taken, then more rows are written, then the log is
    // archived. A restore must pick up both halves — this is the whole point
    // of archiving the log rather than only snapshotting.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE events (id INT, note STRING)").await;
    for i in 0..20 {
        run(
            &database,
            &format!("INSERT INTO events (id, note) VALUES ({i}, 'before')"),
        )
        .await;
    }

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    for i in 20..45 {
        run(
            &database,
            &format!("INSERT INTO events (id, note) VALUES ({i}, 'after')"),
        )
        .await;
    }
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    assert_eq!(
        count_in_restored(&target, "SELECT * FROM events").await,
        45,
        "rows written after the snapshot must come back from the archived log"
    );
});

e2e_test!(a_table_created_after_the_snapshot_comes_back_from_the_log, config, {
    // The archived log names every file by a hash of its name, and a restore
    // resolved those only against the files the snapshot holds. A table
    // created after the snapshot has none there, so every record of it was
    // "unresolved" and skipped: found seeding a replica from a live backup,
    // where the restored copy lacked a table the source had, with a warning
    // and nothing else.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE older (id INT, note STRING)").await;
    run(&database, "INSERT INTO older (id, note) VALUES (1, 'before')").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    run(&database, "CREATE TABLE newcomer (id INT, note STRING)").await;
    for i in 0..30 {
        run(
            &database,
            &format!("INSERT INTO newcomer (id, note) VALUES ({i}, 'after')"),
        )
        .await;
    }
    run(&database, "INSERT INTO older (id, note) VALUES (2, 'after')").await;
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    let report = rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    assert_eq!(report.records_unresolved, 0, "every archived record names a file the restore can find");
    assert_eq!(count_in_restored(&target, "SELECT * FROM older").await, 2);
    assert_eq!(
        count_in_restored(&target, "SELECT * FROM newcomer").await,
        30,
        "a table created after the snapshot must come back from the archived log"
    );
});

e2e_test!(a_restore_across_a_drop_and_recreate_brings_no_old_row_back, config, {
    // The snapshot holds the old table's files. The archived log after it
    // holds the drop's barrier, then the recreated table's records, which
    // were written into files that started empty. Replayed over the old
    // files, the new rows covered the start and every old row past them came
    // back under the new table.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE reborn (id INT, note STRING)").await;
    for i in 0..20 {
        run(
            &database,
            &format!("INSERT INTO reborn (id, note) VALUES ({i}, 'old')"),
        )
        .await;
    }

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    run(&database, "DROP TABLE reborn").await;
    run(&database, "CREATE TABLE reborn (id INT, note STRING)").await;
    run(&database, "INSERT INTO reborn (id, note) VALUES (100, 'new')").await;
    assert_eq!(count_rows(&database, "SELECT * FROM reborn").await, 1);
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    drop(database);
    remove_tree(&live).await;

    let restored = Arc::new(Database::new(target.to_str().unwrap()).await);
    assert_eq!(
        count_rows(&restored, "SELECT * FROM reborn WHERE note = 'old'").await,
        0,
        "the restore brought the dropped table's rows back under the new one"
    );
    assert_eq!(
        count_rows(&restored, "SELECT * FROM reborn").await,
        1,
        "the restored table does not hold exactly the recreated table's row"
    );
});

e2e_test!(a_restore_keeps_a_table_renamed_onto_a_dropped_name_before_the_snapshot, config, {
    // The drop's barrier for `x` committed before the snapshot began, in the
    // segment the snapshot's own first cut archives, so it is replayed. The
    // copy holds `x` as the rename made it: `y`'s bytes, copied with no log
    // record. A restore that took the barrier for one committed after the
    // copy began emptied `x`, and nothing in the log could fill it again.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE x (id INT, note STRING)").await;
    run(&database, "CREATE TABLE y (id INT, note STRING)").await;
    for i in 0..5 {
        run(&database, &format!("INSERT INTO x (id, note) VALUES ({i}, 'dropped')")).await;
    }
    for i in 0..12 {
        run(&database, &format!("INSERT INTO y (id, note) VALUES ({i}, 'renamed')")).await;
    }
    run(&database, "DROP TABLE x").await;
    run(&database, "ALTER TABLE y RENAME TO x").await;
    assert_eq!(count_rows(&database, "SELECT * FROM x WHERE note = 'renamed'").await, 12);

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    run(&database, "INSERT INTO x (id, note) VALUES (100, 'after')").await;
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    drop(database);
    remove_tree(&live).await;

    let restored = Arc::new(Database::new(target.to_str().unwrap()).await);
    assert_eq!(
        count_rows(&restored, "SELECT * FROM x WHERE note = 'renamed'").await,
        12,
        "the restore emptied a table renamed onto a dropped name before the snapshot"
    );
    assert_eq!(count_rows(&restored, "SELECT * FROM x WHERE note = 'dropped'").await, 0);
    assert_eq!(count_rows(&restored, "SELECT * FROM x WHERE note = 'after'").await, 1);
});

e2e_test!(a_drop_does_not_wait_for_a_snapshot_upload_in_progress, config, {
    // A snapshot keeps deletions out only while it cuts the logs and reads
    // where its copy begins; a barrier and its deletion both after that point
    // are emptied by a restore however long the copy runs. Held for the whole
    // snapshot instead, every DROP, rename, move and ALTER rewrite in the
    // process waited for the upload, minutes over a slow link.
    //
    // The upload is stalled by holding the in-process store's lock, so this
    // needs the fake store.
    if std::env::var("RDB_S3_TEST_ENDPOINT").is_ok() {
        eprintln!("skipping: the upload can only be stalled on the in-process store");
        return;
    }
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE kept (id INT, note STRING)").await;
    run(&database, "CREATE TABLE doomed (id INT, note STRING)").await;
    for i in 0..5 {
        run(&database, &format!("INSERT INTO kept (id, note) VALUES ({i}, 'k')")).await;
        run(&database, &format!("INSERT INTO doomed (id, note) VALUES ({i}, 'd')")).await;
    }
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");

    let store = rasterizeddb_core::core::backup::fake_s3::shared().store.clone();
    let stalled = store.lock();
    let snapshot = tokio::spawn({
        let service = service.clone();
        async move { service.snapshot_now().await }
    });
    // A snapshot is running once the compaction gate, which it holds for its
    // whole run, is taken; from there it cannot finish while the store is
    // held.
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let probe = tokio::time::timeout(
                std::time::Duration::from_millis(5),
                rasterizeddb_core::core::backup::compaction_permit(),
            )
            .await;
            if probe.is_err() {
                break;
            }
            drop(probe);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the snapshot never started");
    let dropped = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        run(&database, "DROP TABLE doomed"),
    )
    .await;
    drop(stalled);
    assert!(dropped.is_ok(), "a drop waited for a snapshot's upload");
    snapshot.await.unwrap().expect("snapshot");
    assert_eq!(count_rows(&database, "SELECT * FROM kept").await, 5);
});

e2e_test!(recovers_to_a_point_in_time, config, {
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE ledger (id INT, note STRING)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    for i in 0..30 {
        run(
            &database,
            &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'good')"),
        )
        .await;
    }
    // The barrier: everything up to here is recoverable, and the commit
    // sequence at this instant is the point a recovery can be asked for.
    service.archive_wal_barrier().await.expect("archive");
    let good_lsn = rasterizeddb_core::core::wal::wal_for(live.to_str().unwrap())
        .expect("the log is installed")
        .commit_lsn();

    // Then the mistake everyone wants to undo.
    for i in 30..60 {
        run(
            &database,
            &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'oops')"),
        )
        .await;
    }
    service.archive_wal_barrier().await.expect("archive");

    let full = root.join("restored-full");
    rasterizeddb_core::core::backup::restore_from(&config, &full, RecoveryTarget::Latest)
        .await
        .expect("restore latest");
    assert_eq!(count_in_restored(&full, "SELECT * FROM ledger").await, 60);

    let rewound = root.join("restored-pit");
    let report = rasterizeddb_core::core::backup::restore_from(
        &config,
        &rewound,
        RecoveryTarget::Lsn(good_lsn),
    )
    .await
    .expect("restore to a point in time");
    assert_eq!(report.recovered_to_lsn, Some(good_lsn));

    assert_eq!(
        count_in_restored(&rewound, "SELECT * FROM ledger").await,
        30,
        "recovery to LSN {good_lsn} must stop before the later writes"
    );
});

e2e_test!(recovers_to_an_instant_inside_one_archived_bundle, config, {
    // The commits on both sides of the instant reach the archive in one
    // bundle, archived after it. Placed by when bundles were archived, the
    // restore had no bundle at or before the instant and kept none of the
    // good rows; placed by each commit's time, it keeps exactly them.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE ledger (id INT, note STRING)").await;
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    for i in 0..30 {
        run(&database, &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'good')")).await;
    }
    // The instant: a whole second after the good rows, before the bad.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    let wait = std::time::Duration::from_micros(1_000_000 - now.subsec_micros() as u64 + 50_000);
    tokio::time::sleep(wait).await;
    let instant = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    for i in 30..60 {
        run(&database, &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'oops')")).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    service.archive_wal_barrier().await.expect("archive");

    let rewound = root.join("restored-at-time");
    rasterizeddb_core::core::backup::restore_from(&config, &rewound, RecoveryTarget::Time(instant))
        .await
        .expect("restore to an instant");
    assert_eq!(count_in_restored(&rewound, "SELECT * FROM ledger WHERE note = 'good'").await, 30);
    assert_eq!(
        count_in_restored(&rewound, "SELECT * FROM ledger WHERE note = 'oops'").await,
        0,
        "recovery to {instant} must stop before the commits after it"
    );
});

e2e_test!(
    a_snapshot_taken_under_concurrent_writes_still_restores,
    config,
    {
        // The fuzzy-copy claim, against a live engine: rows keep being inserted for
        // the whole duration of the snapshot, so the files it copies are captured
        // at inconsistent moments and only replay can reconcile them.
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE busy (id INT, payload STRING)").await;
        for i in 0..100 {
            run(
                &database,
                &format!("INSERT INTO busy (id, payload) VALUES ({i}, 'seed')"),
            )
            .await;
        }

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");

        let writer_db = database.clone();
        let writer = tokio::spawn(async move {
            for i in 100..400 {
                let sql = format!("INSERT INTO busy (id, payload) VALUES ({i}, 'concurrent')");
                let purpose = recognize_query_purpose(&sql).expect("parses");
                execute(purpose, writer_db.clone()).await;
            }
        });

        service.snapshot_now().await.expect("snapshot");
        writer.await.expect("writer finished");

        // Everything the writer did, whether it landed before, during or after the
        // copy, is now archived.
        service.archive_wal_barrier().await.expect("archive");

        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");

        let restored = count_in_restored(&target, "SELECT * FROM busy").await;
        let original = count_rows(&database, "SELECT * FROM busy").await;
        assert_eq!(original, 400);
        assert_eq!(
            restored, original,
            "a snapshot taken under concurrent writes must restore to the same row count"
        );
    }
);

e2e_test!(the_sql_surface_drives_the_same_operations, config, {
    // `BACKUP` / `SHOW BACKUPS` / `RESTORE` go through the ordinary statement
    // dispatch, so this also confirms the new grammar does not shadow anything
    // and that its results decode as a result set.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE notes (id INT, body STRING)").await;
    for i in 0..10 {
        run(
            &database,
            &format!("INSERT INTO notes (id, body) VALUES ({i}, 'n{i}')"),
        )
        .await;
    }

    // `install` rather than `connect`: the statement handler reaches the
    // service through the process-wide slot the server sets at start-up.
    rasterizeddb_core::core::backup::install(config.clone(), live.to_str().unwrap())
        .await
        .expect("install");

    let response = run(&database, "BACKUP DATABASE TO S3").await;
    assert_eq!(response.first(), Some(&0u8), "BACKUP should report a count");
    let uploaded = u64::from_le_bytes(response[1..9].try_into().unwrap());
    assert!(uploaded > 0, "the snapshot object should not be empty");

    for i in 10..20 {
        run(
            &database,
            &format!("INSERT INTO notes (id, body) VALUES ({i}, 'n{i}')"),
        )
        .await;
    }
    run(&database, "BACKUP WAL").await;

    // One row per snapshot and one per archived bundle.
    let listed = count_rows(&database, "SHOW BACKUPS").await;
    assert!(listed >= 2, "SHOW BACKUPS listed {listed} rows");

    let target = root.join("restored");
    let response = run(
        &database,
        &format!("RESTORE DATABASE FROM S3 TO '{}'", target.display()),
    )
    .await;
    assert_eq!(response.first(), Some(&2u8), "RESTORE should report a row");

    assert_eq!(count_in_restored(&target, "SELECT * FROM notes").await, 20);

    // Restoring over the directory the server is serving from is refused, and
    // says what to do instead.
    let sql = format!("RESTORE DATABASE FROM S3 TO '{}'", live.display());
    let purpose = recognize_query_purpose(&sql).expect("parses");
    let response = execute(purpose, database.clone()).await;
    assert_eq!(response.first(), Some(&3u8));
    let message = String::from_utf8_lossy(&response[1..]);
    assert!(message.contains("--restore-from-s3"), "{message}");
});

e2e_test!(a_pruned_catalogue_still_restores, config, {
    // Retention is the one operation whose bug is silent: deleting a segment a
    // surviving snapshot still needs produces a catalogue that looks healthy
    // and a restore that cannot complete. So the check is not "did it delete
    // the right keys" but "does what is left still rebuild the database".
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE t (id INT, tag STRING)").await;

    let mut config = config;
    config.retain_snapshots = 2;
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");

    // Four generations, each a snapshot with writes and an archive flush after
    // it, so retention has both snapshots and segments to consider.
    for generation in 0..4 {
        for i in 0..10 {
            run(
                &database,
                &format!(
                    "INSERT INTO t (id, tag) VALUES ({}, 'g{generation}')",
                    generation * 10 + i
                ),
            )
            .await;
        }
        service.snapshot_now().await.expect("snapshot");
        service.archive_wal_barrier().await.expect("archive");
    }

    let manifest = service.manifest_snapshot().await;
    assert_eq!(
        manifest.snapshots.len(),
        2,
        "retention should have kept exactly the two newest snapshots"
    );

    // Everything the surviving catalogue points at must still be fetchable, and
    // the result must be the whole database.
    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore after pruning");
    assert_eq!(count_in_restored(&target, "SELECT * FROM t").await, 40);

    // And the older of the two survivors must still be usable on its own,
    // which is the case retention is most likely to have broken.
    let oldest = manifest
        .snapshots_newest_first()
        .last()
        .expect("two survivors")
        .id
        .clone();
    let rewound = root.join("restored-oldest");
    rasterizeddb_core::core::backup::restore_from(
        &config,
        &rewound,
        RecoveryTarget::Snapshot(oldest.clone()),
    )
    .await
    .unwrap_or_else(|e| panic!("the oldest surviving snapshot {oldest} no longer restores: {e}"));
    assert_eq!(count_in_restored(&rewound, "SELECT * FROM t").await, 30);
});

e2e_test!(
    a_failed_restore_leaves_nothing_behind_and_can_be_retried,
    config,
    {
        // Without this the target directory would hold a half-unpacked database
        // after a failure, and the emptiness check would then refuse the retry —
        // a trap rather than a safeguard. The restore is therefore assembled in a
        // sibling directory and moved into place only once it is complete.
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE t (id INT, body STRING)").await;
        for i in 0..30 {
            run(
                &database,
                &format!("INSERT INTO t (id, body) VALUES ({i}, 'row{i}')"),
            )
            .await;
        }

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        let good = service.snapshot_now().await.expect("snapshot");

        // Corrupt the snapshot object so unpacking fails part way through, which is
        // what a truncated upload or bit-rot would look like.
        let client = client_for(&config);
        let original = client.get_object(&good.key).await.expect("fetch snapshot");
        let mut damaged = original.clone();
        let midpoint = damaged.len() / 2;
        damaged[midpoint] ^= 0xff;
        client
            .put_object(&good.key, &damaged)
            .await
            .expect("overwrite");

        let target = root.join("restored");
        let err =
            rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
                .await
                .expect_err("a corrupted snapshot must not restore");
        eprintln!("corrupted restore failed as expected: {err}");

        assert!(
            !target.exists(),
            "a failed restore must not leave a directory behind"
        );
        assert!(
            !root.join(".restored.restore-partial").exists(),
            "the staging directory must be cleaned up too"
        );

        // Put the good object back; the same target must now be usable.
        client
            .put_object(&good.key, &original)
            .await
            .expect("restore object");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("the retry must succeed");
        assert_eq!(count_in_restored(&target, "SELECT * FROM t").await, 30);
    }
);

e2e_test!(the_background_task_archives_without_being_asked, config, {
    // The scheduled flush is what turns the configured interval into an actual
    // recovery point objective. Untested, a mistake in the loop would show up
    // as "we thought we had five-minute coverage" after an incident.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE t (id INT)").await;

    let mut config = config;
    config.wal_flush_secs = 1;
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    service.spawn_background();

    for i in 0..25 {
        run(&database, &format!("INSERT INTO t (id) VALUES ({i})")).await;
    }

    // Nothing is flushed by hand from here on; the loop has to do it.
    let before = service.manifest_snapshot().await.segments.len();
    let mut archived = false;
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        if service.manifest_snapshot().await.segments.len() > before {
            archived = true;
            break;
        }
    }
    assert!(archived, "the scheduled flush never archived anything");

    // The first bundle the loop uploads can be a cut taken before the last
    // inserts reached it: against a real store, with its latency, the restore
    // that followed it at once held 0 or 1 of the 25 rows. What the loop owes
    // is everything, within its schedule, so restores are retried until they
    // hold it or the time is up.
    let mut restored = 0;
    for attempt in 0..20 {
        let target = root.join(format!("restored-{attempt}"));
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");
        restored = count_in_restored(&target, "SELECT * FROM t").await;
        if restored == 25 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    assert_eq!(restored, 25, "what the background task archived must be enough to restore");
});

e2e_test!(
    archiving_suspends_when_staging_fills_and_resumes_when_it_drains,
    config,
    {
        // The failure this guards against is an outage, not data loss: uploads stop
        // working, checkpoints keep handing segments to a directory nobody drains,
        // and the disk fills until the database stops.
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE t (id INT)").await;

        // Every log the process has registered under this directory: the
        // service archives each as a stream, so one left by an earlier test
        // that used the same path would get a staging directory of its own.
        let logs_here: Vec<String> = rasterizeddb_core::core::wal::registered()
            .into_iter()
            .map(|(dir, _)| dir)
            .filter(|dir| Path::new(dir).starts_with(&live))
            .collect();

        let mut config = config;
        config.staging_max_bytes = 64 * 1024;
        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");

        assert!(!service.archiving_is_suspended());

        // Stand in for a backlog of segments that failed to upload.
        let ballast = service.staging_dir().join("00000000000000ff.wseg");
        std::fs::create_dir_all(service.staging_dir()).unwrap();
        std::fs::write(&ballast, vec![0u8; 128 * 1024]).unwrap();

        service.enforce_staging_ceiling();
        assert!(
            service.archiving_is_suspended(),
            "archiving should suspend once staging passes its ceiling"
        );

        // And checkpoints must actually stop staging, or the disk keeps filling.
        let wal = rasterizeddb_core::core::wal::wal_for(live.to_str().unwrap()).expect("wal");
        assert!(
            !wal.is_archiving(),
            "a suspended service must detach from the log"
        );

        for i in 0..20 {
            run(&database, &format!("INSERT INTO t (id) VALUES ({i})")).await;
        }
        wal.checkpoint().expect("checkpoint");
        let staged = staging_listing(&service.staging_dir());
        assert_eq!(
            std::fs::read_dir(service.staging_dir()).unwrap().count(),
            1,
            "a suspended service must not accumulate new segments; staging holds: {staged}; \
             logs registered under {} before connect: {logs_here:?}",
            live.display()
        );

        // Drain it, and the service must come back on its own.
        std::fs::remove_file(&ballast).unwrap();
        service.enforce_staging_ceiling();
        assert!(
            !service.archiving_is_suspended(),
            "archiving should resume once drained"
        );
        assert!(wal.is_archiving(), "the log must be re-attached on resume");
    }
);

e2e_test!(transaction_outcomes_survive_a_restore, config, {
    // The engine is MVCC: a row's visibility depends on how its transaction
    // ended, and that outcome lives in `db_transactions.status` rather than in
    // the row. A snapshot that captured the rows but not the status log would
    // restore into a database that cannot tell a committed row from a rolled
    // back one — and the rows would still be *there*, so it would look fine.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE ledger (id INT, note STRING)").await;

    // `BEGIN`/`COMMIT`/`ROLLBACK` are session state in the pgwire layer rather
    // than statements the recogniser knows, so the block is driven through the
    // transaction manager directly — which is what that layer does underneath.
    // `commit` records the outcome in memory; the flush after it is what makes
    // it durable, and it is a separate call on purpose — a statement inside the
    // block pays for its own rows and its outcome record with one `fdatasync`
    // rather than two. The pgwire layer calls both (`flush_outcomes`), and a
    // test that drove only the first would be asserting durability against a
    // path that never claimed it.
    let committed = database.transactions.begin();
    for i in 0..10 {
        run_in_txn(
            &database,
            &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'kept')"),
            committed,
        )
        .await;
    }
    database.transactions.commit(committed);
    database
        .transactions
        .flush()
        .expect("the commit outcome must be durable");

    let rolled_back = database.transactions.begin();
    for i in 100..110 {
        run_in_txn(
            &database,
            &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'undone')"),
            rolled_back,
        )
        .await;
    }
    database.transactions.abort(rolled_back);
    database
        .transactions
        .flush()
        .expect("the rollback outcome must be durable");

    let live_rows = count_rows(&database, "SELECT * FROM ledger").await;
    assert_eq!(
        live_rows, 10,
        "the rollback should have left nothing behind"
    );

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    // The status log must have come along, or the rolled-back rows reappear.
    assert!(
        target.join("db_transactions.status").exists(),
        "the transaction status log must be part of the snapshot"
    );
    // And the id reservation beside it, or the restored database can hand
    // out an id a restored row already carries.
    assert!(
        target.join("db_transactions.next").exists(),
        "the transaction id reservation must be part of the snapshot"
    );
    assert_eq!(
        count_in_restored(&target, "SELECT * FROM ledger").await,
        10,
        "a restored database must agree with the original about which \
         transactions committed"
    );
});

e2e_test!(
    a_snapshot_whose_log_cannot_be_archived_is_discarded,
    config,
    {
        // `Wal::checkpoint` returns `Ok(())` when it declines to run — and it can
        // decline in two places, the second of them under the writer lock, after
        // the point where staging happens. A snapshot that inferred "my window was
        // cut" from that `Ok` would record an `end_lsn` whose records were never
        // archived: a catalogue entry that looks healthy and a restore that stops
        // short of consistency and says nothing.
        //
        // So the snapshot checks the condition instead, and discards itself if it
        // does not hold. Losing a snapshot costs a retry; recording an
        // unrestorable one costs whatever depended on it.
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE t (id INT)").await;
        for i in 0..10 {
            run(&database, &format!("INSERT INTO t (id) VALUES ({i})")).await;
        }

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");

        // Hold a transaction with a pending in-place write open. That is exactly
        // the condition that makes every checkpoint decline. It targets a scratch
        // file rather than a real one, so committing it later disturbs nothing.
        let wal = rasterizeddb_core::core::wal::wal_for(live.to_str().unwrap()).expect("wal");
        let scratch = live.join("scratch.db");
        std::fs::write(&scratch, vec![0u8; 64]).unwrap();
        let scratch_id = rasterizeddb_core::core::wal::file_id_for_name("scratch.db");
        wal.register_file(scratch_id, &scratch).unwrap();

        let pending = wal.begin();
        wal.log_in_place(pending, scratch_id, 0, b"held")
            .expect("log in place");

        let err = service
            .snapshot_now()
            .await
            .expect_err("a snapshot whose log cannot be archived must not be recorded");
        assert!(
            err.to_string().contains("could not be archived"),
            "unexpected error: {err}"
        );
        eprintln!("snapshot correctly discarded: {err}");

        assert!(
            service.manifest_snapshot().await.snapshots.is_empty(),
            "a discarded snapshot must leave no catalogue entry behind"
        );

        // With the transaction closed, checkpoints work again and the retry lands.
        wal.commit_txn(pending).expect("commit");
        service
            .snapshot_now()
            .await
            .expect("the retry should succeed");
        assert_eq!(service.manifest_snapshot().await.snapshots.len(), 1);

        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");
        assert_eq!(count_in_restored(&target, "SELECT * FROM t").await, 10);
    }
);

e2e_test!(refuses_to_restore_over_an_existing_directory, config, {
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE t (id INT)").await;
    run(&database, "INSERT INTO t (id) VALUES (1)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    // Merging a restore into files that are already a database would leave one
    // that is neither the old nor the new.
    let err = rasterizeddb_core::core::backup::restore_from(&config, &live, RecoveryTarget::Latest)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists, "{err}");
});

e2e_test!(a_prefix_belonging_to_another_database_is_refused, config, {
    let root = fresh_root();
    let first = root.join("first");
    let second = root.join("second");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();

    let db_one = Arc::new(Database::new(first.to_str().unwrap()).await);
    run(&db_one, "CREATE TABLE t (id INT)").await;
    let service = BackupService::connect(config.clone(), first.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    // Two databases sharing a prefix would overwrite each other's catalogue and
    // leave both unrestorable, so the second one is stopped at start-up.
    let _db_two = Arc::new(Database::new(second.to_str().unwrap()).await);
    let err = match BackupService::connect(config.clone(), second.to_str().unwrap()).await {
        Err(e) => e,
        Ok(_) => panic!("a second database must not be allowed to share the prefix"),
    };
    assert!(err.to_string().contains("already holds backups"), "{err}");
});

e2e_test!(
    a_prefix_with_no_snapshot_gets_its_base_without_being_asked,
    config,
    {
        // The bug this pins: the snapshot loop slept a whole interval before doing
        // anything, so a new prefix held nothing restorable for a day — while the
        // archive loop happily filled it with segments that had no snapshot to
        // replay onto. Every deployment restarted inside the interval never got a
        // base at all, and the only thing that ever produced one was somebody
        // pressing BACKUP NOW.
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE t (id INT)").await;
        for i in 0..12 {
            run(&database, &format!("INSERT INTO t (id) VALUES ({i})")).await;
        }

        let mut config = config;
        // A day away: on the old behaviour nothing whatsoever happens in the next
        // ten seconds.
        config.snapshot_interval_secs = 86_400;
        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        assert!(
            service.manifest_snapshot().await.snapshots.is_empty(),
            "the prefix must start empty for this to be testing anything"
        );

        // Nothing is snapshotted by hand from here on.
        service.spawn_background();

        let mut took_one = false;
        for _ in 0..40 {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            if !service.manifest_snapshot().await.snapshots.is_empty() {
                took_one = true;
                break;
            }
        }
        assert!(
            took_one,
            "a prefix with no snapshot must not wait out the interval"
        );

        // And it is a real one: file counts and a successful upload have both lied
        // before, so the assertion is a restore.
        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");
        assert_eq!(count_in_restored(&target, "SELECT * FROM t").await, 12);
    }
);

e2e_test!(
    an_overdue_snapshot_is_taken_at_start_not_an_interval_later,
    config,
    {
        // The second half of the same bug. A catalogue that already holds a
        // snapshot used to have its next one scheduled from process start, so a
        // server restarted more often than the interval never reached one —
        // silently, since the loop is running and the log keeps being archived.
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();

        let database = Arc::new(Database::new(live.to_str().unwrap()).await);
        run(&database, "CREATE TABLE t (id INT)").await;
        run(&database, "INSERT INTO t (id) VALUES (1)").await;

        let mut config = config;
        config.snapshot_interval_secs = 86_400;
        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        service.snapshot_now().await.expect("snapshot");

        // Reach past the service and age the catalogue by two days, which is what a
        // host that has been restarting inside the interval looks like.
        let client = client_for(&config);
        let key = manifest_key(&config);
        let mut manifest = rasterizeddb_core::core::backup::manifest::Manifest::decode(
            &client.get_object(&key).await.expect("manifest"),
        )
        .expect("decode");
        let two_days = 2 * 86_400;
        for snapshot in &mut manifest.snapshots {
            snapshot.started_at = snapshot.started_at.saturating_sub(two_days);
            snapshot.finished_at = snapshot.finished_at.saturating_sub(two_days);
        }
        let before = manifest.snapshots.len();
        client
            .put_object(&key, &manifest.encode())
            .await
            .expect("put manifest");

        // A fresh service over the aged catalogue — a restart, in other words.
        let restarted = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("reconnect");
        restarted.spawn_background();

        let mut caught_up = false;
        for _ in 0..40 {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            if restarted.manifest_snapshot().await.snapshots.len() > before {
                caught_up = true;
                break;
            }
        }
        assert!(
            caught_up,
            "a snapshot two days overdue must be taken at start, not an interval later"
        );
    }
);

e2e_test!(a_rollover_records_when_it_happened, config, {
    // A rollover leaves an ordinary snapshot behind, so without this stamp
    // nothing in the catalogue says one ever ran — and the schedule would have
    // to start from process start again, which is the bug two tests up.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE t (id INT)").await;
    run(&database, "INSERT INTO t (id) VALUES (1)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("first snapshot");
    assert_eq!(
        service.manifest_snapshot().await.last_rollover_at,
        0,
        "an ordinary snapshot is not a rollover"
    );

    service.rollover_now().await.expect("rollover");
    let stamped = service.manifest_snapshot().await.last_rollover_at;
    assert_ne!(stamped, 0, "a rollover must record when it happened");

    // And it is on the object, not just in memory: the point of the stamp is
    // that the next process reads it.
    let client = client_for(&config);
    let key = manifest_key(&config);
    let published = rasterizeddb_core::core::backup::manifest::Manifest::decode(
        &client.get_object(&key).await.expect("manifest"),
    )
    .expect("decode");
    assert_eq!(published.last_rollover_at, stamped);

    // The rollover kept exactly one generation, and it restores.
    assert_eq!(published.snapshots.len(), 1);
    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    assert_eq!(count_in_restored(&target, "SELECT * FROM t").await, 1);
});

e2e_test!(a_rollover_removes_the_bundles_behind_it, config, {
    // What a rollover promises, checked against the bucket rather than against
    // the catalogue: an entry dropped from the manifest while its object stays
    // behind is the same bill at the end of the month, and the same prefix that
    // never stops growing.
    //
    // The rule that decides which bundles those are lives in
    // `manifest::segment_needed_by`, and the case that made a live rollover
    // keep every one of them — a surviving snapshot whose `start_lsn` is 0
    // because the commit sequence restarted with the log — is pinned in the
    // unit tests there. This one holds the end of it: what is deleted is gone,
    // and what is left still restores every row.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE t (id INT, tag STRING)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");

    // Two generations before the rollover, each with its own archived window.
    for generation in 0..2 {
        for i in 0..5 {
            run(
                &database,
                &format!(
                    "INSERT INTO t (id, tag) VALUES ({}, 'g{generation}')",
                    generation * 5 + i
                ),
            )
            .await;
        }
        service.snapshot_now().await.expect("snapshot");
        service.archive_wal_barrier().await.expect("archive");
    }

    let before = service.manifest_snapshot().await;
    let superseded: Vec<String> = before
        .snapshots
        .iter()
        .map(|s| s.key.clone())
        .chain(before.segments.iter().map(|s| s.key.clone()))
        .collect();
    assert!(
        before.segments.len() >= 2,
        "the test needs bundles to supersede, got {:?}",
        before.segments
    );

    // Writes the rollover's own snapshot has to carry.
    for i in 10..15 {
        run(
            &database,
            &format!("INSERT INTO t (id, tag) VALUES ({i}, 'after')"),
        )
        .await;
    }

    let (report, removed) = service.rollover_now().await.expect("rollover");
    assert!(removed > 0, "the rollover deleted nothing");

    let after = service.manifest_snapshot().await;
    assert_eq!(
        after.snapshots.len(),
        1,
        "a rollover keeps exactly one generation"
    );
    assert_eq!(after.snapshots[0].key, report.key);

    let client = client_for(&config);
    for key in &superseded {
        assert!(
            !after.segments.iter().any(|s| &s.key == key)
                && !after.snapshots.iter().any(|s| &s.key == key),
            "{key} is still in the catalogue after a rollover"
        );
        assert!(
            client.get_object(key).await.is_err(),
            "{key} was dropped from the catalogue but left in the bucket"
        );
    }

    // What remains is self-contained: every row, from the new snapshot and the
    // bundles the rollover kept.
    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore after a rollover");
    assert_eq!(count_in_restored(&target, "SELECT * FROM t").await, 15);
});

e2e_test!(a_created_database_is_archived_and_restored, config, {
    // Every database made with `CREATE DATABASE` is a subdirectory with a log
    // of its own, and the service used to attach to the root's log only. Its
    // checkpoints therefore discarded records that reached no archive — and
    // since the snapshot excludes live logs at every depth, those records were
    // in neither the copy nor the log that reconciles it. The backup reported
    // success over what was left.
    //
    // Both ways in are exercised: a database that exists before the service
    // starts, and one created while it is already running.
    use rasterizeddb_core::core::database::catalog::DatabaseCatalog;

    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();
    let live_str = live.to_str().unwrap().to_string();

    let catalogue = DatabaseCatalog::open(Some(&live_str), "master")
        .await
        .expect("catalogue");
    let master = catalogue.get("master").expect("the default database");
    run(&master, "CREATE TABLE ledger (id INT)").await;
    run(&master, "INSERT INTO ledger (id) VALUES (1)").await;

    let early = catalogue.create("early").await.expect("create early");
    run(&early, "CREATE TABLE t (id INT, tag STRING)").await;
    run(
        &early,
        "INSERT INTO t (id, tag) VALUES (1, 'before the service')",
    )
    .await;

    let service = BackupService::connect(config.clone(), &live_str)
        .await
        .expect("connect");

    // Created after the service attached to what existed: nothing re-runs the
    // attach, so this is the case that needs the catalogue's hook.
    let late = catalogue.create("late").await.expect("create late");
    run(&late, "CREATE TABLE t (id INT, tag STRING)").await;
    for i in 0..5 {
        run(
            &late,
            &format!("INSERT INTO t (id, tag) VALUES ({i}, 'before the snapshot')"),
        )
        .await;
    }
    run(
        &early,
        "INSERT INTO t (id, tag) VALUES (2, 'before the snapshot')",
    )
    .await;

    service.snapshot_now().await.expect("snapshot");

    // Writes after the snapshot: these exist only in the archived log, so they
    // are what proves the log of a created database is being archived at all.
    for i in 5..10 {
        run(
            &late,
            &format!("INSERT INTO t (id, tag) VALUES ({i}, 'after the snapshot')"),
        )
        .await;
    }
    run(
        &early,
        "INSERT INTO t (id, tag) VALUES (3, 'after the snapshot')",
    )
    .await;
    run(&master, "INSERT INTO ledger (id) VALUES (2)").await;
    service.archive_wal_barrier().await.expect("archive");

    let manifest = service.manifest_snapshot().await;
    let snapshot = manifest.snapshots_newest_first()[0];
    for database in ["", "early", "late"] {
        assert!(
            snapshot.window_for(database).is_some(),
            "the snapshot recorded no window for {database:?}"
        );
        assert!(
            !manifest.segments_for(database).is_empty(),
            "no log of {database:?} was archived"
        );
    }
    // One database's records must never end up in another's bundle.
    for segment in &manifest.segments {
        let expected = if segment.database.is_empty() {
            "wal/".to_string()
        } else {
            format!("wal/{}/", segment.database)
        };
        assert!(
            segment.key.contains(&expected),
            "{} does not name the log it came from",
            segment.key
        );
    }

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    // Each created database has a pool file of its own, naming its directory
    // by an absolute path. Left naming the source, the restored database reads
    // the source's files — and the counts below would pass by consulting them.
    for database in ["early", "late"] {
        let pool = std::fs::read_to_string(target.join(database).join("db_storage.cfg"))
            .expect("a created database with a table has a pool file");
        assert!(
            !pool.contains(&live_str),
            "the restored pool file of {database} still names the source:\n{pool}"
        );
    }

    // Each database is opened from its own directory, which is where a restore
    // has to put it for the catalogue to find it again.
    assert_eq!(count_in_restored(&target, "SELECT * FROM ledger").await, 2);
    assert_eq!(
        count_in_restored(&target.join("early"), "SELECT * FROM t").await,
        3
    );
    assert_eq!(
        count_in_restored(&target.join("late"), "SELECT * FROM t").await,
        10,
        "the writes after the snapshot exist only in the archived log"
    );
});

e2e_test!(a_restored_copy_reads_its_own_directory, config, {
    // A restore that answers queries from the *source* directory is the worst
    // shape a backup bug can take: the verification query passes, and it passes
    // by consulting the very thing the copy was supposed to replace. On a host
    // where the source is gone — the case a restore exists for — the same
    // database comes back empty.
    //
    // The mechanism was `db_storage.cfg`. The snapshot carries it like any
    // other file, and it names absolute paths: the source's directory as a
    // storage location, and every table placed on it. Restored elsewhere, it
    // still named the source, so the copy's own files were never opened. A
    // write against the clone would have landed in the original.
    //
    // So the source is taken away before the copy is asked anything.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();

    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE ledger (id INT, note STRING)").await;
    for i in 0..25 {
        run(
            &database,
            &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'kept')"),
        )
        .await;
    }

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    // Nothing may point back at the source.
    let pool = std::fs::read_to_string(target.join("db_storage.cfg")).unwrap_or_default();
    assert!(
        !pool.contains(live.to_str().unwrap()),
        "the restored storage pool still names the source directory:\n{pool}"
    );

    // And the copy has to stand on its own with the source gone.
    drop(database);
    remove_tree(&live).await;

    assert_eq!(
        count_in_restored(&target, "SELECT * FROM ledger").await,
        25,
        "the restored copy must hold its own data, not read the source's"
    );
});

// ---- incremental snapshots -------------------------------------------------

/// The catalogue as it stands in the store.
async fn read_manifest(config: &BackupConfig) -> (Vec<u8>, rasterizeddb_core::core::backup::manifest::Manifest) {
    let bytes = client_for(config)
        .get_object(&manifest_key(config))
        .await
        .expect("manifest");
    let client = rasterizeddb_core::core::backup::crypt::BackupClient::new(config).expect("client");
    let manifest = client.open_catalogue(&bytes).await.expect("decode");
    (bytes, manifest)
}

/// Keys under the config's prefix that start with `under`.
async fn keys_under(config: &BackupConfig, under: &str) -> Vec<String> {
    let prefix = format!("{}{under}", config.normalized_prefix());
    client_for(config)
        .list_prefix(&prefix)
        .await
        .expect("list")
        .into_iter()
        .map(|(k, _)| k)
        .collect()
}

/// A database with one table big enough that its files go out as objects of
/// their own, and one small table that the second snapshot changes.
async fn incremental_source(live: &Path) -> Arc<Database> {
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE big (id INT, payload STRING)").await;
    run(&database, "CREATE TABLE small (id INT, note STRING)").await;
    let values: Vec<String> = (0..400)
        .map(|i| format!("({i}, '{}')", "x".repeat(100 + i % 7)))
        .collect();
    run(
        &database,
        &format!("INSERT INTO big (id, payload) VALUES {}", values.join(", ")),
    )
    .await;
    run(&database, "INSERT INTO small (id, note) VALUES (1, 'one')").await;
    database
}

fn incremental(config: BackupConfig) -> BackupConfig {
    BackupConfig {
        incremental_min_bytes: 4096,
        incremental_chunk_bytes: 0,
        ..config
    }
}

e2e_test!(
    incremental_snapshots_reuse_unchanged_files_and_survive_retention,
    config,
    {
        let config = incremental(config);
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();
        let database = incremental_source(&live).await;

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        let first = service.snapshot_now().await.expect("first snapshot");

        // Only the small table changes between the two.
        for i in 2..30 {
            run(&database, &format!("INSERT INTO small (id, note) VALUES ({i}, 'later')")).await;
        }
        let second = service.snapshot_now().await.expect("second snapshot");

        let (bytes, manifest) = read_manifest(&config).await;
        let s1 = manifest.snapshots.iter().find(|s| s.id == first.id).unwrap();
        let s2 = manifest.snapshots.iter().find(|s| s.id == second.id).unwrap();
        assert!(!s1.objects.is_empty(), "nothing went out as an object: the test proves nothing");
        let first_prefix = format!("snapshots/{}/", first.id);
        let reused: Vec<_> = s2
            .objects
            .iter()
            .filter(|o| o.key.contains(&first_prefix))
            .collect();
        assert!(
            !reused.is_empty(),
            "the second snapshot reused nothing from the first: {:?}",
            s2.objects
        );
        assert!(
            second.compressed_bytes < first.compressed_bytes,
            "an incremental snapshot uploaded as much as a full one ({} vs {})",
            second.compressed_bytes,
            first.compressed_bytes
        );
        // A catalogue using objects is one an older build must refuse.
        assert!(
            rasterizeddb_core::core::backup::manifest::Manifest::decode_understanding(&bytes, 1)
                .is_err(),
            "a version-1 reader accepted a catalogue it would restore without its objects"
        );

        // Retention retires the first snapshot. Its archive and the objects
        // only it used go; the objects the second reuses must stay.
        service.prune_keeping(1).await.expect("prune");
        let left = keys_under(&config, "snapshots/").await;
        assert!(
            !left.iter().any(|k| k.ends_with(&format!("{}.rdba.zst", first.id))),
            "the retired snapshot's archive survived: {left:?}"
        );
        for object in &s2.objects {
            assert!(
                left.contains(&object.key),
                "retention deleted {} which the surviving snapshot restores {} from",
                object.key,
                object.name
            );
        }
        for object in &s1.objects {
            if !s2.objects.iter().any(|o| o.key == object.key) {
                assert!(!left.contains(&object.key), "orphaned object kept: {}", object.key);
            }
        }

        // Restored with the source gone, so it can only read its own files.
        drop(service);
        drop(database);
        remove_tree(&live).await;
        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");
        assert_eq!(count_in_restored(&target, "SELECT * FROM big").await, 400);
        assert_eq!(count_in_restored(&target, "SELECT * FROM small").await, 29);
    }
);

e2e_test!(
    a_grown_table_uploads_only_its_changed_pieces,
    config,
    {
        let config = BackupConfig { incremental_chunk_bytes: 4096, ..incremental(config) };
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();
        let database = incremental_source(&live).await;

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        let first = service.snapshot_now().await.expect("first snapshot");

        // The big table grows at its end; most of its file is unchanged.
        let more: Vec<String> = (400..450).map(|i| format!("({i}, '{}')", "y".repeat(100))).collect();
        run(&database, &format!("INSERT INTO big (id, payload) VALUES {}", more.join(", "))).await;
        let second = service.snapshot_now().await.expect("second snapshot");

        let (bytes, manifest) = read_manifest(&config).await;
        let s1 = manifest.snapshots.iter().find(|s| s.id == first.id).unwrap();
        let s2 = manifest.snapshots.iter().find(|s| s.id == second.id).unwrap();
        let pieces = |s: &rasterizeddb_core::core::backup::manifest::SnapshotEntry| -> Vec<String> {
            s.objects.iter().flat_map(|o| o.pieces.iter().map(|p| p.key.clone())).collect()
        };
        assert!(pieces(s1).len() > 4, "the big table was not stored in pieces: {:?}", s1.objects);
        let first_prefix = format!("snapshots/{}/", first.id);
        let (reused, fresh): (Vec<String>, Vec<String>) =
            pieces(s2).into_iter().partition(|k| k.contains(&first_prefix));
        assert!(
            reused.len() > fresh.len(),
            "a table that only grew re-uploaded most of itself: {} reused, {} new",
            reused.len(),
            fresh.len()
        );
        assert!(
            rasterizeddb_core::core::backup::manifest::Manifest::decode_understanding(&bytes, 6).is_err(),
            "a version-6 reader accepted a catalogue with pieced files"
        );

        // The first snapshot retired: every piece the second restores from stays.
        service.prune_keeping(1).await.expect("prune");
        let left = keys_under(&config, "snapshots/").await;
        for key in pieces(s2) {
            assert!(left.contains(&key), "retention deleted {key}, which the survivor needs");
        }

        drop(service);
        drop(database);
        remove_tree(&live).await;
        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");
        assert_eq!(count_in_restored(&target, "SELECT * FROM big").await, 450);
        assert_eq!(count_in_restored(&target, "SELECT * FROM small").await, 1);
    }
);

e2e_test!(
    a_rollover_after_incremental_snapshots_stands_alone,
    config,
    {
        let config = incremental(config);
        let root = fresh_root();
        let live = root.join("live");
        std::fs::create_dir_all(&live).unwrap();
        let database = incremental_source(&live).await;

        let service = BackupService::connect(config.clone(), live.to_str().unwrap())
            .await
            .expect("connect");
        service.snapshot_now().await.expect("first snapshot");
        run(&database, "INSERT INTO small (id, note) VALUES (2, 'two')").await;
        service.snapshot_now().await.expect("second snapshot");

        let (report, _) = service.rollover_now().await.expect("rollover");
        let (bytes, manifest) = read_manifest(&config).await;
        assert_eq!(manifest.snapshots.len(), 1);
        assert!(
            manifest.snapshots[0].objects.is_empty(),
            "a rollover must not depend on the generations it deletes"
        );
        // Nothing older is left, and the catalogue is readable by old builds again.
        let left = keys_under(&config, "snapshots/").await;
        assert_eq!(
            left,
            vec![format!(
                "{}snapshots/{}.rdba.zst",
                config.normalized_prefix(),
                report.id
            )],
            "objects of earlier generations survived the rollover"
        );
        assert!(
            rasterizeddb_core::core::backup::manifest::Manifest::decode_understanding(&bytes, 1)
                .is_ok()
        );

        drop(service);
        drop(database);
        remove_tree(&live).await;
        let target = root.join("restored");
        rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
            .await
            .expect("restore");
        assert_eq!(count_in_restored(&target, "SELECT * FROM big").await, 400);
        assert_eq!(count_in_restored(&target, "SELECT * FROM small").await, 2);
    }
);

e2e_test!(a_tampered_object_fails_the_restore, config, {
    let config = incremental(config);
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();
    let database = incremental_source(&live).await;
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    drop(service);
    drop(database);

    let (_, manifest) = read_manifest(&config).await;
    let object = manifest.snapshots[0].objects[0].clone();
    // Same length, different bytes: only the hash can tell.
    let forged = zstd::stream::encode_all(&vec![0x5Au8; object.len as usize][..], 3).unwrap();
    client_for(&config)
        .put_object(&object.key, &forged)
        .await
        .expect("overwrite");

    let target = root.join("restored");
    let err = rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect_err("a restore from a forged object must fail, not succeed with wrong bytes");
    assert!(err.to_string().contains("does not match the catalogue"), "{err}");
});

// ---- snapshots under write load ----------------------------------------------

/// Inserts into `busy` until told to stop; returns how many it wrote.
fn keep_writing(
    database: Arc<Database>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<usize> {
    tokio::spawn(async move {
        let mut n = 0usize;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            let values: Vec<String> = (0..20)
                .map(|i| format!("({}, '{}')", n * 20 + i, "w".repeat(200)))
                .collect();
            run(
                &database,
                &format!("INSERT INTO busy (id, note) VALUES {}", values.join(", ")),
            )
            .await;
            n += 1;
        }
        n
    })
}

e2e_test!(a_snapshot_and_a_rollover_succeed_while_writes_continue, config, {
    // A checkpoint keeps what was logged during its own sync pass, so under
    // write load the live log is never empty. Requiring it to be discarded
    // every snapshot and every rollover on a busy node ("N bytes still in the
    // live log").
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE busy (id INT, note STRING)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = keep_writing(database.clone(), stop.clone());
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    for round in 0..3 {
        service
            .snapshot_now()
            .await
            .unwrap_or_else(|e| panic!("snapshot {round} under load: {e}"));
    }
    service.rollover_now().await.expect("rollover under load");
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let batches = writer.await.unwrap();
    assert!(batches > 0, "the writer never ran: the test proves nothing");

    // What the rollover kept restores into a database that opens and reads.
    drop(service);
    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    drop(database);
    remove_tree(&live).await;
    let restored = count_in_restored(&target, "SELECT * FROM busy").await;
    assert!(restored > 0, "restored {restored} rows");
});

e2e_test!(a_snapshot_whose_window_was_not_archived_is_refused, config, {
    // The other half of the guarantee: a record inside the window that is not
    // in the archive must still fail the snapshot. Archiving is taken away
    // from the log, so the checkpoints during the snapshot drop records with
    // no copy.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE busy (id INT, note STRING)").await;
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");

    let wal = rasterizeddb_core::core::wal::wal_for(live.to_str().unwrap()).expect("a log");
    wal.set_archive_dir(None).unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = keep_writing(database.clone(), stop.clone());
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let outcome = service.snapshot_now().await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    writer.await.unwrap();
    let err = outcome.expect_err("a snapshot whose window is not in the archive was recorded");
    assert!(err.to_string().contains("could not be archived"), "{err}");
});

// ---- a full restore round trip with every state file ------------------------

/// Order-independent checksum of every column of every row a query returns,
/// with the row count.
async fn table_digest(database: &Arc<Database>, sql: &str) -> (usize, u64) {
    let response = run(database, sql).await;
    assert_eq!(response.first(), Some(&2u8), "{sql} returned no result set");
    let rows = vec_into_rows(&response[1..]).expect("rows decode");
    let mut sum = 0u64;
    for row in &rows {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for column in row.columns.iter() {
            for b in (column.schema_id as u64)
                .to_le_bytes()
                .iter()
                .chain(column.data.into_slice().iter())
            {
                h ^= *b as u64;
                h = h.wrapping_mul(0x1000_0000_01b3);
            }
        }
        sum = sum.wrapping_add(h);
    }
    (rows.len(), sum)
}

/// What a restore must reproduce exactly.
#[derive(Debug, PartialEq)]
struct Fingerprint {
    acct: (usize, u64),
    prices: (usize, u64),
    aborted_visible: usize,
}

async fn fingerprint(database: &Arc<Database>) -> Fingerprint {
    Fingerprint {
        acct: table_digest(database, "SELECT id, owner, bal FROM acct").await,
        prices: table_digest(database, "SELECT id, amount FROM prices").await,
        aborted_visible: count_rows(database, "SELECT id FROM acct WHERE id >= 900000").await,
    }
}

/// Every outcome below `upto`, as the status log answers it.
fn outcomes(database: &Arc<Database>, upto: u64) -> Vec<String> {
    (1..upto)
        .map(|tx| format!("{:?}", database.transactions.outcome(tx)))
        .collect()
}

/// A restored copy must answer every query, every uniqueness check and every
/// transaction-outcome lookup exactly as the source did — and keep working.
async fn assert_restores_faithfully(
    source: &Arc<Database>,
    expected: &Fingerprint,
    source_outcomes: &[String],
    target: &Path,
) {
    let restored = Arc::new(Database::new(target.to_str().unwrap()).await);
    assert_eq!(&fingerprint(&restored).await, expected, "query results differ");
    let restored_outcomes = outcomes(&restored, source_outcomes.len() as u64 + 1);
    let differing: Vec<usize> = (0..source_outcomes.len())
        .filter(|i| source_outcomes[*i] != "forgotten")
        .filter(|i| source_outcomes[*i] != restored_outcomes[*i])
        .take(5)
        .collect();
    assert!(
        differing.is_empty(),
        "transaction outcomes differ, e.g. id {} source {} restored {}",
        differing.first().map(|i| i + 1).unwrap_or(0),
        differing.first().map(|i| source_outcomes[*i].as_str()).unwrap_or(""),
        differing.first().map(|i| restored_outcomes[*i].as_str()).unwrap_or("")
    );
    let _ = source;

    // Uniqueness survived.
    let purpose = recognize_query_purpose("INSERT INTO acct (id, owner, bal) VALUES (500, 'dup', 0)")
        .unwrap();
    let dup = execute(purpose, restored.clone()).await;
    assert_eq!(dup.first(), Some(&3u8), "a duplicate key was accepted after restore");

    // It keeps working: writes, vacuum, settle and forget, a restart.
    for i in 0..50 {
        run(
            &restored,
            &format!("INSERT INTO acct (id, owner, bal) VALUES ({}, 'post', 1.5)", 500_000 + i),
        )
        .await;
    }
    run(&restored, "DELETE FROM acct WHERE id >= 500040").await;
    run(&restored, "VACUUM acct").await;
    restored.transactions.settle_now();
    restored.transactions.try_forget();
    restored.transactions.flush().unwrap();
    let after = fingerprint(&restored).await;
    assert_eq!(after.acct.0, expected.acct.0 + 40);
    drop(restored);
    let _ = rasterizeddb_core::core::wal::remove_for(target.to_str().unwrap());
    let reopened = Arc::new(Database::new(target.to_str().unwrap()).await);
    assert_eq!(fingerprint(&reopened).await, after, "a restart changed the restored copy");
    drop(reopened);
    let _ = rasterizeddb_core::core::wal::remove_for(target.to_str().unwrap());
}

e2e_test!(a_restore_reproduces_every_state_file, config, {
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE acct (id INT PRIMARY KEY, owner STRING, bal NUMERIC(12, 3))").await;
    run(&database, "CREATE TABLE prices (id INT, amount NUMERIC(18, 6))").await;

    // Enough transactions to settle the status log (its smallest window is
    // 4096 ids), with aborts among them so the settled set has holes.
    database.transactions.set_settle_window(4096);
    for i in 0..4_600u32 {
        if i % 100 == 7 {
            let tx = database.transactions.begin();
            run_in_txn(
                &database,
                &format!("INSERT INTO acct (id, owner, bal) VALUES ({}, 'rolled back', 9.999)", 900_000 + i),
                tx,
            )
            .await;
            database.transactions.abort(tx);
            continue;
        }
        run(
            &database,
            &format!(
                "INSERT INTO acct (id, owner, bal) VALUES ({i}, 'owner{}', {}.{:03})",
                i % 97,
                i,
                i % 1000
            ),
        )
        .await;
    }
    let values: Vec<String> = (0..300).map(|i| format!("({i}, {i}.{:06})", i * 7919 % 1_000_000)).collect();
    run(&database, &format!("INSERT INTO prices (id, amount) VALUES {}", values.join(", "))).await;
    run(&database, "DELETE FROM acct WHERE id < 200").await;
    run(&database, "VACUUM acct").await;
    database.transactions.flush().unwrap();
    let settled = database.transactions.settle_now();
    let forgotten = database.transactions.try_forget();
    database.transactions.flush().unwrap();
    eprintln!("settled below {settled}, forgotten below {forgotten}");
    assert!(settled > 0, "the status log never settled: the sidecar is not exercised");
    // A running log persists its sidecar only every few million ids; opening
    // one writes it. Restart, as a server that has run for a while has.
    drop(database);
    let _ = rasterizeddb_core::core::wal::remove_for(live.to_str().unwrap());
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    // Forgetting waits for every table to have been swept clear of the ids.
    run(&database, "VACUUM acct").await;
    run(&database, "VACUUM prices").await;
    for name in ["acct", "prices"] {
        let table = database.table_for_tests(name).unwrap();
        let swept = table.neutralize_aborted_now().await.expect("forget sweep");
        eprintln!("{name}: forget sweep {swept:?}, horizon {:?}", table.forget_horizon());
    }
    let forgotten = database.transactions.try_forget();
    database.transactions.flush().unwrap();
    eprintln!("after restart: forgotten below {forgotten}");
    assert!(
        live.join("db_transactions.status.settled").exists(),
        "no settled sidecar was written"
    );
    // Persistent indexes B14 retired the filter sidecar `_flt.db`: this build
    // writes none (step 2 plants an older build's).
    assert!(
        !std::fs::read_dir(&live)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with("_flt.db")),
        "a filter sidecar on disk"
    );

    let expected = fingerprint(&database).await;
    assert_eq!(expected.aborted_visible, 0);
    // Ids below the forgotten horizon answer "committed" in the source by
    // forgetting, and from the bitmap in a copy whose sidecar predates the
    // forget; no row carries any of them (the sweep made sure), so only the
    // ids a row can still ask about must agree. Marked as such here.
    let forgotten_horizon = database.transactions.status().forgotten_below();
    let mut source_outcomes = outcomes(&database, database.transactions.next_id());
    for (i, answer) in source_outcomes.iter_mut().enumerate() {
        if ((i + 1) as u64) < forgotten_horizon {
            *answer = "forgotten".to_string();
        }
    }
    // The `SELECT`s `fingerprint` just ran committed in memory only: a
    // statement that wrote nothing has no durable outcome, and a copy reads
    // its id as aborted, which is right — nothing carries it. Made durable
    // here so the comparison above can ask about every id. (It used to pass
    // without this only because the restored copy handed those same ids out
    // again to its own `SELECT`s, which committed them.)
    database.transactions.flush().unwrap();

    // 1. A full snapshot.
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("full snapshot");
    let target = root.join("restored_full");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    assert!(target.join("db_transactions.status.settled").exists(), "the sidecar was not restored");
    assert_restores_faithfully(&database, &expected, &source_outcomes, &target).await;

    // 2. The same copy as an older build's backup would leave it: no settled
    // sidecar, and filter sidecars (`_flt.db`, format 3) beside every table.
    // This build never reads them: it must open, delete them, rebuild its
    // filters, and answer the same.
    let older = root.join("restored_older");
    rasterizeddb_core::core::backup::restore_from(&config, &older, RecoveryTarget::Latest)
        .await
        .expect("restore");
    std::fs::remove_file(older.join("db_transactions.status.settled")).unwrap();
    for entry in std::fs::read_dir(&older).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(stem) = name.strip_suffix("_pointers.db") {
            let mut bytes = b"RDBFLT01".to_vec();
            bytes.extend_from_slice(&3u16.to_le_bytes());
            bytes.resize(64, 0);
            std::fs::write(older.join(format!("{stem}_flt.db")), bytes).unwrap();
        }
    }
    assert_restores_faithfully(&database, &expected, &source_outcomes, &older).await;
    drop(service);

    // 3. Incremental snapshots and a rollover, restored.
    let incremental_config = BackupConfig {
        incremental_min_bytes: 4096,
        incremental_chunk_bytes: 0,
        prefix: format!("{}-incremental", config.prefix),
        ..config.clone()
    };
    let service = BackupService::connect(incremental_config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("first incremental snapshot");
    service.snapshot_now().await.expect("second incremental snapshot");
    let target = root.join("restored_incremental");
    rasterizeddb_core::core::backup::restore_from(&incremental_config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore incremental");
    assert_restores_faithfully(&database, &expected, &source_outcomes, &target).await;

    service.rollover_now().await.expect("rollover");
    let target = root.join("restored_rollover");
    rasterizeddb_core::core::backup::restore_from(&incremental_config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore rollover");
    assert_restores_faithfully(&database, &expected, &source_outcomes, &target).await;
});

// ---- storage-pool locations ------------------------------------------------

/// A database with one table placed on a second storage location and one in
/// its own directory, each holding `rows` rows.
async fn pooled_source(live: &Path, disk2: &Path, rows: usize) -> Arc<Database> {
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(
        &database,
        &format!("STORAGE ADD LOCATION '{}'", disk2.display()),
    )
    .await;
    run(
        &database,
        &format!("STORAGE PLACE TABLE far AT '{}'", disk2.display()),
    )
    .await;
    run(&database, "CREATE TABLE far (id INT, note STRING)").await;
    run(&database, "CREATE TABLE near (id INT, note STRING)").await;
    for i in 0..rows {
        run(
            &database,
            &format!("INSERT INTO far (id, note) VALUES ({i}, 'far')"),
        )
        .await;
        run(
            &database,
            &format!("INSERT INTO near (id, note) VALUES ({i}, 'near')"),
        )
        .await;
    }
    assert!(
        disk2.join("far.db").exists(),
        "the table was not placed on the second location: the test proves nothing"
    );
    database
}

/// Removes a database's directory once the database is dropped. On Windows a
/// dropped database's background tasks can still be closing its files for a
/// moment, and the remove fails with "The directory is not empty" (os error
/// 145); it is retried for up to five seconds, yielding to those tasks.
async fn remove_tree(dir: &Path) {
    let mut last = None;
    for _ in 0..50 {
        match std::fs::remove_dir_all(dir) {
            Ok(()) => return,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("could not remove {}: {:?}", dir.display(), last);
}

/// Forgets the logs a closed source left registered, so a database reopened at
/// the same paths installs fresh ones rather than writing into handles on
/// files that were moved aside.
fn forget_logs(dirs: &[&Path]) {
    for dir in dirs {
        rasterizeddb_core::core::wal::remove_for(dir.to_str().unwrap());
    }
}

e2e_test!(a_table_on_another_storage_location_survives_a_restore, config, {
    // Snapshots walked only the database directory and the archive took only
    // the logs under it, so a table placed on a second disk was in neither —
    // and the backup reported success. The restore then came back without it,
    // which is the worst moment to find out.
    let root = fresh_root();
    let live = root.join("live");
    let disk2 = root.join("disk2");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&disk2).unwrap();
    let database = pooled_source(&live, &disk2, 30).await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    // After the snapshot: these exist only in the second location's log, so
    // the archive has to carry that log as well as the root's.
    for i in 30..45 {
        run(
            &database,
            &format!("INSERT INTO far (id, note) VALUES ({i}, 'after')"),
        )
        .await;
    }
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");

    // Nothing may place anything at either source directory. The moved disk
    // is named once more, by the alias partition maps resolve through (phase
    // 4b), and only as where its files came from: its target is in the copy.
    let pool = std::fs::read_to_string(target.join("db_storage.cfg")).unwrap_or_default();
    let placing: String = pool.lines().filter(|l| !l.starts_with("alias\t")).collect::<Vec<_>>().join("\n");
    for source in [&live, &disk2] {
        assert!(
            !placing.contains(source.to_str().unwrap()),
            "the restored storage pool still names {}:\n{pool}",
            source.display()
        );
    }
    for alias in pool.lines().filter(|l| l.starts_with("alias\t")) {
        let to = alias.split('\t').nth(2).unwrap_or_default();
        assert!(to.starts_with(target.to_str().unwrap()), "an alias points outside the copy: {alias}");
    }

    // The copy has to stand on its own with both sources gone.
    drop(service);
    drop(database);
    remove_tree(&live).await;
    remove_tree(&disk2).await;
    forget_logs(&[&live, &disk2]);

    assert_eq!(
        count_in_restored(&target, "SELECT * FROM near").await,
        30,
        "the table in the database directory"
    );
    assert_eq!(
        count_in_restored(&target, "SELECT * FROM far").await,
        45,
        "the table on the second location, including the writes after the snapshot"
    );
});

e2e_test!(an_in_place_restore_puts_a_location_back_on_its_own_disk, config, {
    // `--restore-from-s3` onto the directory the backup came from: the second
    // location's tables go back to the second location, not onto the root's
    // disk — and never into a location that still holds something.
    let root = fresh_root();
    let live = root.join("live");
    let disk2 = root.join("disk2");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&disk2).unwrap();
    let database = pooled_source(&live, &disk2, 12).await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    for i in 12..20 {
        run(
            &database,
            &format!("INSERT INTO far (id, note) VALUES ({i}, 'after')"),
        )
        .await;
    }
    service.archive_wal_barrier().await.expect("archive");

    // The host is lost; the second disk comes back with something on it.
    drop(service);
    drop(database);
    remove_tree(&live).await;
    remove_tree(&disk2).await;
    forget_logs(&[&live, &disk2]);
    std::fs::create_dir_all(&disk2).unwrap();
    std::fs::write(disk2.join("stray.db"), b"not from the backup").unwrap();

    let refused =
        rasterizeddb_core::core::backup::restore_from(&config, &live, RecoveryTarget::Latest)
            .await
            .expect_err("a restore must not merge into a location that holds files");
    assert!(refused.to_string().contains("not empty"), "{refused}");
    assert!(
        !live.exists() || std::fs::read_dir(&live).unwrap().next().is_none(),
        "a refused restore left a database behind"
    );
    assert_eq!(
        std::fs::read_dir(&disk2).unwrap().count(),
        1,
        "a refused restore wrote into the location"
    );

    std::fs::remove_file(disk2.join("stray.db")).unwrap();
    rasterizeddb_core::core::backup::restore_from(&config, &live, RecoveryTarget::Latest)
        .await
        .expect("restore in place");

    assert!(disk2.join("far.db").exists(), "the location's files did not go back to it");
    assert!(
        !std::fs::read_dir(&live)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("~loc-")
                || e.file_name().to_string_lossy().starts_with("pool-location-")),
        "an in-place restore left the location's files inside the database directory too"
    );
    assert_eq!(count_in_restored(&live, "SELECT * FROM near").await, 12);
    assert_eq!(
        count_in_restored(&live, "SELECT * FROM far").await,
        20,
        "the location's table, including the writes after the snapshot"
    );
});

e2e_test!(a_catalogue_without_locations_keeps_the_shape_older_builds_read, config, {
    // Nothing on another disk: the catalogue must be byte-for-byte the shape
    // an older build wrote and reads, and restore exactly as before.
    let root = fresh_root();
    let live = root.join("live");
    std::fs::create_dir_all(&live).unwrap();
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(&database, "CREATE TABLE plain (id INT)").await;
    run(&database, "INSERT INTO plain (id) VALUES (1)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");

    let (bytes, manifest) = read_manifest(&config).await;
    assert!(
        !String::from_utf8_lossy(&bytes).contains("\"locations\""),
        "a catalogue with no location names the field anyway"
    );
    assert!(manifest.version <= 2, "version {}", manifest.version);
    rasterizeddb_core::core::backup::manifest::Manifest::decode_understanding(&bytes, 2)
        .expect("a build that predates locations must still read it");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    assert_eq!(count_in_restored(&target, "SELECT * FROM plain").await, 1);
});

e2e_test!(a_location_that_becomes_primary_later_is_archived_from_then_on, config, {
    // The install hook sees a location's log once, when it is opened. Added as
    // a backup, the location is not a stream then; turned primary afterwards,
    // nothing re-attached it, its checkpoints discarded what the archive
    // needed, and every snapshot was refused for want of it.
    let root = fresh_root();
    let live = root.join("live");
    let disk2 = root.join("disk2");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&disk2).unwrap();
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");

    run(
        &database,
        &format!(
            "STORAGE ADD LOCATION '{}' WITH (ROLE = 'backup')",
            disk2.display()
        ),
    )
    .await;
    run(
        &database,
        &format!(
            "STORAGE ALTER LOCATION '{}' SET ROLE = 'primary'",
            disk2.display()
        ),
    )
    .await;
    run(
        &database,
        &format!("STORAGE PLACE TABLE far AT '{}'", disk2.display()),
    )
    .await;
    run(&database, "CREATE TABLE far (id INT, note STRING)").await;
    for i in 0..10 {
        run(
            &database,
            &format!("INSERT INTO far (id, note) VALUES ({i}, 'before')"),
        )
        .await;
    }
    assert!(disk2.join("far.db").exists(), "the test proves nothing");

    service.snapshot_now().await.expect("snapshot");
    for i in 10..15 {
        run(
            &database,
            &format!("INSERT INTO far (id, note) VALUES ({i}, 'after')"),
        )
        .await;
    }
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    drop(service);
    drop(database);
    remove_tree(&live).await;
    remove_tree(&disk2).await;
    forget_logs(&[&live, &disk2]);
    assert_eq!(
        count_in_restored(&target, "SELECT * FROM far").await,
        15,
        "the writes after the snapshot exist only in the location's archived log"
    );
});

e2e_test!(a_size_triggered_upload_never_archives_an_outcome_without_its_rows, config, {
    // A transaction on a location table logs its rows in the location's log
    // and its outcome in the database's. The database's log checkpoints on its
    // own, and the size-triggered uploader sent what that staged without
    // cutting the location's log: the restore held T2 and not T1, which
    // committed before it — a state the database was never in, reported as a
    // successful restore.
    let root = fresh_root();
    let live = root.join("live");
    let disk2 = root.join("disk2");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&disk2).unwrap();
    let database = pooled_source(&live, &disk2, 1).await;

    let mut config = config;
    config.wal_bundle_bytes = 1;
    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    let (_, manifest) = read_manifest(&config).await;
    let bundles_before = manifest.segments.len();

    run(&database, "INSERT INTO far (id, note) VALUES (100, 'T1')").await;
    run(&database, "INSERT INTO near (id, note) VALUES (100, 'T2')").await;
    // The database's log crossing its threshold by itself.
    let root_log = rasterizeddb_core::core::wal::wal_for(live.to_str().unwrap()).expect("a log");
    assert!(root_log.checkpoint().expect("checkpoint"), "the checkpoint declined");
    assert!(service.staged_bytes() > 0, "nothing staged: the test proves nothing");

    // Nothing is flushed by hand: the size trigger has to do it.
    service.spawn_background();
    let mut uploaded = false;
    for _ in 0..240 {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let (_, manifest) = read_manifest(&config).await;
        if service.staged_bytes() == 0 && manifest.segments.len() > bundles_before {
            uploaded = true;
            break;
        }
    }
    assert!(uploaded, "the size-triggered upload never ran");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    service.shutdown().await;
    drop(service);
    drop(root_log);
    drop(database);
    remove_tree(&live).await;
    remove_tree(&disk2).await;
    forget_logs(&[&live, &disk2]);

    let far = count_in_restored(&target, "SELECT * FROM far").await;
    let near = count_in_restored(&target, "SELECT * FROM near").await;
    assert_eq!(
        (far, near),
        (2, 2),
        "T1 (far) committed before T2 (near): a restore holding T2 must hold T1"
    );
});

e2e_test!(a_created_database_keeps_its_tables_on_other_locations, config, {
    // Each database made with `CREATE DATABASE` has a pool file of its own.
    // Read only the root's, and a snapshot leaves out the sub-database's
    // tables on other disks and still reports success; the restore then drops
    // them with a warning. `disk2` is the sub-database's alone, so only its
    // pool file names it; `disk3` it shares with the default database, so the
    // location is listed once for both.
    use rasterizeddb_core::core::database::catalog::DatabaseCatalog;

    let root = fresh_root();
    let live = root.join("live");
    let disk2 = root.join("disk2");
    let disk3 = root.join("disk3");
    for dir in [&live, &disk2, &disk3] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let live_str = live.to_str().unwrap().to_string();

    let catalogue = DatabaseCatalog::open(Some(&live_str), "master")
        .await
        .expect("catalogue");
    let master = catalogue.get("master").expect("the default database");
    let shop = catalogue.create("shop").await.expect("create shop");
    for (database, table, disk) in [
        (&shop, "carts", &disk2),
        (&shop, "orders", &disk3),
        (&master, "ledger", &disk3),
    ] {
        run(
            database,
            &format!("STORAGE ADD LOCATION '{}'", disk.display()),
        )
        .await;
        run(
            database,
            &format!("STORAGE PLACE TABLE {table} AT '{}'", disk.display()),
        )
        .await;
        run(database, &format!("CREATE TABLE {table} (id INT)")).await;
        for i in 0..6 {
            run(database, &format!("INSERT INTO {table} (id) VALUES ({i})")).await;
        }
    }
    assert!(
        disk2.join("carts.db").exists()
            && disk3.join("orders.db").exists()
            && disk3.join("ledger.db").exists(),
        "the tables were not placed on the other locations: the test proves nothing"
    );

    let service = BackupService::connect(config.clone(), &live_str)
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    let manifest = service.manifest_snapshot().await;
    assert_eq!(
        manifest.snapshots_newest_first()[0].locations.len(),
        2,
        "each location exactly once, the shared one included"
    );

    for i in 6..10 {
        run(&shop, &format!("INSERT INTO carts (id) VALUES ({i})")).await;
        run(&shop, &format!("INSERT INTO orders (id) VALUES ({i})")).await;
    }
    run(&master, "INSERT INTO ledger (id) VALUES (6)").await;
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    drop(service);
    drop(shop);
    drop(master);
    drop(catalogue);
    for dir in [&live, &disk2, &disk3] {
        remove_tree(dir).await;
    }
    forget_logs(&[&live, &live.join("shop"), &disk2, &disk3]);

    let restored_shop = target.join("shop");
    assert_eq!(
        count_in_restored(&restored_shop, "SELECT * FROM carts").await,
        10,
        "the created database's table on its own location, writes after the snapshot included"
    );
    assert_eq!(
        count_in_restored(&restored_shop, "SELECT * FROM orders").await,
        10,
        "the created database's table on the shared location"
    );
    assert_eq!(
        count_in_restored(&target, "SELECT * FROM ledger").await,
        7,
        "the default database's table on the shared location"
    );
});

/// A database with a table on a key/value store (`cold`) and one in its
/// directory (`hot`), `rows` rows each.
#[cfg(feature = "kv_storage")]
async fn cold_source(live: &Path, store: &Path, rows: usize) -> Arc<Database> {
    let database = Arc::new(Database::new(live.to_str().unwrap()).await);
    run(
        &database,
        &format!(
            "STORAGE ADD STORE coldstore DIRECTORY WITH (PATH = '{}', PREFIX = 'rdb')",
            store.display()
        ),
    )
    .await;
    run(&database, "STORAGE PLACE TABLE cold AT 'kv:coldstore'").await;
    run(&database, "CREATE TABLE cold (id INT, note STRING)").await;
    run(&database, "CREATE TABLE hot (id INT, note STRING)").await;
    for i in 0..rows {
        run(&database, &format!("INSERT INTO cold (id, note) VALUES ({i}, 'cold')")).await;
        run(&database, &format!("INSERT INTO hot (id, note) VALUES ({i}, 'hot')")).await;
    }
    assert!(
        !live.join("cold.db").exists(),
        "the table is in the directory, not on the store: the test proves nothing"
    );
    database
}

#[cfg(feature = "kv_storage")]
e2e_test!(a_table_on_a_key_value_store_is_in_the_snapshot, config, {
    // Snapshots copied directories, so a table on a store was in none of
    // them: each logged a warning, SHOW BACKUPS looked healthy, and a restore
    // came back without the table.
    let root = fresh_root();
    let live = root.join("live");
    let store = root.join("store");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&store).unwrap();
    let database = cold_source(&live, &store, 20).await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    let report = service.snapshot_now().await.expect("snapshot");
    assert_eq!(report.cold_tables, 1, "{report:?}");
    assert!(report.uncovered.is_empty(), "{report:?}");
    let (_, manifest) = read_manifest(&config).await;
    let entry = manifest.snapshots.last().expect("a snapshot");
    assert_eq!(entry.cold_tables.len(), 1);
    assert_eq!(entry.cold_tables[0].table, "cold");
    assert!(entry.cold_copied_at.is_some());
    assert!(entry.files.iter().any(|f| f == "cold.db"), "{:?}", entry.files);
    assert!(!live.join(rasterizeddb_core::core::backup::cold::COLD_DIR).exists(), "the copy was left behind");

    // After the snapshot: the directory table's rows are in the log, the
    // store table's in no log at all.
    for i in 20..30 {
        run(&database, &format!("INSERT INTO cold (id, note) VALUES ({i}, 'after')")).await;
        run(&database, &format!("INSERT INTO hot (id, note) VALUES ({i}, 'after')")).await;
    }
    service.archive_wal_barrier().await.expect("archive");

    let target = root.join("restored");
    rasterizeddb_core::core::backup::restore_from(&config, &target, RecoveryTarget::Latest)
        .await
        .expect("restore");
    let pool = std::fs::read_to_string(target.join("db_storage.cfg")).unwrap_or_default();
    assert!(!pool.contains("kv:coldstore"), "the restored table still names the store:\n{pool}");

    // The copy has to stand on its own: the source and the store both gone.
    drop(service);
    drop(database);
    remove_tree(&live).await;
    remove_tree(&store).await;
    forget_logs(&[&live]);

    assert_eq!(
        count_in_restored(&target, "SELECT * FROM hot").await,
        30,
        "the directory table, replayed to the end of the log"
    );
    assert_eq!(
        count_in_restored(&target, "SELECT * FROM cold").await,
        20,
        "the store table, as of the snapshot's copy"
    );
});

#[cfg(feature = "kv_storage")]
e2e_test!(an_in_place_restore_brings_a_store_table_back_as_files, config, {
    let root = fresh_root();
    let live = root.join("live");
    let store = root.join("store");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&store).unwrap();
    let database = cold_source(&live, &store, 8).await;
    // In memory: nothing for a backup to copy, so the snapshot says so.
    run(&database, "STORAGE PLACE TABLE scratch AT 'memory:'").await;
    run(&database, "CREATE TABLE scratch (id INT)").await;

    let service = BackupService::connect(config.clone(), live.to_str().unwrap())
        .await
        .expect("connect");
    let report = service.snapshot_now().await.expect("snapshot");
    assert_eq!(report.cold_tables, 1, "{report:?}");
    assert_eq!(report.uncovered, vec!["scratch".to_string()], "{report:?}");
    let (_, manifest) = read_manifest(&config).await;
    let entry = manifest.snapshots.last().expect("a snapshot");
    assert!(entry.uncovered[0].reason.contains("in-memory"), "{:?}", entry.uncovered);

    // The host is lost, and the store with it.
    drop(service);
    drop(database);
    remove_tree(&live).await;
    remove_tree(&store).await;
    forget_logs(&[&live]);

    rasterizeddb_core::core::backup::restore_from(&config, &live, RecoveryTarget::Latest)
        .await
        .expect("restore in place");
    let pool = std::fs::read_to_string(live.join("db_storage.cfg")).unwrap_or_default();
    assert!(!pool.contains("kv:coldstore"), "the restored table still names the store:\n{pool}");
    assert!(live.join("cold.db").exists(), "the store table's files are not in the directory");
    assert_eq!(count_in_restored(&live, "SELECT * FROM cold").await, 8);
    assert_eq!(count_in_restored(&live, "SELECT * FROM hot").await, 8);
});
