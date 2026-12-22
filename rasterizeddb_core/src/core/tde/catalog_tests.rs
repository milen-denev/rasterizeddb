//! Customer-controlled databases through the catalogue, the backup service
//! and a restore, on a filesystem that can encrypt (see `tests.rs`): skipped
//! without one, failing under `RDB_TDE_REQUIRE=1`.
//!
//! `RDB_TDE_TEST_IMAGE`, when set, names the block image the test filesystem
//! lives on, and the at-rest tests scan it for the plaintext they wrote: the
//! proof that what reaches the disk is ciphertext, not only that the kernel
//! says it encrypts.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rclite::Arc;

use super::tests::{ENOKEY, fscrypt_root, kek_file};
use crate::core::backup::BackupConfig;
use crate::core::backup::manifest::RecoveryTarget;
use crate::core::backup::s3::{Credentials, Endpoint};
use crate::core::database::Database;
use crate::core::database::catalog::{DatabaseCatalog, EncryptionChange};
use crate::core::row::row::vec_into_rows;
use crate::core::rql::executor::execute;
use crate::core::rql::lexer_s1::recognize_query_purpose;

const SECRET: &str = "CUSTOMERSECRETVALUE7731";
/// Written by the at-rest test alone, so a hit on the image is its own.
const AT_REST: &str = "ATRESTONLYSECRET90417";

fn init_globals() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(10_000);
}

async fn run(database: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(sql).unwrap_or_else(|| panic!("could not recognise {sql:?}"));
    let response = execute(purpose, database.clone()).await;
    assert_ne!(response.first(), Some(&3u8), "{sql} failed: {}", String::from_utf8_lossy(&response[1..]));
    response
}

async fn count(database: &Arc<Database>, sql: &str) -> usize {
    let response = run(database, sql).await;
    assert_eq!(response.first(), Some(&2u8), "{sql} returned no rows");
    vec_into_rows(&response[1..]).expect("rows").len()
}

fn kek(dir: &Path) -> (String, PathBuf) {
    let path = kek_file(dir);
    (format!("file:{}", path.display()), path)
}

/// Closes a catalogue as a process exit would, so its root can be opened
/// again: every log of it forgotten, every file let go.
async fn close(catalog: Arc<DatabaseCatalog>, root: &Path) {
    let names = catalog.names();
    drop(catalog);
    for name in names {
        let dir = if name == crate::core::database::DEFAULT_DATABASE_NAME { root.to_path_buf() } else { root.join(&name) };
        let _ = crate::core::wal::remove_for(&dir.to_string_lossy());
    }
    let _ = crate::core::wal::remove_for(&root.to_string_lossy());
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn open(root: &Path) -> Arc<DatabaseCatalog> {
    DatabaseCatalog::open(Some(root.to_str().unwrap()), crate::core::database::DEFAULT_DATABASE_NAME)
        .await
        .expect("the catalogue opens")
}

/// Whether the filesystem image (when the harness named one) holds `needle`
/// anywhere, after everything written is on it.
fn image_holds(needle: &[u8]) -> Option<bool> {
    let image = std::env::var_os("RDB_TDE_TEST_IMAGE")?;
    // SAFETY: `sync` takes no arguments and cannot fail.
    #[cfg(unix)]
    unsafe {
        libc::sync()
    };
    // Streamed, with an overlap of the needle's length between reads: the
    // image is gigabytes, mostly holes.
    use std::io::Read;
    let mut file = std::fs::File::open(image).expect("the image opens");
    let mut buf = vec![0u8; 8 << 20];
    let keep = needle.len() - 1;
    let mut filled = 0usize;
    loop {
        let n = file.read(&mut buf[filled..]).expect("the image reads");
        if n == 0 {
            return Some(false);
        }
        let end = filled + n;
        if buf[..end].windows(needle.len()).any(|w| w == needle) {
            return Some(true);
        }
        let tail = end.saturating_sub(keep);
        buf.copy_within(tail..end, 0);
        filled = end - tail;
    }
}

async fn fill(database: &Arc<Database>, table: &str, from: usize, to: usize) {
    for i in from..to {
        run(database, &format!("INSERT INTO {table} (id, note) VALUES ({i}, '{SECRET}-{i}')")).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tde_fscrypt_a_customer_database_round_trips_and_is_ciphertext_on_disk() {
    let Some(root) = fscrypt_root() else { return };
    init_globals();
    let keys = tempfile::tempdir().unwrap();
    let (uri, _) = kek(keys.path());
    let catalog = open(root.path()).await;
    let shop = catalog.create_with_options("shop", None, Some(&uri)).await.expect("create");
    run(&shop, "CREATE TABLE vault_rows (id INT, note STRING)").await;
    for i in 0..200 {
        run(&shop, &format!("INSERT INTO vault_rows (id, note) VALUES ({i}, '{AT_REST}-{i}')")).await;
    }
    // A managed database next to it, for the image check's control.
    let plain = catalog.create("plainshop").await.unwrap();
    run(&plain, "CREATE TABLE open_orders (id INT, note STRING)").await;
    run(&plain, "INSERT INTO open_orders (id, note) VALUES (1, 'MANAGEDPLAINVALUE5512')").await;
    assert_eq!(count(&shop, "SELECT * FROM vault_rows").await, 200);
    // The operator's bootstrap role is no way in, trust login or not.
    let refused = crate::auth::trust_login(&shop, "rasterized", Some("rasterized")).await;
    assert!(refused.is_err(), "the bootstrap role is refused in a customer-controlled database");
    assert!(crate::auth::trust_login(&plain_probe(&catalog).await, "rasterized", Some("rasterized")).await.unwrap());
    let listing = catalog.encryption_listing();
    assert_eq!(listing.iter().find(|e| e.database == "shop").unwrap().mode, "customer");
    assert_eq!(listing.iter().find(|e| e.database == "plainshop").unwrap().mode, "managed");
    drop((shop, plain));
    shop_checkpoint(&catalog).await;
    if let Some(holds) = image_holds(AT_REST.as_bytes()) {
        assert!(!holds, "a customer-controlled database's rows reached the disk in the clear");
        assert!(!image_holds(b"vault_rows").unwrap(), "its table names reached the disk in the clear");
        assert!(image_holds(b"MANAGEDPLAINVALUE5512").unwrap(), "the control: a managed database is plaintext");
    }
    close(catalog, root.path()).await;

    // A restart: its key is unwrapped again and it reads as it did.
    crate::core::tde::forget_backup_keys();
    let catalog = open(root.path()).await;
    let shop = catalog.get("shop").expect("served again");
    assert_eq!(count(&shop, "SELECT * FROM vault_rows").await, 200);
    drop(shop);
    catalog.drop_database("shop", "postgres").await.unwrap();
    assert!(!crate::core::tde::is_customer_controlled(root.path(), "shop"), "the drop removes its record");
    close(catalog, root.path()).await;
}

async fn plain_probe(catalog: &Arc<DatabaseCatalog>) -> Arc<Database> {
    catalog.get("plainshop").expect("the managed control")
}

/// Lands everything in the data files, so the image check sees what a
/// cold disk would.
async fn shop_checkpoint(_catalog: &Arc<DatabaseCatalog>) {
    let _ = crate::core::wal::checkpoint_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tde_fscrypt_a_revoked_key_closes_the_database_and_a_regrant_reopens_it() {
    let Some(root) = fscrypt_root() else { return };
    init_globals();
    let keys = tempfile::tempdir().unwrap();
    let (uri, path) = kek(keys.path());
    let saved = std::fs::read(&path).unwrap();
    crate::core::database::catalog::customer_keys::set_key_check_interval(Duration::from_millis(200));
    let catalog = open(root.path()).await;
    let shop = catalog.create_with_options("shop", None, Some(&uri)).await.unwrap();
    run(&shop, "CREATE TABLE t (id INT, note STRING)").await;
    fill(&shop, "t", 0, 10).await;
    drop(shop);

    // Revoked while it runs: closed within the check's interval.
    std::fs::remove_file(&path).unwrap();
    let mut closed = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if catalog.get("shop").is_none() {
            closed = true;
            break;
        }
    }
    assert!(closed, "a revoked key closes its database");
    let row = catalog.encryption_listing().into_iter().find(|e| e.database == "shop").unwrap();
    assert_eq!(row.mode, "closed");
    assert!(row.detail.contains("revoked"), "{}", row.detail);
    // Its name stays taken.
    assert!(catalog.create("shop").await.err().expect("refused").contains("closed"));
    close(catalog, root.path()).await;

    // Closed at a restart too; the rest of the server opens.
    let catalog = open(root.path()).await;
    assert!(catalog.get("shop").is_none());
    assert!(catalog.get("postgres").is_some());
    // Its key leaves the kernel once the last file of it closes.
    let mut gone = false;
    for _ in 0..50 {
        if super::lock(root.path(), "shop", "test") {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(gone, "the key's removal completes once nothing holds its files");
    let dir = root.path().join("shop");
    let names: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().collect();
    assert!(!names.is_empty());
    for entry in names {
        if entry.file_type().unwrap().is_file() {
            let err = std::fs::read(entry.path()).unwrap_err();
            assert_eq!(err.raw_os_error(), Some(ENOKEY), "the files are unreadable: {err}");
        }
    }

    // The customer grants it again: open without a restart, data intact.
    std::fs::write(&path, &saved).unwrap();
    catalog.alter_encryption("shop", "postgres", EncryptionChange::Reopen).await.expect("reopen");
    let shop = catalog.get("shop").unwrap();
    assert_eq!(count(&shop, "SELECT * FROM t").await, 10);
    drop(shop);
    crate::core::database::catalog::customer_keys::set_key_check_interval(Duration::from_secs(300));

    // A closed database can still be dropped.
    std::fs::remove_file(&path).unwrap();
    catalog.close_revoked("shop", "test");
    catalog.drop_database("shop", "postgres").await.expect("a closed database drops");
    assert!(!crate::core::tde::is_customer_controlled(root.path(), "shop"));
    close(catalog, root.path()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tde_fscrypt_a_mode_switch_copies_both_ways_and_keeps_every_row() {
    let Some(root) = fscrypt_root() else { return };
    init_globals();
    let keys = tempfile::tempdir().unwrap();
    let (uri, _) = kek(keys.path());
    let catalog = open(root.path()).await;
    let db = catalog.create("acme").await.unwrap();
    run(&db, "CREATE TABLE t (id INT, note STRING)").await;
    fill(&db, "t", 0, 150).await;
    // Refused while connected (this session's database).
    assert!(catalog.alter_encryption("acme", "acme", EncryptionChange::Key(uri.clone())).await.is_err());
    drop(db);

    let done = catalog.alter_encryption("acme", "postgres", EncryptionChange::Key(uri.clone())).await.expect("to customer");
    assert!(done.contains("customer-controlled"), "{done}");
    let dir = root.path().join("acme");
    assert!(matches!(super::fscrypt::policy(&dir).unwrap(), super::fscrypt::Policy::V2(_)));
    let db = catalog.get("acme").unwrap();
    assert_eq!(count(&db, "SELECT * FROM t").await, 150);
    fill(&db, "t", 150, 160).await;
    drop(db);

    // A fresh data key: another copy, another key identifier.
    let before = super::Record::read(root.path(), "acme").unwrap().unwrap().identifier;
    catalog.alter_encryption("acme", "postgres", EncryptionChange::Rotate).await.expect("rotate");
    let after = super::Record::read(root.path(), "acme").unwrap().unwrap().identifier;
    assert_ne!(before, after);
    assert_eq!(super::fscrypt::policy(&dir).unwrap(), super::fscrypt::Policy::V2(after));
    assert!(
        root.path().join(super::TDE_DIR).join(format!("acme.key.retired-{}", super::hex(&before))).exists(),
        "the old record is kept for the backups taken under it"
    );

    // And back to managed.
    catalog.alter_encryption("acme", "postgres", EncryptionChange::None).await.expect("to managed");
    assert_eq!(super::fscrypt::policy(&dir).unwrap(), super::fscrypt::Policy::None);
    assert!(!super::is_customer_controlled(root.path(), "acme"));
    let db = catalog.get("acme").unwrap();
    assert_eq!(count(&db, "SELECT * FROM t").await, 160);
    drop(db);
    assert!(!root.path().join(super::switch::staging_dir(root.path(), "acme")).exists());
    close(catalog, root.path()).await;

    // Reopened after a restart, as managed.
    let catalog = open(root.path()).await;
    assert_eq!(count(&catalog.get("acme").unwrap(), "SELECT * FROM t").await, 160);
    close(catalog, root.path()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tde_fscrypt_an_interrupted_mode_switch_settles_one_way_or_the_other() {
    use super::switch::{self, Target};
    let Some(root) = fscrypt_root() else { return };
    let keys = tempfile::tempdir().unwrap();
    let (uri, _) = kek(keys.path());
    let r = root.path();
    let make_db = |name: &str, body: &[u8]| {
        std::fs::create_dir(r.join(name)).unwrap();
        std::fs::write(r.join(name).join("rows.db"), body).unwrap();
    };

    // Crashed before the commit: the old directory comes back.
    make_db("a", b"old a");
    let sw = switch::begin(r, "a", Target::Customer, Some(&uri)).unwrap();
    std::fs::write(sw.staging.join("rows.db"), b"new a").unwrap();
    std::fs::rename(r.join("a"), &sw.retiring).unwrap();
    switch::recover(r).unwrap();
    assert_eq!(std::fs::read(r.join("a/rows.db")).unwrap(), b"old a");
    assert!(!sw.staging.exists() && !switch::in_progress(r, "a"));
    assert!(!super::is_customer_controlled(r, "a"), "the new record never committed");

    // Crashed after the commit: the copy moves into place.
    make_db("b", b"old b");
    let sw = switch::begin(r, "b", Target::Customer, Some(&uri)).unwrap();
    std::fs::write(sw.staging.join("rows.db"), b"new b").unwrap();
    std::fs::rename(r.join("b"), &sw.retiring).unwrap();
    switch::commit(r, &sw).unwrap();
    switch::recover(r).unwrap();
    assert_eq!(std::fs::read(r.join("b/rows.db")).unwrap(), b"new b");
    assert!(!sw.retiring.exists() && !switch::in_progress(r, "b"));
    assert!(super::is_customer_controlled(r, "b"));
    assert!(matches!(super::fscrypt::policy(&r.join("b")).unwrap(), super::fscrypt::Policy::V2(_)));

    // Crashed between the new record and the intent: swept.
    let stray = r.join(super::TDE_DIR).join("c.key.next");
    std::fs::write(&stray, "x").unwrap();
    switch::recover(r).unwrap();
    assert!(!stray.exists());
    super::forget(r, "b");
}

fn backup_config(prefix: &str) -> BackupConfig {
    BackupConfig {
        bucket: "rdbtest".to_string(),
        prefix: format!("tde/{:016x}/{prefix}", fastrand::u64(..)),
        region: "us-east-1".to_string(),
        endpoint: Endpoint::parse(&crate::core::backup::fake_s3::shared().endpoint()).unwrap(),
        credentials: Credentials { access_key: "fake".into(), secret_key: "fake".into(), session_token: None },
        path_style: true,
        snapshot_level: 3,
        segment_level: 3,
        compression_threads: 1,
        long_range: false,
        part_size: 5 * 1024 * 1024,
        upload_concurrency: 2,
        max_attempts: 3,
        snapshot_interval_secs: 0,
        wal_flush_secs: 0,
        wal_bundle_bytes: 0,
        rollover_interval_secs: 0,
        verify_interval_secs: 0,
        retain_snapshots: 0,
        staging_max_bytes: 0,
        incremental_min_bytes: 0,
        incremental_chunk_bytes: 0,
        options: Default::default(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tde_fscrypt_a_backup_is_sealed_and_restores_only_with_the_key() {
    let Some(base) = fscrypt_root() else { return };
    init_globals();
    let keys = tempfile::tempdir().unwrap();
    let (uri, kek_path) = kek(keys.path());
    let root = base.path().join("live");
    std::fs::create_dir(&root).unwrap();
    let catalog = open(&root).await;
    let shop = catalog.create_with_options("shop", None, Some(&uri)).await.unwrap();
    run(&shop, "CREATE TABLE secret_orders (id INT, note STRING)").await;
    fill(&shop, "secret_orders", 0, 40).await;

    let config = backup_config("sealed");
    let service = crate::core::backup::BackupService::connect(config.clone(), root.to_str().unwrap())
        .await
        .expect("connect");
    service.snapshot_now().await.expect("snapshot");
    // Written after the snapshot: only the shipped log has these.
    fill(&shop, "secret_orders", 40, 55).await;
    service.archive_wal_now().await.expect("archive");
    drop(shop);

    // Nothing the store holds says what the database holds.
    let store = crate::core::backup::fake_s3::shared();
    let prefix = format!("rdbtest/{}", config.normalized_prefix());
    let objects: Vec<(String, Vec<u8>)> = store
        .store
        .lock()
        .objects
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert!(objects.iter().any(|(k, _)| k.contains("/wal/shop/")), "the shop's log was shipped: {:?}", objects.iter().map(|o| &o.0).collect::<Vec<_>>());
    for (key, body) in objects.iter().map(|(k, v)| (k, &v[..])) {
        let plain = if key.ends_with(".zst") && !super::envelope::is_sealed(body) {
            zstd::stream::decode_all(&body[..]).unwrap_or_else(|_| body.to_vec())
        } else {
            body.to_vec()
        };
        let text = String::from_utf8_lossy(&plain);
        assert!(!text.contains(SECRET), "{key} holds a row in the clear");
        assert!(!text.contains("secret_orders"), "{key} names the customer's table");
        if key.contains("/wal/shop/") {
            assert!(super::envelope::is_sealed(body), "{key} is sealed");
        }
    }

    // Restored with the key: every row, the post-snapshot ones too, in an
    // encrypted directory.
    let target = base.path().join("restored");
    crate::core::backup::restore_from(&config, &target, RecoveryTarget::Latest).await.expect("restore with the key");
    assert!(matches!(super::fscrypt::policy(&target.join("shop")).unwrap(), super::fscrypt::Policy::V2(_)));
    let restored = open(&target).await;
    assert_eq!(count(&restored.get("shop").expect("restored"), "SELECT * FROM secret_orders").await, 55);
    close(restored, &target).await;

    // Without it: refused, nothing restored in the clear.
    std::fs::remove_file(&kek_path).unwrap();
    super::forget_backup_keys();
    let target = base.path().join("restored-without");
    let refused = crate::core::backup::restore_from(&config, &target, RecoveryTarget::Latest).await;
    let err = refused.expect_err("a restore without the key is refused");
    assert!(err.to_string().contains("key"), "{err}");
    if target.join("shop").exists() {
        for entry in std::fs::read_dir(target.join("shop")).unwrap().flatten() {
            assert!(std::fs::read(entry.path()).map(|b| !String::from_utf8_lossy(&b).contains(SECRET)).unwrap_or(true));
        }
    }
    drop(service);
    close(catalog, &root).await;
}

/// A power cut anywhere in a write of a customer-controlled database, through
/// the repo's recorder (`core::power_loss`): every image, of every cut, of
/// every seed (each keeping or dropping the unsynced 4 KiB pages and
/// directory operations differently), opens and holds the write whole or not
/// at all. The recorder reads the files through the encrypted directory, as
/// the kernel serves them; fscrypt encrypts whole 4 KiB blocks, the same
/// granularity the recorder tears at, so this is the crash model an
/// encrypted disk has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tde_fscrypt_a_power_cut_mid_write_leaves_the_write_whole_or_absent() {
    use crate::core::power_loss::failpoint;
    use crate::core::power_loss::image::{CrashPoint, Recorder};
    use parking_lot::Mutex;
    use std::sync::Arc as StdArc;

    let Some(base) = fscrypt_root() else { return };
    init_globals();
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    let keys = tempfile::tempdir().unwrap();
    let (uri, _) = kek(keys.path());
    let rec_dir = base.path().join("rec");
    std::fs::create_dir(&rec_dir).unwrap();
    let dir = super::create_database_dir(&rec_dir, "db", &uri).unwrap();
    assert!(matches!(super::fscrypt::policy(&dir).unwrap(), super::fscrypt::Policy::V2(_)));
    let dir_s = dir.to_string_lossy().into_owned();
    let exec = |db: Arc<Database>, sql: String| async move {
        let purpose = recognize_query_purpose(&sql).unwrap();
        let out = crate::core::rql::executor::execute_with_sync(purpose, db, true).await;
        assert_ne!(out.first(), Some(&3u8), "{sql}: {}", String::from_utf8_lossy(&out));
        out
    };
    {
        let db = Arc::new(Database::try_new_named(&dir_s, false, "db").await.unwrap());
        exec(db.clone(), "CREATE TABLE t (id INT, note STRING)".into()).await;
        for i in 0..10 {
            exec(db.clone(), format!("INSERT INTO t (id, note) VALUES ({i}, '{SECRET}')")).await;
        }
        db.sync_durable().unwrap();
        drop(db);
        crate::core::wal::remove_for(&dir_s);
    }
    let db = Arc::new(Database::try_new_named(&dir_s, false, "db").await.unwrap());
    let rec = Recorder::start(&rec_dir);
    let sink: StdArc<Mutex<Vec<Result<CrashPoint, String>>>> = StdArc::new(Mutex::new(Vec::new()));
    let mut guards = Vec::new();
    for (site, n) in [("sync:wal.log", 3u64), ("sync:file.data", 2), ("sync:dir", 1)] {
        for nth in 1..=n {
            let label = format!("{site} #{nth}");
            guards.push(failpoint::arm(site, &rec_dir, nth, rec.cut_action(label, sink.clone())));
        }
    }
    exec(db.clone(), "INSERT INTO t (id, note) VALUES (100, 'the cut write'), (101, 'the cut write')".into()).await;
    let fired: u64 = guards.iter().map(|g| g.fired()).sum();
    drop(guards);
    sink.lock().push(rec.cut_quiescent("after the INSERT returned"));
    drop(db);
    crate::core::wal::remove_for(&dir_s);
    drop(rec);
    assert!(fired > 0, "no cut fell inside the write");

    let points: Vec<CrashPoint> = sink.lock().drain(..).filter_map(|p| p.ok()).collect();
    assert!(points.len() >= 2, "too few cuts: {}", points.len());
    let img_dir = base.path().join("image");
    let img = img_dir.join("db");
    let img_s = img.to_string_lossy().into_owned();
    let (mut before, mut after) = (0, 0);
    for point in &points {
        for seed in 0..3 {
            point.write_image(seed, &img_dir);
            let opened = Database::try_new_named(&img_s, false, "db").await;
            let db = Arc::new(opened.unwrap_or_else(|e| panic!("{} seed {seed}: the image does not open: {e}", point.label)));
            let n = count(&db, "SELECT * FROM t").await;
            drop(db);
            crate::core::wal::remove_for(&img_s);
            match n {
                10 => before += 1,
                12 => after += 1,
                other => panic!("{} seed {seed}: {other} rows, the write was torn", point.label),
            }
            if point.label.starts_with("after the INSERT") {
                assert_eq!(n, 12, "a returned write is durable");
            }
        }
    }
    assert!(after > 0);
    eprintln!("power cut images: {before} without the write, {after} with it");
    super::forget(&rec_dir, "db");
}
