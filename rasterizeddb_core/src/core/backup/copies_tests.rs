//! Incremental snapshots with periodic full ones, snapshots cut short, sealed
//! backups and the second copy, against the in-process store.

use std::path::Path;
use std::time::Duration;

use rclite::Arc;

use super::activity_tests::{config, init_globals, ok, path_str};
use super::copy::CopyTarget;
use super::fake_s3::{self, FakeS3};
use super::manifest::{MANIFEST_KEY, Manifest, RecoveryTarget};
use super::{BackupConfig, BackupService, Origin};
use crate::core::database::Database;
use crate::core::row::row::vec_into_rows;
use crate::core::rql::executor::execute;
use crate::core::rql::lexer_s1::recognize_query_purpose;

const SECRET: &str = "PLAINLYREADABLE48151623";

/// A database, its backup service and the store it goes to.
struct Site {
    s3: FakeS3,
    base: tempfile::TempDir,
    live: String,
    db: Arc<Database>,
    service: std::sync::Arc<BackupService>,
}

impl Site {
    /// `big` is large enough to be stored by content, and not compressible, so
    /// uploads of it are told from uploads of its references by size.
    async fn new(change: impl FnOnce(&mut BackupConfig, &Path)) -> Self {
        init_globals();
        let s3 = fake_s3::start();
        let base = tempfile::tempdir().unwrap();
        let live = base.path().join("live");
        std::fs::create_dir_all(&live).unwrap();
        let live = path_str(&live);
        let db = Arc::new(Database::new(&live).await);
        ok(&db, "CREATE TABLE big (id INT, payload STRING)").await;
        ok(&db, "CREATE TABLE small (id INT, note STRING)").await;
        let mut random = fastrand::Rng::with_seed(7);
        let rows: Vec<String> = (0..400)
            .map(|id| {
                let payload: String = (0..200).map(|_| random.alphanumeric()).collect();
                format!("({id}, '{payload}')")
            })
            .collect();
        ok(&db, &format!("INSERT INTO big (id, payload) VALUES {}", rows.join(", "))).await;
        ok(&db, &format!("INSERT INTO small (id, note) VALUES (1, '{SECRET}')")).await;

        let mut backup = config(&s3, 0);
        backup.incremental_min_bytes = 4096;
        change(&mut backup, base.path());
        let service = BackupService::connect(backup, &live).await.expect("connect");
        Self { s3, base, live, db, service }
    }

    async fn note(&self, id: u32) {
        ok(&self.db, &format!("INSERT INTO small (id, note) VALUES ({id}, 'later')")).await;
    }

    fn objects(&self) -> Vec<String> {
        self.s3.keys("rdbtest", &self.service.config().normalized_prefix())
    }

    async fn restored(&self, config: &BackupConfig, target: RecoveryTarget) -> std::io::Result<(usize, usize)> {
        let dir = self.base.path().join(format!("restored-{:08x}", fastrand::u32(..)));
        super::restore_from(config, &dir, target).await?;
        let db = Arc::new(Database::new(&path_str(&dir)).await);
        let counts = (count(&db, "SELECT * FROM big").await, count(&db, "SELECT * FROM small").await);
        assert_eq!(count(&db, &format!("SELECT * FROM small WHERE note = '{SECRET}'")).await, 1);
        let digest = |db: Arc<Database>| async move { rows(&db, "SELECT * FROM big ORDER BY id").await };
        assert_eq!(digest(db.clone()).await, digest(self.db.clone()).await, "restored rows differ");
        drop(db);
        crate::core::wal::remove_for(&path_str(&dir));
        Ok(counts)
    }

    fn restart(&mut self, change: impl FnOnce(&mut BackupConfig)) -> BackupConfig {
        let mut config = self.service.config().clone();
        change(&mut config);
        config
    }

    async fn reconnect(&mut self, change: impl FnOnce(&mut BackupConfig)) -> Result<(), String> {
        let config = self.restart(change);
        self.service = BackupService::connect(config, &self.live).await.map_err(|e| e.to_string())?;
        Ok(())
    }

    fn end(self) {
        let live = self.live.clone();
        drop(self);
        crate::core::wal::remove_for(&live);
    }
}

async fn rows(db: &Arc<Database>, sql: &str) -> Vec<Vec<u8>> {
    let purpose = recognize_query_purpose(sql).unwrap();
    let response = execute(purpose, db.clone()).await;
    assert_eq!(response.first(), Some(&2), "{sql}: {}", String::from_utf8_lossy(&response[1..]));
    let rows = vec_into_rows(&response[1..]).expect("rows");
    rows.iter().map(|r| r.columns.iter().flat_map(|c| c.data.into_slice().to_vec()).collect()).collect()
}

async fn count(db: &Arc<Database>, sql: &str) -> usize {
    rows(db, sql).await.len()
}

fn copy_target(s3: &FakeS3, prefix: &str) -> CopyTarget {
    let source = config(s3, 0);
    CopyTarget {
        bucket: "second".to_string(),
        prefix: prefix.to_string(),
        region: "eu-west-1".to_string(),
        endpoint: source.endpoint,
        credentials: source.credentials,
        path_style: true,
        automatic: false,
    }
}

/// Which of the newest snapshot's objects an earlier one stored.
async fn reused(service: &BackupService) -> usize {
    let manifest = service.manifest_snapshot().await;
    let newest = manifest.snapshots_newest_first()[0].clone();
    newest.objects.iter().filter(|o| !o.key.contains(&newest.id)).count()
}

// ---- incremental and full --------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_snapshot_comes_every_n_and_on_demand_and_retention_keeps_what_is_shared() {
    let site = Site::new(|c, _| {
        c.options.full_every = 2;
        c.retain_snapshots = 2;
    })
    .await;
    let mut shape = Vec::new();
    for id in 2..8 {
        site.note(id).await;
        site.service.snapshot_now().await.expect("snapshot");
        shape.push(reused(&site.service).await > 0);
        // Retention ran with the snapshot: what the kept ones share with the
        // ones it removed has to be there still, every time.
        site.service.prune().await.unwrap();
        let ids: Vec<String> = site.service.manifest_snapshot().await.snapshots.iter().map(|s| s.id.clone()).collect();
        assert!(ids.len() <= 2, "{ids:?}");
        for snapshot in ids {
            let found = site.restored(site.service.config(), RecoveryTarget::Snapshot(snapshot)).await.unwrap();
            assert_eq!(found.0, 400);
        }
        assert_eq!(site.restored(site.service.config(), RecoveryTarget::Latest).await.unwrap(), (400, id as usize));
    }
    assert_eq!(shape, [false, true, true, false, true, true], "full, then two that reuse");
    site.service.snapshot_full().await.expect("full");
    assert_eq!(reused(&site.service).await, 0);
    site.service.snapshot_now().await.expect("after it");
    assert!(reused(&site.service).await > 0, "a full snapshot asked for starts the count again");

    // Nothing the catalogue does not name is left behind.
    let manifest = site.service.manifest_snapshot().await;
    let named: std::collections::HashSet<&str> = manifest.object_keys().collect();
    let strays: Vec<String> =
        site.objects().into_iter().filter(|k| !k.ends_with(MANIFEST_KEY) && !named.contains(k.as_str())).collect();
    assert!(strays.is_empty(), "{strays:?}");
    site.end();
}

/// Snapshots taken for a change leave the scheduled ones in place, and one a
/// restore reads stays until the restore is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_keeps_what_changes_and_restores_must_not_retire() {
    async fn ids(site: &Site) -> Vec<String> {
        site.service.manifest_snapshot().await.snapshots.iter().map(|s| s.id.clone()).collect()
    }
    let site = Site::new(|c, _| c.retain_snapshots = 2).await;
    let first = site.service.snapshot_now().await.expect("snapshot").id;
    site.note(2).await;
    let second = site.service.snapshot_now().await.expect("snapshot").id;
    let counted_at = site.service.last_counted_snapshot_at().await;
    for id in 3..7 {
        site.note(id).await;
        let change = site.service.snapshot_for_change().await.expect("snapshot for a change").id;
        let now = ids(&site).await;
        assert!([&first, &second, &change].into_iter().all(|id| now.contains(id)), "{now:?}");
        assert!(now.len() <= 5, "two, the newest two of any kind, and one more change: {now:?}");
    }
    assert_eq!(site.service.last_counted_snapshot_at().await, counted_at, "a change put the schedule off");
    let from_first = RecoveryTarget::Snapshot(first.clone());
    assert_eq!(site.restored(site.service.config(), from_first.clone()).await.unwrap().0, 400);

    // As a restore holds it while it downloads.
    let pinned = super::PinnedSnapshot::new(site.service.config(), &first);
    for _ in 0..2 {
        site.service.snapshot_now().await.expect("snapshot");
    }
    let now = ids(&site).await;
    assert!(now.contains(&first) && !now.contains(&second) && now.len() == 3, "{now:?}");
    assert_eq!(site.restored(site.service.config(), from_first).await.unwrap().0, 400);
    drop(pinned);
    site.service.prune().await.expect("prune");
    let now = ids(&site).await;
    assert!(!now.contains(&first) && now.len() == 2, "{now:?}");
    site.end();
}

/// A pin as a reader in another process writes it, under `at`.
fn pin_of(snapshot: &str, until: u64) -> Vec<u8> {
    format!("{{\"snapshot\":\"{snapshot}\",\"until\":{until}}}").into_bytes()
}

/// A restore or a standby's first copy in another process holds its snapshot
/// by an object in the backup's location, until that is gone or expires.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_waits_for_readers_of_other_processes() {
    async fn ids(site: &Site) -> Vec<String> {
        site.service.manifest_snapshot().await.snapshots.iter().map(|s| s.id.clone()).collect()
    }
    let site = Site::new(|c, _| c.retain_snapshots = 1).await;
    let config = site.service.config().clone();
    let key = config.key("readers/other.json");
    let object = format!("{}/{key}", config.bucket);
    let now = super::timeutil::now_unix();
    let first = site.service.snapshot_now().await.expect("snapshot").id;
    site.s3.store.lock().objects.insert(object.clone(), pin_of(&first, now + 600));
    site.note(2).await;
    let second = site.service.snapshot_now().await.expect("snapshot").id;
    site.service.prune().await.expect("prune");
    assert_eq!(ids(&site).await.len(), 2, "the pinned one stays");
    let from_first = RecoveryTarget::Snapshot(first.clone());
    assert_eq!(site.restored(&config, from_first.clone()).await.unwrap().0, 400);

    // Expired, it holds nothing, and goes. One written between the catalogue
    // without the snapshot and the deletion brings the snapshot back.
    site.s3.store.lock().objects.insert(object.clone(), pin_of(&first, now - 1));
    site.s3.store.lock().then_appears =
        Some((MANIFEST_KEY.to_string(), format!("{object}.late"), pin_of(&first, now + 600)));
    site.service.prune().await.expect("prune");
    assert!(site.s3.store.lock().then_appears.is_none(), "the catalogue was published");
    let kept = ids(&site).await;
    assert!(kept.contains(&first) && kept.contains(&second), "{kept:?}");
    assert!(!site.objects().contains(&key), "an expired pin is removed");
    assert_eq!(site.restored(&config, from_first.clone()).await.unwrap().0, 400);

    site.s3.store.lock().objects.remove(&format!("{object}.late"));
    site.service.prune().await.expect("prune");
    assert_eq!(ids(&site).await, [second.clone()]);
    assert!(site.restored(&config, from_first).await.is_err());

    // What this version's own readers write, and take away.
    let client = super::BackupClient::new(&config).expect("client");
    let pin = super::pins::ReadPin::new(&client, &config, &second).await;
    assert!(super::pins::pinned_in(client.raw(), &config).await.unwrap().contains(&second));
    pin.release().await;
    assert!(super::pins::pinned_in(client.raw(), &config).await.unwrap().is_empty());
    // Credentials that only read restore as before.
    site.s3.store.lock().refuse_writes = true;
    assert_eq!(site.restored(&config, RecoveryTarget::Latest).await.unwrap().0, 400);
    site.s3.store.lock().refuse_writes = false;
    assert!(!site.objects().iter().any(|k| k.contains("readers/")));
    site.end();
}

/// Retention may take a snapshot from the catalogue just as a reader pins it,
/// and puts it back when it sees the pin: the reader looks again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_waits_for_its_snapshot_to_be_put_back() {
    let site = Site::new(|c, _| c.retain_snapshots = 1).await;
    let config = site.service.config().clone();
    let (pin, catalogue) = (
        format!("{}/{}", config.bucket, config.key("readers/other.json")),
        format!("{}/{}", config.bucket, config.key(MANIFEST_KEY)),
    );
    let first = site.service.snapshot_now().await.expect("snapshot").id;
    let until = super::timeutil::now_unix() + 600;
    site.s3.store.lock().objects.insert(pin.clone(), pin_of(&first, until));
    site.note(2).await;
    site.service.snapshot_now().await.expect("snapshot");
    // Everything as it is with both, and the catalogue without the first.
    let both = site.s3.store.lock().objects.clone();
    site.s3.store.lock().objects.remove(&pin);
    site.service.prune().await.expect("prune");
    let without = site.s3.store.lock().objects[&catalogue].clone();
    {
        let mut store = site.s3.store.lock();
        store.objects = both.clone();
        store.objects.remove(&pin);
        store.then_appears = Some(("readers/".to_string(), catalogue.clone(), without.clone()));
    }
    let store = site.s3.store.clone();
    let retention = tokio::spawn(async move {
        while store.lock().objects[&catalogue] != without {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        store.lock().objects.insert(catalogue.clone(), both[&catalogue].clone());
    });
    assert_eq!(site.restored(&config, RecoveryTarget::Snapshot(first)).await.unwrap().0, 400);
    retention.await.unwrap();
    site.end();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_snapshot_comes_by_age() {
    let site = Site::new(|c, _| c.options.full_max_age_secs = 2).await;
    site.service.snapshot_now().await.unwrap();
    site.service.snapshot_now().await.unwrap();
    assert!(reused(&site.service).await > 0);
    tokio::time::sleep(Duration::from_millis(3100)).await;
    site.service.snapshot_now().await.unwrap();
    assert_eq!(reused(&site.service).await, 0, "the last full one was too old");
    site.end();
}

// (On one thread: whether a test's commits are stamped is the thread's.)
#[tokio::test]
async fn an_incremental_snapshot_restores_to_a_moment_after_it() {
    crate::core::wal::test_hooks::STAMP_COMMITS.with(|s| s.set(true));
    let site = Site::new(|_, _| {}).await;
    site.service.snapshot_now().await.unwrap();
    site.note(2).await;
    site.service.snapshot_now().await.unwrap();
    assert!(reused(&site.service).await > 0);
    site.note(3).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let moment = super::timeutil::now_unix();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    site.note(4).await;
    site.service.archive_wal_now().await.unwrap();
    let config = site.service.config();
    assert_eq!(site.restored(config, RecoveryTarget::Time(moment)).await.unwrap(), (400, 3));
    assert_eq!(site.restored(config, RecoveryTarget::Latest).await.unwrap(), (400, 4));
    site.end();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_cut_short_leaves_nothing_and_the_next_one_works() {
    let mut site = Site::new(|_, _| {}).await;
    let first = site.service.snapshot_now().await.unwrap();
    let before = site.objects();
    // More than the reuse of the first allows for.
    site.service.archive_wal_now().await.unwrap();
    let settled = site.objects();
    let mut cut = 0;
    for writes in 0..4 {
        site.s3.store.lock().writes_left = Some(writes);
        let result = site.service.snapshot_full().await;
        site.s3.store.lock().writes_left = None;
        let mine: Vec<String> = site
            .objects()
            .into_iter()
            .filter(|k| k.contains("/snapshots/") && !settled.contains(k))
            .collect();
        match result {
            Err(_) => {
                cut += 1;
                let manifest = site.service.manifest_snapshot().await;
                if manifest.snapshots.len() > 1 {
                    // Only the catalogue did not get through: the snapshot is
                    // whole, and the next one that does names it.
                    let named: std::collections::HashSet<&str> = manifest.object_keys().collect();
                    assert!(mine.iter().all(|k| named.contains(k.as_str())), "after {writes} writes: {mine:?}");
                    break;
                }
                assert!(mine.is_empty(), "after {writes} writes: {mine:?}");
                assert_eq!(manifest.snapshots[0].id, first.id);
            }
            Ok(_) => break,
        }
        assert_eq!(site.restored(site.service.config(), RecoveryTarget::Latest).await.unwrap(), (400, 1));
    }
    assert!(cut >= 2, "the cuts missed the snapshot");
    assert!(before.iter().all(|k| site.objects().contains(k)), "a cleanup removed the first snapshot's objects");

    // A stop leaves the objects; a later start removes those no catalogue
    // names, once they are a day old, and no others.
    let prefix = site.service.config().normalized_prefix();
    let old = format!("rdbtest/{prefix}snapshots/snap-20200101T000000Z-dead/o1.zst");
    let young = format!("rdbtest/{prefix}snapshots/snap-29990101T000000Z-live/o1.zst");
    for key in [&old, &young] {
        site.s3.store.lock().objects.insert(key.clone(), b"half".to_vec());
    }
    site.reconnect(|_| {}).await.unwrap();
    site.service.sweep_abandoned_snapshots().await;
    assert!(!site.s3.store.lock().objects.contains_key(&old));
    assert!(site.s3.store.lock().objects.contains_key(&young));
    site.service.snapshot_now().await.unwrap();
    assert_eq!(site.restored(site.service.config(), RecoveryTarget::Latest).await.unwrap(), (400, 1));
    site.end();
}

// ---- the second copy -------------------------------------------------------

fn second_keys(site: &Site) -> Vec<String> {
    site.s3.keys("second", "dr/")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_resumes_verifies_follows_retention_and_restores() {
    let mut site = Site::new(|c, _| c.retain_snapshots = 1).await;
    let target = copy_target(&site.s3, "dr");
    assert!(site.service.copy_now().await.unwrap_err().to_string().contains("no second copy"));
    let wanted = target.clone();
    site.reconnect(move |c| c.options.copy = Some(wanted)).await.unwrap();
    site.service.snapshot_now().await.unwrap();
    site.note(2).await;
    site.service.archive_wal_now().await.unwrap();

    // Cut short: some objects, no catalogue, and so nothing to restore.
    site.s3.store.lock().writes_left = Some(2);
    assert!(site.service.copy_now().await.is_err());
    site.s3.store.lock().writes_left = None;
    let partial = second_keys(&site);
    assert!(!partial.is_empty() && !partial.iter().any(|k| k.ends_with(MANIFEST_KEY)), "{partial:?}");
    let copied = target.config(site.service.config());
    assert!(site.restored(&copied, RecoveryTarget::Latest).await.is_err());
    // One of them damaged meanwhile, at its size.
    let damaged = format!("second/{}", partial[0]);
    {
        let mut store = site.s3.store.lock();
        let object = store.objects.get_mut(&damaged).unwrap();
        let at = object.len() / 2;
        object[at] ^= 0x10;
    }
    let report = site.service.copy_now().await.unwrap();
    assert_eq!(report.verified, partial.len() as u64 - 1, "{report:?}");
    assert_eq!(report.copied + report.verified, report.objects, "{report:?}");
    assert_eq!(site.restored(&copied, RecoveryTarget::Latest).await.unwrap(), (400, 2));

    // Nothing new: nothing copied.
    let again = site.service.copy_now().await.unwrap();
    assert_eq!((again.copied, again.verified, again.removed), (0, 0, 0));
    assert!(!site.service.copy_is_behind().await);

    // Retention reaches the copy with the next one, whatever is read from a
    // bucket of the same name and prefix at another store.
    let mut elsewhere = copied.clone();
    // Not another port here, which may be that of a parallel test's store.
    elsewhere.endpoint.host = "elsewhere.invalid".to_string();
    let _read_there = super::PinnedSnapshot::new(&elsewhere, "snap-of-another-store");
    site.note(3).await;
    site.service.rollover_now().await.unwrap();
    assert!(site.service.copy_is_behind().await);
    let report = site.service.copy_now().await.unwrap();
    assert!(report.removed > 0, "{report:?}");
    let source: Vec<String> =
        site.objects().iter().map(|k| k.strip_prefix(&site.service.config().normalized_prefix()).unwrap().to_string()).collect();
    let there: Vec<String> = second_keys(&site).iter().map(|k| k.strip_prefix("dr/").unwrap().to_string()).collect();
    assert_eq!(source, there);

    // The first bucket is gone: the copy alone restores and verifies.
    site.s3.store.lock().objects.retain(|k, _| k.starts_with("second/"));
    assert_eq!(site.restored(&copied, RecoveryTarget::Latest).await.unwrap(), (400, 3));
    let verified = site.service.verify_from(None, RecoveryTarget::Latest, Origin::Copy).await.expect("verify the copy");
    assert!(!verified.verdicts.is_empty());
    site.end();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_source_object_is_named_and_never_copied_over_a_good_one() {
    let site = Site::new(|_, _| {}).await;
    site.service.snapshot_now().await.unwrap();
    let manifest = site.service.manifest_snapshot().await;
    for (n, key) in manifest.object_keys().enumerate() {
        // A place of its own: a copy that failed may still have a write on
        // its way, and an object found whole there is not copied again.
        let target = copy_target(&site.s3, &format!("dr{n}"));
        let full = format!("rdbtest/{key}");
        let good = site.s3.store.lock().objects[&full].clone();
        let mut bad = good.clone();
        let at = bad.len() / 2;
        bad[at] ^= 1;
        site.s3.store.lock().objects.insert(full.clone(), bad);
        let error = site.service.copy_to(&target).await.expect_err(key).to_string();
        assert!(error.contains(key), "{error}");
        assert!(!site.s3.keys("second", "dr").iter().any(|k| k.ends_with(MANIFEST_KEY)));
        site.s3.store.lock().objects.insert(full, good);
    }
    // The network damages what is sent: the store refuses it.
    let target = copy_target(&site.s3, "dr");
    site.s3.store.lock().damage_writes = true;
    assert!(site.service.copy_to(&target).await.is_err());
    assert_eq!(second_keys(&site), Vec::<String>::new());
    site.s3.store.lock().damage_writes = false;
    site.end();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_refuses_its_own_backup_and_another_databases() {
    let mut site = Site::new(|_, _| {}).await;
    site.service.snapshot_now().await.unwrap();
    let source = site.service.config().clone();
    for prefix in [source.prefix.clone(), format!("{}/inner", source.prefix), "activity".to_string(), String::new()] {
        let mut target = copy_target(&site.s3, &prefix);
        target.bucket = source.bucket.clone();
        let error = site.reconnect(move |c| c.options.copy = Some(target)).await.unwrap_err();
        assert!(error.contains("overlaps"), "{error}");
    }
    let other = Site::new(|_, _| {}).await;
    other.service.snapshot_now().await.unwrap();
    // The other database's backup, put where this one would copy to.
    let moved: Vec<(String, Vec<u8>)> = {
        let store = other.s3.store.lock();
        let prefix = format!("rdbtest/{}", other.service.config().normalized_prefix());
        store.objects.iter().map(|(k, v)| (format!("second/dr/{}", k.strip_prefix(&prefix).unwrap()), v.clone())).collect()
    };
    let count = moved.len();
    site.s3.store.lock().objects.extend(moved);
    let error = site.service.copy_to(&copy_target(&site.s3, "dr")).await.unwrap_err().to_string();
    assert!(error.contains("already holds a backup of instance"), "{error}");
    assert_eq!(second_keys(&site).len(), count);
    other.end();
    site.end();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mark_is_restored_from_the_copy() {
    let mut site = Site::new(|_, _| {}).await;
    let target = copy_target(&site.s3, "dr");
    let copied = target.config(site.service.config());
    site.reconnect(move |c| c.options.copy = Some(target)).await.unwrap();
    site.service.snapshot_now().await.unwrap();
    site.note(2).await;
    site.service.take_mark("before", None).await.expect("mark");
    site.note(3).await;
    site.service.archive_wal_barrier().await.expect("archive");
    site.service.copy_now().await.unwrap();

    // The first bucket is not asked.
    let first: Vec<(String, Vec<u8>)> = {
        let mut store = site.s3.store.lock();
        let gone: Vec<String> = store.objects.keys().filter(|k| !k.starts_with("second/")).cloned().collect();
        gone.into_iter().map(|k| { let body = store.objects.remove(&k).unwrap(); (k, body) }).collect()
    };
    let mark = || RecoveryTarget::Mark("before".to_string());
    assert_eq!(site.restored(&copied, mark()).await.unwrap(), (400, 2));
    assert_eq!(site.restored(&copied, RecoveryTarget::Latest).await.unwrap(), (400, 3));
    site.s3.store.lock().objects.extend(first);

    // Dropping a mark removes no object here, and the copy still follows.
    assert!(!site.service.copy_is_behind().await);
    assert!(site.service.drop_mark("before").await.unwrap());
    assert!(site.service.copy_is_behind().await);
    site.service.copy_now().await.unwrap();
    let error = site.restored(&copied, mark()).await.unwrap_err().to_string();
    assert!(error.contains("no backup mark named"), "{error}");
    site.end();
}

/// The columns of `SHOW BACKUPS` that say what a backup is: (`backup_type`,
/// `stored_bytes`, `restored_bytes`, `sealed`, `in_second_copy`).
async fn listed(service: &std::sync::Arc<BackupService>) -> Vec<(String, u64, u64, bool, Option<bool>)> {
    let rows = crate::core::rql::backup_exec::show_rows(service).await;
    rows.iter()
        .map(|r| {
            let bytes = |i: usize| r.columns[i].data.into_slice().to_vec();
            let number = |i: usize| u64::from_le_bytes(bytes(i).try_into().unwrap());
            assert_eq!(r.columns.len(), 13);
            (String::from_utf8(bytes(8)).unwrap(), number(9), number(10), bytes(11)[0] != 0, bytes(12).first().map(|b| *b != 0))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn show_backups_says_what_each_backup_is_and_whether_the_copy_has_it() {
    let mut site = Site::new(|_, _| {}).await;
    site.service.snapshot_now().await.unwrap();
    assert!(listed(&site.service).await.iter().all(|r| !r.3 && r.4.is_none()), "no second copy is configured");
    let target = copy_target(&site.s3, "dr");
    site.reconnect(move |c| c.options.copy = Some(target)).await.unwrap();
    assert!(listed(&site.service).await.iter().all(|r| r.4 == Some(false)), "the copy is empty");
    site.service.copy_now().await.unwrap();
    assert!(listed(&site.service).await.iter().all(|r| r.4 == Some(true)));

    site.note(2).await;
    site.service.snapshot_now().await.unwrap();
    let now = listed(&site.service).await;
    let snapshots: Vec<_> = now.iter().filter(|r| r.0 != "log").collect();
    assert_eq!(snapshots.len(), 2, "{now:?}");
    // The newest is first: it stored less than it restores.
    assert_eq!((snapshots[0].0.as_str(), snapshots[0].4), ("incremental", Some(false)));
    assert_eq!((snapshots[1].0.as_str(), snapshots[1].4), ("full", Some(true)));
    assert!(snapshots[0].1 < snapshots[1].1 && snapshots[0].1 < snapshots[0].2, "{now:?}");
    assert!(now.iter().any(|r| r.0 == "log"));

    // After a restart the copy's own catalogue is asked.
    site.service.copy_now().await.unwrap();
    site.reconnect(|_| {}).await.unwrap();
    assert!(site.service.copy_status().is_none());
    assert!(listed(&site.service).await.iter().all(|r| r.4 == Some(true)));

    // One that takes the connection and says nothing holds the list up for a
    // moment only, and each row says so.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let mut target = copy_target(&site.s3, "dr");
    target.endpoint.port = port;
    target.endpoint.host = "127.0.0.1".to_string();
    site.reconnect(move |c| c.options.copy = Some(target)).await.unwrap();
    let asked = std::time::Instant::now();
    let rows = crate::core::rql::backup_exec::show_rows(&site.service).await;
    assert!(asked.elapsed() < Duration::from_secs(4), "{:?}", asked.elapsed());
    assert!(!rows.is_empty());
    for row in &rows {
        let detail = String::from_utf8_lossy(row.columns[7].data.into_slice()).to_string();
        assert!(detail.ends_with("; the second copy did not answer"), "{detail}");
        assert!(row.columns[12].data.into_slice().is_empty(), "in_second_copy is NULL");
    }
    drop(silent);
    site.end();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_copy_follows_each_change() {
    let mut site = Site::new(|_, _| {}).await;
    let mut target = copy_target(&site.s3, "dr");
    target.automatic = true;
    let copied = target.config(site.service.config());
    site.reconnect(move |c| c.options.copy = Some(target)).await.unwrap();
    site.service.spawn_copy();
    site.service.snapshot_now().await.unwrap();
    for id in 2..4u32 {
        site.note(id).await;
        site.service.archive_wal_now().await.unwrap();
        let current = async {
            while site.service.copy_is_behind().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), current).await.expect("the copy never caught up");
        assert_eq!(site.restored(&copied, RecoveryTarget::Latest).await.unwrap(), (400, id as usize));
    }
    assert!(site.service.copy_status().is_some());
    site.end();
}

// ---- encryption ------------------------------------------------------------

#[cfg(feature = "tde")]
mod sealed {
    use super::*;

    fn key(dir: &Path, name: &str) -> String {
        let path = dir.join(name);
        let bytes: Vec<u8> = (0..32).map(|_| fastrand::u8(..)).collect();
        std::fs::write(&path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        format!("file:{}", path.display())
    }

    fn holds(bytes: &[u8], needle: &[u8]) -> bool {
        bytes.windows(needle.len()).any(|w| w == needle)
    }

    /// Everything in the store: no secret, no table name, no key.
    fn assert_sealed(site: &Site, key_uri: &str) {
        let key_bytes = std::fs::read(key_uri.strip_prefix("file:").unwrap()).unwrap();
        let store = site.s3.store.lock();
        assert!(!store.objects.is_empty());
        for (name, body) in &store.objects {
            // As stored, and as anyone could make of it.
            let mut readings = vec![body.clone()];
            readings.extend(zstd::decode_all(body.as_slice()).ok());
            for bytes in &readings {
                assert!(!holds(bytes, SECRET.as_bytes()), "{name} holds a row in the clear");
                assert!(!holds(bytes, &key_bytes), "{name} holds the key-encryption key");
                assert!(!holds(bytes, b"small_"), "{name} holds a file name in the clear");
            }
            assert!(name.ends_with(MANIFEST_KEY) || super::super::crypt::key_id_of(name).is_some(), "{name} is not sealed");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_sealed_backup_restores_with_its_key_and_only_with_it() {
        let mut uri = String::new();
        let site = Site::new(|c, base| {
            uri = key(base, "kek");
            c.options.encryption_key = Some(uri.clone());
        })
        .await;
        site.service.snapshot_now().await.unwrap();
        site.note(2).await;
        site.service.snapshot_now().await.unwrap();
        assert!(reused(&site.service).await > 0, "sealed objects are reused like any other");
        site.note(3).await;
        site.service.archive_wal_now().await.unwrap();
        assert_sealed(&site, &uri);
        let config = site.service.config().clone();
        assert_eq!(site.restored(&config, RecoveryTarget::Latest).await.unwrap(), (400, 3));

        // No key, and a wrong one.
        let mut without = config.clone();
        without.options.encryption_key = None;
        let error = site.restored(&without, RecoveryTarget::Latest).await.unwrap_err().to_string();
        assert!(error.contains("--s3-encryption-key"), "{error}");
        let mut wrong = config.clone();
        wrong.options.encryption_key = Some(key(site.base.path(), "other"));
        let error = site.restored(&wrong, RecoveryTarget::Latest).await.unwrap_err().to_string();
        assert!(error.contains("key"), "{error}");
        // A server started with neither must not put a new catalogue over it.
        for bad in [without, wrong] {
            assert!(BackupService::connect(bad, &site.live).await.is_err_and(|e| e.to_string().contains("key")));
        }

        // An older build is told what it is, not handed something to misread.
        let manifest = site.s3.store.lock().objects[&format!("rdbtest/{}", config.key(MANIFEST_KEY))].clone();
        let error = Manifest::decode_understanding(&manifest, 7).unwrap_err().to_string();
        assert!(error.contains('8') && error.contains('7'), "{error}");

        // One bit anywhere in an object: refused, and the object named.
        let named: Vec<String> = site.service.manifest_snapshot().await.object_keys().map(str::to_string).collect();
        for name in named {
            let full = format!("rdbtest/{name}");
            let good = site.s3.store.lock().objects[&full].clone();
            for at in [0, 20, good.len() / 2, good.len() - 1] {
                let mut bad = good.clone();
                bad[at] ^= 1;
                site.s3.store.lock().objects.insert(full.clone(), bad);
                assert!(site.service.client.get_object(&name).await.is_err(), "{name}: byte {at} changed unnoticed");
            }
            // Cut off at a chunk's end, and swapped for another object.
            site.s3.store.lock().objects.insert(full.clone(), good[..good.len().min(good.len() - 1)].to_vec());
            assert!(site.service.client.get_object(&name).await.is_err());
            site.s3.store.lock().objects.insert(full, good);
        }
        let named: Vec<String> = site.service.manifest_snapshot().await.object_keys().map(str::to_string).collect();
        let other = site.s3.store.lock().objects[&format!("rdbtest/{}", named[1])].clone();
        site.s3.store.lock().objects.insert(format!("rdbtest/{}", named[0]), other);
        let error = site.service.client.get_object(&named[0]).await.unwrap_err().to_string();
        assert!(error.contains(&named[0]), "{error}");
        site.end();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn keys_rotate_without_touching_old_objects_and_the_provider_key_can_change() {
        let mut uri = String::new();
        let mut site = Site::new(|c, base| {
            uri = key(base, "kek-1");
            c.options.encryption_key = Some(uri.clone());
        })
        .await;
        site.service.snapshot_now().await.unwrap();
        let before: Vec<(String, Vec<u8>)> =
            site.s3.store.lock().objects.iter().filter(|(k, _)| !k.ends_with(MANIFEST_KEY)).map(|(k, v)| (k.clone(), v.clone())).collect();
        let first = site.service.encryption_header().unwrap().current;
        let second = site.service.rotate_encryption_key().await.unwrap();
        assert_ne!(first, second);
        site.note(2).await;
        site.service.snapshot_now().await.unwrap();
        for (name, body) in &before {
            assert_eq!(site.s3.store.lock().objects.get(name), Some(body), "{name} was rewritten");
        }
        assert!(site.objects().iter().any(|k| k.ends_with(&second)));
        assert_eq!(site.restored(site.service.config(), RecoveryTarget::Latest).await.unwrap(), (400, 2));

        // Another key-encryption key: refused without the old one, and once
        // rotated under the new one, still needing the old for old objects.
        let next = key(site.base.path(), "kek-2");
        let error = site.reconnect(|c| c.options.encryption_key = Some(next.clone())).await.unwrap_err();
        assert!(error.contains("key"), "{error}");
        site.reconnect(|c| {
            c.options.encryption_key = Some(next.clone());
            c.options.encryption_old_keys = vec![uri.clone()];
        })
        .await
        .unwrap();
        site.service.rotate_encryption_key().await.unwrap();
        site.note(3).await;
        site.service.rollover_now().await.unwrap();
        assert_eq!(site.restored(site.service.config(), RecoveryTarget::Latest).await.unwrap(), (400, 3));
        assert_sealed(&site, &uri);
        assert_sealed(&site, &next);
        site.end();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn encryption_turned_on_later_seals_from_then_on() {
        let mut site = Site::new(|_, _| {}).await;
        site.service.snapshot_now().await.unwrap();
        let uri = key(site.base.path(), "kek");
        site.reconnect(|c| c.options.encryption_key = Some(uri.clone())).await.unwrap();
        site.note(2).await;
        site.service.snapshot_now().await.unwrap();
        assert_eq!(reused(&site.service).await, 0, "a sealed snapshot refers to objects in the clear");
        for id in site.service.manifest_snapshot().await.snapshots.iter().map(|s| s.id.clone()).collect::<Vec<_>>() {
            assert_eq!(site.restored(site.service.config(), RecoveryTarget::Snapshot(id)).await.unwrap().0, 400);
        }
        site.service.rollover_now().await.unwrap();
        assert_sealed(&site, &uri);
        site.end();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_sealed_backup_is_copied_sealed_and_restores_from_the_copy() {
        let mut uri = String::new();
        let site = Site::new(|c, base| {
            uri = key(base, "kek");
            c.options.encryption_key = Some(uri.clone());
        })
        .await;
        site.service.snapshot_now().await.unwrap();
        site.note(2).await;
        site.service.archive_wal_now().await.unwrap();
        let target = copy_target(&site.s3, "dr");
        site.s3.store.lock().writes_left = Some(1);
        assert!(site.service.copy_to(&target).await.is_err());
        site.s3.store.lock().writes_left = None;
        let report = site.service.copy_to(&target).await.unwrap();
        assert!(report.verified <= 1 && report.copied > 0, "{report:?}");
        assert!(listed(&site.service).await.iter().all(|r| r.3), "every backup is sealed");
        assert_sealed(&site, &uri);
        let copied = target.config(site.service.config());
        site.s3.store.lock().objects.retain(|k, _| k.starts_with("second/"));
        assert_eq!(site.restored(&copied, RecoveryTarget::Latest).await.unwrap(), (400, 2));
        site.end();
    }
}
