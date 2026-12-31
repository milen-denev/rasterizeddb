//! A standby follower: a copy of another server's database kept from its
//! backup prefix alone (`standby.rs`).
//!
//! Two kinds of test. The log-level ones drive [`super::standby::apply_replay`]
//! with bundles cut by a real log, to pin what the carry does with a
//! transaction that spans bundles. The end-to-end ones run a primary
//! catalogue and its backup against the in-process store, and a follower
//! catalogue in another directory reading that prefix, through seeding,
//! rounds, a restart, a gap and a promotion.

use std::path::{Path, PathBuf};

use rclite::Arc;

use super::manifest::SegmentEntry;
use super::s3::{Credentials, Endpoint};
use super::standby::{
    BundleInfo, FollowState, Layout, ReplayFile, RoundError, StandbyConfig, StandbyService, apply_replay,
};
use super::{BackupConfig, BackupService};
use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::row::row::vec_into_rows;
use crate::core::rql::executor::execute;
use crate::core::rql::lexer_s1::recognize_query_purpose;
use crate::core::wal::{SEGMENT_SUFFIX, Wal, file_id_for_name};

// ---- the carry, at the log ---------------------------------------------------

/// Bundles cut by a live log, fed to a copy one round at a time.
struct LogHarness {
    _root: tempfile::TempDir,
    staging: PathBuf,
    wal: Wal,
    layout: Layout,
    state: FollowState,
    fed: usize,
    sequence: u64,
    config: StandbyConfig,
}

impl LogHarness {
    fn new(config: StandbyConfig) -> Self {
        let root = tempfile::tempdir().unwrap();
        let live = root.path().join("live");
        std::fs::create_dir_all(&live).unwrap();
        let staging = root.path().join("staging");
        let wal = Wal::open(live.join("rasterized.wal")).unwrap();
        wal.set_archive_dir(Some(staging.clone())).unwrap();
        let follower = root.path().join("follower");
        let layout = Layout::new(&follower, "shop");
        std::fs::create_dir_all(layout.copy()).unwrap();
        let state = FollowState {
            name: "shop".to_string(),
            known_files: vec!["rows.db".to_string()],
            // The copy starts as an empty directory: nothing to cut.
            replayed: true,
            ..Default::default()
        };
        Self {
            _root: root,
            staging,
            wal,
            layout,
            state,
            fed: 0,
            sequence: 0,
            config,
        }
    }

    /// The staged segments not fed yet, oldest first.
    fn unfed(&self) -> Vec<PathBuf> {
        let mut staged: Vec<PathBuf> = std::fs::read_dir(&self.staging)
            .map(|d| d.flatten().map(|e| e.path()).collect())
            .unwrap_or_default();
        staged.retain(|p| p.to_string_lossy().ends_with(SEGMENT_SUFFIX));
        staged.sort();
        staged.split_off(self.fed.min(staged.len()))
    }

    /// One round over every segment cut since the last, each its own bundle.
    fn round(&mut self) -> Result<super::standby::RoundReport, RoundError> {
        let unfed = self.unfed();
        self.fed += unfed.len();
        let mut file = ReplayFile::begin(&self.layout, &self.state)?;
        for path in &unfed {
            let bytes = std::fs::read(path).unwrap();
            let entry = SegmentEntry {
                sequence: self.sequence,
                database: "shop".to_string(),
                key: path.to_string_lossy().into_owned(),
                archived_at: 1_000 + self.sequence,
                first_lsn: 0,
                last_lsn: 0,
                compressed_bytes: 0,
                uncompressed_bytes: bytes.len() as u64,
                segment_count: 1,
                files: vec!["rows.db".to_string()],
                last_commit_micros: None,
            };
            self.sequence += 1;
            file.push(&entry, &bytes).unwrap();
        }
        let (carry, bundles): (u64, Vec<BundleInfo>) = file.finish().unwrap();
        let mut working = self.state.clone();
        let report = apply_replay(&mut working, &self.layout, carry, &bundles, self.sequence, &self.config)?;
        self.state = working;
        Ok(report)
    }

    fn rows(&self) -> Vec<u8> {
        std::fs::read(self.layout.copy().join("rows.db")).unwrap_or_default()
    }

    /// Every segment ever cut, replayed at once as a restore does.
    fn replayed_whole(&self) -> Vec<u8> {
        let mut staged: Vec<PathBuf> = std::fs::read_dir(&self.staging)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.to_string_lossy().ends_with(SEGMENT_SUFFIX))
            .collect();
        staged.sort();
        let whole = self._root.path().join("whole");
        std::fs::create_dir_all(&whole).unwrap();
        let log = self._root.path().join("whole.wal");
        let mut bytes = Vec::new();
        for path in staged {
            bytes.extend(std::fs::read(path).unwrap());
        }
        std::fs::write(&log, bytes).unwrap();
        super::restore::replay(&log, &whole, None, 0, &["rows.db".to_string()]).unwrap();
        std::fs::read(whole.join("rows.db")).unwrap_or_default()
    }
}

fn commit_write(wal: &Wal, offset: u64, bytes: &[u8]) {
    let txn = wal.begin();
    wal.log(txn, file_id_for_name("rows.db"), offset, bytes).unwrap();
    wal.commit_txn(txn).unwrap();
}

/// A transaction whose record is in one bundle and whose commit is in the
/// next: not applied by the first round, which has no commit for it, and
/// applied by the second, which has. A committed write that followed it in
/// the first bundle is applied at once. Mutation: the carry dropped (every
/// round replays only its own bundles) leaves the first write out for good.
#[test]
fn a_transaction_split_across_two_bundles_is_applied_once_its_commit_arrives() {
    let mut h = LogHarness::new(StandbyConfig::default());
    let id = file_id_for_name("rows.db");
    let split = h.wal.begin();
    h.wal.log(split, id, 0, b"WXYZ").unwrap();
    commit_write(&h.wal, 8, b"cccc");
    h.wal.checkpoint().unwrap();

    let first = h.round().expect("first round");
    assert_eq!(first.bundles, 1);
    assert!(first.carry_bytes > 0, "the open transaction's records were not held");
    assert_eq!(h.rows(), b"\0\0\0\0\0\0\0\0cccc", "an uncommitted write was applied, or a committed one was not");

    // A round with nothing new changes nothing.
    h.round().expect("an empty round");
    assert_eq!(h.rows(), b"\0\0\0\0\0\0\0\0cccc");

    h.wal.commit_txn(split).unwrap();
    h.wal.checkpoint().unwrap();
    let second = h.round().expect("second round");
    assert_eq!(second.bundles, 1);
    assert_eq!(second.carry_bytes, 0, "nothing is open any more");
    assert_eq!(h.rows(), b"WXYZ\0\0\0\0cccc");
    assert_eq!(h.rows(), h.replayed_whole());
}

/// Physical redo is only right in log order. An open transaction writes
/// bytes that a later, committed one overwrites; when the first commits, a
/// carry of its own records alone would replay them after the newer write
/// and leave the older bytes. The carry is the whole suffix instead, so the
/// newer write is replayed after it again. Mutation: carrying only the open
/// transaction's records ends with `AAAA`.
#[test]
fn an_older_write_is_never_replayed_over_a_newer_one() {
    let mut h = LogHarness::new(StandbyConfig::default());
    let id = file_id_for_name("rows.db");
    let older = h.wal.begin();
    h.wal.log(older, id, 0, b"AAAA").unwrap();
    commit_write(&h.wal, 0, b"BBBB");
    h.wal.checkpoint().unwrap();
    h.round().expect("first round");
    assert_eq!(h.rows(), b"BBBB");

    h.wal.commit_txn(older).unwrap();
    commit_write(&h.wal, 4, b"tail");
    h.wal.checkpoint().unwrap();
    h.round().expect("second round");
    assert_eq!(h.rows(), h.replayed_whole(), "the rounds disagree with one replay of the whole log");
    assert_eq!(h.rows(), b"BBBBtail");
}

/// A transaction that never commits cannot hold the carry for ever: after
/// `max_open_bundles` later bundles it is given up on. If its commit then
/// arrives after all, the records it needed are gone, and the standby stops
/// with `needs reseed` instead of applying half of it.
#[test]
fn a_transaction_given_up_on_that_commits_later_stops_the_copy() {
    let mut h = LogHarness::new(StandbyConfig {
        max_open_bundles: 2,
        ..StandbyConfig::default()
    });
    let id = file_id_for_name("rows.db");
    let lingering = h.wal.begin();
    h.wal.log(lingering, id, 0, b"LATE").unwrap();
    h.wal.checkpoint().unwrap();
    h.round().expect("first round");
    assert!(h.state.carry_len > 0);
    for i in 0..2u64 {
        commit_write(&h.wal, 8 + 4 * i, b"more");
        h.wal.checkpoint().unwrap();
        h.round().expect("a round while it stays open");
    }
    assert!(h.state.presumed_dead.contains(&lingering), "{:?}", h.state.presumed_dead);
    assert_eq!(h.state.carry_len, 0, "the carry still holds the transaction given up on");
    assert_eq!(&h.rows()[..4], b"\0\0\0\0");

    h.wal.commit_txn(lingering).unwrap();
    h.wal.checkpoint().unwrap();
    match h.round() {
        Err(RoundError::Stop(super::standby::Phase::NeedsReseed, message)) => {
            assert!(message.contains("RESEED"), "{message}")
        }
        other => panic!("a late commit of a transaction given up on was not refused: {other:?}"),
    }
    assert_eq!(&h.rows()[..4], b"\0\0\0\0", "half of the transaction was applied");
}

/// The progress file is checked before it is trusted: one damaged on disk
/// is reported as such, never read as a copy at some other point.
#[test]
fn a_damaged_progress_file_is_refused() {
    let mut h = LogHarness::new(StandbyConfig::default());
    commit_write(&h.wal, 0, b"abcd");
    h.wal.checkpoint().unwrap();
    h.round().unwrap();
    let loaded = FollowState::load(&h.layout).expect("the progress a round saved");
    assert_eq!(loaded.bundles_applied, 1);

    let path = h.layout.copy().with_file_name("shop.state");
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 3;
    bytes[last] ^= 0x01;
    std::fs::write(&path, bytes).unwrap();
    let err = FollowState::load(&h.layout).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "{err}");
}

#[test]
fn standby_statements_reach_the_backup_surface() {
    use crate::core::rql::lexer_backup::BackupStatement;
    use crate::core::rql::lexer_s1::QueryPurpose;
    for (sql, expected) in [
        ("SHOW STANDBY STATUS", BackupStatement::StandbyStatus),
        ("STANDBY PROMOTE shop", BackupStatement::StandbyPromote("shop".to_string())),
    ] {
        match recognize_query_purpose(sql) {
            Some(QueryPurpose::Backup(statement)) => assert_eq!(statement, expected, "{sql}"),
            other => panic!("{sql} was recognised as {other:?}"),
        }
    }
    // Refused unless the session administers the server: a superuser of the
    // operator's database, as BACKUP is.
    assert_eq!(crate::pgwire::privileged_statement("SHOW STANDBY STATUS"), Some("STANDBY"));
    assert_eq!(
        crate::core::policy_hooks::surface_of_verb("STANDBY"),
        Some(crate::core::policy_hooks::ProcessSurface::StoragePaths)
    );
}

// ---- end to end ------------------------------------------------------------

fn init_globals() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(1024);
}

/// A configuration on the in-process store under `prefix`.
fn config(prefix: &str) -> BackupConfig {
    BackupConfig {
        bucket: "rdbtest".to_string(),
        prefix: prefix.to_string(),
        region: "us-east-1".to_string(),
        endpoint: Endpoint::parse(&super::fake_s3::shared().endpoint()).unwrap(),
        credentials: Credentials {
            access_key: "fake".to_string(),
            secret_key: "fake".to_string(),
            session_token: None,
        },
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

fn path_str(p: &Path) -> String {
    p.to_str().unwrap().to_string()
}

async fn run(db: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(sql).unwrap_or_else(|| panic!("unrecognised: {sql}"));
    execute(purpose, db.clone()).await
}

async fn ok(db: &Arc<Database>, sql: &str) {
    let response = run(db, sql).await;
    assert_ne!(
        response.first(),
        Some(&3),
        "{sql} failed: {}",
        String::from_utf8_lossy(&response[1..])
    );
}

/// What the database answers, as the bytes it sends: equal answers from two
/// databases are the same rows in the same order with the same values.
async fn answer(db: &Arc<Database>) -> (usize, Vec<u8>, usize) {
    let response = run(db, "SELECT * FROM t").await;
    assert_eq!(response.first(), Some(&2), "{}", String::from_utf8_lossy(&response[1..]));
    let rows = vec_into_rows(&response[1..]).expect("rows decode").len();
    let stamps = run(db, "SELECT * FROM stamps").await;
    assert_eq!(stamps.first(), Some(&2), "{}", String::from_utf8_lossy(&stamps[1..]));
    let stamped = vec_into_rows(&stamps[1..]).expect("rows decode").len();
    let mut bytes = response;
    bytes.extend(stamps);
    (rows, bytes, stamped)
}

/// A primary: a catalogue with a created database `shop`, backed up to a
/// prefix of its own; and a follower catalogue in another directory.
struct Pair {
    base: tempfile::TempDir,
    primary: Arc<DatabaseCatalog>,
    shop: Arc<Database>,
    backup: std::sync::Arc<BackupService>,
    primary_prefix: String,
    follower_root: PathBuf,
    follower: Option<Arc<DatabaseCatalog>>,
    follower_config: BackupConfig,
    next_id: u64,
}

impl Pair {
    async fn new(test: &str) -> Self {
        init_globals();
        let base = tempfile::tempdir().unwrap();
        let live = base.path().join("live");
        let follower_root = base.path().join("follower");
        std::fs::create_dir_all(&live).unwrap();
        std::fs::create_dir_all(&follower_root).unwrap();
        let run_id = format!("{:016x}", fastrand::u64(..));
        let primary_prefix = format!("standby/{run_id}/{test}/primary");
        let primary = DatabaseCatalog::open(Some(&path_str(&live)), "master").await.expect("primary catalogue");
        let shop = primary.create("shop").await.expect("create shop");
        ok(&shop, "CREATE TABLE t (id INT, note STRING)").await;
        ok(&shop, "CREATE TABLE stamps (id INT, at TIMESTAMP)").await;
        let backup = BackupService::connect(config(&primary_prefix), &path_str(&live)).await.expect("connect");
        let follower = DatabaseCatalog::open(Some(&path_str(&follower_root)), "master")
            .await
            .expect("follower catalogue");
        let mut pair = Self {
            base,
            primary,
            shop,
            backup,
            primary_prefix,
            follower_root,
            follower: Some(follower),
            follower_config: config(&format!("standby/{run_id}/{test}/follower")),
            next_id: 0,
        };
        pair.write(10).await;
        pair.backup.snapshot_now().await.expect("snapshot");
        pair
    }

    /// `n` inserts, an update and a delete, and a row stamped with the
    /// primary's clock — what statement replication would get wrong.
    async fn write(&mut self, n: u64) {
        let from = self.next_id;
        for i in from..from + n {
            ok(&self.shop, &format!("INSERT INTO t (id, note) VALUES ({i}, 'row {i}')")).await;
        }
        self.next_id += n;
        ok(&self.shop, &format!("UPDATE t SET note = 'changed {from}' WHERE id = {from}")).await;
        if n > 2 {
            ok(&self.shop, &format!("DELETE FROM t WHERE id = {}", from + 1)).await;
        }
        ok(&self.shop, &format!("INSERT INTO stamps (id, at) VALUES ({from}, NOW())")).await;
    }

    async fn ship(&self) {
        self.backup.archive_wal_now().await.expect("archive");
    }

    async fn standby(&self) -> std::sync::Arc<StandbyService> {
        StandbyService::open(
            self.follower_config.clone(),
            &self.follower_root,
            self.follower.clone(),
            StandbyConfig {
                round_secs: 0,
                ..StandbyConfig::default()
            },
        )
        .await
        .expect("standby service")
    }

    fn follower(&self) -> &Arc<DatabaseCatalog> {
        self.follower.as_ref().expect("the follower catalogue is open")
    }

    /// Closes the follower's catalogue and opens it again from its directory.
    async fn reopen_follower(&mut self) {
        let names = self.follower().names();
        self.follower = None;
        for name in names {
            let dir = if name == "master" { self.follower_root.clone() } else { self.follower_root.join(&name) };
            crate::core::wal::remove_for(&path_str(&dir));
        }
        self.follower = Some(
            DatabaseCatalog::open(Some(&path_str(&self.follower_root)), "master")
                .await
                .expect("reopen the follower catalogue"),
        );
    }

    fn close(self) {
        let live = self.base.path().join("live");
        drop(self.shop);
        drop(self.primary);
        drop(self.follower);
        crate::core::wal::remove_for(&path_str(&live.join("shop")));
        crate::core::wal::remove_for(&path_str(&live));
        crate::core::wal::remove_for(&path_str(&self.follower_root.join("shop")));
        crate::core::wal::remove_for(&path_str(&self.follower_root));
    }
}

fn status_of(standby: &StandbyService, name: &str) -> super::standby::StandbyStatus {
    standby
        .status()
        .into_iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("{name} is not in SHOW STANDBY STATUS"))
}

/// Seed, several rounds — one after the primary took a later snapshot —,
/// then a promotion. The promoted database answers exactly what the primary
/// answered at its last shipped bundle, byte for byte, and not what it wrote
/// after; and a restart of the follower still serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followed_database_promotes_to_exactly_what_was_shipped() {
    let mut pair = Pair::new("promote").await;
    pair.write(5).await;
    pair.ship().await;

    let standby = pair.standby().await;
    let seeded = standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    assert_eq!(seeded.state, "following", "{seeded:?}");
    assert!(seeded.applied_lsn > 0 && seeded.applied_lsn == seeded.primary_lsn, "{seeded:?}");

    for round in 0..3 {
        pair.write(4).await;
        pair.ship().await;
        if round == 1 {
            // A later snapshot on the primary: the follower keeps going by
            // bundle sequence and is not thrown by it.
            pair.backup.snapshot_now().await.expect("a later snapshot");
            pair.write(3).await;
            pair.ship().await;
        }
        let report = standby.round_now("shop").await.expect("round");
        assert!(report.bundles > 0, "round {round} applied nothing");
        let status = status_of(&standby, "shop");
        assert_eq!(status.state, "following", "{status:?}");
        assert_eq!(status.applied_lsn, status.primary_lsn, "{status:?}");
    }
    let shipped = answer(&pair.shop).await;
    assert!(shipped.0 > 20 && shipped.2 >= 4, "{} rows, {} stamps", shipped.0, shipped.2);

    // Written and committed on the primary but never shipped: not in the copy.
    pair.write(3).await;
    let promoted_msg = standby.promote("shop").await.expect("promote");
    assert!(promoted_msg.contains("promoted"), "{promoted_msg}");
    assert_eq!(status_of(&standby, "shop").state, "promoted");

    let promoted = pair.follower().get("shop").expect("the promoted database is served");
    assert_eq!(answer(&promoted).await, shipped, "the promoted copy is not what the primary shipped");
    // It is a database of its own now: it takes writes.
    ok(&promoted, "INSERT INTO t (id, note) VALUES (9999, 'after the promotion')").await;
    let after = answer(&promoted).await;
    assert_eq!(after.0, shipped.0 + 1);
    assert!(!pair.follower_root.join(super::standby::STANDBY_DIR).join("shop").exists());

    drop(promoted);
    drop(standby);
    pair.reopen_follower().await;
    let reopened = pair.follower().get("shop").expect("the catalogue finds the promoted database after a restart");
    assert_eq!(answer(&reopened).await, after);
    let resumed = pair.standby().await;
    assert_eq!(status_of(&resumed, "shop").state, "promoted");
    drop(reopened);
    pair.close();
}

/// A shard promoted to once can hold that database's standby again: after
/// a failover there and back, the promoted entry is forgotten once the
/// database is dropped, and refused while it is still there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_name_can_be_followed_again_once_dropped() {
    let mut pair = Pair::new("refollow").await;
    pair.write(5).await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    standby.promote("shop").await.expect("promote");
    let again = standby.follow("shop", &pair.primary_prefix).await.expect_err("the promoted database is still here");
    assert!(again.contains("was promoted here") && again.contains("drop it"), "{again}");

    pair.follower().drop_database("shop", "master").await.expect("drop the promoted copy");
    pair.write(2).await;
    pair.ship().await;
    let refollowed = standby.follow("shop", &pair.primary_prefix).await.expect("followed again");
    assert_eq!(refollowed.state, "following", "{refollowed:?}");
    assert_eq!(refollowed.applied_lsn, refollowed.primary_lsn, "{refollowed:?}");
    // A copy again, so a second promotion gives what was shipped.
    let shipped = answer(&pair.shop).await;
    standby.promote("shop").await.expect("promoted again");
    let promoted = pair.follower().get("shop").expect("served");
    assert_eq!(answer(&promoted).await, shipped);
    drop(promoted);
    drop(standby);
    pair.close();
}

/// A follower stopped mid-follow (its service dropped, as a restart does)
/// picks up from its progress file: same seed, rounds go on from the last
/// bundle it applied, and the promoted copy equals the primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_follower_resumes_from_its_progress() {
    let mut pair = Pair::new("restart").await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    pair.write(4).await;
    pair.ship().await;
    standby.round_now("shop").await.expect("round");
    let layout = Layout::new(&pair.follower_root, "shop");
    let before = FollowState::load(&layout).expect("progress");
    drop(standby);

    // The primary goes on while the follower is down.
    pair.write(6).await;
    pair.ship().await;
    pair.write(2).await;
    pair.ship().await;

    let restarted = pair.standby().await;
    assert_eq!(status_of(&restarted, "shop").state, "following");
    let report = restarted.round_now("shop").await.expect("round after the restart");
    assert_eq!(report.bundles, 2, "{report:?}");
    let after = FollowState::load(&layout).expect("progress");
    assert_eq!(after.snapshot_id, before.snapshot_id, "the restart reseeded");
    assert_eq!(after.seeded_at, before.seeded_at, "the restart reseeded");
    assert_eq!(after.bundles_applied, before.bundles_applied + 2);

    let shipped = answer(&pair.shop).await;
    restarted.promote("shop").await.expect("promote");
    let promoted = pair.follower().get("shop").expect("promoted");
    assert_eq!(answer(&promoted).await, shipped);
    drop(promoted);
    drop(restarted);
    pair.close();
}

/// Bundles the primary pruned before the follower read them are a gap: the
/// follower stops with `needs reseed` rather than replaying around it, and a
/// reseed starts it again from the snapshot that replaced them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gap_in_the_archive_needs_a_reseed() {
    let mut pair = Pair::new("gap").await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");

    // Shipped and then deleted by a rollover, all while the follower slept.
    pair.write(5).await;
    pair.ship().await;
    pair.backup.rollover_now().await.expect("rollover");

    let err = standby.round_now("shop").await.expect_err("a round across a gap succeeded");
    assert!(err.contains("RESEED"), "{err}");
    let status = status_of(&standby, "shop");
    assert_eq!(status.state, "needs reseed", "{status:?}");
    assert!(standby.round_now("shop").await.is_err(), "rounds went on after a gap");
    assert!(standby.promote("shop").await.is_err(), "a copy with a gap was promoted");

    let reseeded = standby.reseed("shop").await.expect("reseed");
    assert_eq!(reseeded.state, "following", "{reseeded:?}");
    pair.write(2).await;
    pair.ship().await;
    standby.round_now("shop").await.expect("round after the reseed");
    let shipped = answer(&pair.shop).await;
    standby.promote("shop").await.expect("promote");
    let promoted = pair.follower().get("shop").expect("promoted");
    assert_eq!(answer(&promoted).await, shipped);
    drop(promoted);
    drop(standby);
    pair.close();
}

/// Until it is promoted the copy is nobody's database here: the catalogue
/// does not serve it, does not find it when it opens again, and the
/// follower's own backup leaves it out of its snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_is_neither_a_database_nor_backed_up_before_its_promotion() {
    let mut pair = Pair::new("hidden").await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    let copy = Layout::new(&pair.follower_root, "shop").copy();
    assert!(copy.join("db_data_schema.db").is_file(), "no copy at {}", copy.display());

    assert!(pair.follower().get("shop").is_none());
    assert_eq!(pair.follower().names(), vec!["master".to_string()]);
    assert!(!pair.follower_root.join("shop").exists(), "the copy is in a database's place");
    // The service holds the catalogue; a reopen needs it closed, as a restart
    // closes both.
    drop(standby);
    pair.reopen_follower().await;
    let standby = pair.standby().await;
    assert_eq!(pair.follower().names(), vec!["master".to_string()], "a reopen discovered the copy");

    let own = BackupService::connect(pair.follower_config.clone(), &path_str(&pair.follower_root))
        .await
        .expect("the follower's own backup");
    own.snapshot_now().await.expect("the follower's own snapshot");
    let manifest = own.manifest_snapshot().await;
    let snapshot = manifest.snapshots_newest_first()[0].clone();
    let leaked: Vec<&String> = snapshot
        .files
        .iter()
        .filter(|f| f.starts_with(super::standby::STANDBY_DIR) || f.starts_with("shop/"))
        .collect();
    assert!(leaked.is_empty(), "the follower's snapshot holds the copy: {leaked:?}");
    assert!(snapshot.windows.iter().all(|w| w.database.is_empty()), "{:?}", snapshot.windows);
    assert!(
        manifest.segments.iter().all(|s| s.database.is_empty()),
        "the follower archived a log that is not its own"
    );

    // Following goes on regardless.
    pair.write(2).await;
    pair.ship().await;
    standby.round_now("shop").await.expect("round");
    drop(own);
    drop(standby);
    pair.close();
}

// ---- changes the log does not carry by itself --------------------------------
//
// Each scenario makes one change on the primary, and checks it through a
// standby (followed across it, then promoted and compared byte for byte) and
// through point-in-time restores to before it, just after it (before any new
// snapshot) and after it. Renames, rewrites, compaction and a dropped and
// re-created database replay; a STORAGE MOVE cannot, and is refused until the
// snapshot the backup takes after it, which the standby then seeds from.

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    RenameIdle,
    RenameThenWrite,
    StorageMove,
    AlterRewrite,
    Compaction,
    DropRecreate,
}

impl Change {
    fn replayable(self) -> bool {
        self != Change::StorageMove
    }
}

async fn answers(db: &Arc<Database>, tables: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    for table in tables {
        let response = run(db, &format!("SELECT * FROM {table}")).await;
        assert_eq!(response.first(), Some(&2), "{table}: {}", String::from_utf8_lossy(&response[1..]));
        out.extend(response);
    }
    out
}

fn now() -> u64 {
    super::timeutil::now_unix()
}

/// Past the second: `AT TIME` resolves to whole seconds of archiving.
async fn tick() {
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
}

/// Restores the primary's prefix as of `at` and answers `tables` from the
/// restored `shop`.
async fn restored_answers(pair: &Pair, at: u64, tables: &[&str]) -> Result<Vec<u8>, String> {
    let target = pair.base.path().join(format!("restore-{at}-{:08x}", fastrand::u32(..)));
    super::restore_from(&config(&pair.primary_prefix), &target, super::manifest::RecoveryTarget::Time(at))
        .await
        .map_err(|e| e.to_string())?;
    let dir = target.join("shop");
    let db = Arc::new(Database::new(&path_str(&dir)).await);
    let out = answers(&db, tables).await;
    drop(db);
    crate::core::wal::remove_for(&path_str(&dir));
    crate::core::wal::remove_for(&path_str(&target));
    Ok(out)
}

/// Waits for the snapshot the primary's backup takes after a fence: one
/// that copied `shop`'s current generation.
async fn snapshot_of_current_generation(pair: &Pair) {
    let dir = pair.base.path().join("live").join("shop");
    let current = crate::core::database::generation::read(&dir).expect("shop has a generation");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let manifest = pair.backup.manifest_snapshot().await;
        if manifest.snapshots.iter().any(|s| s.generation_of("shop") == Some(current.as_str())) {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "the backup took no snapshot after the fence");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

fn file_len(dir: &Path, name: &str) -> u64 {
    std::fs::metadata(dir.join(name)).map(|m| m.len()).unwrap_or(0)
}

/// Rounds until the standby is following and has applied all the primary
/// shipped.
async fn caught_up(standby: &StandbyService) {
    for _ in 0..40 {
        let _ = standby.round_now("shop").await;
        let status = status_of(standby, "shop");
        if status.state == "following" && status.applied_lsn == status.primary_lsn {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("the standby never caught up: {:?}", status_of(standby, "shop"));
}

async fn x_table(db: &Arc<Database>, name: &str, from: u64, n: u64) {
    for i in from..from + n {
        ok(db, &format!("INSERT INTO {name} (id, note) VALUES ({i}, '{name} {i}')")).await;
    }
}

async fn through_a_change(change: Change) {
    let mut pair = Pair::new(&format!("{change:?}").to_lowercase()).await;
    let live_shop = pair.base.path().join("live").join("shop");
    ok(&pair.shop, "CREATE TABLE x (id INT, note STRING)").await;
    x_table(&pair.shop, "x", 0, 30).await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    pair.write(3).await;
    pair.ship().await;
    standby.round_now("shop").await.expect("round");

    let before_tables = ["t", "stamps", "x"];
    let t_before = now();
    let before = answers(&pair.shop, &before_tables).await;
    tick().await;

    // The backup's snapshot after a fence waits for this until `t_at` is past.
    // Held back by a delay alone, it was done before `t_at` when the disk was
    // busy, and a restore to `t_at` rightly started from it.
    let backup = pair.backup.clone();
    let no_snapshot = backup.snapshot_lock.lock().await;
    let x_before = file_len(&live_shop, "x.db");
    let after_tables: Vec<&str> = match change {
        Change::RenameIdle => {
            ok(&pair.shop, "ALTER TABLE x RENAME TO y").await;
            vec!["t", "stamps", "y"]
        }
        Change::RenameThenWrite => {
            ok(&pair.shop, "ALTER TABLE x RENAME TO y").await;
            x_table(&pair.shop, "y", 100, 5).await;
            ok(&pair.shop, "UPDATE y SET note = 'moved' WHERE id = 3").await;
            vec!["t", "stamps", "y"]
        }
        Change::StorageMove => {
            let disk2 = pair.base.path().join("disk2");
            std::fs::create_dir_all(&disk2).unwrap();
            ok(&pair.shop, &format!("STORAGE ADD LOCATION '{}'", path_str(&disk2))).await;
            ok(&pair.shop, &format!("STORAGE MOVE TABLE x TO '{}'", path_str(&disk2))).await;
            x_table(&pair.shop, "x", 200, 3).await;
            ok(&pair.shop, &format!("STORAGE MOVE TABLE x TO '{}'", path_str(&live_shop))).await;
            vec!["t", "stamps", "x"]
        }
        Change::AlterRewrite => {
            ok(&pair.shop, "ALTER TABLE x ADD COLUMN extra INT").await;
            vec!["t", "stamps", "x"]
        }
        Change::Compaction => {
            ok(&pair.shop, "DELETE FROM x WHERE id < 25").await;
            ok(&pair.shop, "VACUUM FULL x").await;
            vec!["t", "stamps", "x"]
        }
        Change::DropRecreate => {
            pair.primary.drop_database("shop", "master").await.expect("drop shop");
            pair.shop = pair.primary.create("shop").await.expect("create shop again");
            ok(&pair.shop, "CREATE TABLE t (id INT, note STRING)").await;
            ok(&pair.shop, "CREATE TABLE stamps (id INT, at TIMESTAMP)").await;
            ok(&pair.shop, "CREATE TABLE x (id INT, note STRING)").await;
            x_table(&pair.shop, "x", 500, 4).await;
            vec!["t", "stamps", "x"]
        }
    };
    if change == Change::Compaction {
        assert!(file_len(&live_shop, "x.db") < x_before, "VACUUM FULL did not shorten x.db");
    }
    pair.ship().await;
    let t_at = now();
    let at = answers(&pair.shop, &after_tables).await;
    tick().await;

    if !change.replayable() {
        // Past the fence and before a snapshot: the standby says it waits.
        let _ = standby.round_now("shop").await;
        let status = status_of(&standby, "shop");
        assert!(matches!(status.state.as_str(), "reseeding" | "following"), "{status:?}");
    }
    drop(no_snapshot);
    if !change.replayable() {
        snapshot_of_current_generation(&pair).await;
        tick().await;
    }

    pair.write(2).await;
    let last = after_tables[2];
    x_table(&pair.shop, last, 900, 2).await;
    pair.ship().await;
    let t_after = now();
    let after = answers(&pair.shop, &after_tables).await;
    tick().await;

    caught_up(&standby).await;
    if change == Change::Compaction {
        let copy = Layout::new(&pair.follower_root, "shop").copy();
        for file in ["x.db", "x_pointers.db"] {
            assert_eq!(file_len(&copy, file), file_len(&live_shop, file), "{file} differs in length after compaction");
        }
    }

    // Point in time: before, just after (no snapshot since), after.
    assert_eq!(restored_answers(&pair, t_before, &before_tables).await.expect("restore before"), before);
    match restored_answers(&pair, t_at, &after_tables).await {
        Ok(answer) => {
            assert!(change.replayable(), "a restore across a {change:?} before any snapshot after it succeeded");
            assert_eq!(answer, at, "a restore just after the {change:?} is not what the primary held");
        }
        Err(e) => {
            assert!(!change.replayable(), "restore just after the {change:?}: {e}");
            assert!(e.contains("does not describe") && e.contains("AT TIME"), "{e}");
        }
    }
    assert_eq!(restored_answers(&pair, t_after, &after_tables).await.expect("restore after"), after);

    // And the standby, promoted, is the primary.
    standby.promote("shop").await.expect("promote");
    let promoted = pair.follower().get("shop").expect("promoted");
    assert_eq!(answers(&promoted, &after_tables).await, after, "the promoted standby is not the primary");
    drop(promoted);
    drop(standby);
    pair.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_with_no_writes_after_it_is_followed_and_restored() {
    through_a_change(Change::RenameIdle).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_then_writes_is_followed_and_restored() {
    through_a_change(Change::RenameThenWrite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_storage_move_fences_and_the_standby_reseeds_past_it() {
    through_a_change(Change::StorageMove).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alter_rewrite_is_followed_and_restored() {
    through_a_change(Change::AlterRewrite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_is_followed_and_restored_to_the_same_lengths() {
    through_a_change(Change::Compaction).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_and_recreated_database_is_followed_and_restored() {
    through_a_change(Change::DropRecreate).await;
}

/// A follower stopped in the middle of the reseed a fence started (its seed
/// cut off after unpacking, then its service dropped, as a kill does) seeds
/// again at the next start and ends equal to the primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_killed_mid_reseed_resumes_and_ends_equal() {
    super::FENCE_SNAPSHOT_DELAY_MS.store(3000, std::sync::atomic::Ordering::Relaxed);
    let mut pair = Pair::new("killed-reseed").await;
    let live_shop = pair.base.path().join("live").join("shop");
    ok(&pair.shop, "CREATE TABLE x (id INT, note STRING)").await;
    x_table(&pair.shop, "x", 0, 10).await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");

    let disk2 = pair.base.path().join("disk2");
    std::fs::create_dir_all(&disk2).unwrap();
    ok(&pair.shop, &format!("STORAGE ADD LOCATION '{}'", path_str(&disk2))).await;
    ok(&pair.shop, &format!("STORAGE MOVE TABLE x TO '{}'", path_str(&disk2))).await;
    ok(&pair.shop, &format!("STORAGE MOVE TABLE x TO '{}'", path_str(&live_shop))).await;
    pair.ship().await;
    snapshot_of_current_generation(&pair).await;
    pair.write(2).await;
    pair.ship().await;

    super::standby::FAIL_NEXT_SEED.lock().push(pair.primary_prefix.clone());
    let err = standby.round_now("shop").await.expect_err("the cut-off reseed succeeded");
    assert!(err.contains("injected"), "{err}");
    assert_eq!(status_of(&standby, "shop").state, "reseeding");
    drop(standby);

    let restarted = pair.standby().await;
    assert_eq!(status_of(&restarted, "shop").state, "reseeding", "the restart forgot the reseed");
    caught_up(&restarted).await;
    let shipped = answers(&pair.shop, &["t", "stamps", "x"]).await;
    restarted.promote("shop").await.expect("promote");
    let promoted = pair.follower().get("shop").expect("promoted");
    assert_eq!(answers(&promoted, &["t", "stamps", "x"]).await, shipped);
    drop(promoted);
    drop(restarted);
    pair.close();
}

// ---- a database that arrives while a snapshot copies -------------------------

/// Parks the next snapshot `service` takes of `location` once it has listed
/// its files, and returns it running.
async fn parked_snapshot(
    service: &std::sync::Arc<BackupService>,
    location: &str,
) -> (
    tokio::task::JoinHandle<std::io::Result<super::SnapshotReport>>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, release) = super::upload_hooks::park_next(location);
    let snapshot = tokio::spawn({
        let service = service.clone();
        async move { service.snapshot_now().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(60), reached)
        .await
        .expect("the snapshot never reached its copy")
        .expect("the snapshot dropped its park");
    (snapshot, release)
}

/// A third server, standing by for what the follower serves after its
/// promotion: the history of the cloud smoke's second standby (promoted on
/// one shard, then followed from it on another).
struct Third {
    root: PathBuf,
    catalog: Option<Arc<DatabaseCatalog>>,
    standby: std::sync::Arc<StandbyService>,
}

impl Third {
    async fn new(pair: &Pair, test: &str) -> Self {
        let root = pair.base.path().join("third");
        std::fs::create_dir_all(&root).unwrap();
        let catalog = DatabaseCatalog::open(Some(&path_str(&root)), "master").await.expect("third catalogue");
        let standby = StandbyService::open(
            config(&format!("{}/third/{test}", pair.follower_config.prefix)),
            &root,
            Some(catalog.clone()),
            StandbyConfig {
                round_secs: 0,
                ..StandbyConfig::default()
            },
        )
        .await
        .expect("third standby service");
        Self {
            root,
            catalog: Some(catalog),
            standby,
        }
    }

    fn close(mut self) {
        drop(self.standby);
        self.catalog = None;
        crate::core::wal::remove_for(&path_str(&self.root.join("shop")));
        crate::core::wal::remove_for(&path_str(&self.root));
    }
}

/// A promotion moves a finished copy into the follower's root by a rename,
/// with no log behind the files it brings. When the follower's own backup
/// was copying at that moment, the database was missing from the snapshot's
/// first listing and present at its second: the snapshot named every file of
/// it with no bytes, gave it a window opening at 0, and recorded the
/// generation the promotion had just started. A standby seeded from it made
/// every file empty, and failed on the empty `db_storage.cfg` ("no version
/// line") — the cloud smoke's intermittent 409. A full restore from it would
/// have rebuilt the database from empty files and the log since the
/// promotion only.
///
/// The promotion now waits for the copy (the relocation gate a rename of a
/// table already takes): the parked snapshot does not hold `shop` at all, and
/// the next one holds all of it. Mutation: without the gate in
/// `adopt_directory`, the parked snapshot names `shop`'s files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_during_a_snapshot_is_never_half_in_it() {
    let mut pair = Pair::new("promote-mid-snapshot").await;
    pair.write(5).await;
    pair.ship().await;
    let standby = pair.standby().await;
    standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    let own = BackupService::connect(pair.follower_config.clone(), &path_str(&pair.follower_root))
        .await
        .expect("the follower's own backup");
    own.snapshot_now().await.expect("the follower's first snapshot");

    let (snapshot, release) = parked_snapshot(&own, &path_str(&pair.follower_root)).await;
    let promoting = tokio::spawn({
        let standby = standby.clone();
        async move { standby.promote("shop").await }
    });
    // Long enough for an ungated promotion to finish under the parked copy.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let _ = release.send(());
    let parked = tokio::time::timeout(std::time::Duration::from_secs(60), snapshot)
        .await
        .expect("the snapshot never finished")
        .unwrap()
        .expect("the parked snapshot");
    tokio::time::timeout(std::time::Duration::from_secs(60), promoting)
        .await
        .expect("the promotion never finished")
        .unwrap()
        .expect("promote");

    let manifest = own.manifest_snapshot().await;
    let entry = manifest
        .snapshots
        .iter()
        .find(|s| s.id == parked.id)
        .expect("the parked snapshot is catalogued")
        .clone();
    let named: Vec<&String> = entry.files.iter().filter(|f| f.starts_with("shop/")).collect();
    assert!(
        named.is_empty() && entry.windows.iter().all(|w| w.database != "shop"),
        "a snapshot whose copy began before the promotion holds shop: files {named:?}, windows {:?}",
        entry.windows
    );

    // The next snapshot has it whole, and a standby seeded from it is the
    // promoted database.
    let promoted = pair.follower().get("shop").expect("promoted");
    ok(&promoted, "INSERT INTO t (id, note) VALUES (7777, 'on the new primary')").await;
    own.snapshot_now().await.expect("a snapshot after the promotion");
    own.archive_wal_now().await.expect("ship");
    let third = Third::new(&pair, "promote-mid-snapshot").await;
    let seeded = third.standby.follow("shop", &pair.follower_config.prefix).await.expect("follow the promoted copy");
    assert_eq!(seeded.state, "following", "{seeded:?}");
    let expected = answer(&promoted).await;
    third.standby.promote("shop").await.expect("promote on the third");
    let again = third.catalog.as_ref().unwrap().get("shop").expect("served on the third");
    assert_eq!(answer(&again).await, expected, "the third copy is not the promoted database");
    drop(again);
    drop(promoted);
    third.close();
    drop(own);
    drop(standby);
    pair.close();
}

/// A database created while a snapshot copies is named in it with no bytes:
/// the log since its creation fills it on a restore. Its `db_storage.cfg` is
/// not in that log, and a seed made every named file empty, so the copy had
/// an unparseable pool file and the follow failed on it. The seed now refuses
/// a snapshot that does not hold the database's own files as copied — saying
/// "no snapshot" holds a complete copy, which a caller answers with a new
/// `BACKUP DATABASE` — and seeds from the next one. Mutation: without the
/// check the follow fails with "cannot be parsed (no version line)".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_created_during_a_snapshot_is_not_seeded_from_it() {
    let pair = Pair::new("create-mid-snapshot").await;
    let live = pair.base.path().join("live");
    let (snapshot, release) = parked_snapshot(&pair.backup, &path_str(&live)).await;
    // The snapshot a database taken into backups asks for (its log flush
    // sees `late` come in) is held too, so the follow below meets the
    // parked one as the newest.
    let (_next_reached, next_release) = super::upload_hooks::park_next(&path_str(&live));
    let late = pair.primary.create("late").await.expect("create late");
    ok(&late, "CREATE TABLE t (id INT, note STRING)").await;
    ok(&late, "CREATE TABLE stamps (id INT, at TIMESTAMP)").await;
    ok(&late, "INSERT INTO t (id, note) VALUES (1, 'one')").await;
    let _ = release.send(());
    let parked = tokio::time::timeout(std::time::Duration::from_secs(60), snapshot)
        .await
        .expect("the snapshot never finished")
        .unwrap()
        .expect("the parked snapshot");
    let manifest = pair.backup.manifest_snapshot().await;
    let entry = manifest.snapshots.iter().find(|s| s.id == parked.id).unwrap();
    assert!(
        entry.files.iter().any(|f| f == "late/db_data_schema.db"),
        "the scenario needs late named in the parked snapshot: {:?}",
        entry.files
    );

    let standby = pair.standby().await;
    let err = standby.follow("late", &pair.primary_prefix).await.expect_err("seeded from a snapshot without late's files");
    assert!(
        err.contains("no snapshot") && err.contains("late") && !err.contains("cannot be parsed"),
        "{err}"
    );
    assert!(
        !Layout::new(&pair.follower_root, "late").copy().exists(),
        "the refused seed left its copy behind"
    );

    let _ = next_release.send(());
    pair.backup.snapshot_now().await.expect("a snapshot after the create");
    ok(&late, "INSERT INTO t (id, note) VALUES (2, 'two')").await;
    pair.ship().await;
    let seeded = standby.follow("late", &pair.primary_prefix).await.expect("follow from the complete snapshot");
    assert_eq!(seeded.state, "following", "{seeded:?}");
    let expected = answer(&late).await;
    standby.promote("late").await.expect("promote late");
    let promoted = pair.follower().get("late").expect("served");
    assert_eq!(answer(&promoted).await, expected);
    drop(promoted);
    drop(standby);
    drop(late);
    crate::core::wal::remove_for(&path_str(&live.join("late")));
    crate::core::wal::remove_for(&path_str(&pair.follower_root.join("late")));
    pair.close();
}

/// A fence asks for a snapshot after it. One asked for while another is
/// already being copied was folded into that one, whose copy began before
/// the fence — so nothing past the fence was snapshotted until the schedule
/// came round (six hours in the cloud), and a standby of a just-promoted
/// database found no snapshot of it. Mutation: the coalescing flag alone
/// (no follow-up) takes one snapshot here, not two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_during_a_snapshot_gets_a_snapshot_of_its_own() {
    let pair = Pair::new("fence-mid-snapshot").await;
    let live = path_str(&pair.base.path().join("live"));
    let before = pair.backup.manifest_snapshot().await.snapshots.len();
    let (reached, release) = super::upload_hooks::park_next(&live);
    pair.backup.snapshot_after_fence("shop", "g1");
    tokio::time::timeout(std::time::Duration::from_secs(60), reached)
        .await
        .expect("the fence's snapshot never started")
        .expect("park dropped");
    // A second fence while that copy runs.
    pair.backup.snapshot_after_fence("shop", "g2");
    let _ = release.send(());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let taken = pair.backup.manifest_snapshot().await.snapshots.len() - before;
        if taken >= 2 && !pair.backup.snapshot_wanted.load(std::sync::atomic::Ordering::Acquire) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "the second fence got no snapshot ({taken} taken)");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    pair.close();
}

// ---- E3: the ledger's sidecar files ride with the log -------------------------

/// `name → bytes` of every file in `dir`, sorted (missing → empty).
fn sidecar_files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .map(|d| {
            d.flatten()
                .filter(|e| e.path().is_file())
                .map(|e| (e.file_name().to_string_lossy().into_owned(), std::fs::read(e.path()).unwrap()))
                .collect()
        })
        .unwrap_or_default();
    out.sort();
    out
}

/// E3. The vault key files and the chain beside a database (the ledger's
/// sidecar directory) were not in the per-minute log backup: a restore past
/// the last snapshot, or a promoted standby, had rows whose keys were gone.
/// They now ship after each log flush — appends as tails, rewrites whole,
/// removals recorded — and a restore to the latest point, and a promotion,
/// rebuild the directory as it stood when the last shipped bundle was cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ledger_sidecars_reach_a_restore_and_a_promotion() {
    let mut pair = Pair::new("sidecars").await;
    let live_shop = pair.base.path().join("live").join("shop");
    let sidecars = crate::core::ledger_hooks::default_sidecar_dir(&path_str(&live_shop));
    std::fs::create_dir_all(&sidecars).unwrap();
    std::fs::write(sidecars.join("chain.log"), b"entry-1;").unwrap();
    std::fs::write(sidecars.join("vault-1.keys"), b"key one").unwrap();
    std::fs::write(sidecars.join("vault-2.keys"), b"key two").unwrap();
    pair.write(3).await;
    pair.ship().await;

    let standby = pair.standby().await;
    let seeded = standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    assert_eq!(seeded.state, "following", "{seeded:?}");

    // An append, a rewrite (rename over), a new file and a removal.
    {
        use std::io::Write;
        let mut chain = std::fs::OpenOptions::new().append(true).open(sidecars.join("chain.log")).unwrap();
        chain.write_all(b"entry-2;entry-3;").unwrap();
    }
    std::fs::write(sidecars.join("vault-2.keys.tmp"), b"key two, rotated").unwrap();
    std::fs::rename(sidecars.join("vault-2.keys.tmp"), sidecars.join("vault-2.keys")).unwrap();
    std::fs::write(sidecars.join("vault-3.keys"), b"key three").unwrap();
    std::fs::remove_file(sidecars.join("vault-1.keys")).unwrap();
    pair.write(3).await;
    pair.ship().await;
    let want = sidecar_files(&sidecars);
    assert_eq!(
        want.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
        ["chain.log", "vault-2.keys", "vault-3.keys"]
    );

    // A restore past the last snapshot.
    let target = pair.base.path().join("restore-latest");
    super::restore_from(&config(&pair.primary_prefix), &target, super::manifest::RecoveryTarget::Latest)
        .await
        .expect("restore");
    let restored = crate::core::ledger_hooks::default_sidecar_dir(&path_str(&target.join("shop")));
    assert_eq!(sidecar_files(&restored), want, "the restore's sidecars");
    crate::core::wal::remove_for(&path_str(&target.join("shop")));
    crate::core::wal::remove_for(&path_str(&target));

    // A promotion.
    standby.round_now("shop").await.expect("round");
    standby.promote("shop").await.expect("promote");
    let promoted = crate::core::ledger_hooks::default_sidecar_dir(&path_str(&pair.follower_root.join("shop")));
    assert_eq!(sidecar_files(&promoted), want, "the promoted copy's sidecars");
    drop(standby);
    pair.close();
}

/// A restore to a point before a keyring was rewritten (a purge, by rename)
/// gets the newest keyring, not the one of its point: the purged key stays
/// destroyed, which the purge promised ("can never be decrypted again"), and
/// the chain keeps the entries after the target, which VERIFY passes over.
/// Stopping at the target brought the destroyed key back, and lost a key
/// whose shipment went out with a later bundle. Mutation: the stop at the
/// target restores "k1 k2".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_before_a_purge_keeps_the_key_destroyed() {
    let mut pair = Pair::new("sidecars-purge").await;
    let live_shop = pair.base.path().join("live").join("shop");
    let sidecars = crate::core::ledger_hooks::default_sidecar_dir(&path_str(&live_shop));
    std::fs::create_dir_all(&sidecars).unwrap();
    std::fs::write(sidecars.join("chain.log"), b"entry-1;").unwrap();
    std::fs::write(sidecars.join("vault-1.keys"), b"k1 k2").unwrap();
    pair.write(3).await;
    pair.ship().await;
    tick().await;
    let at = now();
    tick().await;

    // The purge: the keyring rewritten without k2, and one more chain entry.
    std::fs::write(sidecars.join("vault-1.keys.tmp"), b"k1").unwrap();
    std::fs::rename(sidecars.join("vault-1.keys.tmp"), sidecars.join("vault-1.keys")).unwrap();
    {
        use std::io::Write;
        let mut chain = std::fs::OpenOptions::new().append(true).open(sidecars.join("chain.log")).unwrap();
        chain.write_all(b"entry-2;").unwrap();
    }
    pair.write(3).await;
    pair.ship().await;
    let newest = sidecar_files(&sidecars);

    let target = pair.base.path().join("restore-before-purge");
    super::restore_from(&config(&pair.primary_prefix), &target, super::manifest::RecoveryTarget::Time(at))
        .await
        .expect("restore");
    let restored = crate::core::ledger_hooks::default_sidecar_dir(&path_str(&target.join("shop")));
    assert_eq!(sidecar_files(&restored), newest, "the restore's sidecars");
    crate::core::wal::remove_for(&path_str(&target.join("shop")));
    crate::core::wal::remove_for(&path_str(&target));
    pair.close();
}

/// A clean stop ships the last commits: the process waits for the final
/// flush ([`BackupService::finish_on_shutdown`]). Only a task the signal
/// spawned flushed before, and a process that drained first ended the
/// runtime under it (seen on the control-plane store, 2026-12-08: "segment
/// compressor panicked: task … was cancelled"). Mutation: a no-op
/// `finish_on_shutdown` restores the rows before the last write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_final_flush_ships_the_last_commits() {
    let mut pair = Pair::new("final-flush").await;
    pair.write(3).await;
    pair.ship().await;
    pair.write(4).await;
    let want = answers(&pair.shop, &["t"]).await;
    pair.backup.finish_on_shutdown(std::time::Duration::from_secs(30)).await;

    let target = pair.base.path().join("restore-final");
    super::restore_from(&config(&pair.primary_prefix), &target, super::manifest::RecoveryTarget::Latest)
        .await
        .expect("restore");
    let dir = target.join("shop");
    let db = Arc::new(Database::new(&path_str(&dir)).await);
    assert_eq!(answers(&db, &["t"]).await, want, "the restore lacks the last commits");
    drop(db);
    crate::core::wal::remove_for(&path_str(&dir));
    crate::core::wal::remove_for(&path_str(&target));
    pair.close();
}

/// A bucket that does not answer cannot hold a stop past its limit: the
/// final flush gives up and the staged segments wait on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_final_flush_gives_up_at_its_limit() {
    let mut pair = Pair::new("final-flush-limit").await;
    pair.write(2).await;
    // A flush that never ends: the lock every flush takes, held.
    let held = pair.backup.archive_lock.lock().await;
    let started = std::time::Instant::now();
    pair.backup.finish_on_shutdown(std::time::Duration::from_millis(500)).await;
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(5), "held the stop for {took:?}");
    drop(held);
    pair.close();
}

/// The rows of a column-only table, by id.
#[cfg(feature = "columnar")]
async fn left_in(db: &Arc<Database>) -> Vec<(i32, i32)> {
    let out = run(db, "SELECT id, v FROM cm").await;
    assert_eq!(out.first(), Some(&2), "{}", String::from_utf8_lossy(&out[1..]));
    let rows = vec_into_rows(&out[1..]).expect("rows decode");
    let int = |c: &crate::core::row::row::Column| i32::from_le_bytes(c.data.into_slice().try_into().unwrap());
    let mut left: Vec<(i32, i32)> = rows.iter().map(|r| (int(&r.columns[0]), int(&r.columns[1]))).collect();
    left.sort();
    left
}

/// Rows deleted from the row groups of a column-only table, and those an
/// `UPDATE` wrote anew, are so in a copy that follows the log: the ones
/// deleted before its seed, after it, and beside groups written again.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_copy_reads_the_rows_that_are_left_in_row_groups() {
    use crate::pgwire::declared_partition_statements::analytics::move_waiting;
    let pair = Pair::new("column_marks").await;
    ok(&pair.shop, "CREATE TABLE cm (id INT, v INT) USING column_only").await;
    ok(&pair.shop, "INSERT INTO cm (id, v) SELECT g, g FROM generate_series(1, 1000) g").await;
    move_waiting(&pair.shop, "cm").await.unwrap_or_else(|(_, e)| panic!("{e}"));
    ok(&pair.shop, "DELETE FROM cm WHERE id % 10 = 0").await;
    pair.backup.snapshot_now().await.expect("snapshot");
    pair.ship().await;
    let standby = pair.standby().await;
    let seeded = standby.follow("shop", &pair.primary_prefix).await.expect("follow");
    assert_eq!(seeded.state, "following", "{seeded:?}");

    ok(&pair.shop, "UPDATE cm SET v = 0 WHERE id = 1").await;
    ok(&pair.shop, "DELETE FROM cm WHERE id > 900").await;
    pair.ship().await;
    standby.round_now("shop").await.expect("round");
    ok(&pair.shop, "VACUUM FULL cm").await;
    ok(&pair.shop, "DELETE FROM cm WHERE id = 7").await;
    pair.ship().await;
    standby.round_now("shop").await.expect("round");
    let shipped = left_in(&pair.shop).await;
    let want: Vec<(i32, i32)> = (1..=900).filter(|i| i % 10 != 0 && *i != 7).map(|i| (i, if i == 1 { 0 } else { i })).collect();
    assert_eq!(shipped, want);

    // Not shipped, and so not in the copy.
    ok(&pair.shop, "DELETE FROM cm WHERE id < 500").await;
    standby.promote("shop").await.expect("promote");
    let promoted = pair.follower().get("shop").expect("served");
    assert_eq!(left_in(&promoted).await, want);
    ok(&promoted, "DELETE FROM cm WHERE id > 10").await;
    let few: Vec<(i32, i32)> = want.iter().copied().filter(|(id, _)| *id <= 10).collect();
    assert_eq!(left_in(&promoted).await, few);
    drop(promoted);
    drop(standby);
    pair.close();
}
